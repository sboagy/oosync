/**
 * Handle authenticated sync requests against Postgres.
 * Resolve the caller's scope, dispatch uploads under the configured rules and
 * return timestamp-based changes alongside any negotiated replica pages.
 * Write-free continuations let clients finish downloads without replaying edits.
 */

import { and, eq, gt, lte, sql as pgSql } from "drizzle-orm";
import type {
  AnyPgColumn,
  PgQueryResultHKT,
  PgTransaction,
} from "drizzle-orm/pg-core";
import { drizzle } from "drizzle-orm/postgres-js";
import { createRemoteJWKSet, jwtVerify } from "jose";
import postgres from "postgres";
import type {
  RowSyncResponse,
  SyncChange,
  SyncRequest,
  SyncResponse,
} from "../../src/shared/protocol";
import { rowKey } from "../../src/shared/row-keys";
import { findPostgresErrorLike } from "./db-errors";
import { debug, setDebugEnabled } from "./debug";
import { checkPolicy, negotiate, readStreams, verifyCapture } from "./row-sync";
import type {
  DynamicPgTable,
  IPushTableRule,
  PullTableRule,
  SchemaTables,
  SyncSchemaDeps,
  WorkerTransaction,
} from "./sync-schema";
import { createSyncSchema, pullRuleProtectedProps } from "./sync-schema";
import { establishIdentity, type SyncIdentity } from "./transaction-identity";
import { applyUpsert, validateMutableNaturalKeys } from "./upsert";

const RPC_UNBOUNDED_PAGE_LIMIT = 2_147_483_647;

export interface WorkerArtifacts extends SyncSchemaDeps {
  schemaTables: SchemaTables;
}

function notInitialized(name: string): never {
  throw new Error(
    `oosync worker not initialized: missing ${name}. ` +
      "Call createWorker({ schemaTables, syncableTables, tableRegistryCore, workerSyncConfig }) in the consumer worker package."
  );
}

let serverCollections = new Set<string>();
let pageBytes: number | undefined;
let schemaTables: SchemaTables | null = null;
let SYNCABLE_TABLES: readonly string[] = [];
let TABLE_REGISTRY: SyncSchemaDeps["tableRegistryCore"] = {};

let getPrimaryKey: (tableName: string) => string | string[] = () =>
  notInitialized("getPrimaryKey");
let getConflictTarget: (tableName: string) => string[] = () =>
  notInitialized("getConflictTarget");
let getBooleanColumns: (tableName: string) => string[] = () =>
  notInitialized("getBooleanColumns");
let hasDeletedFlag: (tableName: string) => boolean = () =>
  notInitialized("hasDeletedFlag");
let buildUserFilter: (params: {
  tableName: string;
  table: DynamicPgTable;
  userId: string;
  collections: Record<string, Set<string>>;
}) => unknown[] | null = () => notInitialized("buildUserFilter");
let loadUserCollections: (params: {
  tx: WorkerTransaction;
  userId: string;
  tables: SchemaTables;
  collectionNames?: ReadonlySet<string>;
}) => Promise<Record<string, Set<string>>> = async () =>
  notInitialized("loadUserCollections");
let minimalPayload: (
  data: Record<string, unknown>,
  keep: string[]
) => Record<string, unknown> = () => notInitialized("minimalPayload");
let normalizeRowForSync: (
  tableName: string,
  row: Record<string, unknown>
) => Record<string, unknown> = () => notInitialized("normalizeRowForSync");
let snakeToCamel: (snake: string) => string = () =>
  notInitialized("snakeToCamel");
let sanitizeForPush: (params: {
  tableName: string;
  changeLastModifiedAt: string;
  data: Record<string, unknown>;
}) => { data: Record<string, unknown>; changed: string[] } = () =>
  notInitialized("sanitizeForPush");
let getPushRule: (tableName: string) => IPushTableRule | undefined = () =>
  notInitialized("getPushRule");
let getPullRule: (tableName: string) => PullTableRule | undefined = () =>
  notInitialized("getPullRule");

function getSchemaTables(): SchemaTables {
  if (!schemaTables) {
    notInitialized("schemaTables");
  }
  return schemaTables;
}

export function createWorker(artifacts: WorkerArtifacts) {
  const collections = (
    artifacts.workerSyncConfig as {
      collections?: Record<string, { serverOnly?: boolean }>;
    }
  )?.collections;
  serverCollections = new Set(
    Object.entries(collections ?? {})
      .filter(([, v]) => v.serverOnly)
      .map(([k]) => k)
  );
  pageBytes = (artifacts.workerSyncConfig as { maxTrackedPageBytes?: number })
    ?.maxTrackedPageBytes;
  schemaTables = artifacts.schemaTables;

  const schema = createSyncSchema({
    syncableTables: artifacts.syncableTables,
    tableRegistryCore: artifacts.tableRegistryCore,
    workerSyncConfig: artifacts.workerSyncConfig,
    schemaTables: artifacts.schemaTables,
  });

  SYNCABLE_TABLES = schema.SYNCABLE_TABLES;
  TABLE_REGISTRY = schema.TABLE_REGISTRY;
  getPrimaryKey = schema.getPrimaryKey;
  getConflictTarget = schema.getConflictTarget;
  getBooleanColumns = schema.getBooleanColumns;
  hasDeletedFlag = schema.hasDeletedFlag;
  buildUserFilter = schema.buildUserFilter;
  loadUserCollections = schema.loadUserCollections;
  minimalPayload = schema.minimalPayload;
  normalizeRowForSync = schema.normalizeRowForSync;
  snakeToCamel = schema.snakeToCamel;
  sanitizeForPush = schema.sanitizeForPush;
  getPushRule = schema.getPushRule;
  getPullRule = schema.getPullRule;

  for (const tableName of SYNCABLE_TABLES) {
    checkPolicy(TABLE_REGISTRY[tableName], tableName, getPullRule(tableName));
    const pushRule = getPushRule(tableName);
    if (!pushRule?.upsert?.mutableNaturalKeyProps?.length) continue;
    const table = schemaTables[tableName];
    if (!table)
      throw new Error(
        `Cannot validate mutable key policy: missing table=${tableName}`
      );
    validateMutableNaturalKeys(
      table,
      getConflictKeyColumns(tableName, table),
      getPrimaryKeyColumns(tableName, table),
      upsertOptions(tableName, pushRule)
    );
  }
  return { fetch };
}

export default createWorker;

// ============================================================================
// DB CONNECTION
// ============================================================================

type PostgresClient = ReturnType<typeof postgres>;
type DrizzleDb = ReturnType<typeof drizzle>;

function toOptionalString(value: unknown): string | undefined {
  return typeof value === "string" && value.length > 0 ? value : undefined;
}

function sortStrings(values: Iterable<string>): string[] {
  return [...values].sort((a, b) => a.localeCompare(b));
}

function formatDbError(error: unknown): string {
  const fallback = error instanceof Error ? error.message : String(error);
  const pgErr = findPostgresErrorLike(error);
  if (!pgErr) return fallback;

  const code = toOptionalString(pgErr.code);
  const detail = toOptionalString(pgErr.detail);
  const hint = toOptionalString(pgErr.hint);
  const table = toOptionalString(pgErr.table_name);
  const column = toOptionalString(pgErr.column_name);
  const constraint = toOptionalString(pgErr.constraint_name);

  // Prefer structured Postgres fields over verbose wrapped messages that may
  // include raw SQL/params.
  const parts = [
    code ? `code=${code}` : undefined,
    table ? `table=${table}` : undefined,
    column ? `column=${column}` : undefined,
    constraint ? `constraint=${constraint}` : undefined,
    detail ? `detail=${detail}` : undefined,
    hint ? `hint=${hint}` : undefined,
  ].filter((p): p is string => typeof p === "string");

  if (parts.length > 0) {
    return parts.join(" | ");
  }

  // Last resort: strip params from known wrapped format.
  if (fallback.includes("\nparams:")) {
    return fallback.split("\nparams:")[0];
  }
  return fallback;
}

function perfLog(enabled: boolean, message: string): void {
  if (enabled) {
    console.log(`[PERF] ${message}`);
  }
}

function perfLogDuration(
  enabled: boolean,
  minDurationMs: number,
  durationMs: number,
  message: string
): void {
  if (!enabled || durationMs < minDurationMs) {
    return;
  }
  console.log(`[PERF] ${message} durationMs=${durationMs}`);
}

function parsePerfMinDurationMs(value: string | undefined): number {
  if (!value) {
    return 100;
  }
  const parsed = Number(value);
  if (!Number.isFinite(parsed) || parsed < 0) {
    return 100;
  }
  return Math.floor(parsed);
}

function resolveConnectionString(env: Env): string {
  const bypassHyperdrive = env.BYPASS_HYPERDRIVE === "true";
  if (bypassHyperdrive) {
    if (!env.DATABASE_URL) {
      throw new Error(
        "Database configuration error: BYPASS_HYPERDRIVE=true requires DATABASE_URL"
      );
    }
    return env.DATABASE_URL;
  }

  const connectionString = env.HYPERDRIVE?.connectionString ?? env.DATABASE_URL;
  if (!connectionString) {
    const msg = env.HYPERDRIVE
      ? "HYPERDRIVE binding has no connectionString"
      : "DATABASE_URL not configured";
    throw new Error(`Database configuration error: ${msg}`);
  }

  return connectionString;
}

function createDb(env: Env): {
  client: PostgresClient;
  db: DrizzleDb;
  close: () => Promise<void>;
} {
  const connectionString = resolveConnectionString(env);

  // IMPORTANT (Cloudflare Workers): Do NOT cache/reuse database clients across requests.
  // Newer Workers runtimes enforce request-scoped I/O; reusing a client can trigger:
  // "Cannot perform I/O on behalf of a different request" (I/O type: Writable).
  // - max: 1 is appropriate here because this handler uses one request-scoped client and
  //   mostly sequential DB work inside one transaction.
  // - prepare: false is safer with pooled/proxied connections (Hyperdrive layer), and
  //   usually avoids prepared-statement churn on short-lived clients.
  const client = postgres(connectionString, { max: 1, prepare: false });
  const db = drizzle(client, { schema: getSchemaTables() });

  const close = async () => {
    try {
      await client.end({ timeout: 5 });
    } catch {
      // ignore
    }
  };

  return { client, db, close };
}

// ============================================================================
// TYPES
// ============================================================================

// Cloudflare Workers Hyperdrive binding type.
// We keep this local/minimal to avoid requiring global workers type packages
// for editor typechecking.
type Hyperdrive = {
  connectionString?: string;
};

type IncomingSyncChange = SyncChange<string>;

function isClientSyncChange(change: IncomingSyncChange): boolean {
  return (
    change.table !== "sync_push_queue" && change.table !== "sync_change_log"
  );
}

export interface Env {
  HYPERDRIVE?: Hyperdrive;
  DATABASE_URL?: string;
  /** When "true", ignores HYPERDRIVE and connects via DATABASE_URL directly. */
  BYPASS_HYPERDRIVE?: string;
  SUPABASE_URL: string;
  SUPABASE_JWT_SECRET?: string;
  /** Optional trusted database role for transaction-local RLS. */
  OOSYNC_RLS_ROLE?: string;
  /** When "true", enables debug logging (console.log statements). */
  WORKER_DEBUG?: string;
  /** When "true", emits perf timing logs for sync phases. */
  WORKER_DEBUG_PERF?: string;
  /** Optional minimum duration threshold (ms) for WORKER_DEBUG_PERF logs. */
  WORKER_DEBUG_PERF_MIN_MS?: string;
  /** When "true", emits extra sync diagnostics logs (initial sync only). */
  SYNC_DIAGNOSTICS?: string;
  /** Optional: only emit diagnostics when JWT sub matches this value. */
  SYNC_DIAGNOSTICS_USER_ID?: string;
  /** Optional HMAC secret for signed initial-sync cursors. */
  OOSYNC_CURSOR_SECRET?: string;
}

/** Context passed through sync operations */
interface SyncContext {
  /** Authenticated user identifier from JWT subject. */
  userId: string;
  /** Authenticated user identifier from JWT subject. */
  authUserId: string;
  collections: Record<string, Set<string>>;
  rpcParamOverrides?: Record<string, Record<string, unknown>>;
  pullTables?: Set<string>;
  now: string;
  diagnosticsEnabled: boolean;
  perfDebugEnabled: boolean;
  perfMinDurationMs: number;
  cursorSecret?: string;
  initialCursor?: DecodedInitialSyncCursor;
}

interface InitialPullPage {
  changes: SyncChange[];
  diagnostics: string[];
  timing?: InitialPageTiming;
}

function getRelationKind(tableName: string): string {
  return TABLE_REGISTRY[tableName]?.relationKind ?? "relation";
}

function estimatePayloadBytes(changes: SyncChange[]): number {
  return estimateJsonBytes(changes);
}

function estimateJsonBytes(value: unknown): number {
  try {
    return new TextEncoder().encode(JSON.stringify(value)).length;
  } catch {
    return -1;
  }
}

interface InitialPageTiming {
  tableName: string;
  relationKind: string;
  ruleKind: string;
  offset: number;
  limit: number;
  rows: number;
  queryDurationMs: number;
  transformDurationMs: number;
  totalDurationMs: number;
  payloadBytes: number;
}

interface InitialTimingAggregate {
  pages: number;
  relations: Set<string>;
  rows: number;
  queryDurationMs: number;
  transformDurationMs: number;
  totalDurationMs: number;
  payloadBytes: number;
}

function createInitialPageTiming(params: {
  tableName: string;
  ruleKind: string;
  offset: number;
  limit: number;
  rows: number;
  queryDurationMs: number;
  transformDurationMs: number;
  totalDurationMs: number;
  payloadBytes: number;
}): InitialPageTiming {
  return {
    ...params,
    relationKind: getRelationKind(params.tableName),
  };
}

function createInitialPageDiagnostics(timing: InitialPageTiming): string {
  return [
    "[WorkerSyncDiag]",
    "initialPage",
    `relation=${timing.tableName}`,
    `kind=${timing.relationKind}`,
    `rule=${timing.ruleKind}`,
    `offset=${timing.offset}`,
    `limit=${timing.limit}`,
    `rows=${timing.rows}`,
    `queryMs=${timing.queryDurationMs}`,
    `transformMs=${timing.transformDurationMs}`,
    `payloadBytes=${timing.payloadBytes}`,
    `totalMs=${timing.totalDurationMs}`,
  ].join(" ");
}

function addInitialTimingAggregate(
  aggregates: Map<string, InitialTimingAggregate>,
  timing: InitialPageTiming
): void {
  const aggregate = aggregates.get(timing.relationKind) ?? {
    pages: 0,
    relations: new Set<string>(),
    rows: 0,
    queryDurationMs: 0,
    transformDurationMs: 0,
    totalDurationMs: 0,
    payloadBytes: 0,
  };
  aggregate.pages += 1;
  aggregate.relations.add(timing.tableName);
  aggregate.rows += timing.rows;
  aggregate.queryDurationMs += timing.queryDurationMs;
  aggregate.transformDurationMs += timing.transformDurationMs;
  aggregate.totalDurationMs += timing.totalDurationMs;
  aggregate.payloadBytes += timing.payloadBytes;
  aggregates.set(timing.relationKind, aggregate);
}

function createInitialKindDiagnostics(
  aggregates: Map<string, InitialTimingAggregate>
): string[] {
  return [...aggregates.entries()]
    .sort(([kindA], [kindB]) => kindA.localeCompare(kindB))
    .map(([kind, aggregate]) =>
      [
        "[WorkerSyncDiag]",
        "initialKind",
        `kind=${kind}`,
        `pages=${aggregate.pages}`,
        `relations=${aggregate.relations.size}`,
        `rows=${aggregate.rows}`,
        `queryMs=${aggregate.queryDurationMs}`,
        `transformMs=${aggregate.transformDurationMs}`,
        `payloadBytes=${aggregate.payloadBytes}`,
        `totalMs=${aggregate.totalDurationMs}`,
      ].join(" ")
    );
}

function createInitialRelationTopDiagnostics(
  timings: InitialPageTiming[]
): string | undefined {
  const top = [...timings]
    .sort((a, b) => b.totalDurationMs - a.totalDurationMs)
    .slice(0, 8)
    .map((timing) =>
      [
        timing.tableName,
        `kind=${timing.relationKind}`,
        `totalMs=${timing.totalDurationMs}`,
        `queryMs=${timing.queryDurationMs}`,
        `rows=${timing.rows}`,
        `payloadBytes=${timing.payloadBytes}`,
      ].join(":")
    )
    .join(",");

  if (!top) {
    return undefined;
  }
  return `[WorkerSyncDiag] initialRelationTop sort=totalMs relations=${top}`;
}

interface InitialSyncCursorV1 {
  v: 1;
  tableIndex: number;
  offset: number;
  syncStartedAt: string;
}

interface InitialSyncCursorPayloadV2 {
  v: 2;
  userId: string;
  tableIndex: number;
  offset: number;
  syncStartedAt: string;
  collections: Record<string, string[]>;
}

interface InitialSyncCursorV2 extends InitialSyncCursorPayloadV2 {
  sig: string;
}

interface DecodedInitialSyncCursor {
  tableIndex: number;
  offset: number;
  syncStartedAt: string;
  collections?: Record<string, Set<string>>;
}

interface InitialSyncPageState {
  tableIndex: number;
  offset: number;
}

interface InitialSyncPageBudget {
  pageSize: number;
  pageCount: number;
}

function decodeBase64Url(value: string): Uint8Array {
  const normalized = value.replaceAll("-", "+").replaceAll("_", "/");
  const padded = normalized.padEnd(
    normalized.length + ((4 - (normalized.length % 4)) % 4),
    "="
  );
  const binary = atob(padded);
  const out = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i += 1) {
    out[i] = binary.codePointAt(i) ?? 0;
  }
  return out;
}

function encodeBase64Url(bytes: Uint8Array): string {
  let binary = "";
  for (const byte of bytes) {
    binary += String.fromCodePoint(byte);
  }
  return btoa(binary)
    .replaceAll("+", "-")
    .replaceAll("/", "_")
    .replaceAll("=", "");
}

function encodeJsonCursor(value: unknown): string {
  return btoa(JSON.stringify(value));
}

function decodeJsonCursor(raw: string): unknown {
  let parsed: unknown;
  try {
    parsed = JSON.parse(atob(raw));
  } catch {
    throw new Error("Invalid pullCursor");
  }
  return parsed;
}

function validateCursorFields(obj: Record<string, unknown>): {
  tableIndex: number;
  offset: number;
  syncStartedAt: string;
} {
  const tableIndex = Number(obj.tableIndex);
  const offset = Number(obj.offset);
  const syncStartedAt = String(obj.syncStartedAt);

  if (!Number.isFinite(tableIndex) || tableIndex < 0) {
    throw new Error("Invalid pullCursor.tableIndex");
  }
  if (!Number.isFinite(offset) || offset < 0) {
    throw new Error("Invalid pullCursor.offset");
  }
  if (!syncStartedAt || Number.isNaN(Date.parse(syncStartedAt))) {
    throw new Error("Invalid pullCursor.syncStartedAt");
  }

  return { tableIndex, offset, syncStartedAt };
}

function decodeCursorCollections(value: unknown): Record<string, Set<string>> {
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    return {};
  }
  const out: Record<string, Set<string>> = {};
  for (const [name, rawValues] of Object.entries(value)) {
    if (!Array.isArray(rawValues)) {
      continue;
    }
    out[name] = new Set(rawValues.map(String));
  }
  return out;
}

function encodeCursorCollections(
  collections: Record<string, Set<string>>,
  collectionNames: ReadonlySet<string>
): Record<string, string[]> {
  const out: Record<string, string[]> = {};
  for (const name of [...collectionNames].sort((a, b) => a.localeCompare(b))) {
    const collection = collections[name];
    if (!collection) {
      continue;
    }
    out[name] = [...collection].sort((a, b) => a.localeCompare(b));
  }
  return out;
}

async function signCursorPayload(
  payload: unknown,
  secret: string
): Promise<string> {
  const key = await crypto.subtle.importKey(
    "raw",
    new TextEncoder().encode(secret),
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["sign"]
  );
  const signature = await crypto.subtle.sign(
    "HMAC",
    key,
    new TextEncoder().encode(JSON.stringify(payload))
  );
  return encodeBase64Url(new Uint8Array(signature));
}

async function verifyCursorSignature(
  cursor: InitialSyncCursorV2,
  secret: string
): Promise<boolean> {
  const { sig, ...payload } = cursor;
  const expected = await signCursorPayload(payload, secret);
  const actualBytes = decodeBase64Url(sig);
  const expectedBytes = decodeBase64Url(expected);
  if (actualBytes.length !== expectedBytes.length) {
    return false;
  }
  let diff = 0;
  for (let i = 0; i < actualBytes.length; i += 1) {
    diff |= actualBytes[i] ^ expectedBytes[i];
  }
  return diff === 0;
}

async function encodeCursor(
  cursor: DecodedInitialSyncCursor,
  userId: string,
  collections: Record<string, Set<string>>,
  collectionNames: ReadonlySet<string>,
  cursorSecret: string | undefined
): Promise<string> {
  if (!cursorSecret || collectionNames.size === 0) {
    return encodeJsonCursor({
      v: 1,
      tableIndex: cursor.tableIndex,
      offset: cursor.offset,
      syncStartedAt: cursor.syncStartedAt,
    } satisfies InitialSyncCursorV1);
  }

  const payload: InitialSyncCursorPayloadV2 = {
    v: 2,
    userId,
    tableIndex: cursor.tableIndex,
    offset: cursor.offset,
    syncStartedAt: cursor.syncStartedAt,
    collections: encodeCursorCollections(collections, collectionNames),
  };
  return encodeJsonCursor({
    ...payload,
    sig: await signCursorPayload(payload, cursorSecret),
  } satisfies InitialSyncCursorV2);
}

async function decodeCursor(
  raw: string,
  userId: string,
  cursorSecret: string | undefined
): Promise<DecodedInitialSyncCursor> {
  const parsed = decodeJsonCursor(raw);
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new TypeError("Invalid pullCursor");
  }
  const obj = parsed as Record<string, unknown>;
  const fields = validateCursorFields(obj);

  if (obj.v === 1) {
    return fields;
  }

  if (obj.v !== 2) {
    throw new TypeError("Unsupported pullCursor version");
  }
  if (!cursorSecret) {
    throw new Error("Signed pullCursor requires cursor secret");
  }
  if (typeof obj.sig !== "string") {
    throw new TypeError("Invalid pullCursor signature");
  }
  const cursor = obj as unknown as InitialSyncCursorV2;
  if (!(await verifyCursorSignature(cursor, cursorSecret))) {
    throw new Error("Invalid pullCursor signature");
  }
  if (cursor.userId !== userId) {
    throw new Error("Invalid pullCursor user");
  }
  return {
    ...fields,
    collections: decodeCursorCollections(obj.collections),
  };
}

async function encodeNextInitialSyncCursor(
  state: InitialSyncPageState,
  syncStartedAt: string,
  userId: string,
  collections: Record<string, Set<string>>,
  collectionNames: ReadonlySet<string>,
  cursorSecret: string | undefined
): Promise<string | undefined> {
  if (state.tableIndex >= SYNCABLE_TABLES.length) {
    return undefined;
  }

  return await encodeCursor(
    {
      tableIndex: state.tableIndex,
      offset: state.offset,
      syncStartedAt,
    },
    userId,
    collections,
    collectionNames,
    cursorSecret
  );
}

function normalizePositiveIntegerHint(
  value: number | undefined,
  defaultValue: number,
  maxValue: number
): number {
  const requested =
    typeof value === "number" && Number.isFinite(value)
      ? Math.max(1, Math.floor(value))
      : defaultValue;
  return Math.min(requested, maxValue);
}

function getInitialSyncPageBudget(
  pageSizeHint: number | undefined,
  pageCountHint: number | undefined
): InitialSyncPageBudget {
  return {
    pageSize: normalizePositiveIntegerHint(pageSizeHint, 500, 500),
    pageCount: normalizePositiveIntegerHint(pageCountHint, 1, 32),
  };
}

function getInitialSyncStartState(params: {
  initialCursor?: DecodedInitialSyncCursor;
  syncStartedAtHint?: string;
  now: string;
}): InitialSyncPageState & { syncStartedAt: string } {
  if (!params.initialCursor) {
    return {
      tableIndex: 0,
      offset: 0,
      syncStartedAt: params.syncStartedAtHint ?? params.now,
    };
  }

  return {
    tableIndex: params.initialCursor.tableIndex,
    offset: params.initialCursor.offset,
    syncStartedAt: params.initialCursor.syncStartedAt,
  };
}

type DrizzleColumn = AnyPgColumn;
type Transaction = PgTransaction<
  PgQueryResultHKT,
  Record<string, unknown>,
  Record<string, never>
>;

interface PostgresUnsafeClient {
  unsafe(query: string, params: unknown[]): Promise<unknown>;
}

type TransactionWithSession = Transaction & {
  session?: {
    client?: PostgresUnsafeClient;
  };
};

// ============================================================================
// UTILITY: Primary Key Helpers
// ============================================================================

/**
 * Get column definitions for a table's conflict target.
 *
 * This is used for UPSERT operations (onConflict target).
 */
function getConflictKeyColumns(
  tableName: string,
  table: DynamicPgTable
): { col: DrizzleColumn; prop: string }[] {
  const snakeKeys = getConflictTarget(tableName);
  return snakeKeys.map((snakeKey) => {
    const camelKey = snakeToCamel(snakeKey);
    const col = table[camelKey];
    if (!col) {
      throw new Error(`Column '${camelKey}' not found in '${tableName}'`);
    }
    return { col, prop: camelKey };
  });
}

/**
 * Get column definitions for a table's primary key.
 *
 * This is preferred for DELETE operations because the client may only send PK
 * values (e.g., daily_practice_queue sends only `id`).
 */
function getPrimaryKeyColumns(
  tableName: string,
  table: DynamicPgTable
): { col: DrizzleColumn; prop: string }[] {
  const primaryKey = getPrimaryKey(tableName);
  const snakeKeys = Array.isArray(primaryKey) ? primaryKey : [primaryKey];
  return snakeKeys.map((snakeKey) => {
    const camelKey = snakeToCamel(snakeKey);
    const col = table[camelKey];
    if (!col) {
      throw new Error(`Column '${camelKey}' not found in '${tableName}'`);
    }
    return { col, prop: camelKey };
  });
}

function getPrimaryKeyOrderColumns(tableName: string): string[] {
  const primaryKey = getPrimaryKey(tableName);
  return Array.isArray(primaryKey) ? primaryKey : [primaryKey];
}

/**
 * Extract rowId string from a row object.
 */
function extractRowId(
  tableName: string,
  row: Record<string, unknown>,
  table: DynamicPgTable
): string {
  // Most tables have 'id' as primary key
  if (typeof row.id === "string" || typeof row.id === "number") {
    return String(row.id);
  }
  if (typeof row.id === "boolean" || typeof row.id === "bigint") {
    return row.id.toString();
  }

  // Composite key - serialize to JSON
  const pkCols = getConflictKeyColumns(tableName, table);
  const pkValues: Record<string, unknown> = {};
  for (const pk of pkCols) {
    pkValues[pk.prop] = row[pk.prop];
  }
  return JSON.stringify(pkValues);
}

// ============================================================================
// UTILITY: RPC Fetch
// ============================================================================

/**
 * Fetch table data via Postgres RPC function.
 * Used for tables with complex filtering requirements (e.g., JOINs).
 */
async function fetchViaRPC(
  tx: Transaction,
  functionName: string,
  params: Record<string, unknown>,
  options: {
    orderByColumns?: readonly string[];
    pageLimit?: number;
    pageOffset?: number;
  } = {}
): Promise<Record<string, unknown>[]> {
  try {
    // Build: SELECT * FROM function_name($1::TYPE, $2::TYPE, ...)
    const paramKeys = Object.keys(params);
    const paramValues = Object.values(params);

    const inferCast = (paramName: string, value: unknown): string | null => {
      if (value == null) return null;
      if (Array.isArray(value)) return "TEXT[]";

      if (typeof value === "number") {
        return Number.isInteger(value) ? "INTEGER" : "NUMERIC";
      }

      if (typeof value !== "string") {
        return null;
      }

      if (/^(p_)?(user|owner|auth_user)_id$/i.test(paramName)) {
        return "UUID";
      }

      if (/(timestamp|_at|date|time)/i.test(paramName)) {
        return "TIMESTAMPTZ";
      }

      if (/(limit|offset|count|size|page)/i.test(paramName)) {
        return "INTEGER";
      }

      return null;
    };

    // Build SQL query string with placeholders and type casts
    const placeholders: string[] = [];
    for (let i = 0; i < paramValues.length; i++) {
      const paramNum = i + 1;
      const paramName = paramKeys[i];
      const cast = inferCast(paramName, paramValues[i]);
      placeholders.push(cast ? `$${paramNum}::${cast}` : `$${paramNum}`);
    }

    const orderBy = (options.orderByColumns ?? [])
      .map((column) => `"${column.replaceAll('"', '""')}"`)
      .join(", ");
    const orderByClause = orderBy ? ` ORDER BY ${orderBy}` : "";
    let queryString = `SELECT * FROM ${functionName}(${placeholders.join(", ")})${orderByClause}`;
    if (options.pageLimit !== undefined || options.pageOffset !== undefined) {
      paramValues.push(options.pageLimit ?? RPC_UNBOUNDED_PAGE_LIMIT);
      queryString += ` LIMIT $${paramValues.length}::INTEGER`;
      paramValues.push(options.pageOffset ?? 0);
      queryString += ` OFFSET $${paramValues.length}::INTEGER`;
    }

    // Execute using the underlying session (bypassing Drizzle's sql template to avoid array wrapping)
    // Access the postgres-js client through the transaction's internal session
    const session = (tx as TransactionWithSession).session;
    if (!session?.client) {
      throw new Error(
        "Cannot access underlying postgres client from transaction"
      );
    }

    // Execute raw query with parameter binding
    const result = await session.client.unsafe(queryString, paramValues);

    return result as Record<string, unknown>[];
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    throw new Error(`RPC ${functionName} failed: ${message}`);
  }
}

function resolveRpcParamsForRule(params: {
  rule: Extract<import("./sync-schema").PullTableRule, { kind: "rpc" }>;
  ctx: SyncContext;
  lastSyncAt: string | null;
  pageLimit: number;
  pageOffset: number;
}): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  const ruleOverrides =
    params.ctx.rpcParamOverrides?.[params.rule.functionName] ?? {};

  for (const [paramName, binding] of Object.entries(params.rule.paramMap)) {
    // An identity binding is always resolved from the verified token.
    if (
      binding.source !== "authUserId" &&
      Object.hasOwn(ruleOverrides, paramName)
    ) {
      out[paramName] = ruleOverrides[paramName];
      continue;
    }

    switch (binding.source) {
      case "authUserId":
        out[paramName] = params.ctx.authUserId;
        break;
      case "collection": {
        const collection = params.ctx.collections[binding.collection];
        out[paramName] = collection ? Array.from(collection) : [];
        break;
      }
      case "lastSyncAt":
        out[paramName] = params.lastSyncAt;
        break;
      case "pageLimit":
        out[paramName] = params.pageLimit;
        break;
      case "pageOffset":
        out[paramName] = params.pageOffset;
        break;
      case "literal":
        out[paramName] = binding.value;
        break;
      case "requestOverride": {
        const overrideKey = binding.key ?? paramName;
        out[paramName] = ruleOverrides[overrideKey] ?? null;
        break;
      }
      default:
        out[paramName] = null;
        break;
    }
  }

  return out;
}

// ============================================================================
// UTILITY: Boolean Conversion (SQLite ↔ Postgres)
// ============================================================================

/**
 * Convert SQLite integers (0/1) to Postgres booleans.
 */
function sqliteToPostgres(
  tableName: string,
  data: Record<string, unknown>
): Record<string, unknown> {
  const boolCols = getBooleanColumns(tableName);
  if (boolCols.length === 0) return data;

  const result = { ...data };
  for (const snakeCol of boolCols) {
    const camelCol = snakeToCamel(snakeCol);
    if (camelCol in result && typeof result[camelCol] === "number") {
      result[camelCol] = result[camelCol] !== 0;
    }
  }
  return result;
}

function remapUserRefsForPush(
  data: Record<string, unknown>,
  _ctx: SyncContext
): Record<string, unknown> {
  // Reserved for optional future generic remapping hooks.
  return data;
}

/**
 * Convert Postgres booleans to SQLite integers (0/1).
 */
function postgresToSqlite(
  tableName: string,
  data: Record<string, unknown>
): Record<string, unknown> {
  const boolCols = getBooleanColumns(tableName);
  if (boolCols.length === 0) return data;

  const result = { ...data };
  for (const snakeCol of boolCols) {
    const camelCol = snakeToCamel(snakeCol);
    if (camelCol in result && typeof result[camelCol] === "boolean") {
      result[camelCol] = result[camelCol] ? 1 : 0;
    }
  }
  return result;
}

function preparePushData(
  change: IncomingSyncChange,
  pushRule: IPushTableRule | undefined,
  ctx: SyncContext
): Record<string, unknown> {
  let data = sqliteToPostgres(change.table, change.data);
  data = remapUserRefsForPush(data, ctx);

  const bindAuthUserIdProps = pushRule?.bindAuthUserIdProps ?? [];
  if (bindAuthUserIdProps.length > 0 && ctx.authUserId) {
    const boundData = { ...data };
    for (const prop of bindAuthUserIdProps) {
      boundData[prop] = ctx.authUserId;
    }
    data = boundData;
  }

  // Normalize timestamps for Postgres (add 'Z' suffix if missing, etc.)
  data = normalizeRowForSync(change.table, data);

  const sanitized = sanitizeForPush({
    tableName: change.table,
    changeLastModifiedAt: change.lastModifiedAt,
    data,
  });

  if (sanitized.changed.length > 0) {
    console.warn(
      `[PUSH] Sanitized ${change.table} rowId=${change.rowId}: ${sanitized.changed.join(", ")}`
    );
  }

  return sanitized.data;
}

function upsertOptions(
  tableName: string,
  pushRule: IPushTableRule | undefined
) {
  return {
    omitSetProps: pushRule?.upsert?.omitSetProps,
    mutableNaturalKeyProps: pushRule?.upsert?.mutableNaturalKeyProps,
    protectedProps: [
      ...(pushRule?.bindAuthUserIdProps ?? []),
      ...pullRuleProtectedProps(getPullRule(tableName)),
    ],
  };
}

async function applyUpsertWithRetry(
  tx: Transaction,
  table: DynamicPgTable,
  keyCols: { col: DrizzleColumn; prop: string }[],
  data: Record<string, unknown>,
  change: IncomingSyncChange,
  pushRule: IPushTableRule | undefined
): Promise<void> {
  const keepProps = pushRule?.upsert?.retryMinimalPayloadKeepProps;
  const capture = TABLE_REGISTRY[change.table]?.rowSync;
  const prop = capture ? snakeToCamel(capture.owner) : undefined;
  const upsertOpts = {
    ...upsertOptions(change.table, pushRule),
    owner: prop ? { col: table[prop], prop } : undefined,
  };

  try {
    await applyUpsert(
      tx,
      table,
      keyCols,
      getPrimaryKeyColumns(change.table, table),
      data,
      upsertOpts
    );
  } catch (e) {
    // Only retry when the error matches a configured retriable SQLSTATE or constraint.
    const retryOnSqlStates = pushRule?.upsert?.retryOnSqlStates;
    const retryOnConstraints = pushRule?.upsert?.retryOnConstraints;
    if (!keepProps?.length) throw e;

    const pgErr = findPostgresErrorLike(e);
    const sqlState = toOptionalString(pgErr?.code);
    const constraint = toOptionalString(pgErr?.constraint_name);

    const matchesState = sqlState && retryOnSqlStates?.includes(sqlState);
    const matchesConstraint =
      constraint && retryOnConstraints?.includes(constraint);

    if (!matchesState && !matchesConstraint) throw e;

    console.warn(
      `[PUSH] ${change.table} upsert retry (minimal payload) rowId=${change.rowId}: ${formatDbError(
        e
      )}`
    );
    // A retry must retain the upload's identity even when the configured
    // optional-field projection predates the explicit-primary-key contract.
    // Natural-key values must also survive: omission can invoke different defaults.
    const identityProps = getPrimaryKeyColumns(change.table, table).map(
      ({ prop }) => prop
    );
    const minimal = minimalPayload(data, [
      ...keepProps,
      ...identityProps,
      ...(prop ? [prop] : []),
      ...keyCols.map(({ prop }) => prop),
    ]);
    await applyUpsert(
      tx,
      table,
      keyCols,
      getPrimaryKeyColumns(change.table, table),
      minimal,
      upsertOpts
    );
  }
}

// ============================================================================
// UTILITY: Authentication
// ============================================================================

// Cached JWKS key set — lazily initialized per Supabase URL
let cachedJwks: ReturnType<typeof createRemoteJWKSet> | null = null;
let cachedJwksUrl: string | null = null;

function getJwks(supabaseUrl: string): ReturnType<typeof createRemoteJWKSet> {
  const jwksUrl = `${supabaseUrl}/auth/v1/.well-known/jwks.json`;
  if (!cachedJwks || cachedJwksUrl !== jwksUrl) {
    cachedJwks = createRemoteJWKSet(new URL(jwksUrl));
    cachedJwksUrl = jwksUrl;
  }
  return cachedJwks;
}

async function verifyJwt(
  request: Request,
  secret: string | undefined,
  supabaseUrl: string
): Promise<SyncIdentity | null> {
  const authHeader = request.headers.get("Authorization");
  if (!authHeader?.startsWith("Bearer ")) {
    debug.log("[AUTH] No Bearer token in Authorization header");
    return null;
  }

  const token = authHeader.split(" ")[1];
  try {
    // Peek at the JWT header to choose verification strategy
    const [headerB64] = token.split(".");
    const headerJson = JSON.parse(
      atob(headerB64.replaceAll("-", "+").replaceAll("_", "/"))
    );
    const algorithm = headerJson.alg;

    let payload: { sub?: string; is_anonymous?: unknown };

    if (algorithm === "HS256") {
      // HS256 (Supabase CLI < 2.75): symmetric secret
      if (!secret) {
        console.error(
          "[AUTH] HS256 token received but SUPABASE_JWT_SECRET is not configured"
        );
        return null;
      }
      debug.log("[AUTH] Using HS256 verification");
      const result = await jwtVerify(token, new TextEncoder().encode(secret));
      payload = result.payload;
    } else {
      // Asymmetric Supabase JWTs (for example RS256/ES256) publish public keys via JWKS.
      debug.log(`[AUTH] Using ${algorithm} verification via JWKS`);
      const result = await jwtVerify(token, getJwks(supabaseUrl));
      payload = result.payload;
    }

    debug.log("[AUTH] JWT verified successfully, user:", payload.sub);
    if (typeof payload.sub !== "string" || !payload.sub.trim()) return null;
    return { userId: payload.sub, anonymous: payload.is_anonymous };
  } catch (e) {
    console.error("[AUTH] JWT verification failed:", e);
    return null;
  }
}

// ============================================================================
// PUSH: Apply Client Changes to Postgres
// ============================================================================

/**
 * Apply a single change (insert/update/delete) to Postgres.
 */
type WriteOutcome =
  | "upsertApplied"
  | "hardDeleteApplied"
  | "softDeleteApplied"
  | "authorizedDeleteAlreadyAbsent"
  | "unknown";
async function applyChange(
  tx: Transaction,
  change: IncomingSyncChange,
  ctx: SyncContext
): Promise<WriteOutcome> {
  // Skip sync infrastructure tables
  if (!isClientSyncChange(change)) {
    debug.log(`[PUSH] Skipping sync infrastructure table: ${change.table}`);
    return "unknown";
  }

  const pushRule = getPushRule(change.table);
  if (pushRule?.denyDelete && change.deleted) {
    console.warn(
      `[PUSH] Refusing DELETE for ${change.table} rowId=${change.rowId}`
    );
    return "unknown";
  }

  const table = getSchemaTables()[change.table];
  if (!table) {
    debug.log(`[PUSH] Unknown table: ${change.table}`);
    return "unknown";
  }

  const t = table;
  if (!t.lastModifiedAt) {
    debug.log(
      `[PUSH] Table ${change.table} has no lastModifiedAt column, skipping`
    );
    return "unknown";
  }

  const upsertKeyCols = getConflictKeyColumns(change.table, t);
  const deleteKeyCols = getPrimaryKeyColumns(change.table, t);
  const data = preparePushData(change, pushRule, ctx);
  const c = TABLE_REGISTRY[change.table]?.rowSync;
  if (c) {
    const owner = snakeToCamel(c.owner);
    if (
      (Object.hasOwn(change.data, owner) &&
        change.data[owner] !== ctx.userId) ||
      (!change.deleted && data[owner] !== ctx.userId)
    )
      throw new Error("Invalid upload owner");
    rowKey(c, change.data, true);
    delete data.oosyncRevision;
    delete data.oosync_revision;
  }

  debug.log(
    `[PUSH] Applying ${change.deleted ? "DELETE" : "UPSERT"} to ${change.table}, rowId: ${change.rowId}`
  );

  if (change.deleted) {
    return applyDelete(
      tx,
      change.table,
      table,
      deleteKeyCols,
      upsertKeyCols,
      ctx.userId,
      change
    );
  } else {
    await applyUpsertWithRetry(
      tx,
      table,
      upsertKeyCols,
      data,
      change,
      pushRule
    );
    return "upsertApplied";
  }
}

async function applyDelete(
  tx: Transaction,
  tableName: string,
  table: DynamicPgTable,
  primaryKeyCols: { col: DrizzleColumn; prop: string }[],
  conflictKeyCols: { col: DrizzleColumn; prop: string }[],
  user: string,
  change: SyncChange
): Promise<WriteOutcome> {
  const changeData = change.data;

  const buildWhere = (cols: { col: DrizzleColumn; prop: string }[]) => {
    const missing: string[] = [];
    const whereConditions = cols.map((pk) => {
      const value = changeData[pk.prop];
      if (value === undefined || value === null) {
        missing.push(pk.prop);
      }
      return eq(pk.col, value);
    });
    return { whereConditions, missing };
  };

  // Only legacy tables may fall back to conflict keys.
  const c = TABLE_REGISTRY[tableName]?.rowSync;
  let { whereConditions, missing } = buildWhere(primaryKeyCols);
  if (!c && missing.length > 0) {
    const fallback = buildWhere(conflictKeyCols);
    if (fallback.missing.length === 0) {
      whereConditions = fallback.whereConditions;
      missing = [];
    }
  }

  if (missing.length > 0) {
    throw new Error(
      `Missing delete key(s) for ${tableName}: ${missing.join(", ")} (rowId=${change.rowId})`
    );
  }

  if (c) whereConditions.push(eq(table[snakeToCamel(c.owner)], user));
  const soft = hasDeletedFlag(tableName);
  const statement = soft
    ? tx
        .update(table)
        .set({ deleted: true, lastModifiedAt: change.lastModifiedAt })
        .where(and(...whereConditions))
    : tx.delete(table).where(and(...whereConditions));
  if (!c) {
    await statement;
    return "unknown";
  }
  const applied = await statement.returning();
  if (applied.length) return soft ? "softDeleteApplied" : "hardDeleteApplied";
  // A zero-row delete fires no row trigger. Serialize this check with capture,
  // including concurrent recreation. Keep hard deletes scoped to the owner.
  await tx.execute(
    pgSql`select 1 from ${pgSql.identifier(c.schema)}.sync_change_log where table_name=${tableName} for update`
  );
  const live = await tx
    .select({ pk: primaryKeyCols[0].col })
    .from(table)
    .where(
      and(
        ...(soft ? buildWhere(primaryKeyCols).whereConditions : whereConditions)
      )
    )
    .limit(1);
  // A surviving own row blocks confirmation. A different owner's hard-delete
  // key must have the same outcome as an absent key, with or without RLS.
  return live.length ? "unknown" : "authorizedDeleteAlreadyAbsent";
}

/**
 * Process all PUSH changes from the client.
 */
async function processPushChanges(
  tx: Transaction,
  ctx: SyncContext,
  changes: IncomingSyncChange[],
  confirmed?: Record<string, boolean>
): Promise<void> {
  debug.log(`[PUSH] Processing ${changes.length} changes from client`);
  for (const change of changes) {
    try {
      // Preserve client write order and finish each row/savepoint before the next write.
      const outcome = await applyChange(tx, change, ctx); // NOSONAR: S9382 - writes may depend on preceding writes.
      if (
        confirmed &&
        Object.hasOwn(confirmed, change.table) &&
        outcome === "unknown"
      )
        confirmed[change.table] = false;
    } catch (e) {
      throw new Error(
        `[PUSH] Failed applying ${change.table} rowId=${change.rowId}: ${formatDbError(e)}`
      );
    }
  }
  debug.log(`[PUSH] Completed processing ${changes.length} changes`);
}

// ============================================================================
// PULL: Gather Changes for Client
// ============================================================================

/**
 * Convert a Postgres row to a SyncChange for the client.
 */
function rowToSyncChange(
  tableName: string,
  rowId: string,
  row: Record<string, unknown>
): SyncChange {
  // Normalize timestamps generically (schema-driven).
  let data = normalizeRowForSync(tableName, row);

  // Convert booleans for SQLite
  data = postgresToSqlite(tableName, data);

  return {
    table: tableName,
    rowId,
    data,
    deleted: !!data.deleted,
    lastModifiedAt:
      toOptionalString(data.lastModifiedAt) ?? new Date(0).toISOString(),
  };
}

// ============================================================================
// PULL: Initial Sync (Full Table Scan)
// ============================================================================

async function fetchTableForInitialSyncPage(
  tx: Transaction,
  tableName: string,
  ctx: SyncContext,
  syncStartedAt: string,
  offset: number,
  limit: number
): Promise<InitialPullPage> {
  const startedAt = Date.now();
  const table = getSchemaTables()[tableName];
  if (!table) return { changes: [], diagnostics: [] };

  const t = table;
  const meta = TABLE_REGISTRY[tableName];
  if (!meta) return { changes: [], diagnostics: [] };

  // Check if table uses RPC for filtering
  const rule = getPullRule(tableName);
  if (rule?.kind === "rpc") {
    // Use RPC to fetch data (handles all filtering server-side)
    const rpcParams = resolveRpcParamsForRule({
      rule,
      ctx,
      lastSyncAt: null,
      pageLimit: RPC_UNBOUNDED_PAGE_LIMIT,
      pageOffset: 0,
    });

    const queryStartedAt = Date.now();
    const rows = await fetchViaRPC(tx, rule.functionName, rpcParams, {
      orderByColumns: getPrimaryKeyOrderColumns(tableName),
      pageLimit: limit,
      pageOffset: offset,
    });
    const queryDurationMs = Date.now() - queryStartedAt;

    debug.log(
      `[PULL:INITIAL] ${tableName} (RPC): fetched ${rows.length} rows via ${rule.functionName}`
    );

    const transformStartedAt = Date.now();
    const changes: SyncChange[] = [];
    for (const row of rows) {
      // Apply adapter transformation: Postgres (snake_case) -> Client (camelCase)
      const transformed = normalizeRowForSync(tableName, row);
      const rowId = extractRowId(tableName, transformed, t);
      changes.push(rowToSyncChange(tableName, rowId, transformed));
    }
    const transformDurationMs = Date.now() - transformStartedAt;
    const totalDurationMs = Date.now() - startedAt;
    const timing = createInitialPageTiming({
      tableName,
      ruleKind: `rpc:${rule.functionName}`,
      offset,
      limit,
      rows: changes.length,
      queryDurationMs,
      transformDurationMs,
      totalDurationMs,
      payloadBytes: estimatePayloadBytes(changes),
    });
    return {
      changes,
      diagnostics: [createInitialPageDiagnostics(timing)],
      timing,
    };
  }

  // Standard SQL-based fetch (non-RPC tables)
  const conditions = buildUserFilter({
    tableName,
    table: t,
    userId: ctx.userId,
    collections: ctx.collections,
  });
  if (conditions === null) {
    debug.log(
      `[PULL:INITIAL] Skipping ${tableName} (no matching rows for user)`
    );
    const timing = createInitialPageTiming({
      tableName,
      ruleKind: "skipped:no-filter-match",
      offset,
      limit,
      rows: 0,
      queryDurationMs: 0,
      transformDurationMs: 0,
      totalDurationMs: Date.now() - startedAt,
      payloadBytes: 0,
    });
    return {
      changes: [],
      diagnostics: [createInitialPageDiagnostics(timing)],
      timing,
    };
  }

  const whereConditions: unknown[] = [...conditions];

  // Make a best-effort snapshot for multi-page initial sync.
  // If the table has lastModifiedAt, only include rows up to syncStartedAt.
  if (t.lastModifiedAt) {
    whereConditions.push(lte(t.lastModifiedAt, syncStartedAt));
  }

  let query = tx.select().from(table);
  if (whereConditions.length > 0) {
    // @ts-expect-error - dynamic where
    query = query.where(and(...whereConditions));
  }

  const queryStartedAt = Date.now();
  const rows = await query.limit(limit).offset(offset);
  const queryDurationMs = Date.now() - queryStartedAt;

  debug.log(
    `[PULL:INITIAL] ${tableName}: fetched page rows=${rows.length} offset=${offset} limit=${limit}`
  );

  const transformStartedAt = Date.now();
  const changes: SyncChange[] = [];
  for (const row of rows) {
    const r = row;
    const rowId = extractRowId(tableName, r, t);
    changes.push(rowToSyncChange(tableName, rowId, r));
  }
  const transformDurationMs = Date.now() - transformStartedAt;
  const totalDurationMs = Date.now() - startedAt;
  const timing = createInitialPageTiming({
    tableName,
    ruleKind: rule?.kind ?? "default",
    offset,
    limit,
    rows: changes.length,
    queryDurationMs,
    transformDurationMs,
    totalDurationMs,
    payloadBytes: estimatePayloadBytes(changes),
  });
  return {
    changes,
    diagnostics: [createInitialPageDiagnostics(timing)],
    timing,
  };
}

async function collectInitialSyncPage(params: {
  tx: Transaction;
  ctx: SyncContext;
  tableName: string;
  syncStartedAt: string;
  offset: number;
  pageSize: number;
  diagnostics: string[];
  timings: InitialPageTiming[];
  timingAggregates: Map<string, InitialTimingAggregate>;
}): Promise<InitialPullPage> {
  const pageStartedAt = Date.now();
  const page = await fetchTableForInitialSyncPage(
    params.tx,
    params.tableName,
    params.ctx,
    params.syncStartedAt,
    params.offset,
    params.pageSize
  );
  const { changes } = page;
  const pageDurationMs = Date.now() - pageStartedAt;
  perfLogDuration(
    params.ctx.perfDebugEnabled,
    params.ctx.perfMinDurationMs,
    pageDurationMs,
    `initial.page relation=${params.tableName} kind=${getRelationKind(params.tableName)} offset=${params.offset} limit=${params.pageSize} rows=${changes.length}`
  );
  if (!params.ctx.diagnosticsEnabled) {
    return page;
  }

  params.diagnostics.push(...page.diagnostics);
  if (page.timing) {
    params.timings.push(page.timing);
    addInitialTimingAggregate(params.timingAggregates, page.timing);
  }
  return page;
}

async function processInitialSyncPaged(
  tx: Transaction,
  ctx: SyncContext,
  syncStartedAtHint: string | undefined,
  pageSizeHint: number | undefined,
  pageCountHint: number | undefined
): Promise<{
  changes: SyncChange[];
  nextCursor?: string;
  syncStartedAt: string;
  diagnostics: string[];
}> {
  const { pageSize, pageCount } = getInitialSyncPageBudget(
    pageSizeHint,
    pageCountHint
  );
  const startState = getInitialSyncStartState({
    initialCursor: ctx.initialCursor,
    syncStartedAtHint,
    now: ctx.now,
  });
  let { tableIndex, offset } = startState;
  const { syncStartedAt } = startState;
  const allChanges: SyncChange[] = [];
  const diagnostics: string[] = [];
  const timings: InitialPageTiming[] = [];
  const timingAggregates = new Map<string, InitialTimingAggregate>();
  let pagesCollected = 0;

  // Advance until we fill the requested page budget or finish all tables.
  while (tableIndex < SYNCABLE_TABLES.length && pagesCollected < pageCount) {
    const tableName = SYNCABLE_TABLES[tableIndex];
    if (ctx.pullTables && !ctx.pullTables.has(tableName)) {
      tableIndex += 1;
      offset = 0;
      continue;
    }
    // The preceding page determines the next table/offset and remaining page budget.
    const pageRequest = collectInitialSyncPage({
      tx,
      ctx,
      tableName,
      syncStartedAt,
      offset,
      pageSize,
      diagnostics,
      timings,
      timingAggregates,
    });
    const page = await pageRequest; // NOSONAR: S9382 - cursor traversal is sequential.
    pagesCollected += 1;
    const { changes } = page;

    if (changes.length === 0) {
      // Either table is empty / skipped OR we've paged past the end.
      // Move to next table.
      tableIndex += 1;
      offset = 0;
      continue;
    }

    const nextOffset = offset + changes.length;
    const isLastPageForTable = changes.length < pageSize;
    allChanges.push(...changes);

    if (isLastPageForTable) {
      tableIndex += 1;
      offset = 0;
      continue;
    }

    offset = nextOffset;
  }

  if (ctx.diagnosticsEnabled) {
    diagnostics.push(...createInitialKindDiagnostics(timingAggregates));
    const topRelations = createInitialRelationTopDiagnostics(timings);
    if (topRelations) {
      diagnostics.push(topRelations);
    }
  }

  return {
    changes: allChanges,
    syncStartedAt,
    nextCursor: await encodeNextInitialSyncCursor(
      { tableIndex, offset },
      syncStartedAt,
      ctx.authUserId,
      ctx.collections,
      getRequiredCollectionNames(ctx.pullTables),
      ctx.cursorSecret
    ),
    diagnostics,
  };
}

// ============================================================================
// PULL: Incremental Sync (Table-Level Change Log)
// ============================================================================

/**
 * Get list of tables that have changed since lastSyncAt.
 * sync_change_log now has ONE ROW PER TABLE (table_name is the primary key).
 */
async function getChangedTables(
  tx: Transaction,
  lastSyncAt: string
): Promise<string[]> {
  const syncChangeLog = getSchemaTables().sync_change_log;
  if (!syncChangeLog) {
    throw new Error("sync_change_log table not found in worker schema");
  }
  const tableNameCol = syncChangeLog.tableName;
  const changedAtCol = syncChangeLog.changedAt;
  if (!tableNameCol || !changedAtCol) {
    throw new Error("sync_change_log is missing required columns");
  }
  const entries = await tx
    .select({
      tableName: tableNameCol,
    })
    .from(syncChangeLog)
    .where(gt(changedAtCol, lastSyncAt));

  const tables = entries.map((entry) => String(entry.tableName));
  debug.log(
    `[PULL:INCR] Tables changed since ${lastSyncAt}: [${tables.join(", ")}]`
  );
  return tables;
}

/**
 * Fetch all rows from a table that have changed since lastSyncAt.
 * Uses the table's last_modified_at column.
 */
async function fetchChangedRowsFromTable(
  tx: Transaction,
  tableName: string,
  lastSyncAt: string,
  ctx: SyncContext
): Promise<SyncChange[]> {
  const table = getSchemaTables()[tableName];
  if (!table) return [];

  const t = table;
  if (!t.lastModifiedAt) {
    debug.log(`[PULL:INCR] ${tableName} has no lastModifiedAt, skipping`);
    return []; // Table doesn't support incremental sync
  }

  // Check if table uses RPC for filtering
  const rule = getPullRule(tableName);
  if (rule?.kind === "rpc") {
    // Use RPC to fetch changed rows (handles all filtering server-side)
    const rpcParams = resolveRpcParamsForRule({
      rule,
      ctx,
      lastSyncAt,
      pageLimit: RPC_UNBOUNDED_PAGE_LIMIT,
      pageOffset: 0,
    });

    const rows = await fetchViaRPC(tx, rule.functionName, rpcParams, {
      orderByColumns: getPrimaryKeyOrderColumns(tableName),
      pageLimit: 1000,
      pageOffset: 0,
    });

    debug.log(
      `[PULL:INCR] ${tableName} (RPC): fetched ${rows.length} changed rows via ${rule.functionName} since ${lastSyncAt}`
    );

    const changes: SyncChange[] = [];
    for (const row of rows) {
      // Apply adapter transformation: Postgres (snake_case) -> Client (camelCase)
      const transformed = normalizeRowForSync(tableName, row);
      const rowId = extractRowId(tableName, transformed, t);
      changes.push(rowToSyncChange(tableName, rowId, transformed));
    }
    return changes;
  }

  // Standard SQL-based incremental sync (non-RPC tables)
  // Build conditions: last_modified_at > lastSyncAt AND user_filter
  const userConditions = buildUserFilter({
    tableName,
    table: t,
    userId: ctx.userId,
    collections: ctx.collections,
  });
  if (userConditions === null) {
    debug.log(`[PULL:INCR] Skipping ${tableName} (no matching rows for user)`);
    return [];
  }

  const timeCondition = gt(t.lastModifiedAt, lastSyncAt);
  const allConditions =
    userConditions.length > 0
      ? // @ts-expect-error - dynamic where conditions with unknown types
        and(timeCondition, ...userConditions)
      : timeCondition;

  const rows = await tx.select().from(table).where(allConditions);
  debug.log(
    `[PULL:INCR] ${tableName}: fetched ${rows.length} changed rows since ${lastSyncAt}`
  );

  // Convert rows to SyncChanges
  const changes: SyncChange[] = [];
  for (const row of rows) {
    const r = row;
    const rowId = extractRowId(tableName, r, t);
    changes.push(rowToSyncChange(tableName, rowId, r));
  }

  return changes;
}

/**
 * Incremental sync: fetch only rows that changed since lastSyncAt.
 * 1. Query sync_change_log for tables with changed_at > lastSyncAt
 * 2. For each changed table, query rows with last_modified_at > lastSyncAt
 */
async function processIncrementalSync(
  tx: Transaction,
  lastSyncAt: string,
  ctx: SyncContext
): Promise<SyncChange[]> {
  debug.log(
    `[PULL:INCR] Starting incremental sync for user ${ctx.userId} since ${lastSyncAt}`
  );
  const changedTables = await getChangedTables(tx, lastSyncAt);

  if (changedTables.length === 0) {
    debug.log(`[PULL:INCR] No tables changed since ${lastSyncAt}`);
    return [];
  }

  const tablesToFetch = changedTables.filter((tableName) => {
    if (!SYNCABLE_TABLES.includes(tableName)) {
      debug.log(`[PULL:INCR] Skipping unknown table: ${tableName}`);
      return false;
    }
    return !ctx.pullTables || ctx.pullTables.has(tableName);
  });
  // Independent reads; Promise.all preserves table order regardless of completion order.
  const changesByTable = await Promise.all(
    tablesToFetch.map((tableName) =>
      fetchChangedRowsFromTable(tx, tableName, lastSyncAt, ctx)
    )
  );
  const allChanges = changesByTable.flat();

  debug.log(
    `[PULL:INCR] Completed incremental sync: ${allChanges.length} total changes`
  );
  return allChanges;
}

// ============================================================================
// MAIN SYNC HANDLER
// ============================================================================

type SyncType = "INITIAL" | "INCREMENTAL";

interface SyncTransactionResult {
  rowSync?: RowSyncResponse;
  responseChanges: SyncChange[];
  nextCursor?: string;
  syncStartedAt?: string;
  diagnostics?: string[];
}

function getCursorSummary(
  cursor: DecodedInitialSyncCursor | undefined
): string {
  if (!cursor) {
    return "cursor=none";
  }

  const collectionNames = Object.keys(cursor.collections ?? {});
  const sortedCollectionNames = sortStrings(collectionNames);
  return `tableIndex=${cursor.tableIndex} offset=${cursor.offset} cursorCollections=${sortedCollectionNames.join(",") || "(none)"}`;
}

function addStartDiagnostics(
  diag: string[],
  payload: SyncRequest,
  syncType: SyncType,
  initialCursor: DecodedInitialSyncCursor | undefined
): void {
  diag.push(
    `[WorkerSyncDiag] type=${syncType} changesIn=${payload.changes.length} lastSyncAt=${payload.lastSyncAt ?? "null"} pageSize=${payload.pageSize ?? "null"} initialPageCount=${payload.initialPageCount ?? "null"} ${getCursorSummary(initialCursor)}`
  );
}

function addResponseDiagnostics(
  diag: string[],
  responseChanges: SyncChange[],
  nextCursor: string | undefined,
  syncStartedAt: string | undefined
): void {
  const tableCounts: Record<string, number> = {};
  for (const change of responseChanges) {
    tableCounts[change.table] = (tableCounts[change.table] ?? 0) + 1;
  }
  const top = Object.entries(tableCounts)
    .sort((a, b) => b[1] - a[1])
    .slice(0, 8)
    .map(([tableName, count]) => `${tableName}:${count}`)
    .join(",");
  diag.push(
    `[WorkerSyncDiag] changesOut=${responseChanges.length} payloadBytes=${estimatePayloadBytes(responseChanges)} nextCursor=${nextCursor ? "yes" : "no"} syncStartedAt=${syncStartedAt ?? "null"} topRelations=${top || "(none)"}`
  );
}

function applyCollectionOverrides(
  collections: Record<string, Set<string>>,
  overrides: SyncRequest["collectionsOverride"]
): void {
  if (!overrides) {
    return;
  }

  for (const [collectionName, values] of Object.entries(overrides)) {
    const asArray = Array.isArray(values) ? values : [];
    collections[collectionName] = new Set(asArray.map(String));
  }
}

function buildRpcParamOverrides(
  overrides: SyncRequest["rpcParamOverrides"]
): Record<string, Record<string, unknown>> | undefined {
  if (!overrides) {
    return undefined;
  }

  return Object.fromEntries(
    Object.entries(overrides).map(([functionName, mapping]) => [
      functionName,
      mapping ?? {},
    ])
  );
}

function buildPullTables(
  pullTables: SyncRequest["pullTables"]
): Set<string> | undefined {
  return pullTables ? new Set(pullTables.map(String)) : undefined;
}

function addRuleCollectionNames(
  rule: PullTableRule | undefined,
  collectionNames: Set<string>
): void {
  if (!rule) {
    return;
  }

  if (rule.kind === "inCollection") {
    collectionNames.add(rule.collection);
    return;
  }

  if (rule.kind === "compound") {
    for (const nestedRule of rule.rules) {
      addRuleCollectionNames(nestedRule, collectionNames);
    }
    return;
  }

  if (rule.kind === "rpc") {
    for (const binding of Object.values(rule.paramMap)) {
      if (binding.source === "collection") {
        collectionNames.add(binding.collection);
      }
    }
  }
}

function getPullTableNames(pullTables: Set<string> | undefined): string[] {
  if (!pullTables) {
    return [...SYNCABLE_TABLES];
  }
  return SYNCABLE_TABLES.filter((tableName) => pullTables.has(tableName));
}

function getRequiredCollectionNames(
  pullTables: Set<string> | undefined
): Set<string> {
  const collectionNames = new Set<string>();
  for (const tableName of getPullTableNames(pullTables)) {
    addRuleCollectionNames(getPullRule(tableName), collectionNames);
  }
  return collectionNames;
}

function cloneCollectionMap(
  collections: Record<string, Set<string>> | undefined
): Record<string, Set<string>> {
  const out: Record<string, Set<string>> = {};
  if (!collections) {
    return out;
  }
  for (const [name, values] of Object.entries(collections)) {
    out[name] = new Set(values);
  }
  return out;
}

function getMissingCollectionNames(
  requiredCollectionNames: ReadonlySet<string>,
  collections: Record<string, Set<string>>,
  overrides: SyncRequest["collectionsOverride"]
): Set<string> {
  const missing = new Set<string>();
  for (const name of requiredCollectionNames) {
    if (overrides && Object.hasOwn(overrides, name)) {
      continue;
    }
    if (!collections[name]) {
      missing.add(name);
    }
  }
  return missing;
}

function logPullTableMode(pullTables: Set<string> | undefined): void {
  if (pullTables) {
    debug.log(
      `[Worker] 🚨 pullTables override received: ${Array.from(pullTables).join(", ")}`
    );
    return;
  }

  debug.log("[Worker] 🚨 No pullTables override - syncing all tables");
}

async function loadCollectionsForSync(params: {
  tx: Transaction;
  authUserId: string;
  payload: SyncRequest;
  requiredCollectionNames: ReadonlySet<string>;
  carriedCollections?: Record<string, Set<string>>;
  perfDebugEnabled: boolean;
  perfMinDurationMs: number;
  diag?: string[];
}): Promise<Record<string, Set<string>>> {
  const collectionsStartedAt = Date.now();
  const collections = cloneCollectionMap(params.carriedCollections);
  const missingCollectionNames = getMissingCollectionNames(
    params.requiredCollectionNames,
    collections,
    params.payload.collectionsOverride
  );
  const loadedCollections = await loadUserCollections({
    tx: params.tx,
    userId: params.authUserId,
    tables: getSchemaTables(),
    collectionNames: missingCollectionNames,
  });
  Object.assign(collections, loadedCollections);
  perfLogDuration(
    params.perfDebugEnabled,
    params.perfMinDurationMs,
    Date.now() - collectionsStartedAt,
    "sync.collections"
  );
  const requiredNames = sortStrings(params.requiredCollectionNames).join(",");
  const carriedNames = sortStrings(
    Object.keys(params.carriedCollections ?? {})
  ).join(",");
  const loadedNames = sortStrings(missingCollectionNames).join(",");
  params.diag?.push(
    `[WorkerSyncDiag] collections loadMs=${Date.now() - collectionsStartedAt} required=${requiredNames || "(none)"} carried=${carriedNames || "(none)"} loaded=${loadedNames || "(none)"}`
  );
  applyCollectionOverrides(collections, params.payload.collectionsOverride);
  if (params.diag && params.payload.collectionsOverride) {
    const overrideKeys = sortStrings(
      Object.keys(params.payload.collectionsOverride)
    ).join(",");
    params.diag.push(
      `[WorkerSyncDiag] collections overrideKeys=${overrideKeys || "(none)"}`
    );
  }
  return collections;
}

async function reloadCollectionsAfterPush(params: {
  ctx: SyncContext;
  tx: Transaction;
  authUserId: string;
  payload: SyncRequest;
  diagnosticsEnabled: boolean;
  diag: string[];
  perfDebugEnabled: boolean;
  perfMinDurationMs: number;
  requiredCollectionNames: ReadonlySet<string>;
}): Promise<void> {
  if (params.payload.changes.length === 0) {
    if (params.diagnosticsEnabled) {
      params.diag.push(
        "[WorkerSyncDiag] collections reuseAfterPush=yes reason=no-changes"
      );
    }
    return;
  }

  params.ctx.collections = await loadCollectionsForSync({
    tx: params.tx,
    authUserId: params.authUserId,
    payload: params.payload,
    requiredCollectionNames: params.requiredCollectionNames,
    perfDebugEnabled: params.perfDebugEnabled,
    perfMinDurationMs: params.perfMinDurationMs,
    diag: params.diagnosticsEnabled ? params.diag : undefined,
  });
}

async function processPullForSync(
  tx: Transaction,
  payload: SyncRequest,
  ctx: SyncContext,
  perfDebugEnabled: boolean,
  perfMinDurationMs: number
): Promise<SyncTransactionResult> {
  const pullStartedAt = Date.now();
  if (payload.lastSyncAt) {
    const responseChanges = await processIncrementalSync(
      tx,
      payload.lastSyncAt,
      ctx
    );
    perfLogDuration(
      perfDebugEnabled,
      perfMinDurationMs,
      Date.now() - pullStartedAt,
      `sync.pull.incremental changesOut=${responseChanges.length}`
    );
    return { responseChanges };
  }

  // Paginate initial sync to avoid oversized payloads / timeouts.
  const page = await processInitialSyncPaged(
    tx,
    ctx,
    payload.syncStartedAt,
    payload.pageSize,
    payload.initialPageCount
  );
  perfLogDuration(
    perfDebugEnabled,
    perfMinDurationMs,
    Date.now() - pullStartedAt,
    `sync.pull.initial pageChanges=${page.changes.length} pageCount=${payload.initialPageCount ?? "default"} nextCursor=${page.nextCursor ? "yes" : "no"}`
  );
  return {
    responseChanges: page.changes,
    nextCursor: page.nextCursor,
    syncStartedAt: page.syncStartedAt,
    diagnostics: page.diagnostics,
  };
}

async function runSyncTransaction(params: {
  tx: Transaction;
  payload: SyncRequest;
  userId: string;
  now: string;
  cursorSecret?: string;
  initialCursor?: DecodedInitialSyncCursor;
  diagnosticsEnabled: boolean;
  perfDebugEnabled: boolean;
  perfMinDurationMs: number;
  syncType: SyncType;
  diag: string[];
}): Promise<SyncTransactionResult> {
  const txStartedAt = Date.now();
  const authUserId = params.userId;
  if (
    Object.keys(params.payload.collectionsOverride ?? {}).some((k) =>
      serverCollections.has(k)
    )
  )
    throw new Error("Cannot override a server collection");
  const rowSync = negotiate(params.payload, TABLE_REGISTRY, SYNCABLE_TABLES);
  const pullTables = rowSync
    ? new Set(
        (params.payload.pullTables ?? SYNCABLE_TABLES).filter(
          (t) => !TABLE_REGISTRY[t]?.rowSync
        )
      )
    : buildPullTables(params.payload.pullTables);
  for (const name of Object.keys(rowSync?.trackedPushConfirmed ?? {})) {
    const c = TABLE_REGISTRY[name].rowSync;
    if (!c || !(await verifyCapture(params.tx, c)))
      throw new Error("Invalid capture for tracked upload");
  }
  const requiredCollectionNames = getRequiredCollectionNames(pullTables);
  const collections = await loadCollectionsForSync({
    tx: params.tx,
    authUserId,
    payload: params.payload,
    requiredCollectionNames,
    carriedCollections: params.initialCursor?.collections,
    perfDebugEnabled: params.perfDebugEnabled,
    perfMinDurationMs: params.perfMinDurationMs,
    diag: params.diagnosticsEnabled ? params.diag : undefined,
  });
  logPullTableMode(pullTables);

  const ctx: SyncContext = {
    userId: authUserId,
    authUserId,
    collections,
    rpcParamOverrides: buildRpcParamOverrides(params.payload.rpcParamOverrides),
    pullTables,
    now: params.now,
    diagnosticsEnabled: params.diagnosticsEnabled,
    perfDebugEnabled: params.perfDebugEnabled,
    perfMinDurationMs: params.perfMinDurationMs,
    cursorSecret: params.cursorSecret,
    initialCursor: params.initialCursor,
  };

  const pushStartedAt = Date.now();
  await processPushChanges(
    params.tx,
    ctx,
    params.payload.changes,
    rowSync?.trackedPushConfirmed
  );
  perfLogDuration(
    params.perfDebugEnabled,
    params.perfMinDurationMs,
    Date.now() - pushStartedAt,
    `sync.push changes=${params.payload.changes.length}`
  );

  if (rowSync)
    await readStreams(
      {
        tx: params.tx,
        user: authUserId,
        payload: params.payload,
        registry: TABLE_REGISTRY,
        secret: params.cursorSecret,
        sign: signCursorPayload,
        maxBytes: pageBytes,
        normalize: rowToSyncChange,
      },
      rowSync
    );

  // Reload collections after push so the pull phase sees any collection/ownership
  // changes written during the push (e.g. newly created rows in collection-backed tables).
  await reloadCollectionsAfterPush({
    ctx,
    tx: params.tx,
    authUserId,
    payload: params.payload,
    diagnosticsEnabled: params.diagnosticsEnabled,
    diag: params.diag,
    perfDebugEnabled: params.perfDebugEnabled,
    perfMinDurationMs: params.perfMinDurationMs,
    requiredCollectionNames,
  });

  const result: SyncTransactionResult =
    rowSync && pullTables?.size === 0
      ? { responseChanges: [] }
      : await processPullForSync(
          params.tx,
          params.payload,
          ctx,
          params.perfDebugEnabled,
          params.perfMinDurationMs
        );

  if (params.diagnosticsEnabled) {
    if (result.diagnostics) {
      params.diag.push(...result.diagnostics);
    }
    addResponseDiagnostics(
      params.diag,
      result.responseChanges,
      result.nextCursor,
      result.syncStartedAt
    );
  }

  // NO GARBAGE COLLECTION NEEDED!
  // sync_change_log now has at most ~20 rows (one per table)
  if (params.diagnosticsEnabled) {
    params.diag.push(
      `[WorkerSyncDiag] transaction totalMs=${Date.now() - txStartedAt}`
    );
  }
  perfLogDuration(
    params.perfDebugEnabled,
    params.perfMinDurationMs,
    Date.now() - txStartedAt,
    `sync.transaction type=${params.syncType}`
  );

  return { ...result, rowSync };
}

async function handleSync(params: {
  db: ReturnType<typeof drizzle>;
  payload: SyncRequest;
  identity: SyncIdentity;
  rlsRole?: string;
  cursorSecret?: string;
  diagnosticsEnabled: boolean;
  perfDebugEnabled: boolean;
  perfMinDurationMs: number;
  initialDiagnostics?: string[];
}): Promise<SyncResponse> {
  const now = new Date().toISOString();
  const diag: string[] = [...(params.initialDiagnostics ?? [])];
  let responseChanges: SyncChange[] = [];
  let nextCursor: string | undefined;
  let syncStartedAt: string | undefined;
  const syncType = params.payload.lastSyncAt ? "INCREMENTAL" : "INITIAL";
  const syncStartedAtMs = Date.now();
  const initialCursor =
    !params.payload.lastSyncAt && params.payload.pullCursor
      ? await decodeCursor(
          params.payload.pullCursor,
          params.identity.userId,
          params.cursorSecret
        )
      : undefined;

  perfLog(
    params.perfDebugEnabled,
    `sync.start type=${syncType} changesIn=${params.payload.changes.length} lastSyncAt=${params.payload.lastSyncAt ?? "null"} pageSize=${params.payload.pageSize ?? "null"} initialPageCount=${params.payload.initialPageCount ?? "null"} hasCursor=${params.payload.pullCursor ? "yes" : "no"}`
  );

  if (params.diagnosticsEnabled) {
    addStartDiagnostics(diag, params.payload, syncType, initialCursor);
  }

  debug.log(
    `[SYNC] === Starting ${syncType} sync for user ${params.identity.userId} ===`
  );
  debug.log(
    `[SYNC] Request: lastSyncAt=${params.payload.lastSyncAt ?? "null"}, changes=${params.payload.changes.length}`
  );

  const rowSync = await params.db.transaction(
    async (tx) => {
      if (params.rlsRole !== undefined) {
        await establishIdentity(tx, params.rlsRole, params.identity);
      }
      const result = await runSyncTransaction({
        tx,
        payload: params.payload,
        userId: params.identity.userId,
        now,
        cursorSecret: params.cursorSecret,
        initialCursor,
        diagnosticsEnabled: params.diagnosticsEnabled,
        perfDebugEnabled: params.perfDebugEnabled,
        perfMinDurationMs: params.perfMinDurationMs,
        syncType,
        diag,
      });
      responseChanges = result.responseChanges;
      nextCursor = result.nextCursor;
      syncStartedAt = result.syncStartedAt;
      return result.rowSync;
    },
    params.payload.rowSync ? { isolationLevel: "read committed" } : undefined
  );

  debug.log(
    `[SYNC] === Completed ${syncType} sync: returning ${responseChanges.length} changes, syncedAt=${now} ===`
  );

  perfLogDuration(
    params.perfDebugEnabled,
    params.perfMinDurationMs,
    Date.now() - syncStartedAtMs,
    `sync.complete type=${syncType} changesOut=${responseChanges.length} total`
  );
  if (params.diagnosticsEnabled) {
    diag.push(`[WorkerSyncDiag] sync totalMs=${Date.now() - syncStartedAtMs}`);
  }

  return {
    changes: responseChanges,
    rowSync,
    syncedAt: now,
    nextCursor,
    syncStartedAt,
    debug: params.diagnosticsEnabled ? diag : undefined,
  };
}

// ============================================================================
// HTTP HANDLER
// ============================================================================

/**
 * Get appropriate CORS headers for the request origin.
 * Allows all origins for backward compatibility and ease of deployment.
 */
function getCorsHeaders(request: Request): Record<string, string> {
  const origin = request.headers.get("Origin") || "*";
  return {
    "Access-Control-Allow-Origin": origin,
    "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
    "Access-Control-Allow-Headers":
      "Content-Type, Authorization, apikey, x-client-info",
    "Access-Control-Allow-Credentials": "true",
    Vary: "Origin",
    "Access-Control-Max-Age": "86400", // 24 hours
  };
}

function jsonResponse(
  data: unknown,
  corsHeaders: Record<string, string>,
  status = 200
): Response {
  return new Response(JSON.stringify(data), {
    status,
    headers: { ...corsHeaders, "Content-Type": "application/json" },
  });
}

function errorResponse(
  message: string,
  corsHeaders: Record<string, string>,
  status = 500
): Response {
  return jsonResponse({ error: message }, corsHeaders, status);
}

interface SyncPostRequestParams {
  request: Request;
  env: Env;
  corsHeaders: Record<string, string>;
  perfDebugEnabled: boolean;
  perfMinDurationMs: number;
  requestStartedAt: number;
}

function isSyncDiagnosticsEnabled(
  env: Env,
  userId: string,
  payload: SyncRequest
): boolean {
  return (
    payload.diagnostics === true &&
    env.SYNC_DIAGNOSTICS === "true" &&
    (!env.SYNC_DIAGNOSTICS_USER_ID || env.SYNC_DIAGNOSTICS_USER_ID === userId)
  );
}

function getCursorSecret(env: Env): string | undefined {
  return env.OOSYNC_CURSOR_SECRET || env.SUPABASE_JWT_SECRET;
}

async function authorizeSyncRequest(
  request: Request,
  env: Env,
  perfDebugEnabled: boolean,
  perfMinDurationMs: number
): Promise<{ identity: SyncIdentity | null; authDurationMs: number }> {
  const authStartedAt = Date.now();
  const identity = await verifyJwt(
    request,
    env.SUPABASE_JWT_SECRET,
    env.SUPABASE_URL
  );
  const authDurationMs = Date.now() - authStartedAt;
  perfLogDuration(
    perfDebugEnabled,
    perfMinDurationMs,
    authDurationMs,
    `http.sync.auth authorized=${identity ? "yes" : "no"}`
  );
  return { identity, authDurationMs };
}

async function parseSyncPayload(
  request: Request,
  perfDebugEnabled: boolean,
  perfMinDurationMs: number
): Promise<{ payload: SyncRequest; payloadParseDurationMs: number }> {
  const payloadStartedAt = Date.now();
  const payload: SyncRequest = await request.json();
  const payloadParseDurationMs = Date.now() - payloadStartedAt;
  perfLogDuration(
    perfDebugEnabled,
    perfMinDurationMs,
    payloadParseDurationMs,
    `http.sync.payload.parse changesIn=${payload.changes.length}`
  );
  return { payload, payloadParseDurationMs };
}

function appendHttpDiagnostics(
  response: SyncResponse,
  dbCloseDurationMs: number | undefined,
  handleSyncStartedAt: number,
  requestStartedAt: number
): void {
  response.debug ??= [];
  response.debug.push(
    `[WorkerSyncDiag] http dbCloseMs=${dbCloseDurationMs ?? "unknown"}`,
    `[WorkerSyncDiag] http handleMs=${Date.now() - handleSyncStartedAt} requestTotalMs=${Date.now() - requestStartedAt} responseBytesApprox=${estimateJsonBytes(response)}`
  );
}

async function runSyncWithDb(params: {
  env: Env;
  payload: SyncRequest;
  identity: SyncIdentity;
  diagnosticsEnabled: boolean;
  perfDebugEnabled: boolean;
  perfMinDurationMs: number;
  requestDiagnostics: string[];
}): Promise<{ response: SyncResponse; dbCloseDurationMs: number | undefined }> {
  const {
    env,
    payload,
    identity,
    diagnosticsEnabled,
    perfDebugEnabled,
    perfMinDurationMs,
    requestDiagnostics,
  } = params;
  debug.log(`[HTTP] Sync request parsed, calling handleSync`);
  const createDbStartedAt = Date.now();
  const { db, close } = createDb(env);
  const dbCreateDurationMs = Date.now() - createDbStartedAt;
  if (diagnosticsEnabled) {
    requestDiagnostics.push(
      `[WorkerSyncDiag] http dbCreateMs=${dbCreateDurationMs}`
    );
  }
  perfLogDuration(
    perfDebugEnabled,
    perfMinDurationMs,
    dbCreateDurationMs,
    "http.sync.db.create"
  );

  let dbCloseDurationMs: number | undefined;
  let response: SyncResponse;
  try {
    response = await handleSync({
      db,
      payload,
      identity,
      rlsRole: env.OOSYNC_RLS_ROLE,
      cursorSecret: getCursorSecret(env),
      diagnosticsEnabled,
      perfDebugEnabled,
      perfMinDurationMs,
      initialDiagnostics: requestDiagnostics,
    });
  } finally {
    const closeStartedAt = Date.now();
    await close();
    dbCloseDurationMs = Date.now() - closeStartedAt;
    perfLogDuration(
      perfDebugEnabled,
      perfMinDurationMs,
      dbCloseDurationMs,
      "http.sync.db.close"
    );
  }
  return { response, dbCloseDurationMs };
}

async function handleSyncPostRequest(
  params: SyncPostRequestParams
): Promise<Response> {
  const {
    request,
    env,
    corsHeaders,
    perfDebugEnabled,
    perfMinDurationMs,
    requestStartedAt,
  } = params;
  debug.log(`[HTTP] POST /api/sync received`);
  perfLog(perfDebugEnabled, "http.sync.request.received");

  const { identity, authDurationMs } = await authorizeSyncRequest(
    request,
    env,
    perfDebugEnabled,
    perfMinDurationMs
  );
  if (!identity) {
    debug.log(`[HTTP] Unauthorized - JWT verification failed`);
    return errorResponse("Unauthorized", corsHeaders, 401);
  }

  const { payload, payloadParseDurationMs } = await parseSyncPayload(
    request,
    perfDebugEnabled,
    perfMinDurationMs
  );
  const diagnosticsEnabled = isSyncDiagnosticsEnabled(
    env,
    identity.userId,
    payload
  );
  const requestDiagnostics = diagnosticsEnabled
    ? [
        `[WorkerSyncDiag] http authMs=${authDurationMs} payloadParseMs=${payloadParseDurationMs}`,
      ]
    : [];

  try {
    const handleSyncStartedAt = Date.now();
    const { response, dbCloseDurationMs } = await runSyncWithDb({
      env,
      payload,
      identity,
      diagnosticsEnabled,
      perfDebugEnabled,
      perfMinDurationMs,
      requestDiagnostics,
    });
    if (diagnosticsEnabled) {
      appendHttpDiagnostics(
        response,
        dbCloseDurationMs,
        handleSyncStartedAt,
        requestStartedAt
      );
    }
    perfLogDuration(
      perfDebugEnabled,
      perfMinDurationMs,
      Date.now() - handleSyncStartedAt,
      "http.sync.handle"
    );
    perfLogDuration(
      perfDebugEnabled,
      perfMinDurationMs,
      Date.now() - requestStartedAt,
      "http.sync.request.total"
    );
    debug.log(`[HTTP] Sync completed successfully`);
    return jsonResponse(response, corsHeaders);
  } catch (error) {
    perfLogDuration(
      perfDebugEnabled,
      perfMinDurationMs,
      Date.now() - requestStartedAt,
      "http.sync.request.failed"
    );
    console.error("[HTTP] Sync error:", error);
    return errorResponse(formatDbError(error), corsHeaders);
  }
}

async function fetch(request: Request, env: Env): Promise<Response> {
  // Initialize debug logging based on environment variable
  setDebugEnabled(env);
  const perfDebugEnabled = env.WORKER_DEBUG_PERF === "true";
  const perfMinDurationMs = parsePerfMinDurationMs(
    env.WORKER_DEBUG_PERF_MIN_MS
  );
  const requestStartedAt = Date.now();

  // Get CORS headers for this request (needed for all responses)
  const corsHeaders = getCorsHeaders(request);

  try {
    const url = new URL(request.url);

    // CORS preflight - handle immediately
    if (request.method === "OPTIONS") {
      return new Response(null, {
        status: 204,
        headers: corsHeaders,
      });
    }

    // Health check
    if (request.method === "GET" && url.pathname === "/health") {
      return new Response("OK", { status: 200, headers: corsHeaders });
    }

    // Sync endpoint
    if (request.method === "POST" && url.pathname === "/api/sync") {
      return await handleSyncPostRequest({
        request,
        env,
        corsHeaders,
        perfDebugEnabled,
        perfMinDurationMs,
        requestStartedAt,
      });
    }

    return new Response("Not Found", { status: 404, headers: corsHeaders });
  } catch (error) {
    console.error("[HTTP] Unhandled error:", error);
    return errorResponse("Internal Server Error", corsHeaders);
  }
}
