/**
 * Build the Worker's schema adapters from consumer tables and sync policy.
 * Translate column names and values, resolve the caller's visible rows and
 * apply the configured write rules for each table.
 */

import { and, eq, inArray, isNull, or } from "drizzle-orm";
import type {
  PgQueryResultHKT,
  PgTable,
  PgTransaction,
  TableConfig,
} from "drizzle-orm/pg-core";

export type WorkerTransaction = PgTransaction<
  PgQueryResultHKT,
  Record<string, unknown>,
  Record<string, never>
>;
// PgTable<TableConfig> accepts tables from any schema (public, cubefsrs, etc.).
// Record<string, any> is needed so column lookups (table[colName]) are accepted
// by Drizzle's eq/inArray/etc. functions at the call site. The 'any' index
// signature supersedes PgTable's internal typed properties, giving dynamic access.
// biome-ignore lint/suspicious/noExplicitAny: intentional — dynamic Drizzle column access requires any index signature
export type DynamicPgTable = PgTable<TableConfig> & Record<string, any>;
export type SchemaTables = Record<string, DynamicPgTable | undefined>;
type FilterCondition = ReturnType<typeof eq>;

export function snakeToCamel(snake: string): string {
  return snake.replace(/_([a-z0-9])/g, (_, c: string) => c.toUpperCase());
}

export function normalizeDatetimeFields(
  row: Record<string, unknown>,
  fields: string[]
): Record<string, unknown> {
  const normalized = { ...row };
  for (const field of fields) {
    const value = normalized[field];
    if (typeof value !== "string") continue;
    let result = value.includes(" ") ? value.replace(" ", "T") : value;
    // Check if already has timezone: Z or +/-HH:MM or +/-HHMM or +/-HH
    if (/Z$/i.test(result) || /[+-]\d{2}(:?\d{2})?$/.test(result)) {
      normalized[field] = result;
      continue;
    }
    if (/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}/.test(result)) {
      result = `${result}Z`;
    }
    normalized[field] = result;
  }
  return normalized;
}

export interface TableMetaCore {
  rowSync?: import("../../src/shared/row-sync").RowContract;
  primaryKey: string | string[];
  uniqueKeys: string[] | null;
  timestamps: string[];
  booleanColumns: string[];
  supportsIncremental: boolean;
  hasDeletedFlag: boolean;
  /** Optional relation kind for diagnostics; consumers may sync tables or views. */
  relationKind?: string;
}

export interface SyncSchemaDeps {
  /** The list of syncable tables (Postgres snake_case names). */
  syncableTables: readonly string[];
  /** Table metadata (keys/booleans/timestamps) keyed by table name. */
  tableRegistryCore: Record<string, TableMetaCore>;
  /** Worker-only, app-specific rules/config blob. */
  workerSyncConfig: unknown;
  /** Drizzle schema tables (camelCase, worker runtime). */
  schemaTables?: SchemaTables;
}

export type TableMeta = TableMetaCore;

// ==============================
// Worker config (opaque)
// ==============================

type NumericKind = "int" | "float";

export interface IWorkerCollectionConfig {
  serverOnly?: boolean;
  table: string;
  idColumn: string;
  ownerColumn: string;
}

export type RpcParamBinding =
  | { source: "authUserId" }
  | { source: "collection"; collection: string }
  | { source: "lastSyncAt" }
  | { source: "pageLimit" }
  | { source: "pageOffset" }
  | { source: "literal"; value: unknown }
  | { source: "requestOverride"; key?: string };

export type PullTableRule =
  | { kind: "eqUserId"; column: string }
  | { kind: "orNullEqUserId"; column: string }
  | { kind: "inCollection"; column: string; collection: string }
  | {
      kind: "rpc";
      functionName: string;
      paramMap: Record<string, RpcParamBinding>;
    }
  | { kind: "compound"; rules: PullTableRule[]; operator?: "and" | "or" }
  | { kind: "publicOnly"; column: string }
  | { kind: "orEqUserIdOrTrue"; column: string; orColumn: string };

/** Columns controlling declarative read access must not become editable keys. */
export function pullRuleProtectedProps(
  rule: PullTableRule | undefined
): string[] {
  if (!rule || rule.kind === "rpc") return [];
  if (rule.kind === "compound")
    return rule.rules.flatMap(pullRuleProtectedProps);
  const columns =
    rule.kind === "orEqUserIdOrTrue"
      ? [rule.column, rule.orColumn]
      : [rule.column];
  return columns.map(snakeToCamel);
}

export interface IPullConfig {
  tableRules?: Record<string, PullTableRule>;
}

export interface IPushSanitizeRule {
  ensureSyncProps?: boolean;
  coerceNumericProps?: Array<{ prop: string; kind: NumericKind }>;
  nullIfEmptyStringProps?: string[];
}

export interface IPushUpsertRule {
  /** Explicitly editable natural-key properties; never include ownership fields. */
  mutableNaturalKeyProps?: string[];
  omitSetProps?: string[];
  retryMinimalPayloadKeepProps?: string[];
  /** SQLSTATE codes (e.g. "23505") that trigger a minimal-payload retry. */
  retryOnSqlStates?: string[];
  /** Constraint names that trigger a minimal-payload retry. */
  retryOnConstraints?: string[];
}

export interface IPushTableRule {
  denyDelete?: boolean;
  /** Payload properties that must be set to authenticated user id before push. */
  bindAuthUserIdProps?: string[];
  upsert?: IPushUpsertRule;
  sanitize?: IPushSanitizeRule;
}

export interface IPushConfig {
  tableRules?: Record<string, IPushTableRule>;
}

export interface IWorkerSyncConfig {
  maxTrackedPageBytes?: number;
  collections?: Record<string, IWorkerCollectionConfig>;
  pull?: IPullConfig;
  push?: IPushConfig;
}

export function createSyncSchema(deps: SyncSchemaDeps) {
  const SYNCABLE_TABLES = deps.syncableTables;
  const TABLE_REGISTRY: Record<string, TableMeta> = deps.tableRegistryCore;

  function getPrimaryKey(tableName: string): string | string[] {
    const meta = TABLE_REGISTRY[tableName];
    if (!meta) throw new Error(`Unknown table: ${tableName}`);
    return meta.primaryKey;
  }

  function getConflictTarget(tableName: string): string[] {
    const meta = TABLE_REGISTRY[tableName];
    if (!meta) throw new Error(`Unknown table: ${tableName}`);
    if (meta.uniqueKeys) return meta.uniqueKeys;
    return Array.isArray(meta.primaryKey) ? meta.primaryKey : [meta.primaryKey];
  }

  function getBooleanColumns(tableName: string): string[] {
    const meta = TABLE_REGISTRY[tableName];
    return meta?.booleanColumns ?? [];
  }

  function hasDeletedFlag(tableName: string): boolean {
    const meta = TABLE_REGISTRY[tableName];
    return meta?.hasDeletedFlag ?? false;
  }

  function getTimestampColumns(tableName: string): string[] {
    const meta = TABLE_REGISTRY[tableName];
    return meta?.timestamps ?? [];
  }

  function getWorkerConfig(): IWorkerSyncConfig {
    return deps.workerSyncConfig as IWorkerSyncConfig;
  }

  function getPullRule(tableName: string): PullTableRule | undefined {
    return getWorkerConfig().pull?.tableRules?.[tableName];
  }

  function getPushRule(tableName: string): IPushTableRule | undefined {
    return getWorkerConfig().push?.tableRules?.[tableName];
  }

  async function loadUserCollections(params: {
    tx: WorkerTransaction;
    userId: string;
    tables: SchemaTables;
    collectionNames?: ReadonlySet<string>;
  }): Promise<Record<string, Set<string>>> {
    const collections = getWorkerConfig().collections ?? {};
    const result: Record<string, Set<string>> = {};

    // Collections are independent reads on the same transaction. Await all
    // selected queries before exposing the completed collection map.
    await Promise.all(
      Object.entries(collections).map(async ([name, cfg]) => {
        if (params.collectionNames && !params.collectionNames.has(name)) {
          return;
        }

        const table = params.tables[cfg.table];
        if (!table) {
          result[name] = new Set();
          return;
        }

        const idProp = snakeToCamel(cfg.idColumn);
        const ownerProp = snakeToCamel(cfg.ownerColumn);
        const idCol = table[idProp];
        const ownerCol = table[ownerProp];
        if (!idCol || !ownerCol) {
          result[name] = new Set();
          return;
        }

        // eslint-disable-next-line @typescript-eslint/no-unsafe-argument
        const rows = await params.tx
          // eslint-disable-next-line @typescript-eslint/no-unsafe-argument
          .select({ id: idCol })
          // eslint-disable-next-line @typescript-eslint/no-unsafe-argument
          .from(table)
          // eslint-disable-next-line @typescript-eslint/no-unsafe-argument
          .where(eq(ownerCol, params.userId));

        result[name] = new Set(rows.map((row) => String(row.id)));
      })
    );

    return result;
  }

  /** Evaluate a compound pull rule (AND/OR combination of nested rules). */
  function evaluateCompoundRule(
    rule: Extract<PullTableRule, { kind: "compound" }>,
    params: Parameters<typeof applyPullRule>[1]
  ): FilterCondition[] | null {
    const nestedConditions: FilterCondition[] = [];

    for (const nestedRule of rule.rules) {
      const result = applyPullRule(nestedRule, params);
      if (result !== null && result.length > 0) {
        nestedConditions.push(...result);
      } else if (rule.operator === "and") {
        // For AND: if any nested rule returns null/empty, entire compound fails
        return null;
      }
    }

    if (nestedConditions.length === 0) return null;
    if (nestedConditions.length === 1) return nestedConditions;

    // Combine nested conditions with AND or OR (default: OR)
    const operator = rule.operator || "or";
    const combiner = operator === "and" ? and : or;
    const combinedCondition = combiner(...nestedConditions);
    return combinedCondition ? [combinedCondition] : null;
  }

  /** Simple (non-compound, non-RPC) pull rules keyed by kind. */
  const SIMPLE_PULL_RULES: Record<
    string,
    (
      col: DynamicPgTable[string],
      params: Parameters<typeof applyPullRule>[1],
      extra: Record<string, string>
    ) => FilterCondition[] | null
  > = {
    eqUserId: (col, params) => [eq(col, params.userId)],
    orNullEqUserId: (col, params) => {
      const condition = or(isNull(col), eq(col, params.userId));
      return condition ? [condition] : [];
    },
    inCollection: (col, params, extra) => {
      const ids = params.collections[extra.collection];
      const arr = ids ? Array.from(ids) : [];
      if (arr.length === 0) return null;
      return [inArray(col, arr)];
    },
    orEqUserIdOrTrue: (col, params, extra) => {
      const orProp = snakeToCamel(extra.orColumn);
      const orCol = params.table[orProp];
      if (!orCol) return [];
      const condition = or(eq(col, params.userId), eq(orCol, true));
      return condition ? [condition] : [];
    },
    publicOnly: (col) => [isNull(col)],
  };

  function applyPullRule(
    rule: PullTableRule,
    params: {
      tableName: string;
      table: DynamicPgTable;
      userId: string;
      collections: Record<string, Set<string>>;
    }
  ): FilterCondition[] | null {
    // RPC rules handle all filtering server-side (no WHERE clause needed)
    if (rule.kind === "rpc") {
      return [];
    }

    // Compound rule: delegate to helper
    if (rule.kind === "compound") {
      return evaluateCompoundRule(rule, params);
    }

    // Simple rules: resolve column, then dispatch by kind
    const prop = snakeToCamel(rule.column);
    const col = params.table[prop];
    if (!col) return [];

    const handler = SIMPLE_PULL_RULES[rule.kind];
    if (handler) {
      // Each simple rule variant carries its extra properties directly on the rule object
      // (e.g. `collection` for inCollection, `orColumn` for orEqUserIdOrTrue).
      const extras = rule as Record<string, string>;
      return handler(col, params, extras);
    }

    return [];
  }

  function buildUserFilter(params: {
    tableName: string;
    table: DynamicPgTable;
    userId: string;
    collections: Record<string, Set<string>>;
  }): FilterCondition[] | null {
    const rule = getPullRule(params.tableName);
    if (rule) {
      return applyPullRule(rule, params);
    }

    // Heuristic fallback (schema-agnostic conventions).
    const conditions: FilterCondition[] = [];

    if (params.table.userId) {
      conditions.push(eq(params.table.userId, params.userId));
    } else if (params.table.userRef) {
      conditions.push(eq(params.table.userRef, params.userId));
    } else if (params.table.privateFor) {
      const condition = or(
        isNull(params.table.privateFor),
        eq(params.table.privateFor, params.userId)
      );
      if (condition) {
        conditions.push(condition);
      }
    } else if (params.table.privateToUser) {
      const condition = or(
        isNull(params.table.privateToUser),
        eq(params.table.privateToUser, params.userId)
      );
      if (condition) {
        conditions.push(condition);
      }
    }

    return conditions;
  }

  function normalizeRowForSync(
    tableName: string,
    row: Record<string, unknown>
  ): Record<string, unknown> {
    // Transform ALL column names from snake_case to camelCase (RPC returns Postgres snake_case)
    const normalized: Record<string, unknown> = {};
    for (const [key, value] of Object.entries(row)) {
      const camelKey = snakeToCamel(key);
      normalized[camelKey] = value;
    }

    // Then normalize timestamp fields
    const timestampsSnake = getTimestampColumns(tableName);
    if (timestampsSnake.length === 0) return normalized;
    const props = timestampsSnake.map(snakeToCamel);
    return normalizeDatetimeFields(normalized, props);
  }

  function minimalPayload(
    data: Record<string, unknown>,
    keep: string[]
  ): Record<string, unknown> {
    const result: Record<string, unknown> = {};
    for (const k of keep) {
      if (k in data) result[k] = data[k];
    }
    return result;
  }

  /** Ensure sync metadata props (lastModifiedAt, syncVersion) are present. */
  function applySyncPropsSanitize(
    result: Record<string, unknown>,
    changed: string[],
    changeLastModifiedAt: string
  ): void {
    if (
      typeof result.lastModifiedAt !== "string" ||
      result.lastModifiedAt === ""
    ) {
      result.lastModifiedAt = changeLastModifiedAt;
      changed.push("lastModifiedAt");
    }
    if (
      typeof result.syncVersion !== "number" &&
      !(
        typeof result.syncVersion === "string" &&
        result.syncVersion.trim() !== ""
      )
    ) {
      result.syncVersion = 1;
      changed.push("syncVersion");
    }
  }

  /** Coerce a single string value to number (or null if invalid). Returns true if changed. */
  function coerceNumericString(
    result: Record<string, unknown>,
    prop: string,
    trimmed: string,
    kind: NumericKind
  ): boolean {
    if (trimmed === "") {
      result[prop] = null;
      return true;
    }
    const parsed =
      kind === "int" ? Number.parseInt(trimmed, 10) : Number(trimmed);
    if (!Number.isFinite(parsed)) {
      result[prop] = null;
      return true;
    }
    result[prop] = kind === "int" ? Math.trunc(parsed) : parsed;
    return true;
  }

  /** Coerce numeric-like string values (and non-finite numbers) to proper numbers or null. */
  function applyNumericCoercion(
    result: Record<string, unknown>,
    changed: string[],
    fields: Array<{ prop: string; kind: NumericKind }>
  ): void {
    for (const field of fields) {
      const value = result[field.prop];
      if (typeof value === "string") {
        if (coerceNumericString(result, field.prop, value.trim(), field.kind)) {
          changed.push(field.prop);
        }
      } else if (typeof value === "number" && !Number.isFinite(value)) {
        result[field.prop] = null;
        changed.push(field.prop);
      }
    }
  }

  /** Replace empty-string values with null for configured props. */
  function applyNullIfEmptyString(
    result: Record<string, unknown>,
    changed: string[],
    props: readonly string[]
  ): void {
    for (const prop of props) {
      const value = result[prop];
      if (typeof value === "string" && value.trim() === "") {
        result[prop] = null;
        changed.push(prop);
      }
    }
  }

  function sanitizeForPush(params: {
    tableName: string;
    changeLastModifiedAt: string;
    data: Record<string, unknown>;
  }): { data: Record<string, unknown>; changed: string[] } {
    const rule = getPushRule(params.tableName);
    const sanitize = rule?.sanitize;
    if (!sanitize) return { data: params.data, changed: [] };

    const changed: string[] = [];
    const result: Record<string, unknown> = { ...params.data };

    if (sanitize.ensureSyncProps) {
      applySyncPropsSanitize(result, changed, params.changeLastModifiedAt);
    }

    if (sanitize.coerceNumericProps) {
      applyNumericCoercion(result, changed, sanitize.coerceNumericProps);
    }

    if (sanitize.nullIfEmptyStringProps) {
      applyNullIfEmptyString(result, changed, sanitize.nullIfEmptyStringProps);
    }

    return { data: result, changed };
  }

  return {
    SYNCABLE_TABLES,
    TABLE_REGISTRY,
    getPrimaryKey,
    getConflictTarget,
    getBooleanColumns,
    hasDeletedFlag,
    getTimestampColumns,
    getPullRule,
    getPushRule,
    loadUserCollections,
    buildUserFilter,
    normalizeDatetimeFields,
    normalizeRowForSync,
    snakeToCamel,
    minimalPayload,
    sanitizeForPush,
  };
}
