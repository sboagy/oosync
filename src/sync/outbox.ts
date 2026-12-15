/**
 * Manage local edits waiting in SQLite's trigger-populated sync_push_queue.
 * Read queued operations and current rows for upload, identify keys that still
 * need protection during downloads, and record upload outcomes or retries.
 */

import { and, asc, eq, getTableColumns, inArray, sql } from "drizzle-orm";
import type { AnySQLiteTable } from "drizzle-orm/sqlite-core";
import { rowKey } from "../shared/row-keys";
import type { RowContract } from "../shared/row-sync";
import { getPrimaryKey } from "../shared/table-meta";
import { toCamelCase } from "./casing";
import {
  getSyncRuntime,
  type SqliteDatabase,
  type SqliteRawDatabase,
  type SyncableTableName,
  type SyncPushQueueTable,
} from "./runtime-context";

function getRuntime() {
  const runtime = getSyncRuntime();
  const { schema, syncPushQueue, localSchema } = runtime;
  const { tableToSchemaKey } = schema;
  return {
    runtime,
    schema,
    tableRegistry: schema.tableRegistry,
    syncPushQueue,
    localSchema,
    tableToSchemaKey,
  } as const;
}

function getSyncPushQueueTable(): SyncPushQueueTable {
  return getRuntime().syncPushQueue;
}

function getDrizzleTableFromSchema(
  tableName: string
): AnySQLiteTable | undefined {
  const { localSchema, tableToSchemaKey } = getRuntime();
  const schemaKey = tableToSchemaKey[tableName];
  if (!schemaKey) return undefined;
  return (localSchema as Record<string, AnySQLiteTable>)[schemaKey];
}

function hasDrizzleColumn(tableName: string, columnName: string): boolean {
  const table = getDrizzleTableFromSchema(tableName);
  if (!table) return false;
  return Object.values(getTableColumns(table)).some(
    (column) => column.name === columnName
  );
}

function randomHexId(bytesLength = 16): string {
  const bytes = new Uint8Array(bytesLength);
  globalThis.crypto.getRandomValues(bytes);
  return Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
}

/**
 * Outbox item status
 */
export type OutboxStatus = "pending" | "in_progress" | "completed" | "failed";

/**
 * Outbox item from the sync_push_queue table
 */
export interface OutboxItem {
  id: string;
  tableName: string;
  rowId: string;
  operation: string;
  status: string;
  changedAt: string;
  syncedAt: string | null;
  attempts: number;
  lastError: string | null;
}

/**
 * Get pending outbox items for sync
 *
 * @param db - SQLite database instance
 * @param limit - Maximum number of items to return
 * @returns Array of pending outbox items ordered by changedAt
 */
export async function getPendingOutboxItems(
  db: SqliteDatabase,
  limit = 100,
  offset = 0
): Promise<OutboxItem[]> {
  const queue = getSyncPushQueueTable();
  const query = db
    .select()
    .from(queue)
    .where(eq(queue.status, "pending"))
    .orderBy(asc(queue.changedAt), sql.raw("rowid"))
    .limit(limit);
  const items = await (offset ? query.offset(offset) : query);

  return items as OutboxItem[];
}

function isSyncableTableName(value: string): value is SyncableTableName {
  const { tableRegistry } = getRuntime();
  return value in tableRegistry;
}

function buildCompositeRowId(
  primaryKey: string[],
  row: Record<string, unknown>
): string {
  const obj: Record<string, unknown> = {};
  for (const key of primaryKey) {
    obj[key] = row[key];
  }
  return JSON.stringify(obj);
}

/**
 * Backfill outbox entries for rows that may have been written while triggers were suppressed.
 *
 * Why this exists:
 * During syncDown, the engine suppresses triggers to prevent remote changes from
 * re-entering the outbox. If the user writes local data during that window, those
 * writes won't be captured by triggers and will never be pushed.
 *
 * This must remain generic (no per-table hacks).
 */
export async function backfillOutboxForTable(
  db: SqliteDatabase,
  tableName: SyncableTableName,
  sinceIso: string,
  deviceId?: string
): Promise<number> {
  const { tableRegistry } = getRuntime();
  const queue = getSyncPushQueueTable();
  const meta = tableRegistry[tableName];
  if (!meta?.supportsIncremental) {
    return 0;
  }

  const lastModifiedCol = "last_modified_at";
  if (!meta.timestamps.includes(lastModifiedCol)) {
    return 0;
  }

  const primaryKey = getPrimaryKey(tableRegistry, tableName);
  const pkCols = Array.isArray(primaryKey) ? primaryKey : [primaryKey];
  const selectCols = pkCols.map((c) => `"${c}"`).join(", ");

  // NOTE: Avoid drizzle tagged-template `sql\`...\`` here.
  // The typescript SQL tagged-template plugin does not understand `sql.raw(...)`
  // and treats interpolations as `$1/$2/...` params, which makes `FROM $2` invalid.
  // This query only uses vetted identifiers (SyncableTableName + known column) and
  // a guarded ISO timestamp.
  if (sinceIso.includes("'")) {
    throw new Error("Invalid sinceIso: unexpected quote");
  }

  if (deviceId?.includes("'")) {
    throw new Error("Invalid deviceId: unexpected quote");
  }

  // When applying remote changes during syncDown, we suppress triggers. Any rows written in
  // that window will have their remote device_id (or null). We only want to backfill rows
  // written by THIS device while triggers were suppressed (e.g., user edits).
  const hasDeviceIdColumn = hasDrizzleColumn(tableName, "device_id");
  if (deviceId && !hasDeviceIdColumn) {
    return 0;
  }

  const deviceClause = deviceId ? ` AND "device_id" = '${deviceId}'` : "";

  const query = sql.raw(
    `SELECT ${selectCols} FROM "${tableName}" WHERE "${lastModifiedCol}" >= '${sinceIso}'${deviceClause}`
  );

  const rows = db.all<Record<string, string | number | null>>(query);
  if (rows.length === 0) return 0;

  const rowIds = rows
    .map((row) => {
      if (Array.isArray(primaryKey)) {
        return buildCompositeRowId([...primaryKey], row);
      }
      if (typeof primaryKey === "string") {
        const value = row[primaryKey];
        return value === undefined || value === null ? "" : String(value);
      }
      return "";
    })
    .filter((id) => id.length > 0);

  if (rowIds.length === 0) return 0;

  const existing = await db
    .select({ rowId: queue.rowId })
    .from(queue)
    .where(and(eq(queue.tableName, tableName), inArray(queue.rowId, rowIds)));

  const existingIds = new Set(existing.map((e) => e.rowId));
  const missingIds = rowIds.filter((id) => !existingIds.has(id));
  if (missingIds.length === 0) return 0;

  const nowIso = new Date().toISOString();
  await db.insert(queue).values(
    missingIds.map((rowId) => ({
      id: randomHexId(),
      tableName,
      rowId,
      operation: "UPDATE",
      status: "pending",
      changedAt: nowIso,
      attempts: 0,
      lastError: null,
      syncedAt: null,
    }))
  );

  return missingIds.length;
}

export async function backfillOutboxSince(
  db: SqliteDatabase,
  sinceIso: string,
  tableNames?: string[],
  deviceId?: string
): Promise<number> {
  const { tableRegistry } = getRuntime();
  const targets: SyncableTableName[] = (
    tableNames ?? Object.keys(tableRegistry)
  )
    .filter(isSyncableTableName)
    .filter((t) => tableRegistry[t]?.supportsIncremental);

  let total = 0;
  for (const tableName of targets) {
    total += await backfillOutboxForTable(db, tableName, sinceIso, deviceId);
  }
  return total;
}

/**
 * Mark an outbox item as in progress
 *
 * @param db - SQLite database instance
 * @param id - Outbox item ID
 */
export async function markOutboxInProgress(
  db: SqliteDatabase,
  id: string
): Promise<void> {
  const queue = getSyncPushQueueTable();
  await db.update(queue).set({ status: "in_progress" }).where(eq(queue.id, id));
}

/**
 * Mark an outbox item as completed (synced successfully)
 * We delete it from the outbox to keep the table small.
 *
 * @param db - SQLite database instance
 * @param id - Outbox item ID
 */
export async function markOutboxCompleted(
  db: SqliteDatabase,
  id: string
): Promise<void> {
  const queue = getSyncPushQueueTable();
  await db.delete(queue).where(eq(queue.id, id));
}

/**
 * Mark an outbox item as failed (for retry)
 * Sets status back to pending for retry, increments attempts, stores error.
 *
 * @param db - SQLite database instance
 * @param id - Outbox item ID
 * @param errorMessage - Error message to store
 */
export async function markOutboxFailed(
  db: SqliteDatabase,
  id: string,
  errorMessage: string,
  currentAttempts: number
): Promise<void> {
  const queue = getSyncPushQueueTable();
  await db
    .update(queue)
    .set({
      status: "pending", // Back to pending for retry
      attempts: currentAttempts + 1,
      lastError: errorMessage,
    })
    .where(eq(queue.id, id));
}

/**
 * Mark an outbox item as permanently failed (no more retries)
 *
 * @param db - SQLite database instance
 * @param id - Outbox item ID
 * @param errorMessage - Error message to store
 */
export async function markOutboxPermanentlyFailed(
  db: SqliteDatabase,
  id: string,
  errorMessage: string
): Promise<void> {
  const queue = getSyncPushQueueTable();
  await db
    .update(queue)
    .set({
      status: "failed",
      lastError: errorMessage,
      syncedAt: new Date().toISOString(),
    })
    .where(eq(queue.id, id));
}

/**
 * Get failed outbox items
 *
 * @param db - SQLite database instance
 * @param limit - Maximum number of items to return
 * @returns Array of failed outbox items ordered by changedAt desc
 */
export async function getFailedOutboxItems(
  db: SqliteDatabase,
  limit = 100
): Promise<OutboxItem[]> {
  const { desc } = await import("drizzle-orm");
  const queue = getSyncPushQueueTable();
  const items = await db
    .select()
    .from(queue)
    .where(eq(queue.status, "failed"))
    .orderBy(desc(queue.changedAt))
    .limit(limit);

  return items as OutboxItem[];
}

/**
 * Reset a failed outbox item for retry
 *
 * @param db - SQLite database instance
 * @param id - Outbox item ID
 */
export async function retryOutboxItem(
  db: SqliteDatabase,
  id: string
): Promise<void> {
  const queue = getSyncPushQueueTable();
  await db
    .update(queue)
    .set({
      status: "pending",
      lastError: null,
    })
    .where(eq(queue.id, id));
}

/**
 * Get outbox statistics
 *
 * @param db - SQLite database instance
 * @returns Object with pending, in_progress, failed, and total counts
 */
export async function getOutboxStats(db: SqliteDatabase): Promise<{
  pending: number;
  inProgress: number;
  failed: number;
  total: number;
}> {
  // IMPORTANT: Don't fetch all outbox rows into JS.
  // The outbox can grow large (especially when offline), and selecting all rows
  // will allocate a huge array and can crash the tab.
  // Also keep this to a single SQL statement to minimize raw SQLite statement churn.
  const rows = db.all(sql`
    SELECT
      SUM(CASE WHEN status = 'pending' THEN 1 ELSE 0 END) AS pending,
      SUM(CASE WHEN status = 'in_progress' THEN 1 ELSE 0 END) AS in_progress,
      SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) AS failed,
      COUNT(*) AS total
    FROM sync_push_queue
  `);

  const row = (
    rows as Array<{
      pending: unknown;
      in_progress: unknown;
      failed: unknown;
      total: unknown;
    }>
  )[0];

  const pending = Number(row?.pending ?? 0);
  const inProgress = Number(row?.in_progress ?? 0);
  const failed = Number(row?.failed ?? 0);
  const total = Number(row?.total ?? 0);

  return { pending, inProgress, failed, total };
}

/**
 * Parse row ID from outbox entry.
 * Simple IDs are returned as-is, composite keys are parsed from JSON.
 *
 * @param rowId - Row ID string (simple or JSON-encoded composite)
 * @returns Parsed row ID (string or object)
 */
export function parseRowId(rowId: string): string | Record<string, unknown> {
  if (rowId.startsWith("{")) {
    try {
      return JSON.parse(rowId);
    } catch {
      // If parse fails, return as-is
      return rowId;
    }
  }
  return rowId;
}

/**
 * Clear completed/failed items older than a threshold
 * Useful for cleanup of the outbox table.
 *
 * @param db - SQLite database instance
 * @param olderThanMs - Clear items older than this many milliseconds
 */
export async function clearOldOutboxItems(
  db: SqliteDatabase,
  olderThanMs: number = 7 * 24 * 60 * 60 * 1000, // 7 days default
  protectedTables?: readonly string[] | null
): Promise<void> {
  const queue = getSyncPushQueueTable();
  if (protectedTables === null) return;
  const cutoff = new Date(Date.now() - olderThanMs).toISOString();

  // Get failed items older than cutoff and delete them
  const failedItems = await db
    .select({ id: queue.id })
    .from(queue)
    .where(eq(queue.status, "failed"));

  for (const item of failedItems) {
    // Check timestamp manually since Drizzle lt() can be tricky with strings
    const fullItem = await db
      .select()
      .from(queue)
      .where(eq(queue.id, item.id))
      .limit(1);
    if (
      fullItem[0] &&
      !protectedTables?.includes(fullItem[0].tableName) &&
      fullItem[0].changedAt < cutoff
    ) {
      await db
        .delete(queue)
        .where(
          and(
            eq(queue.id, item.id),
            eq(queue.status, "failed"),
            eq(queue.tableName, fullItem[0].tableName),
            eq(queue.changedAt, fullItem[0].changedAt)
          )
        );
    }
  }
}

/**
 * Clear ALL items from sync push queue
 *
 * Used at login to clear stale queue items from previous sessions.
 * The data will be synced down fresh from Supabase, so stale queue items
 * would cause errors when trying to upload outdated data.
 *
 * @param db - SQLite database instance
 */
export async function clearSyncOutbox(db: SqliteDatabase): Promise<void> {
  const queue = getSyncPushQueueTable();
  await db.delete(queue);
}

// eslint-disable-next-line @typescript-eslint/no-explicit-any
type AnyDrizzleTable = AnySQLiteTable;

/**
 * Get the Drizzle table object for a table name.
 *
 * @param tableName - Table name (snake_case)
 * @returns Drizzle table object or undefined if not found
 */
export function getDrizzleTable(
  tableName: string
): AnyDrizzleTable | undefined {
  return getDrizzleTableFromSchema(tableName);
}

/**
 * Fetch a local row by primary key for sync operations.
 *
 * This is used when processing INSERT/UPDATE operations from the outbox.
 * The rowId from the outbox is parsed (simple or composite) and used
 * to fetch the current local row data.
 *
 * @param db - SQLite database instance
 * @param tableName - Table name (snake_case)
 * @param rowId - Row ID string (simple or JSON-encoded composite)
 * @returns The local row data (with column names as stored in DB) or null if not found
 */
export async function fetchLocalRowByPrimaryKey(
  db: SqliteDatabase,
  tableName: SyncableTableName,
  rowId: string
): Promise<Record<string, unknown> | null> {
  const table = getDrizzleTable(tableName);
  if (!table) {
    throw new Error(`Unknown table: ${tableName}`);
  }

  const { tableRegistry } = getRuntime();
  const primaryKey = getPrimaryKey(tableRegistry, tableName);
  const contract = tableRegistry[tableName]?.rowSync;
  if (contract) {
    const key = queuedKey(contract, rowId);
    const columns = getTableColumns(table);
    const predicates = Object.entries(key).map(([name, value]) =>
      eq(columns[toCamelCase(name)], value)
    );
    return (
      (
        await db
          .select()
          .from(table)
          .where(and(...predicates))
          .limit(1)
      )[0] ?? null
    );
  }

  // Fetch all rows from table and filter in memory.
  // This is simpler than trying to do dynamic column access in Drizzle.
  // For sync operations, tables are typically small enough for this approach.
  const rows = await db.select().from(table);

  if (typeof primaryKey === "string") {
    // Simple primary key
    const pkColumnCamel = toCamelCase(primaryKey);
    // A scalar text key can itself look like JSON. Only decode composite IDs.
    const pkValue = rowId;

    const matchingRow = rows.find(
      (row) => (row as Record<string, unknown>)[pkColumnCamel] === pkValue
    );

    return matchingRow ?? null;
  } else {
    // Composite primary key
    const parsedRowId = parseRowId(rowId);
    if (typeof parsedRowId !== "object") {
      throw new TypeError(
        `Expected composite key object for table ${tableName}, got: ${rowId}`
      );
    }

    const matchingRow = rows.find((row) => {
      const record = row as Record<string, unknown>;
      for (const keySnake of primaryKey) {
        const keyCamel = toCamelCase(keySnake);
        const expectedValue = parsedRowId[keySnake] ?? parsedRowId[keyCamel];
        if (record[keyCamel] !== expectedValue) {
          return false;
        }
      }
      return true;
    });

    return matchingRow ?? null;
  }
}

/** All queue states are blockers except the frozen IDs confirmed by this request. */
export function pendingKeys(
  db: SqliteRawDatabase,
  c: RowContract,
  confirmed: ReadonlySet<string>
) {
  const keys = new Set<string>();
  const stmt = db.prepare(
    "SELECT id,row_id,status FROM sync_push_queue WHERE table_name=?"
  );
  try {
    stmt.bind([c.table]);
    while (stmt.step()) {
      const { id, row_id: raw, status } = stmt.getAsObject();
      if (typeof id !== "string" || typeof raw !== "string")
        throw new Error("Unknown queue identity");
      if (
        typeof status !== "string" ||
        !["failed", "pending", "in_progress"].includes(status)
      )
        throw new Error("Unknown queue status");
      if (confirmed.has(id)) continue;
      const key = queuedKey(c, raw);
      keys.add(JSON.stringify(key));
    }
    return keys;
  } finally {
    stmt.free();
  }
}

export function queuedKey(c: RowContract, raw: string) {
  const scalar = c.keys.length === 1 ? c.keys[0] : undefined;
  const parsed = scalar
    ? {
        [scalar.name]: ["integer", "smallint"].includes(scalar.type)
          ? Number(raw)
          : raw,
      }
    : JSON.parse(raw);
  if (Object.keys(parsed).length !== c.keys.length)
    throw new Error("Ambiguous queued key");
  const key = rowKey(c, parsed);
  if (scalar && String(key[scalar.name]) !== raw)
    throw new Error("Invalid queued scalar");
  return key;
}

// Outbox entries refer to current state, not historical payloads. Freeze
// the exact pending IDs represented by the last operation for each typed
// key. SQLite insertion order breaks ties even for backdated edits.
// Keep every ID on disk until the representative is actually confirmed.
export function pendingRepresentatives(
  db: SqliteRawDatabase,
  allowDeletes: boolean
) {
  const { tableRegistry } = getRuntime();
  const latest = new Map<string, string>();
  const withheld = new Set<string>();
  const earlier = new Map<string, string[]>();
  const stmt = db.prepare(
    "SELECT id,table_name,row_id,operation FROM sync_push_queue WHERE status='pending' ORDER BY rowid DESC"
  );
  try {
    while (stmt.step()) {
      const [id, table, raw, operation] = stmt.get();
      if (typeof table !== "string") throw new Error("Unknown queued table");
      const c = tableRegistry[table]?.rowSync;
      if (!c) continue;
      if (typeof id !== "string" || typeof raw !== "string")
        throw new Error("Unknown queue identity");
      const identity = JSON.stringify([table, queuedKey(c, raw)]);
      const current = latest.get(identity);
      // Safety mode leaves the entire key pending if it contains a delete,
      // even when followed by a recreate.
      if (typeof operation !== "string")
        throw new Error("Unknown queue operation");
      if (!allowDeletes && operation.toUpperCase() === "DELETE")
        withheld.add(current ?? id);
      if (current === undefined) {
        latest.set(identity, id);
        continue;
      }

      const ids = earlier.get(current) ?? [];
      ids.push(id);
      earlier.set(current, ids);
    }
  } finally {
    stmt.free();
  }
  const current = new Set(latest.values());
  for (const id of withheld) current.delete(id);
  return { current, earlier };
}
