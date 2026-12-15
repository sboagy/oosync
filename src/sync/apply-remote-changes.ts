/**
 * Apply timestamp-based downloads to SQLite through table adapters.
 * Normalize values for SQLite, resolve local conflicts and apply changes
 * without queuing another upload. Complete replicas use row-apply instead.
 */

import type { SyncChange } from "@oosync/shared/protocol";
import { and, eq, sql as sqliteSql } from "drizzle-orm";
import type { AnySQLiteColumn, AnySQLiteTable } from "drizzle-orm/sqlite-core";
import { getAdapter, type TableAdapter } from "./adapters";
import { toCamelCase } from "./casing";
import { getSyncRuntime, type SqliteDatabase } from "./runtime-context";

type DynamicSQLiteTable = AnySQLiteTable &
  Record<string, AnySQLiteColumn | undefined>;

function getTableColumn(
  table: DynamicSQLiteTable,
  columnKey: string,
  tableName: string
): AnySQLiteColumn | null {
  const column = table[columnKey];
  if (!column) {
    console.warn(
      `[SyncEngine] Column not found in local schema: ${tableName}.${columnKey}`
    );
    return null;
  }
  return column;
}

const isForeignKeyConstraintFailure = (e: unknown): boolean => {
  const msg = e instanceof Error ? e.message : String(e);
  return /FOREIGN KEY constraint failed/i.test(msg);
};

function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (typeof value !== "object" || value === null) return false;
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

export const sanitizeDataForSqliteBinding = (data: Record<string, unknown>) => {
  const sanitized = { ...data };

  // Convert JS values to types the raw SQLite adapter can bind safely.
  for (const key in sanitized) {
    if (typeof sanitized[key] === "boolean") {
      sanitized[key] = sanitized[key] ? 1 : 0;
      continue;
    }

    if (Array.isArray(sanitized[key]) || isPlainObject(sanitized[key])) {
      sanitized[key] = JSON.stringify(sanitized[key]);
    }
  }

  return sanitized;
};

// An incomplete primary key must never turn a single-row delete into a wider one.
function deleteRemoteRow(
  db: SqliteDatabase,
  table: DynamicSQLiteTable,
  adapter: TableAdapter,
  change: SyncChange
) {
  const data = adapter.toLocal(change.data);
  const keys =
    typeof adapter.primaryKey === "string"
      ? [adapter.primaryKey]
      : adapter.primaryKey;
  const conditions = [];
  for (const key of keys) {
    const name = toCamelCase(key);
    if (data[name] === undefined) {
      getSyncRuntime().logger.warn(
        `[SyncEngine] Missing PK value for ${change.table}.${key} during delete`,
        { rowId: change.rowId }
      );
      return false;
    }
    const column = getTableColumn(table, name, change.table);
    if (!column) return false;
    conditions.push(eq(column, data[name]));
  }
  if (!conditions.length) return false;
  db.delete(table)
    .where(and(...conditions, currentEnough(table, change)))
    .run();
  return true;
}

// Compare inside the write so a delayed response cannot overwrite a newer
// local edit. SQLite normalizes equivalent timestamps with different offsets.
function currentEnough(table: DynamicSQLiteTable, change: SyncChange) {
  return table.lastModifiedAt
    ? sqliteSql`coalesce(julianday(${table.lastModifiedAt}) <= julianday(${change.lastModifiedAt}), 1)`
    : undefined;
}

function upsertRemoteRow(
  db: SqliteDatabase,
  table: DynamicSQLiteTable,
  adapter: TableAdapter,
  change: SyncChange
) {
  const data = sanitizeDataForSqliteBinding(change.data);
  const setWhere = currentEnough(table, change);
  const write = (keys: readonly string[], set: Record<string, unknown>) => {
    const target = keys
      .map((k) => getTableColumn(table, toCamelCase(k), change.table))
      .filter((column): column is AnySQLiteColumn => column !== null);
    if (!target.length || target.length !== keys.length)
      throw new Error("missing conflict target columns");
    db.insert(table)
      .values(data)
      .onConflictDoUpdate({ target, setWhere, set })
      .run();
  };
  const { primaryKey, conflictKeys } = adapter;
  try {
    write(typeof primaryKey === "string" ? [primaryKey] : primaryKey, data);
  } catch (error) {
    // A natural key can already belong to a different local ID. Partial
    // indexes may report only a subset of their columns in the error.
    const message = error instanceof Error ? error.message : String(error);
    if (
      primaryKey !== "id" ||
      !conflictKeys ||
      !message.includes("UNIQUE constraint failed:") ||
      !conflictKeys.some((k) => message.includes(k))
    )
      throw error;
    const { id: _ignoredId, ...withoutId } = data;
    write(
      conflictKeys,
      conflictKeys.length === 1 && conflictKeys[0] === "id" ? data : withoutId
    );
  }
}

interface ApplyOptions {
  localDb: SqliteDatabase;
  changes: SyncChange[];
  deferForeignKeyFailuresTo?: SyncChange[];
  onTriggersRestored?: (triggersSuppressedAt: string) => Promise<void>;
}
interface ApplyResult {
  synced: number;
  failed: number;
  errors: string[];
  affectedTables: Set<string>;
}

function handleApplyFailure(
  change: SyncChange,
  e: unknown,
  params: ApplyOptions,
  result: ApplyResult
) {
  const { schema, logger } = getSyncRuntime();
  // A pending edit to this legacy row wins. A guard on a different
  // table means a dependent blocked a cascade and must still fail.
  if (
    !schema.tableRegistry[change.table]?.rowSync &&
    e instanceof Error &&
    e.message.endsWith(`Pending local edit: ${change.table}`)
  )
    return;
  if (isForeignKeyConstraintFailure(e)) {
    params.deferForeignKeyFailuresTo?.push(change);
    return;
  }

  result.failed += 1;
  const errorMsg = e instanceof Error ? e.message : "Unknown error";
  result.errors.push(`${change.table}:${change.rowId}: ${errorMsg}`);
  logger.error(
    `[SyncEngine] Failed to apply change to ${change.table} rowId=${change.rowId}:`,
    e
  );
}

function applyBatch(params: ApplyOptions, result: ApplyResult) {
  const { schema, localSchema, logger } = getSyncRuntime();
  const { tableSyncOrder, tableToSchemaKey } = schema;
  const { changes } = params;
  // Sort changes by dependency to avoid FK violations.
  // Inserts/updates: parent tables first. Deletes: child tables first.
  const sortedChanges = [...changes].sort((a, b) => {
    const orderA = tableSyncOrder[a.table] ?? 100;
    const orderB = tableSyncOrder[b.table] ?? 100;

    if (a.deleted && b.deleted) return orderB - orderA;
    if (!a.deleted && !b.deleted) return orderA - orderB;
    if (a.deleted) return 1;
    if (b.deleted) return -1;
    return orderA - orderB;
  });

  for (const change of sortedChanges) {
    result.affectedTables.add(change.table);
    const adapter = getAdapter(change.table);

    const schemaKey = tableToSchemaKey[change.table] || change.table;
    const table = (
      localSchema as Record<string, DynamicSQLiteTable | undefined>
    )[schemaKey];

    if (!table) {
      logger.warn(
        `[SyncEngine] Table not found in local schema: ${change.table} (key: ${schemaKey})`
      );
      continue;
    }

    try {
      if (
        change.deleted &&
        !deleteRemoteRow(params.localDb, table, adapter, change)
      )
        continue;
      if (!change.deleted)
        upsertRemoteRow(params.localDb, table, adapter, change);
      result.synced += 1;
    } catch (e) {
      handleApplyFailure(change, e, params, result);
    }
  }
}

export async function applyRemoteChangesToLocalDb(
  params: ApplyOptions
): Promise<ApplyResult> {
  const { changes, onTriggersRestored } = params;
  const result = {
    synced: 0,
    failed: 0,
    errors: [] as string[],
    affectedTables: new Set<string>(),
  };

  if (changes.length === 0) return result;

  const runtime = getSyncRuntime();
  const {
    schema,
    getSqliteInstance,
    suppressSyncTriggers,
    enableSyncTriggers,
  } = runtime;
  const logger = runtime.logger;

  const sqliteInstance = await getSqliteInstance();
  if (!sqliteInstance) return result;

  const tracked = Object.values(schema.tableRegistry).some((m) => m.rowSync);
  if (
    tracked &&
    sqliteInstance.exec(
      "SELECT disabled FROM sync_trigger_control WHERE id=1"
    )[0]?.values[0]?.[0] !== 0
  )
    throw new Error("Sync capture already suppressed");
  const triggersSuppressedAt = new Date().toISOString();
  // The browser hooks are synchronous. Await only injected async hooks so
  // the ordinary SQLite write batch never yields with capture disabled.
  const suppression = suppressSyncTriggers(sqliteInstance);
  try {
    if (suppression) await suppression;
    applyBatch(params, result);
  } finally {
    const restoration = enableSyncTriggers(sqliteInstance);
    if (restoration) await restoration;

    if (onTriggersRestored) {
      try {
        await onTriggersRestored(triggersSuppressedAt);
      } catch (e) {
        if (tracked) {
          result.failed++;
          result.errors.push("Outbox recovery failed");
        }
        logger.warn(
          "[SyncEngine] Outbox backfill after trigger suppression failed",
          e
        );
      }
    }
  }

  return result;
}
