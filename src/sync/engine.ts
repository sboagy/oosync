/**
 * Coordinate one bidirectional exchange between SQLite and the Worker.
 * Select pending uploads, send them once and page through the downloads.
 * Apply timestamp-based changes here and delegate complete replicas to
 * RowCycle. Report upload acknowledgements and download progress separately.
 */

import type { SyncChange, SyncRequestOverrides } from "@oosync/shared/protocol";
import type { SupabaseClient } from "@supabase/supabase-js";
import type { IRawSqliteExecResult } from "../runtime/sqlite-wasm-adapter";
import type { RowSyncRequest } from "../shared/protocol";
import { getAdapter } from "./adapters";
import { applyRemoteChangesToLocalDb } from "./apply-remote-changes";
import {
  backfillOutboxSince,
  fetchLocalRowByPrimaryKey,
  getOutboxStats,
  getPendingOutboxItems,
  markOutboxCompleted,
  type OutboxItem,
  pendingRepresentatives,
  queuedKey,
} from "./outbox";
import { ParentRecovery } from "./parent-recovery";
import { RowCycle } from "./row-cycle";
import { getSyncRuntime, type SqliteDatabase } from "./runtime-context";
import { WorkerClient } from "./worker-client";

// Debug flag for sync logging (set VITE_SYNC_DEBUG=true in .env to enable)
const SYNC_DEBUG = import.meta.env?.VITE_SYNC_DEBUG === "true";
const syncLog = (...args: unknown[]) => {
  if (!SYNC_DEBUG) return false;
  const logger = getSyncRuntime().logger;
  logger.debug("[SyncEngine]", ...args);
  return true;
};

function getLogger() {
  return getSyncRuntime().logger;
}

function getRuntimeState() {
  const runtime = getSyncRuntime();
  const { schema } = runtime;
  return {
    runtime,
    schema,
    tableRegistry: schema.tableRegistry,
    tableSyncOrder: schema.tableSyncOrder,
    tableToSchemaKey: schema.tableToSchemaKey,
    syncableTables: schema.syncableTables,
    localSchema: runtime.localSchema,
    getSqliteInstance: runtime.getSqliteInstance,
    loadOutboxBackupForUser: runtime.loadOutboxBackupForUser,
    clearOutboxBackupForUser: runtime.clearOutboxBackupForUser,
    replayOutboxBackup: runtime.replayOutboxBackup,
    enableSyncTriggers: runtime.enableSyncTriggers,
    suppressSyncTriggers: runtime.suppressSyncTriggers,
  } as const;
}

// Diagnostics flag for collecting sync performance stats (set VITE_SYNC_DIAGNOSTICS=true).
const SYNC_DIAGNOSTICS = import.meta.env?.VITE_SYNC_DIAGNOSTICS === "true";

const INITIAL_SYNC_PAGE_SIZE = 200;
const INITIAL_SYNC_PAGE_COUNT = 16;
const MIN_INITIAL_SYNC_PAGE_SIZE = 25;

/** LocalStorage key prefix for persisting last sync timestamp across app restarts */
const LAST_SYNC_TIMESTAMP_KEY_PREFIX = "TT_LAST_SYNC_TIMESTAMP";

/**
 * Sync result for tracking what happened during sync
 */
export interface SyncResult {
  scoped?: boolean;
  rowSync?: {
    held: string[];
    legacyComplete?: boolean;
    incompleteBaseline?: boolean;
  };
  success: boolean;
  itemsSynced: number;
  itemsFailed: number;
  conflicts: number;
  errors: string[];
  timestamp: string;
  affectedTables: string[];
}

/**
 * Sync configuration
 */
interface SyncOptions {
  tables?: string[];
  force?: boolean;
  allowDeletes?: boolean;
  pullOnly?: boolean;
  requestOverrides?: SyncRequestOverrides | null;
}
export interface SyncConfig {
  batchSize: number; // Max items per sync batch
  maxRetries: number; // Max retry attempts for failed items
  timeoutMs: number; // Network timeout in milliseconds
  /** When true, never push local changes; pull-only sync. */
  pullOnly?: boolean;
  /** Optional per-sync overrides for pull behavior. */
  parentRecovery?: import("./parent-recovery").ParentScope;
  requestOverridesProvider?: () => Promise<SyncRequestOverrides | null>;
}

const DEFAULT_CONFIG: SyncConfig = {
  batchSize: 100,
  maxRetries: 3,
  timeoutMs: 30000, // 30 seconds
};

function sqliteTableHasAnyRows(
  sqliteInstance: { exec: (sql: string) => IRawSqliteExecResult[] },
  tableName: string
): boolean {
  // Table names are trusted constants from the runtime schema description.
  const result = sqliteInstance.exec(`SELECT 1 FROM "${tableName}" LIMIT 1`);
  const first = result[0];
  return Boolean(
    first && Array.isArray(first.values) && first.values.length > 0
  );
}

async function hasAnyLocalSyncData(): Promise<boolean> {
  const { getSqliteInstance, syncableTables } = getRuntimeState();
  const sqliteInstance = await getSqliteInstance();
  // If SQLite isn't initialized yet, we cannot reliably inspect the DB.
  // In the specific scenario where we have a persisted lastSyncTimestamp but the
  // local DB was cleared/reset (common in E2E), treating this as "has data"
  // causes us to incorrectly do an incremental sync against an empty DB.
  // Safer default: assume empty so the caller can force a full sync.
  if (!sqliteInstance) return false;

  for (const tableName of syncableTables) {
    try {
      if (sqliteTableHasAnyRows(sqliteInstance, tableName)) return true;
    } catch {}
  }

  return false;
}

function isRetriableInitialSyncPageError(error: unknown): boolean {
  const errorMsg = error instanceof Error ? error.message : String(error);
  return (
    errorMsg.includes("Failed to fetch") ||
    errorMsg.includes("ERR_INTERNET_DISCONNECTED") ||
    errorMsg.includes("NetworkError") ||
    errorMsg.includes("Timed out while waiting for an open slot in the pool") ||
    errorMsg.includes("Sync failed: 503")
  );
}

function getInitialSyncPageSizeFallbacks(startPageSize: number): number[] {
  const pageSizes = [startPageSize];
  let currentPageSize = startPageSize;

  while (currentPageSize > MIN_INITIAL_SYNC_PAGE_SIZE) {
    currentPageSize = Math.max(
      MIN_INITIAL_SYNC_PAGE_SIZE,
      Math.floor(currentPageSize / 2)
    );
    if (!pageSizes.includes(currentPageSize)) {
      pageSizes.push(currentPageSize);
    }
  }

  return pageSizes;
}

/**
 * Sort the selected changes in place by table dependency order.
 * This ensures parent tables are synced before child tables to avoid FK violations.
 *
 * For INSERT operations: parent tables first (ascending order)
 * For DELETE operations: child tables first (descending order)
 */
function sortChangesByDependency(items: SyncChange[]) {
  const { tableSyncOrder } = getRuntimeState();
  items.sort((a, b) => {
    if (a.deleted !== b.deleted) return a.deleted ? 1 : -1;
    const diff =
      (tableSyncOrder[a.table] ?? 100) - (tableSyncOrder[b.table] ?? 100);
    return a.deleted ? -diff : diff;
  });
}

/**
 * Sync Engine Class
 *
 * Manages bidirectional sync between local SQLite and Supabase PostgreSQL
 * via Cloudflare Worker endpoint.
 *
 * @example
 * ```typescript
 * const engine = new SyncEngine(localDb, supabase, userId);
 *
 * // Bidirectional sync (push + pull)
 * const result = await engine.sync();
 * ```
 */
// All aliases share this guard, including engines recreated for the same DB.
const syncing = new WeakSet<SqliteDatabase>();
export class SyncEngine {
  private readonly localDb: SqliteDatabase;
  private readonly supabase: SupabaseClient;
  private readonly config: SyncConfig;
  private lastSyncTimestamp: string | null = null;
  private fullReplay = false;
  private readonly recovery?: ParentRecovery;
  private readonly userId: string;
  private readonly deviceId: string;

  /** Get the user-specific localStorage key for sync timestamp */
  private get syncTimestampKey(): string {
    return `${LAST_SYNC_TIMESTAMP_KEY_PREFIX}_${this.userId}`;
  }

  constructor(
    localDb: SqliteDatabase,
    supabase: SupabaseClient,
    userId: string,
    config: Partial<SyncConfig> = {},
    deviceId: string = "local"
  ) {
    this.localDb = localDb;
    this.supabase = supabase;
    this.userId = userId;
    this.config = { ...DEFAULT_CONFIG, ...config };
    if (config?.parentRecovery)
      this.recovery = new ParentRecovery(config.parentRecovery);
    this.deviceId = deviceId;

    // Load persisted timestamp from localStorage (enables incremental sync after app restart)
    this.lastSyncTimestamp = localStorage.getItem(this.syncTimestampKey);
    if (this.lastSyncTimestamp) {
      getLogger().info(
        `[SyncEngine] Loaded persisted lastSyncTimestamp for user ${userId}: ${this.lastSyncTimestamp}`
      );
    }
  }

  /**
   * Perform full bidirectional sync using Cloudflare Worker
   *
   * 1. Gather pending changes from sync_outbox
   * 2. Send to Worker (Push)
   * 3. Receive remote changes from Worker (Pull)
   * 4. Apply remote changes to local DB
   *
   * @returns Combined sync result
   */
  async sync(): Promise<SyncResult> {
    const startTime = new Date().toISOString();

    try {
      syncLog("[SyncEngine] Starting syncWithWorker...");
      return await this.syncWithWorker();
    } catch (error) {
      const errorMsg = error instanceof Error ? error.message : String(error);
      getLogger().error("[SyncEngine] Sync failed:", errorMsg);

      return {
        success: false,
        itemsSynced: 0,
        itemsFailed: 0,
        conflicts: 0,
        errors: [errorMsg],
        timestamp: startTime,
        affectedTables: [],
      };
    }
  }

  private async pullInitialSyncPageWithFallback(params: {
    rowSync?: RowSyncRequest;
    workerClient: WorkerClient;
    changes: SyncChange[];
    lastSyncAt?: string;
    pullCursor?: string;
    syncStartedAt?: string;
    requestOverrides?: SyncRequestOverrides | null;
    pageSize: number;
  }): Promise<{
    response: Awaited<ReturnType<WorkerClient["sync"]>>;
    pageSize: number;
  }> {
    const {
      workerClient,
      changes,
      lastSyncAt,
      pullCursor,
      syncStartedAt,
      requestOverrides,
      pageSize,
    } = params;

    const pageSizes = getInitialSyncPageSizeFallbacks(pageSize);
    let lastError: unknown;

    for (let index = 0; index < pageSizes.length; index += 1) {
      const candidatePageSize = pageSizes[index];

      try {
        const response = await workerClient.sync(changes, lastSyncAt, {
          pullCursor,
          syncStartedAt,
          rowSync: params.rowSync,
          pageSize: candidatePageSize,
          initialPageCount: INITIAL_SYNC_PAGE_COUNT,
          overrides: requestOverrides ?? undefined,
        });

        if (candidatePageSize !== pageSize) {
          getLogger().warn(
            `[SyncEngine] Initial sync page recovered after reducing pageSize from ${pageSize} to ${candidatePageSize}`
          );
        }

        return { response, pageSize: candidatePageSize };
      } catch (error) {
        lastError = error;
        const canRetry =
          changes.length === 0 &&
          index < pageSizes.length - 1 &&
          isRetriableInitialSyncPageError(error);

        if (!canRetry) {
          throw error;
        }

        const nextPageSize = pageSizes[index + 1];
        getLogger().warn(
          `[SyncEngine] Initial sync page failed with pageSize=${candidatePageSize}; retrying with pageSize=${nextPageSize}`,
          error
        );
      }
    }

    throw lastError instanceof Error
      ? lastError
      : new Error("Initial sync page failed without an error");
  }

  /**
   * Bidirectional sync with Cloudflare Worker
   */
  async syncWithWorker(options?: SyncOptions): Promise<SyncResult> {
    if (syncing.has(this.localDb))
      throw new Error("Sync already in progress for this database");
    syncing.add(this.localDb);
    try {
      return await this.runCycle(options);
    } finally {
      syncing.delete(this.localDb);
    }
  }

  private async runCycle(options?: SyncOptions): Promise<SyncResult> {
    const startTime = new Date().toISOString();
    const errors: string[] = [];
    let synced = 0;
    let failed = 0;
    const affectedTablesSet = new Set<string>();

    const {
      getSqliteInstance,
      loadOutboxBackupForUser,
      clearOutboxBackupForUser,
      replayOutboxBackup,
      syncableTables,
    } = getRuntimeState();

    const scoped = options?.tables !== undefined;
    let isInitialSync = !!options?.force || !this.lastSyncTimestamp;
    if (!isInitialSync && !scoped) {
      const hasAnyData = await hasAnyLocalSyncData();
      if (!hasAnyData) {
        getLogger().warn(
          `[SyncEngine] Local DB appears empty but lastSyncTimestamp exists for user ${this.userId}; forcing full sync`
        );
        this.lastSyncTimestamp = null;
        localStorage.removeItem(this.syncTimestampKey);
        isInitialSync = true;
      }
    }

    const pendingOutboxBackup =
      isInitialSync && !scoped
        ? await loadOutboxBackupForUser(this.userId)
        : null;

    const allowDeletes = options?.allowDeletes ?? true;
    const pullOnly = options?.pullOnly ?? this.config.pullOnly ?? false;

    try {
      // 1. Get Auth Token
      const {
        data: { session },
      } = await this.supabase.auth.getSession();
      if (
        !session?.access_token ||
        (session.user && session.user.id !== this.userId)
      ) {
        throw new Error("No active session");
      }
      const workerClient = new WorkerClient(session.access_token);

      let requestOverrides =
        options?.requestOverrides ??
        (this.config.requestOverridesProvider
          ? await this.config.requestOverridesProvider()
          : undefined);

      const { tableRegistry } = getRuntimeState();
      const tracked = Object.values(tableRegistry).some((m) => m.rowSync);
      if (
        tracked &&
        pendingOutboxBackup?.items.some(
          (item) => tableRegistry[item.tableName]?.rowSync
        )
      )
        throw new Error(
          "Preserve and reconcile backed-up local edits before enabling comparisons"
        );
      if (options?.tables) {
        const allowed = requestOverrides?.pullTables;
        requestOverrides = {
          ...requestOverrides,
          pullTables: options.tables.filter(
            (t) => !allowed || allowed.includes(t)
          ),
        };
      }
      const image = tracked ? await getSqliteInstance() : null;
      if (tracked && !image) throw new Error("Local image unavailable");
      if (
        image &&
        image.exec("SELECT disabled FROM sync_trigger_control WHERE id=1")[0]
          ?.values[0]?.[0] !== 0
      )
        throw new Error("Local trigger suppression active");
      const changes: SyncChange[] = [];
      const outboxItemsToComplete: OutboxItem[] = [];

      const representatives =
        image && !pullOnly
          ? pendingRepresentatives(image, allowDeletes)
          : undefined;
      const gatherErrors: string[] = [];
      const staleLegacy: string[] = [];
      // Scan past superseded or missing entries rather than letting them
      // monopolize the finite upload batch. No queue mutation during paging.
      const limit = this.config.batchSize;
      let offset = 0;
      while (!pullOnly && changes.length < limit) {
        const pending = await getPendingOutboxItems(
          this.localDb,
          limit,
          offset
        );
        for (const item of pending) {
          if (changes.length === limit) break;
          if (
            representatives &&
            tableRegistry[item.tableName]?.rowSync &&
            !representatives.current.has(item.id)
          )
            continue;
          const adapter = getAdapter(item.tableName);

          if (item.operation.toLowerCase() === "delete") {
            if (!allowDeletes) {
              // Safety mode: do not push DELETE operations.
              // Leave the outbox item pending so it can be reviewed and retried later.
              continue;
            }
            // For DELETE, parse rowId to get keys
            // rowId is snake_case JSON or string from trigger
            const contract = tableRegistry[item.tableName]?.rowSync;
            const primary = Array.isArray(adapter.primaryKey)
              ? adapter.primaryKey[0]
              : adapter.primaryKey;
            let parsedRowId: Record<string, unknown>;
            if (contract) parsedRowId = queuedKey(contract, item.rowId);
            else if (item.rowId.startsWith("{"))
              parsedRowId = JSON.parse(item.rowId);
            else parsedRowId = { [primary]: item.rowId };

            // Convert snake_case keys to camelCase for Worker
            const camelKeys = adapter.toLocal(parsedRowId);

            changes.push({
              table: item.tableName,
              rowId: item.rowId,
              data: camelKeys,
              deleted: true,
              lastModifiedAt: item.changedAt, // Use changedAt from outbox
            });
            outboxItemsToComplete.push(item);
          } else {
            // INSERT/UPDATE
            const localRow = await fetchLocalRowByPrimaryKey(
              this.localDb,
              item.tableName,
              item.rowId
            );

            if (localRow) {
              const lastModifiedAt =
                typeof localRow.lastModifiedAt === "string"
                  ? localRow.lastModifiedAt
                  : item.changedAt;
              // Send camelCase data directly
              changes.push({
                table: item.tableName,
                rowId: item.rowId,
                data: localRow,
                deleted: false,
                lastModifiedAt,
              });
              outboxItemsToComplete.push(item);
            } else if (tableRegistry[item.tableName]?.rowSync) {
              gatherErrors.push(
                item.tableName +
                  ": missing local row without a queued successor (" +
                  item.id +
                  ")"
              );
            } else {
              staleLegacy.push(item.id);
            }
          }
        }
        if (!image || pending.length < limit) break;
        offset += limit;
      }
      for (const id of staleLegacy) await markOutboxCompleted(this.localDb, id);
      sortChangesByDependency(changes);
      const cycle = image
        ? new RowCycle(
            image,
            this.userId,
            requestOverrides?.pullTables,
            changes,
            outboxItemsToComplete,
            this.fullReplay || options?.force
          )
        : undefined;

      // Remote changes that failed FK constraints on first pass. This can happen
      // when the worker paginates by time and a child row arrives in an earlier page
      // than its parent row. We'll retry after all pages are applied.
      const deferredForeignKeyChanges: SyncChange[] = [];

      const applyRemoteChanges = async (
        remoteChanges: SyncChange[],
        opts?: {
          deferForeignKeyFailuresTo?: SyncChange[];
        }
      ) => {
        const applied = await applyRemoteChangesToLocalDb({
          localDb: this.localDb,
          changes: remoteChanges,
          deferForeignKeyFailuresTo:
            opts?.deferForeignKeyFailuresTo ?? deferredForeignKeyChanges,
          onTriggersRestored: async (triggersSuppressedAt) => {
            const backfilled = await backfillOutboxSince(
              this.localDb,
              triggersSuppressedAt,
              undefined,
              this.deviceId
            );
            if (backfilled > 0) {
              getLogger().warn(
                `[SyncEngine] Backfilled ${backfilled} outbox entries written during trigger suppression`
              );
            }
          },
        });

        if (applied.errors.includes("Outbox recovery failed"))
          throw new Error("Outbox recovery failed");
        synced += applied.synced;
        failed += applied.failed;
        errors.push(...applied.errors);
        for (const table of applied.affectedTables) {
          affectedTablesSet.add(table);
        }
      };
      let pullCursor: string | undefined;
      let syncStartedAt: string | undefined;
      let initialSyncPageSize = INITIAL_SYNC_PAGE_SIZE;

      const diagStartedAtMs = SYNC_DIAGNOSTICS ? performance.now() : 0;
      let diagPullPages = 0;
      let diagPulledChanges = 0;
      const diagTableCounts: Record<string, number> = {};

      if (SYNC_DIAGNOSTICS) {
        const type = isInitialSync ? "INITIAL" : "INCREMENTAL";
        const userShort = this.userId.slice(0, 8);
        console.log(
          `[SyncDiag] begin user=${userShort} type=${type} lastSync=${this.lastSyncTimestamp ? "set" : "null"} pendingOutbox=${changes.length}`
        );
      }

      // 3. Call Worker (Push + first Pull page)
      const firstPageResult = isInitialSync
        ? await this.pullInitialSyncPageWithFallback({
            workerClient,
            changes,
            rowSync: cycle?.request,
            lastSyncAt: undefined,
            requestOverrides,
            pageSize: initialSyncPageSize,
          })
        : null;
      const firstResponse = firstPageResult
        ? firstPageResult.response
        : await workerClient.sync(
            changes,
            this.lastSyncTimestamp || undefined,
            {
              rowSync: cycle?.request,
              pageSize: INITIAL_SYNC_PAGE_SIZE,
              initialPageCount: INITIAL_SYNC_PAGE_COUNT,
              overrides: requestOverrides ?? undefined,
            }
          );

      if (firstPageResult) {
        initialSyncPageSize = firstPageResult.pageSize;
      }

      if (SYNC_DIAGNOSTICS) {
        diagPullPages += 1;
        diagPulledChanges += firstResponse.changes.length;
        for (const change of firstResponse.changes) {
          diagTableCounts[change.table] =
            (diagTableCounts[change.table] ?? 0) + 1;
        }
      }

      if (SYNC_DEBUG && firstResponse.debug) {
        syncLog("Worker Debug Logs:", JSON.stringify(firstResponse.debug));
      }
      if (SYNC_DEBUG) {
        const tableCounts: Record<string, number> = {};
        for (const change of firstResponse.changes) {
          tableCounts[change.table] = (tableCounts[change.table] || 0) + 1;
        }
        syncLog("Received changes:", tableCounts);
        syncLog("Total change count:", firstResponse.changes.length);
      }

      pullCursor = firstResponse.nextCursor;
      syncStartedAt = firstResponse.syncStartedAt;

      const verify = async () => {
        const active = (await this.supabase.auth.getSession()).data.session;
        if (
          !active ||
          (active.user && active.user.id !== this.userId) ||
          (await getSqliteInstance()) !== image
        )
          throw new Error("Sync session changed");
      };
      if (cycle) await verify();
      cycle?.accept(firstResponse);
      if (!cycle?.negotiated) await applyRemoteChanges(firstResponse.changes);

      // 5. Cleanup Outbox (only once, after push has been accepted)
      // IMPORTANT: Only clear items we actually pushed (or explicitly pruned).
      // If deletes are disallowed, leave those outbox entries pending.
      for (const item of outboxItemsToComplete) {
        if (!cycle || cycle.canComplete(item)) {
          for (const id of representatives?.earlier.get(item.id) ?? [])
            await markOutboxCompleted(this.localDb, id);
          await markOutboxCompleted(this.localDb, item.id);
        }
      }
      if (cycle?.negotiated) await applyRemoteChanges(firstResponse.changes);

      // 6. If initial sync is paginated, pull remaining pages (no push)
      if (isInitialSync && pullCursor) {
        while (pullCursor) {
          const pageResult = await this.pullInitialSyncPageWithFallback({
            workerClient,
            changes: [],
            rowSync: cycle?.negotiated ? cycle.legacyPage : undefined,
            pullCursor,
            syncStartedAt,
            requestOverrides,
            pageSize: initialSyncPageSize,
          });
          const pageResponse = pageResult.response;
          if (cycle) await verify();
          cycle?.checkLegacy(pageResponse);
          initialSyncPageSize = pageResult.pageSize;

          pullCursor = pageResponse.nextCursor;
          syncStartedAt = pageResponse.syncStartedAt ?? syncStartedAt;

          if (SYNC_DIAGNOSTICS) {
            diagPullPages += 1;
            diagPulledChanges += pageResponse.changes.length;
            for (const change of pageResponse.changes) {
              diagTableCounts[change.table] =
                (diagTableCounts[change.table] ?? 0) + 1;
            }
          }

          await applyRemoteChanges(pageResponse.changes);
        }
      }

      if (SYNC_DIAGNOSTICS) {
        const diagDurationMs = Math.round(performance.now() - diagStartedAtMs);
        const type = isInitialSync ? "INITIAL" : "INCREMENTAL";
        const userShort = this.userId.slice(0, 8);

        // Use console.log to ensure visibility in E2E logs without "[Browser Error]" prefix
        console.log(
          `[SyncDiag] user=${userShort} type=${type} pushed=${changes.length} pulled=${diagPulledChanges} pages=${diagPullPages} durationMs=${diagDurationMs}`
        );

        // Log per-table counts with local SQLite row counts
        const sortedTables = Object.entries(diagTableCounts).sort(
          (a, b) => b[1] - a[1]
        );

        // Get SQLite row counts for synced tables
        const sqliteDb = await getSqliteInstance();
        const localCounts: Record<string, number> = {};
        const localCountErrorsLogged = new Set<string>();
        if (sqliteDb) {
          for (const [table] of sortedTables) {
            if (!syncableTables.includes(table)) {
              continue;
            }
            try {
              const result = sqliteDb.exec(
                `SELECT COUNT(*) as count FROM "${table}"`
              );
              const count = (result[0]?.values[0]?.[0] as number) || 0;
              localCounts[table] = count;
            } catch (e) {
              // Best-effort diagnostics; don't fail sync.
              // Log once per table per sync so we can spot issues like OOM.
              if (!localCountErrorsLogged.has(table)) {
                localCountErrorsLogged.add(table);
                const msg = e instanceof Error ? e.message : String(e);
                console.log(
                  `[SyncDiag] user=${userShort} localCountError table=${table} msg=${msg}`
                );
              }
            }
          }
        }

        // Log each table with synced count and local total
        for (const [table, syncedCount] of sortedTables) {
          const localTotal = localCounts[table] ?? "?";
          console.log(
            `[SyncDiag] user=${userShort} table=${table} synced=${syncedCount} localTotal=${localTotal}`
          );
        }
      }

      // 6c. Retry any remote changes that failed FK constraints on first pass.
      // This resolves cross-page dependency ordering problems.
      if (deferredForeignKeyChanges.length > 0) {
        // IMPORTANT: copy before clearing. `remaining = deferredForeignKeyChanges` would
        // alias the same array, and `length = 0` would wipe the retry set.
        let remaining = [...deferredForeignKeyChanges];
        deferredForeignKeyChanges.length = 0;

        // Keep passes small; most cases resolve in 1-2 passes.
        for (let pass = 1; pass <= 3 && remaining.length > 0; pass++) {
          const next: SyncChange[] = [];
          const beforeSynced = synced;

          await applyRemoteChanges(remaining, {
            deferForeignKeyFailuresTo: next,
          });

          const progress = synced > beforeSynced;
          remaining = next;
          if (!progress) break;
        }

        // Any remaining FK failures are real inconsistencies; surface them.
        if (remaining.length > 0) {
          for (const change of remaining) {
            failed++;
            errors.push(
              `${change.table}:${change.rowId}: FOREIGN KEY constraint failed`
            );
          }
        }
      }

      const legacySucceeded = failed === 0;
      errors.push(...gatherErrors);
      failed += gatherErrors.length;
      if (cycle?.negotiated) {
        await cycle.finish(
          firstResponse,
          workerClient,
          verify,
          this.recovery,
          async (names) => {
            const allowed = requestOverrides?.pullTables;
            if (
              names.some(
                (n) =>
                  !syncableTables.includes(n) ||
                  tableRegistry[n]?.rowSync ||
                  (allowed && !allowed.includes(n))
              )
            )
              throw new Error("Incomplete recovery scope");
            let cursor: string | undefined, started: string | undefined;
            const seen = new Set<string>();
            const before = failed;
            do {
              const next = await workerClient.sync([], undefined, {
                rowSync: cycle.legacyPage,
                overrides: { ...requestOverrides, pullTables: names },
                pullCursor: cursor,
                syncStartedAt: started,
                pageSize: INITIAL_SYNC_PAGE_SIZE,
              });
              if (
                !next.rowSync ||
                next.changes.some((x) => !names.includes(x.table)) ||
                (started && next.syncStartedAt !== started)
              )
                throw new Error("Incomplete parent response");
              await verify();
              await applyRemoteChanges(next.changes);
              cursor = next.nextCursor;
              started = next.syncStartedAt;
              if (cursor) {
                if (!started || seen.has(cursor))
                  throw new Error("Invalid recovery cursor");
                seen.add(cursor);
              }
            } while (cursor);
            if (failed !== before || deferredForeignKeyChanges.length)
              throw new Error("Incomplete parent apply");
          }
        );
        synced += cycle.applied;
        errors.push(...cycle.errors);
        failed += cycle.errors.length;
        for (const name of cycle.affected) affectedTablesSet.add(name);
      }
      // 6b. If we recreated/cleared the DB, replay any pending local edits that were
      // backed up from the old schema. This is intentionally one-shot.
      if (isInitialSync && pendingOutboxBackup?.items?.length) {
        const sqliteInstance = await getSqliteInstance();
        if (sqliteInstance) {
          try {
            const result = replayOutboxBackup(
              sqliteInstance,
              pendingOutboxBackup
            );
            getLogger().info(
              `[SyncEngine] Replayed outbox backup: applied=${result.applied} skipped=${result.skipped} errors=${result.errors.length}`
            );
            if (result.errors.length > 0) {
              getLogger().warn(
                "[SyncEngine] Outbox backup replay had errors",
                result.errors.slice(0, 5)
              );
            }
          } catch (e) {
            getLogger().warn("[SyncEngine] Outbox backup replay failed", e);
          } finally {
            try {
              await clearOutboxBackupForUser(this.userId);
            } catch (e) {
              getLogger().warn("[SyncEngine] Failed to clear outbox backup", e);
            }
          }
        }
      }

      // 7. Update Timestamp (persists to localStorage for incremental sync after restart)
      // Legacy pages and tracked checkpoints advance independently after persistence.
      if (cycle?.negotiated) await getSyncRuntime().persistDb?.();
      if (legacySucceeded && !scoped) this.fullReplay = false;
      let legacyComplete = false;
      const selected = requestOverrides?.pullTables;
      if (
        legacySucceeded &&
        !scoped &&
        (!selected || syncableTables.every((name) => selected.includes(name)))
      ) {
        if (isInitialSync) {
          // Prefer the stable initial watermark provided by the worker.
          if (syncStartedAt) {
            this.setLastSyncTimestamp(syncStartedAt);
          } else if (firstResponse.syncedAt) {
            this.setLastSyncTimestamp(firstResponse.syncedAt);
          }
        } else if (firstResponse.syncedAt) {
          this.setLastSyncTimestamp(firstResponse.syncedAt);
        }
        legacyComplete = !!this.lastSyncTimestamp;
      }

      return {
        ...(scoped ? { scoped: true } : {}),
        ...(cycle?.negotiated
          ? {
              rowSync: {
                held: cycle.held,
                legacyComplete,
                incompleteBaseline: cycle.held.some(
                  (name) => !cycle.streams.get(name)?.start
                ),
              },
            }
          : {}),
        success: failed === 0,
        itemsSynced: synced,
        itemsFailed: failed,
        conflicts: 0,
        errors,
        timestamp: startTime,
        affectedTables: Array.from(affectedTablesSet),
      };
    } catch (error) {
      const errorMsg = error instanceof Error ? error.message : String(error);
      // Only log as error if it's not a network connectivity issue (expected when offline)
      const isNetworkError =
        errorMsg.includes("Failed to fetch") ||
        errorMsg.includes("ERR_INTERNET_DISCONNECTED") ||
        errorMsg.includes("NetworkError") ||
        errorMsg.includes(
          "Timed out while waiting for an open slot in the pool"
        ) ||
        errorMsg.includes("Sync failed: 503");
      if (!isNetworkError) {
        getLogger().error("[SyncEngine] syncWithWorker failed:", errorMsg);
      }
      errors.push(errorMsg);
      return {
        success: false,
        itemsSynced: synced,
        itemsFailed: failed,
        conflicts: 0,
        errors,
        timestamp: startTime,
        affectedTables: Array.from(affectedTablesSet),
      };
    }
  }

  /**
   * Alias for sync() - kept for API compatibility with SyncService.
   */
  async syncUpFromOutbox(options?: {
    tables?: string[];
    force?: boolean;
    allowDeletes?: boolean;
  }): Promise<SyncResult> {
    return this.syncWithWorker(options);
  }

  /**
   * Alias for sync() - kept for API compatibility with SyncService.
   */
  async syncDown(): Promise<SyncResult> {
    return this.syncWithWorker();
  }

  /**
   * Limit negotiated downloads to the requested scope.
   */
  async syncDownTables(tables: string[]): Promise<SyncResult> {
    return this.syncWithWorker({ tables });
  }

  /**
   * Get outbox statistics (trigger-populated sync_outbox table)
   *
   * @returns Promise with pending, inProgress, failed, and total counts
   */
  async getOutboxStats(): Promise<{
    pending: number;
    inProgress: number;
    failed: number;
    total: number;
  }> {
    if (!this.localDb) {
      // Return empty stats if db not initialized
      return { pending: 0, inProgress: 0, failed: 0, total: 0 };
    }
    return await getOutboxStats(this.localDb);
  }

  /**
   * Get last sync timestamp
   */
  getLastSyncTimestamp(): string | null {
    return this.lastSyncTimestamp;
  }

  /**
   * Set last sync timestamp (used when resuming sync after restart)
   * Persists to localStorage for incremental sync after app restart.
   */
  setLastSyncTimestamp(timestamp: string): void {
    this.lastSyncTimestamp = timestamp;
    localStorage.setItem(this.syncTimestampKey, timestamp);
  }

  /**
   * Clear last sync timestamp to force next sync to run in full mode.
   * Also clears persisted value from localStorage.
   */
  clearLastSyncTimestamp(): void {
    this.fullReplay = true;
    this.recovery?.reset();
    this.lastSyncTimestamp = null;
    localStorage.removeItem(this.syncTimestampKey);
  }

  /**
   * Check if last sync was incremental (had a timestamp) or full (no timestamp).
   */
  wasLastSyncIncremental(): boolean {
    return this.lastSyncTimestamp !== null;
  }
}

/**
 * Create a sync engine instance
 *
 * @param localDb - Local SQLite database
 * @param supabase - Supabase client
 * @param userId - Current user ID
 * @param config - Optional sync configuration
 * @returns SyncEngine instance
 */
export function createSyncEngine(
  localDb: SqliteDatabase,
  supabase: SupabaseClient,
  userId: string,
  config?: Partial<SyncConfig>
): SyncEngine {
  return new SyncEngine(localDb, supabase, userId, config);
}
