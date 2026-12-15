/**
 * Schedule sync and notify callers when local data changes.
 * Timers, realtime events and manual requests share a lock around SyncEngine.
 * Full and scoped downloads have different rules for advancing global progress.
 */

import type { SyncRequestOverrides } from "@oosync/shared/protocol";
import type { SupabaseClient } from "@supabase/supabase-js";
import { SyncEngine } from "./engine";
import type { SyncableTable } from "./queue";
import { type RealtimeConfig, RealtimeManager } from "./realtime";
import { getSyncRuntime, type SqliteDatabase } from "./runtime-context";

/**
 * Error thrown when sync is already in progress
 * Used to distinguish expected "busy" state from actual sync failures
 */
export class SyncInProgressError extends Error {
  constructor() {
    super("Sync already in progress");
    this.name = "SyncInProgressError";
  }
}

/**
 * Sync result (compatible with SyncEngine)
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
 * Sync Service Configuration
 */
export interface SyncServiceConfig {
  supabase: SupabaseClient;
  // Supabase Auth user id (UUID string)
  userId: string | null;
  realtimeEnabled?: boolean;
  syncIntervalMs?: number;
  notifyError?: (
    message: string,
    options?: {
      duration?: number;
    }
  ) => void;
  /** When true, never push local changes; pull-only sync. */
  pullOnly?: boolean;
  /** Optional per-sync overrides for pull behavior. */
  parentRecovery?: import("./parent-recovery").ParentScope;
  requestOverridesProvider?: () => Promise<SyncRequestOverrides | null>;
  onSyncComplete?: (result: SyncResult) => void;
  onRealtimeConnected?: () => void;
  onRealtimeDisconnected?: () => void;
  onRealtimeError?: (error: Error) => void;
}

function hasUploads(stats: { pending: number; inProgress: number }) {
  return stats.pending > 0 || stats.inProgress > 0;
}

function requireUploadSuccess(result: SyncResult) {
  if (!result.success)
    throw new Error(
      result.errors[0] ?? "Pending local changes could not be uploaded"
    );
}

function canStartPeriodicSync(result: SyncResult) {
  return result.success || result.rowSync?.legacyComplete;
}

/**
 * Sync Service
 *
 * Manages bidirectional sync between local SQLite and Supabase.
 * Uses SyncEngine for push/pull and RealtimeManager for live updates.
 */
export class SyncService {
  private readonly db: SqliteDatabase;
  private readonly syncEngine: SyncEngine;
  private realtimeManager: RealtimeManager | null = null;
  private readonly config: SyncServiceConfig;
  private isSyncing = false;
  private syncIntervalId: ReturnType<typeof globalThis.setInterval> | null =
    null; // For syncUp interval
  private syncDownIntervalId: ReturnType<typeof globalThis.setInterval> | null =
    null; // For syncDown interval
  private consecutiveSyncUpFailures = 0;
  private destroyed = false;
  private destroyPromise: Promise<void> | null = null;
  private autoSyncController: AbortController | null = null;
  private readonly pendingWork = new Set<Promise<void>>();
  private realtimeStart: Promise<void> | null = null;

  private assertAlive(): void {
    if (this.destroyed) throw new Error("Sync service has been destroyed");
  }

  // Track DB work from entry through persistence, including periodic outbox
  // probes which run outside the mutually exclusive sync methods.
  private beginWork(): () => void {
    this.assertAlive();
    let finish!: () => void;
    const pending = new Promise<void>((resolve) => {
      finish = resolve;
    });
    this.pendingWork.add(pending);
    return () => {
      this.pendingWork.delete(pending);
      finish();
    };
  }

  private beginSync(): () => void {
    this.assertAlive();
    if (this.isSyncing) throw new SyncInProgressError();
    const finish = this.beginWork();
    this.isSyncing = true;
    return () => {
      this.isSyncing = false;
      finish();
    };
  }

  constructor(db: SqliteDatabase, config: SyncServiceConfig) {
    this.db = db;
    this.config = config;

    // Initialize sync engine
    this.syncEngine = new SyncEngine(
      this.db,
      config.supabase,
      config.userId ?? "",
      {
        batchSize: 100,
        maxRetries: 3,
        timeoutMs: 30000,
        pullOnly: config.pullOnly,
        parentRecovery: config.parentRecovery,
        requestOverridesProvider: config.requestOverridesProvider,
      }
    );

    // Initialize Realtime if enabled
    if (config.realtimeEnabled && config.userId) {
      this.initializeRealtime();
    }
  }

  private notifyError(message: string, duration: number): void {
    this.config.notifyError?.(message, { duration });
  }

  /**
   * Get last successful syncDown timestamp from underlying SyncEngine.
   * Returns null if no syncDown has completed yet.
   */
  public getLastSyncDownTimestamp(): string | null {
    return this.syncEngine.getLastSyncTimestamp();
  }

  /** Return 'incremental' or 'full' based on last syncDown run */
  public getLastSyncMode(): "incremental" | "full" | null {
    if (!this.syncEngine.getLastSyncTimestamp()) return null;
    const inc = this.syncEngine.wasLastSyncIncremental();
    return inc ? "incremental" : "full";
  }

  /**
   * Force a full syncDown by clearing incremental watermark first.
   * Useful for manual refresh from UI (e.g. DB menu command).
   */
  public async forceFullSyncDown(options?: {
    tables?: string[];
  }): Promise<SyncResult> {
    this.assertAlive();
    if (this.isSyncing) throw new SyncInProgressError();
    if (options?.tables) {
      const finish = this.beginSync();
      try {
        const result = await this.syncEngine.syncWithWorker({
          force: true,
          tables: options.tables,
          pullOnly: this.config.pullOnly,
        });
        this.config.onSyncComplete?.(result);
        return result;
      } finally {
        finish();
      }
    }
    // Clear incremental timestamp so syncDown treats this as cold start.
    this.syncEngine.clearLastSyncTimestamp();
    return await this.syncDown();
  }

  /**
   * Initialize Supabase Realtime subscriptions
   */
  private initializeRealtime(): void {
    const tables = getSyncRuntime().schema.syncableTables as SyncableTable[];

    const realtimeConfig: RealtimeConfig = {
      enabled: true,
      tables,
      userId: this.config.userId,
      supabase: this.config.supabase,
      onConnected: this.config.onRealtimeConnected,
      onDisconnected: this.config.onRealtimeDisconnected,
      onError: this.config.onRealtimeError,
      onSync: (tableName) => {
        console.log(`[SyncService] Realtime sync completed for ${tableName}`);
      },
    };

    // Pass 'this' (SyncService) instead of syncEngine so Realtime can use
    // the protected syncDown() that blocks when pending changes exist
    this.realtimeManager = new RealtimeManager(this, realtimeConfig);
    this.startRealtimeManager(this.realtimeManager);
  }

  private startRealtimeManager(manager: RealtimeManager): void {
    this.realtimeStart = manager.start().finally(() => {
      this.realtimeStart = null;
    });
  }

  /**
   * Check if sync is currently in progress
   */
  public get syncing(): boolean {
    return this.isSyncing;
  }

  /**
   * Create a standard error result for failed sync operations
   *
   * Helper to ensure consistent error result format across all sync methods.
   * When sync fails, we still call onSyncComplete with this error result to ensure
   * the UI can react (e.g., set initialSyncComplete flag, show error messages).
   */
  private createErrorResult(error: unknown): SyncResult {
    return {
      success: false,
      itemsSynced: 0,
      itemsFailed: 0,
      conflicts: 0,
      errors: [error instanceof Error ? error.message : String(error)],
      timestamp: new Date().toISOString(),
      affectedTables: [],
    };
  }

  /**
   * Perform full sync (push then pull)
   *
   * @returns Sync result statistics
   */
  public async sync(): Promise<SyncResult> {
    this.assertAlive();
    if (this.isSyncing) {
      throw new SyncInProgressError();
    }

    if (this.config.pullOnly) {
      return await this.syncDown();
    }

    const finish = this.beginSync();

    try {
      // Use SyncEngine's bidirectional sync
      const result = await this.syncEngine.sync();

      // Notify callback
      this.config.onSyncComplete?.(result);

      return result;
    } catch (error) {
      console.error("Sync error:", error);
      // Call onSyncComplete even on errors so UI can react
      const errorResult = this.createErrorResult(error);
      this.config.onSyncComplete?.(errorResult);
      throw error; // Re-throw to maintain error propagation
    } finally {
      finish();
    }
  }

  /**
   * Push local changes to Supabase only (using trigger-based outbox)
   */
  public async syncUp(options?: {
    tables?: string[];
    allowDeletes?: boolean;
  }): Promise<SyncResult> {
    this.assertAlive();
    if (this.isSyncing) {
      throw new SyncInProgressError();
    }

    if (this.config.pullOnly) {
      const errorResult = this.createErrorResult(
        new Error("Sync uploads are disabled in pull-only mode")
      );
      this.config.onSyncComplete?.(errorResult);
      return errorResult;
    }

    const finish = this.beginSync();

    try {
      const result = await this.syncEngine.syncUpFromOutbox(options);

      // Notify callback (same as sync() method)
      this.config.onSyncComplete?.(result);

      return result;
    } catch (error) {
      // CRITICAL: Persist DB on sync failure to prevent data loss on refresh
      // When sync fails (e.g., constraint violation), the data is still in local
      // SQLite + outbox. If user refreshes before auto-persist fires, it's lost.
      try {
        await getSyncRuntime().persistDb?.();
        console.log(
          "[SyncService] ✅ Persisted DB after sync failure to protect user data"
        );
      } catch (persistError) {
        console.warn(
          "[SyncService] ⚠️ Failed to persist DB after sync error:",
          persistError
        );
      }

      // Call onSyncComplete even on errors so UI can react
      const errorResult = this.createErrorResult(error);
      this.config.onSyncComplete?.(errorResult);
      throw error; // Re-throw to maintain error propagation
    } finally {
      finish();
    }
  }

  /** Upload pending edits first. A failed upload blocks the download. */
  public async syncDown(): Promise<SyncResult> {
    this.assertAlive();
    if (this.isSyncing) {
      throw new SyncInProgressError();
    }

    const finish = this.beginSync();

    try {
      const pullOnly = this.config.pullOnly === true;
      // CRITICAL: Upload pending changes BEFORE downloading remote changes
      // This prevents race conditions where:
      // 1. User deletes a row locally
      // 2. DELETE is queued but not yet sent to Supabase
      // 3. syncDown runs and re-downloads the "deleted" row from Supabase
      // 4. Row reappears in local DB (zombie record)
      if (!pullOnly) {
        const stats = await this.syncEngine.getOutboxStats();
        if (hasUploads(stats)) {
          console.log(
            `[SyncService] ⚠️  BLOCKING syncDown: ${stats.pending} pending changes must upload first`
          );
          try {
            const uploadResult = await this.syncEngine.syncUpFromOutbox();
            if (uploadResult.rowSync) {
              this.config.onSyncComplete?.(uploadResult);
              return uploadResult;
            }
            requireUploadSuccess(uploadResult);
            console.log(
              "[SyncService] ✅ Pending changes uploaded - safe to syncDown"
            );
          } catch (error) {
            console.error(
              "[SyncService] ❌ Failed to upload pending changes:",
              error
            );
            // CRITICAL: DO NOT proceed with syncDown if upload failed
            // This would cause zombie records (deleted items reappearing)
            throw new Error(
              "Cannot syncDown while pending changes exist - upload failed. Local data preserved."
            );
          }
        }
      }

      const result = await this.syncEngine.syncDown();

      // Ensure remote changes survive a quick refresh.
      // Relying solely on `beforeunload`/interval persistence is unreliable because
      // async work may be aborted during navigation.
      try {
        if (!result.rowSync) await getSyncRuntime().persistDb?.();
      } catch (error) {
        console.warn(
          "[SyncService] Failed to persist DB after syncDown:",
          error
        );
      }

      // Notify callback (same as sync() method)
      this.config.onSyncComplete?.(result);

      return result;
    } catch (error) {
      // Call onSyncComplete even on errors so UI can react
      const errorResult = this.createErrorResult(error);
      this.config.onSyncComplete?.(errorResult);
      throw error; // Re-throw to maintain error propagation
    } finally {
      finish();
    }
  }

  /**
   * Scoped syncDown: pull remote changes only for specified tables.
   * Still uploads pending local changes first to avoid zombie resurrect.
   */
  public async syncDownTables(tables: SyncableTable[]): Promise<SyncResult> {
    this.assertAlive();
    if (this.isSyncing) {
      throw new SyncInProgressError();
    }

    const finish = this.beginSync();
    try {
      if (!this.config.pullOnly) {
        const stats = await this.syncEngine.getOutboxStats();
        if (hasUploads(stats)) {
          console.log(
            `[SyncService] ⚠️  BLOCKING scoped syncDown: ${stats.pending} pending changes must upload first`
          );
          try {
            const uploadResult = await this.syncEngine.syncUpFromOutbox({
              tables,
            });
            if (uploadResult.rowSync) {
              this.config.onSyncComplete?.(uploadResult);
              return uploadResult;
            }
            requireUploadSuccess(uploadResult);
            console.log(
              "[SyncService] ✅ Pending changes uploaded - scoped syncDown safe"
            );
          } catch (error) {
            console.error(
              "[SyncService] ❌ Failed to upload pending changes before scoped syncDown:",
              error
            );
            throw new Error(
              "Cannot run scoped syncDown while pending changes exist - upload failed."
            );
          }
        }
      }
      const result = await this.syncEngine.syncDownTables(tables);

      try {
        if (!result.rowSync) await getSyncRuntime().persistDb?.();
      } catch (error) {
        console.warn(
          "[SyncService] Failed to persist DB after scoped syncDown:",
          error
        );
      }

      this.config.onSyncComplete?.(result);
      return result;
    } catch (error) {
      // Call onSyncComplete even on errors so UI can react
      const errorResult = this.createErrorResult(error);
      this.config.onSyncComplete?.(errorResult);
      throw error; // Re-throw to maintain error propagation
    } finally {
      finish();
    }
  }

  private reportPeriodicUploadResult(result: SyncResult): void {
    // Only show error toast for non-network failures
    const hasNetworkError = result.errors.some(
      (e) =>
        e.includes("Failed to fetch") ||
        e.includes("ERR_INTERNET_DISCONNECTED") ||
        e.includes("NetworkError") ||
        e.includes("Timed out while waiting for an open slot in the pool") ||
        e.includes("Sync failed: 503")
    );

    if (result.success) {
      this.consecutiveSyncUpFailures = 0;
    } else {
      this.consecutiveSyncUpFailures += 1;
    }

    // `itemsFailed` reflects local apply failures for pulled changes.
    // Push failures often surface only in `errors`, so toast on those too.
    if (!result.success && !hasNetworkError) {
      const shouldToast =
        this.consecutiveSyncUpFailures === 1 ||
        this.consecutiveSyncUpFailures === 5 ||
        this.consecutiveSyncUpFailures === 10;

      if (shouldToast) {
        const summary = result.errors[0] ?? "Unknown server error";
        this.notifyError(
          `Sync upload failed (attempt ${this.consecutiveSyncUpFailures}). Your data is still saved locally. ${summary}`,
          7000
        );
      }
    }
  }

  // A busy sync does not consume a startup attempt; other failures do.
  private async handleInitialSyncError(
    error: unknown,
    attempt: number,
    maxAttempts: number,
    waitForRetry: (ms: number) => Promise<void>
  ): Promise<boolean> {
    if (error instanceof SyncInProgressError) {
      // Expected when other sync activity is running; retry shortly without toasting.
      console.log(
        `[SyncDiag] initialSyncDown:busy attempt=${attempt} syncing=${this.isSyncing}`
      );
      await waitForRetry(250);
      return true;
    }

    const errorMsg = error instanceof Error ? error.message : String(error);
    console.log(
      `[SyncDiag] initialSyncDown:error attempt=${attempt}/${maxAttempts} message=${errorMsg}`
    );

    const delayMs = 500 * attempt;
    const isLastAttempt = attempt === maxAttempts;

    if (!isLastAttempt) {
      console.warn(
        `[SyncService] Initial syncDown failed (attempt ${attempt}/${maxAttempts}); retrying in ${delayMs}ms:`,
        error
      );
      await waitForRetry(delayMs);
      return false;
    }

    console.error("[SyncService] Initial syncDown failed:", error);
    this.notifyError(
      "Failed to sync data from server on startup. You may be seeing outdated data.",
      8000
    );
    return false;
  }

  /**
   * Start automatic background sync
   *
   * Strategy:
   * - syncDown: Once on startup, then every 2 minutes (pull remote changes - outbox-driven, cheap)
   * - syncUp: Every 30 seconds (push local changes - only if pending, so free when idle)
   *
   * Cost when idle: 1 Postgres query of sync_outbox every 2 minutes
   */
  public startAutoSync(): void {
    this.assertAlive();
    if (this.autoSyncController) {
      console.warn("[SyncService] Auto sync already running");
      return;
    }

    const controller = new AbortController();
    this.autoSyncController = controller;
    const { signal } = controller;
    const waitForRetry = (ms: number) =>
      new Promise<void>((resolve) => {
        const done = () => {
          clearTimeout(timer);
          signal.removeEventListener("abort", done);
          resolve();
        };
        const timer = setTimeout(done, ms);
        signal.addEventListener("abort", done, { once: true });
        if (signal.aborted) done();
      });

    // Sync intervals - cheap due to outbox-driven architecture:
    // - syncUp only makes network call if local outbox has pending items
    // - syncDown queries server sync_outbox (1 query) and only fetches changed rows
    const syncUpIntervalMs = this.config.syncIntervalMs ?? 30_000; // 30 seconds
    const syncDownIntervalMs = 2 * 60 * 1000; // 2 minutes

    let periodicSyncUpTickInFlight = false;
    let periodicSyncDownTickInFlight = false;
    let periodicTimersStarted = false;

    // Initial syncDown on startup.
    // IMPORTANT: Never attempt startup sync while offline.
    // - In offline mode, syncDown() may try to syncUp first.
    // - syncUp can legitimately prune outbox entries when it can't find the local row.
    // Deferring avoids unexpected outbox mutation during offline reload flows.
    let initialSyncDownInFlight = false;
    let initialSyncDownCompleted = false;
    let waitingForOnline = false;

    const startPeriodicSyncTimers = () => {
      if (signal.aborted || periodicTimersStarted) return;
      periodicTimersStarted = true;

      // Periodic syncUp (frequent - push local changes to server)
      // Only runs if there are pending changes to avoid unnecessary network calls
      if (!this.config.pullOnly) {
        this.syncIntervalId = globalThis.setInterval(async () => {
          if (signal.aborted || periodicSyncUpTickInFlight) {
            return;
          }

          if (this.isSyncing) {
            return;
          }

          periodicSyncUpTickInFlight = true;
          const finish = this.beginWork();
          try {
            // Safety check: ensure database is initialized
            if (!this.db) {
              console.warn(
                "[SyncService] Database not initialized yet, skipping syncUp check"
              );
              return;
            }

            // Check if there are pending changes before syncing (using outbox)
            const stats = await this.syncEngine.getOutboxStats();
            if (signal.aborted) return;
            const hasPendingChanges = hasUploads(stats);

            if (hasPendingChanges) {
              // Skip sync if offline (browser reports no connectivity)
              if (!navigator.onLine) {
                // Silently skip - this is expected behavior when offline
                return;
              }

              console.log(
                `[SyncService] Running periodic syncUp (${stats.pending} pending changes)...`
              );
              const result = await this.syncUp();
              this.reportPeriodicUploadResult(result);
            } else {
              // Silent - no need to log when there's nothing to sync
            }
          } catch (error) {
            // Silently skip if sync is already in progress (expected on slow connections)
            if (error instanceof SyncInProgressError) {
              console.debug(
                "[SyncService] Skipping periodic syncUp - sync already in progress"
              );
              return;
            }

            console.error("[SyncService] Error in periodic syncUp:", error);
            this.notifyError(
              "Background sync error. Your changes may not be uploaded.",
              5000
            );
          } finally {
            periodicSyncUpTickInFlight = false;
            finish();
          }
        }, syncUpIntervalMs);
      }

      // Periodic syncDown (infrequent - pull remote changes from server)
      this.syncDownIntervalId = globalThis.setInterval(() => {
        if (signal.aborted || periodicSyncDownTickInFlight) {
          return;
        }

        if (this.isSyncing) {
          return;
        }

        periodicSyncDownTickInFlight = true;
        // Skip sync if offline (browser reports no connectivity)
        if (!navigator.onLine) {
          // Silently skip - this is expected behavior when offline
          periodicSyncDownTickInFlight = false;
          return;
        }

        console.log("[SyncService] Running periodic syncDown...");
        void this.syncDown()
          .catch((error) => {
            if (error instanceof SyncInProgressError) {
              console.log(
                "[SyncService] Skipping periodic syncDown - sync already in progress"
              );
              return;
            }

            console.error("[SyncService] Periodic syncDown failed:", error);

            // Only show error toast for non-network failures
            const errorMsg =
              error instanceof Error ? error.message : String(error);
            const isNetworkError =
              errorMsg.includes("Failed to fetch") ||
              errorMsg.includes("ERR_INTERNET_DISCONNECTED") ||
              errorMsg.includes("NetworkError") ||
              errorMsg.includes(
                "Timed out while waiting for an open slot in the pool"
              ) ||
              errorMsg.includes("Sync failed: 503");

            if (!isNetworkError) {
              this.notifyError(
                "Failed to sync data from server. You may be seeing outdated data.",
                5000
              );
            }
          })
          .finally(() => {
            periodicSyncDownTickInFlight = false;
          });
      }, syncDownIntervalMs);

      if (this.config.pullOnly) {
        console.log(
          `[SyncService] Auto sync started (pull-only):`,
          `syncDown every ${syncDownIntervalMs / 1000 / 60} minutes`
        );
      } else {
        console.log(
          `[SyncService] Auto sync started:`,
          `syncUp every ${syncUpIntervalMs / 1000}s (only if changes pending),`,
          `syncDown every ${syncDownIntervalMs / 1000 / 60} minutes`
        );
      }
    };

    const runInitialSyncDown = () => {
      if (signal.aborted || initialSyncDownInFlight || initialSyncDownCompleted)
        return;
      if (!navigator.onLine) return;

      waitingForOnline = false;
      initialSyncDownInFlight = true;
      console.log(
        `[SyncDiag] initialSyncDown:start inFlight=${initialSyncDownInFlight} completed=${initialSyncDownCompleted} syncing=${this.isSyncing}`
      );
      void (async () => {
        const maxAttempts = 3;
        for (let attempt = 1; attempt <= maxAttempts; attempt += 1) {
          if (signal.aborted) return;
          if (!navigator.onLine) {
            console.log(
              "[SyncService] Went offline during initial syncDown; deferring until online"
            );
            waitingForOnline = true;
            globalThis.addEventListener("online", runInitialSyncDown, {
              once: true,
              signal,
            });
            return;
          }

          try {
            console.log(
              `[SyncService] Running initial syncDown (attempt ${attempt}/${maxAttempts})...`
            );
            const result = await this.syncDown();
            // A blocked tracked stream reports an error, but regular timers
            // must keep the other streams moving and retry the held work.
            if (!canStartPeriodicSync(result)) {
              throw new Error(
                result.errors[0] ??
                  "Initial syncDown returned an unsuccessful result"
              );
            }
            initialSyncDownCompleted = true;
            startPeriodicSyncTimers();
            console.log(
              `[SyncDiag] initialSyncDown:success attempt=${attempt} inFlight=${initialSyncDownInFlight} completed=${initialSyncDownCompleted}`
            );
            return;
          } catch (error) {
            if (signal.aborted) return;
            const busy = await this.handleInitialSyncError(
              error,
              attempt,
              maxAttempts,
              waitForRetry
            );
            if (busy) attempt -= 1;
          }
        }
      })().finally(() => {
        initialSyncDownInFlight = false;
        // Exhausted attempts must not prevent an explicit startup retry.
        // An older run must never clear a replacement run's controller.
        if (
          !periodicTimersStarted &&
          !waitingForOnline &&
          this.autoSyncController === controller
        ) {
          this.autoSyncController = null;
        }
        console.log(
          `[SyncDiag] initialSyncDown:finally inFlight=${initialSyncDownInFlight} completed=${initialSyncDownCompleted} syncing=${this.isSyncing}`
        );
      });
    };

    if (navigator.onLine) {
      runInitialSyncDown();
    } else {
      console.log(
        "[SyncService] Offline on startup - deferring initial syncDown until online"
      );
      globalThis.addEventListener("online", runInitialSyncDown, {
        once: true,
        signal,
      });
    }
  }

  /**
   * Stop automatic background sync
   */
  public stopAutoSync(): void {
    this.autoSyncController?.abort();
    this.autoSyncController = null;
    if (this.syncIntervalId) {
      clearInterval(this.syncIntervalId);
      this.syncIntervalId = null;
    }
    if (this.syncDownIntervalId) {
      clearInterval(this.syncDownIntervalId);
      this.syncDownIntervalId = null;
    }
    console.log("[SyncService] Auto sync stopped (both syncUp and syncDown)");
  }

  /**
   * Start Realtime subscriptions
   */
  public async startRealtime(): Promise<void> {
    this.assertAlive();
    if (!this.realtimeManager) {
      this.initializeRealtime();
    } else if (
      !this.realtimeStart &&
      this.realtimeManager.getStatus() !== "connected"
    ) {
      this.startRealtimeManager(this.realtimeManager);
    }
    await this.realtimeStart;
  }

  /**
   * Stop Realtime subscriptions
   */
  public async stopRealtime(): Promise<void> {
    await this.realtimeStart;
    await this.realtimeManager?.stop();
    this.realtimeStart = null;
  }

  /**
   * Get Realtime status
   */
  public getRealtimeStatus(): string {
    return this.realtimeManager?.getStatus() ?? "disabled";
  }

  /**
   * Permanently stop this service and drain DB work before the consumer closes
   * SQLite. In-flight requests finish normally (including persistence); they
   * are not abandoned halfway through applying a response. Idempotent.
   * Consumer-owned asynchronous completion callbacks need their own lifetime guard.
   */
  public destroy(): Promise<void> {
    if (this.destroyPromise) return this.destroyPromise;
    this.destroyed = true;
    this.stopAutoSync();
    this.destroyPromise = (async () => {
      // Wait for both even if subscription teardown fails. No new DB work can
      // enter after destroyed is set, so this snapshot is complete.
      const results = await Promise.allSettled([
        this.stopRealtime(),
        ...this.pendingWork,
      ]);
      for (const result of results) {
        if (result.status === "rejected") throw result.reason;
      }
    })().catch((error: unknown) => {
      // Remain terminal, but permit retrying failed subscription cleanup.
      this.destroyPromise = null;
      throw error;
    });
    return this.destroyPromise;
  }
}

/**
 * Start background sync worker (deprecated - use SyncService directly)
 *
 * @deprecated Use SyncService class with startAutoSync() instead
 * @param db - SQLite database instance
 * @param config - Sync service configuration
 * @returns SyncService instance with cleanup function
 */
export function startSyncWorker(
  db: SqliteDatabase,
  config: SyncServiceConfig
): { service: SyncService; stop: () => void } {
  const syncService = new SyncService(db, config);

  // Start auto sync
  syncService.startAutoSync();

  // Return service and cleanup function
  return {
    service: syncService,
    stop: () => {
      syncService.stopAutoSync();
    },
  };
}
