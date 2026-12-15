/**
 * Send authenticated sync requests and check the Worker's replies.
 * Handle HTTP failures and diagnostics here. Check the negotiated table and
 * upload sets before the engine trusts a response or follows a page cursor.
 */

import type {
  RowSyncRequest,
  SyncChange,
  SyncRequest,
  SyncRequestOverrides,
  SyncResponse,
} from "@oosync/shared/protocol";

const WORKER_URL = import.meta.env?.VITE_WORKER_URL || "http://localhost:8787";
const SYNC_DIAGNOSTICS = import.meta.env?.VITE_SYNC_DIAGNOSTICS === "true";
const DEFAULT_INITIAL_PAGE_COUNT = 16;
const DIAGNOSTICS_STORAGE_KEY = "oosync:sync-diagnostics";
const CONSUMER_DIAGNOSTICS_STORAGE_KEYS = [
  "tunetrees:sync-baseline-diagnostics",
];

function parseDiagnosticsFlag(value: string | null): boolean | null {
  if (value === null) {
    return null;
  }

  const normalized = value.trim().toLowerCase();
  if (["", "1", "true", "yes", "on"].includes(normalized)) {
    return true;
  }
  if (["0", "false", "no", "off"].includes(normalized)) {
    return false;
  }
  return null;
}

function isRuntimeDiagnosticsEnabled(): boolean {
  if (SYNC_DIAGNOSTICS) {
    return true;
  }

  if (globalThis.window === undefined) {
    return false;
  }

  try {
    const { localStorage, location } = globalThis.window;
    const params = new URLSearchParams(location.search);
    const queryFlag =
      parseDiagnosticsFlag(params.get("ttSyncDiagnostics")) ??
      parseDiagnosticsFlag(params.get("syncDiagnostics"));
    if (queryFlag !== null) {
      localStorage.setItem(DIAGNOSTICS_STORAGE_KEY, String(queryFlag));
      return queryFlag;
    }

    const storedFlag = parseDiagnosticsFlag(
      localStorage.getItem(DIAGNOSTICS_STORAGE_KEY)
    );
    if (storedFlag !== null) {
      return storedFlag;
    }

    return CONSUMER_DIAGNOSTICS_STORAGE_KEYS.some(
      (key) => parseDiagnosticsFlag(localStorage.getItem(key)) === true
    );
  } catch {
    return false;
  }
}

function isSyncResponse(value: unknown): value is SyncResponse {
  if (!value || typeof value !== "object") {
    return false;
  }

  const candidate = value as Record<string, unknown>;
  return (
    Array.isArray(candidate.changes) && typeof candidate.syncedAt === "string"
  );
}

export class WorkerClient {
  private readonly authToken: string;

  constructor(token: string) {
    this.authToken = token;
  }

  async sync(
    changes: SyncChange[],
    lastSyncAt?: string,
    options?: {
      pullCursor?: string;
      syncStartedAt?: string;
      pageSize?: number;
      initialPageCount?: number;
      rowSync?: RowSyncRequest;
      overrides?: SyncRequestOverrides | null;
    }
  ): Promise<SyncResponse> {
    const overrides = options?.overrides ?? undefined;
    const initialPageCount =
      options?.initialPageCount ??
      (lastSyncAt ? undefined : DEFAULT_INITIAL_PAGE_COUNT);
    const diagnosticsEnabled = isRuntimeDiagnosticsEnabled();
    const payload: SyncRequest = {
      changes,
      rowSync: options?.rowSync,
      lastSyncAt,
      schemaVersion: 1,
      pullCursor: options?.pullCursor,
      syncStartedAt: options?.syncStartedAt,
      pageSize: options?.pageSize,
      initialPageCount,
      collectionsOverride: overrides?.collectionsOverride,
      rpcParamOverrides: overrides?.rpcParamOverrides,
      pullTables: overrides?.pullTables,
      diagnostics: diagnosticsEnabled ? true : undefined,
    };

    const response = await fetch(`${WORKER_URL}/api/sync`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        Authorization: `Bearer ${this.authToken}`,
      },
      body: JSON.stringify(payload),
    });

    if (!response.ok) {
      const text = await response.text();
      throw new Error(`Sync failed: ${response.status} ${text}`);
    }

    const json: unknown = await response.json();
    if (!isSyncResponse(json)) {
      throw new Error("Sync failed: invalid worker response");
    }

    validateEnvelope(payload.rowSync, json.rowSync);
    if (diagnosticsEnabled) {
      const total = Array.isArray(json.changes) ? json.changes.length : 0;
      console.log(`[WorkerClientDiag] response totalChanges=${total}`);
      if (Array.isArray(json.debug) && json.debug.length > 0) {
        for (const line of json.debug.slice(0, 200)) {
          console.log(`[WorkerClientDiag] worker: ${String(line)}`);
        }
      }
    }

    return json;
  }
}

function exactKeys(value: unknown, expected: string[]) {
  return (
    value &&
    typeof value === "object" &&
    !Array.isArray(value) &&
    Object.keys(value).length === expected.length &&
    expected.every((k) => Object.hasOwn(value, k))
  );
}
export function validateEnvelope(
  request: SyncRequest["rowSync"],
  result: SyncResponse["rowSync"]
) {
  if (!request && result === undefined) return;
  if (
    !request ||
    result?.version !== 2 ||
    !exactKeys(result.tables, Object.keys(request.tables)) ||
    !exactKeys(result.trackedPushConfirmed, request.uploadTables) ||
    Object.values(result.trackedPushConfirmed).some(
      (v) => typeof v !== "boolean"
    )
  ) {
    throw new Error("Invalid row sync response or confirmation");
  }
}
