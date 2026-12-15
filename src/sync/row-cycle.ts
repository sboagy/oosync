/**
 * Manage one download cycle for tables replicated in full for an owner.
 * Start at each local checkpoint, check upload confirmations and collect pages
 * up to a fixed server revision. Recover missing parents when configured, then
 * pass complete groups to row-apply for an atomic SQLite write.
 */

import { ensureProgress, progress } from "../runtime/checkpoints";
import type {
  RowKey,
  RowPage,
  RowRead,
  RowSyncRequest,
  RowSyncResponse,
  SyncChange,
  SyncResponse,
} from "../shared/protocol";
import {
  historyId,
  property,
  revision,
  rowIdentity,
  rowKey,
} from "../shared/row-keys";
import { validateContract } from "../shared/row-sync";
import type { OutboxItem } from "./outbox";
import type { ParentRecovery } from "./parent-recovery";
import { commitRows, dependencies, type StagedTable } from "./row-apply";
import {
  type SqliteRawDatabase as Db,
  getSyncRuntime,
} from "./runtime-context";
import { validateEnvelope, type WorkerClient } from "./worker-client";

interface Stream extends StagedTable {
  removal?: string;
  read: RowRead;
  last?: { key: RowKey; rev?: string };
  error?: string;
}
function check(ok: unknown): asserts ok {
  if (!ok) throw new Error("Invalid incremental response");
}
function compare(a: string | number, b: string | number) {
  if (a === b) return 0;
  if (typeof a === "number" && typeof b === "number") return a - b;
  // Match the UTF-8 byte ordering of PostgreSQL COLLATE "C".
  const encoder = new TextEncoder(),
    x = encoder.encode(String(a)),
    y = encoder.encode(String(b));
  for (let i = 0; i < Math.min(x.length, y.length); i++)
    if (x[i] !== y[i]) return x[i] - y[i];
  return x.length - y.length;
}
function checkBounds(s: Stream, user: string, p: RowPage) {
  const c = s.c,
    start = s.start?.after ?? "0";
  check(
    p.table === c.table &&
      p.user === user &&
      p.start === start &&
      historyId(p.historyId) &&
      revision(p.upper) &&
      p.upper !== "0" &&
      BigInt(start) <= BigInt(p.upper)
  );
  check(
    revision(p.removal) &&
      BigInt(p.removal) <= BigInt(p.upper) &&
      (!s.upper || s.removal === p.removal)
  );
  check(!s.start || p.historyId === s.start.historyId);
  check(!s.upper || (s.upper === p.upper && s.historyId === p.historyId));
  check(p.previous === s.read.cursor && Array.isArray(p.changes));
}

function collectKeys(s: Stream, user: string, p: RowPage) {
  const c = s.c;
  if (p.ids !== undefined) {
    check(Array.isArray(p.ids));
    s.completeKeys = new Set();
    for (const id of p.ids) {
      const values = c.keys.length === 1 ? [id] : id;
      check(Array.isArray(values) && values.length === c.keys.length);
      const key = rowKey(
        c,
        Object.fromEntries(c.keys.map((k, i) => [k.name, values[i]]))
      );
      check(!Object.hasOwn(key, c.owner) || key[c.owner] === user);
      s.completeKeys.add(JSON.stringify(key));
    }
    check(s.completeKeys.size === p.ids.length);
  }
}

function collectChanges(s: Stream, user: string, p: RowPage) {
  const c = s.c;
  for (const change of p.changes) {
    check(
      change.table === c.table &&
        typeof change.deleted === "boolean" &&
        typeof change.lastModifiedAt === "string" &&
        change.data[property(c.owner)] === user
    );
    const key = rowKey(c, change.data, true),
      pk = JSON.stringify(key),
      rev = change.revision;
    check(
      change.rowId === rowIdentity(c, key) &&
        !s.changes.has(pk) &&
        (!s.completeKeys || s.completeKeys.has(pk))
    );
    if (p.kind === "delta")
      check(
        revision(rev) &&
          BigInt(rev) > BigInt(p.start) &&
          BigInt(rev) <= BigInt(p.upper)
      );
    else check(rev === undefined);
    if (s.last) {
      const last = s.last;
      if (last.rev !== rev) check(BigInt(rev ?? 0) > BigInt(last.rev ?? 0));
      else
        check(
          (c.keys
            .map((k) => compare(key[k.name], last.key[k.name]))
            .find(Boolean) ?? 0) > 0
        );
    }
    s.last = { key, rev };
    s.changes.set(pk, change);
  }
}

function stage(s: Stream, user: string, p: RowPage) {
  checkBounds(s, user, p);
  const start = p.start;
  const snapshot = !s.start || s.read.force || s.c.strategy === "snapshot";
  const unchanged = !s.read.force && p.upper === start;
  if (p.kind === "fullScanRequired") {
    check(
      !snapshot &&
        BigInt(p.removal) > BigInt(start) &&
        !unchanged &&
        !s.read.cursor &&
        !p.changes.length &&
        p.complete === false &&
        p.cursor === undefined &&
        p.ids === undefined
    );
    s.read = { checkpoint: s.start, force: true };
    return false;
  }
  const kind = snapshot ? "snapshot" : "delta";
  check(p.kind === (unchanged ? "unchanged" : kind));
  check(
    p.complete === true
      ? p.cursor === undefined
      : p.complete === false &&
          typeof p.cursor === "string" &&
          p.cursor.length &&
          p.cursor !== p.previous &&
          p.changes.length
  );
  s.upper = p.upper;
  s.removal = p.removal;
  s.historyId = p.historyId;
  if (unchanged) {
    check(p.complete && !p.changes.length && p.ids === undefined);
    s.unchanged = true;
    return true;
  }
  check(
    (p.ids !== undefined) ===
      (!snapshot && !s.read.cursor && BigInt(p.removal) > BigInt(start))
  );
  collectKeys(s, user, p);
  collectChanges(s, user, p);
  if (!p.complete) {
    s.read = { ...s.read, cursor: p.cursor };
    return false;
  }
  if (snapshot) s.completeKeys = new Set(s.changes.keys());
  return true;
}
export class RowCycle {
  readonly streams = new Map<string, Stream>();
  readonly ids = new Set<string>();
  readonly errors: string[] = [];
  readonly affected: string[] = [];
  readonly request: RowSyncRequest = {
    version: 2,
    tables: {},
    uploadTables: [],
  };
  readonly legacyPage: RowSyncRequest = {
    version: 2,
    tables: {},
    uploadTables: [],
  };
  negotiated = false;

  applied = 0;
  held: string[] = [];
  private readonly tracked = new Set<string>();
  private readonly scope?: string[];
  private readonly db: Db;
  private readonly user: string;
  private readonly items: OutboxItem[];
  constructor(
    db: Db,
    user: string,
    selected: string[] | undefined,
    changes: SyncChange[],
    items: OutboxItem[],
    fullReplay = false
  ) {
    const { tableRegistry, tableSyncOrder } = getSyncRuntime().schema;
    this.db = db;
    this.user = user;
    this.items = items;
    this.scope = selected;
    ensureProgress(db);
    for (const name of Object.keys(tableRegistry).sort(
      (a, b) => tableSyncOrder[a] - tableSyncOrder[b]
    )) {
      const c = tableRegistry[name].rowSync;
      if (!c) continue;
      this.tracked.add(name);
      if (selected && !selected.includes(name)) continue;
      validateContract(c, tableRegistry[name].primaryKey);
      // Keep invalid progress in its FK group so related tables cannot
      // commit independently. No request may use a guessed checkpoint.
      let start: ReturnType<typeof progress>;
      let error: string | undefined;
      try {
        start = progress(db, user, c);
      } catch (e) {
        error = String(e);
      }
      const read = { checkpoint: start, force: fullReplay };
      this.streams.set(name, {
        c,
        error,
        start,
        read,
        changes: new Map(),
        historyId: "",
        upper: "",
      });
      if (!error) this.request.tables[name] = read;
    }
    this.request.uploadTables = [
      ...new Set(
        changes.map((c) => c.table).filter((t) => this.tracked.has(t))
      ),
    ];
  }

  accept(response: SyncResponse) {
    const result = response.rowSync;
    validateEnvelope(this.request, result);
    check(result);
    this.negotiated = true;
    this.checkLegacy(response);
    for (const item of this.items) {
      if (result.trackedPushConfirmed[item.tableName] === true)
        this.ids.add(item.id);
    }
    for (const table of this.request.uploadTables) {
      if (result.trackedPushConfirmed[table]) continue;
      const s = this.streams.get(table);
      if (s) s.error = "unconfirmed_push";
      else this.errors.push(`${table}: unconfirmed_push`);
    }
  }
  canComplete(item: OutboxItem) {
    return (
      !this.negotiated ||
      !this.tracked.has(item.tableName) ||
      this.ids.has(item.id)
    );
  }
  checkLegacy(response: SyncResponse) {
    if (
      this.negotiated !== !!response.rowSync ||
      (this.negotiated &&
        response.changes.some(
          (c) =>
            this.tracked.has(c.table) ||
            (!!this.scope && !this.scope.includes(c.table))
        ))
    )
      throw new Error("Mixed row sync modes");
  }
  // A successful lookup requires a fresh snapshot because the child may
  // have disappeared while the parent was being fetched.
  private async recoverParents(
    s: Stream,
    recovered?: string,
    recovery?: ParentRecovery,
    pullParents?: (names: string[]) => Promise<void>
  ) {
    const name = s.c.table;
    if (recovery?.scope.table !== name || !pullParents || s.unchanged) return;
    check(s.c.strategy === "snapshot");
    const missing = recovery.missing(this.db, s, this.ids);
    if (!missing.size) {
      recovery.reset();
      return;
    }
    const signature = recovery.signature(missing);
    if (recovered || !recovery.needsPull(signature)) {
      if (recovered === signature) recovery.remember(signature);
      // Keep missing rows in the authoritative key set so no local
      // copy can be deleted. Apply independent siblings and retry.
      for (const key of missing.keys()) s.changes.delete(key);
      s.blocked = true;
      this.errors.push(`${name}: missing parent (${missing.size})`);
      return;
    }
    await pullParents(recovery.scope.tables);
    s.read = { checkpoint: s.start, force: true };
    s.upper = "";
    s.last = undefined;
    s.completeKeys = undefined;
    s.changes.clear();
    return signature;
  }

  private async readStream(
    s: Stream,
    page: RowSyncResponse["tables"][string],
    client: WorkerClient,
    recovery?: ParentRecovery,
    pullParents?: (names: string[]) => Promise<void>
  ) {
    const name = s.c.table;
    let recovered: string | undefined;
    let stagedBytes = 0;
    for (;;) {
      if ("error" in page) {
        check(typeof page.error === "string" && page.error.length > 0);
        s.error = page.error;
        break;
      }
      stagedBytes += new TextEncoder().encode(JSON.stringify(page)).length;
      if (stagedBytes > 64 * 1024 * 1024)
        throw new Error("Staged comparison exceeded 64 MiB");
      if (stage(s, this.user, page)) {
        recovered = await this.recoverParents(
          s,
          recovered,
          recovery,
          pullParents
        );
        if (!recovered) break;
      }
      const rowSync: RowSyncRequest = {
        version: 2,
        uploadTables: [],
        tables: { [name]: s.read },
      };
      const next = await client.sync([], undefined, {
        rowSync,
        pageSize: 200,
        overrides: { pullTables: [name] },
      });
      validateEnvelope(rowSync, next.rowSync);
      check(next.rowSync && !next.changes.length && !next.nextCursor);
      page = next.rowSync.tables[name];
    }
  }

  async finish(
    response: SyncResponse,
    client: WorkerClient,
    verify?: () => Promise<void>,
    recovery?: ParentRecovery,
    pullParents?: (names: string[]) => Promise<void>
  ) {
    if (!this.negotiated || !response.rowSync) return;
    for (const [name, s] of this.streams) {
      if (s.error) continue;
      try {
        await this.readStream(
          s,
          response.rowSync.tables[name],
          client,
          recovery,
          pullParents
        );
      } catch {
        s.error = "incomplete_page";
      }
    }
    await verify?.();
    if ((await getSyncRuntime().getSqliteInstance()) !== this.db)
      throw new Error("Local image changed during sync");
    this.applyGroups();
  }

  private applyGroups() {
    for (const group of dependencies(this.db, [...this.streams.keys()])) {
      const tables = group
        .map((name) => this.streams.get(name))
        .filter((s): s is Stream => !!s);
      if (!tables.some((s) => s.error)) {
        try {
          const result = commitRows(this.db, this.user, tables, this.ids);
          this.applied += result.applied;
          this.held.push(...result.held);
          this.affected.push(...result.affected);
          continue;
        } catch (e) {
          const reason = /FOREIGN KEY|UNIQUE constraint/.test(String(e))
            ? "dependency_blocked"
            : String(e);
          this.errors.push(...tables.map((s) => `${s.c.table}: ${reason}`));
          continue;
        }
      }
      for (const s of tables)
        this.errors.push(`${s.c.table}: ${s.error ?? "dependency_blocked"}`);
    }
  }
}
