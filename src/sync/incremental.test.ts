/**
 * Exercise complete replicas against a local SQLite database and simulated
 * Worker replies. Cover paging, upload acknowledgements, pending edits and
 * how failures affect checkpoints and the rest of the sync cycle.
 */

import { drizzle } from "drizzle-orm/sql-js";
import { sqliteTable, text } from "drizzle-orm/sqlite-core";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { progress } from "../runtime/checkpoints";
import {
  createSqliteWasmDatabase,
  type IRawSqliteDatabase,
  initSqliteWasm,
} from "../runtime/sqlite-wasm-adapter";
import type {
  RevisionChange,
  RowPage,
  SyncRequest,
  SyncResponse,
} from "../shared/protocol";
import { clearAdapterCache } from "./adapters";
import { SyncEngine } from "./engine";
import {
  getSyncRuntime,
  type SyncRuntime,
  setSyncRuntime,
} from "./runtime-context";
import { validateEnvelope } from "./worker-client";

const user = "owner";
const historyId = "2adbad85-fbf0-40c8-8319-cb0d92a531cb";
const time = "2026-12-01T11:02:03.456Z";
let raw: IRawSqliteDatabase;
let engine: SyncEngine;
let requests: SyncRequest[];
let handler: (r: SyncRequest) => SyncResponse;
const queue = sqliteTable("sync_push_queue", {
  id: text("id"),
  rowId: text("row_id"),
  changedAt: text("changed_at"),
  tableName: text("table_name"),
  operation: text("operation"),
  status: text("status"),
});
function change(id: string, revision: string, deleted = false): RevisionChange {
  return {
    table: "item",
    rowId: id,
    data: deleted
      ? { id }
      : { id, owner: user, value: "server", lastModifiedAt: time },
    deleted,
    lastModifiedAt: time,
    revision,
  };
}
function page(
  upper: string,
  changes: RevisionChange[],
  more: Partial<RowPage> = {},
  confirmed: Record<string, boolean> = {}
): SyncResponse {
  return {
    changes: [],
    syncedAt: time,
    rowSync: {
      version: 2,
      trackedPushConfirmed: confirmed,
      tables: {
        item: {
          historyId,
          removal: more.ids || more.kind === "fullScanRequired" ? upper : "0",
          upper,
          table: "item",
          user,
          kind: "delta",
          start: "1",
          complete: true,
          changes,

          ...more,
        },
      },
    },
  };
}
function enqueue(id: string, key = "a", status = "pending") {
  raw.run("INSERT INTO sync_push_queue VALUES(?,?,?,'item','DELETE',?)", [
    id,
    key,
    time,
    status,
  ]);
}
function rows() {
  return (
    raw.exec("SELECT id,value,last_modified_at FROM item ORDER BY id")[0]
      ?.values ?? []
  );
}
function state() {
  return progress(raw, user, contract());
}
function createEngine(
  options: ConstructorParameters<typeof SyncEngine>[3] = {},
  account: () => string = () => user
) {
  const db = drizzle(raw as unknown as Parameters<typeof drizzle>[0]);
  const auth = {
    auth: {
      getSession: async () => ({
        data: { session: { access_token: "token", user: { id: account() } } },
      }),
    },
  };
  return new SyncEngine(
    db,
    auth as unknown as ConstructorParameters<typeof SyncEngine>[1],
    user,
    options
  );
}
beforeEach(async () => {
  requests = [];
  const storage = new Map<string, string>();
  vi.stubGlobal("localStorage", {
    getItem: (key: string) => storage.get(key) ?? null,
    setItem: (key: string, value: string) => storage.set(key, value),
    removeItem: (key: string) => storage.delete(key),
  });
  vi.stubGlobal(
    "fetch",
    vi.fn(async (_: string, opts: { body: string }) => {
      const req = JSON.parse(opts.body);
      requests.push(req);
      return Response.json(handler(req));
    })
  );
  raw = createSqliteWasmDatabase(await initSqliteWasm());
  raw.exec(`CREATE TABLE sync_trigger_control(id INTEGER PRIMARY KEY,disabled INTEGER); INSERT INTO sync_trigger_control VALUES (1,0);
 CREATE TABLE sync_push_queue(id TEXT PRIMARY KEY,row_id TEXT,changed_at TEXT,table_name TEXT,operation TEXT,status TEXT);
 CREATE TABLE item(id TEXT PRIMARY KEY,owner TEXT,value TEXT,last_modified_at TEXT);
 INSERT INTO item VALUES ('a','owner','local','2099-01-01'),('b','owner','local','2099-01-01');
 CREATE TRIGGER echo AFTER UPDATE ON item WHEN (SELECT disabled FROM sync_trigger_control)=0 BEGIN SELECT RAISE(ABORT,'echo'); END;`);
  clearAdapterCache();
  setSyncRuntime({
    schema: {
      syncableTables: ["item"],
      tableRegistry: {
        item: {
          primaryKey: "id",
          uniqueKeys: null,
          timestamps: ["last_modified_at"],
          booleanColumns: [],
          supportsIncremental: true,
          hasDeletedFlag: false,
          rowSync: {
            version: 2,
            strategy: "revision",
            table: "item",
            schema: "public",
            owner: "owner",
            ownerType: "text",
            keys: [{ name: "id", type: "text" }],
          },
        },
      },
      tableToSchemaKey: { item: "item" },
      tableSyncOrder: { item: 1 },
    },
    localSchema: {
      item: sqliteTable("item", {
        id: text("id").primaryKey(),
        owner: text("owner"),
        value: text("value"),
        lastModifiedAt: text("last_modified_at"),
      }),
    },
    syncPushQueue: queue as unknown as SyncRuntime["syncPushQueue"],
    getSqliteInstance: async () => raw,
    loadOutboxBackupForUser: async () => null,
    clearOutboxBackupForUser: vi.fn(),
    replayOutboxBackup: vi.fn(),
    suppressSyncTriggers: vi.fn(),
    enableSyncTriggers: vi.fn(),
    logger: { info: vi.fn(), debug: vi.fn(), warn: vi.fn(), error: vi.fn() },
  });
  engine = createEngine();
  ensureProgress(raw);
  raw.run("insert into oosync_checkpoints values (?,?,?,?,?)", [
    user,
    "item",
    JSON.stringify(contract()),
    historyId,
    "1",
  ]);
});
afterEach(() => {
  raw.close();
  clearAdapterCache();
  vi.unstubAllGlobals();
});

import { ensureProgress } from "../runtime/checkpoints";
import { clearOldOutboxItems } from "./outbox";

function contract() {
  const c = getSyncRuntime().schema.tableRegistry.item.rowSync;
  if (!c) throw new Error("missing fixture");
  return c;
}
it("takes clean backdated live state, and only complete keys authorize absence", async () => {
  handler = () =>
    page("4", [change("b", "2"), change("c", "3")], { ids: ["c", "b"] });
  expect(await engine.sync()).toMatchObject({ success: true, itemsSynced: 3 });
  expect(rows()).toEqual([
    ["b", "server", time],
    ["c", "server", time],
  ]);
  handler = () => page("5", [], { start: "4" });
  expect((await engine.sync()).success).toBe(true);
  expect(rows()).toHaveLength(2);
  expect(state()?.after).toBe("5");
});
it.each(["pending", "failed", "in_progress"])(
  "holds %s work but applies siblings and retries from durable progress",
  async (status) => {
    handler = () => {
      if (!raw.exec("SELECT id FROM sync_push_queue")[0].values.length)
        enqueue("dirty", "a", status);
      return page("3", [change("b", "2")], { ids: ["b"] });
    };
    expect((await engine.sync()).rowSync?.held).toEqual(["item"]);
    expect(rows().map((r) => r[1])).toEqual(["local", "server"]);
    expect(state()?.after).toBe("1");
    const bytes = raw.export();
    raw.close();
    raw = createSqliteWasmDatabase(await initSqliteWasm(), bytes);
    raw.run("DELETE FROM sync_push_queue");
    handler = () => page("3", [change("b", "2")], { ids: ["b"] });
    expect((await createEngine().sync()).success).toBe(true);
    expect(rows()).toEqual([["b", "server", time]]);
  }
);
it("retains a new edit after exact upload acknowledgment even if the next page fails", async () => {
  enqueue("original");
  handler = (r) => {
    if (r.changes.length) {
      enqueue("next");
      return page(
        "4",
        [change("b", "3")],
        { complete: false, cursor: "more", ids: ["b"] },
        { item: true }
      );
    }
    throw new Error("interrupted");
  };
  expect((await engine.sync()).success).toBe(false);
  expect(requests.map((r) => r.changes.length)).toEqual([1, 0]);
  expect(raw.exec("select id from sync_push_queue")[0].values).toEqual([
    ["next"],
  ]);
  expect(rows()).toHaveLength(2);
  expect(state()?.after).toBe("1");
});
it("replaces an oversized comparison with a fresh write-free snapshot", async () => {
  enqueue("delete");
  handler = (r) =>
    r.changes.length
      ? page(
          "4",
          [],
          { kind: "fullScanRequired", complete: false },
          { item: true }
        )
      : page("7", [{ ...change("b", "3"), revision: undefined }], {
          kind: "snapshot",
        });
  expect((await engine.sync()).success).toBe(true);
  expect(requests[1].changes).toEqual([]);
  expect(requests[1].rowSync?.tables.item.force).toBe(true);
  expect(state()?.after).toBe("7");
  expect(rows()).toEqual([["b", "server", time]]);
});
it.each([true, false])(
  "keeps confirmation across an interrupted fallback and applies only the fresh result (empty=%s)",
  async (empty) => {
    enqueue("upload");
    const original = rows();
    const overflow = (confirmed: Record<string, boolean>) =>
      page("4", [], { kind: "fullScanRequired", complete: false }, confirmed);
    const snapshotRow = { ...change("b", "3"), revision: undefined };
    handler = (r) => {
      if (r.changes.length) return overflow({ item: true });
      if (r.rowSync?.tables.item.force && !r.rowSync.tables.item.cursor)
        return page("6", [snapshotRow], {
          kind: "snapshot",
          complete: false,
          cursor: "end",
        });
      throw new Error("interrupted");
    };
    expect((await engine.sync()).success).toBe(false);
    expect(requests.map((r) => r.changes.length)).toEqual([1, 0, 0]);
    expect(rows()).toEqual(original);
    expect(state()?.after).toBe("1");
    expect(raw.exec("SELECT id FROM sync_push_queue")[0].values).toEqual([]);
    handler = (r) =>
      r.rowSync?.tables.item.force
        ? page(
            "8",
            empty
              ? []
              : [
                  {
                    ...snapshotRow,
                    data: { ...snapshotRow.data, value: "newer" },
                  },
                ],
            { kind: "snapshot" }
          )
        : overflow({});
    expect((await engine.sync()).success).toBe(true);
    expect(requests.map((r) => r.changes.length)).toEqual([1, 0, 0, 0, 0]);
    expect(rows()).toEqual(empty ? [] : [["b", "newer", time]]);
    expect(state()?.after).toBe("8");
  }
);
it.each<Partial<RowPage>>([
  { ids: ["b", "b"] },
  { ids: [] },
  { start: "0" },
  { user: "alien" },
  { upper: "9223372036854775808" },
  { previous: "bad" },
  { complete: false },
  { historyId: "bad" },
  { kind: "unchanged" },
  { changes: [change("b", "6")] },
  { changes: [change("b", "3"), change("b", "4")] },
])(
  "rejects contradictory pages without granting absence %#",
  async (invalid) => {
    handler = () => page("4", [change("b", "3")], invalid);
    expect((await engine.sync()).success).toBe(false);
    expect(state()?.after).toBe("1");
    expect(rows()).toHaveLength(2);
  }
);
it("rolls back deletion, suppression and checkpoint on storage failure", async () => {
  raw.run(
    "create trigger quota before update on oosync_checkpoints begin select raise(abort,'quota'); end"
  );
  handler = () => page("4", [], { ids: [] });
  expect((await engine.sync()).success).toBe(false);
  expect(rows()).toHaveLength(2);
  expect(state()?.after).toBe("1");
  expect(
    raw.exec("select disabled from sync_trigger_control")[0].values
  ).toEqual([[0]]);
});
it("prevents old failed entries expiring before runtime adoption", async () => {
  enqueue("old", "a", "failed");
  raw.run("update sync_push_queue set changed_at='1999-01-01'");
  const db = drizzle(raw as unknown as Parameters<typeof drizzle>[0]);
  await clearOldOutboxItems(db, 1, ["item"]);
  await clearOldOutboxItems(db, 1, null);
  expect(raw.exec("select id from sync_push_queue")[0].values).toEqual([
    ["old"],
  ]);
  await clearOldOutboxItems(db, 1, []);
  expect(raw.exec("select id from sync_push_queue")[0].values).toEqual([]);
});
it("rejects downgrade and inexact confirmation maps", () => {
  const request = { version: 2 as const, tables: {}, uploadTables: ["item"] };
  expect(() => validateEnvelope(request, undefined)).toThrow();
  expect(() =>
    validateEnvelope(request, {
      version: 2,
      tables: {},
      trackedPushConfirmed: { other: true },
    })
  ).toThrow();
});

it("keeps an old checkpoint and independent snapshot siblings after one complete parent miss", async () => {
  const c = contract();
  c.strategy = "snapshot";
  raw.run("UPDATE oosync_checkpoints SET contract=?", [JSON.stringify(c)]);
  raw.run("CREATE TABLE library (id text PRIMARY KEY)");
  raw.run("INSERT INTO library values ('here')");
  const runtime = getSyncRuntime();
  runtime.schema.syncableTables = ["item", "library"];
  const peer = createEngine({
    parentRecovery: {
      table: "item",
      parent: "library",
      column: "parent",
      key: "id",
      tables: ["library"],
    },
  });
  const snapshot = () =>
    page(
      "4",
      ["a", "b"].map((id) => ({
        ...change(id, "3"),
        data: {
          ...change(id, "3").data,
          parent: id === "a" ? "missing" : "here",
        },
        revision: undefined,
      })),
      { kind: "snapshot" }
    );
  handler = (r) =>
    r.pullTables?.[0] === "library"
      ? {
          changes: [],
          syncedAt: time,
          rowSync: { version: 2, tables: {}, trackedPushConfirmed: {} },
        }
      : snapshot();
  const result = await peer.sync();
  expect(result.errors).toEqual(["item: missing parent (1)"]);
  expect(rows().map((r) => r[1])).toEqual(["local", "server"]);
  expect(state()?.after).toBe("1");
  expect(requests[1].lastSyncAt).toBeUndefined();
  expect(requests[1].changes).toEqual([]);
  expect(requests[2].rowSync?.tables.item.force).toBe(true);
  await peer.sync();
  expect(requests[3].lastSyncAt).toBe(time);
  expect(requests.filter((r) => r.pullTables?.[0] === "library")).toHaveLength(
    1
  );
  raw.run("INSERT INTO library VALUES ('missing')");
  expect((await peer.sync()).success).toBe(true);
  expect(state()?.after).toBe("4");
});
it("keeps the legacy watermark and excluded checkpoints across an empty intersection", async () => {
  handler = () => ({
    syncedAt: time,
    changes: [],
    rowSync: { version: 2, tables: {}, trackedPushConfirmed: {} },
  });
  const result = await engine.syncWithWorker({
    tables: ["item"],
    force: true,
    requestOverrides: { pullTables: [] },
  });
  expect(result.scoped).toBe(true);
  expect(requests[0].pullTables).toEqual([]);
  expect(requests[0].rowSync?.tables).toEqual({});
  expect(engine.getLastSyncTimestamp()).toBeNull();
  expect(state()?.after).toBe("1");
});
it("does not replace another owner's row or infer deletion on unverified adoption", async () => {
  raw.run("drop trigger echo");
  raw.run("update item set owner='other' where id='a'");
  handler = () => page("3", [change("a", "2")]);
  expect((await engine.sync()).success).toBe(false);
  expect(state()?.after).toBe("1");
  raw.run("delete from oosync_checkpoints");
  handler = () => page("3", [], { kind: "snapshot", start: "0" });
  expect((await engine.sync()).errors[0]).toContain(
    "Unverified local replica requires reconciliation"
  );
  expect(state()).toBeUndefined();
  expect(rows()).toHaveLength(2);
});
it("leaves unconfirmed work and never applies while capture is disabled", async () => {
  enqueue("pending");
  handler = () => page("3", [], { ids: [] }, { item: false });
  expect((await engine.sync()).success).toBe(false);
  expect(raw.exec("select id from sync_push_queue")[0].values).toEqual([
    ["pending"],
  ]);
  raw.run("UPDATE sync_trigger_control SET disabled=1");
  expect((await engine.sync()).success).toBe(false);
  expect(requests).toHaveLength(1);
  expect(rows()).toHaveLength(2);
});
it("reports a failed durable save and retries persistence before advancing legacy time", async () => {
  const persistDb = vi
    .fn()
    .mockRejectedValueOnce(new Error("disk full"))
    .mockResolvedValue(undefined);
  getSyncRuntime().persistDb = persistDb;
  handler = () => page("3", [], { ids: [] });
  expect((await engine.sync()).success).toBe(false);
  expect(engine.getLastSyncTimestamp()).toBeNull();
  handler = () => page("3", [], { start: "3", kind: "unchanged" });
  expect((await engine.sync()).success).toBe(true);
  expect(persistDb).toHaveBeenCalledTimes(2);
  expect(rows()).toEqual([]);
});

it("rolls back an identity replacement until an omitted cascading child is accounted for", async () => {
  raw.run("PRAGMA foreign_keys=ON");
  raw.run(
    "CREATE TABLE child(id TEXT PRIMARY KEY, parent TEXT REFERENCES item(id) ON DELETE CASCADE)"
  );
  raw.run("INSERT INTO child VALUES('local','a')");
  handler = () => page("4", [change("c", "3")], { ids: ["b", "c"] });
  expect((await engine.sync()).success).toBe(false);
  expect(state()?.after).toBe("1");
  expect(raw.exec("SELECT parent FROM child")[0].values).toEqual([["a"]]);
  expect(rows().map((r) => r[0])).toEqual(["a", "b"]);
  raw.run("DELETE FROM child");
  expect((await engine.sync()).success).toBe(true);
  expect(rows().map((r) => r[0])).toEqual(["b", "c"]);
});
function queueWrite(
  id: string,
  key: string,
  operation: string,
  table = "item"
) {
  raw.run("insert into sync_push_queue values(?,?,?,?,?,?)", [
    id,
    key,
    time,
    table,
    operation,
    "pending",
  ]);
}
function queued() {
  return raw
    .exec("select id from sync_push_queue order by rowid")[0]
    .values.flat();
}
function addLegacy() {
  const rt = getSyncRuntime();
  rt.schema.tableRegistry = {
    ...rt.schema.tableRegistry,
    legacy: {
      ...rt.schema.tableRegistry.item,
      rowSync: undefined,
      supportsIncremental: false,
    },
  };
  rt.schema.tableToSchemaKey.legacy = "legacy";
  rt.schema.syncableTables = ["item", "legacy"];
  rt.localSchema.legacy = sqliteTable("legacy", {
    id: text("id").primaryKey(),
    value: text("value"),
    lastModifiedAt: text("last_modified_at"),
  });
  raw.exec(
    "create table legacy(id text primary key,value text,last_modified_at text); insert into legacy values('l','local','2000-01-01')"
  );
}
it("confirms one delete for pending insert and update, retaining all IDs until acceptance", async () => {
  raw.run("delete from item where id='a'");
  queueWrite("insert", "a", "INSERT");
  queueWrite("update", "a", "UPDATE");
  enqueue("delete");
  handler = () => page("3", [], { ids: ["b"] }, { item: false });
  expect((await engine.sync()).success).toBe(false);
  expect(queued()).toEqual(["insert", "update", "delete"]);
  handler = () => page("3", [], { ids: ["b"] }, { item: true });
  expect(await engine.sync()).toMatchObject({
    success: true,
    rowSync: { held: [] },
  });
  for (const r of requests)
    expect(r.changes).toMatchObject([{ deleted: true, rowId: "a" }]);
  expect(queued()).toEqual([]);
  expect(state()?.after).toBe("3");
});
it("drains more than a batch of deleted drafts and still sends a legacy edit", async () => {
  addLegacy();
  for (let i = 0; i < 101; i++) queueWrite(`A${i}`, `k${i}`, "INSERT");
  for (let i = 0; i < 101; i++) enqueue(`B${i}`, `k${i}`);
  queueWrite("Z", "l", "UPDATE", "legacy");
  handler = () => page("3", [], { ids: ["a", "b"] }, { item: true });
  expect((await engine.sync()).rowSync?.held).toEqual(["item"]);
  expect(requests[0].changes).toHaveLength(100);
  expect(queued()).toHaveLength(3);
  expect((await engine.sync()).rowSync?.held).toEqual([]);
  expect(requests[1].changes.map((c) => c.table)).toEqual(["legacy", "item"]);
  expect(queued()).toEqual([]);
  expect(state()?.after).toBe("3");
});
it("reports unexplained missing rows without starving a later upload", async () => {
  addLegacy();
  queueWrite("A", "gone", "UPDATE");
  queueWrite("Z", "l", "UPDATE", "legacy");
  handler = () => page("3", [], { ids: ["a", "b"] });
  const result = await createEngine({ batchSize: 1 }).sync();
  expect(result.errors[0]).toContain("missing local row");
  expect(requests[0].changes).toMatchObject([{ table: "legacy" }]);
  expect(queued()).toEqual(["A"]);
  expect(state()?.after).toBe("1");
});
it("uses the live row on delete then recreate, preserving edits made in flight", async () => {
  enqueue("delete");
  queueWrite("recreate", "a", "INSERT");
  handler = () => {
    queueWrite("new", "a", "UPDATE");
    return page("3", [], { ids: ["a", "b"] }, { item: true });
  };
  expect((await engine.sync()).rowSync?.held).toEqual(["item"]);
  expect(requests[0].changes).toMatchObject([
    { deleted: false, data: { id: "a", value: "local" } },
  ]);
  expect(queued()).toEqual(["new"]);
});
it("a manual replay with a dirty tracked row does not repeat legacy or forced reads", async () => {
  enqueue("dirty", "a", "failed");
  engine.clearLastSyncTimestamp();
  handler = (r) =>
    r.rowSync?.tables.item.force
      ? page("3", [{ ...change("b", "2"), revision: undefined }], {
          kind: "snapshot",
        })
      : page("3", [], { ids: ["b"] });
  for (let i = 0; i < 3; i++) {
    const result = await engine.sync();
    expect(result.rowSync).toMatchObject({
      held: ["item"],
      incompleteBaseline: false,
      legacyComplete: true,
    });
    expect(state()?.after).toBe("1");
  }
  expect(requests.map((r) => r.lastSyncAt)).toEqual([undefined, time, time]);
  expect(requests.map((r) => r.rowSync?.tables.item.force)).toEqual([
    true,
    false,
    false,
  ]);
});
it("distinguishes a held first baseline from a dirty unchanged table", async () => {
  enqueue("dirty", "a", "failed");
  handler = () => page("1", [], { kind: "unchanged" });
  expect((await engine.sync()).rowSync?.held).toEqual([]);
  raw.run("delete from oosync_checkpoints");
  handler = () =>
    page("3", [{ ...change("b", "2"), revision: undefined }], {
      start: "0",
      kind: "snapshot",
    });
  expect((await engine.sync()).rowSync).toMatchObject({
    held: ["item"],
    incompleteBaseline: true,
    legacyComplete: true,
  });
  expect(state()).toBeUndefined();
});
it("keeps invalid progress out of the request and continues legacy uploads", async () => {
  addLegacy();
  raw.run("update oosync_checkpoints set contract='old'");
  queueWrite("z", "l", "UPDATE", "legacy");
  handler = () => ({
    changes: [],
    syncedAt: time,
    rowSync: { version: 2, tables: {}, trackedPushConfirmed: {} },
  });
  const result = await engine.sync();
  expect(result.errors[0]).toContain("Replica definition changed");
  expect(requests[0].rowSync?.tables).toEqual({});
  expect(requests[0].changes).toMatchObject([{ table: "legacy" }]);
  expect(queued()).toEqual([]);
  expect(engine.getLastSyncTimestamp()).toBe(time);
});
it("lets a pending legacy edit win without treating a blocked child cascade as a skip", async () => {
  addLegacy();
  raw.run(
    "create trigger guard before update on legacy begin select raise(abort,'Pending local edit: legacy'); end"
  );
  handler = () => {
    queueWrite("local", "l", "UPDATE", "legacy");
    return {
      ...page("3", [], { ids: ["a", "b"] }),
      changes: [
        {
          table: "legacy",
          rowId: "l",
          deleted: false,
          data: { id: "l", value: "remote", lastModifiedAt: time },
          lastModifiedAt: time,
        },
      ],
    };
  };
  const remote = handler;
  const result = await engine.sync();
  expect(result.errors).toEqual([]);
  expect(raw.exec("select value from legacy")[0].values).toEqual([["local"]]);
  expect(queued()).toEqual(["local"]);
  handler = () => page("3", [], { start: "3", kind: "unchanged" });
  expect((await engine.sync()).success).toBe(true);
  expect(requests[1].changes).toMatchObject([
    { table: "legacy", data: { value: "local" } },
  ]);
  expect(queued()).toEqual([]);

  raw.exec(
    "drop trigger guard;create trigger guard before update on legacy begin select raise(abort,'Pending local edit: child'); end"
  );
  handler = (r) => ({
    ...page("3", [], { start: "3", kind: "unchanged" }),
    changes: remote(r).changes,
  });
  expect((await engine.sync()).errors[0]).toContain(
    "Pending local edit: child"
  );
});

it("keeps all coalesced IDs and the old checkpoint on an account switch during upload", async () => {
  let active = user;
  const peer = createEngine({}, () => active);
  queueWrite("insert", "gone", "INSERT");
  enqueue("delete", "gone");
  handler = () => {
    active = "other";
    return page("3", [], { ids: [] }, { item: true });
  };
  const result = await peer.sync();
  expect(result.errors).toContain("Sync session changed");
  expect(queued()).toEqual(["insert", "delete"]);
  expect(rows()).toHaveLength(2);
  expect(state()?.after).toBe("1");
  expect(peer.getLastSyncTimestamp()).toBeNull();
});

it("defers the whole key when a superseding delete cannot be uploaded", async () => {
  queueWrite("insert", "gone", "INSERT");
  enqueue("delete", "gone");
  handler = () => page("3", [], { ids: ["a", "b"] });
  expect(await engine.syncWithWorker({ allowDeletes: false })).toMatchObject({
    success: true,
    rowSync: { held: ["item"] },
  });
  expect(requests[0].changes).toEqual([]);
  expect(queued()).toEqual(["insert", "delete"]);
});
