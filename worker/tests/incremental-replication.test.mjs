/**
 * Run the Worker against isolated Postgres tables and a SQLite replica.
 * Check bounded delivery, physical deletions and late uploads across scalar
 * and composite keys, including authorization and interrupted downloads.
 */

import assert from "node:assert/strict";
import { createHmac, randomBytes, randomUUID } from "node:crypto";
import { test } from "node:test";
import { pgSchema, text } from "drizzle-orm/pg-core";
import { drizzle } from "drizzle-orm/sql-js";
import { text as localText, sqliteTable } from "drizzle-orm/sqlite-core";
import postgres from "postgres";
import { migrationSql } from "../../src/row-sync-migration.ts";
import { progress } from "../../src/runtime/checkpoints.ts";
import {
  createSqliteWasmDatabase,
  initSqliteWasm,
} from "../../src/runtime/sqlite-wasm-adapter.ts";
import { SyncEngine } from "../../src/sync/engine.ts";
import { setSyncRuntime } from "../../src/sync/runtime-context.ts";
import { createWorker } from "../src/index.ts";

test("Bounded reads retain deletions and deliver backdated writes", (context) =>
  exercise(context));
for (const strategy of ["revision", "snapshot"]) {
  test(`a generic application can pair ${strategy} composite keys with the opposite scalar strategy`, (context) =>
    exercise(context, strategy));
}
async function exercise(testContext, strategy) {
  const url =
    process.env.OOSYNC_TEST_DATABASE_URL ??
    "postgresql://postgres:postgres@127.0.0.1:54322/postgres";
  assert.ok(
    ["localhost", "127.0.0.1", "[::1]"].includes(new URL(url).hostname) &&
      !new URL(url).search
  );
  const db = postgres(url, { max: 1, prepare: false, onnotice: () => {} });
  const n = `probe9596_${randomUUID().replaceAll("-", "")}`;
  const s = pgSchema(n);
  const t = s.table("items", {
    groupKey: text("group_key"),
    owner: text("owner"),
    category: text("category"),
    slot: text("slot"),
    value: text("value"),
    lastModifiedAt: text("last_modified_at"),
    eventAt: text("event_at"),
  });
  const log = s.table("sync_change_log", {
    tableName: text("table_name"),
    changedAt: text("changed_at"),
  });
  const pk = ["group_key", "owner", "category", "slot"];
  const c = {
    version: 2,
    strategy: strategy ?? "revision",
    schema: n,
    table: "items",
    owner: "owner",
    ownerType: "text",
    keys: pk.map((name) => ({ name, type: "text" })),
  };
  const scalar = {
    ...c,
    strategy: c.strategy === "snapshot" ? "revision" : "snapshot",
    table: "records",
    keys: [{ name: "id", type: "text" }],
  };
  const records = s.table("records", {
    id: text("id"),
    owner: text("owner"),
    label: text("label"),
    value: text("value"),
    lastModifiedAt: text("last_modified_at"),
  });
  const makeWorker = (maxTrackedPageBytes = 1500) =>
    createWorker({
      schemaTables: {
        records,
        items: t,
        sync_change_log: log,
        diagnostic: s.table("diagnostic", { id: text("id") }),
      },
      syncableTables: ["items", "records", "diagnostic"],
      tableRegistryCore: {
        diagnostic: {
          primaryKey: "id",
          uniqueKeys: null,
          timestamps: [],
          booleanColumns: [],
          supportsIncremental: false,
          hasDeletedFlag: false,
        },
        records: {
          rowSync: scalar,
          primaryKey: "id",
          uniqueKeys: ["owner", "label"],
          timestamps: ["last_modified_at"],
          booleanColumns: [],
          supportsIncremental: true,
          hasDeletedFlag: false,
        },
        items: {
          rowSync: c,
          primaryKey: pk,
          uniqueKeys: pk,
          timestamps: ["last_modified_at", "event_at"],
          booleanColumns: [],
          supportsIncremental: true,
          hasDeletedFlag: false,
        },
      },
      workerSyncConfig: {
        maxTrackedPageBytes,
        pull: {
          tableRules: {
            diagnostic: {
              kind: "rpc",
              functionName: `${n}.isolation`,
              paramMap: {},
            },
            records: { kind: "eqUserId", column: "owner" },
            items: { kind: "eqUserId", column: "owner" },
          },
        },
        push: { tableRules: { items: { denyDelete: false } } },
      },
    });
  let worker = makeWorker();
  const key = randomBytes(32).toString("hex"),
    owner = randomUUID();
  const signed = [
    { alg: "HS256", typ: "JWT" },
    { sub: owner, exp: Math.floor(Date.now() / 1000) + 600 },
  ]
    .map((x) => Buffer.from(JSON.stringify(x)).toString("base64url"))
    .join(".");
  const token = `${signed}.${createHmac("sha256", key).update(signed).digest("base64url")}`;
  const iso = (days) => new Date(Date.now() - 86400000 * days).toISOString();
  const before = iso(3),
    late = iso(2),
    eventAt = iso(5);
  const item = (slot, value, stamp = before, deleted = false) => {
    const keys = { groupKey: "g", owner, category: "x", slot };
    return {
      table: "items",
      rowId: JSON.stringify(keys),
      data: deleted ? keys : { ...keys, value, eventAt, lastModifiedAt: stamp },
      lastModifiedAt: stamp,
      deleted,
    };
  };
  async function sync(
    changes = [],
    read = {},
    pageSize = 1,
    uploadTables = changes.length ? ["items"] : [],
    status = 200,
    selection = { items: read },
    withRpc = false,
    legacy = false
  ) {
    const r = await worker.fetch(
      new Request("http://local.test/api/sync", {
        method: "POST",
        headers: {
          Authorization: `Bearer ${token}`,
          "Content-Type": "application/json",
        },
        body: JSON.stringify({
          schemaVersion: 1,
          changes,
          rowSync: legacy
            ? undefined
            : { version: 2, tables: selection, uploadTables },
          pageSize,
          pullTables: withRpc
            ? [...Object.keys(selection), "diagnostic"]
            : Object.keys(selection),
        }),
      }),
      {
        DATABASE_URL: withRpc
          ? `${url}?default_transaction_isolation=repeatable%20read`
          : url,
        BYPASS_HYPERDRIVE: "true",
        SUPABASE_URL: "http://127.0.0.1:54321",
        SUPABASE_JWT_SECRET: key,
      }
    );
    const resp = await r.json();
    assert.equal(r.status, status, JSON.stringify(resp));
    if (withRpc)
      assert.deepEqual(
        resp.changes.map((x) => [x.table, x.rowId]),
        [["diagnostic", "read committed"]]
      );
    else if (status === 200) assert.equal(resp.changes.length, 0);
    return resp.rowSync;
  }
  const replica = createSqliteWasmDatabase(await initSqliteWasm());
  replica.exec(`create table items(group_key text,owner text,category text,slot text,value text,event_at text,last_modified_at text,primary key(group_key,owner,category,slot));
 create table records(id text primary key,owner text,label text,last_modified_at text,value text,unique(owner,label));
 create table sync_push_queue(id text primary key,table_name text,row_id text,status text,operation text, changed_at text);
 create table sync_trigger_control(id integer,disabled integer);
 insert into sync_trigger_control values(1,0);`);
  // Route the actual engine client through the in-process Worker, using the
  // same signed identity as the other device. No remote service is involved.
  const storage = new Map();
  const previous = Object.getOwnPropertyDescriptor(globalThis, "localStorage");
  Object.defineProperty(globalThis, "localStorage", {
    configurable: true,
    value: {
      getItem: (k) => storage.get(k),
      setItem: (k, v) => storage.set(k, v),
      removeItem: (k) => storage.delete(k),
    },
  });
  testContext.after(() => {
    if (previous) Object.defineProperty(globalThis, "localStorage", previous);
    else delete globalThis.localStorage;
  });
  testContext.mock.method(globalThis, "fetch", (urlString, init) =>
    worker.fetch(new Request(urlString, init), {
      DATABASE_URL: url,
      BYPASS_HYPERDRIVE: "true",
      SUPABASE_URL: "http://127.0.0.1:54321",
      SUPABASE_JWT_SECRET: key,
    })
  );
  const selected = strategy ? ["items", "records"] : ["items"];
  setSyncRuntime({
    schema: {
      syncableTables: selected,
      tableRegistry: {
        items: { rowSync: c, primaryKey: pk },
        records: { rowSync: scalar, primaryKey: "id" },
      },
      tableSyncOrder: { items: 1, records: 2 },
    },
    syncPushQueue: sqliteTable("sync_push_queue", {
      id: localText("id"),
      tableName: localText("table_name"),
      rowId: localText("row_id"),
      operation: localText("operation"),
      changedAt: localText("changed_at"),
      status: localText("status"),
    }),
    logger: console,
    getSqliteInstance: async () => replica,
    loadOutboxBackupForUser: async () => null,
  });
  const engine = new SyncEngine(
    drizzle(replica),
    {
      auth: {
        getSession: async () => ({
          data: { session: { access_token: token } },
        }),
      },
    },
    owner,
    {
      pullOnly: true,
      requestOverridesProvider: async () => ({ pullTables: selected }),
    }
  );
  async function download(count) {
    const result = await engine.sync();
    assert.equal(result.success, true, JSON.stringify(result.errors));
    assert.equal(result.itemsSynced, count);
  }
  let created = false;
  try {
    await db.unsafe(`create schema ${n}`);
    created = true;
    await db.unsafe(`create table ${n}.records(id text primary key,owner text not null,label text,last_modified_at text,value text,unique(owner,label));
 create table ${n}.items(group_key text, owner text,category text,slot text,value text,event_at text,last_modified_at text,primary key(group_key,owner,category,slot));
 create function ${n}.isolation() returns table(id text) language sql as $$select current_setting('transaction_isolation')$$;
 create table ${n}.sync_change_log(table_name text primary key,changed_at text not null);
 create function ${n}.record_change() returns trigger language plpgsql as $$
 begin
 insert into ${n}.sync_change_log values(tg_table_name,to_char(clock_timestamp() at time zone 'UTC','YYYY-MM-DD"T"HH24:MI:SS.MS"Z"')) on conflict(table_name) do update set changed_at=excluded.changed_at;
 return null;end;$$;
 create trigger log_records after insert or update or delete on ${n}.records for each row execute function ${n}.record_change();
 create trigger record_change after insert or update or delete on ${n}.items for each row execute function ${n}.record_change();`);

    await db.unsafe(migrationSql([c, scalar]));
    if (strategy) {
      // A late upload can carry a timestamp older than both replicas.
      for (const table of selected)
        for (const op of ["insert", "update", "delete"])
          replica.run(
            `CREATE TRIGGER echo_${table}_${op} AFTER ${op} ON ${table} WHEN (SELECT disabled FROM sync_trigger_control)=0 BEGIN SELECT RAISE(ABORT,'echo'); END`
          );
      await download(0);
      const both = async (changes) =>
        sync(changes, {}, 5, selected, 200, { items: {}, records: {} });
      const entry = (id, value, deleted = false) => ({
        table: "records",
        rowId: id,
        deleted,
        data: { id, owner, label: id, value, lastModifiedAt: eventAt },
        lastModifiedAt: eventAt,
      });
      await both([
        item("a", "first", eventAt),
        item("b", "second", eventAt),
        entry("a", "alpha"),
        entry("b", "beta"),
      ]);
      await download(4);
      await db.unsafe(
        `insert into ${n}.records(id,owner,label) values('foreign','other','alpha');insert into ${n}.items(group_key,owner,category,slot) values('g','other','x','other')`
      );
      await both([item("a", "edited", eventAt), entry("a", "edited")]);
      const update = await engine.sync();
      assert.equal(update.success, true, JSON.stringify(update.errors));
      for (const [table, column] of [
        ["items", "value"],
        ["records", "value"],
      ]) {
        assert.equal(
          replica.exec(`SELECT count(*) FROM ${table}`)[0].values[0][0],
          2
        );
        assert.equal(
          replica.exec(
            `SELECT count(*) FROM ${table} WHERE ${column}='edited'`
          )[0].values[0][0],
          1
        );
      }
      await both([item("a", null, eventAt, true), entry("a", "edited", true)]);
      assert.equal((await engine.sync()).success, true);
      assert.deepEqual(replica.exec("select slot from items")[0].values, [
        ["b"],
      ]);
      assert.deepEqual(replica.exec("select id from records")[0].values, [
        ["b"],
      ]);
      await both([item("b", null, eventAt, true), entry("b", "beta", true)]);
      assert.equal((await engine.sync()).success, true);
      for (const table of selected)
        assert.equal(
          replica.exec(`select count(*) from ${table}`)[0].values[0][0],
          0
        );
      await download(0);
      await testContext.test(
        "an offline composite edit then delete and a second scalar delete drain the outbox",
        async () => {
          // Equivalent trigger keys can be serialized in different field orders.
          const key = { group_key: "g", owner, category: "x", slot: "offline" };
          replica.run(
            "insert into sync_push_queue values('insert','items',?,'pending','INSERT',?),('delete','items',?,'pending','DELETE',?),('again','records','b','pending','DELETE',?)",
            [
              JSON.stringify(key),
              eventAt,
              JSON.stringify({ slot: "offline", ...key }),
              eventAt,
              eventAt,
            ]
          );
          // A new server write for the other owner also advances both counters.
          await db.unsafe(
            `update ${n}.items set value='elsewhere' where owner='other'; update ${n}.records set value='elsewhere' where owner='other'`
          );
          const result = await engine.syncWithWorker({ pullOnly: false });
          assert.equal(result.success, true, JSON.stringify(result.errors));
          assert.deepEqual(result.rowSync.held, []);
          assert.equal(
            replica.exec("select count(*) from sync_push_queue")[0]
              .values[0][0],
            0
          );
          for (const contract of [c, scalar]) {
            const [{ head }] = await db.unsafe(
              `select revision::text head from ${n}.sync_change_log where table_name=$1`,
              [contract.table]
            );
            assert.equal(progress(replica, owner, contract).after, head);
          }
        }
      );
      return;
    }
    const write = await sync([
      item("M", "first"),
      item("T", "second"),
      item("W", "third"),
    ]);
    assert.deepEqual(write.trackedPushConfirmed, { items: true });
    const first = write.tables.items;
    assert.equal(first.upper, "4");
    assert.equal(first.changes[0].data.slot, "M");
    const checkpoint = {
      historyId: first.historyId,
      after: first.upper,
    };
    const read = { checkpoint };
    const mixedPage = await sync([], read, 10, [], 200, { items: read }, true);
    assert.equal(mixedPage.tables.items.upper, "4");
    await download(3);
    replica.run("update items set last_modified_at='2099-01-01'");
    assert.equal(progress(replica, owner, c).after, checkpoint.after);
    await sync([item("T", null, late, true)], read);
    const second = (await sync([], { cursor: first.cursor })).tables.items;
    assert.equal(second.upper, "4");
    assert.equal(second.changes[0].data.slot, "W");
    assert.ok(!second.cursor);
    const pull = (await sync([], read)).tables.items;
    assert.deepEqual(pull.changes, []);
    assert.deepEqual(pull.ids.map((k) => k.at(-1)).sort(), ["M", "W"]);
    await download(1);
    assert.deepEqual(
      replica.exec("select slot from items order by slot")[0].values,
      [["M"], ["W"]]
    );
    checkpoint.after = pull.upper;
    assert.deepEqual((await sync([], read)).tables.items.changes, []);
    const updates = (
      await sync(
        [item("F", "late", late), item("M", "updated", late)],
        read,
        10
      )
    ).tables.items;
    assert.deepEqual(
      updates.changes.map((x) => x.data.value),
      ["late", "updated"]
    );
    assert.ok(
      updates.changes.every(
        (x) => x.lastModifiedAt === late && x.data.eventAt === eventAt
      )
    );
    await db.unsafe(migrationSql([c, scalar]));
    assert.equal(
      (await sync([], read)).tables.items.historyId,
      checkpoint.historyId
    );
    assert.equal((await sync([], {}, 10)).tables.items.changes.length, 3);
    assert.equal(
      (await sync([], { cursor: `${first.cursor}bad` })).tables.items.error,
      "invalid_cursor"
    );
    await download(2);
    assert.deepEqual(
      replica.exec(
        "select slot,value,event_at,last_modified_at from items where slot in ('M','F') order by slot"
      )[0].values,
      [
        ["F", "late", eventAt, late],
        ["M", "updated", eventAt, late],
      ]
    );
    const other = randomUUID();
    const record = (id, label) => ({
      table: "records",
      data: { id, label, owner, lastModifiedAt: late },
      rowId: id,
      deleted: false,
      lastModifiedAt: late,
    });
    const readBoth = { items: read, records: {} };
    const foreign = record("foreign", "sibling");
    await db.unsafe(
      `insert into ${n}.records values ('foreign',$1,'original',$2)`,
      [other, late]
    );
    const forged = item("M", null, late, true);
    forged.data.owner = other;
    assert.equal(await sync([forged], read, 1, ["items"], 500), undefined);
    assert.equal(await sync([item("N", "new")], read, 1, [], 500), undefined);
    assert.equal(
      await sync([foreign], read, 1, ["records"], 500, readBoth),
      undefined
    );
    const foreignDelete = {
      ...foreign,
      deleted: true,
      data: { id: "foreign" },
    };
    const mixed = await sync(
      [foreignDelete, record("mine", "mine"), item("N", "new")],
      read,
      10,
      ["records", "items"],
      200,
      readBoth
    );
    assert.deepEqual(mixed.trackedPushConfirmed, {
      records: true,
      items: true,
    });
    // No row belonging to this caller remains at the foreign key.
    assert.equal(mixed.tables.records.error, undefined);
    assert.deepEqual(
      mixed.tables.records.changes.map((row) => row.rowId),
      ["mine"]
    );
    const mine = (await sync([], read, 1, [], 200, readBoth)).tables.records;
    assert.equal(mine.changes[0].rowId, "mine");
    assert.equal(mine.cursor, undefined);
    assert.equal(
      (await db.unsafe(`select owner from ${n}.records where id='foreign'`))[0]
        .owner,
      other
    );
    const erase = { ...foreignDelete, data: { id: "mine" }, rowId: "mine" };
    const removed = await sync([erase], read, 10, ["records"], 200, readBoth);
    assert.equal(removed.trackedPushConfirmed.records, true);
    assert.deepEqual(removed.tables.records.changes, []);
    assert.equal(
      (await sync([erase], read, 10, ["records"], 200, readBoth))
        .trackedPushConfirmed.records,
      true
    );
    // Recreate the absent scalar key without committing yet. A zero-row
    // delete waits at the counter and must see the recreation after commit.
    await db.unsafe("begin");
    const observer = postgres(url, { max: 1, onnotice: () => {} });
    let racing;
    try {
      await db.unsafe(`insert into ${n}.records values ('mine',$1,'mine',$2)`, [
        owner,
        late,
      ]);
      const [{ pid }] = await db`select pg_backend_pid() pid`;
      racing = sync([erase], read, 10, ["records"], 200, readBoth);
      const deadline = Date.now() + 5000;
      while (
        !(
          await observer`select exists(select from pg_stat_activity where ${pid}=any(pg_blocking_pids(pid))) blocked`
        )[0].blocked
      ) {
        if (Date.now() > deadline)
          throw new Error("Expected delete to wait for the capture counter");
      }
    } finally {
      await db.unsafe("commit");
      await observer.end();
    }
    assert.equal((await racing).trackedPushConfirmed.records, false);
    assert.equal(
      (await sync([erase], read, 10, ["records"], 200, readBoth))
        .trackedPushConfirmed.records,
      true
    );
    await testContext.test(
      "both generations check ownership and only replace unused identities",
      async () => {
        const write = async (changes, status, legacy = false) =>
          sync(changes, read, 10, ["records"], status, {}, false, legacy);
        for (const legacy of [true, false]) {
          assert.equal(await write([foreign], 500, legacy), undefined);
          const incomplete = record("bad", "bad");
          delete incomplete.data.id;
          assert.equal(await write([incomplete], 500, legacy), undefined);
          await write([record("first", "replace")], 200, legacy);
          await write([record("second", "replace")], 200, legacy);
          await write([record("occupied", "locked")], 200, legacy);
          await write([record("occupied", "replace")], 500, legacy);
          const local = await db.unsafe(
            `select id from ${n}.records where owner=$1 order by id`,
            [owner]
          );
          assert.deepEqual(
            local.map((r) => r.id),
            ["occupied", "second"]
          );
          await db.unsafe(`delete from ${n}.records where owner=$1`, [owner]);
        }
      }
    );
    await testContext.test(
      "a deferred commit failure publishes no map and rolls back stamps",
      async () => {
        await db.unsafe(`create function ${n}.late_failure() returns trigger language plpgsql as $$begin raise exception 'fixture commit rejected';end$$;
     create constraint trigger late_failure after insert on ${n}.records deferrable initially deferred for each row execute function ${n}.late_failure()`);
        const rev = async () =>
          (
            await db.unsafe(
              `select revision from ${n}.sync_change_log where table_name='records'`
            )
          )[0].revision;
        const before = await rev();
        assert.equal(
          await sync(
            [record("abort", "abort")],
            read,
            1,
            ["records"],
            500,
            readBoth
          ),
          undefined
        );
        assert.equal(await rev(), before);
        await db.unsafe(`drop trigger late_failure on ${n}.records`);
      }
    );
    await testContext.test(
      "continuous unrelated writes never move a snapshot target",
      async () => {
        const first = (
          await sync(
            [record("a", "1"), record("b", "2"), record("c", "3")],
            read,
            1,
            ["records"],
            200,
            { records: {} }
          )
        ).tables.records;
        let page = first;
        const ids = [];
        while (true) {
          ids.push(...page.changes.map((x) => x.rowId));
          assert.equal(page.upper, first.upper);
          if (page.complete) break;
          await db.unsafe(
            `update ${n}.records set label=label||'x' where owner=$1`,
            [other]
          );
          page = (
            await sync([], read, 1, [], 200, {
              records: { cursor: page.cursor },
            })
          ).tables.records;
        }
        assert.deepEqual(ids, ["a", "b", "c"]);
      }
    );
    await db.unsafe(`alter table ${n}.records disable trigger oosync_snapshot`);
    assert.equal(
      (await sync([], read, 10, [], 200, readBoth)).tables.records.error,
      "capture_invalid"
    );
    const missed = await sync([item("none", null, late, true)], read);
    assert.equal(missed.trackedPushConfirmed.items, true);
    const move = await sync([], read, 10);
    await db.unsafe(`update ${n}.items set owner=$1 where slot='N'`, [other]);
    const lost = (
      await sync([], {
        checkpoint: {
          historyId: move.tables.items.historyId,
          after: move.tables.items.upper,
        },
      })
    ).tables.items;
    assert.ok(lost.ids.every((k) => k[1] === owner && k[3] !== "N"));
    await testContext.test(
      "a superseded unread change waits for the next cycle after an empty terminal page",
      async () => {
        const checkpoint = { after: lost.upper, historyId: lost.historyId };
        const first = (
          await sync([item("P", "earlier"), item("Q", "moving")], {
            checkpoint,
          })
        ).tables.items;
        assert.ok(first.cursor);
        await sync([item("Q", "later")], { checkpoint });
        const empty = (await sync([], { checkpoint, cursor: first.cursor }))
          .tables.items;
        assert.equal(empty.upper, first.upper);
        assert.equal(empty.complete, true);
        assert.deepEqual(empty.changes, []);
        const next = (
          await sync([], { checkpoint: { ...checkpoint, after: empty.upper } })
        ).tables.items;
        assert.equal(next.changes[0].data.value, "later");
      }
    );
    await testContext.test(
      "only complete ID sets at or below the byte limit are delivered",
      async () => {
        const baseline = (await sync([], {}, 10)).tables.items;
        const request = {
          checkpoint: { after: baseline.upper, historyId: baseline.historyId },
        };
        const result = (
          await sync([item("P", null, late, true), item("Q", "café")], request)
        ).tables.items;
        assert.equal(result.changes.length, 1);
        assert.ok(result.ids.length);
        const size = Buffer.byteLength(JSON.stringify(result));
        try {
          for (const budget of [size + 1, size, size - 1]) {
            worker = makeWorker(budget);
            const page = (await sync([], request)).tables.items;
            if (budget >= size) {
              assert.equal(page.kind, "delta");
              assert.deepEqual(page.changes, result.changes);
              assert.deepEqual(new Set(page.ids), new Set(result.ids));
            } else {
              assert.equal(page.kind, "fullScanRequired");
              assert.deepEqual(page.changes, []);
              assert.equal(page.ids, undefined);
            }
          }
          worker = makeWorker();
          const tooBig = (await sync([item("Q", "a".repeat(2000))], request))
            .tables.items;
          assert.equal(tooBig.error, "oversize");
          await sync([item("Q", "ok")], request);
        } finally {
          worker = makeWorker();
        }
      }
    );
    await testContext.test(
      "shrinks a delta before switching to a full scan",
      async () => {
        worker = makeWorker(10000);
        try {
          const { upper, historyId } = (await sync([], {}, 10)).tables.items;
          const checkpoint = { after: upper, historyId };
          const big = "b".repeat(1000);
          const all = (
            await sync(
              [item("Q", null, late, true), item("r1", big), item("r2", big)],
              { checkpoint },
              10
            )
          ).tables.items;
          assert.equal(all.changes.length, 2);
          assert.ok(all.ids.length);
          const budget = Buffer.byteLength(JSON.stringify(all)) - 1;
          worker = makeWorker(budget);
          const first = (await sync([], { checkpoint }, 10)).tables.items;
          assert.equal(first.kind, "delta");
          assert.equal(first.changes.length, 1);
          assert.ok(first.cursor);
          assert.deepEqual(new Set(first.ids), new Set(all.ids));
          const last = (
            await sync([], { checkpoint, cursor: first.cursor }, 10)
          ).tables.items;
          assert.equal(last.complete, true);
          assert.deepEqual([...first.changes, ...last.changes], all.changes);
          assert.equal(last.ids, undefined);
          await sync([
            item("r1", null, late, true),
            item("r2", null, late, true),
          ]);
        } finally {
          worker = makeWorker();
        }
      }
    );
    await db.unsafe(
      `insert into ${n}.items(group_key,owner,category,slot) select 'g',$1,'x',generate_series(1,90)::text`,
      [owner]
    );
    assert.equal((await sync([], read)).tables.items.kind, "fullScanRequired");
    assert.equal(
      (await sync([], { ...read, force: true })).tables.items.kind,
      "snapshot"
    );
    await db.unsafe(`truncate ${n}.items`);
    assert.equal(
      (await sync([], read)).tables.items.error,
      "reconcile_required"
    );
  } finally {
    replica.close();
    await db.unsafe("rollback");
    if (created) await db.unsafe(`drop schema ${n} cascade`);
    await db.end();
  }
}
