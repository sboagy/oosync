/**
 * Verify generated Postgres capture against real transactions. Exercise
 * installation checks, competing writers and the consistency of a page read
 * when a row is deleted concurrently.
 */

import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mkdtempSync, readFileSync, rmSync, statSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import postgres from "postgres";
import { generateCapture } from "../../src/row-sync-migration.ts";

test("generated capture is immutable, ordered by owner and transactional", async () => {
  const url = new URL(
    process.env.OOSYNC_TEST_DATABASE_URL ??
      "postgresql://postgres:postgres@127.0.0.1:54322/postgres"
  );
  assert.ok(
    ["localhost", "127.0.0.1", "[::1]"].includes(url.hostname) && !url.search
  );
  const schema = `rowtest_${randomUUID().replaceAll("-", "")}`;
  const config = {
    pull: { tableRules: { child: { kind: "eqUserId", column: "owner" } } },
  };
  const dir = mkdtempSync(join(tmpdir(), "oosync-"));
  const path = join(dir, "20260101000000_capture.sql");
  const build = (check, emit = false) =>
    generateCapture(
      { tables: { child: { strategy: "revision" } } },
      { schema, databaseUrl: url.toString(), check },
      ["child"],
      { child: { primaryKey: "id" } },
      config,
      emit ? path : undefined
    );
  const client = () =>
    postgres(url.toString(), { prepare: false, max: 1, onnotice: () => {} });
  const db = client(),
    peer = client(),
    observer = client();
  const log = `${schema}.sync_change_log`;
  let created = false;
  try {
    await db.unsafe(`create schema ${schema}`);
    created = true;
    await db.unsafe(`create table ${schema}.parent(id int primary key);
 create table ${schema}.child(id integer primary key, parent_id int references ${schema}.parent on delete cascade,owner text not null);
 insert into ${schema}.parent values(1);insert into ${schema}.child values(1,1,'u')`);
    await assert.rejects(build(false, true), /Missing prerequisite/);
    await db.unsafe(`create table ${log}(table_name text primary key,changed_at text not null);
    comment on table ${log} is 'Already documented.';
    insert into ${log} values('child','unchanged');
    create function ${schema}.touch() returns trigger language plpgsql as $$ begin
    insert into ${log}(table_name,changed_at) values(tg_table_name,clock_timestamp()::text)
    on conflict(table_name) do update set changed_at=excluded.changed_at;return null;end$$;
    create trigger touch after insert or update or delete on ${schema}.child for each row execute function ${schema}.touch();`);
    await assert.rejects(build(true, true), /without --check/);
    await assert.rejects(build(false), /Missing or mismatched/);
    await assert.rejects(build(true), /Missing or mismatched/);
    await build(false, true);
    await assert.rejects(build(false, true), /EEXIST/);
    const sql = readFileSync(path, "utf8"),
      time = statSync(path).mtimeMs;
    await db.unsafe(sql);
    const state = async () =>
      (
        await observer.unsafe(
          `select changed_at,revision::text r,last_removal_revision::text d,history_id h from ${log} where table_name='child'`
        )
      )[0];
    const initial = await state();
    assert.equal(initial.changed_at, "unchanged");
    assert.equal(initial.r, "1");
    await db.unsafe(sql);
    assert.deepEqual(await state(), initial);
    await build(false);
    await build(true);
    assert.equal(statSync(path).mtimeMs, time);
    await assert.rejects(build(false, true), /Existing/);
    const [{ pid }] = await peer`select pg_backend_pid() pid`;
    await db.unsafe("begin");
    await db.unsafe(`insert into ${schema}.child values(2,1,'u')`);
    const waiting = peer
      .unsafe(`insert into ${schema}.child values(3,1,'other',-100)`)
      .execute();
    try {
      const start = Date.now();
      while (
        !(await observer`select cardinality(pg_blocking_pids(${pid})) n`)[0].n
      )
        if (Date.now() - start > 5000) throw new Error("writer did not block");
      assert.deepEqual(await state(), initial);
    } finally {
      await db.unsafe("rollback");
      await waiting;
    }
    assert.equal((await state()).r, "2");
    await db.unsafe(
      `begin;savepoint a;delete from ${schema}.child;rollback to a;commit`
    );
    assert.equal((await state()).d, "0");
    await db.unsafe(
      `update ${schema}.child set id=4,owner='other',oosync_revision=999 where id=1`
    );
    assert.equal((await state()).d, "4");
    await db.unsafe(
      `insert into ${schema}.child values(4,1,'other') on conflict(id) do update set owner=excluded.owner`
    );
    assert.equal((await state()).r, "6");
    const [max] = await db.unsafe(
      `select max(oosync_revision)::text v from ${schema}.child`
    );
    assert.equal(max.v, "6");
    await db.unsafe(`delete from ${schema}.parent`);
    assert.equal((await state()).d, "8");
    await db.unsafe(`truncate ${schema}.child`);
    assert.notEqual((await state()).h, initial.h);
    assert.equal((await state()).r, "1");
    await assert.rejects(
      db.unsafe(`update ${log} set last_removal_revision=2`),
      /check constraint/
    );
    await db.unsafe(
      `alter table ${schema}.child disable trigger zz_oosync_stamp`
    );
    await assert.rejects(build(true), /mismatched/);
  } finally {
    await db.unsafe("rollback");
    if (created) await db.unsafe(`drop schema ${schema} cascade`);
    await Promise.all([db.end(), peer.end(), observer.end()]);
    rmSync(dir, { recursive: true, force: true });
  }
});

import { PgDialect } from "drizzle-orm/pg-core";
import { pageQuery } from "../src/row-sync.ts";

test("one tracked read sees a single snapshot across a deletion barrier, split reads do not", async () => {
  const url = new URL(
    process.env.OOSYNC_TEST_DATABASE_URL ??
      "postgresql://postgres:postgres@127.0.0.1:54322/postgres"
  );
  assert.ok(
    ["localhost", "127.0.0.1", "[::1]"].includes(url.hostname) && !url.search
  );
  const schema = `barrier_${randomUUID().replaceAll("-", "")}`;
  const make = () =>
    postgres(url.toString(), { max: 1, prepare: false, onnotice: () => {} });
  const a = make(),
    b = make();
  const c = {
    schema,
    table: "book",
    owner: "reader",
    strategy: "revision",
    keys: [{ name: "id", type: "integer" }],
  };
  const query = (after) =>
    new PgDialect().sqlToQuery(
      pageQuery(c, "owner", { checkpoint: { after } }, undefined, 5, 1048576)
    );
  const read = async (after) => {
    const q = query(after);
    return (await a.unsafe(q.sql, q.params))[0];
  };
  let created = false;
  try {
    await b.unsafe(`create schema ${schema}`);
    created = true;
    await b.unsafe(`create table ${schema}.book(id int primary key,reader text,oosync_revision bigint);
 create table ${schema}.sync_change_log(table_name text,history_id uuid,revision bigint,last_removal_revision bigint)`);
    const [{ pid }] = await a`select pg_backend_pid() pid`;
    const reset = () =>
      b.unsafe(`truncate ${schema}.book,${schema}.sync_change_log;
 insert into ${schema}.book values(1,'owner',4);
 insert into ${schema}.sync_change_log values('book',gen_random_uuid(),4,3)`);
    const mutate = () =>
      b.unsafe(`delete from ${schema}.book;insert into ${schema}.book values(2,'owner',6);
 update ${schema}.sync_change_log set revision=6,last_removal_revision=5`);
    await reset();
    const q = query("2");
    assert.ok(!q.sql.includes(";"));
    const blocked = q.sql.replace(
      "select h.revision",
      `select pg_advisory_xact_lock(${pid}),h.revision`
    );
    assert.notEqual(blocked, q.sql);
    await b`select pg_advisory_lock(${pid})`;
    const wait = a.unsafe(blocked, q.params).execute();
    try {
      const started = Date.now();
      while (
        !(
          await b`select pg_backend_pid()=any(pg_blocking_pids(${pid})) blocked`
        )[0].blocked
      ) {
        if (Date.now() - started > 5000)
          throw new Error("reader did not reach statement barrier");
      }
      await mutate();
    } finally {
      await b`select pg_advisory_unlock(${pid})`;
    }
    const [before] = await wait;
    assert.equal(before.head, "4");
    assert.equal(before.removal, "3");
    assert.deepEqual(before.ids, [1]);
    assert.equal(before.entries[0].data.id, 1);
    const after = await read(before.head);
    assert.equal(after.head, "6");
    assert.deepEqual(after.ids, [2]);
    assert.equal(after.entries[0].data.id, 2);
    // Negative control. A second statement at read committed loses the original ID set.
    await reset();
    const broken = await read("2");
    await mutate();
    const ids = (await read("2")).ids;
    assert.ok(!ids.includes(broken.entries[0].data.id));
  } finally {
    if (created) await b.unsafe(`drop schema ${schema} cascade`);
    await Promise.all([a.end(), b.end()]);
  }
});
