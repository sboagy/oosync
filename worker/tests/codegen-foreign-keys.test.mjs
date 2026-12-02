import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import path from "node:path";
import { after, before, test } from "node:test";
import { pathToFileURL } from "node:url";
import { promisify } from "node:util";
import { getTableName } from "drizzle-orm";
import { getTableConfig } from "drizzle-orm/sqlite-core";
import postgres from "postgres";
import {
  createSqliteWasmDatabase,
  initSqliteWasm,
} from "../../src/runtime/sqlite-wasm-adapter.ts";

const url = new URL(
  process.env.OOSYNC_TEST_DATABASE_URL ??
    "postgresql://postgres:postgres@127.0.0.1:54322/postgres"
);
before(() => {
  assert.equal(
    url.search,
    "",
    "Test URLs must not contain connection overrides"
  );
  assert.ok(
    ["localhost", "127.0.0.1", "[::1]"].includes(url.hostname),
    "Codegen integration tests require local Postgres"
  );
});
const client = postgres(url.toString(), {
  max: 1,
  prepare: false,
  connect_timeout: 5,
});
after(() => client.end({ timeout: 5 }));

async function fixture(run) {
  const schema = `fk_codegen_${randomUUID().replaceAll("-", "")}`;
  const directory = await mkdtemp(path.join(process.cwd(), ".fk-codegen-"));
  let created = false;
  try {
    await client.unsafe(`create schema ${schema}`);
    created = true;
    const outputs = Object.fromEntries(
      [
        "sqliteSchemaFile",
        "tableMetaFile",
        "appTableMetaFile",
        "workerPgSchemaFile",
        "workerConfigFile",
      ].map((name) => [name, path.join(directory, `${name}.ts`)])
    );
    const configPath = path.join(directory, "config.json");
    await writeFile(configPath, JSON.stringify({ outputs }));
    const generate = (...flags) =>
      promisify(execFile)(
        process.execPath,
        [
          "--import",
          "tsx",
          "src/codegen-schema.ts",
          `--schema=${schema}`,
          `--config=${configPath}`,
          ...flags,
        ],
        { env: { ...process.env, OOSYNC_DATABASE_URL: url.toString() } }
      );
    await run({ schema, directory, outputs, generate });
  } finally {
    try {
      if (created) await client.unsafe(`drop schema ${schema} cascade`);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  }
}

const quote = (name) => `"${name.replaceAll('"', '""')}"`;

// Build the fixture DDL from the GENERATED Drizzle FK objects, rather than
// repeating the intended composite constraint in handwritten SQLite SQL.
function foreignKeySql(key) {
  const ref = key.reference();
  return `FOREIGN KEY (${ref.columns.map((c) => quote(c.name)).join(", ")}) REFERENCES ${quote(getTableName(ref.foreignTable))} (${ref.foreignColumns.map((c) => quote(c.name)).join(", ")}) ON DELETE ${key.onDelete ?? "no action"} ON UPDATE ${key.onUpdate ?? "no action"}`;
}

test("strict codegen preserves composite pairing, actions and single-column references", async () => {
  await fixture(async ({ schema, directory, outputs, generate }) => {
    await client.unsafe(`
      create table ${schema}.parent (id text primary key, owner_id text not null, unique(owner_id, id));
      create table ${schema}.child (
        id text primary key, parent_id text not null, owner_id text not null,
        direct_id text references ${schema}.parent(id),
        constraint child_parent_owner foreign key (owner_id, parent_id)
          references ${schema}.parent(owner_id, id) on delete restrict on update cascade
      );
      create table ${schema}.node (
        id text primary key, scope text not null, parent_id text,
        unique(scope, id),
        constraint node_parent foreign key (scope, parent_id) references ${schema}.node(scope, id)
      );
    `);
    await generate();
    await generate("--check");
    const original = await readFile(outputs.sqliteSchemaFile, "utf8");
    await generate();
    assert.equal(await readFile(outputs.sqliteSchemaFile, "utf8"), original);

    const generated = await import(
      pathToFileURL(outputs.sqliteSchemaFile).href
    );
    const child = getTableConfig(generated.child);
    assert.equal(child.foreignKeys.length, 2);
    const composite = child.foreignKeys.find(
      (key) => key.getName() === "child_parent_owner"
    );
    assert.ok(composite);
    assert.deepEqual(
      composite.reference().columns.map((c) => c.name),
      ["owner_id", "parent_id"]
    );
    assert.deepEqual(
      composite.reference().foreignColumns.map((c) => c.name),
      ["owner_id", "id"]
    );
    assert.equal(composite.onDelete, "restrict");
    assert.equal(composite.onUpdate, "cascade");
    const self = getTableConfig(generated.node).foreignKeys[0].reference();
    assert.equal(self.foreignTable, generated.node);
    assert.deepEqual(
      self.foreignColumns.map((c) => c.name),
      ["scope", "id"]
    );

    // Compile emitted TypeScript as well as importing it: self references must
    // not introduce implicit-any / circular inference errors.
    const configPath = path.join(directory, "tsconfig.json");
    await writeFile(
      configPath,
      JSON.stringify({
        compilerOptions: {
          target: "ES2022",
          module: "ESNext",
          moduleResolution: "bundler",
          strict: true,
          skipLibCheck: true,
          noEmit: true,
        },
        files: [outputs.sqliteSchemaFile],
      })
    );
    await promisify(execFile)(path.resolve("node_modules/.bin/tsc"), [
      "-p",
      configPath,
    ]);

    const sqlite = createSqliteWasmDatabase(await initSqliteWasm());
    try {
      sqlite.run("PRAGMA foreign_keys = ON");
      sqlite.run(
        "CREATE TABLE parent (id TEXT PRIMARY KEY, owner_id TEXT NOT NULL, UNIQUE(owner_id, id))"
      );
      sqlite.run(
        `CREATE TABLE child (id TEXT PRIMARY KEY, parent_id TEXT NOT NULL, owner_id TEXT NOT NULL, direct_id TEXT, ${child.foreignKeys.map(foreignKeySql).join(", ")})`
      );
      sqlite.run(
        "INSERT INTO parent VALUES ('p1', 'owner1'), ('p2', 'owner2')"
      );
      sqlite.run("INSERT INTO child VALUES ('valid', 'p1', 'owner1', 'p2')");
      assert.throws(
        () =>
          sqlite.run(
            "INSERT INTO child VALUES ('invalid', 'p1', 'owner2', NULL)"
          ),
        /FOREIGN KEY constraint failed/
      );
      assert.throws(
        () => sqlite.run("DELETE FROM parent WHERE id = 'p1'"),
        /FOREIGN KEY constraint failed/
      );
      sqlite.run("UPDATE parent SET id = 'renamed' WHERE id = 'p1'");
      assert.deepEqual(
        sqlite.exec("SELECT parent_id, owner_id FROM child")[0].values,
        [["renamed", "owner1"]]
      );
    } finally {
      sqlite.close();
    }
    // --check must catch a changed constraint even though columns stay the same.
    await client.unsafe(`alter table ${schema}.child drop constraint child_parent_owner;
      alter table ${schema}.child add constraint child_parent_owner foreign key (owner_id, parent_id) references ${schema}.parent(owner_id, id) on delete cascade on update cascade`);
    await assert.rejects(generate("--check"), /out of date/);
    await generate();
    await generate("--check");
  });
});

test("strict generation rejects unsupported deferred composite semantics", async () => {
  await fixture(async ({ schema, outputs, generate }) => {
    await client.unsafe(`create table ${schema}.parent (a text, b text, primary key(a,b));
      create table ${schema}.child (id text primary key, a text, b text,
      foreign key(a,b) references ${schema}.parent(a,b) deferrable initially deferred)`);
    await assert.rejects(
      generate(),
      /Unsupported composite foreign key semantics/
    );
    await generate("--lenient");
    assert.doesNotMatch(
      await readFile(outputs.sqliteSchemaFile, "utf8"),
      /foreignKey\(/
    );
  });
});

test("collection pull inference uses the parent ID component, not a scope component", async () => {
  await fixture(async ({ schema, outputs, generate }) => {
    await client.unsafe(`create table ${schema}.parent (id text primary key, user_id text not null, scope text not null, unique(scope,id));
      create table ${schema}.child (id text primary key, a_scope text, z_parent_id text,
      foreign key(a_scope,z_parent_id) references ${schema}.parent(scope,id))`);
    await generate();
    const { WORKER_SYNC_CONFIG } = await import(
      pathToFileURL(outputs.workerConfigFile).href
    );
    assert.deepEqual(WORKER_SYNC_CONFIG.pull.tableRules.child, {
      kind: "inCollection",
      column: "z_parent_id",
      collection: "parentIds",
    });
  });
});

test("strict generation rejects MATCH FULL instead of weakening it to SQLite MATCH SIMPLE", async () => {
  await fixture(async ({ schema, generate }) => {
    await client.unsafe(`create table ${schema}.parent (a text, b text, primary key(a,b));
      create table ${schema}.child (id text primary key, a text, b text,
      foreign key(a,b) references ${schema}.parent(a,b) match full)`);
    await assert.rejects(
      generate(),
      /Unsupported composite foreign key semantics/
    );
  });
});

test("strict generation rejects partial-column SET NULL actions", async () => {
  await fixture(async ({ schema, generate }) => {
    await client.unsafe(`create table ${schema}.parent (a text, b text, primary key(a,b));
      create table ${schema}.child (id text primary key, a text, b text,
      foreign key(a,b) references ${schema}.parent(a,b) on delete set null (b))`);
    await assert.rejects(
      generate(),
      /Unsupported composite foreign key semantics/
    );
  });
});

test("strict generation rejects a cross-schema composite target even when its name exists locally", async () => {
  await fixture(async ({ schema: external }) => {
    await client.unsafe(
      `create table ${external}.parent (a text, b text, primary key(a,b))`
    );
    await fixture(async ({ schema, generate }) => {
      await client.unsafe(`create table ${schema}.parent (a text, b text, primary key(a,b));
        create table ${schema}.child (id text primary key, a text, b text,
        foreign key(a,b) references ${external}.parent(a,b))`);
      await assert.rejects(
        generate(),
        /Unsupported composite foreign key semantics/
      );
    });
  });
});
