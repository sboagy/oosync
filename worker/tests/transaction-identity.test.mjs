/**
 * Exercise transaction-local identity on one reused Postgres connection and
 * through the actual sync endpoint. Use only disposable local fixtures.
 */
import assert from "node:assert/strict";
import { randomBytes, randomUUID } from "node:crypto";
import { test } from "node:test";
import { sql } from "drizzle-orm";
import { pgSchema, text, uuid } from "drizzle-orm/pg-core";
import { drizzle } from "drizzle-orm/postgres-js";
import { SignJWT } from "jose";
import postgres from "postgres";
import { createWorker } from "../src/index.ts";
import { establishIdentity } from "../src/transaction-identity.ts";

test("sync identity stays inside its transaction and overrides cannot impersonate a user", async () => {
  const url =
    process.env.OOSYNC_TEST_DATABASE_URL ??
    "postgresql://postgres:postgres@127.0.0.1:54322/postgres";
  const target = new URL(url);
  assert.ok(
    ["localhost", "127.0.0.1", "[::1]"].includes(target.hostname) &&
      !target.search
  );

  const client = postgres(url, { max: 1, prepare: false, onnotice: () => {} });
  const db = drizzle(client);
  const name = `identity_${randomUUID().replaceAll("-", "")}`;

  const records = pgSchema(name).table("records", { id: uuid("id") });
  const alice = randomUUID();
  const bob = randomUUID();
  try {
    // Vanilla Postgres CI runs as superuser. Local Supabase already grants
    // SET on authenticated to its restricted test login. Never change membership.
    const [login] =
      await client`select rolsuper from pg_roles where rolname=current_user`;
    const role = login.rolsuper ? `${name}_reader` : "authenticated";
    await client.begin(async (tx) => {
      if (login.rolsuper) await tx.unsafe(`create role ${role} nologin`);
      await tx.unsafe(`create schema ${name};
        create table ${name}.records(id uuid primary key);
        alter table ${name}.records enable row level security;
        create policy own on ${name}.records using (id::text=current_setting('request.jwt.claim.sub',true));
        create function ${name}.lookup(subject uuid, label text)
          returns table(id uuid, marker text) language sql stable as $$
            select id, label from ${name}.records where id=subject and current_user = '${role}' and current_setting('request.jwt.claims',true)::jsonb->>'is_anonymous' = 'false'
          $$;
        grant usage on schema ${name} to ${role};
        grant select,insert on ${name}.records to ${role};`);
      await tx`insert into ${tx(name)}.records values (${alice}),(${bob})`;
    });
    try {
      const [initial] = await client`select current_user as login`;
      async function checkReset() {
        const [row] = await client`select current_user as login,
          nullif(current_setting('request.jwt.claim.sub',true),'') as subject,
          nullif(current_setting('request.jwt.claims',true),'') as claims,
          nullif(current_setting('request.jwt.claim.role',true),'') as role`;
        assert.deepEqual(
          { ...row },
          { login: initial.login, subject: null, claims: null, role: null }
        );
      }
      async function read(tx, userId, anonymous) {
        await establishIdentity(tx, role, { userId, anonymous });
        // No application filter. The table policy must filter the other user.
        const rows = await tx.select().from(records);
        assert.deepEqual(rows, [{ id: userId }]);
        const [session] = await tx.execute(sql`select current_user as login,
          current_setting('request.jwt.claims')::jsonb as claims`);
        assert.deepEqual(
          { ...session },
          {
            login: role,
            claims: { sub: userId, role, is_anonymous: anonymous },
          }
        );
      }
      await db.transaction((tx) => read(tx, alice, false));
      await checkReset();
      await assert.rejects(
        db.transaction(async (tx) => {
          await read(tx, bob, true);
          await tx.insert(records).values({ id: randomUUID() });
        }),
        (error) => error.cause?.code === "42501" || error.code === "42501"
      );
      await checkReset();
      await assert.rejects(
        db.transaction((tx) => establishIdentity(tx, name, { userId: alice })),
        /Cannot establish/
      );
      await assert.rejects(
        db.transaction((tx) => establishIdentity(tx, role, { userId: "" })),
        /Invalid sync/
      );
      await checkReset();

      const fn = `${name}.lookup`;
      const worker = createWorker({
        schemaTables: {
          records: pgSchema(name).table("records", {
            id: text("id"),
            marker: text("marker"),
          }),
        },
        syncableTables: ["records"],
        tableRegistryCore: {
          records: {
            primaryKey: "id",
            uniqueKeys: null,
            timestamps: [],
            booleanColumns: [],
            supportsIncremental: false,
            hasDeletedFlag: false,
          },
        },
        workerSyncConfig: {
          pull: {
            tableRules: {
              records: {
                kind: "rpc",
                functionName: fn,
                paramMap: {
                  subject: { source: "authUserId" },
                  label: { source: "requestOverride", key: "tag" },
                },
              },
            },
          },
        },
      });
      const secret = randomBytes(32).toString("hex");
      const token = await new SignJWT({ is_anonymous: false })
        .setSubject(alice)
        .setExpirationTime("5m")
        .setProtectedHeader({ alg: "HS256" })
        .sign(new TextEncoder().encode(secret));
      const response = await worker.fetch(
        new Request("http://local.test/api/sync", {
          method: "POST",
          headers: {
            Authorization: `Bearer ${token}`,
            "Content-Type": "application/json",
          },
          body: JSON.stringify({
            schemaVersion: 1,
            changes: [],
            pullTables: ["records"],
            rpcParamOverrides: { [fn]: { subject: bob, tag: "requested" } },
          }),
        }),
        {
          DATABASE_URL: url,
          BYPASS_HYPERDRIVE: "true",
          SUPABASE_URL: "http://127.0.0.1:54321",
          SUPABASE_JWT_SECRET: secret,
          OOSYNC_RLS_ROLE: role,
        }
      );
      assert.equal(response.status, 200);
      const { changes } = await response.json();
      assert.deepEqual(
        changes.map((row) => [row.rowId, row.data.marker]),
        [[alice, "requested"]]
      );
    } finally {
      await client.unsafe(`drop schema ${name} cascade`);
      if (login.rolsuper) await client.unsafe(`drop role ${role}`);
    }
  } finally {
    await client.end({ timeout: 5 });
  }
});
