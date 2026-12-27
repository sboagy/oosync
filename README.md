# oosync

Schema-agnostic sync tooling for Postgres ↔ SQLite (WASM) style workflows.

## Development

Use Node.js 26 for development and CI. The root `.nvmrc` is the shared version
source; with nvm, run `nvm use` to select it. Install dependencies and run the
same checks used by CI:

```sh
npm ci
npm run lint
npm run check
npm run typecheck
npm run test:unit
```

## Design goals

- **Schema-agnostic:** nothing in `oosync/` should hard-code application tables/columns.
- **Artifact-driven:** Postgres introspection generates “facts” (schema + table meta + worker defaults) into consumer-owned paths.
- **Defaults-first:** minimal hand-authored configuration; use Postgres catalogs as the primary source of truth.
- **Policy is overridable:** consumers can override generated defaults via config and (optionally) Postgres table comments.

## Directory layout

- `oosync/src/`
  - Codegen entry: `oosync/src/codegen-schema.ts`
  - Shared schema-agnostic contracts (e.g. table metadata types)
- `oosync/worker/`
  - Schema-agnostic worker sync logic
  - Receives injected artifacts/config at runtime (no app-specific assumptions)

## Generated artifacts (consumer-owned)

`oosync/src/codegen-schema.ts` generates files into the **consumer project** (project root by default). This keeps the “npm-installed” mental model: `oosync` does not own your app artifacts.

Common generated outputs:

- SQLite Drizzle schema (for local/offline DB)
- Optional SQLite schema wrapper with the client-side sync outbox table
- Shared sync table metadata (core facts)
- App-facing `shared/table-meta.ts` (UI hints + ordering + schema-key mapping)
- Worker Postgres schema
- Worker config (defaults merged with overrides)
- Optional worker entrypoint scaffold wired to generated artifacts

The default output locations are configurable via `oosync.codegen.config.json`.

## SQLite runtime requirements

Use a synchronous SQLite adapter and provide `globalThis.crypto.getRandomValues` for outbox backfill. The browser runtime changes trigger state synchronously. Custom runtimes with asynchronous trigger hooks must serialize local edits during the [download and restore sequence](ARCHITECTURE.md#runtime-flow).

## Postgres driver compatibility

The generator and Worker use Postgres.js 4.1 or later within major version 4.
Cloudflare consumers need `nodejs_compat` and a compatibility date of at least
`2024-09-23`. Preserve package export conditions when bundling so the Worker
uses the driver's `workerd` entry point and Cloudflare socket transport.

Run `npm run test:postgres` against local Postgres to check Drizzle transactions,
savepoint recovery, RPC array parameters, timestamp/JSON serialization and
rollback, plus nullable-key Worker upserts and duplicate handling. CI runs the
same suite against PostgreSQL 17. It defaults to local Supabase on port 54322;
override with `OOSYNC_TEST_DATABASE_URL` (loopback hosts only). The suite uses
temporary tables and an isolated, disposable codegen test schema;
it does not migrate or modify consumer data. Consumer integration tests still
need to exercise authentication, sync policy and the deployed Worker runtime.

Worker uploads must carry every primary-key component, including configured
minimal-payload retries (which retain the original payload identity automatically). Update omissions must leave at least one update value.
Nullable natural-key retries require a non-deferrable primary-key arbiter when
PostgreSQL cannot resolve the conflict using the natural key. Unsupported
identity fallback fails explicitly; it does not create or alter constraints.
A table literally named `excluded` is rejected with a configuration diagnostic.
See [Worker upsert behavior](ARCHITECTURE.md#runtime-flow) for the full contract.

See the [Postgres.js migration guide](https://github.com/porsager/postgres#upgrading-from-v3)
and [Cloudflare Node.js compatibility requirements](https://developers.cloudflare.com/workers/runtime-apis/nodejs/).

## Running codegen

From your project root:

- Generate/update outputs: `tsx oosync/src/codegen-schema.ts`
- Check mode (CI-style): `tsx oosync/src/codegen-schema.ts --check`

### Environment variables

The codegen script prefers a safe local default.

- `OOSYNC_DATABASE_URL`: preferred. If set, will be used.
- `DATABASE_URL`: only used if it points to a local Supabase instance (`localhost|127.0.0.1:54322`).

### CLI flags

`tsx oosync/src/codegen-schema.ts` supports:

- `--check`: compare on-disk outputs to generated contents
- `--emit-incremental-migration=path.sql` writes the [initial capture migration](#opting-into-incremental-delivery) alone.
- `--lenient`: skip some strict schema assertions
- `--schema=public`: which Postgres schema to introspect
- `--databaseUrl` accepts a password-free PostgreSQL URL, including a host list, without query options. Use `OOSYNC_DATABASE_URL` from a scoped secret provider for configured connections. Never expand it into a CLI argument.
- `--config=path/to/oosync.codegen.config.json`: override config location

Use file-based schema and output paths in the SQLite Drizzle config. Codegen passes only basic runtime settings to Drizzle and Biome, so custom shell variables and database credentials are unavailable to those tools.

Composite foreign keys within the selected schema are emitted as SQLite table-level
constraints, preserving column order and update/delete actions. Strict generation
rejects deferred, non-MATCH-SIMPLE, column-specific delete actions and
cross-schema composite constraints; lenient
mode skips them. `npm run test:postgres` includes isolated-schema generation,
SQLite enforcement, emitted TypeScript compilation and drift-check coverage.

## Sync diagnostics (consumer-facing)

The schema-agnostic worker can optionally emit extra diagnostic lines for troubleshooting sync performance.

- Client (consumer app): set `VITE_SYNC_DIAGNOSTICS=true` to log compact per-sync summaries and (when present) worker `debug[]` lines.
- Worker (this package): set `SYNC_DIAGNOSTICS=true` to include `debug[]` lines in sync responses.
- Optional: set `SYNC_DIAGNOSTICS_USER_ID=<supabase auth uid>` to restrict worker diagnostics to one user.

For consumer-specific setup and deployment examples, use your application repository docs.

## `oosync.codegen.config.json` (developer-facing)

This file is **developer-authored**. It defines:

- where generated artifacts should be written
- small schema/policy overrides that cannot be reliably inferred
- worker push/pull policy overrides
- optional [incremental delivery](#opting-into-incremental-delivery) for complete owner replicas

The goal is that this config stays **small**, because Postgres introspection + defaults cover most cases.

### Top-level shape

```json
{
  "outputs": { ... },
  "tableMeta": { ... },
  "incrementalSync": { "tables": { ... } },
  "worker": { "config": { ... } }
}
```

### `outputs`

All paths are relative to your project root unless absolute.

- `outputs.sqliteSchemaFile`
  - Drizzle SQLite schema output.
- `outputs.sqliteSchemaWrapperFile`
  - Optional wrapper around the generated SQLite schema that adds `sync_push_queue`.
- `outputs.tableMetaFile`
  - Generated shared core table facts consumed by app + worker.
- `outputs.appTableMetaFile`
  - Generates/overwrites your consumer-owned `shared/table-meta.ts`.
- `outputs.workerPgSchemaFile`
  - Drizzle Postgres schema used by the worker.
- `outputs.workerConfigFile`
  - Worker config output (defaults + overrides).
- `outputs.workerEntrypointFile`
  - Optional worker entrypoint scaffold that injects generated artifacts into `oosync/worker`.

Example:

```json
{
  "outputs": {
    "sqliteSchemaFile": "drizzle/schema-sqlite.generated.ts",
    "sqliteSchemaWrapperFile": "drizzle/schema-sqlite.ts",
    "tableMetaFile": "shared/generated/sync/table-meta.generated.ts",
    "appTableMetaFile": "shared/table-meta.ts",
    "workerPgSchemaFile": "worker/src/generated/schema-postgres.generated.ts",
    "workerConfigFile": "worker/src/generated/worker-config.generated.ts",
    "workerEntrypointFile": "worker/src/index.ts"
  }
}
```

Generated SQLite schema files now import sync column helpers from `oosync/shared/sync-columns`, so consumers do not need to maintain a separate local `sync-columns.ts` just to use the generated schema.

### `tableMeta`

#### Syncable tables

By default, `oosync` treats **all tables with a primary key** as syncable, except:

- system tables (`schema_migrations`, `drizzle_migrations`)
- tables listed in `excludeTables`
- tables tagged with `@oosync.exclude` via Postgres comments

Fields:

- `tableMeta.excludeTables: string[]`
  - Blacklist of tables to exclude from sync.

Legacy (supported, but avoid for new usage):

- `tableMeta.syncableTables: string[]`
  - A whitelist; if provided, it wins.

#### Core metadata overrides

Core table metadata is inferred from Postgres catalogs (PKs, unique constraints, column types).

- `tableMeta.overrides: Record<tableName, Partial<TableMetaCore>>`
  - Override inferred core facts.

Legacy (supported, but avoid for new usage):

- `tableMeta.tableRegistryCore: Record<tableName, TableMetaCore>`
  - Full replacement map.

#### App/UI hints

These are *consumer-layer concerns*, so they remain configurable.

- `tableMeta.changeCategoryByTable: Record<string, string | null>`
  - Optional category label used for UI signaling.
  - Schema-agnostic: any string labels are allowed.

- `tableMeta.normalizeDatetimeByTable: Record<string, string[]>`
  - Snake_case column names to normalize to consistent ISO-ish strings.

#### App wiring helpers

- `tableMeta.tableToSchemaKeyOverrides: Record<string, string>`
  - Override the default snake_case → camelCase table key mapping.

- `tableMeta.tableSyncOrderOverrides: Record<string, number>`
  - Override dependency-derived ordering used for sync iteration.

### `worker.config` (policy overrides)

This is intentionally treated as an opaque blob from the perspective of `oosync`.

The generator produces **opinionated defaults** based on schema heuristics, then merges your overrides:

- `collections`: shallow-merged by key
- `pull.tableRules`: shallow-merged by table name
- `push.tableRules`: deep-merged per table name
  - `sanitize.nullIfEmptyStringProps`: union/dedup
  - `sanitize.coerceNumericProps`: union/dedup by `(prop, kind)`
  - other fields: override wins

Important detail: worker sanitization rules operate on **payload prop names** (camelCase), not raw DB column names.

#### Optional transaction identity

Set `OOSYNC_RLS_ROLE` in the trusted Worker environment to the name of a restricted Postgres role. Omit the setting to retain the connection's existing behavior. An empty or unusable role fails the request. Use a dedicated, non-owner login permitted to assume only the required role. Check table policies, inherited grants and privileged functions in the consuming application. This setting does not create roles, grants or policies.

Before any sync work, the Worker sets the effective role and transaction-local `request.jwt.claim.sub`, `request.jwt.claim.role` and `request.jwt.claims`. The JSON contains the verified subject, configured role and verified boolean `is_anonymous` when present. Consumers requiring this distinction must handle a missing claim explicitly. No raw token or other claims are forwarded. The database role must have neither superuser nor RLS bypass rights. Retain explicit ownership filters.

#### RPC pull-rule `paramMap`

For pull rules with `kind: "rpc"`, use `paramMap` (not `params`) to bind each RPC argument explicitly.

```json
{
  "kind": "rpc",
  "functionName": "sync_get_user_notes",
  "paramMap": {
    "p_user_id": { "source": "authUserId" },
    "p_item_ids": { "source": "collection", "collection": "selectedItems" },
    "p_after_timestamp": { "source": "lastSyncAt" },
    "p_limit": { "source": "pageLimit" },
    "p_offset": { "source": "pageOffset" }
  }
}
```

Supported binding sources:

- `authUserId`
  - Uses authenticated user id from JWT.
- `collection`
  - Uses values from `collections[collectionName]` (empty array if missing).
- `lastSyncAt`
  - Uses incremental watermark (`null` during initial sync pages).
- `pageLimit`
  - Uses worker pagination limit for this RPC call.
- `pageOffset`
  - Uses worker pagination offset for this RPC call.
- `literal`
  - Uses a fixed literal value from config.
- `requestOverride`
  - Uses per-request override value from `SyncRequest.rpcParamOverrides[functionName][paramName]`.
  - If `key` is provided, that key is used instead of `paramName`.

Override precedence:

- `authUserId` always comes from the verified token. Per-request overrides for that binding are ignored.
- For other bindings, a supplied `rpcParamOverrides` value wins.
- Otherwise the value is resolved from `paramMap` source.

Example (override only what you need):

```json
{
  "worker": {
    "config": {
      "push": {
        "tableRules": {
          "activity_log": {
            "upsert": {
              "omitSetProps": ["id"],
              "retryMinimalPayloadKeepProps": ["id", "collectionRef", "itemRef"]
            },
            "sanitize": {
              "ensureSyncProps": true,
              "nullIfEmptyStringProps": ["performedAt", "dueAt"]
            }
          }
        }
      }
    }
  }
}
```

## Postgres comment tags (optional overrides)

`oosync` can also read lightweight override tags from **table comments**.

Add them with Postgres `COMMENT ON TABLE ...`.

Supported tags:

- `@oosync.exclude`
  - Excludes the table from sync.

- `@oosync.changeCategory=<value>`
  - Sets `changeCategory` for that table (any string).

- `@oosync.normalizeDatetime=col1,col2,...`
  - Sets datetime normalization fields (snake_case column names).

- `@oosync.ownerColumn=<column_name>`
  - Overrides owner-column inference for worker pull defaults.

Examples:

```sql
comment on table public.collection is '@oosync.changeCategory=collection';
comment on table public.internal_debug is '@oosync.exclude';
comment on table public.activity_log is '@oosync.normalizeDatetime=performed_at,due_at,backup_performed_at';
comment on table public.collection_item is '@oosync.ownerColumn=user_ref';
```

Notes:

- Multiple tags can be combined in one comment.
- Config values still apply; comment tags layer on top for the supported features.

## Defaults you should expect

- **Syncable tables:** all tables with a PK, minus excluded.
- **Conflict target:** unique keys if present, else PK.
- **Incremental:** inferred from presence of `last_modified_at`.
- **Soft delete:** inferred from presence of boolean `deleted`.
- **Worker push delete safety:** defaults to `denyDelete: true` on tables without a soft-delete flag.
- **Worker numeric coercion:** default `sanitize.coerceNumericProps` inferred from Postgres numeric column types.

## Where to look next

- Codegen logic: `oosync/src/codegen-schema.ts`
- Schema-agnostic table meta contract: `oosync/src/shared/table-meta.ts`
- Worker sync schema + sanitization: `oosync/worker/src/sync-schema.ts`

### Editable natural keys

A consumer may configure `push.tableRules[table].upsert.mutableNaturalKeyProps`
using Drizzle property names, such as `["label"]` for a user-editable label in a
unique key. This allows edits under the same primary key, including filling a
NULL placeholder. Unlisted key fields remain protected. Never include owner or
collection authorization fields; primary-key, auth-bound, and insert-only fields
are rejected in this option. Declarative pull-rule columns are automatically
protected, including nested rules and `orColumn`. Invalid configuration fails
when `createWorker` executes, before accepting uploads; per-upload validation
remains in place. RPC ownership fields require explicit protection, such as
`omitSetProps`. Authorization remains the caller's responsibility.
Uniqueness conflicts with another existing identity still reject the transaction.
After changing consumer configuration, regenerate its worker artifacts.

## Opting into incremental delivery

Consumers can keep the existing timestamp path without changing their schema or configuration. For **complete owner replicas** there are two optional strategies. Use `snapshot` for small tables. Use `revision` for larger tables where most syncs touch a few rows. Both deliver delayed uploads and physical removals. See [delivery and recovery](ARCHITECTURE.md#incremental-delivery) for the tradeoffs.

### Prerequisites

Use ordinary base tables with non-null direct owners, a complete primary key and a unique unqualified log name. The supported owner types are UUID, text and varchar. Keys may also contain integer or smallint. A filtered subset, RPC, join or public audience cannot establish absence. A consumer must retain all eligible rows and their parents and reliably enqueue edits, including deletes.

Here is a minimal example for a new Postgres database. An existing consumer keeps its own compatible log and UTC timestamp triggers. Run as the migration owner. Give the Worker read access and give invoker-rights legacy writers access to insert the name and time and update the time. Reserve log maintenance for the owner.

```sql
CREATE TABLE public.sync_change_log (
  table_name text PRIMARY KEY,
  changed_at text NOT NULL
);
CREATE TABLE public.bookmark (
  bookmark_ref uuid PRIMARY KEY,
  reader_ref uuid NOT NULL,
  last_modified_at text NOT NULL
);
CREATE TABLE public.reading (
  volume_ref text, session_ref integer, account_ref text NOT NULL,
  last_modified_at text NOT NULL,
  PRIMARY KEY (volume_ref, session_ref)
);
CREATE FUNCTION public.touch() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO public.sync_change_log(table_name,changed_at)
  VALUES (TG_TABLE_NAME, to_char(clock_timestamp() AT TIME ZONE 'UTC',
          'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'))
  ON CONFLICT(table_name) DO UPDATE SET changed_at=excluded.changed_at;
  RETURN NULL;
END $$;
CREATE TRIGGER touch AFTER INSERT OR UPDATE OR DELETE ON public.bookmark
  FOR EACH ROW EXECUTE FUNCTION public.touch();
CREATE TRIGGER touch AFTER INSERT OR UPDATE OR DELETE ON public.reading
  FOR EACH ROW EXECUTE FUNCTION public.touch();
```

Merge the following into `oosync.codegen.config.json`. Keep the consumer's output paths and existing syncable tables.

```json
{
  "tableMeta": { "syncableTables": ["bookmark", "reading"] },
  "incrementalSync": {
    "tables": {
      "bookmark": { "strategy": "revision" },
      "reading": { "strategy": "snapshot" }
    }
  },
  "worker": {
    "config": {
      "pull": {
        "tableRules": {
          "bookmark": { "kind": "eqUserId", "column": "reader_ref" },
          "reading": { "kind": "eqUserId", "column": "account_ref" }
        }
      }
    }
  }
}
```

1. Point `OOSYNC_DATABASE_URL` at the intended pre-install database. Run `npx tsx node_modules/oosync/src/codegen-schema.ts --emit-incremental-migration=migrations/001_delivery.sql` from the application. The directory must exist. This writes only a new SQL file and refuses overwrite or `--check`.
2. Review schema ownership, timestamp triggers, permissions and migration lock time. Apply the SQL with the application's migration runner. The script initializes the entire configured set together. A later strategy or membership change requires a reviewed forward migration and reconciliation.
3. Run the same generator without the emission flag, then with `--check`. Missing or mismatched capture blocks generation. A stale output needs regeneration. Deploy the compatible migration, Worker, then client in that order.
4. Supply the generated registry to both runtimes. Pass the enabled table names to `clearOldOutboxItems(db, undefined, protectedNames)` before startup cleanup. Pass `null` to skip cleanup when the set is unknown. Audit unresolved work on existing devices first.

The Worker setting `maxTrackedPageBytes` defaults to 1 MiB of UTF-8 JSON per table. Configure cursor signing for paged results. A `serverOnly: true` collection rejects request overrides. `npm run test:postgres` exercises the example in disposable local schemas with both strategy assignments.

A tracked table can wait for an unsent edit while legacy tables advance. Inspect `rowSync.held` for held progress and `errors` for blocked reads. A manual full download keeps the current checkpoint. For a stale first replica or a changed server history, preserve all device-only work and verify the server copy before rebuilding the device database. See [delivery and recovery](ARCHITECTURE.md#incremental-delivery) for confirmation, retry and rollback limits.
