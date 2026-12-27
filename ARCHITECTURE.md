# oosync Architecture Guide

This is the top-level architecture guide for the oosync repository.

oosync is a schema-agnostic offline sync toolkit. It has three major responsibilities:

1. Introspect a Postgres schema and generate consumer-owned sync artifacts.
2. Provide a portable sync runtime that moves data between a local SQLite database and a remote worker.
3. Provide a generic worker runtime that applies sync policy against Postgres using injected artifacts.

The repository is intentionally consumer-agnostic. Application-specific behavior belongs in generator inputs, configuration, or consumer wiring, not in oosync runtime code.

## Synchronization design philosophy and complexity constraints

We build good-enough offline sync without a separate arbitration service. Simplicity, comprehensibility and maintainability are architectural requirements. Keep the guarantees proportionate to the application.

**Required behavior**

- Ordinary offline edits survive restarts. Preserve unsent work during downloads, cleanup and upgrades.
- Once connectivity returns and conflicting writes settle, eligible devices must eventually receive the current authorized state, including physical deletions, for tables configured for complete replication.
- Enforce ownership and authorization. An incomplete download cannot establish that a local row should be deleted.
- Ordinary workflows must keep making progress. A blocked record must not indefinitely prevent unrelated work from syncing.

**Accepted limitations**

- Concurrent offline edits can overwrite each other. A delayed upload can recreate a deleted record.
- Devices may miss intermediate versions. We do not promise exactly-once delivery, a complete audit trail or distributed conflict resolution.
- Exceptional recovery may require an explicitly authorized local reset after preserving unsent work and verifying the server copy.

**Rule for implementers and reviewers**

Before adding state, bookkeeping, a protocol mode or a recovery mechanism, describe the concrete failure, its realistic likelihood and impact, and which required behavior it violates. Explain why existing mechanisms or a documented limitation are insufficient. Compare the simplest correction with the ongoing cost of the added code, interactions, tests and rollout steps.

A review finding can be valid and still warrant no code change. Document rare, low-consequence limitations and the recovery procedure where needed. Keep oosync generic through configuration and clear ownership boundaries. Avoid abstractions for hypothetical consumers. Obtain developer approval before expanding the architecture or its guarantees.

See [incremental delivery](#incremental-delivery) for the current implementation.

## Repo Topology

- `src/codegen-schema.ts`
  - Postgres introspection and artifact generation.
- `src/shared/**`
  - Shared protocol types and portable metadata helpers.
- `src/runtime/**`
  - Platform/runtime abstractions used by the sync engine.
- `src/runtime/browser-sqlite.ts`
  - Generic browser sql.js runtime for WASM bootstrapping, IndexedDB persistence, migration execution, trigger installation, outbox backup, and sync runtime wiring helpers.
- `src/sync/**`
  - Core sync runtime: outbox handling, push/pull orchestration, adapters, remote-change application, realtime integration, and service lifecycle.
- `worker/src/index.ts`
  - Generic worker factory and request handling.
- `worker/src/sync-schema.ts`
  - Config-driven schema helpers for worker filtering, sanitization, and rule evaluation.
- `worker/src/debug.ts`
  - Worker diagnostics helpers.

## Mental Model

Use this model when reasoning about changes:

1. Postgres is the remote authoritative schema.
2. `src/codegen-schema.ts` inspects that schema and derives sync facts.
3. oosync writes generated outputs into consumer-owned paths.
4. The consumer app runs against local SQLite and queues local writes.
5. The oosync runtime pushes queued changes to a worker and pulls remote changes back.
6. The worker uses generated schema/config artifacts to apply sync logic against Postgres.

The live runtime source of truth for the consumer is local SQLite. oosync is the transport, normalization, and reconciliation layer around that database.

## High-Level Architecture

```text
          Remote Postgres Schema + Constraints + Table Comments
                                 +
                     Consumer oosync.codegen.config.json
                                 |
                                 v
                    oosync/src/codegen-schema.ts
                                 |
      +--------------------------+---------------------------+
      |                          |                           |
      v                          v                           v
SQLite schema output     Shared sync metadata       Worker schema/config
consumer-owned           consumer-owned             consumer-owned
      |                          |                           |
      +--------------+-----------+------------+--------------+
                     |                        |
                     v                        v
          Consumer local SQLite        Consumer worker entrypoint
          + oosync sync runtime        + oosync worker factory
                     |                        |
                     +-------- sync ----------+
```

## Generated vs Hand-Written

Generated outputs are part of the contract, but they are not owned by this repository at runtime.

Generated by `src/codegen-schema.ts` into consumer-owned paths:

- SQLite Drizzle schema
- optional SQLite schema wrapper that adds the sync outbox table
- optional browser SQLite client wrapper
- shared/generated table metadata
- consumer-facing table metadata projection
- optional sync runtime-config wrapper that injects the browser SQLite runtime
- worker Postgres schema
- worker config
- optional worker entrypoint scaffold
- optional SQLite migration support files when configured

Hand-written code that remains in this repository:

- the code generator
- shared protocol definitions
- runtime interfaces and portable helpers
- sync engine, outbox, adapters, and service lifecycle
- generic worker runtime and rule interpreter

Rule: do not hand-edit generated consumer outputs to fix behavior. Fix the generator, the Postgres schema, table comments, or config inputs instead.

## Artifact Flow

Artifact flow is how schema facts become runtime contract:

1. A consumer defines or changes remote Postgres schema.
2. The consumer runs `npm run codegen:schema` or invokes `src/codegen-schema.ts` directly.
3. oosync introspects catalogs, constraints, column types, foreign keys, indexes, and table comments.
4. oosync merges inferred facts with consumer overrides from `oosync.codegen.config.json`.
5. oosync writes generated artifacts into consumer-owned output paths.
6. The consumer app and consumer worker import those outputs.

The key architectural point is that schema agreement is generated, not maintained manually in multiple places.

SQLite schema generation preserves same-schema, non-deferrable MATCH SIMPLE
composite foreign keys as table-level Drizzle constraints, including column
pairing and ON UPDATE/DELETE actions. Single-column references retain their
existing output. Strict generation rejects composite constraints whose semantics
cannot be represented (cross-schema references, MATCH FULL, deferral or
column-specific SET NULL/DEFAULT actions); lenient
mode skips those constraints. The generated Worker schema remains a query mapping;
Postgres migrations own server-side constraint enforcement. Integration tests
exercise generated constraint metadata, SQLite enforcement and drift detection.
Collection pull-rule inference uses only the component referencing the parent
primary key, never a composite constraint's additional scope columns.

When configured, codegen can also emit thin browser wrapper files so consumers keep only app-specific hooks and config by hand instead of duplicating sql.js bootstrap and runtime-wiring boilerplate.

## Runtime Flow

Runtime flow is how data moves after a user changes local state:

1. A consumer writes to local SQLite immediately.
2. Local triggers or queue logic append changes to the outbox.
3. `SyncService` and `SyncEngine` package pending changes and request remote updates.
4. The worker authenticates the request, applies push logic to Postgres, evaluates pull rules, and returns normalized changes.
5. SQLite applies downloads with local capture disabled. The timestamp path compares modification times inside the write. Equal timestamps allow server normalization. [Complete owner replicas](#incremental-delivery) use server revisions, complete key comparisons and pending local edits to decide what to apply.
6. The consumer continues to read from local SQLite after sync.

The browser suppresses capture, writes a batch and restores capture synchronously. When a custom runtime returns promises from its trigger hooks, the timestamp path waits for suppression before writing and for restoration before outbox backfill. That runtime must keep user edits out of the suppression interval. Backfill uses Web Crypto for queue IDs.

Worker upserts first use the configured unique key in a savepoint. PostgreSQL
therefore determines conflicts using actual defaults, trigger effects, and the
constraint's NULL-distinctness semantics. Only a primary-key violation verified
against the live catalog (relation, constraint, and primary-key columns, following
partition-parent constraints when applicable) permits
an identity fallback after rollback of the failed attempt. Unrelated constraint
failures, including nested PL/pgSQL trigger errors identified by PostgreSQL execution context, propagate unchanged.

Consumers can declare `push.tableRules[table].upsert.mutableNaturalKeyProps` to
allow legitimate edits to natural-key fields (for example a tag label). Other
natural-key fields remain protected. Primary-key, insert-only (`omitSetProps`),
and authenticated-user-bound properties cannot be opted into edits. Columns used
by declarative pull rules (including nested compound rules and both columns of
`orEqUserIdOrTrue`) are also protected automatically. Configuration is validated
when `createWorker` executes and again for each upload. RPC-based rules remain
opaque: consumers must explicitly protect their ownership fields, for example
with `omitSetProps`. Caller-side authorization remains required.

The fallback compares protected key components against `excluded` using
`IS NOT DISTINCT FROM`. Editable components may change NULL-to-value,
value-to-value, or value-to-NULL. PostgreSQL still enforces uniqueness. A known
upload identity cannot update a different row via a natural-key collision;
that attempted write is rolled back. New identities may deduplicate by natural
key as configured. Empty RETURNING diagnostics distinguish possible protected-key
rejection from a skipping trigger, without claiming an exact cause.

Recovery follow-up [#93](https://github.com/sboagy/oosync/issues/93): a permanently rejected write aborts the push batch, and the retained
outbox item can repeatedly block later uploads. This predates the fallback fix.
Per-row rejection/quarantine needs a separate protocol and recovery design that
preserves rejected local work and does not acknowledge unapplied writes.

All uploads, including minimal-payload retries, must retain every primary-key
component. Configured minimal-payload retries automatically retain both primary-key and natural-key components from the original payload. Database-generated identities are not a substitute for a stable sync
identity. Empty or undefined-only update sets are rejected with configuration
diagnostics. Updated natural-key properties use trigger-normalized `excluded`
values, matching the fallback guard. Configured insert-only properties remain
excluded from updates. A write returning no row is rejected rather than silently
acknowledged; conflict conditions and skipping triggers can both cause this.
The fallback has its own savepoint, checks the existing row identity before updating, and verifies every returned primary-key component against the upload identity. A trigger that changes identity on retry
therefore causes rollback rather than silently inserting a different row.

The configured unique arbiter must be usable by PostgreSQL's `ON CONFLICT`.
Identity fallback additionally requires a non-deferrable primary-key arbiter.
A deferrable primary key does not block successful natural-key inserts/updates,
but an immediately checked duplicate requiring identity fallback gets an explicit
unsupported-schema error without changing the stored row. Initially deferred
violations are reported by PostgreSQL at outer transaction commit; the Worker
must await that commit before acknowledging uploads. The helper cannot catch
commit-time violations. No indexes or constraints are installed
implicitly. A target table literally named `excluded` is unsupported because it conflicts with PostgreSQL's proposed-row namespace; the helper rejects it before executing SQL.

Catalog lookup follows the same schema/search_path resolution as the INSERT.
An unqualified table must not be forced to public only for catalog verification.
Constraint results are intentionally not cached across requests: schema changes
and session relation resolution could invalidate an isolate-wide cache. Measure
batch latency before introducing a cache with a defined invalidation strategy.

Each attempt locks an existing upload identity before inserting, and verifies the returned identity and protected natural-key fields against that snapshot. This prevents a natural-key collision from silently updating a different existing identity and rejects BEFORE UPDATE mutations of protected keys. New identities may still deduplicate by natural key as configured. The lock selects only primary-key and protected natural-key columns, avoiding large payload fields. The lock adds one SELECT per attempt; batch latency across a deployed database connection remains to be measured. A row absent at the attempt may be inserted, including after a concurrent hard delete; this helper does not provide tombstone protection.

Each attempt uses a driver savepoint inside an explicitly released boundary, so large batches do not retain one savepoint per row. The driver scope is required to isolate its failed-query tracking. Failure cleanup restores and releases the enclosing boundary; if cleanup also fails, an AggregateError retains both errors and stops retrying the unusable transaction. The normal path adds savepoint commands; only a primary-key-conflict retry
adds a catalog query and another insert attempt. Transactional effects from the
failed attempt roll back; PostgreSQL sequence consumption need not roll back.

In lenient codegen, the PostgreSQL worker schema preserves otherwise unsupported
database default expressions as SQL defaults. SQLite default translation and
strict-mode validation are unchanged; consumers regenerate worker artifacts to
pick up this metadata. Conflict selection does not infer default values from
that metadata.

## Key Boundaries

### 1. Codegen Boundary

- `src/codegen-schema.ts` is the source of truth for generated artifacts.
- Generated outputs are consumer-owned and write-only.
- Codegen should prefer inference from Postgres catalogs and comments before requiring manual overrides.

### 2. Shared Contract Boundary

- `src/shared/**` must remain portable and data-oriented.
- Protocol types should not import consumer code or worker-specific runtime state.
- Shared metadata is contract, not application logic.

### 3. Library Runtime Boundary

- `src/**` must remain independent of `worker/**`.
- The sync runtime depends on injected runtime/platform hooks rather than browser-framework or worker-specific globals.
- Consumer-specific notification, storage, auth wiring, view setup, compatibility tables, and schema objects should enter through configuration or runtime injection.
- `src/runtime/browser-sqlite.ts` may own reusable browser-local database lifecycle behavior, but it must stay schema-agnostic and accept consumer specifics only through generated metadata and injected hooks.

### 4. Worker Boundary

- `worker/**` owns generic request handling, auth validation, Postgres access, push application, and pull evaluation.
- The worker must receive schema tables, syncable table names, metadata, and worker config from injected artifacts.
- Worker logic must not hard-code consumer schema assumptions.
- With `OOSYNC_RLS_ROLE` configured, establish the verified subject and trusted role inside the outer transaction before any sync query. Abort on setup failure. Commit and rollback both end the identity scope. RPC overrides cannot replace verified identity bindings.

### 5. Consumer Boundary

- Consumer-specific table names, ownership rules, collections, and domain semantics belong in config, generated artifacts, or consumer code.
- If a behavior is only correct for one application, it does not belong in oosync runtime code.

## Configuration Inputs

oosync primarily learns about a schema from these inputs, in this order:

1. Postgres catalogs and constraints
2. Postgres table comments with `@oosync.*` tags
3. `oosync.codegen.config.json`

Use overrides to express exceptions, not as the default modeling mechanism.

## Runtime Components

### Library Runtime

- `src/runtime/browser-sqlite.ts`
  - Generic browser SQLite client/runtime helpers including sql.js initialization, persistence, migration execution, outbox backup, trigger control, and `createBrowserSyncRuntime(...)`.
- `src/sync/engine.ts`
  - Push/pull orchestration, ordering, retry behavior, incremental sync state.
- `src/sync/outbox.ts`
  - Durable queue utilities and local-row lookup helpers.
- `src/sync/apply-remote-changes.ts`
  - Remote-row application into SQLite with conflict-target handling.
- `src/sync/service.ts`
  - Sync lifecycle, scheduling, realtime coordination, and consumer-facing control surface.
- `src/sync/realtime.ts`
  - Optional realtime integration that triggers pull work.
- `src/sync/runtime-context.ts`
  - Injected runtime dependencies such as local schema, queue table, sqlite instance access, persistence hooks, and logging.

### Sync shutdown

`SyncService.stopAutoSync()` pauses scheduling and cancels startup retry waits
and deferred online listeners; it can be restarted. It does not drain requests
already running. `await service.destroy()` is the permanent, idempotent shutdown
boundary: new sync/start calls are rejected, Realtime subscriptions and debounce
callbacks stop, and active service DB operations (including periodic outbox
probes and persistence) drain before it resolves. Consumers must await it before
closing or replacing SQLite. Requests already running finish normally rather
than being abandoned during apply/persistence. Consumer-owned async completion
callbacks still require consumer lifetime guards. Failed subscription teardown
can be retried by calling `destroy()` again; the service remains closed to new
sync work during that retry. No schema or worker protocol
change is involved.

### Browser database rebuild safety

Before a database-version rebuild, schema-version clearing, or configured forced-reset URL, the browser runtime inspects the persisted database through an isolated, read-only SQLite snapshot. Any remaining `sync_push_queue` row blocks the operation regardless of status. Nonempty, unsupported, or unreadable persisted outbox backups also block it. Inspection failures fail closed. A blocked initialization leaves database bytes, version, backup, and sync watermark intact and throws `BrowserSqliteMigrationBlockedError` with a `reason` of `outbox`, `backup`, `local_data`, or `inspection_failed`.

Every populated application table blocks by default, including tables present in the new `syncableTables` contract. New metadata and installed triggers do not prove that pre-existing rows reached the server. Promoting a previously local-only table to synced status is supported only after its rows are durably preserved and approved through the hook; membership in the new sync schema never authorizes discard. SQLite internals and runtime trigger-control metadata are excluded. Consumers may provide `hooks.canDiscardLocalTable({ rawDb, userId, tableName })`, returning exactly `true` only for reconstructible data or data already durably preserved. The hook receives the read-only snapshot; it cannot waive outbox or backup checks. No consumer table names are built into the guard. Wire this through consumer-owned hooks, not edits to generated wrappers.

The guard detects risk; it does not synchronize an old schema, export local-only data, or replay incompatible writes. Recover using a compatible app to synchronize or preserve local work before retrying. Consumers should display the blocked error and must not respond by clearing storage. Normal startup without a migration remains available with pending writes. Explicit `clearDb()` is still a destructive consumer operation and is outside this guard.

This is a persisted-snapshot check, not cross-tab locking or proof that every synced row exists remotely. It assumes the outbox contract correctly tracks local writes. Coordinate shutdown of old tabs/devices and persistence of in-memory changes before upgrading; concurrent writers remain a separate lifecycle concern.

### Worker Runtime

- `worker/src/index.ts`
  - `createWorker(...)`, auth verification, database connection setup, request processing, and sync response shaping.
- `worker/src/sync-schema.ts`
  - Table metadata helpers, pull-rule evaluation, push sanitization, and collection loading.
- `worker/src/debug.ts`
  - Diagnostic output control.

## Local Development

Primary repository validation commands:

- `npm run typecheck`
- `npm run lint`
- `npm run check`
- `npm run test`

Codegen DB selection prefers `OOSYNC_DATABASE_URL`. `DATABASE_URL` is only accepted automatically when it clearly targets a local Supabase-style database endpoint.

## Change Workflows

### Schema / Codegen Change

1. Adjust Postgres schema, comment tags, or expected inference behavior.
2. Update `src/codegen-schema.ts` if inference or output generation must change.
3. Regenerate artifacts in the consumer project, including thin browser wrappers when `browserSqlite` outputs are configured.
4. Run the drift check path.
5. Validate that runtime code still matches the generated contract assumptions.

### Sync Runtime Change

1. Identify whether the change belongs in shared contract, runtime context, engine behavior, or worker behavior.
2. Preserve the separation between `src/**` and `worker/**`.
3. Validate the smallest relevant commands and tests.

## Guidance For AI Agents

When changing this repository, first decide which layer owns the work:

- Generator/input modeling issue: start with `src/codegen-schema.ts`.
- Shared protocol or metadata issue: start with `src/shared/**`.
- Local sync runtime issue: start with `src/sync/**` and `src/runtime/**`.
- Worker-side push/pull behavior issue: start with `worker/src/**`.

Do not solve consumer-specific problems by hard-coding consumer logic into oosync. The durable architecture is: schema and config as inputs, generated artifacts as contract, local SQLite as the consumer runtime source of truth, and oosync as the generic sync engine and worker implementation.

## Incremental delivery

Postgres orders accepted writes. The [design constraints](#synchronization-design-philosophy-and-complexity-constraints) define what delivery guarantees and which conflicts can remain unresolved.

```
local edit → SQLite sync_push_queue → authenticated Worker → Postgres row
                                                          ↓ trigger
local rows + oosync_checkpoints ← validated pages ← sync_change_log
```

The [setup example](README.md#opting-into-incremental-delivery) uses the existing timestamp log. Each enabled table has one log row across all owners. Updating it in the data transaction serializes writers. A rollback unwinds both. The table-wide counter exposes activity across users and creates contention. Contents and IDs remain owner-filtered. The migration restricts direct table grants on the log to protect counters and retains compatibility timestamp writes. Check effective role privileges and the legacy trigger's behavior in the consuming deployment. Catalog inspection alone cannot prove arbitrary trigger code.

- **Late edit.** A device saved 40. An offline edit from yesterday arrives today. An accepted write advances the log to 41 even if the business timestamp stays in the past. A revision table stamps the live row with 41. A snapshot table simply becomes eligible for a new full comparison.
- **Removal.** A delete or change to an owner or primary key sets the revision table's `last_removal_revision`. A device behind that number receives the complete authorized key set with the first delta page. Only keys absent from that set may disappear. A complete snapshot supplies its own set, including the empty set. An empty ordinary delta grants no deletion authority.
- **Paging.** Negotiated `rowSync.version = 2` excludes enabled tables from legacy reads. Under READ COMMITTED one statement reads the header, owner rows and optional IDs. The first page fixes the upper bound T. Signed keyset cursors bind the owner, relation, starting position, history, mode, T and sort tuple. Deltas order by revision and typed PK with `after < revision <= T`. A superseded unread row may move beyond T and returns on a later sync. Snapshot scans order by PK and may include newer values. A terminal empty page still finishes at T. This is eventual convergence across pages.
- **Bounds.** The Worker shrinks the first page while keeping the entire ID list. An ID list that cannot accompany even the smallest usable page produces `fullScanRequired`. Discard that comparison and read a new complete snapshot without resending writes. A single oversized row or staging over 64 MiB per stream fails closed. The client validates scope, history, typed keys, ordering, completeness and membership before comparing.
- **Writes.** Both generations require complete identities and enforce stored and incoming ownership. A configured natural conflict target can replace an old PK with an unused one when constraints permit. The Worker validates the exact upload table declaration and publishes `trackedPushConfirmed` only after commit. An applied upsert, applied authorized delete or verified absent delete counts. After a zero-row hard delete, recheck the complete primary key and verified owner under the log lock. A surviving or concurrently recreated own row prevents confirmation. Another owner's row is indistinguishable from an absent row. This requires read visibility of every own row eligible for deletion. A failed check must abort the upload. Soft deletes retain the existing full-key check. One ambiguous operation holds the table.
- **Local upload order.** SQLite queue entries refer to the current payload. Among pending entries for the same table and typed key, send the last enqueued operation in SQLite insertion order. A delete can supersede a pending insert and a later recreation can supersede a delete. Keep all represented IDs until confirmation. Remove only those frozen IDs, independently of later page failures. Failed and in-progress entries stay protected. Rejected upload recovery remains separate. A lost response or an acknowledged upload followed by a failed local save and a closed tab can cause a resend that overwrites a newer server edit.
- **Apply.** The engine stages complete comparisons. SQLite checks all unresolved queue states, including failed edits and pending deletes. A synchronous savepoint per FK group suppresses outbound triggers, removes obsolete child keys before parents, writes parents before children and saves eligible checkpoints with the rows. Clean tracked copies take server state independent of edit timestamps. A dirty key holds new progress for its table while independent changes can apply. An unchanged table has no new progress to hold. Once all legacy pages have applied and the image has persisted, their watermark advances independently of tracked holds and tracked errors. Scoped calls cannot advance it. In mixed databases a suppressed update or delete that hits a pending legacy row leaves the local edit queued. A guard on a different table during a cascade still fails the apply. Dependency conflicts roll back the affected group. The next ordinary sync retries from durable progress. Realtime is optional.
- **Recovery.** `oosync_checkpoints` lives only in SQLite. It stores the user, table, contract, history UUID and decimal revision. The browser persists the database image together. A failed save must be retried. A changed history, ahead checkpoint, changed contract, unresolved prototype state or unverified local absence requires reconciliation. A manual full download retains the checkpoint and cannot repair incompatible history or an unverified replica. Preserve and verify local-only work across all tables before rebuilding the local database. A bad checkpoint blocks its FK group. Unresolved prototype state or a tracked backup awaiting reconciliation can block the entire cycle. Truncate rotates history. Restore under maintenance with new histories and normal triggers, even if counters happen to match. Stop comparisons before rollback and re-baseline after a capture gap.

A scoped `forceFullSyncDown({tables})` intersects caller restrictions and omits the legacy cutoff. It leaves global progress untouched. An explicit empty list permits uploads only. Optional `parentRecovery` identifies a snapshot's filtered parent and allowed legacy tables. The engine can make one write-free parent read and recheck current children. A confirmed miss suppresses repeat lookups for the same missing set until resolution, a new session or a manual full refresh. Consumers own the visibility rule and preservation of the complete local replica.
