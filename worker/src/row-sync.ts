/**
 * Serve bounded downloads of complete owner replicas from Postgres.
 * Validate requested tables and installed capture, then read authorized rows
 * and any required surviving keys together. Check continuation cursors against
 * the original bounds so later writes remain eligible for the next cycle.
 */

// Drizzle composes expressions and identifiers here, not standalone SQL statements.
import { sql as pgSql } from "drizzle-orm";
import type {
  RowPage,
  RowRead,
  RowSyncResponse,
  SyncChange,
  SyncRequest,
} from "../../src/shared/protocol";
import {
  historyId,
  property,
  revision,
  rowIdentity,
  rowKey,
} from "../../src/shared/row-keys";
import {
  checkQuery,
  identifier,
  type RowContract,
  validateContract,
} from "../../src/shared/row-sync";
import type {
  PullTableRule,
  TableMetaCore,
  WorkerTransaction,
} from "./sync-schema";

type Normalize = (
  table: string,
  id: string,
  row: Record<string, unknown>
) => SyncChange;
type Sign = (payload: unknown, secret: string) => Promise<string>;
type Registry = Record<string, TableMetaCore>;
export function checkPolicy(
  meta: TableMetaCore,
  table: string,
  rule?: PullTableRule
) {
  const c = meta?.rowSync;
  if (!c) return;
  validateContract(c, meta.primaryKey);
  if (c.table !== table || rule?.kind !== "eqUserId" || rule.column !== c.owner)
    throw new Error("Invalid row sync policy");
}

function validateRead(r: RowRead) {
  const cp = r?.checkpoint;
  if (
    !r ||
    typeof r !== "object" ||
    Array.isArray(r) ||
    Object.keys(r).some(
      (k) => !["force", "checkpoint", "cursor"].includes(k)
    ) ||
    (r.force !== undefined && typeof r.force !== "boolean") ||
    (cp !== undefined &&
      (!cp ||
        !historyId(cp.historyId) ||
        !revision(cp.after) ||
        cp.after === "0")) ||
    (r.cursor !== undefined && (!r.cursor || typeof r.cursor !== "string"))
  )
    throw new Error("Invalid row sync read");
}
function pageSize(request: SyncRequest) {
  const n = request.pageSize ?? 200;
  if (!Number.isSafeInteger(n) || n < 1) throw new Error("Invalid page size");
  return Math.min(n, 500);
}
export function negotiate(
  payload: SyncRequest,
  registry: Registry,
  allowed: readonly string[]
) {
  const request = payload.rowSync;
  if (request === undefined) return;
  if (
    request?.version !== 2 ||
    !request.tables ||
    typeof request.tables !== "object" ||
    Array.isArray(request.tables) ||
    !Array.isArray(request.uploadTables)
  )
    throw new Error("Invalid row sync envelope");
  const expected = new Set(
    payload.changes.map((x) => x.table).filter((t) => registry[t]?.rowSync)
  );
  if (
    expected.size !== request.uploadTables.length ||
    new Set(request.uploadTables).size !== expected.size ||
    request.uploadTables.some((t) => !expected.has(t))
  )
    throw new Error("Invalid tracked upload declaration");
  for (const [table, r] of Object.entries(request.tables)) {
    const c = registry[table]?.rowSync;
    if (
      !c ||
      !allowed.includes(table) ||
      (payload.pullTables && !payload.pullTables.includes(table)) ||
      (r.cursor && payload.changes.length)
    )
      throw new Error("Invalid tracked selection");
    validateRead(r);
    pageSize(payload);
  }
  if (payload.pullCursor && payload.changes.length)
    throw new Error("Continuation cannot upload");
  const response: RowSyncResponse = {
    version: 2,
    tables: {},
    trackedPushConfirmed: Object.fromEntries(
      [...expected].map((t) => [t, true])
    ),
  };
  return response;
}

interface ReadParams {
  maxBytes?: number;
  tx: WorkerTransaction;
  user: string;
  payload: SyncRequest;
  registry: Registry;
  secret?: string;
  sign: Sign;
  normalize: Normalize;
}
export async function verifyCapture(tx: WorkerTransaction, c: RowContract) {
  await tx.execute(
    pgSql.raw(
      `lock table ${identifier(c.schema)}.${identifier(c.table)} in access share mode`
    )
  );
  return (
    ((await tx.execute(pgSql.raw(checkQuery(c)))) as unknown[]).length === 1
  );
}
type Position = {
  removal: string;
  upper: string;
  historyId: string;
  kind: "snapshot" | "delta";
  key: (string | number)[];
  rev?: string;
};
const bytes = (x: unknown) =>
  new TextEncoder().encode(JSON.stringify(x)).length;
const DEFAULT_PAGE_BYTES = 1024 * 1024;
function sortKey(c: RowContract) {
  return c.keys.map((k) =>
    pgSql.raw(
      `r.${identifier(k.name)}${k.type.includes("char") || k.type === "text" ? ' COLLATE "C"' : ""}`
    )
  );
}
interface Header {
  head: string;
  history: string;
  removal: string;
  entries: { data: Record<string, unknown>; rev?: string }[];
  ids: RowPage["ids"] | null;
  overflow: boolean | null;
}
// The first statement fixes the bound. The next statements keep using it,
// including when all the unread deltas have since moved past that bound.
export function pageQuery(
  c: RowContract,
  user: string,
  r: RowRead,
  pos: Position | undefined,
  limit: number,
  budget: number
) {
  const table = pgSql.raw(`${identifier(c.schema)}.${identifier(c.table)}`);
  const owner = pgSql`r.${pgSql.identifier(c.owner)}=${user}`;
  const after = r.checkpoint?.after ?? "0";
  const delta = c.strategy === "revision" && !!r.checkpoint && !r.force;
  const rev = pgSql`r.oosync_revision`;
  const order = sortKey(c);
  const tuple = c.keys.map(
    (k, i) => pgSql`${pos?.key[i]}::${pgSql.raw(k.type)}`
  );
  if (delta) {
    order.unshift(rev);
    tuple.unshift(pgSql`${pos?.rev}::bigint`);
  }
  const comma = pgSql`,`;
  const sort = pgSql.join(order, comma);
  const keyCols = pgSql.join(
    c.keys.map((k) => pgSql`r.${pgSql.identifier(k.name)}`),
    comma
  );
  const key =
    c.keys.length === 1
      ? pgSql`to_jsonb(${keyCols})`
      : pgSql`jsonb_build_array(${keyCols})`;
  // An unsorted, bounded list. Never accumulate the prefix after the byte
  // budget is exhausted and never publish a prefix as a complete key set.
  const ids =
    delta && !pos
      ? pgSql`left join lateral (
 select jsonb_agg(k) filter(where used<=${budget}) ids, bool_or(used>${budget}) overflow from (
 select k,1+sum(octet_length(k::text)+1) over(rows unbounded preceding) used from (
 select ${key} k from ${table} r where h.last_removal_revision>${after}::bigint and ${owner} limit ${Math.floor(budget / 2) + 1}) keys) counted
 ) i on true`
      : pgSql`cross join (select null ids,false overflow) i`;
  const upper = pos ? pgSql`${pos.upper}::bigint` : pgSql`h.revision`;
  const bounds = delta
    ? pgSql`and ${rev}>${after}::bigint and ${rev}<=${upper}`
    : pgSql``;
  const resume = pos
    ? pgSql`and (${sort})>(${pgSql.join(tuple, comma)})`
    : pgSql``;
  const revisionField = delta ? pgSql`,'rev',r.oosync_revision::text` : pgSql``;
  const changed =
    !pos && !r.force ? pgSql`and h.revision>${after}::bigint` : pgSql``;
  return pgSql`select h.revision::text head,h.history_id::text history,h.last_removal_revision::text removal,i.ids,i.overflow,
 array_to_json(array(
 select json_build_object('data',to_jsonb(r)-'oosync_revision'${revisionField})
 from ${table} r where ${owner}
 ${changed}
 ${bounds}
 ${resume}
 order by ${sort} limit ${limit + 1})) entries
 from ${pgSql.identifier(c.schema)}.sync_change_log h ${ids} where h.table_name=${c.table}`;
}

function checkHistory(h: Header, r: RowRead, start: string, pos?: Position) {
  if (
    !h ||
    !historyId(h.history) ||
    !revision(h.head) ||
    !revision(h.removal) ||
    BigInt(h.removal) > BigInt(h.head)
  )
    return "capture_invalid";
  if (
    (r.checkpoint && r.checkpoint.historyId !== h.history) ||
    BigInt(start) > BigInt(h.head) ||
    (pos && (pos.historyId !== h.history || BigInt(pos.upper) > BigInt(h.head)))
  )
    return "reconcile_required";
}

async function readPage(
  p: ReadParams,
  c: RowContract,
  r: RowRead
): Promise<RowSyncResponse["tables"][string]> {
  const { user, secret, sign } = p;
  const start = r.checkpoint?.after ?? "0";
  const signature = (pos: Position) =>
    sign(
      [2, user, c.table, start, r.force ?? false, c.strategy, pos],
      secret ?? ""
    );
  let pos: Position | undefined;
  if (r.cursor) {
    try {
      const decoded = JSON.parse(decodeURIComponent(atob(r.cursor)));
      if (!secret || decoded.sig !== (await signature(decoded.pos)))
        throw new Error("Invalid row cursor signature");
      pos = decoded.pos;
    } catch {
      return { error: "invalid_cursor" };
    }
  }
  const size = pageSize(p.payload),
    budget = p.maxBytes ?? DEFAULT_PAGE_BYTES;
  if (!Number.isSafeInteger(budget) || budget <= 0)
    throw new Error("Invalid tracked page budget");
  const [h] = (await p.tx.execute(
    pageQuery(c, user, r, pos, size, budget)
  )) as Header[];
  const error = checkHistory(h, r, start, pos);
  if (error) return { error };
  const upper = pos?.upper ?? h.head;
  const base = {
    table: c.table,
    user,
    start,
    historyId: h.history,
    upper,
    previous: r.cursor,
    removal: pos?.removal ?? h.removal,
  };
  const kind =
    !r.checkpoint || r.force || c.strategy === "snapshot"
      ? "snapshot"
      : "delta";
  if (pos && pos.kind !== kind) return { error: "invalid_cursor" };
  if (!pos && !r.force && start === upper)
    return { ...base, kind: "unchanged", complete: true, changes: [] };
  return fitPage(
    { ...base, kind, complete: false, changes: [] },
    h,
    c,
    p,
    budget,
    secret ? signature : undefined
  );
}

async function fitPage(
  base: RowPage & { kind: Position["kind"] },
  h: Header,
  c: RowContract,
  p: ReadParams,
  budget: number,
  signature?: (pos: Position) => Promise<string>
): Promise<RowSyncResponse["tables"][string]> {
  const { kind, upper, start } = base;
  const compare =
    kind === "delta" && !base.previous && BigInt(h.removal) > BigInt(start);
  const fallback: RowPage = {
    ...base,
    kind: "fullScanRequired",
  };
  if (h.overflow) return fallback;
  const changes = h.entries
    .slice(0, pageSize(p.payload))
    .map(({ data, rev }) => {
      const id = rowIdentity(c, rowKey(c, data));
      return {
        ...p.normalize(
          c.table,
          id,
          Object.fromEntries(
            Object.entries(data).map(([k, v]) => [property(k), v])
          )
        ),
        revision: rev,
      };
    });
  // A nonterminal page must contain a row and a signed position.
  const makePage = async (): Promise<RowPage | undefined> => {
    if (changes.length === h.entries.length)
      return { ...base, changes, complete: true };
    const last = changes.at(-1);
    if (!last || !signature) return;
    const pos: Position = {
      removal: base.removal,
      upper,
      historyId: h.history,
      kind,
      key: Object.values(rowKey(c, last.data, true)),
      rev: last.revision,
    };
    const cursor = btoa(
      encodeURIComponent(JSON.stringify({ pos, sig: await signature(pos) }))
    );
    return { ...base, changes, cursor };
  };

  // Shrink the row page first. Never truncate the complete set of keys.
  const oversize = { error: "oversize" } as const;
  let tooLarge: RowPage | typeof oversize = oversize;
  for (;;) {
    const page = await makePage();
    if (!page) return oversize;
    if (bytes(page) <= budget) {
      if (!compare) return page;
      page.ids = h.ids ?? [];
      if (bytes(page) <= budget) return page;
      tooLarge = fallback;
    }
    if (changes.length <= 1 || !signature) return tooLarge;
    changes.splice(Math.floor(changes.length / 2));
  }
}
export async function readStreams(p: ReadParams, result: RowSyncResponse) {
  for (const [table, r] of Object.entries(p.payload.rowSync?.tables ?? {})) {
    const c = p.registry[table].rowSync;
    if (!c) throw new Error("Unconfigured row stream");
    if (result.trackedPushConfirmed[table] === false) {
      result.tables[table] = { error: "unconfirmed_push" };
      continue;
    }
    // A missing capture relation must not abort unrelated reads.
    const page = await p.tx
      .transaction(async (sp) => {
        const id = await verifyCapture(sp, c);
        return id
          ? readPage({ ...p, tx: sp }, c, r)
          : { error: "capture_invalid" as const };
      })
      .catch(() => ({ error: "capture_invalid" as const }));
    result.tables[table] =
      bytes(page) > (p.maxBytes ?? DEFAULT_PAGE_BYTES)
        ? { error: "oversize" }
        : page;
  }
}
