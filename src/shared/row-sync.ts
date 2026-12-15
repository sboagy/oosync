/**
 * Define how Postgres records changes for each opted-in table.
 * The generator builds triggers and indexes from the table contract. The
 * Worker uses the same definitions to check the installation before reading.
 */

/** The versioned catalog contract doubles as the capture fingerprint. */
export interface RowContract {
  version: 2;
  strategy: "revision" | "snapshot";
  schema: string;
  table: string;
  owner: string;
  ownerType: string;
  keys: { name: string; type: string }[];
}

export function identifier(value: string): string {
  if (!/^[a-z_][a-z0-9_]{0,62}$/.test(value))
    throw new Error("Unsupported row sync identifier");
  return `"${value}"`;
}

// Only validated identifiers enter these statements, never request values.
export function catalogQuery(schema: string, table: string, owner: string) {
  for (const name of [schema, table, owner]) identifier(name);
  return `select jsonb_build_object('version',2,'schema','${schema}','table','${table}',
 'owner','${owner}','ownerType',o.atttypid::regtype::text,
 'keys',jsonb_agg(jsonb_build_object('name',k.attname,'type',k.atttypid::regtype::text) order by p.pos)) contract
 from pg_catalog.pg_class c
 join pg_catalog.pg_attribute o on o.attrelid=c.oid and o.attname='${owner}' and o.attnotnull and not o.attisdropped
 join pg_catalog.pg_index i on i.indrelid=c.oid and i.indisprimary and i.indisvalid
 cross join lateral unnest(i.indkey) with ordinality p(num,pos)
 join pg_catalog.pg_attribute k on k.attrelid=c.oid and k.attnum=p.num
 where c.oid='"${schema}"."${table}"'::regclass and c.relkind='r' and not c.relispartition
 and p.pos<=i.indnkeyatts group by o.atttypid`;
}

export function validateContract(
  c: RowContract,
  pk: string | readonly string[]
) {
  identifier(c.owner);
  identifier(c.table);
  identifier(c.schema);
  const keys = c.keys.map((k) => k.name);
  for (const key of c.keys) {
    identifier(key.name);
    if (
      !["text", "uuid", "character varying", "integer", "smallint"].includes(
        key.type
      )
    )
      throw new Error("Unsupported row sync key type");
  }
  if (
    !["uuid", "text", "character varying"].includes(c.ownerType) ||
    !["snapshot", "revision"].includes(c.strategy) ||
    c.version !== 2 ||
    !keys.length ||
    JSON.stringify(keys) !== JSON.stringify([pk].flat())
  )
    throw new Error("Invalid row sync owner or primary key");
}

// The generator and the Worker verify exactly the same installation.
export function capture(c: RowContract) {
  const ns = identifier(c.schema),
    table = identifier(c.table),
    log = `${ns}.sync_change_log`;
  const live = c.strategy === "revision";
  const identity = [...new Set([c.owner, ...c.keys.map((k) => k.name)])];
  const moved = identity
    .map((k) => `OLD.${identifier(k)} IS DISTINCT FROM NEW.${identifier(k)}`)
    .join(" OR ");
  const name = identifier(`oosync_track_${c.table}`);
  const fn = `${ns}.${name}`;
  const index = identifier(`oosync_scan_${c.table}`);
  const scan = [c.owner, "oosync_revision", ...c.keys.map((k) => k.name)].map(
    identifier
  );
  const body = `
BEGIN
  IF TG_TABLE_SCHEMA <> '${c.schema}' OR TG_TABLE_NAME <> '${c.table}' THEN
    RAISE EXCEPTION 'Unexpected capture scope';
  END IF;
  IF TG_OP = 'TRUNCATE' THEN
    UPDATE ${log} SET history_id = gen_random_uuid(), revision = 1, last_removal_revision = 0
      WHERE table_name = '${c.table}';
    RETURN NULL;
  END IF;${
    live
      ? `
  IF TG_WHEN = 'BEFORE' THEN
    UPDATE ${log} SET revision = revision + 1 WHERE table_name = '${c.table}'
      RETURNING revision INTO STRICT NEW.oosync_revision;
    RETURN NEW;
  END IF;
  IF TG_OP = 'DELETE' OR ${moved} THEN
    UPDATE ${log} SET revision = revision + 1, last_removal_revision = revision + 1
      WHERE table_name = '${c.table}';
    IF NOT FOUND THEN RAISE EXCEPTION 'Missing removal counter'; END IF;
  END IF;`
      : `
  UPDATE ${log} SET revision = revision + 1 WHERE table_name = '${c.table}';
  IF NOT FOUND THEN RAISE EXCEPTION 'Missing snapshot counter'; END IF;`
  }
  RETURN NULL;
END
`;
  const triggers: [string, string, number][] = [
    ["oosync_reset", "AFTER TRUNCATE FOR EACH STATEMENT", 32],
    ...(live
      ? ([
          ["zz_oosync_stamp", "BEFORE INSERT OR UPDATE FOR EACH ROW", 23],
          ["oosync_removed", "AFTER UPDATE OR DELETE FOR EACH ROW", 25],
        ] as [string, string, number][])
      : [
          [
            "oosync_snapshot",
            "AFTER INSERT OR UPDATE OR DELETE FOR EACH ROW",
            29,
          ] as [string, string, number],
        ]),
  ];
  return { ns, table, log, live, fn, index, scan, body, triggers };
}

export function prerequisites(c: RowContract) {
  const { ns, table, log, live } = capture(c);
  return `EXISTS (SELECT FROM (${catalogQuery(c.schema, c.table, c.owner)}) p WHERE p.contract = '${JSON.stringify({ ...c, strategy: undefined }).replaceAll("'", "''")}'::jsonb)
 AND EXISTS (SELECT FROM pg_attribute a JOIN pg_index i ON i.indrelid=a.attrelid
 WHERE a.attrelid='${log}'::regclass AND a.attname='table_name' AND a.atttypid='text'::regtype
 AND i.indisprimary AND i.indnkeyatts=1 AND i.indkey[0]=a.attnum)
 AND EXISTS (SELECT FROM pg_attribute WHERE attrelid='${log}'::regclass AND attname='changed_at' AND atttypid='text'::regtype AND attnotnull)
 AND EXISTS (SELECT FROM pg_trigger WHERE tgrelid='${ns}.${table}'::regclass AND tgenabled IN ('O','A') AND tgtype=29 AND tgqual IS NULL AND tgname NOT LIKE 'oosync_%')
 AND NOT EXISTS (SELECT FROM pg_trigger WHERE tgrelid='${ns}.${table}'::regclass AND
 (tgname IN ('oosync_row','oosync_truncate') ${live ? "OR (tgtype & 3=3 AND tgtype & 20<>0 AND tgname>'zz_oosync_stamp')" : ""}))`;
}
export function checkQuery(c: RowContract) {
  const { ns, table, log, live, fn, body, index, scan, triggers } = capture(c);
  const cols = live
    ? `AND EXISTS (SELECT FROM pg_attribute a JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
 WHERE a.attrelid='${ns}.${table}'::regclass AND attname='oosync_revision' AND atttypid='int8'::regtype AND attnotnull AND pg_get_expr(d.adbin,d.adrelid)='1')
 AND EXISTS (SELECT FROM pg_index i WHERE i.indrelid='${ns}.${table}'::regclass AND i.indexrelid=to_regclass('${ns}.${index}') AND i.indisvalid AND i.indpred IS NULL
 AND (SELECT array_agg(a.attname::text ORDER BY k.n) FROM unnest(i.indkey) WITH ORDINALITY k(id,n) JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=k.id)=ARRAY['${scan.map((x) => x.slice(1, -1)).join("','")}'])`
    : "";
  const expected = triggers.map(([n, , v]) => `('${n}',${v})`).join(",");
  return `SELECT 1 FROM ${log} WHERE table_name='${c.table}' AND revision>0 AND last_removal_revision BETWEEN 0 AND revision AND history_id IS NOT NULL
 AND ${prerequisites(c)} ${cols}
 AND (SELECT count(*) FROM pg_trigger t JOIN pg_proc p ON p.oid=t.tgfoid WHERE tgrelid='${ns}.${table}'::regclass
 AND t.tgenabled IN ('O','A') AND tgqual IS NULL AND tgattr=''::int2vector AND p.oid=to_regprocedure('${fn}()') AND p.prosecdef AND p.prosrc=$body$${body}$body$
 AND (tgname,tgtype) IN (${expected}))=${triggers.length}`;
}
