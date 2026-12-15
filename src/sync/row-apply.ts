/**
 * Commit downloaded rows and their checkpoints together in SQLite.
 * Compare complete key sets to detect removals, protect unsent edits and apply
 * related tables in foreign-key order. Each group uses its own savepoint so
 * a blocked group can roll back while independent tables make progress.
 */

import { progress } from "../runtime/checkpoints";
import type {
  IRawSqliteDatabase as Db,
  SqliteCompatibleValue,
} from "../runtime/sqlite-wasm-adapter";
import type { RevisionChange } from "../shared/protocol";
import { property, rowKey } from "../shared/row-keys";
import { identifier, type RowContract } from "../shared/row-sync";
import { sanitizeDataForSqliteBinding } from "./apply-remote-changes";
import { pendingKeys } from "./outbox";

export interface StagedTable {
  c: RowContract;
  start: ReturnType<typeof progress>;
  changes: Map<string, RevisionChange>;
  historyId: string;
  completeKeys?: Set<string>;
  unchanged?: boolean;
  blocked?: boolean;
  upper: string;
}

function schemaName(value: unknown) {
  if (typeof value !== "string") throw new Error("Missing SQLite schema name");
  return value;
}

function apply(
  db: Db,
  c: RowContract,
  change: RevisionChange,
  user: string,
  columns: Map<string, string[]>
) {
  const table = identifier(c.table);
  const primary = c.keys.map((k) => identifier(k.name));
  if (change.deleted) {
    const where = primary.map((k) => `${k}=?`).join(" AND ");
    db.run(`DELETE FROM ${table} WHERE ${identifier(c.owner)}=? AND ${where}`, [
      user,
      ...Object.values(rowKey(c, change.data, true)),
    ]);
    return;
  }
  // Use the actual SQLite columns so server-only fields are never bound.
  let namesInTable = columns.get(table);
  if (!namesInTable) {
    namesInTable = db
      .exec(`PRAGMA table_info(${table})`)[0]
      .values.map((row) => schemaName(row[1]));
    columns.set(table, namesInTable);
  }
  const fields = namesInTable.filter((k) =>
    Object.hasOwn(change.data, property(k))
  );
  const names = fields.map(identifier);
  const values = sanitizeDataForSqliteBinding(change.data);
  const updates = names
    .filter((k) => !primary.includes(k))
    .map((k) => `${k}=excluded.${k}`);
  const action = updates.length ? `UPDATE SET ${updates.join(",")}` : "NOTHING";
  db.run(
    `INSERT INTO ${table} (${names.join(",")}) VALUES (${names.map(() => "?").join(",")})
 ON CONFLICT (${primary.join(",")}) DO ${action}`,
    fields.map((k) => values[property(k)] as SqliteCompatibleValue)
  );
}

// Validate identity and ownership even for rows not present in a delta.
function missing(db: Db, user: string, t: StagedTable, dirty: Set<string>) {
  const absent: RevisionChange[] = [];
  if (!t.completeKeys) return absent;
  const c = t.c;
  const stmt = db.prepare(
    `SELECT ${c.keys.map((k) => identifier(k.name)).join(",")} FROM ${identifier(c.table)} WHERE ${identifier(c.owner)}=?`
  );
  try {
    stmt.bind([user]);
    while (stmt.step()) {
      const pk = rowKey(c, stmt.getAsObject());
      const key = JSON.stringify(pk);
      if (t.completeKeys.has(key) || dirty.has(key)) continue;
      if (!t.start)
        throw new Error("Unverified local replica requires reconciliation");
      absent.push({
        table: c.table,
        rowId: key,
        data: Object.fromEntries(
          Object.entries(pk).map(([k, v]) => [property(k), v])
        ),
        deleted: true,
        lastModifiedAt: "",
      });
    }
  } finally {
    stmt.free();
  }
  return absent;
}

// Explicit child deletes run first. Refuse any remaining dependent, even
// when SQLite would silently cascade through an omitted or dirty table.
function guardDeletes(db: Db, parents: Set<string>) {
  const guards: string[] = [];
  if (!parents.size) return guards;
  const refs =
    db.exec(`SELECT m.name,f.id,f."table",f."from",f."to",f.seq
 FROM sqlite_master m JOIN pragma_foreign_key_list(m.name) f
 WHERE m.type='table' ORDER BY m.name,f.id,f.seq`)[0]?.values ?? [];
  const grouped = new Map<
    string,
    { parent: string; child: string; matches: string[] }
  >();
  for (const [name, id, target, from, to, seq] of refs) {
    const parent = schemaName(target),
      child = schemaName(name);
    if (!parents.has(parent)) continue;
    const key = JSON.stringify([name, id]);
    const fk = grouped.get(key) ?? { parent, child, matches: [] as string[] };
    const referenced =
      to ??
      db
        .exec(`PRAGMA table_info(${identifier(parent)})`)[0]
        ?.values.find((r) => r[5] === Number(seq) + 1)?.[1];
    if (!referenced) throw new Error("Unresolved parent key");
    fk.matches.push(
      `c.${identifier(schemaName(from))}=OLD.${identifier(schemaName(referenced))}`
    );
    grouped.set(key, fk);
  }
  for (const { parent, child, matches } of grouped.values()) {
    const guard = identifier(`oosync_child_${guards.length}`);
    db.run(`CREATE TEMP TRIGGER ${guard} BEFORE DELETE ON ${identifier(parent)}
 WHEN EXISTS (SELECT 1 FROM ${identifier(child)} c WHERE ${matches.join(" AND ")})
 BEGIN SELECT RAISE(ABORT,'FOREIGN KEY still referenced'); END`);
    guards.push(guard);
  }
  return guards;
}

function collectWrites(
  db: Db,
  user: string,
  tables: StagedTable[],
  ids: ReadonlySet<string>,
  held: Set<string>
) {
  const writes: { c: RowContract; change: RevisionChange }[] = [];
  for (const t of tables) {
    const { c, start } = t;
    if (JSON.stringify(progress(db, user, c)) !== JSON.stringify(start))
      throw new Error("Stale row sync response");
    const dirty = pendingKeys(db, c, ids);
    if ((!t.unchanged && dirty.size) || t.blocked) held.add(c.table);
    for (const change of missing(db, user, t, dirty))
      writes.push({ c, change });
    for (const [key, change] of t.changes)
      if (!dirty.has(key)) writes.push({ c, change });
  }
  return writes;
}

/** One synchronous unit per FK-connected set. No promise can interleave a user edit. */
export function commitRows(
  db: Db,
  user: string,
  tables: StagedTable[],
  ids: ReadonlySet<string>
) {
  let applied = 0;
  const held = new Set<string>();
  db.run("SAVEPOINT oosync_apply");
  try {
    if (
      db.exec("SELECT disabled FROM sync_trigger_control WHERE id=1")[0]
        ?.values[0]?.[0] !== 0
    )
      throw new Error("Sync triggers unavailable");
    db.run("UPDATE sync_trigger_control SET disabled=1 WHERE id=1");
    const columns = new Map<string, string[]>();
    const writes = collectWrites(db, user, tables, ids, held);
    // Refuse silent identity transfers, including an occupied natural-key
    // replacement. The trigger also covers updates from FK actions.
    const guards = guardDeletes(
      db,
      new Set(writes.filter((w) => w.change.deleted).map((w) => w.c.table))
    );
    for (const { c } of tables) {
      if (!writes.some((w) => w.c === c && !w.change.deleted)) continue;
      const guard = identifier(`guard_${c.table}`);
      db.run(`CREATE TEMP TRIGGER ${guard} BEFORE UPDATE ON ${identifier(c.table)}
        WHEN OLD.${identifier(c.owner)} IS NOT NEW.${identifier(c.owner)}
        BEGIN SELECT RAISE(ABORT,'Owner mismatch');END`);
      guards.push(guard);
    }
    // The consumer supplies parent-first dependency order. Never replace a
    // natural-key occupant unless its deletion was independently authorized.
    for (const w of [
      ...writes.filter((w) => w.change.deleted).reverse(),
      ...writes.filter((w) => !w.change.deleted),
    ]) {
      apply(db, w.c, w.change, user, columns);
      applied++;
    }
    for (const guard of guards) db.run(`DROP TRIGGER temp.${guard}`);
    for (const t of tables) {
      if (held.has(t.c.table) || t.unchanged) continue;
      db.run(
        `INSERT INTO oosync_checkpoints VALUES (?,?,?,?,?)
 ON CONFLICT(user_id,table_name) DO UPDATE SET history_id=excluded.history_id,revision=excluded.revision`,
        [user, t.c.table, JSON.stringify(t.c), t.historyId, t.upper]
      );
    }
    db.run("UPDATE sync_trigger_control SET disabled=0 WHERE id=1");
    db.run("RELEASE oosync_apply");
    return { applied, held, affected: new Set(writes.map((w) => w.c.table)) };
  } catch (e) {
    db.run("ROLLBACK TO oosync_apply");
    db.run("RELEASE oosync_apply");
    throw e;
  }
}
/** Keep unrelated scopes moving when one connected group is blocked. */
export function dependencies(db: Db, names: string[]) {
  const groups = names.map((n) => new Set([n]));
  for (const name of names) {
    for (const row of db.exec(`PRAGMA foreign_key_list(${identifier(name)})`)[0]
      ?.values ?? []) {
      const child = groups.find((g) => g.has(name));
      const parent = groups.find((g) => g.has(schemaName(row[2])));
      if (child && parent && child !== parent) {
        for (const n of child) parent.add(n);
        groups.splice(groups.indexOf(child), 1);
      }
    }
  }
  return groups.map((group) => names.filter((n) => group.has(n)));
}
