/**
 * Store the last completed download for each user and table in SQLite.
 * Create the checkpoint table and reject incompatible replica definitions or
 * unfinished prototype work. The row writer advances progress with the data.
 */

import type { Checkpoint } from "../shared/protocol";
import { historyId, revision } from "../shared/row-keys";
import type { RowContract } from "../shared/row-sync";
import type { IRawSqliteDatabase as Db } from "./sqlite-wasm-adapter";

// One row per signed-in user and complete replica. Decimal TEXT avoids
// rounding int8 values. NULL progress means the baseline has not completed.
export function ensureProgress(db: Db) {
  db.run(`CREATE TABLE IF NOT EXISTS oosync_checkpoints (
 user_id TEXT NOT NULL, table_name TEXT NOT NULL, contract TEXT NOT NULL,
 history_id TEXT, revision TEXT, PRIMARY KEY(user_id,table_name),
 CHECK ((history_id IS NULL)=(revision IS NULL)))`);
  if (
    db.exec(
      "SELECT 1 FROM sqlite_master WHERE type='table' AND name='oosync_progress'"
    )[0]?.values.length &&
    db.exec("SELECT 1 FROM oosync_progress LIMIT 1")[0]?.values.length
  )
    throw new Error(
      "Reconcile prototype work before adopting incremental sync"
    );
}
export function progress(
  db: Db,
  user: string,
  c: RowContract
): Checkpoint | undefined {
  const stmt = db.prepare(
    "SELECT contract,history_id,revision FROM oosync_checkpoints WHERE user_id=? AND table_name=?"
  );
  try {
    stmt.bind([user, c.table]);
    if (!stmt.step()) return;
    const [contract, id, after] = stmt.get();
    if (contract !== JSON.stringify(c))
      throw new Error("Replica definition changed. Reconcile before syncing.");
    if (id === null && after === null) return;
    if (!historyId(id) || !revision(after) || after === "0")
      throw new Error("Invalid local checkpoint");
    return { historyId: id, after };
  } finally {
    stmt.free();
  }
}
