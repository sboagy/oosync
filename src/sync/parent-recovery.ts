/**
 * Find downloaded children whose required parent is missing from SQLite.
 * Remember unresolved parent sets in this session so repeated syncs can skip
 * the same catalog request while unrelated children continue to sync.
 */

import { property } from "../shared/row-keys";
import { identifier } from "../shared/row-sync";
import { pendingKeys } from "./outbox";
import type { StagedTable } from "./row-apply";
import type { SqliteRawDatabase as Db } from "./runtime-context";

// A snapshot may depend on a legacy parent filtered out at the last watermark.
// Only consumers that own the visibility rule can choose the recovery scope.
export interface ParentScope {
  table: string;
  column: string;
  parent: string;
  key: string;
  tables: string[];
}
export class ParentRecovery {
  private previous?: string;
  private image?: Db;
  readonly scope: ParentScope;
  constructor(scope: ParentScope) {
    this.scope = scope;
  }
  reset() {
    this.previous = undefined;
  }
  missing(db: Db, s: StagedTable, confirmed: Set<string>) {
    if (this.image !== db) {
      this.reset();
      this.image = db;
    }
    const dirty = pendingKeys(db, s.c, confirmed);
    const { column, parent, key } = this.scope;
    const stmt = db.prepare(
      `SELECT 1 FROM ${identifier(parent)} WHERE ${identifier(key)}=?`
    );
    const missing = new Map<string, string>();
    try {
      for (const [pk, change] of s.changes) {
        const id = change.data[property(column)];
        if (change.deleted || dirty.has(pk) || typeof id !== "string") continue;
        stmt.bind([id]);
        if (!stmt.step()) missing.set(pk, id);
      }
    } finally {
      stmt.free();
    }
    return missing;
  }
  signature(missing: Map<string, string>) {
    return JSON.stringify(
      [...new Set(missing.values())].sort((a, b) => a.localeCompare(b))
    );
  }
  needsPull(signature: string) {
    return this.previous !== signature;
  }
  remember(signature: string) {
    this.previous = signature;
  }
}
