/**
 * Establish only the verified claims needed for policies, on the transaction
 * that performs the sync. Never persist request identity on a pooled session.
 */
import { sql } from "drizzle-orm";
import type { WorkerTransaction } from "./sync-schema";

export interface SyncIdentity {
  userId: string;
  anonymous?: unknown;
}

export async function establishIdentity(
  tx: WorkerTransaction,
  role: string,
  identity: SyncIdentity
): Promise<void> {
  const { userId, anonymous } = identity;
  if (
    !role.trim() ||
    !userId.trim() ||
    (anonymous !== undefined && typeof anonymous !== "boolean")
  ) {
    throw new Error("Invalid sync transaction identity");
  }
  const claims = JSON.stringify({ sub: userId, role, is_anonymous: anonymous });
  try {
    await tx.execute(sql`select
      set_config('role', ${role}, true),
      set_config('request.jwt.claim.sub', ${userId}, true),
      set_config('request.jwt.claim.role', ${role}, true),
      set_config('request.jwt.claims', ${claims}, true)`);
    const rows = await tx.execute(sql`select 1 from pg_catalog.pg_roles
      where rolname = current_user and current_user::text = ${role}
        and not rolsuper and not rolbypassrls
        and current_setting('request.jwt.claim.sub', true) = ${userId}`);
    if ((rows as unknown[]).length !== 1)
      throw new Error("Unexpected role or subject");
  } catch {
    // Driver errors can include the SQL arguments and identity.
    throw new Error("Cannot establish sync transaction identity");
  }
}
