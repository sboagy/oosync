/**
 * Validate revision and history identifiers and give each replicated row
 * a stable identity using every primary key field in catalog order.
 */

import type { RowKey } from "./protocol";
import type { RowContract } from "./row-sync";

export function revision(value: unknown): value is string {
  return (
    typeof value === "string" &&
    /^(0|[1-9]\d{0,18})$/.test(value) &&
    BigInt(value) <= 9223372036854775807n
  );
}
export function historyId(value: unknown): value is string {
  return (
    typeof value === "string" &&
    /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/.test(value)
  );
}
export function property(column: string) {
  return column.replace(/_([a-z0-9])/g, (_, c: string) => c.toUpperCase());
}

/** Canonical row keys always use catalog names, in declared PK order. */
export function rowKey(
  c: RowContract,
  data: Record<string, unknown>,
  camel = false
): RowKey {
  const key: RowKey = {};
  for (const { name, type } of c.keys) {
    const v = data[camel ? property(name) : name];
    const limit = type === "integer" ? 2147483648 : 32768;
    if (type === "integer" || type === "smallint") {
      if (
        typeof v !== "number" ||
        !Number.isInteger(v) ||
        v < -limit ||
        v >= limit
      )
        throw new Error("Invalid integer row key");
      key[name] = v;
    } else {
      if (typeof v !== "string" || (type === "uuid" && !historyId(v)))
        throw new Error("Invalid text row key");
      key[name] = v;
    }
  }
  return key;
}

export function rowIdentity(c: RowContract, key: RowKey) {
  return c.keys.length === 1
    ? String(key[c.keys[0].name])
    : JSON.stringify(
        Object.fromEntries(
          c.keys.map(({ name }) => [property(name), key[name]])
        )
      );
}
