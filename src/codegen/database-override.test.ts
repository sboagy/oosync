/** Verify the CLI accepts host lists without accepting password-bearing input. */
import { expect, it } from "vitest";
import { databaseOverride } from "./credentials";

it.each(["postgres", "postgresql"])("supports %s host lists", (scheme) => {
  const value = `${scheme}://user@localhost:54322,127.0.0.1:54323/db`;
  expect(databaseOverride(value)).toBe(value);
});

const marker = "synthetic";
it.each([
  `postgres:postgres://user:${marker}@localhost/db`,
  `postgresql://user:${marker}@host:5432,host2:5433/db`,
  `postgres://user@host:5432,host2:5433/db?password=${marker}`,
])("rejects unsafe overrides without echoing the input", (value) => {
  expect(() => databaseOverride(value)).toThrow(/^Use OOSYNC_DATABASE_URL/);
});
