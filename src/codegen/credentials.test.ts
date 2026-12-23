/** Check codegen credential boundaries without a database or live credentials. */
import { describe, expect, it } from "vitest";
import { buildEnvironment, databaseOverride } from "./credentials";

describe("codegen credentials", () => {
  it("gives build tools only their runtime settings", () => {
    expect(
      buildEnvironment({
        PATH: "bin",
        OOSYNC_DATABASE_URL: "fake",
        DATABASE_URL: "fake",
        OTHER_SECRET: "fake",
      })
    ).toEqual({ PATH: "bin" });
  });
  it("keeps a simple password-free CLI override", () => {
    const value = "postgres://user@localhost:54322/db";
    expect(databaseOverride(value)).toBe(value);
  });
  const credentialedUrl = new URL("postgres://user@localhost/db");
  credentialedUrl.password = "synthetic";
  it.each([
    credentialedUrl.href,
    "postgres://localhost/db?password=synthetic",
    "malformed synthetic",
  ])(
    "rejects credential-bearing or invalid input with fixed guidance",
    (value) => {
      expect(() => databaseOverride(value)).toThrow(
        /^Use OOSYNC_DATABASE_URL for database credentials or connection options\.$/
      );
    }
  );
});
