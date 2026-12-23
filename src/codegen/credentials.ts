/** Keep database credentials inside schema introspection and out of build tools. */
export function databaseOverride(value: string): string {
  // Match Postgres.js's authority boundary and last @, including host lists
  // with per-host ports that the single-host URL parser cannot represent.
  const match = /^postgres(?:ql)?:\/\/([^/]+)/i.exec(value);
  if (match && !/[?#\s]/.test(value)) {
    const authority = match[1];
    const userInfo = authority.slice(0, authority.lastIndexOf("@") + 1);
    if (!userInfo.includes(":")) return value;
  }
  throw new Error(
    "Use OOSYNC_DATABASE_URL for database credentials or connection options."
  );
}

export function buildEnvironment(source: NodeJS.ProcessEnv) {
  const env: NodeJS.ProcessEnv = {};
  for (const key of [
    "PATH",
    "HOME",
    "USERPROFILE",
    "SystemRoot",
    "TEMP",
    "TMP",
    "TMPDIR",
    "CI",
    "NO_COLOR",
    "FORCE_COLOR",
    "LANG",
  ]) {
    if (source[key] !== undefined) env[key] = source[key];
  }
  return env;
}
