export const dynamic = Symbol("dynamic");
export function text(v: unknown) {
  return (
    v === dynamic || (typeof v === "string" && !!v.trim() && !v.includes("\0"))
  );
}
export function whole(v: unknown, min = 1, max = Number.MAX_SAFE_INTEGER) {
  return (
    v === dynamic ||
    (typeof v === "number" && Number.isSafeInteger(v) && v >= min && v <= max)
  );
}
export function ensure(ok: unknown, message: string): asserts ok {
  if (!ok) throw new TypeError(message);
}
export function schedule(values: readonly unknown[]) {
  let prior = 0;
  for (const value of values) {
    if (!whole(value) || (typeof value === "number" && value <= prior))
      return false;
    if (typeof value === "number") prior = value;
  }
  return true;
}
export function workerIssues(get: (key: string) => unknown) {
  const issues: string[] = [];
  if (!text(get("tenant"))) issues.push("Specify a tenant.");
  if (!text(get("provider.id"))) issues.push("Specify a stable provider id.");
  const retention = get("provider.keyRetention");
  if (retention !== dynamic && retention !== "indefinite")
    issues.push("Require indefinite provider idempotency key retention.");
  const contract = get("store.contract");
  if (contract !== dynamic && contract !== 2)
    issues.push("Use a contract 2 store with fenced completion and retry.");
  for (const key of [
    "claimLimit",
    "leaseMs",
    "pollIntervalMs",
    "maxErrorLength",
  ]) {
    const value = get(key);
    if (
      value !== undefined &&
      !whole(value, 1, key === "claimLimit" ? 1000 : 2147483647)
    )
      issues.push("Set a positive bounded integer " + key + ".");
  }
  return issues;
}

export function notificationId({
  incidentKey,
  episode,
  recipient,
  kind,
  revision,
}: import("./types").IncidentNotice) {
  return JSON.stringify([
    incidentKey,
    episode,
    recipient,
    kind,
    kind === "page" ? revision : null,
  ]);
}
