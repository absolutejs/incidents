// What incident delivery saw while the app ran, for the checks in
// `@absolutejs/incidents/health`: sends to paging providers, the delivery
// store, the worker's own runs, and which workers were started and when each
// last ran.
//
// The worker reports trouble only to an optional `onError`, and retries a
// failing page on backoff for ever, so without this log a pager that stopped
// paging could go unnoticed. The log is per process and lives on `globalThis`
// under a registered symbol, so every bundled entry point shares one log.
// Only provider ids, delivery kinds and outcome kinds are kept: never a
// tenant, incident, recipient or payload.

export type IncidentsHealthSeries = "provider" | "store" | "worker";

export type IncidentsFailureKind =
  | "busy"
  | "conflict"
  | "credentials"
  | "down"
  | "error"
  | "full"
  | "invalid"
  | "permission"
  | "readonly"
  | "rejected"
  | "schema"
  | "timeout";

export type IncidentsHealthEvent = {
  at: number;
  key: string;
  kind: IncidentsFailureKind | "success";
  ok: boolean;
};

export type IncidentsHealthCounts = { failed: number; ok: number };

type IncidentsHealthLog = {
  counts: Map<string, Map<number, IncidentsHealthCounts>>;
  lastSuccess: Map<string, number>;
  series: Map<IncidentsHealthSeries, IncidentsHealthEvent[]>;
};

const MINUTE = 60_000;
const RETENTION_MS = 60 * MINUTE;
const MAX_EVENTS = 500;
const MAX_KEYS = 1_000;
const SUCCESS_SPACING_MS = 1_000;
const STATE = Symbol.for("@absolutejs/incidents/health-log");

const isLog = (value: unknown): value is IncidentsHealthLog =>
  value instanceof Object &&
  Reflect.get(value, "series") instanceof Map &&
  Reflect.get(value, "lastSuccess") instanceof Map;

const sharedLog = () => {
  const existing: unknown = Reflect.get(globalThis, STATE);
  if (isLog(existing)) return existing;
  const fresh: IncidentsHealthLog = {
    counts: new Map(),
    lastSuccess: new Map(),
    series: new Map(),
  };
  Reflect.set(globalThis, STATE, fresh);
  return fresh;
};

const log = sharedLog();

const capped = <Key>(entries: {
  size: number;
  delete: (key: Key) => boolean;
  keys: () => Iterable<Key>;
}) => {
  for (const key of entries.keys()) {
    if (entries.size <= MAX_KEYS) return;
    entries.delete(key);
  }
};

const count = (
  name: string,
  added: Partial<IncidentsHealthCounts>,
  when: number,
) => {
  let minutes = log.counts.get(name);
  if (!minutes) {
    minutes = new Map();
    log.counts.set(name, minutes);
    capped(log.counts);
  }
  const minute = Math.floor(when / MINUTE) * MINUTE;
  let counts = minutes.get(minute);
  if (!counts) {
    counts = { failed: 0, ok: 0 };
    minutes.set(minute, counts);
    for (const at of minutes.keys())
      if (at < when - RETENTION_MS) minutes.delete(at);
  }
  counts.failed += added.failed ?? 0;
  counts.ok += added.ok ?? 0;
};

const append = (series: IncidentsHealthSeries, event: IncidentsHealthEvent) => {
  const events = log.series.get(series) ?? [];
  events.push(event);
  if (events.length >= MAX_EVENTS * 2) events.splice(0, MAX_EVENTS);
  log.series.set(series, events);
};

/** Success events are spaced a second apart, but the first one after a failure
 *  is always kept: "in a row" must mean nothing worked in between. */
export const recordIncidentsSuccess = (
  series: IncidentsHealthSeries,
  key: string,
  when = Date.now(),
) => {
  const name = `${series}:${key}`;
  count(name, { ok: 1 }, when);
  const last = log.lastSuccess.get(name);
  if (last !== undefined && when - last < SUCCESS_SPACING_MS) return;
  log.lastSuccess.set(name, when);
  capped(log.lastSuccess);
  append(series, { at: when, key, kind: "success", ok: true });
};

export const recordIncidentsProblem = (
  series: IncidentsHealthSeries,
  key: string,
  kind: IncidentsFailureKind,
  when = Date.now(),
) => {
  const name = `${series}:${key}`;
  count(name, { failed: 1 }, when);
  log.lastSuccess.delete(name);
  append(series, { at: when, key, kind, ok: false });
};

const read = (value: unknown, name: string): unknown =>
  value instanceof Object ? Reflect.get(value, name) : undefined;

const MAX_CAUSES = 5;
const causesOf = (error: unknown) => {
  const chain: unknown[] = [];
  for (
    let link = error;
    link instanceof Object &&
    chain.length < MAX_CAUSES &&
    !chain.includes(link);
    link = read(link, "cause")
  )
    chain.push(link);
  return chain;
};

const statusOf = (error: unknown) => {
  for (const name of ["status", "statusCode", "httpStatus"]) {
    const value = Number(read(error, name));
    if (Number.isInteger(value) && value >= 100 && value < 600) return value;
  }
  const nested = Number(read(read(error, "response"), "status"));
  return Number.isInteger(nested) ? nested : Number.NaN;
};

/* Postgres reports a five-character SQLSTATE: in `code` (node-postgres,
 * postgres.js) or `errno` (Bun's SQL). */
const sqlStateOf = (error: unknown) =>
  [read(error, "code"), read(error, "errno")].find(
    (value): value is string =>
      typeof value === "string" && /^[0-9A-Z]{5}$/u.test(value),
  );

const SQL_STATES: ReadonlyArray<[RegExp, IncidentsFailureKind]> = [
  [/^42P01$|^42703$|^42883$/u, "schema"],
  [/^42501$/u, "permission"],
  [/^25006$/u, "readonly"],
  [/^57014$/u, "timeout"],
  [/^53100$/u, "full"],
  [/^53/u, "busy"],
  [/^08|^57P0[123]$/u, "down"],
  [/^40001$|^40P01$/u, "conflict"],
];

/* The worker's own checks: a store or host handing back something that
 * can't be right, a lease taken over, a lease run out. */
const INVALID =
  /^(Invalid delivery claim|Duplicate delivery claim|Store exceeded claim limit|Mismatched incident|Invalid page status|Invalid delivery backoff|Invalid delivery clock)$/u;

const kindOf = (error: unknown): IncidentsFailureKind => {
  const state = sqlStateOf(error);
  const known = state && SQL_STATES.find(([pattern]) => pattern.test(state));
  if (known) return known[1];
  const message = read(error, "message");
  if (typeof message === "string") {
    if (INVALID.test(message)) return "invalid";
    if (message === "Stale delivery lease") return "conflict";
    if (
      /^(Delivery lease expired|Expired claim|Completion after expiry)$/u.test(
        message,
      )
    )
      return "timeout";
  }
  const text = [
    read(error, "name"),
    read(error, "code"),
    read(error, "message"),
  ]
    .filter((part) => typeof part === "string")
    .join(" ");
  const status = statusOf(error);
  if (
    /TimeoutError|ETIMEDOUT|timed? ?out/iu.test(text) ||
    status === 408 ||
    status === 504
  )
    return "timeout";
  if (
    (status >= 500 && status < 600) ||
    /ECONNREFUSED|ECONNRESET|ENOTFOUND|EAI_AGAIN|EPIPE|fetch failed|unable to connect|Connection terminated|connection closed/iu.test(
      text,
    )
  )
    return "down";
  if (
    status === 401 ||
    status === 403 ||
    /unauthori[sz]ed|forbidden|invalid api key/iu.test(text)
  )
    return "credentials";
  if (status === 429) return "busy";
  if (status >= 400 && status < 500) return "rejected";
  return "error";
};

/** The first cause that says more than "it failed". */
export const incidentsFailureKind = (error: unknown): IncidentsFailureKind =>
  causesOf(error)
    .map(kindOf)
    .find((kind) => kind !== "error") ?? "error";

export const recordIncidentsFailure = (
  series: IncidentsHealthSeries,
  key: string,
  error: unknown,
) => recordIncidentsProblem(series, key, incidentsFailureKind(error));

export const incidentsCounts = (
  series: IncidentsHealthSeries,
  key: string,
  since: number,
) => {
  const total: IncidentsHealthCounts = { failed: 0, ok: 0 };
  for (const [minute, counts] of log.counts.get(`${series}:${key}`) ?? []) {
    if (minute + MINUTE <= since) continue;
    total.failed += counts.failed;
    total.ok += counts.ok;
  }
  return total;
};

export const incidentsHealthEvents = (series: IncidentsHealthSeries) => {
  const oldest = Date.now() - RETENTION_MS;
  return (log.series.get(series) ?? []).filter((event) => event.at >= oldest);
};

/** Forget everything recorded, for tests. */
export const clearIncidentsHealthLog = () => {
  log.counts.clear();
  log.lastSuccess.clear();
  log.series.clear();
};

/** A started worker, for the check that notices one has stopped running. */
export type WorkerHeartbeat = {
  lastRunAt: number | null;
  leaseMs: number;
  pollIntervalMs: number;
  providerId: string;
  running: boolean;
  startedAt: number;
};

const HEARTBEATS = Symbol.for("@absolutejs/incidents/heartbeats");

const heartbeats = (): Map<object, WorkerHeartbeat> => {
  const existing: unknown = Reflect.get(globalThis, HEARTBEATS);
  if (existing instanceof Map) return existing;
  const fresh = new Map<object, WorkerHeartbeat>();
  Reflect.set(globalThis, HEARTBEATS, fresh);
  return fresh;
};

/** Note a worker started, ran or stopped. */
export const beat = (
  worker: object,
  update: Partial<WorkerHeartbeat> &
    Pick<WorkerHeartbeat, "leaseMs" | "pollIntervalMs" | "providerId">,
) => {
  const all = heartbeats();
  const prior = all.get(worker);
  all.set(worker, {
    lastRunAt: null,
    running: false,
    startedAt: Date.now(),
    ...prior,
    ...update,
  });
};

export const workerHeartbeats = () => [...heartbeats().values()];

export const clearWorkerHeartbeats = () => heartbeats().clear();
