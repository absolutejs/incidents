/**
 * `@absolutejs/incidents/health` — the health checks of incident delivery,
 * for `@absolutejs/health`. Each check is described, so a status page can
 * import it. All of them are for the team.
 *
 *   const checker = createHealthChecker({
 *     checks: createIncidentsHealthChecks({ store }),
 *   });
 *
 * Nothing to wire: `createIncidentDeliveryWorker` records each send, store
 * call and run, and notes when it starts, runs and stops. A pager that stops
 * paging is the failure that matters most, so pages failing to send, and a
 * started worker that stops running, are major outages. Given a store with
 * `backlog`, a fourth check reads it for pages left undelivered, whichever
 * process should have sent them. Messages name provider ids and delivery
 * kinds only: never a tenant, incident, recipient or payload.
 */
import type {
  CheckResult,
  HealthCheckDefinition,
  HealthDescription,
  HealthStatus,
} from "@absolutejs/health";
import type { IncidentDeliveryStore } from "./types";
import {
  incidentsCounts,
  incidentsHealthEvents,
  workerHeartbeats,
  type IncidentsFailureKind,
  type IncidentsHealthEvent,
  type IncidentsHealthSeries,
} from "./healthLog";

export {
  clearIncidentsHealthLog,
  clearWorkerHeartbeats,
  type IncidentsHealthEvent,
} from "./healthLog";

export type IncidentsHealthCheckName =
  | "incidents_delivery"
  | "incidents_store"
  | "incidents_worker"
  | "incidents_backlog";

export type IncidentsHealthOptions = {
  /** Suggested status page heading, for checks you make public. */
  group?: string;
  /** The window failures are counted over. Default 15 min. */
  windowMs?: number;
  /** Failures in a row, with no success between, that fail a check. Default 3. */
  failAfter?: number;
  /** After the checks are created, how long a failing check passes (with
   *  `observed.wouldBe`). Default 2 min. */
  graceMs?: number;
  /** The delivery store, read for `incidents_backlog` when it has
   *  `backlog`. */
  store?: Pick<IncidentDeliveryStore<unknown>, "backlog">;
  /** Only this tenant's deliveries, for `incidents_backlog`. */
  tenant?: string;
  /** How late a notice may be before the backlog fails. Default 15 min. */
  overdueAfterMs?: number;
  /** Attempts after which a notice still undelivered warns. Default 3. */
  retryingAfter?: number;
  /** Leave out checks for parts the app doesn't use. */
  exclude?: readonly IncidentsHealthCheckName[];
  /** Per check: change its title, impact, audience, group or summary. */
  describe?: Partial<
    Record<IncidentsHealthCheckName, Partial<HealthDescription>>
  >;
  /** Clock, for tests. */
  now?: () => number;
};

const SOURCE = "@absolutejs/incidents";
const MINUTE = 60_000;
const DEFAULT_WINDOW_MS = 15 * MINUTE;
const DEFAULT_GRACE_MS = 2 * MINUTE;
const DEFAULT_FAIL_AFTER = 3;
const DEFAULT_OVERDUE_MS = 15 * MINUTE;
const DEFAULT_RETRYING_AFTER = 3;
/* Half of them failing is broken, even when others get through. */
const BROKEN_SHARE = 0.5;
const ATTEMPTS_TO_JUDGE = 5;

/* Refused credentials, missing tables or a store handing back impossible
 * claims stop every page until someone fixes them: one is enough. */
const LASTING: readonly IncidentsHealthEvent["kind"][] = [
  "credentials",
  "invalid",
  "schema",
];
const REASONS: Partial<Record<IncidentsFailureKind, string>> = {
  busy: ": it is rate limiting or out of connections",
  conflict:
    ": leases are taken over before they finish (is leaseMs long enough?)",
  credentials: ": it refuses the app's credentials",
  down: ": it can't be reached",
  full: ": it is out of space",
  invalid:
    ": it hands back something that can't be right (a store or loadIncident bug)",
  permission: ": it refuses the app's role",
  readonly: ": it only accepts reads",
  rejected: ": it refuses the request",
  schema:
    ": its tables are missing or out of date (has INCIDENT_DELIVERY_POSTGRES_SCHEMA run?)",
  timeout: ": it doesn't answer before the lease runs out",
};

const verdict = (
  status: HealthStatus,
  message: string,
  observed?: Record<string, unknown>,
): CheckResult => ({ message, status, ...(observed && { observed }) });

const failuresInRow = (events: readonly IncidentsHealthEvent[]) =>
  events.slice(events.findLastIndex((event) => event.ok) + 1);

const plural = (count: number, one: string, many: string) =>
  `${count} ${count === 1 ? one : many}`;
const times = (count: number) => plural(count, "time", "times");

const reason = (events: readonly IncidentsHealthEvent[]) => {
  const [first] = events;
  return first &&
    first.kind !== "success" &&
    events.every((event) => event.kind === first.kind)
    ? (REASONS[first.kind] ?? "")
    : "";
};

const minutes = (ms: number) => `${Math.max(1, Math.round(ms / MINUTE))} min`;

export const createIncidentsHealthChecks = (
  options: IncidentsHealthOptions = {},
) => {
  const now = options.now ?? Date.now;
  const createdAt = now();
  const windowMs = options.windowMs ?? DEFAULT_WINDOW_MS;
  const failAfter = options.failAfter ?? DEFAULT_FAIL_AFTER;
  const graceMs = options.graceMs ?? DEFAULT_GRACE_MS;
  const excluded = new Set(options.exclude ?? []);
  const inWindow = `in the last ${Math.round(windowMs / MINUTE)} min`;

  const graced = (result: CheckResult): CheckResult =>
    result.status !== "pass" && now() - createdAt < graceMs
      ? verdict("pass", `Starting: ${result.message}`, {
          ...result.observed,
          wouldBe: result.status,
        })
      : result;

  const checks: HealthCheckDefinition[] = [];
  const add = (
    name: IncidentsHealthCheckName,
    description: Omit<HealthDescription, "impact"> &
      Partial<Pick<HealthDescription, "impact">>,
    check: () => CheckResult | Promise<CheckResult>,
  ) => {
    if (excluded.has(name)) return;
    const audience =
      options.describe?.[name]?.audience ?? description.audience ?? "team";
    checks.push({
      check: async () => graced(await check()),
      describe: {
        impact: "degraded",
        ...(options.group && audience === "public" && { group: options.group }),
        ...description,
        ...options.describe?.[name],
        audience,
        source: SOURCE,
      },
      kind: "readiness",
      name,
    });
  };

  /* Each part is judged by itself, so one that always fails can't hide behind
   * the others. */
  const judge = (
    series: IncidentsHealthSeries,
    words: { failed: string; working: string },
    settings: { quiet?: IncidentsFailureKind; share?: number } = {},
  ) => {
    const since = now() - windowMs;
    const tolerated = settings.share ?? 0;
    const events = incidentsHealthEvents(series).filter(
      (event) => event.at >= since,
    );
    const byPart = Map.groupBy(events, (event) => event.key);
    const parts = [...byPart].map(([key, own]) => {
      const counts = incidentsCounts(series, key, since);
      return {
        counts,
        failures: own.filter((event) => !event.ok),
        key,
        row: failuresInRow(own),
        share: counts.failed / Math.max(1, counts.failed + counts.ok),
      };
    });
    const worst = parts.toSorted((a, b) => b.row.length - a.row.length);
    const observed = {
      failing: parts
        .filter((part) => part.failures.length > 0)
        .map((part) => part.key),
      failures: parts.reduce((sum, part) => sum + part.counts.failed, 0),
      failuresInRow: worst[0]?.row.length ?? 0,
      successes: parts.reduce((sum, part) => sum + part.counts.ok, 0),
      windowMs,
    };
    const stays = worst.find(({ row }) => {
      const last = row.at(-1);
      return last !== undefined && LASTING.includes(last.kind);
    });
    if (stays)
      return verdict(
        "fail",
        `${words.failed}${reason(stays.row.slice(-1))}`,
        observed,
      );
    const [longest] = worst;
    if (longest && longest.row.length >= failAfter)
      return verdict(
        "fail",
        `${words.failed} ${times(longest.row.length)} in a row${reason(longest.row)}`,
        observed,
      );
    const message = (part: (typeof parts)[number]) =>
      `${words.failed} ${times(part.counts.failed)} ${inWindow}${reason(part.failures)}`;
    const broken = parts.find(
      ({ counts, share }) =>
        counts.failed + counts.ok >= ATTEMPTS_TO_JUDGE && share >= BROKEN_SHARE,
    );
    if (broken) return verdict("fail", message(broken), observed);
    // A quiet kind only counts in a row or as a broken share: anyone can
    // send one forged request.
    const some = parts.find(
      ({ failures, share }) =>
        failures.some((event) => event.kind !== settings.quiet) &&
        share >= tolerated,
    );
    if (some) return verdict("warn", message(some), observed);
    return verdict("pass", words.working, observed);
  };

  /* A started worker runs every poll; one that hasn't run in three polls
   * (or a poll and a lease, when a run can take that long) has stopped. */
  const worker = (): CheckResult => {
    const at = now();
    const stalled = workerHeartbeats().filter((heartbeat) => {
      if (!heartbeat.running) return false;
      const allowed = Math.max(
        3 * heartbeat.pollIntervalMs,
        heartbeat.pollIntervalMs + heartbeat.leaseMs,
      );
      return at - (heartbeat.lastRunAt ?? heartbeat.startedAt) > allowed;
    });
    const result = judge("worker", {
      failed: "The delivery worker failed",
      working: "The delivery workers run",
    });
    if (stalled.length === 0) return result;
    const providers = [...new Set(stalled.map((h) => h.providerId))].toSorted();
    const quietest = Math.max(
      ...stalled.map((h) => at - (h.lastRunAt ?? h.startedAt)),
    );
    return verdict(
      "fail",
      `${plural(stalled.length, "started delivery worker has", "started delivery workers have")} not run in ${minutes(quietest)} (${providers.join(", ")}), so no pages go out until one does`,
      { ...result.observed, stalledWorkers: stalled.length },
    );
  };

  /* What the store holds undelivered, whichever process should send it. */
  const backlog = async (
    read: NonNullable<IncidentDeliveryStore<unknown>["backlog"]>,
  ): Promise<CheckResult> => {
    const overdueAfterMs = options.overdueAfterMs ?? DEFAULT_OVERDUE_MS;
    const retryingAfter = options.retryingAfter ?? DEFAULT_RETRYING_AFTER;
    const at = now();
    let found: Awaited<ReturnType<typeof read>>;
    try {
      found = await read({
        overdueBefore: at - overdueAfterMs,
        retryingAfter,
        ...(options.tenant !== undefined && { tenant: options.tenant }),
      });
    } catch {
      return verdict("warn", "The delivery store couldn't be read", {
        readable: false,
      });
    }
    const observed = {
      overdue: found.overdue,
      overdueFor: found.oldestDueAt === null ? null : at - found.oldestDueAt,
      retrying: found.retrying,
    };
    if (found.overdue > 0)
      return verdict(
        "fail",
        `${plural(found.overdue, "notice is", "notices are")} more than ${minutes(overdueAfterMs)} late${found.oldestDueAt === null ? "" : `, the oldest by ${minutes(at - found.oldestDueAt)}`} (is a delivery worker running?)${found.retrying > 0 ? `; ${plural(found.retrying, "is", "are")} still failing after ${retryingAfter} attempts` : ""}`,
        observed,
      );
    if (found.retrying > 0)
      return verdict(
        "warn",
        `${plural(found.retrying, "notice is", "notices are")} still undelivered after ${retryingAfter} attempts and ${found.retrying === 1 ? "keeps" : "keep"} retrying`,
        observed,
      );
    return verdict("pass", "Every notice goes out on time", observed);
  };

  add(
    "incidents_delivery",
    {
      impact: "major_outage",
      summary:
        "Pages and recovery notices can't be sent through the paging provider, so nobody is told about incidents. Refused credentials fail at once.",
      title: "Incident paging",
    },
    () =>
      judge("provider", {
        failed: "Sending a page failed",
        working: "Pages go out",
      }),
  );

  add(
    "incidents_store",
    {
      impact: "partial_outage",
      summary:
        "The delivery store fails, so pages can't be claimed, settled or retried. Missing tables fail at once.",
      title: "Incident delivery store",
    },
    () =>
      judge("store", {
        failed: "The delivery store failed",
        working: "The delivery store answers",
      }),
  );

  add(
    "incidents_worker",
    {
      impact: "major_outage",
      summary:
        "A started delivery worker stops running (a hung or stopped scheduler), or its runs fail: preparing, loading incidents, or claims a store hands back that can't be right.",
      title: "Incident delivery worker",
    },
    worker,
  );

  const read = options.store?.backlog?.bind(options.store);
  if (read)
    add(
      "incidents_backlog",
      {
        impact: "major_outage",
        summary:
          "Notices are left undelivered past their time (no worker is draining them), or keep failing and retrying. Read from the store, so it shows whichever process should have sent them.",
        title: "Incident delivery backlog",
      },
      () => backlog(read),
    );

  return checks;
};
