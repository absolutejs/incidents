import { createWakeScheduler, exponentialBackoff } from "@absolutejs/queue";
import type {
  CreateIncidentDeliveryWorkerOptions,
  IncidentDeliveryWorker,
  LeasedDelivery,
} from "./types";
import { ensure, text, whole, workerIssues } from "./rules";

export function createIncidentDeliveryWorker<P>(
  options: CreateIncidentDeliveryWorkerOptions<P>,
): IncidentDeliveryWorker {
  const {
    store,
    tenant,
    provider,
    loadIncident,
    prepare,
    claimLimit = 20,
    leaseMs = 300000,
    pollIntervalMs = 60000,
    maxErrorLength = 500,
    backoff = exponentialBackoff({ baseMs: 60000, maxMs: 3600000 }),
    now = Date.now,
    onError,
    onComplete,
    onFailed,
  } = options;
  const issues = workerIssues((path) =>
    path
      .split(".")
      .reduce<unknown>((v, k) => (v as Record<string, unknown>)?.[k], options),
  );
  ensure(!issues.length, issues.join(" "));
  for (const fn of [
    provider.deliver,
    loadIncident,
    store.suppress,
    store.pageStatus,
    store.claim,
    store.complete,
    store.fail,
    now,
    backoff,
  ])
    ensure(typeof fn === "function", "Missing delivery function");
  const providerId = provider.id,
    send = provider.deliver.bind(provider);
  const stats = {
    suppressed: 0,
    deferred: 0,
    active: 0,
    claimed: 0,
    completed: 0,
    failed: 0,
    draining: false,
    lastRunMs: 0,
    preparations: 0,
    runs: 0,
    uncertain: 0,
    storeErrors: 0,
    timeouts: 0,
  };
  const clock = () => {
    const at = now();
    ensure(whole(at, 0), "Invalid delivery clock");
    return at;
  };
  const report = async (error: unknown, d?: LeasedDelivery<P>) => {
    try {
      await onError?.(error, d);
    } catch {
      /* Diagnostics cannot change delivery state. */
    }
  };
  let current: Promise<number> | undefined;
  async function processDelivery(d: LeasedDelivery<P>) {
    stats.active++;
    try {
      const remaining = d.leaseUntil - clock();
      ensure(remaining > 0, "Expired claim");
      const controller = new AbortController();
      let timer: ReturnType<typeof setTimeout> | undefined;
      try {
        const deadline = new Promise<never>((_, reject) => {
          timer = setTimeout(
            () => {
              stats.timeouts++;
              reject(Error("Delivery lease expired"));
              controller.abort();
            },
            Math.min(remaining, leaseMs),
          );
        });
        const checkAndSend = async () => {
          const status =
            d.kind === "recovery"
              ? await store.pageStatus(d, clock())
              : undefined;
          ensure(
            d.kind === "page" ||
              status === "pending" ||
              status === "confirmed" ||
              status === "none",
            "Invalid page status",
          );
          const state = await loadIncident(d.tenant, d.incidentKey);
          ensure(
            state.tenant === tenant &&
              state.key === d.incidentKey &&
              whole(state.revision, 0) &&
              whole(state.episode, 0) &&
              (state.active === null ||
                (whole(state.active?.pageRevision) &&
                  state.active.pageRevision <= state.revision &&
                  (state.active.status === "open" ||
                    state.active.status === "acknowledged"))),
            "Mismatched incident",
          );
          ensure(
            !controller.signal.aborted && clock() < d.leaseUntil,
            "Expired claim",
          );
          if (
            state.revision < d.revision ||
            state.episode < d.episode ||
            status === "pending"
          )
            return "defer";
          const live =
            state.episode === d.episode &&
            (d.kind === "page"
              ? state.active?.status === "open" &&
                state.active.pageRevision === d.revision
              : state.active === null && status === "confirmed");
          if (!live) return "suppress";
          await send(structuredClone(d.payload), {
            tenant,
            providerId,
            recipient: d.recipient,
            incidentKey: d.incidentKey,
            episode: d.episode,
            kind: d.kind,
            revision: d.revision,
            idempotencyKey: d.idempotencyKey,
            signal: controller.signal,
          });
          return "sent";
        };
        const outcome = await Promise.race([checkAndSend(), deadline]);
        if (outcome === "defer") {
          stats.deferred++;
          return;
        }
        if (outcome === "suppress") {
          clearTimeout(timer);
          try {
            await store.suppress(d, clock());
            stats.suppressed++;
          } catch (writeError) {
            stats.storeErrors++;
            await report(writeError, d);
          }
          return;
        }
      } catch (error) {
        clearTimeout(timer);
        stats.uncertain++;
        const message = (
          error instanceof Error ? error.message : "Delivery failed"
        ).slice(0, maxErrorLength);
        const failedAt = clock();
        if (failedAt < d.leaseUntil) {
          try {
            const delay = backoff(d.attempt),
              nextAttemptAt = failedAt + delay;
            ensure(
              whole(delay) && whole(nextAttemptAt),
              "Invalid delivery backoff",
            );
            await store.fail({
              delivery: d,
              error: message,
              failedAt,
              nextAttemptAt,
            });
            stats.failed++;
            try {
              await onFailed?.(d, message, nextAttemptAt);
            } catch (hook) {
              await report(hook, d);
            }
          } catch (writeError) {
            stats.storeErrors++;
            await report(writeError, d);
          }
        }
        await report(error, d);
        return;
      } finally {
        if (timer !== undefined) clearTimeout(timer);
      }
      // A lost completion acknowledgement may mean the write already committed.
      // Leave the durable lease alone. Only a still-pending row will be reclaimed.
      try {
        const completedAt = clock();
        ensure(completedAt < d.leaseUntil, "Completion after expiry");
        await store.complete(d, completedAt);
        stats.completed++;
      } catch (error) {
        stats.uncertain++;
        stats.storeErrors++;
        await report(error, d);
        return;
      }
      try {
        await onComplete?.(d);
      } catch (error) {
        await report(error, d);
      }
    } catch (error) {
      await report(error, d);
    } finally {
      stats.active--;
    }
  }
  async function run() {
    if (stats.draining) return 0;
    const start = performance.now();
    try {
      stats.runs++;
      if (prepare) {
        await prepare();
        stats.preparations++;
      }
      if (stats.draining) return 0;
      const batch = await store.claim({
        tenant,
        providerId,
        leaseMs,
        limit: claimLimit,
        now: clock(),
      });
      ensure(batch.length <= claimLimit, "Store exceeded claim limit");
      const ids = new Set<string>(),
        keys = new Set<string>();
      const claims = Array.from(batch, (entry) => {
        const d = Object.freeze({ ...entry });
        ensure(
          d.tenant === tenant &&
            d.providerId === providerId &&
            text(d.id) &&
            text(d.idempotencyKey) &&
            text(d.leaseToken) &&
            whole(d.attempt) &&
            whole(d.leaseUntil) &&
            whole(d.episode) &&
            whole(d.revision) &&
            text(d.recipient) &&
            text(d.incidentKey) &&
            (d.kind === "page" || d.kind === "recovery"),
          "Invalid delivery claim",
        );
        ensure(
          !ids.has(d.id) && !keys.has(d.idempotencyKey),
          "Duplicate delivery claim",
        );
        ids.add(d.id);
        keys.add(d.idempotencyKey);
        return d;
      });
      stats.claimed += claims.length;
      if (stats.draining) return 0;
      await Promise.all(claims.map(processDelivery));
      return claims.length;
    } catch (error) {
      await report(error);
      return 0;
    } finally {
      stats.lastRunMs = Math.round(performance.now() - start);
    }
  }
  function runOnce() {
    if (current || stats.draining) return Promise.resolve(0);
    current = Promise.resolve()
      .then(run)
      .finally(() => {
        current = undefined;
      });
    return current;
  }
  const scheduler = createWakeScheduler({
    catchUp: "once",
    entries: [{ every: pollIntervalMs, id: "incident-deliveries", tenant }],
    onError: (error) => {
      void report(error);
    },
    tickMs: pollIntervalMs,
    wake: async () => {
      await runOnce();
    },
  });
  function drain() {
    stats.draining = true;
    scheduler.drain();
  }
  return {
    drain,
    dispose: async () => {
      drain();
      await scheduler.stop();
      await current;
    },
    metrics: () => ({ ...stats, scheduler: scheduler.metrics() }),
    runOnce,
    start: () => {
      if (!stats.draining) scheduler.start();
    },
  };
}
