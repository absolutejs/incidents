import type { BackoffStrategy, WakeSchedulerMetrics } from "@absolutejs/queue";
export type IncidentActor = { id: string; type: string };
export type IncidentSeverity = "critical" | "info" | "warning";
export type IncidentStatus = "acknowledged" | "open" | "resolved";
export type IncidentTransition =
  | "acknowledged"
  | "escalated"
  | "observed"
  | "opened"
  | "resolved"
  | "worsened";

export type DeliveryScope = { tenant: string; providerId: string };
export type IncidentNotice = {
  incidentKey: string;
  episode: number;
  recipient: string;
  kind: "page" | "recovery";
  revision: number;
};
export type IncidentDelivery<P> = DeliveryScope &
  IncidentNotice & { id: string; payload: P };
export type LeasedDelivery<P> = Readonly<
  IncidentDelivery<P> & {
    attempt: number;
    idempotencyKey: string;
    leaseToken: string;
    leaseUntil: number;
  }
>;
export type DeliveryClaimOptions = DeliveryScope & {
  leaseMs: number;
  limit: number;
  now: number;
};
export type DeliveryFailure<P> = {
  delivery: LeasedDelivery<P>;
  error: string;
  failedAt: number;
  nextAttemptAt: number;
};
export type LeasedDeliveryStore<P> = {
  contract: 2;
  pageStatus: (
    d: LeasedDelivery<P>,
    now: number,
  ) => Promise<"confirmed" | "pending" | "none">;
  suppress: (d: LeasedDelivery<P>, at: number) => Promise<void>;
  claim: (options: DeliveryClaimOptions) => Promise<LeasedDelivery<P>[]>;
  complete: (delivery: LeasedDelivery<P>, completedAt: number) => Promise<void>;
  fail: (failure: DeliveryFailure<P>) => Promise<void>;
};
/** Undelivered notices, counted for the health check that finds pages left
 *  waiting or failing. Never names an incident or recipient. */
export type IncidentDeliveryBacklog = {
  /** Due before `overdueBefore` and still not delivered (a lease that ran out
   *  counts). */
  overdue: number;
  /** When the oldest overdue notice was due, or null. */
  oldestDueAt: number | null;
  /** Still undelivered after `retryingAfter` attempts or more. */
  retrying: number;
};

export type IncidentDeliveryStore<P> = LeasedDeliveryStore<P> & {
  enqueue: (
    delivery: IncidentDelivery<P>,
    dueAt?: number,
  ) => Promise<"queued" | "duplicate">;
  /** Optional: what is left undelivered, for `@absolutejs/incidents/health`. */
  backlog?: (options: {
    overdueBefore: number;
    retryingAfter: number;
    tenant?: string;
  }) => Promise<IncidentDeliveryBacklog>;
};
export type IncidentDeliveryWorkerMetrics = {
  active: number;
  claimed: number;
  completed: number;
  draining: boolean;
  failed: number;
  lastRunMs: number;
  preparations: number;
  runs: number;
  scheduler: WakeSchedulerMetrics;
  suppressed: number;
  deferred: number;
  uncertain: number;
  storeErrors: number;
  timeouts: number;
};
export type IncidentProvider<P> = {
  id: string;
  /** The provider must atomically coalesce concurrent and future sends under this key. */
  keyRetention: "indefinite";
  deliver: (
    payload: P,
    context: IncidentNotice &
      DeliveryScope & { idempotencyKey: string; signal: AbortSignal },
  ) => Promise<void>;
};
export type CreateIncidentDeliveryWorkerOptions<P> = {
  loadIncident: (
    tenant: string,
    key: string,
  ) => Promise<import("./lifecycle").IncidentState>;
  backoff?: BackoffStrategy;
  claimLimit?: number;
  provider: IncidentProvider<P>;
  leaseMs?: number;
  maxErrorLength?: number;
  now?: () => number;
  onComplete?: (delivery: LeasedDelivery<P>) => Promise<void> | void;
  onError?: (
    error: unknown,
    delivery?: LeasedDelivery<P>,
  ) => Promise<void> | void;
  onFailed?: (
    delivery: LeasedDelivery<P>,
    error: string,
    nextAttemptAt: number,
  ) => Promise<void> | void;
  pollIntervalMs?: number;
  prepare?: () => Promise<void>;
  store: LeasedDeliveryStore<P>;
  tenant: string;
};
export type IncidentDeliveryWorker = {
  dispose: () => Promise<void>;
  drain: () => void;
  metrics: () => IncidentDeliveryWorkerMetrics;
  runOnce: () => Promise<number>;
  start: () => void;
};
