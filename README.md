# @absolutejs/incidents

Turn ordered observations or verified SLO measurements into incident episodes. Queue notifications separately so an operator can acknowledge an incident before the next page goes out.

```sh
bun add @absolutejs/incidents elysia@^2.0.0-rc.0
```

Queue uses Elysia as a peer. The lifecycle itself is storage neutral.

## From observation to delivery

```ts
import {
  createIncidentState,
  applyIncidentEvent,
  incidentDelivery,
  createMemoryIncidentDeliveryStore,
  createIncidentDeliveryWorker,
} from "@absolutejs/incidents";

const scope = { tenant: "team", key: "checkout" };
const initial = createIncidentState({
  ...scope,
  escalateAfterMs: [300000, 900000],
});
const opened = applyIncidentEvent(initial, {
  ...scope,
  kind: "problem",
  severity: "warning",
  at: Date.now(),
});
const store = createMemoryIncidentDeliveryStore<string>();
await store.enqueue(
  incidentDelivery(opened, "test", "primary", "Checkout failing"),
);

// Single-process test double. Both maps disappear on restart.
const pages = new Map<string, string>();
const worker = createIncidentDeliveryWorker({
  tenant: scope.tenant,
  store,
  loadIncident: async () => opened.state,
  provider: {
    id: "test",
    keyRetention: "indefinite",
    async deliver(body, { idempotencyKey }) {
      if (!pages.has(idempotencyKey)) pages.set(idempotencyKey, body);
    },
  },
});
await worker.runOnce();
await worker.dispose();
```

Persist **every** changed state, including observations without a page. Compare and swap the previous revision under (tenant, key). Write the event audit and immutable JSON delivery intents to a transactional outbox in the same commit. On conflict reload and reapply. Relay intents through store.enqueue, which accepts identical replays and rejects content changes. Keep episode counters and completed delivery records across restarts. Never reuse a scope for a different incident series.

- Use integer epoch milliseconds. Observations (problem, recovered, hold) must advance the observation time. Acknowledgement and manual resolution also advance that watermark. A new problem after resolution starts a new episode.
- Send tick with tenant, key, current episode and at. The host schedules ticks. Positive increasing delays count from opening. Each distinct tick advances at most one due level. An empty list disables escalation.
- Authorize acknowledge and resolve in the host. Include the current episode, time and actor with type and id. Acknowledgement pauses escalation. An increase from the previous severity reopens and pages within the same episode, preserving the escalation level and opening time.
- For SLO 0.2 use applySloIncident(state, { tenant, evaluation, severity, maxAgeMs, burn: false }) for budget-only decisions or provide configured burn pairs. Match key to definition.id. Verified failures open incidents, passes resolve them and warnings hold. Invalid or stale evidence leaves state unchanged. Use a trusted clock for now.
- When pageId is present, route the page to the appropriate recipients for the level. On resolved, enqueue recovery candidates for destinations paged during the episode. The worker rechecks authoritative state before sending. Only the current open page revision remains eligible. Recovery requires a confirmed page for that tenant, provider, recipient, incident and episode, with no newer episode. A still-leased page can defer recovery until the next lease. Acknowledgement cannot recall a send already in flight.

## Health checks

`@absolutejs/incidents/health` gives `@absolutejs/health` described checks, all for the team. A pager that stops paging is the failure that matters most, so those checks report a major outage.

```ts
import { createHealthChecker } from "@absolutejs/health";
import { createIncidentsHealthChecks } from "@absolutejs/incidents/health";

const checker = createHealthChecker({
  checks: createIncidentsHealthChecks({ store }),
});
```

Nothing to wire: `createIncidentDeliveryWorker` records each send, store call and run, and notes when it starts, runs and stops. Messages name provider ids and delivery kinds only, never a tenant, incident, recipient or payload.

| Check                | Fails or warns when                                                                                                                                                                          |
| -------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `incidents_delivery` | Pages can't be sent through the provider. 3 in a row, or half of 5 or more, fails; refused credentials fail at once.                                                                         |
| `incidents_store`    | The delivery store fails. Missing tables fail at once.                                                                                                                                       |
| `incidents_worker`   | A started worker hasn't run in three polls (a hung or stopped scheduler), or its runs fail; `loadIncident` or a store handing back something impossible fails at once.                       |
| `incidents_backlog`  | With a `store` that has `backlog`: notices are more than `overdueAfterMs` (15 min) late, whichever process should send them, or warn while still failing after `retryingAfter` (3) attempts. |

`backlog` is optional on `IncidentDeliveryStore`; the memory and Postgres stores have it. Options: `windowMs` (15 min), `failAfter` (3), `graceMs` (2 min), `store`, `tenant`, `overdueAfterMs`, `retryingAfter`, `exclude`, `describe` and `group`. `@absolutejs/health` is an optional peer.

## Migration from 0.1

1. Drain every old worker. Reconcile outstanding leases and uncertain sends against provider records using their original keys. Never automatically re-key uncertain work. Seed current state, episode numbers, acknowledgements, confirmed destinations and pending intents from reviewed history. Keep old records for audit. Avoid overlapping writers during cutover.
2. Use a new table with INCIDENT_DELIVERY_POSTGRES_SCHEMA and createPostgresIncidentDeliveryStore(createPostgresTransactionRunner(pool)) using a pg Pool. Apply the schema once under your migration system. Use synchronized clocks. PostgreSQL fences writes with database time. Test in an isolated database with INCIDENTS_TEST_PORT and INCIDENTS_TEST_PASSWORD for postgres on localhost. The memory store is for tests.
3. Custom stores declare contract 2. Atomically claim by tenant and provider, rotate leaseToken and increment attempt on each claim. Fence complete, suppress and fail by scoped ID, attempt, token, pending state and unexpired deadline. Store a stable idempotencyKey per immutable intent. Retain deduplication records. For pageStatus return confirmed for a completed unsuppressed page in the exact destination and episode, pending for an active lease, otherwise none. Prefer confirmed over pending.
4. Replace the old callback with provider and loadIncident. Read the latest committed incident from the authoritative store. Use stable provider and recipient IDs. The provider must coalesce concurrent calls and retain keys indefinitely, including across crashes. Forward the supplied key unchanged, respect signal cancellation and resolve only after confirmed acceptance. A finite vendor deduplication window is insufficient. Do not enable delivery until the provider guarantee is verified.
5. Start polling with start(), or drive runOnce() yourself. On shutdown drain() then await dispose(). Rejected calls retry with backoff. Timeouts and lost completion writes leave unfinished leases reclaimable with the same key. Retries recheck eligibility. Monitor uncertain, deferred, suppressed, storeErrors and timeouts alongside failed and completed. Bound host I/O and sanitize errors before persistence.

Run `absolute doctor --incidents` or `absolute-doctor --incidents` for static configuration checks. Test concurrent claims, response loss, stale completion and recipient-specific recovery against your own backend before switching on delivery.

Licensed under BUSL-1.1. See LICENSE.
