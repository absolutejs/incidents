import {
  test,
  expect,
  describe,
  beforeEach,
  beforeAll,
  afterAll,
} from "bun:test";
import { Pool } from "pg";
import {
  createIncidentState,
  applyIncidentEvent,
  incidentDelivery,
  createIncidentDeliveryWorker as worker,
  createMemoryIncidentDeliveryStore as memory,
  createPostgresIncidentDeliveryStore,
  createPostgresTransactionRunner,
  INCIDENT_DELIVERY_POSTGRES_SCHEMA,
  type IncidentDeliveryStore,
  type IncidentProvider,
} from "../src";
type Payload = { msg: string };
const scope = { tenant: "org", providerId: "pager" };
const identity = { tenant: "org", key: "site" };
const opened = applyIncidentEvent(
  createIncidentState({ ...identity, escalateAfterMs: [100] }),
  { ...identity, at: 1, kind: "problem", severity: "warning" },
);
const item = incidentDelivery(opened, "pager", "alice", { msg: "page" });
const recovery = applyIncidentEvent(opened.state, {
  ...identity,
  kind: "recovered",
  at: 3,
});
const provider: IncidentProvider<Payload> = {
  id: "pager",
  keyRetention: "indefinite",
  deliver: async () => {},
};
const defaults = {
  tenant: "org",
  provider,
  loadIncident: async () => opened.state,
};
const port = process.env.INCIDENTS_TEST_PORT;
const schema = "incident_" + crypto.randomUUID().replaceAll("-", "");
const pool = new Pool({
  host: "127.0.0.1",
  port: Number(port),
  user: "postgres",
  database: "postgres",
  password: process.env.INCIDENTS_TEST_PASSWORD,
  options: "-c search_path=" + schema,
});
if (port) {
  beforeAll(async () => {
    await pool.query("CREATE SCHEMA " + schema);
    await pool.query(INCIDENT_DELIVERY_POSTGRES_SCHEMA);
  });
  afterAll(async () => {
    try {
      await pool.query("DROP SCHEMA " + schema + " CASCADE");
    } finally {
      await pool.end();
    }
  });
}
for (const pg of port ? [false, true] : [false])
  describe(pg ? "postgres" : "memory", () => {
    let store: IncidentDeliveryStore<Payload>;
    beforeEach(async () => {
      if (pg) await pool.query("TRUNCATE absolute_incident_deliveries");
      store = pg
        ? createPostgresIncidentDeliveryStore(
            createPostgresTransactionRunner(pool),
          )
        : memory();
    });
    test("rejects a different key for the same intent", async () => {
      await expect(store.enqueue({ ...item, id: "another" })).rejects.toThrow(
        "identity",
      );
    });
    test("suppresses obsolete pages and only recovers a confirmed destination", async () => {
      let state = opened.state;
      const calls: string[] = [];
      const w = worker({
        ...defaults,
        store,
        leaseMs: 200,
        loadIncident: async () => state,
        provider: {
          ...provider,
          deliver: async (p) => {
            calls.push(p.msg);
          },
        },
      });
      await store.enqueue(item);
      await w.runOnce();
      await store.enqueue(
        incidentDelivery(opened, "pager", "bob", { msg: "obsolete" }),
      );
      state = recovery.state;
      for (const who of ["alice", "bob"])
        await store.enqueue(
          incidentDelivery(recovery, "pager", who, { msg: "resolved " + who }),
        );
      await w.runOnce();
      if (w.metrics().deferred) {
        await Bun.sleep(225);
        await w.runOnce();
      }
      expect(calls).toEqual(["page", "resolved alice"]);
      expect(w.metrics().suppressed).toBe(2);
      await w.dispose();
    });
    test("acknowledgement suppresses queued page without confirming delivery", async () => {
      await store.enqueue(item);
      let state = applyIncidentEvent(opened.state, {
        ...identity,
        episode: 1,
        at: 2,
        kind: "acknowledge",
        actor: { id: "operator", type: "user" },
      }).state;
      const w = worker({ ...defaults, store, loadIncident: async () => state });
      await w.runOnce();
      state = recovery.state;
      await store.enqueue(
        incidentDelivery(recovery, "pager", "alice", { msg: "resolved" }),
      );
      await w.runOnce();
      expect(w.metrics()).toMatchObject({ completed: 0, suppressed: 2 });
    });
    test("one winner, immutable payload and isolated tenants and providers", async () => {
      const attempts = await Promise.all(
        Array.from({ length: 8 }, () => store.enqueue(item)),
      );
      expect(attempts.filter((x) => x === "queued")).toHaveLength(1);
      await expect(
        store.enqueue({ ...item, payload: { msg: "different" } }),
      ).rejects.toThrow("conflict");
      await store.enqueue({ ...item, tenant: "b" });
      await store.enqueue({ ...item, providerId: "other" });
      const claims = await Promise.all(
        Array.from({ length: 6 }, () =>
          store.claim({ ...scope, now: Date.now(), leaseMs: 3000, limit: 5 }),
        ),
      );
      expect(claims.flat()).toHaveLength(1);
      const first = claims.flat()[0]!;
      await store.complete(first, Date.now());
      expect(await store.enqueue(item)).toBe("duplicate");
      expect(await worker({ ...defaults, store }).runOnce()).toBe(0);
    });
    test("reclaims with same key and new token, rejects stale confirmation and failure", async () => {
      await store.enqueue(item);
      const claim = (leaseMs: number) =>
        store.claim({ ...scope, now: Date.now(), limit: 1, leaseMs });
      const first = (await claim(15))[0]!;
      await Bun.sleep(28);
      const second = (await claim(3000))[0]!;
      expect(second.attempt).toBe(2);
      expect(second.idempotencyKey).toBe(first.idempotencyKey);
      expect(second.leaseToken).not.toBe(first.leaseToken);
      await expect(store.complete(first, Date.now())).rejects.toThrow("Stale");
      await expect(
        store.fail({
          delivery: first,
          error: "late",
          failedAt: Date.now(),
          nextAttemptAt: Date.now() + 100,
        }),
      ).rejects.toThrow("Stale");
      await store.complete(second, Date.now());
    });
    for (const fault of ["before", "after", "provider"])
      test(
        "provider coalesces retries after " + fault + " uncertainty",
        async () => {
          await store.enqueue(item);
          let calls = 0;
          const effects = new Set<string>();
          const w = worker({
            ...defaults,
            leaseMs: 80,
            backoff: () => 1,
            provider: {
              ...provider,
              deliver: async (_, ctx) => {
                effects.add(ctx.idempotencyKey);
                calls++;
                if (calls === 1 && fault === "provider")
                  throw Error("lost response");
              },
            },
            store: {
              ...store,
              complete: async (d, at) => {
                if (calls === 1 && fault === "before")
                  throw Error("database unavailable");
                await store.complete(d, at);
                if (calls === 1 && fault === "after") throw Error("ack lost");
              },
            },
          });
          await w.runOnce();
          await Bun.sleep(100);
          await w.runOnce();
          expect(calls).toBe(fault === "after" ? 1 : 2);
          expect(effects.size).toBe(1);
          expect(w.metrics().uncertain).toBe(1);
          expect(await w.runOnce()).toBe(0);
          await w.dispose();
        },
      );
  });
test("prepare, backoff, hook isolation and graceful disposal of a manual run", async () => {
  const store = memory<Payload>();
  let time = 10,
    attempts = 0;
  const failed: number[] = [];
  let unlock!: () => void;
  const gate = new Promise<void>((r) => {
    unlock = r;
  });
  const w = worker({
    ...defaults,
    store,
    prepare: async () => {
      await store.enqueue(item);
    },
    now: () => time,
    backoff: () => 50,
    onFailed: (_, msg, next) => {
      failed.push(next);
      expect(msg).toBe("failure");
    },
    provider: {
      ...provider,
      deliver: async () => {
        if (++attempts === 1) throw Error("failure");
        await gate;
      },
    },
    onComplete: () => {
      throw Error("observer");
    },
    onError: () => {
      throw Error("observer");
    },
  });
  await w.runOnce();
  expect(failed).toEqual([60]);
  expect(await w.runOnce()).toBe(0);
  time = 60;
  const run = w.runOnce();
  await Bun.sleep(5);
  expect(await w.runOnce()).toBe(0);
  let stopped = false;
  const disposed = w.dispose().then(() => {
    stopped = true;
  });
  await Bun.sleep(5);
  expect(stopped).toBe(false);
  unlock();
  await run;
  await disposed;
  expect(w.metrics()).toMatchObject({
    active: 0,
    completed: 1,
    failed: 1,
    draining: true,
    preparations: 3,
  });
  expect(await w.runOnce()).toBe(0);
});
test("deadline aborts uncooperative work and does not accept late completion", async () => {
  const store = memory<Payload>();
  await store.enqueue(item);
  let aborted = false;
  const w = worker({
    ...defaults,
    store,
    leaseMs: 25,
    provider: {
      ...provider,
      deliver: async (_, ctx) =>
        new Promise<void>(() =>
          ctx.signal.addEventListener("abort", () => {
            aborted = true;
          }),
        ),
    },
  });
  await w.runOnce();
  expect(aborted).toBe(true);
  expect(w.metrics()).toMatchObject({ timeouts: 1, completed: 0 });
});
test("refuses old contracts, invalid timing and finite retention", () => {
  const opts = { ...defaults, store: memory<Payload>() };
  for (const patch of [
    { leaseMs: 0 },
    { claimLimit: 1.2 },
    { tenant: "" },
    { store: {} },
    { provider: { ...provider, keyRetention: "24h" } },
  ])
    expect(() => worker({ ...opts, ...patch } as typeof opts)).toThrow();
});
