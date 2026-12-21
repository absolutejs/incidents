import {
  afterAll,
  afterEach,
  beforeAll,
  beforeEach,
  describe,
  expect,
  test,
} from "bun:test";
import { Pool } from "pg";
import {
  applyIncidentEvent,
  createIncidentDeliveryWorker as worker,
  createIncidentState,
  createMemoryIncidentDeliveryStore as memory,
  createPostgresIncidentDeliveryStore,
  createPostgresTransactionRunner,
  incidentDelivery,
  INCIDENT_DELIVERY_POSTGRES_SCHEMA,
  type IncidentDeliveryStore,
  type IncidentProvider,
} from "../src";
import {
  clearIncidentsHealthLog,
  clearWorkerHeartbeats,
  createIncidentsHealthChecks,
  type IncidentsHealthCheckName,
  type IncidentsHealthOptions,
} from "../src/health";

type Payload = { msg: string };
const identity = { key: "site", tenant: "org" };
const opened = applyIncidentEvent(
  createIncidentState({ ...identity, escalateAfterMs: [100] }),
  { ...identity, at: 1, kind: "problem", severity: "warning" },
);
const page = (who = "alice") =>
  incidentDelivery(opened, "pager", who, { msg: "page" });
const failingWith = (error: Error): IncidentProvider<Payload> => ({
  deliver: async () => {
    throw error;
  },
  id: "pager",
  keyRetention: "indefinite",
});
const delivering: IncidentProvider<Payload> = {
  deliver: async () => {},
  id: "pager",
  keyRetention: "indefinite",
};

beforeEach(() => {
  clearIncidentsHealthLog();
  clearWorkerHeartbeats();
});
afterEach(() => clearWorkerHeartbeats());

const run = async (
  name: IncidentsHealthCheckName,
  options: IncidentsHealthOptions = {},
) => {
  const check = createIncidentsHealthChecks({ graceMs: 0, ...options }).find(
    (entry) => entry.name === name,
  );
  if (!check) throw new Error(`no check ${name}`);
  return check.check();
};

describe("incidents health", () => {
  test("quiet is never broken; the backlog check comes with a store that can say", async () => {
    expect(createIncidentsHealthChecks().map((check) => check.name)).toEqual([
      "incidents_delivery",
      "incidents_store",
      "incidents_worker",
    ]);
    const checks = createIncidentsHealthChecks({
      graceMs: 0,
      store: memory<Payload>(),
    });
    expect(checks.map((check) => check.name)).toContain("incidents_backlog");
    for (const check of checks) {
      expect((await check.check()).status).toBe("pass");
      expect(check.describe?.source).toBe("@absolutejs/incidents");
    }
    expect(
      checks.find((check) => check.name === "incidents_delivery")?.describe
        ?.impact,
    ).toBe("major_outage");
  });

  test("a provider that can't be reached fails paging after three in a row", async () => {
    const store = memory<Payload>();
    const w = worker({
      loadIncident: async () => opened.state,
      provider: failingWith(new Error("connect ECONNREFUSED")),
      store,
      tenant: "org",
    });
    for (const who of ["a", "b", "c"]) await store.enqueue(page(who));
    await w.runOnce();
    await w.dispose();
    const result = await run("incidents_delivery");
    expect(result.status).toBe("fail");
    expect(result.message).toBe(
      "Sending a page failed 3 times in a row: it can't be reached",
    );
    expect(result.observed?.failing).toEqual(["pager:page"]);
    // The store recorded each retry it was asked to schedule.
    expect((await run("incidents_store")).status).toBe("pass");
  });

  test("refused credentials fail paging at once", async () => {
    const store = memory<Payload>();
    const w = worker({
      loadIncident: async () => opened.state,
      provider: failingWith(
        Object.assign(new Error("Unauthorized"), { status: 401 }),
      ),
      store,
      tenant: "org",
    });
    await store.enqueue(page());
    await w.runOnce();
    await w.dispose();
    const result = await run("incidents_delivery");
    expect(result.status).toBe("fail");
    expect(result.message).toContain("it refuses the app's credentials");
  });

  test("a store that keeps failing fails the store check, not paging", async () => {
    const store: IncidentDeliveryStore<Payload> = {
      ...memory<Payload>(),
      claim: async () => {
        throw Object.assign(new Error("terminating connection"), {
          code: "57P01",
        });
      },
    };
    const w = worker({
      loadIncident: async () => opened.state,
      provider: delivering,
      store,
      tenant: "org",
    });
    for (let index = 0; index < 3; index += 1) await w.runOnce();
    await w.dispose();
    const result = await run("incidents_store");
    expect(result.status).toBe("fail");
    expect(result.observed?.failing).toEqual(["claim"]);
    expect((await run("incidents_delivery")).status).toBe("pass");
  });

  test("loadIncident handing back another incident fails the worker at once", async () => {
    const store = memory<Payload>();
    const w = worker({
      loadIncident: async () => ({ ...opened.state, tenant: "someone-else" }),
      provider: delivering,
      store,
      tenant: "org",
    });
    await store.enqueue(page());
    await w.runOnce();
    await w.dispose();
    const result = await run("incidents_worker");
    expect(result.status).toBe("fail");
    expect(result.message).toContain("a store or loadIncident bug");
    expect(JSON.stringify(result)).not.toContain("someone-else");
  });

  test("a started worker that stops running fails; a stopped one doesn't count", async () => {
    const w = worker({
      leaseMs: 1_000,
      loadIncident: async () => opened.state,
      pollIntervalMs: 1_000,
      provider: delivering,
      store: memory<Payload>(),
      tenant: "org",
    });
    w.start();
    await w.runOnce();
    const later = () => Date.now() + 10_000;
    const stalled = await run("incidents_worker", { now: later });
    expect(stalled.status).toBe("fail");
    expect(stalled.message).toMatch(
      /^1 started delivery worker has not run in \d+ min \(pager\), so no pages go out until one does$/u,
    );
    await w.dispose();
    expect((await run("incidents_worker", { now: later })).status).toBe("pass");
  });

  test("an unreadable store warns instead of passing", async () => {
    const result = await run("incidents_backlog", {
      store: {
        backlog: async () => {
          throw new Error("connection terminated");
        },
      },
    });
    expect(result.message).toBe("The delivery store couldn't be read");
  });
});

const port = process.env.INCIDENTS_TEST_PORT;
const schema = "incident_health_" + crypto.randomUUID().replaceAll("-", "");
const pool = port
  ? new Pool({
      database: "postgres",
      host: "127.0.0.1",
      options: "-c search_path=" + schema,
      password: process.env.INCIDENTS_TEST_PASSWORD,
      port: Number(port),
      user: "postgres",
    })
  : null;
if (pool) {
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

for (const pg of pool ? [false, true] : [false])
  describe(`the backlog (${pg ? "postgres" : "memory"})`, () => {
    let store: IncidentDeliveryStore<Payload>;
    beforeEach(async () => {
      if (pool && pg) await pool.query("TRUNCATE absolute_incident_deliveries");
      store =
        pool && pg
          ? createPostgresIncidentDeliveryStore(
              createPostgresTransactionRunner(pool),
            )
          : memory<Payload>();
    });

    test("late notices fail, failing ones warn, delivered ones clear", async () => {
      const hourAgo = Date.now() - 60 * 60 * 1000;
      await store.enqueue(page("late"), hourAgo);
      await store.enqueue(page("soon"), Date.now() + 60_000);
      const late = await run("incidents_backlog", { store });
      expect(late.status).toBe("fail");
      expect(late.message).toBe(
        "1 notice is more than 15 min late, the oldest by 60 min (is a delivery worker running?)",
      );
      expect(late.observed?.overdue).toBe(1);

      const w = worker({
        leaseMs: 1_000,
        loadIncident: async () => opened.state,
        provider: delivering,
        store,
        tenant: "org",
      });
      await w.runOnce();
      await w.dispose();
      expect((await run("incidents_backlog", { store })).status).toBe("pass");

      // Failing again and again, but retried on time: a warning.
      await store.enqueue(page("stubborn"));
      const failing = worker({
        backoff: () => 1,
        leaseMs: 1_000,
        loadIncident: async () => opened.state,
        provider: failingWith(new Error("timed out")),
        store,
        tenant: "org",
      });
      for (let attempt = 0; attempt < 3; attempt += 1) {
        await failing.runOnce();
        await Bun.sleep(5);
      }
      await failing.dispose();
      const retrying = await run("incidents_backlog", { store });
      expect(retrying.status).toBe("warn");
      expect(retrying.message).toBe(
        "1 notice is still undelivered after 3 attempts and keeps retrying",
      );
    });
  });
