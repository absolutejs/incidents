import { test, expect } from "bun:test";
import { evaluateSlo } from "@absolutejs/slo";
import {
  applyIncidentEvent as apply,
  applySloIncident,
  createIncidentState,
} from "../src";
const scope = { tenant: "a", key: "availability" };
const empty = createIncidentState({ ...scope, escalateAfterMs: [10, 20] });
const problem = {
  ...scope,
  kind: "problem",
  at: 100,
  severity: "warning",
} as const;
const tick = { ...scope, episode: 1, kind: "tick", at: 135 } as const;
const ack = {
  ...scope,
  episode: 1,
  kind: "acknowledge",
  at: 101,
  actor: { id: "op", type: "user" },
} as const;
test("one escalation per tick, stable replay identities and scoped commands", () => {
  const opened = apply(empty, problem);
  expect(opened.pageId).toBe(apply(empty, problem).pageId);
  expect(apply(opened.state, problem).transition).toBe("ignored");
  expect(apply(opened.state, { ...tick, at: 109 }).transition).toBe("ignored");
  const first = apply(opened.state, tick);
  expect(first.state.active?.level).toBe(1);
  expect(apply(first.state, tick).transition).toBe("ignored");
  const last = apply(first.state, { ...tick, at: 136 });
  expect(last.state.active?.level).toBe(2);
  expect(last.pageId).not.toBe(first.pageId);
  expect(apply(last.state, { ...tick, at: 140 }).transition).toBe("ignored");
  expect(() => apply(empty, { ...problem, tenant: "b" })).toThrow();
  for (const delays of [[0], [10, 5], [5, 5], [Infinity]])
    expect(() =>
      createIncidentState({ ...scope, escalateAfterMs: delays }),
    ).toThrow();
});
test("acknowledgement, worsening, resolution, recurrence and old commands", () => {
  const opened = apply(empty, problem);
  const acknowledged = apply(opened.state, ack);
  expect(acknowledged.state.active?.acknowledgedBy?.id).toBe("op");
  expect(apply(acknowledged.state, tick).transition).toBe("ignored");
  const steady = apply(acknowledged.state, { ...problem, at: 103 });
  expect(steady.pageId).toBeUndefined();
  expect(steady.state.active?.status).toBe("acknowledged");
  const higher = apply(steady.state, {
    ...problem,
    at: 104,
    severity: "critical",
  });
  expect(higher.pageId).toBeDefined();
  expect(higher.state.active?.status).toBe("open");
  expect(apply(higher.state, ack).transition).toBe("ignored");
  expect(
    apply(higher.state, { ...scope, kind: "recovered", at: 102 }).transition,
  ).toBe("ignored");
  const resolved = apply(higher.state, { ...ack, kind: "resolve", at: 105 });
  expect(resolved.state.active).toBeNull();
  expect(apply(resolved.state, problem).transition).toBe("ignored");
  const next = apply(resolved.state, { ...problem, at: 106 });
  expect(next.state.episode).toBe(2);
  expect(next.pageId).not.toBe(opened.pageId);
  expect(
    apply(next.state, { ...ack, kind: "resolve", at: 110 }).transition,
  ).toBe("ignored");
});
test("SLO uses verified evidence and fences old reports after recovery", () => {
  function sample(end: number, good: number, complete = true) {
    return {
      tenant: scope.tenant,
      evaluation: evaluateSlo(
        { id: scope.key, objective: 0.99, windowMs: 50 },
        { good, total: 100, start: end - 50, end, complete },
      ),
      now: () => 200,
      maxAgeMs: 100,
      severity: "critical" as const,
      burn: false as const,
    };
  }
  const opened = applySloIncident(empty, sample(100, 99));
  expect(opened.transition).toBe("opened");
  for (const value of [
    sample(99, 100),
    sample(201, 100),
    sample(139, 100, false),
    { ...sample(150, 100), burn: [] },
  ])
    expect(applySloIncident(opened.state, value).state).toBe(opened.state);
  const recovered = applySloIncident(opened.state, sample(160, 100));
  expect(recovered.transition).toBe("resolved");
  expect(applySloIncident(recovered.state, sample(150, 90)).transition).toBe(
    "ignored",
  );
  expect(applySloIncident(recovered.state, sample(180, 90)).state.episode).toBe(
    2,
  );
  expect(() =>
    applySloIncident(empty, { ...sample(120, 100), tenant: "wrong" }),
  ).toThrow();
});
