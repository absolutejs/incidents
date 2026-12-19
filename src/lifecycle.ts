import {
  sloReleaseGate,
  type SloDecisionPolicy,
  type SloEvaluation,
} from "@absolutejs/slo";
import type {
  IncidentActor,
  IncidentSeverity,
  IncidentTransition,
} from "./types";
import { notificationId, ensure, schedule, text, whole } from "./rules";

type Identity = { tenant: string; key: string };
type Active = {
  pageRevision: number;
  status: "open" | "acknowledged";
  severity: IncidentSeverity;
  openedAt: number;
  level: number;
  acknowledgedBy?: IncidentActor;
};
export type IncidentState = Readonly<
  Identity & {
    revision: number;
    episode: number;
    lastObservationAt: number | null;
    lastActionAt: number | null;
    escalateAfterMs: readonly number[];
    active: Active | null;
  }
>;
type Observation =
  | { kind: "problem"; severity: IncidentSeverity }
  | { kind: "recovered" }
  | { kind: "hold" };
export type IncidentEvent = Identity & { at: number } & (
    | Observation
    | ({ episode: number } & (
        | { kind: "tick" }
        | { kind: "acknowledge" | "resolve"; actor: IncidentActor }
      ))
  );
export type IncidentResult = {
  state: IncidentState;
  transition: IncidentTransition | "ignored";
  /** Stable transition identity. Include destination in the delivery id. */
  pageId?: string;
};
export function createIncidentState(
  input: Identity & { escalateAfterMs: readonly number[] },
): IncidentState {
  ensure(
    text(input.tenant) && text(input.key),
    "Specify tenant and incident key",
  );
  ensure(
    Array.isArray(input.escalateAfterMs) && schedule(input.escalateAfterMs),
    "Use strictly increasing positive escalation delays",
  );
  return {
    tenant: input.tenant,
    key: input.key,
    escalateAfterMs: [...input.escalateAfterMs],
    revision: 0,
    episode: 0,
    lastObservationAt: null,
    lastActionAt: null,
    active: null,
  };
}
const rank = { info: 0, warning: 1, critical: 2 };
function ignored(state: IncidentState): IncidentResult {
  return { state, transition: "ignored" };
}
export function applyIncidentEvent(
  state: IncidentState,
  event: IncidentEvent,
): IncidentResult {
  ensure(
    event.tenant === state.tenant && event.key === state.key,
    "Wrong incident scope",
  );
  ensure(whole(event.at, 0), "Invalid incident time");
  const { at } = event;
  const { active } = state;
  const next = { ...state, revision: state.revision + 1 };
  function commit(
    transition: IncidentTransition,
    page = false,
  ): IncidentResult {
    const result: IncidentResult = { state: next, transition };
    if (page)
      result.pageId = JSON.stringify([
        state.tenant,
        state.key,
        next.episode,
        transition,
        next.revision,
      ]);
    return result;
  }
  if (
    event.kind === "tick" ||
    event.kind === "acknowledge" ||
    event.kind === "resolve"
  ) {
    if (
      !active ||
      event.episode !== state.episode ||
      at < active.openedAt ||
      at < (state.lastObservationAt ?? 0) ||
      at < (state.lastActionAt ?? 0)
    )
      return ignored(state);
    next.lastActionAt = at;
    if (event.kind === "tick") {
      const delay = state.escalateAfterMs[active.level];
      if (
        active.status !== "open" ||
        delay === undefined ||
        at - active.openedAt < delay ||
        at === state.lastActionAt
      )
        return ignored(state);
      next.active = {
        ...active,
        pageRevision: next.revision,
        level: active.level + 1,
      };
      return commit("escalated", true);
    }
    ensure(
      text(event.actor?.id) && text(event.actor?.type),
      "Provide an authenticated actor",
    );
    if (event.kind === "resolve") {
      next.active = null;
      next.lastObservationAt = at;
      return commit("resolved");
    }
    if (active.status === "acknowledged") return ignored(state);
    next.lastObservationAt = at;
    next.active = {
      ...active,
      status: "acknowledged",
      acknowledgedBy: { ...event.actor },
    };
    return commit("acknowledged");
  }
  if (state.lastObservationAt !== null && at <= state.lastObservationAt)
    return ignored(state);
  next.lastObservationAt = at;
  if (event.kind === "hold") return commit("observed");
  if (event.kind === "recovered") {
    next.active = null;
    return commit(active ? "resolved" : "observed");
  }
  ensure(
    event.kind === "problem" && Object.hasOwn(rank, event.severity),
    "Invalid incident severity",
  );
  if (!active) {
    next.episode++;
    next.lastActionAt = null;
    next.active = {
      status: "open",
      severity: event.severity,
      openedAt: at,
      pageRevision: next.revision,
      level: 0,
    };
    return commit("opened", true);
  }
  if (rank[event.severity] > rank[active.severity]) {
    next.active = {
      status: "open",
      severity: event.severity,
      openedAt: active.openedAt,
      level: active.level,
      pageRevision: next.revision,
    };
    return commit("worsened", true);
  }
  next.active = { ...active, severity: event.severity };
  return commit("observed");
}

export function applySloIncident(
  state: IncidentState,
  input: SloDecisionPolicy & {
    tenant: string;
    evaluation: SloEvaluation;
    severity: IncidentSeverity;
  },
): IncidentResult {
  ensure(state.tenant === input.tenant, "Wrong incident scope");
  if (!input.evaluation?.definition) return ignored(state);
  ensure(state.key === input.evaluation.definition.id, "Wrong incident scope");
  // The release gate distinguishes a verified breach from unreliable data.
  // Never advance the watermark for invalid evidence (especially future data).
  const gate = sloReleaseGate(input.evaluation, input);
  if (!gate.evidence.length) return ignored(state);
  const at = input.evaluation.measurement.end;
  const base = { tenant: state.tenant, key: state.key, at };
  if (gate.status === "pass")
    return applyIncidentEvent(state, { ...base, kind: "recovered" });
  if (gate.status === "fail")
    return applyIncidentEvent(state, {
      ...base,
      kind: "problem",
      severity: input.severity,
    });
  return applyIncidentEvent(state, { ...base, kind: "hold" });
}

/** Derive one immutable intent per recipient and transition. Persist alongside the new revision. */
export function incidentDelivery<P>(
  result: IncidentResult,
  providerId: string,
  recipient: string,
  payload: P,
): import("./types").IncidentDelivery<P> {
  const { state, pageId, transition } = result;
  ensure(
    pageId || transition === "resolved",
    "No notification for this transition",
  );
  ensure(text(providerId) && text(recipient), "Missing destination");
  const kind = pageId ? "page" : "recovery";
  return {
    tenant: state.tenant,
    providerId,
    recipient,
    episode: state.episode,
    incidentKey: state.key,
    revision: state.revision,
    kind,
    payload,
    id: notificationId({
      incidentKey: state.key,
      episode: state.episode,
      recipient,
      kind,
      revision: state.revision,
    }),
  };
}
