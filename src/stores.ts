import { isDeepStrictEqual } from "node:util";
import type { TransactionRunner } from "@absolutejs/reliability";
import { notificationId, ensure, text, whole } from "./rules";
import type {
  IncidentDeliveryStore,
  IncidentDelivery,
  DeliveryClaimOptions,
  LeasedDelivery,
} from "./types";

function scope(d: { tenant: string; providerId: string }) {
  ensure(text(d.tenant) && text(d.providerId), "Invalid tenant or provider");
  return [d.tenant, d.providerId];
}
function identity(d: IncidentDelivery<unknown>) {
  ensure(text(d.id), "Missing delivery id");
  return [...scope(d), d.id];
}
function key(d: IncidentDelivery<unknown>) {
  return "incident-v1-" + Bun.SHA256.hash(JSON.stringify(identity(d)), "hex");
}
function prepare<P>(d: IncidentDelivery<P>, dueAt: number) {
  const [tenant, providerId, id] = identity(d);
  ensure(id === notificationId(d), "Invalid notification identity");
  ensure(whole(dueAt, 0), "Invalid due time");
  const payload = JSON.parse(JSON.stringify(d.payload)) as P;
  ensure(isDeepStrictEqual(d.payload, payload), "Use a JSON delivery payload");
  const { incidentKey, episode, recipient, kind, revision } = d;
  ensure(
    text(incidentKey) &&
      whole(episode) &&
      text(recipient) &&
      whole(revision) &&
      (kind === "page" || kind === "recovery"),
    "Invalid notification",
  );
  return {
    tenant: tenant!,
    providerId: providerId!,
    id: id!,
    payload,
    incidentKey,
    episode,
    recipient,
    kind,
    revision,
  };
}
function validateClaim(o: DeliveryClaimOptions) {
  scope(o);
  ensure(
    whole(o.now, 0) &&
      whole(o.leaseMs, 1, 2147483647) &&
      whole(o.now + o.leaseMs) &&
      whole(o.limit, 1, 1000),
    "Invalid delivery claim",
  );
}
function checkTimes(at: number, next?: number) {
  ensure(
    whole(at, 0) && (next === undefined || (whole(next) && next > at)),
    "Invalid delivery time",
  );
}
type Row<P> = {
  item: IncidentDelivery<P>;
  attempt: number;
  dueAt: number;
  token?: string;
  done: boolean;
  suppressed?: boolean;
};
export function createMemoryIncidentDeliveryStore<
  P,
>(): IncidentDeliveryStore<P> {
  const rows = new Map<string, Row<P>>();
  function settle(d: LeasedDelivery<P>, at: number, next?: number) {
    checkTimes(at, next);
    const row = rows.get(key(d));
    ensure(
      row &&
        row.token &&
        row.token === d.leaseToken &&
        row.attempt === d.attempt &&
        row.dueAt > at,
      "Stale delivery lease",
    );
    delete row.token;
    if (next === undefined) row.done = true;
    else row.dueAt = next;
  }
  return {
    contract: 2,
    async enqueue(d, dueAt = 0) {
      const item = prepare(d, dueAt),
        id = key(item),
        prior = rows.get(id);
      if (prior) {
        ensure(
          isDeepStrictEqual(prior.item, item),
          "Delivery payload conflict",
        );
        return "duplicate";
      }
      rows.set(id, { item, attempt: 0, dueAt, done: false });
      return "queued";
    },
    async claim(o) {
      validateClaim(o);
      const claims = [];
      for (const [id, row] of rows) {
        if (
          row.done ||
          row.item.tenant !== o.tenant ||
          row.item.providerId !== o.providerId ||
          row.dueAt > o.now
        )
          continue;
        row.attempt++;
        row.token = crypto.randomUUID();
        row.dueAt = o.now + o.leaseMs;
        claims.push({
          ...structuredClone(row.item),
          attempt: row.attempt,
          idempotencyKey: id,
          leaseToken: row.token,
          leaseUntil: row.dueAt,
        });
        if (claims.length === o.limit) break;
      }
      return claims;
    },
    async pageStatus(d, now) {
      let pending = false;
      for (const row of rows.values()) {
        const a = row.item;
        if (
          a.tenant === d.tenant &&
          a.providerId === d.providerId &&
          a.recipient === d.recipient &&
          a.episode === d.episode &&
          a.incidentKey === d.incidentKey &&
          a.kind === "page"
        ) {
          if (row.done && !row.suppressed) return "confirmed";
          if (row.token && row.dueAt > now) pending = true;
        }
      }
      return pending ? "pending" : "none";
    },
    async suppress(d, at) {
      settle(d, at);
      rows.get(key(d))!.suppressed = true;
    },
    async complete(d, at) {
      settle(d, at);
    },
    async fail(f) {
      ensure(f.nextAttemptAt !== undefined, "Missing retry time");
      settle(f.delivery, f.failedAt, f.nextAttemptAt);
    },
    async backlog({ overdueBefore, retryingAfter, tenant }) {
      let overdue = 0,
        retrying = 0,
        oldestDueAt: number | null = null;
      for (const row of rows.values()) {
        if (row.done || (tenant !== undefined && row.item.tenant !== tenant))
          continue;
        if (row.dueAt < overdueBefore) {
          overdue++;
          oldestDueAt = Math.min(oldestDueAt ?? row.dueAt, row.dueAt);
        }
        if (row.attempt >= retryingAfter) retrying++;
      }
      return { oldestDueAt, overdue, retrying };
    },
  };
}

export const INCIDENT_DELIVERY_POSTGRES_SCHEMA = `
CREATE TABLE IF NOT EXISTS absolute_incident_deliveries (
 tenant text NOT NULL,provider_id text NOT NULL,id text NOT NULL,payload jsonb NOT NULL,incident_key text NOT NULL,episode bigint NOT NULL,recipient text NOT NULL,kind text NOT NULL,revision bigint NOT NULL,suppressed boolean NOT NULL DEFAULT false,
 due_at bigint NOT NULL,attempt integer NOT NULL DEFAULT 0,lease_token text,
 completed_at bigint,last_error text,PRIMARY KEY(tenant,provider_id,id)
);
CREATE INDEX IF NOT EXISTS absolute_incident_due ON absolute_incident_deliveries(tenant,provider_id,due_at,id) WHERE completed_at IS NULL;
CREATE INDEX IF NOT EXISTS absolute_incident_pages ON absolute_incident_deliveries(tenant,provider_id,incident_key,episode,recipient) WHERE kind='page';
`;
const dbTime = "floor(extract(epoch from clock_timestamp())*1000)::bigint";
export function createPostgresIncidentDeliveryStore<P>(
  runner: TransactionRunner,
): IncidentDeliveryStore<P> {
  ensure(
    typeof runner?.transaction === "function",
    "Supply a checked-out transaction runner",
  );
  async function settle(
    d: LeasedDelivery<P>,
    at: number,
    next?: number,
    error?: string,
    suppressed = false,
  ) {
    checkTimes(at, next);
    const args = [
      ...identity(d),
      d.leaseToken,
      d.attempt,
      at,
      next ?? null,
      error ?? null,
      suppressed,
    ];
    await runner.transaction(async (c) => {
      const result = await c.query(
        `UPDATE absolute_incident_deliveries
 SET lease_token=NULL,completed_at=CASE WHEN $7::bigint IS NULL THEN $6::bigint ELSE NULL END,
 due_at=COALESCE($7,due_at),last_error=$8,suppressed=$9
 WHERE tenant=$1 AND provider_id=$2 AND id=$3 AND lease_token=$4 AND attempt=$5
 AND completed_at IS NULL AND due_at>GREATEST($6::bigint,${dbTime}) RETURNING id`,
        args,
      );
      ensure(result.rows.length === 1, "Stale delivery lease");
    });
  }
  return {
    contract: 2,
    async enqueue(d, dueAt = 0) {
      const item = prepare(d, dueAt);
      return runner.transaction(async (c) => {
        const args = [
          ...identity(item),
          JSON.stringify(item.payload),
          item.incidentKey,
          item.episode,
          item.recipient,
          item.kind,
          item.revision,
        ];
        const insert = await c.query(
          `INSERT INTO absolute_incident_deliveries(tenant,provider_id,id,payload,incident_key,episode,recipient,kind,revision,due_at)
 VALUES($1,$2,$3,$4::jsonb,$5,$6,$7,$8,$9,$10) ON CONFLICT DO NOTHING RETURNING id`,
          [...args, dueAt],
        );
        if (insert.rows.length) return "queued" as const;
        const same = await c.query(
          "SELECT id FROM absolute_incident_deliveries WHERE tenant=$1 AND provider_id=$2 AND id=$3 AND payload=$4::jsonb AND incident_key=$5 AND episode=$6 AND recipient=$7 AND kind=$8 AND revision=$9",
          args,
        );
        ensure(same.rows.length === 1, "Delivery payload conflict");
        return "duplicate" as const;
      });
    },
    async claim(o) {
      validateClaim(o);
      return runner.transaction(async (c) => {
        const { rows } = await c.query(
          `WITH pending AS (
 SELECT tenant,provider_id,id FROM absolute_incident_deliveries
 WHERE tenant=$1 AND provider_id=$2 AND completed_at IS NULL AND due_at<=${dbTime}
 ORDER BY due_at,id LIMIT $3 FOR UPDATE SKIP LOCKED)
 UPDATE absolute_incident_deliveries d SET lease_token=gen_random_uuid()::text,
 attempt=d.attempt+1,due_at=${dbTime}+$4::bigint FROM pending p
 WHERE (d.tenant,d.provider_id,d.id)=(p.tenant,p.provider_id,p.id)
 RETURNING d.incident_key,d.episode,d.recipient,d.kind,d.revision,d.tenant,d.provider_id,d.id,d.payload,d.attempt,d.lease_token,d.due_at`,
          [...scope(o), o.limit, o.leaseMs],
        );
        return rows.map((r) => {
          const item = {
            incidentKey: String(r.incident_key),
            episode: Number(r.episode),
            recipient: String(r.recipient),
            kind: r.kind as "page" | "recovery",
            revision: Number(r.revision),
            tenant: String(r.tenant),
            providerId: String(r.provider_id),
            id: String(r.id),
            payload: r.payload as P,
          };
          return {
            ...item,
            idempotencyKey: key(item),
            attempt: Number(r.attempt),
            leaseToken: String(r.lease_token),
            leaseUntil: Number(r.due_at),
          };
        });
      });
    },
    async pageStatus(d) {
      return runner.transaction(async (c) => {
        const { rows } = await c.query(
          `SELECT bool_or(completed_at IS NOT NULL AND NOT suppressed) AS confirmed,
 bool_or(lease_token IS NOT NULL AND due_at>${dbTime}) AS pending FROM absolute_incident_deliveries
 WHERE tenant=$1 AND provider_id=$2 AND incident_key=$3 AND episode=$4 AND recipient=$5 AND kind='page'`,
          [...scope(d), d.incidentKey, d.episode, d.recipient],
        );
        return rows[0]?.confirmed
          ? ("confirmed" as const)
          : rows[0]?.pending
            ? ("pending" as const)
            : ("none" as const);
      });
    },
    suppress: (d, at) => settle(d, at, undefined, undefined, true),
    complete: (d, at) => settle(d, at),
    async fail(f) {
      ensure(f.nextAttemptAt !== undefined, "Missing retry time");
      await settle(f.delivery, f.failedAt, f.nextAttemptAt, f.error);
    },
    async backlog({ overdueBefore, retryingAfter, tenant }) {
      return runner.transaction(async (c) => {
        // due_at is also a lease's end, so a lease that ran out long ago
        // counts as overdue too.
        const { rows } = await c.query(
          `SELECT count(*) FILTER (WHERE due_at<$1) AS overdue,
 min(due_at) FILTER (WHERE due_at<$1) AS oldest,
 count(*) FILTER (WHERE attempt>=$2) AS retrying
 FROM absolute_incident_deliveries
 WHERE completed_at IS NULL AND ($3::text IS NULL OR tenant=$3)`,
          [overdueBefore, retryingAfter, tenant ?? null],
        );
        const row = rows[0];
        return {
          oldestDueAt: row?.oldest == null ? null : Number(row.oldest),
          overdue: Number(row?.overdue ?? 0),
          retrying: Number(row?.retrying ?? 0),
        };
      });
    },
  };
}
