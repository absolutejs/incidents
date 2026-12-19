import {
  absent,
  scanCalls,
  unknown as unresolved,
  type ImportedCall,
} from "@absolutejs/doctor/source";
import type { DiagnosticsProvider, Finding } from "@absolutejs/doctor";
import { dirname, join } from "node:path";
import * as rules from "./rules";
const pkg = "@absolutejs/incidents";
const targets = new Set([
  "createIncidentDeliveryWorker",
  "createIncidentState",
  "createPostgresIncidentDeliveryStore",
  "createPostgresTransactionRunner",
]);
function sameInstallation(file: string) {
  try {
    return (
      Bun.resolveSync(pkg + "/manifest.json", dirname(file)) ===
      join(import.meta.dir, "manifest.json")
    );
  } catch {
    return false;
  }
}
function inspect(call: ImportedCall): Pick<Finding, "detail" | "status"> {
  let partial = false;
  const issues = new Set<string>();
  function add(message?: string) {
    if (message) issues.add(message);
  }
  function read(value: unknown) {
    if (value === unresolved) {
      partial = true;
      return rules.dynamic;
    }
    return value === absent ? undefined : value;
  }
  const field = (key: string) => read(call.literal(key));

  function required(key: string) {
    const fn = read(call.callback!(key));
    if (fn !== rules.dynamic && fn !== true)
      add("Supply a " + key + " function.");
  }
  switch (call.name) {
    case "createIncidentState": {
      for (const key of ["tenant", "key"])
        if (!rules.text(field(key))) add("Specify a nonempty " + key + ".");
      const items = call.members?.("escalateAfterMs", "list");
      if (items) {
        if (!rules.schedule(items.map((i) => read(i.literal("$self")))))
          add("Use strictly increasing positive escalation delays.");
      } else if (
        call.invalidList?.("escalateAfterMs") ||
        call.literal("escalateAfterMs") !== unresolved
      )
        add("Supply an array of escalation delays.");
      else partial = true;
      break;
    }
    case "createPostgresTransactionRunner":
      required("connect");
      break;
    case "createPostgresIncidentDeliveryStore":
      required("transaction");
      break;
    default: {
      for (const issue of rules.workerIssues(field)) add(issue);
      for (const name of [
        "loadIncident",
        "provider.deliver",
        "store.claim",
        "store.complete",
        "store.fail",
        "store.pageStatus",
        "store.suppress",
      ])
        required(name);
      if (call.literal("store") !== unresolved)
        add("Supply a fenced incident store.");
      if (call.literal("provider") !== unresolved)
        add("Supply an indefinitely idempotent provider.");
    }
  }
  if (issues.size) return { status: "fail", detail: [...issues].join(" ") };
  return partial
    ? {
        status: "skip",
        detail: "Dynamic Incidents inputs need runtime verification.",
      }
    : {
        status: "ok",
        detail:
          "Static Incidents configuration checked. Verify provider retention and store fencing at runtime.",
      };
}
const provider: DiagnosticsProvider = {
  contract: 1,
  check(ctx) {
    const findings: Finding[] = [];
    const scan = scanCalls(
      ctx.root,
      (code) => code.includes(pkg),
      (call, { id, file, label }) => {
        if (call.from !== pkg || call.method || !targets.has(call.name)) return;
        if (findings.length >= 96) return false;
        const result = sameInstallation(call.importFile ?? file)
          ? inspect(call)
          : {
              status: "skip" as const,
              detail:
                "Different Incidents installation. Check from its own project root.",
            };
        findings.push({
          id,
          label: label.slice(-76) + " " + call.name,
          ...result,
        });
      },
      ctx.signal,
      {
        followImports: true,
      },
    );
    if (
      scan.truncated ||
      scan.skipped ||
      scan.configIssues ||
      scan.presetWarning ||
      findings.length >= 96
    )
      findings.push({
        id: "partial",
        label: "Incidents discovery",
        status: "warn",
        detail:
          "Scan may be incomplete. Check source size, syntax and import aliases.",
      });
    if (!findings.length && ctx.scope !== "quick")
      findings.push({
        id: "wiring",
        label: "Incidents wiring",
        status: "skip",
        detail: "No supported Incidents calls found.",
      });
    return findings;
  },
};
export default provider;
