import { defineManifest } from "@absolutejs/manifest";
import { Type } from "typebox";

export const manifest = defineManifest<Record<string, never>>()({
  contract: 2,
  identity: {
    accent: "#ef4444",
    category: "operations",
    description:
      "Decide incident transitions from verified SLO windows or ordered events. Deliver scoped notifications with fenced leases, stable keys and indefinitely idempotent providers.",
    docsUrl: "https://github.com/absolutejs/incidents",
    name: "@absolutejs/incidents",
    tagline: "Make operational incidents durable, recoverable, and visible.",
  },
  settings: Type.Object({}),
  wiring: [],
});
