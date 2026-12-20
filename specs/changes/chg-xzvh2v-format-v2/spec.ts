import { defineSpecChange } from "vasco/dsl";

export default defineSpecChange({
  version: 1,
  id: "chg-xzvh2v",
  title: "One storage format: VLC1 version 2 without the readers of older ones",
  kind: "architecture",
  areas: ["storage", "codec", "query", "cli"],
  targets: [
    "specs/domains/storage.md",
    "specs/domains/metrics.md",
    "specs/domains/query.md",
    "specs/domains/compute.md",
    "specs/domains/traces.md",
    "specs/domains/sources.md",
  ],
  created: "2026-12-19T23:12:20.676Z",
  approved: {
    digest: "sha256:4fb130c01493926256004e664a802d3fbb6a827c2026838d7d33058bd6f1cde7",
    blob: "c918b7ef03b31dfe6d6bc21f0859a6b7bbe1ddf5",
    at: "2026-12-20T00:56:51.327Z",
    by: "draven",
  },
});
