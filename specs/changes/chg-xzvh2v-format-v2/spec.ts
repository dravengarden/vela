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
});
