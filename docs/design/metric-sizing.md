---
description: A reproducible measurement of disk, memory and latency for 30 days of raw metrics on one Linux host.
---

# Metric sizing run

This run measured how much disk, memory and time 30 days of raw metrics take on one host.
Use it to repeat the measurement, or to compare your own numbers.

Use a private temporary directory on local disk and a Linux host with
CPU PSI enabled. Run both stages from the repository root.

```bash
out=$(nix build .#vela-static --no-link --print-out-paths)
nix develop -c python3 -u rust/crates/vela-fs/examples/metric_sizing.py "$out/bin/vela"
```

The reference host used Linux x86-64, an Intel Core Ultra 7 270K Plus,
98,200,548 KiB RAM and NVMe storage. The harness sets two Tokio workers. Its legacy
glibc settings have no effect on mimalloc in the static build. It uses
the default one-hour window, 128 GiB for metrics and 160 GiB globally.

## Dense retention

Seed 731 generates 10,500 active series with six labels. Host and network
each have 2,000 series and cgroup has 500, all sampled every 15 seconds.
Unit, database and disk each have 2,000 sampled every 30 seconds. Ten
identities per pull target rotate each tick, emitting stale markers for
the previous identities.

The release helper streams series-ordered hourly backfills into the
production L0 seal encoder. It runs owner maintenance on independent UTC
days in parallel, checks contiguous sequence ranges, then publishes one
30-day inventory with 29 daily L2 blocks, 23 hourly L1 blocks, one live
L0 and a 500-point WAL tail. It serializes a second copy with maximum-width
generation and file numbers for the projection. The helper tracks
scratch writes, output writes, WAL and publication reservations at allocation. The peak
bounds sum each worker's high water plus final publication, crediting
released space at maintenance slice boundaries.

| 30-day measurement | Result | Gate |
| --- | ---: | ---: |
| Base observations | 1,296,000,000 | Exact |
| Additional stale markers | 6,047,950 | Exact |
| Retained sequences | 1,302,047,950 | No loss |
| Current frames including WAL | 54 | ≤ 64 |
| Projected manifest bytes | 20,650 | < 131,072 |
| Published manifest bytes | 18,624 | < 131,072 |
| Blocks with indexes, bytes | 250,151,983 | |
| WAL bytes | 4,574 | |
| Metadata bytes | 18,745 | |
| Live raw bytes | 250,175,302 | |
| Live bytes per retained sample | 0.19213985322122737 | ≤ 6 |
| Peak temporary bytes, upper bound | 647,541,817 | |
| Peak total bytes, upper bound | 939,212,052 | ≤ both caps |

These periodic synthetic series compress particularly well. The density
stage measures storage after sorted backfill. It bypasses HTTP and most
WAL traffic. Repeat with representative values, jitter and churn before
setting production retention.

## Live ingestion and indexed reads

The second stage uses separate `vela serve` and `vela pull` processes,
loopback exporters with numeric CPU PSI captures and OTLP cgroup pushes.
It preloads 300,000 points in 30 sparse daily cohorts at 20,356.82803801664
points/s. During 92 seconds it recorded 22 scrapes (6 host,
6 network, 3 unit, 3 database and 4 disk), seven pushes
and 31 newly promoted frames still current at the end. Scheduled ticks
and admissions reconciled with zero misses or drops.

The live stage admitted 47,895 samples at 520.441799309542 samples/s. The
sparse store ended with 347,895 samples in 63 frames and 5,912,218
bytes (5,857,158 blocks and indexes, 33,634 WAL, 21,426
metadata, including a 21,306-byte manifest). Sampled peak disk use was 20,243,481 bytes. Use the dense
stage above for 30-day storage sizing.

RSS was sampled once per second in the final minute. The serve p95
limit is 40,960 KiB. Peak RSS includes preload.

| Process | Steady p95 RSS (KiB) | Peak RSS (KiB) |
| --- | ---: | ---: |
| serve | 19,876 | 21,376 |
| pull | 24,032 | 24,316 |

Every two seconds during the final minute, both profiles ran
`avg(cgroup_usage)` with `--lookback 1s --max-memory-bytes 32MiB`.
Each result had complete coverage and matched the expected 500-point
mean. Latency includes process startup. Percentiles use nearest rank.
Charged bytes are the admission estimate. Read bytes include repeated
positional reads of indexes and payloads.

| Profile | Queries | p95 ms | Peak charged bytes | p95 bytes read | Peak bytes read |
| --- | ---: | ---: | ---: | ---: | ---: |
| constrained | 30 | 3116.476809 | 30,715,420 | 8,086,262 | 8,086,262 |
| performance | 30 | 757.535299 | 30,715,420 | 8,086,262 | 8,086,262 |
