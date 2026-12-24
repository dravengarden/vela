---
description: Bound what the server and each query may take from the host.
---

# Limit memory, CPU, disk and network

Vela is made to run next to your application. This guide bounds what it may take from the
host: the server all the time, and each query while it runs.

## The server

Every field of `[limits]` in `vela.toml` is optional. Without a field, the server
behaves as if the section did not exist.

```toml
[limits]
max_threads = 4
max_memory_bytes = "256 MiB"
max_connections = 64
max_ingest_bytes_per_sec = "8 MiB"
max_write_bytes_per_sec = "16 MiB"
background_bytes_per_sec = "8 MiB"
background_cpu_ratio = 0.5
```

| Field | Default | At the limit |
| --- | --- | --- |
| `max_threads` | all cores | Requests wait. At most this many requests are decoded at a time, at most this many remote queries run, and a quarter of it works in the background. |
| `max_memory_bytes` | none | `503` and `Retry-After` |
| `max_connections` | 128 | New OTLP connections are closed. |
| `max_ingest_bytes_per_sec` | none | `429` and `Retry-After`. Counts request bodies as sent, so compressed ones count compressed. |
| `max_write_bytes_per_sec` | none | Compression waits, for at most a minute per file. If that is not enough, `429` and `Retry-After`. |
| `background_bytes_per_sec` | 32 MiB | Compression and verification pause. Applies to each stream. |
| `background_cpu_ratio` | 1.0 | Compression, verification and metric compaction pause. `0.25` means one second of CPU time and then three seconds of rest. |

The server admits or refuses a whole request before it stores any of it, so the
sender can repeat a refused one without duplicates. OTLP exporters do that on
their own. One request may exceed a rate, and the next ones then wait until that
is paid back.

Writers, sync and the removal of old data have their own threads and 32 MiB of
the memory, and no limit delays them. So `max_memory_bytes` has to be at least
32 MiB plus the caches plus the largest allowed request, which is 80 MiB with
the default `server.max_request_bytes`. `vela config check` reports the value it
needs. A lower `max_request_bytes` lowers it.

`max_memory_bytes` counts requests, queues, caches and indexes. It is not a
ceiling for the process, because the allocator and the thread stacks come on
top. For hard ceilings, add systemd settings above the limits of Vela, so that
Vela refuses a request before the kernel stops the process:

```ini
[Service]
MemoryMax=512M
CPUQuota=400%
IOReadBandwidthMax=/var/lib/vela 100M
IOWriteBandwidthMax=/var/lib/vela 50M
```

`GET /stats` shows every limit, its current use and how often it was reached.
`vela capabilities --config vela.toml` shows the same from the running server,
or only the configured values when no server answers.

## Queries

Every command that reads stored logs, spans or metrics accepts these options:

| Option | Meaning |
| --- | --- |
| `--profile` | `interactive`, `constrained`, `standard` or `performance` |
| `--max-threads` | Threads that read and parse |
| `--max-cpu-ratio` | Share of the CPU time of those threads |
| `--max-read-bytes-per-sec` | Rate of reading files |
| `--max-memory-bytes` | Memory for results of compute plans |
| `--max-wall-ms` | Stop after this time |

The default is `interactive`: at most 4 threads and no rate limit, as somebody waits
for the answer. For something that runs unattended on a busy host, use `constrained`:
one thread, a quarter of its time, 32 MiB/s and 32 MiB. The rules of a server, and
commands with `--config`, use `[compute.limits]`, which is `constrained` if it says nothing.

A metric query that needs more than fits in its limits is answered in parts of its
range, one after the other. The answer is the same. `--explain` shows how many
`parts` there are. Only a single step that is over a limit is refused, or an answer that is.

After `--max-wall-ms`, the answer has what was found until then, the coverage
`partial`, the reason `compute_budget_exceeded` and exit code 3. The number of
threads never changes an answer.
