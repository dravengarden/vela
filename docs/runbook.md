---
description: Provides operational procedures for streams, retention, metric intervals, and diagnostic failures.
---

# Runbook

Operating procedures for Vela streams, metric intervals, and queries. Paths
below are examples (`/var/lib/myapp/logs`); use your own. The normative
guarantees are in [Living Specs](../specs/README.md) and the file
layout in [storage.md](storage.md).

## Fleet Hub

Vela no longer has the `[hub]` and `[relay]` sections, `vela ship`, raw L0
export and the edge Worker. A Cloudflare-native event Hub replaces them in a
later release. It receives alert transitions and host liveness over one
outbound connection per host and offers an authenticated query gateway that
reads through each host. Raw logs, traces and metrics stay on the hosts. See
the [design](../specs/changes/chg-n0s034-hub-cloudflare-native/spec.md).
Until then, use signed webhooks for alerts and `vela exec` (over SSH or local
Unix sockets) for remote reads.

## Resident local query socket (`[server].query_socket`)

To avoid per-query OS process startup latency on local diagnostics without
exposing any HTTP query port, `vela serve` can bind an optional read-only Unix
domain socket speaking the versioned line-framed `HELLO_REQUEST`
(`{"hello":1}`) + `QueryV1` → `ResultV1` protocol over persistent multi-request
connections:

```toml
[server]
http_listen = "127.0.0.1:4318"
query_socket = "/run/vela/query.sock"
# Optional local group granted 0660 connect access (default: private 0600, same-UID only)
# query_socket_group = "vela-readers"
# Optional read-only ExecPolicy TOML validated at preflight (default: local single-owner policy)
# query_policy = "/etc/vela/exec-policy.toml"
# Bounded concurrent in-process query executions isolated from OTLP ingest (default: 4, range: 1..=64)
query_max_concurrent = 4
```

- **Ingest listener still required:** `query_socket` serves read-only queries
  only; it does not disable default `http_listen` and does not satisfy the
  requirement for at least one OTLP ingest listener (`http_listen` or
  `unix_socket`). `query_socket` must be distinct from `unix_socket`.
- **Peer credentials & fail-closed staging:** Before reading any request bytes,
  `vela serve` verifies peer credentials (`SO_PEERCRED` on Linux, `getpeereid`
  on macOS). Same-UID peers are always authorized; when `query_socket_group` is
  configured, peers with matching primary or supplementary GID are authorized,
  and unauthorized or unverifiable peers are disconnected immediately. Parent
  directory pinning, private staging, and ACL validation match `unix_socket`
  and fail closed without TCP fallback.
- **Zero-SPOF offline diagnostics remain unchanged:** Stopping `vela serve` or
  omitting `query_socket` never blocks offline `vela query`, `vela trace`,
  `vela plan`, or `vela metrics` commands.

## Journal acquisition on Linux

Upgrade `vela serve` first. Earlier collectors cannot prove sync. Reserve a stream slot for
`journald`, enable logs, and configure the collector, for example with
these settings in the corresponding tables of `vela.toml`.

```toml
[server]
unix_socket = "/run/vela-ingress/otlp.sock"
unix_socket_group = "vela-ingress"

[storage]
data_dir = "/var/lib/vela"
# Optional, separate from ingress
# reader_group = "vela-readers"
```

With just the socket configured, the default TCP listener is disabled.
Specify `http_listen = "127.0.0.1:4318"` under `[server]` as well if
applications need it. Use a dedicated socket parent. Grant the collector
the ability to assign the ingress group. Restrict parent traversal (0750)
and socket connect (0660) to intended identities. Only the collector
should write the parent. Run `vela config check --file /etc/vela/vela.toml`
before starting serve.

Private storage uses 0700 directories and 0600 files. Reader group members
can read **unredacted** evidence. Before enabling the optional group, stop
writers, provision existing evidence offline with that group and 0750
directories and 0640 files, and audit ownership, symlinks, named ACLs,
inheritance and masks. Keep writer state, credentials and locks private.
Avoid recursive permission changes that widen ACL grants. On rollback,
stop both units, revoke existing group and ACL grants explicitly, restore
private modes and remove new settings before downgrading.

Run pull as its own UID with journal read access, ingress membership and
a private writable state directory. Keep storage, reader membership and
collector secrets out of that account. Use a separate file such as
`/etc/vela/pull.toml` with one source per state directory. Set both
unit names to their actual systemd names to prevent feedback.

```toml
source = "local"
socket = "/run/vela-ingress/otlp.sock"
state_dir = "/var/lib/vela-pull"
pull_unit = "vela-pull.service"
serve_unit = "vela.service"
# Optional absolute executable path, otherwise journalctl on PATH
# journalctl = "/usr/bin/journalctl"
child_timeout_ms = 5000
# How long to wait at the end of the journal before the next read
# journal_interval_ms = 5000
```

```bash
vela pull check --config /etc/vela/pull.toml
vela pull --config /etc/vela/pull.toml
```

Check validates configuration only. The second command runs continuously,
starting at the oldest available entry on first use. It excludes both
units using trusted `_SYSTEMD_UNIT`, preserves event time and cursor, and
maps the unit to `systemd.unit`. Query stored data with
`vela query --data-dir /var/lib/vela --service journald --json`.
The read-only journald query source has no checkpoint.

Each invocation of journalctl reads a prefix of up to 512 new entries
(128 KiB per line, 8 KiB stderr). One OTLP group up to 1 MiB is in
flight at a time. The next invocation follows at once while there is more to
read, and after `journal_interval_ms` otherwise, since each one opens all files
of the journal. An entry above 128 KiB, such as a long core dump
backtrace, is stored with its time and unit, a placeholder body and
`journal.message_omitted = "oversized"`. While the host journal retains it,
read the original with
`journalctl --all --unit=<systemd.unit> --since=@<seconds>`. Pull honors Retry-After within a 15-second delivery
deadline. It advances only after full acceptance and a covering
`GET /stats` watermark on the same socket, or for excluded entries.

After a failure, pull rereads from the saved checkpoint, so it skips nothing.
The pause between attempts grows from 1 second to 5 minutes.

| Last failure | Meaning | Response |
| --- | --- | --- |
| `undelivered` | collector unavailable or journal read failed | retries until it succeeds |
| `uncertain` | stored or not is unknown, including HTTP 500 | retries 10 times, then stops |
| `refused` | collector rejected all or part of the group | stops at once |
| `gap` | saved entry is gone | stops until `rebase` |

Uncertain retries and restarts can duplicate records. Duplicates have the
same `journal.cursor`. A stopped journal worker does not stop Prometheus or
probe targets, so the unit can stay active. Check the journal itself:

```bash
vela pull status --config /etc/vela/pull.toml --max-behind 15m --json
```

`behind_ms` is the time since pull last reached the end of the journal with
everything before it stored. It also grows when pull is not running. The
command exits 1 when the worker is too far behind, stopped or in a gap, or
when its status is unreadable. Run it under the pull account from a timer and
alert on the failed unit:

```ini
# vela-pull-status.service, started by a 5-minute timer
[Service]
Type=oneshot
User=vela-pull
ExecStart=/usr/bin/vela pull status --config /etc/vela/pull.toml
```

When the worker has stopped, read its last error, fix the cause and restart
the pull unit. With only a journal source, a stopped worker exits with an
error. Limit automatic unit restarts there, since each one starts a new set
of retries.

If the saved entry or boot cannot be verified, pull records
`vela.pull.gap` and stops. Restore socket access if evidence is pending.
After investigating the missing interval, explicitly acknowledge the gap
and then restart acquisition.

```bash
vela pull rebase --config /etc/vela/pull.toml --source local
vela pull --config /etc/vela/pull.toml
```

Rebase requires synced gap evidence. It resets the starting point to the
oldest available entry and can replay retained records. The collector
keeps a `pull.gap` marker even after retention. Unknown time bounds make
all scans of this stream partial, including after rebase. An empty journal
read proves no completeness.

## Limit memory, CPU, disk and network

### The server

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

### Queries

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

## Inspect a stream

```bash
vela stats --dir /var/lib/myapp/logs --json
vela tail  --dir /var/lib/myapp/logs -n 20
ls -l /var/lib/myapp/logs
```

`vela stats` reports the stored policy and `health`: `hot_bytes` (raw active
files), `cold_bytes` (segments), `segment_count`, `oldest_ts_ms`,
`newest_ts_ms`, and `actual_retention_seconds`, plus compression ratio and
level/service counts from segment indexes. Its `written_records` and
`dropped_records` are zero: those counters live in the writing process
(`WriterStats` via `Logger::stats()` in Rust, `stats()` / `Stats()` on the
Go, Node, and Python sinks).

A healthy stream contains `owner.lock`, `policy.json`, one or a few
`active-<n>.jsonl` files, and `seg-<n>.col` / `seg-<n>.idx.json` pairs.
Lingering `*.tmp` files or a segment without an index are cleaned up by the
next owner start.

## Per-stream configuration overrides (`[[streams]]`)

Global defaults in `[signals.logs]` and `[signals.traces]` accept `sync_interval`
(default `"250ms"`, `"0s"` for per-batch `fsync`) and `seal_idle` (default
`"60s"`, `"0s"` to disable live idle sealing). Individual services or service
prefixes can override global defaults via `[[streams]]` while inheriting every
omitted field:

```toml
[signals.logs]
max_age = "72h"
sync_interval = "250ms"
seal_idle = "60s"

[signals.traces]
mode = "off"
seal_idle = "60s"

[[streams]]
service = "agent-*"
max_age = "0"          # age-unlimited; bounded by max_bytes and global_max_bytes
max_bytes = "2 GiB"
sync_interval = "0s"   # per-batch durability fsync
seal_idle = "30s"
traces = { mode = "full" }

[[streams]]
service = "agent-critical"
signal = "traces"
traces = { mode = "errors_slow", slow_threshold_ms = 250 }
```

- **Selector syntax:** exact canonical `service.name` or a single trailing prefix
  glob (`"<prefix>*"` with a non-empty literal prefix). Optional `signal`
  (`"logs" | "traces" | "metrics"`) narrows the override; omitting `signal`
  matches all signals.
- **Precedence:** exact `service` match beats prefix globs; among prefix globs
  the longest literal prefix wins; for identical `service` selectors, a
  signal-specific entry beats a signal-omitted entry. Duplicate `(service, signal)`
  selectors and `traces` overrides on `signal = "logs" | "metrics"` are rejected
  by `vela config check`.
- **Shortened `max_age` warning:** when `vela config check` detects that a
  stream's effective `max_age` is shorter than its existing on-disk `policy.json`
  (or changes from unlimited `"0"` to finite) and on-disk bytes would immediately
  become eligible for reclamation, it emits a warning without failing preflight.

## Keep answers longer than records (`[[views]]`)

Records take much space, and a year of them is mostly not worth it. A view keeps
what a class of questions needs, at a small part of the size, with its own age and
size limits:

```toml
[[views]]
name = "http"
service = "web-*"            # as in [[streams]]; all services without it
signal = "logs"              # or "traces"; both without it
fields = ["event_name", "attributes.route", "attributes.status"]
measures = { "attributes.duration_ms" = "auto", "attributes.bytes" = [1000, 1e6] }
step = "1h"                  # default "1m"
max_age = "365d"             # the default
max_bytes_per_stream = "64 MiB"
max_rows = 20000             # kinds of records in one segment
```

- `fields` can be used in any way: to select, to group, to count.
- `measures` keep the count, sum, least, greatest and distribution of a number. A
  plan can use `sum` (of integers), `min`, `max` and `histogram` with these bounds or
  some of them; SQL has all of it. `"auto"` stands for ten bounds for each power of ten
  from 0.001 to a billion: a percentile is then known to within 28%, and mostly closer.
- For spans use `signal = "traces"`, with `msg` (the name), `attributes.otel.span.kind`
  and `attributes.otel.span.status` as fields and `attributes.otel.span.duration_ms` as
  a measure.
- Leave out fields whose values never repeat, such as identifiers. A segment with
  more than `max_rows` kinds of records gets no part, and its records are missing
  from the view once they are gone.
- With a `vela.key`, only the latest record of each key counts, for example if a sender
  repeats records. Keep the records longer than repeats and corrections take: once
  they are gone, a later record with the same key counts as another one.
- Two views, one with a step of `1h` and one of `1m` with more fields and a lower
  age, cost little. The reader takes the smallest that can answer.

Plans stay as they are. In SQL each view is a table, here `view_http`, with old and
current records:

```bash
vela sql "SELECT date_trunc('month', to_timestamp_millis(ts_ms)) AS month, route, sum(records) AS n, histogram_quantile(0.95, duration_ms_hist) ->> 'value' AS p95 FROM view_http GROUP BY 1, 2 ORDER BY 1, 2" --data-dir DIR
```

[SQL](query-language.md#older-than-the-records) explains the columns. `vela schema
--data-dir DIR --from 1h --json` lists under `history` what can be asked of older data.
A new view is also made of the records that are still there. A changed definition
starts a new table; the old one keeps what it has under a longer name, until its age.

After an upgrade that changes the files of views, `vela serve` makes them again from the
records that are there and removes the old ones. Numbers of records that are already gone
are lost then; the changelog says so for each such version.

## Who maintains a stream

Rotation, compression, idle sealing, and retention are done by the **owner**:

| Owner | Maintenance |
| --- | --- |
| `vela serve` (or a Rust application with `AsyncLogWriter`) | Background maintenance loop: live idle sealing (`seal_idle`, >= 64 KiB active generation), compression after rotation, and retention every minute |
| Nobody (for example a stream written only by `vela emit --dir`) | Run `vela maintain` periodically |

`vela maintain` takes ownership for its run. If another process owns the
stream it prints `owner_busy: true`, changes nothing, and exits `0`; the
running owner does the work itself. Scheduling `vela maintain` against an
owned stream is therefore harmless but unnecessary.

Example systemd units for a stream without a long-running owner:

```ini
# /etc/systemd/system/myapp-logs-maintain.service
[Service]
Type=oneshot
User=myapp
ExecStart=/usr/local/bin/vela maintain --dir /var/lib/myapp/logs --json

# /etc/systemd/system/myapp-logs-maintain.timer
[Timer]
OnCalendar=*:0/10
Persistent=true

[Install]
WantedBy=timers.target
```

Run maintenance as the same user that owns the directory. Note that
`vela maintain` creates the directory (mode `0700`) if it does not exist.

## Change retention or rotation

```bash
vela maintain --dir /var/lib/myapp/logs --retain 7d --max-bytes 2147483648 --json
vela maintain --dir /var/lib/myapp/logs --rotate 30m --segment-bytes 16777216
```

The flags rewrite `policy.json` and apply it immediately. Durations accept
`ms`, `s`, `m`, `h`, `d`. Constraints: `retain` ≥ 60 s, `rotate` between 1 s
and `retain`, `segment-bytes` ≥ 4096, `max-bytes` ≥ 2 × `segment-bytes`.
The flags only take effect when `vela maintain` becomes the owner; with a
running owner, stop it, run `vela maintain` with the new flags, and restart
it (or pass a `Policy` when opening the Rust writer).

`--force-rotate` closes and compresses the current active file now, for
example before copying the stream elsewhere.

### Merge metric blocks now

`vela serve` merges the blocks of raw metrics an hour after another. To merge all
of them, for example before copying the store, stop the server and run:

```bash
vela maintain --force-compact --config /etc/vela/vela.toml --json
```

It deletes no samples. If the limits of the configuration or the disk leave too
little space, it keeps what it merged until then, says why in `deferred`, and
exits with an error.

Retention removes whole segments by their newest effective time, so data can
stay up to one segment longer than `retain`. Queries reaching into removed
time are reported `partial` with a retention reason.

## Disk full

Symptoms: the writer's drop counters rise (`dropped_write_error` in Rust,
`dropped` / `batches_failed` in the sinks), and many `active-*.jsonl`
files accumulate because compression cannot complete.

1. The owner keeps running: each failed batch is dropped and counted, the
   active file is sealed, and the next batch starts a new file. No
   intervention is needed for correctness.
2. Free space or lower the budget: `vela maintain --dir DIR --max-bytes N`
   (as owner) applies retention **before** compression, and if compression
   fell behind it deletes the oldest finished raw files too, keeping only the
   newest active file.
3. Once space is available, the owner compresses the backlog in the
   background (at most 32 MiB/s).

Records dropped while the disk was full are lost by design.

## Owner busy

`stream is owned by another process` means another process holds
`owner.lock`.

- Find it: `fuser /var/lib/myapp/logs/owner.lock` or
  `lsof /var/lib/myapp/logs/owner.lock`.
- A stream has exactly one writer. Point additional producers at their own
  stream directories and query them together with a fan-out sources file.
- `vela emit --dir` is meant for directories it owns; do not point it at a
  stream owned by `vela serve` or an application.
- The lock is released when the owner exits, including on a crash; there is
  no stale-lock cleanup to perform.

## Damaged segments

A segment that fails to decompress or fails its checksum is skipped, counted,
and makes queries over it `partial` (`source ... is missing input`). It is
not repaired. Retention deletes it in time; to remove it earlier, stop the
owner and delete `seg-<n>.col` and `seg-<n>.idx.json`, accepting the loss.

A query reports damage in what it reads; damage in a part that no query reads
cannot change an answer. To check every segment of a stream, also while `vela
serve` owns it:

```bash
vela maintain --dir /var/lib/myapp/logs --verify --json
```

It reads at the pace of background work, changes nothing and takes no lock, so a
reader-group user can run it. It does no maintenance. `verified.damaged` lists
the damaged file numbers, `verified.orphans` the numbers that have only the
data of a segment or only a `seg-<n>.idx.json` and no `active-<n>.jsonl`
(queries count them as missing input), and the command exits with an error if
there are any.
To scrub regularly, schedule it, for example with a systemd timer. After you
restore a file from a backup, run it again.

## Move away stores of another version

Vela reads and writes [one storage format](storage.md#other-formats). `vela serve`
does not start while its data directory has a store of another one:

```text
unsupported format: `/var/lib/vela/logs/checkout` was written by another version; move it away
```

Logs, traces and raw metrics of such a store cannot be read by this version, and
nothing converts them.

1. Stop the server, and every `vela pull` that delivers to it.
2. Move the data directory away as a whole, with the `raw-metrics-v1` in it. Keep
   the state directory of `vela pull`: it says where to go on.
3. Start the new version, which begins with an empty directory, and then
   `vela pull`.
4. Use a binary of the old version to look something up in the old directory.
   Delete the directory when you no longer need it.

**Never start an old binary with the new directory.** It does not know the
format and could write files there that the new version refuses.

## Metric intervals

### Emitting

```bash
vela agg --dir /var/lib/myapp/logs --emit-metrics \
  --out /var/lib/myapp/metrics --emitter api-logs \
  --interval 60s --group-by service,level --metric-field latency_ms
```

- Each run recomputes the closed intervals ending within the recent window
  (2 × 2 min lateness + one interval) and every stored interval that is not
  `complete`. Schedule it at least once per interval width; runs further
  apart than the window leave `missing` intervals.
- `--from`/`--to` backfill a range of closed intervals instead:
  `vela agg ... --emit-metrics --from 6h`.
- The emitter id is bound to its job (filters, grouping, metric field,
  prefix, width, `--max-points`) and its input streams. A changed job fails
  with "was created with a different job definition"; use a new `--emitter`.
- `--out` must not be inside a log stream. Concurrent emitters on the same
  `--out` fail with "stream is owned by another process"; serialize the runs
  or use separate directories.
- Interval files older than 30 days are deleted by the emitter.
- The command prints a report: `intervals_written`, `intervals_partial`,
  `intervals_stale`, `intervals_deleted`, `records_matched`.

### Reading

```bash
vela metrics --dir /var/lib/myapp/metrics --from 1h
vela metrics --dir /var/lib/myapp/metrics --emitter api-logs --name vela.logs.errors --from 24h --json
```

Exit `0` means every interval in the window is `complete`; exit `3` means at
least one is not, and `intervals_incomplete` lists each one with a status and
reason.

| Status | Cause | Action |
| --- | --- | --- |
| `missing` | No file for the interval, unknown emitter, or unreadable `job.json` | Check the emitter schedule; backfill with `--from`/`--to` while the input logs still exist |
| `partial` | The scan could not read some input files, or retention had already removed part of the interval | Recomputed automatically on the next run; persists if the input is gone |
| `stale` | A recomputation saw **less** input than the stored interval (retention or unreadable files), so the stored points were kept | Usually benign: the stored values are the better ones. It cannot become `complete` again once the input is gone |

The current, still-open interval is never emitted, and an interval that
closed after the last emitter run is `missing` until the next run. After the
first run only the recent window exists, so `vela metrics --from 1h` reports
older intervals as `missing` until you backfill them.

## Queries that do not exit 0

| Exit | Meaning | Next step |
| --- | --- | --- |
| `3` with `unverified` | Answer came from `journald` | Usable; it cannot be proven complete |
| `3` with `partial` | Unreadable files, retention gap, row cap, or a failed fan-out member | Read `reasons`; narrow `--from` to inside the retention window |
| `1` with `unavailable` | No source answered | Inspect `sources_tried[].error`; check paths and `journalctl` |
| `1` otherwise | Invalid filter or configuration | Fix the message shown; `vela validate --kind sources --file FILE` |
| `2` | Invalid command line | `vela <command> --help` |

## Prometheus acquisition and metric rules

Configure a Unix socket and dedicated socket group in serve. Run pull
under a separate UID with access to the target and socket and a private
state directory. Keep the store, owner lock and sink secrets inaccessible.
Only the journal adapter needs journal access. Validate both configurations
before starting acquisition.

```bash
vela pull check --config examples/pull-metrics.toml
vela rule check --config examples/metric-rule.toml
vela pull --config examples/pull-metrics.toml
```

The [pull example](../examples/pull-metrics.toml) expects a loopback
exporter and a configured serve socket. Use a stable, unique target ID.
Scrapes are staggered. Each target has one outstanding run at most.
Review `vela metrics targets` and `vela metrics gaps` after an outage.
Only a complete scrape establishes membership. Failed, skipped or
interrupted runs and stale markers alone cannot prove disappearance.

Merge the [example rule](../examples/metric-rule.toml) into the collector
configuration, adjusting the selector and thresholds to the metric's
units. A [RuleV1](../contracts/rule-v1.json) with `input = "metric"`
accepts either `metric_query` (PromQL subset) or `metric_plan` (structured
MetricPlanV1). Use a numeric instant result. Each label set has its own
episode. Optional `group_by` selects a unique output label. Aggregate in
the query first to avoid duplicate keys. Evaluate `when` and `clear_when`
over the double `value`. For absence use `expected_keys` with `group_by`,
positive `missing_for` and `when = "missing"`. Times are milliseconds.
Incomplete evidence breaks pending or clearing streaks and preserves firing.

```bash
vela replay --config examples/metric-rule.toml --rule cpu-pressure --since 5m --json
vela replay --config examples/metric-rule.toml --rule cpu-pressure --since 5m --mode decision --json
```

Recompute uses a pinned raw snapshot, event-time windows and observations
received through each aligned step plus lateness. It starts with fresh
episodes. Include enough history for lookback and timers. When enabled,
the private journal supplies restart times. Decision mode reads recorded
transitions only. Missing history yields incomplete coverage. Neither
mode delivers actions. The older `metric_name` and `temporality` rules
continue to use minute windows.

### Upgrade or roll back raw metric storage

Pause acquisition, drain and stop the owner, and save a consistent offline
snapshot. Keep the existing block width and store epoch. Verify coverage with
`vela metrics gaps` after restart. If the new version has another format, it
refuses the store: see
[Move away stores of another version](#move-away-stores-of-another-version).

For rollback, stop acquisition and the owner, preserve later evidence
separately, restore the whole snapshot offline and account for intervening
writes. See [raw metric storage](storage.md#raw-metric-samples) for publication
and retention details.

### Reproduce the Linux sizing run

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

#### Dense retention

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

#### Live ingestion and indexed reads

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
