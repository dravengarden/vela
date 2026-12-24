---
description: Every field of vela.toml with its default, limits and meaning.
---

# Configuration

`vela serve` reads one TOML file. This page lists every field. A complete file with comments is
[`examples/vela.toml`](../../examples/vela.toml).

```bash
vela config check --file vela.toml
vela serve --config vela.toml
```

`check` validates the file, the directories and the secret files, and changes nothing. Add
`--json` for a program. An unknown field is an error, so a typing mistake cannot go unnoticed.
Restart the server to apply a change. Both commands also read the path from `VELA_CONFIG`.

Sizes are text such as `"512 KiB"`, `"8 MiB"` or `"2 GB"`. Durations are text such as `"250ms"`,
`"30s"`, `"15m"`, `"72h"` or `"7d"`. Fields that end in `_ms` are plain numbers.

## Smallest file

```toml title="vela.toml"
machine = "node-1"
```

This stores logs and metrics below `/var/lib/vela`, and no traces.

| Field | Default | Meaning |
| --- | --- | --- |
| `machine` | required | Name of this host in alerts and evidence, 1 to 128 characters |

## `[server]`

| Field | Default | Meaning |
| --- | --- | --- |
| `http_listen` | `"127.0.0.1:4318"` | Address for telemetry. Off by default if `unix_socket` is set. `""` turns it off |
| `allow_non_loopback` | `false` | Must be `true` to listen on another address than loopback. There is no authentication |
| `unix_socket` | none | Unix socket for telemetry, mode 0600 |
| `unix_socket_group` | none | Members of this group may send, too. The mode is then 0660 |
| `query_socket` | none | Unix socket for [queries](../guides/remote-reads.md#a-query-socket-for-local-processes) |
| `query_socket_group` | none | Members of this group may ask, too |
| `query_policy` | none | Policy file that limits what may be asked on the socket |
| `query_max_concurrent` | `4` | Queries at a time on the socket, 1 to 64 |
| `max_request_bytes` | `"4 MiB"` | Largest request of telemetry |

At least one of `http_listen` and `unix_socket` must be on.

## `[storage]`

| Field | Default | Meaning |
| --- | --- | --- |
| `data_dir` | `"/var/lib/vela"` | Where everything is stored. Use a local disk |
| `global_max_bytes` | `"2 GiB"` | Limit for everything together |
| `max_streams` | `64` | Streams at most. Services beyond that share the stream `_other` |
| `reader_group` | none | Members of this group may [read the files](../guides/journal.md#let-a-group-read-the-data) |

## `[limits]`

Bounds for threads, memory, connections and rates of the server. All fields and their defaults
are in [Limit memory, CPU, disk and network](../guides/limits.md#the-server).

## `[signals.logs]`

| Field | Default | Meaning |
| --- | --- | --- |
| `enabled` | `true` | |
| `max_age` | `"72h"` | Removed after this time. `"0"` for no limit |
| `max_bytes_per_stream` | `"512 MiB"` | Limit for one service |
| `segment_bytes` | `"8 MiB"` | A file is closed at this size |
| `rotate_interval` | `"1h"` | A file is closed after this time |
| `sync_interval` | `"250ms"` | How often data is forced to disk. `"0s"` does it for every request |
| `seal_idle` | `"60s"` | A file that gets nothing for this time is closed and compressed. `"0s"` turns it off |

## `[signals.metrics]`

| Field | Default | Meaning |
| --- | --- | --- |
| `enabled` | `true` | |
| `max_age` | `"7d"` | |
| `max_bytes` | `"256 MiB"` | |
| `sync_interval` | `"1s"` | |

`[signals.metrics.raw]` has the limits of the store of samples:

| Field | Default | Meaning |
| --- | --- | --- |
| `max_series` | `30000` | Series with a recent sample. New ones beyond that are refused |
| `max_labels` | `100000` | Labels of these series |
| `resident_bytes` | `33554432` | Memory for them, in bytes |
| `late_window_ms` | `3600000` | How late a sample may arrive. A series without a sample for this time gives up its place |
| `block_width_ms` | `3600000` | Time that one block has. Do not change it for a store that has data |

## `[signals.traces]`

| Field | Default | Meaning |
| --- | --- | --- |
| `mode` | `"off"` | `off`, `errors_slow`, `summary` or `full`. See [Configure trace evidence](../integration.md#configure-trace-evidence) |
| `slow_threshold_ms` | `1000` | What `errors_slow` takes as slow |
| `slow_threshold_by_kind` | none | For `internal`, `server`, `client`, `producer` or `consumer`, such as `{ server = 500 }` |
| `keep_if` | none | An expression for spans that `errors_slow` stores as well |
| `retain_if` | none | An expression that a span must fulfil to be stored |
| `max_age` | `"24h"` | |
| `max_bytes_per_stream` | `"128 MiB"` | |
| `diagnostic_max_bytes` | `"16 KiB"` | Attributes and events that a failed span keeps |
| `pending_ancestor_max_entries` | `64000` | Spans above a failed one that may still arrive |
| `pending_ancestor_ttl` | `"60s"` | How long to wait for them |
| `sync_interval`, `seal_idle` | as for logs | |

`[signals.traces.red_metrics]` counts requests, errors and durations before spans are dropped:

| Field | Default | Meaning |
| --- | --- | --- |
| `enabled` | `false` | Needs metrics, and a trace mode other than `off` |
| `include_release` | `false` | Adds `service.version`, for `vela compare` |
| `flush_interval` | `"15s"` | |
| `max_series_per_service` | `2000` | At least 32 |
| `max_global_series` | `16000` | |
| `max_services` | `64` | |
| `max_memory_bytes` | `"4 MiB"` | |

## `[[streams]]`

Other limits for one service. See [Set how long data is kept](../guides/retention.md).

| Field | Meaning |
| --- | --- |
| `service` | Required. Exact name, or a beginning with `*` at the end |
| `signal` | `"logs"`, `"traces"` or `"metrics"`. All without it |
| `max_age`, `max_bytes`, `sync_interval`, `seal_idle` | As above, for this service |
| `keep` | `true`: [never remove anything](../guides/retention.md#keep-a-stream-for-good). Only for logs and traces |
| `traces` | `{ mode = "full", slow_threshold_ms = 250 }`. Both are optional |

## `[[views]]`

Numbers that stay when the records go. All fields are in the
[views reference](views.md#configuration).

## `[[remote.webhook]]`

A receiver of [alerts](../guides/alerts.md). Nothing is sent without one.

| Field | Default | Meaning |
| --- | --- | --- |
| `name` | required | For `actions` of rules and `vela webhook test --sink` |
| `url` | required | |
| `signing_secret_file` | required | File with the secret, mode 0600 |
| `min_severity` | `"fatal"` | Or `"error"` |
| `episode_key_attr` | `"vela.episode_key"` | Attribute that says which records are one problem |
| `allow_attributes` | `[]` | Attributes that may be sent. None by default |
| `max_payload_bytes` | `4096` | |
| `max_events_per_hour` | `30` | |
| `cooldown` | `"5m"` | Time before the same problem is sent again |
| `queue_capacity` | `128` | Alerts that wait. More are dropped and counted |

## `[compute]`

| Field | Default | Meaning |
| --- | --- | --- |
| `max_memory_bytes` | `33554432` | Memory for the state of rules, in bytes |
| `decision_journal` | `false` | Records each decision of a rule, for `vela replay --mode decision` |

`[compute.limits]` bounds what rules and remote queries may use. Its fields are those of the
[limits of queries](../guides/limits.md#queries), such as `profile` and `max_threads`, and the
default is `profile = "constrained"`.

`[[compute.rules]]` declares a rule. See [Send alerts](../guides/alerts.md#alert-on-a-metric) for
an example and [RuleV1](../../contracts/rule-v1.md) for all fields.

## Other files

| File | For | Checked by |
| --- | --- | --- |
| `pull.toml` | [`vela pull`](../guides/prometheus.md) | `vela pull check --config pull.toml` |
| `sources.json` | [`--sources`](../query-language.md#sources) | `vela validate --kind sources --file sources.json` |
| `targets.toml` | [`--target`](../guides/remote-reads.md#queries-over-ssh) | |
| `exec-policy.toml` | [`vela exec --policy`](../guides/remote-reads.md#limit-what-may-be-asked) | `vela exec --hello --policy exec-policy.toml` |
