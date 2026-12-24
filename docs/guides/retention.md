---
description: Choose age and size limits for all streams or for one service, keep a stream for good, and maintain a stream without a server.
---

# Set how long data is kept

Vela removes old data by age and by size, whichever comes first. This guide shows how to
change the limits, and how to keep something for good.

A *stream* is the logs or the spans of one service.

## For all streams

The defaults, in `vela.toml`:

```toml
[storage]
global_max_bytes = "2 GiB"        # everything together
max_streams = 64

[signals.logs]
max_age = "72h"
max_bytes_per_stream = "512 MiB"

[signals.traces]
max_age = "24h"
max_bytes_per_stream = "128 MiB"

[signals.metrics]
max_age = "7d"
max_bytes = "256 MiB"
```

`vela serve` removes whole files, by the newest record in each. So a record can stay until
the rest of its file is old enough, too. A query that reaches removed time is `partial` and
says so.

If you make `max_age` shorter, `vela config check` warns when that removes data at once.

## For one service

`[[streams]]` changes the limits of one service, or of all services that begin with a text.
Everything that you leave out comes from the defaults:

```toml
[[streams]]
service = "agent-*"
max_age = "0"               # no limit by age, only by size
max_bytes = "2 GiB"
traces = { mode = "full" }

[[streams]]
service = "agent-critical"
signal = "traces"
traces = { mode = "errors_slow", slow_threshold_ms = 250 }
```

- `service` is the exact `service.name`, or a beginning with `*` at the end.
- `signal` is `"logs"`, `"traces"` or `"metrics"`. Without it the entry is for all of them.
- If several entries match, the exact name wins, then the longest beginning. Among equal
  names the one with a `signal` wins.

## Keep a stream for good

For data that must not disappear, such as the runs and judgements of
[evals](../concepts/evals.md):

```toml
[[streams]]
service = "support-bot"
keep = true
```

- Nothing is removed by age or size, also not to make room for others.
- When the stream reaches its `max_bytes`, or the disk budget is used up, **new data is
  refused** and the sender gets an error. Set `max_bytes` and `global_max_bytes` high
  enough, and watch `total_bytes` in `GET /stats`.
- It is for logs and traces, and cannot be combined with a `max_age` other than `"0"`.
- It cannot be undone in the configuration: a server refuses to start if a kept stream loses
  its `keep`. To remove the data, stop the server and delete the directory of the stream.

If numbers are enough, use a [view](views.md) instead. It is much smaller.

## Streams without a server

Whoever writes a stream also closes, compresses and removes its files. `vela serve` does this
about every minute, as does a Rust application that writes with `AsyncLogWriter`. A stream
that nobody writes any more, such as a copy, needs `vela maintain`:

```bash
vela maintain --dir /var/lib/myapp/logs --retain 7d --max-bytes 2147483648 --json
vela maintain --dir /var/lib/myapp/logs --rotate 30m --segment-bytes 16777216
```

The flags are stored in `policy.json` and apply at once.

| Flag | Limit |
| --- | --- |
| `--retain` | At least 60 s |
| `--rotate` | From 1 s to `--retain` |
| `--segment-bytes` | At least 4096 |
| `--max-bytes` | At least twice `--segment-bytes` |
| `--force-rotate` | Closes and compresses the current file now, for example before a copy |

If another process owns the stream, the command prints `owner_busy: true`, changes nothing and
exits 0. Run it as the user that owns the directory. If the directory does not exist, the
command creates it.

To run it every ten minutes with systemd:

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

## Merge metric blocks now

`vela serve` merges the blocks of raw metrics one hour after another. To merge all of them,
for example before you copy the store, stop the server and run:

```bash
vela maintain --force-compact --config /etc/vela/vela.toml --json
```

It deletes no samples. If the configured limits or the disk leave too little space, it keeps
what it merged so far, says why in `deferred`, and exits with an error.
