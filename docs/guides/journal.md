---
description: Send the systemd journal to Vela with vela pull, prove that nothing was skipped, and recover from a gap.
---

# Collect the systemd journal

`vela pull` reads the systemd journal on Linux and delivers it to `vela serve`. It remembers
how far it got, and records a gap if entries disappeared before it could read them. It runs
as a user of its own, so only this process needs access to the journal.

To read the journal without storing it, use `vela query` with the source
[`journald`](../query-language.md#sources) instead.

## 1. Give the server a socket

If you upgrade, upgrade `vela serve` first: an older server cannot confirm what is on disk.
In `vela.toml`, logs must be enabled, and the stream `journald` needs a free place in
`max_streams`:

```toml
[server]
unix_socket = "/run/vela-ingress/otlp.sock"
unix_socket_group = "vela-ingress"

[storage]
data_dir = "/var/lib/vela"
# Optional: who may read the stored files, see the end of this page
# reader_group = "vela-readers"
```

With only a socket configured, the default TCP listener is off. If applications need it, set
`http_listen = "127.0.0.1:4318"` under `[server]` as well.

- Give the socket a directory of its own that only the server can write, with mode 0750.
- The server creates the socket with mode 0660 for the group, so the user of the server must
  be in `vela-ingress`. Who is in the group can send records.
- Check the file before you start the server: `vela config check --file /etc/vela/vela.toml`.

## 2. Configure and start `vela pull`

Create a user for `vela pull` that may read the journal, is in the group `vela-ingress`, and
owns a private state directory. It needs no access to the stored data or to the secrets of
the server.

Write a separate file such as `/etc/vela/pull.toml`. Each source needs its own state
directory. Set both unit names to the real names in systemd: `vela pull` skips the entries of
these units, because otherwise its own log would feed itself.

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

`check` only validates the file. The second command keeps running, and begins with the oldest
entry of the journal on its first start. Each record keeps the time of its entry, and has the
attributes `journal.cursor` and `systemd.unit`. Read them like any other stream:

```bash
vela query --data-dir /var/lib/vela --service journald --json
```

## How it reads

`vela pull` runs `journalctl` for up to 512 new entries at a time, and sends them in one
request of at most 1 MiB. While there is more to read, the next run follows at once.
Otherwise it waits for `journal_interval_ms`, since each run opens all files of the journal.

It saves its place only after the server accepted the whole request and `GET /stats` on the
same socket shows that the records are on disk.

An entry above 128 KiB, such as the backtrace of a core dump, is stored with its time and
unit, a placeholder as its body, and `journal.message_omitted = "oversized"`. As long as the
journal has the original, read it with
`journalctl --all --unit=<systemd.unit> --since=@<seconds>`.

## If delivery fails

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
probe targets, so the unit can stay active. Check the journal itself.

## 3. Watch it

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

## Recover from a gap

If the entry it read last is no longer in the journal, `vela pull` cannot know what it missed.
It stores a record `vela.pull.gap` and stops. Find out what happened in that time, then
confirm the gap and start again:

```bash
vela pull rebase --config /etc/vela/pull.toml --source local
vela pull --config /etc/vela/pull.toml
```

`rebase` works only after the record of the gap is on disk, so the server must be reachable.
It begins again with the oldest entry of the journal, so some records can be stored twice.

The server keeps a marker `pull.gap` for the stream, also after retention removed the record.
If the limits of the gap in time are not known, every answer from this stream stays
`partial`, also after `rebase`.

## Let a group read the data

By default only the user of the server can read the stored files: directories have mode 0700
and files 0600. With `storage.reader_group`, the members of that group can read **all** stored
records.

To set it for a data directory that has data already:

1. Stop the server and `vela pull`.
2. Give the existing directories the group and mode 0750, and the files mode 0640. Leave the
   state directory of `vela pull`, credentials and lock files private. Look for symbolic
   links and ACLs first, as a recursive change follows or widens them.
3. Set `reader_group`, and start both again.

To undo it, stop both, take the group and the modes back, and remove the setting.
