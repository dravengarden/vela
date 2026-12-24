---
description: What to do when a query does not exit 0, a disk is full, or a store is damaged, locked or from another version.
---

# Fix problems

Find what you see:

| You see | Go to |
| --- | --- |
| Exit code 3 or 1 from a query | [A query does not exit 0](#a-query-does-not-exit-0) |
| `requested range overlaps pruned data` | [Older data is gone](#older-data-is-gone) |
| `logs_dropped` or `write_errors` in `GET /stats` grows | [Disk full](#disk-full) |
| `stream is owned by another process` | [Owner busy](#owner-busy) |
| `unsupported format` | [Move away stores of another version](#move-away-stores-of-another-version) |
| `missing input` | [Damaged segments](#damaged-segments) |

## A query does not exit 0

| Exit | Meaning | Next step |
| --- | --- | --- |
| `3` with `unverified` | Answer came from `journald` | Usable; it cannot be proven complete |
| `3` with `partial` | Unreadable files, retention gap, row cap, or a failed fan-out member | Read `reasons`; narrow `--from` to inside the retention window |
| `1` with `unavailable` | No source answered | Inspect `sources_tried[].error`; check paths and `journalctl` |
| `1` otherwise | Invalid filter or configuration | Fix the message shown; `vela validate --kind sources --file FILE` |
| `2` | Invalid command line | `vela <command> --help` |

[Coverage](../concepts/coverage.md) explains the words.

## Older data is gone

`requested range overlaps pruned data` means that the range begins before the oldest record
that is still stored. The answer has everything that is left.

- Set `--from` to a time within the retention to get a complete answer.
- If a line names a table `view_<name>`, ask [this view](views.md) for the numbers.
- To keep more, change [the limits](retention.md).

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
`dropped_records` are zero: the process that writes has those counters. For `vela serve`
they are in `GET /stats`.

A healthy stream contains `owner.lock`, `policy.json`, one or a few
`active-<n>.jsonl` files, and `seg-<n>.col` / `seg-<n>.idx.json` pairs.
Lingering `*.tmp` files or a segment without an index are cleaned up by the
next owner start.

## Disk full

You see that `write_errors` and `logs_dropped` in `GET /stats` rise, and that many
`active-*.jsonl` files pile up because compression cannot complete.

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

Vela reads and writes [one storage format](../storage.md#other-formats). `vela serve`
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

## Upgrade or roll back raw metric storage

Pause acquisition, drain and stop the owner, and save a consistent offline
snapshot. Keep the existing block width and store epoch. Verify coverage with
`vela metrics gaps` after restart. If the new version has another format, it
refuses the store: see
[Move away stores of another version](#move-away-stores-of-another-version).

For rollback, stop acquisition and the owner, preserve later evidence
separately, restore the whole snapshot offline and account for intervening
writes. See [raw metric storage](../storage.md#raw-metric-samples) for publication
and retention details.
