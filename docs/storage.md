---
description: Describes the stream and metric directory formats, the check of the format, and recovery.
---

# Storage format

Read this page if you copy, back up or process the files yourself. You do not need it to use Vela.

It describes the on-disk layout of a Vela stream directory as
written by Vela (`vela-observability-fs`). A store of any other version is
refused, see [Other formats](#other-formats). The design rationale is in
[design of the storage](design/storage.md).

Files that are still written are plain NDJSON. Finished files hold the same
lines in columns, which need Vela to read, but neither the rest of the store nor
a running server:

```bash
rg 'timeout' /var/lib/myapp/logs/active-*.jsonl
vela query --json --level error --file /var/lib/myapp/logs/seg-00000000000000000007.col
```

## Layout

```text
<stream>/                           # private by default, optional reader group
  owner.lock                        # flock held by the single owner
  policy.json                       # rotation and retention settings
  pull.gap                          # persistent warning for unknown journal loss
  pruned.json                       # newest effective time ever removed by retention
  active-<n>.jsonl                  # current or not-yet-compressed file (plain NDJSON)
  seg-<n>.col                       # finished file in columns, with checksums, immutable
  seg-<n>.idx.json                  # index; its presence marks the segment complete
  keys/                             # which records with a vela.key a later one replaces
```

`<n>` is a 20-digit, zero-padded, increasing file number. Only the owner
creates, renames, or deletes files. Temporary files end in `.tmp`.

### `policy.json`

```json
{"format":2,"retain_seconds":259200,"rotate_seconds":3600,"segment_bytes":8388608,"max_bytes":536870912,"zstd_level":3,"seal_idle_seconds":60,"sync_interval_ms":250}
```

| Field | Default | Constraint |
| --- | --- | --- |
| `format` | 2 | The only format that is read, see [Other formats](#other-formats) |
| `retain_seconds` | 259200 (72 h) | `0` (age-unlimited, bounded by byte caps) or ≥ 60 |
| `rotate_seconds` | 3600 (1 h) | ≥ 1 (and ≤ `retain_seconds` when finite) |
| `segment_bytes` | 8 MiB | ≥ 4096 |
| `max_bytes` | 512 MiB | ≥ 2 × `segment_bytes` |
| `zstd_level` | 3 | 1 ..= 19 |
| `seal_idle_seconds` | 60 | `0` never seals an idle file |
| `sync_interval_ms` | 250 | `0` forces per-batch `fsync` (`data -> len -> dir`) |
| `keep` | `false` | Sticky opt-in for permanent log/trace streams (`retain_seconds` must be `0`); never evicted by age or byte caps, refuses writes when full, and refuses downgrade back to `false` |

The owner writes the defaults when the file is missing. `vela maintain
--retain/--rotate/--segment-bytes/--max-bytes` replaces it.

### Lines

Each line is one of:

- a **definition line**, which declares a resource and scope for the records
  after it in the same file:

  ```json
  {"vela_def":"res","id":1,"resource":{"attributes":{"service.name":"api","host.name":"node-1"}},"scope":{"name":"api.http","version":"1.4.0"}}
  ```

- a **`record` line**, which references a definition through `res`:

  ```json
  {"time_unix_nano":1796028773002000000,"received_unix_nano":1796028773002104000,"severity_number":17,"severity_text":"ERROR","body":"upstream timeout","attributes":{"http.route":"/v1/items"},"trace_id":"5b8efff798038103d269b633813fc60c","span_id":"eee19b7ec3c1b174","res":1}
  ```

- a **compact `record` line**, written when the rest of the record implies some
  of its members. `"vela_c":[<received_unix_nano>,<mask>]` takes the place of
  `received_unix_nano`, and each bit of the mask names a member that was left
  out; readers restore them before anything else sees the record:

  | Bit | Member | Restored as |
  | --- | --- | --- |
  | 0 | `otel.span.start_unix_nano` | `time_unix_nano` |
  | 1 | `observed_time_unix_nano` | the span end, or `time_unix_nano` (non-zero) |
  | 2 | `otel.span.duration_ms` | both ends of the span |
  | 3 | `event_name` | `"otel.span"` |
  | 4–7 | `otel.span` `attrs_truncated`, `stack_truncated`, `dropped_count`, `projection` | `false`, `false`, `0`, `"full"` |
  | 8 | `severity_text` | the short name of `severity_number` |
  | 9 | `redaction` | the default provenance; its rewrite count is a third element of `vela_c` |

  A file can hold full and compact lines.

Definition ids are local to a file. A reader applies a definition to the
lines that follow it until a later definition line with the same id replaces
it. Field semantics are in [otel-mapping.md](otel-mapping.md).

### Index (`seg-<n>.idx.json`)

The index has version 9. It has the time range,
counts by level, service and event hints of the segment, the length and SHA-256
of the raw lines it replaces, its seal id, and a SHA-256 of the header, footer
and trailer of the segment. It is trusted when its metadata checksum matches and
so does that SHA-256, which reads no data of the segment. No other version is
read.

### Columnar segment (`seg-<n>.col`)

The file starts with `VLC1`, its version and file number. Blocks of up to 4,096
lines follow, then a compressed footer and a trailer of 64 bytes that says where
the footer is. In a block, each field of the records and each frequent
attribute is a column of its own: numbers as packed differences, texts as a
dictionary or as a template with the parts that change. Rare attributes share
one column. Bodies have two: one for records with a `severity_number` of 17 or
more, and one for all others. A third column says where the body of each record
is, so a query for errors reads no other bodies. A line goes into columns only if its parts make up the same bytes
again, and is kept as it is otherwise, so a reader gets the exact raw file and
positions in it stay valid.

The footer says where each column is, with its length and CRC-32C. For each block
it has the time range, the number of records by service and level, the paths that
occur, the longest span duration, and filters (`BinaryFuse8`) for trace ids,
span ids, event names, words with their three-character parts, and exact values.
The filters hold 64-bit hashes, which are the same on every platform.
A query skips the blocks that cannot match, and reads only the columns it needs
of the others.

A process keeps the footers and indexes it used in a cache of at most 64 MiB,
less if little memory is left, and checks the identity of the file on each use.

The filters take a bounded part of a segment. Where the values of all attributes
do not fit, those with the most values in a block have no filter for exact
values there, and the block is kept instead.

`vela maintain --verify` reads every segment in full on demand, also while
`vela serve` runs, and records nothing.

### Views (`views/<key>/`)

What is kept of the records after they are gone: `view.json` with the definition,
one `<first>-<last>-<min>-<max>-<replaced>.view` per range of generations, and `<n>.none` for
generations without one. A part has one column of numbers for each field and measure, so
that a query reads only those that it uses. [Views](../specs/domains/views.md) specifies them.

### Superseded records (`keys/`)

For streams with a [`vela.key`](#reading), what the owner knows of the keys in its
sealed segments. It can always be made again from them, and is never needed for a
right answer. `keys.json` names the files that count, oldest first, and the number
of the next one:

```json
{"version":1,"next":4,"files":["00000000000000000000.run","00000000000000000003.run"]}
```

A `.run` file covers some generations, all after those of the file before it. Its
parts follow each other. Numbers are little-endian, or LEB128 where it says varint;
checksums are CRC32C.

| Part | Contents |
| --- | --- |
| Keys | The first 40 bits of the SHA-256 of each key, sorted, in pages of 1024: the difference from the first one of the page, in as many bits as the page needs |
| Places | For each key, the last record that has it: the number of lines of the covered generations before it, in as few bytes as all of them need |
| Superseded | Each record that a record in these generations replaces, by generation and line. Varints: the generation as a difference; the line, as a difference within a generation; the generation of the later record and the time it was received as zigzag differences |
| Head | Varints and bytes: the covered generations (number as a difference, 16 bytes that identify the segment, lines, `1` if it is damaged); the least and the largest receive time and the last one after which the clock went back; the number of keys; for each page its first key as a difference, the bits, and checksums of keys and places; the number and the checksum of the superseded records |
| Trailer | 24 bytes: position, length and checksum of the head, checksum of the 16 bytes before, `VLK1` |

The 16 bytes are the start of the SHA-256 of `footer_sha256` in the index. A file
counts only while each segment that it covers is the one that it was made from. A
key that is found by its 40 bits is compared with the key in the segment.

After each seal the owner covers the new segments with one file, and merges files
of similar size, so that a key is written again a few times and not at each seal.
A file is written, synced and renamed before `keys.json` names it, and removed after
that no longer does. `vela serve` also covers what is there already, in the
background; `vela maintain` does it for a stream that nobody writes. A segment with more
than 1,048,576 records, and all after it, is not covered.

### `pruned.json`

Records the newest effective time (ms) that retention has removed. A query
or metric interval whose window starts at or before it is reported as
`partial` with a retention reason.

## Write lifecycle

1. **Append.** The owner publishes the committed active prefix via
   checksummed length slots. A log append acknowledgment can precede
   durable storage. Group sync covers data, length and directory entries
   in order on a timer and at rotation.
2. **Write error.** A failed append can leave a committed prefix. Check
   rejections and sync errors before deciding whether to resume.
3. **Rotate.** At `segment_bytes` or `rotate_seconds`, or between batches once
   an active file of at least 64 KiB has received nothing for
   `seal_idle_seconds`, `fsync` and close the active file and open
   `active-<n+1>.jsonl`. Smaller files wait for size or age, so that a stream
   that writes now and then does not make a segment of each record.
4. **Compress.** Write `seg-<n>.col.tmp` (ignoring a trailing partial
   line), `fsync`, rename; write `seg-<n>.idx.json.tmp`, `fsync`, rename
   (this completes the segment); delete `active-<n>.jsonl`; `fsync` the
   directory.
5. **Find superseded records.** Cover the segment in `keys/` if it has a `vela.key`.
6. **Retain.** Delete the oldest segments (index first, then data) whose
   newest effective time is older than `retain_seconds`, or while the stream
   exceeds `max_bytes`. If compression fell behind, finished raw files are
   deleted too, oldest first; the newest active file is always kept.

## Startup recovery

Opening a stream as owner only removes incomplete work:

- `*.tmp` files are deleted.
- A segment without an index is deleted if its raw file still exists
  (interrupted compression) or its data expired (interrupted retention).
  Otherwise a `seg-<n>.col` stays, and queries report it as missing input.
- `active-<n>.jsonl` whose segment is complete is deleted, once every part of a
  `seg-<n>.col` is read and the SHA-256 of the raw lines is the one in the index.
- Older active files are queued for compression. The newest is reused if it
  ends with a newline and is within the rotation limits, so short-lived
  owners such as `vela maintain` do not create a segment per run.

## Reading

Readers take no locks. For each file number they read the complete segment
if its index exists, otherwise the committed active prefix where length metadata is available. If an
active file disappears mid-scan, the segment with the same number is read
instead. A segment that fails to decompress or fails its checksum is skipped
and counted, and the result becomes `partial`.

Records carrying a string attribute `vela.key` (up to 256 UTF-8 bytes) use
append-only latest-wins upsert semantics: the newest record for a given key by
physical write order `(file_order, line)` supersedes older records with the
same key across all readers (`query`, `agg`, `records`, `plan`, `replay`, and
`sql`), even when a correction carries an earlier event timestamp. Streams that
never write `vela.key` take a zero-overhead fast path via segment footer and
active-file byte checks.

Readers take from [`keys/`](#superseded-records-keys) which lines of sealed segments
to leave out, and look up the keys of the active file and of segments that are not
covered yet. So a query costs what it reads and the number of superseded records, not
the number of keys. Where `keys/` is missing, damaged, of another version or of other
segments, and for a time (`as_of`) before the clock of the writer went back, they read
all keys instead. If that takes more than a quarter of the memory limit, the result is
`partial` and has no records with a key.

## Metrics directories

Metric intervals written by `vela agg --emit-metrics` live in their own
directory, never inside a log stream:

```text
<out>/                               # mode 0700
  owner.lock                         # held while an emitter runs
  metrics/<emitter>/job.json         # emitter id, job hash, interval width
  metrics/<emitter>/<k>.json         # one interval, replaced atomically
```

`<k>` is the 20-digit interval index; the interval covers
`(k·I, (k+1)·I]` milliseconds. Interval files older than 30 days are
deleted by the emitter. The interval schema is described in
[otel-mapping.md](otel-mapping.md#metric-data-points).

## Other formats

`policy.json` of a stream has `"format": 2`, and the manifest of raw metrics
`"version": 2`. This is checked before anything else in a store is read or
changed. A stream that has data but not this format was written by another
version of Vela, and so was a raw metric store with another version. Vela has no
reader for them, and leaves every byte as it is:

- `vela serve` checks all stores of its data directory first. It does not start
  if one has another format, and names each directory to move away.
- An embedded writer and `vela maintain` fail with
  `unsupported format`.
- A query takes nothing from such a store. Its answer has incomplete coverage
  with the reason `unsupported format`. It fails if there is no other store.

Nothing is migrated or deleted. See
[Move away stores of another version](guides/troubleshooting.md#move-away-stores-of-another-version).

`vela query --file` still reads NDJSON files with rows in the form of Vela 0.1,
see [otel-mapping.md](otel-mapping.md#legacy-rows).

## Raw metric samples

The store at `raw-metrics-v1/` has a single owner. `CURRENT` authenticates
one versioned manifest with the committed WAL ranges, sealed blocks,
pruning bounds and losses. Preserve the whole root for recovery. File
lengths and orphan blocks cannot establish commitment. Readers check
frame integrity and pin a consistent snapshot without an owner lock.

### Blocks and indexes

The manifest has version 3. `format: 4` (`CLB4`) is the only kind of block, and
`WAL2` the only kind of active segment. Blocks
are complete immutable columnar files at offset zero, with level (`0..=2`),
exact length, decoded size, sequence and event extrema, sample count and
digest. Active metrics writes under grouped
`[signals.metrics].sync_interval` (default `"1s"`, `"0s"` for strict
per-batch sync; overridable per stream via `[[streams]]`) append CRC32C-framed
binary `WAL2` records (`SeriesDef` strictly before `SampleBatch`) to
preallocated `wal2-<id>` segments, avoiding per-request manifest rewrites
and recording a durable `power_loss_gap` on unclean torn-tail recovery.
The manifest still has a 4 MiB limit. See
[the wire contract](../specs/domains/segments.md#req-p2b004-compact-raw-metric-block-wire-format)
for field encodings and codec tags.

| Region in file order | Contents |
| --- | --- |
| Header | Four ASCII bytes `CLB4`, level byte, three zero bytes |
| Chunk groups | Independent zstd frames targeting 256 KiB decoded (zstd level 3), ordered by series ID, event time and sequence |
| Footer | Independent zstd frame with bounds, canonical series dictionary, inverted postings, group directory and maximal sequence runs |
| Trailer | Three little-endian u64 values for footer offset, compressed size and decoded size |

Each `CLB4` group starts with a delta-varint shared batch table
`[(seq_base, received_ns, common_event_ns)]`, followed by 1,024–4,096 sample
columnar chunks. Adjacent chunks with identical event and receive times
can share those columns when their sequences differ by a constant offset.
Other codecs include runs of equally spaced sequences within a batch,
constant-flag fast paths, 2nd-order Int/Decimal DoD,
bit-level Gorilla/Chimp XOR, and compact explicit/exponential histograms. The
manifest SHA-256 covers the header, compressed footer and trailer. Each
directory entry authenticates its compressed group separately. Resident
readers (`vela serve` `query_socket`) cache verified immutable footers in a
bounded LRU while cold CLI reads always verify full footer integrity on disk.

Readers validate footer postings against the dictionary before using them.
They use only the sequence runs of a block outside the requested time.
Exact name, service and point-label predicates narrow the series IDs.
The group must intersect both those IDs and the requested time including
lookback and offsets. Readers also fetch scrape evidence and verify any
overlap across the entire snapshot, including excluded times. Repeated
sequences must agree before filtering. A successful selective read checks
only the payloads it touches. A full scan checks every group and rebuilds
the sequence runs. Treat partial coverage as a gap.

### Compaction and retention

The owner seals committed WAL prefixes into L0 by event partition, once the
WAL holds 4 MiB of decoded records (less with a small resident limit) or a
partition ends. Eight seals or a closed partition trigger L1, combining the
seals with any existing L1 for that window. A closed partition that still
receives records waits until none arrived for 30 seconds, so a backfill is
not merged again after each request. The configured one- or two-hour width
stays fixed. After midnight UTC plus lateness, maintenance merges the
day into L2, splitting windows that cross midnight. Accepted backfill
can reopen a day. Maintenance yields between batches and can defer work
when there is too little memory or temporary disk space.

Replacements become visible together through a synced manifest and
atomic `CURRENT` swap. Old files are reclaimed afterwards. Age retention
prunes whole blocks by maximum event time, so the oldest daily block
can keep nearly one additional day. Byte pressure can evict older blocks
earlier. Check reported pruning bounds and losses before interpreting
missing series.

### Upgrade and rollback

Stop acquisition, drain and sync the owner and take a consistent offline
snapshot of the data directory. Upgrade every offline reader before
starting the new owner. Existing v1 blocks stay readable alongside CLB2
and convert during ordinary compaction. Keep historical `metrics/otlp-*`
intervals through expiry. Raw queries report a gap before cutover and
cannot reconstruct samples from interval totals.

Older binaries cannot read CLB2. To roll back, stop acquisition and the
owner, save the current store separately, and restore the entire pre-upgrade
snapshot offline. Account for writes since that snapshot before resuming.
Never edit format tags, reset the epoch or mix files from two snapshots.
