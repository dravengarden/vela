---
type: domain
status: accepted
description: Single-owner log, span and raw metric storage, recovery, indexing and retention.
---

# Log, span and raw metric storage

[Segment and block formats](segments.md) specifies the bytes of segments and raw metric blocks.

The [record identity contract](records.md) specifies file-local epoch markers. The owner commits a marker with the first record of each new epoch. Record ordinals exclude definitions and remain stable through compression.

### req-5v9k2h: Exclusive ownership and independent reads

Keep at most one idle zstd encoder and decoder per thread. Reset the frame,
parameters and dictionary before reuse, including after errors. A streaming
reader owns its live context until it finishes or is dropped. Reuse must
preserve frame boundaries, window and output limits, and corruption errors.

Only the writer or explicit ingestion/maintenance owns a stream's
`owner.lock`; a second owner is refused. Read-side scans work with the
owner running or absent and do not lock the stream.

- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::second_owner_is_refused_and_maintain_reports_busy`

### req-y4m7c2: Generation lifecycle

Each stream has `policy.json`, whose member `format` is 2, and numbered `active-<n>.jsonl` raw
generations (zero-padded generation numbers), with committed-length
sidecars (`.len`). Rotation on size, age or idleness (no record for
`seal_idle_seconds`, default 60, `0` disables, in a generation of at least
64 KiB; only between batches) seals a generation, reserving full peak bytes
and publishing immutable columnar `seg-<n>.col` (`VLC1`) and its version 9
`.idx.json` commit marker (preserving `EvidenceAccess`/ACLs via no-follow
writers, syncing payload, index, and parent directory in order) before
retiring raw input; retain raw on failure. `vela serve`'s `StreamManager`
periodically invokes idle sealing on open log and trace streams so idle
generations seal without waiting for offline `vela maintain`. Generation
identity comes from filenames rather than trusting the index's file field.
Readers select one verified representation per generation (`seg-<n>.col`
or active raw), never multiple; when raw and
`.col` coexist after a crash, retire or supersede raw only after full chunk
`CRC32C` and `raw_prefix_sha256` replacement validation (`req-6p2t8d`).
Indexless `.col` payloads without a proven committed raw copy or durable
pruning are preserved as unreadable with their generation reserved.

A stream that has any generation, index or `.blocks` file, or an `active.jsonl`,
needs a valid `policy.json` with `format: 2`. Without one, it is of another
format, also if `policy.json` is missing or damaged. A directory without such
files is a new stream, also after an interrupted creation: its owner replaces
`policy.json` atomically and syncs it and its directory before the first
generation. Configured policies always keep the member `format`.

Check the format with reads alone, before node identity, access, locks, policy
or recovery change anything. Every owner, also `vela maintain`, refuses a stream
of another format with an error that names it, and changes nothing in it. `vela
serve` checks all streams and the raw metrics of its data directory before it
opens any, and does not start if one is refused. A reader takes no record from
such a stream. If other streams of the source answer, coverage is incomplete
with the reason `unsupported format`, and if none does, the source is
unavailable with it.

- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::records_are_readable_before_and_after_compression_exactly_once`
- Verified-by: manual:Open streams and raw metrics of every older form, each alone and beside new ones, also with a pending seal. No byte changes, the server does not start and names them all, and answers are incomplete with the reason.
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::idle_generations_are_sealed`
- Verified-by: `test:rust/crates/vela-fs/src/tests/columnar.rs::recovery_completes_every_interrupted_seal`
- Verified-by: `test:rust/crates/vela-fs/src/tests/columnar.rs::raw_is_only_retired_for_an_equal_and_intact_payload`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::a_seal_that_does_not_hold_never_retires_its_raw_generation`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::a_generation_with_two_copies_is_read_once`

### req-8n5r3x: Committed prefix and durability

Read only the committed active prefix where length metadata is available;
current length sidecars alternate checksummed slots.
A torn or ambiguous length must not silently authorize extra data. When the
file is shorter than its newest length, read up to the older one and report the
loss. Appends
and their length updates are not fsynced per batch. Rotation syncs raw
data and length before compression; compressed payload and atomic metadata
publication use sync boundaries. Logical file-granularity consistency is
not transactional database durability: a sudden power loss can lose the
unsynced active tail, including acknowledged records.

For tracked log appends, order positions by generation and committed end
byte within a unique stream and writer epoch. Group pending syncs on a
bounded timer even when idle, and at rotation. Advance `synced_through`
only over a contiguous prefix after data, covering length metadata and
required directory entries are synced in that order. Preserve the proven
prefix through later length-slot reuse and generation replacement.
On any failed sync retain only proven progress and surface the error: a
stream that syncs every batch then fails the request as non-retryable, and a
shutdown does not report a clean drain. Accept nothing after the sync of a
shutdown.
Never compare across epochs. Change epoch on restart, rollback or stream
recreation to prevent reused offsets from confirming lost writes.

- Verified-by: manual:Inject data, length and directory sync faults and crash across slot reuse, idle flush and rotation.
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::len_sidecar_bounds_committed_prefix_and_prevents_reopen`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::grouped_sync_enforces_order_and_retains_proven_prefix_on_injected_faults`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::continuous_ingestion_does_not_starve_grouped_sync_deadline`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::reopen_unsynced_tail_syncs_before_slot_reuse_and_refuses_reuse_on_sync_fault`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::a_lost_tail_does_not_hide_what_was_synced_before`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::a_batch_that_was_not_synced_is_not_accepted`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::nothing_is_accepted_after_the_sync_of_closing`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::closing_waits_for_records_that_are_being_sent`
- Verified-by: `test:rust/crates/vela-server/src/store_manager.rs::records_that_were_not_synced_fail_the_request_for_good`

### req-3h6v9k: Segment indexes

Segment indexes have version 9 (`format: "vlc1"`). Metadata
contains generation filename, min/max effective timestamps, record/byte
counts, joint `(service, level, count)` summaries, ID/code presence,
`seal_id`, payload length, `raw_prefix_sha256`, `raw_prefix_len`,
`footer_sha256`, and a metadata checksum. Trust an index only when
its checksum matches, `seg-<n>.col` has the indexed generation name and
exact length, and reading the 16-byte header, 64-byte trailer, and
compressed footer from one open file confirms matching `seal_id`,
`generation`, `flags`, exact footer bounds, and `SHA-256(header ||
compressed_footer || trailer) == footer_sha256`; establishing trust reads
zero data chunks. Cache verified immutable footers
in a bounded process-wide LRU (`<= min(64 MiB, remaining available process
memory headroom)` after writer/queue/index/request reserves per `req-rm5h9d`,
`<= 16 MiB` per entry, charging retained and pinned in-flight bytes until
release, evicting or bypassing when headroom is insufficient). Validate all
identities on cache hit (`(path, len, seal_id, footer_sha256, dev, ino,
mtime, ctime)`) and evict on unlink/prune.
Validate stream directories per directory, refresh `.len`/`pruned.json`
independently, and retry discovery up to 3 times on races before reporting
a gap.
The health of a stream, which a server asks for every minute, keeps the time
bounds of a segment by the identities of its payload and index, and reads it
again only when one of them changes.

A segment or an index of another version is unreadable, and its generation
stays reserved. Indexes may eliminate impossible matches only when trusted; invalid or incomplete
filters must never silently exclude matches. Integrity mismatches in any
read chunk or frame are reported as unreadable.

- Verified-by: manual:Exceed filter budgets, corrupt header, metadata, trailer, footer and column chunks independently, and copy a same-length payload of another seal.
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::round15_full_digest_len_zero_recovery_corrupt_pruned_reopen_and_stats`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::round16_meta_integrity_mismatch_orphan_idx_and_duplicate_ledger_keys`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::a_same_length_payload_of_another_seal_is_not_trusted`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::health_reads_an_unchanged_segment_once`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::frames_without_a_content_checksum_are_unreadable`
- Verified-by: `test:rust/crates/vela-fs/src/tests/columnar.rs::trust_reads_no_chunk_and_verification_reads_all`
- Verified-by: `test:rust/crates/vela-fs/src/tests/columnar.rs::an_index_is_kept_until_one_of_its_files_changes`

### req-6p2t8d: Interrupted publication and recovery

Recover interrupted compression without double-reading or losing a valid
committed raw generation. Temporary files are not published generations;
recover/reconcile raw and compressed representations only with evidence
of a valid replacement. Preserve conflicting or unreadable data rather
than treating it as safely indexed. Restore file-local definitions on
reopening an active generation.

- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::recovery_handles_every_interrupted_compression_step`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::round17_recovery_preserves_conflicts_indexless_and_enforces_line_limit`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::sealing_never_replaces_a_segment_that_has_more`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::sealing_never_trusts_the_index_of_another_segment`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::a_segment_without_an_index_is_compared_with_its_raw_copy`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::an_unfinished_seal_is_compared_within_the_budget`

### req-7q4n8m: Retention and evidence gaps

Enforce age and byte policies by reclaiming eligible generations, not
individual rows. Default standalone stream policy is 72 hours retention,
one hour rotation, 8 MiB segments, 512 MiB capacity and zstd level 3;
server policy may differ. Never unlink a live active file as an evictable
sealed raw file. Persist the greatest pruned effective timestamp in
`pruned.json` before deleting retained evidence, so interrupted retention
does not resurrect expired data. A query extending into the pruned range
reports a coverage gap; unreadable watermark metadata is itself evidence
of incomplete input.

- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::interrupted_retention_does_not_resurrect_expired_data`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::retention_reads_an_unchanged_segment_only_once`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::sealed_raw_eviction_never_unlinks_live_active_file`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::query_reports_unreadable_and_retention_gaps_as_incomplete`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::the_watermark_of_a_pruned_raw_file_is_that_of_its_records`

See [storage ADR](../decisions/adr-0001-plain-file-storage.md) for the
durability trade-off.

### req-bv6c3w: On-demand verification and explicit compaction

`vela maintain --verify` reads every sealed segment (`VLC1` `seg-<n>.col`)
in full within the background read limit
and checks it against its index: seal binding, `VLC1` header/footer/trailer
SHA-256, every column chunk / frame content checksum, decoded lengths, and
exact record count. It needs no owner lock, runs while the owner is live,
reports each damaged generation, exits non-zero on damage without mutating
disk state, and is mutually exclusive with `--force-compact`. `vela serve`
does not reread sealed segments.

`vela maintain --force-compact` requires `--config` (or persisted validated
policy) for authoritative global/metric disk caps, resident limits, block
width, and lateness. It resolves `--dir`/`--data-dir` unambiguously to the
existing canonical `raw-metrics-v1` root (rejecting missing or mismatched
stores), preserves `EvidenceAccess`/ACLs, acquires `owner.lock` before any
mutation, computes available headroom first, seals active `WAL2`, and
promotes eligible open and closed L0 partitions (`>= 1` L0 input) into L1
in bounded slices until complete or explicitly deferred (never deleting
retained evidence when space is insufficient).

- Verified-by: `test:rust/crates/vela-fs/src/blocks/tests.rs::verify_reads_every_frame_and_records_nothing`
- Verified-by: `test:rust/crates/vela-cli/tests/blocks.rs::maintain_verify_reports_damage_while_the_owner_runs`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::a_leftover_checks_file_is_ignored`
- Verified-by: `test:rust/crates/vela-cli/tests/maintain.rs::force_compact_merges_the_store_of_a_configuration`
- Verified-by: `test:rust/crates/vela-cli/tests/maintain.rs::force_compact_refuses_other_and_missing_stores`

### req-kp7v2w: Kept streams and `vela.key` upsert semantics

Support sticky `keep: true` in stream `policy.json` (paired with
`retain_seconds = 0`) for permanent log and trace streams (such as evaluation
annotations and durable audit records). A kept stream is never evicted by age,
per-stream byte caps, or global disk-cap pressure (failing closed if an
existing stream's `policy.json` is unreadable during eviction), refuses new
writes with a clear disk-budget error when its byte cap or global cap would be
exceeded (deferring seal expansion rather than exceeding the cap), never falls
back to `_other` when stream slots are exhausted, and refuses downgrade from
`keep: true` back to `keep: false`.

Support append-only latest-wins upsert semantics for records carrying a string
attribute `attributes["vela.key"]` (up to 256 UTF-8 bytes, preserved with top
priority through diagnostic attribute budgets). Across all readers (`query`,
`agg`, `records`, `plan`, `replay`, and `sql`), when multiple records share the
same `vela.key`, only the newest record by physical write order `(file_order,
line)` is visible — even when a newer correction carries an earlier event
timestamp. Streams without `vela.key` take an O(1) negative check via `VLC1`
segment footers and bounded raw active-file scans so zero deduplication
overhead is added to ordinary streams.

The cost of a query follows what it reads, the keys of the active file and the number
of superseded records, not the number of keys in the stream. For this, the owner keeps
in `keys/`, for the sealed segments, which records a later one replaces and where the
last record of each key is. It extends these files after each seal, with bounded
memory, and never rewrites all of them for one seal. They are derived data:

- They name the exact segments that they cover. Where they are missing, stale, damaged or
  of another version, readers read all keys instead, or report `partial` coverage.
- A key that is found by a part of its hash is compared as a whole.
- For a time `as_of`, a record that only a later received one replaces is current.
- An unreadable segment can replace any older record. No older record with a key is
  shown then, and coverage is `partial`. If its index does not fit, none of its own
  records is shown either, as the damage can be in the name of a field.
- A crash between any two writes leaves files that readers can use, and the next
  owner goes on from there. Readers never write.

A stream with keys that is not kept loses its generations in their order, so that an
older record never comes back.

- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::kept_stream_never_evicts_and_refuses_when_full`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::vela_key_latest_wins_across_all_readers_and_segments`
- Verified-by: `test:rust/crates/vela-query/src/keys.rs::every_reader_finds_the_current_records`
- Verified-by: `test:rust/crates/vela-fs/src/keys/tests.rs::every_interrupted_write_leaves_what_readers_can_use`
- Verified-by: `test:rust/crates/vela-fs/src/keys/tests.rs::readers_use_the_files_of_the_owner_only_if_they_fit`
- Verified-by: `test:rust/crates/vela-fs/src/keys/tests.rs::readers_agree_while_the_owner_writes`
- Verified-by: `test:rust/crates/vela-fs/src/keys/tests.rs::keys_with_the_same_prefix_are_told_apart`
- Verified-by: `test:rust/crates/vela-fs/src/keys/tests.rs::any_damage_of_a_file_is_noticed`
- Verified-by: `test:rust/crates/vela-fs/src/keys/tests.rs::a_damaged_name_does_not_make_an_old_record_current`
- Verified-by: `test:rust/crates/vela-core/src/diagnostics/budget.rs::vela_key_survives_diagnostic_attribute_budget_eviction`
- Verified-by: `test:rust/crates/vela-server/src/store_manager.rs::kept_stream_config_validation_and_downgrade_refused`
- Verified-by: `test:rust/crates/vela-server/src/store_manager.rs::kept_stream_never_falls_back_to_other_and_refuses_when_budget_full`
- Verified-by: `test:rust/crates/vela-server/src/store_manager.rs::kept_stream_survives_global_cap_pressure_while_evictable_stream_evicts`
