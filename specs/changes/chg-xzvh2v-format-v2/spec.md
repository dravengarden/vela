# One storage format: VLC1 version 2 without the readers of older ones

## Context

Vela writes one format for sealed logs and traces (`VLC1`, index version 8)
and one for raw metrics (`CLB3`, `WAL2`), but reads six more: segment indexes
of versions 5, 6 and 7 with `seg-<n>.jsonl.zst`, `seg-<n>.blocks` and two
kinds of Bloom filters, `CLB2` blocks, and the first JSON blocks and WAL of
raw metrics. Every query, retention and recovery path carries branches for
them. The owner has decided that old data needs no compatibility.

Without that constraint, the format can also change where measurements show a
gain. All numbers are of `bench/sota` at its default scale (about a million
records for each kind), on commit `90d5fd6`:

| Measurement | Now |
|---|---|
| Ingest CPU s per 1M: struct, loghub, traces | 18.2, 2.9, 15.8 |
| Bytes per record: struct, loghub, traces | 68.7, 7.8, 69.8 |
| `struct.error_group_topk`, CPU ms | 75 |
| of which decompression and checksums | about half |

- **Filter keys.** Each key is a SHA-256, and the writer keeps the bytes of
  every distinct value, word and id of a block until it has them all. With a
  multiplicative 64-bit hash that is also the key in memory, a prototype
  needs 13 % less CPU time for traces, 7 % less for struct and 4 % less for
  loghub. The size stays within 1 %.
- **Bodies of errors.** The most frequent errors of struct are found by
  reading 15.1 MB of bodies, although those of errors take 0.14 MB if they are
  compressed on their own. All columns together then change by less than 0.1 %
  in traces and loghub, and at most 1 % in struct.

## Options & Trade-offs

1. **Groups of 128 to 512 rows that decode alone**, so that looking up a trace
   reads few rows. *Rejected by measurement.* If each group is compressed
   alone, columns grow as follows, and a lookup takes 4.3 ms already:

   | Rows in a group | struct | loghub | traces |
   |---|---|---|---|
   | 1,024 | +8 % | +39 % | +9 % |
   | 512 | +15 % | +62 % | +20 % |
   | 256 | +27 % | +104 % | +37 % |

2. **Layouts of scrapes that metric series share.** *Not now.* Metrics take
   1.31 bytes for each sample. The dataset is mostly random jitter, whose
   entropy is above the 1.0 that was once the target, so there is little left
   to share. It would be a third kind of block for a few percent.
3. **A hash with a random seed for each segment.** *Rejected.* A query would
   have to hash what it looks for again for each segment. Nobody can hide
   records by choosing values whose keys are equal: that only adds false
   positives, which cost time and never an answer.
4. **Read new stores that still have old files beside the new ones.**
   *Rejected.* Files that cannot be decoded would need rules of their own in
   recovery, numbering, sequence accounting, merges, snapshots, pins, retention
   and disk limits. Each is a chance to lose or to hide a record.
5. **Keep the old readers in a separate tool** that converts old stores.
   *Rejected*, as nobody needs the data.

## Decision & Invariants

1. `VLC1` gets version 2, the index of a segment version 9, `policy.json` the
   member `format: 2`, and the manifest of raw metrics version 2. `CLB3` and
   `WAL2` keep their bytes. Nothing else is read.
2. **A store has one format.** It is checked before anything in it is read or
   changed. An owner does not open a store of another format, and leaves every
   byte of it as it is. `vela serve` checks all stores of its data directory
   first, and does not start if one is of another format. Its message names
   each directory to move away. A query takes nothing from such a store and
   says so: coverage is incomplete with the reason `unsupported format`.
3. Filter keys use the hash that req-bk7x2m defines. It only has integer
   operations on little-endian words, so every platform gives the same keys,
   which golden vectors prove. SHA-256 and CRC32C still protect all content.
4. A hash never decides that two values are equal where that could hide one.
   Filters can hold hashes alone, as a collision there makes a block a candidate
   and never excludes it. The words of a value are left out only if its bytes
   are those of an earlier value whose words were added.
5. Keys in memory are hashed again with a random state, and a value that has
   the key of another one is not remembered. So chosen values cannot make the
   writer slow.
6. Bodies are in two columns, of records with a `severity_number` of 17 or more
   and of all others. A small column of its own says for each row which of them
   has its body, or that it has none. A query decides which rows it needs by the
   level that it computes, as before, and then reads the columns that these rows
   are in. So the split can never change an answer, whatever the number and the
   text of a severity say.
7. Dictionary codes of both columns are made distinct, and codes of equal texts
   are united, before anything is grouped or compared by them.
8. The order of records, their positions and their lines stay as they are.

**Not in scope:** rows in the form that was used before records (req-v8d2j4),
which are input of file sources and not a storage format.

## Migration / Compatibility

There is none. **Logs, traces and raw metrics that were stored before this change
can no longer be read by Vela**, also those that are columnar already.

- Nothing deletes them. To upgrade, stop the server, move its data directory
  away or delete it, and start the new version, which begins with an empty one.
  A server that is upgraded without this step does not start.
- A binary from before this change still reads the directory that was moved
  away. **It must never be started with a new one**: it ignores the format, so it
  could write old segments there. The new version would then refuse the stream.
- The change itself deploys nothing. Each deployment needs its own approval, and
  so does deleting the data of one.

Order of work, each step with all gates green: (1) the check of the format, and
the removal of the old readers, the feature `legacy-writer` and their tests,
where tests of a property that still holds are moved to the new form first;
(2) the new keys; (3) the two columns of bodies; (4) documentation and the
benchmark.

## Delta


### MODIFIED req-3h6v9k @ sha256:153631ba7488: Segment indexes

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

A segment or an index of another version is unreadable, and its generation
stays reserved. Indexes may eliminate impossible matches only when trusted; invalid or incomplete
filters must never silently exclude matches. Integrity mismatches in any
read chunk or frame are reported as unreadable.

- Verified-by: manual:Exceed filter budgets, corrupt header, metadata, trailer, footer and column chunks independently, and copy a same-length payload of another seal.
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::round15_full_digest_len_zero_recovery_corrupt_pruned_reopen_and_stats`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::round16_meta_integrity_mismatch_orphan_idx_and_duplicate_ledger_keys`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::a_same_length_payload_of_another_seal_is_not_trusted`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::frames_without_a_content_checksum_are_unreadable`
- Verified-by: `test:rust/crates/vela-fs/src/tests/columnar.rs::trust_reads_no_chunk_and_verification_reads_all`
- Verified-by: `test:rust/crates/vela-fs/src/tests/columnar.rs::an_index_is_kept_until_one_of_its_files_changes`

### MODIFIED req-bk7x2m @ sha256:ab577b025bcd: Columnar segment format (`VLC1`) and block indexing

Seal new generations into single-file immutable columnar segments
`seg-<n>.col` (`VLC1`, version 2) using little-endian fixed ints, shortest
LEB128 varints, and explicit codec tags, partitioned into row-group blocks
(target 4,096–8,192 rows, `<= 16 MiB` decoded per block, allowing short
final, byte-limited, single oversized record up to `MAX_RECORD_LINE_BYTES`,
and empty/definition-only generations). Enforce hard footer/decoder caps
(`footer_compressed_len <= 16 MiB`, `footer_decoded_len <= 32 MiB`, zstd
window `<= 1 MiB`, `block_count <= 65_536`, dictionary expansion `<= 16 MiB`,
filter scratch `<= 8 MiB`, checked count/length `<= remaining_bytes` and
cumulative memory admission before every `Vec` allocation, non-overlapping
contiguous chunk coverage `[16 .. footer_offset)`) BEFORE allocation or
decompression, and verify each touched column chunk's decoded `CRC32C`
against its footer entry.

Preserve 100% lossless `LogRecord` and committed `Position` fidelity:
persist epoch marker runs, committed `(start_byte, end_byte)` line bounds,
definition bindings, source-time presence/explicit-zero flags, `severity_number`,
`severity_text`, `flags`, dropped counts, redaction provenance, exact
`f64` `duration_ms`, raw binary + string-fallback `trace_id`/`span_id`/
`parent_span_id`, deterministic bit-exact CLP template splitting (UTF-8
string bodies only, with raw fallback), top-K (`<= 64`) typed attribute
columns + compact overflow column, and mandatory `residual_json` whenever
typed reconstruction would differ from the canonical stored record.

Store per-block joint `(service_id, level, count)` tuples, conservative
`Option<f64>` `max_duration_ms`, bounded complete logical-path presence
metadata (with `key_directory_overflow` disabling absence pruning),
`over_budget_keys`, and `has_noncanonical_id` flags. Build versioned
pure-Rust `BinaryFuse8` (`v2`: `seed: u64`, `segment_length/count/count_length: u32`,
`V`-prefixed fingerprints, the keys below + SplitMix64 3-wise Graf &
Lemire probe, post-build self-check, golden vectors; omit on failure) using the shared `v2` ASCII-folded alphanumeric (`[0-9a-z]`)
trigram+word tokenizer for text, domain-tagged canonical/string IDs, and
reachable `(path, value)` pairs (dropping highest-cardinality keys first
under size caps). Propagate any omitted/over-budget block key to segment-level
unknown state so neither segment nor block filters ever false-negative prune.

Let `mix(a, b)` be the XOR of both halves of the 128-bit product `a * b`, and
`P0 = 0xa0761d6478bd642f`, `P1 = 0xe7037ed1a0b428db`, `P2 = 0x8ebc6af09c88c6e3`.
`hash(seed, bytes)` starts with `h = seed ^ P0`. While more than 16 bytes
follow position `i`, which starts at 0, set `h = mix(u64(i) ^ P1, u64(i + 8) ^ h)`
and advance `i` by 16. Let `n` be the length, and `(a, b)` be: `(u64(n - 16), u64(n - 8))`
from 16 bytes on; `(u64(0), u64(n - 8))` from 8 on; `(u32(0), u32(n - 4))` from 4
on; else `(byte(0) << 16 | byte(n / 2) << 8 | byte(n - 1), 0)`, or zeros without
bytes. The result is `mix(P1 ^ n, mix(a ^ P1, b ^ h) ^ P2)`. Words are
little-endian. The key of an id, code, word or trigram is `hash(domain, bytes)`,
and that of a pair is `hash(hash(4, path), value)`, where the domains are 0 for trace
ids, 1 for span ids, 2 for trigrams, 3 for words and 5 for codes. Tables of keys in
memory hash them again with a random state. Leave out the
tokens of a value only if its bytes are equal to those of an earlier one whose
tokens were added: a number or a nested value can have the same bytes, but no search
finds it. Do not remember a value that has the key of another one.

Store bodies in two columns: those of records with `severity_number >= 17`, and
all others. A column of its own has for each row whether it has no body, or in
which of the two it is; an explicit null is a body. Leave out a column without
any row. A reader finds a body only by this column, whatever the level of the
record is, and reads a column of bodies only if a row that it needs is in it.
Give the dictionary codes of both one common meaning before grouping by them.

- Verified-by: `test:rust/crates/vela-fs/src/blocks/tests.rs::every_block_decodes_alone_with_its_own_definitions`
- Verified-by: `test:rust/crates/vela-fs/src/blocks/tests.rs::a_search_text_can_start_and_end_within_words`
- Verified-by: `test:rust/crates/vela-fs/src/blocks/tests.rs::no_damage_to_the_index_changes_an_answer_or_panics`
- Verified-by: `test:rust/crates/vela-fs/src/blocks/tests.rs::without_room_a_segment_is_sealed_without_an_index`
- Verified-by: `test:rust/crates/vela-fs/src/blocks/tests.rs::value_filters_never_exclude_a_matching_block`
- Verified-by: `test:rust/crates/vela-fs/src/blocks/tests.rs::nested_and_typed_values_are_reachable_by_equality`
- Verified-by: `test:rust/crates/vela-fs/src/blocks/tests.rs::keys_over_budget_are_marked_and_never_pruned`
- Verified-by: `test:rust/crates/vela-fs/src/blocks/tests.rs::value_filters_are_dropped_before_the_index_is_omitted`
- Verified-by: `test:rust/crates/vela-fs/src/col/shred.rs::any_lines_come_back_as_they_were`
- Verified-by: `test:rust/crates/vela-fs/src/tests/columnar.rs::no_footer_makes_a_reader_panic`
- Verified-by: `test:rust/crates/vela-fs/src/col/fuse.rs::golden_vectors`
- Verified-by: `test:rust/crates/vela-fs/src/col/token.rs::no_part_of_a_text_is_missed`

### MODIFIED req-p2b004 @ sha256:39820a4f7d2d: Compact raw metric block wire format

Within `raw-metrics-v1/`, the manifest has `version: 2`. Refuse a manifest of another version before reading or changing anything else. Immutable blocks have the frame `format` `3` (`CLB3`), and active WAL segments use `WAL2` framing. Reject a manifest with a frame of any other format. Require offset zero and `level` in `0..=2`. Reject inconsistent magic. Keep the frame limits; `len` is exact file length and `decoded` sums raw group and footer sizes. Check all arithmetic before seeking, allocating or converting to host sizes.

Use little-endian fixed integers, shortest unsigned LEB128 `V`, ZigZag `i64` as `S`, `V`-prefixed variable bytes/lists, UTF-8 strings, one-byte tags/booleans, 32-byte SHA-256 digests, and raw IEEE binary64 bits. Reject overflow, noncanonical encodings, unknown tags, trailing data and inconsistent lengths.

1. **Envelope & trailer**: Write 8-byte header (`CLB3`, level byte, three zero bytes), contiguous zstd-compressed groups (each one independent zstd frame, `<= 1 MiB` window), compressed footer, and fixed 24-byte trailer (`footer_offset`, `compressed_bytes`, `decoded_bytes`). Manifest `digest` is SHA-256 over header, compressed footer, and trailer; pin exact `first`, `last`, `min_ns`, `max_ns`, and unique `count` in the checksummed manifest.
2. **Footer, postings & directory**: Write the footer in this order: (five extrema as `V`, sorted distinct `Series` dictionary assigning dense `u32` IDs, SHA-256 domain-tagged label postings with delta-varint IDs, contiguous group directory with per-group SHA-256 and ID/time extrema, and sorted disjoint sequence runs).
3. **Columnar groups**: Target 256 KiB decoded groups (split at row boundaries before 512 KiB, allowing single oversized rows within 32 MiB) and 1,024–4,096 sample chunks per series. Each group begins with a delta-varint **shared batch table** `[(seq_base, received_ns, common_event_ns)]` capturing ingest batch headers shared across series. Each chunk encodes `V` series ID, `V` positive row count, metadata mode (referencing shared batch `(batch_id, slot)` + `event_ns` offset with 0-offset fast path, or direct DoD fallback for unbatched rows — reconstructing exact `sequence`, `event_ns`, and `received_ns` bit-for-bit), constant-flag fast paths for `start_ns`, `explicit_time`, and `flags`, and one value codec tag:
   - `Tag 0` Constant (`Stale`, `Int`, or bit-identical `Double`);
   - `Tag 1` Integer 2nd-order DoD (wrapping `i64` second differences);
   - `Tag 2` **Decimal 2nd-order DoD** (`scale = 10^k` for `k in 0..=9` using 2nd-order ZigZag differences on scaled `i64`, selected only when `(n as f64 / factor).to_bits() == bits` holds bit-for-bit for every row including `-0.0`);
   - `Tag 3` **Bit-level Gorilla/Chimp XOR** packing leading/trailing zero runs for arbitrary non-decimal IEEE-754 doubles (preserving exact NaN payloads and `-0.0`);
   - `Tag 4` Histograms (preserving explicit/exponential schemas, bounds, zero thresholds, and exact bucket counts, with delta-encoded monotonic counts where smaller).

- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::golden_histogram_payloads_preserve_nan_and_signed_zero`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::exact_columns_flags_predictors_and_decimal`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::corrupt_group_trailer_header_and_reauthenticated_footer`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::manifest_rejects_invalid_format_level_and_offsets`

### MODIFIED req-bv6c3w @ sha256:d4834250df37: On-demand verification and explicit compaction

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

### MODIFIED req-p2b001 @ sha256:16ebe7d81fb8: Durable sample publication and retention

Identify series by canonical resource, scope, metric name, unit, point labels, kind, monotonicity and temporality. Intern admitted series in a bounded in-memory table by canonical identity so repeated samples avoid per-sample JSON serialization and SHA-256. Reserve memory and cardinality before interning labels or extending heads, indexes or overlap buffers. Charge the definition of a known series once for each WAL that needs it, not for each of its rows. Reject excess raw series with durable loss accounting; never merge into `__overflow__`. Bound samples older than the newest of their series by the late window, and bound samples overlapping sealed blocks by bytes and count per partition until the next seal. Samples out of order only within the WAL sort on seal and are not overlap. Reject excess with a reason. Sort by event time then write sequence and keep timestamp ties distinct.

Append self-framed CRC32C binary `WAL2` records (preallocated via `fallocate` where supported) with strictly increasing store-wide write sequences, writing each new `SeriesDef` strictly before any sample frame referencing it. Persist the high-water mark through restart and pruning. Honor configurable `[signals.metrics].sync_interval` (default `"1s"` grouped `fdatasync`, `"0s"` strict per-batch sync; overridable per stream, awaiting the strictest durability class in a mixed request). Under grouped sync, WAL frames become visible on write and update the manifest only on block seal, compaction, pruning, or clean shutdown; unclean recovery scans active `WAL2` frames forward by CRC32C, ignores uncommitted torn tails, and records a durable `power_loss_gap` for any lost acknowledged range. Use `CLB3` (req-p2b004) for immutable blocks. Never infer commitment from file size.

Only the owner schedules maintenance. Seal bounded in-memory head buffers or committed WAL at threshold or partition rollover into L0 by event partition without reading historical blocks. Keep manifest `width_ns` fixed at 1–2 hours for admission, late accounting and L1 over half-open Unix epoch windows. Schedule L1 when eight L0 inputs accumulate or a partition ends with pending L0 data, merging all seals and existing L1 into one L1 (promoting a lone closed seal too; and splitting crossing inputs atomically). Once a UTC day ends plus configured lateness, combine its L1 data into one 24-hour L2, splitting non-dividing L1 windows at midnight and forcing straddling partitions before closing the day; include existing L2 when late/backfilled rows reopen a day. Drain eligible work oldest first in bounded slices between WAL commits. Prune whole blocks by actual max event time below cutoff or oldest first under byte pressure (allowing < 1 extra day at the age boundary for daily blocks). Record exact unique losses and bounds once even across overlap.

Stream sorted cursors with a bounded fan-in heap, remap IDs by canonical identity, spill sorted runs of as few rows as possible when needed, and stream footer construction within combined resident memory and global/metric byte caps (preserving WAL headroom; never exceeding 4 MiB per manifest). On insufficient space or memory discard unpublished work and defer with a reason. Preserve epoch, high water, loss and pruning ledgers, ties and stale markers; collapse only identical sequence copies and abort on conflict or corruption. Fsync staged outputs, rename to fresh immutable names, sync the parent, then write, fsync, rename and directory-sync the versioned manifest; fsync temporary `CURRENT`, atomically replace `CURRENT` and sync its parent before `reclaim()` removes superseded files. Recheck pinned generation before publication, stop mutation on uncertain publication until recovery validates `CURRENT`, and clean orphans only after validation.

- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::restart_at_each_publication_operation`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::threshold_spill_daily_reopen_and_prune`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::force_straddling_partition_then_split_at_midnight`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::promotion_yields_across_wal_commits_and_restart`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::promotions_back_off_without_blocking_or_rebuilding_on_append`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::interrupted_wal_manifest_seal_and_reclamation_preserve_prefix`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::compaction_faults_preserve_late_sequence_ledger`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::pruning_publishes_gaps_and_never_reuses_sequences`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::bounded_admission_and_recovery_do_not_fold_identities`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::in_order_seals_keep_disjoint_blocks_immutable`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::reordering_within_the_wal_is_not_overlap`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::unset_overlap_bounds_fit_the_resident_budget`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::a_failed_seal_keeps_the_proof_of_its_sync`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::unsynced_frames_are_written_again_after_a_failed_sync`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::a_shorter_file_is_a_gap_however_often_recovery_fails`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::rows_share_the_definition_of_their_series`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::many_seals_merge_in_the_memory_there_is`

### MODIFIED req-p2b002 @ sha256:d7b7934472aa: Lock-free raw snapshot

Pin one manifest and open its blocks (`CLB3`) and the active `WAL2` prefix without a writer or lock. Retry discovery as a unit within a finite budget on reclamation races. Validate lengths, checksums (SHA-256 for blocks, CRC32C per `WAL2` frame) and index integrity before trusting exclusions. Return each retained committed sequence once across WAL and block overlap. Conflicting copies, missing ranges, short reads, corruption, pruning, and `power_loss_gap` entries yield explicit gaps; if no snapshot answers, report unavailable. Use bounded `pread` first; correctness must never require `mmap`, and only `performance` may use mappings where truncation-induced `SIGBUS` is precluded. Record an interval-to-raw `cutover_ns` gap (`raw history before cutover unavailable`) only when legacy interval metrics actually preceded raw storage; a freshly initialized raw-only store with no legacy interval history does not fabricate cutover gaps for backfilled historical timestamps.

Push safe necessary equalities on `metric_name`, `service` and exact labels from each `MetricPlanV1` selector, CLI read and diagnostic into storage, including lookback and offset windows. Intersect postings within conjunctions and union alternatives, keeping candidates when missing labels can match or negation/regex prevents exact lookup; check actual dictionary identities and reapply full predicates to rows.

For each `CLB3` file check regular file size against manifest, bound trailer ranges then pread header, trailer and footer. Verify digest before bounded decompression and validate directory, postings and runs before any exclusion. Stream large indexes in bounded passes and read only groups whose ID and event ranges intersect candidates, except for overlap verification. Verify every touched group SHA-256 before decoding, and check decoded lengths, order, counts, IDs, sequence membership and extrema before emitting. Reject a sequence that a pass meets twice. Validate active `WAL2` frames via CRC32C. No selective result certifies untouched payloads; full scans verify every group and reconstruct runs. Report mismatch, short read or corruption as a bounded gap with reason and source, never an empty complete answer.

Merge authenticated run streams and WAL intervals across the entire snapshot including excluded times. Count skipped groups via authenticated counts reconciled to block runs. Count each sequence once and require union size equal to `retained = high - pruned - damaged` with all IDs in `1..=high`. For actual intersections decode all potentially contributing groups, compare canonical records bitwise per repeated sequence before filtering, and suppress conflicts with explicit gaps. Bound overlap state in passes and charge index, I/O, decoding, deduplication, evaluation and output against plan limits in both profiles; report exhaustion as incomplete. Preserve coverage, reasons, sources tried, privacy defaults and exits 0 complete, 3 partial or unverified, 1 unavailable and 2 usage.

- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::daily_time_admission_reads_only_intersecting_groups`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::interleaved_index_passes_preserve_group_exclusions`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::repeated_block_fingerprints_cross_batch_boundary`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::corrupt_group_trailer_header_and_reauthenticated_footer`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::raw_metric_cli_diagnostics_plans_and_privacy`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::concurrent_readers_only_observe_committed_prefixes`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::damage_tails_and_unpublished_files_are_not_commit_proof`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::identical_overlap_conflict_and_missing_ranges`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::samples_the_manifest_had_as_durable_are_missed`

### MODIFIED req-m5h8z2 @ sha256:cc2305641377: Row predicates

Apply inclusive effective-time bounds, minimum severity, service (optional
systemd .service suffix is equivalent), exact code, case-insensitive ASCII
substring in message/code/string fields, and field equality (string value
or serialized JSON). Combine simple predicates and any Boolean filter
conjunctively.

For `--contains`, both writer and reader use the unified `v2` ASCII-folded
alphanumeric (`[0-9a-z]`) tokenizer over every decoded searchable value,
probing only necessary overlapping 3-byte fragments and delimited whole
runs. On `VLC1` segments, trusted `BinaryFuse8` filters, column dicts, and
zone maps may exclude impossible blocks; for CLP template bodies, a literal
match in the template short-circuits positively, while templates with
variables are never skipped negatively unless the block's trusted `v2`
trigram filter excludes the needle (otherwise evaluating candidate rows on
ASCII-folded reconstructed text or an equivalent cross-boundary
literal+variable matcher with `memchr::memmem`). Prune on logical attribute
equality ONLY when the complete logical-path directory
(`!key_directory_overflow`, respecting resource/structural precedence)
proves absence, when `!over_budget` and the trusted filter excludes the
value, or via a physical column dict/zone-map ONLY when proven the sole
exhaustive reachable source of that logical path in the block (or when all
reachable sources are jointly checked); disable negative ID probes whenever
`has_noncanonical_id` or application `span_id` fallback applies. Scan candidates normally on
positives, short/unsupported needles, omitted/unknown filters and raw generations, preserving corruption reporting, suffix order,
coverage, and compute-limit charges.

- Verified-by: manual:Compare optimized and forced scans across VLC1 and raw generations for mixed alphanumeric infixes, CLP variable matches, nested/logical paths, noncanonical/attribute IDs, JSON escapes, Unicode, and BinaryFuse8 false positives.
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::service_filter_matches_the_same_records_before_and_after_compression`
- Verified-by: `test:rust/crates/vela-core/src/lib.rs::rfc3339_and_service_matching_work`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::attribute_equality_matches_full_scan_with_and_without_value_filters`
- Verified-by: `test:rust/crates/vela-cli/tests/blocks.rs::absent_attribute_values_prune_every_block`
- Verified-by: `test:rust/crates/vela-cli/tests/columns.rs::plans_on_columns_equal_plans_on_lines`


### MODIFIED req-c7m6t9 @ sha256:ac87f85a8f98: Tiered zero-alloc execution, shared dispatch, and equivalence

Physical execution separates Tier 0 index/metadata/Binary-Fuse pruning,
Tier 1 specialized typed predicates and vectorized `VLC1` columnar scans,
and Tier 2 compact slot-based register VM execution over reusable projected
`RowSlots` without constructing legacy `Row` or full `serde_json::Value`
trees for unreferenced fields:

- Warm scalar predicate evaluation performs zero heap allocations.
- On `VLC1` segments, read only columns referenced by the plan, evaluate
  predicates into selection vectors, and use per-block dense dict-code
  `GROUP BY` counters ONLY when `Engine::mergeable()`, predicates depend
  solely on pushed columns, all selected rows in the block share an
  identical window membership bitmap AND `Engine::ignores_time()` holds,
  grouping keys preserve exact missing/invalid semantics, and reducers are
  associative; otherwise feed ordered projected `RowSlots` preserving
  global group admission and overflow accounting.
- Share `max_threads` among the files of all streams of a data directory, and
  merge partial states in the order of streams, generations and blocks. The
  answer and its gaps do not depend on the number of threads.
- Drop a row in a column before its projection only if the predicate rejects it
  for a valid value of the only field that can be missing or invalid, so that
  no count of missing, invalid, unknown or excluded rows changes.
- For pure `MetricPlanV1` `sum|count|avg|min|max` over `rate|increase|*_over_time`
  of a single `select` node (excluding subqueries, binary joins, histograms,
  and classic `le`-labeled counter buckets), fuse evaluation in bounded
  step batches in series-major order: verify post-rollup nameless label
  uniqueness (`METRIC_DUPLICATE`), preserve canonical reduction order,
  pre-admit accumulator memory, collect per-step evidence (including empty
  windows) and `[compute.limits]` charges, and emit only completed prefix
  steps (with `compute_budget_exceeded` on exhaustion) while preserving
  exact `req-p2e002` semantics.
- Live `vela serve` compiles active rules into a shared dispatch graph that
  extracts overlapping fields, evaluates shared predicates, and updates
  equivalent reductions once per record.
- Optimized execution must match reference execution on results, ordering,
  truncation, and coverage (`optimized_scan == reference_scan`), reporting
  every damaged read chunk/frame while trusting indexes without
  reading data chunks/frames.

- Verified-by: `test:rust/crates/vela-cel/tests/alloc.rs::both_tiers_are_allocation_free`
- Verified-by: `test:rust/crates/vela-cli/tests/live_alloc.rs::warmed_live_dispatch_does_not_allocate`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::projection_escapes_and_file_local_definitions`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::catalog_ranges_cohorts_and_parallel_differential`
- Verified-by: `test:rust/crates/vela-fs/src/prefilter.rs::skipped_lines_never_match`
- Verified-by: `test:rust/crates/vela-cli/tests/columns.rs::plans_on_columns_equal_plans_on_lines`
- Verified-by: `test:rust/crates/vela-cli/tests/columns.rs::streams_give_the_same_with_any_number_of_threads`


### MODIFIED req-y4m7c2 @ sha256:04924a71dfc3: Generation lifecycle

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

### MODIFIED req-e1d002 @ sha256:cd159f48f0de: Pre-drop low-cardinality span RED metrics

When `signals.traces.red_metrics.enabled` is true, aggregate valid incoming
OTLP spans asynchronously before `errors_slow` policy drops into
`raw-metrics-v1` metrics under canonical synthetic identity
`resource = { "service.name": <service> }` and
`scope = { "name": "vela.span_red", "version": "1" }`. Emit monotonic
`Cumulative` `Sum` (`i64`) `vela_span_calls_total` and `Cumulative` explicit
`Histogram` `vela_span_duration_seconds` with fixed bucket bounds
`[0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0]` seconds,
anchored to collector process start time and flushed on a monotonic bounded
interval (default `15 s`) and graceful shutdown. Restrict labels strictly to
`{service, span_name, kind, status}`; never admit `trace_id`,
`vela.error.group`, `user.id`, raw URLs, or `exception.message` as metric
labels. Count both metric identities (2 series per tuple), reserve overflow
capacity (`span_name = "__other__"` across bounded `(kind, status)` pairs)
before admitting ordinary tuples, enforce per-service (default `2,000`),
global series (`16,000`), global service (`64`, folding excess to
`service = "__other__"`), and accumulator RAM (≤ 4 MiB, including at most one
recent failing `[u8; 16]` `trace_id` exemplar per admitted failing tuple) caps
prior to allocation. Record overflow drops and flush failures in `/stats` and
the raw-metrics loss ledger without altering `/v1/traces` HTTP acknowledgment.

- Verified-by: `test:rust/crates/vela-server/src/red.rs::red_preserves_http_operations_and_folds_raw_urls`
- Verified-by: `test:rust/crates/vela-server/src/red.rs::red_storm_reserves_pairs_and_bounds_services_and_exemplars`
- Verified-by: `test:rust/crates/vela-server/src/red.rs::red_rate_and_histogram_quantile_across_reset`
- Verified-by: `test:rust/crates/vela-server/src/server.rs::red_timer_overflow_ack_and_shutdown_flush`
- Verified-by: `test:rust/crates/vela-server/src/store_manager.rs::red_pre_drop_raw_identity_monotonic_restart_and_fault`

### MODIFIED req-e1d003 @ sha256:a022dd5c4fdd: Offline error diagnostics CLI and AI incident packets

Provide lock-free offline subcommands `vela errors top`,
`vela errors show <group>`, and
`vela errors compare --release <A> --against <B>` operating directly over
LogFs streams (and optional RED series when available) without creating a
persistent issue-tracker state machine. Enforce bounded admission (`1,024`
distinct groups in deterministic scan order, `32` distinct releases per group),
continue counting admitted groups after the cap, and emit `omitted_groups`,
`omitted_records`, and `coverage: "partial"` (CLI exit `3`) with explicit
admission reasons whenever any group or release is omitted. `vela errors show`
emits a versioned, bounded JSON incident packet (`contracts/`) containing group
summary, release distribution, `first_observed` / `first_observed_release`
(scoped explicitly to retained history), a scrubbed representative exception
with bounded frames and breadcrumbs, correlated trace timeline and surrounding
same-trace logs, optional RED baseline delta, untrusted-telemetry framing
metadata, and orthogonal `coverage` and `trace_completeness` fields.

- Verified-by: `test:rust/crates/vela-cli/src/errors.rs::representative_bounds_versioned_frames_and_recent_breadcrumbs`
- Verified-by: `test:rust/crates/vela-cli/tests/errors.rs::top_and_show_validate_schema_and_scrub_correlated_evidence`
- Verified-by: `test:rust/crates/vela-cli/tests/errors.rs::storm_admission_keeps_counting_and_exits_partial`
- Verified-by: `test:rust/crates/vela-cli/tests/errors.rs::compare_retained_release_counts_and_top_limit`
- Verified-by: `test:rust/crates/vela-cli/tests/errors.rs::unavailable_and_usage_exits`
- Verified-by: `test:rust/crates/vela-cli/tests/errors.rs::show_reads_raw_red_rate_ratio_and_latency_deltas`
- Verified-by: `test:rust/crates/vela-cli/tests/errors.rs::show_first_error_after_observation_preserves_scan_and_ratio_jump`
- Verified-by: `test:rust/crates/vela-cli/tests/errors.rs::show_red_loss_and_silence_are_local_to_enrichment`
- Verified-by: `test:rust/crates/vela-cli/tests/errors.rs::mixed_sources_fallback_counts_once_and_correlates_only_the_winner`


### MODIFIED req-p2m6x8 @ sha256:2b09fce4498d: Fallback

Try sources in chain order until one returns records; an empty successful
answer does not stop fallback. A complete fallback can remain complete
after an earlier unavailable/error source, but preserve the failed attempt
and reason. Earlier successful empty answers that were partial or
truncated degrade the selected answer to at least partial. If every
successful answer is empty, use the weakest coverage among those answers;
if none answers, report unavailable.
An answer of a later source stays incomplete, with the reason, if an earlier one
has a store of an unsupported format. This also holds for `vela errors`.

- Verified-by: `test:rust/crates/vela-sources/src/lib.rs::fallback_prefers_records_over_an_empty_complete_source`
- Verified-by: `test:rust/crates/vela-sources/src/lib.rs::fallback_chain_recovers_when_primary_source_is_unavailable`

## Verification

- Verified-by: check:check
- Verified-by: check:bench-sota
- Verified-by: manual:Compare every answer of the benchmark and of the differential tests with a scan of the raw lines. Records with every combination of number and text of a severity, with and without a body, give the same with each minimum level, plan and number of threads.
- Verified-by: manual:Golden vectors of the hash for each length from 0 to 40 and each domain, and of a whole segment, are the same on x86-64 and ARM64.

Measured with `bench/sota` against commit `90d5fd6`, the change has to reach all
of the following. A step that does not is not merged.

| Goal | Now | With the change |
|---|---|---|
| Ingest of traces, CPU s per 1M | 15.8 | at most 14.5 |
| Ingest of struct, CPU s per 1M | 18.2 | at most 17.4 |
| Ingest of loghub and metrics | 2.9, 0.78 | not more |
| `struct.error_group_topk`, CPU ms | 75 | at most 45 |
| All other queries, instructions | | at most 2 % more |
| Bytes per record, each dataset | | at most 1 % more |
