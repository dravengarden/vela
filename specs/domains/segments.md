---
type: domain
status: accepted
description: Wire formats of columnar segments and raw metric blocks, and the selection of blocks.
---

# Segment and block formats

[Storage](storage.md) specifies the lifecycle, recovery and retention of these files.

### req-p2b004: Compact raw metric block wire format

Within `raw-metrics-v1/`, the manifest has `version: 2`. Refuse a manifest of another version before reading or changing anything else. Immutable blocks have the frame `format` `4` (`CLB4`), and active WAL segments use `WAL2` framing. Reject a manifest with a frame of any other format. Require offset zero and `level` in `0..=2`. Reject inconsistent magic. Keep the frame limits; `len` is exact file length and `decoded` sums raw group and footer sizes. Check all arithmetic before seeking, allocating or converting to host sizes.

Use little-endian fixed integers, shortest unsigned LEB128 `V`, ZigZag `i64` as `S`, `V`-prefixed variable bytes/lists, UTF-8 strings, one-byte tags/booleans, 32-byte SHA-256 digests, and raw IEEE binary64 bits. Reject overflow, noncanonical encodings, unknown tags, trailing data and inconsistent lengths.

1. **Envelope & trailer**: Write 8-byte header (`CLB4`, level byte, three zero bytes), contiguous zstd-compressed groups (each one independent zstd frame, `<= 1 MiB` window), compressed footer, and fixed 24-byte trailer (`footer_offset`, `compressed_bytes`, `decoded_bytes`). Manifest `digest` is SHA-256 over header, compressed footer, and trailer; pin exact `first`, `last`, `min_ns`, `max_ns`, and unique `count` in the checksummed manifest.
2. **Footer, postings & directory**: Write the footer in this order: (five extrema as `V`, sorted distinct `Series` dictionary assigning dense `u32` IDs, SHA-256 domain-tagged label postings with delta-varint IDs, contiguous group directory with per-group SHA-256 and ID/time extrema, and sorted disjoint sequence runs).
3. **Columnar groups**: Target 256 KiB decoded groups (split at row boundaries before 512 KiB, allowing single oversized rows within 32 MiB) and 1,024–4,096 sample chunks per series. Each group begins with a delta-varint **shared batch table** `[(seq_base, received_ns, common_event_ns)]` capturing ingest batch headers shared across series. Each chunk encodes `V` series ID, `V` positive row count, metadata mode (referencing shared batch `(batch_id, slot)` + `event_ns` offset with 0-offset fast path, or direct DoD fallback for unbatched rows — reconstructing exact `sequence`, `event_ns`, and `received_ns` bit-for-bit), constant-flag fast paths for `start_ns`, `explicit_time`, and `flags`, and one value codec tag:
   - `Tag 0` Constant (`Stale`, `Int`, or bit-identical `Double`);
   - `Tag 1` Integer 2nd-order DoD (wrapping `i64` second differences);
   - `Tag 2` **Decimal 2nd-order DoD** (`scale = 10^k` for `k in 0..=9` using 2nd-order ZigZag differences on scaled `i64`, selected only when `(n as f64 / factor).to_bits() == bits` holds bit-for-bit for every row including `-0.0`);
   - `Tag 3` **Bit-level Gorilla/Chimp XOR** packing leading/trailing zero runs for arbitrary non-decimal IEEE-754 doubles (preserving exact NaN payloads and `-0.0`);
   - `Tag 4` Histograms (preserving explicit/exponential schemas, bounds, zero thresholds, and exact bucket counts, with delta-encoded monotonic counts where smaller).

The batch table starts with a `V` count up to 65,536. Zero ends the
table. Otherwise read a column of sequence bases, one receive unit byte
(`0` nanoseconds, `1` milliseconds), and a column of receive times.
Each column starts with `V`, then one `S` second difference per remaining
entry, starting at zero first difference and wrapping modulo 2^64.
Reject overflow converting milliseconds to nanoseconds. For event times
read a `V` run count. Zero means another full second-difference column.
Otherwise read one event per run with the mode `3` event codec below,
then a positive `V` length per run. Neither the number of runs nor any
length may exceed the batch count. The lengths must sum to that count.
The next `V` gives the positive number of chunks.

Metadata mode `4` stores runs of observations from the same batch. Read a
`V` sequence step followed by triples (`S` batch ID delta, `S` first slot
delta, `V` positive run length) until the lengths sum to the chunk row
count. Both deltas start from zero and accumulate modulo 2^64. Require
each resulting ID to index the batch table. Row `i` from zero in a run
has the batch receive time and sequence `seq_base + first_slot + i * step`
without overflow. The event column follows as in mode `3`: byte `0` and
one `V` for a constant, byte `1` with `V` first and `S` step, or byte `2`
with `V` first and one `S` second difference per remaining row starting
with a zero first difference. Event arithmetic wraps modulo 2^64. All
modes have the same order, uniqueness and membership checks.

Metadata mode `5` stores just one `S` sequence offset after the mode
byte. Require a preceding chunk in the same group with the same positive
row count. For each row copy both event and receive times from that row
of the preceding chunk and add the offset to its sequence modulo 2^64.
A chain of references uses the immediately preceding reconstructed keys.
Check sequence membership and duplicates as for direct keys. Equal event
times still require strictly increasing sequences, including across chunks
of one series. No reference crosses a group boundary.

Reading short second differences together must preserve wrapping sums and
reject truncated or noncanonical varints just as individual reads do.
- Verified-by: `test:rust/crates/vela-fs/src/raw/codec/clb4.rs::short_differences_match_individual_varints`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::batch_times_match_individual_timestamps_and_reject_bad_runs`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::shared_clocks_match_full_keys_on_irregular_scrapes`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::batch_runs_match_original_records_and_selective_keys`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::batch_runs_reject_invalid_extents_and_sequence_overflow`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::golden_mixed_store_and_pinned_reclamation`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::golden_histogram_payloads_preserve_nan_and_signed_zero`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::exact_columns_flags_predictors_and_decimal`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::corrupt_group_trailer_header_and_reauthenticated_footer`
- Verified-by: `test:rust/crates/vela-fs/src/raw/tests.rs::manifest_rejects_invalid_format_level_and_offsets`

### req-bk7x2m: Columnar segment format (`VLC1`) and block indexing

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

Reading selected rows still checks the full lengths of numeric byte planes,
the row bounds of sparse attributes, and every dictionary code, including
those after the last selected row.

- Verified-by: `test:rust/crates/vela-fs/src/blocks/tests.rs::every_block_decodes_alone_with_its_own_definitions`
- Verified-by: `test:rust/crates/vela-fs/src/blocks/tests.rs::a_search_text_can_start_and_end_within_words`
- Verified-by: `test:rust/crates/vela-fs/src/blocks/tests.rs::no_damage_to_the_index_changes_an_answer_or_panics`
- Verified-by: `test:rust/crates/vela-fs/src/blocks/tests.rs::without_room_a_segment_is_sealed_without_an_index`
- Verified-by: `test:rust/crates/vela-fs/src/blocks/tests.rs::value_filters_never_exclude_a_matching_block`
- Verified-by: `test:rust/crates/vela-fs/src/blocks/tests.rs::nested_and_typed_values_are_reachable_by_equality`
- Verified-by: `test:rust/crates/vela-fs/src/blocks/tests.rs::keys_over_budget_are_marked_and_never_pruned`
- Verified-by: `test:rust/crates/vela-fs/src/blocks/tests.rs::value_filters_are_dropped_before_the_index_is_omitted`
- Verified-by: `test:rust/crates/vela-fs/src/col/shred.rs::any_lines_come_back_as_they_were`
- Verified-by: `test:rust/crates/vela-fs/src/col/text.rs::texts_round_trip_in_every_form`
- Verified-by: `test:rust/crates/vela-fs/src/col/pack.rs::numbers_round_trip`
- Verified-by: `test:rust/crates/vela-fs/src/col/text.rs::packed_comparisons_require_a_complete_valid_column`
- Verified-by: `test:rust/crates/vela-fs/src/col/text.rs::decimal_and_plain_pieces_never_exclude_a_present_value`
- Verified-by: `test:rust/crates/vela-fs/src/col/text.rs::dictionary_counts_require_valid_distinct_entries`
- Verified-by: `test:rust/crates/vela-fs/src/col/shred.rs::sparse_attributes_check_even_the_unselected_gaps_and_codes`
- Verified-by: `test:rust/crates/vela-fs/src/col/pack.rs::a_numeric_prefix_still_checks_the_full_planes`
- Verified-by: `test:rust/crates/vela-fs/src/tests/columnar.rs::no_footer_makes_a_reader_panic`
- Verified-by: `test:rust/crates/vela-fs/src/col/fuse.rs::golden_vectors`
- Verified-by: `test:rust/crates/vela-fs/src/col/token.rs::no_part_of_a_text_is_missed`

### req-bq4n8t: Block selection and answers from counts

Skip a block (or an unreferenced column chunk inside a `VLC1` block) only
when the trusted footer/block index proves that none of its records match
or that the column is unreferenced. Verify the content checksum of every
touched chunk/frame, reporting a mismatch as unreadable while returning
records from intact blocks. Results, order, truncation, and coverage equal
those of a full scan, except that damage in a skipped block or unreferenced
column is not reported when it cannot change the answer.

Comparisons against packed identifiers and dictionary entries give the same
answers as decoding the original lines. A missing decimal or fixed-width
piece can exclude an identifier only after checking all its streams.
A numeric match alone cannot distinguish different amounts of zero padding.
Counting one text in a dictionary requires that every entry is valid and
within the plan text limit. Missing attributes still follow the
plan's missing-value policy. A trace lookup preserves the stored spelling
of each matching identifier and the order of its records.

A joined ASCII search must accept only matches wholly inside one value,
including when a dictionary contains empty strings. Short dictionary
codes decoded directly from byte planes must obey the same bounds as
wide numbers. A range check for definition IDs is sufficient only after
proving the range has no holes.

A filter evaluated on projected rows sees both a dotted field and the root
of the nested path, with the same precedence as on original lines.
Search includes strings supplied by definitions. Selecting rows before
rebuilding their lines preserves their original positions. Aggregating
projected fields preserves scan counts, missing groups, bucket boundaries
and the order of numeric samples. Counting equal dictionary codes or
integers together preserves the order of first occurrence and accounts
for absent values separately. Evaluating a conjunction on individual
attribute columns uses the same comparisons and regular expressions as on
rows. Every condition still requires a present value.

Answer counts by service and level, with an optional time range, directly
from trusted joint `(service, level, count)` block entries for blocks
wholly inside the range when no other predicates require row evidence;
decode boundary or filtered blocks. Never mix index counts and row decoding
for the same block. Replay and `--verify` read full blocks/generations.

- Verified-by: `test:rust/crates/vela-fs/src/layout.rs::generation_names_match_decimal_formatting`
- Verified-by: `test:rust/crates/vela-fs/src/col/text.rs::joined_search_respects_every_boundary`
- Verified-by: `test:rust/crates/vela-fs/src/col/text.rs::short_codes_match_wide_numbers`
- Verified-by: `test:rust/crates/vela-fs/src/compute/columns.rs::dense_and_sparse_definition_ranges_require_every_id`
- Verified-by: `test:rust/crates/vela-cli/tests/columns.rs::projected_filters_and_aggregates_equal_the_original_rows`
- Verified-by: `test:rust/crates/vela-fs/src/tests/columnar.rs::projection_checks_the_columns_that_decide_the_answer`
- Verified-by: `test:rust/crates/vela-cli/tests/columns.rs::plans_on_columns_equal_plans_on_lines`
- Verified-by: `test:rust/crates/vela-fs/src/compute/columns.rs::groups_are_the_combinations_in_the_order_of_their_first_rows`
- Verified-by: `test:rust/crates/vela-cli/tests/blocks.rs::answers_do_not_depend_on_the_block_index`
- Verified-by: `test:rust/crates/vela-cli/tests/columns.rs::constant_text_filters_agree_with_raw_lines`
- Verified-by: `test:rust/crates/vela-fs/src/tests/columnar.rs::a_damaged_identifier_column_reports_the_same_gap_for_equality`
- Verified-by: `test:rust/crates/vela-fs/src/tests/columnar.rs::projection_refuses_bodies_without_their_column`
- Verified-by: `test:rust/crates/vela-fs/src/blocks/tests.rs::damage_in_one_block_leaves_the_others`
- Verified-by: `test:rust/crates/vela-core/src/record.rs::intact_records_are_those_that_decode`
- Verified-by: `test:rust/crates/vela-cli/tests/blocks.rs::damage_in_a_skipped_block_does_not_change_a_complete_answer`
- Verified-by: `test:rust/crates/vela-fs/src/tests/columnar.rs::damage_anywhere_is_found_by_verification_and_never_changes_an_answer_silently`
