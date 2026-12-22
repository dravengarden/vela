---
type: domain
status: accepted
description: What is kept of logs and spans after their records are gone, and how queries use it without naming it.
---

# Views

A view keeps the records of a stream by some of their fields: how many there were
of each kind in each step of time, and what a sum, an extreme or a distribution of
some of their numbers needs. It is small, so it can stay long after the records.
[Storage](storage.md) specifies the lifecycle of the records.

### req-vw4k7n: Views are part of the storage, and no query names one

A plan says what to compute. Whether its records come from segments, from a view
or from both is decided by the reader, and the result has the same values,
populations and coverage in each case. There is no option, field or function for
views in plans and queries. Adding, changing or removing a view needs no change of
any query.

- Take each generation of a stream either from its records or from one part of one
  view, never from both.
- Use a view only if it has all fields of the plan, and measures only within
  `sum` of integers, `min`, `max`, `histogram` with bounds that the view has, or an
  expression that needs none of their values. Otherwise read the records.
- Among the views that can answer, take the one that lacks the least history, then
  the one that loses the least at the ends of the range, then the smallest.

- Verified-by: `test:rust/crates/vela-cli/tests/columns.rs::a_view_answers_as_the_records_do_after_they_are_gone`

### req-vw8c2m: Never answer more than is known

- Records that are gone and in no part make a range that reaches them `partial`.
  Each view stores up to when that is so. A new view starts with what is already gone.
- A step of which only a part is in the range is read from the records. Without
  them it is left out, the result is `partial`, and a reason names the step.
- A damaged part is replaced by its segment. Without the segment it makes the
  result `partial`.
- A segment with more kinds of records than `max_rows` has no part.

- Verified-by: `test:rust/crates/vela-fs/src/compute/views.rs::a_damaged_part_is_read_from_its_segment_and_missed_without`
- Verified-by: `test:rust/crates/vela-fs/src/compute/views.rs::what_no_part_has_is_missing_once_it_is_removed`
- Verified-by: `test:rust/crates/vela-cli/tests/columns.rs::a_view_answers_as_the_records_do_after_they_are_gone`

### req-vw3h9q: Parts are made of sealed segments and outlive them

- The owner of a stream makes one part per sealed segment before retention can
  remove it, also for a stream without a writer. Late records are in a later segment
  and need no rule.
- Parts have their own age and size limits. A part that is removed for these
  while its segment exists is not made again.
- 32 parts next to each other without segments become one while they have at most
  1 MiB together. The old ones stay for ten minutes for readers that have listed them.
- A stream never uses the number of a generation again that a part has.
- A view that is no longer configured gets no new parts and keeps the old ones
  until their limits.

- Verified-by: `test:rust/crates/vela-fs/src/compute/views.rs::many_parts_without_segments_become_one`
- Verified-by: `test:rust/crates/vela-fs/src/compute/views.rs::a_view_has_its_own_age_and_size`
- Verified-by: `test:rust/crates/vela-server/src/store_manager.rs::views_keep_what_a_dormant_stream_loses`

### req-vw6d1s: Files of a view

`<stream>/views/<key>/`, where `<key>` follows from the format version, fields,
measures and step:

- `view.json`: the definition, and up to when records are missing.
- `<first>-<last>-<min>-<max>.view`: the generations and times of a part. SHA-256 of
  the rest, then one zstd frame with a line of JSON (version, name, digest of the raw
  lines, number of rows, distinct values) and unsigned LEB128 columns of the steps,
  cells, counts and measures. The digest has to match the segment as long as there
  is one.
- `<n>.none`: generation `n` gets no part.

- Verified-by: `test:rust/crates/vela-fs/src/compute/views.rs::definitions_are_checked`

### req-vw5t8b: Agents see what older data can answer

`vela schema` lists under `history` the fields, measures, step and times that each
view of the selected streams has, so that a question about older data can be asked
in a way that has an answer.

`[[views]]` in the configuration of the server declares them. An unknown field, a
wrong step or a repeated name is refused by `vela config check`.

- Verified-by: `test:rust/crates/vela-server/src/config.rs::views_are_checked_and_find_their_streams`
- Verified-by: `test:rust/crates/vela-server/src/store_manager.rs::views_keep_what_a_dormant_stream_loses`
