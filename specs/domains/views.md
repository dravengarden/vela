---
type: domain
status: accepted
description: What is kept of logs and spans after their records are gone, how plans use it without naming it, and its tables in SQL.
---

# Views

A view keeps the records of a stream by some of their fields: how many there were
of each kind in each step of time, and what a sum, an extreme or a distribution of
some of their numbers needs. It is small, so it can stay long after the records.
[Storage](storage.md) specifies the lifecycle of the records.

### req-vw4k7n: Views are part of the storage, and no plan names one

A plan says what to compute. Whether its records come from segments, from a view
or from both is decided by the reader, and the result has the same values,
populations and coverage in each case. There is no option, field or function for
views in plans. Adding, changing or removing a view needs no change of any plan.
SQL shows views as tables, see [req-vw9s4q](#req-vw9s4q-a-view-is-a-table-in-sql).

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

### req-vw2k6r: A key counts once

A view counts only the latest record of each `vela.key`, whether the later one repeats the
values or changes them.

- As long as a segment is there, use its part only if that was made without exactly the
  records that are replaced by now. Otherwise read the segment.
- The owner makes such a part again: at most once an hour for a view, and always right
  before it removes the segment. The part that stays then has no record that was replaced
  up to that moment. An interrupted owner goes on without a loss or a double count.
- A record is final once its segment is removed. Nothing remembers its key, so a later
  record with this key counts as another one. The retention of the records must be longer
  than corrections and repeats take. `vela schema` marks such views with `keyed`.
- If damage leaves open which records of a segment are replaced, its part is removed with
  the segment, and the result is `partial`. Damage to a file only concerns the segments
  before it.

- Verified-by: `test:rust/crates/vela-cli/tests/sql_views.rs::a_view_counts_each_key_once_through_rounds_of_retention`
- Verified-by: `test:rust/crates/vela-fs/src/compute/views.rs::a_part_is_made_again_for_replaced_records`
- Verified-by: `test:rust/crates/vela-fs/src/compute/views.rs::a_part_without_knowledge_of_the_keys_does_not_outlive_its_segment`

### req-vw9s4q: A view is a table in SQL

Each view is the table `view_<name>`: the name in lower case, with `_` for all but
letters and digits. It has the numbers of all records, those that are gone and those
that are still there, each record in one row. A row stands for `records` records that
agree in the step and in all fields, and there can be several rows for one kind.

- Columns: `ts_ms` (start of the step), `signal`, `stream`, each field as text as
  `->>` gives it, `records`, and for each measure `_count`, `_sum`, `_min`, `_max` and
  `_hist`. Names leave out `attributes.` and `otel.span.` unless two would be the same.
  A value that a view does not keep (an object, a list, a null) is `(not kept)`.
  Secrets are left out as they are from records.
- `histogram_quantile(q, x_hist)` gives `value` with `lo` and `hi`. What
  `percentile_cont` gives for the records is between them. The extremes are exact.
- `--from` and `--to` take every step that has a part of the range.
- Coverage is `partial` with the same reasons as for a plan if something is missing.
- Definitions that share a name after a change of the configuration are tables of their
  own. The one in use has the short name, the others end with the start of their key. A
  stream that has only another one makes the result `partial`, and a reason names it.
- `logs` and `spans` never take numbers from a view. If their range reaches records that
  are gone, a reason names each table that has numbers from before.

- Verified-by: `test:rust/crates/vela-cli/tests/sql_views.rs::a_view_gives_what_the_records_gave_through_rounds_of_retention`
- Verified-by: `test:rust/crates/vela-cli/tests/sql_views.rs::merged_parts_are_counted_once`
- Verified-by: `test:rust/crates/vela-cli/tests/sql_views.rs::a_view_can_be_of_spans`
- Verified-by: `test:rust/crates/vela-cli/tests/sql_views.rs::definitions_of_one_name_are_tables_of_their_own`
- Verified-by: `test:rust/crates/vela-cli/tests/sql_views.rs::a_view_table_is_like_any_other_table`
- Verified-by: `test:rust/crates/vela-sql/src/history/tests.rs::a_quantile_is_between_its_bounds_and_partitions_do_not_matter`
- Verified-by: `test:rust/crates/vela-sql/src/history/tests.rs::a_quantile_of_nothing_is_null_and_one_of_different_things_an_error`
- Verified-by: `test:rust/crates/vela-sql/src/history/tests.rs::values_are_as_safe_as_in_the_records`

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
- `<first>-<last>-<min>-<max>-<replaced>.view`: the generations and times of a part, and
  64 bits that stand for the lines of the records that were left out as replaced (`0`: none;
  also for a part of several generations). SHA-256 of
  the rest, then one zstd frame with a line of JSON (version, name, digest of the raw
  lines, number of rows, bytes of each column, distinct values) and unsigned LEB128
  columns of the steps, cells, counts and measures. The digest has to match the segment
  as long as there is one.
- `<n>.none`: generation `n` gets no part.

No reader uses files of another version, and they do not disturb any query. The owner
makes new parts of the segments that are there, and then removes the files of older
versions. Those of a later version stay, and `vela schema` lists what it cannot read
under `history_unreadable`.

- Verified-by: `test:rust/crates/vela-fs/src/compute/views.rs::definitions_are_checked`
- Verified-by: `test:rust/crates/vela-cli/tests/sql_views.rs::files_of_an_older_version_are_replaced`

### req-vw5t8b: Agents see what older data can answer

`vela schema` lists under `history` the fields, measures, step and times that each
view of the selected streams has, and its table in SQL, so that a question about older
data can be asked in a way that has an answer. `vela sql --schema` adds the tables of the
views in the data directory to its text.

`[[views]]` in the configuration of the server declares them. An unknown field, a
wrong step or a repeated name is refused by `vela config check`. The bounds `"auto"` of a
measure are ten for each power of ten from 0.001 to a billion.

- Verified-by: `test:rust/crates/vela-server/src/config.rs::views_are_checked_and_find_their_streams`
- Verified-by: `test:rust/crates/vela-server/src/store_manager.rs::views_keep_what_a_dormant_stream_loses`
- Verified-by: `test:rust/crates/vela-cli/tests/sql_views.rs::schema_says_which_table_has_the_history`
