---
type: domain
status: accepted
description: Diagnostic selection, retained ordering, coverage and ordinary aggregation.
---

# Query and ordinary aggregation

### req-m5h8z2: Row predicates

Measure Linux CLI queries and check their answers with the same static musl
[release build](distribution.md). Repeated queries may reuse thread-local
codec workspaces. Each query still reads and validates its own inputs,
including after a failed or interrupted scan.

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

### req-4c8n6p: Boolean filter language

Support and/or/not, parentheses, existence, comparisons, regex and
membership tests on projected row paths, including resource/scope fields.
Missing fields do not satisfy comparisons. Expressions are bounded (4096
bytes, 64 predicates and 64 membership items); malformed filters are
rejected. Extract only necessary pruning constraints, not substitutes for
the final row predicate. Attribute equality and membership with only
string literals yield value constraints; other literals, negations and
disjunctions over different keys yield none.

- Verified-by: `test:rust/crates/vela-core/src/filter.rs::evaluates_paths_operators_and_logic`
- Verified-by: `test:rust/crates/vela-core/src/filter.rs::rejects_malformed_or_oversized_expressions`
- Verified-by: `test:rust/crates/vela-core/src/filter.rs::in_operator_and_index_hints_work`
- Verified-by: `test:rust/crates/vela-core/src/filter.rs::attribute_equality_hints_are_necessary_constraints`

### req-8d7k3m: Newest retained suffix

Return newest matching rows subject to count and serialized-byte budgets,
in ascending timestamp order. Zero limits select defaults (200 records,
256 KiB). Local scans rank ties by file and line order. Discard an older
row rather than fill the budget with it when a newer matching row cannot
fit; an oversized newest row can yield an empty truncated result.
Do not assume file arrival order is effective-time order.

For `query --data-dir`, use [log stream discovery](sources.md) and apply
the suffix budgets across all streams. Rank equal timestamps by stream
directory name before file and line order. Verified service metadata may
exclude segments. Always check rows when a stream may contain multiple
services. Explicit `--dir` and `--sources` conflict with `--data-dir`.

- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::data_dir_query_and_sources`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::data_dir_flat_precedence_and_conflicts`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::query_limit_returns_the_newest_matches`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::a_late_old_record_in_the_active_file_does_not_hide_newer_segments`
- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::query_dir_report_enforces_max_bytes_on_first_row_and_legacy_overflow_migrates_service`

### req-y9r2f6: Coverage independent of result size

Report four coverage states:

| Coverage | Meaning | Exit code |
| --- | --- | --- |
| complete | Nothing is known missing from the selected source answer | 0 |
| unverified | Source cannot establish completeness | 3 |
| partial | Known missing input (e.g. retention, unreadable files, failed fan-out source) | 3 |
| unavailable | No source answered | 1 |

Usage errors use exit code 2. Query results expose coverage, reasons when
present, source attempts, records, byte count and truncation. Output
truncation alone does not imply missing input and leaves the coverage as it
is; a complete answer can contain zero rows or be limited to the requested
newest suffix. Each command that reports `truncated` exits 3 instead of 0 when
it is true, so that 0 always means that the whole answer was read and shown.
Commands that read one stream refuse a directory of streams instead of
answering that it is empty.
Trace results also carry coverage, reasons and source attempts, with
trace-specific evidence gaps. See [sources](sources.md) for chain semantics.

- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::query_reports_unreadable_and_retention_gaps_as_incomplete`
- Verified-by: `test:rust/crates/vela-cli/tests/validation.rs::single_stream_commands_refuse_a_collection`
- Verified-by: `test:rust/crates/vela-cli/tests/validation.rs::aggregate_takes_the_paths_of_a_filter_and_exits_3_if_top_cuts`
- Verified-by: `test:rust/crates/vela-cli/tests/compute.rs::data_dir_query_and_sources`
- Verified-by: `test:rust/crates/vela-sources/src/lib.rs::fallback_prefers_records_over_an_empty_complete_source`

### req-a5t9v3: Ordinary aggregation

Scan all matching rows rather than the query's limited returned suffix.
Group by level, service, code or arbitrary field, named bare or by the path of
the filter language (missing value represented by "-"), optionally floor timestamps into fixed millisecond buckets.
Report count, error count, and optional numeric field summary (samples,
min/max/avg and approximate p50/p95/p99 from a bounded per-group
sample reservoir). Report scan, match, pruned and unreadable
segment counts. Sort groups by descending count then bucket and apply
positive top limit to final groups (default 50; zero means no top limit).

- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::rotates_compresses_prunes_and_aggregates_with_segment_skipping`

### req-7n4k2v: Bounded ordinary group admission

Admit at most 1,024 distinct bucket/key groups in scan order; keep counting
admitted groups and scanning matching rows even after the cap is reached.
Each group retains at most 4,096 numeric samples. Scan ties use file path
order; output ties use bucket then group key order. Report omitted matching
records, truncation, partial coverage and a reason when admission fails,
independent of the final top limit. Top-only truncation is not partial
coverage. Unreadable input and retention gaps also report partial coverage;
the CLI exits 3 for partial and for truncated aggregates.

- Verified-by: `test:rust/crates/vela-fs/src/tests.rs::ordinary_aggregation_bounds_groups_and_reports_omitted_records`
- Verified-by: `test:rust/crates/vela-cli/tests/validation.rs::aggregate_group_limit_exits_partial`

### req-sq4m8r: Read-only native SQL over local storage

Provide `vela sql` (backed by `vela-observability-sql`) in the SQL dialect of Apache
DataFusion, and name it in the help, the schema text and the MCP description. An
error that agents often cause says what to write instead. The tables `logs`, `spans`,
`metric_series` (with the full OTLP `resource` and `scope` as JSON) and `metrics`
read the local stores as they are asked, without locks and without a copy on disk.
JSON columns are text.

Run one statement that only reads. Refuse DDL, DML, settings, `COPY` and tables
over files. Refuse a statement above 65,536 bytes, 500 operators or 2,500 words
before planning it. Refuse a clause that the engine would read but not carry out,
and name the replacement where there is one. A new version of the engine must not
change the supported dialect. Bound memory with a pool and never spill to disk. Bound
wall time, also inside joins, and rows and bytes of the output.

Filters on time, trace id, service, event name and level may only save reading:
the engine checks each row again, and samples keep their time below a millisecond.
Scrub secrets before SQL sees a record, and keep only the latest record of a
`vela.key`. Refuse duplicate column names under `encoding = "objects"`. Report
`coverage`, `truncated` and `reasons`: when time runs out, return the rows so far as
partial, and never report a data directory that is missing or cannot be read as
empty and `complete`.

Read the columns of sealed blocks where they tell the answer, and whole records
elsewhere: active files, segments with lines or ids that change their definition,
blocks with a `vela.key` if damage or a limit leaves open which of their records are the
latest, and statements that show all attributes. Both ways give the same rows with the
same secrets left out. The parts of a scan of a stream with keys share one listing of its
files, so that they agree on the latest records. As in a plan, damage to a column that a
statement does not read does not make its answer partial.

- Verified-by: `test:rust/crates/vela-sql/src/engine/tests.rs::only_one_reading_statement_runs`
- Verified-by: `test:rust/crates/vela-sql/src/engine/tests.rs::what_would_be_ignored_is_refused`
- Verified-by: `test:rust/crates/vela-sql/src/engine/tests.rs::the_dialect_stays_the_same`
- Verified-by: `test:rust/crates/vela-sql/src/engine/tests.rs::the_schema_text_names_the_engine`
- Verified-by: `test:rust/crates/vela-sql/src/engine/tests.rs::a_mistake_is_answered_with_what_to_write`
- Verified-by: `test:rust/crates/vela-sql/src/engine/tests.rs::a_statement_too_large_to_plan_is_refused`
- Verified-by: `test:rust/crates/vela-sql/src/engine/tests.rs::time_and_memory_are_bounded`
- Verified-by: `test:rust/crates/vela-sql/src/engine/tests.rs::output_is_bounded_and_says_so`
- Verified-by: `test:rust/crates/vela-sql/src/tests.rs::statements_of_other_databases_are_refused`
- Verified-by: `test:rust/crates/vela-sql/src/tests.rs::annotations_keep_the_latest_key_and_secrets_never_reach_sql`
- Verified-by: `test:rust/crates/vela-sql/src/tests.rs::metric_series_preserves_resource_and_metrics_keeps_subms_samples`
- Verified-by: `test:rust/crates/vela-sql/src/tests.rs::duplicate_column_rejected_in_objects_encoding_and_allowed_in_rows`
- Verified-by: `test:rust/crates/vela-sql/src/tests.rs::spans_table_query_limit_truncation_and_inaccessible_dir_unavailable`
- Verified-by: `test:rust/crates/vela-sql/src/streams/tests.rs::pushed_filters_give_the_same_rows`
- Verified-by: `test:rust/crates/vela-sql/src/streams/tests.rs::the_parts_of_a_split_scan_agree_on_the_latest_records`
- Verified-by: `test:rust/crates/vela-sql/src/streams/tests/paths.rs::plain_streams_are_the_same_by_columns`
- Verified-by: `test:rust/crates/vela-sql/src/streams/tests/paths.rs::keyed_streams_are_the_same_by_columns`
- Verified-by: `test:rust/crates/vela-sql/src/streams/tests/paths.rs::redefined_ids_are_the_same_by_columns`
- Verified-by: `test:rust/crates/vela-sql/src/streams/tests/paths.rs::damaged_blocks_are_the_same_by_columns`
- Verified-by: `test:rust/crates/vela-sql/src/metrics/tests.rs::pushed_filters_give_the_same_rows_as_none`
- Verified-by: `test:rust/crates/vela-cli/tests/limits.rs::every_command_takes_limits_and_says_when_time_is_up`
- Verified-by: `test:rust/crates/vela-cli/tests/query_exec_mcp.rs::sql_cli_exec_and_mcp_roundtrip`

### req-sq7h2v: SQL says where older numbers are

A statement on `logs` or `spans` whose range reaches records that are gone is `partial`.
Its reasons name each table `view_<name>` that has numbers from before the oldest record,
since when, and by which fields. A count of records is never answered from a view
in silence. [Views](views.md#req-vw9s4q-a-view-is-a-table-in-sql) specifies the tables.

- Verified-by: `test:rust/crates/vela-cli/tests/sql_views.rs::a_view_gives_what_the_records_gave_through_rounds_of_retention`
- Verified-by: `test:rust/crates/vela-cli/tests/sql_views.rs::a_view_can_be_of_spans`

### req-ev3t7s: Runs, their steps and judgements in SQL

Provide the views `trials` (root spans with `task.id` or `variant`), `steps`
(the spans, span events and logs of a trace, numbered in order of time to the
nanosecond, without judgements) and `annotations` (`gen_ai.evaluation.result`
with grader, grader version and evidence). A filter on literal trace ids must
reach the storage scan, and a page of `steps` must keep the numbers of the whole
path within the time range of the request. `path_diff` aligns two paths by their labels, and refuses more than 2,048
differing steps instead of aligning them badly.

- Verified-by: `test:rust/crates/vela-sql/src/tests.rs::trials_steps_and_annotations_answer_which_variant_did_better`
- Verified-by: `test:rust/crates/vela-sql/src/tests.rs::steps_of_one_trace_read_only_that_trace`
- Verified-by: `test:rust/crates/vela-sql/src/views/tests.rs::steps_are_spans_events_and_logs_in_order`
- Verified-by: `test:rust/crates/vela-sql/src/stats/tests.rs::path_diff_aligns_two_paths`

### req-ac7x4m: Contexts of agents in SQL

Provide `requests`, `context`, `messages` and `transcript`, marked experimental, over the
spans with lists of message ids and the streams `traces/_messages.*`. `spans` and `steps` do
not show message records. A span of a whole agent call is no request. The previous request is the one that the span names, if it is in the
same service and run, or else the last one before it of the same agent, marked as inferred.
A filter in the statement does not change which one that is. `kept`, `added` and `removed`
count equal ids as often as they occur, and are NULL if a context is not known.

Give a message once for each service and run, however many copies the store has. Look for it
from a day before the time range, and after its end. Never leave out a row of `transcript`
whose message is gone: mark it. Scrub secrets here too. Read the text of messages only for a
statement that uses `body`, and of a single request only its own.

- Verified-by: `test:rust/crates/vela-sql/src/views/contexts/tests.rs::the_four_questions_have_one_statement_each`
- Verified-by: `test:rust/crates/vela-sql/src/views/contexts/tests.rs::requests_show_what_the_span_says`
- Verified-by: `test:rust/crates/vela-sql/src/views/contexts/tests.rs::the_previous_request_is_the_named_one_or_the_last_of_the_agent`
- Verified-by: `test:rust/crates/vela-sql/src/views/contexts/tests.rs::requests_can_be_filtered_and_joined_in_any_shape`
- Verified-by: `test:rust/crates/vela-sql/src/views/contexts/tests.rs::repeated_messages_count_as_often_as_they_are_there`
- Verified-by: `test:rust/crates/vela-sql/src/views/contexts/tests.rs::a_run_and_its_messages_belong_to_one_service`
- Verified-by: `test:rust/crates/vela-sql/src/views/contexts/tests.rs::a_missing_message_is_shown_as_missing`
- Verified-by: `test:rust/crates/vela-sql/src/views/contexts/tests.rs::messages_are_found_outside_of_the_time_range`
- Verified-by: `test:rust/crates/vela-sql/src/views/contexts/tests.rs::bodies_are_shown_as_stored_and_without_secrets`
- Verified-by: `test:rust/crates/vela-sql/src/views/contexts/tests.rs::filters_on_messages_give_the_same_rows`
- Verified-by: `test:rust/crates/vela-sql/src/views/contexts/tests.rs::a_query_reads_only_the_bodies_that_it_shows`
- Verified-by: `test:rust/crates/vela-sql/src/views/contexts/tests.rs::ids_are_kept_as_often_as_both_lists_have_them`

### req-st5c9k: Intervals that count a cluster once

Provide the SQL aggregates `mean_ci`, `ratio_ci`, `diff_ci`, `paired_diff_ci`
and `cuminc_ci`. Rows of one cluster are one observation. Estimates, standard
errors, degrees of freedom and bounds agree with R on fixed data. Each result
reports the number of rows and clusters, unknown and skipped rows, and the share
of the largest cluster. Report weak evidence and never withhold the estimate or
state a verdict. Without variation or with fewer than two clusters the bounds
are null with a note, never an interval of zero width. The order and the
partitions of the rows do not change the answer.

- Verified-by: `test:rust/crates/vela-sql/src/stats/tests.rs::quantiles_agree_with_r`
- Verified-by: `test:rust/crates/vela-sql/src/stats/tests.rs::intervals_agree_with_r`
- Verified-by: `test:rust/crates/vela-sql/src/stats/tests.rs::cumulative_incidence_agrees_with_r`
- Verified-by: `test:rust/crates/vela-sql/src/stats/tests.rs::weak_evidence_is_reported_and_never_an_interval_without_width`
- Verified-by: `test:rust/crates/vela-sql/src/stats/tests.rs::partitions_groups_and_filters_do_not_change_the_text`
- Verified-by: `test:rust/crates/vela-sql/src/stats/tests.rs::wrong_arguments_are_refused_with_the_fix`

### req-ct6r2h: Rates and quantiles in SQL

Provide the aggregates `counter_rate` and `histogram_quantile` over the view
`samples`, which gives each sample the one before it in its series. They use the
arithmetic of the metric engine and agree with it. Correct resets for each series
before adding up series. Refuse gauges, mixed kinds, temporalities or metrics, and
groups that miss samples inside a series. Say in the result what weakens it: no
earlier sample, a long silence, a series that ended, buckets that do not match.

- Verified-by: `test:rust/crates/vela-sql/src/metrics/functions/tests.rs::cumulative_answers_equal_the_metric_engine`
- Verified-by: `test:rust/crates/vela-sql/src/metrics/functions/tests.rs::partitions_order_and_repeated_rows_do_not_change_the_text`
- Verified-by: `test:rust/crates/vela-sql/src/metrics/functions/tests.rs::what_has_no_right_answer_is_refused`
- Verified-by: `test:rust/crates/vela-sql/src/metrics/functions/tests.rs::what_weakens_an_answer_is_in_it`
