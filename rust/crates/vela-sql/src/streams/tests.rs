mod paths;

use super::scan::StreamScan;
use crate::state::{SqlState, resolve_dirs};
use crate::{SqlOutput, SqlRequest, execute_sql};
use datafusion::arrow::array::RecordBatch;
use datafusion::execution::memory_pool::UnboundedMemoryPool;
use datafusion::physical_plan::{ExecutionPlan, collect, displayable};
use datafusion::prelude::{SessionConfig, SessionContext};
use serde_json::{Value, json};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;
use vela_core::protocol::OutputEncoding;
use vela_core::{Coverage, Definition, LocalSink, LogRecord};
use vela_fs::{LogFsStore, Policy};

const T0: u64 = 1_700_000_000_000;

struct TempDir(PathBuf);
impl TempDir {
    fn new(tag: &str) -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let name = format!("vela-sql-streams-{tag}-{}-{n}", std::process::id());
        let dir = std::env::temp_dir().join(name);
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn req(sql: &str, data_dir: &Path) -> SqlRequest {
    SqlRequest {
        sql: sql.to_owned(),
        data_dir: Some(data_dir.to_path_buf()),
        log_dirs: Vec::new(),
        trace_dirs: Vec::new(),
        from_ms: None,
        to_ms: None,
        max_rows: 100_000,
        max_bytes: 64 << 20,
        deadline: Duration::from_mins(1),
        encoding: OutputEncoding::Objects,
        force_redact: true,
        pace: vela_fs::interactive(),
    }
}

fn ask(sql: &str, root: &Path) -> Vec<Value> {
    let out = execute_sql(req(sql, root)).unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert_eq!(out.coverage, Coverage::Complete, "{sql}: {:?}", out.reasons);
    assert!(!out.truncated);
    out.rows
}

fn store(root: &Path, signal: &str, stream: &str) -> LogFsStore {
    let dir = root.join(signal).join(stream);
    fs::create_dir_all(&dir).unwrap();
    let policy = Policy {
        retain_seconds: 0,
        rotate_seconds: 3600,
        segment_bytes: 8 << 20,
        max_bytes: 64 << 20,
        zstd_level: 1,
        seal_idle_seconds: 0,
        sync_interval_ms: 0,
        keep: true,
    };
    LogFsStore::open(&dir, Some(policy)).unwrap()
}

fn record(at_ms: u64, event: &str, trace: &str, attributes: &Value) -> LogRecord {
    LogRecord {
        time_unix_nano: Some((T0 + at_ms) * 1_000_000),
        received_unix_nano: (T0 + at_ms) * 1_000_000 + 7,
        event_name: Some(event.into()),
        trace_id: Some(trace.into()),
        attributes: attributes.as_object().unwrap().clone(),
        ..Default::default()
    }
}

/// Two services and `_other`, each with a sealed and an active file.
fn write_mixed(root: &Path) {
    for (stream, service) in [("api", "api"), ("web", "web"), ("_other", "late")] {
        let mut store = store(root, "logs", stream);
        let def = Arc::new(Definition::service(service));
        for i in 0..400_u64 {
            let mut attributes = json!({ "n": i });
            if i % 50 == 0 {
                // An attribute that looks like the column.
                attributes["event_name"] = json!("other");
                attributes["nested"] = json!({ "a": [1] });
                attributes["number"] = json!(1.5);
                attributes["null"] = json!(null);
            }
            let event = ["start", "end", "tick", "it's"][(i % 4) as usize];
            let mut rec = record(i, event, &format!("{:032x}", i / 5), &attributes);
            rec.severity_number = [Some(5), Some(9), None, Some(17), Some(0)][(i % 5) as usize];
            rec.severity_text = (i % 15 == 2).then(|| "WARN".into());
            rec.body = (i % 3 != 0).then(|| json!(format!("body {i}")));
            if i % 7 == 0 {
                rec.trace_id = None;
            }
            if i % 11 == 0 {
                rec.time_unix_nano = None;
                rec.observed_time_unix_nano = Some((T0 + i + 1_000) * 1_000_000);
            }
            store.write(&rec, Some(&def)).unwrap();
            if i == 250 {
                store.flush().unwrap();
                store.rotate_now(T0 + 5_000).unwrap();
            }
        }
        store.flush().unwrap();
    }
}

#[test]
fn pushed_filters_give_the_same_rows() {
    let tmp = TempDir::new("same");
    write_mixed(&tmp.0);
    let trace = |n: u64| format!("'{n:032x}'");
    let many = (0..90).map(trace).collect::<Vec<_>>().join(", ");
    let filters = [
        format!("ts_ms = {}", T0 + 20),
        format!("ts_ms > {} AND {} >= ts_ms", T0 + 20, T0 + 300),
        format!("ts_ms BETWEEN {} AND {}", T0 + 100, T0 + 1_099),
        format!("ts_ms >= {}.5", T0 + 390),
        "ts_ms < 0".into(),
        "ts_ms > -5 AND ts_ms IS NOT NULL".into(),
        "service = 'api'".into(),
        "'late' = service".into(),
        "service = arrow_cast('web', 'Utf8View')".into(),
        "service = arrow_cast('web', 'LargeUtf8') AND level = 'info'".into(),
        "level = 'info'".into(),
        "level = 'warning'".into(),
        "level = 'warn'".into(),
        "level = 'error' AND event_name = 'tick'".into(),
        "level IN ('error', 'warning')".into(),
        "level NOT IN ('error', 'warning')".into(),
        "level IN ('trace', 'debug', 'info', 'warning', 'critical')".into(),
        "level IN ('error', 'other')".into(),
        "level IN ('error', NULL)".into(),
        "level = 'error' OR event_name = 'end'".into(),
        "level = 'warning' AND level IN ('info', 'warning')".into(),
        "(level = 'info' AND event_name = 'end') OR level = 'error'".into(),
        "event_name = 'start'".into(),
        "event_name = 'it''s'".into(),
        "event_name = 'none'".into(),
        "event_name = ''".into(),
        format!("trace_id = {}", trace(3)),
        format!("trace_id IN ({}, {})", trace(3), trace(60)),
        format!("trace_id IN ({}, NULL, 'x', 'it''s')", trace(60)),
        format!("trace_id IN ({many})"),
        format!("trace_id NOT IN ({many})"),
        format!("trace_id = {} OR event_name = 'end'", trace(3)),
        format!(
            "(trace_id = {} AND level = 'info') OR trace_id = {}",
            trace(3),
            trace(4)
        ),
        format!(
            "trace_id IN ({}) AND trace_id IN ({}, {})",
            trace(3),
            trace(3),
            trace(4)
        ),
        format!("trace_id = {} AND trace_id = {}", trace(3), trace(4)),
        "trace_id = NULL".into(),
        "trace_id IS NULL AND service = 'web'".into(),
        format!(
            "to_timestamp_millis(ts_ms) > to_timestamp_millis({})",
            T0 + 300
        ),
        format!(
            "to_timestamp_millis(ts_ms) <= to_timestamp({}.25)",
            T0 / 1_000
        ),
        format!(
            "to_timestamp_nanos(ts_ns) < to_timestamp_millis({})",
            T0 + 50
        ),
        format!(
            "to_timestamp(ts_ms / 1000) >= to_timestamp({})",
            T0 / 1_000 + 1
        ),
        format!("ts_ms / 100 = {}", T0 / 100 + 2),
        format!("ts_ms * 2 > {}", T0 * 2 + 700),
        format!("ts_ms > {}::DOUBLE * 1000", T0 / 1_000),
        format!("ts_ns BETWEEN {0}000000 AND {0}999999", T0 + 77),
        format!("{}000000 >= ts_ns", T0 + 9),
        "to_timestamp_millis(ts_ms) > now() - INTERVAL '1 hour'".into(),
        "attributes ->> 'n' = '7'".into(),
        "attributes ->> 'n' IN ('7', '8', 'x') AND level = 'info'".into(),
        "attributes ->> 'n' > '39'".into(),
        "attributes ->> 'event_name' = 'other'".into(),
        "attributes ->> 'event_name' IS NOT NULL OR attributes ->> 'n' = '3'".into(),
        "attributes ->> 'event_name' IS NULL AND body = 'body 100'".into(),
        "json_contains(attributes, 'event_name') AND service = 'web'".into(),
        "NOT json_contains(attributes, 'event_name')".into(),
        "json_contains(attributes, 'event_name') IS NOT NULL".into(),
        "json_get_int(attributes, 'n') BETWEEN 5 AND 9".into(),
        "json_get_int(attributes, 'event_name') IS NOT NULL".into(),
        "json_get(attributes, 'none') IS NOT NULL".into(),
        "CAST(attributes ->> 'n' AS BIGINT) < 4".into(),
        "attributes ->> 'nested' = '{\"a\":[1]}' OR attributes -> 'nested' ->> 'a' = '[1]'".into(),
        "attributes ->> 'nested' ->> 'a' IS NOT NULL".into(),
        "attributes ->> 'number' = '1.5'".into(),
        "attributes ->> 'none' = 'x'".into(),
        "attributes ->> 'n' <> '7' AND body LIKE '%9'".into(),
        "body IN ('body 1', 'body 2')".into(),
        "attributes ->> 'null' IS NOT NULL".into(),
        "attributes ->> 'null' IS NULL AND attributes ->> 'n' < '2'".into(),
    ];
    let mut found = 0;
    for filter in filters {
        // A random part keeps the filter out of the scan.
        let [pushed, plain] = ["", " OR random() < -1.0"].map(|more| {
            ask(
                &format!("SELECT * FROM logs WHERE ({filter}){more} ORDER BY service, received_ns"),
                &tmp.0,
            )
        });
        assert_eq!(pushed, plain, "{filter}");
        found += usize::from(!pushed.is_empty());
    }
    assert!(found >= 20, "{found} filters found something");
}

#[test]
fn the_range_of_the_request_bounds_a_scan() {
    let tmp = TempDir::new("range");
    write_mixed(&tmp.0);
    let mut request = req("SELECT MIN(ts_ms) AS a, MAX(ts_ms) AS b FROM logs", &tmp.0);
    request.from_ms = Some(T0 + 10);
    request.to_ms = Some(T0 + 20);
    let out = execute_sql(request).unwrap();
    assert_eq!(out.rows, vec![json!({ "a": T0 + 10, "b": T0 + 20 })]);
}

#[test]
fn columns_have_their_order_types_and_text() {
    let tmp = TempDir::new("columns");
    let mut logs = store(&tmp.0, "logs", "api");
    let mut def = Definition::service("api");
    def.scope = json!({ "name": "lib" }).as_object().cloned();
    let mut rec = record(1, "e", "t", &json!({ "a": { "b": 1 }, "vela.key": "k" }));
    rec.body = Some(json!({ "x": [1] }));
    logs.write(&rec, Some(&Arc::new(def))).unwrap();
    logs.flush().unwrap();

    let mut request = req("SELECT * FROM logs", &tmp.0);
    request.encoding = OutputEncoding::Rows;
    let out = execute_sql(request).unwrap();
    assert_eq!(
        out.columns.join(" "),
        "ts_ms received_ns service level event_name trace_id span_id body attributes resource \
         scope vela_key ts_ns"
    );
    let row = out.rows[0].as_array().unwrap();
    assert_eq!(row[0], json!(T0 + 1));
    assert_eq!(row[1], json!((T0 + 1) * 1_000_000 + 7));
    assert_eq!(
        row[2..8],
        [
            json!("api"),
            json!("info"),
            json!("e"),
            json!("t"),
            json!(null),
            json!(r#"{"x":[1]}"#)
        ]
    );
    let parse = |cell: &Value| serde_json::from_str::<Value>(cell.as_str().unwrap()).unwrap();
    assert_eq!(parse(&row[8]), json!({ "a": { "b": 1 }, "vela.key": "k" }));
    assert_eq!(parse(&row[9])["service.name"], "api");
    assert_eq!(parse(&row[10]), json!({ "name": "lib" }));
    assert_eq!(row[11..], [json!("k"), json!((T0 + 1) * 1_000_000)]);
    // Without the wide columns, and without any.
    assert_eq!(
        ask("SELECT ts_ns, trace_id FROM logs", &tmp.0),
        vec![json!({ "ts_ns": (T0 + 1) * 1_000_000, "trace_id": "t" })]
    );
    assert_eq!(
        ask("SELECT COUNT(*) AS n FROM logs", &tmp.0),
        vec![json!({ "n": 1 })]
    );
}

#[test]
fn spans_leave_out_other_records() {
    let tmp = TempDir::new("spans");
    let mut spans = store(&tmp.0, "traces", "api");
    let def = Arc::new(Definition::service("api"));
    for (i, dur) in [(1_u64, 42.5_f64), (2, 180.0), (3, 7.25)] {
        let span = json!({ "otel.span": {
            "kind": 2, "status": if i == 2 { "error" } else { "ok" }, "duration_ms": dur,
            "parent_id": format!("{i:016x}")
        }});
        let mut rec = record(i * 1_000, "otel.span", "t", &span);
        rec.body = Some(json!(format!("op-{i}")));
        spans.write(&rec, Some(&def)).unwrap();
    }
    spans
        .write(&record(9, "not a span", "t", &json!({})), Some(&def))
        .unwrap();
    spans.flush().unwrap();
    let rows = ask(
        "SELECT name, kind, status, duration_ms, end_ms - ts_ms AS took, parent_span_id
         FROM spans ORDER BY duration_ms DESC",
        &tmp.0,
    );
    assert_eq!(rows.len(), 3);
    assert_eq!(
        rows[0],
        json!({
            "name": "op-2", "kind": "server", "status": "error", "duration_ms": 180.0,
            "took": 180, "parent_span_id": "0000000000000002"
        })
    );
    let columns = execute_sql(req("SELECT * FROM spans LIMIT 0", &tmp.0)).unwrap();
    assert_eq!(
        columns.columns.join(" "),
        "ts_ms end_ms duration_ms received_ns service name kind status trace_id span_id \
         parent_span_id attributes resource scope vela_key ts_ns"
    );
}

#[test]
fn the_latest_record_of_a_key_wins_and_secrets_are_scrubbed() {
    let tmp = TempDir::new("keys");
    let mut logs = store(&tmp.0, "logs", "evals");
    let def = Arc::new(Definition::service("evals"));
    // The correction has an earlier time, and does not match the filter.
    for (at, event, score) in [(10, "old", 0.2), (5, "new", 0.9)] {
        let mut rec = record(at, event, "t", &json!({ "vela.key": "k", "score": score }));
        rec.body = Some(json!("token=ghp_1234567890abcdefghijklmnopqrstuvwxyz"));
        logs.write(&rec, Some(&def)).unwrap();
        logs.flush().unwrap();
        logs.rotate_now(T0 + 20_000).unwrap();
    }
    let mut named = record(30, "x", "t", &json!({}));
    named.event_name = Some("login token=ghp_1234567890abcdefghijklmnopqrstuvwxyz".into());
    logs.write(&named, Some(&def)).unwrap();
    logs.flush().unwrap();

    let events = |filter: &str| {
        let sql = format!("SELECT event_name FROM logs WHERE {filter}");
        ask(&sql, &tmp.0)
    };
    assert_eq!(
        events("vela_key = 'k'"),
        vec![json!({ "event_name": "new" })]
    );
    assert!(events("event_name = 'old'").is_empty());
    assert!(events("body LIKE '%ghp_1234567890%'").is_empty());
    // A scrubbed name is found by the text that the table shows.
    let shown = events("event_name LIKE 'login%'")[0]["event_name"].clone();
    let shown = shown.as_str().unwrap();
    assert!(!shown.contains("ghp_"), "{shown}");
    assert_eq!(events(&format!("event_name = '{shown}'")).len(), 1);

    let mut raw = req(
        "SELECT COUNT(*) AS n FROM logs WHERE body LIKE '%ghp_%'",
        &tmp.0,
    );
    raw.force_redact = false;
    assert_eq!(execute_sql(raw).unwrap().rows, vec![json!({ "n": 1 })]);
}

#[test]
fn missing_and_damaged_stores_are_reported() {
    let tmp = TempDir::new("missing");
    let count = |table: &str, root: &Path| -> SqlOutput {
        execute_sql(req(&format!("SELECT COUNT(*) AS n FROM {table}"), root)).unwrap()
    };
    for (table, source) in [("logs", "logs"), ("spans", "traces")] {
        let out = count(table, &tmp.0.join("does-not-exist"));
        assert_eq!(out.coverage, Coverage::Unavailable);
        assert!(!out.reasons.is_empty());
        assert_eq!(out.sources_tried, [source]);
        // An empty store is an answer.
        assert_eq!(count(table, &tmp.0).coverage, Coverage::Complete);
    }
    let mut none = req("SELECT COUNT(*) AS n FROM logs", &tmp.0);
    none.data_dir = None;
    let out = execute_sql(none).unwrap();
    assert_eq!(out.coverage, Coverage::Unavailable);
    assert_eq!(out.reasons, ["no local logs store found"]);

    write_mixed(&tmp.0);
    let full = count("logs", &tmp.0);
    assert_eq!(full.rows, vec![json!({ "n": 1_200 })]);
    let files = fs::read_dir(tmp.0.join("logs/api")).unwrap();
    let mut paths = files.map(|file| file.unwrap().path());
    let sealed = paths.find(|p| p.extension().is_some_and(|e| e == "col"));
    fs::write(sealed.expect("a sealed file"), b"damaged").unwrap();
    let out = count("logs", &tmp.0);
    assert_eq!(out.coverage, Coverage::Partial);
    assert!(!out.reasons.is_empty());
}

fn write_pairs(root: &Path, traces: u64) {
    let mut logs = store(root, "logs", "runs");
    let def = Arc::new(Definition::service("runs"));
    for i in 0..2 * traces {
        let event = if i % 2 == 0 { "start" } else { "end" };
        let mut rec = record(i, event, &format!("{:032x}", i / 2 + 1), &json!({}));
        rec.body = Some(json!(format!("body {i}")));
        logs.write(&rec, Some(&def)).unwrap();
    }
    logs.flush().unwrap();
    logs.rotate_now(T0 + 100_000).unwrap();
}

#[test]
fn a_join_over_many_traces_is_right() {
    const TRACES: u64 = 3_000;
    let tmp = TempDir::new("joins");
    write_pairs(&tmp.0, TRACES);
    let by_trace = "SELECT COUNT(*) AS n, SUM(e.ts_ms - s.ts_ms) AS ms, MAX(e.body) AS body
        FROM logs s JOIN logs e ON e.trace_id = s.trace_id
        WHERE s.event_name = 'start' AND e.event_name = 'end'";
    assert_eq!(
        ask(by_trace, &tmp.0),
        vec![json!({ "n": TRACES, "ms": TRACES, "body": "body 999" })]
    );
    assert_eq!(
        ask(&format!("{by_trace} AND s.ts_ms < {}", T0 + 40), &tmp.0),
        vec![json!({ "n": 20, "ms": 20, "body": "body 9" })]
    );
    let by_time = format!(
        "SELECT COUNT(*) AS n FROM logs s JOIN logs e ON e.ts_ns = s.ts_ns + 1000000
         WHERE s.event_name = 'start' AND s.ts_ms < {} AND e.event_name = 'end'",
        T0 + 200
    );
    assert_eq!(ask(&by_time, &tmp.0), vec![json!({ "n": 100 })]);
}

/// Runs a statement and tells how many rows it gave, how many rows each scan
/// read, and its plan.
fn measure(sql: &str, root: &Path, partitions: usize) -> (usize, Vec<usize>, String) {
    let (batches, read, text) = planned(sql, root, partitions, || ());
    (batches.iter().map(RecordBatch::num_rows).sum(), read, text)
}

/// As [`measure`], with something done between the plan and its execution.
fn planned(
    sql: &str,
    root: &Path,
    partitions: usize,
    then: impl FnOnce(),
) -> (Vec<RecordBatch>, Vec<usize>, String) {
    fn scans(plan: &Arc<dyn ExecutionPlan>, out: &mut Vec<usize>) {
        if plan.downcast_ref::<StreamScan>().is_some() {
            out.push(plan.metrics().and_then(|m| m.output_rows()).unwrap_or(0));
        }
        for child in plan.children() {
            scans(child, out);
        }
    }
    let mut pace = vela_fs::interactive();
    // Fewer places than partitions, which must not wait for each other.
    pace.limits.max_threads = 2;
    let state = Arc::new(SqlState::new(
        Some(root.to_path_buf()),
        resolve_dirs(Some(root), &[], &[]),
        (None, None),
        true,
        Arc::new(pace),
        Arc::new(UnboundedMemoryPool::default()),
    ));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        let config = SessionConfig::new().with_target_partitions(partitions);
        let mut ctx = SessionContext::new_with_config(config);
        datafusion_functions_json::register_all(&mut ctx).unwrap();
        super::register(&ctx, &state, &super::Gate::new(4)).unwrap();
        let frame = ctx.sql(sql).await.unwrap();
        let task = Arc::new(frame.task_ctx());
        let plan = frame.create_physical_plan().await.unwrap();
        then();
        let batches = collect(Arc::clone(&plan), task).await.unwrap();
        let mut read = Vec::new();
        scans(&plan, &mut read);
        let text = displayable(plan.as_ref()).indent(false).to_string();
        (batches, read, text)
    })
}

#[test]
fn a_limit_stops_the_scan_early() {
    let tmp = TempDir::new("limit");
    write_pairs(&tmp.0, 10_000);
    let (rows, read, plan) = measure("SELECT body FROM logs LIMIT 5", &tmp.0, 4);
    assert_eq!((rows, read), (5, vec![5]), "{plan}");
    // With a filter, the scan ends when nobody wants its rows any more.
    let (rows, read, plan) = measure("SELECT body FROM logs WHERE body <> 'x' LIMIT 5", &tmp.0, 1);
    assert_eq!(rows, 5);
    assert!(read[0] < 1_000, "{read:?} {plan}");
    assert_eq!(ask("SELECT body FROM logs LIMIT 5", &tmp.0).len(), 5);
}

#[test]
fn a_list_of_levels_reads_no_lower_ones() {
    let tmp = TempDir::new("levels");
    let mut store = store(&tmp.0, "logs", "api");
    let def = Arc::new(Definition::service("api"));
    // The store leaves out whole blocks, so each level has a file of its own.
    for (severity, times) in [(9, 0..396), (17, 396..400)] {
        for i in times {
            let mut rec = record(i, "tick", "t", &json!({}));
            rec.severity_number = Some(severity);
            store.write(&rec, Some(&def)).unwrap();
        }
        store.flush().unwrap();
        store.rotate_now(T0 + 5_000).unwrap();
    }
    for levels in [
        "level IN ('error', 'warning')",
        "level IN ('trace', 'debug', 'info', 'warning', 'critical', 'error') AND level = 'error'",
        "level = 'error' OR level = 'critical'",
    ] {
        let sql = format!("SELECT ts_ms FROM logs WHERE {levels}");
        let (rows, read, plan) = measure(&sql, &tmp.0, 1);
        assert_eq!((rows, read), (4, vec![4]), "{plan}");
    }
}

#[test]
fn a_join_tells_the_scan_which_traces_it_wants() {
    let tmp = TempDir::new("dynamic");
    write_pairs(&tmp.0, 3_000);
    let few = format!("event_name = 'start' AND ts_ms < {}", T0 + 40);
    for sql in [
        // Either order of the sides.
        format!(
            "SELECT e.body FROM logs e JOIN logs s USING (trace_id) WHERE s.event_name = 'start' AND s.ts_ms < {}",
            T0 + 40
        ),
        format!("SELECT body FROM logs WHERE trace_id IN (SELECT trace_id FROM logs WHERE {few})"),
        format!(
            "SELECT e.body FROM (SELECT trace_id FROM logs WHERE {few} GROUP BY trace_id) s
             JOIN logs e ON e.trace_id = s.trace_id"
        ),
    ] {
        let (rows, mut read, plan) = measure(&sql, &tmp.0, 4);
        read.sort_unstable();
        assert_eq!(rows, 40, "{plan}");
        assert_eq!(read, [20, 40], "{plan}");
    }
}

#[test]
fn an_expired_query_is_partial() {
    let tmp = TempDir::new("expired");
    write_pairs(&tmp.0, 100);
    let mut late = req("SELECT COUNT(*) AS n FROM logs", &tmp.0);
    late.pace.limits.max_wall_ms = Some(0);
    let out = execute_sql(late).unwrap();
    assert_eq!(out.coverage, Coverage::Partial);
    assert_eq!(out.reasons[0], vela_compute::EXHAUSTED);
    assert!(out.reasons[1].starts_with("out of time"));
}

/// Spans of several sealed files and an active one, in no order.
fn write_spans(root: &Path, spans: u64, key: bool) -> LogFsStore {
    let mut store = store(root, "traces", "api");
    let def = Arc::new(Definition::service("api"));
    for i in 0..spans {
        let mut attributes = json!({ "otel.span": { "kind": 1, "duration_ms": 1.0 }, "n": i });
        if key {
            attributes["vela.key"] = json!(format!("k{}", i % 100));
        }
        let at = i * 7_919 % spans;
        let mut rec = record(at, "otel.span", &format!("{:032x}", i / 10), &attributes);
        rec.body = Some(json!(format!("name {}", i % 3)));
        store.write(&rec, Some(&def)).unwrap();
        if i % (spans / 4) == spans / 5 {
            store.flush().unwrap();
            store.rotate_now(T0 + spans).unwrap();
        }
    }
    store.flush().unwrap();
    store
}

#[test]
fn a_split_scan_gives_every_row_once() {
    const SPANS: u64 = 8_000;
    let tmp = TempDir::new("split");
    let mut spans = write_spans(&tmp.0, SPANS, false);
    let columns = "ts_ms, trace_id, attributes";
    for (filter, rows) in [
        ("true".to_owned(), SPANS),
        (format!("ts_ms >= {}", T0 + 1_000), SPANS - 1_000),
        (
            format!("ts_ms BETWEEN {} AND {}", T0 + 10, T0 + 5_009),
            5_000,
        ),
        ("attributes ->> 'n' = '100'".to_owned(), 1),
    ] {
        let sql = format!("SELECT DISTINCT {columns} FROM spans WHERE {filter}");
        let (found, read, plan) = measure(&sql, &tmp.0, 4);
        assert!(plan.contains("input_partitions=4"), "{plan}");
        assert_eq!((found as u64, read), (rows, vec![rows as usize]), "{plan}");
        let all = format!("SELECT {columns} FROM spans WHERE {filter} ORDER BY ts_ms, trace_id");
        assert_eq!(measure(&all, &tmp.0, 4).0 as u64, rows);
    }
    // A key that is written later may be seen by a part of the scan only.
    let mut count = |sql: &str| {
        let (batches, ..) = planned(sql, &tmp.0, 4, || {
            for at in [1, SPANS - 1] {
                let span = json!({ "otel.span": {}, "vela.key": "k" });
                let def = Arc::new(Definition::service("api"));
                spans
                    .write(&record(at, "s", "t", &span), Some(&def))
                    .unwrap();
                spans.flush().unwrap();
            }
        });
        batches.iter().map(RecordBatch::num_rows).sum::<usize>() as u64
    };
    assert_eq!(count("SELECT ts_ms FROM spans"), SPANS);
    // From then on it is one of the rows.
    assert_eq!(count("SELECT ts_ms FROM spans"), SPANS + 1);
}

#[test]
fn the_parts_of_a_split_scan_agree_on_the_latest_records() {
    let tmp = TempDir::new("keyed");
    let mut spans = write_spans(&tmp.0, 8_000, true);
    let (batches, _, plan) = planned("SELECT ts_ms FROM spans", &tmp.0, 4, || {
        for i in 0..150 {
            let span = json!({ "otel.span": {}, "vela.key": format!("k{i}") });
            let def = Arc::new(Definition::service("api"));
            let at = i * 7_919 % 8_000;
            spans
                .write(&record(at, "s", "t", &span), Some(&def))
                .unwrap();
        }
        spans.flush().unwrap();
        spans.rotate_now(T0).unwrap();
    });
    let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(rows, 100, "{plan}");
    assert!(!plan.contains("units=1"), "{plan}");
    assert_eq!(ask("SELECT ts_ms FROM spans", &tmp.0).len(), 150);
}

#[test]
fn the_latest_rows_are_found_without_reading_all() {
    const SPANS: u64 = 20_000;
    let tmp = TempDir::new("latest");
    write_spans(&tmp.0, SPANS, false);
    for (order, first) in [
        ("ts_ms DESC", T0 + SPANS - 1),
        ("ts_ns DESC", T0 + SPANS - 1),
        ("ts_ms", T0),
    ] {
        let sql = format!("SELECT ts_ms, ts_ns, attributes FROM spans ORDER BY {order} LIMIT 3");
        let (rows, read, plan) = measure(&sql, &tmp.0, 2);
        assert_eq!(rows, 3);
        assert!(read[0] < SPANS as usize / 2, "{read:?} {plan}");
        assert_eq!(ask(&sql, &tmp.0)[0]["ts_ms"], json!(first), "{order}");
    }
}

#[test]
fn filters_on_attributes_are_checked_before_rows_are_made() {
    let tmp = TempDir::new("attributes");
    write_spans(&tmp.0, 4_000, false);
    for (filter, rows) in [
        ("attributes ->> 'n' = '77'", 1),
        ("attributes ->> 'none' IS NOT NULL", 0),
        ("name = 'name 1' AND parent_span_id IS NULL", 1_333),
        ("to_timestamp_millis(ts_ms) > now() - INTERVAL '1 hour'", 0),
    ] {
        let sql = format!("SELECT ts_ms, name FROM spans WHERE {filter}");
        let (found, read, plan) = measure(&sql, &tmp.0, 1);
        assert_eq!((found, read), (rows, vec![rows]), "{plan}");
    }
}

#[test]
fn a_count_is_never_one_of_the_rows_read_in_time() {
    const SPANS: u64 = 20_000;
    let tmp = TempDir::new("count");
    write_spans(&tmp.0, SPANS, false);
    for ms in (0..60).step_by(4) {
        let mut short = req("SELECT COUNT(name) AS n FROM spans", &tmp.0);
        short.pace.limits.max_wall_ms = Some(ms);
        let out = execute_sql(short).unwrap();
        if out.truncated {
            assert_eq!(out.coverage, Coverage::Partial);
        }
        for row in &out.rows {
            assert_eq!(row["n"], SPANS, "{ms} ms: {:?}", out.reasons);
        }
    }
}

#[test]
fn columns_are_scrubbed_as_in_the_whole_record() {
    const SECRET: &str = "token=ghp_1234567890abcdefghijklmnopqrstuvwxyz";
    let tmp = TempDir::new("scrub");
    let mut spans = store(&tmp.0, "traces", "api");
    let mut def = Definition::service("api");
    def.scope = json!({ "name": SECRET }).as_object().cloned();
    let defs = [Arc::new(def), Arc::new(Definition::service(SECRET))];
    for i in 0..6 {
        let span = json!({
            "kind": 2, "status": "error", "duration_ms": 3.5, "parent_id": "p", "name": SECRET,
            "events": [{ "name": SECRET }], "password": "x"
        });
        let mut rec = record(
            i,
            "otel.span",
            "t",
            &json!({ "otel.span": span, "api_key": "x" }),
        );
        rec.attributes
            .insert("vela.key".into(), json!(format!("{i} {SECRET}")));
        rec.body = (i % 2 == 0).then(|| json!({ "text": SECRET }));
        spans.write(&rec, Some(&defs[i as usize / 2 % 2])).unwrap();
    }
    spans.flush().unwrap();
    let whole = ask("SELECT * FROM spans ORDER BY ts_ms", &tmp.0);
    assert!(!format!("{whole:?}").contains("ghp_"));
    let columns = whole[0].as_object().unwrap().keys();
    for column in columns {
        let one = ask(
            &format!("SELECT {column} FROM spans ORDER BY ts_ms"),
            &tmp.0,
        );
        let one: Vec<_> = one.iter().map(|row| &row[column]).collect();
        let all: Vec<_> = whole.iter().map(|row| &row[column]).collect();
        assert_eq!(one, all, "{column}");
    }
}

#[test]
fn a_join_with_steps_reads_only_its_traces() {
    let tmp = TempDir::new("steps");
    write_spans(&tmp.0, 4_000, false);
    let join = "FROM (SELECT trace_id FROM spans WHERE attributes ->> 'n' IN ('5', '777')) t
        JOIN steps s USING (trace_id)";
    let steps = ask(
        &format!("SELECT trace_id, step, name {join} ORDER BY trace_id, step"),
        &tmp.0,
    );
    assert_eq!(steps.len(), 20);
    for (i, step) in steps.iter().enumerate() {
        assert_eq!(step["step"], json!(i % 10 + 1));
    }
    let plan = ask(&format!("EXPLAIN ANALYZE SELECT MAX(step) {join}"), &tmp.0);
    let plan = plan[0]["plan"].as_str().unwrap();
    let mut scans = 0;
    for scan in plan
        .lines()
        .filter(|line| line.contains("StreamScan: spans"))
    {
        let rows = scan.split("output_rows=").nth(1).unwrap();
        let rows = rows.split([',', ']']).next().unwrap();
        assert!(["2", "20"].contains(&rows), "{rows} {plan}");
        scans += 1;
    }
    assert_eq!(scans, 3, "{plan}");
}

/// What a table shows must be found by that text, whatever scrubbing made of it.
#[test]
fn a_shown_text_finds_its_row() {
    let tmp = TempDir::new("shown");
    let mut logs = store(&tmp.0, "logs", "h");
    let def = Arc::new(Definition::service("h"));
    let texts = [
        "plain",
        "  spaces around  ",
        "see https://user:secret@example.com/x now",
        "GET https://example.com/?token=abcdef0123456789&x=1",
        "request { \"b\" : 1, \"a\" : \"x\" } done",
        "request { \"password\" : \"x\", \"a\" : 1 } done",
        " { \"b\" : 1 } ",
        "[ 1, 2 ]",
        "peer 10.1.2.3 left",
        "a\nAuthorization: Bearer abcdefghijklmnop\nb",
        "",
    ];
    for (i, text) in (0..).zip(texts) {
        let mut rec = record(i, "e", "t", &json!({ "text": text, "n": i }));
        rec.body = Some(json!(text));
        logs.write(&rec, Some(&def)).unwrap();
    }
    logs.flush().unwrap();
    logs.rotate_now(T0 + 20_000).unwrap();
    let all = "SELECT body, attributes ->> 'text' AS text, attributes ->> 'n' AS n FROM logs";
    let rows = ask(all, &tmp.0);
    assert_eq!(rows.len(), texts.len());
    for row in rows {
        for (column, name) in [("body", "body"), ("attributes ->> 'text'", "text")] {
            let Some(shown) = row[name].as_str() else {
                continue;
            };
            let sql = format!(
                "SELECT attributes ->> 'n' AS n FROM logs WHERE {column} = '{}'",
                shown.replace('\'', "''")
            );
            assert!(
                ask(&sql, &tmp.0).contains(&json!({ "n": row["n"] })),
                "{sql}"
            );
        }
    }
}
