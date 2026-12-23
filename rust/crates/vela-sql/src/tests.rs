use super::*;
use serde_json::{Map, json};
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::sync::Arc;
use vela_core::raw::{Kind, Sample, SampleValue, Series};
use vela_core::{Definition, LocalSink, LogRecord};
use vela_fs::{EvidenceAccess, LogFsStore, Policy, raw};

struct TempDir(PathBuf);
impl TempDir {
    fn new(tag: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "vela-sql-test-{tag}-{}-{}",
            std::process::id(),
            vela_fs::now_epoch_ms()
        ));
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
        max_rows: 1_000,
        max_bytes: 1_048_576,
        deadline: Duration::from_secs(10),
        encoding: OutputEncoding::Objects,
        force_redact: true,
        pace: vela_fs::interactive(),
    }
}

/// `engine::tests` has the statements that `DataFusion` itself could run.
#[test]
fn statements_of_other_databases_are_refused() {
    let tmp = TempDir::new("sandbox");
    for bad in [
        "SELECT 1; DROP TABLE logs",
        "CREATE TEMP TABLE evil (x INT)",
        "DROP VIEW annotations",
        "INSERT INTO logs VALUES (1,1,'a','info',null,null,null,'x','{}','{}','{}',null,1)",
        "ATTACH DATABASE '/tmp/x.db' AS x",
        "PRAGMA journal_mode = WAL",
        "VACUUM",
        "SELECT load_extension('/tmp/evil.so')",
    ] {
        let res = execute_sql(req(bad, &tmp.0));
        assert!(res.is_err(), "expected refusal for `{bad}`, got: {res:?}");
    }
    let rx = execute_sql(req("SELECT 'hello-42' ~ '^hello-[0-9]+$' AS m", &tmp.0)).unwrap();
    assert_eq!(rx.rows, vec![json!({ "m": true })]);
}

#[test]
fn annotations_keep_the_latest_key_and_secrets_never_reach_sql() {
    let tmp = TempDir::new("logs-keys-redact");
    let log_dir = tmp.0.join("logs").join("evals");
    fs::create_dir_all(&log_dir).unwrap();

    let policy = Policy {
        retain_seconds: 0,
        rotate_seconds: 3600,
        segment_bytes: 8 * 1024,
        max_bytes: 2 * 1024 * 1024,
        zstd_level: 1,
        seal_idle_seconds: 0,
        sync_interval_ms: 0,
        keep: true,
    };
    let mut store = LogFsStore::open(&log_dir, Some(policy)).unwrap();
    let mut def = Definition::service("evals");
    if let Some(attrs) = def
        .resource
        .as_mut()
        .and_then(|r| r.get_mut("attributes"))
        .and_then(Value::as_object_mut)
    {
        attrs.insert("cloud.region".into(), json!("us-east-1"));
    }
    let def = Arc::new(def);

    // Write gen 1 evaluation record with score 0.2 and a bearer secret.
    let mut attrs1 = Map::new();
    attrs1.insert("vela.key".into(), json!("eval:run1:q1"));
    attrs1.insert("gen_ai.evaluation.name".into(), json!("accuracy"));
    attrs1.insert("gen_ai.evaluation.score.value".into(), json!(0.2));
    attrs1.insert("gen_ai.evaluation.score.label".into(), json!("fail"));
    let rec1 = LogRecord {
        time_unix_nano: Some(1_700_000_010_000_000_000),
        received_unix_nano: 1_700_000_010_000_000_000,
        severity_number: Some(17),
        event_name: Some("gen_ai.evaluation.result".into()),
        body: Some(json!(
            "old fail Authorization: Bearer ghp_abcdefghijklmnopqrstuvwxyz1234567890"
        )),
        attributes: attrs1,
        ..Default::default()
    };
    store.write(&rec1, Some(&def)).unwrap();
    store.flush().unwrap();
    store.rotate_now(1_700_000_015_000).unwrap();

    // Write gen 2 correction with EARLIER event timestamp and score 0.9!
    let mut attrs2 = Map::new();
    attrs2.insert("vela.key".into(), json!("eval:run1:q1"));
    attrs2.insert("gen_ai.evaluation.name".into(), json!("accuracy"));
    attrs2.insert("gen_ai.evaluation.score.value".into(), json!(0.9));
    attrs2.insert("gen_ai.evaluation.score.label".into(), json!("pass"));
    let rec2 = LogRecord {
        time_unix_nano: Some(1_700_000_005_000_000_000),
        received_unix_nano: 1_700_000_020_000_000_000,
        severity_number: Some(9),
        event_name: Some("gen_ai.evaluation.result".into()),
        body: Some(json!(
            "fixed pass token=ghp_1234567890abcdefghijklmnopqrstuvwxyz"
        )),
        attributes: attrs2,
        ..Default::default()
    };
    store.write(&rec2, Some(&def)).unwrap();
    store.flush().unwrap();
    drop(store);

    // `annotations` view sees ONLY the latest corrected version (score 0.9, pass),
    // and `resource` exposes flat OTLP resource attributes consistent with `metric_series`.
    let out = execute_sql(req(
        "SELECT name, score_value, score_label, vela_key, resource ->> 'cloud.region' AS region FROM annotations",
        &tmp.0,
    ))
    .unwrap();
    assert_eq!(out.coverage, Coverage::Complete);
    assert!(!out.truncated);
    assert_eq!(
        out.rows,
        vec![json!({
            "name": "accuracy",
            "score_value": 0.9,
            "score_label": "pass",
            "vela_key": "eval:run1:q1",
            "region": "us-east-1"
        })]
    );

    // Secrets are scrubbed before SQL sees the text, so no query can test for them.
    let leak = execute_sql(req(
        "SELECT COUNT(*) AS n FROM logs WHERE body LIKE '%ghp_1234567890%'",
        &tmp.0,
    ))
    .unwrap();
    assert_eq!(leak.rows, vec![json!({ "n": 0 })]);
}

#[test]
fn metric_series_preserves_resource_and_metrics_keeps_subms_samples() {
    let tmp = TempDir::new("metrics-q27");
    let now_ns = 1_700_000_000_000_000_000_u64;
    let mut w = raw::Writer::open(
        &tmp.0,
        EvidenceAccess::Private,
        raw::Limits::default(),
        now_ns,
    )
    .unwrap();

    let mk_series = |host: &str| {
        let mut resource = BTreeMap::new();
        resource.insert("service.name".into(), json!("worker"));
        resource.insert("host.name".into(), json!(host));
        let mut labels = BTreeMap::new();
        labels.insert("env".into(), json!("prod"));
        Arc::new(Series {
            service: Arc::from("worker"),
            resource: Arc::new(resource),
            resource_schema: Arc::from(""),
            scope: "app.metrics".into(),
            scope_version: "1.0".into(),
            scope_schema: String::new(),
            scope_labels: BTreeMap::new(),
            name: Arc::from("cpu_usage"),
            unit: Arc::from("1"),
            labels,
            kind: Kind::Gauge,
        })
    };
    let s_a = mk_series("host-a");
    let s_b = mk_series("host-b");
    let ts_ms = 1_700_000_001_000_u64;
    let samples = vec![
        Sample {
            series: s_a,
            start_ns: ts_ms * 1_000_000,
            // Sub-millisecond offset (+500_000 ns) inside `ts_ms`!
            event_ns: ts_ms * 1_000_000 + 500_000,
            received_ns: ts_ms * 1_000_000 + 500_000,
            explicit_time: true,
            flags: 0,
            value: SampleValue::Double(0.25_f64.to_bits()),
        },
        Sample {
            series: s_b,
            start_ns: ts_ms * 1_000_000,
            event_ns: ts_ms * 1_000_000 + 750_000,
            received_ns: ts_ms * 1_000_000 + 750_000,
            explicit_time: true,
            flags: 0,
            value: SampleValue::Double(0.75_f64.to_bits()),
        },
    ];
    let budget = raw::Budget {
        peak: 64 * 1024 * 1024,
        cap: 64 * 1024 * 1024,
        max_services: 64,
        now_ns: ts_ms * 1_000_000 + 1_000_000,
        cutoff_ns: 0,
    };
    w.append(samples.into_iter().map(Ok), std::iter::empty(), budget)
        .unwrap();
    w.flush_on_shutdown(budget).unwrap();
    drop(w);

    // Two series differing ONLY in `resource` must stay distinct in `metric_series` (Q27 invariant).
    let out = execute_sql(req(
        &format!(
            "SELECT s.resource ->> 'host.name' AS host, m.value \
             FROM metric_series s JOIN metrics m ON m.series_id = s.series_id \
             WHERE m.ts_ms <= {ts_ms} ORDER BY host"
        ),
        &tmp.0,
    ))
    .unwrap();
    assert_eq!(out.coverage, Coverage::Complete);
    assert_eq!(
        out.rows,
        vec![
            json!({ "host": "host-a", "value": 0.25 }),
            json!({ "host": "host-b", "value": 0.75 }),
        ]
    );
}

#[test]
fn duplicate_column_rejected_in_objects_encoding_and_allowed_in_rows() {
    let tmp = TempDir::new("dup-col");
    let sql = "SELECT x.a, y.a FROM (SELECT 1 AS a) x, (SELECT 2 AS a) y";
    let err = execute_sql(req(sql, &tmp.0)).unwrap_err().to_string();
    assert!(err.contains("duplicate column"), "{err}");

    let mut rows_req = req(sql, &tmp.0);
    rows_req.encoding = OutputEncoding::Rows;
    let ok = execute_sql(rows_req).unwrap();
    assert_eq!(ok.columns, vec!["a", "a"]);
    assert_eq!(ok.rows, vec![json!([1, 2])]);

    // One alias given twice is refused by `DataFusion` itself, in each encoding.
    for encoding in [OutputEncoding::Objects, OutputEncoding::Rows] {
        let mut twice = req("SELECT 1 AS a, 2 AS a", &tmp.0);
        twice.encoding = encoding;
        let err = execute_sql(twice).unwrap_err().to_string();
        assert!(err.contains("unique expression names"), "{err}");
        assert!(err.contains("alias"), "{err}");
    }
}

#[test]
fn spans_table_query_limit_truncation_and_inaccessible_dir_unavailable() {
    let tmp = TempDir::new("spans-and-cov");
    let trace_dir = tmp.0.join("traces").join("api");
    fs::create_dir_all(&trace_dir).unwrap();
    let mut store = LogFsStore::open(&trace_dir, None).unwrap();
    let def = Arc::new(Definition::service("api"));
    for (idx, dur) in [(1_u64, 42.5_f64), (2, 180.0), (3, 7.25)] {
        let mut attrs = Map::new();
        attrs.insert(
            "otel.span".into(),
            json!({
                "name": format!("op-{idx}"),
                "kind": 2,
                "status": if idx == 2 { "error" } else { "ok" },
                "start_unix_nano": (1_700_000_000_000 + idx * 1000) * 1_000_000,
                "end_unix_nano": (1_700_000_000_000 + idx * 1000 + dur as u64) * 1_000_000,
                "duration_ms": dur,
                "parent_id": format!("{:016x}", idx)
            }),
        );
        let rec = LogRecord {
            time_unix_nano: Some((1_700_000_000_000 + idx * 1000) * 1_000_000),
            received_unix_nano: (1_700_000_000_000 + idx * 1000) * 1_000_000,
            event_name: Some("otel.span".into()),
            body: Some(json!(format!("op-{idx}"))),
            trace_id: Some("0123456789abcdef0123456789abcdef".into()),
            span_id: Some(format!("{:016x}", idx + 10)),
            attributes: attrs,
            ..Default::default()
        };
        store.write(&rec, Some(&def)).unwrap();
    }
    store.flush().unwrap();
    drop(store);

    let spans = execute_sql(req(
        "SELECT name, kind, status, duration_ms, parent_span_id FROM spans ORDER BY duration_ms DESC",
        &tmp.0,
    ))
    .unwrap();
    assert_eq!(spans.coverage, Coverage::Complete);
    assert!(!spans.truncated);
    assert_eq!(spans.rows.len(), 3);
    assert_eq!(spans.rows[0]["name"], "op-2");
    assert_eq!(spans.rows[0]["kind"], "server");
    assert_eq!(spans.rows[0]["status"], "error");
    assert_eq!(spans.rows[0]["duration_ms"], 180.0);
    assert_eq!(spans.rows[0]["parent_span_id"], "0000000000000002");

    // Truncation when row count exceeds max_rows sets truncated=true while keeping complete coverage.
    let mut lim = req("SELECT name FROM spans ORDER BY name", &tmp.0);
    lim.max_rows = 2;
    let lim_out = execute_sql(lim).unwrap();
    assert_eq!(lim_out.coverage, Coverage::Complete);
    assert!(lim_out.truncated);
    assert_eq!(lim_out.rows.len(), 2);

    // Nonexistent data_dir must report Coverage::Unavailable instead of silent empty complete.
    let missing = tmp.0.join("does-not-exist");
    let miss_out = execute_sql(req("SELECT COUNT(*) AS n FROM logs", &missing)).unwrap();
    assert_eq!(miss_out.coverage, Coverage::Unavailable);
    assert!(
        !miss_out.reasons.is_empty(),
        "expected unavailable reason for missing data dir"
    );
}

/// Two trials of one task, each with a tool call, an event, a log and a grade
/// that was corrected later.
fn write_trials(root: &Path) {
    const START: u64 = 1_700_000_000_000_000_000;
    let traces = root.join("traces").join("harness");
    let logs = root.join("logs").join("harness");
    fs::create_dir_all(&traces).unwrap();
    fs::create_dir_all(&logs).unwrap();
    let mut spans = LogFsStore::open(&traces, None).unwrap();
    let mut records = LogFsStore::open(&logs, None).unwrap();
    let def = Arc::new(Definition::service("harness"));
    let base = |at: u64, trace: &str, span: &str, attributes: Value| LogRecord {
        time_unix_nano: Some(START + at),
        received_unix_nano: START + 1_000_000_000,
        trace_id: Some(trace.into()),
        span_id: Some(span.into()),
        attributes: attributes.as_object().unwrap().clone(),
        ..Default::default()
    };
    for (trace, variant, tools) in [
        ("a1", "old", ["read", "edit"]),
        ("b1", "new", ["read", "test"]),
    ] {
        // Children are written before their parent, as exporters do. The first
        // one starts in the same millisecond as the root.
        for (i, tool) in tools.into_iter().enumerate() {
            let at = 1_000 + i as u64 * 5_000_000;
            let mut span = base(
                at,
                trace,
                &format!("{trace}-{i}"),
                json!({ "otel.span": {
                    "status": "ok", "duration_ms": 1.0, "parent_id": format!("{trace}-root"),
                    "events": [{
                        "name": "output", "time_unix_nano": (START + at + 500_000).to_string(),
                        "attributes": { "text": format!("{tool} said hello") }
                    }]
                }}),
            );
            span.event_name = Some("otel.span".into());
            span.body = Some(json!(tool));
            spans.write(&span, Some(&def)).unwrap();
        }
        let mut root = base(
            0,
            trace,
            &format!("{trace}-root"),
            json!({
                "task.id": "t1", "task.version": "2", "variant": variant, "attempt": 1,
                "assignment": "random", "session.id": format!("s-{trace}"),
                "otel.span": { "status": "ok", "duration_ms": 9.0 }
            }),
        );
        root.event_name = Some("otel.span".into());
        root.body = Some(json!("trial"));
        spans.write(&root, Some(&def)).unwrap();

        let mut log = base(20_000_000, trace, &format!("{trace}-root"), json!({}));
        log.body = Some(json!(format!("finished {variant}")));
        log.severity_number = Some(9);
        records.write(&log, Some(&def)).unwrap();
        for score in [0.0, if variant == "new" { 1.0 } else { 0.5 }] {
            let mut grade = base(
                21_000_000,
                trace,
                &format!("{trace}-root"),
                json!({
                    "vela.key": format!("{trace}/pass/tests@1"),
                    "gen_ai.evaluation.name": "pass", "gen_ai.evaluation.score.value": score,
                    "vela.grader": "tests", "vela.grader.version": "1", "vela.evidence": "exit code"
                }),
            );
            grade.event_name = Some("gen_ai.evaluation.result".into());
            records.write(&grade, Some(&def)).unwrap();
        }
    }
    spans.flush().unwrap();
    records.flush().unwrap();
}

#[test]
fn trials_steps_and_annotations_answer_which_variant_did_better() {
    let tmp = TempDir::new("trials");
    write_trials(&tmp.0);
    let ask = |sql: &str| {
        let out = execute_sql(req(sql, &tmp.0)).unwrap();
        assert_eq!(out.coverage, Coverage::Complete, "{:?}", out.reasons);
        out.rows
    };

    assert_eq!(
        ask(
            "SELECT trace_id, task_id, task_version, variant, attempt, assignment, session_id
             FROM trials ORDER BY variant DESC LIMIT 1"
        ),
        vec![json!({
            "trace_id": "a1", "task_id": "t1", "task_version": "2", "variant": "old",
            "attempt": 1, "assignment": "random", "session_id": "s-a1"
        })]
    );

    // In order of time below a millisecond, and without the annotations.
    let steps = |filter: &str| {
        let rows = ask(&format!(
            "SELECT step, type, name, body FROM steps WHERE {filter} ORDER BY trace_id, step"
        ));
        let row = |r: &Value| json!([r["step"], r["type"], r["name"], r["body"]]);
        rows.iter().map(row).collect::<Vec<_>>()
    };
    assert_eq!(
        steps("trace_id = 'a1'"),
        vec![
            json!([1, "span", "trial", null]),
            json!([2, "span", "read", null]),
            json!([3, "event", "output", null]),
            json!([4, "span", "edit", null]),
            json!([5, "event", "output", null]),
            json!([6, "log", null, "finished old"]),
        ]
    );
    // A page keeps the numbers of the whole path.
    assert_eq!(steps("trace_id = 'a1' AND step BETWEEN 3 AND 4").len(), 2);
    assert_eq!(
        steps("trace_id = 'a1' AND step BETWEEN 3 AND 4")[1],
        json!([4, "span", "edit", null])
    );

    // Search in the trials that a query chose.
    assert_eq!(
        ask("SELECT trace_id, step FROM steps
             WHERE trace_id IN (SELECT trace_id FROM trials WHERE variant = 'new')
                 AND attributes ~ 'test said'"),
        vec![json!({ "trace_id": "b1", "step": 5 })]
    );

    // Two trials side by side.
    let diff = ask(
        "SELECT json_get_int(pair, 0) AS a, json_get_int(pair, 1) AS b, pair ->> 2 AS label
         FROM (SELECT unnest(json_get_array(path_diff(trace_id = 'b1', step, name))) AS pair
             FROM steps WHERE trace_id IN ('a1', 'b1') AND type = 'span')",
    );
    assert_eq!(
        diff,
        vec![
            json!({ "a": 1, "b": 1, "label": "trial" }),
            json!({ "a": 2, "b": 2, "label": "read" }),
            json!({ "a": 4, "b": null, "label": "edit" }),
            json!({ "a": null, "b": 4, "label": "test" }),
        ]
    );

    // The corrected grades, compared by task.
    let compared = ask(
        "SELECT paired_diff_ci(a.score_value, t.variant = 'new', t.task_id) AS r
         FROM trials t JOIN annotations a USING (trace_id)
         WHERE a.name = 'pass' AND a.grader = 'tests' AND a.grader_version = '1'",
    );
    let result: Value = serde_json::from_str(compared[0]["r"].as_str().unwrap()).unwrap();
    assert_eq!(result["estimate"], 0.5);
    assert_eq!(result["pairs"], 1);
    assert_eq!(result["lo"], Value::Null);
}

#[test]
fn steps_of_one_trace_read_only_that_trace() {
    let tmp = TempDir::new("steps-plan");
    write_trials(&tmp.0);
    for (trace, ids) in [("= 'a1'", 1), ("IN ('a1', 'b1')", 2)] {
        let sql = format!("EXPLAIN SELECT step, name FROM steps WHERE trace_id {trace}");
        let out = execute_sql(req(&sql, &tmp.0)).unwrap();
        let physical = out.rows.iter().find(|r| r["plan_type"] == "physical_plan");
        let plan = physical.unwrap()["plan"].as_str().unwrap();
        // Spans, their events, and logs.
        let scans: Vec<_> = plan.lines().filter(|l| l.contains("StreamScan")).collect();
        assert_eq!(scans.len(), 3, "{plan}");
        let wanted = format!("trace_ids=Some({ids})");
        assert!(scans.iter().all(|line| line.contains(&wanted)), "{plan}");
    }
}

/// The rows come from an active file; `streams::tests` joins sealed ones.
#[test]
fn a_join_over_many_traces_is_right_with_little_memory() {
    const TRACES: u64 = 3_000;
    let tmp = TempDir::new("joins");
    let dir = tmp.0.join("logs").join("runs");
    fs::create_dir_all(&dir).unwrap();
    let mut store = LogFsStore::open(&dir, None).unwrap();
    let def = Arc::new(Definition::service("runs"));
    for i in 0..2 * TRACES {
        let record = LogRecord {
            time_unix_nano: Some((1_700_000_000_000 + i) * 1_000_000),
            received_unix_nano: (1_700_000_000_000 + i) * 1_000_000,
            event_name: Some(if i % 2 == 0 { "start" } else { "end" }.into()),
            body: Some(json!(format!("body {i}"))),
            trace_id: Some(format!("{:032x}", i / 2 + 1)),
            ..Default::default()
        };
        store.write(&record, Some(&def)).unwrap();
    }
    store.flush().unwrap();
    drop(store);

    let by_trace = "SELECT COUNT(*) AS n, SUM(e.ts_ms - s.ts_ms) AS ms, MAX(e.body) AS body
        FROM logs s JOIN logs e ON e.trace_id = s.trace_id
        WHERE s.event_name = 'start' AND e.event_name = 'end'";
    let out = execute_sql(req(by_trace, &tmp.0)).unwrap();
    assert_eq!(out.coverage, Coverage::Complete, "{:?}", out.reasons);
    assert_eq!(
        out.rows,
        vec![json!({ "n": TRACES, "ms": TRACES, "body": "body 999" })]
    );

    // With the least memory, the answer is the same.
    let mut small = req(&format!("{by_trace} AND s.ts_ms < 1700000000040"), &tmp.0);
    small.pace.limits.max_memory_bytes = 65_536;
    let out = execute_sql(small).unwrap();
    assert_eq!(out.coverage, Coverage::Complete, "{:?}", out.reasons);
    assert_eq!(
        out.rows,
        vec![json!({ "n": 20, "ms": 20, "body": "body 9" })]
    );
}
