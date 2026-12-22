use super::*;
use serde_json::json;
use std::collections::BTreeMap;
use std::fs;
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

#[test]
fn sandbox_blocks_mutations_multi_statements_and_load_extension() {
    let tmp = TempDir::new("sandbox");
    for bad in [
        "",
        "   ",
        "SELECT 1; SELECT 2",
        "SELECT 1; DROP TABLE logs",
        "CREATE TABLE evil (x INT)",
        "CREATE TEMP TABLE evil (x INT)",
        "DROP VIEW annotations",
        "INSERT INTO logs VALUES (1,1,'a','info',null,null,null,'x','{}','{}','{}',null)",
        "ATTACH DATABASE '/tmp/x.db' AS x",
        "PRAGMA journal_mode = WAL",
        "VACUUM",
        "SELECT load_extension('/tmp/evil.so')",
    ] {
        let res = execute_sql(req(bad, &tmp.0));
        assert!(res.is_err(), "expected refusal for `{bad}`, got: {res:?}");
    }

    // Trailing semicolon and SQL comments on a single SELECT are allowed.
    let ok = execute_sql(req("-- comment\nSELECT 1 + 1 AS sum; /* ok */", &tmp.0)).unwrap();
    assert_eq!(ok.coverage, Coverage::Complete);
    assert_eq!(ok.rows, vec![json!({ "sum": 2 })]);

    // Linear-time REGEXP works.
    let rx = execute_sql(req(
        "SELECT 'hello-42' REGEXP '^hello-[0-9]+$' AS m",
        &tmp.0,
    ))
    .unwrap();
    assert_eq!(rx.rows, vec![json!({ "m": 1 })]);
}

#[test]
fn logs_annotations_vela_key_and_presqlite_redaction() {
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
        "SELECT name, score_value, score_label, vela_key, resource ->> '$.\"cloud.region\"' AS region FROM annotations",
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

    // Pre-SQLite scrubbing prevents querying secrets via LIKE or substr.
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
            "SELECT json_extract(s.resource, '$.\"host.name\"') AS host, m.value \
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
    let err = execute_sql(req("SELECT 1 AS a, 2 AS a", &tmp.0));
    assert!(err.is_err());
    assert!(err.unwrap_err().to_string().contains("duplicate column"));

    let mut rows_req = req("SELECT 1 AS a, 2 AS a", &tmp.0);
    rows_req.encoding = OutputEncoding::Rows;
    let ok = execute_sql(rows_req).unwrap();
    assert_eq!(ok.columns, vec!["a", "a"]);
    assert_eq!(ok.rows, vec![json!([1, 2])]);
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
