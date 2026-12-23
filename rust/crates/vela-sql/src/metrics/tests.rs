use crate::state::{SqlState, resolve_dirs};
use crate::{SqlOutput, SqlRequest, execute_sql};
use datafusion::error::DataFusionError;
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
use datafusion::prelude::SessionContext;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use vela_core::protocol::OutputEncoding;
use vela_core::raw::{Kind, Sample, SampleValue, Series, Temporality};
use vela_core::{Coverage, ExpHistogram, ExplicitHistogram};
use vela_fs::{EvidenceAccess, raw};

pub(super) const T0: u64 = 1_700_000_001_000;

pub(super) struct TempDir(pub PathBuf);
impl TempDir {
    pub fn new(tag: &str) -> Self {
        let name = format!(
            "vela-sql-metrics-{tag}-{}-{}",
            std::process::id(),
            vela_fs::now_epoch_ms()
        );
        let dir = std::env::temp_dir().join(name);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

pub(super) fn request(sql: &str, data_dir: &Path) -> SqlRequest {
    SqlRequest {
        sql: sql.to_owned(),
        data_dir: Some(data_dir.to_path_buf()),
        log_dirs: Vec::new(),
        trace_dirs: Vec::new(),
        from_ms: None,
        to_ms: None,
        max_rows: 100_000,
        max_bytes: 64 << 20,
        deadline: Duration::from_secs(30),
        encoding: OutputEncoding::Objects,
        force_redact: true,
        pace: vela_fs::interactive(),
    }
}

pub(super) fn ask(sql: &str, data_dir: &Path) -> SqlOutput {
    execute_sql(request(sql, data_dir)).unwrap_or_else(|e| panic!("{sql}: {e}"))
}

/// The rows of a complete answer.
pub(super) fn rows(sql: &str, data_dir: &Path) -> Vec<Value> {
    let out = ask(sql, data_dir);
    assert_eq!(out.coverage, Coverage::Complete, "{sql}: {:?}", out.reasons);
    assert!(!out.truncated);
    out.rows
}

pub(super) fn series(service: &str, name: &str, host: &str, kind: Kind) -> Arc<Series> {
    let resource = [("service.name", service), ("host.name", host)];
    Arc::new(Series {
        service: Arc::from(service),
        resource: Arc::new(resource.map(|(k, v)| (k.into(), json!(v))).into()),
        resource_schema: Arc::from(""),
        scope: "app.metrics".into(),
        scope_version: "1.0".into(),
        scope_schema: String::new(),
        scope_labels: BTreeMap::new(),
        name: Arc::from(name),
        unit: Arc::from("1"),
        labels: [("env".into(), json!("prod"))].into(),
        kind,
    })
}

/// A sample some nanoseconds after `T0`.
pub(super) fn sample(series: &Arc<Series>, after_ns: u64, value: SampleValue) -> Sample {
    Sample {
        series: Arc::clone(series),
        start_ns: T0 * 1_000_000,
        event_ns: T0 * 1_000_000 + after_ns,
        received_ns: T0 * 1_000_000 + after_ns,
        explicit_time: true,
        flags: u32::from(matches!(value, SampleValue::Stale)),
        value,
    }
}

pub(super) fn double(value: f64) -> SampleValue {
    SampleValue::Double(value.to_bits())
}

/// Writes the samples; the last call stays in the log of the store, unless flushed.
pub(super) fn write(dir: &Path, samples: Vec<Sample>, flush: bool) {
    let now_ns = samples.iter().map(|s| s.event_ns).max().unwrap_or(0) + 1;
    let budget = raw::Budget {
        peak: 64 << 20,
        cap: 64 << 20,
        max_services: 64,
        now_ns,
        cutoff_ns: 0,
    };
    let opened_ns = (T0 - 1_000) * 1_000_000;
    let limits = raw::Limits::default();
    let mut writer = raw::Writer::open(dir, EvidenceAccess::Private, limits, opened_ns).unwrap();
    writer
        .append(samples.into_iter().map(Ok), std::iter::empty(), budget)
        .unwrap();
    if flush {
        writer.flush_on_shutdown(budget).unwrap();
    }
}

/// Three services, twelve names and all kinds of values, in blocks and in the log.
fn write_mixed(dir: &Path) {
    let sum = Kind::Sum {
        temporality: Temporality::Cumulative,
        monotonic: true,
    };
    let requests = series("api", "requests", "a", sum);
    let latency = series("api", "latency", "a", Kind::Explicit(Temporality::Delta));
    let sizes = series("api", "sizes", "a", Kind::Exponential(Temporality::Delta));
    let explicit = ExplicitHistogram {
        count: 3,
        sum: Some(4.5),
        min: None,
        max: None,
        bounds: vec![1.0],
        bucket_counts: vec![2, 1],
    };
    let mut exponential = ExpHistogram::default();
    exponential.record(1.0);
    exponential.record(2.0);
    let mut samples = vec![
        sample(&requests, 0, SampleValue::Int(9_007_199_254_740_993)),
        sample(&requests, 1_000_000, SampleValue::Stale),
        sample(&latency, 2_000_000, SampleValue::Explicit(explicit.into())),
        sample(
            &sizes,
            3_000_000,
            SampleValue::Exponential(exponential.into()),
        ),
        sample(&requests, 4_000_000, double(f64::NAN)),
    ];
    for i in 0..40_u32 {
        let service = ["api", "worker", "db"][i as usize % 3];
        let gauge = series(service, &format!("gauge_{}", i % 9), "b", Kind::Gauge);
        let after = u64::from(i) * 500_000;
        samples.push(sample(&gauge, after, double(f64::from(i))));
    }
    let rest = samples.split_off(30);
    write(dir, samples, true);
    write(dir, rest, false);
}

#[test]
fn series_keep_their_resource_and_samples_their_part_of_a_millisecond() {
    let tmp = TempDir::new("resource");
    let host = |host| series("worker", "cpu_usage", host, Kind::Gauge);
    let samples = vec![
        sample(&host("host-a"), 500_000, double(0.25)),
        sample(&host("host-b"), 750_000, double(0.75)),
    ];
    write(&tmp.0, samples, true);
    let expected = vec![
        json!({ "host": "host-a", "value": 0.25 }),
        json!({ "host": "host-b", "value": 0.75 }),
    ];
    for bound in [
        format!("m.ts_ms <= {T0}"),
        format!("m.ts_ms = {T0}"),
        format!("{} > m.ts_ms", T0 + 1),
    ] {
        let sql = format!(
            "SELECT s.resource ->> 'host.name' AS host, m.value
             FROM metric_series s JOIN metrics m ON m.series_id = s.series_id
             WHERE {bound} ORDER BY host"
        );
        assert_eq!(rows(&sql, &tmp.0), expected, "{bound}");
    }
    // The same bound from the request.
    let mut bounded = request("SELECT value FROM metrics", &tmp.0);
    (bounded.from_ms, bounded.to_ms) = (Some(T0), Some(T0));
    assert_eq!(execute_sql(bounded).unwrap().rows.len(), 2);
    let mut later = request("SELECT value FROM metrics", &tmp.0);
    later.from_ms = Some(T0 + 1);
    let later = execute_sql(later).unwrap();
    assert_eq!((later.rows.len(), later.coverage), (0, Coverage::Complete));
}

#[test]
fn every_kind_of_value() {
    let tmp = TempDir::new("kinds");
    write_mixed(&tmp.0);
    let sql = "SELECT ts_ms - 1700000001000 AS at, name, kind, value, value_int, hist_count,
                   hist_sum, hist_json, flags
               FROM metrics WHERE name IN ('requests', 'latency', 'sizes') ORDER BY ts_ms";
    let got = rows(sql, &tmp.0);
    let row = |at: u64, name: &str, kind: &str, numbers: Value, flags: u32| {
        json!([
            at, name, kind, numbers[0], numbers[1], numbers[2], numbers[3], flags
        ])
    };
    let plain: Vec<Value> = got
        .iter()
        .map(|r| {
            json!([
                r["at"],
                r["name"],
                r["kind"],
                r["value"],
                r["value_int"],
                r["hist_count"],
                r["hist_sum"],
                r["flags"]
            ])
        })
        .collect();
    let exact = 9_007_199_254_740_993_i64;
    assert_eq!(
        plain,
        [
            row(
                0,
                "requests",
                "sum",
                json!([exact as f64, exact, null, null]),
                0
            ),
            row(1, "requests", "sum", json!([null, null, null, null]), 1),
            row(2, "latency", "histogram", json!([null, null, 3, 4.5]), 0),
            row(3, "sizes", "exp_histogram", json!([null, null, 2, 3.0]), 0),
            row(4, "requests", "sum", json!([null, null, null, null]), 0),
        ]
    );
    assert_eq!(got[0]["hist_json"], Value::Null);
    let histogram: ExplicitHistogram =
        serde_json::from_str(got[2]["hist_json"].as_str().unwrap()).unwrap();
    assert_eq!(histogram.bucket_counts, [2, 1]);

    assert_eq!(
        rows(
            "SELECT * FROM metric_series WHERE name = 'requests'",
            &tmp.0
        ),
        [json!({
            "series_id": 5, "service": "api", "name": "requests", "kind": "sum",
            "temporality": "cumulative", "monotonic": 1, "unit": "1",
            "labels": r#"{"env":"prod"}"#,
            "resource": r#"{"host.name":"a","service.name":"api"}"#,
            "scope": r#"{"name":"app.metrics","version":"1.0"}"#,
        })]
    );
}

/// A limit below a filter keeps it from being pushed.
#[test]
fn pushed_filters_give_the_same_rows_as_none() {
    let tmp = TempDir::new("filters");
    write_mixed(&tmp.0);
    assert_eq!(rows("SELECT * FROM metrics", &tmp.0).len(), 45);
    let at = |ms: u64| T0 + ms;
    let mut filters: Vec<String> = [
        "name = 'gauge_1'",
        "'gauge_1' = name",
        "name = arrow_cast('gauge_1', 'Utf8View')",
        "name = arrow_cast('gauge_1', 'LargeUtf8')",
        "name IN ('gauge_1', 'gauge_2', 'latency')",
        "name NOT IN ('gauge_1', 'gauge_2')",
        "name LIKE 'gauge%'",
        "name = 'nothing'",
        "name = NULL",
        "service = 'db'",
        "service = 'db' AND name = 'gauge_2'",
        "service = 'db' OR name = 'gauge_3'",
        "kind <> 'gauge'",
        "series_id = 3",
        "series_id = -1",
        "series_id = 3.0",
        "series_id IN (1, 2, 5, 11, 400)",
        "10 / (series_id - 3) > 0 AND series_id <> 3",
        "value > 10",
        "ts_ms = -5",
        "ts_ms < 0",
        "ts_ms > -1",
        "ts_ms > 9223372036854775807",
    ]
    .map(String::from)
    .into();
    filters.extend([
        format!("ts_ms = {}", at(3)),
        format!("ts_ms IN ({}, {})", at(3), at(5)),
        format!("ts_ms >= {}", at(3)),
        format!("{} < ts_ms", at(3)),
        format!("ts_ms <= {} AND name = 'gauge_1'", at(3)),
        format!("ts_ms < {}.5", at(3)),
        format!("ts_ms BETWEEN {} AND {}", at(2), at(9)),
        format!("ts_ms NOT BETWEEN {} AND {}", at(2), at(9)),
        format!("ts_ms > {} AND ts_ms < {}", at(9), at(2)),
    ]);
    let order = "ORDER BY received_ns, series_id";
    let mut some = 0;
    for filter in &filters {
        let ask = |table: &str| {
            ask(
                &format!("SELECT * FROM {table} WHERE {filter} {order}"),
                &tmp.0,
            )
        };
        // Dividing by zero is an error or not, by the order of the conditions.
        if filter.contains('/') {
            let sql = format!("SELECT * FROM metrics WHERE {filter}");
            let _ = execute_sql(request(&sql, &tmp.0));
            continue;
        }
        let pushed = ask("metrics");
        let plain = ask("(SELECT * FROM metrics LIMIT 100000)");
        assert_eq!(pushed.coverage, Coverage::Complete, "{filter}");
        assert_eq!(pushed.rows, plain.rows, "{filter}");
        some += usize::from(!pushed.rows.is_empty());
    }
    assert!(some > 18, "{some}");
}

#[test]
fn scans_know_the_filters_and_the_join() {
    let tmp = TempDir::new("plan");
    write_mixed(&tmp.0);
    let plan = |sql: &str| {
        let plan = rows(&format!("EXPLAIN {sql}"), &tmp.0);
        let text = plan.iter().find(|r| r["plan_type"] == "physical_plan");
        let text = text.unwrap()["plan"].as_str().unwrap().to_owned();
        let scans = text.lines().filter(|l| l.contains("MetricScan"));
        (scans.map(|l| l.trim().to_owned()).collect::<Vec<_>>(), text)
    };
    // A name reaches the scan through the view. A time must not, for the sample before it counts.
    let (scans, _) =
        plan("SELECT sample, before FROM samples WHERE name = 'gauge_1' AND ts_ms > 5");
    assert!(scans[0].contains("gauge_1"), "{scans:?}");
    assert!(scans[0].contains("ts_ms=0..="), "{scans:?}");
    let (scans, _) = plan("SELECT value FROM metrics WHERE name = 'gauge_1' AND ts_ms > 5");
    assert_eq!(scans.len(), 1);
    assert!(
        scans[0].contains("ts_ms=6..=") && scans[0].contains("= gauge_1"),
        "{scans:?}"
    );

    // The series are kept, in either order, and choose the samples to read.
    for join in [
        "metrics m JOIN metric_series s",
        "metric_series s JOIN metrics m",
    ] {
        let (scans, text) = plan(&format!(
            "SELECT s.labels, m.value FROM {join} ON s.series_id = m.series_id
             WHERE s.unit = '1'"
        ));
        assert!(scans[0].starts_with("MetricScan: metric_series"), "{text}");
        assert!(scans[1].starts_with("MetricScan: metrics"), "{text}");
        assert!(scans[1].contains("DynamicFilter"), "{text}");
    }
}

#[test]
fn joins_by_series_id() {
    let tmp = TempDir::new("joins");
    write_mixed(&tmp.0);
    let sql = "SELECT COUNT(*) AS n, COUNT(DISTINCT s.series_id) AS series,
                   SUM(CASE WHEN s.name = m.name AND s.service = m.service AND s.kind = m.kind
                       THEN 1 ELSE 0 END) AS same
               FROM metrics m JOIN metric_series s ON s.series_id = m.series_id";
    assert_eq!(
        rows(sql, &tmp.0),
        [json!({ "n": 45, "series": 12, "same": 45 })]
    );
    let named = "SELECT COUNT(*) AS n FROM metrics m
                 JOIN metric_series s ON s.series_id = m.series_id WHERE m.name = 'gauge_1'";
    assert_eq!(rows(named, &tmp.0), [json!({ "n": 5 })]);
    // Chosen by a column that only the series have.
    let labelled = "SELECT COUNT(*) AS n FROM metrics m
                    JOIN metric_series s ON s.series_id = m.series_id
                    WHERE s.resource ->> 'host.name' = 'a'";
    assert_eq!(rows(labelled, &tmp.0), [json!({ "n": 5 })]);
    let missing = "SELECT COUNT(*) AS n FROM metric_series s
                   LEFT JOIN metrics m ON s.series_id = m.series_id AND m.ts_ms < 5
                   WHERE m.series_id IS NULL";
    assert_eq!(rows(missing, &tmp.0), [json!({ "n": 12 })]);
}

#[test]
fn filters_and_rows_have_the_redacted_text() {
    let tmp = TempDir::new("redact");
    let name = "token=ghp_1234567890abcdefghijklmnopqrstuvwxyz";
    let secret = series("api", name, "a", Kind::Gauge);
    write(&tmp.0, vec![sample(&secret, 0, double(1.0))], true);
    let shown = rows("SELECT DISTINCT name FROM metrics", &tmp.0)[0]["name"].clone();
    let shown = shown.as_str().unwrap();
    assert!(!shown.contains("ghp_"), "{shown}");
    for table in ["metrics", "metric_series"] {
        let count = |name: &str| {
            let sql = format!("SELECT series_id FROM {table} WHERE name = '{name}'");
            rows(&sql, &tmp.0).len()
        };
        assert_eq!((count(shown), count(name)), (1, 0), "{table}");
    }
}

#[test]
fn many_samples_in_many_batches() {
    let tmp = TempDir::new("many");
    let gauges: Vec<_> = (0..20)
        .map(|i| series("api", &format!("g{i}"), "a", Kind::Gauge))
        .collect();
    let samples = (0..50_000_u64)
        .map(|i| sample(&gauges[i as usize % 20], i * 1_000, double(1.0)))
        .collect();
    write(&tmp.0, samples, true);
    let count = "SELECT COUNT(*) AS n, SUM(value) AS total FROM metrics";
    assert_eq!(
        rows(count, &tmp.0),
        [json!({ "n": 50_000, "total": 50_000.0 })]
    );
    assert_eq!(
        rows("SELECT COUNT(*) AS n FROM metrics", &tmp.0),
        [json!({ "n": 50_000 })]
    );
    let count = "SELECT COUNT(*) AS n FROM metrics WHERE name <> 'g3'";
    assert_eq!(rows(count, &tmp.0), [json!({ "n": 47_500 })]);

    // A scan that is left early ends, and the answer is complete.
    let limited = ask("SELECT value FROM metrics LIMIT 3", &tmp.0);
    assert_eq!(
        (limited.rows.len(), limited.coverage),
        (3, Coverage::Complete)
    );

    // Out of time is said, not shown as few rows.
    let mut late = request("SELECT COUNT(*) AS n FROM metrics", &tmp.0);
    late.pace.limits.max_wall_ms = Some(0);
    let late = execute_sql(late).unwrap();
    assert_ne!(late.coverage, Coverage::Complete);
    assert!(late.reasons.contains(&vela_compute::EXHAUSTED.to_owned()));
}

#[test]
fn coverage_of_a_store_without_metrics() {
    let tmp = TempDir::new("missing");
    for table in ["metrics", "metric_series"] {
        let sql = format!("SELECT COUNT(*) AS n FROM {table}");
        // The store is there and never had metrics.
        let empty = ask(&sql, &tmp.0);
        assert_eq!(empty.coverage, Coverage::Complete);
        assert_eq!(empty.rows, [json!({ "n": 0 })]);
        assert_eq!(empty.sources_tried, ["metrics"]);

        let missing = ask(&sql, &tmp.0.join("does-not-exist"));
        assert_eq!(missing.coverage, Coverage::Unavailable);
        assert_eq!(missing.reasons, ["raw metrics unavailable"]);
    }
    // A query without these tables does not look for them.
    let other = ask("SELECT 1 AS one", &tmp.0.join("does-not-exist"));
    assert_eq!(other.coverage, Coverage::Complete);
    assert!(other.sources_tried.is_empty());

    std::fs::write(tmp.0.join(raw::ROOT), "not a directory").unwrap();
    let broken = ask("SELECT * FROM metrics", &tmp.0);
    assert_eq!(broken.coverage, Coverage::Unavailable);
    assert!(!broken.reasons.is_empty());
}

#[test]
fn damage_is_partial() {
    let tmp = TempDir::new("damage");
    write_mixed(&tmp.0);
    for entry in std::fs::read_dir(tmp.0.join(raw::ROOT)).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_string_lossy();
        if name.starts_with("block-") {
            std::fs::write(&path, b"damaged").unwrap();
        }
    }
    for table in ["metrics", "metric_series"] {
        let out = ask(&format!("SELECT * FROM {table}"), &tmp.0);
        assert_eq!(out.coverage, Coverage::Partial, "{table}");
        assert!(!out.reasons.is_empty());
    }
}

#[tokio::test]
async fn the_snapshot_counts_as_memory() {
    let tmp = TempDir::new("memory");
    write_mixed(&tmp.0);
    let memory: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1_000));
    let state = Arc::new(SqlState::new(
        Some(tmp.0.clone()),
        resolve_dirs(Some(&tmp.0), &[], &[]),
        (None, None),
        true,
        Arc::new(vela_fs::interactive()),
        memory,
    ));
    let ctx = SessionContext::new();
    super::register(&ctx, &state).unwrap();
    let frame = ctx.sql("SELECT * FROM metrics").await.unwrap();
    let error = frame.collect().await.unwrap_err();
    let error = error.find_root();
    assert!(
        matches!(error, DataFusionError::ResourcesExhausted(_)),
        "{error}"
    );
}
