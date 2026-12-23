use crate::state::{SqlState, resolve_dirs};
use crate::{SqlRequest, execute_sql, late, metrics, streams};
use datafusion::arrow::array::RecordBatch;
use datafusion::execution::memory_pool::UnboundedMemoryPool;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::physical_plan::{ExecutionPlan, collect, displayable};
use datafusion::prelude::{SessionConfig, SessionContext};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use vela_core::protocol::OutputEncoding;
use vela_core::raw::{Kind, Sample, SampleValue, Series};
use vela_core::{Coverage, Definition, LocalSink as _, LogRecord};
use vela_fs::{EvidenceAccess, LogFsStore, Policy, raw};

const T0: u64 = 1_700_000_000_000;
const ROWS: u64 = 400;

struct TempDir(PathBuf);
impl TempDir {
    fn new(tag: &str) -> Self {
        let name = format!("vela-sql-late-{tag}-{}", std::process::id());
        let dir = std::env::temp_dir().join(name);
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A log, a span and a sample every second. Second 150 has the largest sample,
/// and an event named `peak`.
fn write(root: &Path) {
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
    let def = Arc::new(Definition::service("api"));
    for signal in ["logs", "traces"] {
        let dir = root.join(signal).join("api");
        std::fs::create_dir_all(&dir).unwrap();
        let mut store = LogFsStore::open(&dir, Some(policy.clone())).unwrap();
        for i in 0..ROWS {
            let at = (T0 + i * 1_000) * 1_000_000 + 500;
            let event = if i == 150 { "peak" } else { "tick" };
            let mut attributes = json!({ "n": i });
            if signal == "traces" {
                attributes["otel.span"] = json!({ "name": event, "duration_ms": 1 });
            }
            let record = LogRecord {
                time_unix_nano: Some(at),
                received_unix_nano: at,
                event_name: Some(event.into()),
                trace_id: Some(format!("{:032x}", i / 4)),
                attributes: attributes.as_object().unwrap().clone(),
                ..Default::default()
            };
            store.write(&record, Some(&def)).unwrap();
        }
        store.flush().unwrap();
    }
    let load = Arc::new(Series {
        service: Arc::from("api"),
        resource: Arc::new([("service.name".into(), json!("api"))].into()),
        resource_schema: Arc::from(""),
        scope: String::new(),
        scope_version: String::new(),
        scope_schema: String::new(),
        scope_labels: std::collections::BTreeMap::new(),
        name: Arc::from("load"),
        unit: Arc::from("1"),
        labels: std::collections::BTreeMap::new(),
        kind: Kind::Gauge,
    });
    let samples = (0..ROWS).map(|i| {
        let event_ns = (T0 + i * 1_000) * 1_000_000;
        let value: f64 = if i == 150 { 9.0 } else { 1.0 };
        Ok(Sample {
            series: Arc::clone(&load),
            start_ns: event_ns,
            event_ns,
            received_ns: event_ns,
            explicit_time: true,
            flags: 0,
            value: SampleValue::Double(value.to_bits()),
        })
    });
    let budget = raw::Budget {
        peak: 64 << 20,
        cap: 64 << 20,
        max_services: 64,
        now_ns: (T0 + ROWS * 1_000) * 1_000_000,
        cutoff_ns: 0,
    };
    let limits = raw::Limits::default();
    let opened_ns = (T0 - 1_000) * 1_000_000;
    let mut writer = raw::Writer::open(root, EvidenceAccess::Private, limits, opened_ns).unwrap();
    writer.append(samples, std::iter::empty(), budget).unwrap();
}

fn ask(sql: &str, root: &Path) -> (Vec<Value>, Vec<String>) {
    let out = execute_sql(SqlRequest {
        sql: sql.to_owned(),
        data_dir: Some(root.to_path_buf()),
        log_dirs: Vec::new(),
        trace_dirs: Vec::new(),
        from_ms: None,
        to_ms: None,
        max_rows: 100_000,
        max_bytes: 64 << 20,
        deadline: Duration::from_mins(1),
        encoding: OutputEncoding::Rows,
        force_redact: true,
        pace: vela_fs::interactive(),
    })
    .unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert_eq!(out.coverage, Coverage::Complete, "{sql}: {:?}", out.reasons);
    assert!(!out.truncated);
    (out.rows, out.sources_tried)
}

/// The number of rows of the answer, those that each scan of a stream read, and the plan.
fn measure(sql: &str, root: &Path) -> (usize, Vec<usize>, String) {
    fn scans(plan: &Arc<dyn ExecutionPlan>, out: &mut Vec<usize>) {
        if plan.name() == "StreamScan" {
            out.push(plan.metrics().and_then(|m| m.output_rows()).unwrap_or(0));
        }
        for child in plan.children() {
            scans(child, out);
        }
    }
    let state = Arc::new(SqlState::new(
        Some(root.to_path_buf()),
        resolve_dirs(Some(root), &[], &[]),
        (None, None),
        true,
        Arc::new(vela_fs::interactive()),
        Arc::new(UnboundedMemoryPool::default()),
    ));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        let session = SessionStateBuilder::new_with_default_features()
            .with_config(SessionConfig::new().with_target_partitions(4))
            .with_physical_optimizer_rules(late::rules())
            .build();
        let ctx = SessionContext::new_with_state(session);
        streams::register(&ctx, &state, &streams::Gate::new(4)).unwrap();
        metrics::register(&ctx, &state).unwrap();
        let frame = ctx.sql(sql).await.unwrap();
        let task = Arc::new(frame.task_ctx());
        let plan = frame.create_physical_plan().await.unwrap();
        let batches = collect(Arc::clone(&plan), task).await.unwrap();
        let mut read = Vec::new();
        scans(&plan, &mut read);
        read.sort_unstable();
        let text = displayable(plan.as_ref()).indent(false).to_string();
        (batches.iter().map(RecordBatch::num_rows).sum(), read, text)
    })
}

/// A window from a CTE: `lo` and `hi`.
const PEAK: &str = "WITH w AS (SELECT ts_ms - 5000 AS lo, ts_ms + 5000 AS hi, ts_ns AS ns, service
     FROM logs WHERE event_name = 'peak' LIMIT 1)";
/// The ten seconds with the highest load.
const LOAD: &str = "WITH w AS (SELECT ts_ms / 10000 * 10000 AS lo FROM metrics
     WHERE name = 'load' GROUP BY 1 ORDER BY avg(value) DESC LIMIT 1)";

#[test]
fn late_bounds_give_the_same_rows() {
    let tmp = TempDir::new("same");
    write(&tmp.0);
    // The condition stands for `{}`; a random part of it keeps every bound away.
    let max = "(SELECT max(ts_ms) FROM logs)";
    let peak = "(SELECT ts_ms FROM logs WHERE event_name = 'peak')";
    let none = "(SELECT max(ts_ms) FROM logs WHERE event_name = 'none')";
    let no_row = "(SELECT ts_ms FROM logs WHERE event_name = 'none')";
    let mut cases = Vec::new();
    for table in ["logs", "spans", "metrics"] {
        let all = format!("SELECT ts_ms FROM {table} WHERE {{}} ORDER BY 1");
        for (condition, rows) in [
            (format!("ts_ms >= {max} - 9000"), 10),
            (format!("ts_ms > {max} - 9000"), 9),
            (format!("{peak} > ts_ms"), 150),
            (format!("ts_ms = {peak}"), 1),
            (format!("ts_ms <> {peak}"), 399),
            (
                format!("ts_ms BETWEEN {peak} - 2000 AND {peak} + 3 * 1000"),
                6,
            ),
            (
                format!("ts_ms NOT BETWEEN {peak} - 2000 AND {peak} + 3000"),
                394,
            ),
            (format!("ts_ms >= {peak} OR ts_ms < {}", T0 + 5_000), 255),
            (format!("ts_ms >= {max} + 1"), 0),
            (format!("ts_ms >= {none}"), 0),
            (format!("ts_ms <= {no_row}"), 0),
            (format!("ts_ms >= {no_row} OR ts_ms = {T0}"), 1),
            (format!("ts_ms >= coalesce({none}, {})", T0 + 390_000), 10),
            (format!("ts_ms >= {max} - 9000.5"), 10),
            (format!("ts_ms >= {max} - 9000 AND ts_ms < {max} - 5000"), 4),
        ] {
            cases.push((all.clone(), condition, rows));
        }
        for w in ["w", "(SELECT * FROM w ORDER BY lo LIMIT 1) w"] {
            for (from, to) in [(w, "t"), ("t", w)] {
                let on = |table: &str| {
                    if table == "t" {
                        "TABLE t".into()
                    } else {
                        table.to_owned()
                    }
                };
                let (from, to) = (on(from), on(to));
                let sql =
                    format!("{PEAK} SELECT t.ts_ms, w.lo FROM {from}, {to} WHERE {{}} ORDER BY 1");
                let sql = sql.replace("TABLE t", &format!("{table} t"));
                for (condition, rows) in [
                    ("t.ts_ms BETWEEN w.lo AND w.hi", 11),
                    ("t.ts_ms >= w.lo AND w.hi > t.ts_ms", 10),
                    ("t.ts_ms > w.hi + 1000", 243),
                    ("t.ts_ms = w.lo", 1),
                    ("t.ts_ms > w.lo OR t.ts_ms < w.hi", 400),
                    ("t.service = w.service AND t.ts_ms <= w.lo", 146),
                    ("t.ts_ms >= nullif(w.lo, w.lo) + 1", 0),
                ] {
                    cases.push((sql.clone(), condition.to_owned(), rows));
                }
            }
        }
        // Rows without a partner stay, on either side.
        for (kind, rows) in [("LEFT", 400), ("RIGHT", 11), ("FULL", 400), ("INNER", 11)] {
            let sql = format!(
                "{PEAK} SELECT t.ts_ms, w.lo FROM {table} t {kind} JOIN w ON {{}} ORDER BY 1"
            );
            cases.push((sql, "t.ts_ms BETWEEN w.lo AND w.hi".into(), rows));
        }
        for (not, rows) in [("", 11), ("NOT", 389)] {
            let sql = format!(
                "{PEAK} SELECT ts_ms FROM {table} t WHERE {not} EXISTS (SELECT 1 FROM w WHERE {{}}) ORDER BY 1"
            );
            cases.push((sql, "t.ts_ms BETWEEN w.lo AND w.hi".into(), rows));
        }
        // Many windows, one of them NULL, and none at all.
        for (windows, rows) in [
            (
                format!(
                    "({}, {}), ({}, NULL), (NULL, {T0}), ({}, {})",
                    T0 + 20_000,
                    T0 + 22_000,
                    T0,
                    T0 + 30_000,
                    T0 + 30_000
                ),
                4,
            ),
            ("(CAST(NULL AS BIGINT), CAST(NULL AS BIGINT))".into(), 0),
        ] {
            let sql = format!(
                "SELECT t.ts_ms FROM {table} t JOIN (VALUES {windows}) w(lo, hi) ON {{}} ORDER BY 1"
            );
            cases.push((sql, "t.ts_ms >= w.lo AND t.ts_ms <= w.hi".into(), rows));
        }
        // A limit inside picks its rows before the condition is checked.
        let sql = format!("SELECT count(*) FROM (SELECT ts_ms FROM {table} LIMIT 5) WHERE {{}}");
        cases.push((sql, format!("ts_ms >= {peak}"), 1));
    }
    for table in ["logs", "spans"] {
        let sql = format!("SELECT ts_ns FROM {table} WHERE {{}} ORDER BY 1");
        let ns = "(SELECT ts_ns FROM logs WHERE event_name = 'peak')";
        for (condition, rows) in [
            (format!("ts_ns >= {ns}"), 250),
            (format!("ts_ns > {ns}"), 249),
            (format!("ts_ns < {ns}"), 150),
            (format!("ts_ns BETWEEN {ns} - 1 AND {ns} + 1"), 1),
        ] {
            cases.push((sql.clone(), condition, rows));
        }
        let sql = format!("{PEAK} SELECT ts_ns FROM {table}, w WHERE {{}} ORDER BY 1");
        cases.push((sql, "ts_ns > w.ns".into(), 249));
    }
    // Other columns under the name of the time, and the time under other names.
    for (columns, by) in [
        ("received_ns / 2000000 AS ts_ms", "ts_ms >= "),
        ("end_ms AS ts_ms, ts_ms AS end_ms", "end_ms >= "),
        ("end_ms AS ts_ms, ts_ms AS end_ms", "ts_ms >= "),
        ("received_ns AS ts_ns, ts_ms AS at", "at >= "),
        ("received_ns AS ts_ns, ts_ms AS at", "ts_ns / 1000000 >= "),
    ] {
        let from = format!("(SELECT {columns} FROM spans) t");
        let rows = if columns.contains("2000000") { 0 } else { 250 };
        let sql = format!("SELECT * FROM {from} WHERE {{}} ORDER BY 1");
        cases.push((sql, format!("{by}{peak}"), rows));
        let sql = format!("{PEAK} SELECT t.* FROM {from}, w WHERE {{}} ORDER BY 1");
        cases.push((sql, format!("{by}w.lo + 5000"), rows));
    }
    // A recursive query runs its join again, each time with other bounds.
    let steps = format!(
        "WITH RECURSIVE r AS (
             SELECT CAST({T0} AS BIGINT) AS at
             UNION ALL
             SELECT t.ts_ms FROM logs t JOIN r ON {{}} WHERE r.at < {}
         ) SELECT at FROM r ORDER BY 1",
        T0 + 50_000
    );
    cases.push((
        steps,
        "t.ts_ms > r.at + 9000 AND t.ts_ms <= r.at + 10000".into(),
        6,
    ));

    for (sql, condition, rows) in cases {
        let [late, plain] = ["", " OR random() < -1.0"].map(|more| {
            ask(
                &sql.replace("{}", &format!("(({condition}){more})")),
                &tmp.0,
            )
        });
        assert_eq!(late, plain, "{sql} {condition}");
        assert_eq!(late.0.len(), rows, "{sql} {condition}");
    }
}

#[test]
fn a_scan_reads_only_between_late_bounds() {
    let tmp = TempDir::new("read");
    write(&tmp.0);
    let peak = "(SELECT ts_ms FROM logs WHERE event_name = 'peak')";
    for (sql, rows, read) in [
        (
            format!("SELECT ts_ms FROM spans WHERE ts_ms >= {peak}"),
            250,
            vec![1, 250],
        ),
        (
            format!("SELECT 1 FROM logs WHERE ts_ms BETWEEN {peak} - 2000 AND {peak} + 3000"),
            6,
            vec![1, 6],
        ),
        (
            format!("{PEAK} SELECT 1 FROM logs t, w WHERE t.ts_ms BETWEEN lo AND hi"),
            11,
            vec![1, 11],
        ),
        (
            format!("{PEAK} SELECT 1 FROM w, spans t WHERE t.ts_ms BETWEEN lo AND hi"),
            11,
            vec![1, 11],
        ),
        (
            format!("{PEAK} SELECT 1 FROM spans t, w WHERE t.ts_ns > w.ns"),
            249,
            vec![1, 250],
        ),
        (
            format!("{PEAK} SELECT 1 FROM spans t JOIN w USING (service) WHERE t.ts_ms > w.hi"),
            244,
            vec![1, 245],
        ),
        (
            format!("{LOAD} SELECT 1 FROM logs t, w WHERE t.ts_ms BETWEEN lo AND lo + 9999"),
            10,
            vec![10],
        ),
        // The bound of an empty subquery lets nothing pass.
        (
            "SELECT 1 FROM spans WHERE ts_ms >= (SELECT ts_ms FROM logs WHERE event_name = 'none')"
                .into(),
            0,
            vec![0, 0],
        ),
    ] {
        let (found, scanned, plan) = measure(&sql, &tmp.0);
        assert_eq!((found, scanned), (rows, read), "{sql}\n{plan}");
    }
    // The metrics take bounds from both, too. They do not tell their size, so a join reads
    // its sides in the order they are written.
    for sql in [
        format!("SELECT 1 FROM metrics WHERE ts_ms >= {peak} + 249000"),
        format!("{PEAK} SELECT 1 FROM w, metrics t WHERE t.ts_ms >= w.hi + 244000"),
    ] {
        let (rows, _, plan) = measure(&sql, &tmp.0);
        assert_eq!(rows, 1, "{plan}");
        let scan = plan.lines().find(|line| line.contains("MetricScan"));
        assert!(
            scan.is_some_and(|scan| scan.contains("ts_ms@0 >= ")),
            "{plan}"
        );
    }
}
