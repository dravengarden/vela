//! Mutate one input at a time. Compare whole answers, including record order.
#[path = "../../../../tests/correctness/columns.rs"]
mod columns;
#[path = "../../../../tests/correctness/metrics_damage.rs"]
mod metrics_damage;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};
use std::{env, fs, thread};
use vela_core::raw::{Kind, Labels, Sample, SampleValue, Series, Temporality};
use vela_core::{Coverage, Definition, ExplicitHistogram, LocalSink, LogRecord, QuerySpec};
use vela_fs::{EvidenceAccess, LogFsStore, raw};

const START: u64 = 1_800_000_000_000_000_000;
const SECOND: u64 = 1_000_000_000;
const END: u64 = START + 64 * SECOND;
const METRICS: [&str; 4] = [
    "avg_over_time(depth[20s])",
    "rate(hits_total[20s])",
    "histogram_count(latency)",
    "histogram_quantile(0.5, latency)",
];

fn pace() -> vela_compute::Pacer {
    let limits = vela_compute::Limits {
        profile: Some("performance".into()),
        max_threads: Some(2),
        ..Default::default()
    };
    vela_compute::Pacer::new(limits.resolve().unwrap(), false)
}

fn metric_answer(root: &Path, expr: &str) -> Option<Vec<u8>> {
    let plan = vela_promql::compile(expr).unwrap();
    let grid = vela_compute::metric::Grid {
        from_ms: (START + 24 * SECOND) / 1_000_000,
        to_ms: END / 1_000_000,
        step_ms: 4000,
    };
    let pace = pace();
    let (snap, series, _) = raw::metric_series(root, &plan, grid, &pace, false).ok()?;
    let mut data = snap.evidence();
    data.load_series(&plan, series, &pace).ok()?;
    let result = plan.run(grid, &data, &pace).ok()?;
    (result.coverage == Coverage::Complete).then(|| serde_json::to_vec(&result.steps).unwrap())
}

fn fixture(root: &Path) -> Vec<u8> {
    let mut logs = LogFsStore::open(root.join("logs"), None).unwrap();
    let def = Arc::new(Definition::service("probe"));
    let mut rows = Vec::new();
    for i in 0..32 {
        let row = LogRecord {
            received_unix_nano: vela_fs::now_epoch_ms() * 1_000_000 + i,
            body: Some(format!("event {i}").into()),
            ..LogRecord::default()
        };
        logs.write(&row, Some(&def)).unwrap();
        rows.push((def.clone(), row));
    }
    logs.flush().unwrap();
    logs.rotate_now(vela_fs::now_epoch_ms()).unwrap();

    let mut writer = raw::Writer::open(
        root,
        EvidenceAccess::Private,
        raw::Limits::default(),
        START - 3600 * SECOND,
    )
    .unwrap();
    let budget = raw::Budget {
        peak: 1 << 20,
        cap: 1 << 20,
        max_services: 8,
        now_ns: END,
        cutoff_ns: 0,
    };
    let series = Arc::new(Series {
        service: "probe".into(),
        name: "depth".into(),
        unit: "1".into(),
        resource: Arc::default(),
        resource_schema: "".into(),
        scope: String::new(),
        scope_version: String::new(),
        scope_schema: String::new(),
        scope_labels: Labels::new(),
        labels: Labels::new(),
        kind: Kind::Gauge,
    });
    let counter = Arc::new(Series {
        name: "hits_total".into(),
        kind: Kind::Sum {
            temporality: Temporality::Cumulative,
            monotonic: true,
        },
        ..(*series).clone()
    });
    let histogram = Arc::new(Series {
        name: "latency".into(),
        kind: Kind::Explicit(Temporality::Cumulative),
        ..(*series).clone()
    });
    for batch in 0..4 {
        let mut samples = vec![];
        for i in batch * 16 + 1..=batch * 16 + 16 {
            let h = ExplicitHistogram {
                count: 3 * i,
                bounds: vec![1., 2.],
                bucket_counts: vec![i, i, i],
                sum: Some(4.5 * i as f64),
                min: Some(0.5),
                max: Some(2.5),
            };
            for (s, value) in [
                (&series, SampleValue::Double(((i % 13) as f64).to_bits())),
                (&counter, SampleValue::Int(i64::try_from(i % 37).unwrap())),
                (&histogram, SampleValue::Explicit(Box::new(h))),
            ] {
                samples.push(Ok::<_, raw::Loss>(Sample {
                    series: s.clone(),
                    event_ns: START + i * SECOND,
                    start_ns: START,
                    received_ns: END,
                    explicit_time: true,
                    flags: 0,
                    value,
                }));
            }
        }
        writer.append(samples, [], budget).unwrap();
        if batch < 3 {
            writer.compact(budget).unwrap();
        }
    }
    vela_otlp::encode_logs_protobuf(&rows)
}

fn answer(root: &Path, logs: bool) -> Option<Vec<u8>> {
    if logs {
        let q = QuerySpec {
            limit: 100,
            max_bytes: 1 << 20,
            ..QuerySpec::default()
        };
        let r = vela_fs::query_dir_report(root.join("logs"), &q).ok()?;
        (!r.incomplete()).then(|| serde_json::to_vec(&r.records).unwrap())
    } else {
        let mut r = raw::read_raw(root, START, END);
        r.records.sort_by_key(|x| x.sequence);
        (r.coverage == Coverage::Complete).then(|| serde_json::to_vec(&r.records).unwrap())
    }
}

struct Rng(u64);
impl Rng {
    fn index(&mut self, n: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        (self.0 >> 32) as usize % n
    }

    fn mutate(&mut self, input: &[u8], op: usize) -> Vec<u8> {
        let mut out = input.to_vec();
        let at = self.index(input.len());
        let len = 1 + self.index((input.len() - at).min(32));
        let part = &input[at..at + len];
        match op {
            0 => out[at] ^= 1 << self.index(8),
            1 => out.truncate(at),
            2 => out.extend((0..len).map(|_| self.index(256) as u8)),
            3 => {
                out.splice(at..at, part.iter().copied());
            }
            _ => {
                let size = 1 + self.index((input.len() / 2).min(32));
                let (left, right) = out.split_at_mut(input.len() / 2);
                let a = self.index(left.len() - size + 1);
                let b = self.index(right.len() - size + 1);
                left[a..a + size].swap_with_slice(&mut right[b..b + size]);
            }
        }
        out
    }
}

fn sweep(root: &Path, seed: u64, rounds: usize) {
    let mut rng = Rng(seed);
    let proto = fixture(root);
    columns::exercise(root, &mut rng, rounds, seed);
    assert_eq!(
        vela_otlp::decode_logs_protobuf(&proto, START)
            .unwrap()
            .records
            .len(),
        32
    );
    let json =
        br#"{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"body":{"stringValue":"ok"}}]}]}]}"#;
    assert_eq!(
        vela_otlp::decode_request(std::str::from_utf8(json).unwrap(), START)
            .unwrap()
            .records
            .len(),
        1
    );
    let spans = r#"{"resourceSpans":[{"scopeSpans":[{"spans":[{
        "name":"probe","traceId":"1234567890abcdef1234567890abcdef",
        "spanId":"1234567890abcdef","startTimeUnixNano":"100","endTimeUnixNano":"200"
    }]}]}]}"#;
    let metrics = r#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{
        "name":"depth","gauge":{"dataPoints":[{"timeUnixNano":"100","asDouble":2.5}]}
    }]}]}]}"#;
    assert_eq!(
        vela_otlp::decode_traces_json(spans, START)
            .unwrap()
            .spans
            .len(),
        1
    );
    let points = vela_otlp::decode_metrics_json(metrics, START)
        .unwrap()
        .points;
    assert_eq!(points.len(), 1);
    let metric_proto = vela_otlp::encode_metrics_protobuf(&points);
    assert_eq!(
        vela_otlp::decode_metrics_protobuf(&metric_proto, START)
            .unwrap()
            .points
            .len(),
        1
    );
    for (logs, names) in [
        (true, &[".col", ".idx.json"][..]),
        (false, &["block-", "manifest-", "wal2-", "CURRENT"][..]),
    ] {
        let dir = root.join(if logs { "logs" } else { raw::ROOT });
        let clean = answer(root, logs).expect("clean coverage");
        let rows: Vec<serde_json::Value> = serde_json::from_slice(&clean).unwrap();
        assert_eq!(rows.len(), if logs { 32 } else { 192 });
        let mut queries = vec![];
        if !logs {
            for expr in METRICS {
                let expected =
                    metric_answer(root, expr).unwrap_or_else(|| panic!("incomplete clean {expr}"));
                let steps: serde_json::Value = serde_json::from_slice(&expected).unwrap();
                assert!(!steps[0]["rows"].as_array().unwrap().is_empty(), "{expr}");
                queries.push((expr, expected));
            }
            metrics_damage::numbers(root, &clean, &queries);
        }
        for name in names {
            let mut paths: Vec<_> = fs::read_dir(&dir)
                .unwrap()
                .flatten()
                .map(|e| e.path())
                .filter(|p| p.file_name().unwrap().to_string_lossy().contains(name))
                .collect();
            paths.sort();
            if *name == "block-" {
                assert!(paths.len() >= 3);
            }
            assert!(!paths.is_empty(), "missing {name} in {}", dir.display());
            for path in paths {
                let original = fs::read(&path).unwrap();
                for round in 0..rounds {
                    for op in 0..5 {
                        let damaged = rng.mutate(&original, op);
                        fs::write(&path, damaged).unwrap();
                        for (expr, expected) in &queries {
                            if let Some(result) = metric_answer(root, expr) {
                                assert!(
                                    result == *expected,
                                    "changed complete {expr} seed={seed} file={} round={round} op={op}",
                                    path.display()
                                );
                            }
                        }
                        if let Some(result) = answer(root, logs) {
                            assert!(
                                result == clean,
                                "changed complete answer: seed={seed} file={} round={round} op={op}",
                                path.display()
                            );
                        }
                    }
                }
                fs::write(&path, original).unwrap();
                assert_eq!(answer(root, logs).as_ref(), Some(&clean));
            }
        }
    }
    // OTLP has no checksum or coverage field. A mutation may be another
    // valid request. Decode both encodings under the same process limits.
    for _ in 0..rounds {
        for op in 0..5 {
            let bytes = rng.mutate(&proto, op);
            let _ = vela_otlp::decode_logs_protobuf(&bytes, START);
            let _ = vela_otlp::decode_metrics_protobuf(&rng.mutate(&metric_proto, op), START);
            let _ = vela_otlp::decode_traces_protobuf(&bytes, START);
            if let Ok(text) = std::str::from_utf8(&rng.mutate(json, op)) {
                let _ = vela_otlp::decode_request(text, START);
            }
            if let Ok(text) = std::str::from_utf8(&rng.mutate(spans.as_bytes(), op)) {
                let _ = vela_otlp::decode_traces_json(text, START);
            }
            if let Ok(text) = std::str::from_utf8(&rng.mutate(metrics.as_bytes(), op)) {
                let _ = vela_otlp::decode_metrics_json(text, START);
            }
        }
    }
}

struct Temp(PathBuf);
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn damaged_inputs() {
    let seed = env::var("VELA_DAMAGE_SEED")
        .unwrap_or_else(|_| "501".into())
        .parse()
        .unwrap();
    let rounds = env::var("VELA_DAMAGE_ROUNDS")
        .unwrap_or_else(|_| "2".into())
        .parse()
        .unwrap();
    assert!(rounds > 0);
    if let Some(dir) = env::var_os("VELA_DAMAGE_CHILD") {
        let work = Path::new(&dir).join("fixture");
        fs::create_dir(&work).unwrap();
        vela_fs::fs_security::ensure_private_dir(&work).unwrap();
        sweep(&work, seed, rounds);
        return;
    }
    let path = env::temp_dir().join(format!(
        "vela-damage-{}-{}",
        std::process::id(),
        vela_fs::now_epoch_ms()
    ));
    fs::create_dir(&path).unwrap();
    let tmp = Temp(path);
    vela_fs::fs_security::ensure_private_dir(&tmp.0).unwrap();
    let exe = env::current_exe().unwrap();
    // Linux CI enforces a 1 GiB address space ceiling before loading Rust.
    let mut cmd = if cfg!(target_os = "linux") {
        let mut c = Command::new("sh");
        c.args(["-c", "ulimit -v 1048576 && exec \"$@\"", "damage"])
            .arg(exe);
        c
    } else {
        Command::new(exe)
    };
    let mut child = cmd
        .args(["--exact", "damaged_inputs", "--nocapture"])
        .env("VELA_DAMAGE_CHILD", &tmp.0)
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(if rounds <= 2 { 15 } else { 60 });
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            assert!(status.success(), "seed={seed} rounds={rounds} {status}");
            return;
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            child.wait().unwrap();
            panic!("timeout seed={seed} rounds={rounds}");
        }
        thread::sleep(Duration::from_millis(20));
    }
}

#[test]
#[ignore = "invoked by durability.py on its private store"]
fn metric_receipts() {
    let root = PathBuf::from(env::var_os("VELA_SNAPSHOT").unwrap());
    let snap = raw::read_raw(&root.join("data"), 0, u64::MAX);
    let mut rows = Vec::new();
    for record in snap.records {
        let s = record.sample;
        assert_eq!(&*s.series.name, "ticket");
        assert_eq!(s.series.kind, Kind::Gauge);
        assert!(s.explicit_time);
        let SampleValue::Double(bits) = s.value else {
            panic!("wrong ticket type")
        };
        rows.push((
            s.event_ns,
            s.series.service.clone(),
            s.series.labels.clone(),
            f64::from_bits(bits),
        ));
    }
    let doc =
        serde_json::json!({"records": rows, "coverage": snap.coverage, "reasons": snap.reasons});
    fs::write(root.join("receipts.json"), doc.to_string()).unwrap();
}
