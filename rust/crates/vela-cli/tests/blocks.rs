//! Every query gives the same answer on sealed blocks, of which it reads only
//! some, as on the raw lines, on any number of threads.
use serde_json::{Value, json};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use vela_core::{Definition, Filter, LocalSink, LogRecord, QuerySpec, Severity};
use vela_fs::compute::{Limits, Pacer};
use vela_fs::{AggregateSpec, Least, LogFsStore, Need};

const T0: u64 = 4_102_444_800_000;

struct Temp(PathBuf);
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn record(i: u64) -> LogRecord {
    let body = match i % 2000 {
        7 => "Connection POOL exhausted".into(),
        8 => "error42 and \"quoted\" pool".into(),
        9 => json!({"nested": ["pool", i]}),
        _ => Value::from(format!(
            "request {i} handled for customer {}",
            i * 7919 % 10_007
        )),
    };
    let mut attributes = json!({"duration_ms": i * 31 % 900, "n": i % 17, "text": "x".repeat(120)});
    if i % 1500 == 11 {
        attributes["duration_ms"] = json!({"duration_ms": 5000.5 + i as f64});
    }
    if i % 500 == 1 {
        attributes["systemd.unit"] = "pool.service".into();
    }
    LogRecord {
        // Blocks overlap in time, and some records come late.
        time_unix_nano: (i % 10 != 3).then_some((T0 + i * 10 - i % 7 * 900) * 1_000_000),
        received_unix_nano: (T0 + i * 10) * 1_000_000,
        severity_number: Some([9, 9, 9, 13, 9, 5, 9, 17, 9, 9, 21][(i % 11) as usize]),
        body: Some(body),
        attributes: attributes.as_object().unwrap().clone(),
        trace_id: (!i.is_multiple_of(5)).then(|| format!("{:032x}", i / 3)),
        span_id: (!i.is_multiple_of(5)).then(|| format!("{:016x}", i + 1)),
        event_name: (i % 900 == 5).then(|| "pool.event".into()),
        ..LogRecord::default()
    }
}

/// A stream of `records`, with `sealed` of them in each segment.
fn store(dir: &Path, records: u64, sealed: u64) {
    let defs: Vec<_> = ["api", "web", "api"]
        .iter()
        .enumerate()
        .map(|(i, name)| {
            let mut def = Definition::service(name);
            def.resource.as_mut().unwrap()["attributes"]["zone"] = format!("zone-{i}").into();
            Arc::new(def)
        })
        .collect();
    let mut store = LogFsStore::open(dir, None).unwrap();
    for i in 0..records {
        // The last service appears late, so that only some blocks name it.
        let def = if i % 2000 > 1800 {
            2
        } else {
            (i / 900 % 2) as usize
        };
        store.write(&record(i), Some(&defs[def])).unwrap();
        if (i + 1).is_multiple_of(sealed) {
            store.flush().unwrap();
            store.rotate_now(T0).unwrap();
        }
    }
    store.flush().unwrap();
}

fn specs() -> Vec<QuerySpec> {
    let mut specs = vec![QuerySpec {
        limit: 100,
        max_bytes: 1 << 20,
        ..QuerySpec::default()
    }];
    let base = specs[0].clone();
    for text in [
        "pool",
        "POOL",
        "error",
        "error42",
        "ol exh",
        "exhausted",
        "\"quoted\"",
        "no such text",
        "42",
        "zone-2",
        "customer 17 ",
    ] {
        specs.push(QuerySpec {
            contains: Some(text.into()),
            ..base.clone()
        });
    }
    for text in [
        "trace_id = \"00000000000000000000000000000803\"",
        "trace_id = \"000000000000000000000000000FFFFF\"",
        "span_id = \"0000000000000001\" or span_id = \"0000000000001389\"",
        "level >= error and service = \"web\"",
        "resource.zone = \"zone-2\"",
        "event_name = \"pool.event\"",
        "fields.n = 3 and level = warning",
    ] {
        specs.push(QuerySpec {
            filter: Some(Filter::parse(text).unwrap()),
            ..base.clone()
        });
    }
    for (from, to) in [(0, 30), (24_000, 27_000), (0, 65_000), (37_777, 37_777)] {
        specs.push(QuerySpec {
            from_ms: Some(T0 + from),
            to_ms: Some(T0 + to),
            limit: 100_000,
            max_bytes: 1 << 30,
            ..base.clone()
        });
    }
    for level in [Severity::Debug, Severity::Error, Severity::Critical] {
        specs.push(QuerySpec {
            min_level: Some(level),
            service: Some("web".into()),
            ..base.clone()
        });
    }
    specs.push(QuerySpec {
        code: Some("pool.event".into()),
        limit: 2,
        ..base.clone()
    });
    for (key, value) in [("n", "3"), ("n", "30"), ("text", "x"), ("text", "y")] {
        specs.push(QuerySpec {
            field_equals: [(key.to_owned(), value.to_owned())].into(),
            ..base.clone()
        });
    }
    for text in [
        "attributes[\"systemd.unit\"] = \"pool.service\"",
        "attributes[\"systemd.unit\"] in [\"no.service\", \"none\"]",
        "resource.zone = \"zone-9\"",
    ] {
        specs.push(QuerySpec {
            filter: Some(Filter::parse(text).unwrap()),
            ..base.clone()
        });
    }
    specs.push(QuerySpec {
        field_equals: [("systemd.unit".to_owned(), "pool.service".to_owned())].into(),
        max_bytes: 700,
        ..base
    });
    specs
}

/// The answers to all kinds of queries.
fn answers(dir: &Path) -> Vec<Value> {
    let plans = plans();
    std::thread::scope(|scope| {
        let queries = specs()
            .into_iter()
            .map(|spec| scope.spawn(move || query_answers(dir, &spec)));
        let plans = plans
            .iter()
            .map(|plan| scope.spawn(move || plan_answers(dir, plan)));
        let tasks: Vec<_> = queries.chain(plans).collect();
        tasks
            .into_iter()
            .flat_map(|task| task.join().unwrap())
            .collect()
    })
}

fn limits(threads: usize) -> Pacer {
    let limits = Limits {
        profile: Some("performance".into()),
        max_threads: Some(threads),
        ..Default::default()
    };
    Pacer::new(limits.resolve().unwrap(), false)
}

fn query_answers(dir: &Path, spec: &QuerySpec) -> Vec<Value> {
    let one = answers_on(dir, spec, &limits(1));
    assert_eq!(one, answers_on(dir, spec, &limits(4)), "{spec:?}");
    one
}

fn answers_on(dir: &Path, spec: &QuerySpec, pace: &Pacer) -> Vec<Value> {
    let mut out = Vec::new();
    let report = vela_fs::query_dir_paced(dir, spec, pace).unwrap();
    out.push(json!([
        report.records,
        report.truncated,
        report.unreadable,
        report.discarded_max_ts
    ]));
    for need in [
        Need::Nothing,
        Need::Text("pool"),
        Need::AtLeast("duration_ms", &Least::new(5000.0)),
    ] {
        let mut rows = Vec::new();
        let report = vela_fs::visit_dir(dir, spec, need, pace, |row| {
            let long = row.fields.get("duration_ms").is_some_and(Value::is_object);
            let text = json!(row).to_string().contains("pool");
            if match need {
                Need::Nothing => row.ts_ms % 7 == 0,
                Need::Text(_) => text,
                Need::AtLeast(..) => long,
            } {
                rows.push(json!([row.ts_ms, row.service, row.msg]));
            }
        })
        .unwrap();
        out.push(json!([rows, report.unreadable]));
    }
    for (group_by, bucket_ms, metric_field) in [
        (vec!["service", "level"], None, None),
        (vec!["level"], Some(20_000), None),
        (vec![], Some(60_000), None),
        (vec!["service"], Some(60), None),
        (vec!["service"], None, Some("n")),
        (vec!["resource.zone"], None, None),
    ] {
        let spec = AggregateSpec {
            filter: spec.clone(),
            group_by: group_by.into_iter().map(str::to_owned).collect(),
            bucket_ms,
            metric_field: metric_field.map(str::to_owned),
            top: 0,
        };
        let mut result = vela_fs::aggregate_dir_paced(dir, &spec, pace).unwrap();
        // How much was read is the only difference.
        result.segments_pruned = 0;
        result.segments_scanned = 0;
        result.scanned_records = 0;
        out.push(json!(result));
    }
    out
}

fn plans() -> Vec<vela_compute::PhysicalPlan> {
    let windows = json!({"all":{"width_ms":10_000_000},"late":{"width_ms":40_000},"edge":{"width_ms":25_000,"offset_ms":20_123}});
    let fields =
        json!({"s":{"attr":"service","type":"string"},"l":{"attr":"level","type":"string"}});
    let mut plans = vec![
        json!({"version":1,"reduce":{"n":{"op":"count"}}}),
        json!({"version":1,"fields":fields,"windows":windows,"evaluation_ms":T0 + 60_000,"group_by":["s"],"select":"l != 'info'","reduce":{"n":{"op":"count"},"bad":{"op":"count_if","expr":"l == 'error'"},"top":{"op":"max","expr":"l"},"some":{"op":"first","expr":"l"}},"post":{"share":"double(bad) / double(n)"}}),
        json!({"version":1,"fields":fields,"windows":windows,"evaluation_ms":T0 + 60_000,"group_by":["s"],"max_groups":1,"reduce":{"h":{"op":"histogram","expr":"size(l)","bounds":[4,5]}}}),
        json!({"version":1,"fields":{"d":{"attr":"attributes.duration_ms","type":"int"},"s":{"attr":"service","type":"string"}},"group_by":["s"],"select":"d > 100","reduce":{"sum":{"op":"sum","expr":"d"},"last":{"op":"last","expr":"d"}}}),
        json!({"version":1,"fields":{"t":{"attr":"trace_id","type":"string"}},"select":"t == '00000000000000000000000000000803'","reduce":{"n":{"op":"count"}}}),
    ];
    let mut counted = plans[1].clone();
    counted["reduce"].as_object_mut().unwrap().remove("some");
    plans.push(counted);
    plans
        .into_iter()
        .map(|plan| vela_cel::check(serde_json::from_value(plan).unwrap()).unwrap())
        .collect()
}

fn plan_answers(dir: &Path, plan: &vela_compute::PhysicalPlan) -> Vec<Value> {
    let mut out = Vec::new();
    for threads in [1, 4] {
        let pace = || limits(threads);
        let all = vela_fs::compute::limited_scan(dir, plan, &pace()).unwrap();
        if threads == 1 {
            assert_eq!(
                json!(all),
                json!(vela_fs::compute::reference_scan(dir, plan).unwrap())
            );
        }
        out.push(json!(all));
        for spec in specs().iter().step_by(threads) {
            out.push(json!(
                vela_fs::compute::filtered_scan(dir, plan, &pace(), spec).unwrap()
            ));
        }
    }
    out
}

/// The segments of a stream.
fn segments(dir: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "col"))
        .collect();
    files.sort();
    files
}

#[test]
fn answers_do_not_depend_on_the_block_index() {
    let temp = std::env::temp_dir().join(format!("vela-blocks-{}", std::process::id()));
    let dir = Temp(temp);
    let [sealed, raw] = ["sealed", "raw"].map(|name| dir.0.join(name));
    store(&sealed, 9500, 4500);
    store(&raw, 9500, u64::MAX);
    assert_eq!((segments(&sealed).len(), segments(&raw).len()), (2, 0));
    let sealed = answers(&sealed);
    assert!(
        sealed
            .iter()
            .any(|a| a[0].as_array().is_some_and(|r| r.len() > 50))
    );
    let raw = answers(&raw);
    assert_eq!(sealed.len(), raw.len());
    for (i, (a, b)) in sealed.iter().zip(&raw).enumerate() {
        assert_eq!(a, b, "answer {i}");
    }
}

/// Damage that comes after sealing, as bit rot does.
fn rot(segment: &Path, at: impl FnOnce(usize) -> usize) {
    let mut bytes = fs::read(segment).unwrap();
    let at = at(bytes.len());
    bytes[at] ^= 0x40;
    fs::write(segment, bytes).unwrap();
}

fn report(dir: &Path, spec: &QuerySpec) -> (usize, usize) {
    let report = vela_fs::query_dir_paced(dir, spec, &limits(2)).unwrap();
    (report.records.len(), report.unreadable)
}

#[test]
fn damage_in_a_skipped_block_does_not_change_a_complete_answer() {
    let dir = Temp(std::env::temp_dir().join(format!("vela-skipped-{}", std::process::id())));
    store(&dir.0, 9000, 8000);
    // Only the first block of the first segment has these records.
    let first = QuerySpec {
        from_ms: Some(T0),
        to_ms: Some(T0 + 30),
        ..QuerySpec::default()
    };
    let wanted = vela_fs::query_dir_paced(&dir.0, &first, &limits(1)).unwrap();
    assert!(!wanted.records.is_empty() && !wanted.incomplete());
    let all = QuerySpec {
        limit: 100_000,
        max_bytes: 1 << 30,
        ..QuerySpec::default()
    };
    let segment = &segments(&dir.0)[0];
    let intact = fs::read(segment).unwrap();
    let mut tested = 0;
    for part in 0..32 {
        fs::write(segment, &intact).unwrap();
        rot(segment, |len| len / 32 * part + 30);
        // A query that reads the second of the two blocks reports its damage.
        // It has fewer records, as a block has at most 4096 lines.
        let (records, unreadable) = report(&dir.0, &all);
        if unreadable == 0 || records < 9000 - 4000 {
            continue;
        }
        tested += 1;
        for threads in [1, 4] {
            let report = vela_fs::query_dir_paced(&dir.0, &first, &limits(threads)).unwrap();
            assert_eq!(report.records, wanted.records);
            assert!(!report.incomplete(), "{threads}");
        }
    }
    assert!(tested > 2, "{tested}");
}

#[test]
fn maintain_verify_reports_damage_while_the_owner_runs() {
    let dir = Temp(std::env::temp_dir().join(format!("vela-verify-{}", std::process::id())));
    store(&dir.0, 6000, 2500);
    let owner = LogFsStore::open(&dir.0, None).unwrap();
    let verify = || {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_vela"))
            .args(["maintain", "--verify", "--json", "--dir"])
            .arg(&dir.0)
            .output()
            .unwrap();
        let report: Value = serde_json::from_slice(&output.stdout).unwrap();
        (output.status.success(), report)
    };
    let names = || {
        let mut names: Vec<_> = fs::read_dir(&dir.0)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        names.sort();
        names
    };
    let before = names();
    let (ok, report) = verify();
    assert!(ok, "{report}");
    assert_eq!(report["verified"]["segments"], 2);
    assert_eq!(report["verified"]["damaged"], json!([]));

    rot(&segments(&dir.0)[1], |len| len / 2);
    let (ok, report) = verify();
    assert!(!ok);
    assert_eq!(report["verified"]["damaged"], json!([2]));
    // It records nothing.
    assert_eq!(names(), before);
    drop(owner);
}

#[test]
fn absent_attribute_values_prune_every_block() {
    let dir = Temp(std::env::temp_dir().join(format!("vela-absent-{}", std::process::id())));
    store(&dir.0, 6000, 2500);
    let equal = |key: &str, value: &str| QuerySpec {
        field_equals: [(key.to_owned(), value.to_owned())].into(),
        limit: 100_000,
        max_bytes: 1 << 30,
        ..QuerySpec::default()
    };
    let filter = |text: &str| QuerySpec {
        filter: Some(Filter::parse(text).unwrap()),
        limit: 100_000,
        max_bytes: 1 << 30,
        ..QuerySpec::default()
    };
    let present = [equal("n", "3"), filter("resource.zone = \"zone-1\"")];
    let absent = [
        equal("user.id", "nobody"),
        equal("n", "99"),
        equal("text", "y"),
        filter("attributes[\"user.id\"] = \"nobody\""),
        filter("attributes[\"systemd.unit\"] in [\"a.service\", \"b.service\"]"),
        filter("resource.zone = \"zone-9\""),
    ];
    let intact: Vec<_> = present.iter().map(|spec| report(&dir.0, spec)).collect();
    // Each segment has one block, and a query that read its columns would find
    // the first one damaged.
    for segment in segments(&dir.0) {
        rot(&segment, |_| 30);
    }
    for spec in &absent {
        assert_eq!(report(&dir.0, spec), (0, 0), "{spec:?}");
    }
    for (spec, (records, _)) in present.iter().zip(intact) {
        let (_, unreadable) = report(&dir.0, spec);
        assert!(records > 0);
        assert_eq!(unreadable, 2, "{spec:?}");
    }
}

#[test]
fn maintain_verify_changes_nothing_without_the_owner() {
    let dir = Temp(std::env::temp_dir().join(format!("vela-verify-only-{}", std::process::id())));
    store(&dir.0, 6000, 2500);
    rot(&segments(&dir.0)[0], |len| len / 2);
    let state = || {
        let mut files: Vec<_> = fs::read_dir(&dir.0)
            .unwrap()
            .map(|entry| {
                let entry = entry.unwrap();
                let meta = entry.metadata().unwrap();
                (entry.file_name(), meta.len(), meta.modified().unwrap())
            })
            .collect();
        files.sort();
        files
    };
    let before = state();
    let vela = |args: &[&str]| {
        std::process::Command::new(env!("CARGO_BIN_EXE_vela"))
            .arg("maintain")
            .args(args)
            .arg("--dir")
            .arg(&dir.0)
            .output()
            .unwrap()
    };
    let output = vela(&["--verify", "--json"]);
    assert!(!output.status.success());
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["verified"]["damaged"], json!([1]), "{report}");
    assert_eq!(state(), before);
    // Maintenance that would remove segments is a separate operation.
    let output = vela(&["--verify", "--max-bytes", "1"]);
    assert_eq!(output.status.code(), Some(2));
    assert_eq!(state(), before);
}
