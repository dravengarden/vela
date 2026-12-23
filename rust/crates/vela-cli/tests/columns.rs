//! Plans and queries on columnar segments give what they give on raw lines.

use serde_json::{Value, json};
use std::{path::PathBuf, sync::Arc};
use vela_compute::{Limits, Pacer, PhysicalPlan};
use vela_core::{Definition, LocalSink, LogRecord, QuerySpec, Severity};
use vela_fs::{LogFsStore, compute::filtered_scan};

const T0: u64 = 1_700_000_000_000;

struct Temp(PathBuf);
impl Temp {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("vela-col-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        Self(path)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Random(u64);
impl Random {
    fn below(&mut self, below: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % below
    }
    fn one<T: Clone>(&mut self, of: &[T]) -> T {
        of[self.below(of.len() as u64) as usize].clone()
    }
    fn value(&mut self) -> Value {
        let n = self.below(5);
        self.one(&[
            json!("plain"),
            json!(format!("v{n}")),
            json!("with \"quotes\" and \\ needle\n"),
            json!("Ünï NEEDLE"),
            json!("x".repeat(1500)),
            json!(n),
            json!(-7),
            json!(n as f64 / 3.0),
            json!(1e300),
            json!(u64::MAX),
            json!(true),
            json!(false),
            json!(null),
            json!({"a": {"b": n}, "needle": "needle"}),
            json!(["needle", n]),
            json!(""),
        ])
    }
}

/// Records with every kind of member that a plan can ask for.
fn record(random: &mut Random, i: u64, special: bool) -> LogRecord {
    let time = T0 * 1_000_000 + i * 1_000_000 + random.below(3_000_000);
    let mut rec = LogRecord {
        received_unix_nano: time + random.below(1_000_000_000),
        body: match random.below(12) {
            0 => None,
            1 => Some(random.value()),
            2 => Some(json!("the Needle is here")),
            n => Some(json!(format!("GET /cart/{} took {i} ms", n % 3))),
        },
        ..LogRecord::default()
    };
    match random.below(10) {
        0 => {}
        1 => rec.time_unix_nano = Some(0),
        2 => rec.observed_time_unix_nano = Some(time + 5),
        _ => {
            rec.time_unix_nano = Some(time);
            rec.observed_time_unix_nano = Some(time);
        }
    }
    match random.below(8) {
        0 => {}
        1 => rec.severity_text = Some(random.one(&["WARN", "error", "odd"]).into()),
        2 => rec.severity_number = Some(0),
        _ => {
            rec.severity_number = Some(random.one(&[5, 9, 9, 9, 13, 17, 21]));
            rec.severity_text = Some("INFO".into());
        }
    }
    let status = random.one(&[200, 200, 200, 404, 503]);
    rec.attributes.insert("status".into(), json!(status));
    rec.attributes.insert(
        "cache".into(),
        json!(random.one(&["hit", "miss", "bypass"])),
    );
    if random.below(3) == 0 {
        rec.attributes.insert("mixed".into(), random.value());
    }
    // A text of digits, and the integer that is stored as the same number.
    let number = 1000 + i / 8 * 2;
    let digits = if random.below(2) == 0 {
        json!(number.to_string())
    } else {
        json!(number / 2)
    };
    rec.attributes.insert("digits".into(), digits);
    for key in ["rare.one", "rare.two"] {
        if random.below(60) == 0 {
            rec.attributes.insert(key.into(), random.value());
        }
    }
    if random.below(3) > 0 {
        rec.trace_id = Some(format!("{:032x}", i / 5));
        rec.span_id = Some(format!("{i:016x}"));
    }
    match random.below(4) {
        0 => rec.event_name = Some("needle.seen".into()),
        1 => {
            rec.event_name = Some("otel.span".into());
            let start = rec.time_unix_nano.unwrap_or(time);
            rec.attributes.insert(
                "otel.span".into(),
                json!({
                    "duration_ms": 2.5,
                    "end_unix_nano": (start + 2_500_000).to_string(),
                    "kind": "server",
                    "start_unix_nano": start.to_string(),
                    "status": "ok",
                }),
            );
        }
        _ => {}
    }
    if special {
        let key = random.one(&["span_id", "event_name", "resource.zone", "legacy.code"]);
        rec.attributes.insert(key.into(), json!("special needle"));
    }
    rec
}

fn definitions() -> Vec<Option<Arc<Definition>>> {
    let api = Definition::service("api");
    let mut worker = Definition::service("worker.service");
    worker.resource = Some(
        json!({"attributes": {"service.name": "worker.service", "zone": "Needle-1", "n": 3}})
            .as_object()
            .unwrap()
            .clone(),
    );
    worker.scope = Some(
        json!({"name": "lib", "version": "1.0"})
            .as_object()
            .unwrap()
            .clone(),
    );
    vec![None, Some(Arc::new(api)), Some(Arc::new(worker))]
}

fn plans() -> Vec<PhysicalPlan> {
    let string = |attr: &str| json!({"attr": attr, "type": "string", "missing": "exclude"});
    let int = |attr: &str| json!({"attr": attr, "type": "int", "invalid": "exclude"});
    let count = json!({"n": {"op": "count"}});
    let windows = json!({"all": {"width_ms": 10_000_000}, "some": {"width_ms": 4_000}});
    let evaluation = T0 + 9_500;
    [
        json!({"reduce": count}),
        json!({"fields": {"s": string("service"), "l": string("level")}, "group_by": ["s", "l"], "reduce": count}),
        json!({"fields": {"a": string("attributes.cache")}, "select": "a == 'bypass'", "reduce": count}),
        json!({"fields": {"a": int("attributes.status")}, "select": "a >= 400", "group_by": ["a"], "reduce": count}),
        json!({"fields": {"s": string("service"), "m": string("msg")}, "group_by": ["s", "m"], "max_groups": 40, "reduce": count}),
        json!({"fields": {"m": {"attr": "attributes.mixed", "type": "string"}}, "group_by": ["m"], "reduce": count}),
        json!({"fields": {"m": {"attr": "attributes.mixed", "type": "double", "missing": "default", "default": 1.5}},
            "reduce": {"h": {"op": "histogram", "expr": "m", "bounds": [0.5, 1.0, 2.0]}, "max": {"op": "max", "expr": "m"}}}),
        json!({"fields": {"r": string("attributes.rare.one"), "e": string("event_name")}, "group_by": ["e"],
            "reduce": {"n": {"op": "count"}, "last": {"op": "last", "expr": "r"}}}),
        json!({"fields": {"z": string("attributes.resource.zone"), "v": string("attributes.scope.version")}, "group_by": ["z", "v"], "reduce": count}),
        json!({"fields": {"t": string("trace_id"), "i": string("attributes.span_id"), "e": string("attributes.event_name")},
            "select": "i != '' && e == 'otel.span'", "group_by": ["t"], "reduce": count}),
        json!({"fields": {"ts": int("ts_ms"), "a": int("attributes.status")}, "select": "a == 503",
            "reduce": {"first": {"op": "min", "expr": "ts"}, "last": {"op": "max", "expr": "ts"}, "sum": {"op": "sum", "expr": "a"}}}),
        json!({"fields": {"a": string("attributes.cache")}, "group_by": ["a"], "reduce": count, "windows": windows, "evaluation_ms": evaluation}),
        json!({"fields": {"d": {"attr": "attributes.digits", "type": "string", "invalid": "default", "default": "int"}},
            "group_by": ["d"], "max_groups": 1024, "reduce": count}),
        json!({"fields": {"d": {"attr": "attributes.digits", "type": "int", "invalid": "exclude"}},
            "group_by": ["d"], "max_groups": 1024, "reduce": count}),
        json!({"fields": {"x": string("attributes.never")}, "group_by": ["x"], "reduce": count}),
        json!({"fields": {"o": {"attr": "attributes.otel.span", "type": "string"}}, "reduce": count}),
        json!({"fields": {"k": string("attributes.otel.span.kind"), "d": {"attr": "attributes.otel.span.duration_ms", "type": "double"}},
            "group_by": ["k"], "reduce": {"n": {"op": "count"}, "max": {"op": "max", "expr": "d"}}}),
        json!({"fields": {"a": int("attributes.status"), "c": string("attributes.cache")}, "group_by": ["c"], "max_groups": 2,
            "reduce": {"sum": {"op": "sum", "expr": "a * 4611686018427387"}, "least": {"op": "min", "expr": "a"}}}),
        json!({"fields": {"m": {"attr": "attributes.mixed", "type": "double", "missing": "exclude", "invalid": "exclude"}},
            "select": "m < 1e10", "reduce": {"sum": {"op": "sum", "expr": "m / 7.0"}}}),
    ]
    .into_iter()
    .chain(predicates())
    .map(|mut plan| {
        plan["version"] = json!(1);
        vela_cel::check(serde_json::from_value(plan).unwrap()).unwrap()
    })
    .collect()
}

/// Predicates that one field can fail, with fields beside it that can and that
/// cannot be missing or invalid.
fn predicates() -> Vec<Value> {
    let count = json!({"n": {"op": "count"}});
    let field = |attr: &str, kind: &str, policy: &str| {
        let mut field = json!({"attr": attr, "type": kind});
        if policy == "default" {
            let default = match kind {
                "string" => json!("v1"),
                "bool" => json!(false),
                "double" => json!(3.0),
                _ => json!(3),
            };
            field["default"] = default;
        }
        for member in ["missing", "invalid"] {
            if policy != "unknown" {
                field[member] = json!(policy);
            }
        }
        field
    };
    let mut plans = Vec::new();
    for policy in ["unknown", "exclude", "default"] {
        for (attr, kind, select) in [
            ("attributes.mixed", "string", "m == 'v2'"),
            ("attributes.mixed", "string", "m != 'v2'"),
            ("attributes.mixed", "string", "m >= 'v' && m < 'v3'"),
            ("attributes.mixed", "int", "m == 2"),
            ("attributes.mixed", "double", "m > 0.5"),
            ("attributes.mixed", "bool", "m == true"),
            ("attributes.cache", "string", "m == 'none'"),
            ("attributes.never", "string", "m == 'none'"),
            ("attributes.rare.one", "string", "m <= 'v'"),
            ("attributes.span_id", "string", "m == '0000000000000007'"),
            (
                "trace_id",
                "string",
                "m == '00000000000000000000000000000007'",
            ),
            ("msg", "string", "m > 'GET /cart/1'"),
            ("msg", "string", "m.contains('cart/1')"),
            (
                "attributes.mixed",
                "string",
                "m.startsWith('v') && !(m == 'v1')",
            ),
            (
                "attributes.mixed",
                "string",
                "m.startsWith('v') && m.endsWith('1')",
            ),
            (
                "attributes.cache",
                "string",
                "m.contains('s') && m != 'bypass'",
            ),
            ("event_name", "string", "m == 'otel.span'"),
        ] {
            let m = field(attr, kind, policy);
            plans.push(json!({"fields": {"m": m}, "select": select, "reduce": count}));
            let service = field("service", "string", policy);
            let level = field("level", "string", policy);
            plans.push(
                json!({"fields": {"l": level, "m": m, "s": service}, "group_by": ["s"],
                "select": format!("{select} && l != 'info'"), "reduce": count}),
            );
            let other = field("attributes.rare.two", "string", "unknown");
            plans.push(json!({"fields": {"m": m, "o": other}, "select": select, "reduce": count}));
            // The tested value is used once more, or beside a count that is not.
            plans.push(
                json!({"fields": {"m": m}, "select": select, "group_by": ["m"], "reduce": count}),
            );
            plans.push(
                json!({"fields": {"m": m, "s": service}, "select": select, "group_by": ["s"],
                "reduce": {"n": {"op": "count"}, "top": {"op": "max", "expr": "m"}}}),
            );
        }
    }
    plans
}

fn specs() -> Vec<QuerySpec> {
    let equal = |key: &str, value: &str| QuerySpec {
        field_equals: [(key.to_owned(), value.to_owned())].into(),
        ..QuerySpec::default()
    };
    let contains = |text: &str| QuerySpec {
        contains: Some(text.into()),
        ..QuerySpec::default()
    };
    let mut all = vec![
        QuerySpec::default(),
        QuerySpec {
            from_ms: Some(T0 + 1500),
            to_ms: Some(T0 + 6001),
            ..QuerySpec::default()
        },
        QuerySpec {
            min_level: Some(Severity::Error),
            ..QuerySpec::default()
        },
        QuerySpec {
            service: Some("worker".into()),
            from_ms: Some(T0 + 4999),
            ..QuerySpec::default()
        },
        QuerySpec {
            service: Some("unknown".into()),
            ..QuerySpec::default()
        },
        QuerySpec {
            code: Some("otel.span".into()),
            ..QuerySpec::default()
        },
        QuerySpec {
            code: Some("needle.seen".into()),
            min_level: Some(Severity::Warning),
            ..equal("cache", "hit")
        },
        QuerySpec {
            filter: Some(vela_core::Filter::parse("attributes.status = 503").unwrap()),
            ..QuerySpec::default()
        },
    ];
    for (key, value) in [
        ("status", "503"),
        ("cache", "bypass"),
        ("mixed", "null"),
        ("mixed", "v2"),
        ("mixed", r#"["needle",1]"#),
        ("rare.one", "true"),
        ("resource.zone", "Needle-1"),
        ("resource.n", "3"),
        ("event_name", "otel.span"),
        ("span_id", "0000000000000007"),
        ("never", "x"),
    ] {
        all.push(equal(key, value));
    }
    for text in [
        "needle",
        "Needle-1",
        "otel.sp",
        "took 7",
        "qzxwvj",
        "\"quotes\"",
        "ï n",
        "e",
    ] {
        all.push(contains(text));
    }
    all
}

/// Queries for few records, which the columns find.
fn selective() -> Vec<QuerySpec> {
    let trace = format!("{:032x}", 4399 / 5);
    let mut all: Vec<QuerySpec> = [
        format!("trace_id = \"{trace}\""),
        format!("trace_id in [\"{:032X}\", \"{trace}\"]", 3),
        "trace_id = \"none\"".to_owned(),
        "span_id = \"0000000000000007\"".to_owned(),
        "fields.span_id = \"special needle\"".to_owned(),
        format!("trace_id = \"{trace}\" or level >= critical"),
    ]
    .iter()
    .map(|text| QuerySpec {
        filter: Some(vela_core::Filter::parse(text).unwrap()),
        ..QuerySpec::default()
    })
    .collect();
    all.push(QuerySpec {
        from_ms: Some(T0 + 4398),
        to_ms: Some(T0 + 4402),
        ..QuerySpec::default()
    });
    all
}

#[test]
fn plans_on_columns_equal_plans_on_lines() {
    let mut random = Random(0x9e37_79b9_7f4a_7c15);
    let plans = plans();
    let definitions = definitions();
    // Attributes that columns alone cannot answer for make a segment fall back.
    for special in [false, true] {
        let dir = Temp::new(&format!("plans-{special}"));
        let raw = Temp::new(&format!("plans-raw-{special}"));
        drop(LogFsStore::open(&raw.0, None).unwrap());
        let mut store = LogFsStore::open(&dir.0, None).unwrap();
        for generation in 0..2 {
            // More than one block, and less.
            for i in 0..[4400, 600][generation as usize] {
                let rec = record(&mut random, generation * 5000 + i, special && i % 900 == 5);
                let definition = random.one(&definitions);
                store.write(&rec, definition.as_ref()).unwrap();
            }
            store.flush().unwrap();
            let name = format!("active-{:020}.jsonl", generation + 1);
            std::fs::copy(dir.0.join(&name), raw.0.join(&name)).unwrap();
            store.rotate_now(T0).unwrap();
            assert!(!dir.0.join(&name).exists());
        }
        let records = |dir: &Temp| {
            let queries = specs().into_iter().chain(selective());
            let query = |spec| {
                let found = vela_fs::query_dir_report(&dir.0, &spec).unwrap();
                assert!(!found.incomplete());
                json!([spec, found.records, found.truncated])
            };
            queries.map(query).collect::<Vec<_>>()
        };
        assert_eq!(records(&dir), records(&raw));
        let mut lines = Vec::new();
        for threads in [1, 3] {
            let limits = Limits {
                profile: Some("performance".into()),
                max_threads: Some(threads),
                ..Limits::default()
            };
            let pace = Pacer::new(limits.resolve().unwrap(), false);
            if lines.is_empty() {
                lines = outputs(&raw.0, &plans, &pace);
            }
            let columns = outputs(&dir.0, &plans, &pace);
            assert_eq!(columns.len(), lines.len());
            for (columns, lines) in columns.iter().zip(&lines) {
                assert_eq!(columns, lines, "{special} {threads}");
            }
        }
    }
}

/// Each combination of a severity number, a severity text and a body, in blocks
/// with bodies of either kind, of both, and of none.
#[test]
fn bodies_of_every_level_are_found() {
    let dir = Temp::new("levels");
    let raw = Temp::new("levels-raw");
    drop(LogFsStore::open(&raw.0, None).unwrap());
    let mut store = LogFsStore::open(&dir.0, None).unwrap();
    let mut random = Random(11);
    for generation in 0..4_u64 {
        for i in 0..2000_u64 {
            let number = match generation {
                0 => random.below(17),
                1 => 17 + random.below(8),
                _ => random.below(25),
            };
            let text = random.one(&[
                None,
                Some("ERROR"),
                Some("fatal"),
                Some("warn"),
                Some("odd"),
            ]);
            let is_numbered = generation == 1 || random.below(6) > 0;
            let body = match random.below(8) {
                _ if generation == 3 => None,
                0 => None,
                1 => Some(random.value()),
                2 => Some(json!(format!("alone {i}"))),
                n => Some(json!(format!("shared needle {n}"))),
            };
            let record = LogRecord {
                time_unix_nano: Some((T0 + generation * 3000 + i) * 1_000_000),
                severity_number: is_numbered.then_some(number as u8),
                severity_text: text.map(Into::into),
                body,
                ..LogRecord::default()
            };
            store.write(&record, None).unwrap();
        }
        store.flush().unwrap();
        let name = format!("active-{:020}.jsonl", generation + 1);
        std::fs::copy(dir.0.join(&name), raw.0.join(&name)).unwrap();
        store.rotate_now(T0).unwrap();
    }
    let m = json!({"attr": "msg", "type": "string"});
    let l = json!({"attr": "level", "type": "string"});
    let ts = json!({"attr": "ts_ms", "type": "int"});
    let count = json!({"n": {"op": "count"}});
    let plans: Vec<PhysicalPlan> = [
        json!({"fields": {"m": m}, "group_by": ["m"], "max_groups": 4096, "reduce": count}),
        json!({"fields": {"l": l, "m": m}, "group_by": ["l", "m"], "max_groups": 4096, "reduce": count}),
        json!({"fields": {"m": m}, "select": "m == 'shared needle 5'", "reduce": count}),
        json!({"fields": {"m": m, "l": l}, "select": "m.contains('needle')", "group_by": ["l"], "reduce": count}),
        json!({"fields": {"m": m, "t": ts}, "group_by": ["m"], "max_groups": 4096,
            "reduce": {"last": {"op": "max", "expr": "t"}}}),
        json!({"fields": {"l": l}, "group_by": ["l"], "reduce": count}),
    ]
    .into_iter()
    .map(|mut plan| {
        plan["version"] = json!(1);
        vela_cel::check(serde_json::from_value(plan).unwrap()).unwrap()
    })
    .collect();
    let levels = [
        None,
        Some(Severity::Trace),
        Some(Severity::Debug),
        Some(Severity::Info),
        Some(Severity::Warning),
        Some(Severity::Error),
        Some(Severity::Critical),
    ];
    let paces = [1, 3].map(|threads| {
        let limits = Limits {
            profile: Some("performance".into()),
            max_threads: Some(threads),
            ..Limits::default()
        };
        Pacer::new(limits.resolve().unwrap(), false)
    });
    for min_level in levels {
        for contains in [None, Some("NEEDLE 5"), Some("alone 7"), Some("absent")] {
            let spec = QuerySpec {
                min_level,
                contains: contains.map(Into::into),
                limit: 20_000,
                max_bytes: 1 << 30,
                ..QuerySpec::default()
            };
            let query = |dir: &Temp| {
                let found = vela_fs::query_dir_report(&dir.0, &spec).unwrap();
                assert!(!found.incomplete());
                json!(found.records)
            };
            assert_eq!(query(&dir), query(&raw), "{spec:?}");
            for plan in &plans {
                let lines = json!(filtered_scan(&raw.0, plan, &paces[0], &spec).unwrap());
                for pace in &paces {
                    let columns = filtered_scan(&dir.0, plan, pace, &spec).unwrap();
                    assert_eq!(json!(columns), lines, "{spec:?} {:?}", plan.logical.plan);
                }
            }
        }
    }
}

fn outputs(dir: &std::path::Path, plans: &[PhysicalPlan], pace: &Pacer) -> Vec<Value> {
    let mut out = Vec::new();
    for (number, spec) in specs().iter().enumerate() {
        for (at, plan) in plans.iter().enumerate() {
            // Not every combination.
            let step = if at < plans.len() - predicates().len() {
                5
            } else {
                23
            };
            if number > [3, 0][usize::from(step > 5)] && (number + at) % step != 0 {
                continue;
            }
            let output = filtered_scan(dir, plan, pace, spec).unwrap();
            out.push(json!([at, spec, output]));
        }
    }
    out
}

/// Several threads share the files of all streams. What they give, with what
/// they could not read, is what one thread gives.
#[test]
fn streams_give_the_same_with_any_number_of_threads() {
    let root = Temp::new("streams");
    let mut random = Random(11);
    let definitions = definitions();
    let mut records = 0;
    for stream in 0..7_u64 {
        let signal = if stream < 4 { "logs" } else { "traces" };
        let dir = root.0.join(signal).join(format!("s{stream}"));
        std::fs::create_dir_all(dir.parent().unwrap()).unwrap();
        let mut store = LogFsStore::open(&dir, None).unwrap();
        for generation in 0..3 {
            let count = [20, 150, 600][((stream + generation) % 3) as usize];
            for i in 0..count {
                let rec = record(&mut random, generation * 3000 + i, stream == 2);
                let definition = random.one(&definitions);
                store.write(&rec, definition.as_ref()).unwrap();
            }
            records += count;
            store.flush().unwrap();
            // The last file of most streams is still active.
            if generation < 2 || stream == 3 {
                store.rotate_now(T0).unwrap();
            }
        }
    }
    let mut plans = plans();
    plans.truncate(plans.len() - predicates().len());
    let scan = |threads, memory: &str, spec: &QuerySpec| {
        let limits =
            json!({"profile": "performance", "max_threads": threads, "max_memory_bytes": memory});
        let limits: Limits = serde_json::from_value(limits).unwrap();
        let pace = Pacer::new(limits.resolve().unwrap(), false);
        let scan = |plan| vela_fs::compute::data_scan(&root.0, plan, &pace, spec).unwrap();
        plans.iter().map(|plan| json!(scan(plan))).collect()
    };
    let compare = || {
        for spec in &specs()[..3] {
            let one: Vec<Value> = scan(1, "256 MiB", spec);
            for (threads, memory) in [(2, "256 MiB"), (5, "256 MiB"), (5, "20 MiB")] {
                assert_eq!(scan(threads, memory, spec), one, "{threads} {memory}");
            }
        }
        scan(1, "256 MiB", &QuerySpec::default())
    };
    let all = compare();
    assert_eq!(all[0]["results"][0]["values"]["n"]["value"], records);
    assert_eq!(all[0]["coverage"], "complete", "{}", all[0]);

    // Each damaged file counts once, whatever number of threads reads it.
    for (stream, segment) in [("logs/s0", 1), ("logs/s1", 1), ("logs/s1", 2)] {
        let path = root.0.join(stream).join(format!("seg-{segment:020}.col"));
        let mut bytes = std::fs::read(&path).unwrap();
        let columns = bytes.len() / 3;
        bytes[8..columns].iter_mut().for_each(|byte| *byte ^= 0x55);
        std::fs::write(&path, bytes).unwrap();
    }
    let damaged = compare();
    let issues = damaged[3]["reasons"].to_string();
    assert!(issues.contains("s0: 1 unreadable"), "{issues}");
    assert!(issues.contains("s1: 2 unreadable"), "{issues}");
}

#[test]
fn a_segment_file_is_read_on_its_own_as_its_lines_are() {
    let dir = Temp::new("file");
    let mut random = Random(5);
    let mut store = LogFsStore::open(&dir.0, None).unwrap();
    let definitions = definitions();
    for i in 0..300 {
        let rec = record(&mut random, i, true);
        let definition = random.one(&definitions);
        store.write(&rec, definition.as_ref()).unwrap();
    }
    LocalSink::flush(&mut store).unwrap();
    let active = dir.0.join("active-00000000000000000001.jsonl");
    let lines = dir.0.join("copy.jsonl");
    std::fs::copy(&active, &lines).unwrap();
    assert!(store.rotate_now(T0 + 10_000).unwrap());
    drop(store);
    let query = |path: &std::path::Path| {
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_vela"))
            .args(["query", "--limit", "1000", "--json", "--file"])
            .arg(path)
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
        let result: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(result["coverage"], "complete");
        result["records"].as_array().unwrap().clone()
    };
    let records = query(&dir.0.join("seg-00000000000000000001.col"));
    assert_eq!(records.len(), 300);
    assert_eq!(records, query(&lines));
}

/// Blocks can match without any of the columns that a plan reads.
#[test]
fn blocks_without_the_columns_of_a_plan_are_counted() {
    let root = Temp::new("absent");
    let mut random = Random(5);
    for stream in 0..3_u64 {
        let dir = root.0.join("logs").join(format!("s{stream}"));
        std::fs::create_dir_all(dir.parent().unwrap()).unwrap();
        let mut store = LogFsStore::open(&dir, None).unwrap();
        // Enough in the last block with texts for a thread of its own.
        for i in 0..20_000_u64 {
            let mut record = LogRecord {
                time_unix_nano: Some((T0 + i / 100) * 1_000_000),
                ..LogRecord::default()
            };
            if i < 8000 {
                let text: String = (0..6).map(|_| random.below(u64::MAX).to_string()).collect();
                record.body = Some(json!(text));
            }
            store.write(&record, None).unwrap();
        }
        store.flush().unwrap();
        store.rotate_now(T0).unwrap();
    }
    let plan = json!({"version": 1, "fields": {"m": {"attr": "msg", "type": "string", "missing": "default", "default": ""}},
        "select": "m == ''", "reduce": {"n": {"op": "count"}}});
    let plan = vela_cel::check(serde_json::from_value(plan).unwrap()).unwrap();
    for threads in [1, 2, 5] {
        let limits = json!({"profile": "performance", "max_threads": threads, "max_memory_bytes": "256 MiB"});
        let limits: Limits = serde_json::from_value(limits).unwrap();
        let pace = Pacer::new(limits.resolve().unwrap(), false);
        let output =
            vela_fs::compute::data_scan(&root.0, &plan, &pace, &QuerySpec::default()).unwrap();
        let output = json!(output);
        assert_eq!(output["coverage"], "complete", "{output}");
        assert_eq!(
            output["results"][0]["values"]["n"]["value"], 36_000,
            "{threads}"
        );
    }
}

#[test]
fn constant_text_filters_agree_with_raw_lines() {
    let dir = Temp::new("constant");
    let raw = Temp::new("constant-raw");
    drop(LogFsStore::open(&raw.0, None).unwrap());
    let mut store = LogFsStore::open(&dir.0, None).unwrap();
    let mut rng = Random(0x1234_abc9_5476_4312);
    for i in 0..5000 {
        let mut rec = LogRecord {
            received_unix_nano: (T0 + i) * 1_000_000,
            trace_id: Some(format!("{:032x}", 0x00ab_cdef + i / 5)),
            span_id: Some(format!("{:016x}", 0x0012_3abc + i)),
            ..LogRecord::default()
        };
        let id = match i {
            0 => "id-abcdef01-abcdef02-end".to_string(),
            1 => "id-abcdef01-abcdef03-end".to_string(),
            _ => format!(
                "id-{:08x}-{:08x}-end",
                rng.below(1 << 32),
                rng.below(1 << 32)
            ),
        };
        rec.attributes.insert("id".into(), json!(id));
        let n = if rng.below(3) == 0 { 0 } else { rng.below(440) };
        rec.attributes
            .insert("skew".into(), json!(format!("zone-{n}")));
        rec.attributes.insert(
            "path".into(),
            json!(format!("/item/{i:08}/page/{}", i % 17)),
        );
        rec.attributes.insert(
            "opaque".into(),
            json!(format!("Z{i:08}X{:09}", rng.below(100_000))),
        );

        rec.attributes
            .insert("common".into(), json!(rng.one(&["", "é", "a\"b", "1"])));
        if i % 7 != 0 {
            rec.attributes.insert("sparse".into(), json!("always"));
            rec.attributes.insert(
                "mixed".into(),
                rng.one(&[json!(1), json!("1"), json!(null), json!(format!("x{i}"))]),
            );
        }
        store.write(&rec, None).unwrap();
    }
    store.flush().unwrap();
    let name = "active-00000000000000000001.jsonl";
    std::fs::copy(dir.0.join(name), raw.0.join(name)).unwrap();
    store.rotate_now(T0).unwrap();
    for trace in [0x00ab_cdef, 0x00ab_cdef + 819, 0x00ab_cdef + 999] {
        let spec = QuerySpec {
            filter: Some(
                vela_core::Filter::parse(&format!("trace_id = \"{trace:032X}\"")).unwrap(),
            ),
            ..QuerySpec::default()
        };
        let scan = |dir: &Temp| {
            let report = vela_fs::query_dir_report(&dir.0, &spec).unwrap();
            assert!(!report.incomplete());
            assert_eq!(report.records.len(), 5);
            report.records
        };
        assert_eq!(scan(&dir), scan(&raw));
    }
    for (attr, select) in [
        ("id", "a == 'id-abcdef01-abcdef02-end'"),
        ("id", "a == 'id-abcdef01-abcdef04-end'"),
        ("id", "a == 'id-abcdef01-abcdef02-END'"),
        ("id", "a == 'id-abcdef01-abcdef03-end' || a == ''"),
        ("id", "a == 'id-abcdef01-abcdef04-end' || a == 'é'"),
        ("path", "a == '/item/00004096/page/16'"),
        ("path", "a == '/item/00005000/page/1'"),
        ("opaque", "a == 'Z00000100X999999999'"),
        ("skew", "a == 'zone-77'"),
        ("skew", "a == 'zone-0'"),
        ("skew", "a == 'zone-999'"),
        ("common", "a == 'absent'"),
        ("common", "a != 'absent'"),
        ("common", "a == '' || a == 'é'"),
        ("common", "a == 'a\"b'"),
        ("mixed", "a == '1'"),
        ("sparse", "a == 'never'"),
    ] {
        let plan = json!({"version": 1, "fields": {"a": {"attr": format!("attributes.{attr}"), "type": "string"}},
            "select": select, "reduce": {"n": {"op": "count"}}});
        let plan = vela_cel::check(serde_json::from_value(plan).unwrap()).unwrap();
        for threads in 1..=4 {
            let limits = Limits {
                profile: Some("performance".into()),
                max_threads: Some(threads),
                ..Limits::default()
            };
            let pace = Pacer::new(limits.resolve().unwrap(), false);
            let scan = |dir: &Temp| {
                json!(filtered_scan(&dir.0, &plan, &pace, &QuerySpec::default()).unwrap())
            };
            assert_eq!(scan(&dir), scan(&raw), "{select} {threads}");
        }
    }
}

#[test]
fn projected_filters_and_aggregates_equal_the_original_rows() {
    let mut random = Random(0x1dab_5aed_4efb_0942);
    let defs = definitions();
    let dir = Temp::new("project");
    let mut store = LogFsStore::open(&dir.0, None).unwrap();
    for i in 0..4600 {
        let mut rec = record(&mut random, i, false);
        let n = random.below(17);
        rec.attributes.insert("object".into(), json!({"x":n}));
        if n > 4 {
            rec.attributes
                .insert("small".into(), json!(n.cast_signed() - 9));
            rec.attributes
                .insert("word".into(), json!(format!("v{}", n % 4)));
        }
        if n % 3 == 1 {
            rec.attributes.insert("object.x".into(), json!(-1));
        }
        if n % 4 == 2 {
            rec.attributes.insert("span_id".into(), json!("app"));
        }
        rec.attributes
            .insert("offset".into(), json!(i.cast_signed() - 2500));
        store.write(&rec, random.one(&defs).as_ref()).unwrap();
    }
    store.flush().unwrap();
    let run = || {
        let mut results = Vec::new();
        for (name, kind, test) in [("small", "int", "a != 1"), ("word", "string", "a != 'v1'")] {
            let plan = json!({"version": 1,
                "fields": {"a": {"attr": format!("attributes.{name}"), "type": kind}},
                "select": test, "group_by": ["a"], "max_groups": 3, "reduce": {"n": {"op": "count"}}});
            let plan = vela_cel::check(serde_json::from_value(plan).unwrap()).unwrap();
            let pace = vela_fs::interactive();
            results.push(json!(
                filtered_scan(&dir.0, &plan, &pace, &QuerySpec::default()).unwrap()
            ));
        }
        // Compare dictionary keys, missing cells and distinct keys
        // beyond the admission limit, also with a time bucket.
        for (dim, metric, bucket) in [
            ("word", "small", None),
            ("field:word", "offset", Some(1500)),
            ("offset", "mixed", None),
            ("missing", "offset", None),
            ("mixed", "offset", Some(999)),
        ] {
            for filter in [
                None,
                Some("fields.word =~ '^v[03]$' and fields.small >= -4"),
            ] {
                let spec = vela_fs::AggregateSpec {
                    filter: QuerySpec {
                        filter: filter.map(|expr| vela_core::Filter::parse(expr).unwrap()),
                        ..QuerySpec::default()
                    },
                    group_by: vec![dim.into()],
                    metric_field: Some(metric.into()),
                    bucket_ms: bucket,
                    top: 9,
                };
                let result = vela_fs::aggregate_dir(&dir.0, &spec).unwrap();
                assert_eq!(result.scanned_records, 4600);
                results.push(json!(result));
            }
        }
        for expression in [
            "fields.object.x >= 8 and not exists fields.rare.one",
            "msg =~ 'cart' or fields.status in [404,503]",
            "exists fields.resource.zone and fields.cache != 'hit'",
            "level >= warning or fields.span_id = 'app'",
            "exists fields.event_name or exists fields.mixed.a.b",
            "fields.offset > -1300 and fields.offset < 1100",
            "fields.word in ['v1','v2'] and fields.small < 1",
            "exists fields.mixed and fields.mixed != 'x'",
            "fields.object =~ '1' and fields.word !~ 'v0'",
        ] {
            let filter = QuerySpec {
                filter: Some(vela_core::Filter::parse(expression).unwrap()),
                limit: 31,
                max_bytes: 8192,
                ..QuerySpec::default()
            };
            let report = vela_fs::query_dir_report(&dir.0, &filter).unwrap();
            assert!(!report.incomplete());
            results.push(json!([
                report.records,
                report.truncated,
                report.discarded_max_ts
            ]));
            for metric in ["mixed", "offset", "resource.n"] {
                let spec = vela_fs::AggregateSpec {
                    filter: filter.clone(),
                    group_by: ["service", "code", "field:cache", "object.x", "scope.name"]
                        .map(String::from)
                        .into(),
                    metric_field: Some(metric.into()),
                    bucket_ms: Some(999),
                    top: 7,
                };
                let result = vela_fs::aggregate_dir(&dir.0, &spec).unwrap();
                assert_eq!(result.scanned_records, 4600);
                results.push(json!(result));
            }
        }
        results
    };
    let raw = run();
    store.rotate_now(T0).unwrap();
    assert!(!dir.0.join("active-00000000000000000001.jsonl").exists());
    for (before, after) in raw.iter().zip(run()) {
        assert_eq!(before, &after);
    }
}

fn view(step_ms: u64) -> vela_fs::compute::views::View {
    vela_fs::compute::views::View {
        name: "all".into(),
        fields: [
            "service",
            "level",
            "event_name",
            "attributes.cache",
            "attributes.status",
            "attributes.mixed",
            "attributes.never",
            "attributes.resource.zone",
        ]
        .map(String::from)
        .into(),
        measures: [
            ("attributes.size".to_owned(), vec![0.5, 1.0, 2.0, 1e9]),
            ("attributes.time".to_owned(), vec![-1.0, 0.0, 10.0, 100.0]),
        ]
        .into(),
        step_ms,
        retain_seconds: 0,
        max_bytes: 64 << 20,
        max_rows: 100_000,
    }
}

#[test]
fn members_of_a_span_are_fields_of_a_plan() {
    let temp = Temp::new("span-members");
    let mut store = LogFsStore::open(&temp.0, None).unwrap();
    for (i, ms) in [2.5, 7.25, 4.0].into_iter().enumerate() {
        let mut rec = LogRecord {
            time_unix_nano: Some(T0 * 1_000_000 + i as u64),
            received_unix_nano: T0 * 1_000_000,
            event_name: Some("otel.span".into()),
            ..LogRecord::default()
        };
        let kind = if i == 2 { "client" } else { "server" };
        let span = json!({"duration_ms": ms, "kind": kind});
        rec.attributes.insert("otel.span".into(), span);
        store.write(&rec, None).unwrap();
    }
    let plan = json!({"version": 1, "group_by": ["k"], "reduce": {"n": {"op": "count"}, "max": {"op": "max", "expr": "d"}},
        "fields": {"k": {"attr": "attributes.otel.span.kind", "type": "string"},
            "d": {"attr": "attributes.otel.span.duration_ms", "type": "double"}}});
    let plan = vela_cel::check(serde_json::from_value(plan).unwrap()).unwrap();
    for sealed in [false, true] {
        store.maintain_report(T0, sealed).unwrap();
        let limits = Limits {
            profile: Some("performance".into()),
            ..Default::default()
        };
        let pace = Pacer::new(limits.resolve().unwrap(), false);
        let out = filtered_scan(&temp.0, &plan, &pace, &QuerySpec::default()).unwrap();
        let rows: Vec<_> = (out.results.iter())
            .map(|r| json!([r.key, r.values["n"].value, r.values["max"].value]))
            .collect();
        assert_eq!(
            rows,
            [json!([["client"], 1, 4.0]), json!([["server"], 2, 7.25])]
        );
    }
}

/// Uses of measures, with every way to treat what is not a number.
fn measured() -> Vec<PhysicalPlan> {
    let mut plans = Vec::new();
    for policy in ["unknown", "exclude", "default"] {
        for (attr, kind, reduce) in [
            (
                "attributes.size",
                "int",
                json!({"sum": {"op": "sum", "expr": "m"}, "h": {"op": "histogram", "expr": "m", "bounds": [1.0, 1e9]},
                    "least": {"op": "min", "expr": "m"}, "most": {"op": "max", "expr": "m"}, "n": {"op": "count"}}),
            ),
            (
                "attributes.time",
                "double",
                json!({"h": {"op": "histogram", "expr": "m", "bounds": [0.0, 100.0]},
                    "least": {"op": "min", "expr": "m"}, "most": {"op": "max", "expr": "m"}, "n": {"op": "count"},
                    "errors": {"op": "count_if", "expr": "s >= 500"}}),
            ),
        ] {
            let mut field = json!({"attr": attr, "type": kind});
            if policy != "unknown" {
                field["missing"] = json!(policy);
                field["invalid"] = json!(policy);
            }
            if policy == "default" {
                field["default"] = if kind == "int" { json!(7) } else { json!(7.5) };
            }
            for group in [json!([]), json!(["c"])] {
                let plan = json!({"version": 1, "group_by": group, "reduce": reduce,
                    "fields": {"m": field, "c": {"attr": "attributes.cache", "type": "string"},
                        "s": {"attr": "attributes.status", "type": "int"}},
                    "select": "c != 'bypass'", "post": {"span": "most - least"}});
                plans.push(vela_cel::check(serde_json::from_value(plan).unwrap()).unwrap());
            }
        }
    }
    plans
}

/// Whether the view has all that a plan needs.
fn answered(plan: &PhysicalPlan) -> bool {
    let view = view(1000);
    let logical = &plan.logical.plan;
    let fields = logical.fields.values();
    let reducers = logical.reduce.values();
    vela_compute::Engine::new(plan).ignores_time()
        && reducers.clone().count() > 0
        && fields.clone().all(|field| {
            view.fields.contains(&field.attr) || view.measures.contains_key(&field.attr)
        })
}

#[test]
fn a_view_answers_as_the_records_do_after_they_are_gone() {
    let raw = Temp::new("view-raw");
    let viewed = Temp::new("view-only");
    let mut random = Random(0x5DEE_CE66_D1CE_4E5B);
    let definitions = definitions();
    let policy = || {
        Some(vela_fs::Policy {
            segment_bytes: 32 << 10,
            retain_seconds: 3600,
            ..Default::default()
        })
    };
    let mut stores = [&raw.0, &viewed.0].map(|dir| LogFsStore::open(dir, policy()).unwrap());
    vela_fs::compute::views::declare(&viewed.0, &[view(1000)], vela_fs::EvidenceAccess::Private)
        .unwrap();
    for i in 0..1500 {
        let mut rec = record(&mut random, i, false);
        if random.below(4) > 0 {
            let n = i64::try_from(random.below(1000)).unwrap();
            let size = random.one(&[
                json!(n),
                json!(1_i64 << 53),
                json!(1),
                json!(1.5),
                json!("x"),
            ]);
            rec.attributes.insert("size".into(), size);
        }
        if random.below(4) > 0 {
            let x = random.below(100_000) as f64 / 700.0 - 5.0;
            let time = random.one(&[json!(x), json!(0.0), json!(100.0), json!(3), json!(null)]);
            rec.attributes.insert("time".into(), time);
        }
        let definition = random.one(&definitions);
        for store in &mut stores {
            store.write(&rec, definition.as_ref()).unwrap();
        }
    }
    let [mut raw_store, mut viewed_store] = stores;
    raw_store.maintain_report(T0, true).unwrap();
    viewed_store.maintain_report(T0, true).unwrap();
    let specs = [
        QuerySpec::default(),
        QuerySpec {
            from_ms: Some(T0),
            to_ms: Some(T0 + 999),
            ..Default::default()
        },
        QuerySpec {
            service: Some("api".into()),
            min_level: Some(Severity::Warning),
            ..Default::default()
        },
        // Not on whole steps.
        QuerySpec {
            from_ms: Some(T0 + 300),
            ..Default::default()
        },
    ];
    let threads = |max_threads| Limits {
        profile: Some("performance".into()),
        max_threads: Some(max_threads),
        ..Default::default()
    };
    let scan = |dir: &PathBuf, plan: &PhysicalPlan, spec: &QuerySpec, n| {
        let pace = Pacer::new(threads(n).resolve().unwrap(), false);
        json!(filtered_scan(dir, plan, &pace, spec).unwrap())
    };
    // Those that a view cannot answer all take the same path.
    let plans: Vec<_> = plans()
        .into_iter()
        .chain(measured())
        .enumerate()
        .filter(|(i, plan)| answered(plan) || i % 5 == 0)
        .map(|(_, plan)| plan)
        .collect();
    let mut wanted = Vec::new();
    for (i, plan) in plans.iter().enumerate() {
        for (j, spec) in specs.iter().enumerate() {
            let expected = scan(&raw.0, plan, spec, 1);
            for n in &[1, 4][usize::from(j > 0)..] {
                assert_eq!(
                    scan(&viewed.0, plan, spec, *n),
                    expected,
                    "plan {i} spec {j}"
                );
            }
            wanted.push(expected);
        }
    }
    // Some of the records go, and then all.
    let report = vela_fs::compute::views::report(&viewed.0);
    assert_eq!((report.len(), report[0].skipped), (1, 0));
    assert!(report[0].parts > 3, "{report:?}");
    let segments = |dir: &PathBuf| {
        let mut names: Vec<_> = std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.extension().is_some_and(|end| end == "col"))
            .collect();
        names.sort();
        names
    };
    let last = 1500;
    for now in [T0 + 3_600_000 + last / 2, T0 + 7_200_000 + last] {
        viewed_store.maintain_report(now, false).unwrap();
        let left = segments(&viewed.0).len();
        assert_eq!(left == 0, now > T0 + 7_200_000, "{left}");
        let mut answers = 0;
        let mut wanted = wanted.iter();
        for (i, plan) in plans.iter().enumerate() {
            for (j, spec) in specs.iter().enumerate() {
                let expected = wanted.next().unwrap();
                let got = scan(&viewed.0, plan, spec, 4);
                if got != *expected && (!answered(plan) || j == 3) {
                    // It says what is missing instead.
                    let reasons = got["reasons"].to_string();
                    let known = reasons.contains("pruned data") || reasons.contains("in steps of");
                    assert!(known, "plan {i} spec {j}: {reasons}");
                    continue;
                }
                answers += 1;
                assert_eq!(&got, expected, "plan {i} spec {j}, {left} segments");
            }
        }
        assert!(answers > 60, "{answers}");
    }
    // The next generation does not take a number that a part has.
    drop(viewed_store);
    let mut again = LogFsStore::open(&viewed.0, policy()).unwrap();
    let rec = record(&mut random, 10, false);
    again.write(&rec, None).unwrap();
    again.maintain_report(T0, true).unwrap();
    raw_store.write(&rec, None).unwrap();
    raw_store.maintain_report(T0, true).unwrap();
    let spec = QuerySpec::default();
    assert_eq!(
        scan(&viewed.0, &plans[0], &spec, 1),
        scan(&raw.0, &plans[0], &spec, 1)
    );
}
