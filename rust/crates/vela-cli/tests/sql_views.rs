//! The tables `view_<name>` give what the records gave, also once those are gone, and
//! what `agg` gives.

use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use vela_core::protocol::OutputEncoding;
use vela_core::{Coverage, Definition, LocalSink, LogRecord, QuerySpec};
use vela_fs::compute::views::{self, View};
use vela_fs::{EvidenceAccess, LogFsStore, Policy};
use vela_sql::{SqlOutput, SqlRequest, execute_sql};

const T0: u64 = 1_700_000_000_000;
const HOUR: u64 = 3_600_000;
const STEP: u64 = 1000;

struct Temp(PathBuf);
impl Temp {
    fn new(name: &str) -> Self {
        let path =
            std::env::temp_dir().join(format!("vela-sql-views-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
    fn stream(&self, signal: &str, name: &str) -> PathBuf {
        self.0.join(signal).join(name)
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
}

fn open(dir: &Path) -> LogFsStore {
    let policy = Policy {
        retain_seconds: 3600,
        ..Policy::default()
    };
    std::fs::create_dir_all(dir).unwrap();
    LogFsStore::open(dir, Some(policy)).unwrap()
}

fn declare(dir: &Path, views: &[View]) {
    views::declare(dir, views, EvidenceAccess::Private).unwrap();
}

fn view(name: &str, fields: &[&str], measures: &[&str]) -> View {
    View {
        name: name.into(),
        fields: fields.iter().map(ToString::to_string).collect(),
        measures: (measures.iter())
            .map(|attr| ((*attr).to_owned(), View::auto_bounds()))
            .collect(),
        step_ms: STEP,
        retain_seconds: 0,
        max_bytes: 64 << 20,
        max_rows: 100_000,
    }
}

fn http() -> View {
    view(
        "HTTP routes",
        &[
            "service",
            "level",
            "event_name",
            "attributes.route",
            "attributes.mixed",
            "attributes.http.status",
        ],
        &["attributes.time", "attributes.size"],
    )
}

fn request(sql: &str, root: &Path) -> SqlRequest {
    SqlRequest {
        sql: sql.to_owned(),
        data_dir: Some(root.to_path_buf()),
        log_dirs: Vec::new(),
        trace_dirs: Vec::new(),
        from_ms: None,
        to_ms: None,
        max_rows: 100_000,
        max_bytes: 64 << 20,
        deadline: Duration::from_mins(5),
        encoding: OutputEncoding::Objects,
        force_redact: true,
        pace: vela_fs::interactive(),
    }
}

fn run(sql: &str, root: &Path) -> SqlOutput {
    execute_sql(request(sql, root)).unwrap_or_else(|error| panic!("{sql}: {error}"))
}

fn ask(sql: &str, root: &Path) -> Vec<Value> {
    let out = run(sql, root);
    assert_eq!(out.coverage, Coverage::Complete, "{sql}: {:?}", out.reasons);
    out.rows
}

/// The same, but for the last digits of sums of fractions.
fn assert_same(got: &[Value], expected: &[Value], what: &str) {
    assert_eq!(got.len(), expected.len(), "{what}");
    for (got, expected) in got.iter().zip(expected) {
        let (got, expected) = (got.as_object().unwrap(), expected.as_object().unwrap());
        for (name, value) in expected {
            let near = |a: f64, b: f64| (a - b).abs() <= 1e-9 * a.abs().max(b.abs());
            let same = match (got[name].as_f64(), value.as_f64()) {
                (Some(a), Some(b)) if name.ends_with("_sum") => near(a, b),
                _ => got[name] == *value,
            };
            assert!(same, "{what}: {name} in {got:?}, expected {expected:?}");
        }
    }
}

fn random_record(random: &mut Random, at: u64) -> LogRecord {
    let time = (T0 + at) * 1_000_000 + random.below(1_000_000);
    let mut record = LogRecord {
        time_unix_nano: Some(time),
        received_unix_nano: time + random.below(1_000_000_000),
        ..LogRecord::default()
    };
    if random.below(4) > 0 {
        record.severity_number = Some(random.one(&[1, 5, 9, 9, 13, 17, 21]));
    }
    if random.below(3) == 0 {
        record.event_name = Some(random.one(&["start", "it's", "password=hunter2"]).into());
    }
    let mut set = |key: &str, value: Value| record.attributes.insert(key.into(), value);
    set("route", json!(format!("/{}", random.below(4))));
    set(
        "http.status",
        random.one(&[json!(200), json!(503), json!("503")]),
    );
    if random.below(2) == 0 {
        let mixed = random.one(&[
            json!("plain"),
            json!("with \"quotes\"\n"),
            json!("Bearer abcdefghijklmnopqrstuvwxyz0123456789"),
            json!(""),
            json!(7),
            json!(-7),
            json!(7.0),
            json!(1e300),
            json!(0.1),
            json!(true),
            json!(null),
            json!({"a": 1}),
            json!([1]),
        ]);
        set("mixed", mixed);
    }
    if random.below(5) > 0 {
        let x = random.below(1 << 20) as f64 / 700.0;
        let time = random.one(&[json!(x), json!(x / 1e4), json!(0.0), json!(3), json!("x")]);
        set("time", time);
    }
    if random.below(5) > 0 {
        let n = random.below(5000);
        set(
            "size",
            random.one(&[json!(n), json!(1_i64 << 40), json!(true)]),
        );
    }
    record
}

/// All that a view has of a step and of a kind of records, from the view.
const FROM_VIEW: &str = "SELECT ts_ms AS t, stream, service, level, event_name, route, mixed,
    http_status, sum(records) AS n, sum(time_count) AS time_count, sum(time_sum) AS time_sum,
    min(time_min) AS time_min, max(time_max) AS time_max, sum(size_count) AS size_count,
    sum(size_sum) AS size_sum, min(size_min) AS size_min, max(size_max) AS size_max
  FROM view_http_routes GROUP BY ALL ORDER BY 1, 2, 3, 4, 5, 6, 7, 8";

/// The same from the records.
fn from_logs(filter: &str) -> String {
    let number = |key: &str| {
        let get = format!("json_get_float(attributes, '{key}')");
        format!(
            "count({get}) AS {key}_count, sum({get}) AS {key}_sum, min({get}) AS {key}_min, max({get}) AS {key}_max"
        )
    };
    format!(
        "SELECT ts_ms - ts_ms % {STEP} AS t, service AS stream, service, level, event_name,
            attributes ->> 'route' AS route,
            CASE WHEN json_contains(attributes, 'mixed') AND attributes ->> 'mixed' IS NULL THEN '(not kept)'
                WHEN left(attributes ->> 'mixed', 1) IN ('{{', '[')
                AND attributes ->> 'mixed' <> '[REDACTED]' THEN '(not kept)'
                ELSE attributes ->> 'mixed' END AS mixed,
            attributes ->> 'http.status' AS http_status, count(*) AS n, {}, {}
        FROM logs {filter} GROUP BY ALL ORDER BY 1, 2, 3, 4, 5, 6, 7, 8",
        number("time"),
        number("size")
    )
}

/// Two data directories with the same records, of which one has views and forgets
/// records after an hour.
struct Pair {
    raw: Temp,
    viewed: Temp,
    stores: Vec<(LogFsStore, LogFsStore, Arc<Definition>)>,
    now: u64,
}
impl Pair {
    fn new(name: &str) -> Self {
        let raw = Temp::new(&format!("{name}-raw"));
        let viewed = Temp::new(&format!("{name}-viewed"));
        let stores = ["api", "web"].map(|service| {
            let dirs = [&raw, &viewed].map(|root| root.stream("logs", service));
            let stores = dirs.clone().map(|dir| open(&dir));
            declare(&dirs[1], &[http()]);
            let [raw, viewed] = stores;
            (raw, viewed, Arc::new(Definition::service(service)))
        });
        Self {
            raw,
            viewed,
            stores: stores.into(),
            now: 0,
        }
    }
    fn write(&mut self, record: &LogRecord, to: usize) {
        let (raw, viewed, definition) = &mut self.stores[to];
        for store in [raw, viewed] {
            store.write(record, Some(definition)).unwrap();
        }
    }
    /// Seals what there is, and drops what is older than an hour.
    fn maintain(&mut self) {
        for (raw, viewed, _) in &mut self.stores {
            raw.maintain_report(T0, true).unwrap();
            viewed.maintain_report(T0 + self.now, true).unwrap();
        }
    }
    fn flush(&mut self) {
        for (raw, viewed, _) in &mut self.stores {
            raw.flush().unwrap();
            viewed.flush().unwrap();
        }
    }
    fn dir(&self) -> PathBuf {
        self.viewed.stream("logs", "api")
    }
}

/// The files in a directory whose name has this end.
fn files(dir: &Path, end: &str) -> Vec<PathBuf> {
    let mut all: Vec<_> = (std::fs::read_dir(dir).unwrap())
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.to_string_lossy().ends_with(end))
        .collect();
    all.sort();
    all
}
fn parts(stream: &Path) -> Vec<PathBuf> {
    let mut all = Vec::new();
    for dir in files(&stream.join("views"), "") {
        all.extend(files(&dir, ".view"));
    }
    all
}

#[test]
fn a_view_gives_what_the_records_gave_through_rounds_of_retention() {
    through_rounds("rounds", false);
}

/// Repeats and corrections come later, in the same file or in another one.
#[test]
fn a_view_counts_each_key_once_through_rounds_of_retention() {
    through_rounds("keyed-rounds", true);
}

fn through_rounds(name: &str, keyed: bool) {
    let mut random = Random(0x5DEE_CE66_D1CE_4E5B);
    let mut pair = Pair::new(name);
    let mut recent: Vec<(u64, LogRecord, usize)> = Vec::new();
    for round in 0..12 {
        pair.now = round * HOUR / 3;
        for _ in 0..120 {
            // Some are late, by up to half an hour, and some come in steps of others.
            let late = random.one(&[0, 0, 0, HOUR / 2]);
            let at = (pair.now + random.below(9_000)).saturating_sub(random.below(late + 1));
            let to = random.below(2) as usize;
            let mut record = random_record(&mut random, at);
            if keyed && random.below(5) > 0 {
                let key = format!("key {round} {}", random.below(u64::MAX));
                record.attributes.insert("vela.key".into(), json!(key));
                recent.push((round, record.clone(), to));
            }
            pair.write(&record, to);
            if keyed && random.below(3) == 0 {
                // Of the last two rounds, whose segments are all there.
                recent.retain(|(at, ..)| at + 2 > round);
                let (_, mut again, to) = random.one(&recent);
                if random.below(2) == 0 {
                    let route = json!(format!("/{}", random.below(4)));
                    again.attributes.insert("route".into(), route);
                }
                pair.write(&again, to);
            }
        }
        // Every state: records in no segment, and in one with and without a part.
        pair.flush();
        for sealed in [false, true] {
            if sealed {
                pair.maintain();
            }
            let expected = ask(&from_logs(""), &pair.raw.0);
            let got = ask(FROM_VIEW, &pair.viewed.0);
            assert_same(&got, &expected, &format!("round {round}, sealed: {sealed}"));
        }
        // Whole steps, whatever the range.
        let from = T0 + random.below(pair.now + 9_000);
        let to = from + random.below(pair.now + 9_000);
        let first = from - from % STEP;
        let last = to - to % STEP + STEP - 1;
        let filter = format!("WHERE ts_ms BETWEEN {first} AND {last}");
        let expected = ask(&from_logs(&filter), &pair.raw.0);
        let out = execute_sql(SqlRequest {
            from_ms: Some(from),
            to_ms: Some(to),
            ..request(FROM_VIEW, &pair.viewed.0)
        });
        let out = out.unwrap();
        assert_eq!(out.coverage, Coverage::Complete, "{:?}", out.reasons);
        assert_same(&out.rows, &expected, "a range of the request");
        let filtered = FROM_VIEW.replace(
            "GROUP BY",
            &format!("WHERE ts_ms >= {first} AND ts_ms <= {to} GROUP BY"),
        );
        assert_same(
            &ask(&filtered, &pair.viewed.0),
            &expected,
            "a filter on time",
        );
        let one = FROM_VIEW.replace("GROUP BY", "WHERE stream = 'web' GROUP BY");
        let expected = ask(&from_logs("WHERE service = 'web'"), &pair.raw.0);
        assert_same(
            &ask(&one, &pair.viewed.0),
            &expected,
            "a filter on the stream",
        );
    }
    let left = files(&pair.dir(), ".col").len();
    assert!((1..12).contains(&left), "{left} of 12 segments");
    percentiles(&pair);
    as_agg(&pair);
    records_that_are_gone(&pair);
    damage(&pair, keyed);
}

/// `histogram_quantile` against the exact answer.
fn percentiles(pair: &Pair) {
    for q in ["0", "0.01", "0.5", "0.95", "0.999", "1"] {
        for (group, raw_group) in [("0", "0"), ("route", "attributes ->> 'route'")] {
            let exact = ask(
                &format!(
                    "SELECT {raw_group} AS g, count(x) AS n, percentile_cont({q}) WITHIN GROUP (ORDER BY x) AS p
                    FROM (SELECT attributes, json_get_float(attributes, 'time') AS x FROM logs)
                    WHERE x IS NOT NULL GROUP BY 1 ORDER BY 1"
                ),
                &pair.raw.0,
            );
            let got = ask(
                &format!(
                    "SELECT {group} AS g, histogram_quantile({q}, time_hist) AS p, sum(time_count) AS n
                    FROM view_http_routes GROUP BY 1 ORDER BY 1"
                ),
                &pair.viewed.0,
            );
            assert_eq!(got.len(), exact.len());
            for (got, exact) in got.iter().zip(&exact) {
                let p: Value = match &got["p"] {
                    Value::String(text) => serde_json::from_str(text).unwrap(),
                    other => other.clone(),
                };
                assert_eq!((&got["g"], &p["count"]), (&exact["g"], &exact["n"]));
                let of = |name: &str| p[name].as_f64().unwrap();
                let exact = exact["p"].as_f64().unwrap();
                let slack = 1e-9 * exact.abs();
                assert!(
                    of("lo") <= exact + slack && exact <= of("hi") + slack,
                    "{q} {p} {exact}"
                );
                assert!(of("lo") <= of("value") && of("value") <= of("hi"));
                if q == "0" || q == "1" {
                    assert_eq!(p["value"], json!(exact));
                }
            }
        }
    }
}

/// What a plan gives, which uses the view without naming it.
fn as_agg(pair: &Pair) {
    let plan = json!({"version": 1, "group_by": ["r"],
        "fields": {"r": {"attr": "attributes.route", "type": "string"},
            "size": {"attr": "attributes.size", "type": "int", "missing": "exclude", "invalid": "exclude"}},
        "reduce": {"n": {"op": "count"}, "sum": {"op": "sum", "expr": "size"},
            "min": {"op": "min", "expr": "size"}, "max": {"op": "max", "expr": "size"}}});
    let plan = vela_cel::check(serde_json::from_value(plan).unwrap()).unwrap();
    let spec = QuerySpec::default();
    let pace = vela_fs::interactive();
    let out = vela_fs::compute::filtered_scan(&pair.dir(), &plan, &pace, &spec).unwrap();
    assert!(out.reasons.is_empty(), "{:?}", out.reasons);
    let mut groups = BTreeMap::new();
    for result in &out.results {
        let of = |name: &str| json!(result.values[name].value).as_f64().unwrap();
        groups.insert(
            json!(result.key)[0].as_str().unwrap().to_owned(),
            ["n", "sum", "min", "max"].map(of),
        );
    }
    let rows = ask(
        "SELECT route, sum(records) AS n, sum(size_sum) AS sum, min(size_min) AS min, max(size_max) AS max
        FROM view_http_routes WHERE stream = 'api' GROUP BY route",
        &pair.viewed.0,
    );
    assert_eq!(rows.len(), groups.len());
    for row in rows {
        let of = |name: &str| row[name].as_f64().unwrap();
        let route = row["route"].as_str().unwrap();
        let numbers = ["n", "sum", "min", "max"].map(of);
        assert_eq!(json!(numbers), json!(groups[route]), "{route}");
    }
}

/// A query of records says what is gone, and who still knows about it.
fn records_that_are_gone(pair: &Pair) {
    let out = run("SELECT count(*) AS n FROM logs", &pair.viewed.0);
    assert_eq!(out.coverage, Coverage::Partial);
    let reasons = out.reasons.join("\n");
    assert!(reasons.contains("overlaps pruned data"), "{reasons}");
    assert!(
        reasons.contains("view_http_routes has their numbers since 2023-11-14"),
        "{reasons}"
    );
    assert!(reasons.contains("mixed, route, "), "{reasons}");
    // Not if all of the range is there.
    let out = execute_sql(SqlRequest {
        from_ms: Some(T0 + pair.now),
        ..request("SELECT count(*) AS n FROM logs", &pair.viewed.0)
    });
    let out = out.unwrap();
    assert_eq!(out.reasons, Vec::<String>::new());
}

/// What a crash or a bad disk leaves. The numbers are right or not complete.
fn damage(pair: &Pair, keyed: bool) {
    let dir = pair.dir();
    let expected = ask(FROM_VIEW, &pair.viewed.0);
    let total = "SELECT sum(records) AS n FROM view_http_routes";
    let all = ask(total, &pair.viewed.0)[0]["n"].as_u64().unwrap();
    let flip = |path: &Path, i: usize| {
        let mut bytes = std::fs::read(path).unwrap();
        let i = i.min(bytes.len() - 1);
        bytes[i] ^= 0x55;
        std::fs::write(path, bytes).unwrap();
    };
    let parts = parts(&dir);
    // The start of a part that was never finished.
    let view = parts[0].parent().unwrap();
    std::fs::write(view.join(".tmp-7"), "half").unwrap();
    std::fs::write(view.join("9.view.tmp"), "half").unwrap();
    assert_same(
        &ask(FROM_VIEW, &pair.viewed.0),
        &expected,
        "a rest of a part",
    );
    // The newest one has a segment, which is read instead.
    let newest = parts.last().unwrap();
    let whole = std::fs::read(newest).unwrap();
    for i in (0..whole.len()).step_by(whole.len() / 9 + 1) {
        flip(newest, i);
        let got = ask(FROM_VIEW, &pair.viewed.0);
        assert_same(&got, &expected, "a damaged part with a segment");
        std::fs::write(newest, &whole).unwrap();
    }
    std::fs::remove_file(newest).unwrap();
    assert_same(&ask(FROM_VIEW, &pair.viewed.0), &expected, "no part yet");
    std::fs::write(newest, &whole).unwrap();
    // The oldest one has none.
    let oldest = &parts[0];
    let whole = std::fs::read(oldest).unwrap();
    for i in (0..whole.len()).step_by(whole.len() / 9 + 1) {
        flip(oldest, i);
        // A byte in a column that a query does not read is of no interest to it.
        let out = run(FROM_VIEW, &pair.viewed.0);
        let n: u64 = out.rows.iter().map(|row| row["n"].as_u64().unwrap()).sum();
        assert_eq!(out.coverage, Coverage::Partial, "byte {i}: {n} of {all}");
        assert!(
            n < all && out.reasons[0].contains("damaged"),
            "{:?}",
            out.reasons
        );
        std::fs::write(oldest, &whole).unwrap();
    }
    if keyed {
        // Of such a stream the oldest segment goes first, after a look at its part.
        return;
    }
    // A removal that stopped after some of the files of a segment.
    let segment = files(&dir, ".col").pop().unwrap();
    let stem = segment.file_stem().unwrap().to_string_lossy().into_owned();
    let of_segment: Vec<_> = files(&dir, "")
        .into_iter()
        .filter(|path| path.is_file() && path.to_string_lossy().contains(&stem))
        .collect();
    assert!(!of_segment.is_empty());
    let bytes: Vec<_> = (of_segment.iter())
        .map(|path| std::fs::read(path).unwrap())
        .collect();
    for gone in 1..1_u32 << of_segment.len() {
        for (i, path) in of_segment.iter().enumerate() {
            if gone >> i & 1 == 1 {
                std::fs::remove_file(path).unwrap();
            }
        }
        let out = run(total, &pair.viewed.0);
        let n = out.rows[0]["n"].as_u64().unwrap();
        assert!(
            n == all || n < all && out.coverage == Coverage::Partial,
            "{gone:b}: {n}"
        );
        for (path, bytes) in of_segment.iter().zip(&bytes) {
            std::fs::write(path, bytes).unwrap();
        }
    }
    assert_same(
        &ask(FROM_VIEW, &pair.viewed.0),
        &expected,
        "all is there again",
    );
}

#[test]
fn merged_parts_are_counted_once() {
    let mut pair = Pair::new("merged");
    let mut random = Random(77);
    for i in 0..70 {
        for _ in 0..5 {
            let record = random_record(&mut random, i * 700);
            pair.write(&record, 0);
        }
        pair.maintain();
    }
    let expected = ask(&from_logs(""), &pair.raw.0);
    assert_same(
        &ask(FROM_VIEW, &pair.viewed.0),
        &expected,
        "parts and segments",
    );
    pair.now = HOUR * 2;
    pair.maintain();
    pair.maintain();
    assert_eq!(files(&pair.dir(), ".col").len(), 0);
    // The old ones are still there for queries that know their names.
    assert!(parts(&pair.dir()).len() > 70);
    assert_same(
        &ask(FROM_VIEW, &pair.viewed.0),
        &expected,
        "merged and old parts",
    );
    percentiles(&pair);
}

#[test]
fn a_view_can_be_of_spans() {
    let root = Temp::new("spans");
    let dir = root.stream("traces", "api");
    let mut store = open(&dir);
    let measure = "attributes.otel.span.duration_ms";
    let fields = [
        "msg",
        "attributes.otel.span.kind",
        "attributes.otel.span.status",
    ];
    declare(&dir, &[view("latency", &fields, &[measure])]);
    let definition = Arc::new(Definition::service("api"));
    for i in 0..200_u64 {
        let start = (T0 + i * 100) * 1_000_000;
        let duration = 1_000_000 + i * i * 1000;
        let mut record = LogRecord {
            time_unix_nano: Some(start),
            received_unix_nano: start + duration,
            event_name: Some("otel.span".into()),
            body: Some(json!(["GET /", "POST /"][i as usize % 2])),
            trace_id: Some(format!("{i:032x}")),
            span_id: Some(format!("{i:016x}")),
            ..LogRecord::default()
        };
        let status = if i % 7 == 0 { "error" } else { "ok" };
        let span = json!({"start_unix_nano": start.to_string(),
            "end_unix_nano": (start + duration).to_string(),
            "duration_ms": duration as f64 / 1e6, "kind": "server",
            "status": status});
        record.attributes.insert("otel.span".into(), span);
        store.write(&record, Some(&definition)).unwrap();
    }
    store.flush().unwrap();
    let sql = "SELECT ts_ms - ts_ms % 1000 AS t, name AS msg, kind, status, count(*) AS n,
        sum(duration_ms) AS duration_ms_sum, max(duration_ms) AS most FROM spans GROUP BY ALL ORDER BY 1, 2, 3, 4";
    let expected = ask(sql, &root.0);
    assert!(expected.len() > 40);
    let exact = ask(
        "SELECT percentile_cont(0.95) WITHIN GROUP (ORDER BY duration_ms) AS p FROM spans",
        &root.0,
    );
    let from_view = "SELECT ts_ms AS t, msg, kind, status, sum(records) AS n,
        sum(duration_ms_sum) AS duration_ms_sum, max(duration_ms_max) AS most
        FROM view_latency WHERE signal = 'traces' GROUP BY ALL ORDER BY 1, 2, 3, 4";
    for now in [None, Some(T0), Some(T0 + 2 * HOUR)] {
        if let Some(now) = now {
            store.maintain_report(now, true).unwrap();
        }
        assert_same(&ask(from_view, &root.0), &expected, "spans");
        let p = ask(
            "SELECT histogram_quantile(0.95, duration_ms_hist) -> 'value' AS p FROM view_latency",
            &root.0,
        );
        let p: f64 = p[0]["p"].to_string().trim_matches('"').parse().unwrap();
        let exact = exact[0]["p"].as_f64().unwrap();
        assert!((p / exact - 1.0).abs() < 0.28, "{p} {exact}");
    }
    let out = run("SELECT count(*) AS n FROM spans", &root.0);
    assert!(
        out.reasons.join("\n").contains("view_latency"),
        "{:?}",
        out.reasons
    );
}

#[test]
fn definitions_of_one_name_are_tables_of_their_own() {
    let root = Temp::new("names");
    let (old, new) = (
        view("state", &["attributes.route"], &[]),
        view("state", &["attributes.http.status"], &[]),
    );
    let mut random = Random(5);
    let mut stores = Vec::new();
    for stream in ["a", "b"] {
        let dir = root.stream("logs", stream);
        let mut store = open(&dir);
        declare(&dir, std::slice::from_ref(&old));
        for i in 0..50 {
            store.write(&random_record(&mut random, i), None).unwrap();
        }
        store.maintain_report(T0, true).unwrap();
        stores.push(store);
    }
    // The first stream loses its records before the definition changes.
    stores[0].maintain_report(T0 + 2 * HOUR, true).unwrap();
    for stream in ["a", "b"] {
        declare(&root.stream("logs", stream), std::slice::from_ref(&new));
    }
    for store in &mut stores {
        store
            .write(&random_record(&mut random, 2 * HOUR), None)
            .unwrap();
        store.flush().unwrap();
    }
    let earlier = format!("view_state_{}", &old.key()[..6]);
    let tables = ask("SHOW TABLES", &root.0);
    let known = |name: &str| tables.iter().any(|row| row["table_name"] == name);
    assert!(known("view_state") && known(&earlier), "{tables:?}");
    let count = |table: &str| {
        let out = run(
            &format!("SELECT stream, sum(records) AS n FROM {table} GROUP BY 1 ORDER BY 1"),
            &root.0,
        );
        (out.rows, out.reasons)
    };
    let row = |stream: &str, n: u64| json!({"stream": stream, "n": n});
    // Each has all that is not gone, and the older one also what is.
    let (rows, reasons) = count(&earlier);
    assert_eq!((rows, reasons), (vec![row("a", 51), row("b", 51)], vec![]));
    let (rows, reasons) = count("view_state");
    assert_eq!(rows, [row("a", 1), row("b", 51)]);
    let reasons = reasons.join("\n");
    assert!(
        reasons.contains("pruned") && reasons.contains(&earlier),
        "{reasons}"
    );
    let ddl = vela_sql::history_ddl(Some(&root.0), &[]);
    assert!(
        ddl.contains("CREATE TABLE view_state (") && ddl.contains(&earlier),
        "{ddl}"
    );
    assert!(ddl.contains("http_status TEXT"), "{ddl}");
}

#[test]
fn files_of_an_older_version_are_replaced() {
    let root = Temp::new("version");
    let dir = root.stream("logs", "api");
    let mut store = open(&dir);
    let mut random = Random(9);
    for i in 0..50 {
        store.write(&random_record(&mut random, i), None).unwrap();
    }
    store.maintain_report(T0, true).unwrap();
    // As the last version wrote it.
    let old = dir.join("views/0123456789abcdef");
    std::fs::create_dir_all(&old).unwrap();
    let mut state = json!({"version": 1, "active": true, "view": http()});
    std::fs::write(old.join("view.json"), state.to_string()).unwrap();
    let part = format!("{:020}-{:020}-{T0}-{}.view", 0, 0, T0 + 49);
    std::fs::write(old.join(&part), "VELAVW01 and so on").unwrap();
    let count = "SELECT count(*) AS n FROM logs";
    assert_eq!(ask(count, &root.0), [json!({"n": 50})]);
    assert!(
        ask("SHOW TABLES", &root.0)
            .iter()
            .all(|row| row["table_name"] != "view_http_routes")
    );
    declare(&dir, &[http()]);
    store.maintain_report(T0, true).unwrap();
    assert!(!old.exists());
    assert_eq!(ask(count, &root.0), [json!({"n": 50})]);
    let total = "SELECT sum(records) AS n FROM view_http_routes";
    assert_eq!(ask(total, &root.0), [json!({"n": 50})]);
    // A later version is not ours to remove.
    state["version"] = json!(99);
    std::fs::create_dir_all(&old).unwrap();
    std::fs::write(old.join("view.json"), state.to_string()).unwrap();
    store.maintain_report(T0, true).unwrap();
    assert!(old.exists());
    assert_eq!(ask(total, &root.0), [json!({"n": 50})]);
}

#[test]
fn a_view_table_is_like_any_other_table() {
    let mut pair = Pair::new("table");
    let mut random = Random(3);
    for i in 0..300 {
        let record = random_record(&mut random, i * 40);
        pair.write(&record, i as usize % 2);
    }
    pair.maintain();
    let root = &pair.viewed.0;
    let columns = ask("DESCRIBE view_http_routes", root);
    let names: Vec<_> = columns
        .iter()
        .map(|row| row["column_name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names[..4],
        ["ts_ms", "signal", "stream", "http_status"],
        "{names:?}"
    );
    assert!(names.contains(&"time_hist") && names.contains(&"records"));
    // More than once in a query, as each time of a recursion.
    let n = ask(
        "WITH RECURSIVE r AS (SELECT 1 AS i, 0 AS n UNION ALL
            SELECT i + 1, (SELECT CAST(sum(records) AS BIGINT) FROM view_http_routes) FROM r WHERE i < 4)
        SELECT i, n FROM r ORDER BY i",
        root,
    );
    assert_eq!(n[3], json!({"i": 4, "n": 300}));
    let all = ask(
        "SELECT sum(a.records) AS n FROM view_http_routes a, (SELECT 1 UNION ALL SELECT 2) b",
        root,
    );
    assert_eq!(all, [json!({"n": 600})]);
    assert_eq!(
        ask("SELECT ts_ms FROM view_http_routes LIMIT 3", root).len(),
        3
    );
    assert_eq!(
        ask("SELECT ts_ms FROM view_http_routes WHERE ts_ms < 0", root).len(),
        0
    );
    // Numbers of different kinds do not fit together.
    let sql =
        "SELECT histogram_quantile(0.5, h) AS p FROM (SELECT time_hist AS h FROM view_http_routes
        UNION ALL SELECT size_hist FROM view_http_routes)";
    let p = ask(sql, root);
    assert_eq!(p.len(), 1);
    let error = execute_sql(request(
        "SELECT histogram_quantile(2, time_hist) FROM view_http_routes",
        root,
    ));
    let error = error.unwrap_err().to_string();
    assert!(error.contains("from 0 to 1"), "{error}");
}

#[test]
fn schema_says_which_table_has_the_history() {
    let mut pair = Pair::new("schema");
    let mut random = Random(4);
    for i in 0..20 {
        let record = random_record(&mut random, i);
        pair.write(&record, 0);
    }
    pair.maintain();
    let vela = |args: &[&str]| {
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_vela"))
            .args(args)
            .arg("--data-dir")
            .arg(&pair.viewed.0)
            .output()
            .unwrap();
        String::from_utf8(out.stdout).unwrap()
    };
    let text = vela(&["sql", "--schema"]);
    assert!(
        text.contains("CREATE TABLE logs (") && text.contains("CREATE TABLE view_http_routes (")
    );
    let lost = pair.dir().join("views/fedcba9876543210");
    std::fs::create_dir_all(&lost).unwrap();
    std::fs::write(lost.join("view.json"), "{").unwrap();
    let schema: Value = serde_json::from_str(&vela(&["schema", "--json"])).unwrap();
    assert_eq!(
        schema["history"][0]["table"], "view_http_routes",
        "{schema}"
    );
    assert_eq!(schema["history"][0]["view"], "HTTP routes");
    assert_eq!(
        schema["history_unreadable"],
        json!(["logs/api/views/fedcba9876543210"])
    );
}

/// Hourly numbers of 2000 kinds of records for a year. For the times, run
/// `cargo test --release --test sql_views -- --ignored --nocapture`.
#[test]
#[ignore = "writes 17 million records"]
fn a_year_of_hours() {
    const KINDS: u64 = 2000;
    const HOURS: u64 = 365 * 24;
    let root = Temp::new("year");
    let dir = root.stream("logs", "api");
    let mut store = open(&dir);
    let mut view = view(
        "http",
        &["attributes.route", "attributes.status"],
        &["attributes.ms"],
    );
    view.step_ms = HOUR;
    view.max_bytes = 8 << 30;
    declare(&dir, &[view]);
    let mut random = Random(11);
    let begin = std::time::Instant::now();
    for hour in 0..HOURS {
        for kind in 0..KINDS {
            let time = (T0 + hour * HOUR) * 1_000_000 + kind * 1_000_000_000;
            let mut record = LogRecord {
                time_unix_nano: Some(time),
                received_unix_nano: time,
                ..LogRecord::default()
            };
            let ms = random.below(1 << 20) as f64 / 64.0 / (1 + random.below(1000)) as f64;
            let of = &mut record.attributes;
            of.insert("route".into(), json!(format!("/route/{}", kind / 4)));
            of.insert(
                "status".into(),
                json!([200, 201, 404, 503][kind as usize % 4]),
            );
            of.insert("ms".into(), json!(ms));
            store.write(&record, None).unwrap();
        }
        if hour % 8 == 7 || hour + 1 == HOURS {
            let now = T0 + hour * HOUR + if hour + 1 == HOURS { 3 * HOUR } else { 0 };
            store.maintain_report(now, true).unwrap();
        }
    }
    store
        .maintain_report(T0 + (HOURS + 3) * HOUR, true)
        .unwrap();
    let report = &views::report(&dir)[0];
    println!(
        "written in {:?}: {} parts, {} MiB; {} segments left",
        begin.elapsed(),
        report.parts,
        report.bytes >> 20,
        files(&dir, ".col").len()
    );
    let time = "to_timestamp_millis(ts_ms)";
    for (what, sql) in [
        ("all", "SELECT sum(records) AS n FROM view_http".to_owned()),
        ("by month", format!("SELECT date_trunc('month', {time}) AS t, sum(records) AS n FROM view_http GROUP BY 1")),
        ("by route", "SELECT route, sum(records) AS n, sum(ms_sum) AS s, max(ms_max) AS m FROM view_http GROUP BY 1".into()),
        ("one route by day", format!("SELECT date_trunc('day', {time}) AS t, sum(records) AS n FROM view_http WHERE route = '/route/7' GROUP BY 1")),
        ("p95 by hour", "SELECT ts_ms, histogram_quantile(0.95, ms_hist) ->> 'value' AS p FROM view_http GROUP BY 1".into()),
        ("p95 by route", "SELECT route, histogram_quantile(0.95, ms_hist) ->> 'value' AS p FROM view_http GROUP BY 1".into()),
        ("p95 of a week by hour", format!("SELECT ts_ms, histogram_quantile(0.95, ms_hist) ->> 'value' AS p FROM view_http WHERE ts_ms >= {} GROUP BY 1", T0 + (HOURS - 168) * HOUR)),
    ] {
        let begin = std::time::Instant::now();
        let out = run(&sql, &root.0);
        println!("{what}: {:?}, {} rows, {:?} {:?}", begin.elapsed(), out.rows.len(), out.coverage, out.reasons);
        assert_eq!(out.coverage, Coverage::Complete);
    }
    let n = ask("SELECT sum(records) AS n FROM view_http", &root.0);
    assert_eq!(n, [json!({"n": KINDS * HOURS})]);
}
