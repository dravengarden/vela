//! Scans give the same rows from the columns of the store as from its records.

use super::*;

/// Values that are easy to get wrong.
fn odd(i: u64) -> Value {
    match i % 16 {
        0 => json!("plain"),
        1 => json!(i),
        2 => json!(-1),
        3 => json!(u64::MAX),
        4 => json!(i64::MIN),
        5 => json!(1.5),
        6 => json!(1e300),
        7 => json!(true),
        8 => json!(null),
        9 => json!(""),
        10 => json!("Grüße, 世界 \u{1f600} \"quoted\"\n"),
        11 => json!([1, "two", null]),
        12 => json!({ "a": { "b": i % 3 }, "password": "hunter2", "value": 1, "key": "token" }),
        13 => json!("7"),
        14 => json!(r#"{"password":"hunter2","a":1}"#),
        _ => json!("Authorization: Basic aHVudGVyMg=="),
    }
}

fn attributes(i: u64) -> Value {
    let mut all = json!({
        "unit": format!("unit-{}.service", i % 7),
        "n": i,
        "odd": odd(i),
    });
    for (every, key, value) in [
        (2, "password", json!("hunter2")),
        (3, "http.api_key", json!({ "a": "hunter2" })),
        (5, "value", json!("maybe secret")),
        (10, "key", json!("password")),
        (15, "name", json!("token")),
        (4, "request", json!({ "body": "hunter2", "size": 3 })),
        (97, "rare", odd(i / 97)),
        (113, "parent_id", odd(i / 113)),
        (11, "Ключ", json!("ü")),
        (3, "peer", json!(format!("10.0.0.{}", i % 5))),
    ] {
        if i.is_multiple_of(every) {
            all[key] = value;
        }
    }
    all
}

fn log(i: u64) -> LogRecord {
    let event = ["start", "end", "Bearer abcdef", "otel.span"][(i % 4) as usize];
    let mut rec = record(i, event, &format!("{:032x}", i / 5), &attributes(i));
    rec.severity_number = [Some(9), Some(17), None, Some(0), Some(21), Some(3)][(i % 6) as usize];
    rec.severity_text =
        [None, Some("WARN"), Some("odd"), Some("error")][(i / 6 % 4) as usize].map(str::to_owned);
    rec.body = match i % 5 {
        0 => None,
        1 => Some(odd(i / 5)),
        2 => Some(json!("the same")),
        _ => Some(json!(format!("body {i} password=hunter2"))),
    };
    rec.span_id = (i.is_multiple_of(3)).then(|| format!("{i:016x}"));
    if i.is_multiple_of(7) {
        (rec.trace_id, rec.event_name) = (None, None);
    }
    // Not in all blocks, as such times are a column of their own.
    if i < 900 && i.is_multiple_of(501) {
        rec.time_unix_nano = [None, Some(0)][(i / 501 % 2) as usize];
        rec.observed_time_unix_nano = Some((T0 + i + 1_000) * 1_000_000);
    }
    rec
}

fn span(i: u64) -> LogRecord {
    let mut rec = log(i);
    let (start, took) = (rec.effective_unix_nano(), i % 9 * 1_234_567);
    let kind = &[json!(2), json!("client"), json!(9), json!(null)][(i % 4) as usize];
    let status = &[json!(1), json!("error"), json!({ "code": 2 })][(i % 3) as usize];
    let mut span = json!({
        "start_unix_nano": start.to_string(),
        "end_unix_nano": (start + took).to_string(),
        "duration_ms": took as f64 / 1e6,
        "kind": kind,
        "status": status,
        "parent_id": format!("{:016x}", i / 2),
        "name": format!("token=hunter2 {}", i % 3),
        "attrs_truncated": false,
        "projection": "full",
        "events": [{ "name": "exception", "attributes": { "password": "hunter2" } }],
    });
    for (every, member) in [
        (3, "parent_id"),
        (8, "duration_ms"),
        (11, "end_unix_nano"),
        (13, "start_unix_nano"),
        (17, "kind"),
    ] {
        if i.is_multiple_of(every) {
            span.as_object_mut().unwrap().remove(member);
        }
    }
    if i.is_multiple_of(19) {
        span["duration_ms"] = json!("odd");
        span["end_ms"] = json!(T0 + i + 5);
    }
    let span = if i.is_multiple_of(23) {
        json!({})
    } else {
        span
    };
    if !i.is_multiple_of(29) {
        rec.attributes.insert("otel.span".into(), span);
    }
    rec
}

fn definition(name: &str) -> Arc<Definition> {
    let mut def = Definition::service(name);
    def.scope = json!({ "name": "lib", "token": "hunter2" })
        .as_object()
        .cloned();
    let resource = def.resource.get_or_insert_default();
    resource.insert(
        "attributes".into(),
        json!({ "service.name": name, "api_key": "hunter2" }),
    );
    Arc::new(def)
}

/// What a stream is made of besides sealed and active records.
#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Plain,
    Split,
    Keyed,
    /// An id that gets another definition.
    Redefined,
    Damaged,
}

fn write(root: &Path, signal: &str, kind: Kind) {
    // More than a block has, or two files.
    let sealed: &[u64] = match kind {
        Kind::Plain => &[4_400],
        _ => &[900, 1_800],
    };
    let mut stream = store(root, signal, "api");
    let defs = [definition("api"), definition("other"), definition("api")];
    let make = if signal == "logs" { log } else { span };
    for i in 0..sealed[sealed.len() - 1] + 300 {
        let mut rec = make(i);
        if kind == Kind::Keyed && i < 900 {
            rec.attributes
                .insert("vela.key".into(), format!("k{}", i % 400).into());
        }
        if i > sealed[sealed.len() - 1] && i.is_multiple_of(31) {
            // Sealed, this would keep the lines of the whole file.
            rec.attributes
                .insert("otel.span".into(), json!("no object"));
        }
        let def = &defs[(i / 700 % 3) as usize];
        stream
            .write(&rec, (!i.is_multiple_of(211)).then_some(def))
            .unwrap();
        if sealed.contains(&(i + 1)) {
            stream.flush().unwrap();
            if kind == Kind::Redefined {
                drop(stream);
                let dir = root.join(signal).join("api");
                let active = vela_fs::list_dir(&dir).unwrap().actives.remove(0);
                let mut text = fs::read_to_string(&active).unwrap();
                let again = Definition::service("again").to_line(1);
                let line = serde_json::to_string(&make(7)).unwrap();
                let line = line.replacen('{', "{\"res\":1,", 1);
                text += &[again, line, String::new()].join("\n");
                fs::write(&active, text).unwrap();
                stream = store(root, signal, "api");
            }
            stream.rotate_now(T0 + i).unwrap();
        }
    }
    stream.flush().unwrap();
    if kind == Kind::Damaged {
        let files = fs::read_dir(root.join(signal).join("api")).unwrap();
        let paths = files.map(|file| file.unwrap().path());
        let sealed = paths.filter(|path| path.extension().is_some_and(|end| end == "col"));
        let sealed = sealed.min().expect("a sealed file");
        let mut bytes = fs::read(&sealed).unwrap();
        let at = bytes.len() / 8;
        bytes[at..at + 16].iter_mut().for_each(|byte| *byte ^= 0x5a);
        fs::write(&sealed, bytes).unwrap();
    }
}

const COMMON: &[&str] = &[
    "SELECT * FROM t",
    "SELECT count(*) AS n FROM t",
    "SELECT ts_ms, ts_ns, received_ns, trace_id, span_id, vela_key FROM t",
    "SELECT service, resource, scope, count(*) AS n FROM t GROUP BY ALL",
    "SELECT attributes ->> 'unit' AS unit, count(*) AS n FROM t GROUP BY unit",
    "SELECT attributes ->> 'odd' AS a, json_get_str(attributes, 'odd') AS b,
        json_get_int(attributes, 'odd') AS c, json_get_float(attributes, 'odd') AS d,
        json_get_bool(attributes, 'odd') AS e, json_get_json(attributes, 'odd') AS f,
        json_contains(attributes, 'odd') AS g, json_length(attributes, 'odd') AS h,
        attributes -> 'odd' ->> 'a' AS i, json_as_text(attributes, 'odd', 'a', 'b') AS j,
        json_as_text(attributes, 'odd', 1) AS k, received_ns FROM t",
    "SELECT attributes ->> 'password' AS a, attributes ->> 'http.api_key' AS b,
        attributes ->> 'value' AS c, attributes ->> 'key' AS d, attributes ->> 'name' AS e,
        attributes ->> 'request' AS f, attributes ->> 'peer' AS g,
        json_as_text(attributes, 'http.api_key', 'a') AS h, received_ns FROM t",
    "SELECT attributes ->> 'value' AS a, received_ns FROM t",
    "SELECT attributes ->> 'request' AS a, received_ns FROM t",
    "SELECT attributes ->> 'rare' AS a, attributes ->> 'Ключ' AS b, attributes ->> 'none' AS c,
        attributes ->> 'n' AS n FROM t WHERE attributes ->> 'n' < '3'",
    "SELECT attributes ->> 'otel.span' AS a, received_ns FROM t",
    "SELECT attributes ->> 'n' AS n, attributes FROM t WHERE ts_ms % 50 = 0",
    "SELECT json_length(attributes) AS n, count(*) AS c FROM t GROUP BY n",
    "SELECT upper(attributes ->> 'unit') || service AS a, received_ns + 1 AS b FROM t",
    "SELECT * FROM t WHERE attributes ->> 'odd' IS NOT NULL AND ts_ms % 3 = 0",
    "SELECT received_ns FROM t WHERE attributes ->> 'odd' IN ('7', '-1', 'plain', '1.5')",
    "SELECT received_ns FROM t WHERE json_as_text(attributes, 'odd', 'a') = '1'",
    "SELECT received_ns FROM t WHERE attributes ->> 'password' = 'hunter2'",
    "SELECT received_ns FROM t WHERE attributes ->> 'password' IS NULL",
    "SELECT received_ns FROM t WHERE attributes ->> 'value' = 'maybe secret'",
    "SELECT received_ns FROM t WHERE attributes ->> 'peer' LIKE '10.%'",
    "SELECT received_ns FROM t WHERE attributes ->> 'rare' = '1' OR trace_id IS NULL",
    "SELECT received_ns FROM t WHERE attributes ->> 'rare' = 'plain' OR service = 'other'",
    "SELECT received_ns FROM t WHERE json_as_text(attributes, 'otel.span', 'kind') = '2'",
    "SELECT * FROM t WHERE service = 'other' AND attributes ->> 'unit' = 'unit-3.service'",
    "SELECT * FROM t WHERE trace_id = '00000000000000000000000000000064'",
    "SELECT received_ns FROM t WHERE trace_id IN (SELECT trace_id FROM t WHERE ts_ms % 99 = 5)",
    "SELECT * FROM t WHERE ts_ms BETWEEN 1700000000900 AND 1700000001100",
    "SELECT count(*) AS n FROM t WHERE ts_ms > 1700000004090",
    "SELECT * FROM t ORDER BY ts_ns DESC, received_ns DESC LIMIT 20",
    "SELECT ts_ns, received_ns FROM t ORDER BY ts_ns, received_ns LIMIT 100",
    "SELECT received_ns, attributes ->> 'odd' AS a FROM t ORDER BY ts_ms DESC, received_ns LIMIT 70",
    "SELECT received_ns FROM t WHERE ts_ms >= (SELECT max(ts_ms) - 1500 FROM t)",
    "SELECT * FROM t LIMIT 150",
    "SELECT count(DISTINCT attributes ->> 'odd') AS n, max(attributes ->> 'n') AS m FROM t",
    "SELECT a.received_ns, b.attributes ->> 'unit' AS unit FROM t a
        JOIN t b ON a.trace_id = b.trace_id AND a.received_ns < b.received_ns
        WHERE a.attributes ->> 'unit' = 'unit-1.service'",
];

const LOGS: &[&str] = &[
    "SELECT service, level, count(*) AS n FROM t GROUP BY service, level",
    "SELECT event_name, body, received_ns FROM t",
    "SELECT body, count(*) AS n FROM t WHERE body = 'the same' GROUP BY body",
    "SELECT received_ns FROM t WHERE body = 'null' OR body = '-1'",
    "SELECT received_ns FROM t WHERE event_name = 'otel.span' AND level = 'info'",
    "SELECT * FROM t WHERE level IN ('error', 'critical') ORDER BY ts_ns DESC, received_ns LIMIT 50",
    "SELECT received_ns, level FROM t WHERE level = 'warning'",
    "SELECT received_ns FROM t WHERE level = 'error' OR attributes ->> 'unit' = 'unit-2.service'",
];

const SPANS: &[&str] = &[
    "SELECT name, kind, status, count(*) AS n, max(duration_ms) AS d FROM t GROUP BY ALL",
    "SELECT received_ns, duration_ms, end_ms, parent_span_id FROM t",
    "SELECT received_ns FROM t WHERE parent_span_id IS NULL",
    "SELECT received_ns FROM t WHERE kind = 'client' AND status = 'error'",
    "SELECT * FROM t WHERE status = 'error' ORDER BY duration_ms DESC, received_ns LIMIT 30",
    "SELECT received_ns FROM t WHERE name LIKE '%1' AND duration_ms > 3",
    "SELECT name, received_ns FROM t WHERE parent_span_id = '0000000000000040'",
];

fn run(sql: &str, root: &Path, force_redact: bool) -> SqlOutput {
    let mut request = req(sql, root);
    request.force_redact = force_redact;
    execute_sql(request).unwrap_or_else(|error| panic!("{sql}: {error}"))
}

fn sorted(out: &SqlOutput) -> Vec<String> {
    let mut rows: Vec<_> = out.rows.iter().map(Value::to_string).collect();
    rows.sort_unstable();
    rows
}

fn compare(kind: Kind, tag: &str) {
    let tmp = TempDir::new(tag);
    let root = tmp.0.join("store");
    let by_records = tmp.0.join("by-records");
    std::os::unix::fs::symlink(&root, &by_records).unwrap();
    let whole = tmp.0.join("whole/by-records");
    for (signal, table, own) in [("logs", "logs", LOGS), ("traces", "spans", SPANS)] {
        write(&root, signal, kind);
        if kind == Kind::Damaged {
            write(&whole, signal, Kind::Split);
        }
        let (mut found, mut unhurt) = (0, 0);
        for sql in COMMON.iter().chain(own) {
            let sql = sql.replace("FROM t", &format!("FROM {table}"));
            let sql = sql.replace("JOIN t ", &format!("JOIN {table} "));
            for force_redact in [true, false] {
                let new = run(&sql, &root, force_redact);
                let mut old = run(&sql, &by_records, force_redact);
                // Damage that a query does not come upon hides nothing from it.
                if kind == Kind::Damaged && new.coverage != old.coverage {
                    old = run(&sql, &whole, force_redact);
                    unhurt += 1;
                }
                assert_eq!(new.coverage, old.coverage, "{sql}");
                assert_eq!(new.reasons, old.reasons, "{sql}");
                let (rows, wanted) = (sorted(&new), sorted(&old));
                let differ = rows.iter().zip(&wanted).find(|(row, wanted)| row != wanted);
                assert_eq!(differ, None, "redact {force_redact}: {sql}");
                assert_eq!(rows.len(), wanted.len(), "{sql}");
                let text = format!("{:?}", new.rows);
                let shown = text.contains("hunter2") && sql.starts_with("SELECT *");
                assert!(!(force_redact && text.contains("hunter2")), "{sql}");
                found += usize::from(shown);
            }
        }
        assert!(found > 3 || kind == Kind::Damaged, "{found}");
        // Only columns can do that.
        assert_eq!(unhurt > 20, kind == Kind::Damaged, "{unhurt}");
    }
}

#[test]
fn plain_streams_are_the_same_by_columns() {
    compare(Kind::Plain, "by-plain");
}

#[test]
fn keyed_streams_are_the_same_by_columns() {
    compare(Kind::Keyed, "by-keyed");
}

#[test]
fn redefined_ids_are_the_same_by_columns() {
    compare(Kind::Redefined, "by-redefined");
}

#[test]
fn damaged_blocks_are_the_same_by_columns() {
    compare(Kind::Damaged, "by-damaged");
}
