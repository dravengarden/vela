use super::lists::number;
use super::*;
use crate::{SqlOutput, SqlRequest, execute_sql};
use datafusion::execution::memory_pool::GreedyMemoryPool;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;
use vela_core::protocol::OutputEncoding;
use vela_core::{Coverage, Definition, LocalSink as _, LogRecord};
use vela_fs::{LogFsStore, Policy};

const T0: u64 = 1_700_000_000_000;
const DAY: u64 = 86_400_000;

struct TempDir(PathBuf);
impl TempDir {
    fn new(tag: &str) -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let name = format!("vela-sql-contexts-{tag}-{}-{n}", std::process::id());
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

fn req(sql: &str, root: &Path) -> SqlRequest {
    SqlRequest {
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
    }
}

fn run(request: SqlRequest) -> SqlOutput {
    let sql = request.sql.clone();
    let out = execute_sql(request).unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert_eq!(out.coverage, Coverage::Complete, "{sql}: {:?}", out.reasons);
    out
}

/// The rows, as lists.
fn ask(sql: &str, root: &Path) -> Value {
    run(req(sql, root)).rows.into()
}

fn id(message: &Value) -> String {
    format!("{:032x}", number(&message.to_string()))
}

/// Stores requests as `vela serve` does.
struct Store {
    service: &'static str,
    spans: LogFsStore,
    messages: LogFsStore,
    written: HashSet<(String, String)>,
}

/// A request with what differs from one to the next.
#[derive(Clone, Default)]
struct Request<'a> {
    run: &'a str,
    span: &'a str,
    at: u64,
    tools: Vec<Value>,
    input: Vec<Value>,
    output: Vec<Value>,
    more: Value,
}

impl Store {
    fn new(root: &Path, service: &'static str) -> Self {
        let open = |stream: String| {
            let dir = root.join("traces").join(stream);
            fs::create_dir_all(&dir).unwrap();
            let policy = Policy {
                retain_seconds: 0,
                rotate_seconds: 3600,
                segment_bytes: 8 << 20,
                max_bytes: 1 << 30,
                zstd_level: 1,
                seal_idle_seconds: 0,
                sync_interval_ms: 0,
                keep: true,
            };
            LogFsStore::open(&dir, Some(policy)).unwrap()
        };
        Self {
            service,
            spans: open(service.to_owned()),
            messages: open(format!("_messages.{service}")),
            written: HashSet::new(),
        }
    }

    fn message(&mut self, run: &str, at: u64, part: &str, message: &Value) {
        let mut attributes = json!({
            "vela.message.id": id(message),
            "vela.context.run": run,
            "vela.message.bytes": message.to_string().len(),
        });
        let mut set = |key: &str, value: Value| attributes[format!("vela.message.{key}")] = value;
        if part == "tools" {
            set("type", json!("tool"));
            set("name", message["name"].clone());
        } else {
            let role = &message["role"];
            let system = json!("system");
            set(
                "role",
                if part == "instructions" {
                    &system
                } else {
                    role
                }
                .clone(),
            );
            let kind = &message["parts"][0]["type"];
            let text = json!("text");
            set("type", if kind.is_null() { &text } else { kind }.clone());
            let call = &message["parts"][0]["id"];
            if !call.is_null() {
                set("tool_call_ids", json!([call]));
                set("name", message["parts"][0]["name"].clone());
            }
        }
        let mut body = message.clone();
        if let Some(cut) = message.get("cut") {
            set("cut", json!(true));
            body = cut.clone();
        }
        self.put(at, "vela.message", None, body, attributes);
    }

    fn put(&mut self, at: u64, event: &str, span: Option<(&str, &str)>, body: Value, all: Value) {
        let Value::Object(attributes) = all else {
            unreachable!()
        };
        let record = LogRecord {
            time_unix_nano: Some((T0 + at) * 1_000_000),
            received_unix_nano: (T0 + at) * 1_000_000,
            event_name: Some(event.into()),
            trace_id: span.map(|span| span.0.into()),
            span_id: span.map(|span| span.1.into()),
            body: Some(body),
            attributes,
            ..Default::default()
        };
        let def = Arc::new(Definition::service(self.service));
        let store = if span.is_some() {
            &mut self.spans
        } else {
            &mut self.messages
        };
        store.write(&record, Some(&def)).unwrap();
    }

    fn request(&mut self, request: &Request<'_>) {
        let mut attributes = json!({
            "otel.span": { "kind": 3, "status": "ok", "duration_ms": 5.0, "parent_id": "root" },
            "gen_ai.operation.name": "chat",
            "vela.context.run": request.run,
        });
        let system = vec![json!({ "type": "text", "content": "Be brief." })];
        for (part, list) in [
            ("instructions", &system),
            ("tools", &request.tools),
            ("input", &request.input),
            ("output", &request.output),
        ] {
            for message in list {
                if self.written.insert((request.run.into(), id(message))) {
                    self.message(request.run, request.at, part, message);
                }
            }
            if !list.is_empty() {
                let ids: Vec<_> = list.iter().map(id).collect();
                attributes[format!("vela.context.{part}")] = json!(ids);
            }
        }
        if let Value::Object(more) = &request.more {
            attributes.as_object_mut().unwrap().extend(more.clone());
        }
        let trace = format!("trace-{}", request.run);
        let span = Some((trace.as_str(), request.span));
        self.put(request.at, "otel.span", span, json!("chat"), attributes);
    }

    fn seal(&mut self) {
        for store in [&mut self.spans, &mut self.messages] {
            store.flush().unwrap();
            store.rotate_now(T0 + 10 * DAY).unwrap();
        }
    }
}

fn say(role: &str, text: &str) -> Value {
    json!({ "role": role, "parts": [{ "type": "text", "content": text }] })
}

fn result(call: &str, name: &str, text: &str) -> Value {
    json!({ "role": "tool", "parts": [
        { "type": "tool_call_response", "id": call, "name": name, "response": text }
    ] })
}

fn usage(input: u64, cached: u64) -> Value {
    json!({
        "gen_ai.usage.input_tokens": input,
        "gen_ai.usage.cache_read.input_tokens": cached,
    })
}

/// Two runs that read a file. `good` appends only. `bad` removes what it read,
/// and reads it again.
fn write_edits(root: &Path) -> Store {
    let mut store = Store::new(root, "agent");
    let (task, read) = (say("user", "fix it"), result("c1", "read", "the file"));
    let (big, note) = (result("c2", "test", "a long log"), say("user", "was cut"));
    let again = result("c3", "read", "the file");
    let steps = |run: &str| -> Vec<(Vec<Value>, Value)> {
        let mut steps = vec![
            (vec![task.clone()], usage(100, 0)),
            (vec![task.clone(), read.clone()], usage(200, 100)),
            (
                vec![task.clone(), read.clone(), big.clone()],
                usage(900, 200),
            ),
        ];
        steps.push(if run == "bad" {
            (vec![task.clone(), note.clone()], usage(150, 100))
        } else {
            let all = vec![
                task.clone(),
                read.clone(),
                big.clone(),
                say("user", "go on"),
            ];
            (all, usage(950, 900))
        });
        if run == "bad" {
            steps.push((
                vec![task.clone(), note.clone(), again.clone()],
                usage(250, 150),
            ));
        }
        steps
    };
    for (n, run) in [(0, "good"), (1, "bad")] {
        for (i, (input, more)) in (0..).zip(steps(run)) {
            store.request(&Request {
                run,
                span: &format!("{run}-{i}"),
                at: n * 1_000 + i * 10,
                tools: vec![json!({ "name": "read" }), json!({ "name": "test" })],
                input,
                output: vec![say("assistant", &format!("step {i}"))],
                more,
            });
        }
        // The root span of a trial.
        let status = if run == "bad" { "error" } else { "ok" };
        let root = json!({ "task.id": "t", "otel.span": { "status": status } });
        let trace = format!("trace-{run}");
        let at = n * 1_000;
        store.put(at, "otel.span", Some((&trace, run)), json!("trial"), root);
    }
    store
}

#[test]
fn the_four_questions_have_one_statement_each() {
    let tmp = TempDir::new("questions");
    let mut store = write_edits(&tmp.0);
    store.seal();

    // What did the model see?
    let seen = "SELECT part, position, role, type, name, missing, body ->> 'parts' AS parts
        FROM transcript WHERE span_id = 'bad-3' AND part <> 'output'
        ORDER BY array_position(['instructions', 'tools', 'input'], part), position";
    let text = |text: &str| json!([{ "type": "text", "content": text }]).to_string();
    let parts = |text: &str| {
        let parts: Value = serde_json::from_str(text).unwrap();
        parts.to_string()
    };
    let mut rows = ask(seen, &tmp.0);
    for row in rows.as_array_mut().unwrap() {
        if let Some(text) = row[6].as_str() {
            row[6] = parts(text).into();
        }
    }
    assert_eq!(
        rows,
        json!([
            ["instructions", 0, "system", "text", null, false, null],
            ["tools", 0, null, "tool", "read", false, null],
            ["tools", 1, null, "tool", "test", false, null],
            ["input", 0, "user", "text", null, false, text("fix it")],
            ["input", 1, "user", "text", null, false, text("was cut")],
        ])
    );

    // What did an edit remove, and was the same read again later?
    let removed = "WITH gone AS (
            SELECT r.run, r.span_id, r.ts_ms, c.message_id
            FROM requests r JOIN context c ON c.span_id = r.previous_span_id AND c.run = r.run
            WHERE r.removed > 0 AND c.part = 'input'
                AND NOT EXISTS (SELECT 1 FROM context n
                    WHERE n.span_id = r.span_id AND n.run = r.run AND n.message_id = c.message_id)
        ), results AS (
            SELECT m.run, m.message_id, m.name, f.first_ms,
                json_get_json(m.body, 'parts', 0, 'response') AS response
            FROM messages m JOIN (SELECT run, message_id, min(ts_ms) AS first_ms
                FROM context GROUP BY run, message_id) f USING (run, message_id)
            WHERE m.type = 'tool_call_response'
        )
        SELECT g.span_id, old.name,
            EXISTS (SELECT 1 FROM results new WHERE new.run = g.run AND new.response = old.response
                AND new.first_ms >= g.ts_ms) AS again
        FROM gone g JOIN results old USING (run, message_id)
        ORDER BY g.run, g.ts_ms, old.name";
    assert_eq!(
        ask(removed, &tmp.0),
        json!([["bad-3", "read", true], ["bad-3", "test", false],])
    );

    // How many cached tokens did an edit cost, and how many tokens did it save?
    let cost = "SELECT r.span_id, r.removed, r.added,
            p.input_tokens - r.cached_tokens AS cache_lost,
            p.input_tokens - r.input_tokens AS smaller_by
        FROM requests r JOIN requests p ON p.run = r.run AND p.span_id = r.previous_span_id
        WHERE r.removed > 0";
    assert_eq!(ask(cost, &tmp.0), json!([["bad-3", 2, 1, 800, 750]]));

    // Do runs that failed differ in what they removed?
    let runs =
        "SELECT t.status, m.name, count(DISTINCT t.trace_id) AS runs, count(m.message_id) AS n
        FROM trials t LEFT JOIN (
            SELECT r.trace_id, c.message_id, r.run, r.service
            FROM requests r JOIN context c ON c.span_id = r.previous_span_id AND c.run = r.run
            WHERE r.removed > 0 AND c.part = 'input'
                AND NOT EXISTS (SELECT 1 FROM context n
                    WHERE n.span_id = r.span_id AND n.run = r.run AND n.message_id = c.message_id)
        ) gone USING (trace_id)
        LEFT JOIN messages m ON m.message_id = gone.message_id AND m.run = gone.run
            AND m.service = gone.service
        GROUP BY t.status, m.name ORDER BY t.status, m.name";
    assert_eq!(
        ask(runs, &tmp.0),
        json!([
            ["error", "read", 1, 1],
            ["error", "test", 1, 1],
            ["ok", null, 1, 0]
        ])
    );
}

#[test]
fn requests_show_what_the_span_says() {
    let tmp = TempDir::new("columns");
    let mut store = Store::new(&tmp.0, "agent");
    let mut first = Request {
        run: "r",
        span: "a",
        input: vec![say("user", "hi")],
        more: json!({
            "gen_ai.agent.name": "main", "gen_ai.request.model": "m", "gen_ai.response.model": "m-1",
            "gen_ai.response.id": "resp-a", "gen_ai.response.finish_reasons": ["stop"],
            "gen_ai.usage.input_tokens": 10, "gen_ai.usage.cache_read.input_tokens": 4,
            "gen_ai.usage.cache_creation.input_tokens": 3, "gen_ai.usage.output_tokens": 2,
        }),
        ..Default::default()
    };
    store.request(&first);
    (first.span, first.at) = ("b", 5);
    first.more = json!({ "gen_ai.agent.id": "7", "gen_ai.agent.name": "main",
        "gen_ai.response.model": "m-1", "gen_ai.usage.cache_write.input_tokens": 6 });
    store.request(&first);
    // Spans of a client that Vela stored as they are.
    let chat = json!({ "gen_ai.operation.name": "chat", "gen_ai.input.messages": "text" });
    store.put(9, "otel.span", Some(("t", "c")), json!("chat"), chat);
    let tool = json!({ "gen_ai.operation.name": "execute_tool" });
    store.put(9, "otel.span", Some(("t", "d")), json!("tool"), tool);
    store.seal();

    let out = run(req("SELECT * FROM requests ORDER BY ts_ms", &tmp.0));
    assert_eq!(
        out.columns.join(" "),
        "trace_id span_id parent_span_id ts_ms duration_ms status service run agent model \
         response_id finish_reasons input_tokens cached_tokens cache_write_tokens output_tokens \
         messages previous_span_id previous_inferred kept added removed"
    );
    assert_eq!(
        Value::from(out.rows),
        json!([
            [
                "trace-r",
                "a",
                "root",
                T0,
                5.0,
                "ok",
                "agent",
                "r",
                "main",
                "m",
                "resp-a",
                "[\"stop\"]",
                10,
                4,
                3,
                2,
                1,
                null,
                null,
                null,
                null,
                null
            ],
            [
                "trace-r",
                "b",
                "root",
                T0 + 5,
                5.0,
                "ok",
                "agent",
                "r",
                "7",
                "m-1",
                null,
                null,
                null,
                null,
                6,
                null,
                1,
                null,
                null,
                null,
                null,
                null
            ],
            [
                "t",
                "c",
                null,
                T0 + 9,
                0.0,
                "unset",
                "agent",
                "t",
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null
            ],
        ])
    );
    for (table, columns) in [
        (
            "context",
            "trace_id span_id ts_ms service run part position message_id",
        ),
        (
            "messages",
            "run message_id service role type tool_call_ids name bytes cut body",
        ),
        (
            "transcript",
            "trace_id span_id ts_ms service run part position message_id role type \
             tool_call_ids name bytes cut body missing",
        ),
    ] {
        let out = run(req(&format!("SELECT * FROM {table} LIMIT 0"), &tmp.0));
        assert_eq!(out.columns.join(" "), columns);
    }
}

/// `span_id`, `previous_span_id`, `previous_inferred`, `kept`, `added` and
/// `removed` of the requests of all runs.
fn previous(filter: &str, root: &Path) -> Value {
    let sql = format!(
        "SELECT span_id, previous_span_id, previous_inferred, kept, added, removed
         FROM requests WHERE {filter} ORDER BY ts_ms, span_id"
    );
    ask(&sql, root)
}

#[test]
fn the_previous_request_is_the_named_one_or_the_last_of_the_agent() {
    let tmp = TempDir::new("previous");
    let mut store = Store::new(&tmp.0, "agent");
    let [a, b, c, d] = ["a", "b", "c", "d"].map(|text| say("user", text));
    let mut put = |span: &str, run: &str, at: u64, agent: &str, named: &str, input: &[&Value]| {
        let mut more = json!({
            "gen_ai.agent.name": agent, "gen_ai.response.id": format!("resp-{span}")
        });
        if !named.is_empty() {
            more["gen_ai.request.previous_response.id"] = json!(named);
        }
        if agent == "whole" {
            more["gen_ai.operation.name"] = json!("invoke_agent");
            more["gen_ai.agent.name"] = json!("main");
        }
        store.request(&Request {
            run,
            span,
            at,
            input: input.iter().map(|&message| message.clone()).collect(),
            more,
            ..Default::default()
        });
    };
    // Written out of order, as spans are when they end. The whole call `m0` is no request.
    put("m2", "r", 20, "main", "", &[&a, &b]);
    put("m0", "r", 0, "whole", "", &[&a]);
    put("m1", "r", 10, "main", "", &[&a]);
    // Another agent of the run, between the requests of the first one.
    put("s1", "r", 15, "sub", "", &[&d]);
    put("s2", "r", 25, "sub", "", &[&d, &d]);
    // At once, both from m1: one says so.
    put("p1", "r", 30, "main", "resp-m1", &[&a, &c]);
    put("p2", "r", 30, "main", "", &[&a, &c, &c]);
    // Named, but of another run, unknown, or itself.
    put("x1", "x", 40, "main", "resp-m1", &[&a]);
    put("x2", "x", 41, "main", "resp-none", &[&c, &a]);
    put("x3", "x", 42, "main", "resp-x3", &[&a, &c]);
    store.seal();

    let all = json!([
        ["m1", null, null, null, null, null],
        ["s1", null, null, null, null, null],
        ["m2", "m1", true, 2, 1, 0],
        ["s2", "s1", true, 2, 1, 0],
        ["p1", "m1", false, 2, 1, 0],
        ["p2", "p1", true, 3, 1, 0],
        ["x1", null, null, null, null, null],
        ["x2", "x1", true, 2, 1, 0],
        ["x3", "x2", true, 3, 0, 0],
    ]);
    assert_eq!(previous("true", &tmp.0), all);
    // No filter changes which one it is.
    for (filter, spans) in [
        ("span_id = 'm2'".to_owned(), vec!["m2"]),
        (format!("ts_ms >= {}", T0 + 41), vec!["x2", "x3"]),
        ("run = 'x'".to_owned(), vec!["x1", "x2", "x3"]),
        (
            "agent = 'sub' AND service = 'agent'".to_owned(),
            vec!["s1", "s2"],
        ),
        ("response_id = 'resp-p2'".to_owned(), vec!["p2"]),
        ("removed = 0 AND kept = 3".to_owned(), vec!["p2", "x3"]),
    ] {
        let rows = all.as_array().unwrap().iter();
        let want: Value = rows
            .filter(|row| spans.contains(&row[0].as_str().unwrap()))
            .cloned()
            .collect();
        assert_eq!(previous(&filter, &tmp.0), want, "{filter}");
    }
}

/// The optimizer once lost the order of the window on some of these.
#[test]
fn requests_can_be_filtered_and_joined_in_any_shape() {
    let tmp = TempDir::new("shapes");
    write_edits(&tmp.0).seal();
    for columns in [
        "*",
        "span_id, removed",
        "run, previous_span_id",
        "count(kept) AS n",
    ] {
        for (filter, rows) in [
            ("true", 9),
            ("run = 'bad'", 5),
            ("run = 'bad' AND service = 'agent'", 5),
            ("service = 'agent' AND previous_inferred", 7),
            ("run IN ('bad', 'none')", 5),
            ("run LIKE 'b%' AND removed = 2", 1),
            ("run = 'bad' AND agent IS NULL AND ts_ms > 0", 5),
            (
                "run IN (SELECT run FROM messages WHERE body ~ 'was cut')",
                5,
            ),
            (
                "trace_id = 'trace-bad' AND run = 'bad' AND model IS NULL",
                5,
            ),
            ("run = 'none'", 0),
        ] {
            let sql = format!("SELECT {columns} FROM requests WHERE {filter}");
            let found = ask(&sql, &tmp.0).as_array().unwrap().len();
            assert_eq!(
                found,
                if columns.starts_with("count") {
                    1
                } else {
                    rows
                },
                "{sql}"
            );
            let sql = format!(
                "SELECT count(*) AS n FROM (SELECT * FROM requests WHERE {filter}) r
                 JOIN requests p ON p.run = r.run AND p.span_id = r.previous_span_id"
            );
            assert!(ask(&sql, &tmp.0)[0][0].as_u64().unwrap() <= rows as u64);
        }
    }
}

#[test]
fn repeated_messages_count_as_often_as_they_are_there() {
    let tmp = TempDir::new("repeated");
    let mut store = Store::new(&tmp.0, "agent");
    let [a, b, c] = ["a", "b", "c"].map(|text| say("user", text));
    for (at, input) in (0..).zip([
        vec![&a, &b, &a, &a],
        // Removed, and one put back at the end.
        vec![&b, &a],
        vec![&a, &b, &c, &c],
    ]) {
        store.written.clear();
        store.request(&Request {
            run: "r",
            span: &format!("s{at}"),
            at,
            input: input.into_iter().cloned().collect(),
            ..Default::default()
        });
        // Copies in more than one file, and in the active one.
        if at < 2 {
            store.seal();
        }
    }
    store.spans.flush().unwrap();
    store.messages.flush().unwrap();
    assert_eq!(
        previous("true", &tmp.0),
        json!([
            ["s0", null, null, null, null, null],
            // With the instructions.
            ["s1", "s0", true, 3, 0, 2],
            ["s2", "s1", true, 3, 2, 0],
        ])
    );
    let positions = "SELECT position, body -> 'parts' -> 0 ->> 'content' AS text FROM transcript
        WHERE span_id = 's0' AND part = 'input' ORDER BY position";
    assert_eq!(
        ask(positions, &tmp.0),
        json!([[0, "a"], [1, "b"], [2, "a"], [3, "a"]])
    );
    assert_eq!(
        ask("SELECT count(*) AS n FROM messages", &tmp.0),
        json!([[4]])
    );
    let once = "SELECT message_id, count(*) AS n FROM messages GROUP BY 1 HAVING count(*) > 1";
    assert_eq!(ask(once, &tmp.0), json!([]));
    // Also when a query is read again and again, by all of its rounds.
    let rounds = "WITH RECURSIVE r AS (SELECT 1 AS i, 4 AS n UNION ALL
        SELECT i + 1, (SELECT count(*) FROM messages) FROM r WHERE i < 3) SELECT n FROM r";
    assert_eq!(ask(rounds, &tmp.0), json!([[4], [4], [4]]));
    let rounds = "WITH RECURSIVE r AS (SELECT 1 AS i, '' AS id UNION ALL
        SELECT i + 1, message_id FROM r JOIN messages ON i < 3 AND run = 'r')
        SELECT i, count(*) AS n FROM r GROUP BY i ORDER BY i";
    assert_eq!(ask(rounds, &tmp.0), json!([[1, 1], [2, 4], [3, 16]]));
}

#[test]
fn a_run_and_its_messages_belong_to_one_service() {
    let tmp = TempDir::new("services");
    for service in ["one", "two"] {
        let mut store = Store::new(&tmp.0, service);
        store.request(&Request {
            run: "r",
            span: service,
            input: vec![say("user", "a")],
            ..Default::default()
        });
        store.seal();
    }
    assert_eq!(
        ask("SELECT count(*) AS n FROM messages", &tmp.0),
        json!([[4]])
    );
    let one = "SELECT service, count(*) AS n FROM messages WHERE service = 'two' GROUP BY 1";
    assert_eq!(ask(one, &tmp.0), json!([["two", 2]]));
    let both = "SELECT service, count(*) AS n FROM transcript GROUP BY 1 ORDER BY 1";
    assert_eq!(ask(both, &tmp.0), json!([["one", 2], ["two", 2]]));
    assert_eq!(
        ask("SELECT count(previous_span_id) AS n FROM requests", &tmp.0),
        json!([[0]])
    );
}

#[test]
fn a_missing_message_is_shown_as_missing() {
    let tmp = TempDir::new("missing");
    let mut store = Store::new(&tmp.0, "agent");
    let (gone, there) = (say("user", "gone"), say("user", "there"));
    store.written.insert(("r".into(), id(&gone)));
    store.request(&Request {
        run: "r",
        span: "s",
        input: vec![gone.clone(), there],
        ..Default::default()
    });
    store.seal();
    let sql = "SELECT position, message_id, role, body IS NULL AS empty, missing FROM transcript
        WHERE part = 'input' ORDER BY position";
    let rows = ask(sql, &tmp.0);
    assert_eq!(rows[0], json!([0, id(&gone), null, true, true]));
    assert_eq!(rows[1][4], json!(false));
    let missing = "SELECT span_id, count(*) AS n FROM transcript WHERE missing GROUP BY 1";
    assert_eq!(ask(missing, &tmp.0), json!([["s", 1]]));

    // The same if no message is left at all: the store is there.
    drop(store);
    fs::remove_dir_all(tmp.0.join("traces/_messages.agent")).unwrap();
    assert_eq!(ask(missing, &tmp.0), json!([["s", 3]]));
    assert_eq!(
        ask("SELECT count(*) AS n FROM messages", &tmp.0),
        json!([[0]])
    );
    let out = execute_sql(req("SELECT * FROM messages", &tmp.0.join("none"))).unwrap();
    assert_eq!(out.coverage, Coverage::Unavailable);
}

#[test]
fn messages_are_found_outside_of_the_time_range() {
    let tmp = TempDir::new("range");
    let mut store = Store::new(&tmp.0, "agent");
    let [older, old, new, later] = ["older", "old", "new", "later"].map(|text| say("user", text));
    for (at, message) in [
        (0, &older),
        (1_000, &old),
        (DAY + 1_000, &new),
        (DAY + 5_000, &later),
    ] {
        store.message("r", at, "input", message);
        store.written.insert(("r".into(), id(message)));
    }
    store.request(&Request {
        run: "r",
        span: "s",
        at: DAY + 1_000,
        input: vec![older, old, new, later],
        ..Default::default()
    });
    store.seal();
    let sql = "SELECT missing FROM transcript WHERE part = 'input' ORDER BY position";
    let mut request = req(sql, &tmp.0);
    request.from_ms = Some(T0 + DAY + 1_000);
    request.to_ms = Some(T0 + DAY + 1_000);
    let rows = Value::from(run(request).rows);
    assert_eq!(rows, json!([[true], [false], [false], [false]]));
    // A filter on the time of the request is none on that of a message.
    for filter in [
        format!("ts_ms = {}", T0 + DAY + 1_000),
        format!(
            "ts_ms >= (SELECT max(ts_ms) FROM spans) AND ts_ms < {}",
            T0 + 2 * DAY
        ),
    ] {
        let sql = format!("SELECT count(*) AS n FROM transcript WHERE NOT missing AND {filter}");
        assert_eq!(ask(&sql, &tmp.0), json!([[5]]), "{filter}");
    }
}

#[test]
fn bodies_are_shown_as_stored_and_without_secrets() {
    let tmp = TempDir::new("bodies");
    let mut store = Store::new(&tmp.0, "agent");
    let secret = "token=ghp_1234567890abcdefghijklmnopqrstuvwxyz";
    let input = vec![
        json!({ "role": "user", "n": 1, "cut": "{\"parts\":[{\"content\":\"the begin" }),
        json!({ "role": "user", "n": 2, "cut": "plain text" }),
        json!({ "role": "user", "n": 3 }),
        say("user", secret),
    ];
    let run_id = format!("run {secret}");
    store.request(&Request {
        run: &run_id,
        span: "s",
        input: input.clone(),
        ..Default::default()
    });
    let columns = "position, bytes, cut, body, missing";
    let sql = format!("SELECT {columns} FROM transcript WHERE part = 'input' ORDER BY position");
    let check = |rows: &Value| {
        let bytes = |at: usize| input[at].to_string().len();
        assert_eq!(rows[0], json!([0, bytes(0), true, input[0]["cut"], false]));
        assert_eq!(rows[1], json!([1, bytes(1), true, "plain text", false]));
        let body: Value = serde_json::from_str(rows[2][3].as_str().unwrap()).unwrap();
        assert_eq!((body, &rows[2][2]), (input[2].clone(), &json!(false)));
        // A secret in the name of the run does not part the messages from it.
        assert_eq!(rows[3][4], json!(false));
        assert!(!rows.to_string().contains("ghp_"), "{rows}");
    };
    store.spans.flush().unwrap();
    store.messages.flush().unwrap();
    // From lines, and from columns.
    check(&ask(&sql, &tmp.0));
    store.seal();
    check(&ask(&sql, &tmp.0));
    let leak = "SELECT count(*) AS n FROM messages WHERE body LIKE '%ghp_%' OR run LIKE '%ghp_%'";
    assert_eq!(ask(leak, &tmp.0), json!([[0]]));
}

#[test]
fn filters_on_messages_give_the_same_rows() {
    let tmp = TempDir::new("filters");
    let mut store = write_edits(&tmp.0);
    // Copies of all, some sealed and some not.
    store.seal();
    drop(store);
    let mut store = write_edits(&tmp.0);
    store.spans.flush().unwrap();
    store.messages.flush().unwrap();
    let found: usize = [
        "role = 'user'",
        "role IS NULL",
        "type = 'tool' AND name = 'read'",
        "name IN ('read', 'test')",
        "name = 'chat'",
        "run = 'bad' AND type <> 'text'",
        "tool_call_ids LIKE '%c3%'",
        "json_get_str(tool_call_ids, 0) = 'c1'",
        "bytes > 40 AND NOT cut",
        "body LIKE '%file%'",
        "service = 'agent' AND body = '{\"name\":\"read\"}'",
        "service = 'other'",
    ]
    .iter()
    .map(|filter| {
        let [pushed, plain] = ["", " OR random() < -1.0"].map(|more| {
            let sql =
                format!("SELECT * FROM messages WHERE ({filter}){more} ORDER BY run, message_id");
            ask(&sql, &tmp.0)
        });
        assert_eq!(pushed, plain, "{filter}");
        pushed.as_array().unwrap().len()
    })
    .sum();
    assert!(found > 30, "{found}");
}

/// The columns and the rows of each scan, by its table.
fn scans(sql: &str, root: &Path) -> BTreeMap<String, Vec<(String, u64)>> {
    let rows = ask(&format!("EXPLAIN ANALYZE {sql}"), root);
    let plan = rows[0][1].as_str().unwrap();
    let mut scans = BTreeMap::<_, Vec<_>>::new();
    for line in plan.lines() {
        let Some((_, scan)) = line.split_once("StreamScan: ") else {
            continue;
        };
        let (table, rest) = scan.split_once(", columns=[").unwrap();
        let (columns, rest) = rest.split_once("], ").unwrap();
        let read = rest.split("output_rows=").nth(1).unwrap();
        let read = read.split([',', ']']).next().unwrap().parse().unwrap();
        scans
            .entry(table.to_owned())
            .or_default()
            .push((columns.to_owned(), read));
    }
    scans
}

#[test]
fn a_query_reads_only_the_bodies_that_it_shows() {
    let tmp = TempDir::new("reads");
    write_edits(&tmp.0).seal();
    for sql in ["SELECT * FROM requests", "SELECT * FROM context"] {
        let scans = scans(sql, &tmp.0);
        assert_eq!(scans.keys().collect::<Vec<_>>(), ["spans"], "{sql}");
        // Single attributes, and not all as one text.
        let (columns, _) = &scans["spans"][0];
        assert!(
            !columns.split(", ").any(|column| column == "attributes"),
            "{columns}"
        );
    }
    let without = scans("SELECT run, role, bytes FROM messages", &tmp.0);
    assert_eq!(without["messages"][0].0, "run, role, bytes");
    let without = scans("SELECT position, role, missing FROM transcript", &tmp.0);
    assert!(!without["messages"][0].0.contains("body"));
    // Of all requests, the messages are kept in memory and not their places.
    for sql in [
        "SELECT count(*) AS n FROM transcript WHERE missing",
        "SELECT * FROM transcript",
    ] {
        let plan = ask(&format!("EXPLAIN {sql}"), &tmp.0).to_string();
        assert!(plan.contains("join_type=Right"), "{plan}");
    }
    // The messages of the request only, whatever tells which one.
    for (filter, read) in [
        ("span_id = 'bad-0'", 5),
        ("trace_id = 'trace-good' AND span_id = 'good-1'", 6),
        (
            "span_id = (SELECT max(span_id) FROM requests WHERE removed > 0)",
            6,
        ),
        ("trace_id = 'trace-none'", 0),
    ] {
        let sql = format!("SELECT body FROM transcript WHERE {filter}");
        assert_eq!(scans(&sql, &tmp.0)["messages"][0].1, read, "{sql}");
    }
}

#[test]
fn ids_are_kept_as_often_as_both_lists_have_them() {
    let memory: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(4_096));
    let mut lists = Lists::new(&memory);
    let mut add = |text: &str| {
        let ids: Vec<_> = text
            .chars()
            .map(|id| format!("{:032x}", id as u32))
            .collect();
        lists
            .add(0, &ids.iter().map(String::as_str).collect::<Vec<_>>())
            .unwrap()
    };
    let cases = [
        ("", "", [0, 0, 0]),
        ("abc", "abcd", [3, 1, 0]),
        ("abc", "", [0, 0, 3]),
        ("aab", "ab", [2, 0, 1]),
        ("ab", "aabb", [2, 2, 0]),
        ("abcd", "dcba", [4, 0, 0]),
        ("abcde", "axe", [2, 1, 3]),
        ("abab", "baba", [4, 0, 0]),
    ];
    let ends = cases.map(|(before, now, _)| (add(before), add(now)));
    let moved = (add("xy"), add("yz"));
    for ((before, now, want), ends) in cases.into_iter().zip(ends) {
        assert_eq!(lists.compare(&[ends.0], &[ends.1]), want, "{before} {now}");
    }
    // From one part to another.
    let (before, now) = ([moved.0, EMPTY], [EMPTY, moved.1]);
    assert_eq!(lists.compare(&before, &now), [1, 1, 1]);
    assert_ne!(number("x"), number("y"));
    // Memory is bounded.
    let many: Vec<_> = (0..100).map(|i| format!("{i:032x}")).collect();
    assert!(
        lists
            .add(0, &many.iter().map(String::as_str).collect::<Vec<_>>())
            .is_err()
    );
}
