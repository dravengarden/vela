use super::*;
use datafusion::arrow::util::pretty::pretty_format_batches;

/// The views over two traces of rows in memory.
async fn views() -> SessionContext {
    let mut ctx = SessionContext::new();
    datafusion_functions_json::register_all(&mut ctx).unwrap();
    let tables = r#"
CREATE TABLE spans AS SELECT * FROM (VALUES
    (1000, 1009, 9.0, 1, 'h', 'trial', 'internal', 'ok', 'a', 'a0', NULL,
     '{"task.id":"t1","variant":"old","attempt":2,"session.id":"s1","otel.span":{"status":"ok"}}', '{}', '{}', NULL, 1000000000),
    (1000, 1001, 1.0, 1, 'h', 'read', 'internal', 'ok', 'a', 'a1', 'a0',
     '{"otel.span":{"status":"ok","events":[
        {"name":"first","time_unix_nano":"1000000200","attributes":{"text":"x"}},
        {"name":"second","time_unix_nano":"1000000200","attributes":{}}]}}', '{}', '{}', NULL, 1000000100),
    (1000, 1001, 1.0, 1, 'h', 'other', 'internal', 'ok', 'b', 'b1', 'b0', '{}', '{}', '{}', NULL, 1000000000)
) AS t(ts_ms, end_ms, duration_ms, received_ns, service, name, kind, status, trace_id, span_id,
    parent_span_id, attributes, resource, scope, vela_key, ts_ns);
CREATE TABLE metrics AS SELECT 1 AS ts_ms, 1 AS series_id, 'h' AS service, 'n' AS name,
    'sum' AS kind, '1' AS sample;
CREATE TABLE messages AS SELECT 'r' AS run, 'm' AS message_id, 'h' AS service, 'user' AS role,
    'text' AS type, '[]' AS tool_call_ids, 'n' AS name, 1 AS bytes, false AS cut, 'b' AS body;
CREATE TABLE logs AS SELECT * FROM (VALUES
    (1005, 1, 'h', 'info', NULL, 'a', 'a0', 'said', '{}', '{}', '{}', NULL, 1005000000),
    (1006, 1, 'h', 'info', 'gen_ai.evaluation.result', 'a', 'a0', NULL,
     '{"gen_ai.evaluation.name":"pass","gen_ai.evaluation.score.value":0.5,"vela.grader":"tests"}',
     '{}', '{}', 'k', 1006000000)
) AS t(ts_ms, received_ns, service, level, event_name, trace_id, span_id, body, attributes, resource,
    scope, vela_key, ts_ns);"#;
    for table in tables.split(';').filter(|table| !table.trim().is_empty()) {
        ctx.sql(table).await.unwrap();
    }
    register(&ctx, &ctx.runtime_env().memory_pool)
        .await
        .unwrap();
    ctx
}

async fn ask(sql: &str) -> String {
    let rows = views()
        .await
        .sql(sql)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    pretty_format_batches(&rows).unwrap().to_string()
}

#[tokio::test]
async fn steps_are_spans_events_and_logs_in_order() {
    let got = ask(
        "SELECT step, type, name, body, attributes FROM steps WHERE trace_id = 'a' ORDER BY step",
    )
    .await;
    let want = r#"
+------+-------+--------+------+----------------------------------------------------------------------------------------------+
| step | type  | name   | body | attributes                                                                                   |
+------+-------+--------+------+----------------------------------------------------------------------------------------------+
| 1    | span  | trial  |      | {"task.id":"t1","variant":"old","attempt":2,"session.id":"s1","otel.span":{"status":"ok"}} |
| 2    | span  | read   |      | {"otel.span":{"status":"ok"}}                                                                |
| 3    | event | first  |      | {"text":"x"}                                                                                 |
| 4    | event | second |      | {}                                                                                           |
| 5    | log   |        | said | {}                                                                                           |
+------+-------+--------+------+----------------------------------------------------------------------------------------------+"#;
    let cells = |table: &str| {
        table
            .lines()
            .filter(|line| line.starts_with('|'))
            .map(|line| {
                line.split('|')
                    .map(|cell| cell.trim().to_owned())
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(cells(&got), cells(want), "{got}");
}

#[tokio::test]
async fn trials_and_annotations_have_typed_columns() {
    let got = ask(
        "SELECT t.task_id, t.variant, t.attempt + 1 AS next, t.session_id, a.name, a.score_value * 2 AS twice, a.grader
         FROM trials t JOIN annotations a USING (trace_id)",
    )
    .await;
    assert!(
        got.contains("| t1      | old     | 3    | s1         | pass | 1.0   | tests  |"),
        "{got}"
    );
}

#[tokio::test]
async fn a_filter_on_the_trace_reaches_the_tables() {
    for filter in [
        "trace_id = 'a'",
        "trace_id IN ('a', 'b')",
        "trace_id = 'a' AND step < 3",
    ] {
        let plan = views().await;
        let plan = plan
            .sql(&format!("SELECT step FROM steps WHERE {filter}"))
            .await
            .unwrap();
        let plan = plan
            .into_optimized_plan()
            .unwrap()
            .display_indent()
            .to_string();
        let (window, tables) = plan.split_once("Union").unwrap();
        assert!(!window.contains("Filter: trace_id"), "{plan}");
        let filters = tables.lines().filter(|line| {
            line.contains("Filter: ") && line.contains("trace_id") && line.contains("Utf8(\"a\")")
        });
        assert_eq!(filters.count(), 3, "{plan}");
    }
}
