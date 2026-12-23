use super::*;
use serde_json::json;
use std::time::{Duration, Instant};
use vela_core::Coverage;

fn req(sql: &str) -> SqlRequest {
    SqlRequest {
        sql: sql.to_owned(),
        data_dir: Some(std::env::temp_dir()),
        log_dirs: Vec::new(),
        trace_dirs: Vec::new(),
        from_ms: None,
        to_ms: None,
        max_rows: 1_000,
        max_bytes: 1_048_576,
        deadline: Duration::from_secs(20),
        encoding: OutputEncoding::Rows,
        force_redact: true,
        pace: vela_fs::interactive(),
    }
}

#[test]
fn only_one_reading_statement_runs() {
    let file = std::env::temp_dir().join(format!("vela-sql-{}.csv", std::process::id()));
    std::fs::write(&file, "a\n1\n").unwrap();
    let file = file.display();
    for bad in [
        "",
        "  ",
        "-- nothing",
        "SELECT 1; SELECT 2",
        "SELECT 1; DROP VIEW trials",
        "CREATE TABLE evil (x INT)",
        "CREATE TABLE evil AS SELECT 1",
        "CREATE VIEW evil AS SELECT 1",
        "DROP VIEW trials",
        "INSERT INTO logs SELECT * FROM logs",
        "DELETE FROM logs",
        "SET datafusion.execution.target_partitions = 64",
        "PREPARE p AS SELECT 1",
        &format!("CREATE EXTERNAL TABLE evil STORED AS CSV LOCATION '{file}'"),
        &format!("COPY (SELECT 1) TO '{file}' STORED AS CSV"),
        &format!("SELECT * FROM '{file}'"),
        &format!("SELECT * FROM read_csv('{file}')"),
        &format!("EXPLAIN COPY (SELECT 1) TO '{file}' STORED AS CSV"),
        &format!("EXPLAIN ANALYZE COPY (SELECT 1) TO '{file}' STORED AS CSV"),
    ] {
        let answer = execute_sql(req(bad));
        assert!(answer.is_err(), "`{bad}` ran: {answer:?}");
    }
    assert_eq!(std::fs::read_to_string(file.to_string()).unwrap(), "a\n1\n");
    std::fs::remove_file(file.to_string()).unwrap();

    let ok = execute_sql(req("/* a */ SELECT 1 + 1 AS sum; -- b")).unwrap();
    assert_eq!(ok.coverage, Coverage::Complete);
    assert_eq!(
        (ok.columns, ok.rows),
        (vec!["sum".into()], vec![json!([2])])
    );
}

#[test]
fn cells_keep_their_types() {
    let sql = "SELECT 9007199254740993, 0.5, true, NULL, 'a\"b', [1, 2], CAST('NaN' AS DOUBLE)";
    let out = execute_sql(req(sql)).unwrap();
    let want = json!([
        9_007_199_254_740_993_i64,
        0.5,
        true,
        null,
        "a\"b",
        [1, 2],
        null
    ]);
    assert_eq!(out.rows, vec![want]);
}

#[test]
fn output_is_bounded_and_says_so() {
    let sql = "SELECT value FROM generate_series(1, 100000)";
    let mut few = req(sql);
    few.max_rows = 3;
    let few = execute_sql(few).unwrap();
    assert!(few.truncated);
    assert_eq!(few.rows.len(), 3);
    let mut small = req(sql);
    small.max_bytes = 1_000;
    let small = execute_sql(small).unwrap();
    assert!(small.truncated && !small.rows.is_empty() && small.rows.len() < 200);

    let twice = "SELECT 1 AS a, 2 AS b UNION ALL SELECT 3, 4";
    let mut objects = req(twice);
    objects.encoding = OutputEncoding::Objects;
    assert_eq!(execute_sql(objects).unwrap().rows.len(), 2);
}

#[test]
fn time_and_memory_are_bounded() {
    let series = "generate_series(1, 10000000)";
    for sql in [
        format!("SELECT count(*) FROM {series} a, {series} b WHERE a.value + b.value = 7"),
        "SELECT count(*) FROM generate_series(1, 300000) a JOIN generate_series(1, 300000) b ON a.value % 2 = b.value % 2 AND a.value > b.value + 999999".into(),
        format!("SELECT count(*) FROM {series} a, {series} b"),
        "WITH RECURSIVE n AS (SELECT 1 AS i UNION ALL SELECT i FROM n) SELECT count(*) FROM n"
            .into(),
        format!(
            "SELECT sum(CASE WHEN repeat(value::TEXT, 300) ~ '(a|b)*c' THEN 1 END) FROM {series}"
        ),
    ] {
        let mut slow = req(&sql);
        slow.deadline = Duration::from_millis(400);
        let begin = Instant::now();
        let out = execute_sql(slow);
        assert!(begin.elapsed() < Duration::from_secs(5), "{sql}");
        let out = match out {
            // What never ends may fill the memory first.
            Err(error) if sql.starts_with("WITH RECURSIVE") => {
                assert!(error.to_string().contains("memory limit"), "{error}");
                continue;
            }
            out => out.unwrap(),
        };
        assert!(out.truncated);
        assert_eq!(out.coverage, Coverage::Partial);
        assert_eq!(out.reasons, [vela_compute::EXHAUSTED, OUT_OF_TIME]);
    }

    let mut large = req(
        "SELECT count(*) FROM (SELECT DISTINCT value, repeat('x', 200) || value
         FROM generate_series(1, 5000000))",
    );
    large.pace.limits.max_memory_bytes = 16 << 20;
    let error = execute_sql(large).unwrap_err().to_string();
    assert!(error.contains("memory limit"), "{error}");
}

#[test]
fn a_statement_too_large_to_plan_is_refused() {
    let chain = |first: &str, link: &str, n: usize| format!("SELECT {first}{}", link.repeat(n));
    for (first, link) in [
        ("1", " + 1"),
        ("true", " AND 1 < 2"),
        ("1", "::INT"),
        ("1", " UNION ALL SELECT 1"),
        ("", "- "),
    ] {
        let error = execute_sql(req(&chain(first, link, 3_000))).unwrap_err();
        assert!(error.to_string().contains("too complex"), "{link}: {error}");
    }
    let nested = format!("SELECT {}1{}", "(".repeat(1_000), ")".repeat(1_000));
    assert!(execute_sql(req(&nested)).is_err());

    // The largest that are allowed.
    let tables =
        |n: usize| (0..n).fold(String::new(), |sql, i| sql + &format!(", (SELECT 1) t{i}"));
    for sql in [
        chain("1", " + 1", 500),
        chain("true", " AND true", 500),
        chain("1", "::INT", 500),
        chain("1", " UNION ALL SELECT 1", 500),
        chain("1 IN (0", ", 1", 10_000) + ")",
        chain("CASE 1", " WHEN 1 THEN 2", 1_200) + " END",
        format!("SELECT 1 FROM (SELECT 1) t{}", tables(400)),
    ] {
        let mut large = req(&sql);
        large.deadline = Duration::from_secs(2);
        let begin = Instant::now();
        let answer = execute_sql(large);
        assert!(answer.is_ok(), "{sql:.60}: {answer:?}");
        assert!(begin.elapsed() < Duration::from_secs(8), "{sql:.60}");
    }
}

#[test]
fn the_schema_text_names_the_columns_that_exist() {
    let mut seen = 0;
    for part in crate::schema_ddl().split("CREATE TABLE ").skip(1) {
        let (table, columns) = part.split_once(" (").unwrap();
        let columns = columns.split("\n);").next().unwrap();
        let columns: Vec<_> = columns
            .lines()
            .filter(|line| !line.trim().is_empty())
            .map(|line| {
                let mut words = line.split([' ', ',']).filter(|word| !word.is_empty());
                (words.next().unwrap(), words.next().unwrap())
            })
            .collect();
        let out = execute_sql(req(&format!("DESCRIBE {table}"))).unwrap();
        let real: Vec<_> = out.rows.iter().map(|row| (&row[0], &row[1])).collect();
        assert_eq!(real.len(), columns.len(), "{table}: {real:?}");
        for ((name, kind), (real_name, real_kind)) in columns.into_iter().zip(real) {
            assert_eq!(real_name, name, "{table}");
            let kinds: &[&str] = match kind {
                "BIGINT" => &["Int64"],
                "DOUBLE" => &["Float64"],
                "BOOLEAN" => &["Boolean"],
                "TEXT" => &["Utf8", "Utf8View"],
                other => panic!("{table}.{name}: {other}"),
            };
            assert!(
                kinds.contains(&real_kind.as_str().unwrap()),
                "{table}.{name}: {real_kind}"
            );
        }
        seen += 1;
    }
    assert_eq!(seen, 5);
}

#[test]
fn what_would_be_ignored_is_refused() {
    for (sql, fix) in [
        ("SELECT * FROM spans TABLESAMPLE BERNOULLI (10)", "random()"),
        (
            "SELECT * FROM (SELECT 1) t TABLESAMPLE SYSTEM (10)",
            "random()",
        ),
        ("SELECT * FROM spans SAMPLE (10)", "random()"),
        ("SELECT 'x' || attributes ->> 'a' FROM spans", "parentheses"),
        ("SELECT attributes ->> '$.a' FROM spans", "nested"),
        ("SELECT json_extract(attributes, '$.a') FROM spans", "->>"),
        ("SELECT 1 FROM spans WHERE name REGEXP 'a'", "~"),
        ("SELECT strftime('%H', ts_ms) FROM spans", "date_trunc"),
        (
            "SELECT to_char(to_timestamp_millis(ts_ms), 'HH24:MI') FROM spans",
            "%H",
        ),
        ("SELECT rate(value) FROM metrics", "counter_rate"),
        (
            "SELECT 'x' || attributes -> 'a' ->> 'b' FROM spans",
            "parentheses",
        ),
        (
            "SELECT kind FROM spans GROUP BY kind WITH ROLLUP",
            "ROLLUP (",
        ),
        (
            "SELECT kind FROM spans GROUP BY kind WITH TOTALS",
            "ROLLUP (",
        ),
        ("SELECT * FROM spans PREWHERE kind = 'x'", "WHERE"),
        ("SELECT * FROM spans WITH ORDINALITY", "row_number"),
        ("SELECT * FROM spans PARTITION (p0)", "ts_ms"),
        ("SELECT * FROM spans WITH (NOLOCK)", "hints"),
        ("SELECT * FROM spans SETTINGS max_threads = 1", "SETTINGS"),
        ("SELECT * FROM spans FOR UPDATE", "FOR UPDATE"),
        ("SELECT * FROM spans FETCH FIRST 1 ROW ONLY", "LIMIT"),
        (
            "SELECT quantile(0.9)(ts_ms) FROM spans",
            "approx_percentile_cont",
        ),
        // Wherever it stands.
        (
            "WITH a AS (SELECT * FROM spans SAMPLE (1)) SELECT 1 FROM a",
            "random()",
        ),
        (
            "SELECT 1 WHERE 1 IN (SELECT ts_ms FROM spans SAMPLE (1))",
            "random()",
        ),
        (
            "SELECT 1 UNION ALL SELECT ts_ms FROM spans SAMPLE (1)",
            "random()",
        ),
        ("EXPLAIN SELECT * FROM spans SAMPLE (1)", "random()"),
    ] {
        let error = execute_sql(req(sql)).expect_err(sql).to_string();
        assert!(error.contains(fix), "{sql}: {error}");
    }
}

#[test]
fn a_mistake_is_answered_with_what_to_write() {
    for (sql, fix) in [
        ("SELECT attributes['a.b'] FROM logs", "attributes ->> 'key'"),
        (
            "SELECT 1 FROM logs WHERE ts_ms > now() - INTERVAL '1 hour'",
            "to_timestamp_millis(ts_ms) >",
        ),
        (
            "SELECT 1 FROM logs WHERE ts_ms > '2026-01-31'",
            "to_timestamp_millis(ts_ms) >",
        ),
        ("SELECT 1 FROM log", "SHOW TABLES"),
        ("SELECT message FROM logs", "logs.body"),
        ("SELECT percentile(ts_ms, 0.5) FROM logs", "percentile_cont"),
    ] {
        let error = execute_sql(req(sql)).expect_err(sql).to_string();
        assert!(error.contains(fix), "{sql}: {error}");
    }
    for sql in [
        "SELECT 1 FROM logs WHERE to_timestamp_millis(ts_ms) > now() - INTERVAL '1 hour'",
        "SELECT 1 FROM logs WHERE to_timestamp_millis(ts_ms) >= TIMESTAMP '2026-01-31T00:00:00'",
        "SHOW TABLES",
    ] {
        execute_sql(req(sql)).unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
}

/// `--help`, `--schema` and the documents name this version.
#[test]
fn the_schema_text_names_the_engine() {
    let version = datafusion::DATAFUSION_VERSION.split('.').next().unwrap();
    let engine = format!("Apache DataFusion {version} SQL");
    assert!(crate::schema_ddl().contains(&engine), "{engine}");
}

/// What people and agents write, with its answer. A new version of the engine
/// must not change these.
#[test]
fn the_dialect_stays_the_same() {
    const T: &str = "WITH t(g, k, v, j) AS (VALUES
        ('a', 1, 1.0, '{\"x.y\":\"p\",\"n\":3,\"o\":{\"b\":true},\"l\":[1,2]}'),
        ('a', 2, 3.0, '{\"x.y\":\"q\"}'),
        ('b', 3, NULL, NULL)) ";
    for (sql, want) in [
        ("SELECT 7 / 2, 7 / 2.0, 7 % 4", json!([[3, 3.5, 3]])),
        (
            "SELECT 'a' || 'b', left('abc', 2), split_part('a/b', '/', 2)",
            json!([["ab", "ab", "b"]]),
        ),
        (
            "SELECT 'Abc' ~ '^a', 'Abc' ~* '^a', 'Abc' ILIKE 'a%'",
            json!([[false, true, true]]),
        ),
        (
            "SELECT regexp_replace('a1b22', '[0-9]+', 'N', 'g')",
            json!([["aNbN"]]),
        ),
        (
            "SELECT '5'::INT + 1, TRY_CAST('x' AS INT), coalesce(NULL, 1), nullif(1, 1)",
            json!([[6, null, 1, null]]),
        ),
        (
            "SELECT date_trunc('hour', to_timestamp_millis(5400000))::TEXT",
            json!([["1970-01-01T01:00:00"]]),
        ),
        (
            "SELECT date_bin(INTERVAL '5 minutes', to_timestamp_millis(660000))::TEXT",
            json!([["1970-01-01T00:10:00"]]),
        ),
        (
            "SELECT to_char(to_timestamp_millis(5400000), '%H:%M')",
            json!([["01:30"]]),
        ),
        (
            "SELECT date_part('epoch', to_timestamp_millis(5000))",
            json!([[5.0]]),
        ),
        (
            "SELECT j ->> 'x.y', j ->> 'none' FROM t ORDER BY k",
            json!([["p", null], ["q", null], [null, null]]),
        ),
        (
            "SELECT j -> 'o' ->> 'b', json_get_int(j, 'n'), json_get_bool(j, 'o', 'b') FROM t WHERE k = 1",
            json!([["true", 3, true]]),
        ),
        (
            "SELECT j -> 'n', j -> 'x.y', j -> 'o', j -> 'l', j -> 'none', j -> 'o' -> 'b'
             FROM t WHERE k = 1",
            json!([[3, "p", {"b": true}, [1, 2], null, true]]),
        ),
        (
            "SELECT unnest(json_object_keys(j)) FROM t WHERE k = 1",
            json!([["x.y"], ["n"], ["o"], ["l"]]),
        ),
        (
            "SELECT g, count(*), count(v), sum(v), avg(v) FROM t GROUP BY g ORDER BY g",
            json!([["a", 2, 2, 4.0, 2.0], ["b", 1, 0, null, null]]),
        ),
        (
            "SELECT g, count(*) FILTER (WHERE k > 1) FROM t GROUP BY ALL ORDER BY g",
            json!([["a", 1], ["b", 1]]),
        ),
        (
            "SELECT g, count(*) FROM t GROUP BY ROLLUP (g) ORDER BY g NULLS LAST",
            json!([["a", 2], ["b", 1], [null, 3]]),
        ),
        (
            "SELECT median(k), percentile_cont(0.5) WITHIN GROUP (ORDER BY v) FROM t",
            json!([[2.0, 2.0]]),
        ),
        (
            "SELECT string_agg(g, '>' ORDER BY k DESC), array_agg(k ORDER BY k) FROM t",
            json!([["b>a>a", [1, 2, 3]]]),
        ),
        (
            "SELECT k, lag(k) OVER (PARTITION BY g ORDER BY k) FROM t ORDER BY k",
            json!([[1, null], [2, 1], [3, null]]),
        ),
        (
            "SELECT k FROM t QUALIFY row_number() OVER (PARTITION BY g ORDER BY k DESC) = 1 ORDER BY k",
            json!([[2], [3]]),
        ),
        (
            "SELECT DISTINCT ON (g) g, k FROM t ORDER BY g, k DESC",
            json!([["a", 2], ["b", 3]]),
        ),
        (
            "SELECT * EXCLUDE (j, v) FROM t WHERE k = 3",
            json!([["b", 3]]),
        ),
        (
            "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM t u WHERE u.k = t.k + 1) ORDER BY k",
            json!([[1], [2]]),
        ),
        (
            "SELECT k, (SELECT count(*) FROM t u WHERE u.g = t.g) FROM t ORDER BY k",
            json!([[1, 2], [2, 2], [3, 1]]),
        ),
        (
            "SELECT a.k, b.k FROM t a ASOF JOIN t b MATCH_CONDITION (a.k > b.k) ON a.g = b.g ORDER BY 1",
            json!([[1, null], [2, 1], [3, null]]),
        ),
        ("SELECT k FROM t ORDER BY k LIMIT 1 OFFSET 1", json!([[2]])),
        ("SELECT g FROM t INTERSECT SELECT 'a'", json!([["a"]])),
    ] {
        let out = execute_sql(req(&format!("{T}{sql}")));
        let out = out.unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(json!(out.rows), want, "{sql}");
    }
    let recursive = "WITH RECURSIVE n AS (SELECT 1 i UNION ALL SELECT i + 1 FROM n WHERE i < 4)
        SELECT sum(i) FROM n";
    assert_eq!(execute_sql(req(recursive)).unwrap().rows, [json!([10])]);
    let columns =
        "SELECT count(*) FROM information_schema.columns WHERE table_name = 'metric_series'";
    assert_eq!(execute_sql(req(columns)).unwrap().rows, [json!([10])]);
    assert!(execute_sql(req("SELECT 1 / 0")).is_err());
}

#[test]
fn directories_of_logs_say_nothing_about_other_tables() {
    let dir = std::env::temp_dir().join(format!("vela-sql-dir-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    for table in ["spans", "metrics", "metric_series", "trials"] {
        let mut only_logs = req(&format!("SELECT count(*) FROM {table}"));
        only_logs.data_dir = None;
        only_logs.log_dirs = vec![dir.clone()];
        let out = execute_sql(only_logs).unwrap();
        assert_eq!(out.coverage, Coverage::Unavailable, "{table}");
        assert!(
            out.reasons[0].contains("data directory"),
            "{:?}",
            out.reasons
        );
    }
    std::fs::remove_dir_all(dir).unwrap();
}
