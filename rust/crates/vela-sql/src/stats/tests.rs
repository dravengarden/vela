use super::calc::Clusters;
use super::dist::{normal_quantile, t_quantile};
use super::*;
use crate::state::resolve_dirs;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::json::ReaderBuilder;
use datafusion::arrow::json::reader::infer_json_schema_from_iterator;
use datafusion::datasource::MemTable;
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::SessionConfig;
use serde_json::{Value, json};
use vela_compute::{Limits, Pacer};

/// Answers of R on fixed data; `testdata/statistics.R` writes them.
fn reference() -> Value {
    serde_json::from_str(include_str!("../../testdata/statistics.json")).unwrap()
}

/// The table `t` holds `rows`, dealt out to `partitions`.
fn table(rows: &Value, partitions: usize) -> MemTable {
    let rows = rows.as_array().unwrap();
    let schema = infer_json_schema_from_iterator(rows.iter().map(Ok)).unwrap();
    let schema = Arc::new(schema);
    let batches = (0..partitions).map(|p| {
        let own: Vec<_> = rows.iter().skip(p).step_by(partitions).collect();
        let batches = own.chunks(7).map(|chunk| -> RecordBatch {
            let mut decoder = ReaderBuilder::new(Arc::clone(&schema))
                .build_decoder()
                .unwrap();
            decoder.serialize(chunk).unwrap();
            decoder.flush().unwrap().unwrap()
        });
        batches.collect()
    });
    let batches = batches.collect();
    MemTable::try_new(schema, batches).unwrap()
}

struct Setup {
    partitions: usize,
    memory: usize,
    limits: Limits,
}
impl Default for Setup {
    fn default() -> Self {
        Self {
            partitions: 1,
            memory: 64 << 20,
            limits: Limits {
                profile: Some("interactive".into()),
                ..Limits::default()
            },
        }
    }
}

impl Setup {
    fn partitions(partitions: usize) -> Self {
        Self {
            partitions,
            ..Self::default()
        }
    }

    /// The rows of the answer, as text by column.
    fn ask(self, sql: &str, rows: &Value) -> Result<Vec<Vec<Option<String>>>, String> {
        let memory: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(self.memory));
        let state = Arc::new(SqlState::new(
            None,
            resolve_dirs(None, &[], &[]),
            (None, None),
            false,
            Arc::new(Pacer::new(self.limits.resolve().unwrap(), false)),
            Arc::clone(&memory),
        ));
        let config = SessionConfig::new().with_target_partitions(self.partitions);
        let env = RuntimeEnvBuilder::new()
            .with_memory_pool(memory)
            .build_arc()
            .unwrap();
        let mut ctx = SessionContext::new_with_config_rt(config, env);
        datafusion_functions_json::register_all(&mut ctx).unwrap();
        register(&ctx, &state).unwrap();
        if rows.as_array().is_some_and(|rows| !rows.is_empty()) {
            let table = table(rows, self.partitions);
            ctx.register_table("t", Arc::new(table)).unwrap();
        }
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .build()
            .unwrap();
        let batches = runtime.block_on(async { ctx.sql(sql).await?.collect().await });
        let batches = batches.map_err(|e| e.strip_backtrace())?;
        let mut out = Vec::new();
        for batch in &batches {
            for i in 0..batch.num_rows() {
                let row = batch.columns().iter().map(|column| {
                    let value = ScalarValue::try_from_array(column, i).unwrap();
                    (!value.is_null()).then(|| value.to_string())
                });
                out.push(row.collect());
            }
        }
        Ok(out)
    }
}

/// The first cell.
fn text(partitions: usize, sql: &str, rows: &Value) -> Result<String, String> {
    let rows = Setup::partitions(partitions).ask(sql, rows)?;
    Ok(rows[0][0].clone().unwrap())
}

/// The first cell, the same for one partition and for several.
fn ask(sql: &str, rows: &Value) -> Result<Value, String> {
    let one = text(1, sql, rows)?;
    for partitions in [2, 5] {
        assert_eq!(text(partitions, sql, rows)?, one, "{partitions}: {sql}");
    }
    Ok(serde_json::from_str(&one).unwrap())
}

fn close(got: &Value, want: &Value, what: &str) {
    let (got, want) = (got.as_f64().unwrap(), want.as_f64().unwrap());
    let error = (got - want).abs() / want.abs().max(1e-3);
    assert!(error < 1e-9, "{what}: {got} instead of {want}");
}

fn agrees(got: &Value, want: &Value) {
    for field in ["estimate", "lo", "hi", "se", "df"] {
        if !want[field].is_null() {
            close(&got[field], &want[field], field);
        }
    }
}

#[test]
fn quantiles_agree_with_r() {
    let want = reference();
    for q in want["quantiles"]["t"].as_array().unwrap() {
        let got = t_quantile(q["p"].as_f64().unwrap(), q["df"].as_f64().unwrap());
        close(&got.into(), &q["t"], &q.to_string());
    }
    for q in want["quantiles"]["normal"].as_array().unwrap() {
        let got = normal_quantile(q["p"].as_f64().unwrap());
        close(&got.into(), &q["z"], &q.to_string());
    }
}

#[test]
fn intervals_agree_with_r() {
    let want = reference();
    let rows = &want["rows"];
    let mean = ask("SELECT mean_ci(y, cluster, 0.9) FROM t", rows).unwrap();
    agrees(&mean, &want["mean_ci_90"]);
    assert_eq!(mean["clusters"], 12);
    assert_eq!(mean["n"], 55);
    close(&mean["max_cluster_share"], &json!(13.0 / 55.0), "share");

    let diff = ask("SELECT diff_ci(y, b, cluster) FROM t", rows).unwrap();
    agrees(&diff, &want["diff_ci"]);
    assert_eq!(diff["clusters_in_both"], 0);
    assert_eq!(diff["a"]["clusters"], 6);

    let ratio = ask("SELECT ratio_ci(y, den, cluster) FROM t", rows).unwrap();
    agrees(&ratio, &want["ratio_ci"]);

    let paired = "SELECT paired_diff_ci(y, b, task) FROM t";
    let paired = ask(paired, &want["pairs"]).unwrap();
    agrees(&paired, &want["paired_diff_ci"]);
    assert_eq!(paired["pairs"], 9);
    assert_eq!(paired["unpaired"], 0);
}

#[test]
fn cumulative_incidence_agrees_with_r() {
    let want = reference();
    let mut runs = want["runs"].clone();
    for (key, run) in runs.as_array_mut().unwrap().iter_mut().enumerate() {
        run["key"] = key.into();
    }
    for (field, cluster) in [("cuminc_ci", "cluster"), ("cuminc_ci_each_run", "key")] {
        for want_at in want[field].as_array().unwrap() {
            let at = &want_at["at"];
            let sql = format!("SELECT cuminc_ci(step, ended, {at}, {cluster}) FROM t");
            let got = ask(&sql, &runs).unwrap();
            agrees(&got, want_at);
            assert_eq!(got["n"], 80);
        }
    }
}

#[test]
fn weak_evidence_is_reported_and_never_an_interval_without_width() {
    let mean = |rows: &str| {
        let sql = format!("SELECT mean_ci(v, c) FROM (VALUES {rows}) AS t(v, c)");
        ask(&sql, &json!([])).unwrap()
    };
    let one = mean("(1, 'a'), (2, 'a'), (NULL, 'a'), (5, NULL)");
    assert_eq!(one["estimate"], 1.5);
    assert_eq!(one["lo"], Value::Null);
    assert_eq!(one["note"], "fewer than two clusters, so no interval");
    assert_eq!((&one["unknown"], &one["skipped"]), (&json!(1), &json!(1)));

    // Five of five passed: no interval instead of [1, 1].
    let flat = mean("(1, 1), (1, 2), (1, 3), (1, 4), (1, 5)");
    assert_eq!(flat["estimate"], 1.0);
    assert_eq!((&flat["lo"], &flat["hi"]), (&Value::Null, &Value::Null));
    assert!(flat["note"].is_string());

    let compare = |function: &str, rows: &str| {
        let sql = format!("SELECT {function}(v, b, c) FROM (VALUES {rows}) AS t(v, b, c)");
        ask(&sql, &json!([])).unwrap()
    };
    let got = compare("diff_ci", "(1, 0, 's'), (2, 1, 's'), (NULL, 1, 't')");
    assert_eq!(got["estimate"], 1.0);
    assert_eq!(got["clusters_in_both"], 1);
    assert_eq!(got["b"]["unknown"], 1);
    let equal = compare("diff_ci", "(1, 0, 1), (1, 0, 2), (1, 1, 3), (1, 1, 4)");
    assert_eq!(equal["estimate"], 0.0);
    assert_eq!(equal["lo"], Value::Null);

    let got = compare("paired_diff_ci", "(1, 0, 'x'), (3, 1, 'x'), (9, 1, 'y')");
    assert_eq!(
        (&got["estimate"], &got["unpaired"]),
        (&json!(2.0), &json!(1))
    );

    let ended =
        "SELECT cuminc_ci(s, e, 5, c) FROM (VALUES (1, 0, 1), (2, 2, 2), (9, 1, 3)) AS t(s, e, c)";
    let got = ask(ended, &json!([])).unwrap();
    assert_eq!(got["estimate"], 0.0);
    assert_eq!(got["lo"], Value::Null);
    assert_eq!(
        (&got["left_running"], &got["ended_otherwise"]),
        (&json!(1), &json!(1))
    );
}

#[test]
fn no_rows_are_an_answer_with_a_note() {
    let rows = json!([{"v": 1, "b": 0, "c": "a", "g": 1}]);
    for call in [
        "mean_ci(v, c)",
        "ratio_ci(v, v, c)",
        "diff_ci(v, b, c)",
        "paired_diff_ci(v, b, c)",
        "cuminc_ci(v, b, 3, c)",
    ] {
        for filter in ["WHERE false", "WHERE v > 5"] {
            let got = ask(&format!("SELECT {call} FROM t {filter}"), &rows).unwrap();
            assert_eq!(got["estimate"], Value::Null);
            assert_eq!(
                (&got["note"], &got["level"]),
                (&json!("no rows"), &json!(0.95))
            );
        }
    }
    let paths = "SELECT path_diff(b, v, c) FROM t WHERE v > 5";
    assert_eq!(ask(paths, &rows).unwrap(), json!([]));

    let correlated =
        "SELECT (SELECT mean_ci(v, c) FROM t WHERE t.g = o.g) FROM (VALUES (7)) AS o(g)";
    assert_eq!(ask(correlated, &rows).unwrap()["note"], "no rows");
}

#[test]
fn wrong_arguments_are_refused_with_the_fix() {
    let rows = json!([{"x": "x", "two": 2, "three": 3, "level": 0.9}]);
    for (call, want) in [
        ("mean_ci(x, 1)", "finite number"),
        ("mean_ci(CAST('NaN' AS DOUBLE), 1)", "finite number"),
        ("mean_ci(1)", "use mean_ci(value, cluster [, level])"),
        ("mean_ci()", "use mean_ci(value, cluster [, level])"),
        ("diff_ci(1, two, 1)", "is_b must be 0"),
        ("diff_ci(1, x, 1)", "is_b must be 0"),
        ("mean_ci(1, 1, 95)", "between 0 and 1"),
        ("mean_ci(1, 1, NULL)", "between 0 and 1"),
        ("mean_ci(1, 1, 'x')", "finite number"),
        ("mean_ci(1, 1, level)", "level must be a constant"),
        ("cuminc_ci(1, three, 1, 1)", "ended must be"),
        ("cuminc_ci(1, two = 2, 1, 1)", "ended must be"),
        ("cuminc_ci(1, 1, NULL, 1)", "at must not be NULL"),
        ("path_diff(1, 0.5, x)", "step must be an integer"),
        ("path_diff(1, NULL, x)", "step must be an integer"),
        ("mean_ci(DISTINCT two, 1)", "SELECT DISTINCT"),
        ("mean_ci(DISTINCT two, two)", "SELECT DISTINCT"),
        ("mean_ci(DISTINCT two, 1) OVER ()", "SELECT DISTINCT"),
        ("mean_ci(two, 1 ORDER BY two)", "leave out ORDER BY"),
        ("mean_ci(two, 1 ORDER BY two) OVER ()", "ORDER BY is not"),
        ("path_diff(1, two, x ORDER BY three)", "leave out ORDER BY"),
        ("mean_ci(1e308 * two / two, 1)", "finite number"),
    ] {
        for partitions in [1, 3] {
            let sql = format!("SELECT {call} FROM t");
            let error = text(partitions, &sql, &rows).unwrap_err();
            assert!(error.contains(want), "{sql}: {error}");
        }
    }
    let at = json!([{"at": 1}, {"at": 2}]);
    let error = ask("SELECT cuminc_ci(1, 1, at, 1) FROM t", &at).unwrap_err();
    assert!(error.contains("GROUP BY it"), "{error}");
    let error = text(2, "SELECT cuminc_ci(1, 1, at, 1) FROM t", &at).unwrap_err();
    assert!(error.contains("GROUP BY it"), "{error}");
}

#[test]
fn path_diff_aligns_two_paths() {
    let sql = "SELECT path_diff(arm, step, label) FROM t";
    let path = |arm: i64, labels: &[&str]| -> Vec<Value> {
        let steps = labels.iter().zip(1_i64..);
        steps
            .map(|(label, step)| json!({"arm": arm, "step": step, "label": label}))
            .collect()
    };
    let mut rows = path(1, &["plan", "read", "test", "edit", "test", "done"]);
    rows.extend(path(0, &["plan", "read", "edit", "edit", "test", "done"]));
    rows.reverse();
    let rows = rows.into();
    let want = json!([
        [1, 1, "plan"],
        [2, 2, "read"],
        [3, null, "edit"],
        [null, 3, "test"],
        [4, 4, "edit"],
        [5, 5, "test"],
        [6, 6, "done"]
    ]);
    assert_eq!(ask(sql, &rows).unwrap(), want);
    // As an agent writes it: a condition, and the unsigned number of a row.
    let numbered = "SELECT path_diff(arm = 1, n, label) FROM (
        SELECT arm, label, row_number() OVER (PARTITION BY arm ORDER BY step) AS n FROM t)";
    assert_eq!(ask(numbered, &rows).unwrap(), want);

    let only = "SELECT path_diff(0, 4, x) FROM (VALUES ('only')) AS t(x)";
    assert_eq!(ask(only, &json!([])).unwrap(), json!([[4, null, "only"]]));
    let null = "SELECT path_diff(b, 4, NULL) FROM (VALUES (0), (NULL)) AS t(b)";
    assert_eq!(ask(null, &json!([])).unwrap(), json!([[4, null, ""]]));

    let differ = "WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i < 9999)
        SELECT path_diff(i % 2, i, i) FROM n";
    assert!(
        text(2, differ, &json!([]))
            .unwrap_err()
            .contains("smaller range")
    );
}

#[test]
fn argument_types_that_sql_gives_agree() {
    let rows = json!([
        {"v": 0, "b": 0, "c": 1}, {"v": 1, "b": 0, "c": 2}, {"v": 1, "b": 0, "c": 3},
        {"v": 1, "b": 1, "c": 4}, {"v": 0, "b": 1, "c": 5}, {"v": 2, "b": 1, "c": 6},
        {"v": null, "b": 1, "c": 6}, {"v": 1, "b": null, "c": 6}, {"v": 1, "b": 1, "c": null}
    ]);
    let want = ask("SELECT diff_ci(v, b, c, 0.9) FROM t", &rows).unwrap();
    assert_eq!(want["level"], 0.9);
    assert_eq!(
        (&want["skipped"], &want["b"]["unknown"]),
        (&json!(2), &json!(1))
    );
    for call in [
        "v, b = 1, c, 0.9",
        "CAST(v AS DECIMAL(9, 3)), CAST(b AS TINYINT UNSIGNED), c, CAST(0.9 AS DECIMAL(3, 2))",
        "CAST(v AS FLOAT), b, CAST(c AS VARCHAR), 1 - 0.1",
        "CAST(v AS SMALLINT), b, arrow_cast(CAST(c AS VARCHAR), 'Dictionary(Int32, Utf8)'), 0.9",
        "v, b, to_timestamp(c), 0.9",
        "v, b, CASE WHEN c IS NOT NULL THEN [c, 1] END, 0.9",
    ] {
        let got = ask(&format!("SELECT diff_ci({call}) FROM t"), &rows).unwrap();
        assert_eq!(got, want, "{call}");
    }
    let share = ask("SELECT mean_ci(v > 0, c) FROM t WHERE b = 0", &rows).unwrap();
    close(
        &share["estimate"],
        &json!(2.0 / 3.0),
        "a share of conditions",
    );
    let null = ask("SELECT diff_ci(NULL, NULL, NULL) FROM t", &rows).unwrap();
    assert_eq!(null["skipped"], 9);
    let null = ask("SELECT cuminc_ci(NULL, NULL, 1, c) FROM t", &rows).unwrap();
    assert_eq!(
        (&null["unknown"], &null["note"]),
        (&json!(9), &json!("no known values"))
    );
    let read = "SELECT mean_ci(v, c)->>'estimate' FROM t WHERE b = 1";
    assert_eq!(text(3, read, &rows).unwrap(), "1.0");
    let read = "SELECT json_get_float(r, 'estimate') || ' ' || (r->'b'->>'mean') FROM (
        SELECT diff_ci(v, b, c) AS r FROM t)";
    let mean = want["b"]["mean"].as_f64().unwrap();
    let both = format!("{} {mean:?}", want["estimate"]);
    assert_eq!(text(3, read, &rows).unwrap(), both);
}

/// `n` rows whose sums depend on their order, unless they are exact.
fn uneven(n: u64) -> Value {
    let rows = (0..n).map(|i| {
        let v = (i * 7_919 % 1_013) as f64 * [1e-9, 0.1, 1e9][i as usize % 3];
        json!({"v": v, "b": i / 3 % 2, "c": format!("c{}", i % 23), "g": i % 4,
            "e": i % 3, "s": i * 31 % 50})
    });
    rows.collect()
}

#[test]
fn partitions_groups_and_filters_do_not_change_the_text() {
    let rows = uneven(2_000);
    let calls = "mean_ci(v, c), ratio_ci(v, v + 1, c), diff_ci(v, b, c), paired_diff_ci(v, b, c), \
        cuminc_ci(s, e, 30, c), path_diff(b, s, e)";
    let alone: Vec<_> = (0..4)
        .map(|g| {
            let sql = format!("SELECT {calls} FROM t WHERE g = {g}");
            Setup::partitions(1).ask(&sql, &rows).unwrap().remove(0)
        })
        .collect();
    for partitions in [1, 2, 7] {
        let ask = |sql: &str| Setup::partitions(partitions).ask(sql, &rows).unwrap();
        let grouped = ask(&format!("SELECT {calls} FROM t GROUP BY g ORDER BY g"));
        assert_eq!(grouped, alone, "{partitions} partitions");
        for (g, want) in alone.iter().enumerate() {
            let filtered = calls.replace("),", &format!(") FILTER (WHERE g = {g}),"));
            let sql = format!("SELECT {filtered} FILTER (WHERE g = {g}) FROM t");
            assert_eq!(ask(&sql)[0], *want, "{partitions} partitions, group {g}");
        }
        let windows =
            ask("SELECT DISTINCT g, mean_ci(v, c) OVER (PARTITION BY g) FROM t ORDER BY g");
        assert!(
            windows
                .iter()
                .zip(&alone)
                .all(|(got, want)| got[1] == want[0])
        );
    }
    // More than one phase, or the comparison above says nothing.
    let plan = "EXPLAIN SELECT mean_ci(v, c) FROM t";
    let plan = Setup::partitions(2).ask(plan, &rows).unwrap();
    assert!(format!("{plan:?}").contains("Partial"), "{plan:?}");
}

#[test]
fn many_groups() {
    let sql = "SELECT count(*), sum(CAST(r->>'estimate' AS DOUBLE)) FROM (
        SELECT mean_ci(value, value % 3) AS r FROM generate_series(1, 60000) GROUP BY value / 3)";
    for partitions in [1, 4] {
        let setup = Setup {
            memory: 256 << 20,
            ..Setup::partitions(partitions)
        };
        let rows = setup.ask(sql, &json!([])).unwrap();
        assert_eq!(rows[0][0].as_deref(), Some("20001"));
    }
}

#[test]
fn a_window_grows_from_its_start_or_is_refused() {
    let rows = json!([{"v": 1, "c": 1}, {"v": 2, "c": 2}, {"v": 6, "c": 3}]);
    let sql = "SELECT mean_ci(v, c) OVER (ORDER BY c) FROM t ORDER BY c";
    let rows_of = Setup::partitions(2).ask(sql, &rows).unwrap();
    let means = rows_of.iter().map(|row| -> f64 {
        let answer: Value = serde_json::from_str(row[0].as_ref().unwrap()).unwrap();
        answer["estimate"].as_f64().unwrap()
    });
    assert_eq!(means.collect::<Vec<_>>(), [1.0, 1.5, 3.0]);
    let sql = "SELECT mean_ci(v, c) OVER (ORDER BY c ROWS 1 PRECEDING) FROM t";
    let error = text(1, sql, &rows).unwrap_err();
    assert!(error.contains("UNBOUNDED PRECEDING"), "{error}");
}

#[test]
fn memory_and_time_end_a_query() {
    let series = "FROM generate_series(1, 300000)";
    for call in [
        "mean_ci(value, value)",
        "cuminc_ci(value, 1, 9, 1)",
        "path_diff(0, value / 10, repeat('x', 1000))",
    ] {
        let setup = Setup {
            memory: 8 << 20,
            ..Setup::partitions(2)
        };
        let error = setup.ask(&format!("SELECT {call} {series}"), &json!([]));
        let error = error.unwrap_err();
        assert!(error.contains("Resources exhausted"), "{call}: {error}");
    }

    let mut late = Setup {
        memory: 512 << 20,
        ..Setup::default()
    };
    late.limits.max_wall_ms = Some(1_000);
    let begin = std::time::Instant::now();
    // Every run a cluster and a step of its own: 10^10 steps without the clock.
    let sql = format!("SELECT cuminc_ci(value, 1, 1e9, value) {series}");
    let error = late.ask(&sql, &json!([])).unwrap_err();
    assert!(error.contains(vela_compute::EXHAUSTED), "{error}");
    assert!(begin.elapsed().as_secs() < 30);

    let mut runs = Runs::default();
    for i in 0..100_u8 {
        runs.add(Some(f64::from(i)), Some(1), Some(50.0), Some(&[i]))
            .unwrap();
    }
    let asked = std::cell::Cell::new(0);
    let expired = || asked.replace(asked.get() + 1) == 7;
    assert_eq!(runs.finish(0.95, expired), None);
    assert_eq!(asked.get(), 8);
}

#[test]
fn sums_are_exact_in_every_order() {
    let mut values = vec![1e16, 1.0, -1e16, 1e-9, 3.5, 1e100, 0.1, -1e100, 1e16, 2.0];
    let mut answers = Vec::new();
    for _ in 0..values.len() {
        values.rotate_left(3);
        let mut whole = Clusters::default();
        for half in values.chunks(4) {
            let mut part = Clusters::default();
            for v in half {
                part.add(Some(0), Some(b"k"), Some(*v), Some(0.0)).unwrap();
            }
            whole.merge(&part.save()).unwrap();
        }
        answers.push(whole.finish(Kind::Mean, 0.95));
    }
    answers.dedup();
    assert_eq!(answers.len(), 1);
    let answer: Value = serde_json::from_str(&answers[0]).unwrap();
    // math.fsum of Python, divided by 10.
    assert_eq!(answer["estimate"], 1_000_000_000_000_000.6);
    let mut large = Clusters::default();
    large
        .add(Some(0), Some(b"k"), Some(1e308), Some(0.0))
        .unwrap();
    assert!(
        large
            .add(Some(0), Some(b"k"), Some(1e308), Some(0.0))
            .is_err()
    );
}
