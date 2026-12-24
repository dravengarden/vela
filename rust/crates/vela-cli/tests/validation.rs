use serde_json::json;
use std::process::Command;
use vela_sources::SourcesConfig;

/// The raw file of a new stream.
fn active(stream: &std::path::Path) -> std::path::PathBuf {
    drop(vela_fs::LogFsStore::open(stream, None).unwrap());
    stream.join("active-00000000000000000001.jsonl")
}

#[test]
fn source_validation_matches_runtime_and_cli() {
    let path = std::env::temp_dir().join(format!(
        "vela-source-validation-{}.json",
        std::process::id()
    ));
    let base = json!({"version": 1, "sources": [{"name": "journal", "kind": "journald"}]});
    for (field, invalid) in [
        ("version", json!(2)),
        ("priority", json!(1001)),
        ("priority", json!(-1)),
        ("name", json!("é".repeat(129))),
        ("name", json!("")),
        ("kind", json!("unknown")),
        ("kind", json!("log_fs")),
        ("kind", json!("victoria_logs")),
        ("kind", json!("command")),
    ] {
        let mut value = base.clone();
        if field == "version" {
            value[field] = invalid;
        } else {
            value["sources"][0][field] = invalid;
        }
        std::fs::write(&path, value.to_string()).unwrap();
        let expected = SourcesConfig::load(&path).unwrap_err().to_string();
        for args in [
            ["validate", "--kind", "sources", "--file"],
            ["query", "--json", "--sources", path.to_str().unwrap()],
        ] {
            let mut command = Command::new(env!("CARGO_BIN_EXE_vela"));
            command.args(args);
            if args[0] == "validate" {
                command.arg(&path);
            }
            let output = command.output().unwrap();
            assert!(!output.status.success(), "{value}");
            assert!(
                String::from_utf8_lossy(&output.stderr).contains(&expected),
                "{value}: expected {expected}, got {:?}",
                output.stderr
            );
        }
    }
    let _ = std::fs::remove_file(path);
}

#[test]
fn aggregate_group_limit_exits_partial() {
    use std::io::Write;
    let dir = std::env::temp_dir().join(format!("vela-agg-validation-{}", std::process::id()));
    let mut file = std::fs::File::create(active(&dir)).unwrap();
    for i in 0..1025 {
        writeln!(
            file,
            "{}",
            json!({"ts_ms": i, "level": "info", "service": format!("svc-{i}"), "msg": ""})
        )
        .unwrap();
    }
    drop(file);
    let output = Command::new(env!("CARGO_BIN_EXE_vela"))
        .args(["agg", "--dir"])
        .arg(&dir)
        .args(["--json", "--group-by", "service", "--top", "0"])
        .output()
        .unwrap();
    std::fs::remove_dir_all(dir).unwrap();
    assert_eq!(output.status.code(), Some(3));
    let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(result["coverage"], "partial");
    assert_eq!(result["truncated"], true);
    assert_eq!(result["dropped_group_records"], 1);
    assert_eq!(result["groups"].as_array().unwrap().len(), 1024);
}

/// `0` says that the answer is whole, and a filter and a grouping name an
/// attribute in the same way.
#[test]
fn aggregate_takes_the_paths_of_a_filter_and_exits_3_if_top_cuts() {
    use std::io::Write;
    let dir = std::env::temp_dir().join(format!("vela-agg-paths-{}", std::process::id()));
    let mut file = std::fs::File::create(active(&dir)).unwrap();
    for (i, route) in ["/a", "/a", "/b"].iter().enumerate() {
        writeln!(
            file,
            "{}",
            json!({"ts_ms": i, "level": "info", "service": "api", "msg": "",
                   "fields": {"http.route": route, "ms": 5}})
        )
        .unwrap();
    }
    drop(file);
    let agg = |group: &str, field: &str, top: &str, code: i32| {
        let output = Command::new(env!("CARGO_BIN_EXE_vela"))
            .args(["agg", "--json", "--dir"])
            .arg(&dir)
            .args(["--group-by", group, "--metric-field", field, "--top", top])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(code), "{output:?}");
        serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap()
    };
    for prefix in ["", "field:", "attributes.", "fields."] {
        let name = format!("{prefix}http.route");
        let out = agg(&name, &format!("{prefix}ms"), "50", 0);
        assert_eq!(out["groups"].as_array().unwrap().len(), 2, "{prefix}");
        assert_eq!(out["groups"][0]["key"][&name], "/a");
        assert_eq!(out["groups"][0]["count"], 2);
        assert_eq!(out["groups"][0]["metric"]["avg"], 5.0);
    }
    let cut = agg("http.route", "ms", "1", 3);
    assert_eq!(cut["coverage"], "complete");
    assert_eq!(cut["truncated"], true);
    std::fs::remove_dir_all(dir).unwrap();
}

/// The parent of a stream used to answer with a complete count of zero.
#[test]
fn single_stream_commands_refuse_a_collection() {
    let data = std::env::temp_dir().join(format!("vela-collection-{}", std::process::id()));
    let stream = data.join("logs/api");
    std::fs::write(
        active(&stream),
        "{\"ts_ms\":1,\"level\":\"info\",\"service\":\"api\",\"msg\":\"\"}\n",
    )
    .unwrap();
    let run = |command: &str, dir: &std::path::Path| {
        Command::new(env!("CARGO_BIN_EXE_vela"))
            .args([command, "--dir"])
            .arg(dir)
            .arg("--json")
            .output()
            .unwrap()
    };
    for command in ["agg", "stats", "tail"] {
        assert!(run(command, &stream).status.success(), "{command}");
        for parent in [data.join("logs"), data.clone()] {
            let output = run(command, &parent);
            assert!(!output.status.success(), "{command}");
            assert!(output.stdout.is_empty(), "{command}");
            assert!(String::from_utf8_lossy(&output.stderr).contains("logs/api"));
        }
    }
    std::fs::remove_dir_all(data).unwrap();
}

#[test]
fn reference_config_passes_preflight() {
    // The example's `/tmp` data_dir is deliberately refused by the storage
    // preflight, so check it against a private directory instead.
    let dir = std::env::temp_dir().join(format!("vela-reference-{}", std::process::id()));
    std::fs::create_dir_all(dir.join("data")).unwrap();
    let example = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../examples/vela.toml"
    ))
    .unwrap();
    let data_dir = format!("data_dir = {:?}", dir.join("data").to_str().unwrap());
    assert!(example.contains("data_dir = \"/tmp/vela-example\""));
    let config = dir.join("vela.toml");
    std::fs::write(
        &config,
        example.replace("data_dir = \"/tmp/vela-example\"", &data_dir),
    )
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_vela"))
        .args(["config", "check", "--json", "--file"])
        .arg(&config)
        .output()
        .unwrap();
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
    assert!(output.status.success(), "{report}");
    assert_eq!(report["ok"], true);
}
