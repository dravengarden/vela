//! Sealed segments: trust, damage, crashes and conflicts.

use super::*;
use crate::col::file::{
    Footer, HEADER, Reader, TRAILER, Target, Trailer, Writer, place_of_column, read_footer,
};
use crate::col::shred::Part;
use crate::store::summarize_prefix;
use crate::summary::SummaryBuilder;

/// Enough records for three blocks, with a few rare fields.
fn lines() -> Vec<String> {
    rows_lines((0..9000).map(|i| {
        let mut row = rec(i, T0);
        row.trace_id = Some(format!("{:032x}", i / 7));
        row.fields
            .insert("user".into(), json!(format!("u{}", i % 97)));
        if i.is_multiple_of(11) {
            row.fields.insert("nested".into(), json!({"a": i}));
        }
        row
    }))
}
/// As the store writes them.
fn rows_lines(rows: impl IntoIterator<Item = Row>) -> Vec<String> {
    rows.into_iter()
        .map(|row| {
            let mut out = Vec::new();
            assert!(LogRecord::from_row(&row, T0 * 1_000_000).write_json(&mut out, 1 << 20));
            String::from_utf8(out).unwrap()
        })
        .collect()
}
fn everything_spec() -> QuerySpec {
    QuerySpec {
        limit: 100_000,
        max_bytes: 1 << 30,
        ..QuerySpec::default()
    }
}
fn footer_at(dir: &Path) -> usize {
    let mut file = File::open(dir.join(col_name(1))).unwrap();
    read_footer(&mut file).unwrap().0.footer_at as usize
}

#[test]
fn trust_reads_no_chunk_and_verification_reads_all() {
    let tmp = TempDir::new("col-trust");
    let dir = &tmp.0;
    let meta = sealed(dir, 1, &lines());
    let seg = dir.join(col_name(1));
    let intact = fs::read(&seg).unwrap();
    assert_eq!(verify_dir(dir, &compute::fast()).unwrap().damaged, [0; 0]);
    let stored = footer_at(dir);
    let mut bytes = intact.clone();
    bytes[HEADER..stored].fill(0);
    fs::write(&seg, &bytes).unwrap();
    assert_eq!(meta.trust_for(&seg), MetaTrust::Trusted);
    let report = query_dir_report(dir, &everything_spec()).unwrap();
    assert_eq!((report.records.len(), report.unreadable), (0, 1));
    assert_eq!(verify_dir(dir, &compute::fast()).unwrap().damaged, [1]);
}

#[test]
fn damage_anywhere_is_found_by_verification_and_never_changes_an_answer_silently() {
    let tmp = TempDir::new("col-damage");
    let dir = &tmp.0;
    let meta = sealed(dir, 1, &lines());
    let seg = dir.join(col_name(1));
    let intact = fs::read(&seg).unwrap();
    let all = query_dir_report(dir, &everything_spec()).unwrap().records;
    assert_eq!(all.len(), 9000);
    let footer_at = footer_at(dir);
    let end = intact.len();
    let chunks = (HEADER..footer_at).step_by((footer_at - HEADER) / 12);
    let places: Vec<usize> = [0, 5, 6, 9, 15]
        .into_iter()
        .chain(chunks)
        .chain([footer_at - 1, footer_at, footer_at + 20, end - TRAILER - 1])
        .chain((end - TRAILER..end).step_by(5))
        .collect();
    for at in places {
        let mut bytes = intact.clone();
        bytes[at] ^= 0x14;
        fs::write(&seg, &bytes).unwrap();
        let described = !(HEADER..footer_at).contains(&at);
        assert_eq!(
            meta.trust_for(&seg) == MetaTrust::Trusted,
            !described,
            "{at}"
        );
        let report = query_dir_report(dir, &everything_spec()).unwrap();
        if report.unreadable == 0 {
            // A filter or the catalog, which this query does not need.
            assert_eq!(report.records, all, "{at}");
        } else {
            assert!(report.records.iter().all(|row| all.contains(row)), "{at}");
        }
        assert!(!described || report.unreadable == 1, "{at}");
        let damaged = verify_dir(dir, &compute::fast()).unwrap().damaged;
        assert_eq!(damaged, [1], "{at}");
    }
    for len in [0, 10, HEADER, footer_at, end - 1] {
        fs::write(&seg, &intact[..len]).unwrap();
        let report = query_dir_report(dir, &everything_spec()).unwrap();
        assert_eq!(report.unreadable, 1, "{len}");
    }
}

/// What a footer says is not trusted to be consistent, even if it is signed.
#[test]
fn no_footer_makes_a_reader_panic() {
    let tmp = TempDir::new("col-footer");
    let dir = &tmp.0;
    sealed(dir, 1, &lines()[..4500]);
    let path = dir.join(col_name(1));
    let (trailer, stored, sha256) = read_footer(&mut File::open(&path).unwrap()).unwrap();
    let plain = zstd::decode_all(&stored[..]).unwrap();
    let mut state = 7_u64;
    let mut random = move |below: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state % below as u64) as usize
    };
    let mut accepted = 0;
    for round in 0..400 {
        let mut bytes = plain.clone();
        for _ in 0..=random(3) {
            let at = random(bytes.len());
            match random(3) {
                0 => bytes[at] = random(256) as u8,
                1 => bytes[at] = 0xff,
                _ => drop(bytes.remove(at)),
            }
        }
        let packed = zstd::encode_all(&bytes[..], 1).unwrap();
        let trailer = Trailer {
            footer_len: bytes.len() as u64,
            footer_stored: packed.len() as u64,
            ..trailer
        };
        let Ok(footer) = Footer::decode((trailer, packed, sha256)) else {
            continue;
        };
        accepted += 1;
        // Blocks are read slowly without optimization.
        if round % 8 == 0 {
            let mut reader = Reader::new(File::open(&path).unwrap());
            for block in 0..footer.blocks.len() {
                let _ = reader.lines(&footer, block, &mut Vec::new());
            }
            let _ = reader.extras(&footer);
        }
    }
    assert!(accepted > 10, "{accepted}");
}

#[test]
fn a_payload_of_another_seal_is_not_trusted() {
    let (a, b) = (TempDir::new("col-a"), TempDir::new("col-b"));
    let lines = &lines()[..300];
    let meta = sealed(&a.0, 1, lines);
    sealed(&b.0, 1, lines);
    let (seg, other) = (a.0.join(col_name(1)), b.0.join(col_name(1)));
    let intact = fs::read(&seg).unwrap();
    assert_eq!(intact.len() as u64, fs::metadata(&other).unwrap().len());
    fs::copy(&other, &seg).unwrap();
    assert_eq!(meta.trust_for(&seg), MetaTrust::IntegrityMismatch);
    assert!(crate::blocks::Blocks::open(&a.0, 1, None).is_none());
    let report = query_dir_report(&a.0, &everything_spec()).unwrap();
    assert_eq!((report.records.len(), report.unreadable), (300, 1));
    // The same generation number, but under another name.
    fs::write(&seg, &intact).unwrap();
    assert_eq!(meta.trust_for(&seg), MetaTrust::Trusted);
    fs::rename(&seg, a.0.join(col_name(2))).unwrap();
    assert_ne!(meta.trust_for(&a.0.join(col_name(2))), MetaTrust::Trusted);
}

/// Every state that a crash can leave behind has each record once, and the
/// next owner completes the seal.
#[test]
fn recovery_completes_every_interrupted_seal() {
    let lines = &lines()[..500];
    let raw = lines.join("\n") + "\n";
    for step in 0..4 {
        let tmp = TempDir::new(&format!("col-crash{step}"));
        let dir = &tmp.0;
        sealed(dir, 1, lines);
        let (seg, index) = (dir.join(col_name(1)), dir.join(idx_name(1)));
        fs::write(dir.join(active_name(1)), &raw).unwrap();
        let sealed = fs::read(&seg).unwrap();
        match step {
            // While the payload is written.
            0 => {
                fs::write(
                    dir.join(format!(".{}.0123456789abcdef.tmp", col_name(1))),
                    &sealed[..99],
                )
                .unwrap();
                fs::remove_file(&seg).unwrap();
                fs::remove_file(&index).unwrap();
            }
            // Before the index.
            1 => fs::remove_file(&index).unwrap(),
            // While the index is written.
            2 => {
                fs::rename(
                    &index,
                    dir.join(format!(".{}.0123456789abcdef.tmp", idx_name(1))),
                )
                .unwrap();
            }
            // Before the raw file is removed.
            _ => {}
        }
        let count = || {
            let report = query_dir_report(dir, &everything_spec()).unwrap();
            assert_eq!(report.unreadable, 0, "step {step}");
            let ids: BTreeSet<_> = report.records.iter().map(|row| row.id.clone()).collect();
            assert_eq!(ids.len(), report.records.len());
            ids.len()
        };
        assert_eq!(count(), 500, "step {step}");
        let mut store = LogFsStore::open(dir, None).unwrap();
        store.maintain_report(T0, true).unwrap();
        drop(store);
        assert_eq!(count(), 500, "step {step}");
        assert!(!dir.join(active_name(1)).exists(), "step {step}");
        assert_eq!(verify_dir(dir, &compute::fast()).unwrap().damaged, [0; 0]);
        for entry in fs::read_dir(dir).unwrap() {
            let name = entry.unwrap().file_name().into_string().unwrap();
            assert!(!name.contains(".tmp"), "{name}");
        }
    }
}

#[test]
fn raw_is_only_retired_for_an_equal_and_intact_payload() {
    let lines = &lines()[..500];
    let raw = lines.join("\n") + "\n";
    // Damage in a chunk, which trusting the footer would not find.
    let tmp = TempDir::new("col-retire");
    let dir = &tmp.0;
    sealed(dir, 1, lines);
    let seg = dir.join(col_name(1));
    let active = dir.join(active_name(1));
    let mut bytes = fs::read(&seg).unwrap();
    bytes[HEADER + 3] ^= 1;
    fs::write(&seg, &bytes).unwrap();
    fs::write(&active, &raw).unwrap();
    let report = query_dir_report(dir, &everything_spec()).unwrap();
    assert_eq!((report.records.len(), report.unreadable), (500, 1));
    drop(LogFsStore::open(dir, None).unwrap());
    assert!(active.exists());

    // Another text of the same length.
    let tmp = TempDir::new("col-conflict");
    let dir = &tmp.0;
    sealed(dir, 1, lines);
    let active = dir.join(active_name(1));
    fs::write(&active, raw.replace("rec-1", "rec-X")).unwrap();
    drop(LogFsStore::open(dir, None).unwrap());
    assert!(active.exists() && dir.join(col_name(1)).exists());
    assert!(
        query_dir_report(dir, &everything_spec())
            .unwrap()
            .unreadable
            > 0
    );
}

#[test]
fn a_payload_without_an_index_is_kept_and_its_number_reserved() {
    let tmp = TempDir::new("col-indexless");
    let dir = &tmp.0;
    sealed(dir, 7, &lines()[..50]);
    fs::remove_file(dir.join(idx_name(7))).unwrap();
    let mut store = LogFsStore::open(dir, None).unwrap();
    store.write_legacy_row(&rec(1, T0)).unwrap();
    store.rotate_now(T0).unwrap();
    drop(store);
    assert!(dir.join(col_name(7)).exists());
    assert!(dir.join(idx_name(8)).exists(), "the number was used again");
    assert!(
        query_dir_report(dir, &everything_spec())
            .unwrap()
            .unreadable
            > 0
    );
}

/// `VELA_COL_SEGMENTS=<dir> cargo test --release what_segments -- --ignored --nocapture`
#[test]
#[ignore = "describes given segments"]
fn what_segments_hold() {
    let dir = std::env::var("VELA_COL_SEGMENTS").unwrap();
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|ext| ext == "col") {
            let footer = read_footer(&mut File::open(&path).unwrap()).unwrap();
            let size = footer.1.len();
            let footer = Footer::decode(footer).unwrap();
            let mut ids: Vec<_> = footer.defined.iter().map(|d| d.1).collect();
            ids.sort_unstable();
            ids.dedup();
            println!(
                "{path:?}: footer {size} of {}, {} blocks, {} names, {} definitions, {} of {} ids",
                fs::metadata(&path).unwrap().len(),
                footer.blocks.len(),
                footer.names.len(),
                footer.definitions.len(),
                footer.defined.len(),
                ids.len(),
            );
            println!(
                "{:?}",
                footer.names.iter().map(|n| &*n.text).collect::<Vec<_>>()
            );
            for (counted, parts) in &footer.blocks {
                println!(
                    "  {} lines, {} records, {} in columns",
                    parts.lines, counted.records, parts.rows
                );
            }
        }
    }
}

#[test]
fn an_index_is_kept_until_one_of_its_files_changes() {
    let tmp = TempDir::new("cache-hit");
    let dir = &tmp.0;
    sealed(dir, 1, &lines());
    let settle = || std::thread::sleep(std::time::Duration::from_millis(250));
    let open = || {
        let listing = layout::list_for_query(dir, None).unwrap();
        assert_eq!((listing.segments.len(), listing.unreadable), (1, 0));
        listing.segments[0].1.blocks.clone().unwrap()
    };
    settle();
    let first = open();
    assert!(Arc::ptr_eq(&first, &open()));
    for name in [col_name(1), idx_name(1)] {
        // The same bytes in another file.
        let before = open();
        let (file, copy) = (dir.join(name), dir.join("copy"));
        fs::copy(&file, &copy).unwrap();
        fs::rename(&copy, &file).unwrap();
        // This could change again within the same tick of the clock.
        assert!(!Arc::ptr_eq(&before, &open()) && !Arc::ptr_eq(&open(), &open()));
        settle();
        assert!(Arc::ptr_eq(&open(), &open()));
    }
    // Damage in place is seen although the index was kept.
    let path = dir.join(col_name(1));
    let mut bytes = fs::read(&path).unwrap();
    let last = bytes.len() - TRAILER - 6;
    bytes[last] ^= 1;
    fs::write(&path, bytes).unwrap();
    let report = query_dir_report(dir, &everything_spec()).unwrap();
    assert_eq!((report.records.len(), report.unreadable), (0, 1));
}

#[test]
fn an_active_file_that_is_sealed_after_it_was_listed_is_read_as_a_segment() {
    let tmp = TempDir::new("sealed-since");
    let dir = &tmp.0;
    let active = dir.join(active_name(1));
    assert!(layout::sealed_since(&active, None).is_none());
    sealed(dir, 1, &lines());
    assert!(!active.exists());
    let (path, meta) = layout::sealed_since(&active, None).unwrap();
    assert_eq!(path, dir.join(col_name(1)));
    assert!(meta.blocks.is_some());
}

#[test]
fn matching_records_keep_the_positions_they_have_in_the_whole_file() {
    let tmp = TempDir::new("positions");
    let dir = &tmp.0;
    let mut all = lines();
    // Epochs in, before and after blocks that are read, and twice in a row.
    for (at, start) in [
        (8999, 5),
        (7000, 900),
        (4096, 40),
        (4096, 7),
        (30, 1),
        (0, 70),
    ] {
        let epoch = format!("{:032x}", at + start);
        all.insert(
            at,
            format!("{{\"vela_def\":\"epoch\",\"epoch\":\"{epoch}\",\"start_ordinal\":{start}}}"),
        );
    }
    all.insert(5000, "{\"vela_def\":\"future\"}".into());
    for line in all.iter().filter(|line| line.contains("start_ordinal")) {
        let epoch = vela_core::classify(line);
        assert!(matches!(epoch, Some(vela_core::Line::Epoch(..))), "{line}");
    }
    sealed(dir, 1, &all);
    let visit = |spec: Option<&QuerySpec>| {
        let mut seen = Vec::new();
        let issues =
            compute::visit_committed_matching(dir, 0, true, spec, &compute::fast(), |p, r, _| {
                seen.push((
                    (p.generation, p.epoch.clone(), p.last_ordinal),
                    r.trace_id.clone(),
                    r.received_unix_nano,
                ));
            });
        (seen, issues.unwrap())
    };
    let (whole, issues) = visit(None);
    assert_eq!((whole.len(), issues.len()), (9000, 0));
    for at in [0, 3, 29, 30, 4090, 4096, 6999, 7001, 8990, 8999] {
        let id = whole[at].1.clone().unwrap();
        let spec = QuerySpec {
            filter: Some(vela_core::Filter::parse(&format!("trace_id = '{id}'")).unwrap()),
            ..QuerySpec::default()
        };
        let (seen, issues) = visit(Some(&spec));
        assert_eq!(issues.len(), 0);
        let wanted = whole.iter().filter(|r| r.1.as_ref() == Some(&id));
        assert_eq!(seen, wanted.cloned().collect::<Vec<_>>(), "{at}");
    }
    let (seen, _) = visit(Some(&QuerySpec::default()));
    assert_eq!(seen, whole);
}

/// One record, with this severity and body.
fn leveled(i: u64, number: Option<u8>, text: Option<&str>, body: Option<&str>) -> String {
    let record = LogRecord {
        time_unix_nano: Some((T0 + i) * 1_000_000),
        received_unix_nano: (T0 + i) * 1_000_000,
        severity_number: number,
        severity_text: text.map(Into::into),
        body: body.map(|body| json!(body)),
        ..LogRecord::default()
    };
    let mut out = Vec::new();
    assert!(record.write_json(&mut out, 1 << 20));
    String::from_utf8(out).unwrap()
}

/// Bodies are only read where a record that is needed has one, which its level
/// does not tell.
#[test]
fn a_body_is_found_by_its_place_and_others_are_not_read() {
    let plan = json!({"version": 1, "fields": {"m": {"attr": "msg", "type": "string"}},
        "group_by": ["m"], "reduce": {"n": {"op": "count"}}});
    let plan = vela_cel::check(serde_json::from_value(plan).unwrap()).unwrap();
    let errors = QuerySpec {
        min_level: Some(Severity::Error),
        ..QuerySpec::default()
    };
    let scan = |dir: &Path, spec: &QuerySpec| {
        let limits = vela_compute::Limits {
            profile: Some("performance".into()),
            max_threads: Some(1),
            ..Default::default()
        };
        let pace = vela_compute::Pacer::new(limits.resolve().unwrap(), false);
        json!(compute::filtered_scan(dir, &plan, &pace, spec).unwrap())
    };
    for text_error in [false, true] {
        let tmp = TempDir::new(&format!("col-bodies-{text_error}"));
        let dir = &tmp.0;
        let lines: Vec<String> = (0..600)
            .map(|i| match i % 60 {
                0 => leveled(i, Some(17), None, Some("severe")),
                // The text counts only without a number.
                1 => leveled(i, Some(9), Some("ERROR"), Some("plain")),
                2 if text_error => leveled(i, None, Some("ERROR"), Some("named")),
                _ => leveled(i, None, None, Some("plain")),
            })
            .collect();
        sealed(dir, 1, &lines);
        let seg = dir.join(col_name(1));
        let intact = fs::read(&seg).unwrap();
        let answer = scan(dir, &errors);
        assert_eq!(answer["coverage"], "complete");
        let groups = answer["results"].as_array().unwrap().len();
        assert_eq!(groups, 1 + usize::from(text_error), "{answer}");
        let everything = scan(dir, &QuerySpec::default());
        for (part, is_needed) in [(Part::Body, text_error), (Part::SevereBody, true)] {
            let mut bytes = intact.clone();
            bytes[place_of_column(&seg, part).unwrap()].fill(0);
            fs::write(&seg, &bytes).unwrap();
            assert_eq!(scan(dir, &errors) == answer, !is_needed, "{part:?}");
            assert_ne!(scan(dir, &QuerySpec::default()), everything);
            fs::write(&seg, &intact).unwrap();
        }
    }
}

/// The bytes of a segment are the same on every machine.
#[test]
fn golden_segment() {
    let tmp = TempDir::new("col-golden");
    let mut text = lines()[..5000].join("\n") + "\n";
    for i in 0..200 {
        let number = (i % 5 > 0).then_some((i % 25) as u8);
        let body = ["", "GET /a/1 took 5 ms", "failed: \"x\"", "é"][i as usize % 4];
        text += &leveled(i, number, Some("ERROR"), (i % 7 > 0).then_some(body));
        text += "\n";
    }
    fs::create_dir_all(&tmp.0).unwrap();
    let active = tmp.0.join("text");
    fs::write(&active, &text).unwrap();
    let len = text.len() as u64;
    let writer = Writer::new(Target::Memory(Vec::new()), 1, [7; 16], 3).unwrap();
    let mut builder = SummaryBuilder::with_columns(len, writer);
    summarize_prefix(&active, len, &mut builder).unwrap();
    let (_, written) = builder.finish_columns().unwrap();
    let Target::Memory(bytes) = written.target else {
        unreachable!()
    };
    assert_eq!(
        crate::hex(&<sha2::Sha256 as sha2::Digest>::digest(&bytes)),
        "61f0751c76e53651797e5d0ec501ad481570dccfb38b44be70cbae23dcd6f41e"
    );
}

#[test]
fn sparse_counts_and_group_merges_match_the_line_scan() {
    let tmp = TempDir::new("col-sparse-count");
    let mut state = 101_u64;
    for n in 1..=3 {
        let records = rows_lines((0..1500).map(|i| {
            let mut row = rec(i, T0);
            row.fields.clear();
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            let v = state >> 32;
            if !v.is_multiple_of(4) {
                row.fields
                    .insert("num".into(), json!((v % 43).cast_signed() - 20));
                row.fields
                    .insert("tag".into(), json!(format!("item-{}", v % 43)));
            }
            row
        }));
        sealed(&tmp.0, n, &records);
    }
    for (field, ty, value) in [("num", "int", "2"), ("tag", "string", "'item-17'")] {
        for missing in ["unknown", "exclude"] {
            for select in [None, Some(format!("a == {value}"))] {
                let plan = json!({"version": 1, "fields": {"a": {"attr": format!("attributes.{field}"), "type": ty, "missing":missing}},
                    "select": select, "group_by":["a"], "max_groups":13, "reduce": {"n": {"op": "count"}}});
                let plan = vela_cel::check(serde_json::from_value(plan).unwrap()).unwrap();
                let reference = json!(compute::reference_scan(&tmp.0, &plan).unwrap());
                for threads in [1, 4] {
                    let pace = compute::Pacer::new(
                        compute::Limits {
                            profile: Some("performance".into()),
                            max_threads: Some(threads),
                            ..Default::default()
                        }
                        .resolve()
                        .unwrap(),
                        false,
                    );
                    assert_eq!(
                        json!(compute::limited_scan(&tmp.0, &plan, &pace).unwrap()),
                        reference
                    );
                }
            }
        }
    }
}

#[test]
fn a_damaged_identifier_column_reports_the_same_gap_for_equality() {
    let tmp = TempDir::new("col-id-gap");
    let dir = &tmp.0;
    let records = rows_lines((0..4096).map(|i| {
        let mut row = rec(i, T0);
        row.fields.clear();
        row.fields
            .insert("id".into(), json!(format!("id-{i:08x}-abcd")));
        row
    }));
    sealed(dir, 1, &records);
    let scan = |select| {
        let plan = json!({"version": 1, "fields": {"a": {"attr": "attributes.id", "type": "string"}},
            "select": select, "reduce": {"n": {"op": "count"}}});
        let plan = vela_cel::check(serde_json::from_value(plan).unwrap()).unwrap();
        json!(compute::filtered_scan(dir, &plan, &compute::fast(), &QuerySpec::default()).unwrap())
    };
    let eq = "a == 'id-ffffffff-abcd'";
    assert_eq!(scan(eq)["coverage"], "complete");
    let seg = dir.join(col_name(1));
    let mut bytes = fs::read(&seg).unwrap();
    bytes[place_of_column(&seg, Part::Attribute).unwrap()].fill(0);
    fs::write(&seg, bytes).unwrap();
    let answer = scan(eq);
    let other = scan("a != 'id-ffffffff-abcd'");
    assert_ne!(answer["coverage"], "complete");
    assert_eq!(answer["coverage"], other["coverage"]);
    assert_eq!(answer["reasons"], other["reasons"]);
}

#[test]
fn projection_checks_the_columns_that_decide_the_answer() {
    let tmp = TempDir::new("col-projection");
    let dir = &tmp.0;
    let records = rows_lines((0..600).map(|i| {
        let mut row = rec(i, T0);
        row.id = None;
        row.code = None;
        row
    }));
    sealed(dir, 1, &records);
    let agg = AggregateSpec {
        metric_field: Some("latency_ms".into()),
        ..AggregateSpec::default()
    };
    let query = |expr| {
        let filter = Some(vela_core::Filter::parse(expr).unwrap());
        query_dir_report(
            dir,
            &QuerySpec {
                filter,
                ..everything_spec()
            },
        )
        .unwrap()
    };
    let all = "fields.latency_ms >= 10";
    let none = "fields.latency_ms < 10";
    let answer = aggregate_dir(dir, &agg).unwrap();
    assert_eq!(answer.scanned_records, 600);
    assert_eq!(query(all).records.len(), 600);
    let seg = dir.join(col_name(1));
    let intact = fs::read(&seg).unwrap();
    for part in [Part::Body, Part::Attribute] {
        let mut bytes = intact.clone();
        bytes[place_of_column(&seg, part).unwrap()].fill(0);
        fs::write(&seg, &bytes).unwrap();
        let result = aggregate_dir(dir, &agg).unwrap();
        if part == Part::Body {
            assert_eq!(json!(result), json!(answer));
            assert!(!query(none).incomplete());
        } else {
            assert_eq!(result.segments_unreadable, 1);
            assert_eq!(result.matched_records, 0);
            assert!(query(none).incomplete());
        }
        assert!(query(all).incomplete());
        assert_eq!(verify_dir(dir, &compute::fast()).unwrap().damaged.len(), 1);
        fs::write(&seg, &intact).unwrap();
    }
}

/// Reading fewer columns must not turn a missing one into an empty one.
#[test]
fn projection_refuses_bodies_without_their_column() {
    use crate::compute::columns::rows::{Projected, Projection};
    let tmp = TempDir::new("col-no-bodies");
    let dir = &tmp.0;
    let mut records = rows_lines((0..600).map(|i| {
        let mut row = rec(i, T0);
        row.id = None;
        row.code = None;
        row
    }));
    for i in 0..100 {
        records.push(leveled(i, Some(17), Some("ERROR"), Some("failed")));
    }
    sealed(dir, 1, &records);
    let mut blocks = crate::blocks::Blocks::open(dir, 1, None)
        .unwrap()
        .blocks
        .unwrap();
    let mut reader = blocks.open_columns().unwrap();
    let contains = QuerySpec {
        contains: Some("absent".into()),
        ..everything_spec()
    };
    let filter = QuerySpec {
        filter: Some(vela_core::Filter::parse("msg = \"absent\"").unwrap()),
        ..everything_spec()
    };
    for (part, works) in [
        (None, true),
        (Some(Part::SevereBody), false),
        (Some(Part::Body), false),
    ] {
        if let Some(part) = part {
            let blocks = std::sync::Arc::get_mut(&mut blocks).unwrap();
            let footer = std::sync::Arc::get_mut(&mut blocks.columns).unwrap();
            assert!(footer.blocks[0].1.has((part, 0)));
            footer.blocks[0].1.forget(part);
        }
        for spec in [&contains, &filter] {
            let read = Projection::<()>::Query(spec).read(
                &blocks,
                &crate::keys::Current::default(),
                &mut reader,
                0,
                |_| (),
            );
            let read = read.map(|read| matches!(read, Projected::Selected(_)));
            assert_eq!(read.ok(), works.then_some(true), "{part:?}");
        }
    }
}
