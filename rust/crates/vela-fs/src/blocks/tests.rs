use super::*;
use crate::store::{compress, compress_with_delta_budgeted};
use crate::{LogFsStore, QueryReport, query_dir_report, verify_dir};
use serde_json::{Value, json};
use std::fs;
use std::io::Read;
use vela_core::{Definition, Filter};

struct Stream(PathBuf);
impl Drop for Stream {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
impl std::ops::Deref for Stream {
    type Target = Path;
    fn deref(&self) -> &Path {
        &self.0
    }
}

fn line(i: u64) -> String {
    format!(
        r#"{{"received_unix_nano":{},"body":"item{i} word{}","attributes":{{"pad":"{}"}},"res":1}}"#,
        (i + 1) * 1_000_000,
        ["alpha", "beta", "gamma"][(i % 3) as usize],
        "x".repeat(10_000),
    )
}

/// One sealed segment of 3000 records in 5 blocks. Id 1 is redefined in
/// the middle of a block.
fn sealed(tag: &str) -> Stream {
    let dir = std::env::temp_dir().join(format!("vela-blocks-{tag}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    drop(LogFsStore::open(&dir, None).unwrap());
    let mut raw = String::new();
    for i in 0..3000 {
        if i % 1700 == 0 {
            raw += &Definition::service(if i == 0 { "api" } else { "web" }).to_line(1);
            raw += "\n";
        }
        raw += &line(i);
        raw += "\n";
    }
    fs::write(dir.join(layout::active_name(5)), raw).unwrap();
    Stream(dir)
}
fn compressed(tag: &str) -> Stream {
    let dir = sealed(tag);
    assert!(compress(&dir, 5, 3).unwrap());
    dir
}
/// One sealed segment of records with these attributes.
fn with_attributes(tag: &str, attributes: impl IntoIterator<Item = Value>) -> Stream {
    let dir = sealed(tag);
    let mut raw = Definition::service("api").to_line(1) + "\n";
    for (i, attributes) in attributes.into_iter().enumerate() {
        let record = json!({
            "received_unix_nano": (i as u64 + 1) * 1_000_000,
            "body": format!("item{i}"),
            "attributes": attributes,
            "res": 1,
        });
        raw += &record.to_string();
        raw += "\n";
    }
    fs::write(dir.join(layout::active_name(5)), raw).unwrap();
    assert!(compress(&dir, 5, 3).unwrap());
    dir
}
fn equal(key: &str, value: &str) -> QuerySpec {
    QuerySpec {
        field_equals: BTreeMap::from([(key.into(), value.into())]),
        limit: 100_000,
        max_bytes: 1 << 30,
        ..QuerySpec::default()
    }
}
fn filter(text: &str) -> QuerySpec {
    QuerySpec {
        filter: Some(Filter::parse(text).unwrap()),
        limit: 100_000,
        max_bytes: 1 << 30,
        ..QuerySpec::default()
    }
}
/// The number of blocks that `spec` reads.
fn kept(blocks: &Blocks, spec: &QuerySpec) -> usize {
    blocks
        .select(spec, None, &mut false)
        .iter()
        .filter(|&&keep| keep)
        .count()
}
/// The same answer with the index, which has to be used, and with one that
/// cannot be read, so that every block is.
fn same_without_index(dir: &Path, specs: &[QuerySpec]) {
    let index = dir.join(layout::idx_name(5));
    let bytes = fs::read(&index).unwrap();
    assert!(open(dir).is_some());
    let with: Vec<_> = specs
        .iter()
        .map(|spec| query_dir_report(dir, spec).unwrap())
        .collect();
    fs::write(&index, "{}").unwrap();
    for (spec, with) in specs.iter().zip(with) {
        let without = query_dir_report(dir, spec).unwrap();
        assert!(!with.incomplete() && without.unreadable > 0, "{spec:?}");
        assert_eq!(with.records, without.records, "{spec:?}");
    }
    fs::write(&index, bytes).unwrap();
}
/// Damage the columns of block `number`.
fn damage(dir: &Path, number: usize) {
    let path = dir.join(layout::col_name(5));
    let mut bytes = fs::read(&path).unwrap();
    for (at, len) in &crate::col::file::places_of_columns(&path)[number] {
        bytes[at + len / 2] ^= 4;
    }
    fs::write(&path, bytes).unwrap();
}
fn query(dir: &Path, contains: &str) -> QueryReport {
    query_from(dir, contains, 0)
}
fn query_from(dir: &Path, contains: &str, from_ms: u64) -> QueryReport {
    let spec = QuerySpec {
        from_ms: Some(from_ms),
        contains: Some(contains.into()),
        limit: 10_000,
        max_bytes: 1 << 30,
        ..QuerySpec::default()
    };
    query_dir_report(dir, &spec).unwrap()
}
fn open(dir: &Path) -> Option<Arc<Blocks>> {
    Blocks::open(dir, 5, None).map(|meta| meta.blocks.unwrap())
}

#[test]
fn every_block_decodes_alone_with_its_own_definitions() {
    let dir = compressed("alone");
    let blocks = open(&dir).unwrap();
    assert!(blocks.parts.len() > 4, "{}", blocks.parts.len());
    assert!(!blocks.stable);
    let mut seen = 0;
    for number in (0..blocks.parts.len()).rev() {
        let mut reader = blocks.reader().unwrap();
        let text = reader.read(number).unwrap();
        let mut decoder = vela_core::LineDecoder::default();
        let rows: Vec<_> = text
            .definitions
            .into_iter()
            .chain(text.lines.lines())
            .filter_map(|line| decoder.decode(line))
            .collect();
        for row in &rows {
            let service = if row.ts_ms > 1700 { "web" } else { "api" };
            assert_eq!(row.service, service, "{}", row.ts_ms);
        }
        let block = &blocks.parts[number];
        assert_eq!(rows.len() as u64, block.records);
        let counted: u64 = block.counts.iter().map(|count| count.2).sum();
        assert_eq!(counted, block.records);
        seen += rows.len();
    }
    assert_eq!(seen, 3000);
    assert_eq!(query(&dir, "item1700 ").records[0].service, "web");

    // All of them together are the raw generation.
    let mut raw = String::new();
    let path = dir.join(layout::col_name(5));
    let mut text = crate::col::file::unverified_text(&path).unwrap();
    text.read_to_string(&mut raw).unwrap();
    let records: Vec<&str> = raw.lines().filter(|l| !l.contains("vela_def")).collect();
    assert_eq!(records, (0..3000).map(line).collect::<Vec<_>>());
}

#[test]
fn a_search_text_can_start_and_end_within_words() {
    let dir = compressed("words");
    let blocks = open(&dir).unwrap();
    let count = |text: &str| {
        let spec = QuerySpec {
            contains: Some(text.into()),
            ..QuerySpec::default()
        };
        blocks
            .select(&spec, None, &mut false)
            .iter()
            .filter(|&&keep| keep)
            .count()
    };
    for text in ["EM2999", "lph", "ordalpha", "word"] {
        assert!(!query(&dir, text).records.is_empty(), "{text}");
        assert!(count(text) > 0, "{text}");
    }
    assert_eq!(count("epsilon"), 0);
    assert_eq!(count("item2999 word2"), 0);
    assert_eq!(count("7"), blocks.parts.len());
}

#[test]
fn damage_in_one_block_leaves_the_others() {
    let dir = compressed("one");
    // Only the last block reaches this time.
    let last = |dir: &Path| query_from(dir, "item2999 ", 2990);
    let blocks = open(&dir).unwrap();
    damage(&dir, 1);
    let mut reader = blocks.reader().unwrap();
    for number in 0..blocks.parts.len() {
        assert_eq!(reader.read(number).is_ok(), number != 1);
    }
    // Trust does not need the columns, so that the queries find the damage which
    // read it. One that needs only intact blocks is complete.
    assert!(open(&dir).is_some());
    let report = last(&dir);
    assert_eq!((report.records.len(), report.unreadable), (1, 0));
    let all = query(&dir, "word");
    assert_eq!(all.unreadable, 1);
    assert_eq!(all.records.len() as u64, 3000 - blocks.parts[1].records);
    assert_eq!(
        verify_dir(&dir, &crate::compute::fast()).unwrap().damaged,
        [5]
    );
}

#[test]
fn verify_reads_every_frame_and_records_nothing() {
    let dir = compressed("verify");
    let names = |dir: &Path| {
        let mut names: Vec<_> = fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        names.sort();
        names
    };
    let pace = crate::compute::fast();
    // The owner keeps running.
    let owner = LogFsStore::open(&*dir, None).unwrap();
    let before = names(&dir);
    let report = verify_dir(&dir, &pace).unwrap();
    assert_eq!((report.segments, report.damaged.len()), (1, 0));
    let path = dir.join(layout::col_name(5));
    let (chunks, seg) = (crate::col::file::places_of_columns(&path), path.clone());
    assert_eq!(report.bytes, fs::metadata(&path).unwrap().len());
    assert_eq!(names(&dir), before);

    let intact = fs::read(&path).unwrap();
    let rot = |bytes: &[u8]| fs::write(&seg, bytes).unwrap();
    // Damage in any chunk, in the trailer, or a missing trailer.
    let ends = [chunks.first(), chunks.last()].map(|chunks| chunks.unwrap());
    let damages = ends.into_iter().flatten().map(|(at, len)| at + len / 2);
    for at in damages.chain([intact.len() - 3]) {
        let mut bytes = intact.clone();
        bytes[at] ^= 1;
        rot(&bytes);
        assert_eq!(verify_dir(&dir, &pace).unwrap().damaged, [5], "{at}");
    }
    rot(&intact[..intact.len() - crate::col::file::TRAILER]);
    assert_eq!(verify_dir(&dir, &pace).unwrap().damaged, [5]);
    rot(&intact);
    assert_eq!(verify_dir(&dir, &pace).unwrap().damaged, [0; 0]);
    assert_eq!(names(&dir), before);
    drop(owner);
}

/// Two seals of the same records differ only in the id that the trailer has.
#[test]
fn the_seal_trailer_is_skipped_by_decoders() {
    let [one, other] = ["trailer", "trailer-again"].map(compressed);
    let [a, b] = [&one, &other].map(|dir| {
        let path = dir.join(layout::col_name(5));
        let mut text = String::new();
        crate::col::file::unverified_text(&path)
            .unwrap()
            .read_to_string(&mut text)
            .unwrap();
        assert!(text.ends_with(&(line(2999) + "\n")));
        (fs::read(path).unwrap(), text)
    });
    assert_eq!(a.1, b.1);
    assert_eq!(a.0.len(), b.0.len());
    let trailer = a.0.len() - crate::col::file::TRAILER;
    let differs: Vec<_> = (0..a.0.len()).filter(|&at| a.0[at] != b.0[at]).collect();
    assert!(!differs.is_empty());
    let id = trailer + 8..trailer + 24;
    assert!(differs.iter().all(|at| id.contains(at)), "{differs:?}");
}

#[test]
fn value_filters_never_exclude_a_matching_block() {
    let mut state = 7_u64;
    let mut next = |n: u64| {
        state = crate::col::fuse::splitmix64(state);
        state % n
    };
    let attributes: Vec<Value> = (0..5000)
        .map(|i| {
            let tier = ["gold", "silver", "bronze"][next(3) as usize];
            let mut attributes = json!({
                "user.id": format!("u{}", next(400)),
                "tier": tier,
                "n": next(50),
                "obj": {"k": format!("v{}", next(20))},
                "big": format!("b{i}"),
                "pad": "x".repeat(next(10_000) as usize),
            });
            if i % 7 == 0 {
                attributes["rare"] = json!(format!("r{}", i / 7 % 5));
            }
            if i > 4000 {
                // Only the last blocks have this one.
                attributes["late"] = json!("yes");
            }
            attributes
        })
        .collect();
    let dir = with_attributes("never", attributes);
    let blocks = open(&dir).unwrap();
    assert!(blocks.parts.len() > 3, "{}", blocks.parts.len());
    let mut specs = Vec::new();
    for _ in 0..10 {
        let user = format!("u{}", next(500));
        let value = format!("v{}", next(25));
        specs.extend([
            equal("user.id", &user),
            equal("n", &next(60).to_string()),
            equal("big", &format!("b{}", next(6000))),
            equal("rare", &format!("r{}", next(7))),
            equal("obj", &format!(r#"{{"k":"{value}"}}"#)),
            filter(&format!(r#"attributes.obj.k = "{value}""#)),
            filter(&format!(
                r#"attributes["user.id"] in ["{user}", "u{}"]"#,
                next(500)
            )),
            filter(&format!(
                r#"attributes.tier = "gold" and attributes["user.id"] = "{user}""#
            )),
            filter(&format!(
                r#"attributes.rare = "r1" or attributes.rare = "{value}""#
            )),
            filter(&format!(
                r#"attributes.rare = "r1" or attributes.tier = "{value}""#
            )),
            filter(&format!(r#"not attributes["user.id"] = "{user}""#)),
        ]);
    }
    specs.extend([
        equal("late", "yes"),
        equal("late", "no"),
        equal("absent", "x"),
    ]);
    same_without_index(&dir, &specs);
    // And they prune.
    assert!(kept(&blocks, &equal("late", "yes")) < blocks.parts.len());
    assert_eq!(kept(&blocks, &equal("absent", "x")), 0);
    // Filters have false positives.
    let absent: usize = (0..20)
        .map(|i| {
            kept(&blocks, &equal("user.id", &format!("u-absent{i}")))
                + kept(
                    &blocks,
                    &filter(&format!(r#"attributes.obj.k = "none{i}""#)),
                )
        })
        .sum();
    assert!(absent <= 4, "{absent}");
}

#[test]
fn nested_and_typed_values_are_reachable_by_equality() {
    let attributes = (0..2000).map(|i| {
        json!({
            "http": {"route": "/a", "code": 200, "inner": {"deep": "d"}, "x.y": "dotted"},
            "count": 7,
            "flag": true,
            "nothing": null,
            "ratio": 0.5,
            "dotted.key": "x",
            "list": ["a"],
            "span_id": format!("{i:016x}"),
            "pad": format!("{i:0>200}"),
        })
    });
    let dir = with_attributes("nested", attributes);
    let blocks = open(&dir).unwrap();
    let all = blocks.parts.len();
    let found = [
        equal("count", "7"),
        equal("flag", "true"),
        equal("nothing", "null"),
        equal("ratio", "0.5"),
        equal("list", r#"["a"]"#),
        equal("dotted.key", "x"),
        equal(
            "http",
            r#"{"code":200,"inner":{"deep":"d"},"route":"/a","x.y":"dotted"}"#,
        ),
        filter(r#"attributes.http.route = "/a""#),
        filter(r#"attributes.http.inner.deep = "d""#),
        filter(r#"attributes.http.x.y = "dotted""#),
        filter(r#"attributes["dotted.key"] = "x""#),
        filter("attributes.count = 7"),
    ];
    for spec in &found {
        assert_eq!(kept(&blocks, spec), all, "{spec:?}");
        assert_eq!(
            query_dir_report(&*dir, spec).unwrap().records.len(),
            2000,
            "{spec:?}"
        );
    }
    let missing = [
        equal("count", "8"),
        equal("flag", "false"),
        equal("http", "/a"),
        filter(r#"attributes.http.route = "/b""#),
        filter(r#"attributes.http.inner = "d""#),
        filter(r#"attributes["dotted.key"] = "y""#),
    ];
    for spec in &missing {
        assert_eq!(kept(&blocks, spec), 0, "{spec:?}");
    }
    // Span ids are left to their own filter.
    let span = equal("span_id", &format!("{:016x}", 7));
    assert_eq!(kept(&blocks, &equal("span_id", "none")), all);
    assert_eq!(query_dir_report(&*dir, &span).unwrap().records.len(), 1);
    same_without_index(
        &dir,
        &[found.to_vec(), missing.to_vec(), vec![span]].concat(),
    );
}

#[test]
fn keys_over_budget_are_marked_and_never_pruned() {
    // Every record has a value of its own.
    let dir = with_attributes(
        "values",
        (0..9000).map(|i| json!({"id": format!("{i:0>40}"), "small": "s"})),
    );
    let blocks = open(&dir).unwrap();
    let full = |b: &Block| b.records > 1024;
    assert!(blocks.parts.iter().filter(|b| full(b)).count() > 1);
    let keep = blocks.select(&equal("id", "absent"), None, &mut false);
    for (keep, block) in keep.iter().zip(&blocks.parts) {
        assert!(*keep || !full(block));
    }
    assert_eq!(kept(&blocks, &equal("small", "absent")), 0);
    let found = equal("id", &format!("{:0>40}", 1234));
    assert_eq!(query_dir_report(&*dir, &found).unwrap().records.len(), 1);
    same_without_index(&dir, &[found, equal("id", "absent")]);

    // Of many paths with as many values, only some have room.
    let dir = with_attributes(
        "keys",
        (0..300).map(|i| {
            let keys = (0..300).map(|k| (format!("k{k}"), json!(format!("{i}"))));
            Value::Object(keys.collect())
        }),
    );
    let blocks = open(&dir).unwrap();
    for (_, parts) in &blocks.columns.blocks {
        let k99 = blocks.columns.path("k99").unwrap();
        assert!(parts.over_budget.binary_search(&k99).is_ok());
    }
    assert_eq!(kept(&blocks, &equal("k99", "absent")), blocks.parts.len());
    same_without_index(&dir, &[equal("k99", "absent"), equal("k299", "17")]);
}

#[test]
fn value_filters_are_dropped_before_the_index_is_omitted() {
    // Values that compress far better than a filter can keep them.
    let attributes: Vec<Value> = (0..8000)
        .map(|i| {
            let value = |k| json!(format!("{:03}", (i / 4 + k) % 1000));
            let keys = (0..24).map(|k| (format!("k{k}"), value(k)));
            let mut attributes: serde_json::Map<_, _> = keys.collect();
            attributes.insert("few".into(), json!(format!("{}", i % 4)));
            Value::Object(attributes)
        })
        .collect();
    let dir = with_attributes("drop", attributes);
    let blocks = open(&dir).unwrap();
    let columns = &blocks.columns;
    let few = columns.path("few").unwrap();
    let (mut left_out, mut skipped) = (0, 0);
    for key in (0..24).map(|k| format!("k{k}")) {
        let path = columns.path(&key).unwrap();
        let keep = blocks.select(&equal(&key, "absent"), None, &mut false);
        for (keep, (_, parts)) in keep.iter().zip(&columns.blocks) {
            assert!(!parts.over_budget.contains(&few));
            // Paths whose values were left out keep their blocks.
            let is_left_out = parts.over_budget.contains(&path);
            assert!(*keep || !is_left_out);
            left_out += usize::from(is_left_out);
            skipped += usize::from(!keep);
        }
    }
    assert!(left_out > 4 && skipped > 4, "{left_out} {skipped}");
    assert_eq!(kept(&blocks, &equal("few", "missing")), 0);
    same_without_index(
        &dir,
        &[equal("k3", "007"), equal("few", "2"), equal("few", "9")],
    );
}
#[test]
fn no_damage_to_the_index_changes_an_answer_or_panics() {
    let records = (0..3000).map(|i| json!({"pad": format!("{i} of 3000")}));
    let dir = with_attributes("fuzz", records);
    let wanted = query(&dir, "item1234").records;
    assert_eq!(wanted.len(), 1);
    let filters = crate::col::index::KINDS.into_iter().filter_map(|kind| {
        let path = dir.join(layout::col_name(5));
        let held = open(&dir).unwrap().columns.blocks[0].1.holds(kind);
        held.then(|| crate::col::file::place_of_filter(&path, kind))
    });
    let filters: Vec<_> = filters.flat_map(|(at, len)| at..at + len).collect();
    assert!(filters.len() > 1000, "{}", filters.len());
    for (name, places) in [
        (layout::idx_name(5), None),
        (layout::col_name(5), Some(filters)),
    ] {
        let path = dir.join(name);
        let intact = fs::read(&path).unwrap();
        let same = |bytes: &[u8]| {
            fs::write(&path, bytes).unwrap();
            assert_eq!(query(&dir, "item1234").records, wanted);
        };
        let places = places.unwrap_or_else(|| (0..intact.len()).collect());
        for at in places.iter().step_by(places.len() / 150) {
            let mut bytes = intact.clone();
            bytes[*at] = !bytes[*at];
            same(&bytes);
        }
        if path.extension().is_some_and(|end| end == "json") {
            for len in (0..intact.len()).step_by(intact.len() / 40) {
                same(&intact[..len]);
            }
        }
        same(&intact);
        assert_eq!(query(&dir, "item1234").unreadable, 0);
    }
}

#[test]
fn an_index_of_another_payload_is_not_used() {
    let dir = compressed("reused");
    let path = dir.join(layout::idx_name(5));
    let old = fs::read(&path).unwrap();
    for name in [layout::col_name(5), layout::idx_name(5)] {
        fs::remove_file(dir.join(name)).unwrap();
    }
    let raw = format!("{}\n{}\n", Definition::service("api").to_line(1), line(1));
    fs::write(dir.join(layout::active_name(5)), raw).unwrap();
    assert!(compress(&dir, 5, 3).unwrap());
    assert!(open(&dir).is_some());
    fs::write(&path, old).unwrap();
    assert!(open(&dir).is_none());
    assert_eq!(query(&dir, "item1 ").records.len(), 1);
}

#[test]
fn without_room_a_segment_is_sealed_without_an_index() {
    struct Full;
    impl crate::DiskBudgetHook for Full {
        fn try_reserve(&self, _: u64) -> Option<Box<dyn crate::DiskBudgetGuard>> {
            None
        }
        fn begin_mutation(&self, _: u64) -> Option<Box<dyn crate::DiskBudgetGuard>> {
            None
        }
    }
    // Without room on the disk it stays a raw file.
    let dir = sealed("room");
    assert!(!compress_with_delta_budgeted(&dir, 5, 3, Some(&Full)).unwrap());
    assert!(!dir.join(layout::col_name(5)).exists());
    assert_eq!(query(&dir, "word").records.len(), 3000);

    // Without room for all of its paths, a block names none of them.
    let dir = with_attributes(
        "paths",
        (0..300).map(|i| {
            let keys = (0..3).map(|k| (format!("k{}", i * 3 + k), json!("v")));
            Value::Object(keys.collect())
        }),
    );
    let blocks = open(&dir).unwrap();
    for (_, parts) in &blocks.columns.blocks {
        assert!(parts.paths.is_none() && !parts.holds(crate::col::index::Kind::Pair));
    }
    assert_eq!(kept(&blocks, &equal("absent", "v")), blocks.parts.len());
    same_without_index(
        &dir,
        &[equal("k7", "v"), equal("k7", "w"), equal("none", "v")],
    );
}

#[test]
fn span_id_objects_are_indexed_like_other_attributes() {
    let dir = with_attributes(
        "span-object",
        (0..3000).map(|i| {
            let pad = format!("{i:0>200}");
            if i < 1500 {
                json!({"span_id": format!("{i:016x}"), "pad": pad})
            } else {
                json!({"span_id": {"child": format!("c{}", i % 3)}, "pad": pad})
            }
        }),
    );
    let blocks = open(&dir).unwrap();
    let child = filter(r#"attributes.span_id.child = "c1""#);
    assert!(kept(&blocks, &child) > 0);
    assert_eq!(query_dir_report(&*dir, &child).unwrap().records.len(), 500);
    assert_eq!(
        kept(&blocks, &filter(r#"attributes.span_id.child = "none""#)),
        0
    );
    same_without_index(
        &dir,
        &[
            child,
            equal("span_id", r#"{"child":"c2"}"#),
            equal("span_id", &format!("{:016x}", 9)),
        ],
    );
}

#[test]
fn a_block_index_is_used_only_with_a_trusted_segment_index() {
    let dir = compressed("trusted-index");
    let path = dir.join(layout::idx_name(5));
    let intact = fs::read_to_string(&path).unwrap();
    assert!(open(&dir).is_some());
    let tail = &intact[intact.find("\"seal\"").unwrap()..];
    let record_count = format!("\"record_count\": {}", 3000);
    assert!(intact.contains(&record_count), "{intact}");
    for damaged in [
        // An earlier field that the checksum covers.
        intact.replace(&record_count, "\"record_count\": 2999"),
        // Not an index at all, with the right end.
        format!("{{\"version\": 9,\n  {tail}"),
        format!("garbage {tail}"),
    ] {
        fs::write(&path, &damaged).unwrap();
        assert!(open(&dir).is_none(), "{damaged}");
        let report = query(&dir, "item1234 ");
        assert_eq!(report.records.len(), 1);
    }
    fs::write(&path, &intact).unwrap();
    assert!(open(&dir).is_some());
}

/// Wants every block when it is selected, and none once it was read.
#[derive(Default)]
struct Late(std::collections::HashSet<*const Block>);
impl crate::scan::Visit<()> for Late {
    fn select(
        &mut self,
        blocks: &Blocks,
        _: &crate::keys::Current,
        _: &vela_compute::Pacer,
        _: &mut bool,
    ) -> Vec<usize> {
        (0..blocks.parts.len()).rev().collect()
    }
    fn wants(&mut self, block: &Block) -> bool {
        self.0.insert(std::ptr::from_ref(block))
    }
    fn accept(&mut self, _: (u8, u64), _: u64, (): ()) -> std::ops::ControlFlow<()> {
        std::ops::ControlFlow::Continue(())
    }
}

fn scan_with(listing: layout::Listing, visitor: &mut Late) -> usize {
    let files = crate::scan::newest_first(listing);
    let pace = crate::compute::fast();
    crate::scan::scan(&files, None, &pace, |_| Some(()), visitor).unreadable
}

#[test]
fn damage_in_a_block_that_was_read_is_reported_even_when_not_needed() {
    let dir = compressed("late");
    let listing = || layout::list_for_query(&dir, None).unwrap();
    assert_eq!(scan_with(listing(), &mut Late::default()), 0);
    damage(&dir, 1);
    assert!(open(&dir).is_some());
    assert_eq!(scan_with(listing(), &mut Late::default()), 1);
}

#[test]
fn a_segment_sealed_during_a_scan_is_read_through_its_index() {
    let dir = sealed("race");
    let path = dir.join(layout::col_name(5));
    let raw = fs::read(dir.join(layout::active_name(5))).unwrap();
    // Listed as an active file, which is sealed before it is read.
    let listing = layout::list_for_query(&dir, None).unwrap();
    assert_eq!(listing.actives.len(), 1);
    assert!(compress(&dir, 5, 3).unwrap());
    assert_eq!(scan_with(listing, &mut Late::default()), 0);

    // The same with a replacement whose seal does not match its index.
    for name in [layout::col_name(5), layout::idx_name(5)] {
        fs::remove_file(dir.join(name)).unwrap();
    }
    fs::write(dir.join(layout::active_name(5)), &raw).unwrap();
    let listing = layout::list_for_query(&dir, None).unwrap();
    assert_eq!(listing.actives.len(), 1);
    assert!(compress(&dir, 5, 3).unwrap());
    let mut bytes = fs::read(&path).unwrap();
    let at = bytes.len() - 30;
    bytes[at] ^= 1;
    fs::write(&path, &bytes).unwrap();
    assert_eq!(scan_with(listing, &mut Late::default()), 1);
}

#[test]
fn a_selection_reads_filters_at_its_pace() {
    let dir = with_attributes(
        "sections",
        (0..3000).map(|i| {
            let mut attributes =
                json!({"a": format!("{}", i % 7), "b": "x", "pad": format!("{i:0>200}")});
            for k in 0..20 {
                attributes[format!("k{k}")] = json!(format!("{}", (i + k) % 31));
            }
            attributes
        }),
    );
    let blocks = open(&dir).unwrap();
    // Reading one is charged to the pace of the query.
    let path = dir.join(layout::col_name(5));
    let len = crate::col::file::place_of_filter(&path, crate::col::index::Kind::Pair).1 as u64;
    let limits = vela_compute::Limits {
        profile: Some("performance".into()),
        max_read_bytes_per_sec: Some(vela_compute::Size::Bytes(len * 4)),
        ..Default::default()
    };
    let pace = vela_compute::Pacer::new(limits.resolve().unwrap(), false);
    let spec = equal("a", "3");
    blocks.select(&spec, Some(&pace), &mut false);
    assert!(pace.throttled_ms() >= 100, "{}", pace.throttled_ms());

    // Past its deadline, a selection reads nothing and keeps every block.
    let limits = vela_compute::Limits {
        profile: Some("performance".into()),
        max_wall_ms: Some(1),
        ..Default::default()
    };
    let pace = vela_compute::Pacer::new(limits.resolve().unwrap(), false);
    std::thread::sleep(std::time::Duration::from_millis(5));
    assert!(pace.expired());
    let spent = pace.throttled_ms();
    let spec = equal("a", "absent");
    let keep = blocks.select(&spec, Some(&pace), &mut false);
    assert_eq!(pace.throttled_ms(), spent);
    assert!(keep.iter().all(|&keep| keep));
}

#[test]
fn verify_counts_records_as_sealing_does() {
    let dir = std::env::temp_dir().join(format!("vela-blocks-blank-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    drop(LogFsStore::open(&dir, None).unwrap());
    let dir = Stream(dir);
    let mut raw = Definition::service("api").to_line(1) + "\r\n";
    for i in 0..10 {
        raw += &line(i);
        raw += ["\n", "\r\n", "\n \t\n", "\n\r\n", "\n\n"][i as usize % 5];
    }
    fs::write(dir.join(layout::active_name(5)), raw).unwrap();
    assert!(compress(&dir, 5, 3).unwrap());
    let meta = layout::read_meta(&dir.join(layout::idx_name(5))).unwrap();
    assert_eq!(meta.record_count, 10);
    let report = verify_dir(&dir, &crate::compute::fast()).unwrap();
    assert_eq!((report.segments, report.damaged), (1, vec![]));
}

#[test]
fn verify_reports_half_segments_without_a_raw_copy() {
    let dir = compressed("orphans");
    let pace = crate::compute::fast();
    let [payload, index, raw] = [
        layout::col_name(5),
        layout::idx_name(5),
        layout::active_name(5),
    ]
    .map(|name| dir.join(name));
    let (intact, meta) = (fs::read(&payload).unwrap(), fs::read(&index).unwrap());
    let found = || {
        let report = verify_dir(&dir, &pace).unwrap();
        (report.segments, report.damaged, report.orphans)
    };
    assert_eq!(found(), (1, vec![], vec![]));

    // Only a payload, or only an index.
    fs::remove_file(&index).unwrap();
    assert_eq!(found(), (0, vec![], vec![5]));
    fs::write(&index, &meta).unwrap();
    fs::remove_file(&payload).unwrap();
    assert_eq!(found(), (0, vec![], vec![5]));

    // A raw copy still covers the generation, as while it is sealed.
    fs::write(&raw, line(0) + "\n").unwrap();
    assert_eq!(found(), (0, vec![], vec![]));
    fs::write(&payload, &intact).unwrap();
    fs::remove_file(&index).unwrap();
    assert_eq!(found(), (0, vec![], vec![]));
}
