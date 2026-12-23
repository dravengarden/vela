//! All readers agree on which records with a `vela.key` are current, whatever
//! happens to the files of the stream.

use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use vela_core::{Definition, LocalSink, LogRecord, QuerySpec, Severity};
use vela_fs::{AggregateSpec, LogFsStore, Policy, compute};

const T0: u64 = 1_700_000_000_000;
/// The span of the times of records, and how long they are kept.
const SPAN: u64 = 100_000;

struct Random(u64);
impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn one_in(&mut self, n: u64) -> bool {
        self.below(n) == 0
    }
}

#[derive(Debug, Clone)]
struct Record {
    id: u64,
    key: Option<u64>,
    ts_ms: u64,
    received: u64,
    family: u64,
    error: bool,
}

/// The current ones of `records`, received up to `fence`: the last of each key.
fn current(records: &[Record], fence: u64) -> Vec<&Record> {
    let mut last = BTreeMap::new();
    let seen = records.iter().filter(|r| r.received <= fence);
    for record in seen.clone() {
        if let Some(key) = record.key {
            last.insert(key, record.id);
        }
    }
    seen.filter(|r| r.key.is_none_or(|key| last[&key] == r.id))
        .collect()
}

type Pass<'a> = &'a dyn Fn(&Record) -> bool;

struct World {
    root: PathBuf,
    store: Option<LogFsStore>,
    policy: Policy,
    random: Random,
    /// The records of each generation.
    model: BTreeMap<u64, Vec<Record>>,
    next: u64,
    clock: u64,
    definition: Arc<Definition>,
    /// A segment that cannot be read, which is never removed.
    damaged: Option<u64>,
}
impl Drop for World {
    fn drop(&mut self) {
        self.store = None;
        let _ = fs::remove_dir_all(&self.root);
    }
}

/// An answer, or `None` for an error, of which only damage can be the reason.
fn answered<T, E: std::fmt::Display>(result: Result<T, E>, damage: bool) -> Option<T> {
    match result {
        Ok(answer) => Some(answer),
        Err(err) => {
            assert!(damage, "{err}");
            None
        }
    }
}

impl World {
    fn new(seed: u64, keep: bool) -> Self {
        let name = format!("vela-keys-{seed}-{keep}-{}", std::process::id());
        let root = std::env::temp_dir().join(name);
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(root.join("logs/facts")).unwrap();
        let small = !keep && seed.is_multiple_of(2);
        let mut world = Self {
            root,
            store: None,
            policy: Policy {
                retain_seconds: if keep { 0 } else { SPAN / 1000 },
                rotate_seconds: SPAN / 1000,
                segment_bytes: if small { 32 << 10 } else { 8 << 20 },
                max_bytes: if small { 64 << 10 } else { 64 << 20 },
                zstd_level: 1,
                seal_idle_seconds: 0,
                sync_interval_ms: 0,
                keep,
            },
            random: Random(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1),
            model: BTreeMap::new(),
            next: 0,
            clock: 1_000,
            definition: Arc::new(Definition::service("facts")),
            damaged: None,
        };
        world.reopen();
        world
    }
    fn dir(&self) -> PathBuf {
        self.root.join("logs/facts")
    }
    fn reopen(&mut self) {
        self.store = None;
        self.store = Some(LogFsStore::open(self.dir(), Some(self.policy.clone())).unwrap());
    }
    fn store(&mut self) -> &mut LogFsStore {
        self.store.as_mut().unwrap()
    }
    /// The generations that have a file of this form.
    fn generations(&self, start: &str, end: &str) -> BTreeSet<u64> {
        let names = fs::read_dir(self.dir()).unwrap();
        let names = names.map(|entry| entry.unwrap().file_name().into_string().unwrap());
        names
            .filter_map(|name| name.strip_prefix(start)?.strip_suffix(end)?.parse().ok())
            .collect()
    }

    fn write(&mut self) {
        let many = if self.random.one_in(12) { 2_500 } else { 30 };
        let keys = if many > 30 { 1_500 } else { 40 };
        for _ in 0..=self.random.below(many) {
            self.clock += self.random.below(3);
            if self.random.one_in(4_000) {
                // Another writer with another clock.
                self.clock = self.clock.saturating_sub(200);
            }
            let record = Record {
                id: self.next,
                key: (!self.random.one_in(5)).then(|| self.random.below(keys)),
                ts_ms: T0 + self.next + self.random.below(SPAN),
                received: self.clock,
                family: self.random.below(3),
                error: self.random.one_in(4),
            };
            self.next += 1;
            let mut attributes = json!({
                "family": format!("f{}", record.family),
                "id": record.id,
            });
            if let Some(key) = record.key {
                attributes["vela.key"] = json!(format!("key-{key}"));
            }
            if record.key.is_none() && self.random.one_in(3) {
                // These are no keys.
                attributes["vela.key"] =
                    [json!(7), json!("")][self.random.below(2) as usize].take();
            }
            let Value::Object(attributes) = attributes else {
                unreachable!()
            };
            let line = LogRecord {
                time_unix_nano: Some(record.ts_ms * 1_000_000),
                received_unix_nano: record.received,
                severity_number: Some(if record.error { 17 } else { 9 }),
                body: Some(json!(format!("record {}", record.id))),
                attributes,
                ..LogRecord::default()
            };
            let definition = self.definition.clone();
            self.store().write(&line, Some(&definition)).unwrap();
            self.store().flush().unwrap();
            let n = *self.generations("active-", ".jsonl").last().unwrap();
            self.model.entry(n).or_default().push(record);
        }
    }

    fn there(&self) -> BTreeSet<u64> {
        let mut there = self.generations("active-", ".jsonl");
        there.extend(self.generations("seg-", ".col"));
        there
    }

    /// What is left of the model. Generations have to go in their order.
    fn left(&mut self) -> Vec<Record> {
        let there = self.there();
        let gone = |n: &u64| !there.contains(n);
        let mut others = there.iter().filter(|&&n| Some(n) != self.damaged);
        let first = others.next().copied().unwrap_or(u64::MAX);
        assert!(self.model.keys().filter(|n| gone(n)).all(|&n| n < first));
        self.model.retain(|n, _| there.contains(n));
        self.model.values().flatten().cloned().collect()
    }

    /// Does something to the files in `keys/`, of which nothing may be noticed.
    fn spoil_keys(&mut self, old: &Path) {
        let dir = self.dir().join("keys");
        let Ok(entries) = fs::read_dir(&dir) else {
            return;
        };
        let mut files: Vec<_> = entries.map(|entry| entry.unwrap().path()).collect();
        files.sort();
        if files.is_empty() {
            return;
        }
        let file = files[self.random.below(files.len() as u64) as usize].clone();
        match self.random.below(6) {
            0 => fs::remove_file(file).unwrap(),
            1 => fs::remove_dir_all(dir).unwrap(),
            2 => {
                let mut bytes = fs::read(&file).unwrap();
                let at = self.random.below(bytes.len() as u64) as usize;
                bytes[at] ^= 1 << self.random.below(8);
                fs::write(file, bytes).unwrap();
            }
            3 => {
                let bytes = fs::read(&file).unwrap();
                let len = self.random.below(bytes.len() as u64) as usize;
                fs::write(file, &bytes[..len]).unwrap();
            }
            4 => {
                let state = json!({ "version": 99, "next": 1, "files": [] });
                fs::write(dir.join("keys.json"), state.to_string()).unwrap();
            }
            _ if old.exists() => {
                fs::remove_dir_all(&dir).unwrap();
                copy(old, &dir);
            }
            _ => copy(&dir, old),
        }
    }

    /// Damages a segment while `then` runs, if there is one.
    fn with_damage(&mut self, then: impl FnOnce(&mut Self)) {
        let sealed: Vec<_> = self.generations("seg-", ".col").into_iter().collect();
        if sealed.is_empty() {
            return;
        }
        let n = sealed[self.random.below(sealed.len() as u64) as usize];
        let end = if self.random.one_in(4) {
            "idx.json"
        } else {
            "col"
        };
        let file = self.dir().join(format!("seg-{n:020}.{end}"));
        let intact = fs::read(&file).unwrap();
        let mut bytes = intact.clone();
        let at = self.random.below(bytes.len() as u64) as usize;
        bytes[at] ^= 1 << self.random.below(8);
        fs::write(&file, bytes).unwrap();
        let later: Vec<u64> = self.there().range(n + 1..).copied().collect();
        self.damaged = Some(n);
        then(self);
        self.damaged = None;
        // Once later ones are gone, its records may not come back.
        let there = self.there();
        if later.iter().any(|n| !there.contains(n)) {
            self.store = None;
            for end in ["idx.json", "col"] {
                let _ = fs::remove_file(self.dir().join(format!("seg-{n:020}.{end}")));
            }
            self.reopen();
        } else if file.exists() {
            fs::write(&file, intact).unwrap();
        }
    }

    /// Compares every reader with the model. With `damage`, one that says that
    /// something is missing may have less.
    fn check(&mut self, damage: bool) {
        let dir = self.dir();
        let all = self.left();
        let now = current(&all, u64::MAX);
        // Retention is no concern of keys.
        let complete = |reasons: &[String]| {
            let known = |reason: &String| reason.contains("pruned") || reason.contains("retention");
            reasons.iter().all(known)
        };
        let same = |what: &str, got: Vec<u64>, want: Vec<u64>, reasons: &[String]| {
            let (got_set, want): (BTreeSet<_>, BTreeSet<_>) =
                (got.iter().copied().collect(), want.into_iter().collect());
            assert_eq!(got.len(), got_set.len(), "{what} repeats records");
            let more: Vec<_> = got_set.difference(&want).collect();
            assert!(more.is_empty(), "{what} has {more:?} {reasons:?} {damage}");
            if complete(reasons) {
                let less: Vec<_> = want.difference(&got_set).collect();
                assert!(less.is_empty(), "{what} hides {less:?}");
            } else {
                assert!(damage, "{what}: {reasons:?}");
            }
        };
        let ids = |records: &[&Record], pass: &dyn Fn(&Record) -> bool| -> Vec<u64> {
            let records = records.iter().filter(|r| pass(r));
            records.map(|r| r.id).collect()
        };

        let from = T0 + self.random.below(SPAN);
        let window = from..=from + self.random.below(SPAN);
        let family = self.random.below(3);
        let any = QuerySpec {
            limit: usize::MAX >> 8,
            max_bytes: usize::MAX >> 8,
            ..QuerySpec::default()
        };
        let mut errors = any.clone();
        errors.min_level = Some(Severity::Error);
        let mut in_time = any.clone();
        (in_time.from_ms, in_time.to_ms) = (Some(*window.start()), Some(*window.end()));
        let mut equal = any.clone();
        (equal.field_equals).insert("family".into(), format!("f{family}"));
        let is_error = |r: &Record| r.error;
        let in_window = |r: &Record| window.contains(&r.ts_ms);
        let in_family = |r: &Record| r.family == family;
        let specs: [(&QuerySpec, Pass<'_>); 4] = [
            (&any, &|_| true),
            (&errors, &is_error),
            (&in_time, &in_window),
            (&equal, &in_family),
        ];
        let pace = vela_fs::interactive();
        for (at, (spec, pass)) in specs.iter().enumerate() {
            let Some(report) = answered(vela_fs::query_dir_paced(&dir, spec, &pace), damage) else {
                continue;
            };
            let got = report
                .records
                .iter()
                .map(|r| r.fields["id"].as_u64().unwrap());
            let what = format!("query {at}");
            same(&what, got.collect(), ids(&now, pass), &report.reasons());
        }

        // The records themselves, as of some times.
        let mut fences = vec![None, Some(0)];
        for _ in 0..3 {
            fences.push(Some(self.random.below(self.clock + 2)));
        }
        for fence in fences {
            for (spec, pass) in [None, Some(&specs[2]), Some(&specs[3])]
                .map(|all| all.map_or((None, specs[0].1), |(spec, pass)| (Some(*spec), *pass)))
            {
                let mut got = Vec::new();
                let reasons = answered(
                    compute::visit_committed_stream(&dir, 0, false, spec, fence, true, &pace, {
                        |_, record, _| {
                            let row = record.clone().into_row(None);
                            if fence.is_none_or(|fence| record.received_unix_nano <= fence)
                                && spec.is_none_or(|spec| spec.matches(&row))
                            {
                                got.push(record.attributes["id"].as_u64().unwrap());
                            }
                            ControlFlow::Continue(())
                        }
                    }),
                    damage,
                );
                let Some(reasons) = reasons else { continue };
                let seen = current(&all, fence.unwrap_or(u64::MAX));
                same(
                    &format!("records as of {fence:?}"),
                    got,
                    ids(&seen, pass),
                    &reasons,
                );
            }
        }

        // Counts by family, of a plan, an aggregation and SQL.
        let counts = |pass: &dyn Fn(&Record) -> bool| {
            let mut counts = BTreeMap::new();
            for record in now.iter().filter(|r| pass(r)) {
                *counts.entry(format!("f{}", record.family)).or_insert(0) += 1;
            }
            counts
        };
        let equal = |what: &str, got: BTreeMap<String, u64>, want, reasons: &[String]| {
            if complete(reasons) {
                assert_eq!(got, want, "{what}");
            } else {
                assert!(damage, "{what}: {reasons:?}");
                // Without a family are those whose names of fields are damaged.
                for (family, n) in got.iter().filter(|(family, _)| *family != "-") {
                    assert!(
                        want.get(family).is_some_and(|most| n <= most),
                        "{what}: {got:?} {want:?} {reasons:?}"
                    );
                }
            }
        };
        let plan = json!({ "version": 1, "group_by": ["f"],
            "fields": { "f": { "attr": "attributes.family", "type": "string" } },
            "reduce": { "n": { "op": "count" } } });
        let plan = vela_cel::check(serde_json::from_value(plan).unwrap()).unwrap();
        for (at, (spec, pass)) in specs.iter().enumerate() {
            let Some(out) = answered(compute::filtered_scan(&dir, &plan, &pace, spec), damage)
            else {
                continue;
            };
            let got = out.results.iter().filter_map(|r| {
                let r = json!(r);
                let n = r["values"]["n"]["value"].as_u64()?;
                Some((r["key"][0].as_str()?.to_owned(), n))
            });
            equal(
                &format!("plan {at}"),
                got.collect(),
                counts(pass),
                &out.reasons,
            );

            let spec = AggregateSpec {
                filter: (*spec).clone(),
                group_by: vec!["family".into()],
                bucket_ms: None,
                metric_field: None,
                top: 50,
            };
            let Some(out) = answered(vela_fs::aggregate_dir(&dir, &spec), damage) else {
                continue;
            };
            let groups = out.groups.iter();
            let got = groups.map(|g| (g.key["family"].clone(), g.count));
            equal(
                &format!("aggregation {at}"),
                got.collect(),
                counts(pass),
                &out.reasons,
            );
        }
        // Counts alone, which need no record.
        let count = json!({ "version": 1, "reduce": { "n": { "op": "count" } } });
        let count = vela_cel::check(serde_json::from_value(count).unwrap()).unwrap();
        if let Some(out) = answered(compute::filtered_scan(&dir, &count, &pace, &any), damage) {
            let got = json!(out)["results"][0]["values"]["n"]["value"].as_u64();
            let got = got.unwrap_or(0) as usize;
            assert!(got <= now.len() && (got == now.len() || !complete(&out.reasons)));
        }

        let sql = |text: String| {
            let request = vela_sql::SqlRequest {
                sql: text,
                data_dir: Some(self.root.clone()),
                log_dirs: Vec::new(),
                trace_dirs: Vec::new(),
                from_ms: None,
                to_ms: None,
                max_rows: 100_000,
                max_bytes: 64 << 20,
                deadline: std::time::Duration::from_mins(1),
                encoding: vela_core::protocol::OutputEncoding::Objects,
                force_redact: false,
                pace: vela_fs::interactive(),
            };
            answered(vela_sql::execute_sql(request), damage)
        };
        let conditions: [(String, Pass<'_>); 4] = [
            ("true".into(), &|_| true),
            (
                format!("ts_ms BETWEEN {} AND {}", window.start(), window.end()),
                &in_window,
            ),
            (format!("attributes ->> 'family' = 'f{family}'"), &in_family),
            ("body LIKE 'record 1%'".into(), &|r| {
                r.id.to_string().starts_with('1')
            }),
        ];
        for (condition, pass) in conditions {
            let family = "attributes ->> 'family'";
            let Some(out) = sql(format!(
                "SELECT {family} AS f, COUNT(*) AS n FROM logs WHERE {condition} GROUP BY 1"
            )) else {
                continue;
            };
            let got = out.rows.iter().map(|row| {
                let family = row["f"].as_str().unwrap().to_owned();
                (family, row["n"].as_u64().unwrap())
            });
            equal(&condition, got.collect(), counts(pass), &out.reasons);
        }
        let Some(out) = sql("SELECT body FROM logs".into()) else {
            return;
        };
        let id = |row: &Value| row["body"].as_str()?.strip_prefix("record ")?.parse().ok();
        let got = out.rows.iter().map(|row| id(row).unwrap()).collect();
        same("SQL", got, ids(&now, &|_| true), &out.reasons);
    }

    fn step(&mut self, old: &Path) {
        let now = T0 + self.next + self.random.below(SPAN / 2);
        match self.random.below(16) {
            0..=5 => self.write(),
            // Seals, keeps `keys/` and removes what is too old.
            6..=8 => drop(self.store().maintain_report(now, true).unwrap()),
            // Only seals.
            9..=10 => drop(self.store().rotate_now(now).unwrap()),
            11 => self.reopen(),
            12 | 13 => self.spoil_keys(old),
            14 => self.with_damage(|world| {
                world.check(true);
                match world.random.below(3) {
                    0 => return,
                    1 => world.reopen(),
                    _ => {}
                }
                let _ = world.store().maintain_report(now, true);
                world.check(true);
            }),
            _ => {
                // As the server frees space.
                self.store = None;
                let dir = self.dir();
                if let Ok(Some((_, _, name))) = vela_fs::oldest_evictable_segment_dir(&dir) {
                    vela_fs::evict_oldest_segment_locked(&dir, &name).unwrap();
                }
                self.reopen();
            }
        }
    }
}

fn copy(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        fs::copy(entry.path(), to.join(entry.file_name())).unwrap();
    }
}

#[test]
fn every_reader_finds_the_current_records() {
    let seeds = std::env::var("VELA_KEYS_SEEDS").ok();
    let (from, to) = seeds
        .as_deref()
        .and_then(|seeds| seeds.split_once('-'))
        .map_or((1, 8), |(from, to)| {
            (from.parse().unwrap(), to.parse().unwrap())
        });
    std::thread::scope(|scope| {
        for lane in 0..4 {
            scope.spawn(move || {
                for seed in (from..=to).filter(|seed| seed % 4 == lane) {
                    let mut world = World::new(seed, seed % 3 == 0);
                    let old = world.root.join("old-keys");
                    for step in 0..40 {
                        let run = std::panic::AssertUnwindSafe(|| {
                            world.step(&old);
                            world.check(false);
                        });
                        if let Err(err) = std::panic::catch_unwind(run) {
                            eprintln!("seed {seed}, step {step}");
                            std::panic::resume_unwind(err);
                        }
                    }
                }
            });
        }
    });
}
