use super::build::{Keeper, Owner, open};
use super::run::{Covered, Superseded, merge, prefix, write};
use super::*;
use crate::fs_security::EvidenceAccess;
use crate::{LogFsStore, raw, store};
use serde_json::json;
use std::collections::BTreeSet;
use std::fs;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use vela_core::LogRecord;

struct Stream(PathBuf);
impl Drop for Stream {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// The key of a record, and when it was received.
type One = (Option<String>, u64);

fn text(records: &[One], first: u64) -> String {
    let lines = (first..).zip(records).map(|(id, (key, received))| {
        let mut attributes = json!({ "id": id });
        if let Some(key) = key {
            attributes[VELA_KEY_ATTR] = json!(key);
        }
        let record = LogRecord {
            time_unix_nano: Some(1_700_000_000_000_000_000 + id),
            received_unix_nano: *received,
            body: Some(json!("fact")),
            attributes: serde_json::from_value(attributes).unwrap(),
            ..LogRecord::default()
        };
        serde_json::to_string(&record).unwrap() + "\n"
    });
    lines.collect()
}

#[expect(clippy::unnecessary_wraps)]
fn key(n: u64) -> Option<String> {
    Some(format!("key-{n}"))
}

impl Stream {
    fn new(tag: &str) -> Self {
        let name = format!("vela-keys-{tag}-{}", std::process::id());
        let dir = std::env::temp_dir().join(name);
        let _ = fs::remove_dir_all(&dir);
        drop(LogFsStore::open(&dir, None).unwrap());
        Self(dir)
    }
    /// Seals generation `n`, whose records have their ids from `n * 1000` on.
    fn seal(&self, n: u64, records: &[One]) {
        let raw = self.0.join(layout::active_name(n));
        fs::write(raw, text(records, n * 1000)).unwrap();
        assert!(store::compress(&self.0, n, 1).unwrap());
    }
    fn maintain(&self, keeper: &mut Keeper) -> Result<(), FsError> {
        let owner = Owner {
            access: EvidenceAccess::Private,
            budget: None,
            stop: &|| false,
        };
        keeper.maintain(&self.0, &owner)
    }
    /// The ids of the current records, and what is missing.
    fn current(&self, as_of: Option<u64>) -> (BTreeSet<u64>, Vec<String>) {
        self.read(as_of).unwrap()
    }
    fn read(&self, as_of: Option<u64>) -> Result<(BTreeSet<u64>, Vec<String>), FsError> {
        let mut ids = BTreeSet::new();
        let pace = crate::interactive();
        let reasons = compute::visit_committed_stream(
            &self.0,
            0,
            false,
            None,
            as_of,
            true,
            &pace,
            |_, record, _| {
                if as_of.is_none_or(|as_of| record.received_unix_nano <= as_of) {
                    assert!(ids.insert(record.attributes["id"].as_u64().unwrap()));
                }
                std::ops::ControlFlow::Continue(())
            },
        );
        Ok((ids, reasons?))
    }
    /// The generations whose keys a query need not read.
    fn covered(&self) -> Vec<u64> {
        let pace = crate::interactive();
        let files = scan::files(layout::list_for_query(&self.0, Some(&pace)).unwrap());
        let keyed: Vec<usize> = (0..files.len()).collect();
        let covering = Covering::of(&self.0, &files, &keyed, &pace);
        covering.files.into_keys().collect()
    }
    fn files(&self) -> BTreeSet<String> {
        let Ok(entries) = fs::read_dir(self.0.join(build::DIR)) else {
            return BTreeSet::new();
        };
        let names = entries.map(|entry| entry.unwrap().file_name().into_string().unwrap());
        names.collect()
    }
}

/// The current records of `all`, by id.
fn expected(all: &[(u64, Vec<One>)], as_of: u64) -> BTreeSet<u64> {
    let mut last = BTreeMap::new();
    let mut ids = BTreeSet::new();
    for (n, records) in all {
        for (id, (key, received)) in (n * 1000..).zip(records) {
            if *received > as_of {
                continue;
            }
            ids.insert(id);
            if let Some(key) = key
                && let Some(old) = last.insert(key.clone(), id)
            {
                ids.remove(&old);
            }
        }
    }
    ids
}

/// Some generations with many repeated keys.
fn some(generations: std::ops::Range<u64>) -> Vec<(u64, Vec<One>)> {
    let records = |n: u64| {
        let one = |at: u64| {
            let id = n * 40 + at;
            let keyed = !at.is_multiple_of(7);
            (key(id * 31 % 97).filter(|_| keyed), id + 1)
        };
        (0..40).map(one).collect()
    };
    generations.map(|n| (n, records(n))).collect()
}

/// Compares the current records at some times.
fn check(stream: &Stream, all: &[(u64, Vec<One>)]) {
    for as_of in [None, Some(0), Some(100), Some(200)] {
        let (ids, reasons) = stream.current(as_of);
        assert!(reasons.is_empty(), "{reasons:?}");
        assert_eq!(ids, expected(all, as_of.unwrap_or(u64::MAX)));
    }
}

/// Seals generations one after the other and removes one. `interrupt` makes
/// something go wrong each time the keys are kept up to date. Returns whether it
/// did.
fn interrupted(interrupt: impl Fn()) -> bool {
    let stream = Stream::new("interrupted");
    let mut keeper = Keeper::default();
    let mut all = Vec::new();
    let mut any = false;
    for (n, records) in some(1..10) {
        stream.seal(n, &records);
        all.push((n, records));
        if n == 5 {
            for name in [layout::idx_name(1), layout::col_name(1)] {
                fs::remove_file(stream.0.join(name)).unwrap();
            }
            all.remove(0);
        }
        interrupt();
        let run = catch_unwind(AssertUnwindSafe(|| stream.maintain(&mut keeper)));
        raw::interrupt(0, "");
        check(&stream, &all);
        let failed = !matches!(run, Ok(Ok(())));
        any |= failed;
        if run.is_err() {
            keeper = Keeper::default();
        }
        // The next time makes up for it.
        if n % 3 > 0 {
            stream.maintain(&mut keeper).unwrap();
            check(&stream, &all);
            assert_eq!(stream.covered().len(), all.len());
        }
    }
    // Nothing stays that is not used.
    stream.maintain(&mut Keeper::default()).unwrap();
    assert_eq!(stream.files().len(), open(&stream.0).len() + 1);
    any
}

#[test]
fn every_interrupted_write_leaves_what_readers_can_use() {
    let mut stop = 1;
    while interrupted(|| raw::interrupt(stop, "")) {
        stop += 1;
    }
    assert!(stop > 20, "{stop}");
    for point in [
        "temp_sync",
        "temp_synced",
        "temp_rename",
        "temp_renamed",
        "atomic_write",
        "atomic_written",
        "atomic_synced",
        "atomic_rename",
        "atomic_renamed",
        "atomic_dir_synced",
    ] {
        assert!(interrupted(|| raw::interrupt(0, point)), "{point}");
    }
    interrupted(|| raw::interrupt(0, "keys_remove"));
}

/// A record that seems to have the key of another, by the part of its hash that
/// files have.
#[test]
fn keys_with_the_same_prefix_are_told_apart() {
    let (one, other) = (key(584_077), key(1_367_007));
    let hash = |key: &Option<String>| prefix(digest(key.as_ref().unwrap()));
    assert_eq!(hash(&one), hash(&other));
    let stream = Stream::new("prefix");
    let mut keeper = Keeper::default();
    let all: Vec<_> = [&one, &other, &one, &one, &other]
        .into_iter()
        .zip(1..)
        .map(|(key, n)| (n, vec![(key.clone(), n)]))
        .collect();
    for at in 0..all.len() {
        stream.seal(all[at].0, &all[at].1);
        check(&stream, &all[..=at]);
        stream.maintain(&mut keeper).unwrap();
        check(&stream, &all[..=at]);
        assert_eq!(stream.covered().len(), at + 1);
    }
}

#[test]
fn any_damage_of_a_file_is_noticed() {
    let covered: Vec<Covered> = (1..4)
        .map(|n| Covered {
            n: n * 3,
            id: [n as u8; 16],
            lines: 1000,
            damaged: n == 2,
        })
        .collect();
    let keys = |take: &mut run::Take<'_>| (0..1500).try_for_each(|at| take(at * at, at * 2));
    let superseded = (0..50).map(|at| Superseded {
        n: at / 20,
        line: (at * 7) as u32,
        by: 9 - at % 3,
        received: 1000 - at,
    });
    let mut all = superseded.clone();
    let received = Received::at(5).then(Received::at(2));
    let mut bytes = Vec::new();
    write(&mut bytes, &covered, received, keys, || Ok(all.next())).unwrap();
    let stream = Stream::new("damage");
    let path = stream.0.join("one");
    let pace = unlimited();
    let read = |bytes: &[u8]| {
        fs::write(&path, bytes).unwrap();
        let run = Run::open(fs::File::open(&path)?)?;
        run.verify(&pace)?;
        Ok::<_, io::Error>(run)
    };

    let run = read(&bytes).unwrap();
    assert_eq!((&run.covered, run.received), (&covered, received));
    let mut list = run.superseded(&pace);
    let got = std::iter::from_fn(|| list.next().unwrap());
    assert!(got.eq(superseded));
    let mut hits = Vec::new();
    run.find(
        &[0, 3, 4, 1024 * 1024, 1499 * 1499, 1500 * 1500],
        &pace,
        |at, n, line| {
            hits.push((at, n, line));
        },
    )
    .unwrap();
    assert_eq!(hits, [(0, 3, 0), (2, 3, 4), (3, 9, 48), (4, 9, 998)]);

    for at in 0..bytes.len() {
        bytes[at] ^= 1 << (at % 8);
        assert!(read(&bytes).is_err(), "byte {at}");
        bytes[at] ^= 1 << (at % 8);
        if at % 11 == 0 {
            assert!(read(&bytes[..at]).is_err(), "{at} bytes");
        }
    }
    let mut merged = Vec::new();
    merge(&mut merged, &[&run], |_| true, &pace).unwrap();
    assert!(read(&merged).is_ok());
}

#[test]
fn readers_use_the_files_of_the_owner_only_if_they_fit() {
    let stream = Stream::new("fit");
    let all = some(1..5);
    let mut keeper = Keeper::default();
    for (n, records) in &all[..3] {
        stream.seal(*n, records);
    }
    stream.maintain(&mut keeper).unwrap();
    assert_eq!(stream.covered(), [1, 2, 3]);
    // One that is not covered yet.
    stream.seal(4, &all[3].1);
    assert_eq!(stream.covered(), [1, 2, 3]);
    check(&stream, &all);

    // Another segment with the number of one that is.
    let mut other = all.clone();
    other[1].1.reverse();
    for name in [layout::idx_name(2), layout::col_name(2)] {
        fs::remove_file(stream.0.join(name)).unwrap();
    }
    stream.seal(2, &other[1].1);
    assert!(!stream.covered().contains(&2));
    check(&stream, &other);
    // An owner notices it when it starts.
    keeper = Keeper::default();
    stream.maintain(&mut keeper).unwrap();
    assert_eq!(stream.covered(), [1, 2, 3, 4]);
    check(&stream, &other);

    // Of another version, or without what they name.
    let state = stream.0.join(build::DIR).join("keys.json");
    let good = fs::read_to_string(&state).unwrap();
    fs::write(&state, good.replace("\"version\":1", "\"version\":2")).unwrap();
    assert!(stream.covered().is_empty());
    check(&stream, &other);
    fs::write(&state, &good).unwrap();
    assert_eq!(stream.covered(), [1, 2, 3, 4]);
    for name in stream.files() {
        if name != "keys.json" {
            fs::remove_file(stream.0.join(build::DIR).join(name)).unwrap();
        }
    }
    assert!(stream.covered().is_empty());
    check(&stream, &other);
    // The same owner makes them again.
    stream.maintain(&mut keeper).unwrap();
    assert_eq!(stream.covered(), [1, 2, 3, 4]);
    check(&stream, &other);
    assert!(open(&stream.0).len() < 3);
}

#[test]
fn readers_agree_while_the_owner_writes() {
    let stream = Stream::new("while");
    // Each generation replaces all keys, so that each answer has all keys.
    let records = |n: u64| {
        (0..50)
            .map(move |at| (key(at), n * 50 + at))
            .collect::<Vec<_>>()
    };
    stream.seal(1, &records(1));
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        for _ in 0..3 {
            scope.spawn(|| {
                let mut newest = 0;
                while !done.load(Ordering::Relaxed) {
                    // A segment that it has listed can be removed.
                    if let Ok((ids, reasons)) = stream.read(None)
                        && reasons.is_empty()
                    {
                        let seen: BTreeSet<u64> = ids.iter().map(|id| id / 1000).collect();
                        assert_eq!((ids.len(), seen.len()), (50, 1), "{ids:?}");
                        assert!(seen.last() >= Some(&newest));
                        newest = *seen.last().unwrap();
                    }
                }
            });
        }
        let run = catch_unwind(AssertUnwindSafe(|| {
            let mut keeper = Keeper::default();
            for n in 2..60 {
                stream.seal(n, &records(n));
                stream.maintain(&mut keeper).unwrap();
                if n % 8 == 0 {
                    let first = scan::files(layout::list_for_query(&stream.0, None).unwrap())
                        .iter()
                        .map(|file| file.order.1)
                        .min();
                    let name = layout::col_name(first.unwrap());
                    crate::evict_oldest_segment_locked(&stream.0, &name).unwrap();
                }
            }
        }));
        done.store(true, Ordering::Relaxed);
        run.unwrap();
    });
}

#[test]
fn a_damaged_name_does_not_make_an_old_record_current() {
    let stream = Stream::new("name");
    let records = |n: u64| (0..900).map(move |at| (key(at * 7 % 500), n * 1000 + at));
    let all: Vec<(u64, Vec<One>)> = (1..4).map(|n| (n, records(n).collect())).collect();
    for (n, records) in &all {
        stream.seal(*n, records);
    }
    stream.maintain(&mut Keeper::default()).unwrap();
    let path = layout::payload(&stream.0, 2);
    let intact = fs::read(&path).unwrap();
    let current = expected(&all, u64::MAX);
    let everything = crate::QuerySpec {
        limit: 10_000,
        ..crate::QuerySpec::default()
    };
    // The names are at the end.
    for at in intact.len().saturating_sub(700)..intact.len() {
        let mut bytes = intact.clone();
        bytes[at] ^= 4;
        fs::write(&path, bytes).unwrap();
        let report = crate::query_dir_report(&stream.0, &everything).unwrap();
        let ids = report.records.iter().map(|r| r.fields["id"].as_u64());
        let ids: BTreeSet<u64> = ids.map(Option::unwrap).collect();
        assert!(ids.is_subset(&current), "byte {at}");
        assert!(ids == current || !report.reasons().is_empty(), "byte {at}");
    }
}
