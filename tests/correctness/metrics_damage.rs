//! Repack structurally invalid CLB4 groups under valid outer checksums.
//! Arbitrary value substitutions with new checksums could be valid data.
use super::*;
use serde_json::{Value, json};
use vela_core::batch::sha256_bytes as digest;

fn var(mut x: usize) -> Vec<u8> {
    let mut bytes = vec![];
    while x >= 128 {
        bytes.push(x as u8 | 128);
        x >>= 7;
    }
    bytes.push(x as u8);
    bytes
}

fn take(bytes: &[u8], at: &mut usize) -> usize {
    let mut n = 0;
    for shift in (0..64).step_by(7) {
        let b = bytes[*at];
        *at += 1;
        n |= usize::from(b & 127) << shift;
        if b < 128 {
            return n;
        }
    }
    panic!("bad fixture varint")
}

// Only replace the final group, so every other group offset remains valid.
fn repack(root: &Path, count: usize, exercise: impl FnOnce(&[u8], &dyn Fn(&[u8]))) {
    let raw = root.join(raw::ROOT);
    let current = raw.join("CURRENT");
    let pointer = fs::read(&current).unwrap();
    let (generation, _): (u64, [u8; 32]) = serde_json::from_slice(&pointer).unwrap();
    let manifest = raw.join(format!("manifest-{generation}"));
    let original = fs::read(&manifest).unwrap();
    let doc: Value = serde_json::from_slice(&original).unwrap();
    let frames = doc["frames"].as_array().unwrap();
    let index = frames
        .iter()
        .rposition(|f| f["min_ns"].as_u64().unwrap() >= START)
        .unwrap();
    let frame = &frames[index];
    assert_eq!(frame["format"], 4);
    let path = raw.join(format!("block-{}-{}", frame["generation"], frame["file"]));
    let bytes = fs::read(&path).unwrap();
    let trailer = bytes.len() - 24;
    let footer_at = u64::from_le_bytes(bytes[trailer..trailer + 8].try_into().unwrap()) as usize;
    let footer = zstd::bulk::decompress(&bytes[footer_at..trailer], 1 << 20).unwrap();
    let mut offset = 8;
    for _ in 1..count {
        offset += zstd::zstd_safe::find_frame_compressed_size(&bytes[offset..]).unwrap();
    }
    let compressed = &bytes[offset..footer_at];
    assert_eq!(
        zstd::zstd_safe::find_frame_compressed_size(compressed),
        Ok(compressed.len())
    );
    let group = zstd::bulk::decompress(compressed, 512 << 10).unwrap();
    let directory = |payload: &[u8]| {
        let mut entry = var(offset);
        entry.extend(var(payload.len()));
        entry.extend(var(group.len()));
        entry.extend(digest(payload));
        entry
    };
    let old = directory(compressed);
    let pos = footer.windows(old.len()).position(|w| w == old).unwrap();
    let write = |data: &[u8]| {
        assert_eq!(data.len(), group.len());
        let z = zstd::bulk::compress(data, 3).unwrap();
        let mut updated = footer.clone();
        updated.splice(pos..pos + old.len(), directory(&z));
        let mut block = bytes[..offset].to_vec();
        block.extend(z);
        let start = block.len();
        let tail = zstd::bulk::compress(&updated, 1).unwrap();
        block.extend(&tail);
        for n in [start, tail.len(), updated.len()] {
            block.extend((n as u64).to_le_bytes());
        }
        let mut next = doc.clone();
        let f = &mut next["frames"][index];
        f["decoded"] =
            json!(frame["decoded"].as_u64().unwrap() as usize - footer.len() + updated.len());
        f["len"] = json!(block.len());
        f["digest"] = json!(digest(&[&block[..8], &block[start..]].concat()));
        let meta = serde_json::to_vec(&next).unwrap();
        fs::write(&path, block).unwrap();
        fs::write(&manifest, &meta).unwrap();
        fs::write(
            &current,
            serde_json::to_vec(&(generation, digest(&meta))).unwrap(),
        )
        .unwrap();
    };
    write(&group); // positive control for every enclosing format and digest
    exercise(&group, &write);
    fs::write(path, bytes).unwrap();
    fs::write(manifest, original).unwrap();
    fs::write(current, pointer).unwrap();
}

// These fixtures have one batch, one constant-step run, a stride clock,
// explicit timestamps and one nonzero common start.
fn offsets(group: &[u8]) -> [usize; 5] {
    let mut i = 0;
    assert_eq!(take(group, &mut i), 1);
    take(group, &mut i);
    let scale = i;
    assert_eq!(take(group, &mut i), 1);
    take(group, &mut i);
    assert_eq!(take(group, &mut i), 0);
    take(group, &mut i);
    take(group, &mut i); // chunk count
    take(group, &mut i); // series ID
    let n = take(group, &mut i);
    let mode = i;
    assert_eq!(take(group, &mut i), 4);
    for _ in 0..3 {
        take(group, &mut i);
    }
    let run = i;
    assert_eq!(take(group, &mut i), n);
    assert_eq!(take(group, &mut i), 1);
    take(group, &mut i);
    take(group, &mut i);
    let flags = i;
    assert_eq!(take(group, &mut i), 5);
    take(group, &mut i);
    [scale, mode, run, flags, i]
}

pub(super) fn numbers(root: &Path, clean: &[u8], queries: &[(&str, Vec<u8>)]) {
    repack(root, 1, |group, write| {
        assert_eq!(answer(root, false).unwrap(), clean);
        for (expr, result) in queries {
            assert_eq!(metric_answer(root, expr).as_ref(), Some(result));
        }
        let [scale, mode, run, flags, tag] = offsets(group);
        assert_eq!(group[tag], 2);
        for (at, bad) in [
            (scale, 2),
            (mode, 6),
            (run, 0),
            (flags, group[flags] | 0x80),
            (tag, 5),
            (tag + 1, 0xff),
        ] {
            let mut damaged = group.to_vec();
            damaged[at] = bad;
            write(&damaged);
            let snap = raw::read_raw(root, START, END);
            assert_eq!(snap.coverage, Coverage::Partial, "offset {at}");
            assert!(!snap.reasons.is_empty());
            for (expr, result) in queries {
                if let Some(actual) = metric_answer(root, expr) {
                    assert_eq!(&actual, result, "{expr} offset {at}");
                }
            }
        }
    });
}

#[test]
fn discontiguous_histogram_groups() {
    let path = env::temp_dir().join(format!(
        "vela-shards-{}-{}",
        std::process::id(),
        vela_fs::now_epoch_ms()
    ));
    fs::create_dir(&path).unwrap();
    let tmp = Temp(path);
    let root = &tmp.0;
    vela_fs::fs_security::ensure_private_dir(root).unwrap();
    let mut writer = raw::Writer::open(
        root,
        EvidenceAccess::Private,
        raw::Limits::default(),
        START - 3600 * SECOND,
    )
    .unwrap();
    let budget = raw::Budget {
        peak: 64 << 20,
        cap: 64 << 20,
        max_services: 8,
        now_ns: END,
        cutoff_ns: 0,
    };
    let base = Series {
        service: "probe".into(),
        name: "latency".into(),
        unit: "1".into(),
        resource: Arc::default(),
        resource_schema: "".into(),
        scope: String::new(),
        scope_version: String::new(),
        scope_schema: String::new(),
        scope_labels: Labels::new(),
        labels: Labels::new(),
        kind: Kind::Explicit(Temporality::Cumulative),
    };
    // 4 x 1100 single-sequence runs, each series large enough for one group.
    // Every even sequence goes to the preceding hour, not this block.
    let mut rows = vec![];
    for lane in 0..4 {
        let series = Arc::new(Series {
            labels: Labels::from([("lane".into(), json!(lane.to_string()))]),
            ..base.clone()
        });
        for i in 1..=1100 {
            let h = ExplicitHistogram {
                count: 17 * i,
                bounds: (1..=16).map(f64::from).collect(),
                bucket_counts: vec![i; 17],
                sum: None,
                min: None,
                max: None,
            };
            for hour in [0, 3600] {
                rows.push(Ok::<_, raw::Loss>(Sample {
                    series: series.clone(),
                    event_ns: START - hour * SECOND + i * 10_000_000,
                    start_ns: START - hour * SECOND,
                    received_ns: END,
                    explicit_time: true,
                    flags: 0,
                    value: SampleValue::Explicit(Box::new(h.clone())),
                }));
            }
        }
    }
    let result = writer.append(rows, [], budget).unwrap();
    assert_eq!(result.accepted.len(), 8800, "{:?}", result.reason);
    writer.compact(budget).unwrap();
    drop(writer);
    let all = "histogram_count(latency)";
    let last = r#"histogram_count(latency{lane="3"})"#;
    let read = |expr| {
        let plan = vela_promql::compile(expr).unwrap();
        let grid = vela_compute::metric::Grid {
            from_ms: START / 1_000_000,
            to_ms: END / 1_000_000,
            step_ms: 4000,
        };
        raw::metric_series(root, &plan, grid, &pace(), false).unwrap()
    };
    repack(root, 4, |group, write| {
        for (expr, n) in [(all, 4), (last, 1)] {
            let (snap, series, _) = read(expr);
            assert_eq!(snap.coverage, Coverage::Complete, "{:?}", snap.reasons);
            assert_eq!(series.len(), n);
            for (j, data) in series.iter().enumerate() {
                let vela_compute::metric::SeriesData::Distributions(d) = data else {
                    panic!("expected columns")
                };
                assert_eq!(d.series.labels["lane"], (4 - n + j).to_string());
                assert_eq!(d.len(), 1100);
                for (i, &count) in (1..).zip(&d.counts) {
                    assert_eq!(count, 17 * i);
                    assert_eq!(d.at_ns[i as usize - 1], START + i * 10_000_000);
                }
            }
        }
        let [_, _, _, _, tag] = offsets(group);
        assert_eq!(&group[tag..tag + 3], &[4, 1, 16]);
        let width = tag + 3 + 16 * 8;
        assert_eq!(group[width], 17);
        let mut at = 1;
        assert_eq!(take(group, &mut at), 6601);
        // Shift the final batch down one: all IDs still fit the bitmap,
        // remain ordered and unique, but fall in gaps between footer runs.
        for (pos, value) in [
            (1, group[1] - 1),
            (tag + 1, 2),
            (width, 16),
            (width + 1, 36),
        ] {
            let mut damaged = group.to_vec();
            damaged[pos] = value;
            write(&damaged);
            for expr in [all, last] {
                let (snap, _, _) = read(expr);
                assert_eq!(snap.coverage, Coverage::Partial, "{expr} at {pos}");
                assert!(!snap.reasons.is_empty());
            }
            let snap = raw::read_raw(root, START, END);
            assert_eq!(snap.coverage, Coverage::Partial, "raw at {pos}");
            assert!(!snap.reasons.is_empty());
        }
    });
}
