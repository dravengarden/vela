//! Decode the directory of our own clean VLC1 fixture only. Damaged inputs
//! always go through the public readers under the parent test's watchdog.
use super::{Rng, pace};
use serde_json::{Value, json};
use std::{fs, ops::Range, path::Path, sync::Arc};
use vela_core::{Coverage, Definition, Filter, LocalSink, LogRecord, QuerySpec};
use vela_fs::{AggregateSpec, LogFsStore, aggregate_dir, compute::filtered_scan, query_dir_report};

/// Hexadecimal parts are stored as bytes, and comparisons read them there.
fn key(i: u64) -> String {
    let id = i.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    format!("key-{:08x}-{:08x}", id >> 32, id & 0xffff_ffff)
}

fn fixture(dir: &Path) {
    let mut store = LogFsStore::open(dir, None).unwrap();
    let def = Arc::new(Definition::service("probe"));
    let now = vela_fs::now_epoch_ms();
    for i in 1..=4300_u64 {
        let ticket = if i == 42 { 42 } else { i * 11 + (i % 13) };
        let mut attrs = json!({
            "request_id":format!("request-{ticket:08}-west"),"key":key(i),
            "zone":(["east","west","東京"][i as usize%3]),
            "attempt":i,"status":i%5,"nested":{"route":["a",i]},
            "user":format!("user-{i:08}"),"order":format!("order-{i:08}"),
            "session":format!("session-{i:08}"),"path":format!("/item/{i:08}")
        });
        // The repeated hot value keeps raw byte planes cheaper than deltas.
        let district = if i % 2 == 0 { 0 } else { i * 193 % 401 };
        attrs["district"] = format!("district-{district}").into();
        attrs[format!("detail_{}", i % 8)] = if i % 11 == 0 {
            (i % 3 == 0).into()
        } else {
            format!("district-{district}").into()
        };
        if i % 3 == 1 {
            attrs["optional"] = Value::Null;
        }
        if i % 3 == 2 {
            attrs["optional"] = "present".into();
        }
        let row = LogRecord {
            received_unix_nano: now * 1_000_000 + i,
            event_name: (i % 2 == 0).then(|| "otel.span".into()),
            severity_number: Some(if i % 3 == 0 { 17 } else { 9 }),
            body: Some(if i % 1000 == 0 {
                "needle".into()
            } else {
                "event".into()
            }),
            attributes: attrs.as_object().unwrap().clone(),
            trace_id: Some(format!("{:032x}", i.div_ceil(3))),
            span_id: Some(format!("{i:016x}")),
            ..LogRecord::default()
        };
        store.write(&row, Some(&def)).unwrap();
    }
    store.flush().unwrap();
    store.rotate_now(now).unwrap();
}

fn plans() -> Vec<vela_compute::PhysicalPlan> {
    [
        ("request_id", "request-00000042-west".to_owned()),
        ("request_id", "request-99999999-west".to_owned()),
        ("zone", String::new()),
        ("key", key(4096)),
        ("key", key(5000)),
    ]
    .map(|(name, value)| {
        let mut plan=json!({"version":1,"reduce":{"n":{"op":"count"}}});
        if value.is_empty() {
            plan["fields"]=json!({"z":{"attr":"attributes.zone","type":"string","missing":"exclude"}});
            plan["group_by"]=json!(["z"]);
        } else {
            plan["fields"]=json!({"a":{"attr":format!("attributes.{name}"),"type":"string","missing":"exclude"}});
            plan["select"]=format!("a == '{value}'").into();
        }
        vela_cel::check(serde_json::from_value(plan).unwrap()).unwrap()
    }).into()
}

fn answers(dir: &Path, plans: &[vela_compute::PhysicalPlan]) -> Vec<Option<Value>> {
    let mut result = Vec::new();
    for plan in plans {
        let output = filtered_scan(dir, plan, &pace(), &QuerySpec::default()).ok();
        result.push(
            output
                .filter(|o| o.coverage == Coverage::Complete)
                .map(|o| json!(o)),
        );
    }
    let sparse = QuerySpec {
        filter: Some(
            Filter::parse(
                "attributes.attempt = 11 or attributes.attempt = 819 or attributes.attempt = 4299",
            )
            .unwrap(),
        ),
        ..QuerySpec::default()
    };
    for spec in [
        QuerySpec {
            contains: Some("needle".into()),
            ..QuerySpec::default()
        },
        QuerySpec {
            filter: Some(Filter::parse(&format!("trace_id = \"{:032x}\"", 14)).unwrap()),
            ..QuerySpec::default()
        },
        sparse.clone(),
        QuerySpec {
            filter: Some(
                Filter::parse("exists attributes.detail_3 and attributes.attempt < 32").unwrap(),
            ),
            ..QuerySpec::default()
        },
    ] {
        result.push(
            query_dir_report(dir, &spec)
                .ok()
                .filter(|r| !r.incomplete())
                .map(|r| json!([r.records, r.truncated])),
        );
    }
    let spec = AggregateSpec {
        filter: sparse,
        group_by: vec!["district".into()],
        metric_field: Some("attempt".into()),
        top: 10,
        ..AggregateSpec::default()
    };
    result.push(
        aggregate_dir(dir, &spec)
            .ok()
            .filter(|r| r.coverage == Coverage::Complete)
            .map(|r| json!(r)),
    );
    result
}

struct Input<'a>(&'a [u8]);
impl Input<'_> {
    fn byte(&mut self) -> u8 {
        let b = self.0[0];
        self.0 = &self.0[1..];
        b
    }
    fn number(&mut self) -> usize {
        let mut n = 0;
        for shift in (0..64).step_by(7) {
            let b = self.byte();
            n |= usize::from(b & 127) << shift;
            if b < 128 {
                return n;
            }
        }
        panic!("invalid fixture varint");
    }
    fn skip(&mut self, n: usize) {
        for _ in 0..n {
            self.number();
        }
    }
    fn texts(&mut self, tagged: bool) -> Vec<String> {
        (0..self.number())
            .map(|_| {
                if tagged {
                    self.byte();
                }
                let len = self.number();
                let (text, tail) = self.0.split_at(len);
                self.0 = tail;
                String::from_utf8(text.to_vec()).unwrap()
            })
            .collect()
    }
}

struct Chunk {
    bytes: Range<usize>,
    entry: Range<usize>,
    decoded: usize,
    name: String,
    block: usize,
}

fn directory(footer: &[u8]) -> Vec<Chunk> {
    let mut input = Input(footer);
    input.number();
    input.texts(false);
    input.texts(false);
    let definitions = input.number();
    input.skip(definitions * 3);
    let names = input.texts(true);
    let paths = input.texts(false);
    input.skip(2);
    input.0 = &input.0[4..];
    let blocks = input.number();
    assert!(blocks >= 2);
    let mut at = 16;
    let mut packed = vec![];
    for b in 0..blocks {
        input.skip(6);
        if input.byte() & 2 != 0 {
            input.0 = &input.0[8..];
        }
        let counts = input.number();
        input.skip(counts * 3);
        let n = input.number();
        input.skip(n.saturating_sub(1));
        let mut next = 0;
        let mut omitted = vec![];
        for _ in 0..input.number() {
            next += input.number();
            omitted.push(paths[next].as_str());
            next += 1;
        }
        if b == 0 {
            for name in ["request_id", "key"] {
                assert!(omitted.contains(&name), "filter of {name}: {omitted:?}");
            }
        }
        let mut chunks = vec![];
        for _ in 0..input.number() {
            let start = footer.len() - input.0.len();
            let tag = input.number();
            let end = at + (tag >> 1);
            let decoded = if tag & 1 == 1 { input.number() } else { 0 };
            input.0 = &input.0[4..];
            chunks.push(Chunk {
                bytes: at..end,
                entry: start..footer.len() - input.0.len(),
                decoded,
                name: String::new(),
                block: b,
            });
            at = end;
        }
        let mut chunks = chunks.into_iter();
        for _ in 0..input.number() {
            let part = input.byte();
            let name = if part == 23 {
                names[input.number()].clone()
            } else {
                match part {
                    12 => "Body".into(),
                    13 => "SevereBody".into(),
                    22 => "Rest".into(),
                    _ => format!("part-{part}"),
                }
            };
            for mut c in chunks.by_ref().take(input.number()) {
                c.name.clone_from(&name);
                packed.push(c);
            }
        }
        input.0 = &input.0[5..];
    }
    assert!(input.0.is_empty());
    packed
}

pub(super) fn exercise(root: &Path, rng: &mut Rng, rounds: usize, seed: u64) {
    let dir = root.join("columns");
    fixture(&dir);
    let path = fs::read_dir(&dir)
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .find(|p| p.extension().is_some_and(|x| x == "col"))
        .unwrap();
    let index = path.with_extension("idx.json");
    let original = fs::read(&path).unwrap();
    let trailer = original.len() - 64;
    let offset =
        u64::from_le_bytes(original[trailer + 32..trailer + 40].try_into().unwrap()) as usize;
    let footer = zstd::bulk::decompress(&original[offset..trailer], 32 << 20).unwrap();
    let chunks = directory(&footer);
    let target = |name: &str, packed: bool| {
        chunks
            .iter()
            .filter(|c| c.name == name && (c.decoded > 0) == packed)
            .max_by_key(|c| c.bytes.len())
            .unwrap_or_else(|| panic!("chunk of {name}"))
    };
    let largest = |name: &str, block| {
        chunks
            .iter()
            .filter(|c| c.block == block && c.name == name)
            .max_by_key(|c| c.decoded.max(c.bytes.len()))
            .unwrap()
    };
    // The first 4096 lines include an epoch and a resource definition.
    let code_streams: Vec<_> = chunks
        .iter()
        .filter(|c| c.block == 0 && c.name == "district" && c.decoded.max(c.bytes.len()) == 4094)
        .collect();
    assert_eq!(code_streams.len(), 2);
    // Every listed answer must notice the short stream, even when its CRC
    // and both outer digests have been recomputed.
    let targets: [(&Chunk, &[usize]); 8] = [
        (target("request_id", true), &[0, 1]),
        (target("key", false), &[3, 4]),
        (largest("Rest", 0), &[7, 8]),
        (largest("Body", 0), &[5, 7]),
        (largest("SevereBody", 0), &[5, 7]),
        (code_streams[0], &[7, 9]),
        (code_streams[1], &[7, 9]),
        (largest("Rest", 1), &[7]),
    ];
    let plans = plans();
    let clean = answers(&dir, &plans);
    assert!(clean.iter().all(Option::is_some));
    assert_ne!(clean[0], clean[1]);
    assert_eq!(
        clean[2].as_ref().unwrap()["results"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
    assert_ne!(clean[3], clean[4]);
    assert_eq!(clean[5].as_ref().unwrap()[0].as_array().unwrap().len(), 4);
    assert_eq!(clean[6].as_ref().unwrap()[0].as_array().unwrap().len(), 3);
    assert_eq!(clean[7].as_ref().unwrap()[0].as_array().unwrap().len(), 3);
    assert_eq!(clean[8].as_ref().unwrap()[0].as_array().unwrap().len(), 4);
    assert_eq!(clean[9].as_ref().unwrap()["matched_records"], 3);
    let check = |label: &str| {
        let outputs = answers(&dir, &plans);
        for (n, out) in outputs.iter().enumerate() {
            assert!(
                out.is_none() || out == &clean[n],
                "changed complete query={n} seed={seed} damage={label}"
            );
        }
        outputs
    };
    for file in [&path, &index] {
        let bytes = fs::read(file).unwrap();
        for op in 0..5 {
            fs::write(file, rng.mutate(&bytes, op)).unwrap();
            check(&format!("{} op={op}", file.display()));
        }
        fs::write(file, bytes).unwrap();
    }
    for at in [0, offset, trailer] {
        let mut bytes = original.clone();
        bytes[at] ^= 1;
        fs::write(&path, bytes).unwrap();
        check(&format!("offset={at}"));
    }
    for chunk in targets
        .iter()
        .map(|t| t.0)
        .chain(
            chunks
                .iter()
                .take(if rounds > 2 { chunks.len() } else { rounds }),
        )
    {
        let mut bytes = original.clone();
        let at = chunk.bytes.start + rng.index(chunk.bytes.len());
        bytes[at] ^= 1;
        fs::write(&path, bytes).unwrap();
        check(&format!("{} offset={at}", chunk.name));
    }
    #[cfg(target_os = "linux")]
    for (target, affected) in targets {
        for repair in [false, true] {
            let sidecar = fs::read(&index).unwrap();
            repack::write(&path, &original, offset, &footer, target, repair);
            let out = check(&format!(
                "short {} stream, CRC repaired={repair}",
                target.name
            ));
            // A separate column remains readable through the new footer.
            assert_eq!(out[2], clean[2]);
            for &query in affected {
                assert!(
                    out[query].is_none(),
                    "missed {} block={} query={query} repair={repair}",
                    target.name,
                    target.block
                );
            }
            fs::write(&index, sidecar).unwrap();
        }
    }
    fs::write(&path, &original).unwrap();
    assert_eq!(answers(&dir, &plans), clean);
}

// The CLI already depends on sha2 on Linux. Re-encode the test fixture with
// a structurally short stream and valid storage checksums to reach the codec.
#[cfg(target_os = "linux")]
mod repack {
    use super::Chunk;
    use sha2::{Digest, Sha256};
    use std::{fs, path::Path};
    use vela_fs::SegmentMeta;

    // Index v9 canonical byte order. Check against the writer before using it.
    fn checksum(m: &SegmentMeta) -> u64 {
        fn string(out: &mut Vec<u8>, s: &str) {
            out.extend((s.len() as u64).to_le_bytes());
            out.extend(s.as_bytes());
        }
        let mut out = vec![m.version];
        string(&mut out, &m.file);
        for n in [
            m.min_ts_ms,
            m.max_ts_ms,
            m.record_count,
            m.raw_bytes,
            m.compressed_bytes,
            m.level_counts.len() as u64,
        ] {
            out.extend(n.to_le_bytes());
        }
        for (k, v) in &m.level_counts {
            string(&mut out, k);
            out.extend(v.to_le_bytes());
        }
        out.extend((m.services.len() as u64).to_le_bytes());
        for s in &m.services {
            string(&mut out, s);
        }
        out.extend([
            u8::from(m.has_traces),
            u8::from(m.has_spans),
            u8::from(m.has_codes),
        ]);
        for s in [&m.seal, &m.format, &m.raw_prefix_sha256, &m.footer_sha256] {
            string(&mut out, s.as_deref().unwrap());
        }
        out.extend(m.raw_prefix_len.unwrap().to_le_bytes());
        out.extend((m.counts.len() as u64).to_le_bytes());
        for &(service, level, n) in &m.counts {
            out.extend(service.to_le_bytes());
            out.push(level);
            out.extend(n.to_le_bytes());
        }
        out.into_iter()
            .fold(0xcbf2_9ce4_8422_2325_u64 ^ 0x6964_786d_6574_6135, |h, b| {
                (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
            })
    }

    fn put(entry: &mut Vec<u8>, mut n: usize) {
        while n >= 128 {
            entry.push(n as u8 | 128);
            n >>= 7;
        }
        entry.push(n as u8);
    }

    fn crc32c(bytes: &[u8]) -> u32 {
        let mut crc = !0_u32;
        for b in bytes {
            crc ^= u32::from(*b);
            for _ in 0..8 {
                crc = if crc & 1 == 1 {
                    (crc >> 1) ^ 0x82f6_3b78
                } else {
                    crc >> 1
                };
            }
        }
        !crc
    }

    pub(super) fn write(
        path: &Path,
        original: &[u8],
        offset: usize,
        footer: &[u8],
        chunk: &Chunk,
        repair: bool,
    ) {
        let index = path.with_extension("idx.json");
        let mut meta: SegmentMeta = serde_json::from_slice(&fs::read(&index).unwrap()).unwrap();
        assert_eq!(Some(checksum(&meta)), meta.meta_checksum);
        let mut decoded = original[chunk.bytes.clone()].to_vec();
        if chunk.decoded > 0 {
            decoded = zstd::bulk::decompress(&decoded, chunk.decoded).unwrap();
        }
        let mut crc = crc32c(&decoded);
        assert_eq!(
            crc.to_le_bytes(),
            footer[chunk.entry.end - 4..chunk.entry.end]
        );
        decoded.pop();
        if repair {
            crc = crc32c(&decoded);
        }
        let mut entry = vec![];
        let packed = if chunk.decoded > 0 {
            let packed = zstd::bulk::compress(&decoded, 3).unwrap();
            put(&mut entry, packed.len() * 2 + 1);
            put(&mut entry, decoded.len());
            packed
        } else {
            put(&mut entry, decoded.len() * 2);
            decoded
        };
        entry.extend(crc.to_le_bytes());
        let mut directory = footer.to_vec();
        directory.splice(chunk.entry.clone(), entry);
        let stored = zstd::bulk::compress(&directory, 3).unwrap();
        let mut out = original[..offset].to_vec();
        out.splice(chunk.bytes.clone(), packed);
        let mut trailer = *original.last_chunk::<64>().unwrap();
        for (i, len) in [out.len(), stored.len(), directory.len()]
            .into_iter()
            .enumerate()
        {
            trailer[32 + 8 * i..40 + 8 * i].copy_from_slice(&(len as u64).to_le_bytes());
        }
        let digest = Sha256::new()
            .chain_update(&out[..16])
            .chain_update(&stored)
            .chain_update(trailer)
            .finalize();
        out.extend(stored);
        out.extend(trailer);
        meta.compressed_bytes = out.len() as u64;
        meta.footer_sha256 = Some(format!("{digest:x}"));
        meta.meta_checksum = Some(checksum(&meta));
        fs::write(path, out).unwrap();
        fs::write(index, serde_json::to_vec(&meta).unwrap()).unwrap();
    }
}
