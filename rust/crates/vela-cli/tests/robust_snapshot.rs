//! Preserve duplicates that a last-write-wins `PromQL` selector would hide.
use std::{env, fs, path::Path};
use vela_core::raw::SampleValue;

#[test]
#[ignore = "invoked by tests/correctness/durability.py on its private store"]
fn snapshot() {
    let root = env::var("VELA_SNAPSHOT").unwrap();
    let root = Path::new(&root);
    let snap = vela_fs::raw::read_raw(&root.join("data"), 0, u64::MAX);
    let mut ids = Vec::new();
    for record in snap.records {
        assert_eq!(&*record.sample.series.name, "ticket");
        let SampleValue::Double(bits) = record.sample.value else {
            panic!("unexpected metric type");
        };
        ids.push(f64::from_bits(bits));
    }
    let doc = serde_json::json!({"ids": ids, "coverage": snap.coverage, "reasons": snap.reasons});
    fs::write(root.join("snapshot.json"), doc.to_string()).unwrap();
}
