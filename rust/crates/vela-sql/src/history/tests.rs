use super::columns::hist_fields;
use super::quantile::Quantile;
use crate::{SqlRequest, execute_sql};
use datafusion::arrow::array::{
    ArrayRef, Float64Array, Int64Array, ListArray, StructArray, new_null_array,
};
use datafusion::arrow::buffer::{OffsetBuffer, ScalarBuffer};
use datafusion::arrow::datatypes::DataType;
use datafusion::logical_expr::Accumulator;
use datafusion::scalar::ScalarValue;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use vela_core::protocol::OutputEncoding;
use vela_core::{Definition, LogRecord};
use vela_fs::compute::views::{View, declare};
use vela_fs::{EvidenceAccess, LogFsStore, Policy};

/// The arguments of the function for rows that each have some numbers.
fn rows(numbers: &[&[f64]], bounds: &[f64]) -> Vec<ArrayRef> {
    let doubles = |of: &dyn Fn(&[f64]) -> f64| -> ArrayRef {
        Arc::new(
            numbers
                .iter()
                .map(|x| Some(of(x)))
                .collect::<Float64Array>(),
        )
    };
    let (mut above, mut upto, mut counts, mut ends) = (vec![], vec![], vec![], vec![0]);
    for numbers in numbers {
        let mut buckets = BTreeMap::new();
        for x in *numbers {
            let bucket = bounds.partition_point(|bound| bound < x);
            *buckets.entry(bucket).or_insert(0) += 1;
        }
        for (bucket, n) in buckets {
            above.push(bucket.checked_sub(1).map(|i| bounds[i]));
            upto.push(bounds.get(bucket).copied());
            counts.push(n);
        }
        ends.push(i32::try_from(counts.len()).unwrap());
    }
    let fields = hist_fields();
    let DataType::List(item) = fields[3].data_type() else {
        unreachable!()
    };
    let DataType::Struct(bucket) = item.data_type() else {
        unreachable!()
    };
    let buckets: Vec<ArrayRef> = vec![
        Arc::new(Float64Array::from(above)),
        Arc::new(Float64Array::from(upto)),
        Arc::new(Int64Array::from(counts)),
    ];
    let buckets = StructArray::new(bucket.clone(), buckets, None);
    let ends = OffsetBuffer::new(ScalarBuffer::from(ends));
    let buckets = ListArray::new(Arc::clone(item), ends, Arc::new(buckets), None);
    let columns: Vec<ArrayRef> = vec![
        doubles(&|x| x.iter().sum()),
        doubles(&|x| x.iter().copied().fold(f64::INFINITY, f64::min)),
        doubles(&|x| x.iter().copied().fold(f64::NEG_INFINITY, f64::max)),
        Arc::new(buckets),
    ];
    let hist = StructArray::new(fields, columns, None);
    vec![
        Arc::new(Float64Array::from(vec![0.5; numbers.len()])),
        Arc::new(hist),
    ]
}

fn value(quantile: &mut Quantile) -> Value {
    let ScalarValue::Utf8(Some(text)) = quantile.evaluate().unwrap() else {
        panic!("not a text")
    };
    serde_json::from_str(&text).unwrap()
}

#[test]
fn a_quantile_is_between_its_bounds_and_partitions_do_not_matter() {
    let bounds = [-10.0, 0.0, 1.0, 10.0, 100.0];
    let mut numbers = [
        -50.0, -10.0, -0.5, -0.0, 0.0, 0.3, 1.0, 5.0, 5.0, 99.0, 100.0, 1e6,
    ];
    let of = |numbers: &[f64]| rows(&[numbers], &bounds);
    for q in [0.0, 0.1, 0.25, 0.5, 0.77, 0.95, 1.0] {
        let mut whole = Quantile::new(q);
        whole.update_batch(&of(&numbers)).unwrap();
        let whole = value(&mut whole);
        // As percentile_cont.
        let rank = q * (numbers.len() - 1) as f64;
        let (below, next) = (numbers[rank as usize], numbers[rank.ceil() as usize]);
        let exact = below + (next - below) * rank.fract();
        let get = |name: &str| whole[name].as_f64().unwrap();
        assert!(
            get("lo") <= exact && exact <= get("hi"),
            "{q}: {whole} {exact}"
        );
        assert!(get("lo") <= get("value") && get("value") <= get("hi"));
        assert_eq!(whole["count"], numbers.len());
        // The same from two partitions, in the other order.
        numbers.reverse();
        let mut all = Quantile::new(q);
        for part in [&numbers[7..], &numbers[..7]] {
            let mut half = Quantile::new(q);
            half.update_batch(&of(part)).unwrap();
            let state = half.state().unwrap()[0].to_array().unwrap();
            all.merge_batch(&[state]).unwrap();
        }
        let mut merged = value(&mut all);
        assert!((merged["sum"].as_f64().unwrap() - get("sum")).abs() < 1e-6);
        merged["sum"] = whole["sum"].clone();
        assert_eq!(merged, whole);
        numbers.reverse();
    }
}

#[test]
fn a_quantile_of_nothing_is_null_and_one_of_different_things_an_error() {
    let mut none = Quantile::new(0.5);
    let null = new_null_array(&DataType::Struct(hist_fields()), 3);
    none.update_batch(&[Arc::new(Float64Array::from(vec![0.5; 3])), null])
        .unwrap();
    let answer = value(&mut none);
    assert_eq!(
        (&answer["value"], &answer["count"]),
        (&Value::Null, &json!(0))
    );
    assert!(answer["notes"].to_string().contains("no numbers"));

    let mut mixed = Quantile::new(0.5);
    mixed.update_batch(&rows(&[&[5.0]], &[0.0, 10.0])).unwrap();
    mixed.update_batch(&rows(&[&[5.0]], &[0.0, 7.0])).unwrap();
    let error = mixed.evaluate().unwrap_err().to_string();
    assert!(error.contains("different bounds"), "{error}");
}

#[test]
fn values_are_as_safe_as_in_the_records() {
    let root = std::env::temp_dir().join(format!("vela-sql-history-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let dir = root.join("logs/api");
    std::fs::create_dir_all(&dir).unwrap();
    let mut store = LogFsStore::open(&dir, Some(Policy::default())).unwrap();
    let keys = [
        "password",
        "api_key",
        "url",
        "note",
        "gen_ai.usage.input_tokens",
    ];
    let attrs = keys.map(|key| format!("attributes.{key}"));
    let fields = attrs.iter().cloned();
    let view = View {
        name: "safe".into(),
        fields: fields
            .chain([
                "service".into(),
                "msg".into(),
                "attributes.resource.token".into(),
            ])
            .collect(),
        measures: BTreeMap::new(),
        step_ms: 60_000,
        retain_seconds: 0,
        max_bytes: 1 << 20,
        max_rows: 1000,
    };
    declare(&dir, &[view], EvidenceAccess::Private).unwrap();
    let mut definition = Definition::service("api");
    let resource = json!({"attributes": {"service.name": "api", "token": "abc"}});
    definition.resource = resource.as_object().cloned();
    let definition = Arc::new(definition);
    let texts = [
        json!("hunter2"),
        json!("Bearer abcdefghijklmnopqrstuvwxyz0123456789"),
        json!("https://user:secret@example.com/?token=abcdef&x=1"),
        json!("password=hunter2 and more"),
        json!(1234),
    ];
    for (i, text) in texts.iter().enumerate() {
        let time = 1_700_000_000_000_000_000 + i as u64;
        let mut record = LogRecord {
            time_unix_nano: Some(time),
            received_unix_nano: time,
            body: Some(text.clone()),
            ..LogRecord::default()
        };
        for key in keys {
            record.attributes.insert(key.into(), text.clone());
        }
        store.write(&record, Some(&definition)).unwrap();
    }
    store.maintain_report(1_700_000_000_000, true).unwrap();
    let ask = |sql: &str| {
        let out = execute_sql(SqlRequest {
            sql: sql.to_owned(),
            data_dir: Some(root.clone()),
            log_dirs: Vec::new(),
            trace_dirs: Vec::new(),
            from_ms: None,
            to_ms: None,
            max_rows: 100,
            max_bytes: 1 << 20,
            deadline: Duration::from_mins(1),
            encoding: OutputEncoding::Rows,
            force_redact: true,
            pace: vela_fs::interactive(),
        });
        let mut rows: Vec<_> = (out.unwrap().rows.iter()).map(Value::to_string).collect();
        rows.sort();
        rows
    };
    let from_view = ask(
        "SELECT service, msg, password, api_key, url, note, gen_ai_usage_input_tokens, resource_token FROM view_safe",
    );
    let from_logs = ask("SELECT service, body, attributes ->> 'password', attributes ->> 'api_key', attributes ->> 'url',
        attributes ->> 'note', attributes ->> 'gen_ai.usage.input_tokens', resource -> 'attributes' ->> 'token' FROM logs");
    let _ = std::fs::remove_dir_all(&root);
    assert_eq!(from_view.len(), 5);
    assert_eq!(from_view, from_logs);
    for secret in ["password=hunter2", "user:secret", "abcdef", "abc"] {
        assert!(!from_view.concat().contains(secret), "{from_view:?}");
    }
}
