use crate::store_manager::{IngestOutcome, StreamManager};
use crate::{TraceMode, VelaConfig};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use vela_core::Definition;
use vela_otlp::OtlpSpan;

const T0: u64 = 1_700_000_000_000;
const DAY: u64 = 86_400_000;

struct Store {
    dir: PathBuf,
    manager: StreamManager,
    spans: u64,
}

fn open(dir: &Path, change: impl FnOnce(&mut VelaConfig)) -> StreamManager {
    let mut config: VelaConfig = toml::from_str("machine = \"test\"").unwrap();
    config.storage.data_dir = dir.to_path_buf();
    config.signals.traces.mode = TraceMode::Full;
    config.signals.traces.max_age = "36500d".into();
    change(&mut config);
    StreamManager::open(&config, None).unwrap()
}

impl Store {
    fn new(name: &str, change: impl FnOnce(&mut VelaConfig)) -> Self {
        let dir = std::env::temp_dir().join(format!("vela-context-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        Self {
            manager: open(&dir, change),
            dir,
            spans: 0,
        }
    }

    fn send(&mut self, at_ms: u64, attributes: Value) -> IngestOutcome {
        self.spans += 1;
        let raw = r#"{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"01010101010101010101010101010101","spanId":"0202020202020202","name":"chat"}]}]}]}"#;
        let decoded = vela_otlp::decode_traces_json(raw, at_ms * 1_000_000).unwrap();
        let mut span: OtlpSpan = decoded.spans.into_iter().next().unwrap().1;
        span.span_id = format!("{:016x}", self.spans);
        span.start_time_unix_nano = at_ms * 1_000_000;
        span.end_time_unix_nano = at_ms * 1_000_000 + 5;
        let Value::Object(attributes) = attributes else {
            panic!("not attributes")
        };
        span.attributes = attributes;
        let service = Arc::new(Definition::service("agent"));
        self.manager.ingest_traces(vec![(service, span)])
    }

    /// The records of a stream: event, attributes and body.
    fn records(&self, stream: &str) -> Vec<(String, Value, Value)> {
        self.manager.flush_all();
        let mut found = Vec::new();
        let dir = self.dir.join("traces").join(stream);
        if !dir.exists() {
            return found;
        }
        let pace = vela_fs::interactive();
        vela_fs::compute::visit_committed_stream(
            &dir,
            0,
            false,
            None,
            None,
            true,
            &pace,
            |_, rec, _| {
                found.push((
                    rec.event_name.clone().unwrap_or_default(),
                    Value::Object(rec.attributes.clone()),
                    rec.body.clone().unwrap_or_default(),
                ));
                std::ops::ControlFlow::Continue(())
            },
        )
        .unwrap();
        found
    }

    fn messages(&self) -> Vec<(Value, Value)> {
        let records = self.records("_messages.agent").into_iter();
        let records = records.map(|(event, attributes, body)| {
            assert_eq!(event, super::EVENT);
            (attributes, body)
        });
        records.collect()
    }

    fn spans(&self) -> Vec<Value> {
        let records = self.records("agent").into_iter();
        records.map(|(_, attributes, _)| attributes).collect()
    }
}

impl Drop for Store {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn message(text: &str) -> Value {
    json!({ "role": "user", "parts": [{ "type": "text", "content": text }] })
}

/// Any sequence of edits can be read back, and each message is stored once.
#[test]
fn a_context_comes_back_as_it_was_sent() {
    let mut store = Store::new("roundtrip", |_| {});
    let mut random = 7_u64;
    let mut next = |below: usize| {
        random = random
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        (random >> 33) as usize % below
    };
    let mut context = vec![message("start")];
    let mut sent = Vec::new();
    for turn in 0..200 {
        match next(10) {
            0 if context.len() > 3 => drop(context.drain(1..context.len() / 2)),
            1 => {
                let at = next(context.len());
                context[at] = message(&format!("shortened {turn} \u{4f60}\u{597d}"));
            }
            2 => context.swap(0, turn % 2),
            3 => context.push(context[next(context.len())].clone()),
            _ => {}
        }
        context.push(message(&format!("turn {turn}")));
        context.push(json!({ "z": null, "a": 1.5, "role": "tool", "parts": [] }));
        let list = Value::from(context.clone());
        // Clients send either.
        let value = if turn % 2 == 0 {
            list.to_string().into()
        } else {
            list.clone()
        };
        let output =
            json!([{ "role": "assistant", "parts": [], "finish_reason": "stop", "n": turn }]);
        let out = store.send(
            T0 + turn as u64,
            json!({ "gen_ai.conversation.id": "run", "gen_ai.input.messages": value,
                "gen_ai.output.messages": output, "other": turn }),
        );
        assert_eq!(
            (out.accepted, out.rejected + out.storage_failed),
            (1, 0),
            "{out:?}"
        );
        sent.push((list, output));
    }
    let mut bodies = BTreeMap::new();
    for (attributes, body) in store.messages() {
        assert_eq!(attributes["vela.context.run"], "run");
        assert_eq!(attributes["vela.message.bytes"], body.to_string().len());
        let id = attributes["vela.message.id"].as_str().unwrap().to_owned();
        assert!(bodies.insert(id, body).is_none(), "stored twice");
    }
    let spans = store.spans();
    assert_eq!(spans.len(), sent.len());
    for (turn, (span, (input, output))) in spans.iter().zip(&sent).enumerate() {
        let read = |name: &str| -> Value {
            let ids = span[name].as_array().unwrap().iter();
            ids.map(|id| bodies[id.as_str().unwrap()].clone()).collect()
        };
        assert_eq!(&read("vela.context.input"), input);
        assert_eq!(&read("vela.context.output"), output);
        assert_eq!(span["other"], turn);
        assert!(span.get("gen_ai.input.messages").is_none());
    }
}

#[test]
fn a_message_says_what_it_is() {
    let mut store = Store::new("kinds", |_| {});
    let call = |id: &str, name: &str| json!({ "type": "tool_call", "id": id, "name": name });
    store.send(
        T0,
        json!({
            "gen_ai.system_instructions": [{ "type": "text", "content": "be brief" }],
            "gen_ai.tool.definitions": [{ "type": "function", "name": "read" }],
            "gen_ai.input.messages": [
                { "role": "assistant", "parts": [
                    { "type": "text", "content": "x" }, call("1", "read"), call("2", "read")] },
                { "role": "tool", "parts": [
                    { "type": "tool_call_response", "id": "1", "response": "y" }] }],
        }),
    );
    let mut found: Vec<_> = store.messages().into_iter().map(|m| m.0).collect();
    for attributes in &mut found {
        let attributes = attributes.as_object_mut().unwrap();
        // Without a conversation, a trace is a run.
        assert_eq!(
            attributes.remove("vela.context.run").unwrap(),
            "01".repeat(16)
        );
        assert_eq!(
            attributes
                .remove("vela.message.id")
                .unwrap()
                .as_str()
                .unwrap()
                .len(),
            32
        );
        attributes.remove("vela.message.bytes");
    }
    assert_eq!(
        Value::from(found),
        json!([
            { "vela.message.role": "system", "vela.message.type": "text" },
            { "vela.message.type": "tool", "vela.message.name": "read" },
            { "vela.message.role": "assistant", "vela.message.type": "text,tool_call",
              "vela.message.name": "read", "vela.message.tool_call_ids": ["1", "2"] },
            { "vela.message.role": "tool", "vela.message.type": "tool_call_response",
              "vela.message.tool_call_ids": ["1"] },
        ])
    );
}

/// Messages expire at most a day before a span that refers to them.
#[test]
fn messages_in_use_are_written_again() {
    let mut store = Store::new("again", |_| {});
    let context =
        || json!({ "gen_ai.conversation.id": "a", "gen_ai.input.messages": [message("m")] });
    for (at, copies) in [(T0, 1), (T0 + DAY, 1), (T0 + DAY + 1, 2), (T0 + DAY + 2, 2)] {
        assert_eq!(store.send(at, context()).accepted, 1);
        assert_eq!(store.messages().len(), copies, "{}", at - T0);
    }
    // Removed early, by the limit of the disk.
    let watermark = json!({ "pruned_effective_max_ms": T0 + DAY + 1 }).to_string();
    let path = store.dir.join("traces/_messages.agent").join("pruned.json");
    fs::write(path, watermark).unwrap();
    assert_eq!(store.send(T0 + DAY + 3, context()).accepted, 1);
    assert_eq!(store.messages().len(), 3);
    // Another run has messages of its own, and so has a restarted server.
    store.send(
        T0 + DAY + 3,
        json!({ "gen_ai.input.messages": [message("m")] }),
    );
    assert_eq!(store.messages().len(), 4);
}

#[test]
fn a_restarted_server_writes_messages_again() {
    let mut store = Store::new("restart", |_| {});
    let context = || json!({ "gen_ai.input.messages": [message("m")] });
    store.send(T0, context());
    store.manager.flush_all();
    assert!(store.manager.close_writers());
    let elsewhere = store.dir.join("elsewhere");
    drop(std::mem::replace(
        &mut store.manager,
        open(&elsewhere, |_| {}),
    ));
    store.manager = open(&store.dir.clone(), |_| {});
    store.send(T0 + 1, context());
    let messages = store.messages();
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[0], messages[1]);
}

#[test]
fn a_span_without_its_messages_is_not_acknowledged() {
    let mut store = Store::new("refused", |_| {});
    fs::write(store.dir.join("traces/_messages.agent"), "not a directory").unwrap();
    let out = store.send(T0, json!({ "gen_ai.input.messages": [message("m")] }));
    assert_eq!((out.accepted, out.storage_failed), (0, 1), "{out:?}");
    assert!(out.should_retry(), "{out:?}");
    assert_eq!(store.spans().len(), 0);
    assert_eq!(store.send(T0, json!({ "plain": 1 })).accepted, 1);
}

#[test]
fn secrets_leave_neither_text_nor_a_hash() {
    let mut store = Store::new("secrets", |_| {});
    let secret = "Bearer eyJhbGciOiJIUzI1NiJ9.c2VjcmV0c2VjcmV0.c2lnbmF0dXJl";
    let element = json!({ "role": "tool", "parts": [
        { "type": "text", "content": secret, "password": "hunter2" }] });
    for value in [json!([element]), json!([element]).to_string().into()] {
        store.send(T0, json!({ "gen_ai.input.messages": value }));
    }
    let messages = store.messages();
    assert_eq!(messages.len(), 1);
    let id = super::hex(&super::sha256(element.to_string().as_bytes())[..16]);
    let all = format!("{messages:?}{:?}", store.spans());
    assert!(all.contains("REDACTED"), "{all}");
    for gone in ["c2VjcmV0", "hunter2", &id] {
        assert!(!all.contains(gone), "{gone}: {all}");
    }
}

#[test]
fn large_contexts_fit_and_large_messages_are_cut() {
    let mut store = Store::new("large", |_| {});
    let mut input: Vec<_> = (0..40)
        .map(|i| message(&format!("{i} {}", "word ".repeat(20_000))))
        .collect();
    input.push(message(&"\u{1}\u{4f60}".repeat(500_000)));
    let out = store.send(T0, json!({ "gen_ai.input.messages": input }));
    assert_eq!(out.accepted, 1, "{out:?}");
    let messages = store.messages();
    assert_eq!(messages.len(), 41);
    let (attributes, body) = &messages[40];
    assert_eq!(attributes["vela.message.cut"], true);
    assert_eq!(
        attributes["vela.message.bytes"],
        input[40].to_string().len()
    );
    let body = body.as_str().unwrap();
    assert!(body.len() > 100_000 && input[40].to_string().starts_with(body));
}

#[test]
fn what_is_no_list_of_messages_stays() {
    let mut store = Store::new("stays", |_| {});
    for value in [
        json!("plain text"),
        json!("[1, 2]"),
        json!(["a"]),
        json!({ "a": 1 }),
        json!(3),
    ] {
        store.send(T0, json!({ "gen_ai.input.messages": value }));
        assert_eq!(
            store.spans().last().unwrap()["gen_ai.input.messages"],
            value
        );
    }
    assert_eq!(store.messages().len(), 0);
}

#[test]
fn without_room_for_a_stream_the_span_keeps_its_messages() {
    let mut store = Store::new("room", |config| config.storage.max_streams = 1);
    let context = json!({ "gen_ai.input.messages": [message("m")] });
    assert_eq!(store.send(T0, context.clone()).accepted, 1);
    assert_eq!(
        store.spans()[0]["gen_ai.input.messages"],
        context["gen_ai.input.messages"]
    );
    assert!(!store.dir.join("traces/_messages.agent").exists());
}

#[test]
fn readers_of_spans_do_not_find_messages() {
    let mut store = Store::new("readers", |_| {});
    store.send(T0, json!({ "gen_ai.input.messages": [message("m")] }));
    assert_eq!(store.messages().len(), 1);
    let mut found = Vec::new();
    for root in [store.dir.clone(), store.dir.join("traces")] {
        let visit = |stream: &Path| {
            found.push(stream.file_name().unwrap().to_owned());
            Ok(Vec::new())
        };
        let issues = vela_fs::visit_data_streams(&root, vela_fs::SignalFilter::All, None, visit);
        assert_eq!(issues.unwrap(), Vec::<String>::new());
    }
    assert_eq!(found, ["agent", "agent"]);
}
