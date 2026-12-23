//! Takes the messages out of the spans of model requests. Each is stored once
//! for its run, and the span keeps the list of their ids.

use crate::store_manager::sha256;
use serde_json::{Map, Value};
use std::collections::{BTreeSet, HashMap};
use std::sync::{Mutex, PoisonError};
use vela_core::LogRecord;

pub const EVENT: &str = "vela.message";
/// Attributes with messages, and those with their ids.
const PARTS: [(&str, &str); 4] = [
    ("gen_ai.system_instructions", "vela.context.instructions"),
    ("gen_ai.tool.definitions", "vela.context.tools"),
    ("gen_ai.input.messages", "vela.context.input"),
    ("gen_ai.output.messages", "vela.context.output"),
];
const RUN: &str = "vela.context.run";
/// A message is written again after this, so that it expires hardly before the
/// spans that refer to it. Readers look back as far.
const REWRITE_MS: u64 = 24 * 60 * 60 * 1_000;
/// Of a record, for all but its body.
const OVERHEAD: usize = 4 * 1024;

pub fn has_messages(span: &LogRecord) -> bool {
    PARTS
        .iter()
        .any(|(from, _)| span.attributes.contains_key(*from))
}

/// Of a message in the run of a stream.
type Key = [u8; 16];

/// When messages were written. Without it they are written again, and readers
/// take one of them.
#[derive(Default)]
pub struct Written(Mutex<HashMap<Key, u64>>);

impl Written {
    const MAX_ENTRIES: usize = 1 << 17;

    fn has(&self, key: &Key, since_ms: u64) -> bool {
        let known = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        known.get(key).is_some_and(|written| *written >= since_ms)
    }

    pub fn add(&self, keys: impl IntoIterator<Item = (Key, u64)>) {
        let mut known = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        for (key, at) in keys {
            if known.len() >= Self::MAX_ENTRIES {
                let old = at.saturating_sub(REWRITE_MS);
                known.retain(|_, written| *written >= old);
                if known.len() >= Self::MAX_ENTRIES {
                    known.clear();
                }
            }
            let written = known.entry(key).or_default();
            *written = at.max(*written);
        }
    }
}

/// Where the messages of a span go.
pub struct Target<'a> {
    pub stream: &'a str,
    pub max_age_ms: u64,
    /// Records up to this time are gone from the stream.
    pub pruned_ms: Option<u64>,
    pub max_record_bytes: usize,
}

/// The context of one span.
pub struct Context {
    run: String,
    lists: Vec<(&'static str, &'static str, Vec<Value>)>,
    /// Those that have to be written before the span.
    pub messages: Vec<(Key, LogRecord)>,
    pub time_ms: u64,
}

impl Context {
    /// `None` if the span has no messages.
    pub fn of(span: &LogRecord, target: &Target<'_>, written: &Written) -> Option<Self> {
        let run = match span.attributes.get("gen_ai.conversation.id") {
            Some(Value::String(run)) if !run.is_empty() => run.clone(),
            _ => span.trace_id.clone()?,
        };
        let time_ms = span.effective_unix_nano() / 1_000_000;
        let mut since_ms = time_ms.saturating_sub(match target.max_age_ms {
            0 => REWRITE_MS,
            max_age => REWRITE_MS.min(max_age / 4),
        });
        if let Some(pruned) = target.pruned_ms {
            since_ms = since_ms.max(pruned + 1);
        }
        let mut context = Self {
            run,
            lists: Vec::new(),
            messages: Vec::new(),
            time_ms,
        };
        let mut new = BTreeSet::new();
        for (from, to) in PARTS {
            let Some(value) = span.attributes.get(from) else {
                continue;
            };
            let parsed;
            let elements = match value {
                Value::Array(elements) => elements,
                Value::String(text) => match serde_json::from_str(text) {
                    Ok(Value::Array(elements)) => {
                        parsed = elements;
                        &parsed
                    }
                    _ => continue,
                },
                _ => continue,
            };
            if !elements.iter().all(Value::is_object) {
                continue;
            }
            let mut ids = Vec::with_capacity(elements.len());
            for element in elements {
                let text = element.to_string();
                let id = hex(&sha256(text.as_bytes())[..16]);
                let key = key(target.stream, &context.run, &id);
                if !written.has(&key, since_ms) && new.insert(key) {
                    let record = context.message(span, from, &id, element, &text, target);
                    context.messages.push((key, record));
                }
                ids.push(id.into());
            }
            context.lists.push((from, to, ids));
        }
        (!context.lists.is_empty()).then_some(context)
    }

    /// Puts the lists in the place of the messages.
    pub fn apply(self, span: &mut LogRecord) {
        for (from, to, ids) in self.lists {
            span.attributes.remove(from);
            span.attributes.insert(to.into(), ids.into());
        }
        span.attributes.insert(RUN.into(), self.run.into());
    }

    fn message(
        &self,
        span: &LogRecord,
        from: &str,
        id: &str,
        element: &Value,
        text: &str,
        target: &Target<'_>,
    ) -> LogRecord {
        let mut attributes = Map::new();
        let mut set = |name: &str, value: Value| {
            attributes.insert(format!("vela.message.{name}"), value);
        };
        set("id", id.into());
        set("bytes", text.len().into());
        let parts = element.get("parts").and_then(Value::as_array);
        let parts = parts.map_or(std::slice::from_ref(element), Vec::as_slice);
        let distinct = |name: &str| {
            let mut found: Vec<&str> = Vec::new();
            for text in parts.iter().filter_map(|part| part[name].as_str()) {
                if !found.contains(&text) {
                    found.push(text);
                }
            }
            found
        };
        let role = match from {
            "gen_ai.tool.definitions" => None,
            "gen_ai.system_instructions" => Some("system"),
            _ => element["role"].as_str(),
        };
        if let Some(role) = role {
            set("role", role.into());
        }
        let types = distinct("type").join(",");
        if from == "gen_ai.tool.definitions" {
            set("type", "tool".into());
        } else if !types.is_empty() {
            set("type", types.into());
        }
        let names = distinct("name").join(",");
        if !names.is_empty() {
            set("name", names.into());
        }
        let calls = distinct("id");
        if from.ends_with(".messages") && !calls.is_empty() {
            set("tool_call_ids", calls.into());
        }
        let room = target.max_record_bytes.saturating_sub(OVERHEAD);
        let body = if text.len() <= room {
            element.clone()
        } else {
            set("cut", true.into());
            beginning(text, room).into()
        };
        attributes.insert(RUN.into(), self.run.as_str().into());
        LogRecord {
            event_name: Some(EVENT.into()),
            time_unix_nano: Some(span.effective_unix_nano()),
            received_unix_nano: span.received_unix_nano,
            body: Some(body),
            attributes,
            ..LogRecord::default()
        }
    }
}

/// As much of a text as fits into `room` as a JSON string.
fn beginning(text: &str, room: usize) -> &str {
    let mut end = room.min(text.len());
    loop {
        end = text.floor_char_boundary(end);
        let bytes = serde_json::to_string(&text[..end]).map_or(0, |json| json.len());
        if bytes <= room {
            return &text[..end];
        }
        end /= 2;
    }
}

fn key(stream: &str, run: &str, id: &str) -> Key {
    let hash = sha256(format!("{stream}\0{run}\0{id}").as_bytes());
    std::array::from_fn(|i| hash[i])
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes.iter().fold(String::new(), |mut text, byte| {
        let _ = write!(text, "{byte:02x}");
        text
    })
}

#[cfg(test)]
mod tests;
