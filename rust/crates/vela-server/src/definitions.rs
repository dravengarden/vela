//! What is stored of the resources and scopes of requests.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use vela_core::diagnostics::{Redaction, scrub_definition};
use vela_core::{Definition, sanitize_service_slug};
use vela_otlp::service_name_from_def;

/// A definition after redaction, and what depends only on it.
pub struct Stored {
    pub definition: Arc<Definition>,
    pub service: Arc<str>,
    /// The name of the stream, before the limit on streams.
    pub slug: Arc<str>,
    pub edits: Option<Box<Redaction>>,
    /// Its length as JSON, and as a line of a file.
    pub json_bytes: u64,
    pub line_bytes: u64,
    /// The length of what is kept, which can be the original definition too.
    kept_bytes: u64,
}

impl Stored {
    fn new(definition: &Arc<Definition>) -> Self {
        let mut clean = (**definition).clone();
        let edits = scrub_definition(&mut clean);
        let clean = if clean == **definition {
            Arc::clone(definition)
        } else {
            Arc::new(clean)
        };
        let json_bytes = |definition: &Definition| {
            serde_json::to_vec(definition).map_or(u64::MAX, |json| json.len() as u64)
        };
        let json = json_bytes(&clean);
        Self {
            service: service_name_from_def(&clean).into(),
            slug: sanitize_service_slug(&service_name_from_def(definition)).into(),
            edits,
            json_bytes: json,
            kept_bytes: if Arc::ptr_eq(&clean, definition) {
                json
            } else {
                json.saturating_add(json_bytes(definition))
            },
            line_bytes: clean.to_line(u32::MAX).len() as u64 + 1,
            definition: clean,
        }
    }
}

/// The definitions of a request by the address of [`Stored::definition`].
pub type Batch = HashMap<usize, Arc<Stored>>;

/// The definitions of the last requests. The decoder gives the same [`Arc`] for
/// the same bytes of a request, and this keeps it, so that no other definition
/// has its address. All of it starts again when it is full.
#[derive(Default)]
pub struct Definitions(Mutex<Known>);

#[derive(Default)]
struct Known {
    by_address: HashMap<usize, (Arc<Definition>, Arc<Stored>)>,
    bytes: u64,
}

impl Definitions {
    const MAX_ENTRIES: usize = 16 * 1024;
    /// Of JSON, which takes a few times as much in memory.
    const MAX_BYTES: u64 = 4 * 1024 * 1024;

    /// Replace the definitions of a request with what is stored of them.
    pub fn scrub<T>(&self, batch: &mut [(Arc<Definition>, T)]) -> Batch {
        let mut found: HashMap<usize, (Arc<Definition>, Option<Arc<Stored>>)> = HashMap::new();
        for (definition, _) in &*batch {
            found
                .entry(Arc::as_ptr(definition) as usize)
                .or_insert_with(|| (Arc::clone(definition), None));
        }
        let lock = || self.0.lock().unwrap_or_else(PoisonError::into_inner);
        {
            let known = lock();
            for (address, (_, stored)) in &mut found {
                *stored = known.by_address.get(address).map(|(_, s)| Arc::clone(s));
            }
        }
        let mut new = Vec::new();
        let found = found
            .into_iter()
            .map(|(address, (definition, stored))| {
                let stored = stored.unwrap_or_else(|| {
                    let stored = Arc::new(Stored::new(&definition));
                    new.push((address, definition, Arc::clone(&stored)));
                    stored
                });
                (address, stored)
            })
            .collect::<HashMap<_, _>>();
        if !new.is_empty() {
            let mut known = lock();
            for (address, definition, stored) in new {
                let bytes = stored.kept_bytes;
                if bytes > Self::MAX_BYTES / 64 {
                    continue;
                }
                if known.by_address.len() >= Self::MAX_ENTRIES
                    || known.bytes + bytes > Self::MAX_BYTES
                {
                    *known = Known::default();
                }
                known.bytes += bytes;
                known.by_address.insert(address, (definition, stored));
            }
        }
        for (definition, _) in batch {
            let stored = &found[&(Arc::as_ptr(definition) as usize)];
            *definition = Arc::clone(&stored.definition);
        }
        found
            .into_values()
            .map(|stored| (Arc::as_ptr(&stored.definition) as usize, stored))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn definition(name: &str, host: &str) -> Arc<Definition> {
        let attributes = json!({ "service.name": name, "host.name": host });
        let mut definition = Definition::service(name);
        let resource = definition.resource.as_mut().unwrap();
        resource.insert("attributes".into(), attributes);
        Arc::new(definition)
    }

    #[test]
    fn known_definitions_are_the_same_as_new_ones() {
        let known = Definitions::default();
        let given = [
            definition("api", "a"),
            definition("api", "192.0.2.10"),
            definition("Bearer example_token", "a"),
        ];
        for _ in 0..3 {
            let mut batch: Vec<_> = given
                .iter()
                .chain(&given)
                .map(|d| (d.clone(), ()))
                .collect();
            let stored = known.scrub(&mut batch);
            assert_eq!(stored.len(), given.len());
            for ((clean, ()), raw) in batch.iter().zip(given.iter().chain(&given)) {
                let stored = &stored[&(Arc::as_ptr(clean) as usize)];
                let mut expected = (**raw).clone();
                let edits = scrub_definition(&mut expected);
                assert_eq!(**clean, expected);
                assert!(Arc::ptr_eq(&stored.definition, clean));
                assert_eq!(stored.edits, edits);
                assert_eq!(*stored.service, *service_name_from_def(&expected));
                assert_eq!(
                    *stored.slug,
                    *sanitize_service_slug(&service_name_from_def(raw))
                );
                assert_eq!(
                    stored.line_bytes,
                    expected.to_line(u32::MAX).len() as u64 + 1
                );
            }
        }
        // Addresses are used again, but not while they are known.
        for i in 0..40_000 {
            let host = format!("host-{i}");
            let mut batch = [(definition("api", &host), ())];
            let stored = known.scrub(&mut batch);
            let clean = &batch[0].0;
            let attributes = &clean.resource.as_ref().unwrap()["attributes"];
            assert_eq!(attributes["host.name"], Value::from(host));
            assert!(stored.contains_key(&(Arc::as_ptr(clean) as usize)));
        }
        // What is stored of a definition can be much less than what is kept.
        let secret = |i: usize| {
            let mut secret = Definition::service("api");
            let text = format!("{i}").repeat(2 * Definitions::MAX_BYTES as usize / 64);
            let resource = secret.resource.as_mut().unwrap();
            resource.insert("attributes".into(), json!({ "password": text }));
            Arc::new(secret)
        };
        let secrets: Vec<_> = (0..4).map(secret).collect();
        for secret in &secrets {
            let stored = known.scrub(&mut [(secret.clone(), ())]);
            assert!(stored.values().all(|stored| stored.json_bytes < 1000));
            assert_eq!(Arc::strong_count(secret), 1);
        }
        let known = known.0.lock().unwrap();
        assert!(known.by_address.len() <= Definitions::MAX_ENTRIES);
        assert!(known.bytes <= Definitions::MAX_BYTES);
    }
}
