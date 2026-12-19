//! What a series has in common with all queries that read it.
use super::{LabelSet, Series, data::target, label_bytes, labels};
use crate::fold::{Map, State};
use std::hash::{BuildHasher, Hash, Hasher};
use std::ops::Deref;
use std::sync::{Arc, LazyLock, Mutex, OnceLock, PoisonError, Weak};

/// Labels that know their hash, as tables of them are looked up more often than
/// labels are made.
#[derive(Clone, Debug)]
pub(super) struct Set(Arc<Inner>);
#[derive(Debug)]
struct Inner {
    labels: LabelSet,
    hash: u64,
    bytes: usize,
    order: OnceLock<Box<[u8]>>,
}
impl Set {
    /// What [`label_bytes`] gives.
    pub(super) fn bytes(&self) -> usize {
        self.0.bytes
    }
    /// Orders label sets as they order themselves, with a single comparison.
    pub(super) fn order(&self) -> &[u8] {
        self.0.order.get_or_init(|| order(&self.0.labels).into())
    }
}
impl From<LabelSet> for Set {
    fn from(labels: LabelSet) -> Self {
        Self(Arc::new(Inner {
            hash: State.hash_one(&labels),
            bytes: label_bytes(&labels),
            labels,
            order: OnceLock::new(),
        }))
    }
}
impl Deref for Set {
    type Target = LabelSet;
    fn deref(&self) -> &LabelSet {
        &self.0.labels
    }
}
impl Hash for Set {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u64(self.0.hash);
    }
}
impl PartialEq for Set {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
            || self.0.hash == other.0.hash && self.0.labels == other.0.labels
    }
}
impl Eq for Set {}

fn order(set: &LabelSet) -> Vec<u8> {
    let mut key = Vec::with_capacity(set.iter().map(|(k, v)| k.len() + v.len() + 4).sum());
    for text in set.iter().flat_map(|(k, v)| [k, v]) {
        for (i, part) in text.as_bytes().split(|b| *b == 0).enumerate() {
            if i > 0 {
                key.extend([0, 1]);
            }
            key.extend(part);
        }
        // A text is before those that it begins.
        key.extend([0, 0]);
    }
    key
}

/// What depends on nothing but the [`Series`].
#[derive(Debug)]
pub struct Identity {
    pub(super) labels: Set,
    /// The scrape target, if `vela pull` collected it.
    pub(super) target: Option<String>,
    json: OnceLock<Box<[u8]>>,
}
impl Identity {
    fn new(series: &Series) -> Self {
        let labels = labels(series);
        Self {
            target: target(series, &labels).cloned(),
            labels: labels.into(),
            json: OnceLock::new(),
        }
    }
    /// The series as JSON. `series` has to be the one that this is of.
    ///
    /// # Panics
    ///
    /// If it has no JSON, which every series has.
    #[must_use]
    pub fn json(&self, series: &Series) -> &[u8] {
        let json = || serde_json::to_vec(series).expect("series").into();
        self.json.get_or_init(json)
    }
    fn size(&self) -> usize {
        // The labels, and their text as JSON and as a key to sort by.
        2 * self.labels.bytes() + 512
    }
}

const MAX_MEMORY: usize = 16 << 20;
#[derive(Default)]
struct Cache {
    /// By the address of the series. No other one can get it while there is a
    /// weak pointer to it.
    all: Map<usize, (Weak<Series>, Arc<Identity>)>,
    bytes: usize,
}
static CACHE: LazyLock<Mutex<Cache>> = LazyLock::new(Mutex::default);

/// The identity of a series. Readers share series between queries, so that most
/// of them are known.
#[must_use]
pub fn identity(series: &Arc<Series>) -> Arc<Identity> {
    let address = Arc::as_ptr(series).addr();
    let cache = || CACHE.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some((_, known)) = cache().all.get(&address) {
        return Arc::clone(known);
    }
    let new = Arc::new(Identity::new(series));
    let mut cache = cache();
    if cache.bytes > MAX_MEMORY {
        cache.all.retain(|_, (series, _)| series.strong_count() > 0);
        cache.bytes = cache.all.values().map(|(_, known)| known.size()).sum();
        if cache.bytes > MAX_MEMORY / 2 {
            *cache = Cache::default();
        }
    }
    let entry = (Arc::downgrade(series), Arc::clone(&new));
    if cache.all.insert(address, entry).is_none() {
        cache.bytes += new.size();
    }
    new
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sort_keys_order_label_sets() {
        let words = [
            "", "\0", "\0\0", "\0a", "\u{1}", "a", "a\0", "a\0b", "ab", "b", "\u{e9}",
        ];
        let mut sets = vec![LabelSet::new()];
        for (i, k) in words.iter().enumerate() {
            for v in words {
                let mut set = LabelSet::from([((*k).into(), v.into())]);
                sets.push(set.clone());
                set.insert(words[(i + 4) % words.len()].into(), v.into());
                sets.push(set);
            }
        }
        for a in &sets {
            for b in &sets {
                assert_eq!(order(a).cmp(&order(b)), a.cmp(b), "{a:?} {b:?}");
                assert_eq!(Set::from(a.clone()) == Set::from(b.clone()), a == b);
            }
        }
    }

    /// Series come and go, and get the addresses of earlier ones.
    #[test]
    fn a_series_never_has_the_identity_of_another() {
        let series = |n: usize| {
            let text = format!(
                r#"{{"service":"s","resource":{{}},"resource_schema":"","scope":"",
                "scope_version":"","scope_schema":"","scope_labels":{{}},"name":"m{n}",
                "unit":"","labels":{{"n":"{n}","pad":"{}"}},"kind":"Gauge"}}"#,
                "x".repeat(3000)
            );
            Arc::new(serde_json::from_str::<Series>(&text).unwrap())
        };
        let kept: Vec<_> = (0..50).map(series).collect();
        for round in 0..200 {
            let some: Vec<_> = (0..40).map(|n| series(round * 40 + n)).collect();
            for series in some.iter().chain(&kept) {
                for _ in 0..2 {
                    let known = identity(series);
                    assert_eq!(*known.labels, labels(series));
                    assert_eq!(known.json(series), serde_json::to_vec(series).unwrap());
                }
            }
        }
        let cache = CACHE.lock().unwrap();
        assert!(cache.bytes <= MAX_MEMORY + 100_000 && cache.all.len() < 8_000);
    }
}
