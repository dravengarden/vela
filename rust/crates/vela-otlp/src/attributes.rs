//! Attributes of metric points. A producer sends the same ones with every request, so
//! decode their bytes once and share the result from then on.
use serde_json::Value;
use std::{
    cell::RefCell,
    collections::{BTreeMap, HashMap},
    hash::{BuildHasher, Hasher},
    num::NonZeroU64,
    sync::{Arc, LazyLock, PoisonError, RwLock},
};

type Pairs = BTreeMap<String, Value>;

const EMPTY_NAME: NonZeroU64 = NonZeroU64::new(1).unwrap();

#[derive(Clone, Default)]
struct FastHashState;

impl BuildHasher for FastHashState {
    type Hasher = FastHasher;
    fn build_hasher(&self) -> FastHasher {
        static SEED: LazyLock<[u64; 3]> = LazyLock::new(|| {
            let r = std::hash::RandomState::new();
            [r.hash_one(0u64), r.hash_one(1u64), r.hash_one(2u64)]
        });
        FastHasher(SEED[0], SEED[1], SEED[2])
    }
}

struct FastHasher(u64, u64, u64);

#[inline]
fn mix(a: u64, b: u64) -> u64 {
    let x = u128::from(a).wrapping_mul(u128::from(b));
    (x as u64) ^ ((x >> 64) as u64)
}

impl Hasher for FastHasher {
    fn write(&mut self, bytes: &[u8]) {
        let (chunks, rest) = bytes.as_chunks::<8>();
        for c in chunks {
            self.0 = mix(self.0 ^ u64::from_le_bytes(*c), self.1);
        }
        if !rest.is_empty() {
            let mut last = [0u8; 8];
            last[..rest.len()].copy_from_slice(rest);
            self.0 = mix(self.0 ^ u64::from_le_bytes(last), self.2);
        }
        self.0 ^= bytes.len() as u64;
    }
    fn finish(&self) -> u64 {
        mix(self.0, self.2)
    }
}

/// A cheap copy of the attributes of a point.
#[derive(Debug, Clone)]
pub struct Attributes {
    pairs: Arc<Pairs>,
    name: Option<NonZeroU64>,
}

impl Default for Attributes {
    fn default() -> Self {
        Self::empty()
    }
}

impl Attributes {
    /// Shared singleton for points with no attributes (zero allocation, cached identity).
    #[must_use]
    pub fn empty() -> Self {
        static EMPTY: LazyLock<Arc<Pairs>> = LazyLock::new(|| Arc::new(BTreeMap::new()));
        Self {
            pairs: Arc::clone(&EMPTY),
            name: Some(EMPTY_NAME),
        }
    }

    /// A name that no other attributes get while the process runs. The same
    /// attributes can have several names or none.
    #[must_use]
    pub fn name(&self) -> Option<NonZeroU64> {
        self.name
    }
    /// Add or replace a pair.
    pub fn insert(&mut self, key: String, value: Value) {
        self.name = None;
        Arc::make_mut(&mut self.pairs).insert(key, value);
    }
}
impl std::ops::Deref for Attributes {
    type Target = Pairs;
    fn deref(&self) -> &Pairs {
        &self.pairs
    }
}
impl PartialEq for Attributes {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.pairs, &other.pairs) || self.pairs == other.pairs
    }
}
impl From<Pairs> for Attributes {
    fn from(pairs: Pairs) -> Self {
        if pairs.is_empty() {
            return Self::empty();
        }
        Self {
            pairs: Arc::new(pairs),
            name: None,
        }
    }
}
impl<const N: usize> From<[(String, Value); N]> for Attributes {
    fn from(pairs: [(String, Value); N]) -> Self {
        Pairs::from(pairs).into()
    }
}
impl FromIterator<(String, Value)> for Attributes {
    fn from_iter<T: IntoIterator<Item = (String, Value)>>(pairs: T) -> Self {
        Pairs::from_iter(pairs).into()
    }
}

/// For the whole process.
const MAX_BYTES: usize = 8 << 20;

/// The memory that an entry takes. The parsed form takes about what it costs in
/// the budget of a request, and nodes of the tree.
fn charge(wire: &[u8], attributes: &Pairs, cost: usize) -> usize {
    512 + wire.len() + cost * 2 + attributes.len() * 64
}

struct Cache {
    known: HashMap<Box<[u8]>, (Attributes, usize), FastHashState>,
    names: u64,
    used: usize,
    refused: usize,
}
impl Default for Cache {
    fn default() -> Self {
        Self {
            known: HashMap::with_hasher(FastHashState),
            // Reserve 1 for `Attributes::empty()`.
            names: EMPTY_NAME.get(),
            used: 0,
            refused: 0,
        }
    }
}
impl Cache {
    fn insert(&mut self, wire: &[u8], pairs: Pairs, cost: usize) -> Attributes {
        if pairs.is_empty() {
            return Attributes::empty();
        }
        let mut attributes = Attributes {
            pairs: Arc::new(pairs),
            name: None,
        };
        let charge = charge(wire, &attributes, cost);
        if self.used + charge > MAX_BYTES {
            // Keep what is there until as many others were wanted. Producers that
            // send too many different ones do not push out everything each time.
            self.refused += 1;
            if self.refused <= self.known.len() || charge > MAX_BYTES {
                return attributes;
            }
            *self = Self {
                names: self.names,
                ..Self::default()
            };
        }
        self.names += 1;
        attributes.name = NonZeroU64::new(self.names);
        self.used += charge;
        self.known.insert(wire.into(), (attributes.clone(), cost));
        attributes
    }
}
static CACHE: RwLock<Option<Cache>> = RwLock::new(None);

/// For one thread.
const MAX_LOCAL_BYTES: usize = 512 << 10;

/// Copies of some attributes that only one thread uses. Threads that decode the
/// same attributes at a time would otherwise wait for each other at every point,
/// as each copy of shared attributes is counted.
#[derive(Default)]
struct Local {
    places: HashMap<Arc<[u8]>, usize, FastHashState>,
    entries: Vec<LocalEntry>,
    /// The entry that was wanted last.
    last: usize,
    used: usize,
    refused: usize,
}
struct LocalEntry {
    wire: Arc<[u8]>,
    attributes: Attributes,
    cost: usize,
    /// The entry that was wanted after this one the last time.
    next: usize,
}
impl Local {
    fn get(&mut self, wire: &[u8]) -> Option<(Attributes, usize)> {
        let place = *self.places.get(wire)?;
        self.entries[self.last].next = place;
        Some(self.at(place))
    }
    fn at(&mut self, place: usize) -> (Attributes, usize) {
        self.last = place;
        let entry = &self.entries[place];
        (entry.attributes.clone(), entry.cost)
    }
    fn insert(&mut self, wire: &[u8], attributes: &Attributes, cost: usize) {
        if attributes.name.is_none() {
            return;
        }
        let charge = charge(wire, attributes, cost);
        if self.used + charge > MAX_LOCAL_BYTES {
            // As for the cache of the process.
            self.refused += 1;
            if self.refused <= self.entries.len() || charge > MAX_LOCAL_BYTES {
                return;
            }
            *self = Self::default();
        }
        self.used += charge;
        let wire = Arc::<[u8]>::from(wire);
        let place = self.entries.len();
        if let Some(last) = self.entries.get_mut(self.last) {
            last.next = place;
        }
        self.last = place;
        self.places.insert(Arc::clone(&wire), place);
        self.entries.push(LocalEntry {
            wire,
            attributes: Attributes {
                pairs: Arc::new(Pairs::clone(&attributes.pairs)),
                name: attributes.name,
            },
            cost,
            next: 0,
        });
    }
}
thread_local! {
    static LOCAL: RefCell<Local> = RefCell::default();
}

/// Producers send the same points in the same order. So `message` mostly starts
/// with the attributes that followed the last ones before, which neither have to
/// be parsed nor looked up. `ends` tells if they end at a place. Also returns what
/// decoding them costs, and their length.
pub(crate) fn following(
    message: &[u8],
    ends: impl FnOnce(usize) -> bool,
) -> Option<(Attributes, usize, usize)> {
    LOCAL.with_borrow_mut(|local| {
        let place = local.entries.get(local.last)?.next;
        let wire = &local.entries[place].wire;
        let len = wire.len();
        (message.starts_with(wire) && ends(len)).then(|| {
            let (attributes, cost) = local.at(place);
            (attributes, cost, len)
        })
    })
}

/// The attributes with these bytes and what decoding them costs. The result of
/// `decode` must depend on nothing but the bytes.
pub(crate) fn decoded<E>(
    wire: &[u8],
    decode: impl FnOnce() -> Result<(Pairs, usize), E>,
) -> Result<(Attributes, usize), E> {
    if wire.is_empty() {
        return Ok((Attributes::empty(), 0));
    }
    if let Some(known) = LOCAL.with_borrow_mut(|local| local.get(wire)) {
        return Ok(known);
    }
    let (attributes, cost) = shared(wire, decode)?;
    LOCAL.with_borrow_mut(|local| local.insert(wire, &attributes, cost));
    Ok((attributes, cost))
}
fn shared<E>(
    wire: &[u8],
    decode: impl FnOnce() -> Result<(Pairs, usize), E>,
) -> Result<(Attributes, usize), E> {
    if let Some(known) = CACHE
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .as_ref()
        .and_then(|c| c.known.get(wire).cloned())
    {
        return Ok(known);
    }
    let (pairs, cost) = decode()?;
    let mut guard = CACHE.write().unwrap_or_else(PoisonError::into_inner);
    let cache = guard.get_or_insert_default();
    if let Some(known) = cache.known.get(wire).cloned() {
        return Ok(known);
    }
    let attributes = cache.insert(wire, pairs, cost);
    Ok((attributes, cost))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decoded_attributes_are_bounded_and_names_are_unique() {
        let mut cache = Cache::default();
        let mut names = std::collections::HashSet::new();
        names.insert(EMPTY_NAME);
        for i in (0..20_000_u32).chain(0..20_000) {
            let pairs = Pairs::from([("k".into(), i.into())]);
            let kept = cache.insert(&i.to_le_bytes(), pairs.clone(), 40);
            assert_eq!(*kept, pairs);
            assert!(kept.name().is_none_or(|name| names.insert(name)));
            assert!(cache.used <= MAX_BYTES);
        }
        assert!(cache.known.len() > 100);
        let (mut known, _) = cache.known.values().next().unwrap().clone();
        let before = known.clone();
        known.insert("other".into(), 1.into());
        assert!(known.name().is_none() && known != before);
    }

    #[test]
    fn a_guess_is_only_taken_if_it_is_right() {
        let decode = |wire: &[u8]| {
            let number = wire[0].into();
            decoded(wire, || {
                Ok::<_, ()>((Pairs::from([("k".to_owned(), number)]), 40))
            })
            .unwrap()
        };
        let all: Vec<_> = (0..9_u8).map(|i| vec![i; 1 + usize::from(i)]).collect();
        let first: Vec<_> = all.iter().map(|wire| decode(wire)).collect();
        decode(&all[0]);
        for (wire, (attributes, cost)) in all.iter().zip(&first).skip(1).cycle().take(8) {
            let message = [wire, &b"rest"[..]].concat();
            assert!(following(&message, |_| false).is_none());
            assert!(following(&message[..wire.len() - 1], |_| true).is_none());
            assert!(following(&[b"x", &message[..]].concat(), |_| true).is_none());
            let (found, found_cost, len) = following(&message, |len| len == wire.len()).unwrap();
            assert_eq!((&found, found.name()), (attributes, attributes.name()));
            assert_eq!((found_cost, len), (*cost, wire.len()));
        }
        // Another thread shares the name.
        let wire = &all[3];
        let other = std::thread::scope(|s| s.spawn(|| decode(wire)).join().unwrap());
        assert_eq!((&other.0, other.0.name()), (&first[3].0, first[3].0.name()));
    }

    #[test]
    fn local_copies_are_bounded() {
        let mut local = Local::default();
        for i in (0..3000_u32).chain(0..3000) {
            let mut attributes = Attributes::from(Pairs::from([("k".into(), i.into())]));
            attributes.name = NonZeroU64::new(2 + u64::from(i));
            let wire = i.to_le_bytes();
            let known = local.get(&wire);
            assert!(known.is_none_or(|(known, cost)| known == attributes && cost == 40));
            local.insert(&wire, &attributes, 40);
            assert!(local.used <= MAX_LOCAL_BYTES);
        }
        assert!(local.entries.len() > 100);
    }
}
