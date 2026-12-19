//! The resource and scope groups that requests of logs and of spans have.
//!
//! `ResourceLogs` and `ResourceSpans`, and the `ScopeLogs` and `ScopeSpans` in
//! them, have their description in field 1, their members in field 2 and a
//! schema URL in field 3. A sender repeats the same descriptions in every
//! request, so the definitions made of them are kept by the bytes they were
//! made from.

use super::{
    Arc, DecodeBudget, DecodeContext, DecodeError, Definition, MAX_DECODED_BYTES,
    MAX_DEFINITION_BYTES, MAX_ITEMS_PER_REQUEST, MAX_LINE_BYTES, Map, ProtoErr, Value,
    decode_len_delimited, decode_string_bounded, encoding, estimate_map_bytes, merge_resource_pb,
    merge_scope_pb, require_ld, validate_pb_resource_wire, validate_pb_scope_wire,
    validate_pb_string_wire,
};
use std::collections::HashMap;
use std::hash::{BuildHasher, BuildHasherDefault, Hasher, RandomState};
use std::sync::{LazyLock, Mutex, PoisonError};

/// What takes the members of the groups.
pub(super) trait Sink {
    type Item;
    fn len(&self) -> usize;
    fn reject(&mut self, members: u64);
    fn push(&mut self, definition: Arc<Definition>, item: Self::Item);
    /// `None` if the member is well formed but not valid.
    fn decode(
        raw: &[u8],
        received_unix_nano: u64,
        budget: &mut DecodeBudget,
    ) -> Result<Option<Self::Item>, ProtoErr>;
    /// Validate a member that is not decoded.
    fn validate(raw: &[u8]) -> Result<(), ProtoErr>;
    /// Validate a scope group that is not decoded, and count its members.
    fn validate_scope(raw: &[u8]) -> Result<u64, ProtoErr>;
}

/// The fields of a group, none of them decoded.
#[derive(Default)]
struct Group<'a> {
    about: Option<&'a [u8]>,
    schema_url: Option<&'a [u8]>,
    members: u64,
    /// A description is in parts, which have to be merged.
    parts: bool,
}

impl<'a> Group<'a> {
    fn read(mut buf: &'a [u8]) -> Result<Self, ProtoErr> {
        let mut group = Self::default();
        while !buf.is_empty() {
            let (tag, wire) = encoding::decode_key(&mut buf)?;
            match tag {
                1 => {
                    require_ld(wire, "resource or scope")?;
                    let about = decode_len_delimited(&mut buf)?;
                    group.parts |= group.about.replace(about).is_some();
                }
                2 => {
                    require_ld(wire, "members of a resource or scope")?;
                    let _ = decode_len_delimited(&mut buf)?;
                    group.members += 1;
                }
                3 => {
                    require_ld(wire, "schema URL")?;
                    let url = decode_len_delimited(&mut buf)?;
                    group.parts |= group.schema_url.replace(url).is_some();
                }
                _ => encoding::skip_field(wire, tag, &mut buf, DecodeContext::default())?,
            }
        }
        Ok(group)
    }
}

/// The members of a valid group.
fn members(mut buf: &[u8]) -> impl Iterator<Item = Result<&[u8], ProtoErr>> {
    let mut next = move || {
        while !buf.is_empty() {
            let (tag, wire) = encoding::decode_key(&mut buf)?;
            if tag == 2 {
                require_ld(wire, "members of a resource or scope")?;
                return decode_len_delimited(&mut buf).map(Some);
            }
            encoding::skip_field(wire, tag, &mut buf, DecodeContext::default())?;
        }
        Ok(None)
    };
    std::iter::from_fn(move || next().transpose())
}

/// Decode a description into those of its fields that are known.
type Merge = fn(&[u8], &mut Option<Map<String, Value>>, &mut DecodeBudget) -> Result<(), ProtoErr>;

/// The description of a group.
struct About {
    fields: Option<Map<String, Value>>,
    schema_url: String,
    /// What decoding it takes of a budget.
    spent: usize,
    /// The bytes that it counts as in a request.
    cost: usize,
}

impl About {
    /// `None` if it takes more than `limit`. All of it is validated then too
    /// (R16#36).
    fn read(
        mut buf: &[u8],
        limit: usize,
        merge: Merge,
        validate: fn(&[u8]) -> Result<(), ProtoErr>,
    ) -> Result<Option<Self>, ProtoErr> {
        let mut budget = DecodeBudget::new(limit);
        let (mut fields, mut schema_url) = (None, String::new());
        let mut over = false;
        while !buf.is_empty() {
            let (tag, wire) = encoding::decode_key(&mut buf)?;
            let before = buf;
            let read = match tag {
                1 => {
                    require_ld(wire, "resource or scope")?;
                    let about = decode_len_delimited(&mut buf)?;
                    if over {
                        validate(about)?;
                        continue;
                    }
                    merge(about, &mut fields, &mut budget)
                }
                3 if over => validate_pb_string_wire(wire, &mut buf),
                3 => decode_string_bounded(wire, &mut buf, &mut budget).map(|url| schema_url = url),
                _ => {
                    encoding::skip_field(wire, tag, &mut buf, DecodeContext::default())?;
                    continue;
                }
            };
            match read {
                Err(ProtoErr::BudgetExceeded) => {
                    over = true;
                    buf = before;
                    if tag == 1 {
                        validate(decode_len_delimited(&mut buf)?)?;
                    } else {
                        validate_pb_string_wire(wire, &mut buf)?;
                    }
                }
                read => read?,
            }
        }
        Ok((!over).then(|| Self {
            cost: fields.as_ref().map_or(0, estimate_map_bytes) + schema_url.len(),
            spent: budget.spent(limit),
            fields,
            schema_url,
        }))
    }
}

/// A definition that was decoded before.
#[derive(Clone)]
struct Known {
    definition: Arc<Definition>,
    resource_spent: usize,
    scope_spent: usize,
    cost: usize,
}

/// For keys that are hashes already.
#[derive(Default)]
struct Hashed(u64);
impl Hasher for Hashed {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write(&mut self, _: &[u8]) {
        unreachable!("only for hashes")
    }
    fn write_u64(&mut self, hash: u64) {
        self.0 = hash;
    }
}

#[derive(Default)]
struct Shard {
    known: HashMap<u64, (Box<[u8]>, Known), BuildHasherDefault<Hashed>>,
    bytes: usize,
}

const SHARDS: usize = 16;
const MAX_SHARD_ENTRIES: usize = 1024;
const MAX_SHARD_BYTES: usize = 1024 * 1024;
/// A definition of more is made again each time.
const MAX_KEY_BYTES: usize = 16 * 1024;

/// The definitions that requests had, by the bytes they were decoded from. A
/// shard that is full starts again.
#[derive(Default)]
struct Definitions {
    hasher: RandomState,
    shards: [Mutex<Shard>; SHARDS],
}

static DEFINITIONS: LazyLock<Definitions> = LazyLock::new(Definitions::default);

impl Definitions {
    /// What a definition depends on. `None` if it is not kept.
    fn key(&self, resource: &Group<'_>, scope: &Group<'_>) -> Option<(u64, Vec<u8>)> {
        let parts = [
            resource.about,
            resource.schema_url,
            scope.about,
            scope.schema_url,
        ];
        let bytes = parts.iter().flatten().map(|part| part.len()).sum::<usize>();
        if resource.parts || scope.parts || bytes > MAX_KEY_BYTES {
            return None;
        }
        let mut key = Vec::with_capacity(bytes + 4 * parts.len());
        for part in parts {
            // No part is as long as the length of one that is absent.
            let len = part.map_or(u32::MAX, |part| part.len() as u32);
            key.extend(len.to_le_bytes());
            key.extend(part.unwrap_or_default());
        }
        Some((self.hasher.hash_one(&key[..]), key))
    }

    fn shard(&self, hash: u64) -> std::sync::MutexGuard<'_, Shard> {
        // The map uses the lowest and the highest bits.
        self.shards[(hash >> 32) as usize % SHARDS]
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn get(&self, (hash, key): &(u64, Vec<u8>)) -> Option<Known> {
        let shard = self.shard(*hash);
        let (bytes, known) = shard.known.get(hash)?;
        (**bytes == key[..]).then(|| known.clone())
    }

    fn insert(&self, (hash, key): (u64, Vec<u8>), known: Known) {
        let bytes = key.len() + 2 * known.cost + 512;
        let mut shard = self.shard(hash);
        if shard.known.len() >= MAX_SHARD_ENTRIES || shard.bytes + bytes > MAX_SHARD_BYTES {
            *shard = Shard::default();
        }
        shard.bytes += bytes;
        shard.known.insert(hash, (key.into(), known));
    }
}

/// The limits of a request, and what it has used of them.
struct Request {
    received_unix_nano: u64,
    limit: usize,
    definition_bytes: usize,
    decoded_bytes: usize,
}

/// Decode a request for `out`, within `max_decoded_bytes`.
pub(super) fn decode<S: Sink>(
    mut buf: &[u8],
    received_unix_nano: u64,
    max_decoded_bytes: usize,
    out: &mut S,
) -> Result<(), DecodeError> {
    if buf.len() > MAX_LINE_BYTES {
        return Err(DecodeError::TooLarge);
    }
    let mut request = Request {
        received_unix_nano,
        limit: max_decoded_bytes.min(MAX_DECODED_BYTES),
        definition_bytes: 0,
        decoded_bytes: 0,
    };
    while !buf.is_empty() {
        let (tag, wire) = encoding::decode_key(&mut buf)?;
        if tag == 1 {
            require_ld(wire, "resource groups of a request")?;
            request.resource(decode_len_delimited(&mut buf)?, out)?;
        } else {
            encoding::skip_field(wire, tag, &mut buf, DecodeContext::default())?;
        }
    }
    Ok(())
}

impl Request {
    /// What is left for a description.
    fn description_limit(&self) -> usize {
        let definitions = MAX_DEFINITION_BYTES.saturating_sub(self.definition_bytes);
        definitions.min(self.limit.saturating_sub(self.decoded_bytes))
    }

    fn resource<S: Sink>(&mut self, buf: &[u8], out: &mut S) -> Result<(), ProtoErr> {
        let limit = self.description_limit();
        let group = Group::read(buf)?;
        let read = || About::read(buf, limit, merge_resource_pb, validate_pb_resource_wire);
        if group.members == 0 {
            read()?;
            return Ok(());
        }
        let mut resource = None;
        for scope in members(buf) {
            let scope = scope?;
            let Some((definition, cost)) = self.definition(&group, limit, scope, || {
                if resource.is_none() {
                    resource = Some(read()?);
                }
                // A scope group has its own copy of the resource.
                Ok(resource
                    .as_ref()
                    .and_then(Option::as_ref)
                    .map(|about| About {
                        fields: about.fields.clone(),
                        schema_url: about.schema_url.clone(),
                        ..*about
                    }))
            })?
            else {
                // All that is skipped is validated, so that a malformed request
                // is an error still (R15#36).
                out.reject(S::validate_scope(scope)?);
                continue;
            };
            self.definition_bytes = self.definition_bytes.saturating_add(cost);
            self.decoded_bytes = self.decoded_bytes.saturating_add(cost);
            self.members(scope, &definition, out)?;
        }
        Ok(())
    }

    /// The definition of a scope group and its cost, if the limits allow it.
    /// `limit` is what was left for the resource.
    fn definition(
        &self,
        resource: &Group<'_>,
        limit: usize,
        buf: &[u8],
        about: impl FnOnce() -> Result<Option<About>, ProtoErr>,
    ) -> Result<Option<(Arc<Definition>, usize)>, ProtoErr> {
        let scope = Group::read(buf)?;
        let scope_limit = self.description_limit();
        let key = DEFINITIONS.key(resource, &scope);
        // Decoding takes the same of the limits each time.
        let known = key
            .as_ref()
            .and_then(|key| DEFINITIONS.get(key))
            .filter(|known| known.resource_spent <= limit && known.scope_spent <= scope_limit);
        let known = if let Some(known) = known {
            known
        } else {
            let Some(resource) = about()? else {
                return Ok(None);
            };
            let Some(scope) =
                About::read(buf, scope_limit, merge_scope_pb, validate_pb_scope_wire)?
            else {
                return Ok(None);
            };
            let known = Known {
                cost: resource.cost.saturating_add(scope.cost),
                resource_spent: resource.spent,
                scope_spent: scope.spent,
                definition: Arc::new(Definition {
                    resource: resource.fields,
                    resource_schema_url: resource.schema_url,
                    scope: scope.fields,
                    scope_schema_url: scope.schema_url,
                }),
            };
            if let Some(key) = key {
                DEFINITIONS.insert(key, known.clone());
            }
            known
        };
        if scope.members == 0 {
            return Ok(Some((known.definition, 0)));
        }
        let fits = self.definition_bytes.saturating_add(known.cost) <= MAX_DEFINITION_BYTES
            && self.decoded_bytes.saturating_add(known.cost) <= self.limit;
        Ok(fits.then_some((known.definition, known.cost)))
    }

    fn members<S: Sink>(
        &mut self,
        scope: &[u8],
        definition: &Arc<Definition>,
        out: &mut S,
    ) -> Result<(), ProtoErr> {
        for raw in members(scope) {
            let raw = raw?;
            if out.len() >= MAX_ITEMS_PER_REQUEST || self.decoded_bytes >= self.limit {
                S::validate(raw)?;
                out.reject(1);
                continue;
            }
            let left = self.limit.saturating_sub(self.decoded_bytes);
            let mut budget = DecodeBudget::new(left);
            match S::decode(raw, self.received_unix_nano, &mut budget) {
                Ok(Some(item)) => {
                    let cost = budget.spent(left).max(128);
                    if self.decoded_bytes.saturating_add(cost) > self.limit {
                        out.reject(1);
                        continue;
                    }
                    self.decoded_bytes = self.decoded_bytes.saturating_add(cost);
                    out.push(Arc::clone(definition), item);
                }
                Ok(None) => out.reject(1),
                Err(ProtoErr::BudgetExceeded) => {
                    S::validate(raw)?;
                    out.reject(1);
                }
                Err(err @ ProtoErr::Wire(_)) => return Err(err),
            }
        }
        Ok(())
    }
}
