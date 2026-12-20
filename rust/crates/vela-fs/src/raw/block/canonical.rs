//! The canonical JSON of a series, read in place. A dictionary has thousands of
//! them, and most are neither new nor wanted.
use super::{Hash, label};
use vela_core::raw::{Kind, Labels, Series, Temporality};

/// Parts of a canonical text.
pub(in crate::raw) struct Parts<'a> {
    pub service: &'a str,
    resource: Labels,
    resource_schema: &'a str,
    scope: &'a str,
    scope_version: &'a str,
    scope_schema: &'a str,
    scope_labels: Labels,
    unit: &'a str,
    pub(super) kind: Kind,
    pub name: &'a str,
    /// Names without quotes, and values as JSON.
    labels: Vec<(&'a str, &'a str)>,
}
impl Parts<'_> {
    pub(in crate::raw) fn matches(&self, key: &str, value: &str) -> bool {
        self.labels
            .iter()
            .any(|&(k, v)| k == key && &v[1..v.len() - 1] == value)
    }
    /// As [`super::labels`].
    pub fn keys(&self) -> Vec<Hash> {
        let mut keys = Vec::with_capacity(self.labels.len() + 2);
        keys.push(label(0, &[], self.name.as_bytes()));
        keys.push(label(1, &[], self.service.as_bytes()));
        let labels = self.labels.iter();
        keys.extend(labels.map(|(k, v)| label(2, k.as_bytes(), v.as_bytes())));
        keys.sort_unstable();
        keys.dedup();
        keys
    }
}
/// The series at the beginning of a text, and its length. Returns nothing if it
/// is not canonical, and also for rare canonical ones: with escaped characters,
/// or with labels that are not strings.
pub(in crate::raw) fn parts(text: &str) -> Option<(Parts<'_>, usize)> {
    scan::<false>(text)
}

/// Collect owned maps only when a reader needs the full series.
fn scan<const BUILD: bool>(text: &str) -> Option<(Parts<'_>, usize)> {
    let mut at = Scanner(text);
    at.literal("{\"service\":")?;
    let service = at.string()?;
    at.literal(",\"resource\":")?;
    let resource = at.attributes::<BUILD>()?;
    at.literal(",\"resource_schema\":")?;
    let resource_schema = at.string()?;
    at.literal(",\"scope\":")?;
    let scope = at.string()?;
    at.literal(",\"scope_version\":")?;
    let scope_version = at.string()?;
    at.literal(",\"scope_schema\":")?;
    let scope_schema = at.string()?;
    at.literal(",\"scope_labels\":")?;
    let scope_labels = at.attributes::<BUILD>()?;
    at.literal(",\"name\":")?;
    let name = at.string()?;
    at.literal(",\"unit\":")?;
    let unit = at.string()?;
    at.literal(",\"labels\":")?;
    let mut labels = vec![];
    at.map(|k, v| labels.push((k, v)))?;
    at.literal(",\"kind\":")?;
    let kind = if at.literal("\"Gauge\"").is_some() {
        Kind::Gauge
    } else if at.literal("{\"Sum\":{\"temporality\":").is_some() {
        let temporality = at.temporality()?;
        at.literal(",\"monotonic\":")?;
        let monotonic = at.literal("true").is_some();
        if !monotonic {
            at.literal("false")?;
        }
        at.literal("}}")?;
        Kind::Sum {
            temporality,
            monotonic,
        }
    } else {
        let exponential = at.literal("{\"Exponential\":").is_some();
        if !exponential {
            at.literal("{\"Explicit\":")?;
        }
        let t = at.temporality()?;
        at.literal("}")?;
        if exponential {
            Kind::Exponential(t)
        } else {
            Kind::Explicit(t)
        }
    };
    at.literal("}")?;
    let parts = Parts {
        service,
        resource,
        resource_schema,
        scope,
        scope_version,
        scope_schema,
        scope_labels,
        unit,
        kind,
        name,
        labels,
    };
    Some((parts, text.len() - at.0.len()))
}
/// As [`parts`], for a text that has nothing else.
pub(super) fn whole(text: &[u8]) -> Option<Parts<'_>> {
    let text = std::str::from_utf8(text).ok()?;
    parts(text).and_then(|(parts, len)| (len == text.len()).then_some(parts))
}

pub(super) fn series(text: &[u8]) -> Option<Series> {
    let (p, len) = scan::<true>(std::str::from_utf8(text).ok()?)?;
    if len != text.len() {
        return None;
    }
    Some(Series {
        service: p.service.into(),
        resource: p.resource.into(),
        resource_schema: p.resource_schema.into(),
        scope: p.scope.into(),
        scope_version: p.scope_version.into(),
        scope_schema: p.scope_schema.into(),
        scope_labels: p.scope_labels,
        name: p.name.into(),
        unit: p.unit.into(),
        kind: p.kind,
        labels: p
            .labels
            .into_iter()
            .map(|(k, v)| (k.into(), v[1..v.len() - 1].into()))
            .collect(),
    })
}

struct Scanner<'a>(&'a str);
impl<'a> Scanner<'a> {
    fn literal(&mut self, text: &str) -> Option<()> {
        self.0 = self.0.strip_prefix(text)?;
        Some(())
    }
    fn temporality(&mut self) -> Option<Temporality> {
        if self.literal("\"Delta\"").is_some() {
            Some(Temporality::Delta)
        } else {
            self.literal("\"Cumulative\"")?;
            Some(Temporality::Cumulative)
        }
    }
    fn attributes<const BUILD: bool>(&mut self) -> Option<Labels> {
        let mut values = Labels::new();
        self.map(|key, v| {
            if BUILD {
                values.insert(key.into(), v[1..v.len() - 1].into());
            }
        })?;
        Some(values)
    }
    /// A string with its quotes.
    fn quoted(&mut self) -> Option<&'a str> {
        self.0.strip_prefix('"')?;
        let end = 1 + self.0.as_bytes()[1..]
            .iter()
            .position(|b| matches!(b, b'"' | b'\\' | 0..0x20))?;
        if self.0.as_bytes()[end] != b'"' {
            return None;
        }
        let (text, rest) = self.0.split_at(end + 1);
        self.0 = rest;
        Some(text)
    }
    fn string(&mut self) -> Option<&'a str> {
        self.quoted().map(|s| &s[1..s.len() - 1])
    }
    /// An object with strings, in the order of its keys.
    fn map(&mut self, mut visit: impl FnMut(&'a str, &'a str)) -> Option<()> {
        self.literal("{")?;
        if self.literal("}").is_some() {
            return Some(());
        }
        let mut last = None;
        loop {
            let key = self.string()?;
            if last.is_some_and(|last| last >= key) {
                return None;
            }
            last = Some(key);
            self.literal(":")?;
            visit(key, self.quoted()?);
            if self.literal(",").is_none() {
                return self.literal("}");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use vela_core::raw::{Kind, Series, Temporality};

    #[test]
    fn borrowed_labels_agree_with_parsed_filters_and_posting_bytes() {
        use super::super::{hash, put};
        use crate::raw::selector::Filter;
        let mut state = 9;
        for i in 0..1000 {
            state = crate::col::fuse::splitmix64(state);
            let key = "k".repeat((state % 160) as usize);
            let value = "ü".repeat(((state >> 8) % 80) as usize);
            let mut expected = vec![2];
            for bytes in [key.as_bytes(), value.as_bytes()] {
                put(bytes.len() as u64, &mut expected);
                expected.extend(bytes);
            }
            assert_eq!(label(2, key.as_bytes(), value.as_bytes()), hash(&expected));

            let mut s = crate::raw::tests::point(5).series.as_ref().clone();
            let text = match i % 5 {
                0 => "7",
                1 => "escaped\n",
                _ => &value,
            };
            s.labels
                .insert(key.clone(), if i % 5 == 0 { 7.into() } else { text.into() });
            let bytes = serde_json::to_vec(&s).unwrap();
            let parts = whole(&bytes);
            if let Some(parsed) = super::series(&bytes) {
                assert_eq!(parsed, s);
            }
            let postings: Vec<_> = super::super::labels(&s)
                .unwrap()
                .into_iter()
                .map(|h| (h, 0, 1))
                .collect();
            let checked = super::super::Checker::new().facts(&bytes, |_| ()).unwrap();
            assert_eq!(checked.string_labels, i % 5 != 0);
            for term in [text, "different"] {
                let hints = Filter::new(
                    vec![vec![("__name__", "other")], vec![(&key, term)]],
                    None,
                    false,
                );
                let possible = hints.possible_with(&s.name, &s.service, |k, v| {
                    parts.as_ref().is_none_or(|p| p.matches(k, v))
                });
                assert_eq!(possible, parts.is_none() || hints.matches(&s));
                let ids = hints.posting_candidates(&postings, &[0], checked.string_labels);
                if checked.string_labels {
                    assert_eq!(ids.unwrap().contains(&0), hints.matches(&s));
                } else {
                    assert!(ids.is_none());
                }
            }
        }
    }

    #[test]
    fn parts_are_those_of_a_parsed_canonical_text() {
        let mut read = 0;
        let mut check = |text: &[u8]| {
            let Some(parts) = whole(text) else { return };
            let series: Series = serde_json::from_slice(text).unwrap();
            assert_eq!(super::series(text).unwrap(), series);
            assert_eq!(serde_json::to_vec(&series).unwrap(), text);
            assert_eq!(parts.keys(), super::super::labels(&series).unwrap());
            assert_eq!(
                (parts.name, parts.service),
                (&*series.name, &*series.service)
            );
            assert_eq!(parts.kind, series.kind);
            read += 1;
        };
        let mut kinds = vec![Kind::Gauge];
        for t in [Temporality::Delta, Temporality::Cumulative] {
            kinds.extend([Kind::Explicit(t), Kind::Exponential(t)]);
            kinds.extend([true, false].map(|monotonic| Kind::Sum {
                temporality: t,
                monotonic,
            }));
        }
        for (i, kind) in kinds.iter().enumerate() {
            for words in [
                &["", "x"][..],
                &["a \u{e9}\u{1F600}", "b", "bb", "\u{7f}"],
                &["a\"b", "c"],
                &["a\\", "\u{1}"],
            ] {
                let mut s = crate::raw::tests::point(1).series.as_ref().clone();
                s.kind = *kind;
                s.name = words[i % words.len()].into();
                s.scope = words[1].into();
                for (j, w) in words.iter().enumerate() {
                    s.labels
                        .insert((*w).into(), words[(i + j) % words.len()].into());
                }
                std::sync::Arc::make_mut(&mut s.resource).insert(words[1].into(), "v".into());
                let text = serde_json::to_vec(&s).unwrap();
                check(&text);
                // Whatever else is accepted has to be canonical too.
                for at in 0..text.len() {
                    for byte in b"\"\\ ,:{}a0\x00\xff" {
                        let mut other = text.clone();
                        other[at] = *byte;
                        check(&other);
                        other[at] = text[at];
                        other.insert(at, *byte);
                        check(&other);
                        other.drain(at..(at + 1 + usize::from(*byte) % 5).min(other.len()));
                        check(&other);
                    }
                }
                s.labels.insert("n".into(), 5.into());
                assert!(whole(&serde_json::to_vec(&s).unwrap()).is_none());
            }
        }
        // The last two lists of words have to be parsed.
        assert!(read > 1000, "{read}");
    }
}
