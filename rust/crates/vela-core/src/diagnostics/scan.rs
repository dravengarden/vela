//! Find text that no redaction rule can change, without running the rules.
//!
//! Each rule of [`super::scrub_every_rule`] needs some literal bytes. One pass
//! over the text looks for them. A false alarm only costs time. A miss would
//! store a secret, so every check here is weaker than the rule it stands for.

use std::{borrow::Cow, sync::LazyLock};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Suspect {
    /// No rule can match.
    Nothing,
    /// Only the dotted IPv4 rule can match, and the text is ASCII.
    Ipv4,
    Anything,
}

/// What to look at where a word of [`Words`] ends.
#[derive(Clone, Copy, PartialEq)]
enum Word {
    /// A rule can match.
    Suspect,
    /// The same only for `eyJ` in this case.
    Jwt,
    /// The start of a key of AWS.
    Aws,
    /// [`super::super::is_sensitive_param_name`] looks for it. These are also in
    /// all names of headers and of most rules for `key=value`.
    Name,
    /// The end of the name of other secret values.
    Ending(&'static str),
    Colon,
    Equals,
    Percent,
    At,
    Dot,
}
/// In any case. None is the end of another.
const WORDS: [(&str, Word); 45] = [
    ("sk-", Word::Suspect),
    ("xoxb-", Word::Suspect),
    ("xoxp-", Word::Suspect),
    ("ghp_", Word::Suspect),
    ("gho_", Word::Suspect),
    ("ghu_", Word::Suspect),
    ("ghs_", Word::Suspect),
    ("github_", Word::Suspect),
    ("bearer", Word::Suspect),
    ("basic", Word::Suspect),
    ("aiza", Word::Suspect),
    ("eyj", Word::Jwt),
    ("akia", Word::Aws),
    ("asia", Word::Aws),
    ("aida", Word::Aws),
    ("aroa", Word::Aws),
    ("abia", Word::Aws),
    ("acca", Word::Aws),
    ("agpa", Word::Aws),
    ("aipa", Word::Aws),
    ("anpa", Word::Aws),
    ("anva", Word::Aws),
    ("asca", Word::Aws),
    ("token", Word::Name),
    ("secret", Word::Name),
    ("password", Word::Name),
    ("passwd", Word::Name),
    ("api_key", Word::Name),
    ("apikey", Word::Name),
    ("api-key", Word::Name),
    ("authorization", Word::Name),
    ("credential", Word::Name),
    ("sig", Word::Name),
    ("cookie", Word::Name),
    ("session", Word::Name),
    ("locals", Word::Name),
    ("vars", Word::Ending("vars")),
    ("variables", Word::Ending("variables")),
    ("dump", Word::Ending("dump")),
    ("body", Word::Ending("body")),
    ("payload", Word::Ending("payload")),
    ("data", Word::Ending("data")),
    (":", Word::Colon),
    ("=", Word::Equals),
    ("%", Word::Percent),
];
const BYTES: [(&str, Word); 2] = [("@", Word::At), (".", Word::Dot)];
/// What is before a [`Word::Ending`].
const HOLDERS: [&str; 3] = ["local", "request", "response"];

const CLASSES: usize = 32;
/// Finds all words in one pass.
struct Words {
    class: [u8; 256],
    /// The next state by the state and the class of a byte.
    next: Box<[u8; 256 * CLASSES]>,
    /// The states from this one on are where a word ends: these.
    first: u8,
    ends: Vec<Word>,
}
impl Words {
    fn new() -> Self {
        let all = || WORDS.iter().chain(&BYTES);
        let mut class = [0; 256];
        let mut classes = 1;
        for b in all().flat_map(|(word, _)| word.bytes()) {
            if class[usize::from(b)] == 0 {
                class[usize::from(b)] = classes;
                class[usize::from(b.to_ascii_uppercase())] = classes;
                classes += 1;
            }
        }
        // Each state is the start of a word, and the next one is the longest that
        // the text ends with. The empty one is the first.
        let word = |state: &[u8]| {
            let mut all = all().filter(|(word, _)| state.ends_with(word.as_bytes()));
            let found = all.next().map(|(_, what)| *what);
            assert!(all.next().is_none(), "one word is the end of another");
            found
        };
        let starts = |(word, _): &(&'static str, _)| {
            let word = word.as_bytes();
            (0..=word.len()).map(move |n| &word[..n])
        };
        let mut states: Vec<&[u8]> = all().flat_map(starts).collect();
        states.sort_unstable_by_key(|state| (word(state).is_some(), *state));
        states.dedup();
        assert!(states.len() <= 256 && usize::from(classes) <= CLASSES);
        let first = states.partition_point(|state| word(state).is_none());
        let mut next = Box::new([0; 256 * CLASSES]);
        for (i, state) in states.iter().enumerate() {
            for b in all().flat_map(|(word, _)| word.bytes()) {
                let text = [state, &[b][..]].concat();
                let longest = (0..text.len())
                    .find_map(|n| states.iter().position(|state| *state == &text[n..]));
                next[i * CLASSES + usize::from(class[usize::from(b)])] =
                    longest.unwrap_or_default() as u8;
            }
        }
        Self {
            class,
            next,
            first: first as u8,
            ends: states[first..].iter().filter_map(|s| word(s)).collect(),
        }
    }
}

pub(super) fn suspect(s: &str) -> Suspect {
    static FOUND: LazyLock<Words> = LazyLock::new(Words::new);
    // Letters outside of ASCII can be another case of one in it, and `\d` also
    // matches digits there.
    if !s.is_ascii() {
        return suspect_unicode(s);
    }
    let bytes = s.as_bytes();
    let words = &*FOUND;
    let mut state = 0;
    let mut dots = 0_usize;
    let mut at = false;
    // The end of the last run of hexadecimal digits and colons.
    let mut group = 0;
    let advance = |state: u8, b: u8| {
        let class = usize::from(words.class[usize::from(b)]) % CLASSES;
        words.next[usize::from(state) * CLASSES + class]
    };
    let mut check = |i: usize, state: u8| {
        let b = bytes[i];
        match words.ends[usize::from(state - words.first)] {
            Word::Suspect => true,
            Word::Jwt => b == b'J',
            // One rule takes anything after an AKIA in capitals.
            Word::Aws => {
                bytes[..=i].ends_with(b"AKIA")
                    || bytes
                        .get(i + 1..i + 13)
                        .is_some_and(|rest| rest.iter().all(u8::is_ascii_alphanumeric))
            }
            Word::Name => separated(&bytes[i + 1..]),
            Word::Ending(word) => held(&bytes[..=i], word) && separated(&bytes[i + 1..]),
            Word::Colon if i < group => false,
            Word::Colon => {
                let (address, end) = ipv6(bytes, i);
                group = end;
                address
            }
            // After a `?`, `&` or `;` in the same word.
            Word::Equals => {
                let rest = bytes[..i].iter().rev();
                rest.take_while(|b| !space(**b) && !matches!(b, b'=' | b'#'))
                    .any(|b| matches!(b, b'?' | b'&' | b';'))
            }
            // Names of parameters are decoded.
            Word::Percent => {
                bytes.len() > i + 2
                    && bytes[i + 1].is_ascii_hexdigit()
                    && bytes[i + 2].is_ascii_hexdigit()
            }
            // User info of a URL.
            Word::At => {
                at = true;
                false
            }
            Word::Dot => {
                dots += usize::from(
                    i > 0
                        && bytes[i - 1].is_ascii_digit()
                        && bytes.get(i + 1).is_some_and(u8::is_ascii_digit),
                );
                false
            }
        }
    };
    // Advance the same automaton in blocks. Only dispatch individual
    // rules if a state in the block ends a word.
    let (blocks, tail) = bytes.as_chunks::<4>();
    for (i, &[a, b, c, d]) in blocks.iter().enumerate() {
        let a = advance(state, a);
        let b = advance(a, b);
        let c = advance(b, c);
        state = advance(c, d);
        if a.max(b).max(c.max(state)) >= words.first {
            for (offset, end) in [a, b, c, state].into_iter().enumerate() {
                if end >= words.first && check(i * 4 + offset, end) {
                    return Suspect::Anything;
                }
            }
        }
    }
    for (i, &b) in tail.iter().enumerate() {
        state = advance(state, b);
        if state >= words.first && check(blocks.len() * 4 + i, state) {
            return Suspect::Anything;
        }
    }
    if at && s.contains("//") {
        Suspect::Anything
    } else if dots > 2 {
        Suspect::Ipv4
    } else {
        Suspect::Nothing
    }
}
/// Only looks for single bytes that end, or are, the literal part of a rule.
fn suspect_unicode(s: &str) -> Suspect {
    let bytes = s.as_bytes();
    let mut dots = 0_usize;
    for (i, &b) in bytes.iter().enumerate() {
        let before = &bytes[..i];
        let ends_with = |word: &[u8]| {
            before.len() >= word.len()
                && before[before.len() - word.len()..].eq_ignore_ascii_case(word)
        };
        let found = match b {
            // Headers, `key: value`, `key=value`, IPv6, URL user info.
            b':' | b'=' | b'@' => true,
            b'.' => {
                let digit = |b: &u8| b.is_ascii_digit() || !b.is_ascii();
                dots += usize::from(
                    before.last().is_some_and(digit) && bytes.get(i + 1).is_some_and(digit),
                );
                false
            }
            // sk-, xoxb-, xoxp-
            b'-' => ends_with(b"sk") || ends_with(b"xoxb") || ends_with(b"xoxp"),
            // ghp_, gho_, ghu_, ghs_, github_pat_
            b'_' => {
                ends_with(b"github")
                    || (before.len() >= 3 && ends_with(&[b'g', b'h', before[i - 1]]))
            }
            // eyJ
            b'J' => ends_with(b"ey"),
            // AIza, AKIA and the other AWS prefixes, in either case.
            b'A' | b'a' => {
                i >= 3 && bytes[i - 3..=i] == *b"AKIA" || ends_with(b"AIz") || aws_key(bytes, i)
            }
            b'R' | b'r' => ends_with(b"beare"),
            b'C' | b'c' => ends_with(b"basi"),
            _ => false,
        };
        if found {
            return Suspect::Anything;
        }
    }
    match dots {
        0..=2 => Suspect::Nothing,
        _ => Suspect::Anything,
    }
}
/// All that `\s` matches in ASCII.
fn space(b: u8) -> bool {
    matches!(b, 9..=13 | b' ')
}
/// Whether `ending`, which `text` ends with, is after one of [`HOLDERS`].
fn held(text: &[u8], ending: &str) -> bool {
    let before = &text[..text.len() - ending.len()];
    let before = match before {
        [before @ .., b'.' | b' ' | b'_' | b'-'] => before,
        _ => before,
    };
    HOLDERS.iter().any(|holder| {
        let start = before.len().checked_sub(holder.len());
        start.is_some_and(|start| before[start..].eq_ignore_ascii_case(holder.as_bytes()))
    })
}
/// Whether a `:` or `=` follows in the same word, or with nothing but spaces
/// before it.
fn separated(rest: &[u8]) -> bool {
    let word = rest
        .iter()
        .take_while(|b| !b.is_ascii_whitespace() && !matches!(b, b':' | b'='))
        .count();
    let mut rest = rest[word..].iter().skip_while(|b| space(**b));
    matches!(rest.next(), Some(b':' | b'='))
}
/// Whether the first colon of a run of hexadecimal digits and colons, at `i`,
/// can be in an address, and where the run ends.
fn ipv6(bytes: &[u8], i: usize) -> (bool, usize) {
    let part = |b: &&u8| b.is_ascii_hexdigit() || **b == b':';
    let start = i - bytes[..i].iter().rev().take_while(part).count();
    let end = i + bytes[i..].iter().take_while(part).count();
    let run = &bytes[start..end];
    let embedded = bytes[..start]
        .last()
        .is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_');
    // Without a `::` there are 7 colons, or 6 and an IPv4 address.
    let address = run.windows(2).any(|pair| pair == b"::") || run.split(|b| *b == b':').count() > 6;
    (address && !embedded, end)
}

/// Whether the `A` at `i` can end one of the AWS prefixes, with 12 more letters
/// or digits after it.
fn aws_key(bytes: &[u8], i: usize) -> bool {
    let rest = bytes.get(i + 1..i + 13);
    if !rest.is_some_and(|rest| {
        rest.iter()
            .all(|b| b.is_ascii_alphanumeric() || !b.is_ascii())
    }) {
        return false;
    }
    let Some(start) = i.checked_sub(3) else {
        return false;
    };
    // The long s and the kelvin sign are an S and a K without case.
    let word = &bytes[start..i];
    !word.is_ascii()
        || [
            b"AKI", b"ASI", b"AID", b"ARO", b"ABI", b"ACC", b"AGP", b"AIP", b"ANP", b"ANV", b"ASC",
        ]
        .iter()
        .any(|prefix| word.eq_ignore_ascii_case(*prefix))
}

/// `\b(?:\d{1,3}\.){3}\d{1,3}\b` replaced by `[REDACTED]`, for ASCII text.
pub(super) fn scrub_ipv4(s: &str) -> Cow<'_, str> {
    let bytes = s.as_bytes();
    let word = |b: &u8| b.is_ascii_alphanumeric() || *b == b'_';
    let mut out = String::new();
    let (mut copied, mut i) = (0, 0);
    while i < bytes.len() {
        if bytes[i].is_ascii_digit()
            && !bytes[..i].last().is_some_and(word)
            && let Some(end) = ipv4_end(bytes, i)
            && !bytes.get(end).is_some_and(word)
        {
            out.push_str(&s[copied..i]);
            out.push_str("[REDACTED]");
            (copied, i) = (end, end);
        } else {
            i += 1;
        }
    }
    if copied == 0 {
        return Cow::Borrowed(s);
    }
    out.push_str(&s[copied..]);
    Cow::Owned(out)
}

/// End of four dotted groups of one to three digits that start at `at`.
fn ipv4_end(bytes: &[u8], mut at: usize) -> Option<usize> {
    for group in 0..4 {
        if group > 0 {
            if bytes.get(at) != Some(&b'.') {
                return None;
            }
            at += 1;
        }
        let digits = bytes[at..]
            .iter()
            .take(3)
            .take_while(|b| b.is_ascii_digit())
            .count();
        if digits == 0 {
            return None;
        }
        at += digits;
    }
    Some(at)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::diagnostics::{scrub_every_rule, scrub_text};

    /// Pieces of every rule, and pieces that almost match one.
    const PIECES: &[&str] = &[
        "a",
        "Z",
        "x",
        "0",
        "7",
        "42",
        "255",
        "1234",
        ".",
        ".",
        ".",
        ":",
        "=",
        "@",
        "-",
        "_",
        "/",
        "//",
        "://",
        "?",
        "&",
        ";",
        "#",
        "%",
        "%3d",
        " ",
        " ",
        "\t",
        "\n",
        "\r\n",
        "\"",
        "'",
        ",",
        "(",
        ")",
        "[",
        "]",
        "{",
        "}",
        "\u{e9}",
        "\u{663}",
        "\u{ff11}",
        "\u{17f}",
        "\u{212a}",
        "sk",
        "SK-",
        "sk-",
        "ghp_",
        "gho_",
        "ghu_",
        "ghs_",
        "ghx_",
        "github",
        "github_pat_",
        "xoxb-",
        "xoxp-",
        "xox",
        "AKIA",
        "ASIA",
        "AIDA",
        "AROA",
        "ABIA",
        "ACCA",
        "AGPA",
        "AIPA",
        "ANPA",
        "ANVA",
        "ASCA",
        "AIza",
        "aIzA",
        "akia",
        "Asia",
        "asca",
        "a\u{17f}ia",
        "A\u{212a}iA",
        "eyJ",
        "eyj",
        "Bearer",
        "bearer ",
        "BASIC ",
        "basic",
        "cookie",
        "Set-Cookie",
        "Authorization",
        "locals",
        "local_vars",
        "request.body",
        "response data",
        "token",
        "secret",
        "password",
        "api_key",
        "signature",
        "sig",
        "session",
        "credential",
        "192.0.2.10",
        "10.0.0",
        "1.2.3.4.5.6.7.8",
        "2001:db8::1",
        "::",
        "std::io",
        "https",
        "user",
        "host.example",
        "handled",
        "0123456789ABCDEF",
        "abcdefghijklmnop",
        "ABCDEFGHIJKL",
        "[REDACTED]",
        "\u{b}",
        "\u{c}",
        "%73",
        "passwd",
        "apikey",
        "api-key",
        "x-auth-token",
        "vars",
        "variables",
        "dump",
        "local",
        "request",
        "response",
        "payload",
        "a::b",
        "12:34:56",
        "00:1A:2b:3C:4d:5E",
        "1:2:3:4:5:6:7:8",
        "1:2:3:4:5:6:10.0.0.1",
        "fe80",
        "timeout after",
        "/v1/orders/{id}",
        "input_tokens",
        "\"output_tokens\":",
        "access_tokens",
        "123456",
    ];

    fn check(text: &str) {
        assert_eq!(scrub_text(text), scrub_every_rule(text), "{text:?}");
    }

    #[test]
    fn quick_scan_never_hides_a_rule() {
        for text in [
            "\u{661}\u{669}\u{662}.\u{660}.\u{ff12}.\u{ff11}",
            "1.\u{662}.3.4",
            "//alice@host.example",
            "coo\u{212a}ie=1",
            "local_dump=a",
            "LOCAL dump = a",
            "request-body: a",
            "response.data\"\u{b}:a",
            "localvars:a",
            "local variables: a",
            "response_payload=a",
            "request.data=a",
            "%73ig=0123456",
            "token\u{b}x=0123456",
            "a?b=1",
            "a&b=1",
            "a;b=1",
            "from 2001:db8::1",
            "1:2:3:4:5:6:7:8",
            "1:2:3:4:5:6:10.0.0.1",
            "my-credentials: 0123",
        ] {
            assert_ne!(scrub_every_rule(text), text);
            check(text);
        }
        for a in PIECES {
            for b in PIECES {
                check(&format!("{a}{b}"));
                check(&format!("{a}{b}0123456789ABCDEFGHIJabcdefghij0123456789"));
                check(&format!("{a} {b}"));
                check(&format!("{a} {b} 0123456789abcdef"));
            }
        }
        // xorshift, so that a failure repeats.
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let mut next = |n: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 16) as usize % n
        };
        let rounds = std::env::var("VELA_SCRUB_ROUNDS")
            .ok()
            .and_then(|n| n.parse().ok())
            .unwrap_or(20_000);
        let mut quick = [0_usize; 2];
        for _ in 0..rounds {
            // A small set makes neighbours that complete a rule likely.
            let set: Vec<&str> = (0..=next(5)).map(|_| PIECES[next(PIECES.len())]).collect();
            let text: String = (0..=next(14)).map(|_| set[next(set.len())]).collect();
            check(&text);
            match suspect(&text) {
                Suspect::Nothing => quick[0] += 1,
                Suspect::Ipv4 => quick[1] += 1,
                Suspect::Anything => {}
            }
        }
        assert!(
            quick[0] > rounds / 50 && quick[1] > rounds / 1000,
            "{quick:?}"
        );
    }

    #[test]
    fn quick_scan_skips_ordinary_text_and_handles_addresses() {
        assert_eq!(suspect("handled /v1/cart in 1.5 ms"), Suspect::Nothing);
        let text = "handled /v1/cart for user 7 from 10.1.2.3 in 4 ms";
        assert_eq!(suspect(text), Suspect::Ipv4);
        assert_eq!(
            scrub_text(text),
            "handled /v1/cart for user 7 from [REDACTED] in 4 ms"
        );
    }
}
