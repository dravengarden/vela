//! `keys/<name>.run`: the keys of some generations, and the records that these
//! generations supersede. `docs/storage.md` describes the file.

use crate::col::damaged;
use crate::col::pack::{Source, put, unzigzag, zigzag};
use crate::raw::crc32c::{crc32c, crc32c_append};
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Write};
use vela_compute::Pacer;

const MAGIC: &[u8; 4] = b"VLK1";
const TRAILER: usize = 24;
/// Keys that share a checksum and a width.
const PAGE: usize = 1024;
/// Pages that are read at once where most of them are needed.
const AHEAD: usize = 64;
const MAX_HEAD: u64 = 256 << 20;
/// What a file has of the hash of a key. Whoever finds one compares the key.
const PREFIX_BITS: u32 = 40;

/// The hash of a key.
pub(super) fn digest(key: &str) -> u128 {
    use sha2::{Digest, Sha256};
    let hash = Sha256::digest(key.as_bytes());
    u128::from_be_bytes(*hash.first_chunk().expect("32 bytes"))
}
pub(super) fn prefix(hash: u128) -> u64 {
    (hash >> (128 - PREFIX_BITS)) as u64
}

/// A generation that a file covers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Covered {
    pub(super) n: u64,
    /// Tells the exact segment, see [`super::build::identity`].
    pub(super) id: [u8; 16],
    pub(super) lines: u32,
    /// Its keys could not be read, so it can supersede any older record.
    pub(super) damaged: bool,
}

/// A record that a later one with the same key replaces.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Superseded {
    pub(super) n: u64,
    pub(super) line: u32,
    /// The generation of the later one, and when that was received.
    pub(super) by: u64,
    pub(super) received: u64,
}

/// When the keyed records of a file were received.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct Received {
    pub(super) least: u64,
    pub(super) most: u64,
    /// The clock went back after this time, or never if it is zero.
    pub(super) back: u64,
}
impl Received {
    pub(super) fn at(time: u64) -> Self {
        Self {
            least: time,
            most: time,
            back: 0,
        }
    }
    /// Goes on with what came later.
    pub(super) fn then(self, next: Self) -> Self {
        let back = if next.least < self.most { self.most } else { 0 };
        Self {
            least: self.least.min(next.least),
            most: self.most.max(next.most),
            back: self.back.max(next.back).max(back),
        }
    }
}

struct Page {
    /// The first prefix. The others are stored as differences from it.
    first: u64,
    at: u64,
    width: u8,
    crc: u32,
    /// Of the places of its keys.
    places_crc: u32,
}
impl Page {
    fn len(&self, keys: usize) -> usize {
        (keys * usize::from(self.width)).div_ceil(8)
    }
}

pub(super) struct Run {
    file: File,
    pub(super) covered: Vec<Covered>,
    /// The number of lines before each of them.
    before: Vec<u64>,
    pub(super) received: Received,
    pub(super) keys: u64,
    pages: Vec<Page>,
    places_at: u64,
    place_width: usize,
    pub(super) superseded: u64,
    superseded_at: u64,
    superseded_crc: u32,
    head_at: u64,
    pub(super) len: u64,
}

/// Bytes of a file that were read last.
#[derive(Default)]
struct Window {
    at: u64,
    bytes: Vec<u8>,
}

fn lines_before(covered: &[Covered]) -> Vec<u64> {
    let mut lines = 0;
    let before = covered.iter().map(|one| {
        lines += u64::from(one.lines);
        lines - u64::from(one.lines)
    });
    before.collect()
}
fn place_width(covered: &[Covered]) -> usize {
    let lines: u64 = covered.iter().map(|one| u64::from(one.lines)).sum();
    (u64::BITS - lines.leading_zeros()).div_ceil(8).max(1) as usize
}

impl Run {
    pub(super) fn open(mut file: File) -> io::Result<Self> {
        let len = file.metadata()?.len();
        let trailer_at = len.checked_sub(TRAILER as u64).ok_or_else(damaged)?;
        let mut trailer = [0; TRAILER];
        file.seek(SeekFrom::Start(trailer_at))?;
        file.read_exact(&mut trailer)?;
        let number = |at: usize| u64::from_le_bytes(*trailer[at..].first_chunk().unwrap());
        let half = |at: usize| u32::from_le_bytes(*trailer[at..].first_chunk().unwrap());
        let (head_at, head_len) = (number(0), u64::from(half(8)));
        if &trailer[20..] != MAGIC
            || crc32c(&trailer[..16]) != half(16)
            || head_at.checked_add(head_len) != Some(trailer_at)
            || head_len > MAX_HEAD
        {
            return Err(damaged());
        }
        let mut head = vec![0; head_len as usize];
        file.seek(SeekFrom::Start(head_at))?;
        file.read_exact(&mut head)?;
        if crc32c(&head) != half(12) {
            return Err(damaged());
        }
        Self::parse(file, len, head_at, head)
    }

    fn parse(file: File, len: u64, head_at: u64, head: Vec<u8>) -> io::Result<Self> {
        let head = [head];
        let mut input = Source::new(&head)?;
        let small = |number: u64| u32::try_from(number).map_err(|_| damaged());
        let mut covered = Vec::new();
        let mut last = 0_u64;
        for at in 0..input.count()? {
            let more = input.number()?;
            if at > 0 && more == 0 {
                return Err(damaged());
            }
            last = last.checked_add(more).ok_or_else(damaged)?;
            covered.push(Covered {
                n: last,
                id: *input.bytes(16)?.first_chunk().unwrap(),
                lines: small(input.number()?)?,
                damaged: input.byte()? == 1,
            });
        }
        let received = Received {
            least: input.number()?,
            most: input.number()?,
            back: input.number()?,
        };
        let keys = input.number()?;
        let mut pages: Vec<Page> = Vec::new();
        let (mut first, mut at) = (0_u64, 0_u64);
        let count = usize::try_from(keys.div_ceil(PAGE as u64)).map_err(|_| damaged())?;
        for number in 0..count {
            first = first.checked_add(input.number()?).ok_or_else(damaged)?;
            let page = Page {
                first,
                at,
                width: input.byte()?,
                crc: small(input.number()?)?,
                places_crc: small(input.number()?)?,
            };
            if u32::from(page.width) > PREFIX_BITS || first >> PREFIX_BITS != 0 {
                return Err(damaged());
            }
            at += page.len(keys_of(keys, number)) as u64;
            pages.push(page);
        }
        let place_width = place_width(&covered);
        let superseded_at = keys
            .checked_mul(place_width as u64)
            .and_then(|places| places.checked_add(at))
            .ok_or_else(damaged)?;
        let superseded = input.number()?;
        let superseded_crc = small(input.number()?)?;
        input.finish()?;
        if superseded_at > head_at {
            return Err(damaged());
        }
        Ok(Self {
            file,
            before: lines_before(&covered),
            covered,
            received,
            keys,
            pages,
            places_at: at,
            place_width,
            superseded,
            superseded_at,
            superseded_crc,
            head_at,
            len,
        })
    }

    pub(super) fn first(&self) -> u64 {
        self.covered.first().map_or(0, |one| one.n)
    }
    pub(super) fn last(&self) -> u64 {
        self.covered.last().map_or(0, |one| one.n)
    }
    pub(super) fn covered(&self, n: u64) -> Option<&Covered> {
        let at = self.covered.binary_search_by_key(&n, |one| one.n).ok()?;
        Some(&self.covered[at])
    }

    fn read(&self, at: u64, len: usize, out: &mut Vec<u8>) -> io::Result<()> {
        out.clear();
        out.resize(len, 0);
        (&self.file).seek(SeekFrom::Start(at))?;
        (&self.file).read_exact(out)
    }

    /// Some bytes, and what follows them up to `end` with `ahead` pages.
    fn window<'w>(
        &self,
        window: &'w mut Window,
        (at, len): (u64, usize),
        end: u64,
        ahead: usize,
        pace: &Pacer,
    ) -> io::Result<&'w [u8]> {
        let held = at >= window.at && at + len as u64 <= window.at + window.bytes.len() as u64;
        if !held {
            let more = (len * ahead).min(end.saturating_sub(at) as usize).max(len);
            pay(pace, more)?;
            self.read(at, more, &mut window.bytes)?;
            window.at = at;
        }
        Ok(&window.bytes[(at - window.at) as usize..][..len])
    }

    fn page<'w>(
        &self,
        number: usize,
        window: &'w mut Window,
        ahead: usize,
        pace: &Pacer,
    ) -> io::Result<&'w [u8]> {
        let known = &self.pages[number];
        let len = known.len(keys_of(self.keys, number));
        self.window(window, (known.at, len), self.places_at, ahead, pace)
    }
    fn places<'w>(
        &self,
        number: usize,
        window: &'w mut Window,
        ahead: usize,
        pace: &Pacer,
    ) -> io::Result<&'w [u8]> {
        let size = PAGE * self.place_width;
        let at = self.places_at + (number * size) as u64;
        let len = keys_of(self.keys, number) * self.place_width;
        let bytes = self.window(window, (at, len), self.superseded_at, ahead, pace)?;
        if crc32c(bytes) == self.pages[number].places_crc {
            Ok(bytes)
        } else {
            Err(damaged())
        }
    }
    fn place(&self, bytes: &[u8], at: usize) -> u64 {
        let mut place = [0; 8];
        place[..self.place_width]
            .copy_from_slice(&bytes[at * self.place_width..][..self.place_width]);
        u64::from_le_bytes(place)
    }
    /// The generation and the line of a place.
    fn position(&self, place: u64) -> io::Result<(usize, u32)> {
        let at = self.before.partition_point(|&before| before <= place);
        let at = at.checked_sub(1).ok_or_else(damaged)?;
        let line = place - self.before[at];
        if line < u64::from(self.covered[at].lines) {
            Ok((at, line as u32))
        } else {
            Err(damaged())
        }
    }

    /// Shows `hit` every key whose prefix is among `wanted`, which rise: the
    /// place there, the generation and the line.
    pub(super) fn find(
        &self,
        wanted: &[u64],
        pace: &Pacer,
        mut hit: impl FnMut(usize, u64, u32),
    ) -> io::Result<()> {
        let ahead = if wanted.len() >= self.pages.len() / 8 {
            AHEAD
        } else {
            1
        };
        let (mut keys, mut places) = (Window::default(), Window::default());
        let mut checked = usize::MAX;
        let mut from = 0;
        for (at, &want) in wanted.iter().enumerate() {
            if at % 256 == 255 {
                pay(pace, 0)?;
            }
            from += self.pages[from..].partition_point(|page| page.first < want);
            // It can also be in the page before.
            for number in from.saturating_sub(1)..self.pages.len() {
                let known = &self.pages[number];
                if known.first > want {
                    break;
                }
                let count = keys_of(self.keys, number);
                let bytes = self.page(number, &mut keys, ahead, pace)?;
                if checked != number {
                    if crc32c(bytes) != known.crc {
                        return Err(damaged());
                    }
                    checked = number;
                }
                let want = want - known.first;
                let key = |at| bits(bytes, usize::from(known.width), at);
                let (mut low, mut high) = (0, count);
                while low < high {
                    let middle = usize::midpoint(low, high);
                    if key(middle) < want {
                        low = middle + 1;
                    } else {
                        high = middle;
                    }
                }
                while low < count && key(low) == want {
                    let bytes = self.places(number, &mut places, 1, pace)?;
                    let (one, line) = self.position(self.place(bytes, low))?;
                    hit(at, self.covered[one].n, line);
                    low += 1;
                }
            }
        }
        Ok(())
    }

    /// The records that its generations supersede, by generation and line.
    pub(super) fn superseded<'r>(&'r self, pace: &'r Pacer) -> List<'r> {
        List {
            run: self,
            pace,
            at: self.superseded_at,
            crc: 0,
            bytes: Vec::new(),
            used: 0,
            left: self.superseded,
            last: Superseded {
                n: 0,
                line: 0,
                by: 0,
                received: 0,
            },
        }
    }

    /// Reads all of it.
    pub(super) fn verify(&self, pace: &Pacer) -> io::Result<()> {
        let mut entries = Entries::new(self, pace);
        while entries.next()?.is_some() {}
        let mut superseded = self.superseded(pace);
        while superseded.next()?.is_some() {}
        Ok(())
    }
}

fn pay(pace: &Pacer, bytes: usize) -> io::Result<()> {
    if pace.batch(bytes) {
        Ok(())
    } else {
        Err(io::Error::other(vela_compute::EXHAUSTED))
    }
}

/// The number of keys on a page.
fn keys_of(keys: u64, page: usize) -> usize {
    (keys - (page * PAGE) as u64).min(PAGE as u64) as usize
}

/// Number `at` of those with `width` bits each.
fn bits(bytes: &[u8], width: usize, at: usize) -> u64 {
    let bit = at * width;
    let rest = &bytes[(bit / 8).min(bytes.len())..];
    let word = if let Some(word) = rest.first_chunk() {
        u64::from_le_bytes(*word)
    } else {
        let mut word = [0; 8];
        word[..rest.len()].copy_from_slice(rest);
        u64::from_le_bytes(word)
    };
    word >> (bit % 8) & ((1 << width) - 1)
}

/// Reads [`Run::superseded`]. An error can also come after the last record, so
/// nothing holds before the end.
pub(super) struct List<'r> {
    run: &'r Run,
    pace: &'r Pacer,
    at: u64,
    crc: u32,
    bytes: Vec<u8>,
    used: usize,
    left: u64,
    last: Superseded,
}
impl List<'_> {
    /// More than one record takes.
    const RECORD: usize = 40;
    const READ: usize = 64 << 10;

    fn fill(&mut self) -> io::Result<()> {
        let more = (self.run.head_at - self.at).min(Self::READ as u64) as usize;
        if self.bytes.len() - self.used >= Self::RECORD || more == 0 {
            return Ok(());
        }
        pay(self.pace, more)?;
        self.bytes.drain(..self.used);
        self.used = 0;
        let mut read = Vec::new();
        self.run.read(self.at, more, &mut read)?;
        self.crc = crc32c_append(self.crc, &read);
        self.at += more as u64;
        self.bytes.append(&mut read);
        Ok(())
    }
    fn number(&mut self) -> io::Result<u64> {
        let mut number = 0;
        for shift in (0..64).step_by(7) {
            let byte = *self.bytes.get(self.used).ok_or_else(damaged)?;
            self.used += 1;
            number |= u64::from(byte & 127) << shift;
            if byte < 128 {
                return Ok(number);
            }
        }
        Err(damaged())
    }
    pub(super) fn next(&mut self) -> io::Result<Option<Superseded>> {
        self.fill()?;
        if self.left == 0 {
            let ended = self.used == self.bytes.len() && self.at == self.run.head_at;
            return if ended && self.crc == self.run.superseded_crc {
                Ok(None)
            } else {
                Err(damaged())
            };
        }
        self.left -= 1;
        let more = self.number()?;
        let line = self.number()?;
        let base = if more == 0 {
            u64::from(self.last.line)
        } else {
            0
        };
        self.last = Superseded {
            n: self.last.n.checked_add(more).ok_or_else(damaged)?,
            line: (base.checked_add(line))
                .and_then(|line| u32::try_from(line).ok())
                .ok_or_else(damaged)?,
            by: (self.last.by).wrapping_add_signed(unzigzag(self.number()?)),
            received: (self.last.received).wrapping_add_signed(unzigzag(self.number()?)),
        };
        Ok(Some(self.last))
    }
}

/// Reads all keys in their order: the prefix, and the place of the record.
struct Entries<'r> {
    run: &'r Run,
    pace: &'r Pacer,
    keys: Window,
    places: Window,
    page: usize,
    held: std::vec::IntoIter<(u64, u64)>,
}
impl<'r> Entries<'r> {
    fn new(run: &'r Run, pace: &'r Pacer) -> Self {
        Self {
            run,
            pace,
            keys: Window::default(),
            places: Window::default(),
            page: 0,
            held: Vec::new().into_iter(),
        }
    }
    fn next(&mut self) -> io::Result<Option<(u64, u64)>> {
        if let Some(next) = self.held.next() {
            return Ok(Some(next));
        }
        let (run, number) = (self.run, self.page);
        let Some(page) = run.pages.get(number) else {
            return Ok(None);
        };
        let ahead = AHEAD / 4;
        let bytes = run.page(number, &mut self.keys, ahead, self.pace)?;
        if crc32c(bytes) != page.crc {
            return Err(damaged());
        }
        let places = run.places(number, &mut self.places, ahead, self.pace)?;
        let held = (0..keys_of(run.keys, number)).map(|at| {
            let key = page.first + bits(bytes, usize::from(page.width), at);
            (key, run.place(places, at))
        });
        self.held = held.collect::<Vec<_>>().into_iter();
        self.page += 1;
        Ok(self.held.next())
    }
}

/// Takes the prefix and the place of a key.
pub(super) type Take<'t> = dyn FnMut(u64, u64) -> io::Result<()> + 't;

/// Writes a file. `keys` gives the prefixes and places of all keys in their
/// order each time it is called.
pub(super) fn write(
    out: &mut impl Write,
    covered: &[Covered],
    received: Received,
    mut keys: impl FnMut(&mut Take<'_>) -> io::Result<()>,
    mut superseded: impl FnMut() -> io::Result<Option<Superseded>>,
) -> io::Result<()> {
    let mut at = 0_u64;
    let mut count = 0_u64;
    // The difference, the width and the checksum of each page.
    let mut pages: Vec<(u64, u8, u32)> = Vec::new();
    let mut last = 0;
    let mut page: Vec<u64> = Vec::with_capacity(PAGE);
    let mut end_page = |page: &mut Vec<u64>, out: &mut dyn Write| -> io::Result<u64> {
        let (Some(&first), Some(&most)) = (page.first(), page.last()) else {
            return Ok(0);
        };
        let width = (u64::BITS - (most - first).leading_zeros()) as u8;
        let mut bytes = Vec::with_capacity(page.len() * 5);
        let (mut word, mut used) = (0_u128, 0);
        for key in page.drain(..) {
            word |= u128::from(key - first) << used;
            used += u32::from(width);
            while used >= 8 {
                bytes.push(word as u8);
                word >>= 8;
                used -= 8;
            }
        }
        if used > 0 {
            bytes.push(word as u8);
        }
        pages.push((first - last, width, crc32c(&bytes)));
        last = first;
        out.write_all(&bytes)?;
        Ok(bytes.len() as u64)
    };
    keys(&mut |key, _| {
        page.push(key);
        count += 1;
        if page.len() == PAGE {
            at += end_page(&mut page, out)?;
        }
        Ok(())
    })?;
    at += end_page(&mut page, out)?;

    let width = place_width(covered);
    let mut places: Vec<u8> = Vec::with_capacity(PAGE * width);
    let mut place_crcs = Vec::with_capacity(pages.len());
    keys(&mut |_, place| {
        places.extend_from_slice(&place.to_le_bytes()[..width]);
        if places.len() == PAGE * width {
            place_crcs.push(crc32c(&places));
            at += places.len() as u64;
            out.write_all(&places)?;
            places.clear();
        }
        Ok(())
    })?;
    if !places.is_empty() {
        place_crcs.push(crc32c(&places));
        at += places.len() as u64;
        out.write_all(&places)?;
    }
    if place_crcs.len() != pages.len() {
        return Err(io::Error::other("the keys changed"));
    }

    let (mut crc, mut records) = (0, 0_u64);
    let mut bytes = Vec::new();
    let mut last = Superseded {
        n: 0,
        line: 0,
        by: 0,
        received: 0,
    };
    loop {
        let next = superseded()?;
        if next.is_none() || bytes.len() >= List::READ {
            crc = crc32c_append(crc, &bytes);
            at += bytes.len() as u64;
            out.write_all(&bytes)?;
            bytes.clear();
        }
        let Some(next) = next else { break };
        records += 1;
        put(&mut bytes, next.n - last.n);
        let base = if next.n == last.n { last.line } else { 0 };
        put(&mut bytes, u64::from(next.line - base));
        let difference = |a: u64, b: u64| zigzag(a.wrapping_sub(b).cast_signed());
        put(&mut bytes, difference(next.by, last.by));
        put(&mut bytes, difference(next.received, last.received));
        last = next;
    }

    let mut head = Vec::new();
    put(&mut head, covered.len() as u64);
    let mut last = 0;
    for one in covered {
        put(&mut head, one.n - last);
        head.extend(one.id);
        put(&mut head, u64::from(one.lines));
        head.push(u8::from(one.damaged));
        last = one.n;
    }
    for number in [received.least, received.most, received.back, count] {
        put(&mut head, number);
    }
    for ((first, width, crc), places_crc) in pages.iter().zip(place_crcs) {
        put(&mut head, *first);
        head.push(*width);
        put(&mut head, u64::from(*crc));
        put(&mut head, u64::from(places_crc));
    }
    put(&mut head, records);
    put(&mut head, u64::from(crc));
    let mut trailer = at.to_le_bytes().to_vec();
    trailer.extend((head.len() as u32).to_le_bytes());
    trailer.extend(crc32c(&head).to_le_bytes());
    trailer.extend(crc32c(&trailer).to_le_bytes());
    trailer.extend(MAGIC);
    out.write_all(&head)?;
    out.write_all(&trailer)
}

/// Makes one file of several that follow each other. Generations that are not
/// `there` any more are left out.
pub(super) fn merge(
    out: &mut impl Write,
    runs: &[&Run],
    there: impl Fn(u64) -> bool,
    pace: &Pacer,
) -> io::Result<()> {
    let all = runs.iter().flat_map(|run| &run.covered);
    let covered: Vec<Covered> = all.filter(|one| there(one.n)).cloned().collect();
    let before = lines_before(&covered);
    let lines: u64 = covered.iter().map(|one| u64::from(one.lines)).sum();
    // What one of them supersedes in another is not the latest any more.
    let mut old = vec![0_u64; usize::try_from(lines.div_ceil(64)).map_err(|_| damaged())?];
    for run in runs {
        let mut superseded = run.superseded(pace);
        while let Some(record) = superseded.next()? {
            if let Ok(at) = covered.binary_search_by_key(&record.n, |one| one.n)
                && record.line < covered[at].lines
            {
                let bit = before[at] + u64::from(record.line);
                old[(bit / 64) as usize] |= 1 << (bit % 64);
            }
        }
    }
    // The place of the first line of each generation of each file.
    let moved: Vec<Vec<Option<u64>>> = runs
        .iter()
        .map(|run| {
            let all = run.covered.iter().map(|one| {
                let at = covered.binary_search_by_key(&one.n, |one| one.n).ok()?;
                Some(before[at])
            });
            all.collect()
        })
        .collect();
    let keys = |take: &mut Take<'_>| -> io::Result<()> {
        let mut inputs = Vec::new();
        for run in runs {
            let mut entries = Entries::new(run, pace);
            inputs.push((entries.next()?, entries));
        }
        loop {
            // Equal ones stay in the order of the files.
            let least = inputs.iter().enumerate();
            let least = least.filter_map(|(at, (next, _))| Some((next.as_ref()?.0, at)));
            let Some((key, at)) = least.min() else {
                return Ok(());
            };
            let (next, entries) = &mut inputs[at];
            let (_, from) = next.take().expect("it is the least");
            *next = entries.next()?;
            let (one, line) = runs[at].position(from)?;
            if let Some(first) = moved[at][one] {
                let bit = first + u64::from(line);
                if old[(bit / 64) as usize] >> (bit % 64) & 1 == 0 {
                    take(key, bit)?;
                }
            }
        }
    };
    let mut lists = Vec::new();
    for run in runs {
        let mut list = run.superseded(pace);
        lists.push((list.next()?, list));
    }
    let superseded = || loop {
        let least = lists.iter().enumerate();
        let least = least.filter_map(|(at, (next, _))| Some(((*next)?, at)));
        let Some((record, at)) = least.min() else {
            return Ok(None);
        };
        let (next, list) = &mut lists[at];
        *next = list.next()?;
        if there(record.n) {
            return Ok(Some(record));
        }
    };
    let received = runs.iter().filter(|run| run.keys > 0);
    let received = received.map(|run| run.received).reduce(Received::then);
    write(
        out,
        &covered,
        received.unwrap_or_default(),
        keys,
        superseded,
    )
}
