//! `memcpy`, `memmove`, `memset`, `memcmp` and `bcmp` for the static musl build
//! on `x86_64`.
//!
//! musl copies with `rep movsq` and compares byte by byte. That is short in
//! instructions but slow for the small blocks that dominate Vela: in the static
//! build, ingest spent 30 to 40 % of its cycles in `memcpy` and `memmove`, against
//! 9 % for the glibc build. These routines copy up to 64 bytes with overlapping
//! unaligned loads and stores and no loop, larger blocks in 64-byte SSE2 steps,
//! and large disjoint blocks with `rep movsb`.
//!
//! The crate is `no_builtins`, so the compiler never turns these loops back
//! into calls of the functions they define. Only the static musl build exports
//! the C symbols; elsewhere the routines are plain functions for the tests.
#![cfg_attr(not(test), no_std)]
#![no_builtins]
// The helpers are the bodies of five leaf routines; a call would cost as much
// as the short copies they make.
#![allow(clippy::inline_always)]
// `d`, `s`, `n` and `c` are the names of the C signatures.
#![allow(clippy::many_single_char_names)]
#![cfg(target_arch = "x86_64")]

use core::arch::x86_64::{
    __m128i, _mm_cmpeq_epi8, _mm_loadu_si128, _mm_movemask_epi8, _mm_set1_epi8, _mm_storeu_si128,
};
use core::mem::MaybeUninit;
use core::ptr::{read_unaligned, write_unaligned};

/// From this size on, a disjoint copy or a fill uses the string instructions,
/// which are fast for long blocks on every CPU with ERMS (Ivy Bridge, Zen and later).
const LONG: usize = 2048;

/// Copies move bytes as `MaybeUninit`: a valid `memcpy` may copy padding,
/// which is uninitialized, and reading that as an integer or vector would be
/// undefined behavior. Fills and comparisons only see initialized bytes.
type Bytes16 = MaybeUninit<__m128i>;
type Block = [Bytes16; 4];

#[inline(always)]
unsafe fn take<T>(p: *const u8) -> MaybeUninit<T> {
    // SAFETY: the caller guarantees `size_of::<T>()` readable bytes at `p`.
    unsafe { read_unaligned(p.cast::<MaybeUninit<T>>()) }
}

#[inline(always)]
unsafe fn put<T>(p: *mut u8, v: MaybeUninit<T>) {
    // SAFETY: the caller guarantees `size_of::<T>()` writable bytes at `p`.
    unsafe { write_unaligned(p.cast::<MaybeUninit<T>>(), v) }
}

#[inline(always)]
unsafe fn load(p: *const u8) -> __m128i {
    // SAFETY: the caller guarantees 16 readable, initialized bytes at `p`.
    unsafe { _mm_loadu_si128(p.cast()) }
}

#[inline(always)]
unsafe fn store(p: *mut u8, v: __m128i) {
    // SAFETY: the caller guarantees 16 writable bytes at `p`.
    unsafe { _mm_storeu_si128(p.cast(), v) }
}

#[inline(always)]
unsafe fn load64(p: *const u8) -> Block {
    // SAFETY: the caller guarantees 64 readable bytes at `p`.
    unsafe { [take(p), take(p.add(16)), take(p.add(32)), take(p.add(48))] }
}

#[inline(always)]
unsafe fn store64(p: *mut u8, v: Block) {
    // SAFETY: the caller guarantees 64 writable bytes at `p`.
    unsafe {
        put(p, v[0]);
        put(p.add(16), v[1]);
        put(p.add(32), v[2]);
        put(p.add(48), v[3]);
    }
}

/// Copies `n <= 64` bytes. Reads everything before it writes, so the ranges
/// may overlap in either direction.
#[inline(always)]
unsafe fn copy_short(d: *mut u8, s: *const u8, n: usize) {
    // SAFETY: `n` bytes are readable at `s` and writable at `d`; every access
    // below stays inside them because of the size tests.
    unsafe {
        if n <= 16 {
            if n >= 8 {
                let a = take::<u64>(s);
                let b = take::<u64>(s.add(n - 8));
                put(d, a);
                put(d.add(n - 8), b);
            } else if n >= 4 {
                let a = take::<u32>(s);
                let b = take::<u32>(s.add(n - 4));
                put(d, a);
                put(d.add(n - 4), b);
            } else if n >= 2 {
                let a = take::<u16>(s);
                let b = take::<u16>(s.add(n - 2));
                put(d, a);
                put(d.add(n - 2), b);
            } else if n == 1 {
                put(d, take::<u8>(s));
            }
        } else if n <= 32 {
            let a = take::<__m128i>(s);
            let b = take::<__m128i>(s.add(n - 16));
            put(d, a);
            put(d.add(n - 16), b);
        } else {
            let a = take::<__m128i>(s);
            let b = take::<__m128i>(s.add(16));
            let c = take::<__m128i>(s.add(n - 32));
            let e = take::<__m128i>(s.add(n - 16));
            put(d, a);
            put(d.add(16), b);
            put(d.add(n - 32), c);
            put(d.add(n - 16), e);
        }
    }
}

/// Copies `n > 64` bytes from the front. Safe when `d` does not lie inside
/// `s + 1 .. s + n`: each block is read before the block written over it.
#[inline(always)]
unsafe fn copy_up(d: *mut u8, s: *const u8, n: usize) {
    // SAFETY: as for `copy_short`, with `n > 64`. The last 64 source bytes are
    // read first, before any store can reach them.
    unsafe {
        let tail = load64(s.add(n - 64));
        let mut i = 0;
        while n - i > 64 {
            let v = load64(s.add(i));
            store64(d.add(i), v);
            i += 64;
        }
        store64(d.add(n - 64), tail);
    }
}

/// Copies `n > 64` bytes from the back, for `d` inside `s + 1 .. s + n`.
#[inline(always)]
unsafe fn copy_down(d: *mut u8, s: *const u8, n: usize) {
    // SAFETY: as for `copy_up`, mirrored: the first 64 source bytes are read first.
    unsafe {
        let head = load64(s);
        let mut i = n;
        while i > 64 {
            i -= 64;
            let v = load64(s.add(i));
            store64(d.add(i), v);
        }
        store64(d, head);
    }
}

#[inline(always)]
unsafe fn rep_movsb(d: *mut u8, s: *const u8, n: usize) {
    // SAFETY: the ranges are disjoint and `n` bytes long; the direction flag is
    // clear at every call boundary by the System V ABI.
    unsafe {
        core::arch::asm!(
            "rep movsb",
            inout("rcx") n => _,
            inout("rdi") d => _,
            inout("rsi") s => _,
            options(nostack, preserves_flags)
        );
    }
}

/// `memcpy`: the ranges must not overlap.
///
/// # Safety
/// `n` bytes must be readable at `s` and writable at `d`, and the ranges must be disjoint.
#[inline]
pub unsafe fn copy(d: *mut u8, s: *const u8, n: usize) {
    // SAFETY: forwarded contract.
    unsafe {
        if n <= 64 {
            copy_short(d, s, n);
        } else if n >= LONG {
            rep_movsb(d, s, n);
        } else {
            copy_up(d, s, n);
        }
    }
}

/// `memmove`: the ranges may overlap.
///
/// # Safety
/// `n` bytes must be readable at `s` and writable at `d`.
#[inline]
pub unsafe fn shift(d: *mut u8, s: *const u8, n: usize) {
    // SAFETY: forwarded contract; the direction follows the overlap.
    unsafe {
        if n <= 64 {
            copy_short(d, s, n);
            return;
        }
        let ahead = (d as usize).wrapping_sub(s as usize);
        if ahead >= n {
            // `d` is before `s` or past its end. The string copy only runs
            // when the ranges are fully disjoint.
            if n >= LONG && (s as usize).wrapping_sub(d as usize) >= n {
                rep_movsb(d, s, n);
            } else {
                copy_up(d, s, n);
            }
        } else if ahead != 0 {
            copy_down(d, s, n);
        }
    }
}

/// `memset`.
///
/// # Safety
/// `n` bytes must be writable at `d`.
#[inline]
pub unsafe fn fill(d: *mut u8, c: u8, n: usize) {
    // SAFETY: every store stays inside the `n` bytes at `d`.
    unsafe {
        if n <= 16 {
            let w = u64::from(c) * 0x0101_0101_0101_0101;
            if n >= 8 {
                write_unaligned(d.cast::<u64>(), w);
                write_unaligned(d.add(n - 8).cast::<u64>(), w);
            } else if n >= 4 {
                write_unaligned(d.cast::<u32>(), w as u32);
                write_unaligned(d.add(n - 4).cast::<u32>(), w as u32);
            } else if n >= 2 {
                write_unaligned(d.cast::<u16>(), w as u16);
                write_unaligned(d.add(n - 2).cast::<u16>(), w as u16);
            } else if n == 1 {
                *d = c;
            }
            return;
        }
        let v = _mm_set1_epi8(c.cast_signed());
        if n <= 32 {
            store(d, v);
            store(d.add(n - 16), v);
        } else if n <= 64 {
            store(d, v);
            store(d.add(16), v);
            store(d.add(n - 32), v);
            store(d.add(n - 16), v);
        } else if n >= LONG {
            core::arch::asm!(
                "rep stosb",
                inout("rcx") n => _,
                inout("rdi") d => _,
                in("al") c,
                options(nostack, preserves_flags)
            );
        } else {
            let mut i = 0;
            while n - i > 64 {
                store64(d.add(i), [MaybeUninit::new(v); 4]);
                i += 64;
            }
            store64(d.add(n - 64), [MaybeUninit::new(v); 4]);
        }
    }
}

/// The sign of the first differing byte, as an unsigned difference.
#[inline(always)]
fn order(a: u8, b: u8) -> i32 {
    i32::from(a) - i32::from(b)
}

/// Index of the first differing byte of two 16-byte blocks, if any.
#[inline(always)]
unsafe fn differs(a: *const u8, b: *const u8) -> Option<usize> {
    // SAFETY: 16 bytes are readable at both.
    let same = unsafe { _mm_movemask_epi8(_mm_cmpeq_epi8(load(a), load(b))) } as u32;
    (same != 0xFFFF).then(|| (!same).trailing_zeros() as usize)
}

/// `memcmp`: a negative, zero or positive value as the first differing byte
/// of `a` is below, equal to or above that of `b`, compared as unsigned bytes.
///
/// # Safety
/// `n` bytes must be readable at `a` and at `b`.
#[must_use]
#[inline]
pub unsafe fn compare(a: *const u8, b: *const u8, n: usize) -> i32 {
    // SAFETY: every read stays inside the `n` bytes at `a` and `b`.
    unsafe {
        if n < 16 {
            if n >= 8 {
                for at in [0, n - 8] {
                    let x = u64::from_be(read_unaligned(a.add(at).cast::<u64>()));
                    let y = u64::from_be(read_unaligned(b.add(at).cast::<u64>()));
                    if x != y {
                        return if x < y { -1 } else { 1 };
                    }
                }
                return 0;
            }
            let mut i = 0;
            while i < n {
                let (x, y) = (*a.add(i), *b.add(i));
                if x != y {
                    return order(x, y);
                }
                i += 1;
            }
            return 0;
        }
        let mut i = 0;
        while n - i > 16 {
            if let Some(k) = differs(a.add(i), b.add(i)) {
                return order(*a.add(i + k), *b.add(i + k));
            }
            i += 16;
        }
        let last = n - 16;
        if let Some(k) = differs(a.add(last), b.add(last)) {
            return order(*a.add(last + k), *b.add(last + k));
        }
        0
    }
}

/// The C symbols. A binary has to name them (see `vela-cli`), or the linker
/// takes those of libc instead.
#[cfg(all(target_env = "musl", target_feature = "crt-static", not(test)))]
pub mod exported {
    use core::ffi::{c_int, c_void};

    /// # Safety
    /// The C contract of `memcpy`.
    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn memcpy(d: *mut c_void, s: *const c_void, n: usize) -> *mut c_void {
        // SAFETY: the C contract.
        unsafe { super::copy(d.cast(), s.cast(), n) };
        d
    }

    /// # Safety
    /// The C contract of `memmove`.
    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn memmove(d: *mut c_void, s: *const c_void, n: usize) -> *mut c_void {
        // SAFETY: the C contract.
        unsafe { super::shift(d.cast(), s.cast(), n) };
        d
    }

    /// # Safety
    /// The C contract of `memset`.
    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn memset(d: *mut c_void, c: c_int, n: usize) -> *mut c_void {
        // SAFETY: the C contract; C converts `c` to `unsigned char`.
        unsafe { super::fill(d.cast(), c as u8, n) };
        d
    }

    /// # Safety
    /// The C contract of `memcmp`.
    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn memcmp(a: *const c_void, b: *const c_void, n: usize) -> c_int {
        // SAFETY: the C contract.
        unsafe { super::compare(a.cast(), b.cast(), n) }
    }

    /// # Safety
    /// The C contract of `bcmp`.
    #[unsafe(no_mangle)]
    pub unsafe extern "C" fn bcmp(a: *const c_void, b: *const c_void, n: usize) -> c_int {
        // SAFETY: the C contract.
        unsafe { super::compare(a.cast(), b.cast(), n) }
    }
}

#[cfg(test)]
mod tests;
