//! Every routine against a byte-by-byte reference, for every length up to past
//! the loop and string thresholds, every alignment within 16 bytes and every
//! overlap of up to 80 bytes in both directions.

use super::{LONG, compare, copy, fill, shift};

/// A buffer of distinct, position-dependent bytes.
fn pattern(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed) ^ (i >> 8) as u8)
        .collect()
}

fn lengths() -> impl Iterator<Item = usize> {
    (0..=300).chain([
        511,
        512,
        513,
        1023,
        1024,
        1025,
        LONG - 1,
        LONG,
        LONG + 1,
        LONG + 63,
        3 * LONG + 7,
    ])
}

const PAD: usize = 32;

#[test]
fn copy_matches_the_reference() {
    for n in lengths() {
        for da in 0..16 {
            for sa in 0..16 {
                let src = pattern(n + 2 * PAD, 7);
                let mut dst = pattern(n + 2 * PAD, 101);
                let mut want = dst.clone();
                want[PAD + da..PAD + da + n].copy_from_slice(&src[PAD + sa..PAD + sa + n]);
                // SAFETY: both ranges are inside their buffers and disjoint.
                unsafe {
                    copy(
                        dst.as_mut_ptr().add(PAD + da),
                        src.as_ptr().add(PAD + sa),
                        n,
                    );
                };
                assert!(dst[..] == want[..], "copy n={n} da={da} sa={sa}");
            }
        }
    }
}

#[test]
fn shift_matches_the_reference_for_every_overlap() {
    for n in lengths() {
        for delta in -80_isize..=80 {
            for align in [0, 1, 7, 15] {
                let len = n + 2 * PAD + 160;
                let mut buf = pattern(len, 3);
                let s = PAD + 80 + align;
                let d = s.wrapping_add_signed(delta);
                let mut want = buf.clone();
                want.copy_within(s..s + n, d);
                // SAFETY: both ranges are inside `buf`.
                unsafe {
                    let p = buf.as_mut_ptr();
                    shift(p.add(d), p.add(s), n);
                }
                assert!(
                    buf[..] == want[..],
                    "shift n={n} delta={delta} align={align}"
                );
            }
        }
    }
}

#[test]
fn shift_of_disjoint_ranges_matches_copy() {
    for n in lengths() {
        for (sa, da) in [(0, 0), (3, 9), (15, 1)] {
            let src = pattern(n + 2 * PAD, 11);
            let mut dst = pattern(n + 2 * PAD, 13);
            let mut want = dst.clone();
            want[PAD + da..PAD + da + n].copy_from_slice(&src[PAD + sa..PAD + sa + n]);
            // SAFETY: both ranges are inside their buffers.
            unsafe {
                shift(
                    dst.as_mut_ptr().add(PAD + da),
                    src.as_ptr().add(PAD + sa),
                    n,
                );
            };
            assert!(dst[..] == want[..], "shift disjoint n={n}");
        }
    }
}

#[test]
fn fill_matches_the_reference() {
    for n in lengths() {
        for da in 0..16 {
            for c in [0_u8, 0x5a, 0xff] {
                let mut dst = pattern(n + 2 * PAD, 17);
                let mut want = dst.clone();
                want[PAD + da..PAD + da + n].fill(c);
                // SAFETY: the range is inside `dst`.
                unsafe { fill(dst.as_mut_ptr().add(PAD + da), c, n) };
                assert!(dst[..] == want[..], "fill n={n} da={da} c={c}");
            }
        }
    }
}

#[test]
fn compare_matches_the_reference_at_every_position() {
    for n in lengths().filter(|&n| n <= 600 || n % 512 < 3) {
        let a = pattern(n + 16, 23);
        for align in [0, 1, 9] {
            let x = &a[align..align + n];
            // SAFETY: both ranges are `n` bytes long.
            assert_eq!(
                unsafe { compare(x.as_ptr(), x.as_ptr(), n) },
                0,
                "equal n={n}"
            );
            for at in 0..n {
                for (lo, hi) in [(0x00_u8, 0xff_u8), (0x7f, 0x80), (0x41, 0x42)] {
                    let mut l = x.to_vec();
                    let mut h = x.to_vec();
                    l[at] = lo;
                    h[at] = hi;
                    // Later bytes favor the other side, so only `at` may decide.
                    for i in at + 1..n {
                        l[i] = 0xff;
                        h[i] = 0x00;
                    }
                    // SAFETY: both vectors are `n` bytes long.
                    let (below, above) = unsafe {
                        (
                            compare(l.as_ptr(), h.as_ptr(), n),
                            compare(h.as_ptr(), l.as_ptr(), n),
                        )
                    };
                    assert!(
                        below < 0 && above > 0,
                        "compare n={n} at={at} lo={lo} hi={hi}"
                    );
                }
            }
        }
    }
}
