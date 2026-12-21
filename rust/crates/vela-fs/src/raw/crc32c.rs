//! Hardware-accelerated Castagnoli CRC32C with slicing-by-8 software fallback.

const POLY: u32 = 0x82F6_3B78;

const fn make_tables() -> [[u32; 256]; 8] {
    let mut tables = [[0u32; 256]; 8];
    let mut i = 0;
    while i < 256 {
        let mut crc = i as u32;
        let mut j = 0;
        while j < 8 {
            crc = if crc & 1 != 0 {
                (crc >> 1) ^ POLY
            } else {
                crc >> 1
            };
            j += 1;
        }
        tables[0][i] = crc;
        i += 1;
    }
    let mut t = 1;
    while t < 8 {
        let mut i = 0;
        while i < 256 {
            let prev = tables[t - 1][i];
            tables[t][i] = (prev >> 8) ^ tables[0][(prev & 0xFF) as usize];
            i += 1;
        }
        t += 1;
    }
    tables
}

static TABLES: [[u32; 256]; 8] = make_tables();

/// Compute Castagnoli CRC32C over `bytes`.
#[must_use]
pub(crate) fn crc32c(bytes: &[u8]) -> u32 {
    crc32c_append(0, bytes)
}

/// Extend an existing Castagnoli CRC32C with `bytes`.
#[must_use]
pub(super) fn crc32c_append(crc: u32, bytes: &[u8]) -> u32 {
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("sse4.2") {
        // SAFETY: `sse4.2` feature availability was just checked at runtime.
        return unsafe { crc32c_sse42(crc, bytes) };
    }
    crc32c_sw(crc, bytes)
}

fn crc32c_sw(crc: u32, mut bytes: &[u8]) -> u32 {
    let mut c = !crc;
    while bytes.len() >= 8 {
        let lo = u32::from_le_bytes(bytes[0..4].try_into().unwrap()) ^ c;
        let hi = u32::from_le_bytes(bytes[4..8].try_into().unwrap());
        c = TABLES[7][(lo & 0xFF) as usize]
            ^ TABLES[6][((lo >> 8) & 0xFF) as usize]
            ^ TABLES[5][((lo >> 16) & 0xFF) as usize]
            ^ TABLES[4][((lo >> 24) & 0xFF) as usize]
            ^ TABLES[3][(hi & 0xFF) as usize]
            ^ TABLES[2][((hi >> 8) & 0xFF) as usize]
            ^ TABLES[1][((hi >> 16) & 0xFF) as usize]
            ^ TABLES[0][((hi >> 24) & 0xFF) as usize];
        bytes = &bytes[8..];
    }
    for &b in bytes {
        c = (c >> 8) ^ TABLES[0][((c ^ u32::from(b)) & 0xFF) as usize];
    }
    !c
}

// A single hardware CRC chain is latency bound. Run three independent
// chains on long inputs. To concatenate two, advance the first by LANE
// zero bytes, then XOR in the second (which started at zero). Tabulate
// the contribution of each byte of the uncomplemented accumulator.
#[cfg(target_arch = "x86_64")]
const LANE: usize = 512;

#[cfg(target_arch = "x86_64")]
fn advance(crc: u32) -> u32 {
    static SHIFT: [[u32; 256]; 4] = {
        let mut table = [[0; 256]; 4];
        let mut bit = 0;
        while bit < 32 {
            let mut c = 1_u32 << bit;
            let mut left = LANE;
            while left > 0 {
                c = (c >> 8) ^ TABLES[0][(c & 255) as usize];
                left -= 1;
            }
            let mut byte = 0;
            while byte < 256 {
                if byte & (1 << (bit % 8)) != 0 {
                    table[bit / 8][byte] ^= c;
                }
                byte += 1;
            }
            bit += 1;
        }
        table
    };
    let [a, b, c, d] = crc.to_le_bytes().map(usize::from);
    SHIFT[0][a] ^ SHIFT[1][b] ^ SHIFT[2][c] ^ SHIFT[3][d]
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "sse4.2")]
unsafe fn crc32c_sse42(crc: u32, mut bytes: &[u8]) -> u32 {
    use std::arch::x86_64::{_mm_crc32_u8, _mm_crc32_u64};
    let mut c = u64::from(!crc);
    while let Some((block, rest)) = bytes.split_first_chunk::<{ 3 * LANE }>() {
        let (words, _) = block.as_chunks::<8>();
        let mut middle = 0;
        let mut last = 0;
        for i in 0..LANE / 8 {
            c = _mm_crc32_u64(c, u64::from_le_bytes(words[i]));
            middle = _mm_crc32_u64(middle, u64::from_le_bytes(words[i + LANE / 8]));
            last = _mm_crc32_u64(last, u64::from_le_bytes(words[i + 2 * LANE / 8]));
        }
        c = u64::from(advance(advance(c as u32) ^ middle as u32)) ^ last;
        bytes = rest;
    }
    while bytes.len() >= 8 {
        let word = u64::from_le_bytes(bytes[..8].try_into().unwrap());
        c = _mm_crc32_u64(c, word);
        bytes = &bytes[8..];
    }
    let mut c32 = c as u32;
    for &b in bytes {
        c32 = _mm_crc32_u8(c32, b);
    }
    !c32
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parallel_crc_matches_software_at_lane_boundaries() {
        let mut state = 19_u32;
        let data: Vec<_> = (0..65536)
            .map(|_| {
                state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                (state >> 24) as u8
            })
            .collect();
        for start in 0..8 {
            for boundary in [1536, 3072, 6144, 49152] {
                for len in boundary - 1..=boundary + 8 {
                    let input = &data[start..start + len];
                    assert_eq!(crc32c_append(state, input), crc32c_sw(state, input));
                }
            }
        }
    }

    #[test]
    fn rfc3720_check_vector_and_hw_sw_parity() {
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
        assert_eq!(crc32c_sw(0, b"123456789"), 0xE306_9283);
        assert_eq!(crc32c(b""), 0);
        for len in 0..=257 {
            let data: Vec<u8> = (0..len).map(|i| (i * 37 + 13) as u8).collect();
            let hw = crc32c(&data);
            let sw = crc32c_sw(0, &data);
            assert_eq!(hw, sw, "len={len}");
            let split = len / 3;
            let chained = crc32c_append(crc32c(&data[..split]), &data[split..]);
            assert_eq!(chained, sw, "chained len={len}");
        }
    }
}
