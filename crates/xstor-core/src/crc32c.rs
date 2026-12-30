//! Hardware-accelerated CRC32C (Castagnoli) with x86_64 SSE4.2 instructions
//! and a fast software lookup-table fallback.

const POLY: u32 = 0x82F6_3B78;

const fn make_table() -> [u32; 256] {
    let mut table = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        let mut crc = i as u32;
        let mut j = 0;
        while j < 8 {
            if (crc & 1) != 0 {
                crc = (crc >> 1) ^ POLY;
            } else {
                crc >>= 1;
            }
            j += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
}

static CRC32C_TABLE: [u32; 256] = make_table();

/// Compute CRC32C checksum over `data`.
#[inline]
pub fn crc32c(data: &[u8]) -> u32 {
    crc32c_append(0, data)
}

/// Incrementally update an existing CRC32C checksum with `data`.
#[inline]
pub fn crc32c_append(seed: u32, data: &[u8]) -> u32 {
    #[cfg(target_arch = "x86_64")]
    {
        if std::arch::is_x86_feature_detected!("sse4.2") {
            return unsafe { crc32c_sse42(seed, data) };
        }
    }
    crc32c_sw(seed, data)
}

#[inline]
fn crc32c_sw(seed: u32, data: &[u8]) -> u32 {
    let mut crc = !seed;
    for &b in data {
        let idx = ((crc ^ (b as u32)) & 0xFF) as usize;
        crc = (crc >> 8) ^ CRC32C_TABLE[idx];
    }
    !crc
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "sse4.2")]
unsafe fn crc32c_sse42(seed: u32, data: &[u8]) -> u32 {
    use std::arch::x86_64::{_mm_crc32_u64, _mm_crc32_u8};

    let mut crc = (!seed) as u64;
    let mut chunks = data.chunks_exact(8);
    for chunk in &mut chunks {
        let v = u64::from_le_bytes(chunk.try_into().unwrap());
        crc = _mm_crc32_u64(crc, v);
    }
    let mut crc32 = crc as u32;
    for &b in chunks.remainder() {
        crc32 = _mm_crc32_u8(crc32, b);
    }
    !crc32
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_crc32c_standard_vector() {
        // RFC 3720 / iSCSI standard test vector: "123456789" -> 0xE3069283
        let expected = 0xE306_9283u32;
        assert_eq!(crc32c(b"123456789"), expected);
        assert_eq!(crc32c_sw(0, b"123456789"), expected);
    }

    #[test]
    fn test_crc32c_large_buffer() {
        let data: Vec<u8> = (0..65536).map(|i| (i * 31) as u8).collect();
        assert_eq!(crc32c(&data), crc32c_sw(0, &data));
    }
}
