//! The checksum of a record.

/// Below this crc32fast goes byte by byte, and most records are smaller.
const FAST: usize = 128;

/// The value of `crc32fast::hash`, five times sooner for a small record.
#[inline]
pub(crate) fn crc32(data: &[u8]) -> u32 {
    if data.len() < 4 || data.len() >= FAST {
        return crc32fast::hash(data);
    }
    // A crc begins with all ones, which is the same as beginning with zero and
    // the first four bytes inverted. From zero, zeros in front change nothing.
    let mut padded = [0; FAST];
    let start = FAST - data.len();
    padded[start..].copy_from_slice(data);
    for byte in &mut padded[start..start + 4] {
        *byte = !*byte;
    }
    let mut crc = crc32fast::Hasher::new_with_initial(u32::MAX);
    crc.update(&padded);
    crc.finalize()
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_small_record_has_the_same_crc_as_ever() {
        let data: Vec<u8> = (0..300u32).map(|i| (i * 7 + 3) as u8).collect();
        for len in 0..data.len() {
            assert_eq!(super::crc32(&data[..len]), crc32fast::hash(&data[..len]), "{len} bytes");
        }
        assert_eq!(super::crc32(b"123456789"), 0xCBF4_3926);
    }
}
