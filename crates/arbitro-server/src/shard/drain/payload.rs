//! What a consumer gets of a stored message.

use arbitro_store::{flags, Entry};

/// Split a stored entry into `(reply_to, payload)`. An entry that does not
/// hold what its flags say is handed over as it is.
///
/// ```text
/// HAS_HEADERS   [payload_len: u32 LE][payload][headers]   headers stay here
/// HAS_REPLY_TO  [reply_len: u16 LE][reply_to][payload]
/// ```
pub(super) fn split<'a>(entry: &Entry<'a>) -> (&'a [u8], &'a [u8]) {
    let mut payload = entry.payload;
    if entry.flags & flags::HAS_HEADERS != 0 {
        if let Some((len, rest)) = payload.split_first_chunk::<4>() {
            payload = rest.get(..u32::from_le_bytes(*len) as usize).unwrap_or(payload);
        }
    }
    if entry.flags & flags::HAS_REPLY_TO != 0 {
        if let Some((len, rest)) = payload.split_first_chunk::<2>() {
            if let Some(parts) = rest.split_at_checked(u16::from_le_bytes(*len) as usize) {
                return parts;
            }
        }
    }
    (&[], payload)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(flags: u8, payload: &[u8]) -> Entry<'_> {
        Entry {
            seq: 1,
            stream_id: 1,
            timestamp: 0,
            subject: b"s",
            payload,
            flags,
        }
    }

    #[test]
    fn headers_stay_and_the_reply_address_goes_apart() {
        let both = flags::HAS_HEADERS | flags::HAS_REPLY_TO;
        let stored = b"\x08\0\0\0\x03\0inbodyHEADERS";
        assert_eq!(split(&entry(0, b"body")), (&b""[..], &b"body"[..]));
        assert_eq!(split(&entry(flags::HAS_REPLY_TO, b"\x02\0inbody")), (&b"in"[..], &b"body"[..]));
        assert_eq!(split(&entry(both, stored)), (&b"inb"[..], &b"ody"[..]));
    }

    #[test]
    fn a_length_that_does_not_fit_is_not_believed() {
        for flags in [flags::HAS_HEADERS, flags::HAS_REPLY_TO] {
            for stored in [&b"\xff\xff\xff\x00x"[..], b"\xff", b""] {
                assert_eq!(split(&entry(flags, stored)), (&b""[..], stored));
            }
        }
    }
}
