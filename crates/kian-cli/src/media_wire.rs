//! Wire helpers for the channel-edge media payload (ADR-062).
//!
//! The media *tools* are host-contributed (ADR-104), but the payload shape
//! they travel in — base64 bytes and the two default media types — is
//! channel-edge semantics and stays in the kernel. These helpers are the
//! smallest surface the inbound media edge and the outbound voice edge share.

/// Default image media type when a payload item omits one.
pub const DEFAULT_IMAGE_MEDIA_TYPE: &str = "image/png";
/// Default audio media type when a payload item omits one.
pub const DEFAULT_AUDIO_MEDIA_TYPE: &str = "audio/wav";

const B64_ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

pub fn base64_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let first = chunk[0] as u32;
        let second = u32::from(*chunk.get(1).unwrap_or(&0));
        let third = u32::from(*chunk.get(2).unwrap_or(&0));
        let value = (first << 16) | (second << 8) | third;
        out.push(B64_ALPHABET[((value >> 18) & 63) as usize] as char);
        out.push(B64_ALPHABET[((value >> 12) & 63) as usize] as char);
        if chunk.len() > 1 {
            out.push(B64_ALPHABET[((value >> 6) & 63) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(B64_ALPHABET[(value & 63) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

/// Decodes standard padded base64; `None` on malformed or non-canonical input.
pub fn base64_decode(text: &str) -> Option<Vec<u8>> {
    let bytes = text.as_bytes();
    if !bytes.len().is_multiple_of(4) {
        return None;
    }
    let mut out = Vec::with_capacity(bytes.len() / 4 * 3);
    for chunk in bytes.chunks(4) {
        let mut pad = 0usize;
        let mut value: u32 = 0;
        for (index, byte) in chunk.iter().enumerate() {
            let digit = if *byte == b'=' {
                if index < 2 {
                    return None;
                }
                pad += 1;
                0
            } else {
                if pad > 0 {
                    return None;
                }
                match *byte {
                    b'A'..=b'Z' => u32::from(byte - b'A'),
                    b'a'..=b'z' => u32::from(byte - b'a') + 26,
                    b'0'..=b'9' => u32::from(byte - b'0') + 52,
                    b'+' => 62,
                    b'/' => 63,
                    _ => return None,
                }
            };
            value = (value << 6) | digit;
        }
        out.push((value >> 16) as u8);
        if pad < 2 {
            out.push((value >> 8) as u8);
        }
        if pad < 1 {
            out.push(value as u8);
        }
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base64_round_trips_every_padding_shape() {
        for bytes in [b"".as_slice(), b"a", b"hi", b"hey", b"hello world"] {
            let encoded = base64_encode(bytes);
            assert_eq!(base64_decode(&encoded).as_deref(), Some(bytes));
        }
    }

    #[test]
    fn malformed_base64_is_refused() {
        assert!(base64_decode("!!!!").is_none());
        assert!(base64_decode("aGk").is_none());
        assert!(base64_decode("aG=k").is_none());
    }
}
