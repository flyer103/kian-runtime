//! Deterministic channel-delivery identities (ADR-089).

use kian_core::seams::{ChannelDelivery, ChannelError};
use sha2::{Digest, Sha256};

pub const MAX_DELIVERY_KEY_BYTES: usize = 256;

const PART_KEY_DOMAIN: &[u8] = b"kian.channel-delivery.part.v1";

pub fn validate_delivery_key(key: &str) -> Result<(), String> {
    if key.is_empty() {
        return Err("a delivery key must not be empty".into());
    }
    if key.len() > MAX_DELIVERY_KEY_BYTES {
        return Err(format!(
            "a delivery key must be at most {MAX_DELIVERY_KEY_BYTES} UTF-8 bytes, got {}",
            key.len()
        ));
    }
    Ok(())
}

/// Returns the exact logical key for a one-part send, or the SHA-256 hex
/// of domain-separated fields framed as `u64` big-endian byte length plus
/// UTF-8 bytes for a split send (ADR-089). `part_index` is 1-based.
pub fn delivery_part_key(
    logical_key: &str,
    part_index: usize,
    total_parts: usize,
) -> Result<String, String> {
    validate_delivery_key(logical_key)?;
    if total_parts == 0 {
        return Err("a delivery must have at least one part".into());
    }
    if part_index == 0 || part_index > total_parts {
        return Err(format!(
            "delivery part index must be between 1 and {total_parts}, got {part_index}"
        ));
    }
    if total_parts == 1 {
        return Ok(logical_key.to_string());
    }

    let mut hasher = Sha256::new();
    for field in [
        PART_KEY_DOMAIN,
        logical_key.as_bytes(),
        part_index.to_string().as_bytes(),
        total_parts.to_string().as_bytes(),
    ] {
        hasher.update((field.len() as u64).to_be_bytes());
        hasher.update(field);
    }
    Ok(hasher
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect())
}

pub fn refuse_keyed_delivery(
    channel: &str,
    delivery: &ChannelDelivery,
) -> Result<(), ChannelError> {
    if delivery.delivery_key.is_some() {
        return Err(ChannelError::DeliveryFailed(format!(
            "channel `{channel}` does not support delivery idempotency; refused a keyed delivery \
             before send"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{delivery_part_key, validate_delivery_key};

    #[test]
    fn part_key_vectors_are_stable_and_part_count_sensitive() {
        let logical_key = "job:deliver:run-1:notify";
        assert_eq!(
            delivery_part_key(logical_key, 1, 2).unwrap(),
            "5559a6302f62f970a9d811894d4cfacc467be03c29301a174e97ccd60fd4c8b6"
        );
        assert_eq!(
            delivery_part_key(logical_key, 2, 2).unwrap(),
            "c16b208d15d7fb1791ab9b0046440ba831caa03fb6c7d70a5330cd9a096d1cb1"
        );
        assert_eq!(
            delivery_part_key(logical_key, 1, 3).unwrap(),
            "c346261f1794134c798c99727ce3a34cf3a1be64d6696f89506b3df45027c9f9"
        );
    }

    #[test]
    fn one_part_uses_the_logical_key_exactly() {
        let key = "job:deliver:run-1:notify";
        assert_eq!(delivery_part_key(key, 1, 1).unwrap(), key);
    }

    #[test]
    fn key_and_part_bounds_fail_closed() {
        assert!(validate_delivery_key("").is_err());
        let max = "x".repeat(256);
        let over = "x".repeat(257);
        assert!(validate_delivery_key(&max).is_ok());
        assert!(validate_delivery_key(&over).is_err());
        assert!(delivery_part_key("key", 0, 2).is_err());
        assert!(delivery_part_key("key", 3, 2).is_err());
        assert!(delivery_part_key("key", 1, 0).is_err());
    }
}
