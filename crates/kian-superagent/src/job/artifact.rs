//! Bundle-owned binary artifact port (ADR-092).

use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::plan::ArtifactSpec;

/// The canonical event-carried reference to one disposable blob.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArtifactBlobRef {
    pub artifact: ArtifactBlobMetadata,
}

/// The identity, size and media type of one content-addressed blob.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArtifactBlobMetadata {
    pub id: String,
    pub size: u64,
    pub media_type: String,
}

impl ArtifactBlobRef {
    /// Parse and validate the canonical nested reference used by events.
    pub fn from_value(value: &Value) -> Result<Self, ArtifactBlobError> {
        let reference: Self = serde_json::from_value(value.clone())
            .map_err(|error| ArtifactBlobError::Invalid(format!("blob ref: {error}")))?;
        reference.validate()?;
        Ok(reference)
    }

    /// Validate the closed id/media shape.
    pub fn validate(&self) -> Result<(), ArtifactBlobError> {
        validate_id(&self.artifact.id)?;
        if self.artifact.media_type.trim().is_empty() {
            return Err(ArtifactBlobError::Invalid(
                "blob media_type must not be empty".into(),
            ));
        }
        Ok(())
    }

    #[must_use]
    pub fn sha256(&self) -> String {
        format!("sha256:{}", self.artifact.id)
    }
}

/// Absence is `Ok(None)`; every invalid or unreadable condition is an error.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ArtifactBlobError {
    #[error("invalid artifact blob: {0}")]
    Invalid(String),
    #[error("artifact blob adapter I/O: {0}")]
    Io(String),
}

/// What `stat` observes without reading the bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArtifactBlobStat {
    pub id: String,
    pub size: u64,
}

/// The bundle's only storage seam for binary artifact bytes.
pub trait ArtifactBlobPort: Send + Sync {
    fn put(
        &self,
        bytes: Vec<u8>,
        media_type: String,
    ) -> BoxFuture<'static, Result<ArtifactBlobRef, ArtifactBlobError>>;

    fn stat(
        &self,
        id: String,
    ) -> BoxFuture<'static, Result<Option<ArtifactBlobStat>, ArtifactBlobError>>;

    fn read(&self, id: String) -> BoxFuture<'static, Result<Option<Vec<u8>>, ArtifactBlobError>>;
}

pub(crate) struct UnmountedArtifactBlobPort;

impl ArtifactBlobPort for UnmountedArtifactBlobPort {
    fn put(
        &self,
        _bytes: Vec<u8>,
        _media_type: String,
    ) -> BoxFuture<'static, Result<ArtifactBlobRef, ArtifactBlobError>> {
        Box::pin(async {
            Err(ArtifactBlobError::Io(
                "artifact blob port is not mounted".into(),
            ))
        })
    }

    fn stat(
        &self,
        _id: String,
    ) -> BoxFuture<'static, Result<Option<ArtifactBlobStat>, ArtifactBlobError>> {
        Box::pin(async {
            Err(ArtifactBlobError::Io(
                "artifact blob port is not mounted".into(),
            ))
        })
    }

    fn read(&self, _id: String) -> BoxFuture<'static, Result<Option<Vec<u8>>, ArtifactBlobError>> {
        Box::pin(async {
            Err(ArtifactBlobError::Io(
                "artifact blob port is not mounted".into(),
            ))
        })
    }
}

/// The content-addressed id of exact bytes.
#[must_use]
pub fn sha256_id(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

pub(crate) fn validate_id(id: &str) -> Result<(), ArtifactBlobError> {
    if id.len() == 64
        && id
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        Ok(())
    } else {
        Err(ArtifactBlobError::Invalid(format!(
            "id {id:?} is not 64 lowercase hex characters"
        )))
    }
}

pub(crate) fn selector(produces: &ArtifactSpec) -> Option<(&str, &str)> {
    produces
        .selector
        .as_ref()
        .map(|selector| (selector.tool.as_str(), selector.artifact_name.as_str()))
}

pub(crate) fn base64_encode(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0];
        let b1 = chunk.get(1).copied().unwrap_or(0);
        let b2 = chunk.get(2).copied().unwrap_or(0);
        out.push(ALPHABET[(b0 >> 2) as usize] as char);
        out.push(ALPHABET[(((b0 & 0x03) << 4) | (b1 >> 4)) as usize] as char);
        out.push(if chunk.len() > 1 {
            ALPHABET[(((b1 & 0x0f) << 2) | (b2 >> 6)) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            ALPHABET[(b2 & 0x3f) as usize] as char
        } else {
            '='
        });
    }
    out
}

pub(crate) fn base64_decode(text: &str) -> Result<Vec<u8>, ArtifactBlobError> {
    fn value(byte: u8) -> Option<u8> {
        match byte {
            b'A'..=b'Z' => Some(byte - b'A'),
            b'a'..=b'z' => Some(byte - b'a' + 26),
            b'0'..=b'9' => Some(byte - b'0' + 52),
            b'+' => Some(62),
            b'/' => Some(63),
            _ => None,
        }
    }
    if !text.len().is_multiple_of(4) {
        return Err(ArtifactBlobError::Invalid(
            "attachment base64 length is not a multiple of four".into(),
        ));
    }
    let mut out = Vec::with_capacity(text.len() / 4 * 3);
    for (index, chunk) in text.as_bytes().as_chunks::<4>().0.iter().enumerate() {
        let last = index + 1 == text.len() / 4;
        let a = value(chunk[0]).ok_or_else(|| {
            ArtifactBlobError::Invalid("attachment base64 has an invalid byte".into())
        })?;
        let b = value(chunk[1]).ok_or_else(|| {
            ArtifactBlobError::Invalid("attachment base64 has an invalid byte".into())
        })?;
        let c = if chunk[2] == b'=' {
            if !last || chunk[3] != b'=' {
                return Err(ArtifactBlobError::Invalid(
                    "attachment base64 padding is malformed".into(),
                ));
            }
            0
        } else {
            value(chunk[2]).ok_or_else(|| {
                ArtifactBlobError::Invalid("attachment base64 has an invalid byte".into())
            })?
        };
        let d = if chunk[3] == b'=' {
            if !last {
                return Err(ArtifactBlobError::Invalid(
                    "attachment base64 padding is malformed".into(),
                ));
            }
            0
        } else {
            value(chunk[3]).ok_or_else(|| {
                ArtifactBlobError::Invalid("attachment base64 has an invalid byte".into())
            })?
        };
        out.push((a << 2) | (b >> 4));
        if chunk[2] != b'=' {
            out.push((b << 4) | (c >> 2));
        }
        if chunk[3] != b'=' {
            out.push((c << 6) | d);
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::{ArtifactBlobRef, base64_decode, base64_encode, sha256_id};
    use serde_json::json;

    #[test]
    fn blob_refs_are_the_closed_nested_canonical_shape() {
        let id = sha256_id(b"bytes");
        let value = json!({
            "artifact": {
                "id": id.clone(),
                "size": 5,
                "media_type": "application/octet-stream"
            }
        });
        let reference = ArtifactBlobRef::from_value(&value).expect("canonical ref");
        assert_eq!(reference.artifact.size, 5);
        assert_eq!(reference.sha256(), format!("sha256:{id}"));
        assert!(
            ArtifactBlobRef::from_value(&json!({
                "artifact": {
                    "id": "A".repeat(64),
                    "size": 5,
                    "media_type": "application/octet-stream"
                }
            }))
            .is_err()
        );
        assert!(
            ArtifactBlobRef::from_value(&json!({
                "artifact": {
                    "id": id,
                    "size": 5,
                    "media_type": "application/octet-stream",
                    "path": "/escape"
                }
            }))
            .is_err()
        );
    }

    #[test]
    fn exact_bytes_round_trip_through_intent_base64() {
        for bytes in [
            Vec::new(),
            b"f".to_vec(),
            b"fo".to_vec(),
            b"foo".to_vec(),
            vec![0, 255, 1, 2, 3],
        ] {
            assert_eq!(base64_decode(&base64_encode(&bytes)).unwrap(), bytes);
        }
        assert!(base64_decode("a").is_err());
        assert!(base64_decode("@@@@").is_err());
    }
}
