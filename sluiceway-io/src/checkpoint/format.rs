//! The versioned JSON envelope shared by every checkpoint adapter.
//!
//! Every adapter stores a checkpoint as `{"version": 1, "cursor": <checkpoint>}`. The version
//! identifies the envelope layout, not the caller's checkpoint type, so future envelope changes
//! can be detected and migrated instead of being misread.

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use thiserror::Error;

/// The envelope version written by this release.
pub const CHECKPOINT_FORMAT_VERSION: u32 = 1;

/// Errors produced while encoding or decoding the stored checkpoint envelope.
#[derive(Debug, Error)]
pub enum CheckpointFormatError {
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error("unsupported checkpoint format version {found} (supported: {supported})")]
    UnsupportedVersion { found: u32, supported: u32 },
}

#[derive(Serialize)]
struct EncodeEnvelope<'a, C> {
    version: u32,
    cursor: &'a C,
}

#[derive(Deserialize)]
struct VersionHeader {
    version: u32,
}

#[derive(Deserialize)]
struct DecodeEnvelope<C> {
    cursor: C,
}

fn envelope<C>(checkpoint: &C) -> EncodeEnvelope<'_, C> {
    EncodeEnvelope {
        version: CHECKPOINT_FORMAT_VERSION,
        cursor: checkpoint,
    }
}

#[cfg(feature = "object-store")]
pub(crate) fn encode<C: Serialize>(checkpoint: &C) -> Result<Vec<u8>, CheckpointFormatError> {
    Ok(serde_json::to_vec(&envelope(checkpoint))?)
}

#[cfg(any(
    feature = "sql-postgres",
    feature = "sql-mysql",
    feature = "sql-sqlite"
))]
pub(crate) fn encode_string<C: Serialize>(checkpoint: &C) -> Result<String, CheckpointFormatError> {
    Ok(serde_json::to_string(&envelope(checkpoint))?)
}

pub(crate) fn decode<C: DeserializeOwned>(bytes: &[u8]) -> Result<C, CheckpointFormatError> {
    // Check the version before decoding the cursor so a future layout is reported as such rather
    // than as an opaque cursor deserialization failure.
    let VersionHeader { version } = serde_json::from_slice(bytes)?;
    if version != CHECKPOINT_FORMAT_VERSION {
        return Err(CheckpointFormatError::UnsupportedVersion {
            found: version,
            supported: CHECKPOINT_FORMAT_VERSION,
        });
    }
    let DecodeEnvelope { cursor } = serde_json::from_slice(bytes)?;
    Ok(cursor)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
    struct Cursor {
        partition: String,
        offset: u64,
    }

    fn cursor() -> Cursor {
        Cursor {
            partition: "events".to_owned(),
            offset: u64::MAX,
        }
    }

    const PINNED: &str =
        r#"{"version":1,"cursor":{"partition":"events","offset":18446744073709551615}}"#;

    #[cfg(feature = "object-store")]
    #[test]
    fn pins_the_serialized_envelope() {
        let encoded = encode(&cursor()).unwrap();
        assert_eq!(std::str::from_utf8(&encoded).unwrap(), PINNED);
        let decoded: Cursor = decode(&encoded).unwrap();
        assert_eq!(decoded, cursor());
    }

    #[cfg(any(
        feature = "sql-postgres",
        feature = "sql-mysql",
        feature = "sql-sqlite"
    ))]
    #[test]
    fn pins_the_serialized_envelope_as_text() {
        let encoded = encode_string(&cursor()).unwrap();
        assert_eq!(encoded, PINNED);
        let decoded: Cursor = decode(encoded.as_bytes()).unwrap();
        assert_eq!(decoded, cursor());
    }

    #[test]
    fn decodes_regardless_of_field_order() {
        let body = json!({"cursor": {"partition": "events", "offset": u64::MAX}, "version": 1});
        let decoded: Cursor = decode(body.to_string().as_bytes()).unwrap();
        assert_eq!(decoded, cursor());
    }

    #[test]
    fn rejects_unknown_versions() {
        let body = json!({"version": 2, "cursor": {"partition": "events", "offset": 1}});
        let decoded: Result<Cursor, _> = decode(body.to_string().as_bytes());
        assert!(matches!(
            decoded,
            Err(CheckpointFormatError::UnsupportedVersion {
                found: 2,
                supported: 1
            })
        ));
    }

    #[test]
    fn rejects_unversioned_and_malformed_payloads() {
        for body in [
            "not json",
            r#"{"cursor":{"partition":"events","offset":1}}"#,
            r#"{"partition":"events","offset":1}"#,
            r#"{"version":1}"#,
            r#"{"version":1,"cursor":123}"#,
        ] {
            let decoded: Result<Cursor, _> = decode(body.as_bytes());
            assert!(
                matches!(decoded, Err(CheckpointFormatError::Json(_))),
                "{body}"
            );
        }
    }
}
