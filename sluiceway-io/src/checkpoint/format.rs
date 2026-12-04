//! The versioned JSON envelope shared by every checkpoint adapter.
//!
//! Every adapter writes a checkpoint as `{"version": 1, "cursor": <checkpoint>}`. The version
//! identifies the envelope layout, not the caller's checkpoint type, so envelope changes can be
//! detected and migrated instead of being misread.
//!
//! Migration is forward only. Loading reads any layout in [`StoredLayout`]; saving always writes
//! [`StoredLayout::LATEST`], so an older checkpoint is upgraded by the next save. Payloads without
//! a `version` field are an implied version 0: the unversioned layout each adapter wrote before
//! the envelope existed, which differs per adapter (see [`V0Layout`]).
//!
//! To add a version: add a [`StoredLayout`] variant, teach [`StoredLayout::detect`] and
//! [`StoredLayout::decode`] about it, point [`StoredLayout::LATEST`] at it if it is the new write
//! format, and bump [`CHECKPOINT_FORMAT_VERSION`] to match.

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use thiserror::Error;

/// The envelope version written by this release.
pub const CHECKPOINT_FORMAT_VERSION: u32 = StoredLayout::LATEST.version();

/// Errors produced while encoding or decoding the stored checkpoint envelope.
#[derive(Debug, Error)]
pub enum CheckpointFormatError {
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error("unsupported checkpoint format version {found} (supported: {supported})")]
    UnsupportedVersion { found: u32, supported: u32 },
}

/// The unversioned (implied version 0) layout an adapter wrote before the envelope existed.
///
/// Version 0 has no `version` field, so the payload alone cannot say which of these it is; each
/// adapter declares the one it used to write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum V0Layout {
    /// `{"cursor": <checkpoint>}`, written by the file and object-store adapters.
    #[cfg_attr(
        not(any(feature = "object-store", test)),
        expect(dead_code, reason = "only the object-store adapter reads this layout")
    )]
    Wrapped,
    /// The bare checkpoint JSON, written by the SQL adapters.
    #[cfg_attr(
        not(any(
            feature = "sql-postgres",
            feature = "sql-mysql",
            feature = "sql-sqlite",
            test
        )),
        expect(dead_code, reason = "only the SQL adapters read this layout")
    )]
    Bare,
}

/// Every layout a stored checkpoint can have, oldest first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StoredLayout {
    /// Version 0 as written by the file and object-store adapters: `{"cursor": <checkpoint>}`.
    V0Wrapped,
    /// Version 0 as written by the SQL adapters: the bare checkpoint JSON.
    V0Bare,
    /// `{"version": 1, "cursor": <checkpoint>}`.
    V1,
}

#[derive(Deserialize)]
struct VersionHeader {
    #[serde(default)]
    version: Option<u32>,
}

/// `{"cursor": <checkpoint>}`: the shape of [`StoredLayout::V0Wrapped`], and the fields of
/// [`StoredLayout::V1`] that decoding needs.
#[derive(Serialize, Deserialize)]
struct CursorEnvelope<C> {
    cursor: C,
}

#[derive(Serialize)]
struct V1Envelope<'a, C> {
    version: u32,
    cursor: &'a C,
}

/// A checkpoint in a specific [`StoredLayout`], ready to serialize.
#[derive(Serialize)]
#[serde(untagged)]
enum Encoded<'a, C> {
    V0Wrapped(CursorEnvelope<&'a C>),
    V0Bare(&'a C),
    V1(V1Envelope<'a, C>),
}

impl<'a, C> Encoded<'a, C> {
    /// `checkpoint` in [`StoredLayout::LATEST`], the layout every save writes.
    fn latest(checkpoint: &'a C) -> Self {
        StoredLayout::LATEST.encoded(checkpoint)
    }
}

impl StoredLayout {
    /// The layout every save writes.
    const LATEST: Self = Self::V1;

    const fn version(self) -> u32 {
        match self {
            Self::V0Wrapped | Self::V0Bare => 0,
            Self::V1 => 1,
        }
    }

    /// Identify the layout of a stored payload.
    ///
    /// The version is checked before the cursor is decoded, so a newer layout is reported as
    /// [`CheckpointFormatError::UnsupportedVersion`] rather than as an opaque cursor error.
    fn detect(bytes: &[u8], v0: V0Layout) -> Result<Self, CheckpointFormatError> {
        let header = serde_json::from_slice::<VersionHeader>(bytes).map(|header| header.version);
        match (header, v0) {
            (Ok(Some(1)), _) => Ok(Self::V1),
            (Ok(Some(found)), _) => Err(CheckpointFormatError::UnsupportedVersion {
                found,
                supported: CHECKPOINT_FORMAT_VERSION,
            }),
            (Ok(None), V0Layout::Wrapped) => Ok(Self::V0Wrapped),
            // A bare version 0 cursor need not be a JSON object (or may hold a non-numeric
            // `version` field of its own), so a header that does not parse is still a candidate.
            (Ok(None) | Err(_), V0Layout::Bare) => Ok(Self::V0Bare),
            (Err(error), V0Layout::Wrapped) => Err(error.into()),
        }
    }

    /// Decode a checkpoint stored in this layout.
    fn decode<C: DeserializeOwned>(self, bytes: &[u8]) -> Result<C, CheckpointFormatError> {
        Ok(match self {
            Self::V0Wrapped | Self::V1 => {
                serde_json::from_slice::<CursorEnvelope<C>>(bytes)?.cursor
            }
            Self::V0Bare => serde_json::from_slice(bytes)?,
        })
    }

    /// The serializable form of `checkpoint` in this layout.
    ///
    /// Saves only ever write [`Self::LATEST`]; the older layouts are encodable so tests can write
    /// them from the same structs that decoding reads.
    fn encoded<C>(self, checkpoint: &C) -> Encoded<'_, C> {
        match self {
            Self::V0Wrapped => Encoded::V0Wrapped(CursorEnvelope { cursor: checkpoint }),
            Self::V0Bare => Encoded::V0Bare(checkpoint),
            Self::V1 => Encoded::V1(V1Envelope {
                version: self.version(),
                cursor: checkpoint,
            }),
        }
    }
}

/// Encode a checkpoint in the latest layout.
#[cfg(feature = "object-store")]
pub(crate) fn encode<C: Serialize>(checkpoint: &C) -> Result<Vec<u8>, CheckpointFormatError> {
    Ok(serde_json::to_vec(&Encoded::latest(checkpoint))?)
}

/// Encode a checkpoint in the latest layout, as text.
#[cfg(any(
    feature = "sql-postgres",
    feature = "sql-mysql",
    feature = "sql-sqlite"
))]
pub(crate) fn encode_string<C: Serialize>(checkpoint: &C) -> Result<String, CheckpointFormatError> {
    Ok(serde_json::to_string(&Encoded::latest(checkpoint))?)
}

/// Decode a checkpoint stored in any supported layout. `v0` is the unversioned layout the calling
/// adapter wrote before the envelope existed.
pub(crate) fn decode<C: DeserializeOwned>(
    bytes: &[u8],
    v0: V0Layout,
) -> Result<C, CheckpointFormatError> {
    StoredLayout::detect(bytes, v0)?.decode(bytes)
}

/// Encode a checkpoint the way the adapter using `v0` wrote it before the envelope existed.
#[cfg(test)]
pub(crate) fn encode_v0<C: Serialize>(v0: V0Layout, checkpoint: &C) -> Vec<u8> {
    let layout = match v0 {
        V0Layout::Wrapped => StoredLayout::V0Wrapped,
        V0Layout::Bare => StoredLayout::V0Bare,
    };
    serde_json::to_vec(&layout.encoded(checkpoint)).unwrap()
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

    const V0_LAYOUTS: [V0Layout; 2] = [V0Layout::Wrapped, V0Layout::Bare];

    #[cfg(feature = "object-store")]
    #[test]
    fn pins_the_serialized_envelope() {
        let encoded = encode(&cursor()).unwrap();
        assert_eq!(std::str::from_utf8(&encoded).unwrap(), PINNED);
        for legacy in V0_LAYOUTS {
            let decoded: Cursor = decode(&encoded, legacy).unwrap();
            assert_eq!(decoded, cursor());
        }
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
        for legacy in V0_LAYOUTS {
            let decoded: Cursor = decode(encoded.as_bytes(), legacy).unwrap();
            assert_eq!(decoded, cursor());
        }
    }

    #[test]
    fn decodes_regardless_of_field_order() {
        let body = json!({"cursor": {"partition": "events", "offset": u64::MAX}, "version": 1});
        for legacy in V0_LAYOUTS {
            let decoded: Cursor = decode(body.to_string().as_bytes(), legacy).unwrap();
            assert_eq!(decoded, cursor());
        }
    }

    #[test]
    fn detects_each_layout() {
        let cases = [
            (
                V0Layout::Wrapped,
                r#"{"cursor":1}"#,
                StoredLayout::V0Wrapped,
            ),
            (V0Layout::Bare, r#"{"offset":1}"#, StoredLayout::V0Bare),
            (V0Layout::Bare, "1", StoredLayout::V0Bare),
            (V0Layout::Bare, r#"{"version":"x"}"#, StoredLayout::V0Bare),
            (
                V0Layout::Wrapped,
                r#"{"version":1,"cursor":1}"#,
                StoredLayout::V1,
            ),
            (
                V0Layout::Bare,
                r#"{"version":1,"cursor":1}"#,
                StoredLayout::V1,
            ),
        ];
        for (v0, body, expected) in cases {
            let detected = StoredLayout::detect(body.as_bytes(), v0).unwrap();
            assert_eq!(detected, expected, "{body} {v0:?}");
        }
    }

    #[test]
    fn every_layout_round_trips() {
        let cases = [
            (
                StoredLayout::V0Wrapped,
                V0Layout::Wrapped,
                r#"{"cursor":{"partition":"events","offset":18446744073709551615}}"#,
            ),
            (
                StoredLayout::V0Bare,
                V0Layout::Bare,
                r#"{"partition":"events","offset":18446744073709551615}"#,
            ),
            (StoredLayout::V1, V0Layout::Wrapped, PINNED),
            (StoredLayout::V1, V0Layout::Bare, PINNED),
        ];
        for (layout, v0, pinned) in cases {
            let encoded = serde_json::to_vec(&layout.encoded(&cursor())).unwrap();
            assert_eq!(std::str::from_utf8(&encoded).unwrap(), pinned, "{layout:?}");
            assert_eq!(
                StoredLayout::detect(&encoded, v0).unwrap(),
                layout,
                "{layout:?}"
            );
            let decoded: Cursor = layout.decode(&encoded).unwrap();
            assert_eq!(decoded, cursor(), "{layout:?}");
        }
    }

    #[test]
    fn encodes_each_adapters_v0_write() {
        assert_eq!(
            encode_v0(V0Layout::Wrapped, &cursor()),
            br#"{"cursor":{"partition":"events","offset":18446744073709551615}}"#
        );
        assert_eq!(
            encode_v0(V0Layout::Bare, &cursor()),
            br#"{"partition":"events","offset":18446744073709551615}"#
        );
    }

    #[test]
    fn latest_layout_matches_the_published_version() {
        assert_eq!(StoredLayout::LATEST.version(), CHECKPOINT_FORMAT_VERSION);
        assert_eq!(CHECKPOINT_FORMAT_VERSION, 1);
    }

    #[test]
    fn decodes_implied_version_zero_wrapped() {
        let body = json!({"cursor": {"partition": "events", "offset": u64::MAX}});
        let decoded: Cursor = decode(body.to_string().as_bytes(), V0Layout::Wrapped).unwrap();
        assert_eq!(decoded, cursor());
    }

    #[test]
    fn decodes_implied_version_zero_bare() {
        let body = json!({"partition": "events", "offset": u64::MAX});
        let decoded: Cursor = decode(body.to_string().as_bytes(), V0Layout::Bare).unwrap();
        assert_eq!(decoded, cursor());

        // Bare legacy cursors need not be JSON objects.
        let decoded: u64 = decode(b"42", V0Layout::Bare).unwrap();
        assert_eq!(decoded, 42);
        let decoded: String = decode(br#""token""#, V0Layout::Bare).unwrap();
        assert_eq!(decoded, "token");
    }

    #[test]
    fn rejects_unknown_versions() {
        for version in [0, 2] {
            let body = json!({"version": version, "cursor": {"partition": "events", "offset": 1}});
            for legacy in V0_LAYOUTS {
                let decoded: Result<Cursor, _> = decode(body.to_string().as_bytes(), legacy);
                assert!(
                    matches!(
                        decoded,
                        Err(CheckpointFormatError::UnsupportedVersion { found, supported: 1 })
                            if found == version
                    ),
                    "{body} {legacy:?}"
                );
            }
        }
    }

    #[test]
    fn rejects_malformed_payloads() {
        let cases = [
            (V0Layout::Wrapped, "not json"),
            (V0Layout::Wrapped, r#"{"partition":"events","offset":1}"#),
            (V0Layout::Wrapped, r#"{"cursor":123}"#),
            (V0Layout::Wrapped, "42"),
            (V0Layout::Bare, "not json"),
            (
                V0Layout::Bare,
                r#"{"cursor":{"partition":"events","offset":1}}"#,
            ),
            (V0Layout::Bare, "123"),
            (V0Layout::Wrapped, r#"{"version":1}"#),
            (V0Layout::Bare, r#"{"version":1}"#),
            (V0Layout::Wrapped, r#"{"version":1,"cursor":123}"#),
            (V0Layout::Bare, r#"{"version":1,"cursor":123}"#),
        ];
        for (legacy, body) in cases {
            let decoded: Result<Cursor, _> = decode(body.as_bytes(), legacy);
            assert!(
                matches!(decoded, Err(CheckpointFormatError::Json(_))),
                "{body} {legacy:?}"
            );
        }
    }
}
