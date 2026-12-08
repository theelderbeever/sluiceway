//! The versioned JSON envelope shared by every checkpoint adapter.
//!
//! Every adapter writes a checkpoint as `{"version": 1, "cursor": <checkpoint>}`. The version
//! identifies the envelope layout, not the caller's checkpoint type, so envelope changes can be
//! detected and migrated instead of being misread.
//!
//! Migration is forward only. Loading reads any layout the adapter has ever written; saving always
//! writes the latest envelope, so an older checkpoint is upgraded by the next save. Payloads
//! without a `version` field are an implied version 0: the unversioned layout each adapter wrote
//! before the envelope existed, which differs per adapter. Each adapter therefore owns a layout
//! enum holding only the layouts it really wrote (`ObjectStoreLayout` in `object_store.rs`,
//! `SqlLayout` in `sql.rs`); this module holds the pieces they share.
//!
//! The layout enums deliberately have no serde derives. Decoding reads the payload's [`Header`]
//! first and then deserializes exactly one variant, rather than trying variants in turn (as
//! `#[serde(untagged)]` would), so a payload can never be misread as whichever layout happens to
//! parse first.
//!
//! To add a version: add an envelope struct here whose `version` is a [`Version`] marker, add a
//! variant holding it to every adapter's layout enum (the compiler then flags each `into_cursor`)
//! along with an arm in its `decode`, make [`encode`]/[`encode_string`] write it if it is the new
//! write format, and bump [`CHECKPOINT_FORMAT_VERSION`] to match.

use std::fmt;

use serde::{
    Deserialize, Deserializer, Serialize, Serializer,
    de::{self, IgnoredAny, MapAccess, Visitor},
};
use serde_json::Value;
use thiserror::Error;

/// The `version` of [`V1Envelope`].
pub(crate) const V1_VERSION: u32 = 1;

/// The envelope version written by this release.
pub const CHECKPOINT_FORMAT_VERSION: u32 = V1_VERSION;

/// Errors produced while encoding or decoding the stored checkpoint envelope.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum CheckpointFormatError {
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error("unsupported checkpoint format version {found} (supported: {supported})")]
    UnsupportedVersion { found: u32, supported: u32 },
}

impl CheckpointFormatError {
    pub(crate) fn unsupported(found: u32) -> Self {
        Self::UnsupportedVersion {
            found,
            supported: CHECKPOINT_FORMAT_VERSION,
        }
    }
}

/// An envelope `version` field that can only hold `N`.
///
/// Serializes as `N`; deserializing any other value is an error. An envelope struct using it
/// cannot be constructed, or decoded, with the wrong version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Version<const N: u32>;

impl<const N: u32> Serialize for Version<N> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_u32(N)
    }
}

impl<'de, const N: u32> Deserialize<'de> for Version<N> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let found = u32::deserialize(deserializer)?;
        if found == N {
            Ok(Self)
        } else {
            Err(de::Error::custom(format_args!(
                "expected checkpoint format version {N}, found {found}"
            )))
        }
    }
}

/// `{"version": 1, "cursor": <checkpoint>}`.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct V1Envelope<C> {
    version: Version<V1_VERSION>,
    cursor: C,
}

impl<C> V1Envelope<C> {
    pub(crate) fn new(cursor: C) -> Self {
        Self {
            version: Version,
            cursor,
        }
    }

    pub(crate) fn into_cursor(self) -> C {
        self.cursor
    }
}

/// The top-level fields of a stored payload that identify its layout.
///
/// Deserializes only from a JSON object (a derived struct would also accept an array), and skips
/// every field value other than `version`.
#[derive(Default)]
pub(crate) struct Header {
    /// The raw `version` value, if the field is present.
    pub(crate) version: Option<Value>,
    pub(crate) has_cursor: bool,
    /// Whether any field other than `version` and `cursor` is present.
    pub(crate) has_other_fields: bool,
}

impl<'de> Deserialize<'de> for Header {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(HeaderVisitor)
    }
}

struct HeaderVisitor;

impl<'de> Visitor<'de> for HeaderVisitor {
    type Value = Header;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a JSON object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Header, A::Error> {
        let mut header = Header::default();
        while let Some(key) = map.next_key::<String>()? {
            match key.as_str() {
                "version" => header.version = Some(map.next_value()?),
                "cursor" => {
                    map.next_value::<IgnoredAny>()?;
                    header.has_cursor = true;
                }
                _ => {
                    map.next_value::<IgnoredAny>()?;
                    header.has_other_fields = true;
                }
            }
        }
        Ok(header)
    }
}

/// Encode a checkpoint in the latest layout.
#[cfg(any(feature = "filesystem", feature = "object-store"))]
pub(crate) fn encode<C: Serialize>(checkpoint: &C) -> Result<Vec<u8>, CheckpointFormatError> {
    Ok(serde_json::to_vec(&V1Envelope::new(checkpoint))?)
}

/// Encode a checkpoint in the latest layout, as text.
#[cfg(any(
    feature = "sql-postgres",
    feature = "sql-mysql",
    feature = "sql-sqlite"
))]
pub(crate) fn encode_string<C: Serialize>(checkpoint: &C) -> Result<String, CheckpointFormatError> {
    Ok(serde_json::to_string(&V1Envelope::new(checkpoint))?)
}

#[cfg(test)]
pub(crate) mod tests {
    use serde::Deserialize;

    use super::*;

    #[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
    pub(crate) struct Cursor {
        partition: String,
        offset: u64,
    }

    pub(crate) fn cursor() -> Cursor {
        Cursor {
            partition: "events".to_owned(),
            offset: u64::MAX,
        }
    }

    /// [`cursor`] in the latest envelope.
    pub(crate) const PINNED: &str =
        r#"{"version":1,"cursor":{"partition":"events","offset":18446744073709551615}}"#;

    #[cfg(any(feature = "filesystem", feature = "object-store"))]
    #[test]
    fn pins_the_serialized_envelope() {
        let encoded = encode(&cursor()).unwrap();
        assert_eq!(std::str::from_utf8(&encoded).unwrap(), PINNED);
    }

    #[cfg(any(
        feature = "sql-postgres",
        feature = "sql-mysql",
        feature = "sql-sqlite"
    ))]
    #[test]
    fn pins_the_serialized_envelope_as_text() {
        assert_eq!(encode_string(&cursor()).unwrap(), PINNED);
    }

    #[test]
    fn latest_envelope_matches_the_published_version() {
        assert_eq!(CHECKPOINT_FORMAT_VERSION, 1);
        assert_eq!(
            serde_json::to_string(&V1Envelope::new(cursor())).unwrap(),
            PINNED
        );
        let decoded: V1Envelope<Cursor> = serde_json::from_str(PINNED).unwrap();
        assert_eq!(decoded.into_cursor(), cursor());
    }

    #[test]
    fn version_marker_only_holds_its_version() {
        assert_eq!(serde_json::to_string(&Version::<1>).unwrap(), "1");
        assert!(serde_json::from_str::<Version<1>>("1").is_ok());
        for body in ["0", "2", r#""1""#, "-1"] {
            assert!(serde_json::from_str::<Version<1>>(body).is_err(), "{body}");
        }
        let wrong = r#"{"version":2,"cursor":1}"#;
        assert!(serde_json::from_str::<V1Envelope<u32>>(wrong).is_err());
    }

    #[test]
    fn header_reads_objects_only() {
        let header: Header = serde_json::from_str(r#"{"cursor":[1],"version":"x"}"#).unwrap();
        assert_eq!(header.version, Some(Value::from("x")));
        assert!(header.has_cursor && !header.has_other_fields);

        let header: Header = serde_json::from_str(r#"{"offset":1}"#).unwrap();
        assert_eq!(header.version, None);
        assert!(!header.has_cursor && header.has_other_fields);

        for body in ["[1]", "1", r#""version""#, "null"] {
            assert!(serde_json::from_str::<Header>(body).is_err(), "{body}");
        }
    }
}
