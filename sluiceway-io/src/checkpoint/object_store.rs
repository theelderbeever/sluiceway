use std::sync::Arc;

use object_store::{ObjectStore, ObjectStoreExt as _, PutPayload, path::Path};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sluiceway_core::CheckpointStore;
use thiserror::Error;

use super::format::{self, CheckpointFormatError, Header, V1_VERSION, V1Envelope};

/// Errors produced by [`ObjectStoreCheckpoint`].
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ObjectStoreCheckpointError {
    #[error(transparent)]
    ObjectStore(#[from] object_store::Error),
    #[error(transparent)]
    Format(#[from] CheckpointFormatError),
}

/// A JSON checkpoint stored in a caller-configured object store.
#[derive(Debug, Clone)]
pub struct ObjectStoreCheckpoint {
    store: Arc<dyn ObjectStore>,
    path: Path,
}

impl ObjectStoreCheckpoint {
    pub fn new(store: Arc<dyn ObjectStore>, path: impl Into<Path>) -> Self {
        Self {
            store,
            path: path.into(),
        }
    }

    #[cfg_attr(
        not(feature = "object-store"),
        expect(dead_code, reason = "only public with the object-store feature")
    )]
    pub fn store(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }

    #[cfg_attr(
        not(feature = "object-store"),
        expect(dead_code, reason = "only public with the object-store feature")
    )]
    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// `{"cursor": <checkpoint>}`: version 0, written before the envelope existed.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct V0WrappedEnvelope<C> {
    cursor: C,
}

#[cfg(test)]
impl<C> V0WrappedEnvelope<C> {
    pub(crate) fn new(cursor: C) -> Self {
        Self { cursor }
    }
}

/// Every layout this adapter (and [`FileCheckpoint`](super::FileCheckpoint), which wraps it) has
/// written, oldest first. See the [`format`](mod@format) module for why this has no serde derives.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ObjectStoreLayout<C> {
    V0(V0WrappedEnvelope<C>),
    V1(V1Envelope<C>),
}

impl<C> ObjectStoreLayout<C> {
    pub(crate) fn into_cursor(self) -> C {
        match self {
            Self::V0(V0WrappedEnvelope { cursor }) => cursor,
            Self::V1(envelope) => envelope.into_cursor(),
        }
    }
}

impl<C: DeserializeOwned> ObjectStoreLayout<C> {
    /// Decode a stored payload.
    ///
    /// Version 0 is always an object without a `version` field, so any `version` is the
    /// envelope's. It is checked before the cursor is decoded, so a newer layout is reported as
    /// [`CheckpointFormatError::UnsupportedVersion`] rather than as an opaque cursor error.
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, CheckpointFormatError> {
        let header: Header = serde_json::from_slice(bytes)?;
        let version = header.version.map(u32::deserialize).transpose()?;
        Ok(match version {
            None => Self::V0(serde_json::from_slice(bytes)?),
            Some(V1_VERSION) => Self::V1(serde_json::from_slice(bytes)?),
            Some(found) => return Err(CheckpointFormatError::unsupported(found)),
        })
    }
}

#[cfg(test)]
impl<C: Serialize> ObjectStoreLayout<C> {
    /// The stored bytes of this layout, so tests can write older layouts.
    pub(crate) fn encode(&self) -> Vec<u8> {
        match self {
            Self::V0(envelope) => serde_json::to_vec(envelope),
            Self::V1(envelope) => serde_json::to_vec(envelope),
        }
        .unwrap()
    }
}

impl<Cp> CheckpointStore<Cp> for ObjectStoreCheckpoint
where
    Cp: DeserializeOwned + Serialize + Sync,
{
    type Error = ObjectStoreCheckpointError;

    async fn load(&self) -> Result<Option<Cp>, Self::Error> {
        let bytes = match self.store.get(&self.path).await {
            Ok(result) => result.bytes().await?,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        Ok(Some(ObjectStoreLayout::decode(&bytes)?.into_cursor()))
    }

    async fn save(&self, checkpoint: &Cp) -> Result<(), Self::Error> {
        let body = format::encode(checkpoint)?;
        self.store.put(&self.path, PutPayload::from(body)).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use object_store::memory::InMemory;

    use serde_json::{Value, json};

    use super::*;
    use crate::checkpoint::format::tests::{Cursor as Fixture, PINNED, cursor as fixture};

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    struct Cursor {
        shard: String,
        token: Vec<u8>,
    }

    fn cursor(token: &[u8]) -> Cursor {
        Cursor {
            shard: "west".to_owned(),
            token: token.to_vec(),
        }
    }

    #[tokio::test]
    async fn missing_round_trip_overwrite_and_shared_arc() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let path = Path::from("state.json");
        let first = ObjectStoreCheckpoint::new(store.clone(), path.clone());
        let second = ObjectStoreCheckpoint::new(store.clone(), path);

        let loaded: Option<Cursor> = first.load().await.unwrap();
        assert_eq!(loaded, None);
        first.save(&cursor(&[1, 2])).await.unwrap();
        second.save(&cursor(&[3, 4])).await.unwrap();
        let loaded: Option<Cursor> = first.load().await.unwrap();
        assert_eq!(loaded, Some(cursor(&[3, 4])));
    }

    #[tokio::test]
    async fn rejects_incompatible_payloads() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let path = Path::from("state.json");
        let checkpoint = ObjectStoreCheckpoint::new(store.clone(), path.clone());

        store
            .put(&path, PutPayload::from_static(br#"{"cursor":123}"#))
            .await
            .unwrap();
        let loaded: Result<Option<Cursor>, _> = checkpoint.load().await;
        assert!(matches!(loaded, Err(ObjectStoreCheckpointError::Format(_))));
    }

    #[tokio::test]
    async fn loads_unversioned_checkpoints_and_upgrades_on_save() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let path = Path::from("state.json");
        let checkpoint = ObjectStoreCheckpoint::new(store.clone(), path.clone());

        store
            .put(
                &path,
                PutPayload::from_static(br#"{"cursor":{"shard":"west","token":[5]}}"#),
            )
            .await
            .unwrap();
        let loaded: Option<Cursor> = checkpoint.load().await.unwrap();
        assert_eq!(loaded, Some(cursor(&[5])));

        checkpoint.save(&cursor(&[6])).await.unwrap();
        let stored = store.get(&path).await.unwrap().bytes().await.unwrap();
        assert_eq!(
            stored.as_ref(),
            br#"{"version":1,"cursor":{"shard":"west","token":[6]}}"#
        );
    }

    #[tokio::test]
    async fn rolls_forward_from_a_v0_write() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let path = Path::from("state.json");
        let checkpoint = ObjectStoreCheckpoint::new(store.clone(), path.clone());

        let legacy = ObjectStoreLayout::V0(V0WrappedEnvelope::new(cursor(&[5]))).encode();
        store.put(&path, PutPayload::from(legacy)).await.unwrap();
        let loaded: Option<Cursor> = checkpoint.load().await.unwrap();
        assert_eq!(loaded, Some(cursor(&[5])));

        checkpoint.save(&cursor(&[6])).await.unwrap();
        let stored = store.get(&path).await.unwrap().bytes().await.unwrap();
        assert_eq!(
            stored.as_ref(),
            br#"{"version":1,"cursor":{"shard":"west","token":[6]}}"#
        );
        let loaded: Option<Cursor> = checkpoint.load().await.unwrap();
        assert_eq!(loaded, Some(cursor(&[6])));
    }

    #[tokio::test]
    async fn stores_the_versioned_envelope() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let path = Path::from("state.json");
        let checkpoint = ObjectStoreCheckpoint::new(store.clone(), path.clone());

        checkpoint.save(&cursor(&[7])).await.unwrap();
        let stored = store.get(&path).await.unwrap().bytes().await.unwrap();
        assert_eq!(
            stored.as_ref(),
            br#"{"version":1,"cursor":{"shard":"west","token":[7]}}"#
        );
    }

    fn decode<C: DeserializeOwned>(body: &str) -> Result<C, CheckpointFormatError> {
        ObjectStoreLayout::decode(body.as_bytes()).map(ObjectStoreLayout::into_cursor)
    }

    #[test]
    fn detects_each_layout() {
        let cases = [
            (
                r#"{"cursor":1}"#,
                ObjectStoreLayout::V0(V0WrappedEnvelope::new(json!(1))),
            ),
            (
                r#"{"version":1,"cursor":1}"#,
                ObjectStoreLayout::V1(V1Envelope::new(json!(1))),
            ),
            (
                r#"{"cursor":1,"version":1}"#,
                ObjectStoreLayout::V1(V1Envelope::new(json!(1))),
            ),
        ];
        for (body, expected) in cases {
            let decoded = ObjectStoreLayout::<Value>::decode(body.as_bytes()).unwrap();
            assert_eq!(decoded, expected, "{body}");
        }
    }

    #[test]
    fn every_layout_round_trips() {
        let wrapped = r#"{"cursor":{"partition":"events","offset":18446744073709551615}}"#;
        for (layout, pinned) in [
            (
                ObjectStoreLayout::V0(V0WrappedEnvelope::new(fixture())),
                wrapped,
            ),
            (ObjectStoreLayout::V1(V1Envelope::new(fixture())), PINNED),
        ] {
            let encoded = layout.encode();
            assert_eq!(std::str::from_utf8(&encoded).unwrap(), pinned);
            assert_eq!(ObjectStoreLayout::decode(&encoded).unwrap(), layout);
        }
    }

    #[test]
    fn rejects_unknown_versions() {
        for version in [0, 2] {
            let body = json!({"version": version, "cursor": {"partition": "events", "offset": 1}});
            let decoded = decode::<Fixture>(&body.to_string());
            assert!(
                matches!(
                    decoded,
                    Err(CheckpointFormatError::UnsupportedVersion { found, supported: 1 })
                        if found == version
                ),
                "{body}"
            );
        }
    }

    #[test]
    fn rejects_malformed_payloads() {
        for body in [
            "not json",
            "42",
            "[1]",
            r#"{"partition":"events","offset":1}"#,
            r#"{"cursor":123}"#,
            r#"{"version":1}"#,
            r#"{"version":1,"cursor":123}"#,
            r#"{"version":"1","cursor":{"partition":"events","offset":1}}"#,
            r#"{"cursor":{"partition":"events","offset":1},"extra":1}"#,
            r#"{"version":1,"cursor":{"partition":"events","offset":1},"extra":1}"#,
        ] {
            let decoded = decode::<Fixture>(body);
            assert!(
                matches!(decoded, Err(CheckpointFormatError::Json(_))),
                "{body}"
            );
        }
    }
}
