use std::sync::Arc;

use object_store::{ObjectStore, ObjectStoreExt as _, PutPayload, path::Path};
use serde::{Serialize, de::DeserializeOwned};
use sluiceway_core::CheckpointStore;
use thiserror::Error;

use super::format::{self, CheckpointFormatError, V0Layout};

/// Errors produced by [`ObjectStoreCheckpoint`].
#[derive(Debug, Error)]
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

    pub fn store(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }

    pub fn path(&self) -> &Path {
        &self.path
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
        Ok(Some(format::decode(&bytes, V0Layout::Wrapped)?))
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
    use serde::Deserialize;

    use super::*;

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

        let legacy = format::encode_v0(V0Layout::Wrapped, &cursor(&[5]));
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
}
