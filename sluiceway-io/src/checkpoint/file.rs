use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

use object_store::{local::LocalFileSystem, path::Path as ObjectPath};
use serde::{Serialize, de::DeserializeOwned};
use sluiceway_core::CheckpointStore;
use thiserror::Error;

use super::{
    format::CheckpointFormatError,
    object_store::{ObjectStoreCheckpoint, ObjectStoreCheckpointError},
};

/// Errors produced by [`FileCheckpoint`].
#[derive(Debug, Error)]
pub enum FileCheckpointError {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    ObjectStore(#[from] object_store::Error),
    #[error(transparent)]
    Format(#[from] CheckpointFormatError),
}

impl From<ObjectStoreCheckpointError> for FileCheckpointError {
    fn from(error: ObjectStoreCheckpointError) -> Self {
        match error {
            ObjectStoreCheckpointError::ObjectStore(error) => Self::ObjectStore(error),
            ObjectStoreCheckpointError::Format(error) => Self::Format(error),
        }
    }
}

/// A JSON checkpoint stored in a local file.
///
/// Writes go through [`LocalFileSystem`] with fsync enabled: the checkpoint is written to a
/// staging file next to the target, synced, atomically renamed over the target, and the parent
/// directory is synced (on Unix) so the rename itself survives power loss. Missing parent
/// directories are created on save. Filesystem calls run on Tokio's blocking pool.
#[derive(Debug, Clone)]
pub struct FileCheckpoint {
    path: PathBuf,
    inner: ObjectStoreCheckpoint,
}

impl FileCheckpoint {
    /// Construct a checkpoint stored at `path`.
    ///
    /// Relative paths are resolved against the current directory at construction time. No
    /// filesystem access is performed until the first load or save.
    pub fn new(path: impl Into<PathBuf>) -> Result<Self, FileCheckpointError> {
        let path = path.into();
        let location = ObjectPath::from_absolute_path(std::path::absolute(&path)?)
            .map_err(object_store::Error::from)?;
        let store = LocalFileSystem::new().with_fsync(true);
        Ok(Self {
            path,
            inner: ObjectStoreCheckpoint::new(Arc::new(store), location),
        })
    }

    /// The path as given to [`FileCheckpoint::new`].
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl<Cp> CheckpointStore<Cp> for FileCheckpoint
where
    Cp: DeserializeOwned + Serialize + Sync,
{
    type Error = FileCheckpointError;

    async fn load(&self) -> Result<Option<Cp>, Self::Error> {
        Ok(self.inner.load().await?)
    }

    async fn save(&self, checkpoint: &Cp) -> Result<(), Self::Error> {
        Ok(self.inner.save(checkpoint).await?)
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use serde::Deserialize;

    use super::*;
    use crate::checkpoint::format::{self, V0Layout};

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    struct Cursor {
        partition: String,
        offset: u64,
    }

    fn cursor(offset: u64) -> Cursor {
        Cursor {
            partition: "events".to_owned(),
            offset,
        }
    }

    #[tokio::test]
    async fn missing_file_loads_as_none() {
        let directory = tempfile::tempdir().unwrap();
        let checkpoint = FileCheckpoint::new(directory.path().join("missing.json")).unwrap();
        let loaded: Option<Cursor> = checkpoint.load().await.unwrap();
        assert_eq!(loaded, None);
    }

    #[tokio::test]
    async fn creates_parents_and_round_trips_structured_cursors() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("nested/state.json");
        let checkpoint = FileCheckpoint::new(&path).unwrap();

        checkpoint.save(&cursor(12)).await.unwrap();
        checkpoint.save(&cursor(u64::MAX)).await.unwrap();

        let loaded: Option<Cursor> = checkpoint.load().await.unwrap();
        assert_eq!(loaded, Some(cursor(u64::MAX)));
        assert_eq!(
            fs::read_to_string(&path).unwrap(),
            r#"{"version":1,"cursor":{"partition":"events","offset":18446744073709551615}}"#
        );
    }

    #[tokio::test]
    async fn rejects_malformed_and_incompatible_json() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("state.json");
        let checkpoint = FileCheckpoint::new(&path).unwrap();

        for body in [
            "not json",
            r#"{"partition":"events","offset":1}"#,
            r#"{"version":1,"cursor":123}"#,
            r#"{"version":1,"cursor":{"partition":"events"}}"#,
            r#"{"version":2,"cursor":{"partition":"events","offset":1}}"#,
        ] {
            fs::write(&path, body).unwrap();
            let loaded: Result<Option<Cursor>, _> = checkpoint.load().await;
            assert!(
                matches!(loaded, Err(FileCheckpointError::Format(_))),
                "{body}"
            );
        }
    }

    #[tokio::test]
    async fn loads_unversioned_checkpoints_and_upgrades_on_save() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("state.json");
        let checkpoint = FileCheckpoint::new(&path).unwrap();

        fs::write(&path, r#"{"cursor":{"partition":"events","offset":7}}"#).unwrap();
        let loaded: Option<Cursor> = checkpoint.load().await.unwrap();
        assert_eq!(loaded, Some(cursor(7)));

        checkpoint.save(&cursor(8)).await.unwrap();
        assert_eq!(
            fs::read_to_string(&path).unwrap(),
            r#"{"version":1,"cursor":{"partition":"events","offset":8}}"#
        );
    }

    #[tokio::test]
    async fn rolls_forward_from_a_v0_write() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("state.json");
        let checkpoint = FileCheckpoint::new(&path).unwrap();

        fs::write(&path, format::encode_v0(V0Layout::Wrapped, &cursor(7))).unwrap();
        let loaded: Option<Cursor> = checkpoint.load().await.unwrap();
        assert_eq!(loaded, Some(cursor(7)));

        checkpoint.save(&cursor(8)).await.unwrap();
        assert_eq!(
            fs::read_to_string(&path).unwrap(),
            r#"{"version":1,"cursor":{"partition":"events","offset":8}}"#
        );
        let loaded: Option<Cursor> = checkpoint.load().await.unwrap();
        assert_eq!(loaded, Some(cursor(8)));
    }

    #[test]
    fn rejects_empty_path() {
        assert!(matches!(
            FileCheckpoint::new(""),
            Err(FileCheckpointError::Io(_))
        ));
    }
}
