use std::{
    io,
    path::{Component, Path, PathBuf},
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
#[non_exhaustive]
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
/// directories are created on save. Filesystem calls during load and save run on Tokio's blocking
/// pool.
#[derive(Debug, Clone)]
pub struct FileCheckpoint {
    path: PathBuf,
    inner: ObjectStoreCheckpoint,
}

impl FileCheckpoint {
    /// Construct a checkpoint stored at `path`.
    ///
    /// The path is resolved once, at construction: relative paths are made absolute against the
    /// current directory, and the parent directory is canonicalized (resolving `..` and
    /// symlinks). Parent directories that do not exist yet are resolved lexically and created on
    /// the first save. The file name itself is kept as given, so a symlinked checkpoint file is
    /// replaced, not followed, on save.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the path is empty or does not end in a file name, or if an existing
    /// ancestor directory cannot be canonicalized (for example, it is not a directory).
    pub fn new(path: impl Into<PathBuf>) -> Result<Self, FileCheckpointError> {
        let path = resolve(&path.into())?;
        let location = ObjectPath::from_absolute_path(&path).map_err(object_store::Error::from)?;
        let store = LocalFileSystem::new().with_fsync(true);
        Ok(Self {
            path,
            inner: ObjectStoreCheckpoint::new(Arc::new(store), location),
        })
    }

    /// The resolved, absolute path the checkpoint is read from and written to.
    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// Make `path` absolute and canonicalize its parent directory.
fn resolve(path: &Path) -> io::Result<PathBuf> {
    let absolute = std::path::absolute(path)?;
    let (Some(parent), Some(Component::Normal(name))) =
        (absolute.parent(), absolute.components().next_back())
    else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("checkpoint path {} does not name a file", path.display()),
        ));
    };
    let mut resolved = canonicalize_existing(parent)?;
    resolved.push(name);
    Ok(resolved)
}

/// Canonicalize the longest existing ancestor of the absolute `dir`, then append the components
/// that do not exist yet, applying any `..` among them lexically.
fn canonicalize_existing(dir: &Path) -> io::Result<PathBuf> {
    let mut missing = Vec::new();
    let mut ancestor = dir;
    let mut resolved = loop {
        match ancestor.canonicalize() {
            Ok(resolved) => break resolved,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                let (Some(parent), Some(component)) =
                    (ancestor.parent(), ancestor.components().next_back())
                else {
                    return Err(error);
                };
                missing.push(component);
                ancestor = parent;
            }
            Err(error) => return Err(error),
        }
    };
    for component in missing.into_iter().rev() {
        match component {
            Component::ParentDir => {
                resolved.pop();
            }
            Component::Normal(name) => resolved.push(name),
            Component::CurDir | Component::RootDir | Component::Prefix(_) => {}
        }
    }
    Ok(resolved)
}

impl<Cp> CheckpointStore<Cp> for FileCheckpoint
where
    Cp: DeserializeOwned + Serialize + Sync,
{
    type Error = FileCheckpointError;

    async fn load(&self) -> Result<Option<Cp>, Self::Error> {
        if let Some(checkpoint) = self.inner.load().await? {
            return Ok(Some(checkpoint));
        }
        // `LocalFileSystem` reports a directory as `NotFound`; don't let a misconfigured path
        // silently restart the pipeline from the beginning.
        match tokio::fs::metadata(&self.path).await {
            Ok(metadata) if !metadata.is_file() => {
                let kind = if metadata.is_dir() {
                    io::ErrorKind::IsADirectory
                } else {
                    io::ErrorKind::InvalidInput
                };
                return Err(io::Error::new(
                    kind,
                    format!(
                        "checkpoint path {} is not a regular file",
                        self.path.display()
                    ),
                )
                .into());
            }
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        Ok(None)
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
    use crate::checkpoint::object_store::{ObjectStoreLayout, V0WrappedEnvelope};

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

        fs::write(
            &path,
            ObjectStoreLayout::V0(V0WrappedEnvelope::new(cursor(7))).encode(),
        )
        .unwrap();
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

    #[test]
    fn rejects_paths_without_a_file_name() {
        let directory = tempfile::tempdir().unwrap();
        for path in [PathBuf::from("/"), directory.path().join("..")] {
            assert!(
                matches!(FileCheckpoint::new(&path), Err(FileCheckpointError::Io(_))),
                "{}",
                path.display()
            );
        }
    }

    #[tokio::test]
    async fn resolves_parent_directory_components() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        fs::create_dir(root.join("a")).unwrap();

        // `..` through an existing directory, and through one that does not exist yet.
        for (given, expected) in [
            (root.join("a/../state.json"), root.join("state.json")),
            (
                root.join("a/missing/../b/state.json"),
                root.join("a/b/state.json"),
            ),
        ] {
            let checkpoint = FileCheckpoint::new(&given).unwrap();
            assert_eq!(checkpoint.path(), expected);
            checkpoint.save(&cursor(1)).await.unwrap();
            let loaded: Option<Cursor> = checkpoint.load().await.unwrap();
            assert_eq!(loaded, Some(cursor(1)));
            assert!(expected.is_file(), "{}", expected.display());
        }
    }

    #[test]
    fn resolves_relative_paths_to_an_absolute_path() {
        let checkpoint = FileCheckpoint::new("../state.json").unwrap();
        let expected = std::env::current_dir()
            .unwrap()
            .parent()
            .unwrap()
            .canonicalize()
            .unwrap()
            .join("state.json");
        assert_eq!(checkpoint.path(), expected);
    }

    #[tokio::test]
    async fn rejects_a_directory_at_the_checkpoint_path() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("state.json");
        fs::create_dir(&path).unwrap();
        let checkpoint = FileCheckpoint::new(&path).unwrap();

        let loaded: Result<Option<Cursor>, _> = checkpoint.load().await;
        assert!(
            matches!(&loaded, Err(FileCheckpointError::Io(error)) if error.kind() == io::ErrorKind::IsADirectory),
            "{loaded:?}"
        );
    }
}
