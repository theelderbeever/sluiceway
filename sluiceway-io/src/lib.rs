//! Durable checkpoint adapters for Sluiceway pipelines.
//!
//! The default `filesystem` feature provides [`FileCheckpoint`], which is built on `object_store`'s
//! local filesystem backend (only its `fs` feature). The `object-store` feature additionally exposes
//! [`ObjectStoreCheckpoint`] for caller-configured stores. SQL checkpoints are independently
//! feature gated.
//!
//! Every adapter stores checkpoints in the same versioned JSON envelope,
//! `{"version": 1, "cursor": <checkpoint>}`, and works with any checkpoint implementing Serde's
//! serialization traits. See [`CHECKPOINT_FORMAT_VERSION`]. Unversioned checkpoints written by
//! earlier releases are read as an implied version 0 and upgraded on the next save.

#![cfg_attr(docsrs, feature(doc_cfg))]

pub mod checkpoint;

#[cfg(any(
    feature = "filesystem",
    feature = "object-store",
    feature = "sql-postgres",
    feature = "sql-mysql",
    feature = "sql-sqlite"
))]
pub use checkpoint::{CHECKPOINT_FORMAT_VERSION, CheckpointFormatError};

#[cfg(feature = "filesystem")]
pub use checkpoint::{FileCheckpoint, FileCheckpointError};
#[cfg(feature = "object-store")]
pub use checkpoint::{ObjectStoreCheckpoint, ObjectStoreCheckpointError};
#[cfg(any(
    feature = "sql-postgres",
    feature = "sql-mysql",
    feature = "sql-sqlite"
))]
pub use checkpoint::{SqlCheckpoint, SqlCheckpointError};
