use serde::{Serialize, de::DeserializeOwned};
use sluiceway_core::{CheckpointStore, PipelineId};
use sqlx::{AssertSqlSafe, Database, Pool};
use thiserror::Error;

use super::format::{self, CheckpointFormatError, Header, V1_VERSION, V1Envelope};

/// Formats a dynamic SQL statement and marks it safe for SQLx.
///
/// The only values interpolated into statements are table and schema identifiers, which are
/// restricted to `[A-Za-z_][A-Za-z0-9_]*` by [`validated_identifier`] (or are the built-in
/// defaults). Every runtime value is passed as a bind parameter instead.
macro_rules! sql {
    ($($arg:tt)*) => {
        AssertSqlSafe(format!($($arg)*))
    };
}

const DEFAULT_TABLE: &str = "checkpoints";
#[cfg(feature = "sql-postgres")]
const DEFAULT_POSTGRES_SCHEMA: &str = "sluiceway";

/// Errors produced by [`SqlCheckpoint`].
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum SqlCheckpointError {
    #[error("pipeline_id must contain between 1 and 255 bytes")]
    InvalidPipelineId,
    #[error("invalid portable SQL {kind} identifier {identifier:?}")]
    InvalidIdentifier {
        kind: &'static str,
        identifier: String,
    },
    #[error(transparent)]
    Format(#[from] CheckpointFormatError),
    #[error(transparent)]
    Database(#[from] sqlx::Error),
}

/// A keyed JSON checkpoint stored in a caller-owned SQLx connection pool.
#[derive(Debug, Clone)]
pub struct SqlCheckpoint<DB: Database> {
    pool: Pool<DB>,
    pipeline_id: PipelineId,
    table: String,
    #[cfg(feature = "sql-postgres")]
    schema: String,
}

impl<DB: Database> SqlCheckpoint<DB> {
    /// Construct a checkpoint without performing any DDL.
    pub fn new(pool: Pool<DB>, pipeline_id: impl Into<String>) -> Result<Self, SqlCheckpointError> {
        let pipeline_id =
            PipelineId::new(pipeline_id).map_err(|_| SqlCheckpointError::InvalidPipelineId)?;
        Ok(Self::with_id(pool, pipeline_id))
    }

    /// Construct a checkpoint from an already validated pipeline identity.
    pub fn with_id(pool: Pool<DB>, pipeline_id: PipelineId) -> Self {
        Self {
            pool,
            pipeline_id,
            table: DEFAULT_TABLE.to_owned(),
            #[cfg(feature = "sql-postgres")]
            schema: DEFAULT_POSTGRES_SCHEMA.to_owned(),
        }
    }

    /// Override the default `checkpoints` table.
    pub fn table(mut self, table: impl Into<String>) -> Result<Self, SqlCheckpointError> {
        self.table = validated_identifier("table", table.into())?;
        Ok(self)
    }

    pub fn pool(&self) -> &Pool<DB> {
        &self.pool
    }

    pub fn pipeline_id(&self) -> &str {
        self.pipeline_id.as_str()
    }
}

fn validated_identifier(
    kind: &'static str,
    identifier: String,
) -> Result<String, SqlCheckpointError> {
    let mut bytes = identifier.bytes();
    let valid_first = bytes
        .next()
        .is_some_and(|byte| byte.is_ascii_alphabetic() || byte == b'_');
    if valid_first && bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_') {
        Ok(identifier)
    } else {
        Err(SqlCheckpointError::InvalidIdentifier { kind, identifier })
    }
}

/// Every layout the SQL adapters have written, oldest first. See the [`format`](mod@format) module for why
/// this has no serde derives.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum SqlLayout<C> {
    /// Version 0: the bare checkpoint JSON, written before the envelope existed.
    V0(C),
    V1(V1Envelope<C>),
}

impl<C> SqlLayout<C> {
    pub(crate) fn into_cursor(self) -> C {
        match self {
            Self::V0(cursor) => cursor,
            Self::V1(envelope) => envelope.into_cursor(),
        }
    }
}

impl<C: DeserializeOwned> SqlLayout<C> {
    /// Decode a stored payload.
    ///
    /// A bare version 0 cursor can be any JSON, including an array or an object with a `version`
    /// field of its own. Only an object with exactly the envelope's fields and a numeric `version`
    /// is treated as versioned; anything else is decoded as the bare cursor. The version is
    /// checked before the cursor is decoded, so a newer layout is reported as
    /// [`CheckpointFormatError::UnsupportedVersion`] rather than as an opaque cursor error.
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, CheckpointFormatError> {
        let version = serde_json::from_slice::<Header>(bytes)
            .ok()
            .filter(|header| header.has_cursor && !header.has_other_fields)
            .and_then(|header| header.version?.as_u64())
            .and_then(|version| u32::try_from(version).ok());
        Ok(match version {
            None => Self::V0(serde_json::from_slice(bytes)?),
            Some(V1_VERSION) => Self::V1(serde_json::from_slice(bytes)?),
            Some(found) => return Err(CheckpointFormatError::unsupported(found)),
        })
    }
}

#[cfg(test)]
impl<C: Serialize> SqlLayout<C> {
    /// The stored bytes of this layout, so tests can write older layouts.
    pub(crate) fn encode(&self) -> Vec<u8> {
        match self {
            Self::V0(cursor) => serde_json::to_vec(cursor),
            Self::V1(envelope) => serde_json::to_vec(envelope),
        }
        .unwrap()
    }
}

fn encode_checkpoint<Cp: Serialize>(checkpoint: &Cp) -> Result<String, SqlCheckpointError> {
    Ok(format::encode_string(checkpoint)?)
}

fn decode_checkpoint<Cp: DeserializeOwned>(checkpoint: String) -> Result<Cp, SqlCheckpointError> {
    Ok(SqlLayout::decode(checkpoint.as_bytes())?.into_cursor())
}

#[cfg(feature = "sql-postgres")]
impl SqlCheckpoint<sqlx::Postgres> {
    /// Override the default `sluiceway` PostgreSQL schema.
    pub fn schema(mut self, schema: impl Into<String>) -> Result<Self, SqlCheckpointError> {
        self.schema = validated_identifier("schema", schema.into())?;
        Ok(self)
    }

    fn qualified_table(&self) -> String {
        format!(r#""{}"."{}""#, self.schema, self.table)
    }

    /// Idempotently create the configured schema and checkpoint table.
    pub async fn initialize(&self) -> Result<(), SqlCheckpointError> {
        sqlx::query(sql!(r#"CREATE SCHEMA IF NOT EXISTS "{}""#, self.schema))
            .execute(&self.pool)
            .await?;
        sqlx::query(sql!(
            "CREATE TABLE IF NOT EXISTS {} (\"pipeline_id\" VARCHAR(255) PRIMARY KEY, \"cursor\" TEXT NOT NULL)",
            self.qualified_table()
        ))
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Initialize storage eagerly and return this checkpoint.
    pub async fn auto(self) -> Result<Self, SqlCheckpointError> {
        self.initialize().await?;
        Ok(self)
    }
}

#[cfg(feature = "sql-postgres")]
impl<Cp> CheckpointStore<Cp> for SqlCheckpoint<sqlx::Postgres>
where
    Cp: DeserializeOwned + Serialize + Sync,
{
    type Error = SqlCheckpointError;

    async fn load(&self) -> Result<Option<Cp>, Self::Error> {
        let checkpoint: Option<String> = sqlx::query_scalar(sql!(
            "SELECT \"cursor\" FROM {} WHERE \"pipeline_id\" = $1",
            self.qualified_table()
        ))
        .bind(self.pipeline_id.as_str())
        .fetch_optional(&self.pool)
        .await?;
        checkpoint.map(decode_checkpoint).transpose()
    }

    async fn save(&self, checkpoint: &Cp) -> Result<(), Self::Error> {
        let checkpoint = encode_checkpoint(checkpoint)?;
        sqlx::query(sql!(
            "INSERT INTO {} (\"pipeline_id\", \"cursor\") VALUES ($1, $2) \
             ON CONFLICT (\"pipeline_id\") DO UPDATE SET \"cursor\" = EXCLUDED.\"cursor\"",
            self.qualified_table()
        ))
        .bind(self.pipeline_id.as_str())
        .bind(checkpoint)
        .execute(&self.pool)
        .await?;
        Ok(())
    }
}

#[cfg(feature = "sql-mysql")]
impl SqlCheckpoint<sqlx::MySql> {
    fn quoted_table(&self) -> String {
        format!("`{}`", self.table)
    }

    /// Idempotently create the checkpoint table in the pool-selected database.
    pub async fn initialize(&self) -> Result<(), SqlCheckpointError> {
        sqlx::query(sql!(
            "CREATE TABLE IF NOT EXISTS {} (`pipeline_id` VARCHAR(255) PRIMARY KEY, `cursor` LONGTEXT NOT NULL)",
            self.quoted_table()
        ))
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Initialize storage eagerly and return this checkpoint.
    pub async fn auto(self) -> Result<Self, SqlCheckpointError> {
        self.initialize().await?;
        Ok(self)
    }
}

#[cfg(feature = "sql-mysql")]
impl<Cp> CheckpointStore<Cp> for SqlCheckpoint<sqlx::MySql>
where
    Cp: DeserializeOwned + Serialize + Sync,
{
    type Error = SqlCheckpointError;

    async fn load(&self) -> Result<Option<Cp>, Self::Error> {
        let checkpoint: Option<String> = sqlx::query_scalar(sql!(
            "SELECT `cursor` FROM {} WHERE `pipeline_id` = ?",
            self.quoted_table()
        ))
        .bind(self.pipeline_id.as_str())
        .fetch_optional(&self.pool)
        .await?;
        checkpoint.map(decode_checkpoint).transpose()
    }

    async fn save(&self, checkpoint: &Cp) -> Result<(), Self::Error> {
        let checkpoint = encode_checkpoint(checkpoint)?;
        sqlx::query(sql!(
            "INSERT INTO {} (`pipeline_id`, `cursor`) VALUES (?, ?) \
             ON DUPLICATE KEY UPDATE `cursor` = VALUES(`cursor`)",
            self.quoted_table()
        ))
        .bind(self.pipeline_id.as_str())
        .bind(checkpoint)
        .execute(&self.pool)
        .await?;
        Ok(())
    }
}

#[cfg(feature = "sql-sqlite")]
impl SqlCheckpoint<sqlx::Sqlite> {
    fn quoted_table(&self) -> String {
        format!(r#""{}""#, self.table)
    }

    /// Idempotently create the checkpoint table in the pool-selected database.
    pub async fn initialize(&self) -> Result<(), SqlCheckpointError> {
        sqlx::query(sql!(
            "CREATE TABLE IF NOT EXISTS {} (\"pipeline_id\" TEXT PRIMARY KEY, \"cursor\" TEXT NOT NULL)",
            self.quoted_table()
        ))
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Initialize storage eagerly and return this checkpoint.
    pub async fn auto(self) -> Result<Self, SqlCheckpointError> {
        self.initialize().await?;
        Ok(self)
    }
}

#[cfg(feature = "sql-sqlite")]
impl<Cp> CheckpointStore<Cp> for SqlCheckpoint<sqlx::Sqlite>
where
    Cp: DeserializeOwned + Serialize + Sync,
{
    type Error = SqlCheckpointError;

    async fn load(&self) -> Result<Option<Cp>, Self::Error> {
        let checkpoint: Option<String> = sqlx::query_scalar(sql!(
            "SELECT \"cursor\" FROM {} WHERE \"pipeline_id\" = ?",
            self.quoted_table()
        ))
        .bind(self.pipeline_id.as_str())
        .fetch_optional(&self.pool)
        .await?;
        checkpoint.map(decode_checkpoint).transpose()
    }

    async fn save(&self, checkpoint: &Cp) -> Result<(), Self::Error> {
        let checkpoint = encode_checkpoint(checkpoint)?;
        sqlx::query(sql!(
            "INSERT INTO {} (\"pipeline_id\", \"cursor\") VALUES (?, ?) \
             ON CONFLICT (\"pipeline_id\") DO UPDATE SET \"cursor\" = EXCLUDED.\"cursor\"",
            self.quoted_table()
        ))
        .bind(self.pipeline_id.as_str())
        .bind(checkpoint)
        .execute(&self.pool)
        .await?;
        Ok(())
    }
}

#[cfg(all(test, feature = "sql-sqlite"))]
mod tests {
    use serde::Deserialize;
    use sqlx::sqlite::SqlitePoolOptions;

    use super::*;

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    struct Cursor {
        partition: u16,
        offset: String,
    }

    fn cursor(partition: u16, offset: &str) -> Cursor {
        Cursor {
            partition,
            offset: offset.to_owned(),
        }
    }

    #[allow(clippy::unwrap_used)]
    async fn pool() -> Pool<sqlx::Sqlite> {
        SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn initializes_isolates_ids_and_upserts_structured_cursors() {
        let pool = pool().await;
        let first = SqlCheckpoint::new(pool.clone(), "first")
            .unwrap()
            .auto()
            .await
            .unwrap();
        let second = SqlCheckpoint::new(pool, "second").unwrap();

        let loaded: Option<Cursor> = first.load().await.unwrap();
        assert_eq!(loaded, None);
        first.save(&cursor(1, "start")).await.unwrap();
        first.save(&cursor(1, "finish")).await.unwrap();
        second.save(&cursor(2, "other")).await.unwrap();
        let first_loaded: Option<Cursor> = first.load().await.unwrap();
        let second_loaded: Option<Cursor> = second.load().await.unwrap();
        assert_eq!(first_loaded, Some(cursor(1, "finish")));
        assert_eq!(second_loaded, Some(cursor(2, "other")));
    }

    #[tokio::test]
    async fn custom_table_and_no_implicit_ddl() {
        let pool = pool().await;
        let missing = SqlCheckpoint::new(pool.clone(), "pipeline").unwrap();
        let loaded: Result<Option<Cursor>, _> = missing.load().await;
        assert!(matches!(loaded, Err(SqlCheckpointError::Database(_))));

        let custom = SqlCheckpoint::new(pool, "pipeline")
            .unwrap()
            .table("custom_checkpoints")
            .unwrap()
            .auto()
            .await
            .unwrap();
        custom.save(&cursor(3, "saved")).await.unwrap();
        let loaded: Option<Cursor> = custom.load().await.unwrap();
        assert_eq!(loaded, Some(cursor(3, "saved")));
    }

    #[tokio::test]
    async fn rejects_invalid_configuration_and_stored_cursor() {
        let pool = pool().await;
        assert!(matches!(
            SqlCheckpoint::new(pool.clone(), ""),
            Err(SqlCheckpointError::InvalidPipelineId)
        ));
        assert!(matches!(
            SqlCheckpoint::new(pool.clone(), "pipeline")
                .unwrap()
                .table("not-valid"),
            Err(SqlCheckpointError::InvalidIdentifier { .. })
        ));

        SqlCheckpoint::new(pool.clone(), "pipeline")
            .unwrap()
            .initialize()
            .await
            .unwrap();
        sqlx::query("INSERT INTO \"checkpoints\" (\"pipeline_id\", \"cursor\") VALUES (?, ?)")
            .bind("bad")
            .bind("not json")
            .execute(&pool)
            .await
            .unwrap();
        let malformed = SqlCheckpoint::new(pool, "bad").unwrap();
        let loaded: Result<Option<Cursor>, _> = malformed.load().await;
        assert!(matches!(loaded, Err(SqlCheckpointError::Format(_))));
    }

    #[tokio::test]
    async fn loads_unversioned_checkpoints_and_upgrades_on_save() {
        let pool = pool().await;
        let checkpoint = SqlCheckpoint::new(pool.clone(), "legacy")
            .unwrap()
            .auto()
            .await
            .unwrap();
        sqlx::query("INSERT INTO \"checkpoints\" (\"pipeline_id\", \"cursor\") VALUES (?, ?)")
            .bind("legacy")
            .bind(r#"{"partition":5,"offset":"old"}"#)
            .execute(&pool)
            .await
            .unwrap();
        let loaded: Option<Cursor> = checkpoint.load().await.unwrap();
        assert_eq!(loaded, Some(cursor(5, "old")));

        checkpoint.save(&cursor(6, "new")).await.unwrap();
        let stored: String =
            sqlx::query_scalar("SELECT \"cursor\" FROM \"checkpoints\" WHERE \"pipeline_id\" = ?")
                .bind("legacy")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(
            stored,
            r#"{"version":1,"cursor":{"partition":6,"offset":"new"}}"#
        );
    }

    #[tokio::test]
    async fn rolls_forward_from_a_v0_write() {
        let pool = pool().await;
        let checkpoint = SqlCheckpoint::new(pool.clone(), "legacy")
            .unwrap()
            .auto()
            .await
            .unwrap();
        let legacy = String::from_utf8(SqlLayout::V0(cursor(5, "old")).encode()).unwrap();
        sqlx::query("INSERT INTO \"checkpoints\" (\"pipeline_id\", \"cursor\") VALUES (?, ?)")
            .bind("legacy")
            .bind(legacy)
            .execute(&pool)
            .await
            .unwrap();
        let loaded: Option<Cursor> = checkpoint.load().await.unwrap();
        assert_eq!(loaded, Some(cursor(5, "old")));

        checkpoint.save(&cursor(6, "new")).await.unwrap();
        let stored: String =
            sqlx::query_scalar("SELECT \"cursor\" FROM \"checkpoints\" WHERE \"pipeline_id\" = ?")
                .bind("legacy")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(
            stored,
            r#"{"version":1,"cursor":{"partition":6,"offset":"new"}}"#
        );
        let loaded: Option<Cursor> = checkpoint.load().await.unwrap();
        assert_eq!(loaded, Some(cursor(6, "new")));
    }

    #[tokio::test]
    async fn stores_the_versioned_envelope() {
        let pool = pool().await;
        let checkpoint = SqlCheckpoint::new(pool.clone(), "pipeline")
            .unwrap()
            .auto()
            .await
            .unwrap();
        checkpoint.save(&cursor(4, "stored")).await.unwrap();

        let stored: String =
            sqlx::query_scalar("SELECT \"cursor\" FROM \"checkpoints\" WHERE \"pipeline_id\" = ?")
                .bind("pipeline")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(
            stored,
            r#"{"version":1,"cursor":{"partition":4,"offset":"stored"}}"#
        );
    }
}

#[cfg(test)]
mod layout_tests {
    use serde::Deserialize;
    use serde_json::{Value, json};

    use super::*;
    use crate::checkpoint::format::tests::{Cursor, PINNED, cursor};

    fn decode<C: DeserializeOwned>(body: &str) -> Result<C, CheckpointFormatError> {
        SqlLayout::decode(body.as_bytes()).map(SqlLayout::into_cursor)
    }

    #[test]
    fn detects_each_layout() {
        let cases = [
            (r#"{"offset":1}"#, SqlLayout::V0(json!({"offset": 1}))),
            ("1", SqlLayout::V0(json!(1))),
            (r#"{"version":"x"}"#, SqlLayout::V0(json!({"version": "x"}))),
            (
                r#"{"version":1,"cursor":1}"#,
                SqlLayout::V1(V1Envelope::new(json!(1))),
            ),
            (
                r#"{"cursor":1,"version":1}"#,
                SqlLayout::V1(V1Envelope::new(json!(1))),
            ),
            // Bare cursors with a numeric `version` of their own, or that are arrays, are not
            // mistaken for an envelope.
            (
                r#"{"version":3,"offset":10}"#,
                SqlLayout::V0(json!({"version": 3, "offset": 10})),
            ),
            (
                r#"{"version":1,"cursor":1,"offset":10}"#,
                SqlLayout::V0(json!({"version": 1, "cursor": 1, "offset": 10})),
            ),
            ("[1]", SqlLayout::V0(json!([1]))),
            ("[2]", SqlLayout::V0(json!([2]))),
        ];
        for (body, expected) in cases {
            let decoded = SqlLayout::<Value>::decode(body.as_bytes()).unwrap();
            assert_eq!(decoded, expected, "{body}");
        }
    }

    #[test]
    fn decodes_bare_cursors_that_resemble_an_envelope() {
        #[derive(Debug, PartialEq, Eq, Deserialize)]
        struct Versioned {
            version: u32,
            offset: u64,
        }
        for version in [1, 3] {
            let body = json!({"version": version, "offset": 10}).to_string();
            let decoded: Versioned = decode(&body).unwrap();
            assert_eq!(
                decoded,
                Versioned {
                    version,
                    offset: 10
                }
            );
        }
        for version in [1, 2] {
            let body = format!("[{version}]");
            let decoded: Vec<u32> = decode(&body).unwrap();
            assert_eq!(decoded, [version]);
            let decoded: (u32,) = decode(&body).unwrap();
            assert_eq!(decoded, (version,));
        }
    }

    #[test]
    fn decodes_bare_cursors_that_are_not_objects() {
        let decoded: u64 = decode("42").unwrap();
        assert_eq!(decoded, 42);
        let decoded: String = decode(r#""token""#).unwrap();
        assert_eq!(decoded, "token");
    }

    #[test]
    fn every_layout_round_trips() {
        let bare = r#"{"partition":"events","offset":18446744073709551615}"#;
        for (layout, pinned) in [
            (SqlLayout::V0(cursor()), bare),
            (SqlLayout::V1(V1Envelope::new(cursor())), PINNED),
        ] {
            let encoded = layout.encode();
            assert_eq!(std::str::from_utf8(&encoded).unwrap(), pinned);
            assert_eq!(SqlLayout::decode(&encoded).unwrap(), layout);
        }
    }

    #[test]
    fn rejects_unknown_versions() {
        for version in [0, 2] {
            let body = json!({"version": version, "cursor": {"partition": "events", "offset": 1}});
            let decoded = decode::<Cursor>(&body.to_string());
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
            "123",
            r#"{"version":1}"#,
            r#"{"version":1,"cursor":123}"#,
            r#"{"cursor":{"partition":"events","offset":1}}"#,
        ] {
            let decoded = decode::<Cursor>(body);
            assert!(
                matches!(decoded, Err(CheckpointFormatError::Json(_))),
                "{body}"
            );
        }
    }
}
