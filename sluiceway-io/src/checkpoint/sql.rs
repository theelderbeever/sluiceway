use serde::{Serialize, de::DeserializeOwned};
use sluiceway_core::{CheckpointStore, PipelineId};
use sqlx::{AssertSqlSafe, Database, Pool};
use thiserror::Error;

use super::format::{self, CheckpointFormatError, V0Layout};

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

fn encode_checkpoint<Cp: Serialize>(checkpoint: &Cp) -> Result<String, SqlCheckpointError> {
    Ok(format::encode_string(checkpoint)?)
}

fn decode_checkpoint<Cp: DeserializeOwned>(checkpoint: String) -> Result<Cp, SqlCheckpointError> {
    Ok(format::decode(checkpoint.as_bytes(), V0Layout::Bare)?)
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
        let legacy =
            String::from_utf8(format::encode_v0(V0Layout::Bare, &cursor(5, "old"))).unwrap();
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
