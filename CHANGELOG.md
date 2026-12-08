# Changelog

All crates in the workspace (`sluiceway`, `sluiceway-core`, `sluiceway-io`, `sluiceway-contrib`)
share one version.

## [0.1.0] - Unreleased

First stable release. These are the changes since `0.1.0-alpha.3`.

### Breaking changes

- **core:** Every public enum is now `#[non_exhaustive]`: `PipelineError`, `DeliveryFailure`,
  `BatchConfigError`, `CollectConfigError`, `CommitConfigError`, `PipelineIdError`,
  `PositionAction`, `CommitAction`, the `sluiceway-io` checkpoint errors, and the
  `sluiceway-contrib` Kafka error and `ConsumeErrorAction` enums. A `match` on these enums from
  outside the crate needs a wildcard arm.
- **core:** `CollectPolicy::new` and `try_new` take `impl Into<Option<Duration>>`. A `None` timeout
  closes a collection only on `size`, the end of input, or shutdown. `CollectPolicy::timeout` now
  returns `Option<Duration>`. Existing calls that pass a `Duration` compile unchanged. (#29)
- **core:** Removed the `BoxSink`, `BoxRecordSink`, and `BoxCollector` aliases and the hidden
  `FanoutMode` / `FanoutRecordMode` traits. Use `BoxedSink<Input>` and `BoxedCollector<Input>`,
  for example `BoxedSink<SharedBatch<T, P>>` instead of `BoxSink<T, P>`, and
  `BoxedSink<Batch<T, P>>` instead of `BoxSink<T, P, Cloned>`. (#28)
- **core:** `sluiceway_batches_total` gains the `eof` and `shutdown` reasons for final flushes, and
  every runner now emits the same metrics, so some runners report metrics they did not report
  before. (#28)
- **all:** Declared the MSRV, `rust-version = "1.94"` (set by sqlx 0.9). (#28)
- **io:** Every checkpoint adapter stores a versioned JSON envelope,
  `{"version": 1, "cursor": <checkpoint>}`. Unversioned checkpoints from earlier releases are read
  as version 0 and upgraded on the next save. The adapters' `Json` error variants are replaced by
  `Format`. (#26)
- **io:** `FileCheckpoint::new` is fallible and resolves the path once to an absolute path, which
  `path()` returns. `FileCheckpointError` gains the `ObjectStore` and `Format` variants.
  `ObjectStoreCheckpoint` requires the `object-store` feature. (#26)
- **io:** sqlx 0.9 is used through its public features. TLS backend selection is left to the
  application. (#25)
- **contrib:** `KafkaPosition` gains an `assignment` field. `from_consumer` and `KafkaCommitter`
  take `Arc<SourceConsumer<C>>`. `BrokerCommitter` is constructed with `BrokerCommitter::new()`.
  Custom consumer contexts implement `SourceContext`. (#23)

### Added

- **contrib:** A `metrics` feature with `sluiceway_kafka_commit_skipped_total{reason}` and
  `sluiceway_kafka_consume_errors_skipped_total{code}`. (#23, #27)
- **contrib:** `KafkaSourceBuilder::consume_error_classifier` and `BrokerCommitter::strict()`.
  (#23, #27)
- **io:** `CHECKPOINT_FORMAT_VERSION` and forward migration of stored checkpoints. (#26)
- **docs:** A resume-from-checkpoint example (`sluiceway/examples/resume.rs`), a guide to writing
  a custom `CheckpointStore`, and READMEs and docs.rs metadata for every crate.

### Fixed

- **contrib:** Consumer-group rebalances no longer fail the pipeline. Commits are fenced by
  partition ownership, so stale in-flight records can never move another consumer's committed
  offset backwards. (#23)
- **contrib:** Transient consumer errors that librdkafka recovers from (such as `PartitionEOF`,
  transport failures, and leader or coordinator changes) are skipped instead of failing the
  source. (#27)
- **core:** Telemetry is consistent across all runners. Source, transform, sink, and commit
  outcomes are recorded everywhere, and a commit boundary with no eligible progress records
  nothing. (#28)
- **core:** The run future for cloned collector fanout is `Send` again when the payload is
  `Clone + Send` but not `Sync`. (#28)
- **io:** `FileCheckpoint` saves are fsynced and atomically renamed, the parent directory is synced
  (Unix), and filesystem calls no longer block the async runtime. `load` fails when the path exists
  but is not a regular file, instead of silently restarting from the beginning. (#26)

### Known limitations

- With count- or timeout-based commit policies, Kafka progress that the pipeline has acknowledged
  but not yet committed is not committed when its partitions are revoked. The next owner may
  reprocess up to one commit interval of records. (#22)
