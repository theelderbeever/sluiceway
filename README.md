# Sluiceway

Sluiceway is a typed, Tokio-based framework for ordered pipelines. A transformed batch is either
moved into one sink or shared with a fanout of type-erased sinks:

```text
Source -> transform -> LinearPipeline -> sink -> commit checkpoint
                  `-> FanoutPipeline -> sink --+
                                    `-> sink --+-> commit checkpoint
```

Applications import the `sluiceway` facade. The low-level engine lives in `sluiceway-core`, while
`sluiceway-io` provides opt-in durable checkpoint adapters.

Runnable linear and shared-fanout examples live under `sluiceway/examples`:

```shell
cargo run -p sluiceway --example linear
cargo run -p sluiceway --example shared
cargo run -p sluiceway --example each
cargo run -p sluiceway --example collect
```

## Packages

| Package | Purpose |
| --- | --- |
| `sluiceway` | Public facade and feature-gated adapter re-exports |
| `sluiceway-core` | Records, sources, transforms, sinks, checkpoints, and runners |
| `sluiceway-io` | Filesystem, object-store, and SQL checkpoint adapters |
| `sluiceway-contrib` | Feature-gated external source and sink integrations |

A linear sink owns and consumes each batch:

```rust,no_run
use std::{convert::Infallible, time::Duration};
use sluiceway::{Batch, BatchPolicy, Pipeline, PipelineId, Sink};

# async fn run<S, K>(source: S, sink: K) -> Result<(), Box<dyn std::error::Error>>
# where
#     S: sluiceway::Source<Payload = Vec<u8>>,
#     K: Sink<Batch<usize, S::Position>>,
#     S::Error: 'static,
# {
Pipeline::source(source)
    .id(PipelineId::new("payload-lengths")?)
    .transform(|_position: &S::Position, payload: Vec<u8>| async move {
        Ok::<_, Infallible>(payload.len())
    })
    .sink(sink)
    .batched(BatchPolicy::try_new(100, Duration::from_secs(1))?)
    .run()
    .await?;
# Ok(())
# }
```

Fanout sinks consume a shared batch. Concrete sink and error types are erased by `.into()` at the
fanout boundary, allowing heterogeneous sinks in one array:

```rust,no_run
# use std::{convert::Infallible, time::Duration};
# use sluiceway::{BatchPolicy, Pipeline, SharedBatch, Sink};
# async fn run<S, A, B>(source: S, analytics: A, archive: B) -> Result<(), Box<dyn std::error::Error>>
# where
#     S: sluiceway::Source<Payload = Vec<u8>>,
#     S::Error: 'static,
#     A: Sink<SharedBatch<Vec<u8>, S::Position>> + 'static,
#     B: Sink<SharedBatch<Vec<u8>, S::Position>> + 'static,
# {
Pipeline::source(source)
    .transform(|_position: &S::Position, payload: Vec<u8>| async move {
        Ok::<_, Infallible>(payload)
    })
    .fanout()
    .shared()
    .sinks([analytics.into(), archive.into()])
    .batched(BatchPolicy::try_new(100, Duration::from_secs(1))?)
    .run()
    .await?;
# Ok(())
# }
```

`Batch<T, P>` contains transformed `Record<T, P>` values. Fanout requires an
explicit ownership mode. `.cloned()` gives each sink an owned batch and can reuse linear sinks;
`.shared()` gives every sink the same `Arc<Batch<T, P>>`. `.sinks(...)` accepts arrays or dynamically
assembled vectors of the corresponding `BoxedSink<Input>`. An empty fanout returns `PipelineError::NoSinks`
before the source starts. Every fanout task is drained, and the source checkpoint is committed only when
every sink succeeds.

Individual source records carry message-local positions. Transforms receive an immutable position
reference alongside each owned payload, and the resulting records retain those positions through
delivery. Collection and checkpoint cadence are independent: `.each()` delivers `Record<T, P>`
values individually, `.batched(...)` delivers materialized `Batch<T, P>` values, and
`.collect(...)` uses a `Collector` to open an incremental `Collection`, pushes records into it, and
acknowledges the collection when `finish()` succeeds. `CollectPolicy::try_new(size, timeout)`
closes a collection at `size` records or, with a timeout (a `Duration` or `Some(Duration)`), once
that long has passed since its first record; with `None` it closes only at `size`, or early when the
source ends or shutdown is signalled. `CommitEach` (the default),
`AfterRecords::try_new(records)`, and `AfterRecordsOrTimeout::try_new(records, timeout)` control
when the successfully delivered frontier is persisted. Custom `CommitPolicy<P>` implementations
may also close one checkpoint epoch and start another at a source-position boundary. Durable commit
remains source-owned through `Source::commit`; see
[Durable checkpoints and resume](#durable-checkpoints-and-resume).

Checkpoint values implement `Checkpoint<P>` and are built directly by the runner. By default,
`Checkpoint::start_next_epoch` creates an independently committable next epoch. Checkpoint types
representing complete frontiers can override that method to carry state into the next epoch; this
keeps cloning and equality requirements local to the checkpoint representation.

Commit timing follows delivery acknowledgements rather than interrupting delivery:

| Sink shape | Acknowledgement boundary | If the commit deadline passes in flight |
| --- | --- | --- |
| `.each()` | One successful record delivery | Commit after that record completes |
| `.batched(...)` | One successful whole-batch delivery | Commit after that batch completes |
| `.collect(...)` | A `Collection` successfully finishes | Commit after that collection completes |

Fanout reaches the boundary only after every branch succeeds. The commit timer starts with the
first acknowledgement after the previous commit, and a passed deadline includes the newly
acknowledged unit in the committed frontier. Thus the timeout bounds waiting only while the runner
is at a safe boundary; it cannot bound a slow sink call. Clean EOF or graceful shutdown commits
remaining acknowledged progress. A failed delivery is not acknowledged and does not cause an
opportunistic commit.

`run()` consumes through the source stream's natural end. Sources that own graceful shutdown
should observe their configured signal inside `Source::stream`, stop external intake, drain any
source-owned buffer, and then return `None`. `run_until(shutdown)` instead imposes a cutoff on
source polling when its future resolves; transforms already admitted are completed and the final
partial batch is flushed.

Transforms run concurrently up to `Transform::max_concurrency` while their outputs remain in the
source stream's observed order. Batches are delivered one at a time. By default, the next batch is
not polled until delivery and commit finish. Configure `.prefetch(count)` on the
`BatchPolicy` to materialize up to `count` batches concurrently with serial delivery. A batch closes
at its size limit, at source EOF, or when its timeout expires; the timeout starts when the first
transformed record enters an empty batch. Sink delivery completes before commit begins, and any
transform or sink failure prevents that batch's checkpoint from being committed.

## Durable checkpoints and resume

The pipeline never reads or writes checkpoint storage itself. A source owns its progress: it loads
the last stored checkpoint when it is constructed, starts its stream after that position, and saves
each checkpoint the runner hands to `Source::commit`. `CheckpointStore<C>` provides `load` and
`save` for that purpose.

```rust
impl<S: CheckpointStore<Cursor>> Numbers<S> {
    async fn resume(store: S, end: u64) -> Result<Self, S::Error> {
        let start = match store.load().await? {
            Some(Cursor(position)) => position + 1,
            None => 0,
        };
        Ok(Self { start, end, store })
    }
}

impl<S: CheckpointStore<Cursor>> Source for Numbers<S> {
    // ...
    async fn commit(&self, checkpoint: Cursor) -> Result<(), Self::Error> {
        self.store.save(&checkpoint).await
    }
}
```

`sluiceway/examples/resume.rs` is a complete version; run it repeatedly with
`cargo run -p sluiceway --example resume --features io` to watch it continue where it stopped.
Because commits follow successful delivery, a restart replays every record after the last committed
position, so delivery is at-least-once.

Checkpoint adapters are available through facade features. `io` enables local files (built on
`object_store`'s local filesystem backend), `object-store` adds `ObjectStoreCheckpoint` for
caller-configured object stores, and `sql-postgres`, `sql-mysql`, and `sql-sqlite` add SQLx-backed
stores. `FileCheckpoint` writes atomically and fsyncs the file and, on Unix, its parent directory,
so a completed save survives power loss. It resolves its path once at construction: relative paths
are made absolute and the parent directory is canonicalized.

Every adapter stores the same versioned JSON envelope, `{"version": 1, "cursor": <checkpoint>}`,
so structured checkpoint types can be used when they implement Serde's `Serialize` and
`DeserializeOwned` traits. Format changes migrate forward only: an adapter reads every format
version it knows and always writes the latest, so older checkpoints still load and are upgraded on
the next save. Checkpoints written before the envelope existed carry no `version` and are read as
an implied version 0. Loading a checkpoint with an unknown `version` fails with
`CheckpointFormatError` instead of being misread. Once a checkpoint has been rewritten in a newer
format, earlier releases are not guaranteed to read it.

### Writing your own checkpoint store

The provided adapters are optional. `CheckpointStore` is an ordinary public trait in
`sluiceway-core` (re-exported as `sluiceway::CheckpointStore`), and the pipeline only ever reaches
storage through it, so any type that implements it can be used instead. The versioned envelope and
the Serde bounds belong to the `sluiceway-io` adapters, not to the trait: a custom store chooses
its own encoding and location, and the checkpoint type only needs to be `Sync`. Write one when you
need storage the adapters do not cover, an exact stored representation that other tools read, or a
non-JSON encoding.

```rust
use sluiceway::CheckpointStore;

struct KvCheckpoint {
    client: KvClient, // your own client
    key: String,
}

impl CheckpointStore<Cursor> for KvCheckpoint {
    type Error = KvError;

    async fn load(&self) -> Result<Option<Cursor>, Self::Error> {
        let bytes = self.client.get(&self.key).await?;
        Ok(bytes.map(|bytes| Cursor::from_bytes(&bytes)))
    }

    async fn save(&self, checkpoint: &Cursor) -> Result<(), Self::Error> {
        self.client.put(&self.key, checkpoint.to_bytes()).await
    }
}
```

A custom store takes on what the adapters otherwise handle: format versioning and migration,
durability (for example, atomic and synced writes), and any schema or setup it needs.

## Metrics

Enable the facade's `metrics` feature to emit pipeline metrics through the
[`metrics`](https://crates.io/crates/metrics) facade. Sluiceway does not install a recorder; the
application chooses and configures one (for example, a Prometheus exporter).

```toml
sluiceway = { version = "0.1.0", features = ["metrics"] }
```

Metric names and labels are intentionally bounded:

| Metric | Kind | Labels |
| --- | --- | --- |
| `sluiceway_pipeline_active` | gauge | `pipeline_id`, `topology` |
| `sluiceway_records_total` | counter | `pipeline_id`, `topology` |
| `sluiceway_batches_total` | counter | `pipeline_id`, `topology`, `reason` |
| `sluiceway_batch_records` | histogram | `pipeline_id`, `topology` |
| `sluiceway_sink_deliveries_total` | counter | `pipeline_id`, `topology`, `status` |
| `sluiceway_commits_total` | counter | `pipeline_id`, `topology`, `status` |
| `sluiceway_errors_total` | counter | `pipeline_id`, `topology`, `stage` |
| `sluiceway_stage_duration_seconds` | histogram | `pipeline_id`, `topology`, `stage` |

`topology` is one of `linear`, `fanout_cloned`, or `fanout_shared`. Every runner reports these
metrics the same way. Stage durations cover transforms, individual sink deliveries (for collectors,
each `Collection::finish`), and checkpoint commits. In fanout, every branch's delivery is timed and
counted separately. A collector's failed `begin` or `push` is counted under
`sluiceway_errors_total{stage="sink"}` but is not a delivery and is not timed. For collectors,
`sluiceway_batches_total` and `sluiceway_batch_records` count a collection only after every branch
finished it successfully. `sluiceway_commits_total` and the `commit` stage count each checkpoint
epoch commit that reached the source; a commit boundary with no eligible progress records nothing. Error `stage` is one
of `source`, `transform`, `sink`, `sink_task`, `commit`, or `configuration`. Metrics emission is compiled out when
the feature is disabled, and the optional dependency is omitted. `sluiceway-core` users can enable
its feature directly. Construct a stable `PipelineId` once and pass a clone to both `Pipeline::id`
and `SqlCheckpoint::with_id` to correlate metrics with durable progress. Pipelines without a
configured identity use the fixed `unnamed` label. The batch `reason` is `full`, `timeout` for a
partial batch or collection closed by its timeout, `eof` for the final flush after the source stream
ends, or `shutdown` for the final flush after `run_until`'s shutdown signal.
`PipelineId` permits ASCII letters, digits, `-`, `_`, `.`, `:`, and `/`; this invariant is enforced
when the value is constructed and does not need to be checked again by checkpoint or metrics code.

Kafka-compatible consumers, including Redpanda, are available from the separate
`sluiceway-contrib` crate with its `kafka` feature. The required payload deserializer and optional
key deserializer run directly against librdkafka's borrowed byte slices, so large payloads are not
copied before decoding. Without a key deserializer, keys are discarded and the record key type is
`()`. The source emits owned typed records with Kafka metadata and commits consumer-group offsets
only after the pipeline's sinks acknowledge a batch.

Delivery is at-least-once across consumer-group rebalances. Records already in flight from a revoked
partition are still delivered, but their offsets are never committed, so they cannot move the new
owner's committed offset backwards. Commits rejected because the group is rebalancing are deferred and
retried for partitions the consumer still owns instead of failing the pipeline;
`BrokerCommitter::strict()` restores fail-fast behavior. With `sluiceway-contrib`'s `metrics`
feature, `sluiceway_kafka_commit_skipped_total` counts skipped progress by `reason`: `revoked`,
`reassigned`, `assignment_lost`, or `rebalance_error`.

Consumer errors that librdkafka recovers from on its own, such as `PartitionEOF` (with
`enable.partition.eof=true`), broker transport failures, and leader or coordinator changes, are
skipped instead of stopping the pipeline. Authorization, unknown-topic, SSL, offset-reset, and fatal
errors still fail the source. `KafkaSourceBuilder::consume_error_classifier` overrides the
classification, and with `metrics` enabled, `sluiceway_kafka_consume_errors_skipped_total` counts
skipped errors by librdkafka error `code`.

The `kafka-sasl` feature links the system Cyrus SASL library for GSSAPI/Kerberos authentication, so
building it requires its development headers (for example `libsasl2-dev` on Debian and Ubuntu).

`sluiceway-contrib/examples/kafka_json.rs` demonstrates configuring key and JSON payload
deserializers on the source. Run it with
`cargo run -p sluiceway-contrib --features kafka --example kafka_json` and optionally set
`KAFKA_BOOTSTRAP_SERVERS` and `KAFKA_TOPIC`.
