//! Kafka-compatible sources, including Redpanda and Redpanda Cloud.
//!
//! User-provided key and payload deserializers run inline against librdkafka's borrowed byte
//! slices. Missing keys and payloads remain `None`; present values carry either their decoded
//! value or their deserialization error. The resulting record is owned before it enters the
//! pipeline:
//!
//! ```no_run
//! use sluiceway_contrib::kafka::{ClientConfig, KafkaSource};
//! let mut config = ClientConfig::new();
//! config
//!     .set("bootstrap.servers", "localhost:9092")
//!     .set("group.id", "event-pipeline")
//!     .set("auto.offset.reset", "earliest");
//!
//! let source = KafkaSource::from_config(config, &["events"])?
//!     .payload_deserializer(|bytes| Ok::<_, std::convert::Infallible>(bytes.to_vec()))
//!     .build();
//! # Ok::<_, sluiceway_contrib::kafka::KafkaSourceError>(())
//! ```
//!
//! The source disables automatic commits and offset storage. It synchronously commits exact
//! per-partition offsets only after Sluiceway reports successful delivery. Configure
//! `BatchPolicy::prefetch` to overlap bounded polling with delivery, and keep
//! `max.poll.interval.ms` above the worst-case pause after that bounded buffer fills.
//!
//! # Consumer-group rebalances
//!
//! Delivery is at-least-once across rebalances. The source's [`RebalanceContext`] tracks which
//! partitions the consumer owns and stamps each [`KafkaPosition`] with its partition's
//! [`AssignmentId`]. Records from a revoked partition that are already buffered or in flight are
//! still delivered to sinks, but their offsets are never committed: the [`BrokerCommitter`] drops
//! progress for partitions that were revoked or reassigned since it was observed. A commit that is
//! running when a revocation arrives finishes before the partitions are handed over, so a stale
//! commit cannot move another consumer's committed offset backwards.
//!
//! A commit can still race a rebalance the consumer has not yet observed, for example while the
//! group is rebalancing or after a slow sink exceeds `max.poll.interval.ms` and librdkafka leaves
//! the group. Exceeding the poll interval is not a source error: librdkafka logs it and the
//! consumer rejoins on its next poll. By default the
//! [`BrokerCommitter`] defers progress that the broker rejects for rebalance reasons instead of
//! failing the pipeline, and retries it for partitions the consumer still owns once the rebalance
//! settles; [`BrokerCommitter::strict`] makes those errors fatal. Progress for partitions that move
//! to another consumer is reprocessed by their next owner. [`sluiceway_core::CommitEach`] keeps that duplicate
//! window smallest. With the `metrics` feature, dropped partitions and skipped commits are counted
//! by `sluiceway_kafka_commit_skipped_total`, labelled by `reason`.
//!
//! # Consumer errors
//!
//! librdkafka reports transient conditions, such as broker disconnects, leader changes, and
//! `PartitionEOF` with `enable.partition.eof=true`, through the consumer stream and recovers from
//! them by itself. The source skips those errors and fails on everything else; see
//! [`default_consume_error_action`] for the exact rules and
//! [`KafkaSourceBuilder::consume_error_classifier`] to change them. With the `metrics` feature,
//! skipped errors are counted by `sluiceway_kafka_consume_errors_skipped_total`, labelled by `code`.
//!
//! Callers that need a custom consumer context can implement [`SourceContext`], wrap it in a
//! [`RebalanceContext`], construct the consumer with this module's re-exported [`rdkafka`]
//! version, and pass its `Arc` to [`KafkaSource::from_consumer`]. Retaining another clone lets the
//! caller manage subscriptions and inspect consumer metadata.

mod consume;
mod rebalance;
mod telemetry;

use std::{
    collections::{HashMap, hash_map::Entry},
    convert::Infallible,
    future::Future,
    marker::PhantomData,
    sync::Arc,
};

use consume::ConsumeErrorClassifier;
pub use consume::{ConsumeErrorAction, default_consume_error_action};
use futures_core::Stream;
use futures_util::StreamExt;
pub use rdkafka::{self, config::ClientConfig};
use rdkafka::{
    Message,
    consumer::{CommitMode, Consumer, DefaultConsumerContext, StreamConsumer},
    error::{KafkaError, RDKafkaErrorCode},
    message::{Header, Headers, OwnedHeaders, Timestamp},
    topic_partition_list::{Offset, TopicPartitionList},
};
pub use rebalance::{AssignmentId, CommitFence, FencedCheckpoint, RebalanceContext, SourceContext};
use sluiceway_core::{Checkpoint, Record, Source};
use thiserror::Error;

/// Decoded Kafka contents with owned values and per-field decode outcomes.
///
/// Deserialization failures are emitted as records instead of terminating the source stream. A
/// downstream stage can inspect them and decide whether accepting the record should advance its
/// Kafka offset. Topic, partition, and raw consumed offset live in the enclosing
/// [`Record`]'s [`KafkaPosition`]; this type holds the message contents and other broker metadata.
#[derive(Debug, Clone)]
pub struct KafkaRecord<K, P, KeyError = Infallible, PayloadError = Infallible> {
    /// `None` when no key was present; otherwise the key's deserialization outcome.
    pub key: Option<Result<K, KeyError>>,
    /// `None` for a tombstone; otherwise the payload's deserialization outcome.
    pub payload: Option<Result<P, PayloadError>>,
    pub timestamp: Timestamp,
    pub headers: Option<OwnedHeaders>,
}

/// Synchronously converts borrowed Kafka bytes into an owned value.
///
/// Both successful values and errors are carried in [`KafkaRecord`] for downstream handling.
pub trait KafkaDeserializer: Send + Sync {
    type Output: Send;
    type Error: std::error::Error + Send + Sync + 'static;

    fn deserialize(&self, bytes: &[u8]) -> Result<Self::Output, Self::Error>;
}

/// Default key policy: preserve key presence but discard its bytes.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoKeyDeserializer;

impl KafkaDeserializer for NoKeyDeserializer {
    type Output = ();
    type Error = Infallible;

    fn deserialize(&self, _bytes: &[u8]) -> Result<Self::Output, Self::Error> {
        Ok(())
    }
}

/// Adapter used by the builder for a deserializer function or closure.
pub struct FnDeserializer<F, T, E> {
    function: F,
    output: PhantomData<fn() -> Result<T, E>>,
}

impl<F, T, E> KafkaDeserializer for FnDeserializer<F, T, E>
where
    F: Fn(&[u8]) -> Result<T, E> + Send + Sync,
    T: Send,
    E: std::error::Error + Send + Sync + 'static,
{
    type Output = T;
    type Error = E;

    fn deserialize(&self, bytes: &[u8]) -> Result<Self::Output, Self::Error> {
        (self.function)(bytes)
    }
}

/// One partition's delivered offset and the assignment it was observed under.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PartitionProgress {
    offset: i64,
    /// `None` for progress built from a plain offset map, which is committed without fencing.
    assignment: Option<AssignmentId>,
}

/// Last delivered offsets within one checkpoint epoch, keyed by topic and partition.
///
/// The map may contain only the partitions observed in that epoch. Kafka commits treat omitted
/// partitions as unchanged. The source translates included offsets into Kafka's next-offset
/// convention when the epoch is committed.
///
/// Each partition also remembers the [`AssignmentId`] its offset was observed under. The id is used
/// only to exclude progress from revoked or reassigned partitions; it is never sent to Kafka.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct KafkaCheckpoint {
    offsets: HashMap<(String, i32), PartitionProgress>,
}

impl KafkaCheckpoint {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_empty(&self) -> bool {
        self.offsets.is_empty()
    }

    pub fn len(&self) -> usize {
        self.offsets.len()
    }

    pub fn get(&self, topic: &str, partition: i32) -> Option<i64> {
        self.offsets
            .get(&(topic.to_owned(), partition))
            .map(|progress| progress.offset)
    }

    /// Return the assignment a partition's offset was observed under, if it was observed by a
    /// [`KafkaSource`].
    pub fn assignment(&self, topic: &str, partition: i32) -> Option<AssignmentId> {
        self.offsets
            .get(&(topic.to_owned(), partition))
            .and_then(|progress| progress.assignment)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&(String, i32), &i64)> {
        self.offsets
            .iter()
            .map(|(partition, progress)| (partition, &progress.offset))
    }

    pub fn into_inner(self) -> HashMap<(String, i32), i64> {
        self.offsets
            .into_iter()
            .map(|(partition, progress)| (partition, progress.offset))
            .collect()
    }

    /// Fold one observed offset into the epoch.
    ///
    /// Within one assignment the highest offset wins. Progress from a newer assignment replaces
    /// older progress even when its offset is lower, because a reassigned partition resumes from
    /// its committed offset.
    fn include(
        &mut self,
        topic: &str,
        partition: i32,
        offset: i64,
        assignment: Option<AssignmentId>,
    ) {
        let progress = PartitionProgress { offset, assignment };
        match self.offsets.entry((topic.to_owned(), partition)) {
            Entry::Occupied(mut entry) => {
                let current = entry.get_mut();
                if current.assignment == assignment {
                    current.offset = current.offset.max(offset);
                } else if assignment > current.assignment {
                    *current = progress;
                }
            }
            Entry::Vacant(entry) => {
                entry.insert(progress);
            }
        }
    }

    /// Fold another epoch's progress into this one, partition by partition.
    fn merge(&mut self, other: KafkaCheckpoint) {
        for ((topic, partition), progress) in other.offsets {
            self.include(&topic, partition, progress.offset, progress.assignment);
        }
    }

    fn into_topic_partition_list(self) -> Result<TopicPartitionList, BrokerCommitterError> {
        let mut partitions = TopicPartitionList::with_capacity(self.len());
        for ((topic, partition), PartitionProgress { offset, .. }) in self.offsets {
            let next_offset =
                offset
                    .checked_add(1)
                    .ok_or_else(|| BrokerCommitterError::OffsetExhausted {
                        topic: topic.clone(),
                        partition,
                        offset,
                    })?;
            partitions.add_partition_offset(&topic, partition, Offset::Offset(next_offset))?;
        }
        Ok(partitions)
    }
}

impl From<HashMap<(String, i32), i64>> for KafkaCheckpoint {
    /// Build an unfenced checkpoint. Its offsets are committed regardless of partition ownership.
    fn from(offsets: HashMap<(String, i32), i64>) -> Self {
        Self {
            offsets: offsets
                .into_iter()
                .map(|(partition, offset)| {
                    (
                        partition,
                        PartitionProgress {
                            offset,
                            assignment: None,
                        },
                    )
                })
                .collect(),
        }
    }
}

impl From<KafkaCheckpoint> for HashMap<(String, i32), i64> {
    fn from(checkpoint: KafkaCheckpoint) -> Self {
        checkpoint.into_inner()
    }
}

/// The broker position of one consumed message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KafkaPosition {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    /// The consumer's assignment of this partition when the message was consumed.
    pub assignment: AssignmentId,
}

/// Kafka source construction, consumption, or commit failure.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum KafkaSourceError<CommitError = BrokerCommitterError>
where
    CommitError: std::error::Error + 'static,
{
    #[error("at least one Kafka topic is required")]
    NoTopics,
    #[error("Kafka operation failed")]
    Kafka(#[from] KafkaError),
    #[error("Kafka checkpoint commit failed")]
    Commit(#[source] CommitError),
}

/// Failure while synchronously committing a checkpoint to Kafka consumer-group offsets.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum BrokerCommitterError {
    #[error("Kafka commit task failed")]
    Task(#[source] tokio::task::JoinError),
    #[error("Kafka commit failed")]
    Kafka(#[from] KafkaError),
    #[error("Kafka offset at {topic}[{partition}] cannot be advanced beyond {offset}")]
    OffsetExhausted {
        topic: String,
        partition: i32,
        offset: i64,
    },
}

impl BrokerCommitterError {
    /// Whether the broker or librdkafka rejected the commit because the consumer-group membership
    /// changed underneath it.
    ///
    /// The rejected progress is reprocessed by the partitions' next owner, so these errors are safe
    /// to skip under at-least-once delivery.
    pub fn is_rebalance(&self) -> bool {
        matches!(self, Self::Kafka(error) if is_rebalance_error(error))
    }
}

fn is_rebalance_error(error: &KafkaError) -> bool {
    matches!(
        error,
        KafkaError::ConsumerCommit(
            RDKafkaErrorCode::IllegalGeneration
                | RDKafkaErrorCode::UnknownMemberId
                | RDKafkaErrorCode::RebalanceInProgress
                | RDKafkaErrorCode::FencedInstanceId
                | RDKafkaErrorCode::StaleMemberEpoch
                | RDKafkaErrorCode::AssignmentLost
        )
    )
}

fn message_position<M>(message: &M, assignment: AssignmentId) -> KafkaPosition
where
    M: Message + ?Sized,
{
    KafkaPosition {
        topic: message.topic().to_owned(),
        partition: message.partition(),
        offset: message.offset(),
        assignment,
    }
}

fn copy_headers<H>(headers: &H) -> OwnedHeaders
where
    H: Headers,
{
    headers.iter().fold(
        OwnedHeaders::new_with_capacity(headers.count()),
        |owned, header| {
            owned.insert(Header {
                key: header.key,
                value: header.value,
            })
        },
    )
}

type DeserializedRecord<Kd, Pd> = KafkaRecord<
    <Kd as KafkaDeserializer>::Output,
    <Pd as KafkaDeserializer>::Output,
    <Kd as KafkaDeserializer>::Error,
    <Pd as KafkaDeserializer>::Error,
>;

/// The consumer type driven by a [`KafkaSource`] with inner context `C`.
pub type SourceConsumer<C = DefaultConsumerContext> = StreamConsumer<RebalanceContext<C>>;

/// Commits successfully delivered Kafka checkpoint epochs.
///
/// A checkpoint can contain only the partitions observed in its epoch; implementations must leave
/// omitted partition offsets unchanged. Implementations that commit to the consumer group should
/// commit within a [`RebalanceContext::fence`] and only the progress returned by
/// [`CommitFence::retain_owned`].
pub trait KafkaCommitter<C>: Send + Sync
where
    C: SourceContext,
{
    type Error: std::error::Error + Send + Sync + 'static;

    fn commit(
        &self,
        consumer: Arc<SourceConsumer<C>>,
        checkpoint: KafkaCheckpoint,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
}

/// Commits checkpoints to Kafka consumer-group offsets.
///
/// Progress for partitions that were revoked or reassigned since it was observed is always
/// dropped. By default, a commit is also skipped when librdkafka reports the assignment as lost,
/// and progress the broker rejects for rebalance reasons (see [`BrokerCommitterError::is_rebalance`])
/// is deferred with [`CommitFence::defer`] and retried once the rebalance settles. Use
/// [`BrokerCommitter::strict`] to surface those rejections as errors instead.
#[derive(Debug, Default, Clone, Copy)]
pub struct BrokerCommitter {
    strict: bool,
}

impl BrokerCommitter {
    pub const fn new() -> Self {
        Self { strict: false }
    }

    /// Fail the commit, and therefore the pipeline, when a rebalance rejects it.
    pub const fn strict(self) -> Self {
        Self { strict: true }
    }

    fn commit_owned<C>(
        self,
        consumer: &SourceConsumer<C>,
        checkpoint: KafkaCheckpoint,
    ) -> Result<(), BrokerCommitterError>
    where
        C: SourceContext,
    {
        let context = consumer.context();
        let mut fence = context.fence();
        let mut checkpoint = checkpoint;
        checkpoint.merge(fence.take_deferred());
        let fenced = fence.retain_owned(checkpoint);
        fenced.record_skipped();
        if fenced.checkpoint.is_empty() {
            return Ok(());
        }
        if !self.strict && consumer.assignment_lost() {
            // The pending revocation reassigns these partitions; their next owner reprocesses them.
            telemetry::commit_skipped(telemetry::ASSIGNMENT_LOST, 1);
            return Ok(());
        }
        let partitions = fenced.checkpoint.clone().into_topic_partition_list()?;
        match consumer.commit(&partitions, CommitMode::Sync) {
            Ok(()) => Ok(()),
            Err(error) if !self.strict && is_rebalance_error(&error) => {
                telemetry::commit_skipped(telemetry::REBALANCE_ERROR, 1);
                fence.defer(fenced.checkpoint);
                Ok(())
            }
            Err(error) => Err(error.into()),
        }
    }
}

impl<C> KafkaCommitter<C> for BrokerCommitter
where
    C: SourceContext,
{
    type Error = BrokerCommitterError;

    async fn commit(
        &self,
        consumer: Arc<SourceConsumer<C>>,
        checkpoint: KafkaCheckpoint,
    ) -> Result<(), Self::Error> {
        let committer = *self;
        // The fence blocks rebalance callbacks while the synchronous commit is in flight.
        tokio::task::spawn_blocking(move || committer.commit_owned(&consumer, checkpoint))
            .await
            .map_err(BrokerCommitterError::Task)?
    }
}

/// Disables Kafka consumer-group offset commits.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoCommitter;

impl<C> KafkaCommitter<C> for NoCommitter
where
    C: SourceContext,
{
    type Error = Infallible;

    async fn commit(
        &self,
        _consumer: Arc<SourceConsumer<C>>,
        _checkpoint: KafkaCheckpoint,
    ) -> Result<(), Self::Error> {
        Ok(())
    }
}

/// Type-state marker for a deserializer that has not been configured.
#[derive(Debug, Default, Clone, Copy)]
pub struct MissingDeserializer;

/// Builds a typed Kafka source from an externally managed consumer.
pub struct KafkaSourceBuilder<
    C,
    Kd = NoKeyDeserializer,
    Pd = MissingDeserializer,
    Cm = BrokerCommitter,
> where
    C: SourceContext,
{
    consumer: Arc<SourceConsumer<C>>,
    key_deserializer: Kd,
    payload_deserializer: Pd,
    committer: Cm,
    consume_errors: ConsumeErrorClassifier,
}

impl<C, Kd, Pd, Cm> KafkaSourceBuilder<C, Kd, Pd, Cm>
where
    C: SourceContext,
{
    pub fn key_deserializer<F, T, E>(
        self,
        deserializer: F,
    ) -> KafkaSourceBuilder<C, FnDeserializer<F, T, E>, Pd, Cm>
    where
        F: Fn(&[u8]) -> Result<T, E> + Send + Sync,
        T: Send,
        E: std::error::Error + Send + Sync + 'static,
    {
        KafkaSourceBuilder {
            consumer: self.consumer,
            key_deserializer: FnDeserializer {
                function: deserializer,
                output: PhantomData,
            },
            payload_deserializer: self.payload_deserializer,
            committer: self.committer,
            consume_errors: self.consume_errors,
        }
    }

    pub fn payload_deserializer<F, T, E>(
        self,
        deserializer: F,
    ) -> KafkaSourceBuilder<C, Kd, FnDeserializer<F, T, E>, Cm>
    where
        F: Fn(&[u8]) -> Result<T, E> + Send + Sync,
        T: Send,
        E: std::error::Error + Send + Sync + 'static,
    {
        KafkaSourceBuilder {
            consumer: self.consumer,
            key_deserializer: self.key_deserializer,
            payload_deserializer: FnDeserializer {
                function: deserializer,
                output: PhantomData,
            },
            committer: self.committer,
            consume_errors: self.consume_errors,
        }
    }

    pub fn committer<Next>(self, committer: Next) -> KafkaSourceBuilder<C, Kd, Pd, Next> {
        KafkaSourceBuilder {
            consumer: self.consumer,
            key_deserializer: self.key_deserializer,
            payload_deserializer: self.payload_deserializer,
            committer,
            consume_errors: self.consume_errors,
        }
    }

    /// Decide which consumer stream errors are skipped instead of stopping the pipeline.
    ///
    /// Defaults to [`default_consume_error_action`]; delegate to it to adjust only some errors.
    /// [`KafkaError::MessageConsumptionFatal`] always stops the pipeline.
    ///
    /// ```no_run
    /// use sluiceway_contrib::kafka::{
    ///     ClientConfig, ConsumeErrorAction, KafkaSource, default_consume_error_action,
    ///     rdkafka::error::{KafkaError, RDKafkaErrorCode},
    /// };
    /// # let config = ClientConfig::new();
    /// let source = KafkaSource::from_config(config, &["events"])?
    ///     .payload_deserializer(|bytes| Ok::<_, std::convert::Infallible>(bytes.to_vec()))
    ///     // Keep waiting while a topic is being created instead of failing.
    ///     .consume_error_classifier(|error| match error {
    ///         KafkaError::MessageConsumption(RDKafkaErrorCode::UnknownTopicOrPartition) => {
    ///             ConsumeErrorAction::Skip
    ///         }
    ///         error => default_consume_error_action(error),
    ///     })
    ///     .build();
    /// # Ok::<_, sluiceway_contrib::kafka::KafkaSourceError>(())
    /// ```
    pub fn consume_error_classifier<F>(mut self, classifier: F) -> Self
    where
        F: Fn(&KafkaError) -> ConsumeErrorAction + Send + Sync + 'static,
    {
        self.consume_errors = ConsumeErrorClassifier::new(classifier);
        self
    }
}

impl<C, Kd, Pd, Cm> KafkaSourceBuilder<C, Kd, Pd, Cm>
where
    C: SourceContext,
    Kd: KafkaDeserializer,
    Pd: KafkaDeserializer,
    Cm: KafkaCommitter<C>,
{
    pub fn build(self) -> KafkaSource<C, Kd, Pd, Cm> {
        KafkaSource {
            consumer: self.consumer,
            key_deserializer: self.key_deserializer,
            payload_deserializer: self.payload_deserializer,
            committer: self.committer,
            consume_errors: self.consume_errors,
        }
    }
}

/// A Kafka-compatible source with inline key and payload deserialization.
pub struct KafkaSource<C, Kd, Pd, Cm = BrokerCommitter>
where
    C: SourceContext,
{
    consumer: Arc<SourceConsumer<C>>,
    key_deserializer: Kd,
    payload_deserializer: Pd,
    committer: Cm,
    consume_errors: ConsumeErrorClassifier,
}

impl KafkaSource<DefaultConsumerContext, NoKeyDeserializer, MissingDeserializer> {
    /// Builds a Kafka source around an existing consumer.
    ///
    /// Unlike [`KafkaSource::from_config`], this constructor does not modify the consumer
    /// configuration or subscribe it to any topics. The caller is responsible for configuring
    /// safe offset management before creating the consumer, subscribing it before the source is
    /// polled, and managing any subsequent subscription changes.
    ///
    /// The consumer must be created with a [`RebalanceContext`], wrapping a custom
    /// [`SourceContext`] when needed, so that commits are fenced across rebalances:
    ///
    /// ```no_run
    /// use std::sync::Arc;
    /// use sluiceway_contrib::kafka::{ClientConfig, KafkaSource, RebalanceContext, SourceConsumer};
    ///
    /// let consumer: SourceConsumer = ClientConfig::new()
    ///     .set("bootstrap.servers", "localhost:9092")
    ///     .set("group.id", "event-pipeline")
    ///     .set("enable.auto.commit", "false")
    ///     .set("enable.auto.offset.store", "false")
    ///     .create_with_context(RebalanceContext::default())?;
    /// let source = KafkaSource::from_consumer(Arc::new(consumer))
    ///     .payload_deserializer(|bytes| Ok::<_, std::convert::Infallible>(bytes.to_vec()))
    ///     .build();
    /// # Ok::<_, sluiceway_contrib::kafka::rdkafka::error::KafkaError>(())
    /// ```
    ///
    /// For the offset-management settings used by the default broker committer, see
    /// [`KafkaSource::from_config`]. In particular, automatic commits and automatic offset storage
    /// should be disabled.
    pub fn from_consumer<C>(
        consumer: Arc<SourceConsumer<C>>,
    ) -> KafkaSourceBuilder<C, NoKeyDeserializer, MissingDeserializer>
    where
        C: SourceContext,
    {
        KafkaSourceBuilder {
            consumer,
            key_deserializer: NoKeyDeserializer,
            payload_deserializer: MissingDeserializer,
            committer: BrokerCommitter::new(),
            consume_errors: ConsumeErrorClassifier::default(),
        }
    }

    /// Creates, safely configures, and subscribes a default-context consumer.
    ///
    /// This forces `enable.auto.commit=false` and `enable.auto.offset.store=false`, ensuring that
    /// offsets are advanced only through the source's committer after successful
    /// delivery.
    pub fn from_config(
        mut config: ClientConfig,
        topics: &[&str],
    ) -> Result<
        KafkaSourceBuilder<DefaultConsumerContext, NoKeyDeserializer, MissingDeserializer>,
        KafkaSourceError,
    > {
        if topics.is_empty() {
            return Err(KafkaSourceError::NoTopics);
        }
        config
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false");
        let consumer: SourceConsumer = config.create_with_context(RebalanceContext::default())?;
        consumer.subscribe(topics)?;

        Ok(Self::from_consumer(Arc::new(consumer)))
    }
}

impl Checkpoint<KafkaPosition> for KafkaCheckpoint {
    fn start_epoch(position: &KafkaPosition) -> Self {
        let mut checkpoint = Self::new();
        checkpoint.include_position(position);
        checkpoint
    }

    fn include_position(&mut self, position: &KafkaPosition) {
        self.include(
            &position.topic,
            position.partition,
            position.offset,
            Some(position.assignment),
        );
    }
}

impl<C, Kd, Pd, Cm> KafkaSource<C, Kd, Pd, Cm>
where
    C: SourceContext,
    Kd: KafkaDeserializer,
    Pd: KafkaDeserializer,
    Cm: KafkaCommitter<C>,
{
    fn record_from_message<M>(
        &self,
        message: &M,
    ) -> Record<DeserializedRecord<Kd, Pd>, KafkaPosition>
    where
        M: Message + ?Sized,
    {
        let position = message_position(
            message,
            self.consumer
                .context()
                .assignment_id(message.topic(), message.partition()),
        );
        let record = KafkaRecord {
            key: message
                .key()
                .map(|bytes| self.key_deserializer.deserialize(bytes)),
            payload: message
                .payload()
                .map(|bytes| self.payload_deserializer.deserialize(bytes)),
            timestamp: message.timestamp(),
            headers: message.headers().map(copy_headers),
        };
        Record::new(position, record)
    }
}

impl<C, Kd, Pd, Cm> Source for KafkaSource<C, Kd, Pd, Cm>
where
    C: SourceContext,
    Kd: KafkaDeserializer,
    Pd: KafkaDeserializer,
    Cm: KafkaCommitter<C>,
{
    type Payload = DeserializedRecord<Kd, Pd>;
    type Position = KafkaPosition;
    type Checkpoint = KafkaCheckpoint;
    type Error = KafkaSourceError<Cm::Error>;

    fn stream(
        &self,
    ) -> impl Stream<Item = Result<Record<Self::Payload, Self::Position>, Self::Error>> + Send + '_
    {
        self.consumer.stream().filter_map(|message| {
            std::future::ready(match message {
                Ok(message) => Some(Ok(self.record_from_message(&message))),
                Err(error) => match self.consume_errors.action(&error) {
                    ConsumeErrorAction::Skip => {
                        telemetry::consume_error_skipped(&error);
                        None
                    }
                    ConsumeErrorAction::Fail => Some(Err(KafkaSourceError::Kafka(error))),
                },
            })
        })
    }

    async fn commit(&self, checkpoint: Self::Checkpoint) -> Result<(), Self::Error> {
        self.committer
            .commit(Arc::clone(&self.consumer), checkpoint)
            .await
            .map_err(KafkaSourceError::Commit)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use rdkafka::{
        ClientContext,
        message::{OwnedMessage, Timestamp},
    };
    use sluiceway_core::{Checkpoint, Source};

    use super::*;

    fn message_at(partition: i32, offset: i64) -> OwnedMessage {
        OwnedMessage::new(
            Some(b"payload".to_vec()),
            None,
            "events".to_owned(),
            Timestamp::NotAvailable,
            partition,
            offset,
            None,
        )
    }

    #[test]
    fn checkpoint_folds_interleaved_partition_positions() {
        let positions = [message_at(0, 4), message_at(1, 9), message_at(0, 5)]
            .iter()
            .map(|message| message_position(message, 1))
            .collect::<Vec<_>>();
        let mut checkpoint = KafkaCheckpoint::start_epoch(&positions[0]);
        for position in &positions[1..] {
            checkpoint.include_position(position);
        }

        assert_eq!(checkpoint.get("events", 0), Some(5));
        assert_eq!(checkpoint.get("events", 1), Some(9));
    }

    #[test]
    fn checkpoint_supports_inspection_and_map_conversion() {
        let offsets = HashMap::from([(("events".to_owned(), 2), 41)]);
        let checkpoint = KafkaCheckpoint::from(offsets.clone());

        assert!(!checkpoint.is_empty());
        assert_eq!(checkpoint.len(), 1);
        assert_eq!(checkpoint.get("events", 2), Some(41));
        assert_eq!(checkpoint.iter().count(), 1);
        assert_eq!(checkpoint.into_inner(), offsets);

        let checkpoint = KafkaCheckpoint::from(offsets.clone());
        assert_eq!(HashMap::from(checkpoint), offsets);
    }

    fn position(partition: i32, offset: i64, assignment: AssignmentId) -> KafkaPosition {
        message_position(&message_at(partition, offset), assignment)
    }

    #[test]
    fn checkpoint_prefers_the_newest_assignment_of_a_partition() {
        let mut checkpoint = KafkaCheckpoint::start_epoch(&position(0, 100, 1));
        checkpoint.include_position(&position(0, 101, 1));
        assert_eq!(checkpoint.get("events", 0), Some(101));

        // The partition was reassigned and resumed from its committed offset.
        checkpoint.include_position(&position(0, 40, 2));
        assert_eq!(checkpoint.get("events", 0), Some(40));
        assert_eq!(checkpoint.assignment("events", 0), Some(2));

        checkpoint.include_position(&position(0, 120, 1));
        assert_eq!(checkpoint.get("events", 0), Some(40));
        assert_eq!(checkpoint.assignment("events", 0), Some(2));
    }

    #[test]
    fn rebalance_commit_errors_are_classified() {
        for code in [
            RDKafkaErrorCode::IllegalGeneration,
            RDKafkaErrorCode::UnknownMemberId,
            RDKafkaErrorCode::RebalanceInProgress,
            RDKafkaErrorCode::FencedInstanceId,
            RDKafkaErrorCode::StaleMemberEpoch,
            RDKafkaErrorCode::AssignmentLost,
        ] {
            assert!(BrokerCommitterError::Kafka(KafkaError::ConsumerCommit(code)).is_rebalance());
        }
        for error in [
            BrokerCommitterError::Kafka(KafkaError::ConsumerCommit(
                RDKafkaErrorCode::RequestTimedOut,
            )),
            BrokerCommitterError::Kafka(KafkaError::ConsumerCommit(RDKafkaErrorCode::State)),
            BrokerCommitterError::Kafka(KafkaError::Subscription("IllegalGeneration".to_owned())),
            BrokerCommitterError::OffsetExhausted {
                topic: "events".to_owned(),
                partition: 0,
                offset: i64::MAX,
            },
        ] {
            assert!(!error.is_rebalance());
        }
    }

    #[tokio::test]
    async fn broker_committer_skips_progress_from_unowned_partitions() {
        let consumer = custom_consumer();
        let mut owned = TopicPartitionList::new();
        owned.add_partition("events", 0);
        consumer.context().assign(&owned);
        let stale = consumer.context().assignment_id("events", 0);
        consumer.context().revoke(&owned);
        consumer.context().assign(&owned);

        // Neither partition is committable, so the unreachable broker is never contacted.
        let mut checkpoint = KafkaCheckpoint::start_epoch(&position(0, 5, stale));
        checkpoint.include_position(&position(1, 9, 0));
        for committer in [BrokerCommitter::new(), BrokerCommitter::new().strict()] {
            committer
                .commit(Arc::clone(&consumer), checkpoint.clone())
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn broker_committer_fences_deferred_progress_on_the_next_commit() {
        let consumer = custom_consumer();
        let mut owned = TopicPartitionList::new();
        owned.add_partition("events", 0);
        consumer.context().assign(&owned);
        let assignment = consumer.context().assignment_id("events", 0);
        consumer
            .context()
            .fence()
            .defer(KafkaCheckpoint::start_epoch(&position(0, 5, assignment)));
        consumer.context().revoke(&owned);

        // The deferred partition was revoked, so nothing is sent to the unreachable broker.
        BrokerCommitter::new()
            .commit(Arc::clone(&consumer), KafkaCheckpoint::new())
            .await
            .unwrap();

        assert!(consumer.context().deferred().is_empty());
    }

    #[test]
    fn checkpoint_merge_follows_inclusion_rules() {
        let mut checkpoint = KafkaCheckpoint::start_epoch(&position(0, 10, 1));
        checkpoint.include_position(&position(1, 4, 1));
        let mut newer = KafkaCheckpoint::start_epoch(&position(0, 8, 1));
        newer.include_position(&position(1, 2, 2));
        newer.include_position(&position(2, 7, 2));

        checkpoint.merge(newer);

        assert_eq!(checkpoint.get("events", 0), Some(10));
        assert_eq!(checkpoint.get("events", 1), Some(2));
        assert_eq!(checkpoint.get("events", 2), Some(7));
    }

    #[tokio::test]
    async fn source_stamps_positions_with_the_current_assignment() {
        let source = KafkaSource::from_consumer(custom_consumer())
            .payload_deserializer(bytes)
            .build();
        assert_eq!(
            source
                .record_from_message(&message_at(0, 1))
                .position()
                .assignment,
            0
        );

        let mut owned = TopicPartitionList::new();
        owned.add_partition("events", 0);
        source.consumer.context().assign(&owned);
        let record = source.record_from_message(&message_at(0, 2));

        assert_ne!(record.position().assignment, 0);
        assert_eq!(
            record.position().assignment,
            source.consumer.context().assignment_id("events", 0)
        );
    }

    #[test]
    fn checkpoint_conversion_advances_to_kafkas_next_offset() {
        let checkpoint = KafkaCheckpoint::from(HashMap::from([(("events".to_owned(), 2), 41)]));
        let partitions = checkpoint.into_topic_partition_list().unwrap();

        assert_eq!(
            partitions.find_partition("events", 2).unwrap().offset(),
            Offset::Offset(42)
        );
    }

    #[tokio::test]
    async fn broker_committer_rejects_an_exhausted_offset() {
        let checkpoint =
            KafkaCheckpoint::from(HashMap::from([(("events".to_owned(), 0), i64::MAX)]));

        assert!(matches!(
            BrokerCommitter::new()
                .commit(custom_consumer(), checkpoint)
                .await,
            Err(BrokerCommitterError::OffsetExhausted { .. })
        ));
    }

    #[derive(Debug, Clone, Copy)]
    struct Utf8Deserializer;

    impl KafkaDeserializer for Utf8Deserializer {
        type Output = String;
        type Error = std::str::Utf8Error;

        fn deserialize(&self, bytes: &[u8]) -> Result<Self::Output, Self::Error> {
            Ok(std::str::from_utf8(bytes)?.to_owned())
        }
    }

    #[tokio::test]
    async fn record_preserves_missing_successful_and_failed_decode_outcomes() {
        let decoding_source = KafkaSource {
            consumer: custom_consumer(),
            key_deserializer: Utf8Deserializer,
            payload_deserializer: Utf8Deserializer,
            committer: BrokerCommitter::new(),
            consume_errors: ConsumeErrorClassifier::default(),
        };
        let invalid_payload = OwnedMessage::new(
            Some(vec![0xff]),
            Some(b"key".to_vec()),
            "events".to_owned(),
            Timestamp::NotAvailable,
            0,
            0,
            None,
        );
        let decoded = decoding_source
            .record_from_message(&invalid_payload)
            .payload;

        assert_eq!(decoded.key.unwrap().unwrap(), "key");
        assert!(matches!(decoded.payload, Some(Err(_))));

        let absent = OwnedMessage::new(
            None,
            None,
            "events".to_owned(),
            Timestamp::NotAvailable,
            0,
            1,
            None,
        );
        let ignoring_source = KafkaSource {
            consumer: custom_consumer(),
            key_deserializer: NoKeyDeserializer,
            payload_deserializer: Utf8Deserializer,
            committer: BrokerCommitter::new(),
            consume_errors: ConsumeErrorClassifier::default(),
        };
        let decoded = ignoring_source.record_from_message(&absent).payload;

        assert!(decoded.key.is_none());
        assert!(decoded.payload.is_none());

        let ignored_key = OwnedMessage::new(
            None,
            Some(b"ignored".to_vec()),
            "events".to_owned(),
            Timestamp::NotAvailable,
            0,
            2,
            None,
        );
        let decoded = ignoring_source.record_from_message(&ignored_key).payload;

        assert!(matches!(decoded.key, Some(Ok(()))));
    }

    #[test]
    fn source_rejects_an_empty_subscription() {
        assert!(matches!(
            KafkaSource::from_config(ClientConfig::new(), &[]),
            Err(KafkaSourceError::NoTopics)
        ));
    }

    #[derive(Clone, Default)]
    struct TestContext;

    impl ClientContext for TestContext {}
    impl SourceContext for TestContext {}

    fn custom_consumer() -> Arc<SourceConsumer<TestContext>> {
        let mut config = ClientConfig::new();
        config
            .set("bootstrap.servers", "localhost:1")
            .set("group.id", "sluiceway-custom-context-test")
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false");
        Arc::new(
            config
                .create_with_context(RebalanceContext::new(TestContext))
                .unwrap(),
        )
    }

    fn bytes(value: &[u8]) -> Result<Vec<u8>, Infallible> {
        Ok(value.to_vec())
    }

    #[tokio::test]
    async fn custom_context_source_uses_externally_controlled_consumer() {
        let consumer = custom_consumer();
        consumer.subscribe(&["events"]).unwrap();
        assert_eq!(
            consumer.subscription().unwrap().elements()[0].topic(),
            "events"
        );
        assert_eq!(consumer.assignment().unwrap().count(), 0);

        let _source = KafkaSource::from_consumer(Arc::clone(&consumer))
            .key_deserializer(bytes)
            .payload_deserializer(bytes)
            .build();
    }

    #[derive(Clone)]
    struct RecordingCommitter(Arc<Mutex<Vec<KafkaCheckpoint>>>);

    impl<C> KafkaCommitter<C> for RecordingCommitter
    where
        C: SourceContext,
    {
        type Error = Infallible;

        async fn commit(
            &self,
            _consumer: Arc<SourceConsumer<C>>,
            checkpoint: KafkaCheckpoint,
        ) -> Result<(), Self::Error> {
            self.0.lock().unwrap().push(checkpoint);
            Ok(())
        }
    }

    #[tokio::test]
    async fn committer_is_injected_and_observes_exact_checkpoint() {
        let commits = Arc::new(Mutex::new(Vec::new()));
        let source = KafkaSource::from_consumer(custom_consumer())
            .key_deserializer(bytes)
            .payload_deserializer(bytes)
            .committer(RecordingCommitter(Arc::clone(&commits)))
            .build();
        let checkpoint = KafkaCheckpoint::from(HashMap::from([(("events".to_owned(), 2), 41)]));

        source.commit(checkpoint.clone()).await.unwrap();

        assert_eq!(*commits.lock().unwrap(), vec![checkpoint]);
    }

    #[tokio::test]
    async fn no_committer_accepts_a_checkpoint_without_broker_commit() {
        let source = KafkaSource::from_consumer(custom_consumer())
            .key_deserializer(bytes)
            .payload_deserializer(bytes)
            .committer(NoCommitter)
            .build();
        let checkpoint = KafkaCheckpoint::from(HashMap::from([(("events".to_owned(), 0), 1)]));

        source.commit(checkpoint).await.unwrap();
    }

    #[derive(Debug, thiserror::Error)]
    #[error("recording commit failed")]
    struct RecordingCommitError;

    struct FailingCommitter;

    impl<C> KafkaCommitter<C> for FailingCommitter
    where
        C: SourceContext,
    {
        type Error = RecordingCommitError;

        async fn commit(
            &self,
            _consumer: Arc<SourceConsumer<C>>,
            _checkpoint: KafkaCheckpoint,
        ) -> Result<(), Self::Error> {
            Err(RecordingCommitError)
        }
    }

    #[tokio::test]
    async fn commit_failure_retains_its_typed_cause() {
        let source = KafkaSource::from_consumer(custom_consumer())
            .key_deserializer(bytes)
            .payload_deserializer(bytes)
            .committer(FailingCommitter)
            .build();

        assert!(matches!(
            source.commit(KafkaCheckpoint::new()).await,
            Err(KafkaSourceError::Commit(RecordingCommitError))
        ));
    }

    #[allow(dead_code)]
    fn source_contract_is_send_sync() {
        fn assert_source<S: Source + Send + Sync>(_: &S) {}
        let source = KafkaSource::from_consumer(custom_consumer())
            .key_deserializer(bytes)
            .payload_deserializer(bytes)
            .build();
        assert_source(&source);
    }
}
