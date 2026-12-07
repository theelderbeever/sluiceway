//! Building blocks shared by every pipeline runner.
//!
//! Each runner differs only in how it groups and delivers records. Stream construction, commit
//! handling, and delivery accounting live here so that every topology reports the same metrics.

use std::{
    future::Future,
    sync::atomic::{AtomicBool, Ordering},
    task::Poll,
};

use futures_core::Stream;
use futures_util::{StreamExt, stream};
use tokio::task::JoinSet;

use crate::{
    Batch, DeliveryFailure, ErasedError, PipelineError, PipelineId, Record, Source, Transform,
    telemetry,
};

use super::{BatchPolicy, CommitPolicy, policy::CommitState};

/// A delivery unit reached its configured size.
pub(super) const FULL: &str = "full";
/// A delivery unit's timeout elapsed before it filled.
pub(super) const TIMEOUT: &str = "timeout";
/// The source stream ended and the remaining records were flushed.
pub(super) const EOF: &str = "eof";
/// The `run_until` shutdown signal resolved and the remaining records were flushed.
pub(super) const SHUTDOWN: &str = "shutdown";

/// One transformed record, or the failure that ends the run.
pub(super) type TransformedRecord<So, Tr, SiE> = Result<
    Record<
        <Tr as Transform<<So as Source>::Payload, <So as Source>::Position>>::Out,
        <So as Source>::Position,
    >,
    PipelineError<
        <So as Source>::Error,
        <Tr as Transform<<So as Source>::Payload, <So as Source>::Position>>::Error,
        SiE,
    >,
>;

/// A batch and the reason it was flushed.
pub(super) type LabelledBatch<T, P> = (Batch<T, P>, &'static str);

/// The metric labels of one pipeline run.
pub(super) struct RunTelemetry {
    topology: &'static str,
    pipeline_id: PipelineId,
}

impl RunTelemetry {
    pub(super) fn new(topology: &'static str, pipeline_id: Option<&PipelineId>) -> Self {
        Self {
            topology,
            pipeline_id: pipeline_id.cloned().unwrap_or_else(PipelineId::unnamed),
        }
    }

    pub(super) fn run_guard(&self) -> telemetry::RunGuard {
        telemetry::RunGuard::new(self.topology, &self.pipeline_id)
    }

    pub(super) fn timer(&self, stage: &'static str) -> telemetry::StageTimer {
        telemetry::StageTimer::new(self.topology, stage, &self.pipeline_id)
    }

    pub(super) fn error(&self, stage: &'static str) {
        telemetry::error(self.topology, &self.pipeline_id, stage);
    }

    pub(super) fn record(&self) {
        telemetry::record(self.topology, &self.pipeline_id);
    }

    pub(super) fn committed(&self, success: bool) {
        telemetry::commit(self.topology, &self.pipeline_id, success);
    }

    pub(super) fn batch(&self, records: usize, reason: &'static str) {
        telemetry::batch(self.topology, &self.pipeline_id, records, reason);
    }

    /// Record a configuration error and return [`PipelineError::NoSinks`].
    pub(super) fn no_sinks<SoE, TrE, SiE>(&self) -> PipelineError<SoE, TrE, SiE>
    where
        SoE: std::error::Error + 'static,
        TrE: std::error::Error + 'static,
        SiE: std::error::Error + 'static,
    {
        self.error("configuration");
        PipelineError::NoSinks
    }

    pub(super) fn delivered(&self) {
        telemetry::sink_delivery(self.topology, &self.pipeline_id, true);
    }

    /// Record a sink failure that happened before delivery, such as a collector's `begin` or
    /// `push`. It counts as a sink error but not as a delivery.
    pub(super) fn collection_failed<E>(&self, error: E) -> DeliveryFailure<E>
    where
        E: std::error::Error + 'static,
    {
        self.error("sink");
        DeliveryFailure::Sink(error)
    }

    /// Record one failed delivery unit of one sink and pass the failure through.
    pub(super) fn delivery_failed<E>(&self, failure: DeliveryFailure<E>) -> DeliveryFailure<E>
    where
        E: std::error::Error + 'static,
    {
        telemetry::sink_delivery(self.topology, &self.pipeline_id, false);
        self.error(match failure {
            DeliveryFailure::Sink(_) => "sink",
            DeliveryFailure::Task(_) => "sink_task",
        });
        failure
    }
}

/// Tracks why the transformed record stream ended, to label the final flush.
#[derive(Debug, Default)]
pub(super) struct InputEnd {
    ended: AtomicBool,
    shutdown: AtomicBool,
}

impl InputEnd {
    /// Label a delivery unit of `records` records with capacity `capacity`.
    ///
    /// Must be called when the unit closes. A unit that closes after the stream ended is the final
    /// flush; a partial unit that closes earlier was closed by its timeout.
    pub(super) fn flush_reason(&self, records: usize, capacity: usize) -> &'static str {
        if records >= capacity {
            FULL
        } else if !self.ended.load(Ordering::Relaxed) {
            TIMEOUT
        } else if self.shutdown.load(Ordering::Relaxed) {
            SHUTDOWN
        } else {
            EOF
        }
    }
}

/// The source stream, cut off by `shutdown`, transformed in order with bounded concurrency.
///
/// Source and transform failures are counted, and transforms are timed, before the error is
/// returned through the stream.
pub(super) fn transformed_records<'a, So, Tr, SiE>(
    source: &'a So,
    transform: &'a Tr,
    shutdown: impl Future<Output = ()> + Send + 'a,
    telemetry: &'a RunTelemetry,
    input: &'a InputEnd,
) -> impl Stream<Item = TransformedRecord<So, Tr, SiE>> + 'a
where
    So: Source,
    Tr: Transform<So::Payload, So::Position>,
    SiE: std::error::Error + 'static,
{
    let shutdown = async move {
        shutdown.await;
        input.shutdown.store(true, Ordering::Relaxed);
    };
    let end = stream::poll_fn(move |_| {
        input.ended.store(true, Ordering::Relaxed);
        Poll::Ready(None)
    });
    source
        .stream()
        .take_until(shutdown)
        .map(move |item| async move {
            let (position, payload) = item
                .map_err(|error| {
                    telemetry.error("source");
                    PipelineError::Source(error)
                })?
                .into_parts();
            let payload = {
                let _timer = telemetry.timer("transform");
                transform.apply(&position, payload).await
            }
            .map_err(|error| {
                telemetry.error("transform");
                PipelineError::Transform(error)
            })?;
            telemetry.record();
            Ok(Record::new(position, payload))
        })
        .buffered(transform.max_concurrency().get())
        .chain(end)
}

/// Commit every eligible checkpoint epoch, recording each epoch's outcome.
///
/// Each epoch's commit is timed and counted on its own, so `sluiceway_commits_total` and the commit
/// stage count every commit that reached the source. Nothing is recorded when no epoch was
/// eligible. The first failed epoch is recorded and ends the run; later epochs are not attempted.
pub(super) async fn commit<So, Policy, TrE, SiE>(
    state: &mut CommitState<So::Checkpoint, Policy, So::Position>,
    source: &So,
    telemetry: &RunTelemetry,
) -> Result<(), PipelineError<So::Error, TrE, SiE>>
where
    So: Source,
    Policy: CommitPolicy<So::Position>,
    TrE: std::error::Error + 'static,
    SiE: std::error::Error + 'static,
{
    while let Some(epoch) = state.pop_eligible() {
        let result = {
            let _timer = telemetry.timer("commit");
            source.commit(epoch).await
        };
        match result {
            Ok(()) => {
                state.committed();
                telemetry.committed(true);
            }
            Err(error) => {
                telemetry.committed(false);
                telemetry.error("commit");
                return Err(PipelineError::Commit(error));
            }
        }
    }
    Ok(())
}

/// Time and account for one delivery unit of a single sink.
pub(super) async fn deliver<E>(
    telemetry: &RunTelemetry,
    delivery: impl Future<Output = Result<(), E>>,
) -> Result<(), DeliveryFailure<E>>
where
    E: std::error::Error + 'static,
{
    let result = {
        let _timer = telemetry.timer("sink");
        delivery.await
    };
    match result {
        Ok(()) => {
            telemetry.delivered();
            Ok(())
        }
        Err(error) => Err(telemetry.delivery_failed(DeliveryFailure::Sink(error))),
    }
}

/// Fanout deliveries running concurrently, one task per branch.
pub(super) struct Deliveries<'a> {
    tasks: JoinSet<Result<(), ErasedError>>,
    telemetry: &'a RunTelemetry,
}

impl<'a> Deliveries<'a> {
    pub(super) fn new(telemetry: &'a RunTelemetry) -> Self {
        Self {
            tasks: JoinSet::new(),
            telemetry,
        }
    }

    /// Start one branch's timed delivery.
    pub(super) fn spawn(
        &mut self,
        delivery: impl Future<Output = Result<(), ErasedError>> + Send + 'static,
    ) {
        let timer = self.telemetry.timer("sink");
        self.tasks.spawn(async move {
            let _timer = timer;
            delivery.await
        });
    }

    /// Wait for every branch, so no started delivery is abandoned, and collect the failures.
    pub(super) async fn join(mut self) -> Result<(), Vec<DeliveryFailure<ErasedError>>> {
        let mut failures = Vec::new();
        while let Some(joined) = self.tasks.join_next().await {
            match joined {
                Ok(Ok(())) => self.telemetry.delivered(),
                Ok(Err(error)) => {
                    failures.push(self.telemetry.delivery_failed(DeliveryFailure::Sink(error)))
                }
                Err(error) => {
                    failures.push(self.telemetry.delivery_failed(DeliveryFailure::Task(error)))
                }
            }
        }
        if failures.is_empty() {
            Ok(())
        } else {
            Err(failures)
        }
    }
}

/// Group transformed records into batches, labelling each with its flush reason.
pub(super) fn batches<'a, T, P, E>(
    records: impl Stream<Item = Result<Record<T, P>, E>> + 'a,
    policy: BatchPolicy,
    input: &'a InputEnd,
) -> impl Stream<Item = Result<Option<LabelledBatch<T, P>>, E>> + 'a
where
    T: 'a,
    P: 'a,
    E: 'a,
{
    let size = policy.size().get();
    tokio_stream::StreamExt::chunks_timeout(records, size, policy.timeout()).map(move |chunk| {
        // `chunks_timeout` emits a partial chunk at a timeout only while its input is pending, so
        // the input has ended exactly when this chunk is the final flush.
        let reason = input.flush_reason(chunk.len(), size);
        Batch::try_from_chunk(chunk).map(|batch| batch.map(|batch| (batch, reason)))
    })
}

/// The outcome of waiting for the next item against an optional deadline.
pub(super) enum Deadline<T> {
    Ready(T),
    Elapsed,
}

/// Wait for the next item, or for a commit deadline while the runner is idle.
pub(super) async fn next_or_commit_deadline<T>(
    next: impl Future<Output = T>,
    deadline: Option<tokio::time::Instant>,
) -> Deadline<T> {
    let Some(deadline) = deadline else {
        return Deadline::Ready(next.await);
    };
    tokio::select! {
        item = next => Deadline::Ready(item),
        () = tokio::time::sleep_until(deadline) => Deadline::Elapsed,
    }
}

/// Wait for the next item of an open collection, preferring items over its optional deadline.
pub(super) async fn next_before_collection_deadline<T>(
    next: impl Future<Output = T>,
    deadline: Option<tokio::time::Instant>,
) -> Deadline<T> {
    let Some(deadline) = deadline else {
        return Deadline::Ready(next.await);
    };
    tokio::select! {
        biased;
        item = next => Deadline::Ready(item),
        () = tokio::time::sleep_until(deadline) => Deadline::Elapsed,
    }
}
