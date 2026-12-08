use std::future::Future;

use futures_util::StreamExt;

use crate::{
    Batch, Collection, Collector, PipelineError, PipelineId, Record, Sink, Source, Transform,
};

use super::{
    BatchPolicy, Batched, CollectPolicy, Collected, CommitEach, CommitPolicy, Each, Unset,
    policy::CommitState,
    runner::{
        Deadline, InputEnd, RunTelemetry, batches, commit, deliver,
        next_before_collection_deadline, next_or_commit_deadline, transformed_records,
    },
};

/// A pipeline that moves each transformed batch into one sink.
pub struct LinearPipeline<So, Tr, Si, St = Unset> {
    pub(super) id: Option<PipelineId>,
    pub(super) source: So,
    pub(super) transform: Tr,
    pub(super) sink: Si,
    pub(super) strategy: St,
}

impl<So, Tr, Si> LinearPipeline<So, Tr, Si>
where
    So: Source,
    Tr: Transform<So::Payload, So::Position>,
{
    pub fn batched(self, policy: BatchPolicy) -> LinearPipeline<So, Tr, Si, Batched> {
        LinearPipeline {
            id: self.id,
            source: self.source,
            transform: self.transform,
            sink: self.sink,
            strategy: Batched {
                policy,
                commit_policy: CommitEach,
            },
        }
    }

    pub fn each(self) -> LinearPipeline<So, Tr, Si, Each> {
        LinearPipeline {
            id: self.id,
            source: self.source,
            transform: self.transform,
            sink: self.sink,
            strategy: Each {
                commit_policy: CommitEach,
            },
        }
    }

    pub fn collect(self, policy: CollectPolicy) -> LinearPipeline<So, Tr, Si, Collected> {
        LinearPipeline {
            id: self.id,
            source: self.source,
            transform: self.transform,
            sink: self.sink,
            strategy: Collected {
                policy,
                commit_policy: CommitEach,
            },
        }
    }
}

impl<So, Tr, Si, C> LinearPipeline<So, Tr, Si, Batched<C>> {
    pub fn commit_policy<Next>(self, policy: Next) -> LinearPipeline<So, Tr, Si, Batched<Next>>
    where
        So: Source,
        Next: CommitPolicy<So::Position>,
    {
        LinearPipeline {
            id: self.id,
            source: self.source,
            transform: self.transform,
            sink: self.sink,
            strategy: Batched {
                policy: self.strategy.policy,
                commit_policy: policy,
            },
        }
    }
}

impl<So, Tr, Si, C> LinearPipeline<So, Tr, Si, Each<C>> {
    pub fn commit_policy<Next>(self, policy: Next) -> LinearPipeline<So, Tr, Si, Each<Next>>
    where
        So: Source,
        Next: CommitPolicy<So::Position>,
    {
        LinearPipeline {
            id: self.id,
            source: self.source,
            transform: self.transform,
            sink: self.sink,
            strategy: Each {
                commit_policy: policy,
            },
        }
    }
}

impl<So, Tr, Si, C> LinearPipeline<So, Tr, Si, Collected<C>> {
    pub fn commit_policy<Next>(self, policy: Next) -> LinearPipeline<So, Tr, Si, Collected<Next>>
    where
        So: Source,
        Next: CommitPolicy<So::Position>,
    {
        LinearPipeline {
            id: self.id,
            source: self.source,
            transform: self.transform,
            sink: self.sink,
            strategy: Collected {
                policy: self.strategy.policy,
                commit_policy: policy,
            },
        }
    }
}

impl<So, Tr, Si, C> LinearPipeline<So, Tr, Si, Batched<C>>
where
    So: Source,
    Tr: Transform<So::Payload, So::Position>,
    Si: Sink<Batch<Tr::Out, So::Position>>,
    C: CommitPolicy<So::Position>,
{
    const TOPOLOGY: &str = "linear";
    /// Run until the source stream reaches its natural end.
    ///
    /// Sources that need graceful shutdown should incorporate their shutdown signal into the
    /// stream and return `None` only after any source-owned buffering has drained.
    pub async fn run(self) -> Result<(), PipelineError<So::Error, Tr::Error, Si::Error>> {
        self.run_until(std::future::pending()).await
    }

    /// Run until the source ends or `shutdown` requests an immediate source-polling cutoff.
    ///
    /// Records already admitted to the transform stage are drained before the final batch is
    /// delivered and committed.
    pub async fn run_until(
        self,
        shutdown: impl Future<Output = ()> + Send,
    ) -> Result<(), PipelineError<So::Error, Tr::Error, Si::Error>> {
        let telemetry = RunTelemetry::new(Self::TOPOLOGY, self.id.as_ref());
        let _run = telemetry.run_guard();
        let input = InputEnd::default();
        let records =
            transformed_records(&self.source, &self.transform, shutdown, &telemetry, &input);
        let batch_policy = self.strategy.policy;
        let batches = batches(records, batch_policy, &input);
        let commits = tokio::sync::Mutex::new(CommitState::new(self.strategy.commit_policy));
        let (source, sink, telemetry, commits) = (&self.source, &self.sink, &telemetry, &commits);

        batch_policy
            .consume(
                batches,
                |(batch, reason)| async move {
                    let mut commits = commits.lock().await;
                    telemetry.batch(batch.len(), reason);
                    for record in batch.iter() {
                        commits.track(record.position());
                    }
                    let records = batch.len();
                    deliver(telemetry, sink.deliver(batch))
                        .await
                        .map_err(PipelineError::Sink)?;
                    commits.acknowledge_delivery(records);
                    commit(&mut commits, source, telemetry).await
                },
                || {
                    commits
                        .try_lock()
                        .ok()
                        .and_then(|commits| commits.deadline())
                },
                || async move {
                    let mut commits = commits.lock().await;
                    commits.handle_timeout();
                    commit(&mut commits, source, telemetry).await
                },
            )
            .await?;

        let mut commits = commits.lock().await;
        commits.finish();
        commit(&mut commits, source, telemetry).await
    }
}

impl<So, Tr, Si, C> LinearPipeline<So, Tr, Si, Each<C>>
where
    So: Source,
    Tr: Transform<So::Payload, So::Position>,
    Si: Sink<Record<Tr::Out, So::Position>>,
    C: CommitPolicy<So::Position>,
{
    const TOPOLOGY: &str = "linear";
    pub async fn run(self) -> Result<(), PipelineError<So::Error, Tr::Error, Si::Error>> {
        self.run_until(std::future::pending()).await
    }

    pub async fn run_until(
        self,
        shutdown: impl Future<Output = ()> + Send,
    ) -> Result<(), PipelineError<So::Error, Tr::Error, Si::Error>> {
        let telemetry = RunTelemetry::new(Self::TOPOLOGY, self.id.as_ref());
        let _run = telemetry.run_guard();
        let input = InputEnd::default();
        let records =
            transformed_records(&self.source, &self.transform, shutdown, &telemetry, &input);
        tokio::pin!(records);
        let mut commits = CommitState::new(self.strategy.commit_policy);

        loop {
            let next = match next_or_commit_deadline(records.next(), commits.deadline()).await {
                Deadline::Ready(next) => next,
                Deadline::Elapsed => {
                    commits.handle_timeout();
                    commit(&mut commits, &self.source, &telemetry).await?;
                    continue;
                }
            };
            let Some(record) = next else { break };
            let record = record?;
            commits.track(record.position());
            deliver(&telemetry, self.sink.deliver(record))
                .await
                .map_err(PipelineError::Sink)?;
            commits.acknowledge_delivery(1);
            commit(&mut commits, &self.source, &telemetry).await?;
        }

        commits.finish();
        commit(&mut commits, &self.source, &telemetry).await
    }
}

impl<So, Tr, Si, C> LinearPipeline<So, Tr, Si, Collected<C>>
where
    So: Source,
    Tr: Transform<So::Payload, So::Position>,
    Si: Collector<Record<Tr::Out, So::Position>>,
    C: CommitPolicy<So::Position>,
{
    const TOPOLOGY: &str = "linear";
    pub async fn run(self) -> Result<(), PipelineError<So::Error, Tr::Error, Si::Error>> {
        self.run_until(std::future::pending()).await
    }

    pub async fn run_until(
        self,
        shutdown: impl Future<Output = ()> + Send,
    ) -> Result<(), PipelineError<So::Error, Tr::Error, Si::Error>> {
        let telemetry = RunTelemetry::new(Self::TOPOLOGY, self.id.as_ref());
        let _run = telemetry.run_guard();
        let input = InputEnd::default();
        let records =
            transformed_records(&self.source, &self.transform, shutdown, &telemetry, &input);
        tokio::pin!(records);
        let mut commits = CommitState::new(self.strategy.commit_policy);
        let capacity = self.strategy.policy.size().get();
        let sink_failure = |error| PipelineError::Sink(telemetry.collection_failed(error));

        loop {
            let first = match next_or_commit_deadline(records.next(), commits.deadline()).await {
                Deadline::Ready(first) => first,
                Deadline::Elapsed => {
                    commits.handle_timeout();
                    commit(&mut commits, &self.source, &telemetry).await?;
                    continue;
                }
            };
            let Some(first) = first else { break };
            let mut current = Some(first?);

            let mut session = self.sink.begin().await.map_err(sink_failure)?;
            let deadline = self
                .strategy
                .policy
                .timeout()
                .map(|timeout| tokio::time::Instant::now() + timeout);
            let mut count = 0;
            let mut ended = false;
            loop {
                if let Some(record) = current.take() {
                    commits.track(record.position());
                    session.push(record).await.map_err(sink_failure)?;
                    count += 1;
                    if count == capacity {
                        break;
                    }
                }
                match next_before_collection_deadline(records.next(), deadline).await {
                    Deadline::Ready(Some(record)) => current = Some(record?),
                    Deadline::Ready(None) => {
                        ended = true;
                        break;
                    }
                    Deadline::Elapsed => break,
                }
            }

            let reason = input.flush_reason(count, capacity);
            deliver(&telemetry, session.finish())
                .await
                .map_err(PipelineError::Sink)?;
            telemetry.batch(count, reason);
            commits.acknowledge_delivery(count);
            commit(&mut commits, &self.source, &telemetry).await?;
            if ended {
                break;
            }
        }

        commits.finish();
        commit(&mut commits, &self.source, &telemetry).await
    }
}
