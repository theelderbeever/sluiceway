use std::{future::Future, sync::Arc};

use futures_util::StreamExt;

use crate::{
    BoxedCollector, Cloned, DeliveryFailure, ErasedError, PipelineError, Record, Shared,
    SharedRecord, Source, Transform, sink::BoxedCollection,
};

use super::FanoutCollectorPipeline;
use crate::pipeline::{
    Collected, CommitPolicy,
    policy::CommitState,
    runner::{
        Deadline, Deliveries, InputEnd, RunTelemetry, commit, next_before_collection_deadline,
        next_or_commit_deadline, transformed_records,
    },
};

/// Open one collection per branch, failing if any branch cannot begin.
async fn begin_collections<Input: Send + 'static>(
    collectors: &[BoxedCollector<Input>],
    telemetry: &RunTelemetry,
) -> Result<Vec<BoxedCollection<Input>>, Vec<DeliveryFailure<ErasedError>>> {
    let mut collections = Vec::with_capacity(collectors.len());
    let mut failures = Vec::new();
    for collector in collectors {
        match collector.begin().await {
            Ok(collection) => collections.push(collection),
            Err(error) => failures.push(telemetry.collection_failed(error)),
        }
    }
    if failures.is_empty() {
        Ok(collections)
    } else {
        Err(failures)
    }
}

/// Push one input into every branch's collection concurrently, one input per collection.
///
/// The inputs are owned so that nothing borrowed is held across the pushes' await: a borrowed
/// record would make the run future `!Send` whenever the payload is not `Sync`.
async fn push_all<Input: Send + 'static>(
    collections: &mut [BoxedCollection<Input>],
    inputs: Vec<Input>,
    telemetry: &RunTelemetry,
) -> Result<(), Vec<DeliveryFailure<ErasedError>>> {
    debug_assert_eq!(collections.len(), inputs.len());
    let pushes = collections
        .iter_mut()
        .zip(inputs)
        .map(|(collection, input)| collection.push(input))
        .collect::<Vec<_>>();
    let failures = futures_util::future::join_all(pushes)
        .await
        .into_iter()
        .filter_map(|result| result.err().map(|error| telemetry.collection_failed(error)))
        .collect::<Vec<_>>();
    if failures.is_empty() {
        Ok(())
    } else {
        Err(failures)
    }
}

/// Finish every branch's collection concurrently; each finish is one timed sink delivery.
async fn finish_collections<Input: Send + 'static>(
    collections: Vec<BoxedCollection<Input>>,
    telemetry: &RunTelemetry,
) -> Result<(), Vec<DeliveryFailure<ErasedError>>> {
    let mut deliveries = Deliveries::new(telemetry);
    for collection in collections {
        deliveries.spawn(collection.finish());
    }
    deliveries.join().await
}

impl<So, Tr, C> FanoutCollectorPipeline<So, Tr, Cloned, Record<Tr::Out, So::Position>, Collected<C>>
where
    So: Source,
    Tr: Transform<So::Payload, So::Position>,
    Tr::Out: Clone + Send + 'static,
    So::Position: Clone,
    C: CommitPolicy<So::Position>,
{
    const TOPOLOGY: &str = "fanout_cloned";
    pub async fn run(self) -> Result<(), PipelineError<So::Error, Tr::Error, ErasedError>> {
        self.run_until(std::future::pending()).await
    }

    pub async fn run_until(
        self,
        shutdown: impl Future<Output = ()> + Send,
    ) -> Result<(), PipelineError<So::Error, Tr::Error, ErasedError>> {
        let telemetry = RunTelemetry::new(Self::TOPOLOGY, self.id.as_ref());
        let _run = telemetry.run_guard();
        if self.collectors.is_empty() {
            return Err(telemetry.no_sinks());
        }

        let input = InputEnd::default();
        let records =
            transformed_records(&self.source, &self.transform, shutdown, &telemetry, &input);
        tokio::pin!(records);
        let mut commits = CommitState::new(self.strategy.commit_policy);
        let capacity = self.strategy.policy.size().get();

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

            let mut collections = begin_collections(&self.collectors, &telemetry)
                .await
                .map_err(PipelineError::Sinks)?;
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
                    let inputs = (0..collections.len()).map(|_| record.clone()).collect();
                    push_all(&mut collections, inputs, &telemetry)
                        .await
                        .map_err(PipelineError::Sinks)?;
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
            finish_collections(collections, &telemetry)
                .await
                .map_err(PipelineError::Sinks)?;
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

impl<So, Tr, C>
    FanoutCollectorPipeline<So, Tr, Shared, SharedRecord<Tr::Out, So::Position>, Collected<C>>
where
    So: Source,
    Tr: Transform<So::Payload, So::Position>,
    Tr::Out: Send + Sync + 'static,
    C: CommitPolicy<So::Position>,
{
    const TOPOLOGY: &str = "fanout_shared";
    pub async fn run(self) -> Result<(), PipelineError<So::Error, Tr::Error, ErasedError>> {
        self.run_until(std::future::pending()).await
    }

    pub async fn run_until(
        self,
        shutdown: impl Future<Output = ()> + Send,
    ) -> Result<(), PipelineError<So::Error, Tr::Error, ErasedError>> {
        let telemetry = RunTelemetry::new(Self::TOPOLOGY, self.id.as_ref());
        let _run = telemetry.run_guard();
        if self.collectors.is_empty() {
            return Err(telemetry.no_sinks());
        }

        let input = InputEnd::default();
        let records =
            transformed_records(&self.source, &self.transform, shutdown, &telemetry, &input);
        tokio::pin!(records);
        let mut commits = CommitState::new(self.strategy.commit_policy);
        let capacity = self.strategy.policy.size().get();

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

            let mut collections = begin_collections(&self.collectors, &telemetry)
                .await
                .map_err(PipelineError::Sinks)?;
            let deadline = self
                .strategy
                .policy
                .timeout()
                .map(|timeout| tokio::time::Instant::now() + timeout);
            let mut count = 0;
            let mut ended = false;
            loop {
                if let Some(record) = current.take() {
                    let record = Arc::new(record);
                    commits.track(record.position());
                    let inputs = (0..collections.len())
                        .map(|_| Arc::clone(&record))
                        .collect();
                    push_all(&mut collections, inputs, &telemetry)
                        .await
                        .map_err(PipelineError::Sinks)?;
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
            finish_collections(collections, &telemetry)
                .await
                .map_err(PipelineError::Sinks)?;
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
