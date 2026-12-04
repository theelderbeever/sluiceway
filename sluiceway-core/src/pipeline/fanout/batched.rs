use std::{future::Future, sync::Arc};

use crate::{Batch, Cloned, ErasedError, PipelineError, Shared, SharedBatch, Source, Transform};

use super::FanoutPipeline;
use crate::pipeline::{
    Batched, CommitPolicy,
    policy::CommitState,
    runner::{Deliveries, InputEnd, RunTelemetry, batches, commit, transformed_records},
};

impl<So, Tr, C> FanoutPipeline<So, Tr, Cloned, Batch<Tr::Out, So::Position>, Batched<C>>
where
    So: Source,
    Tr: Transform<So::Payload, So::Position>,
    Tr::Out: Clone + Send + 'static,
    So::Position: Clone,
    C: CommitPolicy<So::Position>,
{
    const TOPOLOGY: &str = "fanout_cloned";
    /// Run until the source stream reaches its natural end.
    pub async fn run(self) -> Result<(), PipelineError<So::Error, Tr::Error, ErasedError>> {
        self.run_until(std::future::pending()).await
    }

    /// Run until the source ends or `shutdown` requests an immediate source-polling cutoff.
    pub async fn run_until(
        self,
        shutdown: impl Future<Output = ()> + Send,
    ) -> Result<(), PipelineError<So::Error, Tr::Error, ErasedError>> {
        let telemetry = RunTelemetry::new(Self::TOPOLOGY, self.id.as_ref());
        let _run = telemetry.run_guard();
        let Some((last_sink, preceding_sinks)) = self.sinks.split_last() else {
            return Err(telemetry.no_sinks());
        };

        let input = InputEnd::default();
        let records =
            transformed_records(&self.source, &self.transform, shutdown, &telemetry, &input);
        let batch_policy = self.strategy.policy;
        let batches = batches(records, batch_policy, &input);
        let commits = tokio::sync::Mutex::new(CommitState::new(self.strategy.commit_policy));
        let (source, telemetry, commits) = (&self.source, &telemetry, &commits);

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

                    let mut deliveries = Deliveries::new(telemetry);
                    for sink in preceding_sinks {
                        let sink = sink.clone();
                        let batch = batch.clone();
                        deliveries.spawn(async move { sink.deliver(batch).await });
                    }
                    let sink = last_sink.clone();
                    deliveries.spawn(async move { sink.deliver(batch).await });
                    deliveries.join().await.map_err(PipelineError::Sinks)?;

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

impl<So, Tr, C> FanoutPipeline<So, Tr, Shared, SharedBatch<Tr::Out, So::Position>, Batched<C>>
where
    So: Source,
    Tr: Transform<So::Payload, So::Position>,
    Tr::Out: Send + Sync + 'static,
    C: CommitPolicy<So::Position>,
{
    const TOPOLOGY: &str = "fanout_shared";
    /// Run until the source stream reaches its natural end.
    pub async fn run(self) -> Result<(), PipelineError<So::Error, Tr::Error, ErasedError>> {
        self.run_until(std::future::pending()).await
    }

    /// Run until the source ends or `shutdown` requests an immediate source-polling cutoff.
    pub async fn run_until(
        self,
        shutdown: impl Future<Output = ()> + Send,
    ) -> Result<(), PipelineError<So::Error, Tr::Error, ErasedError>> {
        let telemetry = RunTelemetry::new(Self::TOPOLOGY, self.id.as_ref());
        let _run = telemetry.run_guard();
        if self.sinks.is_empty() {
            return Err(telemetry.no_sinks());
        }

        let input = InputEnd::default();
        let records =
            transformed_records(&self.source, &self.transform, shutdown, &telemetry, &input);
        let batch_policy = self.strategy.policy;
        let batches = batches(records, batch_policy, &input);
        let commits = tokio::sync::Mutex::new(CommitState::new(self.strategy.commit_policy));
        let (source, sinks, telemetry, commits) = (&self.source, &self.sinks, &telemetry, &commits);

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

                    let batch: SharedBatch<Tr::Out, So::Position> = Arc::new(batch);
                    let mut deliveries = Deliveries::new(telemetry);
                    for sink in sinks {
                        let sink = sink.clone();
                        let batch = Arc::clone(&batch);
                        deliveries.spawn(async move { sink.deliver(batch).await });
                    }
                    deliveries.join().await.map_err(PipelineError::Sinks)?;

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
