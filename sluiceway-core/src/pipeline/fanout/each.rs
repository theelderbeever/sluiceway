use std::{future::Future, sync::Arc};

use futures_util::StreamExt;

use crate::{Cloned, ErasedError, PipelineError, Record, Shared, SharedRecord, Source, Transform};

use super::FanoutPipeline;
use crate::pipeline::{
    CommitPolicy, Each,
    policy::CommitState,
    runner::{
        Deadline, Deliveries, InputEnd, RunTelemetry, commit, next_or_commit_deadline,
        transformed_records,
    },
};

impl<So, Tr, C> FanoutPipeline<So, Tr, Cloned, Record<Tr::Out, So::Position>, Each<C>>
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
        let Some((last_sink, preceding_sinks)) = self.sinks.split_last() else {
            return Err(telemetry.no_sinks());
        };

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

            let mut deliveries = Deliveries::new(&telemetry);
            for sink in preceding_sinks {
                let sink = sink.clone();
                let record = record.clone();
                deliveries.spawn(async move { sink.deliver(record).await });
            }
            let sink = last_sink.clone();
            deliveries.spawn(async move { sink.deliver(record).await });
            deliveries.join().await.map_err(PipelineError::Sinks)?;

            commits.acknowledge_delivery(1);
            commit(&mut commits, &self.source, &telemetry).await?;
        }

        commits.finish();
        commit(&mut commits, &self.source, &telemetry).await
    }
}

impl<So, Tr, C> FanoutPipeline<So, Tr, Shared, SharedRecord<Tr::Out, So::Position>, Each<C>>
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
        if self.sinks.is_empty() {
            return Err(telemetry.no_sinks());
        }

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
            let record = Arc::new(record?);
            commits.track(record.position());

            let mut deliveries = Deliveries::new(&telemetry);
            for sink in &self.sinks {
                let sink = sink.clone();
                let record = Arc::clone(&record);
                deliveries.spawn(async move { sink.deliver(record).await });
            }
            deliveries.join().await.map_err(PipelineError::Sinks)?;

            commits.acknowledge_delivery(1);
            commit(&mut commits, &self.source, &telemetry).await?;
        }

        commits.finish();
        commit(&mut commits, &self.source, &telemetry).await
    }
}
