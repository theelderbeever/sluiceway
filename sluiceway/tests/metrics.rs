//! Metric names and labels are a public contract: every runner must report them the same way.

#![cfg(feature = "metrics")]
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::{future::Future, time::Duration};

use futures_core::Stream;
use futures_util::{StreamExt, stream};
use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use sluiceway::{
    AfterRecords, Batch, BatchPolicy, BoxedCollector, BoxedSink, Checkpoint, CollectPolicy,
    Collection, Collector, CommitAction, CommitEach, CommitPolicy, Pipeline, Record, SharedBatch,
    SharedRecord, Sink, Source,
};
use thiserror::Error;

#[derive(Debug, Clone, Error)]
#[error("test failure")]
struct TestError;

struct Last;

impl Checkpoint<u64> for Last {
    fn start_epoch(_position: &u64) -> Self {
        Self
    }

    fn include_position(&mut self, _position: &u64) {}
}

/// One step of a scripted source stream.
#[derive(Clone)]
enum Step {
    Item(Result<u64, TestError>),
    Sleep(Duration),
    /// Never yield again, so only `run_until`'s shutdown can end the run.
    Hang,
}

use Step::{Hang, Item, Sleep};

fn items(values: &[u64]) -> Vec<Step> {
    values.iter().map(|value| Item(Ok(*value))).collect()
}

struct Scripted {
    steps: Vec<Step>,
    fail_commit: bool,
}

impl Source for Scripted {
    type Payload = u64;
    type Position = u64;
    type Checkpoint = Last;
    type Error = TestError;

    fn stream(
        &self,
    ) -> impl Stream<Item = Result<Record<Self::Payload, Self::Position>, Self::Error>> + Send + '_
    {
        stream::iter(self.steps.clone()).filter_map(|step| async move {
            match step {
                Item(item) => Some(item.map(|value| Record::new(value, value))),
                Sleep(duration) => {
                    tokio::time::sleep(duration).await;
                    None
                }
                Hang => std::future::pending().await,
            }
        })
    }

    async fn commit(&self, _checkpoint: Self::Checkpoint) -> Result<(), Self::Error> {
        if self.fail_commit {
            Err(TestError)
        } else {
            Ok(())
        }
    }
}

struct AcceptAll;

impl<Input: Send> Sink<Input> for AcceptAll {
    type Error = TestError;

    async fn deliver(&self, _input: Input) -> Result<(), Self::Error> {
        Ok(())
    }
}

impl<Input: Send> Collector<Input> for AcceptAll {
    type Session = AcceptAll;
    type Error = TestError;

    async fn begin(&self) -> Result<Self::Session, Self::Error> {
        Ok(AcceptAll)
    }
}

impl<Input: Send> Collection<Input> for AcceptAll {
    type Error = TestError;

    async fn push(&mut self, _input: Input) -> Result<(), Self::Error> {
        Ok(())
    }

    async fn finish(self) -> Result<(), Self::Error> {
        Ok(())
    }
}

/// A commit policy whose deadline fires repeatedly without ever committing.
#[derive(Default)]
struct IdleDeadlines {
    deadline: Option<tokio::time::Instant>,
}

impl CommitPolicy<u64> for IdleDeadlines {
    fn on_acknowledged(&mut self, _records: usize) -> CommitAction {
        self.deadline = Some(tokio::time::Instant::now() + Duration::from_millis(10));
        CommitAction::Continue
    }

    fn deadline(&self) -> Option<tokio::time::Instant> {
        self.deadline
    }

    fn on_timeout(&mut self) -> CommitAction {
        self.deadline = Some(tokio::time::Instant::now() + Duration::from_millis(10));
        CommitAction::Continue
    }

    fn on_committed(&mut self) {
        self.deadline = None;
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Runner {
    LinearEach,
    LinearBatched,
    LinearCollected,
    ClonedEach,
    ClonedBatched,
    ClonedCollected,
    SharedEach,
    SharedBatched,
    SharedCollected,
}

use Runner::*;

const RUNNERS: [Runner; 9] = [
    LinearEach,
    LinearBatched,
    LinearCollected,
    ClonedEach,
    ClonedBatched,
    ClonedCollected,
    SharedEach,
    SharedBatched,
    SharedCollected,
];

/// Runners that group records into batches or collections.
const GROUPING_RUNNERS: [Runner; 6] = [
    LinearBatched,
    LinearCollected,
    ClonedBatched,
    ClonedCollected,
    SharedBatched,
    SharedCollected,
];

impl Runner {
    fn topology(self) -> &'static str {
        match self {
            LinearEach | LinearBatched | LinearCollected => "linear",
            ClonedEach | ClonedBatched | ClonedCollected => "fanout_cloned",
            SharedEach | SharedBatched | SharedCollected => "fanout_shared",
        }
    }

    /// Sinks receiving each delivery unit.
    fn branches(self) -> u64 {
        if self.topology() == "linear" { 1 } else { 2 }
    }
}

struct Run {
    steps: Vec<Step>,
    fail_commit: bool,
    size: usize,
    timeout: Duration,
    /// Collect on size alone, leaving the collection timeout unset.
    count_only_collect: bool,
    shutdown_after: Option<Duration>,
}

impl Run {
    fn new(steps: Vec<Step>) -> Self {
        Self {
            steps,
            fail_commit: false,
            size: 2,
            timeout: Duration::from_secs(3600),
            count_only_collect: false,
            shutdown_after: None,
        }
    }
}

/// A transform that fails for the value zero.
fn transform() -> impl Fn(&u64, u64) -> std::future::Ready<Result<u64, TestError>> + Send + Sync {
    |_position, value| {
        std::future::ready(if value == 0 {
            Err(TestError)
        } else {
            Ok(value)
        })
    }
}

async fn execute<C>(
    runner: Runner,
    run: &Run,
    policy: C,
    shutdown: impl Future<Output = ()> + Send,
) -> bool
where
    C: CommitPolicy<u64> + 'static,
{
    let pipeline = Pipeline::source(Scripted {
        steps: run.steps.clone(),
        fail_commit: run.fail_commit,
    })
    .transform(transform());
    let batch = BatchPolicy::try_new(run.size, run.timeout).unwrap();
    let collect =
        CollectPolicy::try_new(run.size, (!run.count_only_collect).then_some(run.timeout)).unwrap();
    match runner {
        LinearEach => pipeline
            .sink(AcceptAll)
            .each()
            .commit_policy(policy)
            .run_until(shutdown)
            .await
            .is_ok(),
        LinearBatched => pipeline
            .sink(AcceptAll)
            .batched(batch)
            .commit_policy(policy)
            .run_until(shutdown)
            .await
            .is_ok(),
        LinearCollected => pipeline
            .sink(AcceptAll)
            .collect(collect)
            .commit_policy(policy)
            .run_until(shutdown)
            .await
            .is_ok(),
        ClonedEach => pipeline
            .fanout()
            .cloned()
            .sinks([
                BoxedSink::<Record<u64, u64>>::new(AcceptAll),
                BoxedSink::new(AcceptAll),
            ])
            .each()
            .commit_policy(policy)
            .run_until(shutdown)
            .await
            .is_ok(),
        ClonedBatched => pipeline
            .fanout()
            .cloned()
            .sinks([
                BoxedSink::<Batch<u64, u64>>::new(AcceptAll),
                BoxedSink::new(AcceptAll),
            ])
            .batched(batch)
            .commit_policy(policy)
            .run_until(shutdown)
            .await
            .is_ok(),
        ClonedCollected => pipeline
            .fanout()
            .cloned()
            .collectors([
                BoxedCollector::<Record<u64, u64>>::new(AcceptAll),
                BoxedCollector::new(AcceptAll),
            ])
            .collect(collect)
            .commit_policy(policy)
            .run_until(shutdown)
            .await
            .is_ok(),
        SharedEach => pipeline
            .fanout()
            .shared()
            .sinks([
                BoxedSink::<SharedRecord<u64, u64>>::new(AcceptAll),
                BoxedSink::new(AcceptAll),
            ])
            .each()
            .commit_policy(policy)
            .run_until(shutdown)
            .await
            .is_ok(),
        SharedBatched => pipeline
            .fanout()
            .shared()
            .sinks([
                BoxedSink::<SharedBatch<u64, u64>>::new(AcceptAll),
                BoxedSink::new(AcceptAll),
            ])
            .batched(batch)
            .commit_policy(policy)
            .run_until(shutdown)
            .await
            .is_ok(),
        SharedCollected => pipeline
            .fanout()
            .shared()
            .collectors([
                BoxedCollector::<SharedRecord<u64, u64>>::new(AcceptAll),
                BoxedCollector::new(AcceptAll),
            ])
            .collect(collect)
            .commit_policy(policy)
            .run_until(shutdown)
            .await
            .is_ok(),
    }
}

/// A recorded metric's name, labels, and value.
type Metric = (String, Vec<(String, String)>, DebugValue);

/// Metrics recorded by one pipeline run.
struct Recorded {
    succeeded: bool,
    metrics: Vec<Metric>,
}

impl Recorded {
    fn values<'a>(
        &'a self,
        name: &'a str,
        labels: &'a [(&str, &str)],
    ) -> impl Iterator<Item = &'a DebugValue> + 'a {
        self.metrics
            .iter()
            .filter(move |(metric, metric_labels, _)| {
                metric == name
                    && labels.iter().all(|(key, value)| {
                        metric_labels
                            .iter()
                            .any(|(label, actual)| label == key && actual == value)
                    })
            })
            .map(|(_, _, value)| value)
    }

    fn counter(&self, name: &str, labels: &[(&str, &str)]) -> u64 {
        self.values(name, labels)
            .map(|value| match value {
                DebugValue::Counter(count) => *count,
                other => panic!("{name} is not a counter: {other:?}"),
            })
            .sum()
    }

    fn samples(&self, name: &str, labels: &[(&str, &str)]) -> u64 {
        self.values(name, labels)
            .map(|value| match value {
                DebugValue::Histogram(samples) => samples.len() as u64,
                other => panic!("{name} is not a histogram: {other:?}"),
            })
            .sum()
    }

    fn stage_samples(&self, stage: &str) -> u64 {
        self.samples("sluiceway_stage_duration_seconds", &[("stage", stage)])
    }

    fn errors(&self, stage: &str) -> u64 {
        self.counter("sluiceway_errors_total", &[("stage", stage)])
    }

    fn commits(&self, status: &str) -> u64 {
        self.counter("sluiceway_commits_total", &[("status", status)])
    }

    fn deliveries(&self, status: &str) -> u64 {
        self.counter("sluiceway_sink_deliveries_total", &[("status", status)])
    }

    fn batches(&self, reason: &str) -> u64 {
        self.counter("sluiceway_batches_total", &[("reason", reason)])
    }
}

fn record_with<C>(runner: Runner, run: &Run, policy: C) -> Recorded
where
    C: CommitPolicy<u64> + 'static,
{
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let succeeded = metrics::with_local_recorder(&recorder, || {
        // Paused time auto-advances when idle, so timeouts are deterministic and instant.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        runtime.block_on(async {
            let shutdown_after = run.shutdown_after;
            let shutdown = async move {
                match shutdown_after {
                    Some(delay) => tokio::time::sleep(delay).await,
                    None => std::future::pending().await,
                }
            };
            execute(runner, run, policy, shutdown).await
        })
    });

    let metrics = snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .map(|(key, _, _, value)| {
            let key = key.key();
            let labels = key
                .labels()
                .map(|label| (label.key().to_owned(), label.value().to_owned()))
                .collect::<Vec<_>>();
            (key.name().to_owned(), labels, value)
        })
        .collect::<Vec<_>>();
    let recorded = Recorded { succeeded, metrics };
    for (name, labels, _) in &recorded.metrics {
        assert!(
            labels
                .iter()
                .any(|(key, value)| key == "topology" && value == runner.topology()),
            "{runner:?}: {name} has the wrong topology label: {labels:?}"
        );
    }
    recorded
}

fn record(runner: Runner, run: &Run) -> Recorded {
    record_with(runner, run, CommitEach)
}

#[test]
fn every_runner_counts_source_errors() {
    for runner in RUNNERS {
        let recorded = record(runner, &Run::new(vec![Item(Ok(1)), Item(Err(TestError))]));
        assert!(!recorded.succeeded, "{runner:?}");
        assert_eq!(recorded.errors("source"), 1, "{runner:?}");
    }
}

#[test]
fn every_runner_counts_transform_errors_and_times_transforms() {
    for runner in RUNNERS {
        let recorded = record(runner, &Run::new(items(&[1, 0])));
        assert!(!recorded.succeeded, "{runner:?}");
        assert_eq!(recorded.errors("transform"), 1, "{runner:?}");
        assert_eq!(recorded.stage_samples("transform"), 2, "{runner:?}");
        assert_eq!(
            recorded.counter("sluiceway_records_total", &[]),
            1,
            "{runner:?}"
        );
    }
}

#[test]
fn every_runner_times_each_sink_delivery_and_commit() {
    for runner in RUNNERS {
        let recorded = record(runner, &Run::new(items(&[1, 2, 3])));
        assert!(recorded.succeeded, "{runner:?}");
        let units = if matches!(runner, LinearEach | ClonedEach | SharedEach) {
            3
        } else {
            2
        };
        let deliveries = units * runner.branches();
        assert_eq!(recorded.deliveries("success"), deliveries, "{runner:?}");
        assert_eq!(recorded.stage_samples("sink"), deliveries, "{runner:?}");
        assert_eq!(recorded.commits("success"), units, "{runner:?}");
        assert_eq!(recorded.stage_samples("commit"), units, "{runner:?}");
        assert_eq!(
            recorded.counter("sluiceway_records_total", &[]),
            3,
            "{runner:?}"
        );
    }
}

#[test]
fn every_runner_counts_commit_failures() {
    for runner in RUNNERS {
        let run = Run {
            fail_commit: true,
            ..Run::new(items(&[1]))
        };
        let recorded = record(runner, &run);
        assert!(!recorded.succeeded, "{runner:?}");
        assert_eq!(recorded.commits("error"), 1, "{runner:?}");
        assert_eq!(recorded.commits("success"), 0, "{runner:?}");
        assert_eq!(recorded.errors("commit"), 1, "{runner:?}");
    }
}

#[test]
fn commits_with_nothing_eligible_are_not_recorded() {
    for runner in RUNNERS {
        // The policy's deadline fires repeatedly during the pause but never commits; only the
        // final commit at EOF persists progress.
        let run = Run::new(vec![
            Item(Ok(1)),
            Item(Ok(2)),
            Sleep(Duration::from_millis(100)),
            Item(Ok(3)),
        ]);
        let recorded = record_with(runner, &run, IdleDeadlines::default());
        assert!(recorded.succeeded, "{runner:?}");
        assert_eq!(recorded.commits("success"), 1, "{runner:?}");
        assert_eq!(recorded.stage_samples("commit"), 1, "{runner:?}");
    }
}

#[test]
fn commit_count_policies_record_only_real_commits() {
    for runner in RUNNERS {
        let recorded = record_with(
            runner,
            &Run::new(items(&[1, 2, 3, 4])),
            AfterRecords::try_new(4).unwrap(),
        );
        assert!(recorded.succeeded, "{runner:?}");
        assert_eq!(recorded.commits("success"), 1, "{runner:?}");
    }
}

#[test]
fn flushes_are_labelled_full_or_eof_at_source_end() {
    for runner in GROUPING_RUNNERS {
        let recorded = record(runner, &Run::new(items(&[1, 2, 3])));
        assert!(recorded.succeeded, "{runner:?}");
        assert_eq!(recorded.batches("full"), 1, "{runner:?}");
        assert_eq!(recorded.batches("eof"), 1, "{runner:?}");
        assert_eq!(recorded.batches("timeout"), 0, "{runner:?}");
    }
}

#[test]
fn flushes_are_labelled_shutdown_after_run_until_cutoff() {
    for runner in GROUPING_RUNNERS {
        let run = Run {
            shutdown_after: Some(Duration::from_millis(50)),
            ..Run::new(vec![Item(Ok(1)), Item(Ok(2)), Item(Ok(3)), Hang])
        };
        let recorded = record(runner, &run);
        assert!(recorded.succeeded, "{runner:?}");
        assert_eq!(recorded.batches("full"), 1, "{runner:?}");
        assert_eq!(recorded.batches("shutdown"), 1, "{runner:?}");
        assert_eq!(recorded.batches("eof"), 0, "{runner:?}");
    }
}

#[test]
fn partial_flushes_before_the_source_ends_are_labelled_timeout() {
    for runner in GROUPING_RUNNERS {
        let run = Run {
            timeout: Duration::from_millis(10),
            ..Run::new(vec![
                Item(Ok(1)),
                Sleep(Duration::from_millis(100)),
                Item(Ok(2)),
            ])
        };
        let recorded = record(runner, &run);
        assert!(recorded.succeeded, "{runner:?}");
        assert_eq!(recorded.batches("timeout"), 1, "{runner:?}");
        assert_eq!(recorded.batches("eof"), 1, "{runner:?}");
    }
}

#[test]
fn count_only_collections_wait_through_idle_input_for_a_full_collection() {
    for runner in [LinearCollected, ClonedCollected, SharedCollected] {
        let run = Run {
            timeout: Duration::from_millis(10),
            count_only_collect: true,
            ..Run::new(vec![
                Item(Ok(1)),
                Sleep(Duration::from_secs(24 * 3600)),
                Item(Ok(2)),
            ])
        };
        let recorded = record(runner, &run);
        assert!(recorded.succeeded, "{runner:?}");
        assert_eq!(recorded.batches("full"), 1, "{runner:?}");
        assert_eq!(recorded.batches("timeout"), 0, "{runner:?}");
        assert_eq!(recorded.batches("eof"), 0, "{runner:?}");
    }
}

#[test]
fn empty_fanout_is_counted_as_a_configuration_error() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    metrics::with_local_recorder(&recorder, || {
        runtime.block_on(async {
            let source = || Scripted {
                steps: items(&[1]),
                fail_commit: false,
            };
            let no_sinks: Vec<BoxedSink<SharedRecord<u64, u64>>> = Vec::new();
            let no_collectors: Vec<BoxedCollector<Record<u64, u64>>> = Vec::new();
            assert!(
                Pipeline::source(source())
                    .transform(transform())
                    .fanout()
                    .shared()
                    .sinks(no_sinks)
                    .each()
                    .run()
                    .await
                    .is_err()
            );
            assert!(
                Pipeline::source(source())
                    .transform(transform())
                    .fanout()
                    .cloned()
                    .collectors(no_collectors)
                    .collect(CollectPolicy::try_new(1, Some(Duration::from_secs(1))).unwrap())
                    .run()
                    .await
                    .is_err()
            );
        });
    });
    let configuration_errors = snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .filter(|(key, _, _, _)| {
            key.key().name() == "sluiceway_errors_total"
                && key
                    .key()
                    .labels()
                    .any(|label| label.key() == "stage" && label.value() == "configuration")
        })
        .map(|(_, _, _, value)| match value {
            DebugValue::Counter(count) => count,
            other => panic!("not a counter: {other:?}"),
        })
        .sum::<u64>();
    assert_eq!(configuration_errors, 2);
}
