#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::{
    cell::Cell,
    convert::Infallible,
    num::NonZeroUsize,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use futures_core::Stream;
use futures_util::{StreamExt, stream};
use sluiceway::{
    AfterRecords, AfterRecordsOrTimeout, Batch, BatchPolicy, BoxedSink, Checkpoint,
    CheckpointEpochTransition, CheckpointStore, CollectPolicy, Collection, Collector, CommitAction,
    CommitPolicy, DeliveryFailure, Identity, NoCheckpoint, Pipeline, PipelineError, PipelineId,
    PositionAction, Record, SharedBatch, Sink, Source, Transformer,
};

#[derive(Debug, Clone, PartialEq, Eq)]
struct Cursor {
    partition: &'static str,
    offset: u64,
}

impl Cursor {
    fn at(offset: u64) -> Self {
        Self {
            partition: "test",
            offset,
        }
    }
}

impl Checkpoint<Cursor> for Cursor {
    fn start_epoch(position: &Cursor) -> Self {
        position.clone()
    }

    fn include_position(&mut self, position: &Cursor) {
        *self = position.clone();
    }
}

struct Numbers {
    values: Vec<u64>,
    committed: Arc<Mutex<Vec<Cursor>>>,
}

impl Source for Numbers {
    type Payload = u64;
    type Position = Cursor;
    type Checkpoint = Cursor;
    type Error = Infallible;

    fn stream(
        &self,
    ) -> impl Stream<Item = Result<Record<Self::Payload, Self::Position>, Self::Error>> + Send + '_
    {
        stream::iter(
            self.values
                .clone()
                .into_iter()
                .enumerate()
                .map(|(offset, payload)| Ok(Record::new(Cursor::at(offset as u64), payload))),
        )
    }

    async fn commit(&self, checkpoint: Self::Checkpoint) -> Result<(), Self::Error> {
        self.committed.lock().unwrap().push(checkpoint);
        Ok(())
    }
}

fn source(values: impl Into<Vec<u64>>) -> (Numbers, Arc<Mutex<Vec<Cursor>>>) {
    let committed = Arc::new(Mutex::new(Vec::new()));
    (
        Numbers {
            values: values.into(),
            committed: Arc::clone(&committed),
        },
        committed,
    )
}

#[derive(Debug, thiserror::Error)]
#[error("test sink failed")]
struct TestSinkError;

#[derive(Clone, Copy)]
enum Ack {
    Exact,
    Fail,
}

struct LinearCollector<T> {
    records: LinearRecords<T>,
    ack: Ack,
}

type LinearRecords<T> = Arc<Mutex<Vec<T>>>;

impl<T: Send> Sink<Batch<T, Cursor>> for LinearCollector<T> {
    type Error = TestSinkError;

    async fn deliver(&self, batch: Batch<T, Cursor>) -> Result<(), Self::Error> {
        self.records
            .lock()
            .unwrap()
            .extend(batch.into_iter().map(|record| record.payload));
        acknowledge(self.ack)
    }
}

fn linear_collector<T>(ack: Ack) -> (LinearCollector<T>, LinearRecords<T>) {
    let records = Arc::new(Mutex::new(Vec::new()));
    (
        LinearCollector {
            records: Arc::clone(&records),
            ack,
        },
        records,
    )
}

type SharedBatches<T> = Arc<Mutex<Vec<SharedBatch<T, Cursor>>>>;

struct SharedCollector<T> {
    batches: SharedBatches<T>,
    ack: Ack,
}

impl<T: Send + Sync + 'static> Sink<SharedBatch<T, Cursor>> for SharedCollector<T> {
    type Error = TestSinkError;

    async fn deliver(&self, batch: SharedBatch<T, Cursor>) -> Result<(), Self::Error> {
        self.batches.lock().unwrap().push(batch);
        acknowledge(self.ack)
    }
}

fn shared_collector<T>(ack: Ack) -> (SharedCollector<T>, SharedBatches<T>) {
    let batches = Arc::new(Mutex::new(Vec::new()));
    (
        SharedCollector {
            batches: Arc::clone(&batches),
            ack,
        },
        batches,
    )
}

fn acknowledge(ack: Ack) -> Result<(), TestSinkError> {
    match ack {
        Ack::Exact => Ok(()),
        Ack::Fail => Err(TestSinkError),
    }
}

#[derive(Clone)]
struct RecordCollector {
    records: Arc<Mutex<Vec<u64>>>,
}

impl Sink<Record<u64, Cursor>> for RecordCollector {
    type Error = Infallible;

    async fn deliver(&self, record: Record<u64, Cursor>) -> Result<(), Self::Error> {
        self.records.lock().unwrap().push(record.payload);
        Ok(())
    }
}

#[derive(Clone)]
struct VecCollector {
    collections: Arc<Mutex<Vec<Vec<u64>>>>,
}

struct VecSession {
    records: Vec<u64>,
    collections: Arc<Mutex<Vec<Vec<u64>>>>,
}

impl Collector<Record<u64, Cursor>> for VecCollector {
    type Session = VecSession;
    type Error = Infallible;

    async fn begin(&self) -> Result<Self::Session, Self::Error> {
        Ok(VecSession {
            records: Vec::new(),
            collections: Arc::clone(&self.collections),
        })
    }
}

impl Collection<Record<u64, Cursor>> for VecSession {
    type Error = Infallible;

    async fn push(&mut self, record: Record<u64, Cursor>) -> Result<(), Self::Error> {
        self.records.push(record.payload);
        Ok(())
    }

    async fn finish(self) -> Result<(), Self::Error> {
        self.collections.lock().unwrap().push(self.records);
        Ok(())
    }
}

impl Collector<Record<Cell<u64>, Cursor>> for VecCollector {
    type Session = VecSession;
    type Error = Infallible;

    async fn begin(&self) -> Result<Self::Session, Self::Error> {
        Ok(VecSession {
            records: Vec::new(),
            collections: Arc::clone(&self.collections),
        })
    }
}

impl Collection<Record<Cell<u64>, Cursor>> for VecSession {
    type Error = Infallible;

    async fn push(&mut self, record: Record<Cell<u64>, Cursor>) -> Result<(), Self::Error> {
        self.records.push(record.payload.get());
        Ok(())
    }

    async fn finish(self) -> Result<(), Self::Error> {
        self.collections.lock().unwrap().push(self.records);
        Ok(())
    }
}

impl Collector<Arc<Record<u64, Cursor>>> for VecCollector {
    type Session = VecSession;
    type Error = Infallible;

    async fn begin(&self) -> Result<Self::Session, Self::Error> {
        Ok(VecSession {
            records: Vec::new(),
            collections: Arc::clone(&self.collections),
        })
    }
}

impl Collection<Arc<Record<u64, Cursor>>> for VecSession {
    type Error = Infallible;

    async fn push(&mut self, record: Arc<Record<u64, Cursor>>) -> Result<(), Self::Error> {
        self.records.push(record.payload);
        Ok(())
    }

    async fn finish(self) -> Result<(), Self::Error> {
        self.collections.lock().unwrap().push(self.records);
        Ok(())
    }
}

#[derive(Clone)]
struct SharedRecordCollector(Arc<Mutex<Vec<u64>>>);

impl Sink<Arc<Record<u64, Cursor>>> for SharedRecordCollector {
    type Error = Infallible;

    async fn deliver(&self, record: Arc<Record<u64, Cursor>>) -> Result<(), Self::Error> {
        self.0.lock().unwrap().push(record.payload);
        Ok(())
    }
}

#[tokio::test]
async fn each_delivery_is_independent_from_commit_cadence() {
    let (source, committed) = source(vec![10, 20, 30, 40, 50]);
    let records = Arc::new(Mutex::new(Vec::new()));

    Pipeline::source(source)
        .transform(Identity)
        .sink(RecordCollector {
            records: Arc::clone(&records),
        })
        .each()
        .commit_policy(AfterRecords::try_new(2).unwrap())
        .run()
        .await
        .unwrap();

    assert_eq!(*records.lock().unwrap(), vec![10, 20, 30, 40, 50]);
    assert_eq!(
        *committed.lock().unwrap(),
        vec![Cursor::at(1), Cursor::at(3), Cursor::at(4)]
    );
}

#[tokio::test]
async fn commit_timeout_fires_while_each_sink_waits_for_input() {
    let committed = Arc::new(Mutex::new(Vec::new()));
    let source = OpenSource {
        committed: Arc::clone(&committed),
    };
    let records = Arc::new(Mutex::new(Vec::new()));

    Pipeline::source(source)
        .transform(Identity)
        .sink(RecordCollector { records })
        .each()
        .commit_policy(AfterRecordsOrTimeout::try_new(100, Duration::from_millis(5)).unwrap())
        .run_until(tokio::time::sleep(Duration::from_millis(20)))
        .await
        .unwrap();

    assert_eq!(*committed.lock().unwrap(), vec![Cursor::at(0)]);
}

#[tokio::test]
async fn commit_timeout_fires_while_batch_sink_waits_for_input() {
    let committed = Arc::new(Mutex::new(Vec::new()));
    let source = OpenSource {
        committed: Arc::clone(&committed),
    };
    let (sink, _) = linear_collector(Ack::Exact);

    Pipeline::source(source)
        .transform(Identity)
        .sink(sink)
        .batched(BatchPolicy::try_new(1, Duration::from_secs(1)).unwrap())
        .commit_policy(AfterRecordsOrTimeout::try_new(100, Duration::from_millis(5)).unwrap())
        .run_until(tokio::time::sleep(Duration::from_millis(20)))
        .await
        .unwrap();

    assert_eq!(*committed.lock().unwrap(), vec![Cursor::at(0)]);
}

struct SlowSecondCollector {
    finishes: Arc<AtomicUsize>,
}

struct SlowSecondSession {
    finishes: Arc<AtomicUsize>,
}

impl Collector<Record<u64, Cursor>> for SlowSecondCollector {
    type Session = SlowSecondSession;
    type Error = Infallible;

    async fn begin(&self) -> Result<Self::Session, Self::Error> {
        Ok(SlowSecondSession {
            finishes: Arc::clone(&self.finishes),
        })
    }
}

impl Collection<Record<u64, Cursor>> for SlowSecondSession {
    type Error = Infallible;

    async fn push(&mut self, _record: Record<u64, Cursor>) -> Result<(), Self::Error> {
        Ok(())
    }

    async fn finish(self) -> Result<(), Self::Error> {
        if self.finishes.fetch_add(1, Ordering::SeqCst) == 1 {
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        Ok(())
    }
}

#[tokio::test]
async fn elapsed_commit_deadline_includes_the_in_flight_collection() {
    let (source, committed) = source(vec![1, 2]);

    Pipeline::source(source)
        .transform(Identity)
        .sink(SlowSecondCollector {
            finishes: Arc::new(AtomicUsize::new(0)),
        })
        .collect(CollectPolicy::try_new(1, Some(Duration::from_secs(1))).unwrap())
        .commit_policy(AfterRecordsOrTimeout::try_new(100, Duration::from_millis(5)).unwrap())
        .run()
        .await
        .unwrap();

    assert_eq!(*committed.lock().unwrap(), vec![Cursor::at(1)]);
}

#[tokio::test]
async fn collector_processes_eagerly_and_acknowledges_on_finish() {
    let (source, committed) = source(vec![1, 2, 3, 4, 5]);
    let collections = Arc::new(Mutex::new(Vec::new()));

    Pipeline::source(source)
        .transform(Identity)
        .sink(VecCollector {
            collections: Arc::clone(&collections),
        })
        .collect(CollectPolicy::try_new(2, Some(Duration::from_secs(1))).unwrap())
        .commit_policy(AfterRecords::try_new(3).unwrap())
        .run()
        .await
        .unwrap();

    assert_eq!(
        *collections.lock().unwrap(),
        vec![vec![1, 2], vec![3, 4], vec![5]]
    );
    assert_eq!(
        *committed.lock().unwrap(),
        vec![Cursor::at(3), Cursor::at(4)]
    );
}

#[tokio::test]
async fn shared_fanout_supports_each_delivery() {
    let (source, committed) = source(vec![1, 2, 3]);
    let first = Arc::new(Mutex::new(Vec::new()));
    let second = Arc::new(Mutex::new(Vec::new()));

    Pipeline::source(source)
        .transform(Identity)
        .fanout()
        .shared()
        .sinks([
            SharedRecordCollector(Arc::clone(&first)).into(),
            SharedRecordCollector(Arc::clone(&second)).into(),
        ])
        .each()
        .commit_policy(AfterRecords::try_new(2).unwrap())
        .run()
        .await
        .unwrap();

    assert_eq!(*first.lock().unwrap(), vec![1, 2, 3]);
    assert_eq!(*second.lock().unwrap(), vec![1, 2, 3]);
    assert_eq!(
        *committed.lock().unwrap(),
        vec![Cursor::at(1), Cursor::at(2)]
    );
}

#[tokio::test]
async fn shared_fanout_supports_incremental_collectors() {
    let (source, committed) = source(vec![1, 2, 3]);
    let first = Arc::new(Mutex::new(Vec::new()));
    let second = Arc::new(Mutex::new(Vec::new()));

    Pipeline::source(source)
        .transform(Identity)
        .fanout()
        .shared()
        .collectors([
            VecCollector {
                collections: Arc::clone(&first),
            }
            .into(),
            VecCollector {
                collections: Arc::clone(&second),
            }
            .into(),
        ])
        .collect(CollectPolicy::try_new(2, Some(Duration::from_secs(1))).unwrap())
        .run()
        .await
        .unwrap();

    assert_eq!(*first.lock().unwrap(), vec![vec![1, 2], vec![3]]);
    assert_eq!(*second.lock().unwrap(), vec![vec![1, 2], vec![3]]);
    assert_eq!(
        *committed.lock().unwrap(),
        vec![Cursor::at(1), Cursor::at(2)]
    );
}

struct CountingSink {
    records: Arc<AtomicUsize>,
}

impl Sink<SharedBatch<String, Cursor>> for CountingSink {
    type Error = Infallible;

    async fn deliver(&self, batch: SharedBatch<String, Cursor>) -> Result<(), Self::Error> {
        self.records.fetch_add(batch.len(), Ordering::SeqCst);
        Ok(())
    }
}

struct OwnedCountingSink {
    records: Arc<AtomicUsize>,
}

impl Sink<Batch<String, Cursor>> for OwnedCountingSink {
    type Error = Infallible;

    async fn deliver(&self, batch: Batch<String, Cursor>) -> Result<(), Self::Error> {
        self.records.fetch_add(batch.len(), Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test]
async fn linear_pipeline_moves_owned_transformed_batches_to_one_sink() {
    let (source, committed) = source(vec![2, 30, 400]);
    let (sink, records) = linear_collector(Ack::Exact);

    Pipeline::source(source)
        .id(PipelineId::new("linear-test").unwrap())
        .transform(|_position: &Cursor, number: u64| async move {
            Ok::<_, Infallible>(number.to_string())
        })
        .sink(sink)
        .batched(BatchPolicy::try_new(2, Duration::from_secs(1)).unwrap())
        .run()
        .await
        .unwrap();

    assert_eq!(
        records
            .lock()
            .unwrap()
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        vec!["2", "30", "400"]
    );
    assert_eq!(
        *committed.lock().unwrap(),
        vec![Cursor::at(1), Cursor::at(2)]
    );
}

struct PollCountingSource {
    records: usize,
    polled: Arc<AtomicUsize>,
}

impl Source for PollCountingSource {
    type Payload = u64;
    type Position = Cursor;
    type Checkpoint = Cursor;
    type Error = Infallible;

    fn stream(
        &self,
    ) -> impl Stream<Item = Result<Record<Self::Payload, Self::Position>, Self::Error>> + Send + '_
    {
        let polled = Arc::clone(&self.polled);
        stream::iter(
            (0..self.records)
                .map(|offset| Ok(Record::new(Cursor::at(offset as u64), offset as u64))),
        )
        .inspect(move |_| {
            polled.fetch_add(1, Ordering::SeqCst);
        })
    }

    async fn commit(&self, _checkpoint: Self::Checkpoint) -> Result<(), Self::Error> {
        Ok(())
    }
}

struct BlockingFirstSink {
    deliveries: AtomicUsize,
    started: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
}

impl Sink<Batch<u64, Cursor>> for BlockingFirstSink {
    type Error = Infallible;

    async fn deliver(&self, _batch: Batch<u64, Cursor>) -> Result<(), Self::Error> {
        if self.deliveries.fetch_add(1, Ordering::SeqCst) == 0 {
            self.started.notify_one();
            self.release.notified().await;
        }
        Ok(())
    }
}

#[tokio::test]
async fn prefetch_materializes_the_configured_number_of_batches_during_delivery() {
    let polled = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let pipeline = Pipeline::source(PollCountingSource {
        records: 4,
        polled: Arc::clone(&polled),
    })
    .transform(Identity)
    .sink(BlockingFirstSink {
        deliveries: AtomicUsize::new(0),
        started: Arc::clone(&started),
        release: Arc::clone(&release),
    })
    .batched(
        BatchPolicy::try_new(1, Duration::from_secs(1))
            .unwrap()
            .prefetch(2),
    );
    let running = tokio::spawn(pipeline.run());

    started.notified().await;
    tokio::time::timeout(Duration::from_secs(1), async {
        while polled.load(Ordering::SeqCst) < 3 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("two batches should be prefetched");
    assert_eq!(polled.load(Ordering::SeqCst), 3);

    release.notify_one();
    running.await.unwrap().unwrap();
}

#[tokio::test]
async fn batching_does_not_prefetch_by_default() {
    let polled = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let pipeline = Pipeline::source(PollCountingSource {
        records: 2,
        polled: Arc::clone(&polled),
    })
    .transform(Identity)
    .sink(BlockingFirstSink {
        deliveries: AtomicUsize::new(0),
        started: Arc::clone(&started),
        release: Arc::clone(&release),
    })
    .batched(BatchPolicy::try_new(1, Duration::from_secs(1)).unwrap());
    let running = tokio::spawn(pipeline.run());

    started.notified().await;
    tokio::task::yield_now().await;
    assert_eq!(polled.load(Ordering::SeqCst), 1);

    release.notify_one();
    running.await.unwrap().unwrap();
}

#[tokio::test]
async fn transform_can_use_the_position_retained_for_delivery() {
    let (source, _) = source(vec![40, 40]);
    let (sink, records) = linear_collector(Ack::Exact);

    Pipeline::source(source)
        .transform(|position: &Cursor, number| {
            let offset = position.offset;
            async move { Ok::<_, Infallible>(number + offset) }
        })
        .sink(sink)
        .batched(BatchPolicy::try_new(2, Duration::from_secs(1)).unwrap())
        .run()
        .await
        .unwrap();

    assert_eq!(*records.lock().unwrap(), vec![40, 41]);
}

#[tokio::test]
async fn cloned_fanout_reuses_owned_sinks() {
    let (source, committed) = source(vec![2, 30, 400]);
    let (collector, records) = linear_collector(Ack::Exact);
    let count = Arc::new(AtomicUsize::new(0));
    let counter = OwnedCountingSink {
        records: Arc::clone(&count),
    };

    Pipeline::source(source)
        .transform(|_position: &Cursor, number: u64| async move {
            Ok::<_, Infallible>(number.to_string())
        })
        .fanout()
        .cloned()
        .sinks([collector.into(), counter.into()])
        .batched(
            BatchPolicy::try_new(2, Duration::from_secs(1))
                .unwrap()
                .prefetch(1),
        )
        .run()
        .await
        .unwrap();

    assert_eq!(records.lock().unwrap().len(), 3);
    assert_eq!(count.load(Ordering::SeqCst), 3);
    assert_eq!(
        *committed.lock().unwrap(),
        vec![Cursor::at(1), Cursor::at(2)]
    );
}

#[tokio::test]
async fn cloned_fanout_does_not_require_sync_payloads() {
    let (source, _) = source(vec![7]);
    let (first, first_records) = linear_collector(Ack::Exact);
    let (second, second_records) = linear_collector(Ack::Exact);

    Pipeline::source(source)
        .transform(
            |_position: &Cursor, number| async move { Ok::<_, Infallible>(Cell::new(number)) },
        )
        .fanout()
        .cloned()
        .sinks([first.into(), second.into()])
        .batched(BatchPolicy::try_new(1, Duration::from_secs(1)).unwrap())
        .run()
        .await
        .unwrap();

    assert_eq!(first_records.lock().unwrap()[0].get(), 7);
    assert_eq!(second_records.lock().unwrap()[0].get(), 7);
}

#[tokio::test]
async fn cloned_fanout_collectors_can_be_spawned_with_non_sync_payloads() {
    let (source, _) = source(vec![7, 8]);
    let first = Arc::new(Mutex::new(Vec::new()));
    let second = Arc::new(Mutex::new(Vec::new()));

    let pipeline = Pipeline::source(source)
        .transform(
            |_position: &Cursor, number| async move { Ok::<_, Infallible>(Cell::new(number)) },
        )
        .fanout()
        .cloned()
        .collectors([
            VecCollector {
                collections: Arc::clone(&first),
            }
            .into(),
            VecCollector {
                collections: Arc::clone(&second),
            }
            .into(),
        ])
        .collect(CollectPolicy::try_new(2, Some(Duration::from_secs(1))).unwrap());

    tokio::spawn(pipeline.run()).await.unwrap().unwrap();

    assert_eq!(*first.lock().unwrap(), vec![vec![7, 8]]);
    assert_eq!(*second.lock().unwrap(), vec![vec![7, 8]]);
}

struct NonClone(u64);

#[tokio::test]
async fn shared_fanout_does_not_require_clone_payloads() {
    let (source, _) = source(vec![7]);
    let (first, first_batches) = shared_collector(Ack::Exact);
    let (second, second_batches) = shared_collector(Ack::Exact);

    Pipeline::source(source)
        .transform(
            |_position: &Cursor, number| async move { Ok::<_, Infallible>(NonClone(number)) },
        )
        .fanout()
        .shared()
        .sinks([first.into(), second.into()])
        .batched(BatchPolicy::try_new(1, Duration::from_secs(1)).unwrap())
        .run()
        .await
        .unwrap();

    assert_eq!(first_batches.lock().unwrap()[0][0].payload.0, 7);
    assert_eq!(second_batches.lock().unwrap()[0][0].payload.0, 7);
}

#[tokio::test]
async fn fanout_accepts_heterogeneous_array_and_shares_whole_batches() {
    let (source, committed) = source(vec![2, 30, 400]);
    let transform_calls = Arc::new(AtomicUsize::new(0));
    let transform = {
        let calls = Arc::clone(&transform_calls);
        move |_position: &Cursor, number: u64| {
            calls.fetch_add(1, Ordering::SeqCst);
            async move { Ok::<_, Infallible>(number.to_string()) }
        }
    };
    let (first, first_batches) = shared_collector(Ack::Exact);
    let (second, second_batches) = shared_collector(Ack::Exact);
    let count = Arc::new(AtomicUsize::new(0));
    let counter = CountingSink {
        records: Arc::clone(&count),
    };

    Pipeline::source(source)
        .transform(transform)
        .fanout()
        .shared()
        .sinks([first.into(), second.into(), counter.into()])
        .batched(
            BatchPolicy::try_new(2, Duration::from_secs(1))
                .unwrap()
                .prefetch(1),
        )
        .run_until(std::future::pending())
        .await
        .unwrap();

    assert_eq!(transform_calls.load(Ordering::SeqCst), 3);
    assert_eq!(count.load(Ordering::SeqCst), 3);
    assert_eq!(
        *committed.lock().unwrap(),
        vec![Cursor::at(1), Cursor::at(2)]
    );
    let first = first_batches.lock().unwrap();
    let second = second_batches.lock().unwrap();
    assert_eq!(first.len(), 2);
    assert_eq!(second.len(), 2);
    assert_eq!(first[0].last().unwrap().position(), &Cursor::at(1));
    assert_eq!(first[1].last().unwrap().position(), &Cursor::at(2));
    assert!(Arc::ptr_eq(&first[0], &second[0]));
    assert!(Arc::ptr_eq(&first[1], &second[1]));
}

#[tokio::test]
async fn fanout_accepts_a_dynamically_built_sink_vec() {
    let (source, committed) = source(vec![7]);
    let (first, first_batches) = shared_collector(Ack::Exact);
    let (second, second_batches) = shared_collector(Ack::Exact);
    let mut sinks: Vec<BoxedSink<SharedBatch<u64, Cursor>>> = vec![first.into()];
    sinks.push(second.into());

    Pipeline::source(source)
        .transform(Identity)
        .fanout()
        .shared()
        .sinks(sinks)
        .batched(BatchPolicy::try_new(1, Duration::from_secs(1)).unwrap())
        .run_until(std::future::pending())
        .await
        .unwrap();

    assert_eq!(*committed.lock().unwrap(), vec![Cursor::at(0)]);
    assert!(Arc::ptr_eq(
        &first_batches.lock().unwrap()[0],
        &second_batches.lock().unwrap()[0]
    ));
}

struct StartedSource {
    started: Arc<AtomicBool>,
}

impl Source for StartedSource {
    type Payload = u64;
    type Position = Cursor;
    type Checkpoint = Cursor;
    type Error = Infallible;

    fn stream(
        &self,
    ) -> impl Stream<Item = Result<Record<Self::Payload, Self::Position>, Self::Error>> + Send + '_
    {
        self.started.store(true, Ordering::SeqCst);
        stream::empty()
    }

    async fn commit(&self, _checkpoint: Self::Checkpoint) -> Result<(), Self::Error> {
        Ok(())
    }
}

#[tokio::test]
async fn empty_fanout_fails_before_starting_the_source() {
    let started = Arc::new(AtomicBool::new(false));
    let source = StartedSource {
        started: Arc::clone(&started),
    };
    let sinks: Vec<BoxedSink<SharedBatch<u64, Cursor>>> = Vec::new();

    let result = Pipeline::source(source)
        .transform(Identity)
        .fanout()
        .shared()
        .sinks(sinks)
        .batched(BatchPolicy::try_new(1, Duration::from_secs(1)).unwrap())
        .run_until(std::future::pending())
        .await;

    assert!(matches!(result, Err(PipelineError::NoSinks)));
    assert!(!started.load(Ordering::SeqCst));
}

enum ProbeBehavior {
    Exact,
    Fail,
    Slow(Arc<AtomicBool>),
    Barrier(Arc<tokio::sync::Barrier>),
    Panic,
}

struct ProbeSink {
    behavior: ProbeBehavior,
}

impl Sink<SharedBatch<u64, Cursor>> for ProbeSink {
    type Error = TestSinkError;

    async fn deliver(&self, _batch: SharedBatch<u64, Cursor>) -> Result<(), Self::Error> {
        match &self.behavior {
            ProbeBehavior::Exact => Ok(()),
            ProbeBehavior::Fail => Err(TestSinkError),
            ProbeBehavior::Slow(completed) => {
                tokio::time::sleep(Duration::from_millis(20)).await;
                completed.store(true, Ordering::SeqCst);
                Ok(())
            }
            ProbeBehavior::Barrier(barrier) => {
                barrier.wait().await;
                Ok(())
            }
            ProbeBehavior::Panic => panic!("sink panic"),
        }
    }
}

#[tokio::test]
async fn fanout_sinks_run_concurrently() {
    let (source, committed) = source(vec![7]);
    let barrier = Arc::new(tokio::sync::Barrier::new(3));
    let sink = || ProbeSink {
        behavior: ProbeBehavior::Barrier(Arc::clone(&barrier)),
    };

    tokio::time::timeout(
        Duration::from_secs(1),
        Pipeline::source(source)
            .transform(Identity)
            .fanout()
            .shared()
            .sinks([sink().into(), sink().into(), sink().into()])
            .batched(BatchPolicy::try_new(1, Duration::from_secs(1)).unwrap())
            .run_until(std::future::pending()),
    )
    .await
    .expect("all sinks should reach the barrier")
    .unwrap();

    assert_eq!(*committed.lock().unwrap(), vec![Cursor::at(0)]);
}

#[tokio::test]
async fn fanout_drains_started_sinks_and_reports_failures_without_metadata() {
    let (source, committed) = source(vec![1]);
    let completed = Arc::new(AtomicBool::new(false));
    let slow = ProbeSink {
        behavior: ProbeBehavior::Slow(Arc::clone(&completed)),
    };
    let failed = ProbeSink {
        behavior: ProbeBehavior::Fail,
    };

    let result = Pipeline::source(source)
        .transform(Identity)
        .fanout()
        .shared()
        .sinks([slow.into(), failed.into()])
        .batched(BatchPolicy::try_new(1, Duration::from_secs(1)).unwrap())
        .run_until(std::future::pending())
        .await;

    let failures = match result {
        Err(PipelineError::Sinks(failures)) => failures,
        other => panic!("expected sink failures, got {other:?}"),
    };
    assert_eq!(failures.len(), 1);
    assert!(matches!(failures[0], DeliveryFailure::Sink(_)));
    assert!(completed.load(Ordering::SeqCst));
    assert!(committed.lock().unwrap().is_empty());
}

#[tokio::test]
async fn fanout_sink_panics_are_reported_and_prevent_commit() {
    let (source, committed) = source(vec![1]);
    let panics = ProbeSink {
        behavior: ProbeBehavior::Panic,
    };
    let succeeds = ProbeSink {
        behavior: ProbeBehavior::Exact,
    };

    let result = Pipeline::source(source)
        .transform(Identity)
        .fanout()
        .shared()
        .sinks([panics.into(), succeeds.into()])
        .batched(BatchPolicy::try_new(1, Duration::from_secs(1)).unwrap())
        .run_until(std::future::pending())
        .await;

    let failures = match result {
        Err(PipelineError::Sinks(failures)) => failures,
        other => panic!("expected sink task failure, got {other:?}"),
    };
    assert!(matches!(failures[0], DeliveryFailure::Task(_)));
    assert!(committed.lock().unwrap().is_empty());
}

#[tokio::test]
async fn sink_failure_prevents_commit() {
    let (source, committed) = source(vec![1]);
    let (sink, _) = linear_collector(Ack::Fail);

    let result = Pipeline::source(source)
        .transform(Identity)
        .sink(sink)
        .batched(BatchPolicy::try_new(1, Duration::from_secs(1)).unwrap())
        .run_until(std::future::pending())
        .await;

    assert!(matches!(
        result,
        Err(PipelineError::Sink(DeliveryFailure::Sink(_)))
    ));
    assert!(committed.lock().unwrap().is_empty());
}

#[tokio::test]
async fn no_checkpoint_store_accepts_a_custom_checkpoint_type() {
    let store = Some(NoCheckpoint);
    assert_eq!(
        <Option<NoCheckpoint> as CheckpointStore<Cursor>>::load(&store)
            .await
            .unwrap(),
        None
    );
    <Option<NoCheckpoint> as CheckpointStore<Cursor>>::save(&store, &Cursor::at(4))
        .await
        .unwrap();
}

#[test]
fn collection_and_commit_policies_reject_zero_bounds() {
    assert!(matches!(
        BatchPolicy::try_new(0, Duration::from_secs(1)),
        Err(sluiceway::BatchConfigError::ZeroSize)
    ));
    assert!(matches!(
        BatchPolicy::try_new(1, Duration::ZERO),
        Err(sluiceway::BatchConfigError::ZeroTimeout)
    ));
    assert!(matches!(
        CollectPolicy::try_new(0, Some(Duration::from_secs(1))),
        Err(sluiceway::CollectConfigError::ZeroSize)
    ));
    assert!(matches!(
        CollectPolicy::try_new(1, Some(Duration::ZERO)),
        Err(sluiceway::CollectConfigError::ZeroTimeout)
    ));
    assert!(CollectPolicy::try_new(1, None).is_ok());
    assert!(matches!(
        AfterRecords::try_new(0),
        Err(sluiceway::CommitConfigError::ZeroRecords)
    ));
    assert!(matches!(
        AfterRecordsOrTimeout::try_new(1, Duration::ZERO),
        Err(sluiceway::CommitConfigError::ZeroTimeout)
    ));
}

#[derive(Debug, thiserror::Error)]
#[error("source failed")]
struct SourceFailure;

struct FallibleSource {
    fail_stream: bool,
    committed: Arc<AtomicBool>,
}

impl Source for FallibleSource {
    type Payload = u64;
    type Position = Cursor;
    type Checkpoint = Cursor;
    type Error = SourceFailure;

    fn stream(
        &self,
    ) -> impl Stream<Item = Result<Record<Self::Payload, Self::Position>, Self::Error>> + Send + '_
    {
        stream::iter(if self.fail_stream {
            vec![Err(SourceFailure)]
        } else {
            vec![Ok(Record::new(Cursor::at(0), 1))]
        })
    }

    async fn commit(&self, _checkpoint: Self::Checkpoint) -> Result<(), Self::Error> {
        self.committed.store(true, Ordering::SeqCst);
        Err(SourceFailure)
    }
}

#[derive(Debug, thiserror::Error)]
#[error("transform failed")]
struct TransformFailure;

#[tokio::test]
async fn source_transform_and_commit_errors_retain_their_stage() {
    let (sink, _) = linear_collector::<u64>(Ack::Exact);
    let failing_source = FallibleSource {
        fail_stream: true,
        committed: Arc::new(AtomicBool::new(false)),
    };
    let source_result = Pipeline::source(failing_source)
        .transform(Identity)
        .sink(sink)
        .batched(BatchPolicy::try_new(1, Duration::from_secs(1)).unwrap())
        .run_until(std::future::pending())
        .await;
    assert!(matches!(source_result, Err(PipelineError::Source(_))));

    let (source, _) = source(vec![1]);
    let (sink, _) = linear_collector::<u64>(Ack::Exact);
    let transform_result = Pipeline::source(source)
        .transform(|_position: &Cursor, _: u64| async move { Err::<u64, _>(TransformFailure) })
        .sink(sink)
        .batched(BatchPolicy::try_new(1, Duration::from_secs(1)).unwrap())
        .run_until(std::future::pending())
        .await;
    assert!(matches!(
        transform_result,
        Err(PipelineError::Transform(TransformFailure))
    ));

    let committed = Arc::new(AtomicBool::new(false));
    let source = FallibleSource {
        fail_stream: false,
        committed: Arc::clone(&committed),
    };
    let (sink, _) = linear_collector::<u64>(Ack::Exact);
    let commit_result = Pipeline::source(source)
        .transform(Identity)
        .sink(sink)
        .batched(BatchPolicy::try_new(1, Duration::from_secs(1)).unwrap())
        .run_until(std::future::pending())
        .await;
    assert!(matches!(commit_result, Err(PipelineError::Commit(_))));
    assert!(committed.load(Ordering::SeqCst));
}

struct DelayedSource {
    committed: Arc<Mutex<Vec<Cursor>>>,
}

impl Source for DelayedSource {
    type Payload = u64;
    type Position = Cursor;
    type Checkpoint = Cursor;
    type Error = Infallible;

    fn stream(
        &self,
    ) -> impl Stream<Item = Result<Record<Self::Payload, Self::Position>, Self::Error>> + Send + '_
    {
        stream::iter(0..3_u64).then(|offset| async move {
            if offset == 1 {
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
            Ok(Record::new(Cursor::at(offset), offset))
        })
    }

    async fn commit(&self, checkpoint: Self::Checkpoint) -> Result<(), Self::Error> {
        self.committed.lock().unwrap().push(checkpoint);
        Ok(())
    }
}

#[tokio::test]
async fn timeout_and_end_of_stream_flush_partial_batches() {
    let committed = Arc::new(Mutex::new(Vec::new()));
    let source = DelayedSource {
        committed: Arc::clone(&committed),
    };
    let (sink, _) = linear_collector(Ack::Exact);

    Pipeline::source(source)
        .transform(Identity)
        .sink(sink)
        .batched(BatchPolicy::try_new(10, Duration::from_millis(10)).unwrap())
        .run_until(std::future::pending())
        .await
        .unwrap();

    assert_eq!(
        *committed.lock().unwrap(),
        vec![Cursor::at(0), Cursor::at(2)]
    );
}

#[tokio::test]
async fn concurrent_transforms_retain_source_order() {
    let (source, _) = source(vec![0, 1, 2]);
    let transform = Transformer::new(|_position: &Cursor, number: u64| async move {
        tokio::time::sleep(Duration::from_millis((3 - number) * 5)).await;
        Ok::<_, Infallible>(number)
    })
    .concurrency(NonZeroUsize::new(3).unwrap());
    let (sink, records) = linear_collector(Ack::Exact);

    Pipeline::source(source)
        .transform(transform)
        .sink(sink)
        .batched(BatchPolicy::try_new(3, Duration::from_secs(1)).unwrap())
        .run()
        .await
        .unwrap();

    assert_eq!(*records.lock().unwrap(), vec![0, 1, 2]);
}

struct GracefulSource {
    shutdown: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    committed: Arc<Mutex<Vec<Cursor>>>,
}

impl Source for GracefulSource {
    type Payload = u64;
    type Position = Cursor;
    type Checkpoint = Cursor;
    type Error = tokio::sync::oneshot::error::RecvError;

    fn stream(
        &self,
    ) -> impl Stream<Item = Result<Record<Self::Payload, Self::Position>, Self::Error>> + Send + '_
    {
        let shutdown = self
            .shutdown
            .lock()
            .unwrap()
            .take()
            .expect("source stream can only be created once");
        stream::once(async move {
            shutdown.await?;
            Ok(Record::new(Cursor::at(0), 10))
        })
        .chain(stream::iter([
            Ok(Record::new(Cursor::at(1), 20)),
            Ok(Record::new(Cursor::at(2), 30)),
        ]))
    }

    async fn commit(&self, checkpoint: Self::Checkpoint) -> Result<(), Self::Error> {
        self.committed.lock().unwrap().push(checkpoint);
        Ok(())
    }
}

#[tokio::test]
async fn run_lets_the_source_own_shutdown_and_drain_to_eof() {
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let committed = Arc::new(Mutex::new(Vec::new()));
    let source = GracefulSource {
        shutdown: Mutex::new(Some(shutdown_rx)),
        committed: Arc::clone(&committed),
    };
    let (sink, records) = linear_collector(Ack::Exact);
    shutdown_tx.send(()).unwrap();

    Pipeline::source(source)
        .transform(Identity)
        .sink(sink)
        .batched(BatchPolicy::try_new(10, Duration::from_secs(1)).unwrap())
        .run()
        .await
        .unwrap();

    assert_eq!(*records.lock().unwrap(), vec![10, 20, 30]);
    assert_eq!(*committed.lock().unwrap(), vec![Cursor::at(2)]);
}

#[tokio::test]
async fn source_owned_shutdown_failure_is_a_source_error() {
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let source = GracefulSource {
        shutdown: Mutex::new(Some(shutdown_rx)),
        committed: Arc::new(Mutex::new(Vec::new())),
    };
    let (sink, _) = linear_collector(Ack::Exact);
    drop(shutdown_tx);

    let result = Pipeline::source(source)
        .transform(Identity)
        .sink(sink)
        .batched(BatchPolicy::try_new(10, Duration::from_secs(1)).unwrap())
        .run()
        .await;

    assert!(matches!(result, Err(PipelineError::Source(_))));
}

struct OpenSource {
    committed: Arc<Mutex<Vec<Cursor>>>,
}

impl Source for OpenSource {
    type Payload = u64;
    type Position = Cursor;
    type Checkpoint = Cursor;
    type Error = Infallible;

    fn stream(
        &self,
    ) -> impl Stream<Item = Result<Record<Self::Payload, Self::Position>, Self::Error>> + Send + '_
    {
        stream::once(async { Ok(Record::new(Cursor::at(0), 1)) }).chain(stream::pending())
    }

    async fn commit(&self, checkpoint: Self::Checkpoint) -> Result<(), Self::Error> {
        self.committed.lock().unwrap().push(checkpoint);
        Ok(())
    }
}

#[tokio::test]
async fn shutdown_drains_admitted_transform_and_flushes_its_batch() {
    let committed = Arc::new(Mutex::new(Vec::new()));
    let source = OpenSource {
        committed: Arc::clone(&committed),
    };
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let shutdown_tx = Arc::new(Mutex::new(Some(shutdown_tx)));
    let transform = {
        let shutdown_tx = Arc::clone(&shutdown_tx);
        move |_position: &Cursor, value: u64| {
            shutdown_tx
                .lock()
                .unwrap()
                .take()
                .unwrap()
                .send(())
                .unwrap();
            async move { Ok::<_, Infallible>(value) }
        }
    };
    let (sink, records) = linear_collector(Ack::Exact);

    Pipeline::source(source)
        .transform(transform)
        .sink(sink)
        .batched(BatchPolicy::try_new(10, Duration::from_secs(1)).unwrap())
        .run_until(async {
            let _ = shutdown_rx.await;
        })
        .await
        .unwrap();

    assert_eq!(*committed.lock().unwrap(), vec![Cursor::at(0)]);
    assert_eq!(records.lock().unwrap().len(), 1);
}

struct PositionedSource {
    positions: Vec<Cursor>,
    committed: Arc<Mutex<Vec<Cursor>>>,
}

impl Source for PositionedSource {
    type Payload = ();
    type Position = Cursor;
    type Checkpoint = Cursor;
    type Error = Infallible;

    fn stream(
        &self,
    ) -> impl Stream<Item = Result<Record<Self::Payload, Self::Position>, Self::Error>> + Send + '_
    {
        stream::iter(
            self.positions
                .clone()
                .into_iter()
                .map(|position| Ok(Record::new(position, ()))),
        )
    }

    async fn commit(&self, checkpoint: Self::Checkpoint) -> Result<(), Self::Error> {
        self.committed.lock().unwrap().push(checkpoint);
        Ok(())
    }
}

#[tokio::test]
async fn repeated_and_non_monotonic_checkpoints_remain_opaque() {
    let committed = Arc::new(Mutex::new(Vec::new()));
    let source = PositionedSource {
        positions: vec![Cursor::at(4), Cursor::at(4), Cursor::at(2)],
        committed: Arc::clone(&committed),
    };
    let (sink, _) = linear_collector(Ack::Exact);

    Pipeline::source(source)
        .transform(Identity)
        .sink(sink)
        .batched(BatchPolicy::try_new(2, Duration::from_secs(1)).unwrap())
        .run_until(std::future::pending())
        .await
        .unwrap();

    assert_eq!(
        *committed.lock().unwrap(),
        vec![Cursor::at(4), Cursor::at(2)]
    );
}

struct AfterCursorChanges {
    every: usize,
    previous: Option<u64>,
    completed: usize,
}

impl AfterCursorChanges {
    fn new(every: usize) -> Self {
        Self {
            every,
            previous: None,
            completed: 0,
        }
    }
}

impl CommitPolicy<Cursor> for AfterCursorChanges {
    fn on_position(&mut self, position: &Cursor) -> PositionAction {
        match self.previous.replace(position.offset) {
            None => PositionAction::Continue,
            Some(previous) if previous == position.offset => PositionAction::Continue,
            Some(_) => {
                self.completed += 1;
                if self.completed == self.every {
                    self.completed = 0;
                    PositionAction::StartNewEpoch
                } else {
                    PositionAction::Continue
                }
            }
        }
    }

    fn on_acknowledged(&mut self, _records: usize) -> CommitAction {
        CommitAction::Continue
    }

    fn on_committed(&mut self) {}
}

#[tokio::test]
async fn checkpoint_epochs_commit_contiguous_cursor_groups_in_source_order() {
    let committed = Arc::new(Mutex::new(Vec::new()));
    let source = PositionedSource {
        positions: vec![
            Cursor::at(4),
            Cursor::at(4),
            Cursor::at(2),
            Cursor::at(2),
            Cursor::at(4),
        ],
        committed: Arc::clone(&committed),
    };
    let (sink, _) = linear_collector(Ack::Exact);

    Pipeline::source(source)
        .transform(Identity)
        .sink(sink)
        .batched(BatchPolicy::try_new(10, Duration::from_secs(1)).unwrap())
        .commit_policy(AfterCursorChanges::new(1))
        .run()
        .await
        .unwrap();

    assert_eq!(
        *committed.lock().unwrap(),
        vec![Cursor::at(4), Cursor::at(2), Cursor::at(4)]
    );
}

#[tokio::test]
async fn failed_batch_discards_every_completed_checkpoint_epoch() {
    let committed = Arc::new(Mutex::new(Vec::new()));
    let source = PositionedSource {
        positions: vec![Cursor::at(1), Cursor::at(2), Cursor::at(3)],
        committed: Arc::clone(&committed),
    };
    let (sink, _) = linear_collector(Ack::Fail);

    let result = Pipeline::source(source)
        .transform(Identity)
        .sink(sink)
        .batched(BatchPolicy::try_new(10, Duration::from_secs(1)).unwrap())
        .commit_policy(AfterCursorChanges::new(1))
        .run()
        .await;

    assert!(matches!(result, Err(PipelineError::Sink(_))));
    assert!(committed.lock().unwrap().is_empty());
}

struct CommitObservingCollector {
    committed: Arc<Mutex<Vec<Cursor>>>,
    finished: Arc<AtomicBool>,
}

struct CommitObservingSession {
    committed: Arc<Mutex<Vec<Cursor>>>,
    finished: Arc<AtomicBool>,
}

impl Collector<Record<(), Cursor>> for CommitObservingCollector {
    type Session = CommitObservingSession;
    type Error = Infallible;

    async fn begin(&self) -> Result<Self::Session, Self::Error> {
        Ok(CommitObservingSession {
            committed: Arc::clone(&self.committed),
            finished: Arc::clone(&self.finished),
        })
    }
}

impl Collection<Record<(), Cursor>> for CommitObservingSession {
    type Error = Infallible;

    async fn push(&mut self, _record: Record<(), Cursor>) -> Result<(), Self::Error> {
        Ok(())
    }

    async fn finish(self) -> Result<(), Self::Error> {
        assert!(self.committed.lock().unwrap().is_empty());
        self.finished.store(true, Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test]
async fn completed_collection_checkpoint_epochs_wait_for_finish() {
    let committed = Arc::new(Mutex::new(Vec::new()));
    let finished = Arc::new(AtomicBool::new(false));
    let source = PositionedSource {
        positions: vec![Cursor::at(1), Cursor::at(2), Cursor::at(3)],
        committed: Arc::clone(&committed),
    };

    Pipeline::source(source)
        .transform(Identity)
        .sink(CommitObservingCollector {
            committed: Arc::clone(&committed),
            finished: Arc::clone(&finished),
        })
        .collect(CollectPolicy::try_new(10, Some(Duration::from_secs(1))).unwrap())
        .commit_policy(AfterCursorChanges::new(1))
        .run()
        .await
        .unwrap();

    assert!(finished.load(Ordering::SeqCst));
    assert_eq!(
        *committed.lock().unwrap(),
        vec![Cursor::at(1), Cursor::at(2), Cursor::at(3)]
    );
}

#[tokio::test]
async fn fanout_failure_discards_every_completed_checkpoint_epoch() {
    let committed = Arc::new(Mutex::new(Vec::new()));
    let source = PositionedSource {
        positions: vec![Cursor::at(1), Cursor::at(2), Cursor::at(3)],
        committed: Arc::clone(&committed),
    };
    let (first, _) = shared_collector(Ack::Exact);
    let (second, _) = shared_collector(Ack::Fail);

    let result = Pipeline::source(source)
        .transform(Identity)
        .fanout()
        .shared()
        .sinks([first.into(), second.into()])
        .batched(BatchPolicy::try_new(10, Duration::from_secs(1)).unwrap())
        .commit_policy(AfterCursorChanges::new(1))
        .run()
        .await;

    assert!(matches!(result, Err(PipelineError::Sinks(_))));
    assert!(committed.lock().unwrap().is_empty());
}

struct FailingFragmentSource {
    positions: Vec<Cursor>,
    attempts: Arc<Mutex<Vec<Cursor>>>,
}

impl Source for FailingFragmentSource {
    type Payload = ();
    type Position = Cursor;
    type Checkpoint = Cursor;
    type Error = SourceFailure;

    fn stream(
        &self,
    ) -> impl Stream<Item = Result<Record<Self::Payload, Self::Position>, Self::Error>> + Send + '_
    {
        stream::iter(
            self.positions
                .clone()
                .into_iter()
                .map(|position| Ok(Record::new(position, ()))),
        )
    }

    async fn commit(&self, checkpoint: Self::Checkpoint) -> Result<(), Self::Error> {
        let mut attempts = self.attempts.lock().unwrap();
        attempts.push(checkpoint);
        if attempts.len() == 2 {
            Err(SourceFailure)
        } else {
            Ok(())
        }
    }
}

struct CountingCursorChanges {
    inner: AfterCursorChanges,
    committed: Arc<AtomicUsize>,
}

impl CommitPolicy<Cursor> for CountingCursorChanges {
    fn on_position(&mut self, position: &Cursor) -> PositionAction {
        self.inner.on_position(position)
    }

    fn on_acknowledged(&mut self, records: usize) -> CommitAction {
        self.inner.on_acknowledged(records)
    }

    fn on_committed(&mut self) {
        self.committed.fetch_add(1, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn checkpoint_epoch_commit_failure_stops_later_epochs_and_callbacks() {
    let attempts = Arc::new(Mutex::new(Vec::new()));
    let callbacks = Arc::new(AtomicUsize::new(0));
    let source = FailingFragmentSource {
        positions: vec![Cursor::at(1), Cursor::at(2), Cursor::at(3)],
        attempts: Arc::clone(&attempts),
    };
    let (sink, _) = linear_collector(Ack::Exact);

    let result = Pipeline::source(source)
        .transform(Identity)
        .sink(sink)
        .batched(BatchPolicy::try_new(10, Duration::from_secs(1)).unwrap())
        .commit_policy(CountingCursorChanges {
            inner: AfterCursorChanges::new(1),
            committed: Arc::clone(&callbacks),
        })
        .run()
        .await;

    assert!(matches!(result, Err(PipelineError::Commit(_))));
    assert_eq!(
        *attempts.lock().unwrap(),
        vec![Cursor::at(1), Cursor::at(2)]
    );
    assert_eq!(callbacks.load(Ordering::SeqCst), 1);
}

struct FullFrontierSource {
    positions: Vec<Cursor>,
    committed: Arc<Mutex<Vec<Vec<u64>>>>,
}

#[derive(Clone)]
struct FullFrontier(Vec<u64>);

impl Checkpoint<Cursor> for FullFrontier {
    fn start_epoch(position: &Cursor) -> Self {
        Self(vec![position.offset])
    }

    fn include_position(&mut self, position: &Cursor) {
        self.0.push(position.offset);
    }

    fn start_next_epoch(self, first_position: &Cursor) -> CheckpointEpochTransition<Self> {
        let mut next_epoch = self.clone();
        next_epoch.include_position(first_position);
        CheckpointEpochTransition {
            completed_epoch: self,
            next_epoch,
        }
    }
}

impl Source for FullFrontierSource {
    type Payload = ();
    type Position = Cursor;
    type Checkpoint = FullFrontier;
    type Error = Infallible;

    fn stream(
        &self,
    ) -> impl Stream<Item = Result<Record<Self::Payload, Self::Position>, Self::Error>> + Send + '_
    {
        stream::iter(
            self.positions
                .clone()
                .into_iter()
                .map(|position| Ok(Record::new(position, ()))),
        )
    }

    async fn commit(&self, checkpoint: Self::Checkpoint) -> Result<(), Self::Error> {
        self.committed.lock().unwrap().push(checkpoint.0);
        Ok(())
    }
}

#[tokio::test]
async fn source_can_carry_a_complete_frontier_into_the_next_checkpoint_epoch() {
    let committed = Arc::new(Mutex::new(Vec::new()));
    let source = FullFrontierSource {
        positions: vec![Cursor::at(1), Cursor::at(2), Cursor::at(3)],
        committed: Arc::clone(&committed),
    };
    let (sink, _) = linear_collector(Ack::Exact);

    Pipeline::source(source)
        .transform(Identity)
        .sink(sink)
        .batched(BatchPolicy::try_new(10, Duration::from_secs(1)).unwrap())
        .commit_policy(AfterCursorChanges::new(1))
        .run()
        .await
        .unwrap();

    assert_eq!(
        *committed.lock().unwrap(),
        vec![vec![1], vec![1, 2], vec![1, 2, 3]]
    );
}
