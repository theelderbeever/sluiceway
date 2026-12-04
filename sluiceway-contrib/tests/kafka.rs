#![cfg(feature = "kafka")]
#![allow(clippy::unwrap_used)]

use std::{
    convert::Infallible,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use rdkafka::{
    ClientContext,
    consumer::{BaseConsumer, Consumer, Rebalance},
    mocking::MockCluster,
    producer::{FutureProducer, FutureRecord},
    topic_partition_list::{Offset, TopicPartitionList},
    util::Timeout,
};
use sluiceway_contrib::kafka::{
    ClientConfig, KafkaPosition, KafkaRecord, KafkaSource, RebalanceContext, SourceConsumer,
    SourceContext,
};
use sluiceway_core::{Batch, BatchPolicy, Identity, Pipeline, PipelineError, Sink};
use thiserror::Error;
use tokio::sync::Notify;

type DecodedMessages = Arc<Mutex<Vec<(i32, Option<()>, Option<Vec<u8>>)>>>;
type IgnoredKeyRecord = KafkaRecord<(), Vec<u8>>;
type BytesRecord = KafkaRecord<Vec<u8>, Vec<u8>>;

struct CollectSink {
    messages: DecodedMessages,
    delivered: Arc<Notify>,
}

impl Sink<Batch<IgnoredKeyRecord, KafkaPosition>> for CollectSink {
    type Error = Infallible;

    async fn deliver(
        &self,
        batch: Batch<IgnoredKeyRecord, KafkaPosition>,
    ) -> Result<(), Self::Error> {
        self.messages
            .lock()
            .unwrap()
            .extend(batch.into_iter().map(|record| {
                let partition = record.position().partition;
                let message = record.payload;
                (
                    partition,
                    message.key.transpose().unwrap(),
                    message.payload.transpose().unwrap(),
                )
            }));
        self.delivered.notify_one();
        Ok(())
    }
}

#[derive(Debug, Error)]
#[error("sink rejected batch")]
struct RejectBatch;

struct RejectSink;

impl Sink<Batch<BytesRecord, KafkaPosition>> for RejectSink {
    type Error = RejectBatch;

    async fn deliver(&self, _batch: Batch<BytesRecord, KafkaPosition>) -> Result<(), Self::Error> {
        Err(RejectBatch)
    }
}

struct TestContext {
    rebalanced: Arc<AtomicBool>,
}

impl ClientContext for TestContext {}

impl SourceContext for TestContext {
    fn post_rebalance(
        &self,
        _consumer: &BaseConsumer<RebalanceContext<Self>>,
        rebalance: &Rebalance<'_>,
    ) {
        if matches!(rebalance, Rebalance::Assign(_)) {
            self.rebalanced.store(true, Ordering::SeqCst);
        }
    }
}

fn consumer_config(bootstrap_servers: &str, group: &str) -> ClientConfig {
    let mut config = ClientConfig::new();
    config
        .set("bootstrap.servers", bootstrap_servers)
        .set("group.id", group)
        .set("auto.offset.reset", "earliest")
        .set("session.timeout.ms", "6000");
    config
}

async fn produce(producer: &FutureProducer, topic: &str, partition: i32, payload: &str) {
    producer
        .send(
            FutureRecord::to(topic)
                .partition(partition)
                .key("key")
                .payload(payload),
            Timeout::After(Duration::from_secs(5)),
        )
        .await
        .unwrap();
}

fn bytes(value: &[u8]) -> Result<Vec<u8>, Infallible> {
    Ok(value.to_vec())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "librdkafka's experimental mock cluster is unreliable after other test processes"]
async fn broker_committer_contract() {
    const SUCCESS_TOPIC: &str = "successful-batch";
    const REJECTED_TOPIC: &str = "rejected-batch";
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic(SUCCESS_TOPIC, 2, 1).unwrap();
    cluster.create_topic(REJECTED_TOPIC, 1, 1).unwrap();
    let bootstrap_servers = cluster.bootstrap_servers();
    // librdkafka 2.12.1 can double-destroy explicitly owned mock clusters during teardown.
    // Keep the test broker alive until process exit; no production resource is leaked.
    std::mem::forget(cluster);
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap_servers)
        .create()
        .unwrap();
    produce(&producer, SUCCESS_TOPIC, 0, "zero").await;
    produce(&producer, SUCCESS_TOPIC, 1, "one").await;
    produce(&producer, REJECTED_TOPIC, 0, "retry-me").await;

    let rebalanced = Arc::new(AtomicBool::new(false));
    let mut config = consumer_config(&bootstrap_servers, "successful-batch-group");
    config
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false");
    let consumer: Arc<SourceConsumer<TestContext>> = Arc::new(
        config
            .create_with_context(RebalanceContext::new(TestContext {
                rebalanced: Arc::clone(&rebalanced),
            }))
            .unwrap(),
    );
    consumer.subscribe(&[SUCCESS_TOPIC]).unwrap();
    let source = KafkaSource::from_consumer(Arc::clone(&consumer))
        .payload_deserializer(bytes)
        .build();
    let messages = Arc::new(Mutex::new(Vec::new()));
    let delivered = Arc::new(Notify::new());
    let sink = CollectSink {
        messages: Arc::clone(&messages),
        delivered: Arc::clone(&delivered),
    };
    tokio::time::timeout(
        Duration::from_secs(15),
        Pipeline::source(source)
            .transform(Identity)
            .sink(sink)
            .batched(BatchPolicy::try_new(2, Duration::from_secs(5)).unwrap())
            .run_until(delivered.notified()),
    )
    .await
    .unwrap()
    .unwrap();

    let mut messages = messages.lock().unwrap().clone();
    messages.sort_unstable_by_key(|message| message.0);
    assert_eq!(
        messages,
        vec![
            (0, Some(()), Some(b"zero".to_vec())),
            (1, Some(()), Some(b"one".to_vec())),
        ]
    );
    assert!(rebalanced.load(Ordering::SeqCst));

    let mut requested = TopicPartitionList::new();
    requested.add_partition(SUCCESS_TOPIC, 0);
    requested.add_partition(SUCCESS_TOPIC, 1);
    let committed = consumer
        .committed_offsets(requested, Timeout::After(Duration::from_secs(5)))
        .unwrap();
    assert_eq!(
        committed.find_partition(SUCCESS_TOPIC, 0).unwrap().offset(),
        Offset::Offset(1)
    );
    assert_eq!(
        committed.find_partition(SUCCESS_TOPIC, 1).unwrap().offset(),
        Offset::Offset(1)
    );

    let source = KafkaSource::from_config(
        consumer_config(&bootstrap_servers, "rejected-batch-group"),
        &[REJECTED_TOPIC],
    )
    .unwrap()
    .key_deserializer(bytes)
    .payload_deserializer(bytes)
    .build();
    let result = tokio::time::timeout(
        Duration::from_secs(15),
        Pipeline::source(source)
            .transform(Identity)
            .sink(RejectSink)
            .batched(BatchPolicy::try_new(1, Duration::from_secs(5)).unwrap())
            .run_until(std::future::pending()),
    )
    .await
    .unwrap();
    assert!(matches!(result, Err(PipelineError::Sink(_))));
}

type Delivered = Arc<Mutex<Vec<(i32, i64)>>>;

/// Records delivered positions after an optional per-batch delay.
struct SlowSink {
    delivered: Delivered,
    delay: Duration,
    /// Delay applied once, to the first batch, to exceed `max.poll.interval.ms`.
    stall: Option<Duration>,
    stalled: AtomicBool,
}

impl SlowSink {
    fn new(delivered: &Delivered, delay: Duration, stall: Option<Duration>) -> Self {
        Self {
            delivered: Arc::clone(delivered),
            delay,
            stall,
            stalled: AtomicBool::new(false),
        }
    }
}

impl Sink<Batch<BytesRecord, KafkaPosition>> for SlowSink {
    type Error = Infallible;

    async fn deliver(&self, batch: Batch<BytesRecord, KafkaPosition>) -> Result<(), Self::Error> {
        let stall = self
            .stall
            .filter(|_| !self.stalled.swap(true, Ordering::SeqCst));
        tokio::time::sleep(stall.unwrap_or(self.delay)).await;
        self.delivered.lock().unwrap().extend(
            batch
                .into_iter()
                .map(|record| (record.position().partition, record.position().offset)),
        );
        Ok(())
    }
}

const REBALANCE_PARTITIONS: i32 = 4;
const REBALANCE_MESSAGES: i64 = 20;

fn committed_offsets(consumer: &BaseConsumer, topic: &str) -> Vec<Option<i64>> {
    let mut requested = TopicPartitionList::new();
    for partition in 0..REBALANCE_PARTITIONS {
        requested.add_partition(topic, partition);
    }
    let committed = consumer
        .committed_offsets(requested, Timeout::After(Duration::from_secs(5)))
        .unwrap();
    (0..REBALANCE_PARTITIONS)
        .map(
            |partition| match committed.find_partition(topic, partition).unwrap().offset() {
                Offset::Offset(offset) => Some(offset),
                _ => None,
            },
        )
        .collect()
}

/// Two group members share a topic while a slow member is mid-delivery.
///
/// Asserts that the group's committed offsets reach the end of every partition, that neither
/// pipeline fails on the rebalance, that every message is delivered, and that no committed offset
/// ever moves backwards.
async fn rebalance_scenario(group: &str, strategy: Option<&str>, stall: Option<Duration>) {
    const TOPIC: &str = "rebalance";
    let cluster = MockCluster::new(1).unwrap();
    cluster
        .create_topic(TOPIC, REBALANCE_PARTITIONS, 1)
        .unwrap();
    let bootstrap_servers = cluster.bootstrap_servers();
    // See `broker_committer_contract` for why the mock cluster is leaked.
    std::mem::forget(cluster);
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap_servers)
        .create()
        .unwrap();
    for partition in 0..REBALANCE_PARTITIONS {
        for offset in 0..REBALANCE_MESSAGES {
            produce(&producer, TOPIC, partition, &offset.to_string()).await;
        }
    }

    let member_config = |stall: Option<Duration>| {
        let mut config = consumer_config(&bootstrap_servers, group);
        if let Some(strategy) = strategy {
            config.set("partition.assignment.strategy", strategy);
        }
        if stall.is_some() {
            config.set("max.poll.interval.ms", "6000");
        }
        config
    };
    let observer: BaseConsumer = consumer_config(&bootstrap_servers, group).create().unwrap();
    let history = Arc::new(Mutex::new(Vec::new()));
    let observing = Arc::new(AtomicBool::new(true));
    let observations = std::thread::spawn({
        let history = Arc::clone(&history);
        let observing = Arc::clone(&observing);
        move || {
            while observing.load(Ordering::SeqCst) {
                let snapshot = committed_offsets(&observer, TOPIC);
                history.lock().unwrap().push(snapshot);
                std::thread::sleep(Duration::from_millis(50));
            }
        }
    });

    let delivered: Delivered = Arc::new(Mutex::new(Vec::new()));
    let run_member = |stall: Option<Duration>, shutdown: Arc<Notify>| {
        let source = KafkaSource::from_config(member_config(stall), &[TOPIC])
            .unwrap()
            .key_deserializer(bytes)
            .payload_deserializer(bytes)
            .build();
        let sink = SlowSink::new(&delivered, Duration::from_millis(50), stall);
        tokio::spawn(async move {
            Pipeline::source(source)
                .transform(Identity)
                .sink(sink)
                .batched(BatchPolicy::try_new(2, Duration::from_millis(200)).unwrap())
                .run_until(async move { shutdown.notified().await })
                .await
        })
    };

    let first_shutdown = Arc::new(Notify::new());
    let first = run_member(stall, Arc::clone(&first_shutdown));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while delivered.lock().unwrap().len() < 4 && stall.is_none() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "first member never delivered"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    if stall.is_some() {
        // Let the first member take the whole assignment and enter its stalled delivery.
        tokio::time::sleep(Duration::from_secs(3)).await;
    }
    let second_shutdown = Arc::new(Notify::new());
    let second = run_member(None, Arc::clone(&second_shutdown));

    let fully_committed =
        vec![Some(REBALANCE_MESSAGES); usize::try_from(REBALANCE_PARTITIONS).unwrap()];
    let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
    loop {
        let latest = history.lock().unwrap().last().cloned();
        if latest.as_ref() == Some(&fully_committed) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "committed offsets stalled at {latest:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    first_shutdown.notify_one();
    second_shutdown.notify_one();
    first.await.unwrap().unwrap();
    second.await.unwrap().unwrap();

    observing.store(false, Ordering::SeqCst);
    observations.join().unwrap();
    let history = history.lock().unwrap();
    for partition in 0..usize::try_from(REBALANCE_PARTITIONS).unwrap() {
        let offsets = history
            .iter()
            .filter_map(|snapshot| snapshot[partition])
            .collect::<Vec<_>>();
        assert!(
            offsets.windows(2).all(|pair| pair[0] <= pair[1]),
            "partition {partition} committed offsets moved backwards: {offsets:?}"
        );
    }
    let mut unique = delivered.lock().unwrap().clone();
    unique.sort_unstable();
    unique.dedup();
    assert_eq!(
        unique.len(),
        usize::try_from(i64::from(REBALANCE_PARTITIONS) * REBALANCE_MESSAGES).unwrap()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "librdkafka's experimental mock cluster is unreliable after other test processes"]
async fn eager_rebalance_mid_delivery_is_not_fatal() {
    rebalance_scenario("eager-rebalance-group", None, None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "librdkafka's experimental mock cluster is unreliable after other test processes"]
async fn cooperative_rebalance_never_rewinds_committed_offsets() {
    rebalance_scenario(
        "cooperative-rebalance-group",
        Some("cooperative-sticky"),
        None,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "librdkafka's experimental mock cluster is unreliable after other test processes"]
async fn exceeding_max_poll_interval_is_not_fatal() {
    rebalance_scenario(
        "max-poll-interval-group",
        None,
        Some(Duration::from_secs(9)),
    )
    .await;
}

async fn wait_for_deliveries(delivered: &Delivered, count: usize) {
    tokio::time::timeout(Duration::from_secs(20), async {
        while delivered.lock().unwrap().len() < count {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
}

/// End-of-partition events and a broker outage are reported through the consumer stream but are
/// not fatal: the pipeline keeps running and consumes messages produced after the broker returns.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "librdkafka's experimental mock cluster is unreliable after other test processes"]
async fn partition_eof_and_broker_outage_are_not_fatal() {
    const TOPIC: &str = "transient-errors";
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic(TOPIC, 2, 1).unwrap();
    let bootstrap_servers = cluster.bootstrap_servers();
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap_servers)
        .set("message.timeout.ms", "30000")
        .create()
        .unwrap();
    produce(&producer, TOPIC, 0, "before").await;

    let mut config = consumer_config(&bootstrap_servers, "transient-errors-group");
    config.set("enable.partition.eof", "true");
    let source = KafkaSource::from_config(config, &[TOPIC])
        .unwrap()
        .key_deserializer(bytes)
        .payload_deserializer(bytes)
        .build();
    let delivered = Delivered::default();
    let shutdown = Arc::new(Notify::new());
    let pipeline = tokio::spawn({
        let sink = SlowSink::new(&delivered, Duration::ZERO, None);
        let shutdown = Arc::clone(&shutdown);
        async move {
            Pipeline::source(source)
                .transform(Identity)
                .sink(sink)
                .batched(BatchPolicy::try_new(1, Duration::from_millis(100)).unwrap())
                .run_until(async move { shutdown.notified().await })
                .await
        }
    });

    wait_for_deliveries(&delivered, 1).await;
    // Both partitions reach their end and report `PartitionEOF`.
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(
        !pipeline.is_finished(),
        "partition EOF stopped the pipeline"
    );

    cluster.broker_down(1).unwrap();
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(
        !pipeline.is_finished(),
        "broker outage stopped the pipeline"
    );
    cluster.broker_up(1).unwrap();

    produce(&producer, TOPIC, 1, "after").await;
    wait_for_deliveries(&delivered, 2).await;
    shutdown.notify_one();
    pipeline.await.unwrap().unwrap();

    let mut delivered = delivered.lock().unwrap().clone();
    delivered.sort_unstable();
    assert_eq!(delivered, vec![(0, 0), (1, 0)]);
    // See `broker_committer_contract` for why the mock cluster is leaked.
    std::mem::forget(cluster);
}
