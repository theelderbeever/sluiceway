//! Partition-ownership tracking that fences commits across consumer-group rebalances.

use std::{
    collections::HashMap,
    error::Error,
    sync::{Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use arc_swap::{ArcSwap, Guard};
use rdkafka::{
    ClientContext, Statistics,
    client::OAuthToken,
    config::RDKafkaLogLevel,
    consumer::{
        BaseConsumer, CommitMode, Consumer, ConsumerContext, DefaultConsumerContext, Rebalance,
    },
    error::{KafkaError, KafkaResult},
    topic_partition_list::TopicPartitionList,
    util::Timeout,
};

use super::{KafkaCheckpoint, telemetry};

/// Locally unique identifier of one partition assignment held by this consumer.
///
/// Every rebalance that assigns a partition gives it a fresh identifier, so progress observed under
/// an earlier assignment of the same partition can be told apart from current progress. This is a
/// process-local counter, not Kafka's consumer-group generation id. Zero never identifies an
/// assignment.
pub type AssignmentId = u64;

type AssignmentMap = HashMap<String, HashMap<i32, AssignmentId>>;

/// Consumer callbacks for a [`RebalanceContext`]'s inner context.
///
/// This mirrors the parts of [`ConsumerContext`] that a source context can customize. The rebalance
/// hooks receive the wrapping consumer, so they run with the source's ownership tracking already
/// applied: in `pre_rebalance`, revoked partitions are already fenced and newly assigned partitions
/// already have their [`AssignmentId`].
pub trait SourceContext: ClientContext + Sized + 'static {
    /// Runs after ownership tracking and before librdkafka applies the rebalance.
    #[allow(unused_variables)]
    fn pre_rebalance(
        &self,
        consumer: &BaseConsumer<RebalanceContext<Self>>,
        rebalance: &Rebalance<'_>,
    ) {
    }

    /// Runs after librdkafka applies the rebalance.
    #[allow(unused_variables)]
    fn post_rebalance(
        &self,
        consumer: &BaseConsumer<RebalanceContext<Self>>,
        rebalance: &Rebalance<'_>,
    ) {
    }

    /// See [`ConsumerContext::commit_callback`].
    #[allow(unused_variables)]
    fn commit_callback(&self, result: KafkaResult<()>, offsets: &TopicPartitionList) {}

    /// See [`ConsumerContext::main_queue_min_poll_interval`].
    fn main_queue_min_poll_interval(&self) -> Timeout {
        Timeout::After(Duration::from_secs(1))
    }
}

impl SourceContext for DefaultConsumerContext {}

/// Consumer context required by [`super::KafkaSource`] to fence commits across rebalances.
///
/// It records which partitions the consumer currently owns and stamps every consumed position with
/// the partition's [`AssignmentId`]. Commits then exclude progress from partitions that have since
/// been revoked or reassigned, so stale in-flight records can never move another consumer's
/// committed offset backwards.
///
/// Progress that the broker rejects for rebalance reasons can be deferred with
/// [`CommitFence::defer`]. Deferred progress is merged into the next commit and is also flushed,
/// for partitions that are still owned, when partitions are revoked and after partitions are
/// assigned. A partition that keeps its assignment through a cooperative rebalance therefore does
/// not need new records to commit progress rejected during the rebalance.
///
/// Client callbacks are delegated to the inner context. Rebalance and commit callbacks are delegated
/// through [`SourceContext`]. The full [`ConsumerContext::rebalance`] method is not customizable,
/// because the default rebalance flow is what drives ownership tracking.
pub struct RebalanceContext<C = DefaultConsumerContext> {
    inner: C,
    /// Per-message lookups load this without locking.
    owned: ArcSwap<AssignmentMap>,
    /// Serializes ownership changes with broker commits.
    fence: Mutex<FenceState>,
}

struct FenceState {
    next_id: AssignmentId,
    /// Owned progress whose commit was rejected by a rebalance.
    deferred: KafkaCheckpoint,
}

impl Default for RebalanceContext<DefaultConsumerContext> {
    fn default() -> Self {
        Self::new(DefaultConsumerContext)
    }
}

impl<C> RebalanceContext<C> {
    /// Wrap an inner context whose callbacks should continue to run.
    pub fn new(inner: C) -> Self {
        Self {
            inner,
            owned: ArcSwap::from_pointee(AssignmentMap::new()),
            fence: Mutex::new(FenceState {
                next_id: 1,
                deferred: KafkaCheckpoint::new(),
            }),
        }
    }

    pub fn inner(&self) -> &C {
        &self.inner
    }

    /// Return the current assignment of a partition, or zero when it is not owned.
    pub(super) fn assignment_id(&self, topic: &str, partition: i32) -> AssignmentId {
        self.owned
            .load()
            .get(topic)
            .and_then(|partitions| partitions.get(&partition))
            .copied()
            .unwrap_or(0)
    }

    /// Block ownership changes until the returned fence is dropped.
    ///
    /// Rebalance callbacks wait for the fence, so a commit performed while holding it either
    /// completes before revoked partitions are handed over or observes the revocation. The fence is
    /// a blocking lock: hold it only on a blocking thread, for the duration of one synchronous
    /// commit.
    pub fn fence(&self) -> CommitFence<'_> {
        let state = self.lock();
        CommitFence {
            state,
            owned: self.owned.load(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, FenceState> {
        self.fence.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn assign_locked(&self, state: &mut FenceState, partitions: &TopicPartitionList) {
        let id = state.next_id;
        state.next_id = state.next_id.wrapping_add(1).max(1);
        let mut owned = AssignmentMap::clone(&self.owned.load());
        for element in partitions.elements() {
            owned
                .entry(element.topic().to_owned())
                .or_default()
                .insert(element.partition(), id);
        }
        self.owned.store(owned.into());
    }

    fn revoke_locked(&self, partitions: &TopicPartitionList) {
        let mut owned = AssignmentMap::clone(&self.owned.load());
        for element in partitions.elements() {
            if let Some(topic) = owned.get_mut(element.topic()) {
                topic.remove(&element.partition());
                if topic.is_empty() {
                    owned.remove(element.topic());
                }
            }
        }
        self.owned.store(owned.into());
    }

    #[cfg(test)]
    pub(super) fn assign(&self, partitions: &TopicPartitionList) {
        let mut state = self.lock();
        self.assign_locked(&mut state, partitions);
    }

    #[cfg(test)]
    pub(super) fn revoke(&self, partitions: &TopicPartitionList) {
        let _state = self.lock();
        self.revoke_locked(partitions);
    }

    #[cfg(test)]
    pub(super) fn deferred(&self) -> KafkaCheckpoint {
        self.lock().deferred.clone()
    }
}

impl<C: SourceContext> RebalanceContext<C> {
    /// Commit deferred progress for partitions that are still owned.
    ///
    /// Runs inside rebalance callbacks, where librdkafka permits synchronous commits. Progress that
    /// fails to commit again stays deferred for the next attempt.
    fn flush_deferred(&self, consumer: &BaseConsumer<Self>, state: &mut FenceState) {
        if state.deferred.is_empty() {
            return;
        }
        let fenced = retain_owned(&self.owned.load(), std::mem::take(&mut state.deferred));
        fenced.record_skipped();
        if fenced.checkpoint.is_empty() {
            return;
        }
        let Ok(partitions) = fenced.checkpoint.clone().into_topic_partition_list() else {
            // Unrepresentable offsets fail again, with an error, in the next regular commit.
            state.deferred = fenced.checkpoint;
            return;
        };
        if consumer.commit(&partitions, CommitMode::Sync).is_err() {
            state.deferred = fenced.checkpoint;
        }
    }
}

fn retain_owned(owned: &AssignmentMap, checkpoint: KafkaCheckpoint) -> FencedCheckpoint {
    let mut fenced = FencedCheckpoint {
        checkpoint: KafkaCheckpoint::new(),
        revoked: 0,
        reassigned: 0,
    };
    for (key, progress) in checkpoint.offsets {
        let Some(observed) = progress.assignment else {
            fenced.checkpoint.offsets.insert(key, progress);
            continue;
        };
        let current = owned
            .get(key.0.as_str())
            .and_then(|partitions| partitions.get(&key.1));
        match current {
            Some(&current) if current == observed => {
                fenced.checkpoint.offsets.insert(key, progress);
            }
            Some(_) => fenced.reassigned += 1,
            None => fenced.revoked += 1,
        }
    }
    fenced
}

/// Exclusive section in which partition ownership cannot change.
///
/// Created by [`RebalanceContext::fence`]. Custom committers should hold it across their
/// synchronous broker commit and commit only the checkpoint returned by [`CommitFence::retain_owned`].
pub struct CommitFence<'a> {
    state: MutexGuard<'a, FenceState>,
    owned: Guard<std::sync::Arc<AssignmentMap>>,
}

impl CommitFence<'_> {
    /// Remove progress for partitions that are no longer owned under the assignment it was observed
    /// in. Partitions without an assignment, such as checkpoints built from a plain offset map, are
    /// retained.
    pub fn retain_owned(&self, checkpoint: KafkaCheckpoint) -> FencedCheckpoint {
        retain_owned(&self.owned, checkpoint)
    }

    /// Keep owned progress whose commit a rebalance rejected, to retry after the rebalance.
    pub fn defer(&mut self, checkpoint: KafkaCheckpoint) {
        self.state.deferred.merge(checkpoint);
    }

    /// Remove and return all deferred progress so it can be merged into the next commit.
    pub fn take_deferred(&mut self) -> KafkaCheckpoint {
        std::mem::take(&mut self.state.deferred)
    }
}

/// A checkpoint restricted to currently owned partitions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FencedCheckpoint {
    /// Progress that is still safe to commit.
    pub checkpoint: KafkaCheckpoint,
    /// Partitions dropped because they are no longer assigned.
    pub revoked: usize,
    /// Partitions dropped because they were revoked and assigned again since being observed.
    pub reassigned: usize,
}

impl FencedCheckpoint {
    pub(super) fn record_skipped(&self) {
        telemetry::commit_skipped(telemetry::REVOKED, self.revoked);
        telemetry::commit_skipped(telemetry::REASSIGNED, self.reassigned);
    }
}

impl<C: ClientContext> ClientContext for RebalanceContext<C> {
    const ENABLE_REFRESH_OAUTH_TOKEN: bool = C::ENABLE_REFRESH_OAUTH_TOKEN;

    fn log(&self, level: RDKafkaLogLevel, fac: &str, log_message: &str) {
        self.inner.log(level, fac, log_message);
    }

    fn stats(&self, statistics: Statistics) {
        self.inner.stats(statistics);
    }

    fn stats_raw(&self, statistics: &[u8]) {
        self.inner.stats_raw(statistics);
    }

    fn error(&self, error: KafkaError, reason: &str) {
        self.inner.error(error, reason);
    }

    fn generate_oauth_token(
        &self,
        oauthbearer_config: Option<&str>,
    ) -> Result<OAuthToken, Box<dyn Error>> {
        self.inner.generate_oauth_token(oauthbearer_config)
    }
}

impl<C: SourceContext> ConsumerContext for RebalanceContext<C> {
    fn pre_rebalance(&self, consumer: &BaseConsumer<Self>, rebalance: &Rebalance<'_>) {
        {
            let mut state = self.lock();
            match rebalance {
                Rebalance::Assign(partitions) => self.assign_locked(&mut state, partitions),
                Rebalance::Revoke(partitions) => {
                    // Last chance to commit deferred progress while the partitions are owned.
                    self.flush_deferred(consumer, &mut state);
                    self.revoke_locked(partitions);
                }
                // The default rebalance flow unassigns after an error; nothing remains owned.
                Rebalance::Error(_) => self.owned.store(AssignmentMap::new().into()),
            }
        }
        self.inner.pre_rebalance(consumer, rebalance);
    }

    fn post_rebalance(&self, consumer: &BaseConsumer<Self>, rebalance: &Rebalance<'_>) {
        if matches!(rebalance, Rebalance::Assign(_)) {
            // The group has settled; retained partitions can commit progress rejected meanwhile.
            self.flush_deferred(consumer, &mut self.lock());
        }
        self.inner.post_rebalance(consumer, rebalance);
    }

    fn commit_callback(&self, result: KafkaResult<()>, offsets: &TopicPartitionList) {
        self.inner.commit_callback(result, offsets);
    }

    fn main_queue_min_poll_interval(&self) -> Timeout {
        self.inner.main_queue_min_poll_interval()
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashMap,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        thread,
    };

    use super::*;

    fn partitions(entries: &[(&str, i32)]) -> TopicPartitionList {
        let mut list = TopicPartitionList::new();
        for (topic, partition) in entries {
            list.add_partition(topic, *partition);
        }
        list
    }

    fn observed(context: &RebalanceContext, entries: &[(&str, i32, i64)]) -> KafkaCheckpoint {
        let mut checkpoint = KafkaCheckpoint::new();
        for (topic, partition, offset) in entries {
            checkpoint.include(
                topic,
                *partition,
                *offset,
                Some(context.assignment_id(topic, *partition)),
            );
        }
        checkpoint
    }

    #[test]
    fn assignments_receive_distinct_nonzero_ids() {
        let context = RebalanceContext::default();
        assert_eq!(context.assignment_id("events", 0), 0);

        context.assign(&partitions(&[("events", 0), ("events", 1)]));
        let first = context.assignment_id("events", 0);
        assert_ne!(first, 0);
        assert_eq!(context.assignment_id("events", 1), first);

        context.revoke(&partitions(&[("events", 0)]));
        assert_eq!(context.assignment_id("events", 0), 0);
        assert_eq!(context.assignment_id("events", 1), first);

        context.assign(&partitions(&[("events", 0)]));
        let second = context.assignment_id("events", 0);
        assert_ne!(second, first);
        assert_ne!(second, 0);
    }

    #[test]
    fn fence_retains_only_currently_owned_progress() {
        let context = RebalanceContext::default();
        context.assign(&partitions(&[("events", 0), ("events", 1), ("events", 2)]));
        let checkpoint = observed(&context, &[("events", 0, 10), ("events", 1, 20)]);
        let mut checkpoint_with_unchecked = checkpoint.clone();
        checkpoint_with_unchecked.include("events", 9, 90, None);
        let stale = observed(&context, &[("events", 2, 30)]);

        context.revoke(&partitions(&[("events", 1), ("events", 2)]));
        context.assign(&partitions(&[("events", 2)]));

        let fenced = context.fence().retain_owned(checkpoint_with_unchecked);
        assert_eq!(fenced.revoked, 1);
        assert_eq!(fenced.reassigned, 0);
        assert_eq!(fenced.checkpoint.get("events", 0), Some(10));
        assert_eq!(fenced.checkpoint.get("events", 1), None);
        assert_eq!(fenced.checkpoint.get("events", 9), Some(90));

        let fenced = context.fence().retain_owned(stale);
        assert_eq!(fenced.reassigned, 1);
        assert!(fenced.checkpoint.is_empty());
    }

    #[test]
    fn deferred_progress_accumulates_until_taken() {
        let context = RebalanceContext::default();
        context.assign(&partitions(&[("events", 0), ("events", 1)]));

        context
            .fence()
            .defer(observed(&context, &[("events", 0, 10), ("events", 1, 3)]));
        context
            .fence()
            .defer(observed(&context, &[("events", 0, 12)]));
        let deferred = context.deferred();
        assert_eq!(deferred.get("events", 0), Some(12));
        assert_eq!(deferred.get("events", 1), Some(3));

        assert_eq!(context.fence().take_deferred(), deferred);
        assert!(context.deferred().is_empty());
    }

    #[test]
    fn plain_offset_checkpoints_are_not_fenced() {
        let context = RebalanceContext::default();
        let checkpoint = KafkaCheckpoint::from(HashMap::from([(("events".to_owned(), 0), 5)]));

        let fenced = context.fence().retain_owned(checkpoint.clone());

        assert_eq!(fenced.checkpoint, checkpoint);
    }

    #[test]
    fn ownership_changes_wait_for_an_open_fence() {
        let context = Arc::new(RebalanceContext::default());
        context.assign(&partitions(&[("events", 0)]));
        let revoked = Arc::new(AtomicBool::new(false));

        let fence = context.fence();
        let revoker = thread::spawn({
            let context = Arc::clone(&context);
            let revoked = Arc::clone(&revoked);
            move || {
                context.revoke(&partitions(&[("events", 0)]));
                revoked.store(true, Ordering::SeqCst);
            }
        });
        thread::sleep(Duration::from_millis(50));
        assert!(!revoked.load(Ordering::SeqCst));
        assert_ne!(context.assignment_id("events", 0), 0);
        drop(fence);

        revoker.join().unwrap();
        assert!(revoked.load(Ordering::SeqCst));
        assert_eq!(context.assignment_id("events", 0), 0);
    }

    #[derive(Default)]
    struct Recording {
        commits: AtomicBool,
    }

    impl ClientContext for Recording {}

    impl SourceContext for Recording {
        fn commit_callback(&self, _result: KafkaResult<()>, _offsets: &TopicPartitionList) {
            self.commits.store(true, Ordering::SeqCst);
        }

        fn main_queue_min_poll_interval(&self) -> Timeout {
            Timeout::After(Duration::from_millis(7))
        }
    }

    #[test]
    fn consumer_callbacks_are_delegated() {
        let context = RebalanceContext::new(Recording::default());

        ConsumerContext::commit_callback(&context, Ok(()), &TopicPartitionList::new());

        assert!(context.inner().commits.load(Ordering::SeqCst));
        assert_eq!(
            ConsumerContext::main_queue_min_poll_interval(&context),
            Timeout::After(Duration::from_millis(7))
        );
    }
}
