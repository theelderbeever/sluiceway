//! Feature-gated Kafka source metrics.

/// A partition was dropped from a commit because it is no longer assigned.
pub(super) const REVOKED: &str = "revoked";
/// A partition was dropped from a commit because it was reassigned since being observed.
pub(super) const REASSIGNED: &str = "reassigned";
/// A commit was skipped because librdkafka reported the assignment as lost.
pub(super) const ASSIGNMENT_LOST: &str = "assignment_lost";
/// The broker rejected a commit because the group is rebalancing or the member is stale.
pub(super) const REBALANCE_ERROR: &str = "rebalance_error";

#[cfg(feature = "metrics")]
pub(super) fn commit_skipped(reason: &'static str, count: usize) {
    if count > 0 {
        metrics::counter!("sluiceway_kafka_commit_skipped_total", "reason" => reason)
            .increment(u64::try_from(count).unwrap_or(u64::MAX));
    }
}

#[cfg(not(feature = "metrics"))]
pub(super) fn commit_skipped(_reason: &'static str, _count: usize) {}
