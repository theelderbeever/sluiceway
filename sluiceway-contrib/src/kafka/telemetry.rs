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

/// A consumer stream error was skipped instead of stopping the source.
#[cfg(feature = "metrics")]
pub(super) fn consume_error_skipped(error: &rdkafka::error::KafkaError) {
    use rdkafka::error::{KafkaError, RDKafkaErrorCode};

    // `KafkaError::PartitionEOF` carries the partition, not an `RDKafkaErrorCode`, so
    // `rdkafka_error_code()` returns `None` for it. Label it explicitly rather than `unknown`.
    let code = match error {
        KafkaError::PartitionEOF(_) => format!("{:?}", RDKafkaErrorCode::PartitionEOF),
        other => other
            .rdkafka_error_code()
            .map_or_else(|| "unknown".to_owned(), |code| format!("{code:?}")),
    };
    metrics::counter!("sluiceway_kafka_consume_errors_skipped_total", "code" => code).increment(1);
}

#[cfg(not(feature = "metrics"))]
pub(super) fn consume_error_skipped(_error: &rdkafka::error::KafkaError) {}
