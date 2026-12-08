//! Classification of errors reported by the consumer stream.

use std::{fmt, sync::Arc};

use rdkafka::error::{KafkaError, RDKafkaErrorCode};

/// What a [`super::KafkaSource`] does with an error reported by its consumer stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ConsumeErrorAction {
    /// Drop the error and keep consuming. librdkafka continues retrying in the background.
    Skip,
    /// Emit the error as [`super::KafkaSourceError::Kafka`], which stops the pipeline.
    Fail,
}

/// The default classification of consumer stream errors.
///
/// With a consumer group, librdkafka forwards client-level error events to the consumer queue, so
/// the stream reports informational errors alongside per-partition fetch errors. Most of them are
/// transient: librdkafka reconnects, refreshes metadata, and finds a new coordinator or leader by
/// itself. This function skips:
///
/// - [`KafkaError::PartitionEOF`], reported when `enable.partition.eof=true`.
/// - `PollExceeded`: librdkafka has already left the group and rejoins on the next poll.
/// - Transport and broker availability errors such as `BrokerTransportFailure`, `AllBrokersDown`,
///   `Resolve`, and request timeouts.
/// - Leader, replica, coordinator, and fetch-session errors that are resolved by a metadata
///   refresh.
///
/// Every other error fails the source, including authorization and authentication failures,
/// unknown topics or partitions, SSL errors, and `AutoOffsetReset` (`auto.offset.reset=error`).
/// [`KafkaError::MessageConsumptionFatal`] always fails the source, whatever the classifier says.
///
/// Skipped errors mean a broker outage does not stop the pipeline, but they also mean a consumer
/// that can never reach its brokers waits indefinitely. With the `metrics` feature, skipped errors
/// are counted by `sluiceway_kafka_consume_errors_skipped_total`, labelled by `code`; alert on it
/// or supply a stricter classifier with
/// [`KafkaSourceBuilder::consume_error_classifier`](super::KafkaSourceBuilder::consume_error_classifier).
pub fn default_consume_error_action(error: &KafkaError) -> ConsumeErrorAction {
    match error {
        KafkaError::PartitionEOF(_) => ConsumeErrorAction::Skip,
        KafkaError::MessageConsumption(code) if is_transient(*code) => ConsumeErrorAction::Skip,
        _ => ConsumeErrorAction::Fail,
    }
}

fn is_transient(code: RDKafkaErrorCode) -> bool {
    matches!(
        code,
        RDKafkaErrorCode::PartitionEOF
            | RDKafkaErrorCode::PollExceeded
            | RDKafkaErrorCode::BrokerTransportFailure
            | RDKafkaErrorCode::AllBrokersDown
            | RDKafkaErrorCode::Resolve
            | RDKafkaErrorCode::OperationTimedOut
            | RDKafkaErrorCode::RequestTimedOut
            | RDKafkaErrorCode::NetworkException
            | RDKafkaErrorCode::BrokerNotAvailable
            | RDKafkaErrorCode::LeaderNotAvailable
            | RDKafkaErrorCode::NotLeaderForPartition
            | RDKafkaErrorCode::ReplicaNotAvailable
            | RDKafkaErrorCode::PreferredLeaderNotAvailable
            | RDKafkaErrorCode::FencedLeaderEpoch
            | RDKafkaErrorCode::UnknownLeaderEpoch
            | RDKafkaErrorCode::OffsetNotAvailable
            | RDKafkaErrorCode::KafkaStorageError
            | RDKafkaErrorCode::CoordinatorLoadInProgress
            | RDKafkaErrorCode::CoordinatorNotAvailable
            | RDKafkaErrorCode::NotCoordinator
            | RDKafkaErrorCode::WaitingForCoordinator
            | RDKafkaErrorCode::FetchSessionIdNotFound
            | RDKafkaErrorCode::InvalidFetchSessionEpoch
    )
}

/// A shareable consumer error classifier.
#[derive(Clone)]
pub(super) struct ConsumeErrorClassifier(
    Arc<dyn Fn(&KafkaError) -> ConsumeErrorAction + Send + Sync>,
);

impl ConsumeErrorClassifier {
    pub(super) fn new<F>(classifier: F) -> Self
    where
        F: Fn(&KafkaError) -> ConsumeErrorAction + Send + Sync + 'static,
    {
        Self(Arc::new(classifier))
    }

    pub(super) fn action(&self, error: &KafkaError) -> ConsumeErrorAction {
        if matches!(error, KafkaError::MessageConsumptionFatal(_)) {
            return ConsumeErrorAction::Fail;
        }
        (self.0)(error)
    }
}

impl Default for ConsumeErrorClassifier {
    fn default() -> Self {
        Self::new(default_consume_error_action)
    }
}

impl fmt::Debug for ConsumeErrorClassifier {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ConsumeErrorClassifier")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn consumption(code: RDKafkaErrorCode) -> KafkaError {
        KafkaError::MessageConsumption(code)
    }

    #[test]
    fn default_skips_partition_eof_and_transient_errors() {
        let skipped = [
            KafkaError::PartitionEOF(3),
            consumption(RDKafkaErrorCode::PollExceeded),
            consumption(RDKafkaErrorCode::BrokerTransportFailure),
            consumption(RDKafkaErrorCode::AllBrokersDown),
            consumption(RDKafkaErrorCode::Resolve),
            consumption(RDKafkaErrorCode::NotLeaderForPartition),
            consumption(RDKafkaErrorCode::CoordinatorNotAvailable),
        ];
        for error in skipped {
            assert_eq!(
                default_consume_error_action(&error),
                ConsumeErrorAction::Skip,
                "{error:?}"
            );
        }
    }

    #[test]
    fn default_fails_actionable_errors() {
        let failed = [
            consumption(RDKafkaErrorCode::UnknownTopicOrPartition),
            consumption(RDKafkaErrorCode::TopicAuthorizationFailed),
            consumption(RDKafkaErrorCode::GroupAuthorizationFailed),
            consumption(RDKafkaErrorCode::SSL),
            consumption(RDKafkaErrorCode::AutoOffsetReset),
            KafkaError::MessageConsumptionFatal(RDKafkaErrorCode::Fatal),
            KafkaError::Subscription("topic".to_owned()),
        ];
        for error in failed {
            assert_eq!(
                default_consume_error_action(&error),
                ConsumeErrorAction::Fail,
                "{error:?}"
            );
        }
    }

    #[test]
    fn custom_classifier_cannot_skip_fatal_errors() {
        let classifier = ConsumeErrorClassifier::new(|_| ConsumeErrorAction::Skip);
        assert_eq!(
            classifier.action(&consumption(RDKafkaErrorCode::UnknownTopicOrPartition)),
            ConsumeErrorAction::Skip
        );
        assert_eq!(
            classifier.action(&KafkaError::MessageConsumptionFatal(
                RDKafkaErrorCode::Fatal
            )),
            ConsumeErrorAction::Fail
        );
    }
}
