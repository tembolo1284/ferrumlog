//! Why a producer's request was refused.
//!
//! A registration or a stamped write that the state machine turns down
//! fails with an ordinary gRPC status. The status also names the refusal
//! in response metadata, so a client can act on it without reading the
//! message: register again when it has been fenced, and stop on anything
//! else.
//!
//! The server side builds the status with [`status`]. The client side
//! reads it back with [`from_status`].

use fl_types::{ProducerEpoch, Sequence};
use tonic::metadata::MetadataValue;
use tonic::{Code, Status};

/// Metadata key that names the refusal. Always present on one.
pub const PRODUCER_ERROR_KEY: &str = "ferrumlog-producer-error";

/// Metadata key holding the producer's epoch on record, as a decimal
/// number. Present on [`ProducerError::Fenced`].
pub const PRODUCER_EPOCH_KEY: &str = "ferrumlog-producer-epoch";

/// Metadata key holding a sequence as a decimal number. Present on
/// [`ProducerError::OutOfSequence`] and
/// [`ProducerError::SequenceCommitted`].
pub const PRODUCER_SEQUENCE_KEY: &str = "ferrumlog-producer-sequence";

/// A refusal that concerns the producer, not the topic or the node.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ProducerError {
    /// The producer id is not registered.
    UnknownProducer,
    /// The write carried an epoch other than the one on record. Another
    /// instance has registered under the same name since.
    Fenced {
        /// The producer's epoch on record.
        current: ProducerEpoch,
    },
    /// The batch skips ahead of the ones applied so far.
    OutOfSequence {
        /// The sequence the next batch must carry.
        expected: Sequence,
    },
    /// The batch is older than the last one applied. It was applied
    /// once, and its offsets are no longer kept.
    SequenceCommitted {
        /// Sequence of the last batch applied.
        last: Sequence,
    },
    /// The last sequence was sent again with different records.
    SequenceConflict,
    /// No room for another producer, or for another producer and topic
    /// pair.
    ProducerLimit,
}

impl ProducerError {
    /// The gRPC code a refusal of this kind is sent with.
    ///
    /// None of them is a code a client retries on its own, so a refused
    /// request is never sent again without the caller deciding to.
    pub fn code(self) -> Code {
        match self {
            ProducerError::UnknownProducer => Code::NotFound,
            ProducerError::Fenced { .. } => Code::FailedPrecondition,
            ProducerError::OutOfSequence { .. } => Code::OutOfRange,
            ProducerError::SequenceCommitted { .. } => Code::AlreadyExists,
            ProducerError::SequenceConflict => Code::InvalidArgument,
            ProducerError::ProducerLimit => Code::ResourceExhausted,
        }
    }

    /// The value of [`PRODUCER_ERROR_KEY`] for this kind.
    fn name(self) -> &'static str {
        match self {
            ProducerError::UnknownProducer => "unknown-producer",
            ProducerError::Fenced { .. } => "fenced",
            ProducerError::OutOfSequence { .. } => "out-of-sequence",
            ProducerError::SequenceCommitted { .. } => "sequence-committed",
            ProducerError::SequenceConflict => "sequence-conflict",
            ProducerError::ProducerLimit => "producer-limit",
        }
    }
}

/// Builds the status a node returns when it refuses a producer.
pub fn status(error: ProducerError, message: impl Into<String>) -> Status {
    let mut status = Status::new(error.code(), message);
    let metadata = status.metadata_mut();
    metadata.insert(PRODUCER_ERROR_KEY, MetadataValue::from_static(error.name()));
    match error {
        ProducerError::Fenced { current } => {
            metadata.insert(PRODUCER_EPOCH_KEY, MetadataValue::from(current.get()));
        }
        ProducerError::OutOfSequence { expected: sequence }
        | ProducerError::SequenceCommitted { last: sequence } => {
            metadata.insert(PRODUCER_SEQUENCE_KEY, MetadataValue::from(sequence.get()));
        }
        ProducerError::UnknownProducer
        | ProducerError::SequenceConflict
        | ProducerError::ProducerLimit => {}
    }
    status
}

/// Reads the refusal back from a status built by [`status`].
///
/// Returns `None` for any other status, and for one whose metadata does
/// not hold together: an unknown name, a missing or garbled number, or a
/// code that does not belong to the name.
pub fn from_status(status: &Status) -> Option<ProducerError> {
    let metadata = status.metadata();
    let number = |key: &str| -> Option<u64> { metadata.get(key)?.to_str().ok()?.parse().ok() };
    let error = match metadata.get(PRODUCER_ERROR_KEY)?.to_str().ok()? {
        "unknown-producer" => ProducerError::UnknownProducer,
        "fenced" => {
            let current = u32::try_from(number(PRODUCER_EPOCH_KEY)?).ok()?;
            ProducerError::Fenced {
                current: ProducerEpoch::new(current),
            }
        }
        "out-of-sequence" => ProducerError::OutOfSequence {
            expected: Sequence::new(number(PRODUCER_SEQUENCE_KEY)?),
        },
        "sequence-committed" => ProducerError::SequenceCommitted {
            last: Sequence::new(number(PRODUCER_SEQUENCE_KEY)?),
        },
        "sequence-conflict" => ProducerError::SequenceConflict,
        "producer-limit" => ProducerError::ProducerLimit,
        _ => return None,
    };
    (status.code() == error.code()).then_some(error)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::redirect;

    fn every_kind() -> [ProducerError; 6] {
        [
            ProducerError::UnknownProducer,
            ProducerError::Fenced {
                current: ProducerEpoch::new(u32::MAX),
            },
            ProducerError::OutOfSequence {
                expected: Sequence::new(5),
            },
            ProducerError::SequenceCommitted {
                last: Sequence::new(u64::MAX),
            },
            ProducerError::SequenceConflict,
            ProducerError::ProducerLimit,
        ]
    }

    #[test]
    fn every_kind_round_trips() {
        for error in every_kind() {
            let sent = status(error, "refused");
            assert_eq!(sent.code(), error.code(), "{error:?}");
            assert_eq!(sent.message(), "refused");
            assert_eq!(from_status(&sent), Some(error));
        }
    }

    #[test]
    fn every_kind_has_its_own_name_and_code() {
        let kinds = every_kind();
        for (i, a) in kinds.iter().enumerate() {
            for b in &kinds[i + 1..] {
                assert_ne!(a.name(), b.name());
                assert_ne!(a.code(), b.code(), "{a:?} and {b:?}");
            }
        }
    }

    #[test]
    fn a_refusal_is_not_a_redirect() {
        // Being fenced shares its code with "not the leader". The
        // metadata is what tells the two apart, in both directions.
        let fenced = status(
            ProducerError::Fenced {
                current: ProducerEpoch::new(2),
            },
            "fenced",
        );
        assert!(!redirect::is_not_leader(&fenced));
        assert_eq!(from_status(&redirect::not_leader(None)), None);
    }

    #[test]
    fn other_statuses_carry_no_refusal() {
        assert_eq!(from_status(&Status::not_found("no such topic")), None);
        assert_eq!(from_status(&Status::unavailable("try later")), None);
    }

    #[test]
    fn the_code_must_match_the_name() {
        let mut wrong_code = Status::unavailable("try later");
        wrong_code.metadata_mut().insert(
            PRODUCER_ERROR_KEY,
            MetadataValue::from_static("sequence-conflict"),
        );
        assert_eq!(from_status(&wrong_code), None);
    }

    #[test]
    fn an_unknown_name_is_not_a_refusal() {
        let mut unknown = Status::not_found("refused");
        unknown.metadata_mut().insert(
            PRODUCER_ERROR_KEY,
            MetadataValue::from_static("something-new"),
        );
        assert_eq!(from_status(&unknown), None);
    }

    #[test]
    fn a_missing_or_garbled_number_is_not_a_refusal() {
        let fenced = ProducerError::Fenced {
            current: ProducerEpoch::new(2),
        };
        let mut missing = status(fenced, "fenced");
        missing.metadata_mut().remove(PRODUCER_EPOCH_KEY);
        assert_eq!(from_status(&missing), None);

        // An epoch is 32 bits wide.
        let mut too_big = status(fenced, "fenced");
        too_big.metadata_mut().insert(
            PRODUCER_EPOCH_KEY,
            MetadataValue::from(u64::from(u32::MAX) + 1),
        );
        assert_eq!(from_status(&too_big), None);

        let skipped = ProducerError::OutOfSequence {
            expected: Sequence::new(5),
        };
        let mut garbled = status(skipped, "skipped");
        garbled.metadata_mut().insert(
            PRODUCER_SEQUENCE_KEY,
            MetadataValue::from_static("not-a-number"),
        );
        assert_eq!(from_status(&garbled), None);
    }
}
