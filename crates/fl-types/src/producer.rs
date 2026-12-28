//! Producer names, and the stamp that makes a write safe to send again.

use std::fmt;
use std::str::FromStr;

use crate::error::{Error, Result};
use crate::ids::{ProducerEpoch, ProducerId, Sequence};
use crate::topic;

/// Longest allowed producer name, in bytes.
pub const MAX_PRODUCER_NAME_LEN: usize = 255;

/// A validated producer name.
///
/// The rules are the ones for topic names: 1 to
/// [`MAX_PRODUCER_NAME_LEN`] ASCII characters drawn from letters, digits,
/// `.`, `_`, and `-`.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct ProducerName(String);

impl ProducerName {
    /// Validates and wraps a name.
    pub fn new(name: impl Into<String>) -> Result<Self> {
        let name = name.into();
        match topic::check(&name) {
            Ok(()) => Ok(ProducerName(name)),
            Err(reason) => Err(Error::InvalidProducerName { name, reason }),
        }
    }

    /// The name as a string slice.
    #[inline]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Unwraps the name.
    #[inline]
    pub fn into_string(self) -> String {
        self.0
    }
}

impl fmt::Display for ProducerName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for ProducerName {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl FromStr for ProducerName {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        ProducerName::new(s)
    }
}

impl TryFrom<String> for ProducerName {
    type Error = Error;

    fn try_from(name: String) -> Result<Self> {
        ProducerName::new(name)
    }
}

/// Identifies one batch from one producer.
///
/// The state machine uses it to recognize a batch it has already applied,
/// so sending the same batch again cannot write it twice.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct ProducerStamp {
    /// The producer, as assigned when it registered.
    pub producer: ProducerId,
    /// The epoch the producer was given when it last registered.
    pub epoch: ProducerEpoch,
    /// Position of the batch among this producer's batches for the topic.
    pub sequence: Sequence,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_follow_the_topic_rules() {
        for name in ["planck-audit", "pauli.fills_v1", "a"] {
            let producer = ProducerName::new(name).unwrap();
            assert_eq!(producer.as_str(), name);
            assert_eq!(producer.to_string(), name);
        }
        for name in ["", ".", "..", "has space", "a/b"] {
            let err = ProducerName::new(name).unwrap_err();
            assert!(
                matches!(err, Error::InvalidProducerName { .. }),
                "{name:?} gave {err:?}"
            );
        }
        assert!(ProducerName::new("x".repeat(MAX_PRODUCER_NAME_LEN)).is_ok());
        assert!(ProducerName::new("x".repeat(MAX_PRODUCER_NAME_LEN + 1)).is_err());
    }

    #[test]
    fn parses_from_str() {
        let producer: ProducerName = "planck-audit".parse().unwrap();
        assert_eq!(producer.into_string(), "planck-audit");
        assert!("bad name".parse::<ProducerName>().is_err());
    }

    #[test]
    fn counters_stop_instead_of_wrapping() {
        assert_eq!(ProducerEpoch::FIRST.next(), Some(ProducerEpoch::new(2)));
        assert_eq!(ProducerEpoch::new(u32::MAX).next(), None);
        assert_eq!(Sequence::ZERO.next(), Some(Sequence::new(1)));
        assert_eq!(Sequence::new(u64::MAX).next(), None);
    }
}
