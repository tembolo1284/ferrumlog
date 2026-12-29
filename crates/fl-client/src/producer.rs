//! A producer whose batches are each written once.

use std::collections::HashMap;

use fl_proto::ProducerError;
use fl_types::{ProducerEpoch, ProducerId, ProducerStamp, Record, Sequence};

use crate::client::Client;
use crate::error::{Error, Result};
use crate::types::{ProducedOnce, Registration};

/// A registered producer.
///
/// Get one from [`Client::producer`](crate::Client::producer). It numbers
/// the batches it sends to each topic and keeps to the rules that make
/// the cluster write every batch once:
///
/// * A topic has one batch on its way at a time. The next one is not
///   sent until the one before it is answered.
/// * A batch that got no answer is sent again exactly as it was, with
///   the same sequence and the same records.
/// * A refusal is final. The one exception is being fenced, which says
///   another instance registered the name, and nothing about the batch.
///
/// # When a send fails
///
/// [`Error::Unavailable`] means no node answered and the batch may or
/// may not be in the topic. It stays with the producer. Give
/// [`Producer::send`] the same batch again, or call
/// [`Producer::resend`], until it is answered.
///
/// A rejection whose [`Error::producer_error`] is
/// [`ProducerError::Fenced`] means another instance has registered under
/// this name. The batch stays with the producer here too, because an
/// earlier try may have written it before the other instance arrived.
/// Whether to take the name back is the caller's decision. Two instances
/// that both always take it back would shut each other out for ever. To
/// take it back, call [`Producer::register_again`] and then send the
/// batch again.
///
/// Any other rejection is final: the batch is dropped and the sequence
/// is not used up. After a refusal about the sequence itself, call
/// [`Producer::register_again`] to learn where the cluster stands.
///
/// # Example
///
/// ```no_run
/// use fl_client::{Client, ClientConfig, Error};
/// use fl_types::Record;
///
/// # async fn example() -> Result<(), Error> {
/// let client = Client::connect(ClientConfig::new(["127.0.0.1:7001"])).await?;
/// let mut producer = client.producer("planck-audit").await?;
/// let batch = vec![Record::new("fill 1")];
/// let written = loop {
///     match producer.send("audit", batch.clone()).await {
///         Ok(written) => break written,
///         // No answer says nothing about the batch. The same batch
///         // goes out again.
///         Err(Error::Unavailable { .. }) => continue,
///         Err(error) => return Err(error),
///     }
/// };
/// println!("written at {}", written.base_offset);
/// # Ok(())
/// # }
/// ```
pub struct Producer {
    client: Client,
    name: String,
    registration: Registration,
    topics: HashMap<String, Cursor>,
}

/// Where the producer stands with one topic.
struct Cursor {
    /// Sequence of the first batch that has not been answered.
    next: Sequence,
    /// The batch that carries `next`, once it has been handed to
    /// `send` and until it is answered or refused for good.
    unsettled: Option<Vec<Record>>,
}

impl Producer {
    pub(crate) fn new(client: Client, name: String, registration: Registration) -> Self {
        Producer {
            client,
            name,
            registration,
            topics: HashMap::new(),
        }
    }

    /// The name the producer registered under.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The producer's id.
    pub fn id(&self) -> ProducerId {
        self.registration.id
    }

    /// The epoch of the producer's latest registration.
    pub fn epoch(&self) -> ProducerEpoch {
        self.registration.epoch
    }

    /// The sequence of the first batch for `topic` that has not been
    /// answered: the one an unanswered batch carries, or else the one
    /// the next new batch will get.
    ///
    /// Right after registering it says how far an earlier instance got:
    /// every batch below it is in the topic.
    pub fn next_sequence(&self, topic: &str) -> Sequence {
        match self.topics.get(topic) {
            Some(cursor) => cursor.next,
            None => self.registration.next_sequence(topic),
        }
    }

    /// The batch for `topic` that was sent and has not been answered, if
    /// there is one.
    pub fn unsettled(&self, topic: &str) -> Option<&[Record]> {
        self.topics.get(topic)?.unsettled.as_deref()
    }

    /// Sends a batch to `topic` and returns once it is committed.
    ///
    /// If an earlier batch for the topic has not been answered, this
    /// must be that same batch, and it is sent again. A different one
    /// fails with [`Error::Unsettled`] and nothing is sent. See the
    /// type's documentation for the other failures.
    pub async fn send(&mut self, topic: &str, records: Vec<Record>) -> Result<ProducedOnce> {
        let next = self.next_sequence(topic);
        let cursor = self.topics.entry(topic.to_owned()).or_insert(Cursor {
            next,
            unsettled: None,
        });
        match &cursor.unsettled {
            Some(unsettled) if *unsettled != records => {
                return Err(Error::Unsettled {
                    topic: topic.to_owned(),
                });
            }
            Some(_) => {}
            // The batch is kept before it goes out. If this call is
            // dropped half way, the batch may have been sent, and it is
            // still here to be sent again.
            None => cursor.unsettled = Some(records.clone()),
        }
        self.settle(topic, next, records).await
    }

    /// Sends the unanswered batch for `topic` again, exactly as it was.
    /// Returns `None`, without sending anything, if there is none.
    pub async fn resend(&mut self, topic: &str) -> Result<Option<ProducedOnce>> {
        let Some(cursor) = self.topics.get(topic) else {
            return Ok(None);
        };
        let Some(records) = cursor.unsettled.clone() else {
            return Ok(None);
        };
        let sequence = cursor.next;
        self.settle(topic, sequence, records).await.map(Some)
    }

    /// Registers the name again. This shuts out every other instance
    /// that uses it, and brings the producer up to date with what the
    /// cluster has from it.
    ///
    /// A batch that has not been answered stays with the producer. Send
    /// it again afterwards: the cluster answers with the batch's offsets
    /// if it was written, and writes it if it was not.
    pub async fn register_again(&mut self) -> Result<()> {
        let registration = self.client.init_producer(&self.name).await?;
        for (topic, cursor) in &mut self.topics {
            // An unanswered batch keeps its sequence. Everywhere else the
            // cluster's count is the one that holds.
            if cursor.unsettled.is_none() {
                cursor.next = registration.next_sequence(topic);
            }
        }
        self.registration = registration;
        Ok(())
    }

    /// Sends the batch with `sequence` and records what came of it.
    async fn settle(
        &mut self,
        topic: &str,
        sequence: Sequence,
        records: Vec<Record>,
    ) -> Result<ProducedOnce> {
        let stamp = ProducerStamp {
            producer: self.registration.id,
            epoch: self.registration.epoch,
            sequence,
        };
        let answer = self.client.produce_idempotent(topic, stamp, records).await;
        // Only this answer says anything about the batch.
        let done = match &answer {
            Ok(_) => true,
            Err(error) => is_final(error),
        };
        if let Some(cursor) = self.topics.get_mut(topic) {
            if done {
                cursor.unsettled = None;
            }
            if answer.is_ok() {
                cursor.next = Sequence::new(sequence.get().saturating_add(1));
            }
        }
        answer
    }
}

/// True if an error settles what became of a batch: the cluster looked
/// at it and turned it down for a reason that will not change.
fn is_final(error: &Error) -> bool {
    let fenced = matches!(error.producer_error(), Some(ProducerError::Fenced { .. }));
    matches!(error, Error::Rejected(_)) && !fenced
}

#[cfg(test)]
mod tests {
    use super::*;
    use fl_proto::producer_error;
    use tonic::Status;

    #[test]
    fn only_a_refusal_other_than_fenced_is_final() {
        let refused = |error| Error::Rejected(producer_error::status(error, "refused"));
        let fenced = ProducerError::Fenced {
            current: ProducerEpoch::new(2),
        };
        assert!(!is_final(&refused(fenced)));
        for error in [
            ProducerError::UnknownProducer,
            ProducerError::OutOfSequence {
                expected: Sequence::new(3),
            },
            ProducerError::SequenceCommitted {
                last: Sequence::new(3),
            },
            ProducerError::SequenceConflict,
            ProducerError::ProducerLimit,
        ] {
            assert!(is_final(&refused(error)), "{error:?}");
        }
        // A refusal that is not about the producer is final as well.
        assert!(is_final(&Error::Rejected(Status::not_found("no topic"))));

        // No answer settles nothing.
        let unknown = Error::Unavailable {
            attempts: 4,
            status: Status::unavailable("no node answered"),
        };
        assert!(!is_final(&unknown));
        assert!(!is_final(&Error::Protocol("a reply was cut short")));
    }
}
