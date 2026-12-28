//! Simulated producers.
//!
//! A producer registers under a name, numbers its batches, and keeps one
//! batch in flight. When no answer comes it sends the same batch again,
//! to any node. It follows the rules a real client has to follow, so
//! anything that goes wrong for it is the cluster's fault:
//!
//! * A new batch is sent only after the one before it is confirmed.
//! * A batch sent again is the same batch: same sequence, same records.
//! * Told that its epoch is out of date, it registers again and goes on
//!   from where the registration says its batches got to.
//! * Only the answer to the call it is waiting on counts. An answer to a
//!   call it gave up on is dropped, as a closed connection would.
//! * Its process can die at any moment. The new one knows the name and
//!   which batches were handed out, registers, and goes on from where
//!   the registration says its batches got to.

use fl_types::{NodeId, Offset, ProducerEpoch, ProducerId, ProducerStamp, Sequence};

/// How long a producer waits for an answer, in ticks. Short enough that
/// a slow answer and the batch sent again are often both under way.
pub(crate) const CALL_TIMEOUT: u64 = 30;
/// How long a producer waits after being told to try elsewhere.
const RETRY_PAUSE: u64 = 2;
/// How long a producer's process takes to come back.
const RESTART_PAUSE: u64 = 5;

/// What a producer asks a node to do.
#[derive(Clone, Debug)]
pub(crate) enum Request {
    /// Register, or register again.
    Register { name: String },
    /// Append one batch. `number` is what the batch's one record holds.
    Produce { stamp: ProducerStamp, number: u64 },
}

/// One request on its way to a node.
#[derive(Clone, Debug)]
pub(crate) struct Call {
    /// Tells this call from every other one.
    pub id: u64,
    /// Index of the producer that made it.
    pub producer: usize,
    pub request: Request,
}

/// What a node answers.
#[derive(Clone, Debug)]
pub(crate) enum Reply {
    /// Nothing was done. Try again, at `hint` if the node named a leader.
    Retry { hint: Option<NodeId> },
    /// The registration was applied. `last` is the producer's most
    /// recent batch in the topic at that moment, and where it is.
    Registered {
        id: ProducerId,
        epoch: ProducerEpoch,
        last: Option<(Sequence, Offset)>,
    },
    /// The batch is in the topic at `offset`, from this call or from an
    /// earlier one.
    Stored { offset: Offset },
    /// The producer's epoch is out of date.
    Fenced,
    /// The node turned the request down for good.
    Refused(String),
}

/// Something in the network between producers and nodes.
#[derive(Clone, Debug)]
pub(crate) enum Packet {
    Request {
        to: NodeId,
        call: Call,
    },
    Reply {
        producer: usize,
        call: u64,
        reply: Reply,
    },
}

/// A batch a producer has sent and not seen confirmed.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct Batch {
    pub sequence: Sequence,
    pub number: u64,
    /// How many times it has been sent.
    pub sends: u32,
}

/// What an answer meant for the producer.
#[derive(Clone, PartialEq, Eq, Debug)]
pub(crate) enum Event {
    /// Nothing the checker needs to see.
    Nothing,
    /// The producer now knows this batch is in the topic at `offset`.
    Confirmed { batch: Batch, offset: Offset },
    /// The cluster told a producer that followed the rules something it
    /// must never hear.
    Broken(String),
}

/// One producer.
#[derive(Clone, Debug)]
pub(crate) struct Producer {
    pub name: String,
    /// The id and epoch from the last registration. `None` before the
    /// first one, and again after a write came back fenced.
    pub handle: Option<(ProducerId, ProducerEpoch)>,
    /// Batches handed out so far, which is also the sequence of the next
    /// new one.
    pub sent: u64,
    /// Batches known to be in the topic.
    pub confirmed: u64,
    pub in_flight: Option<Batch>,
    /// The call being waited on, and the tick at which to give up on it.
    pub waiting: Option<(u64, u64)>,
    /// Do nothing before this tick.
    pub resume_at: u64,
    /// Where a node said the leader is.
    pub hint: Option<NodeId>,
}

impl Producer {
    pub(crate) fn new(name: String) -> Self {
        Producer {
            name,
            handle: None,
            sent: 0,
            confirmed: 0,
            in_flight: None,
            waiting: None,
            resume_at: 0,
            hint: None,
        }
    }

    /// True if the producer may send something at `now`: it is not
    /// pausing, and it either waits on nothing or has waited too long.
    pub(crate) fn is_free(&self, now: u64) -> bool {
        now >= self.resume_at && self.waiting.is_none_or(|(_, deadline)| now >= deadline)
    }

    /// The producer's process dies and a new one takes over.
    ///
    /// The new one has no id, no epoch and no open call. What it keeps
    /// is what a producer has on disk: its name and its own record of
    /// the batches it handed out. Whether the last of those was stored
    /// it does not know. Whatever the old process sent is still on its
    /// way and can arrive later.
    pub(crate) fn restart(&mut self, now: u64) {
        self.handle = None;
        self.waiting = None;
        self.hint = None;
        self.resume_at = now + RESTART_PAUSE;
    }

    /// Takes in the answer to the call the producer is waiting on.
    pub(crate) fn hear(&mut self, reply: Reply, now: u64) -> Event {
        self.waiting = None;
        match reply {
            Reply::Retry { hint } => {
                self.hint = hint;
                self.resume_at = now + RETRY_PAUSE;
                Event::Nothing
            }
            Reply::Fenced => {
                // The batch in flight stays. Registering again says
                // whether it got in.
                self.handle = None;
                Event::Nothing
            }
            Reply::Refused(why) => Event::Broken(why),
            Reply::Stored { offset } => match self.in_flight.take() {
                Some(batch) => {
                    self.confirmed += 1;
                    Event::Confirmed { batch, offset }
                }
                None => Event::Nothing,
            },
            Reply::Registered { id, epoch, last } => {
                self.handle = Some((id, epoch));
                self.resume(last)
            }
        }
    }

    /// Lines the producer up with what a registration says is stored.
    ///
    /// From the registration on, nothing can be stored under an older
    /// epoch. So the batch in flight is either in what the registration
    /// reports, or it is not stored and has to be sent again under the
    /// new epoch.
    fn resume(&mut self, last: Option<(Sequence, Offset)>) -> Event {
        let stored = last.map_or(0, |(sequence, _)| sequence.get() + 1);
        if stored == self.confirmed {
            return Event::Nothing;
        }
        if let (Some(batch), Some((sequence, offset))) = (self.in_flight, last) {
            if sequence == batch.sequence && stored == self.confirmed + 1 {
                self.in_flight = None;
                self.confirmed += 1;
                return Event::Confirmed { batch, offset };
            }
        }
        Event::Broken(format!(
            "registered and was told {stored} of its batches are stored, \
             it has {} confirmed and {:?} in flight",
            self.confirmed, self.in_flight
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn registered(epoch: u32, last: Option<(u64, u64)>) -> Reply {
        Reply::Registered {
            id: ProducerId::new(1),
            epoch: ProducerEpoch::new(epoch),
            last: last.map(|(sequence, offset)| (Sequence::new(sequence), Offset::new(offset))),
        }
    }

    fn batch(sequence: u64) -> Batch {
        Batch {
            sequence: Sequence::new(sequence),
            number: 100 + sequence,
            sends: 1,
        }
    }

    /// A producer with batches 0 and 1 confirmed and batch 2 in flight.
    fn busy() -> Producer {
        let mut producer = Producer::new("p".into());
        producer.handle = Some((ProducerId::new(1), ProducerEpoch::FIRST));
        producer.sent = 3;
        producer.confirmed = 2;
        producer.in_flight = Some(batch(2));
        producer.waiting = Some((7, 40));
        producer
    }

    #[test]
    fn a_producer_waits_for_its_call_and_then_gives_up() {
        let mut producer = Producer::new("p".into());
        assert!(producer.is_free(0));
        producer.waiting = Some((1, 30));
        assert!(!producer.is_free(29));
        assert!(producer.is_free(30));

        assert_eq!(
            producer.hear(
                Reply::Retry {
                    hint: Some(NodeId::new(2))
                },
                10
            ),
            Event::Nothing
        );
        assert_eq!(producer.hint, Some(NodeId::new(2)));
        assert!(!producer.is_free(11));
        assert!(producer.is_free(12));
    }

    #[test]
    fn a_stored_batch_is_confirmed_once() {
        let mut producer = busy();
        let offset = Offset::new(9);
        assert_eq!(
            producer.hear(Reply::Stored { offset }, 5),
            Event::Confirmed {
                batch: batch(2),
                offset
            }
        );
        assert_eq!((producer.confirmed, producer.in_flight), (3, None));
        assert_eq!(producer.hear(Reply::Stored { offset }, 6), Event::Nothing);
        assert_eq!(producer.confirmed, 3);
    }

    #[test]
    fn a_fenced_producer_registers_again_and_resumes() {
        // The batch in flight did not get in. It is sent again.
        let mut producer = busy();
        assert_eq!(producer.hear(Reply::Fenced, 5), Event::Nothing);
        assert_eq!(producer.handle, None);
        assert_eq!(producer.in_flight, Some(batch(2)));
        assert_eq!(
            producer.hear(registered(2, Some((1, 4))), 6),
            Event::Nothing
        );
        assert_eq!(
            producer.handle,
            Some((ProducerId::new(1), ProducerEpoch::new(2)))
        );
        assert_eq!(
            (producer.confirmed, producer.in_flight),
            (2, Some(batch(2)))
        );

        // The batch in flight did get in. The registration confirms it.
        let mut producer = busy();
        producer.hear(Reply::Fenced, 5);
        assert_eq!(
            producer.hear(registered(2, Some((2, 6))), 6),
            Event::Confirmed {
                batch: batch(2),
                offset: Offset::new(6)
            }
        );
        assert_eq!((producer.confirmed, producer.in_flight), (3, None));
    }

    #[test]
    fn a_restarted_producer_registers_and_resumes() {
        let mut producer = busy();
        producer.hint = Some(NodeId::new(2));
        producer.restart(10);
        assert_eq!(
            (producer.handle, producer.waiting, producer.hint),
            (None, None, None)
        );
        assert!(!producer.is_free(14));
        assert!(producer.is_free(15));
        // Its own record of what it handed out is still there.
        assert_eq!((producer.sent, producer.in_flight), (3, Some(batch(2))));

        // The batch the old process sent got in after all.
        assert_eq!(
            producer.hear(registered(2, Some((2, 6))), 16),
            Event::Confirmed {
                batch: batch(2),
                offset: Offset::new(6)
            }
        );
        assert_eq!((producer.confirmed, producer.in_flight), (3, None));
    }

    #[test]
    fn answers_a_rule_following_producer_must_never_get() {
        let mut producer = busy();
        assert!(matches!(
            producer.hear(Reply::Refused("no".into()), 5),
            Event::Broken(_)
        ));
        // Fewer batches stored than the producer had confirmed.
        for last in [None, Some((0, 0))] {
            let mut producer = busy();
            assert!(matches!(
                producer.hear(registered(2, last), 5),
                Event::Broken(_)
            ));
        }
        // More batches stored than it ever sent.
        let mut producer = busy();
        assert!(matches!(
            producer.hear(registered(2, Some((3, 8))), 5),
            Event::Broken(_)
        ));
        // A fresh producer registers with nothing stored.
        let mut fresh = Producer::new("p".into());
        assert_eq!(fresh.hear(registered(1, None), 5), Event::Nothing);
    }
}
