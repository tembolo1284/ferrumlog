//! Producers, and the table that makes their writes safe to send again.
//!
//! A producer registers under a name and is given an id and an epoch.
//! Registering again raises the epoch, which shuts out any older
//! instance still using the previous one. For each topic it writes to,
//! a producer numbers its batches 0, 1, 2 and so on. That number is the
//! sequence.
//!
//! The table keeps one row per producer and topic: the last sequence
//! applied, where its records went, and a fingerprint of what they were.
//! That is enough to settle every stamped batch:
//!
//! ```text
//! sequence is the next one         append it and move the row forward
//! sequence equals the last one     a repeat: answer with the same offsets
//!   ... but different records      SequenceConflict
//! sequence is older than the last  SequenceCommitted
//! sequence skips ahead             OutOfSequence
//! epoch is not the current one     ProducerFenced
//! producer id is not registered    UnknownProducer
//! ```
//!
//! The table is part of [`TopicState`](crate::TopicState) and changes only
//! when a committed entry is applied. Every node applies the same entries,
//! so every node holds the same table, and a node that restarts rebuilds
//! it by replaying the log. Nothing here lives in the leader alone.
//!
//! # Bounds
//!
//! A row never grows, and rows are never dropped. There is no clock here
//! to expire them by, and forgetting a row would let an old batch be
//! written a second time. Memory is bounded by counting instead: at most
//! [`MAX_PRODUCERS`] producers and [`MAX_PRODUCER_ROWS`] rows.

use std::collections::BTreeMap;

use fl_types::{
    Offset, ProducerEpoch, ProducerId, ProducerName, ProducerStamp, Record, Sequence, TopicId,
};

use crate::state::{Applied, Rejection};

/// Largest number of producers a cluster may register.
pub const MAX_PRODUCERS: usize = 1_024;

/// Largest number of producer and topic pairs the cluster keeps a row
/// for. A row is about 32 bytes.
pub const MAX_PRODUCER_ROWS: usize = 65_536;

/// A registered producer and how far it has written.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct ProducerInfo {
    /// The producer's id.
    pub id: ProducerId,
    /// The producer's name.
    pub name: ProducerName,
    /// The epoch given by the most recent registration.
    pub epoch: ProducerEpoch,
    /// One item per topic the producer has written to, in topic id order.
    pub topics: Vec<ProducerTopic>,
}

/// The last batch a producer wrote to one topic.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct ProducerTopic {
    /// The topic.
    pub topic: TopicId,
    /// Sequence of the last batch applied. The next batch must carry the
    /// following one.
    pub last_sequence: Sequence,
    /// Offset given to the first record of that batch.
    pub last_base_offset: Offset,
    /// Number of records in that batch.
    pub last_count: u32,
}

/// What the table says about one stamped batch.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Verdict {
    /// The batch is the next one. Append it.
    Append,
    /// The batch was applied before, with these offsets.
    Duplicate {
        /// Offset given to the first record when it was applied.
        base_offset: Offset,
        /// Number of records it had.
        count: u32,
    },
    /// The batch must not be applied.
    Reject(Rejection),
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct Row {
    last: Sequence,
    base_offset: Offset,
    count: u32,
    fingerprint: u64,
}

#[derive(Clone, PartialEq, Eq, Debug)]
struct Producer {
    name: ProducerName,
    epoch: ProducerEpoch,
    /// A `BTreeMap` so iteration order is the same on every node.
    rows: BTreeMap<TopicId, Row>,
}

/// Every registered producer and its rows.
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub(crate) struct Producers {
    /// Indexed by producer id minus one. Producers are never removed.
    list: Vec<Producer>,
    by_name: BTreeMap<String, ProducerId>,
    /// Rows summed over every producer.
    rows: usize,
}

impl Producers {
    pub(crate) fn len(&self) -> usize {
        self.list.len()
    }

    pub(crate) fn id(&self, name: &str) -> Option<ProducerId> {
        self.by_name.get(name).copied()
    }

    fn get(&self, id: ProducerId) -> Option<&Producer> {
        let slot = (id.get() as usize).checked_sub(1)?;
        self.list.get(slot)
    }

    pub(crate) fn info(&self, id: ProducerId) -> Option<ProducerInfo> {
        let producer = self.get(id)?;
        let topics = producer
            .rows
            .iter()
            .map(|(topic, row)| ProducerTopic {
                topic: *topic,
                last_sequence: row.last,
                last_base_offset: row.base_offset,
                last_count: row.count,
            })
            .collect();
        Some(ProducerInfo {
            id,
            name: producer.name.clone(),
            epoch: producer.epoch,
            topics,
        })
    }

    /// Applies a registration.
    pub(crate) fn register(&mut self, name: &ProducerName) -> Applied {
        if let Some(id) = self.id(name.as_str()) {
            let slot = id.get() as usize - 1;
            let producer = &mut self.list[slot];
            return match producer.epoch.next() {
                Some(epoch) => {
                    producer.epoch = epoch;
                    Applied::ProducerReady { id, epoch }
                }
                // Four billion registrations of one name. Refusing is
                // better than letting the epoch wrap around to an old one.
                None => Applied::Rejected(Rejection::ProducerLimit),
            };
        }
        if self.list.len() >= MAX_PRODUCERS {
            return Applied::Rejected(Rejection::ProducerLimit);
        }
        // `MAX_PRODUCERS` keeps the slot far below `u32::MAX`.
        let id = ProducerId::new(self.list.len() as u32 + 1);
        self.list.push(Producer {
            name: name.clone(),
            epoch: ProducerEpoch::FIRST,
            rows: BTreeMap::new(),
        });
        self.by_name.insert(name.as_str().to_owned(), id);
        Applied::ProducerReady {
            id,
            epoch: ProducerEpoch::FIRST,
        }
    }

    /// Decides what to do with a stamped batch of `count` records for
    /// `topic`. Changes nothing.
    pub(crate) fn check(
        &self,
        stamp: ProducerStamp,
        topic: TopicId,
        count: u32,
        fingerprint: u64,
    ) -> Verdict {
        let Some(producer) = self.get(stamp.producer) else {
            return Verdict::Reject(Rejection::UnknownProducer(stamp.producer));
        };
        if stamp.epoch != producer.epoch {
            return Verdict::Reject(Rejection::ProducerFenced {
                current: producer.epoch,
            });
        }
        let Some(row) = producer.rows.get(&topic) else {
            if stamp.sequence != Sequence::ZERO {
                return Verdict::Reject(Rejection::OutOfSequence {
                    expected: Sequence::ZERO,
                });
            }
            if self.rows >= MAX_PRODUCER_ROWS {
                return Verdict::Reject(Rejection::ProducerLimit);
            }
            return Verdict::Append;
        };

        if stamp.sequence == row.last {
            if count == row.count && fingerprint == row.fingerprint {
                return Verdict::Duplicate {
                    base_offset: row.base_offset,
                    count: row.count,
                };
            }
            return Verdict::Reject(Rejection::SequenceConflict);
        }
        if stamp.sequence < row.last {
            return Verdict::Reject(Rejection::SequenceCommitted { last: row.last });
        }
        match row.last.next() {
            Some(next) if stamp.sequence == next => Verdict::Append,
            Some(next) => Verdict::Reject(Rejection::OutOfSequence { expected: next }),
            // The counter is exhausted, so nothing can follow.
            None => Verdict::Reject(Rejection::OutOfSequence { expected: row.last }),
        }
    }

    /// Records that the batch `check` approved was appended at
    /// `base_offset`.
    pub(crate) fn record(
        &mut self,
        stamp: ProducerStamp,
        topic: TopicId,
        base_offset: Offset,
        count: u32,
        fingerprint: u64,
    ) {
        let Some(slot) = (stamp.producer.get() as usize).checked_sub(1) else {
            return;
        };
        let Some(producer) = self.list.get_mut(slot) else {
            return;
        };
        let row = Row {
            last: stamp.sequence,
            base_offset,
            count,
            fingerprint,
        };
        if producer.rows.insert(topic, row).is_none() {
            self.rows += 1;
        }
    }
}

/// A 64-bit FNV-1a hash of what a batch's records hold.
///
/// Timestamps are left out. The leader fills in the ones the producer
/// left unset, so the same batch sent twice can carry different ones.
/// This guards against a sequence reused by mistake. It is not a defence
/// against someone crafting a collision.
pub(crate) fn fingerprint(records: &[Record]) -> u64 {
    const OFFSET: u64 = 0xCBF2_9CE4_8422_2325;
    const PRIME: u64 = 0x0100_0000_01B3;

    fn mix(hash: u64, bytes: &[u8]) -> u64 {
        bytes.iter().fold(hash, |hash, byte| {
            (hash ^ u64::from(*byte)).wrapping_mul(PRIME)
        })
    }
    // Lengths go in before the bytes, so moving a byte from one field to
    // the next changes the hash.
    fn field(hash: u64, bytes: &[u8]) -> u64 {
        mix(mix(hash, &(bytes.len() as u64).to_le_bytes()), bytes)
    }

    let mut hash = mix(OFFSET, &(records.len() as u64).to_le_bytes());
    for record in records {
        hash = match &record.key {
            Some(key) => field(mix(hash, &[1]), key),
            None => mix(hash, &[0]),
        };
        hash = field(hash, &record.value);
    }
    hash
}

#[cfg(test)]
mod tests {
    use super::*;
    use fl_types::Timestamp;

    #[test]
    fn the_fingerprint_follows_content_and_ignores_timestamps() {
        let base = vec![Record::new("ab").with_key("k"), Record::new("c")];
        let same = vec![
            Record::new("ab")
                .with_key("k")
                .with_timestamp(Timestamp::from_millis(7)),
            Record::new("c").with_timestamp(Timestamp::from_millis(9)),
        ];
        assert_eq!(fingerprint(&base), fingerprint(&same));

        let different = [
            vec![Record::new("ab").with_key("k")],
            vec![Record::new("ab").with_key("k"), Record::new("d")],
            vec![Record::new("ab"), Record::new("c")],
            vec![Record::new("ab").with_key(""), Record::new("c")],
            vec![Record::new("a").with_key("kb"), Record::new("c")],
            vec![Record::new("abc").with_key("k"), Record::new("")],
            vec![Record::new("c"), Record::new("ab").with_key("k")],
            vec![],
        ];
        for records in &different {
            assert_ne!(fingerprint(&base), fingerprint(records), "{records:?}");
        }
    }

    #[test]
    fn a_missing_key_and_an_empty_key_differ() {
        let without = vec![Record::new("v")];
        let with_empty = vec![Record::new("v").with_key("")];
        assert_ne!(fingerprint(&without), fingerprint(&with_empty));
    }
}
