//! Tests for producers and the sequence rules.

use fl_storage::LogConfig;
use fl_types::{
    Command, LogEntry, LogIndex, Offset, ProducerEpoch, ProducerId, ProducerStamp, Record,
    RecordBatch, Sequence, Term, Timestamp, TopicId,
};

use crate::producers::{ProducerTopic, MAX_PRODUCERS, MAX_PRODUCER_ROWS};
use crate::testutil::{append, create, init, stamp, stamped, TempDir};
use crate::{Applied, Error, FetchLimits, IdempotentProduce, Rejection, Standalone, TopicState};

fn ts(ms: u64) -> Timestamp {
    Timestamp::from_millis(ms)
}

/// Topics `audit` (id 1) and `fills` (id 2), and producer `planck`
/// (id 1, epoch 1).
fn ready() -> TopicState {
    let mut state = TopicState::new();
    state.apply(&create(1, "audit")).unwrap();
    state.apply(&create(2, "fills")).unwrap();
    assert_eq!(
        state.apply(&init(3, "planck")).unwrap(),
        Applied::ProducerReady {
            id: ProducerId::new(1),
            epoch: ProducerEpoch::FIRST
        }
    );
    state
}

fn next_index(state: &TopicState) -> u64 {
    state.applied().next().get()
}

/// Applies a stamped batch of `count` records at the next log index.
fn put(state: &mut TopicState, topic: u32, stamp: ProducerStamp, count: usize) -> Applied {
    let index = next_index(state);
    state.apply(&stamped(index, topic, stamp, count)).unwrap()
}

/// Applies a stamped batch with records of the caller's choosing.
fn put_records(
    state: &mut TopicState,
    topic: u32,
    stamp: ProducerStamp,
    records: Vec<Record>,
) -> Applied {
    let batch = RecordBatch::new(TopicId::new(topic), records).with_producer(stamp);
    let entry = LogEntry::new(
        Term::new(1),
        LogIndex::new(next_index(state)),
        Command::Append(batch),
    );
    state.apply(&entry).unwrap()
}

/// The records `stamped` puts in a batch.
fn records_of(stamp: ProducerStamp, count: usize) -> Vec<Record> {
    let entry = stamped(1, 1, stamp, count);
    match entry.command {
        Command::Append(batch) => batch.records,
        _ => unreachable!("stamped builds an append"),
    }
}

fn appended(topic: u32, base: u64, count: u32) -> Applied {
    Applied::Appended {
        topic: TopicId::new(topic),
        base_offset: Offset::new(base),
        count,
    }
}

fn duplicate(topic: u32, base: u64, count: u32) -> Applied {
    Applied::Duplicate {
        topic: TopicId::new(topic),
        base_offset: Offset::new(base),
        count,
    }
}

fn high_watermark(state: &TopicState, topic: u32) -> u64 {
    state.high_watermark(TopicId::new(topic)).unwrap().get()
}

// ---- registration ---------------------------------------------------------

#[test]
fn registering_assigns_an_id_and_raises_the_epoch() {
    let mut state = ready();
    assert_eq!(
        state.apply(&init(4, "pauli")).unwrap(),
        Applied::ProducerReady {
            id: ProducerId::new(2),
            epoch: ProducerEpoch::FIRST
        }
    );
    assert_eq!(
        state.apply(&init(5, "planck")).unwrap(),
        Applied::ProducerReady {
            id: ProducerId::new(1),
            epoch: ProducerEpoch::new(2)
        }
    );
    assert_eq!(state.producer_count(), 2);
    assert_eq!(state.producer_id("planck"), Some(ProducerId::new(1)));
    assert_eq!(state.producer_id("pauli"), Some(ProducerId::new(2)));
    assert_eq!(state.producer_id("dirac"), None);

    let info = state.producer(ProducerId::new(1)).unwrap();
    assert_eq!(info.name.as_str(), "planck");
    assert_eq!(info.epoch, ProducerEpoch::new(2));
    assert!(info.topics.is_empty());
    assert_eq!(state.producer(ProducerId::new(0)), None);
    assert_eq!(state.producer(ProducerId::new(3)), None);
}

#[test]
fn the_producer_limit_holds() {
    let mut state = TopicState::new();
    for n in 0..MAX_PRODUCERS {
        let applied = state.apply(&init(n as u64 + 1, &format!("p{n}"))).unwrap();
        assert!(matches!(applied, Applied::ProducerReady { .. }), "{n}");
    }
    let index = next_index(&state);
    assert_eq!(
        state.apply(&init(index, "one-more")).unwrap(),
        Applied::Rejected(Rejection::ProducerLimit)
    );
    assert_eq!(state.producer_count(), MAX_PRODUCERS);
    // Preparing does not judge the limit. This node may be behind, so
    // only applying can.
    assert!(state.prepare_init_producer("another").is_ok());

    // A producer that already exists can still register again.
    assert_eq!(
        state.apply(&init(index + 1, "p7")).unwrap(),
        Applied::ProducerReady {
            id: ProducerId::new(8),
            epoch: ProducerEpoch::new(2)
        }
    );
}

#[test]
fn prepare_init_producer_checks_the_name() {
    let state = ready();
    let command = state.prepare_init_producer("pauli").unwrap();
    assert_eq!(command.kind(), "init_producer");
    assert!(matches!(
        state.prepare_init_producer("not a name"),
        Err(Error::Invalid(fl_types::Error::InvalidProducerName { .. }))
    ));
}

// ---- the sequence rules ---------------------------------------------------

#[test]
fn batches_in_sequence_are_appended() {
    let mut state = ready();
    assert_eq!(put(&mut state, 1, stamp(1, 1, 0), 2), appended(1, 0, 2));
    assert_eq!(put(&mut state, 1, stamp(1, 1, 1), 1), appended(1, 2, 1));
    assert_eq!(put(&mut state, 1, stamp(1, 1, 2), 3), appended(1, 3, 3));
    assert_eq!(high_watermark(&state, 1), 6);

    let info = state.producer(ProducerId::new(1)).unwrap();
    assert_eq!(
        info.topics,
        [ProducerTopic {
            topic: TopicId::new(1),
            last_sequence: Sequence::new(2),
            last_base_offset: Offset::new(3),
            last_count: 3,
        }]
    );
}

#[test]
fn a_repeat_returns_the_first_offsets_and_appends_nothing() {
    let mut state = ready();
    assert_eq!(put(&mut state, 1, stamp(1, 1, 0), 2), appended(1, 0, 2));
    let applied = state.applied();

    for _ in 0..3 {
        assert_eq!(put(&mut state, 1, stamp(1, 1, 0), 2), duplicate(1, 0, 2));
    }
    assert_eq!(high_watermark(&state, 1), 2);
    assert_eq!(state.topic(TopicId::new(1)).unwrap().batches.len(), 1);
    // A repeat that reached the log still uses a log index.
    assert_eq!(state.applied().entries_since(applied), 3);

    // The producer carries on from where it was.
    assert_eq!(put(&mut state, 1, stamp(1, 1, 1), 1), appended(1, 2, 1));
    assert_eq!(put(&mut state, 1, stamp(1, 1, 1), 1), duplicate(1, 2, 1));
}

#[test]
fn the_first_batch_must_be_sequence_zero() {
    let mut state = ready();
    assert_eq!(
        put(&mut state, 1, stamp(1, 1, 1), 1),
        Applied::Rejected(Rejection::OutOfSequence {
            expected: Sequence::ZERO
        })
    );
    assert_eq!(high_watermark(&state, 1), 0);
    assert!(state
        .producer(ProducerId::new(1))
        .unwrap()
        .topics
        .is_empty());
    assert_eq!(put(&mut state, 1, stamp(1, 1, 0), 1), appended(1, 0, 1));
}

#[test]
fn a_gap_is_rejected_and_names_what_is_expected() {
    let mut state = ready();
    put(&mut state, 1, stamp(1, 1, 0), 1);
    for sequence in [2, 3, u64::MAX] {
        assert_eq!(
            put(&mut state, 1, stamp(1, 1, sequence), 1),
            Applied::Rejected(Rejection::OutOfSequence {
                expected: Sequence::new(1)
            }),
            "sequence {sequence}"
        );
    }
    assert_eq!(high_watermark(&state, 1), 1);
    assert_eq!(put(&mut state, 1, stamp(1, 1, 1), 1), appended(1, 1, 1));
    assert_eq!(put(&mut state, 1, stamp(1, 1, 2), 1), appended(1, 2, 1));
}

#[test]
fn an_older_batch_is_reported_as_committed() {
    let mut state = ready();
    for sequence in 0..3 {
        put(&mut state, 1, stamp(1, 1, sequence), 2);
    }
    for sequence in 0..2 {
        assert_eq!(
            put(&mut state, 1, stamp(1, 1, sequence), 2),
            Applied::Rejected(Rejection::SequenceCommitted {
                last: Sequence::new(2)
            }),
            "sequence {sequence}"
        );
    }
    assert_eq!(high_watermark(&state, 1), 6);
}

#[test]
fn a_reused_sequence_with_other_records_is_a_conflict() {
    let mut state = ready();
    let first = stamp(1, 1, 0);
    assert_eq!(put(&mut state, 1, first, 2), appended(1, 0, 2));

    let conflict = Applied::Rejected(Rejection::SequenceConflict);
    // A different number of records.
    assert_eq!(put(&mut state, 1, first, 3), conflict);
    // The same number, with one value changed.
    let mut changed = records_of(first, 2);
    changed[1].value.push(b'!');
    assert_eq!(put_records(&mut state, 1, first, changed), conflict);
    // The same values, with a key added.
    let mut keyed = records_of(first, 2);
    keyed[0].key = Some(Vec::new());
    assert_eq!(put_records(&mut state, 1, first, keyed), conflict);

    assert_eq!(high_watermark(&state, 1), 2);
    // The true repeat is still recognized afterwards.
    assert_eq!(put(&mut state, 1, first, 2), duplicate(1, 0, 2));
}

#[test]
fn timestamps_do_not_turn_a_repeat_into_a_conflict() {
    let mut state = ready();
    let first = stamp(1, 1, 0);
    let at = |ms: u64| -> Vec<Record> {
        records_of(first, 2)
            .into_iter()
            .map(|record| record.with_timestamp(ts(ms)))
            .collect()
    };
    // Two leaders stamp the same batch at different times.
    assert_eq!(
        put_records(&mut state, 1, first, at(1_000)),
        appended(1, 0, 2)
    );
    assert_eq!(
        put_records(&mut state, 1, first, at(2_000)),
        duplicate(1, 0, 2)
    );
}

#[test]
fn registering_again_shuts_out_the_older_instance() {
    let mut state = ready();
    assert_eq!(put(&mut state, 1, stamp(1, 1, 0), 2), appended(1, 0, 2));

    let index = next_index(&state);
    state.apply(&init(index, "planck")).unwrap();
    let fenced = Applied::Rejected(Rejection::ProducerFenced {
        current: ProducerEpoch::new(2),
    });

    // The old instance can neither go on nor repeat itself.
    assert_eq!(put(&mut state, 1, stamp(1, 1, 1), 1), fenced);
    assert_eq!(put(&mut state, 1, stamp(1, 1, 0), 2), fenced);
    // An epoch nobody was given is refused the same way.
    assert_eq!(put(&mut state, 1, stamp(1, 3, 1), 1), fenced);
    assert_eq!(high_watermark(&state, 1), 2);

    // The new instance may not know whether its predecessor's last batch
    // made it. Sending it again is safe, and then it carries on.
    assert_eq!(put(&mut state, 1, stamp(1, 2, 0), 2), duplicate(1, 0, 2));
    assert_eq!(put(&mut state, 1, stamp(1, 2, 1), 1), appended(1, 2, 1));
}

#[test]
fn sequences_are_kept_per_producer_and_per_topic() {
    let mut state = ready();
    let index = next_index(&state);
    state.apply(&init(index, "pauli")).unwrap();

    assert_eq!(put(&mut state, 1, stamp(1, 1, 0), 2), appended(1, 0, 2));
    assert_eq!(put(&mut state, 2, stamp(1, 1, 0), 1), appended(2, 0, 1));
    assert_eq!(put(&mut state, 1, stamp(2, 1, 0), 3), appended(1, 2, 3));
    assert_eq!(put(&mut state, 1, stamp(1, 1, 1), 1), appended(1, 5, 1));
    assert_eq!(put(&mut state, 1, stamp(2, 1, 0), 3), duplicate(1, 2, 3));
    assert_eq!(put(&mut state, 2, stamp(1, 1, 0), 1), duplicate(2, 0, 1));

    let topics = state.producer(ProducerId::new(1)).unwrap().topics;
    let last: Vec<(u32, u64)> = topics
        .iter()
        .map(|t| (t.topic.get(), t.last_sequence.get()))
        .collect();
    assert_eq!(last, [(1, 1), (2, 0)]);
}

#[test]
fn unknown_producers_and_topics_are_rejected() {
    let mut state = ready();
    for producer in [0, 2, u32::MAX] {
        assert_eq!(
            put(&mut state, 1, stamp(producer, 1, 0), 1),
            Applied::Rejected(Rejection::UnknownProducer(ProducerId::new(producer))),
        );
    }
    assert_eq!(
        put(&mut state, 9, stamp(1, 1, 0), 1),
        Applied::Rejected(Rejection::UnknownTopic(TopicId::new(9)))
    );
    assert_eq!(high_watermark(&state, 1), 0);
    assert!(state
        .producer(ProducerId::new(1))
        .unwrap()
        .topics
        .is_empty());
}

#[test]
fn ordinary_appends_are_never_deduplicated() {
    let mut state = ready();
    assert_eq!(put(&mut state, 1, stamp(1, 1, 0), 1), appended(1, 0, 1));

    // The same unstamped entry content twice is two writes, as before.
    for base in [1, 3] {
        let index = next_index(&state);
        let mut entry = append(index, 1, 2);
        if let Command::Append(batch) = &mut entry.command {
            batch.records = vec![Record::new("same"), Record::new("same")];
        }
        assert_eq!(state.apply(&entry).unwrap(), appended(1, base, 2));
    }
    // And they do not disturb the producer's sequence.
    assert_eq!(put(&mut state, 1, stamp(1, 1, 1), 1), appended(1, 5, 1));
}

#[test]
fn an_empty_stamped_batch_changes_nothing() {
    let mut state = ready();
    assert_eq!(put(&mut state, 1, stamp(1, 1, 0), 0), Applied::Nothing);
    assert!(state
        .producer(ProducerId::new(1))
        .unwrap()
        .topics
        .is_empty());
    assert_eq!(put(&mut state, 1, stamp(1, 1, 0), 1), appended(1, 0, 1));
}

#[test]
fn repeats_and_rejections_leave_everything_but_the_applied_index() {
    let mut state = ready();
    put(&mut state, 1, stamp(1, 1, 0), 2);
    put(&mut state, 1, stamp(1, 1, 1), 1);
    let before = state.clone();

    put(&mut state, 1, stamp(1, 1, 1), 1); // repeat
    put(&mut state, 1, stamp(1, 1, 0), 2); // older
    put(&mut state, 1, stamp(1, 1, 5), 1); // gap
    put(&mut state, 1, stamp(1, 1, 1), 4); // conflict
    put(&mut state, 1, stamp(1, 9, 2), 1); // wrong epoch
    put(&mut state, 1, stamp(7, 1, 0), 1); // unknown producer

    assert_eq!(state.applied().entries_since(before.applied()), 6);
    assert_eq!(state.topics(), before.topics());
    assert_eq!(
        state.producer(ProducerId::new(1)),
        before.producer(ProducerId::new(1))
    );
    assert_eq!(state.topic(TopicId::new(1)), before.topic(TopicId::new(1)));
}

#[test]
fn replaying_the_log_rebuilds_the_table() {
    let entries = [
        create(1, "audit"),
        init(2, "planck"),
        stamped(3, 1, stamp(1, 1, 0), 2),
        append(4, 1, 1),
        stamped(5, 1, stamp(1, 1, 0), 2), // repeat
        stamped(6, 1, stamp(1, 1, 1), 1),
        init(7, "planck"),
        stamped(8, 1, stamp(1, 1, 2), 1),  // fenced
        stamped(9, 1, stamp(1, 2, 1), 1),  // repeat by the new instance
        stamped(10, 1, stamp(1, 2, 3), 1), // gap
        stamped(11, 1, stamp(1, 2, 2), 3),
    ];
    let mut live = TopicState::new();
    let results: Vec<Applied> = entries
        .iter()
        .map(|entry| live.apply(entry).unwrap())
        .collect();
    assert_eq!(
        results[2..],
        [
            appended(1, 0, 2),
            appended(1, 2, 1),
            duplicate(1, 0, 2),
            appended(1, 3, 1),
            Applied::ProducerReady {
                id: ProducerId::new(1),
                epoch: ProducerEpoch::new(2)
            },
            Applied::Rejected(Rejection::ProducerFenced {
                current: ProducerEpoch::new(2)
            }),
            duplicate(1, 3, 1),
            Applied::Rejected(Rejection::OutOfSequence {
                expected: Sequence::new(2)
            }),
            appended(1, 4, 3),
        ]
    );

    // A node that restarts has nothing but the log.
    let mut restarted = TopicState::new();
    let replayed: Vec<Applied> = entries
        .iter()
        .map(|entry| restarted.apply(entry).unwrap())
        .collect();
    assert_eq!(replayed, results);
    assert_eq!(restarted, live);

    // It answers a repeat exactly as the node that never stopped.
    for state in [&mut live, &mut restarted] {
        assert_eq!(put(state, 1, stamp(1, 2, 2), 3), duplicate(1, 4, 3));
    }
    assert_eq!(restarted, live);
}

#[test]
fn the_row_limit_holds() {
    const PRODUCERS: usize = 64;
    let topics = MAX_PRODUCER_ROWS / PRODUCERS;

    let mut state = TopicState::new();
    // One topic more than the rows need.
    for n in 0..=topics {
        let index = next_index(&state);
        state.apply(&create(index, &format!("t{n}"))).unwrap();
    }
    for n in 0..PRODUCERS {
        let index = next_index(&state);
        state.apply(&init(index, &format!("p{n}"))).unwrap();
    }
    for producer in 1..=PRODUCERS as u32 {
        for topic in 1..=topics as u32 {
            let applied = put(&mut state, topic, stamp(producer, 1, 0), 1);
            assert!(
                matches!(applied, Applied::Appended { .. }),
                "producer {producer} topic {topic}: {applied:?}"
            );
        }
    }

    // Every row is taken. A new producer and topic pair is refused.
    let spare = topics as u32 + 1;
    assert_eq!(
        put(&mut state, spare, stamp(1, 1, 0), 1),
        Applied::Rejected(Rejection::ProducerLimit)
    );
    assert_eq!(high_watermark(&state, spare), 0);

    // The pairs that have a row keep working.
    assert_eq!(put(&mut state, 1, stamp(1, 1, 0), 1), duplicate(1, 0, 1));
    assert!(matches!(
        put(&mut state, 1, stamp(1, 1, 1), 1),
        Applied::Appended { .. }
    ));
}

// ---- preparing a request --------------------------------------------------

/// A stamp from `planck`, producer 1.
fn claim(epoch: u32, sequence: u64) -> ProducerStamp {
    stamp(1, epoch, sequence)
}

/// `ready()` with sequences 0 and 1 applied to `audit`, two records each.
fn two_batches() -> TopicState {
    let mut state = ready();
    put(&mut state, 1, stamp(1, 1, 0), 2);
    put(&mut state, 1, stamp(1, 1, 1), 2);
    state
}

#[test]
fn prepare_answers_a_repeat_without_proposing() {
    let state = two_batches();
    let records = records_of(stamp(1, 1, 1), 2);
    assert_eq!(
        state
            .prepare_idempotent_produce("audit", claim(1, 1), records, ts(9))
            .unwrap(),
        IdempotentProduce::Duplicate {
            topic: TopicId::new(1),
            base_offset: Offset::new(2),
            count: 2
        }
    );
}

#[test]
fn prepare_refuses_what_can_never_be_applied() {
    let state = two_batches();
    let prepare = |stamp: ProducerStamp, records: Vec<Record>| {
        state.prepare_idempotent_produce("audit", stamp, records, ts(9))
    };
    let last = records_of(stamp(1, 1, 1), 2);

    assert!(matches!(
        prepare(claim(1, 1), records_of(stamp(1, 1, 1), 3)),
        Err(Error::Rejected(Rejection::SequenceConflict))
    ));
    assert!(matches!(
        prepare(claim(1, 0), records_of(stamp(1, 1, 0), 2)),
        Err(Error::Rejected(Rejection::SequenceCommitted { last }))
            if last == Sequence::new(1)
    ));
    // An epoch older than the one on record can never become current.
    assert!(matches!(
        prepare(claim(0, 1), last.clone()),
        Err(Error::Rejected(Rejection::ProducerFenced { current }))
            if current == ProducerEpoch::FIRST
    ));
    assert!(matches!(
        state.prepare_idempotent_produce("nope", claim(1, 2), last, ts(9)),
        Err(Error::UnknownTopic(name)) if name == "nope"
    ));
    assert!(matches!(
        prepare(claim(1, 2), vec![]),
        Err(Error::Invalid(fl_types::Error::EmptyBatch))
    ));
}

#[test]
fn prepare_proposes_the_next_batch_with_its_stamp() {
    let mut state = two_batches();
    let records = vec![Record::new("x"), Record::new("y").with_timestamp(ts(5))];
    let prepared = state
        .prepare_idempotent_produce("audit", claim(1, 2), records.clone(), ts(1_000))
        .unwrap();
    let IdempotentProduce::Propose(Command::Append(batch)) = prepared else {
        panic!("expected a proposal, got {prepared:?}");
    };
    assert_eq!(batch.topic, TopicId::new(1));
    assert_eq!(batch.producer, Some(stamp(1, 1, 2)));
    let stamps: Vec<u64> = batch
        .records
        .iter()
        .map(|r| r.timestamp.as_millis())
        .collect();
    assert_eq!(stamps, [1_000, 5]);

    // Applying it appends, and asking again is then a repeat, even
    // though a later leader would stamp a different time.
    let entry = LogEntry::new(
        Term::new(1),
        LogIndex::new(next_index(&state)),
        Command::Append(batch),
    );
    assert_eq!(state.apply(&entry).unwrap(), appended(1, 4, 2));
    assert_eq!(
        state
            .prepare_idempotent_produce("audit", claim(1, 2), records, ts(2_000))
            .unwrap(),
        IdempotentProduce::Duplicate {
            topic: TopicId::new(1),
            base_offset: Offset::new(4),
            count: 2
        }
    );
}

#[test]
fn prepare_leaves_a_gap_for_apply_to_judge() {
    // The batches in between may be in the log and not applied yet, so
    // what has been applied cannot rule the request out.
    let mut state = two_batches();
    let records = records_of(stamp(1, 1, 5), 1);
    let prepared = state
        .prepare_idempotent_produce("audit", claim(1, 5), records, ts(9))
        .unwrap();
    let IdempotentProduce::Propose(command) = prepared else {
        panic!("expected a proposal, got {prepared:?}");
    };
    let entry = LogEntry::new(Term::new(1), LogIndex::new(next_index(&state)), command);
    assert_eq!(
        state.apply(&entry).unwrap(),
        Applied::Rejected(Rejection::OutOfSequence {
            expected: Sequence::new(2)
        })
    );
}

/// Prepares `stamp` against `state`, expects a proposal, and applies it.
fn propose_and_apply(state: &mut TopicState, stamp: ProducerStamp) -> Applied {
    let records = records_of(stamp, 1);
    let prepared = state
        .prepare_idempotent_produce("audit", stamp, records, ts(9))
        .unwrap();
    let IdempotentProduce::Propose(command) = prepared else {
        panic!("expected a proposal for {stamp:?}, got {prepared:?}");
    };
    let entry = LogEntry::new(Term::new(1), LogIndex::new(next_index(state)), command);
    state.apply(&entry).unwrap()
}

#[test]
fn prepare_leaves_what_this_node_may_be_behind_on_for_apply() {
    // A leader that has been replaced and does not know it yet still
    // answers from its own state. A newer epoch or an unknown producer
    // may only mean that the registration has not reached it, so it
    // must not turn the producer away on its own.
    let mut state = two_batches();
    assert_eq!(
        propose_and_apply(&mut state, claim(2, 2)),
        Applied::Rejected(Rejection::ProducerFenced {
            current: ProducerEpoch::FIRST
        })
    );
    assert_eq!(
        propose_and_apply(&mut state, stamp(9, 1, 0)),
        Applied::Rejected(Rejection::UnknownProducer(ProducerId::new(9)))
    );
}

#[test]
fn a_node_that_is_behind_refuses_nothing_it_has_not_seen() {
    // `behind` stopped applying before the producer registered again
    // and wrote batch 2 under epoch 2. `current` has all of it.
    let behind = two_batches();
    let mut current = behind.clone();
    let index = next_index(&current);
    assert_eq!(
        current.apply(&init(index, "planck")).unwrap(),
        Applied::ProducerReady {
            id: ProducerId::new(1),
            epoch: ProducerEpoch::new(2)
        }
    );
    assert_eq!(put(&mut current, 1, stamp(1, 2, 2), 1), appended(1, 4, 1));

    // The next batch under the new epoch. The node that is behind
    // proposes it, which goes nowhere. The current one appends it.
    let next = stamp(1, 2, 3);
    let prepare = |state: &TopicState| {
        state.prepare_idempotent_produce("audit", next, records_of(next, 1), ts(9))
    };
    assert!(matches!(
        prepare(&behind),
        Ok(IdempotentProduce::Propose(_))
    ));
    assert!(matches!(
        prepare(&current),
        Ok(IdempotentProduce::Propose(_))
    ));
    assert_eq!(put(&mut current, 1, next, 1), appended(1, 5, 1));

    // What the node that is behind does refuse is refused by the
    // current one as well.
    let old = stamp(1, 1, 0);
    for state in [&behind, &current] {
        assert!(matches!(
            state.prepare_idempotent_produce("audit", old, records_of(old, 2), ts(9)),
            Err(Error::Rejected(_))
        ));
    }
}

// ---- through the log on disk ----------------------------------------------

fn fetch_values(broker: &Standalone, topic: &str) -> Vec<String> {
    let limits = FetchLimits {
        max_records: usize::MAX,
        max_bytes: usize::MAX,
    };
    broker
        .fetch(topic, Offset::ZERO, limits)
        .unwrap()
        .records
        .iter()
        .map(|r| String::from_utf8(r.record.value.clone()).unwrap())
        .collect()
}

fn values(values: &[&str]) -> Vec<Record> {
    values.iter().map(|v| Record::new(*v)).collect()
}

#[test]
fn a_repeat_is_recognized_after_a_restart() {
    let dir = TempDir::new("producer-restart");
    let last_index;
    {
        let mut broker = Standalone::open(dir.path(), LogConfig::default()).unwrap();
        broker.create_topic("audit").unwrap();
        assert_eq!(
            broker.init_producer("planck").unwrap(),
            (ProducerId::new(1), ProducerEpoch::FIRST)
        );
        let (first, repeat) = broker
            .produce_idempotent("audit", claim(1, 0), values(&["a", "b"]), ts(1))
            .unwrap();
        assert_eq!((first.base_offset, first.count), (Offset::ZERO, 2));
        assert!(!repeat);

        last_index = broker.log().last_index();
        let (again, repeat) = broker
            .produce_idempotent("audit", claim(1, 0), values(&["a", "b"]), ts(2))
            .unwrap();
        assert_eq!(again, first);
        assert!(repeat);
        // Nothing was added to the log for the repeat.
        assert_eq!(broker.log().last_index(), last_index);
    }

    // Everything in memory is gone. The table comes back from the log.
    let mut broker = Standalone::open(dir.path(), LogConfig::default()).unwrap();
    let (again, repeat) = broker
        .produce_idempotent("audit", claim(1, 0), values(&["a", "b"]), ts(3))
        .unwrap();
    assert_eq!((again.base_offset, again.count), (Offset::ZERO, 2));
    assert!(repeat);
    assert_eq!(broker.log().last_index(), last_index);

    let (next, repeat) = broker
        .produce_idempotent("audit", claim(1, 1), values(&["c"]), ts(4))
        .unwrap();
    assert_eq!((next.base_offset, next.count), (Offset::new(2), 1));
    assert!(!repeat);
    assert_eq!(fetch_values(&broker, "audit"), ["a", "b", "c"]);
}

#[test]
fn the_standalone_broker_reports_rejections() {
    let dir = TempDir::new("producer-rejections");
    let mut broker = Standalone::open(dir.path(), LogConfig::default()).unwrap();
    broker.create_topic("audit").unwrap();
    broker.init_producer("planck").unwrap();
    broker
        .produce_idempotent("audit", claim(1, 0), values(&["a"]), ts(1))
        .unwrap();

    assert!(matches!(
        broker.produce_idempotent("audit", claim(1, 2), values(&["c"]), ts(1)),
        Err(Error::Rejected(Rejection::OutOfSequence { expected }))
            if expected == Sequence::new(1)
    ));
    assert_eq!(
        broker.init_producer("planck").unwrap(),
        (ProducerId::new(1), ProducerEpoch::new(2))
    );
    assert!(matches!(
        broker.produce_idempotent("audit", claim(1, 1), values(&["b"]), ts(1)),
        Err(Error::Rejected(Rejection::ProducerFenced { .. }))
    ));
    assert!(matches!(
        broker.init_producer("not a name"),
        Err(Error::Invalid(_))
    ));
    assert_eq!(fetch_values(&broker, "audit"), ["a"]);
}

#[test]
fn the_observer_sees_the_state_as_of_each_entry() {
    let dir = TempDir::new("producer-observer");
    let entries = [
        create(1, "audit"),
        init(2, "planck"),
        stamped(3, 1, stamp(1, 1, 0), 2),
        init(4, "planck"),
        stamped(5, 1, stamp(1, 2, 1), 1),
        init(6, "planck"),
    ];
    let mut log = fl_storage::Log::open(dir.path(), LogConfig::default()).unwrap();
    log.append(&entries).unwrap();

    // One call applies all six. Each registration still reports the
    // producer as it stood at that entry, not as it stands at the end.
    let mut reports = Vec::new();
    let mut state = TopicState::new();
    state
        .apply_through_with(&log, log.last_index(), |state, entry, applied| {
            assert_eq!(state.applied(), entry.index());
            if let Applied::ProducerReady { id, epoch } = *applied {
                let info = state.producer(id).unwrap();
                assert_eq!(info.epoch, epoch);
                let last: Vec<u64> = info
                    .topics
                    .iter()
                    .map(|topic| topic.last_sequence.get())
                    .collect();
                reports.push((epoch.get(), last));
            }
        })
        .unwrap();
    assert_eq!(reports, [(1, vec![]), (2, vec![0]), (3, vec![1])]);
}

#[test]
fn a_topic_id_resolves_to_its_name() {
    let state = ready();
    let name = |id| state.topic_name(TopicId::new(id)).map(|name| name.as_str());
    assert_eq!(name(1), Some("audit"));
    assert_eq!(name(2), Some("fills"));
    assert_eq!(name(0), None);
    assert_eq!(name(3), None);
}
