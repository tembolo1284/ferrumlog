//! Whole runs of the simulator.

use fl_sim::{run, Bug, Report, SimConfig, Violation, ViolationKind};

/// Runs a range of seeds and fails on the first violation.
fn all_pass(seeds: std::ops::Range<u64>, make: impl Fn(u64) -> SimConfig) -> Vec<Report> {
    seeds
        .map(|seed| run(make(seed)).unwrap_or_else(|violation| panic!("{violation}")))
        .collect()
}

/// Runs a range of seeds and returns the violations found.
fn violations(seeds: std::ops::Range<u64>, make: impl Fn(u64) -> SimConfig) -> Vec<Violation> {
    seeds.filter_map(|seed| run(make(seed)).err()).collect()
}

#[test]
fn a_calm_cluster_commits_what_it_accepts() {
    for report in all_pass(0..10, SimConfig::calm) {
        // One election at the start and none after it.
        assert_eq!(report.leaders_elected, 1, "{report:?}");
        assert_eq!(report.crashes, 0);
        assert_eq!(report.messages_lost, 0);
        // Every proposal the leader accepted was committed and
        // acknowledged. The committed log also holds the leader's no-op.
        assert!(report.accepted > 100, "{report:?}");
        assert_eq!(report.acknowledged, report.accepted, "{report:?}");
        assert_eq!(report.committed, report.accepted + 1, "{report:?}");
    }
}

#[test]
fn the_same_seed_gives_the_same_run() {
    let first = run(SimConfig::new(42)).unwrap();
    let second = run(SimConfig::new(42)).unwrap();
    assert_eq!(first, second);

    let other = run(SimConfig::new(43)).unwrap();
    assert_ne!(first.fingerprint, other.fingerprint);

    // Tracing only records. It must not change what happens.
    let mut traced = SimConfig::new(42);
    traced.trace = true;
    assert_eq!(run(traced).unwrap(), first);
}

#[test]
fn three_nodes_survive_moderate_faults() {
    let reports = all_pass(0..150, SimConfig::new);
    // The faults really happened, and work still got done.
    assert!(reports.iter().map(|r| r.crashes).sum::<u64>() > 500);
    assert!(reports.iter().map(|r| r.partitions).sum::<u64>() > 500);
    assert!(reports.iter().map(|r| r.messages_duplicated).sum::<u64>() > 500);
    assert!(reports.iter().all(|r| r.leaders_elected >= 1));
    assert!(reports.iter().map(|r| r.acknowledged).sum::<u64>() > 10_000);
}

#[test]
fn three_nodes_survive_harsh_faults() {
    let reports = all_pass(0..150, SimConfig::harsh);
    assert!(reports.iter().map(|r| r.crashes).sum::<u64>() > 5_000);
    assert!(reports.iter().map(|r| r.max_term).max().unwrap() > 50);
}

#[test]
fn five_nodes_survive_faults() {
    all_pass(0..40, |seed| SimConfig::new(seed).with_nodes(5));
    all_pass(0..40, |seed| SimConfig::harsh(seed).with_nodes(5));
}

#[test]
fn odd_cluster_sizes_work() {
    // One node is its own majority. Two nodes need both.
    all_pass(0..20, |seed| SimConfig::new(seed).with_nodes(1));
    all_pass(0..20, |seed| SimConfig::harsh(seed).with_nodes(2));
    all_pass(0..10, |seed| SimConfig::harsh(seed).with_nodes(7));
}

#[test]
fn a_run_can_be_shortened_or_lengthened() {
    let mut short = SimConfig::new(5);
    short.ticks = 200;
    let mut long = SimConfig::new(5);
    long.ticks = 6_000;
    let short = run(short).unwrap();
    let long = run(long).unwrap();
    assert!(long.committed > short.committed);
    assert!(long.ticks > short.ticks);
}

#[test]
fn skipping_the_log_sync_is_caught() {
    let found = violations(0..20, |seed| {
        SimConfig::new(seed).with_bug(Bug::SkipLogSync)
    });
    assert!(
        found.len() >= 15,
        "only {} of 20 seeds caught it",
        found.len()
    );
    // A node that acknowledged entries and then lost them lets a leader
    // without those entries win, or leaves a hole under a commit index.
    for violation in &found {
        assert!(
            matches!(
                violation.kind,
                ViolationKind::CommittedEntryChanged
                    | ViolationKind::LeaderMissingCommitted
                    | ViolationKind::AckedButLost
                    | ViolationKind::LogMismatch
                    | ViolationKind::NodePanicked
            ),
            "{violation}"
        );
        assert!(violation.tick > 0);
    }
}

#[test]
fn forgetting_the_vote_is_caught() {
    let found = violations(0..60, |seed| {
        SimConfig::harsh(seed).with_bug(Bug::SkipHardStateWrite)
    });
    assert!(!found.is_empty(), "no seed caught the forgotten vote");
}

#[test]
fn every_node_runs_the_same_state_machine() {
    // With a topic, client writes land in the state machine. Each node
    // runs its own copy and rebuilds it after every crash.
    let reports = all_pass(0..60, |seed| SimConfig::new(seed).with_topic());
    assert!(reports.iter().map(|r| r.crashes).sum::<u64>() > 200);
    for report in &reports {
        // Every acknowledged proposal is one record in the topic.
        assert!(report.records >= report.acknowledged, "{report:?}");
        assert!(report.records > 0, "{report:?}");
    }

    let harsh = all_pass(0..60, |seed| SimConfig::harsh(seed).with_topic());
    assert!(harsh.iter().map(|r| r.crashes).sum::<u64>() > 2_000);
    assert!(harsh.iter().map(|r| r.records).sum::<u64>() > 0);

    all_pass(0..15, |seed| {
        SimConfig::harsh(seed).with_nodes(5).with_topic()
    });
}

#[test]
fn a_calm_cluster_with_a_topic_stores_every_proposal() {
    for report in all_pass(0..5, |seed| SimConfig::calm(seed).with_topic()) {
        assert!(report.accepted > 100, "{report:?}");
        assert_eq!(report.records, report.accepted, "{report:?}");
    }
}

#[test]
fn a_run_without_a_topic_stores_no_records() {
    for report in all_pass(0..5, SimConfig::new) {
        assert_eq!(report.records, 0, "{report:?}");
    }
}

#[test]
fn a_state_machine_kept_across_a_crash_is_caught() {
    let found = violations(0..20, |seed| {
        SimConfig::new(seed)
            .with_topic()
            .with_bug(Bug::KeepStateMachine)
    });
    assert!(found.len() >= 15, "caught on {} of 20 seeds", found.len());
    for violation in &found {
        assert_eq!(
            violation.kind,
            ViolationKind::StateMachineDiverged,
            "{violation}"
        );
    }
}

#[test]
fn a_violation_carries_its_seed_and_trace() {
    let mut config = SimConfig::new(3).with_bug(Bug::SkipLogSync);
    config.trace = true;
    let violation = run(config).unwrap_err();

    assert_eq!(violation.seed, 3);
    assert!(!violation.trace.is_empty());
    assert!(violation.trace.len() <= 400);
    assert!(violation.to_string().contains("seed 3"));
}

#[test]
#[should_panic(expected = "drop_rate must be between 0 and 1")]
fn a_nonsense_rate_is_rejected() {
    let mut config = SimConfig::new(0);
    config.drop_rate = 1.5;
    let _ = run(config);
}

// ---- producers --------------------------------------------------------------

fn total(reports: &[Report], field: impl Fn(&Report) -> u64) -> u64 {
    reports.iter().map(field).sum()
}

#[test]
fn a_batch_sent_again_is_never_stored_twice() {
    // Producers send a batch again whenever no answer comes, to any
    // node, while requests and answers are lost, repeated and delayed
    // and leaders come and go. The checks run inside every one of these.
    let normal = all_pass(0..100, |seed| SimConfig::new(seed).with_producers(3));
    assert!(total(&normal, |r| r.batches) > 20_000);
    assert!(total(&normal, |r| r.crashes) > 500);
    // Batches really did arrive again after they were stored.
    assert!(total(&normal, |r| r.repeats) > 1_000);
    assert!(total(&normal, |r| r.resends) > 20_000);

    let harsh = all_pass(0..100, |seed| SimConfig::harsh(seed).with_producers(3));
    assert!(total(&harsh, |r| r.batches) > 5_000);
    assert!(total(&harsh, |r| r.crashes) > 4_000);
    assert!(total(&harsh, |r| r.repeats) > 200);
    // Producer processes died, and the new ones registered and went on.
    assert!(total(&harsh, |r| r.producer_restarts) > 300);
    assert!(total(&harsh, |r| r.registrations) > 3 * 100 + 100);

    all_pass(0..30, |seed| {
        SimConfig::harsh(seed).with_nodes(5).with_producers(4)
    });
}

#[test]
fn a_calm_cluster_stores_every_batch_the_first_time() {
    for report in all_pass(0..5, |seed| SimConfig::calm(seed).with_producers(3)) {
        assert!(report.batches > 500, "{report:?}");
        assert_eq!(report.repeats, 0, "{report:?}");
        assert_eq!(report.registrations, 3, "{report:?}");
        // The topic holds the ordinary proposals and the batches, once
        // each.
        assert_eq!(
            report.records,
            report.accepted + report.batches,
            "{report:?}"
        );
    }
}

#[test]
fn producers_do_not_change_what_a_seed_decides() {
    let config = || SimConfig::harsh(7).with_producers(3);
    assert_eq!(run(config()).unwrap(), run(config()).unwrap());

    let mut traced = config();
    traced.trace = true;
    assert_eq!(run(traced).unwrap(), run(config()).unwrap());

    // A run without producers has none of their counters.
    let plain = run(SimConfig::new(7).with_topic()).unwrap();
    assert_eq!(
        (
            plain.batches,
            plain.resends,
            plain.repeats,
            plain.registrations
        ),
        (0, 0, 0, 0)
    );
}

#[test]
fn without_the_stamp_a_batch_sent_again_is_stored_twice() {
    // The state machine gets the batch as an ordinary append and cannot
    // tell that it has stored it before.
    let found = violations(0..20, |seed| {
        SimConfig::new(seed)
            .with_producers(3)
            .with_bug(Bug::DropStamp)
    });
    assert_eq!(found.len(), 20, "caught on {} of 20 seeds", found.len());
    for violation in &found {
        assert!(forgot_what_was_written(violation), "{violation}");
    }
    let twice = found
        .iter()
        .filter(|v| v.kind == ViolationKind::RecordStoredTwice)
        .count();
    assert!(twice >= 10, "stored twice on {twice} of 20 seeds");
}

// ---- restarts ---------------------------------------------------------------

#[test]
fn nothing_is_stored_twice_across_full_restarts() {
    // Every node goes down at once, several times in a run, and producer
    // processes die and start again. Whatever tells a repeat from a new
    // batch has to come back from the logs alone.
    let normal = all_pass(0..100, |seed| {
        SimConfig::new(seed).with_producers(3).with_full_restarts()
    });
    assert!(total(&normal, |r| r.full_restarts) > 300);
    assert!(total(&normal, |r| r.producer_restarts) > 500);
    // Producers registered again after they came back, and went on.
    assert!(total(&normal, |r| r.registrations) > 3 * 100 + 500);
    assert!(total(&normal, |r| r.batches) > 20_000);
    assert!(total(&normal, |r| r.repeats) > 1_000);

    let harsh = all_pass(0..100, |seed| {
        SimConfig::harsh(seed)
            .with_producers(3)
            .with_full_restarts()
    });
    assert!(total(&harsh, |r| r.full_restarts) > 300);
    assert!(total(&harsh, |r| r.batches) > 5_000);

    all_pass(0..30, |seed| {
        SimConfig::harsh(seed)
            .with_nodes(5)
            .with_producers(4)
            .with_full_restarts()
    });
}

#[test]
fn a_run_without_full_restarts_has_none() {
    for report in all_pass(0..5, |seed| SimConfig::new(seed).with_producers(2)) {
        assert_eq!(report.full_restarts, 0, "{report:?}");
    }
    // A calm run has no faults at all, so producers stay up too.
    for report in all_pass(0..5, |seed| SimConfig::calm(seed).with_producers(2)) {
        assert_eq!(report.producer_restarts, 0, "{report:?}");
    }
}

/// The two ways a run shows that what producers wrote was forgotten.
fn forgot_what_was_written(violation: &Violation) -> bool {
    matches!(
        violation.kind,
        // A batch that was sent again was stored again.
        ViolationKind::RecordStoredTwice
        // A producer registered and was told less than it had confirmed.
        | ViolationKind::WriteRefused
    )
}

#[test]
fn what_a_leader_keeps_in_memory_is_lost_with_the_leader() {
    // While one leader stays up, remembering batches in its memory is
    // enough.
    all_pass(0..10, |seed| {
        SimConfig::calm(seed)
            .with_producers(3)
            .with_bug(Bug::LeaderMemory)
    });

    // It stops being enough when leaders change.
    let found = violations(0..20, |seed| {
        SimConfig::new(seed)
            .with_producers(3)
            .with_bug(Bug::LeaderMemory)
    });
    assert_eq!(found.len(), 20, "caught on {} of 20 seeds", found.len());
    for violation in &found {
        assert!(forgot_what_was_written(violation), "{violation}");
    }
    let twice = found
        .iter()
        .filter(|v| v.kind == ViolationKind::RecordStoredTwice)
        .count();
    assert!(twice >= 5, "stored twice on {twice} of 20 seeds");

    // And when the whole cluster restarts.
    let found = violations(0..20, |seed| {
        SimConfig::new(seed)
            .with_producers(3)
            .with_full_restarts()
            .with_bug(Bug::LeaderMemory)
    });
    assert_eq!(found.len(), 20, "caught on {} of 20 seeds", found.len());
    for violation in &found {
        assert!(forgot_what_was_written(violation), "{violation}");
    }
}
