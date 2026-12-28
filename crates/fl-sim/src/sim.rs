//! The simulation loop.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, VecDeque};
use std::panic::{self, AssertUnwindSafe};

use fl_broker::{Applied, Error as BrokerError, IdempotentProduce, Rejection, TopicState};
use fl_raft::{Config, HardState, MemLog, Message, Node, ProposeError};
use fl_types::{
    Command, LogId, LogIndex, Membership, NodeId, Offset, ProducerEpoch, ProducerId, ProducerStamp,
    Sequence, Timestamp,
};

use crate::checker::{
    client_command, client_records, topic_command, Checker, Violation, ViolationKind, SIM_TOPIC,
};
use crate::client::{Batch, Call, Event, Packet, Producer, Reply, Request, CALL_TIMEOUT};
use crate::config::{Bug, SimConfig};
use crate::log::SimLog;
use crate::rng::Rng;

/// How many events a trace keeps.
const TRACE_LEN: usize = 400;
/// How often every pair of logs is compared, in ticks.
const LOG_CHECK_INTERVAL: u64 = 64;

/// What happened in a run that found no violation.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Report {
    /// The seed of the run.
    pub seed: u64,
    /// Total simulated time, both phases together.
    pub ticks: u64,
    /// Messages handed to the network.
    pub messages_sent: u64,
    /// Messages that reached a node.
    pub messages_delivered: u64,
    /// Messages lost to drops, partitions, or a crashed receiver.
    pub messages_lost: u64,
    /// Extra copies the network made.
    pub messages_duplicated: u64,
    /// Node crashes.
    pub crashes: u64,
    /// Times every node was down at once.
    pub full_restarts: u64,
    /// Times a producer's process died and a new one took over.
    pub producer_restarts: u64,
    /// Partitions.
    pub partitions: u64,
    /// Terms in which some node became leader.
    pub leaders_elected: u64,
    /// The highest term any node reached.
    pub max_term: u64,
    /// Proposals clients sent, to any node.
    pub proposals: u64,
    /// Proposals a leader accepted into its log.
    pub accepted: u64,
    /// Proposals a leader then reported as committed.
    pub acknowledged: u64,
    /// Entries in the committed log at the end, no-ops included.
    pub committed: u64,
    /// Records in the clients' topic at the end. Always 0 in a run
    /// without a topic, where the state machine turns every append away.
    pub records: u64,
    /// Batches producers sent. Each one counts once, however often it
    /// had to be sent.
    pub batches: u64,
    /// Times a producer sent a batch again.
    pub resends: u64,
    /// Times a batch that was already stored arrived again and was
    /// recognized, so that nothing was stored for it.
    pub repeats: u64,
    /// Times a producer registered. More than one per producer means
    /// some were told their epoch was out of date and registered again.
    pub registrations: u64,
    /// A hash of the committed log and the counters above. Two runs with
    /// the same configuration always produce the same fingerprint.
    pub fingerprint: u64,
}

/// Runs one simulation.
///
/// Returns a report if every check held, and the first violation
/// otherwise. A panic inside a node, which is how the Raft code reports a
/// broken internal invariant, is caught and returned as a violation too.
pub fn run(config: SimConfig) -> Result<Report, Violation> {
    config.validate();
    let mut sim = Sim::new(config);
    let outcome = panic::catch_unwind(AssertUnwindSafe(|| sim.run()));
    match outcome {
        Ok(Ok(())) => Ok(sim.report()),
        Ok(Err(violation)) => Err(sim.stamp(violation)),
        Err(payload) => {
            let message = payload
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_string()))
                .unwrap_or_else(|| "a node panicked".to_string());
            Err(sim.stamp(Violation::new(ViolationKind::NodePanicked, message)))
        }
    }
}

/// The stamp a producer puts on its batch.
fn stamp(handle: (ProducerId, ProducerEpoch), sequence: Sequence) -> ProducerStamp {
    ProducerStamp {
        producer: handle.0,
        epoch: handle.1,
        sequence,
    }
}

/// A point in the handling of a step at which a node can crash.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Doom {
    /// After the node changed its state, before anything was made durable.
    /// The change is lost and nobody hears of it.
    BeforePersist,
    /// After the state was made durable, before any message left. The
    /// change survives and nobody hears of it.
    BeforeSend,
}

/// One machine: a running node, or the disk of a crashed one.
struct Slot {
    /// `None` while the node is down.
    node: Option<Node<SimLog>>,
    /// The durable term and vote.
    hard: HardState,
    /// The durable log of a node that is down.
    disk: MemLog,
    /// How far the state machine has applied. Reset by a crash, because
    /// the state machine lives in memory.
    applied: LogIndex,
    /// The node's state machine, the same one a server runs. It lives in
    /// memory, so a crash loses it and the node rebuilds it by applying
    /// the log again from the start.
    state: TopicState,
    restart_at: u64,
    /// Counts restarts, so each life of a node gets a different seed.
    incarnation: u64,
    doom: Option<Doom>,
    /// Proposals this node accepted as leader and has not yet resolved.
    pending: Vec<Pending>,
    /// Used only with [`Bug::LeaderMemory`]: where this node stored each
    /// producer batch while it led. It lives in memory, so a crash
    /// empties it, and no other node ever sees it.
    memory: BTreeMap<(ProducerId, Sequence), Offset>,
}

struct Pending {
    id: LogId,
    waiter: Waiter,
}

/// Who gets told when a pending entry is committed.
#[derive(Clone, Copy)]
enum Waiter {
    /// An ordinary client's proposal with this number.
    Proposal(u64),
    /// A producer's call, with the stamp if it was a batch.
    Call {
        call: u64,
        producer: usize,
        stamp: Option<ProducerStamp>,
    },
}

impl Waiter {
    /// True if this is a call for the given producer's batch.
    fn is_for(&self, key: (ProducerId, Sequence)) -> bool {
        match self {
            Waiter::Call {
                stamp: Some(stamp), ..
            } => (stamp.producer, stamp.sequence) == key,
            _ => false,
        }
    }
}

/// The producer's most recent batch in the clients' topic, and where it
/// is. This is what a registration reports back.
fn progress(state: &TopicState, id: ProducerId) -> Option<(Sequence, Offset)> {
    let info = state.producer(id)?;
    let topic = state.topic_id(SIM_TOPIC)?;
    let row = info.topics.iter().find(|row| row.topic == topic)?;
    Some((row.last_sequence, row.last_base_offset))
}

/// Turns what the state machine did with a producer's entry into the
/// answer the producer gets.
fn answer(applied: Option<Applied>, last: Option<(Sequence, Offset)>) -> Reply {
    match applied {
        Some(Applied::Appended { base_offset, .. } | Applied::Duplicate { base_offset, .. }) => {
            Reply::Stored {
                offset: base_offset,
            }
        }
        Some(Applied::ProducerReady { id, epoch }) => Reply::Registered { id, epoch, last },
        Some(Applied::Rejected(Rejection::ProducerFenced { .. })) => Reply::Fenced,
        Some(other) => Reply::Refused(format!("{other:?}")),
        None => Reply::Refused("the entry is not in the committed log".to_string()),
    }
}

struct Envelope {
    deliver_at: u64,
    /// Breaks ties, so delivery order never depends on anything but the
    /// seed.
    sequence: u64,
    message: Message,
}

impl PartialEq for Envelope {
    fn eq(&self, other: &Self) -> bool {
        self.key() == other.key()
    }
}
impl Eq for Envelope {}
impl PartialOrd for Envelope {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Envelope {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.key().cmp(&other.key())
    }
}
impl Envelope {
    fn key(&self) -> Reverse<(u64, u64)> {
        // Reversed, because BinaryHeap pops its largest element and the
        // earliest message has to come out first.
        Reverse((self.deliver_at, self.sequence))
    }
}

struct Partition {
    /// One side. Every other node is on the other side.
    side: BTreeSet<NodeId>,
    heals_at: u64,
}

#[derive(Default)]
struct Stats {
    sent: u64,
    delivered: u64,
    lost: u64,
    duplicated: u64,
    crashes: u64,
    full_restarts: u64,
    producer_restarts: u64,
    partitions: u64,
    max_term: u64,
    proposals: u64,
    accepted: u64,
    acknowledged: u64,
    batches: u64,
    resends: u64,
    /// Batches a leader recognized from its own state, without proposing
    /// anything.
    known_repeats: u64,
    registrations: u64,
}

struct Sim {
    config: SimConfig,
    rng: Rng,
    now: u64,
    voters: Membership,
    slots: BTreeMap<NodeId, Slot>,
    network: BinaryHeap<Envelope>,
    sequence: u64,
    partition: Option<Partition>,
    checker: Checker,
    stats: Stats,
    producers: Vec<Producer>,
    /// The network between producers and nodes, by delivery tick and
    /// then in the order things were sent.
    packets: BTreeMap<(u64, u64), Packet>,
    next_call: u64,
    next_number: u64,
    /// True in the second phase, when nothing goes wrong any more.
    quiet: bool,
    /// True at the very end, while the cluster drains what is in flight.
    clients_stopped: bool,
    trace: VecDeque<String>,
}

impl Sim {
    fn new(config: SimConfig) -> Self {
        let voters = Membership::new((1..=config.nodes).map(NodeId::new))
            .expect("validate() requires at least one node");
        let mut sim = Sim {
            rng: Rng::new(config.seed),
            now: 0,
            slots: BTreeMap::new(),
            network: BinaryHeap::new(),
            sequence: 0,
            partition: None,
            checker: Checker::new(),
            stats: Stats::default(),
            producers: (0..config.producers)
                .map(|index| Producer::new(format!("producer-{index}")))
                .collect(),
            packets: BTreeMap::new(),
            next_call: 0,
            next_number: 0,
            quiet: false,
            clients_stopped: false,
            trace: VecDeque::new(),
            voters,
            config,
        };
        let ids: Vec<NodeId> = sim.voters.voters().collect();
        for id in ids {
            sim.slots.insert(
                id,
                Slot {
                    node: None,
                    hard: HardState::default(),
                    disk: MemLog::new(),
                    applied: LogIndex::ZERO,
                    state: TopicState::new(),
                    restart_at: 0,
                    incarnation: 0,
                    doom: None,
                    pending: Vec::new(),
                    memory: BTreeMap::new(),
                },
            );
            sim.start(id);
        }
        // Producers join at different times, so that some register while
        // the cluster is in trouble and not all of them at a quiet start.
        let latest_start = sim.config.ticks / 2;
        for producer in &mut sim.producers {
            producer.resume_at = sim.rng.range(0, latest_start);
        }
        sim
    }

    fn run(&mut self) -> Result<(), Violation> {
        for _ in 0..self.config.ticks {
            self.advance()?;
        }
        self.settle()
    }

    /// One tick of simulated time.
    fn advance(&mut self) -> Result<(), Violation> {
        self.now += 1;
        if !self.quiet {
            self.inject_faults();
        }
        self.restart_due_nodes();
        self.deliver_due_messages()?;
        if self.rng.chance(self.config.propose_rate) && !self.clients_stopped {
            self.client_proposes()?;
        }
        if !self.producers.is_empty() {
            self.deliver_due_packets()?;
            self.producers_act()?;
        }
        self.tick_nodes()?;
        if self.now.is_multiple_of(LOG_CHECK_INTERVAL) {
            self.check_all_logs()?;
        }
        Ok(())
    }

    /// The second phase. Every fault is removed, and the cluster has to
    /// get back to work: one leader, a new entry committed, and the same
    /// log on every node.
    fn settle(&mut self) -> Result<(), Violation> {
        self.quiet = true;
        self.partition = None;
        let ids: Vec<NodeId> = self.slots.keys().copied().collect();
        for id in &ids {
            self.slots.get_mut(id).expect("known node").doom = None;
            if self.slots[id].node.is_none() {
                self.start(*id);
            }
        }
        self.note(|| "faults off".to_string());

        for _ in 0..self.config.settle_ticks {
            self.advance()?;
        }

        let leaders: Vec<NodeId> = self
            .slots
            .iter()
            .filter(|(_, slot)| slot.node.as_ref().is_some_and(Node::is_leader))
            .map(|(id, _)| *id)
            .collect();
        let [leader] = leaders[..] else {
            return Err(Violation::new(
                ViolationKind::Stalled,
                format!("expected one leader after the faults stopped, found {leaders:?}"),
            ));
        };

        // One last proposal, straight to the leader, has to go through.
        // Clients then stop, so that nothing is still in flight when the
        // logs are compared.
        let number = self.next_number;
        self.propose_to(leader)?;
        self.clients_stopped = true;
        for _ in 0..self.config.settle_ticks.max(50) {
            self.advance()?;
        }

        let committed = self.checker.committed().len() as u64;
        let last = self.checker.committed().last();
        let landed = self
            .checker
            .committed()
            .iter()
            .any(|entry| crate::checker::command_number(&entry.command) == Some(number));
        if !landed {
            return Err(Violation::new(
                ViolationKind::Stalled,
                format!("the final proposal {number} was not committed"),
            ));
        }
        for (id, slot) in &self.slots {
            let node = slot.node.as_ref().expect("every node is up while settling");
            let log = node.log().working();
            if slot.applied.get() != committed || log.as_slice() != self.checker.committed() {
                return Err(Violation::new(
                    ViolationKind::Stalled,
                    format!(
                        "{id} applied {} of {committed} entries and its log ends at {}, \
                         the committed log ends at {:?}",
                        slot.applied.get(),
                        log.len(),
                        last.map(|entry| entry.id),
                    ),
                ));
            }
            self.checker.check_state(*id, &slot.state)?;
        }
        // Every batch a producer sent is in the topic, and the producer
        // knows it. That each is there only once was checked as it went
        // in.
        for (index, producer) in self.producers.iter().enumerate() {
            let stored = self.checker.stored(index as u64);
            let done = producer.in_flight.is_none() && producer.confirmed == producer.sent;
            if !done || stored != producer.sent {
                return Err(Violation::new(
                    ViolationKind::Stalled,
                    format!(
                        "producer {index} sent {} batches, has {} confirmed, \
                         and {stored} are in the topic",
                        producer.sent, producer.confirmed
                    ),
                ));
            }
        }
        self.check_all_logs()
    }

    // ---- faults ----------------------------------------------------------

    fn inject_faults(&mut self) {
        // Partitions.
        if let Some(partition) = &self.partition {
            if self.now >= partition.heals_at {
                self.partition = None;
                self.note(|| "partition healed".to_string());
            }
        } else if self.rng.chance(self.config.partition_rate) {
            let mut side = BTreeSet::new();
            for id in self.voters.voters() {
                if self.rng.chance(0.5) {
                    side.insert(id);
                }
            }
            let heals_at = self.now + self.rng.range(1, self.config.max_partition_ticks);
            self.note(|| format!("partition {side:?} against the rest until {heals_at}"));
            self.partition = Some(Partition { side, heals_at });
            self.stats.partitions += 1;
        }

        // Crashes. A third happen right now, between steps. The others are
        // armed and go off in the middle of the node's next step.
        let ids: Vec<NodeId> = self.slots.keys().copied().collect();
        for id in ids {
            if !self.rng.chance(self.config.crash_rate) {
                continue;
            }
            let how = self.rng.range(0, 2);
            if self.slots[&id].node.is_none() {
                continue;
            }
            match how {
                0 => self.crash(id, "between steps"),
                1 => self.slots.get_mut(&id).expect("known node").doom = Some(Doom::BeforePersist),
                _ => self.slots.get_mut(&id).expect("known node").doom = Some(Doom::BeforeSend),
            }
        }

        // A full restart. Every node that is up goes down in the same
        // tick, so nothing that lives in memory survives anywhere. They
        // come back one by one.
        let rate = self.config.full_restart_rate;
        if rate > 0.0 && self.rng.chance(rate) {
            self.note(|| "the whole cluster goes down".to_string());
            let ids: Vec<NodeId> = self.slots.keys().copied().collect();
            for id in ids {
                self.crash(id, "with the whole cluster");
            }
            self.stats.full_restarts += 1;
        }
    }

    fn crash(&mut self, id: NodeId, when: &str) {
        let max_downtime = self.config.max_downtime;
        let downtime = self.rng.range(1, max_downtime);
        let slot = self.slots.get_mut(&id).expect("known node");
        let Some(node) = slot.node.take() else {
            return;
        };
        // Only what was synced survives.
        slot.disk = node.into_log().into_durable();
        slot.applied = LogIndex::ZERO;
        if self.config.bug != Some(Bug::KeepStateMachine) {
            slot.state = TopicState::new();
        }
        slot.restart_at = self.now + downtime;
        slot.doom = None;
        slot.pending.clear();
        slot.memory.clear();
        self.stats.crashes += 1;
        let back_at = self.now + downtime;
        self.note(|| format!("{id} crashed {when}, back at {back_at}"));
    }

    fn restart_due_nodes(&mut self) {
        let due: Vec<NodeId> = self
            .slots
            .iter()
            .filter(|(_, slot)| slot.node.is_none() && slot.restart_at <= self.now)
            .map(|(id, _)| *id)
            .collect();
        for id in due {
            self.start(id);
        }
    }

    /// Starts a node from what is on its disk.
    fn start(&mut self, id: NodeId) {
        let slot = self.slots.get_mut(&id).expect("known node");
        slot.incarnation += 1;
        let mut config = Config::new(id, self.voters.clone());
        config.seed = self
            .config
            .seed
            .wrapping_mul(0x0100_0000_01B3)
            .wrapping_add(slot.incarnation);
        // Small messages, so catching a node up takes several round trips
        // and there is more room for something to go wrong in between.
        config.max_entries_per_message = 8;
        let log = SimLog::from_durable(std::mem::take(&mut slot.disk));
        let node = Node::new(config, slot.hard, log).expect("the simulator's config is valid");
        slot.node = Some(node);
        slot.applied = LogIndex::ZERO;
        let (hard, incarnation) = (slot.hard, slot.incarnation);
        self.note(|| format!("{id} started, life {incarnation}, {hard:?}"));
    }

    // ---- the network -----------------------------------------------------

    fn post(&mut self, message: Message) {
        self.stats.sent += 1;
        if !self.quiet && self.rng.chance(self.config.drop_rate) {
            self.stats.lost += 1;
            return;
        }
        let copies = if !self.quiet && self.rng.chance(self.config.duplicate_rate) {
            self.stats.duplicated += 1;
            2
        } else {
            1
        };
        for _ in 0..copies {
            let delay = if self.quiet {
                1
            } else {
                self.rng.range(self.config.min_delay, self.config.max_delay)
            };
            self.sequence += 1;
            self.network.push(Envelope {
                deliver_at: self.now + delay,
                sequence: self.sequence,
                message: message.clone(),
            });
        }
    }

    fn connected(&self, a: NodeId, b: NodeId) -> bool {
        match &self.partition {
            Some(partition) => partition.side.contains(&a) == partition.side.contains(&b),
            None => true,
        }
    }

    fn deliver_due_messages(&mut self) -> Result<(), Violation> {
        while self
            .network
            .peek()
            .is_some_and(|envelope| envelope.deliver_at <= self.now)
        {
            let message = self.network.pop().expect("peeked").message;
            let (from, to) = (message.from, message.to);
            let up = self.slots[&to].node.is_some();
            if !up || !self.connected(from, to) {
                self.stats.lost += 1;
                continue;
            }
            self.stats.delivered += 1;
            self.note(|| format!("{from} -> {to} {} in {}", message.body.kind(), message.term));
            let node = self.slots.get_mut(&to).and_then(|slot| slot.node.as_mut());
            node.expect("checked above")
                .step(message)
                .unwrap_or_else(|never| match never {});
            self.handle_ready(to)?;
        }
        Ok(())
    }

    // ---- clients and clocks ----------------------------------------------

    fn client_proposes(&mut self) -> Result<(), Violation> {
        let target = NodeId::new(self.rng.range(1, self.config.nodes));
        if self.config.topic && !self.checker.topic_ready() {
            return self.create_topic_at(target);
        }
        self.propose_to(target)
    }

    /// Asks `target` to create the clients' topic. Clients keep asking
    /// until the topic is committed, so it can enter the log more than
    /// once. The state machine creates it the first time only.
    fn create_topic_at(&mut self, target: NodeId) -> Result<(), Violation> {
        let slot = self.slots.get_mut(&target).expect("known node");
        let Some(node) = slot.node.as_mut() else {
            return Ok(());
        };
        match node.propose(topic_command()) {
            Ok(id) => {
                self.note(|| format!("{target} accepted the topic at {id}"));
                self.handle_ready(target)
            }
            Err(ProposeError::NotLeader { .. }) => Ok(()),
            Err(ProposeError::Storage(never)) => match never {},
        }
    }

    fn propose_to(&mut self, target: NodeId) -> Result<(), Violation> {
        let number = self.next_number;
        self.next_number += 1;
        self.stats.proposals += 1;
        self.checker.note_proposed(number);

        let slot = self.slots.get_mut(&target).expect("known node");
        let Some(node) = slot.node.as_mut() else {
            return Ok(());
        };
        match node.propose(client_command(number)) {
            Ok(id) => {
                let waiter = Waiter::Proposal(number);
                slot.pending.push(Pending { id, waiter });
                self.stats.accepted += 1;
                self.note(|| format!("{target} accepted proposal {number} at {id}"));
                self.handle_ready(target)
            }
            Err(ProposeError::NotLeader { .. }) => Ok(()),
            Err(ProposeError::Storage(never)) => match never {},
        }
    }

    // ---- producers ---------------------------------------------------------

    /// Lets every producer that is free send what it has to send next:
    /// a registration, the batch in flight again, or a new batch.
    fn producers_act(&mut self) -> Result<(), Violation> {
        if !self.checker.topic_ready() {
            return Ok(());
        }
        for index in 0..self.producers.len() {
            let wants_new = self.rng.chance(self.config.propose_rate) && !self.clients_stopped;
            let dies = !self.quiet && self.rng.chance(self.config.producer_restart_rate);
            let now = self.now;
            let producer = &mut self.producers[index];
            if dies {
                producer.restart(now);
                self.stats.producer_restarts += 1;
                self.note(|| format!("producer {index} restarted"));
                continue;
            }
            if !producer.is_free(now) {
                continue;
            }
            let request = match (producer.handle, producer.in_flight.as_mut()) {
                (None, None) if self.clients_stopped => continue,
                (None, _) => Request::Register {
                    name: producer.name.clone(),
                },
                (Some(handle), Some(batch)) => {
                    batch.sends += 1;
                    self.stats.resends += 1;
                    Request::Produce {
                        stamp: stamp(handle, batch.sequence),
                        number: batch.number,
                    }
                }
                (Some(handle), None) => {
                    if !wants_new {
                        continue;
                    }
                    let batch = Batch {
                        sequence: Sequence::new(producer.sent),
                        number: self.next_number,
                        sends: 1,
                    };
                    self.next_number += 1;
                    self.stats.batches += 1;
                    self.checker
                        .note_issued(index as u64, producer.sent, batch.number);
                    producer.sent += 1;
                    producer.in_flight = Some(batch);
                    Request::Produce {
                        stamp: stamp(handle, batch.sequence),
                        number: batch.number,
                    }
                }
            };
            self.next_call += 1;
            let id = self.next_call;
            producer.waiting = Some((id, now + CALL_TIMEOUT));
            let hint = producer.hint.take();
            let to = hint.unwrap_or_else(|| NodeId::new(self.rng.range(1, self.config.nodes)));
            self.note(|| format!("producer {index} call {id} to {to}: {request:?}"));
            let call = Call {
                id,
                producer: index,
                request,
            };
            self.post_packet(Packet::Request { to, call });
        }
        Ok(())
    }

    /// Hands a request or an answer to the network between producers and
    /// nodes, which loses, repeats and delays them like any message.
    fn post_packet(&mut self, packet: Packet) {
        if !self.quiet && self.rng.chance(self.config.drop_rate) {
            return;
        }
        let copies = if !self.quiet && self.rng.chance(self.config.duplicate_rate) {
            2
        } else {
            1
        };
        for _ in 0..copies {
            let delay = if self.quiet {
                1
            } else {
                self.rng.range(self.config.min_delay, self.config.max_delay)
            };
            self.sequence += 1;
            self.packets
                .insert((self.now + delay, self.sequence), packet.clone());
        }
    }

    fn deliver_due_packets(&mut self) -> Result<(), Violation> {
        while let Some(first) = self.packets.first_entry() {
            if first.key().0 > self.now {
                break;
            }
            match first.remove() {
                Packet::Request { to, call } => self.serve(to, call)?,
                Packet::Reply {
                    producer,
                    call,
                    reply,
                } => self.producer_hears(producer, call, reply)?,
            }
        }
        Ok(())
    }

    /// What a node does with a producer's request, the way a server
    /// does it: only a leader that has applied an entry of its own term
    /// answers, a batch it knows to be stored is answered at once, and
    /// anything else is proposed and answered when it has been applied.
    fn serve(&mut self, to: NodeId, call: Call) -> Result<(), Violation> {
        let now = self.now;
        let bug = self.config.bug;
        let slot = self.slots.get_mut(&to).expect("known node");
        let Some(node) = slot.node.as_mut() else {
            // The node is down. The producer hears nothing.
            return Ok(());
        };
        let caught_up = node
            .log()
            .working()
            .get(slot.applied)
            .is_some_and(|entry| entry.term() == node.term());
        let prepared = if !node.is_leader() {
            Err(Reply::Retry {
                hint: node.leader(),
            })
        } else if !caught_up {
            Err(Reply::Retry { hint: None })
        } else {
            match &call.request {
                Request::Register { name } => slot
                    .state
                    .prepare_init_producer(name)
                    .map_err(|error| Reply::Refused(error.to_string())),
                Request::Produce { stamp, number } if bug == Some(Bug::LeaderMemory) => {
                    let key = (stamp.producer, stamp.sequence);
                    if let Some(&offset) = slot.memory.get(&key) {
                        Err(Reply::Stored { offset })
                    } else if slot.pending.iter().any(|entry| entry.waiter.is_for(key)) {
                        // Already being stored. That call's answer is
                        // the one that counts, and this one gets none.
                        return Ok(());
                    } else {
                        Ok(client_command(*number))
                    }
                }
                Request::Produce { stamp, number } => {
                    let records = client_records(*number);
                    let time = Timestamp::from_millis(now);
                    match slot
                        .state
                        .prepare_idempotent_produce(SIM_TOPIC, *stamp, records, time)
                    {
                        Ok(IdempotentProduce::Duplicate { base_offset, .. }) => {
                            self.stats.known_repeats += 1;
                            Err(Reply::Stored {
                                offset: base_offset,
                            })
                        }
                        Ok(IdempotentProduce::Propose(command)) => Ok(match command {
                            Command::Append(mut batch) if bug == Some(Bug::DropStamp) => {
                                batch.producer = None;
                                Command::Append(batch)
                            }
                            command => command,
                        }),
                        Err(BrokerError::Rejected(Rejection::ProducerFenced { .. })) => {
                            Err(Reply::Fenced)
                        }
                        // A leader that has been replaced may not have
                        // the topic yet. The producer saw it created, so
                        // it tries again.
                        Err(BrokerError::UnknownTopic(_)) => Err(Reply::Retry { hint: None }),
                        Err(error) => Err(Reply::Refused(error.to_string())),
                    }
                }
            }
        };
        let reply = match prepared {
            Ok(command) => match node.propose(command) {
                Ok(id) => {
                    let stamp = match &call.request {
                        Request::Produce { stamp, .. } => Some(*stamp),
                        Request::Register { .. } => None,
                    };
                    let waiter = Waiter::Call {
                        call: call.id,
                        producer: call.producer,
                        stamp,
                    };
                    slot.pending.push(Pending { id, waiter });
                    self.note(|| format!("{to} accepted call {} at {id}", call.id));
                    return self.handle_ready(to);
                }
                Err(ProposeError::NotLeader { leader }) => Reply::Retry { hint: leader },
                Err(ProposeError::Storage(never)) => match never {},
            },
            Err(reply) => reply,
        };
        self.post_packet(Packet::Reply {
            producer: call.producer,
            call: call.id,
            reply,
        });
        Ok(())
    }

    fn producer_hears(&mut self, index: usize, call: u64, reply: Reply) -> Result<(), Violation> {
        let now = self.now;
        let producer = &mut self.producers[index];
        if producer.waiting.map(|(id, _)| id) != Some(call) {
            // The answer to a call the producer gave up on.
            return Ok(());
        }
        self.note(|| format!("producer {index} call {call} answered: {reply:?}"));
        if matches!(reply, Reply::Registered { .. }) {
            self.stats.registrations += 1;
        }
        let producer = &mut self.producers[index];
        match producer.hear(reply, now) {
            Event::Nothing => Ok(()),
            Event::Confirmed { batch, offset } => self.checker.check_confirmed(
                index as u64,
                batch.sequence.get(),
                batch.number,
                offset,
            ),
            Event::Broken(why) => Err(Violation::new(
                ViolationKind::WriteRefused,
                format!("producer {index} {why}"),
            )),
        }
    }

    fn tick_nodes(&mut self) -> Result<(), Violation> {
        let ids: Vec<NodeId> = self.slots.keys().copied().collect();
        for id in ids {
            // A slow clock skips the tick. A fast one ticks twice.
            let skew = if self.quiet {
                0.0
            } else {
                self.config.clock_skew
            };
            let slow = self.rng.chance(skew);
            let fast = self.rng.chance(skew / 2.0);
            let ticks = match (slow, fast) {
                (true, _) => 0,
                (false, true) => 2,
                (false, false) => 1,
            };
            for _ in 0..ticks {
                let Some(node) = self.slots.get_mut(&id).and_then(|slot| slot.node.as_mut()) else {
                    break;
                };
                node.tick().unwrap_or_else(|never| match never {});
                self.handle_ready(id)?;
            }
        }
        Ok(())
    }

    // ---- driving one node ------------------------------------------------

    /// Does what a real driver does with a `Ready`, in the required order:
    /// persist, then send, then apply. Also where crashes in the middle of
    /// a step happen, and where the checker gets to look.
    fn handle_ready(&mut self, id: NodeId) -> Result<(), Violation> {
        let bug = self.config.bug;
        let slot = self.slots.get_mut(&id).expect("known node");
        let Some(node) = slot.node.as_mut() else {
            return Ok(());
        };
        let ready = node.ready().unwrap_or_else(|never| match never {});

        if !ready.is_idle() && slot.doom == Some(Doom::BeforePersist) {
            self.crash(id, "before persisting");
            return Ok(());
        }

        // 1. The term and vote.
        if let Some(hard) = ready.hard_state {
            if bug != Some(Bug::SkipHardStateWrite) {
                if hard.term < slot.hard.term {
                    return Err(Violation::new(
                        ViolationKind::TermWentBackwards,
                        format!("{id} went from {} back to {}", slot.hard.term, hard.term),
                    ));
                }
                slot.hard = hard;
            }
        }
        // 2. The log.
        if ready.must_sync && bug != Some(Bug::SkipLogSync) {
            node.log_mut().sync();
        }

        if !ready.is_idle() && slot.doom == Some(Doom::BeforeSend) {
            self.crash(id, "before sending");
            return Ok(());
        }

        // The checker looks at the node now that its state is durable.
        let term = node.term();
        self.stats.max_term = self.stats.max_term.max(term.get());
        if node.is_leader() {
            let newly_seen = self.checker.terms_with_a_leader();
            self.checker.observe_leader(term, id)?;
            if self.checker.terms_with_a_leader() > newly_seen {
                self.checker
                    .check_leader_log(id, term, node.log().working())?;
            }
        }

        // 3. Apply what is committed.
        let mut registered = Vec::new();
        while slot.applied < ready.commit_index {
            let next = slot.applied.next();
            let Some(entry) = node.log().working().get(next) else {
                return Err(Violation::new(
                    ViolationKind::CommittedEntryChanged,
                    format!(
                        "{id} has commit index {} but no entry at {next}",
                        ready.commit_index
                    ),
                ));
            };
            self.checker.observe_apply(id, term, entry)?;
            let applied = slot.state.apply(entry).map_err(|error| {
                Violation::new(
                    ViolationKind::StateMachineDiverged,
                    format!("{id} could not apply {}: {error}", entry.id),
                )
            })?;
            self.checker.observe_result(id, next, applied)?;
            if let Applied::ProducerReady { id: producer, .. } = applied {
                // What a registration reports is read right here, before
                // anything after it is applied.
                registered.push((next, progress(&slot.state, producer)));
            }
            slot.applied = next;
        }

        // A proposal is acknowledged to its client once the leader that
        // accepted it, still leading the same term, sees it committed.
        let is_leader = node.is_leader();
        let mut still_pending = Vec::new();
        let mut replies = Vec::new();
        for pending in slot.pending.drain(..) {
            if !is_leader || pending.id.term != term {
                // Leadership was lost. The outcome is unknown to this
                // node, and a real client would have to ask the new
                // leader.
                continue;
            }
            if pending.id.index > ready.commit_index {
                still_pending.push(pending);
                continue;
            }
            match pending.waiter {
                Waiter::Proposal(number) => {
                    self.checker.check_ack(pending.id, number)?;
                    self.stats.acknowledged += 1;
                }
                Waiter::Call {
                    call,
                    producer,
                    stamp,
                } => {
                    let applied = self.checker.result(pending.id.index);
                    let mut last = registered
                        .iter()
                        .find(|(index, _)| *index == pending.id.index)
                        .and_then(|(_, last)| *last);
                    if bug == Some(Bug::LeaderMemory) {
                        // The leader's memory stands in for the state.
                        match (applied, stamp) {
                            (Some(Applied::Appended { base_offset, .. }), Some(stamp)) => {
                                let key = (stamp.producer, stamp.sequence);
                                slot.memory.insert(key, base_offset);
                            }
                            (Some(Applied::ProducerReady { id, .. }), _) => {
                                last = slot
                                    .memory
                                    .iter()
                                    .filter(|((producer, _), _)| *producer == id)
                                    .map(|((_, sequence), offset)| (*sequence, *offset))
                                    .next_back();
                            }
                            _ => {}
                        }
                    }
                    let reply = answer(applied, last);
                    replies.push(Packet::Reply {
                        producer,
                        call,
                        reply,
                    });
                }
            }
        }
        slot.pending = still_pending;

        // 4. Send.
        for message in ready.messages {
            self.post(message);
        }
        for reply in replies {
            self.post_packet(reply);
        }
        Ok(())
    }

    // ---- whole-cluster checks --------------------------------------------

    fn check_all_logs(&self) -> Result<(), Violation> {
        let mut logs: Vec<(NodeId, &MemLog)> = Vec::new();
        for (id, slot) in &self.slots {
            match &slot.node {
                Some(node) => {
                    logs.push((*id, node.log().working()));
                    if node.is_leader() {
                        self.checker
                            .check_leader_log(*id, node.term(), node.log().working())?;
                    }
                }
                None => logs.push((*id, &slot.disk)),
            }
        }
        self.checker.check_logs(&logs)
    }

    // ---- reporting -------------------------------------------------------

    fn note(&mut self, event: impl FnOnce() -> String) {
        if !self.config.trace {
            return;
        }
        if self.trace.len() == TRACE_LEN {
            self.trace.pop_front();
        }
        let line = format!("{:>6} {}", self.now, event());
        self.trace.push_back(line);
    }

    fn stamp(&self, mut violation: Violation) -> Violation {
        violation.seed = self.config.seed;
        violation.tick = self.now;
        violation.trace = self.trace.iter().cloned().collect();
        violation
    }

    fn report(&self) -> Report {
        let mut report = Report {
            seed: self.config.seed,
            ticks: self.now,
            messages_sent: self.stats.sent,
            messages_delivered: self.stats.delivered,
            messages_lost: self.stats.lost,
            messages_duplicated: self.stats.duplicated,
            crashes: self.stats.crashes,
            full_restarts: self.stats.full_restarts,
            producer_restarts: self.stats.producer_restarts,
            partitions: self.stats.partitions,
            leaders_elected: self.checker.terms_with_a_leader() as u64,
            max_term: self.stats.max_term,
            proposals: self.stats.proposals,
            accepted: self.stats.accepted,
            acknowledged: self.stats.acknowledged,
            committed: self.checker.committed().len() as u64,
            records: self.checker.records(),
            batches: self.stats.batches,
            resends: self.stats.resends,
            repeats: self.stats.known_repeats + self.checker.repeats(),
            registrations: self.stats.registrations,
            fingerprint: 0,
        };
        report.fingerprint = self.fingerprint(&report);
        report
    }

    /// FNV-1a over the committed log and the counters.
    fn fingerprint(&self, report: &Report) -> u64 {
        let mut hash: u64 = 0xCBF2_9CE4_8422_2325;
        let mut mix = |value: u64| {
            for byte in value.to_le_bytes() {
                hash ^= u64::from(byte);
                hash = hash.wrapping_mul(0x0100_0000_01B3);
            }
        };
        for entry in self.checker.committed() {
            mix(entry.term().get());
            mix(entry.index().get());
            mix(crate::checker::command_number(&entry.command).unwrap_or(u64::MAX));
        }
        for counter in [
            report.ticks,
            report.messages_sent,
            report.messages_delivered,
            report.messages_lost,
            report.messages_duplicated,
            report.crashes,
            report.partitions,
            report.leaders_elected,
            report.max_term,
            report.proposals,
            report.accepted,
            report.acknowledged,
        ] {
            mix(counter);
        }
        hash
    }
}
