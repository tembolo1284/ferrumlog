//! Three real nodes on loopback ports, replicating through Raft.

use std::future::Future;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use fl_proto::redirect;
use fl_proto::testutil::TestCa;
use fl_proto::{pb, AdminClient, LogClient, RaftClient, TlsSettings};
use fl_server::{Config, Server, TlsFlags};
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint};
use tonic::Code;

/// A scratch directory that is deleted when dropped.
struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "ferrumlog-cluster-{tag}-{}-{n}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        TempDir(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Fails the test instead of hanging if something never completes.
async fn soon<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(30), future)
        .await
        .expect("timed out")
}

/// Picks a loopback port for a node to listen on later.
///
/// The port has to be free when the node gets round to binding it, and
/// again whenever a stopped node comes back. A port the system picks on
/// its own is not safe for that. Once it is let go, the system can hand
/// it to any connection another test opens. So these come from below
/// the range the system picks from, and each is handed out once per
/// process.
fn free_addr() -> SocketAddr {
    use std::sync::atomic::AtomicU16;

    const FIRST: u16 = 20_000;
    const COUNT: u16 = 10_000;
    static NEXT: AtomicU16 = AtomicU16::new(0);
    // Where to begin depends on the process, so two test runs at the
    // same time rarely try the same ports.
    let start = (u64::from(std::process::id()) * 7_919 % u64::from(COUNT)) as u16;
    for _ in 0..COUNT {
        let step = NEXT.fetch_add(1, Ordering::Relaxed) % COUNT;
        let port = FIRST + (start + step) % COUNT;
        let addr = SocketAddr::from(([127, 0, 0, 1], port));
        // Skip a port that something else is listening on.
        if std::net::TcpListener::bind(addr).is_ok() {
            return addr;
        }
    }
    panic!("no free loopback port");
}

/// True if a status says nothing about what became of a write: the node
/// does not lead, or it could not see the write through.
fn no_answer(status: &tonic::Status) -> bool {
    redirect::is_not_leader(status) || status.code() == Code::Unavailable
}

fn record(value: &str) -> pb::Record {
    pb::Record {
        key: None,
        value: value.as_bytes().to_vec(),
        timestamp_ms: 0,
    }
}

/// A batch that carries a producer's stamp.
fn stamped(
    producer: &pb::InitProducerResponse,
    topic: &str,
    sequence: u64,
    values: &[&str],
) -> pb::ProduceIdempotentRequest {
    pb::ProduceIdempotentRequest {
        topic: topic.into(),
        records: values.iter().map(|value| record(value)).collect(),
        producer_id: producer.producer_id,
        epoch: producer.epoch,
        sequence,
    }
}

/// What a cluster that runs over TLS needs: the authority, the files
/// every node starts with, and a certificate for the test to call with.
struct Secrets {
    ca: TestCa,
    files: TempDir,
    flags: TlsFlags,
    client: TlsSettings,
}

impl Secrets {
    /// Every node listens on 127.0.0.1, so one certificate for that
    /// address serves them all. The client's names no node.
    fn new(tag: &str) -> Secrets {
        let ca = TestCa::new("cluster");
        let files = TempDir::new(tag);
        let (cert, key) = ca.issue_pem(&["127.0.0.1"]);
        let write = |name: &str, text: &str| {
            let path = files.path().join(name);
            std::fs::write(&path, text).unwrap();
            Some(path)
        };
        let flags = TlsFlags {
            cert: write("node.pem", &cert),
            key: write("node.key", &key),
            ca: write("ca.pem", ca.pem()),
        };
        let client = ca.issue(&["client.example"]);
        Secrets {
            ca,
            files,
            flags,
            client,
        }
    }
}

/// A cluster whose nodes can be stopped and started one at a time. Nodes
/// are numbered from zero here and have ids from one.
struct Cluster {
    dirs: Vec<TempDir>,
    addrs: Vec<SocketAddr>,
    servers: Vec<Option<Server>>,
    /// Set if the cluster runs over TLS.
    secrets: Option<Secrets>,
}

impl Cluster {
    async fn start(tag: &str, size: usize) -> Cluster {
        Cluster::start_with(tag, size, None).await
    }

    /// The same cluster with TLS on, on every node.
    async fn start_tls(tag: &str, size: usize) -> Cluster {
        Cluster::start_with(tag, size, Some(Secrets::new(tag))).await
    }

    async fn start_with(tag: &str, size: usize, secrets: Option<Secrets>) -> Cluster {
        let mut cluster = Cluster {
            dirs: (0..size).map(|_| TempDir::new(tag)).collect(),
            addrs: (0..size).map(|_| free_addr()).collect(),
            servers: (0..size).map(|_| None).collect(),
            secrets,
        };
        for node in 0..size {
            cluster.start_node(node).await;
        }
        cluster
    }

    fn config(&self, node: usize) -> Config {
        let peers = self
            .addrs
            .iter()
            .enumerate()
            .map(|(index, addr)| format!("{}={addr}", index + 1))
            .collect();
        Config {
            node_id: node as u64 + 1,
            data_dir: self.dirs[node].path().to_path_buf(),
            listen: self.addrs[node],
            advertise: None,
            metrics_listen: "127.0.0.1:0".parse().unwrap(),
            no_metrics: true,
            segment_bytes: 64 << 20,
            max_commit_batch: 256,
            unsafe_no_fsync: false,
            peers,
            // Short ticks, so elections take a fraction of a second.
            tick_ms: 20,
            tls: match &self.secrets {
                Some(secrets) => secrets.flags.clone(),
                None => TlsFlags::default(),
            },
        }
    }

    async fn start_node(&mut self, node: usize) {
        assert!(self.servers[node].is_none(), "node {node} is running");
        self.servers[node] = Some(Server::start(self.config(node)).await.unwrap());
    }

    async fn stop_node(&mut self, node: usize) {
        let server = self.servers[node].take().expect("node is not running");
        soon(server.stop()).await.unwrap();
    }

    async fn stop_all(&mut self) {
        for node in 0..self.servers.len() {
            if self.servers[node].is_some() {
                self.stop_node(node).await;
            }
        }
    }

    fn running(&self) -> Vec<usize> {
        (0..self.servers.len())
            .filter(|node| self.servers[*node].is_some())
            .collect()
    }

    /// A connection to `node`, the way this cluster wants it: in the
    /// clear, or over TLS with the test's client certificate.
    async fn channel(&self, node: usize) -> Channel {
        let endpoint = match &self.secrets {
            Some(secrets) => Endpoint::from_shared(format!("https://{}", self.addrs[node]))
                .unwrap()
                .tls_config(secrets.client.client())
                .unwrap(),
            None => Endpoint::from_shared(format!("http://{}", self.addrs[node])).unwrap(),
        };
        endpoint.connect().await.unwrap()
    }

    async fn log(&self, node: usize) -> LogClient<Channel> {
        LogClient::new(self.channel(node).await)
    }

    async fn status(&self, node: usize) -> pb::StatusResponse {
        let mut admin = AdminClient::new(self.channel(node).await);
        admin
            .status(pb::StatusRequest {})
            .await
            .unwrap()
            .into_inner()
    }

    /// Waits until the running nodes agree on one leader, and returns it.
    async fn leader(&self) -> usize {
        soon(async {
            loop {
                let mut statuses = Vec::new();
                for node in self.running() {
                    statuses.push((node, self.status(node).await));
                }
                let leaders: Vec<usize> = statuses
                    .iter()
                    .filter(|(_, status)| status.role == pb::Role::Leader as i32)
                    .map(|(node, _)| *node)
                    .collect();
                if let [leader] = leaders[..] {
                    let id = leader as u64 + 1;
                    if statuses.iter().all(|(_, s)| s.leader_id == Some(id)) {
                        return leader;
                    }
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
    }

    /// Waits until `node` has applied everything the leader has committed.
    async fn caught_up(&self, node: usize) {
        soon(async {
            loop {
                let leader = self.leader().await;
                let target = self.status(leader).await.commit_index;
                if self.status(node).await.applied_index >= target {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await;
    }

    /// Creates a topic through whichever node currently leads.
    async fn create(&self, name: &str) {
        soon(async {
            loop {
                let leader = self.leader().await;
                let request = pb::CreateTopicRequest { name: name.into() };
                if self.log(leader).await.create_topic(request).await.is_ok() {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await;
    }

    /// Produces through whichever node currently leads. A fresh leader
    /// turns writes away for a moment, so this tries until one is taken.
    async fn produce(&self, topic: &str, values: &[&str]) -> pb::ProduceResponse {
        soon(async {
            loop {
                let leader = self.leader().await;
                let request = pb::ProduceRequest {
                    topic: topic.into(),
                    records: values.iter().map(|value| record(value)).collect(),
                };
                match self.log(leader).await.produce(request).await {
                    Ok(response) => return response.into_inner(),
                    Err(status) if redirect::is_not_leader(&status) => {}
                    Err(status) => panic!("produce failed: {status}"),
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
    }

    /// Registers a producer through whichever node currently leads.
    async fn register(&self, name: &str) -> pb::InitProducerResponse {
        soon(async {
            loop {
                let leader = self.leader().await;
                let request = pb::InitProducerRequest { name: name.into() };
                match self.log(leader).await.init_producer(request).await {
                    Ok(response) => return response.into_inner(),
                    Err(status) if no_answer(&status) => {}
                    Err(status) => panic!("registering failed: {status}"),
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
    }

    /// Sends a stamped batch the way a producer has to. No answer means
    /// the outcome is unknown, so the same batch goes out again, to
    /// whichever node leads by then, until a node answers. A refusal is
    /// an answer too, and is final.
    async fn send(
        &self,
        batch: &pb::ProduceIdempotentRequest,
    ) -> Result<pb::ProduceIdempotentResponse, tonic::Status> {
        soon(async {
            loop {
                let leader = self.leader().await;
                let mut client = self.log(leader).await;
                match client.produce_idempotent(batch.clone()).await {
                    Ok(response) => return Ok(response.into_inner()),
                    Err(status) if no_answer(&status) => {}
                    Err(status) => return Err(status),
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
    }

    /// Every value in a topic, read from `node`.
    async fn values(&self, node: usize, topic: &str) -> Vec<String> {
        let request = pb::FetchRequest {
            topic: topic.into(),
            offset: 0,
            max_records: 0,
            max_bytes: 0,
        };
        let fetched = self.log(node).await.fetch(request).await.unwrap();
        fetched
            .into_inner()
            .records
            .into_iter()
            .map(|consumed| String::from_utf8(consumed.record.unwrap().value).unwrap())
            .collect()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_nodes_elect_a_leader_and_replicate() {
    let mut cluster = Cluster::start("replicate", 3).await;
    let leader = cluster.leader().await;

    // One leader, two followers, and everyone lists the same three voters.
    let mut roles = Vec::new();
    for node in 0..3 {
        let status = cluster.status(node).await;
        assert_eq!(status.voters.len(), 3);
        assert_eq!(status.leader_id, Some(leader as u64 + 1));
        roles.push(status.role);
    }
    roles.sort_unstable();
    let follower = pb::Role::Follower as i32;
    assert_eq!(roles, [follower, follower, pb::Role::Leader as i32]);

    cluster.create("quotes").await;
    let produced = cluster.produce("quotes", &["a", "b"]).await;
    assert_eq!((produced.base_offset, produced.count), (0, 2));
    let produced = cluster.produce("quotes", &["c"]).await;
    assert_eq!(produced.base_offset, 2);

    // Every node serves the records once it has caught up, the followers
    // included.
    for node in 0..3 {
        cluster.caught_up(node).await;
        assert_eq!(cluster.values(node, "quotes").await, ["a", "b", "c"]);
    }
    // All three logs end at the same entry.
    let last = cluster.status(leader).await.last_log;
    for node in 0..3 {
        assert_eq!(cluster.status(node).await.last_log, last);
    }
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_redirects_writes_to_the_leader() {
    let mut cluster = Cluster::start("redirect", 3).await;
    let leader = cluster.leader().await;
    cluster.create("quotes").await;
    let follower = (leader + 1) % 3;

    let request = pb::ProduceRequest {
        topic: "quotes".into(),
        records: vec![record("x")],
    };
    let status = cluster
        .log(follower)
        .await
        .produce(request)
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::FailedPrecondition);
    assert!(redirect::is_not_leader(&status));
    let hint = redirect::leader_hint(&status).expect("the follower knows the leader");
    assert_eq!(hint.node_id.get(), leader as u64 + 1);
    assert_eq!(hint.addr, Some(cluster.addrs[leader].to_string()));

    // The refused write left no trace anywhere.
    for node in 0..3 {
        cluster.caught_up(node).await;
        assert!(cluster.values(node, "quotes").await.is_empty());
    }
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_cluster_survives_losing_its_leader() {
    let mut cluster = Cluster::start("failover", 3).await;
    cluster.create("quotes").await;
    cluster.produce("quotes", &["before"]).await;
    let old_leader = cluster.leader().await;
    let old_term = cluster.status(old_leader).await.term;

    cluster.stop_node(old_leader).await;

    // The two that are left elect a new leader in a later term, and
    // nothing that was acknowledged is missing.
    let new_leader = cluster.leader().await;
    assert_ne!(new_leader, old_leader);
    assert!(cluster.status(new_leader).await.term > old_term);
    cluster.produce("quotes", &["during"]).await;
    assert_eq!(
        cluster.values(new_leader, "quotes").await,
        ["before", "during"]
    );

    // The old leader comes back as a follower and catches up on what it
    // missed.
    cluster.start_node(old_leader).await;
    cluster.caught_up(old_leader).await;
    assert_eq!(
        cluster.values(old_leader, "quotes").await,
        ["before", "during"]
    );
    cluster.produce("quotes", &["after"]).await;
    for node in 0..3 {
        cluster.caught_up(node).await;
        assert_eq!(
            cluster.values(node, "quotes").await,
            ["before", "during", "after"]
        );
    }
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_without_a_majority_cannot_commit() {
    let mut cluster = Cluster::start("minority", 3).await;
    cluster.create("quotes").await;
    cluster.produce("quotes", &["safe"]).await;
    let leader = cluster.leader().await;
    for node in 0..3 {
        if node != leader {
            cluster.stop_node(node).await;
        }
    }

    // Alone, the leader can take the write into its log but never commit
    // it. It notices it has lost its majority, steps down, and tells the
    // client the outcome is unknown. The call does not hang.
    let request = pb::ProduceRequest {
        topic: "quotes".into(),
        records: vec![record("stranded")],
    };
    let status = soon(cluster.log(leader).await.produce(request))
        .await
        .unwrap_err();
    assert!(
        status.code() == Code::Unavailable || redirect::is_not_leader(&status),
        "{status}"
    );
    soon(async {
        while cluster.status(leader).await.role == pb::Role::Leader as i32 {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await;
    // It still serves what was committed, and nothing more.
    assert_eq!(cluster.values(leader, "quotes").await, ["safe"]);

    // With a second node back there is a majority again and writes go
    // through.
    cluster.start_node((leader + 1) % 3).await;
    cluster.produce("quotes", &["again"]).await;
    let values = cluster.values(cluster.leader().await, "quotes").await;
    assert_eq!(values.first().map(String::as_str), Some("safe"));
    assert_eq!(values.last().map(String::as_str), Some("again"));
    // The stranded write may or may not have made it. That is what
    // "outcome unknown" means. It is never there twice.
    assert!(values.iter().filter(|value| *value == "stranded").count() <= 1);
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_whole_cluster_restart_keeps_the_data() {
    let mut cluster = Cluster::start("restart", 3).await;
    cluster.create("quotes").await;
    cluster.create("trades").await;
    for value in ["a", "b", "c", "d"] {
        cluster.produce("quotes", &[value]).await;
    }
    cluster.produce("trades", &["t1", "t2"]).await;
    let term = cluster.status(cluster.leader().await).await.term;

    cluster.stop_all().await;
    for node in 0..3 {
        cluster.start_node(node).await;
    }

    // A new term, and every node rebuilds the same topics from its log.
    let leader = cluster.leader().await;
    assert!(cluster.status(leader).await.term > term);
    cluster.produce("quotes", &["e"]).await;
    for node in 0..3 {
        cluster.caught_up(node).await;
        assert_eq!(
            cluster.values(node, "quotes").await,
            ["a", "b", "c", "d", "e"]
        );
        assert_eq!(cluster.values(node, "trades").await, ["t1", "t2"]);
    }
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_sent_again_after_a_leader_change_is_written_once() {
    use fl_proto::producer_error::{self, ProducerError};
    use fl_types::ProducerEpoch;

    let mut cluster = Cluster::start("idempotent-failover", 3).await;
    cluster.create("audit").await;
    let planck = cluster.register("planck").await;
    let first_leader = cluster.leader().await;

    // A follower takes no stamped write. It points at the leader, as it
    // does for any other write.
    let batch = stamped(&planck, "audit", 0, &["a", "b"]);
    let follower = (first_leader + 1) % 3;
    let mut client = cluster.log(follower).await;
    let status = client.produce_idempotent(batch.clone()).await.unwrap_err();
    assert!(redirect::is_not_leader(&status));
    assert_eq!(producer_error::from_status(&status), None);

    let written = cluster.send(&batch).await.unwrap();
    assert_eq!(
        (written.base_offset, written.count, written.duplicate),
        (0, 2, false)
    );

    // Say that answer never reached the producer, and the leader is gone
    // by the time it tries again. The new leader has the batch in its
    // log and knows it for a repeat.
    cluster.stop_node(first_leader).await;
    let again = cluster.send(&batch).await.unwrap();
    assert_eq!(
        (again.base_offset, again.count, again.duplicate),
        (0, 2, true)
    );

    // Next, a batch that is on its way when the leader goes down. The
    // old leader comes back first, so that two nodes are left after.
    cluster.start_node(first_leader).await;
    cluster.caught_up(first_leader).await;
    let second_leader = cluster.leader().await;
    let next = stamped(&planck, "audit", 1, &["c"]);
    let mut client = cluster.log(second_leader).await;
    let in_flight = client.produce_idempotent(next.clone());
    let (answer, ()) = tokio::join!(in_flight, cluster.stop_node(second_leader));

    // Unless it was answered, the producer cannot tell whether the
    // batch got in. It sends the same batch until some node says.
    let settled = cluster.send(&next).await.unwrap();
    assert_eq!((settled.base_offset, settled.count), (2, 1));
    if let Ok(answer) = answer {
        // It was answered, so what settled it was a repeat.
        let answer = answer.into_inner();
        assert_eq!((answer.base_offset, answer.count), (2, 1));
        assert!(settled.duplicate);
    }

    // A new instance takes over. Registering tells it how far the old
    // one got, and shuts the old one out.
    let newer = cluster.register("planck").await;
    assert_eq!(newer.producer_id, planck.producer_id);
    assert_eq!(newer.epoch, planck.epoch + 1);
    assert_eq!(
        newer.progress,
        [pb::ProducerProgress {
            topic: "audit".into(),
            last_sequence: 1,
            last_base_offset: 2,
            last_count: 1,
        }]
    );
    let late = stamped(&planck, "audit", 2, &["late"]);
    let fenced = cluster.send(&late).await.unwrap_err();
    assert_eq!(
        producer_error::from_status(&fenced),
        Some(ProducerError::Fenced {
            current: ProducerEpoch::new(newer.epoch)
        })
    );
    let onward = cluster.send(&stamped(&newer, "audit", 2, &["d"])).await;
    let onward = onward.unwrap();
    assert_eq!((onward.base_offset, onward.duplicate), (3, false));

    // Every node ends up with each record once, in order.
    cluster.start_node(second_leader).await;
    for node in 0..3 {
        cluster.caught_up(node).await;
        assert_eq!(cluster.values(node, "audit").await, ["a", "b", "c", "d"]);
    }
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_sent_again_after_a_full_restart_is_written_once() {
    use fl_proto::producer_error::{self, ProducerError};
    use fl_types::Sequence;

    let mut cluster = Cluster::start("idempotent-restart", 3).await;
    cluster.create("audit").await;
    cluster.create("fills").await;
    let planck = cluster.register("planck").await;

    let audit_0 = stamped(&planck, "audit", 0, &["a"]);
    let audit_1 = stamped(&planck, "audit", 1, &["b", "c"]);
    let fills_0 = stamped(&planck, "fills", 0, &["f"]);
    for batch in [&audit_0, &audit_1, &fills_0] {
        assert!(!cluster.send(batch).await.unwrap().duplicate);
    }

    cluster.stop_all().await;
    for node in 0..3 {
        cluster.start_node(node).await;
    }

    // No node remembers anything it did not write down. Each rebuilds
    // what the producer wrote from its log, so the last batch of each
    // topic is still known for a repeat and keeps its offsets.
    let again = cluster.send(&audit_1).await.unwrap();
    assert_eq!(
        (again.base_offset, again.count, again.duplicate),
        (1, 2, true)
    );
    let again = cluster.send(&fills_0).await.unwrap();
    assert_eq!(
        (again.base_offset, again.count, again.duplicate),
        (0, 1, true)
    );
    // An older batch is refused, not written a second time.
    let old = cluster.send(&audit_0).await.unwrap_err();
    assert_eq!(
        producer_error::from_status(&old),
        Some(ProducerError::SequenceCommitted {
            last: Sequence::new(1)
        })
    );
    // The same instance carries on with its id and epoch.
    let onward = cluster.send(&stamped(&planck, "audit", 2, &["d"])).await;
    let onward = onward.unwrap();
    assert_eq!((onward.base_offset, onward.duplicate), (3, false));

    // A producer that restarted as well registers again and is told
    // where each topic stands.
    let newer = cluster.register("planck").await;
    assert_eq!(newer.producer_id, planck.producer_id);
    assert_eq!(newer.epoch, planck.epoch + 1);
    let progress =
        |topic: &str, last_sequence, last_base_offset, last_count| pb::ProducerProgress {
            topic: topic.into(),
            last_sequence,
            last_base_offset,
            last_count,
        };
    assert_eq!(
        newer.progress,
        [progress("audit", 2, 3, 1), progress("fills", 0, 0, 1)]
    );

    for node in 0..3 {
        cluster.caught_up(node).await;
        assert_eq!(cluster.values(node, "audit").await, ["a", "b", "c", "d"]);
        assert_eq!(cluster.values(node, "fills").await, ["f"]);
    }
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_writers_all_land_exactly_once() {
    let mut cluster = Cluster::start("concurrent", 3).await;
    // The race needs one leader from start to finish. A plain write that
    // meets a change of leader has an unknown outcome, and then there is
    // nothing to say about "exactly once". A disk that stalls for longer
    // than an election timeout deposes a healthy leader, so a round that
    // loses its leader is run again on a fresh topic.
    let mut round = 1;
    while !writers_race(&cluster, &format!("quotes-{round}")).await {
        assert!(round < 5, "the leader changed in {round} rounds running");
        round += 1;
    }
    cluster.stop_all().await;
}

/// One round of concurrent writers on `topic`, all through one leader.
/// Checks that every record landed once, in each writer's order, on every
/// node. Returns false, having checked nothing, if the leader changed
/// while the writers were at work.
async fn writers_race(cluster: &Cluster, topic: &str) -> bool {
    const WRITERS: usize = 8;
    const EACH: usize = 25;

    cluster.create(topic).await;
    let leader = cluster.leader().await;
    // Make sure the leader is taking writes before the race starts.
    cluster.produce(topic, &["first"]).await;

    let mut tasks = Vec::new();
    for writer in 0..WRITERS {
        let mut client = cluster.log(leader).await;
        let topic = topic.to_owned();
        tasks.push(tokio::spawn(async move {
            for sequence in 0..EACH {
                let request = pb::ProduceRequest {
                    topic: topic.clone(),
                    records: vec![record(&format!("w{writer}-{sequence}"))],
                };
                client.produce(request).await?;
            }
            Ok::<(), tonic::Status>(())
        }));
    }
    let mut leader_changed = false;
    for task in tasks {
        match soon(task).await.unwrap() {
            Ok(()) => {}
            // The two answers of a node that stopped leading: to a write
            // it had not taken yet, and to one it could not confirm.
            Err(status) if redirect::is_not_leader(&status) => leader_changed = true,
            Err(status)
                if status.code() == Code::Unavailable
                    && status.message().contains("leadership changed") =>
            {
                leader_changed = true;
            }
            Err(status) => panic!("a write failed: {status}"),
        }
    }
    if leader_changed {
        return false;
    }

    let mut expected: Vec<String> = (0..WRITERS)
        .flat_map(|writer| (0..EACH).map(move |sequence| format!("w{writer}-{sequence}")))
        .collect();
    expected.push("first".into());
    expected.sort();
    for node in 0..3 {
        cluster.caught_up(node).await;
        let mut values = cluster.values(node, topic).await;
        // Each writer's records are in the order it sent them.
        for writer in 0..WRITERS {
            let prefix = format!("w{writer}-");
            let own: Vec<usize> = values
                .iter()
                .filter_map(|value| value.strip_prefix(&prefix))
                .map(|sequence| sequence.parse().unwrap())
                .collect();
            assert_eq!(own, (0..EACH).collect::<Vec<_>>(), "writer {writer}");
        }
        values.sort();
        assert_eq!(values, expected, "node {node}");
    }
    true
}

#[tokio::test]
async fn a_node_missing_from_its_own_peer_list_refuses_to_start() {
    let dir = TempDir::new("outsider");
    let config = Config {
        node_id: 4,
        data_dir: dir.path().to_path_buf(),
        listen: "127.0.0.1:0".parse().unwrap(),
        advertise: None,
        metrics_listen: "127.0.0.1:0".parse().unwrap(),
        no_metrics: true,
        segment_bytes: 64 << 20,
        max_commit_batch: 256,
        unsafe_no_fsync: false,
        peers: vec!["1=127.0.0.1:1".into(), "2=127.0.0.1:2".into()],
        tick_ms: 20,
        tls: TlsFlags::default(),
    };
    let error = Server::start(config.clone()).await.err().unwrap();
    assert!(error.to_string().contains("not in --peers"), "{error}");

    let mut malformed = config;
    malformed.peers = vec!["nonsense".into()];
    let error = Server::start(malformed).await.err().unwrap();
    assert!(error.to_string().contains("id=host:port"), "{error}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tls_cluster_replicates_and_survives_losing_its_leader() {
    let mut cluster = Cluster::start_tls("tls", 3).await;
    cluster.create("quotes").await;
    cluster.produce("quotes", &["before"]).await;
    for node in 0..3 {
        cluster.caught_up(node).await;
        assert_eq!(cluster.values(node, "quotes").await, ["before"]);
    }

    // The two that are left elect a new leader, over TLS like the rest.
    let old_leader = cluster.leader().await;
    cluster.stop_node(old_leader).await;
    let new_leader = cluster.leader().await;
    assert_ne!(new_leader, old_leader);
    cluster.produce("quotes", &["during"]).await;

    // The old leader comes back and catches up.
    cluster.start_node(old_leader).await;
    cluster.caught_up(old_leader).await;
    assert_eq!(
        cluster.values(old_leader, "quotes").await,
        ["before", "during"]
    );
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tls_node_turns_away_callers_it_cannot_trust() {
    let mut cluster = Cluster::start_tls("tls-callers", 1).await;
    let secrets = cluster.secrets.as_ref().unwrap();
    let addr = cluster.addrs[0];
    let status = |channel: Channel| async move {
        let mut admin = AdminClient::new(channel);
        admin.status(pb::StatusRequest {}).await
    };
    let over_tls = |tls: ClientTlsConfig| {
        Endpoint::from_shared(format!("https://{addr}"))
            .unwrap()
            .tls_config(tls)
            .unwrap()
            .connect_lazy()
    };
    let trusts_the_cluster =
        || ClientTlsConfig::new().ca_certificate(Certificate::from_pem(secrets.ca.pem()));

    // A client with a certificate from the authority is served.
    status(over_tls(secrets.client.client())).await.unwrap();

    // In the clear, nobody is.
    let plain = Endpoint::from_shared(format!("http://{addr}")).unwrap();
    status(plain.connect_lazy()).await.unwrap_err();

    // Nor without a certificate, nor with one from another authority.
    status(over_tls(trusts_the_cluster())).await.unwrap_err();
    let (cert, key) = TestCa::new("stranger").issue_pem(&["client.example"]);
    let stranger = tonic::transport::Identity::from_pem(cert, key);
    status(over_tls(trusts_the_cluster().identity(stranger)))
        .await
        .unwrap_err();

    // The client's certificate does not let it speak Raft as node 1.
    let mut raft = RaftClient::new(over_tls(secrets.client.client()));
    let vote = pb::RequestVoteRequest {
        term: 1_000,
        candidate_id: 1,
        last_log: None,
    };
    let refused = raft.request_vote(vote).await.unwrap_err();
    assert_eq!(refused.code(), Code::PermissionDenied);
    // The node took no notice of the vote request.
    assert!(cluster.status(0).await.term < 1_000);
    cluster.stop_all().await;
}

#[tokio::test]
async fn a_node_whose_certificate_names_another_host_refuses_to_start() {
    let secrets = Secrets::new("tls-own-name");
    let dir = TempDir::new("tls-own-name");
    // A certificate from the right authority, for a host that is not
    // the one this node has in the peer list.
    let (cert, key) = secrets.ca.issue_pem(&["elsewhere.example"]);
    let write = |name: &str, text: &str| {
        let path = secrets.files.path().join(name);
        std::fs::write(&path, text).unwrap();
        Some(path)
    };
    let mut flags = secrets.flags.clone();
    flags.cert = write("elsewhere.pem", &cert);
    flags.key = write("elsewhere.key", &key);
    let config = |peers: Vec<String>, tls: TlsFlags| Config {
        node_id: 1,
        data_dir: dir.path().to_path_buf(),
        listen: "127.0.0.1:0".parse().unwrap(),
        advertise: None,
        metrics_listen: "127.0.0.1:0".parse().unwrap(),
        no_metrics: true,
        segment_bytes: 64 << 20,
        max_commit_batch: 256,
        unsafe_no_fsync: false,
        peers,
        tick_ms: 20,
        tls,
    };
    let peers = || vec!["1=127.0.0.1:20999".to_owned()];

    let refused = Server::start(config(peers(), flags.clone())).await;
    let error = refused.err().unwrap().to_string();
    assert!(error.contains("does not name \"127.0.0.1\""), "{error}");
    assert!(error.contains("node 1 in --peers"), "{error}");

    // With a certificate for that host, the same node starts.
    let server = Server::start(config(peers(), secrets.flags.clone()));
    soon(server.await.unwrap().stop()).await.unwrap();

    // A node with no peer list has no name to live up to.
    let server = Server::start(config(Vec::new(), flags));
    soon(server.await.unwrap().stop()).await.unwrap();
}

#[tokio::test]
async fn a_node_that_cannot_use_its_tls_files_refuses_to_start() {
    let secrets = Secrets::new("tls-files");
    let dir = TempDir::new("tls-files");
    let config = |tls: TlsFlags| Config {
        node_id: 1,
        data_dir: dir.path().to_path_buf(),
        listen: "127.0.0.1:0".parse().unwrap(),
        advertise: None,
        metrics_listen: "127.0.0.1:0".parse().unwrap(),
        no_metrics: true,
        segment_bytes: 64 << 20,
        max_commit_batch: 256,
        unsafe_no_fsync: false,
        peers: Vec::new(),
        tick_ms: 20,
        tls,
    };
    let refused = |tls: TlsFlags| async {
        let error = Server::start(config(tls)).await.err().unwrap();
        error.to_string()
    };

    // A file that is not there.
    let mut missing = secrets.flags.clone();
    missing.key = Some(secrets.files.path().join("nope.key"));
    let error = refused(missing).await;
    assert!(error.contains("nope.key"), "{error}");

    // The key and the certificate the wrong way round.
    let mut swapped = secrets.flags.clone();
    std::mem::swap(&mut swapped.cert, &mut swapped.key);
    let error = refused(swapped).await;
    assert!(error.contains("unusable TLS files"), "{error}");

    // Only some of the three.
    let mut partial = secrets.flags.clone();
    partial.ca = None;
    let error = refused(partial).await;
    assert!(error.contains("go together"), "{error}");

    // With all three in order, the same node starts.
    let server = Server::start(config(secrets.flags.clone())).await.unwrap();
    soon(server.stop()).await.unwrap();
}
