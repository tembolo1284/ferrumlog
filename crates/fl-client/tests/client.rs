//! Client tests against real nodes, plus a scripted node for the paths a
//! single real node cannot produce: redirects and hangs.

use std::future::Future;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use fl_client::{
    Client, ClientConfig, ConsumedRecord, Error, FetchOptions, Role, StartAt, Subscription,
    TlsSettings,
};
use fl_proto::pb;
use fl_proto::redirect::{self, LeaderHint};
use fl_proto::testutil::TestCa;
use fl_proto::LogServer;
use fl_server::{Config, Server, TlsFlags};
use fl_types::{NodeId, Offset, Record, TopicId};
use tokio::net::TcpListener;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::server::TcpIncoming;
use tonic::{Code, Request, Response, Status};

/// A scratch directory that is deleted when dropped.
struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("ferrumlog-client-{tag}-{}-{n}", std::process::id()));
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

fn server_config(dir: &Path, listen: &str) -> Config {
    Config {
        node_id: 1,
        data_dir: dir.to_path_buf(),
        listen: listen.parse().unwrap(),
        advertise: None,
        metrics_listen: "127.0.0.1:0".parse().unwrap(),
        no_metrics: true,
        segment_bytes: 64 << 20,
        max_commit_batch: 256,
        unsafe_no_fsync: false,
        peers: Vec::new(),
        tick_ms: 20,
        tls: Default::default(),
    }
}

async fn start_server(dir: &TempDir) -> Server {
    Server::start(server_config(dir.path(), "127.0.0.1:0"))
        .await
        .unwrap()
}

/// An address nothing is listening on: connecting to it is refused. It
/// comes from `free_addr`, so no other test's node can end up on it.
async fn dead_addr() -> SocketAddr {
    free_addr()
}

/// A client config with short waits so failure tests finish quickly.
fn fast<I, S>(endpoints: I) -> ClientConfig
where
    I: IntoIterator<Item = S>,
    S: Into<String>,
{
    let mut config = ClientConfig::new(endpoints);
    config.connect_timeout = Duration::from_secs(2);
    config.request_timeout = Duration::from_secs(5);
    config.max_retries = 3;
    config.backoff_base = Duration::from_millis(10);
    config.backoff_max = Duration::from_millis(50);
    config
}

/// Fails the test instead of hanging if something never completes.
async fn soon<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(20), future)
        .await
        .expect("timed out")
}

fn records(values: &[&str]) -> Vec<Record> {
    values.iter().map(|v| Record::new(*v)).collect()
}

/// `offset=value` for each record.
fn summary(records: &[ConsumedRecord]) -> Vec<String> {
    records
        .iter()
        .map(|r| {
            format!(
                "{}={}",
                r.offset.get(),
                String::from_utf8_lossy(&r.record.value)
            )
        })
        .collect()
}

/// Reads from a subscription until `count` records have arrived.
async fn take(subscription: &mut Subscription, count: usize) -> Vec<ConsumedRecord> {
    let mut records = Vec::new();
    while records.len() < count {
        let batch = soon(subscription.next()).await.unwrap();
        assert!(!batch.records.is_empty());
        records.extend(batch.records);
    }
    records
}

/// A node that never does any work. It either tells every caller it is not
/// the leader, or it does not answer at all.
struct Scripted {
    hint: Option<LeaderHint>,
    delay: Duration,
    calls: Arc<AtomicU32>,
}

impl Scripted {
    async fn reject<T>(&self) -> Result<Response<T>, Status> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(self.delay).await;
        Err(redirect::not_leader(self.hint.as_ref()))
    }
}

#[tonic::async_trait]
impl fl_proto::Log for Scripted {
    async fn create_topic(
        &self,
        _: Request<pb::CreateTopicRequest>,
    ) -> Result<Response<pb::CreateTopicResponse>, Status> {
        self.reject().await
    }

    async fn list_topics(
        &self,
        _: Request<pb::ListTopicsRequest>,
    ) -> Result<Response<pb::ListTopicsResponse>, Status> {
        self.reject().await
    }

    async fn produce(
        &self,
        _: Request<pb::ProduceRequest>,
    ) -> Result<Response<pb::ProduceResponse>, Status> {
        self.reject().await
    }

    async fn init_producer(
        &self,
        _: Request<pb::InitProducerRequest>,
    ) -> Result<Response<pb::InitProducerResponse>, Status> {
        self.reject().await
    }

    async fn produce_idempotent(
        &self,
        _: Request<pb::ProduceIdempotentRequest>,
    ) -> Result<Response<pb::ProduceIdempotentResponse>, Status> {
        self.reject().await
    }

    async fn fetch(
        &self,
        _: Request<pb::FetchRequest>,
    ) -> Result<Response<pb::FetchResponse>, Status> {
        self.reject().await
    }

    type SubscribeStream = ReceiverStream<Result<pb::SubscribeResponse, Status>>;

    async fn subscribe(
        &self,
        _: Request<pb::SubscribeRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        self.reject().await
    }
}

/// Starts a scripted node and returns its address and call counter.
async fn start_scripted(hint: Option<LeaderHint>, delay: Duration) -> (SocketAddr, Arc<AtomicU32>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let calls = Arc::new(AtomicU32::new(0));
    let service = Scripted {
        hint,
        delay,
        calls: Arc::clone(&calls),
    };
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(LogServer::new(service))
            .serve_with_incoming(TcpIncoming::from(listener))
            .await
            .unwrap();
    });
    (addr, calls)
}

fn leader_at(addr: SocketAddr) -> Option<LeaderHint> {
    Some(LeaderHint {
        node_id: NodeId::new(1),
        addr: Some(addr.to_string()),
    })
}

#[tokio::test]
async fn round_trip_against_a_real_node() {
    let dir = TempDir::new("round-trip");
    let server = start_server(&dir).await;
    let client = soon(Client::connect(fast([server.grpc_addr().to_string()])))
        .await
        .unwrap();

    let created = client.create_topic("quotes").await.unwrap();
    assert_eq!((created.id, created.created), (TopicId::new(1), true));
    let again = client.create_topic("quotes").await.unwrap();
    assert_eq!((again.id, again.created), (TopicId::new(1), false));

    let keyed = Record::new("99.5").with_key("UST10Y");
    let produced = client
        .produce("quotes", vec![keyed.clone(), Record::new("b")])
        .await
        .unwrap();
    assert_eq!(produced.base_offset, Offset::ZERO);
    assert_eq!(produced.count, 2);
    let produced = client.produce("quotes", records(&["c"])).await.unwrap();
    assert_eq!(produced.base_offset, Offset::new(2));

    let batch = client
        .fetch("quotes", Offset::ZERO, FetchOptions::default())
        .await
        .unwrap();
    assert_eq!(summary(&batch.records), ["0=99.5", "1=b", "2=c"]);
    assert_eq!(batch.records[0].record.key, keyed.key);
    assert!(batch.records[0].record.timestamp.as_millis() > 0);
    assert_eq!(batch.high_watermark, Offset::new(3));
    assert_eq!(batch.next_offset(), Some(Offset::new(3)));

    let limited = FetchOptions {
        max_records: 1,
        max_bytes: 0,
    };
    let one = client
        .fetch("quotes", Offset::new(1), limited)
        .await
        .unwrap();
    assert_eq!(summary(&one.records), ["1=b"]);

    let topics = client.list_topics().await.unwrap();
    assert_eq!(topics.len(), 1);
    assert_eq!(topics[0].name, "quotes");
    assert_eq!(topics[0].high_watermark, Offset::new(3));

    let status = client.status().await.unwrap();
    assert_eq!(status.node_id, NodeId::new(1));
    assert_eq!(status.role, Role::Leader);
    assert_eq!(status.leader_id, Some(NodeId::new(1)));
    // One more than the writes, for the no-op from the node electing itself.
    assert_eq!(status.commit_index.get(), 4);
    assert_eq!(status.endpoint, format!("http://{}", server.grpc_addr()));
    assert_eq!(status.voters.len(), 1);

    soon(server.stop()).await.unwrap();
}

#[tokio::test]
async fn a_rejection_is_returned_at_once() {
    let dir = TempDir::new("rejected");
    let server = start_server(&dir).await;
    let client = Client::new(fast([server.grpc_addr().to_string()])).unwrap();

    let error = client.produce("nope", records(&["a"])).await.unwrap_err();
    assert!(matches!(error, Error::Rejected(_)), "{error:?}");
    assert_eq!(error.code(), Some(Code::NotFound));
    assert!(error.to_string().contains("does not exist"), "{error}");

    let error = client.create_topic("bad name").await.unwrap_err();
    assert_eq!(error.code(), Some(Code::InvalidArgument));

    let error = client
        .fetch("nope", Offset::ZERO, FetchOptions::default())
        .await
        .unwrap_err();
    assert_eq!(error.code(), Some(Code::NotFound));

    let error = match client.subscribe("nope", StartAt::Earliest).await {
        Ok(_) => panic!("subscribing to a missing topic should fail"),
        Err(error) => error,
    };
    assert_eq!(error.code(), Some(Code::NotFound));

    soon(server.stop()).await.unwrap();
}

#[tokio::test]
async fn reads_fail_over_to_a_live_endpoint() {
    let dir = TempDir::new("failover");
    let server = start_server(&dir).await;
    let live = server.grpc_addr().to_string();
    let dead = dead_addr().await.to_string();

    let client = Client::new(fast([dead.clone(), live.clone()])).unwrap();
    assert_eq!(client.endpoints()[0], format!("http://{dead}"));

    assert!(soon(client.list_topics()).await.unwrap().is_empty());
    // The client now starts with the node that answered.
    assert_eq!(client.endpoints()[0], format!("http://{live}"));

    // A call that is safe to repeat fails over too, and so does a write
    // once the client has settled on a live node.
    client.create_topic("quotes").await.unwrap();
    client.produce("quotes", records(&["a"])).await.unwrap();

    soon(server.stop()).await.unwrap();
}

#[tokio::test]
async fn ambiguous_writes_are_retried_only_when_asked() {
    // A node that accepts the request and then says nothing. The client
    // times out and cannot know whether the write happened.
    let (silent, calls) = start_scripted(None, Duration::from_secs(30)).await;
    let mut config = fast([silent.to_string()]);
    config.request_timeout = Duration::from_millis(150);

    // Default: one try, then the caller decides.
    let client = Client::new(config.clone()).unwrap();
    let error = soon(client.produce("quotes", records(&["a"])))
        .await
        .unwrap_err();
    assert!(
        matches!(error, Error::Unavailable { attempts: 1, .. }),
        "{error:?}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // A call that is safe to repeat uses every retry.
    let error = soon(client.create_topic("quotes")).await.unwrap_err();
    assert!(
        matches!(error, Error::Unavailable { attempts: 4, .. }),
        "{error:?}"
    );

    // Opted in: writes use every retry as well.
    config.retry_writes = true;
    let client = Client::new(config).unwrap();
    let error = soon(client.produce("quotes", records(&["a"])))
        .await
        .unwrap_err();
    assert!(
        matches!(error, Error::Unavailable { attempts: 4, .. }),
        "{error:?}"
    );
}

#[tokio::test]
async fn a_refused_connection_is_safe_to_retry_even_for_a_write() {
    let dir = TempDir::new("refused");
    let server = start_server(&dir).await;
    let live = server.grpc_addr().to_string();
    let dead = dead_addr().await.to_string();

    // The first endpoint is down. A refused connection means the write
    // never left this machine, so the client moves on without being told
    // that retrying writes is allowed.
    let client = Client::new(fast([dead.clone(), live.clone()])).unwrap();
    soon(client.create_topic("quotes")).await.unwrap();
    let fresh = Client::new(fast([dead.clone(), live])).unwrap();
    let produced = soon(fresh.produce("quotes", records(&["a"])))
        .await
        .unwrap();
    assert_eq!(produced.base_offset, Offset::new(0));

    // With nothing but dead endpoints it uses every retry and then
    // reports the cluster as unreachable.
    let alone = Client::new(fast([dead])).unwrap();
    let error = soon(alone.produce("quotes", records(&["a"])))
        .await
        .unwrap_err();
    assert!(
        matches!(error, Error::Unavailable { attempts: 4, .. }),
        "{error:?}"
    );
    soon(server.stop()).await.unwrap();
}

#[tokio::test]
async fn a_stamped_batch_is_written_once() {
    use fl_client::ProducerError;
    use fl_types::{ProducerEpoch, ProducerId, Sequence};

    let dir = TempDir::new("stamped");
    let server = start_server(&dir).await;
    let client = Client::new(fast([server.grpc_addr().to_string()])).unwrap();
    client.create_topic("audit").await.unwrap();

    let planck = client.init_producer("planck").await.unwrap();
    assert_eq!(planck.id, ProducerId::new(1));
    assert_eq!(planck.epoch, ProducerEpoch::FIRST);
    assert!(planck.progress.is_empty());
    assert_eq!(planck.next_sequence("audit"), Sequence::ZERO);

    let first = planck.stamp(Sequence::ZERO);
    let written = client
        .produce_idempotent("audit", first, records(&["a", "b"]))
        .await
        .unwrap();
    assert_eq!(
        (written.base_offset, written.count, written.duplicate),
        (Offset::ZERO, 2, false)
    );
    // The same batch again gets the same offsets and writes nothing.
    let again = client
        .produce_idempotent("audit", first, records(&["a", "b"]))
        .await
        .unwrap();
    assert_eq!(
        (again.base_offset, again.count, again.duplicate),
        (Offset::ZERO, 2, true)
    );
    let second = planck.stamp(Sequence::new(1));
    let written = client
        .produce_idempotent("audit", second, records(&["c"]))
        .await
        .unwrap();
    assert_eq!(
        (written.base_offset, written.duplicate),
        (Offset::new(2), false)
    );

    // A refusal is a rejection, and it says which refusal it is.
    let skipped = planck.stamp(Sequence::new(5));
    let error = client
        .produce_idempotent("audit", skipped, records(&["x"]))
        .await
        .unwrap_err();
    assert!(matches!(error, Error::Rejected(_)), "{error:?}");
    assert_eq!(error.code(), Some(Code::OutOfRange));
    let expected = Sequence::new(2);
    assert_eq!(
        error.producer_error(),
        Some(ProducerError::OutOfSequence { expected })
    );
    let error = client
        .produce_idempotent("audit", second, records(&["other"]))
        .await
        .unwrap_err();
    assert_eq!(
        error.producer_error(),
        Some(ProducerError::SequenceConflict)
    );
    // A missing topic is a rejection too, but not of the producer.
    let error = client
        .produce_idempotent("nope", first, records(&["a"]))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Some(Code::NotFound));
    assert_eq!(error.producer_error(), None);

    // Registering again tells the new instance where the old one got
    // to, and shuts the old one out.
    let newer = client.init_producer("planck").await.unwrap();
    assert_eq!(newer.id, planck.id);
    assert_eq!(newer.epoch, ProducerEpoch::new(2));
    let last = newer.last("audit").expect("it wrote to the topic");
    assert_eq!(
        (last.last_sequence, last.last_base_offset, last.last_count),
        (Sequence::new(1), Offset::new(2), 1)
    );
    assert_eq!(newer.next_sequence("audit"), Sequence::new(2));
    assert_eq!(newer.next_sequence("fills"), Sequence::ZERO);
    let late = planck.stamp(Sequence::new(2));
    let error = client
        .produce_idempotent("audit", late, records(&["late"]))
        .await
        .unwrap_err();
    let current = newer.epoch;
    assert_eq!(
        error.producer_error(),
        Some(ProducerError::Fenced { current })
    );
    let next = newer.stamp(newer.next_sequence("audit"));
    let written = client
        .produce_idempotent("audit", next, records(&["d"]))
        .await
        .unwrap();
    assert_eq!(
        (written.base_offset, written.duplicate),
        (Offset::new(3), false)
    );

    let batch = client
        .fetch("audit", Offset::ZERO, FetchOptions::default())
        .await
        .unwrap();
    assert_eq!(summary(&batch.records), ["0=a", "1=b", "2=c", "3=d"]);
    soon(server.stop()).await.unwrap();
}

#[tokio::test]
async fn a_stamped_batch_is_sent_again_when_its_outcome_is_unknown() {
    use fl_types::Sequence;

    let dir = TempDir::new("stamped-unknown");
    let server = start_server(&dir).await;
    let live = server.grpc_addr().to_string();
    let (silent, calls) = start_scripted(None, Duration::from_secs(30)).await;

    let setup = Client::new(fast([live.clone()])).unwrap();
    setup.create_topic("audit").await.unwrap();
    let planck = setup.init_producer("planck").await.unwrap();
    let stamp = planck.stamp(Sequence::ZERO);

    // The first node takes the request and says nothing, so the client
    // cannot know whether the batch was written. For a stamped batch
    // that does not matter. It goes out again, to the next node.
    let mut config = fast([silent.to_string(), live]);
    config.request_timeout = Duration::from_millis(200);
    let client = Client::new(config).unwrap();
    let written = soon(client.produce_idempotent("audit", stamp, records(&["a"])))
        .await
        .unwrap();
    assert_eq!(
        (written.base_offset, written.duplicate),
        (Offset::ZERO, false)
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // With no node that answers it uses every retry, where a plain
    // write stops after one. What is left is an unknown outcome.
    let mut config = fast([silent.to_string()]);
    config.request_timeout = Duration::from_millis(150);
    let alone = Client::new(config).unwrap();
    let error = soon(alone.produce_idempotent("audit", stamp, records(&["a"])))
        .await
        .unwrap_err();
    assert!(
        matches!(error, Error::Unavailable { attempts: 4, .. }),
        "{error:?}"
    );
    assert_eq!(error.producer_error(), None);

    // The same batch through a node that answers settles it.
    let settled = soon(client.produce_idempotent("audit", stamp, records(&["a"])))
        .await
        .unwrap();
    assert_eq!(
        (settled.base_offset, settled.duplicate),
        (Offset::ZERO, true)
    );
    soon(server.stop()).await.unwrap();
}

#[tokio::test]
async fn a_producer_numbers_its_batches_and_can_be_replaced() {
    use fl_client::ProducerError;
    use fl_types::{ProducerEpoch, ProducerId, Sequence};

    let dir = TempDir::new("producer");
    let server = start_server(&dir).await;
    let client = Client::new(fast([server.grpc_addr().to_string()])).unwrap();
    client.create_topic("audit").await.unwrap();

    let mut first = client.producer("planck").await.unwrap();
    assert_eq!(first.name(), "planck");
    assert_eq!(first.id(), ProducerId::new(1));
    assert_eq!(first.epoch(), ProducerEpoch::FIRST);
    assert_eq!(first.next_sequence("audit"), Sequence::ZERO);

    let written = first.send("audit", records(&["a", "b"])).await.unwrap();
    assert_eq!(
        (written.base_offset, written.count, written.duplicate),
        (Offset::ZERO, 2, false)
    );
    let written = first.send("audit", records(&["c"])).await.unwrap();
    assert_eq!(written.base_offset, Offset::new(2));
    assert_eq!(first.next_sequence("audit"), Sequence::new(2));
    assert!(first.unsettled("audit").is_none());

    // A refusal that is not about who the producer is settles the
    // batch: it is dropped and its sequence is not used up.
    let error = first.send("nope", records(&["x"])).await.unwrap_err();
    assert_eq!(error.code(), Some(Code::NotFound));
    assert!(first.unsettled("nope").is_none());
    assert_eq!(first.next_sequence("nope"), Sequence::ZERO);

    // Another instance takes the name. It starts where the first one
    // got to, and the first one is shut out.
    let mut second = client.producer("planck").await.unwrap();
    assert_eq!(second.id(), first.id());
    assert_eq!(second.epoch(), ProducerEpoch::new(2));
    assert_eq!(second.next_sequence("audit"), Sequence::new(2));

    let late = records(&["late"]);
    let error = first.send("audit", late.clone()).await.unwrap_err();
    let current = second.epoch();
    assert_eq!(
        error.producer_error(),
        Some(ProducerError::Fenced { current })
    );
    // Being fenced says nothing about the batch, so the producer keeps
    // it, and lets nothing else go to the topic in the meantime.
    assert_eq!(first.unsettled("audit"), Some(&late[..]));
    assert_eq!(first.next_sequence("audit"), Sequence::new(2));
    let error = first.send("audit", records(&["other"])).await.unwrap_err();
    assert!(
        matches!(&error, Error::Unsettled { topic } if topic == "audit"),
        "{error:?}"
    );

    // The first one takes the name back and sends the batch again. It
    // had not been written, so it is written now.
    first.register_again().await.unwrap();
    assert_eq!(first.epoch(), ProducerEpoch::new(3));
    let written = first
        .resend("audit")
        .await
        .unwrap()
        .expect("a batch is open");
    assert_eq!(
        (written.base_offset, written.duplicate),
        (Offset::new(3), false)
    );
    assert!(first.unsettled("audit").is_none());
    assert!(first.resend("audit").await.unwrap().is_none());
    assert_eq!(first.next_sequence("audit"), Sequence::new(3));

    // Now the second one is the one shut out.
    let error = second.send("audit", records(&["x"])).await.unwrap_err();
    assert!(matches!(
        error.producer_error(),
        Some(ProducerError::Fenced { .. })
    ));

    let batch = client
        .fetch("audit", Offset::ZERO, FetchOptions::default())
        .await
        .unwrap();
    assert_eq!(summary(&batch.records), ["0=a", "1=b", "2=c", "3=late"]);
    soon(server.stop()).await.unwrap();
}

#[tokio::test]
async fn a_producer_keeps_a_batch_until_it_is_answered() {
    use fl_types::{ProducerStamp, Sequence};

    let dir = TempDir::new("producer-unknown");
    // A fixed address, so the node can come back where the client
    // expects it.
    let addr = free_addr().to_string();
    let start = || async {
        Server::start(server_config(dir.path(), &addr))
            .await
            .unwrap()
    };
    let server = start().await;
    let client = Client::new(fast([addr.clone()])).unwrap();
    client.create_topic("audit").await.unwrap();
    let mut producer = client.producer("planck").await.unwrap();
    producer.send("audit", records(&["a"])).await.unwrap();

    // The node goes away. No answer means the batch stays open.
    soon(server.stop()).await.unwrap();
    let second = records(&["b"]);
    let error = soon(producer.send("audit", second.clone()))
        .await
        .unwrap_err();
    assert!(matches!(error, Error::Unavailable { .. }), "{error:?}");
    assert_eq!(producer.unsettled("audit"), Some(&second[..]));
    assert_eq!(producer.next_sequence("audit"), Sequence::new(1));
    // Nothing else may overtake it.
    let error = soon(producer.send("audit", records(&["c"])))
        .await
        .unwrap_err();
    assert!(matches!(error, Error::Unsettled { .. }), "{error:?}");

    // The node is back. The same batch, handed to `send` again, goes
    // out with the sequence it had.
    let server = start().await;
    let written = soon(producer.send("audit", second)).await.unwrap();
    assert_eq!(
        (written.base_offset, written.duplicate),
        (Offset::new(1), false)
    );
    assert!(producer.unsettled("audit").is_none());

    // Once more, and this time the batch did get in before the answer
    // was lost. Here another caller writes it, standing in for the try
    // that got through.
    soon(server.stop()).await.unwrap();
    let third = records(&["c"]);
    let error = soon(producer.send("audit", third.clone()))
        .await
        .unwrap_err();
    assert!(matches!(error, Error::Unavailable { .. }), "{error:?}");
    let server = start().await;
    let stamp = ProducerStamp {
        producer: producer.id(),
        epoch: producer.epoch(),
        sequence: producer.next_sequence("audit"),
    };
    let landed = soon(client.produce_idempotent("audit", stamp, third))
        .await
        .unwrap();
    assert_eq!(
        (landed.base_offset, landed.duplicate),
        (Offset::new(2), false)
    );
    // Sending it again finds it there, with the offsets it was given.
    let settled = soon(producer.resend("audit")).await.unwrap();
    let settled = settled.expect("a batch is open");
    assert_eq!(
        (settled.base_offset, settled.duplicate),
        (Offset::new(2), true)
    );
    assert_eq!(producer.next_sequence("audit"), Sequence::new(3));

    let batch = client
        .fetch("audit", Offset::ZERO, FetchOptions::default())
        .await
        .unwrap();
    assert_eq!(summary(&batch.records), ["0=a", "1=b", "2=c"]);
    soon(server.stop()).await.unwrap();
}

#[tokio::test]
async fn connect_reports_an_unreachable_cluster() {
    let dead = dead_addr().await.to_string();
    let result = soon(Client::connect(fast([dead]))).await;
    assert!(matches!(result, Err(Error::Unavailable { .. })));
}

#[tokio::test]
async fn redirects_are_followed_and_remembered() {
    let dir = TempDir::new("redirect");
    let server = start_server(&dir).await;
    let leader = server.grpc_addr();
    let (follower, calls) = start_scripted(leader_at(leader), Duration::ZERO).await;

    // The client only knows the follower.
    let client = Client::new(fast([follower.to_string()])).unwrap();
    client.create_topic("quotes").await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // It learned the leader's address and now goes there directly. That
    // includes writes: a redirect means nothing was written, so following
    // one is safe even though blind retries of writes are off.
    assert_eq!(
        client.endpoints(),
        [format!("http://{leader}"), format!("http://{follower}")]
    );
    let produced = client
        .produce("quotes", records(&["a", "b"]))
        .await
        .unwrap();
    assert_eq!(produced.base_offset, Offset::ZERO);
    let batch = client
        .fetch("quotes", Offset::ZERO, FetchOptions::default())
        .await
        .unwrap();
    assert_eq!(summary(&batch.records), ["0=a", "1=b"]);
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    soon(server.stop()).await.unwrap();
}

#[tokio::test]
async fn a_write_sent_to_a_follower_first_is_redirected() {
    let dir = TempDir::new("redirect-write");
    let server = start_server(&dir).await;
    let leader = server.grpc_addr();
    let (follower, calls) = start_scripted(leader_at(leader), Duration::ZERO).await;

    // Set the topic up through the leader, then write through a client
    // whose first stop is the follower.
    let setup = Client::new(fast([leader.to_string()])).unwrap();
    setup.create_topic("quotes").await.unwrap();

    let client = Client::new(fast([follower.to_string()])).unwrap();
    let produced = client.produce("quotes", records(&["a"])).await.unwrap();
    assert_eq!(produced.base_offset, Offset::ZERO);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    // Exactly one copy was written.
    let batch = setup
        .fetch("quotes", Offset::ZERO, FetchOptions::default())
        .await
        .unwrap();
    assert_eq!(summary(&batch.records), ["0=a"]);

    soon(server.stop()).await.unwrap();
}

#[tokio::test]
async fn a_redirect_without_a_leader_tries_the_next_node() {
    let dir = TempDir::new("no-hint");
    let server = start_server(&dir).await;
    let leader = server.grpc_addr();
    // Mid-election a follower knows it is not the leader but not who is.
    let (follower, calls) = start_scripted(None, Duration::ZERO).await;

    let client = Client::new(fast([follower.to_string(), leader.to_string()])).unwrap();
    client.create_topic("quotes").await.unwrap();
    client.produce("quotes", records(&["a"])).await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(client.endpoints()[0], format!("http://{leader}"));

    soon(server.stop()).await.unwrap();
}

#[tokio::test]
async fn redirects_that_lead_nowhere_give_up() {
    // A lone node that keeps saying "not me" and names nobody.
    let (lonely, calls) = start_scripted(None, Duration::ZERO).await;
    let client = Client::new(fast([lonely.to_string()])).unwrap();
    let error = soon(client.produce("quotes", records(&["a"])))
        .await
        .unwrap_err();
    assert!(
        matches!(error, Error::Unavailable { attempts: 4, .. }),
        "{error:?}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 4);

    // A node that points at another node, which in turn names nobody.
    let (dead_end, _) = start_scripted(None, Duration::ZERO).await;
    let (pointer, calls) = start_scripted(leader_at(dead_end), Duration::ZERO).await;
    let client = Client::new(fast([pointer.to_string()])).unwrap();
    let error = soon(client.list_topics()).await.unwrap_err();
    assert!(
        matches!(error, Error::Unavailable { attempts: 4, .. }),
        "{error:?}"
    );
    assert!(calls.load(Ordering::SeqCst) >= 1);
}

#[tokio::test]
async fn a_node_that_does_not_answer_times_out() {
    let dir = TempDir::new("timeout");
    let server = start_server(&dir).await;
    let live = server.grpc_addr().to_string();
    let (slow, calls) = start_scripted(None, Duration::from_secs(30)).await;

    let mut config = fast([slow.to_string(), live.clone()]);
    config.request_timeout = Duration::from_millis(200);
    let client = Client::new(config).unwrap();

    // The read gives up on the silent node and gets its answer elsewhere.
    assert!(soon(client.list_topics()).await.unwrap().is_empty());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(client.endpoints()[0], format!("http://{live}"));

    // A write that times out is ambiguous, so it is reported, not retried.
    let mut config = fast([slow.to_string()]);
    config.request_timeout = Duration::from_millis(200);
    let client = Client::new(config).unwrap();
    let error = soon(client.produce("quotes", records(&["a"])))
        .await
        .unwrap_err();
    assert!(
        matches!(error, Error::Unavailable { attempts: 1, .. }),
        "{error:?}"
    );
    assert_eq!(error.code(), Some(Code::DeadlineExceeded));

    soon(server.stop()).await.unwrap();
}

#[tokio::test]
async fn status_of_looks_at_one_node_without_failover() {
    let dir = TempDir::new("status-of");
    let server = start_server(&dir).await;
    let live = server.grpc_addr().to_string();
    let dead = dead_addr().await.to_string();
    let client = Client::new(fast([live.clone(), dead.clone()])).unwrap();

    let status = soon(client.status_of(&live)).await.unwrap();
    assert_eq!(status.role, Role::Leader);
    assert_eq!(status.endpoint, format!("http://{live}"));

    let error = soon(client.status_of(&dead)).await.unwrap_err();
    assert!(
        matches!(error, Error::Unavailable { attempts: 1, .. }),
        "{error:?}"
    );
    // Looking at a dead node does not change where calls go.
    assert_eq!(client.endpoints()[0], format!("http://{live}"));

    // An endpoint the client was not configured with works too.
    let other = Client::new(fast([dead])).unwrap();
    assert!(soon(other.status_of(&live)).await.is_ok());

    soon(server.stop()).await.unwrap();
}

#[tokio::test]
async fn subscription_delivers_live_records_in_order() {
    let dir = TempDir::new("subscribe");
    let server = start_server(&dir).await;
    let client = Client::new(fast([server.grpc_addr().to_string()])).unwrap();
    client.create_topic("quotes").await.unwrap();
    client
        .produce("quotes", records(&["a", "b"]))
        .await
        .unwrap();

    let mut earliest = client.subscribe("quotes", StartAt::Earliest).await.unwrap();
    assert_eq!(earliest.topic(), "quotes");
    assert_eq!(summary(&take(&mut earliest, 2).await), ["0=a", "1=b"]);

    let mut latest = client.subscribe("quotes", StartAt::Latest).await.unwrap();
    let mut from_one = client
        .subscribe("quotes", StartAt::Offset(Offset::new(1)))
        .await
        .unwrap();
    assert_eq!(summary(&take(&mut from_one, 1).await), ["1=b"]);

    client.produce("quotes", records(&["c"])).await.unwrap();
    assert_eq!(summary(&take(&mut earliest, 1).await), ["2=c"]);
    assert_eq!(summary(&take(&mut latest, 1).await), ["2=c"]);
    assert_eq!(summary(&take(&mut from_one, 1).await), ["2=c"]);

    drop((earliest, latest, from_one));
    soon(server.stop()).await.unwrap();
}

#[tokio::test]
async fn subscription_resumes_after_the_node_restarts() {
    let dir = TempDir::new("resume");
    // A fixed port, so the restarted node is reachable at the same address.
    let addr = dead_addr().await.to_string();

    let server = Server::start(server_config(dir.path(), &addr))
        .await
        .unwrap();
    let mut config = fast([addr.clone()]);
    config.max_retries = 50;
    let client = Client::new(config).unwrap();
    client.create_topic("quotes").await.unwrap();
    client
        .produce("quotes", records(&["a", "b"]))
        .await
        .unwrap();

    let mut subscription = client.subscribe("quotes", StartAt::Earliest).await.unwrap();
    assert_eq!(summary(&take(&mut subscription, 2).await), ["0=a", "1=b"]);

    // The node goes away while the subscription is idle.
    soon(server.stop()).await.unwrap();
    let waiting = tokio::spawn(async move {
        let records = take(&mut subscription, 2).await;
        (records, subscription)
    });
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(!waiting.is_finished());

    // It comes back with the same data, and more is written.
    let server = Server::start(server_config(dir.path(), &addr))
        .await
        .unwrap();
    let mut produced = None;
    for _ in 0..100 {
        match client.produce("quotes", records(&["c", "d"])).await {
            Ok(result) => {
                produced = Some(result);
                break;
            }
            Err(Error::Unavailable { .. }) => tokio::time::sleep(Duration::from_millis(20)).await,
            Err(other) => panic!("unexpected error: {other:?}"),
        }
    }
    assert_eq!(produced.unwrap().base_offset, Offset::new(2));

    // The subscription picks up exactly where it stopped: no repeat of the
    // records it already delivered, and nothing skipped.
    let (resumed, mut subscription) = soon(waiting).await.unwrap();
    assert_eq!(summary(&resumed), ["2=c", "3=d"]);

    client.produce("quotes", records(&["e"])).await.unwrap();
    assert_eq!(summary(&take(&mut subscription, 1).await), ["4=e"]);

    drop(subscription);
    soon(server.stop()).await.unwrap();
}

#[tokio::test]
async fn subscription_reports_a_cluster_that_stays_down() {
    let dir = TempDir::new("stays-down");
    let server = start_server(&dir).await;
    let client = Client::new(fast([server.grpc_addr().to_string()])).unwrap();
    client.create_topic("quotes").await.unwrap();
    client.produce("quotes", records(&["a"])).await.unwrap();

    let mut subscription = client.subscribe("quotes", StartAt::Earliest).await.unwrap();
    assert_eq!(summary(&take(&mut subscription, 1).await), ["0=a"]);

    soon(server.stop()).await.unwrap();
    let error = soon(subscription.next()).await.unwrap_err();
    assert!(matches!(error, Error::Unavailable { .. }), "{error:?}");
    // The subscription is still usable and fails the same way again.
    let error = soon(subscription.next()).await.unwrap_err();
    assert!(matches!(error, Error::Unavailable { .. }), "{error:?}");
}

// ---- a real cluster ---------------------------------------------------------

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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_client_finds_the_leader_and_follows_a_failover() {
    let dirs: Vec<TempDir> = (0..3).map(|_| TempDir::new("cluster")).collect();
    let addrs: Vec<SocketAddr> = (0..3).map(|_| free_addr()).collect();
    let peers: Vec<String> = addrs
        .iter()
        .enumerate()
        .map(|(index, addr)| format!("{}={addr}", index + 1))
        .collect();
    let mut servers = Vec::new();
    for node in 0..3 {
        let mut config = server_config(dirs[node].path(), &addrs[node].to_string());
        config.node_id = node as u64 + 1;
        config.peers = peers.clone();
        servers.push(Some(Server::start(config).await.unwrap()));
    }

    // The client is given all three nodes and is not told which one leads.
    // Retrying writes stays off. Nothing here needs it: a refused
    // connection and a redirect are both safe to follow.
    let mut config = fast(addrs.iter().map(SocketAddr::to_string));
    config.max_retries = 40;
    let client = Client::new(config).unwrap();

    soon(client.create_topic("quotes")).await.unwrap();
    let first = soon(client.produce("quotes", records(&["a", "b"])))
        .await
        .unwrap();
    assert_eq!(first.base_offset, Offset::new(0));

    // Find the leader and stop it.
    let mut leader = None;
    for (node, addr) in addrs.iter().enumerate() {
        let status = soon(client.status_of(&addr.to_string())).await.unwrap();
        if status.role == Role::Leader {
            leader = Some(node);
        }
    }
    let leader = leader.expect("some node leads");
    let stopped = servers[leader].take().unwrap();
    soon(stopped.stop()).await.unwrap();

    // The same client keeps working. It moves to another node, is
    // redirected to the new leader, and the write lands after the old ones.
    let second = soon(client.produce("quotes", records(&["c"])))
        .await
        .unwrap();
    assert_eq!(second.base_offset, Offset::new(2));
    let batch = soon(client.fetch("quotes", Offset::ZERO, FetchOptions::default()))
        .await
        .unwrap();
    assert_eq!(summary(&batch.records), ["0=a", "1=b", "2=c"]);

    let status = soon(client.status()).await.unwrap();
    assert_ne!(status.leader_id, Some(NodeId::new(leader as u64 + 1)));
    for server in servers.into_iter().flatten() {
        soon(server.stop()).await.unwrap();
    }
}

/// What a cluster that runs over TLS needs: the authority and the files
/// every node starts with. Every node listens on 127.0.0.1, so one
/// certificate for that address serves them all.
struct Secrets {
    ca: TestCa,
    flags: TlsFlags,
    _files: TempDir,
}

impl Secrets {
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
        Secrets {
            ca,
            flags,
            _files: files,
        }
    }

    /// A certificate for a client. It names no node.
    fn client(&self) -> TlsSettings {
        self.ca.issue(&["client.example"])
    }

    async fn start_node(&self, dir: &TempDir) -> Server {
        let mut config = server_config(dir.path(), "127.0.0.1:0");
        config.tls = self.flags.clone();
        Server::start(config).await.unwrap()
    }
}

/// `fast`, with TLS settings.
fn fast_tls<I, S>(endpoints: I, tls: TlsSettings) -> ClientConfig
where
    I: IntoIterator<Item = S>,
    S: Into<String>,
{
    let mut config = fast(endpoints);
    config.tls = Some(tls);
    config
}

#[tokio::test]
async fn round_trip_over_tls() {
    let secrets = Secrets::new("tls");
    let dir = TempDir::new("tls");
    let server = secrets.start_node(&dir).await;
    let addr = server.grpc_addr().to_string();

    let config = fast_tls([addr.clone()], secrets.client());
    let client = soon(Client::connect(config)).await.unwrap();
    assert_eq!(client.endpoints(), [format!("https://{addr}")]);

    soon(client.create_topic("quotes")).await.unwrap();
    soon(client.produce("quotes", records(&["a", "b"])))
        .await
        .unwrap();
    let mut producer = soon(client.producer("desk")).await.unwrap();
    let once = soon(producer.send("quotes", records(&["c"])))
        .await
        .unwrap();
    assert_eq!(once.base_offset, Offset::new(2));

    let mut subscription = soon(client.subscribe("quotes", StartAt::Earliest))
        .await
        .unwrap();
    let got = take(&mut subscription, 3).await;
    assert_eq!(summary(&got), ["0=a", "1=b", "2=c"]);
    soon(server.stop()).await.unwrap();
}

#[tokio::test]
async fn the_scheme_must_agree_with_the_tls_setting() {
    let secrets = Secrets::new("tls-scheme");
    let refused = |config: ClientConfig| match Client::new(config) {
        Err(Error::InvalidEndpoint { reason, .. }) => reason,
        Err(other) => panic!("unexpected error: {other}"),
        Ok(_) => panic!("the endpoint was accepted"),
    };
    let reason = refused(fast_tls(["http://127.0.0.1:7001"], secrets.client()));
    assert!(reason.contains("plain http"), "{reason}");
    let reason = refused(fast(["https://127.0.0.1:7001"]));
    assert!(reason.contains("no TLS settings"), "{reason}");
}

#[tokio::test]
async fn a_certificate_that_is_not_accepted_is_a_tls_error() {
    let secrets = Secrets::new("tls-refused");
    let dir = TempDir::new("tls-refused");
    let server = secrets.start_node(&dir).await;
    let addr = server.grpc_addr().to_string();
    let good = Client::new(fast_tls([addr.clone()], secrets.client())).unwrap();
    soon(good.create_topic("quotes")).await.unwrap();
    let tls_error = |error: Error| match error {
        Error::Tls { endpoint, reason } => {
            assert_eq!(endpoint, format!("https://{addr}"));
            reason
        }
        other => panic!("not a TLS error: {other:?}"),
    };

    // The client trusts another authority, so it turns the node away.
    let stranger = TestCa::new("stranger");
    let client = Client::new(fast_tls(
        [addr.clone()],
        stranger.issue(&["client.example"]),
    ));
    let client = client.unwrap();
    let reason = tls_error(soon(client.status()).await.unwrap_err());
    assert!(reason.contains("certificate"), "{reason}");

    // The client trusts the cluster, but its own certificate comes from
    // another authority, so the node turns the client away. A write
    // fails the same way: it was not sent, and it is not "unknown".
    let (cert, key) = stranger.issue_pem(&["client.example"]);
    let mixed = TlsSettings::from_pem(cert, key, secrets.ca.pem()).unwrap();
    let client = Client::new(fast_tls([addr.clone()], mixed)).unwrap();
    let reason = tls_error(soon(client.status()).await.unwrap_err());
    assert!(reason.contains("alert"), "{reason}");
    let write = soon(client.produce("quotes", records(&["x"]))).await;
    tls_error(write.unwrap_err());
    tls_error(soon(client.status_of(&addr)).await.unwrap_err());

    // Nothing was written by any of that.
    let batch = soon(good.fetch("quotes", Offset::ZERO, FetchOptions::default()))
        .await
        .unwrap();
    assert!(batch.records.is_empty());

    // A client with no TLS settings cannot tell what is wrong. To it the
    // node is one that does not answer.
    let plain = Client::new(fast([addr.clone()])).unwrap();
    let error = soon(plain.status()).await.unwrap_err();
    assert!(matches!(error, Error::Unavailable { .. }), "{error:?}");
    soon(server.stop()).await.unwrap();
}

#[tokio::test]
async fn a_node_tls_fails_with_is_passed_over_even_for_a_write() {
    let secrets = Secrets::new("tls-mixed");
    let (plain_dir, tls_dir) = (TempDir::new("tls-mixed"), TempDir::new("tls-mixed"));
    // The first address is a node that does not speak TLS at all.
    let plain = start_server(&plain_dir).await;
    let server = secrets.start_node(&tls_dir).await;
    let endpoints = [
        plain.grpc_addr().to_string(),
        server.grpc_addr().to_string(),
    ];

    let setup = Client::new(fast_tls([endpoints[1].clone()], secrets.client())).unwrap();
    soon(setup.create_topic("quotes")).await.unwrap();

    // The first thing this client does is a write, and it goes to the
    // first node. Writes are not retried here. Moving on is still safe,
    // because that node never saw the request.
    let client = Client::new(fast_tls(endpoints, secrets.client())).unwrap();
    let produced = soon(client.produce("quotes", records(&["a"])))
        .await
        .unwrap();
    assert_eq!(produced.base_offset, Offset::new(0));
    let status = soon(client.status()).await.unwrap();
    assert_eq!(status.endpoint, format!("https://{}", server.grpc_addr()));

    soon(plain.stop()).await.unwrap();
    soon(server.stop()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_redirect_is_followed_over_tls() {
    let secrets = Secrets::new("tls-cluster");
    let dirs: Vec<TempDir> = (0..3).map(|_| TempDir::new("tls-cluster")).collect();
    let addrs: Vec<SocketAddr> = (0..3).map(|_| free_addr()).collect();
    let peers: Vec<String> = addrs
        .iter()
        .enumerate()
        .map(|(index, addr)| format!("{}={addr}", index + 1))
        .collect();
    let mut servers = Vec::new();
    for node in 0..3 {
        let mut config = server_config(dirs[node].path(), &addrs[node].to_string());
        config.node_id = node as u64 + 1;
        config.peers = peers.clone();
        config.tls = secrets.flags.clone();
        servers.push(Server::start(config).await.unwrap());
    }

    // A client that knows all three finds the leader.
    let mut config = fast_tls(addrs.iter().map(SocketAddr::to_string), secrets.client());
    config.max_retries = 40;
    let all = Client::new(config).unwrap();
    soon(all.create_topic("quotes")).await.unwrap();
    let mut leader = None;
    for addr in &addrs {
        let status = soon(all.status_of(&addr.to_string())).await.unwrap();
        if status.role == Role::Leader {
            leader = Some(*addr);
        }
    }
    let leader = leader.expect("some node leads");
    let follower = addrs.iter().find(|addr| **addr != leader).unwrap();

    // A client that knows only a follower is sent to the leader. The
    // hint is a bare address, and the client reaches it over TLS.
    let mut config = fast_tls([follower.to_string()], secrets.client());
    config.max_retries = 40;
    let client = Client::new(config).unwrap();
    soon(client.produce("quotes", records(&["a"])))
        .await
        .unwrap();
    assert_eq!(
        client.endpoints(),
        [format!("https://{leader}"), format!("https://{follower}")]
    );
    for server in servers {
        soon(server.stop()).await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refusal_is_never_mistaken_for_a_node_that_is_down() {
    // A node says no after the handshake and closes. When the client's
    // request is already on its way, that answer is often lost, and the
    // client sees only a broken connection. With several threads at
    // work this happens every few tries, so it is tried many times.
    let secrets = Secrets::new("tls-asked");
    let dir = TempDir::new("tls-asked");
    let server = secrets.start_node(&dir).await;
    let addr = server.grpc_addr().to_string();
    let good = Client::new(fast_tls([addr.clone()], secrets.client())).unwrap();
    soon(good.create_topic("quotes")).await.unwrap();

    let (cert, key) = TestCa::new("stranger").issue_pem(&["client.example"]);
    let refused = TlsSettings::from_pem(cert, key, secrets.ca.pem()).unwrap();
    for round in 0..200 {
        // A new client each time, so each try starts a new connection.
        let client = Client::new(fast_tls([addr.clone()], refused.clone())).unwrap();
        let error = if round % 2 == 0 {
            soon(client.status()).await.unwrap_err()
        } else {
            let write = soon(client.produce("quotes", records(&["x"]))).await;
            write.unwrap_err()
        };
        assert!(matches!(error, Error::Tls { .. }), "try {round}: {error:?}");
    }

    // None of the writes was sent.
    let batch = soon(good.fetch("quotes", Offset::ZERO, FetchOptions::default()))
        .await
        .unwrap();
    assert!(batch.records.is_empty());
    soon(server.stop()).await.unwrap();
}

#[tokio::test]
async fn a_node_that_stops_accepting_the_certificate_is_noticed() {
    let secrets = Secrets::new("tls-changed");
    let listen = free_addr().to_string();
    let start = |dir: &TempDir, tls: TlsFlags| {
        let mut config = server_config(dir.path(), &listen);
        config.tls = tls;
        Server::start(config)
    };
    let first_dir = TempDir::new("tls-changed");
    let first = start(&first_dir, secrets.flags.clone()).await.unwrap();
    let client = Client::new(fast_tls([listen.clone()], secrets.client())).unwrap();
    soon(client.status()).await.unwrap();
    soon(first.stop()).await.unwrap();

    // The node comes back at the same address with the same certificate,
    // but it now takes its clients from another authority.
    let other = Secrets::new("tls-changed");
    let mut flags = secrets.flags.clone();
    flags.ca = other.flags.ca.clone();
    let second_dir = TempDir::new("tls-changed");
    let second = start(&second_dir, flags).await.unwrap();

    let error = soon(client.status()).await.unwrap_err();
    assert!(matches!(error, Error::Tls { .. }), "{error:?}");
    // A write is not sent to it either.
    let error = soon(client.produce("quotes", records(&["x"])))
        .await
        .unwrap_err();
    assert!(matches!(error, Error::Tls { .. }), "{error:?}");
    soon(second.stop()).await.unwrap();
}
