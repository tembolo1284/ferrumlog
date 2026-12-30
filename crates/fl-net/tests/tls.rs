//! The transport and the Raft service over mutual TLS, on real sockets.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use fl_net::{wire, PeerMap, RaftService, ReplySink, RequestSink, Transport, TransportOptions};
use fl_proto::testutil::TestCa;
use fl_proto::{RaftClient, RaftServer, TlsSettings};
use fl_raft::{Body, Config, HardState, MemLog, Message, Node};
use fl_types::{LogId, NodeId, Term};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tonic::transport::server::TcpIncoming;
use tonic::transport::{Certificate, ClientTlsConfig, Endpoint};

/// Every certificate here is for this host. The tests connect by
/// address, so the address is what a certificate has to name.
const HOST: &str = "127.0.0.1";

fn n(id: u64) -> NodeId {
    NodeId::new(id)
}

/// Serves the Raft service for node 2 on a loopback port and returns the
/// address. With `tls`, the port speaks only TLS and wants a certificate
/// from every caller.
async fn serve(tls: Option<&TlsSettings>) -> String {
    let voters = PeerMap::parse(["1=unused", "2=unused"])
        .unwrap()
        .membership();
    let node = Node::new(
        Config::new(n(2), voters),
        HardState::default(),
        MemLog::new(),
    );
    let node = Arc::new(Mutex::new(node.unwrap()));
    let sink: RequestSink = Arc::new(move |message, answer| {
        let mut node = node.lock().unwrap();
        let from = message.from;
        node.step(message).unwrap();
        let ready = node.ready().unwrap();
        if let Some(reply) = ready.messages.into_iter().find(|m| m.to == from) {
            let _ = answer.send(reply);
        }
        true
    });

    let listener = TcpListener::bind((HOST, 0)).await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let mut server = tonic::transport::Server::builder();
    if let Some(tls) = tls {
        server = server.tls_config(tls.server()).unwrap();
    }
    tokio::spawn(
        server
            .add_service(RaftServer::new(RaftService::new(n(2), sink)))
            .serve_with_incoming(TcpIncoming::from(listener)),
    );
    addr
}

/// A transport for node 1 that reaches node 2 at `addr`. Its replies
/// land in the channel.
fn transport(
    addr: &str,
    tls: Option<TlsSettings>,
) -> (Transport, mpsc::UnboundedReceiver<Message>) {
    let peers = PeerMap::parse(["1=unused".to_owned(), format!("2={addr}")]).unwrap();
    let (replies, received) = mpsc::unbounded_channel();
    let sink: ReplySink = Arc::new(move |message| {
        let _ = replies.send(message);
    });
    let options = TransportOptions {
        connect_timeout: Duration::from_millis(300),
        request_timeout: Duration::from_secs(2),
        queue: 4,
    };
    let transport = match tls {
        Some(tls) => Transport::start_tls(n(1), &peers, options, tls, sink),
        None => Transport::start(n(1), &peers, options, sink),
    };
    (transport, received)
}

fn vote() -> Message {
    Message {
        from: n(1),
        to: n(2),
        term: Term::new(1),
        body: Body::RequestVote {
            last_log: LogId::ZERO,
        },
    }
}

/// Sends a vote request and says whether node 2 answered it.
async fn answered(transport: &Transport, received: &mut mpsc::UnboundedReceiver<Message>) -> bool {
    transport.send(vote());
    match tokio::time::timeout(Duration::from_millis(1500), received.recv()).await {
        Ok(Some(reply)) => {
            assert_eq!(reply.body, Body::RequestVoteResponse { granted: true });
            true
        }
        Ok(None) => panic!("the transport went away"),
        Err(_) => false,
    }
}

/// Calls node 2 directly, without the transport, so the test sees the
/// error the transport would swallow.
async fn call(addr: &str, tls: ClientTlsConfig) -> Result<(), tonic::Status> {
    let channel = Endpoint::from_shared(format!("https://{addr}"))
        .unwrap()
        .tls_config(tls)
        .unwrap()
        .connect_timeout(Duration::from_millis(300))
        .timeout(Duration::from_secs(2))
        .connect_lazy();
    let Some(wire::Request::Vote(request)) = wire::request(vote()) else {
        panic!("a vote request travels as a request");
    };
    RaftClient::new(channel)
        .request_vote(request)
        .await
        .map(|_| ())
}

#[tokio::test]
async fn a_vote_crosses_mutual_tls() {
    let ca = TestCa::new("cluster");
    let addr = serve(Some(&ca.issue(&[HOST]))).await;
    let (sender, mut received) = transport(&addr, Some(ca.issue(&[HOST])));
    assert!(answered(&sender, &mut received).await);
    assert_eq!(sender.dropped(), 0);
}

#[tokio::test]
async fn a_caller_needs_a_certificate_from_the_cluster_authority() {
    let ca = TestCa::new("cluster");
    let addr = serve(Some(&ca.issue(&[HOST]))).await;
    let trusts_the_cluster =
        || ClientTlsConfig::new().ca_certificate(Certificate::from_pem(ca.pem()));

    // With a certificate from the authority, the call goes through.
    call(&addr, ca.issue(&[HOST]).client()).await.unwrap();

    // With no certificate at all, it does not.
    call(&addr, trusts_the_cluster()).await.unwrap_err();

    // Nor with a certificate that some other authority signed.
    let (cert, key) = TestCa::new("stranger").issue_pem(&[HOST]);
    let stranger = tonic::transport::Identity::from_pem(cert, key);
    call(&addr, trusts_the_cluster().identity(stranger))
        .await
        .unwrap_err();
}

#[tokio::test]
async fn a_peer_with_the_wrong_certificate_is_not_talked_to() {
    let ca = TestCa::new("cluster");

    // The peer's certificate comes from another authority.
    let addr = serve(Some(&TestCa::new("stranger").issue(&[HOST]))).await;
    let (sender, mut received) = transport(&addr, Some(ca.issue(&[HOST])));
    assert!(!answered(&sender, &mut received).await);

    // The peer's certificate is the cluster's, but for another host.
    let addr = serve(Some(&ca.issue(&["elsewhere.example"]))).await;
    let (sender, mut received) = transport(&addr, Some(ca.issue(&[HOST])));
    assert!(!answered(&sender, &mut received).await);
}

#[tokio::test]
async fn tls_and_plain_text_do_not_mix() {
    let ca = TestCa::new("cluster");

    // A plain transport gets nothing from a TLS port.
    let addr = serve(Some(&ca.issue(&[HOST]))).await;
    let (plain, mut received) = transport(&addr, None);
    assert!(!answered(&plain, &mut received).await);

    // A TLS transport gets nothing from a plain port.
    let addr = serve(None).await;
    let (tls, mut received) = transport(&addr, Some(ca.issue(&[HOST])));
    assert!(!answered(&tls, &mut received).await);

    // Not even when the peer's address asks for plain http. The port
    // would answer, as the plain transport shows, but nothing is sent.
    let addr = format!("http://{addr}");
    let (tls, mut received) = transport(&addr, Some(ca.issue(&[HOST])));
    assert!(!answered(&tls, &mut received).await);
    let (plain, mut received) = transport(&addr, None);
    assert!(answered(&plain, &mut received).await);
}
