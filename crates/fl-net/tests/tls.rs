//! The transport and the Raft service over mutual TLS, on real sockets.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use fl_net::{
    wire, PeerError, PeerMap, RaftService, ReplySink, RequestSink, Transport, TransportOptions,
};
use fl_proto::testutil::TestCa;
use fl_proto::{RaftClient, RaftServer, TlsSettings};
use fl_raft::{Body, Config, HardState, MemLog, Message, Node};
use fl_types::{LogId, NodeId, Term};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tonic::transport::server::TcpIncoming;
use tonic::transport::{Certificate, ClientTlsConfig, Endpoint};
use tonic::Code;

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
    serve_checked(tls, None).await
}

/// The same, and with `members` the service checks which member is
/// calling.
async fn serve_checked(tls: Option<&TlsSettings>, members: Option<&PeerMap>) -> String {
    let voters = PeerMap::parse(["1=unused", "2=unused", "3=unused"])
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

    let mut service = RaftService::new(n(2), sink);
    if let Some(members) = members {
        service = service.with_members(members).unwrap();
    }

    let listener = TcpListener::bind((HOST, 0)).await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let mut server = tonic::transport::Server::builder();
    if let Some(tls) = tls {
        server = server.tls_config(tls.server()).unwrap();
    }
    tokio::spawn(
        server
            .add_service(RaftServer::new(service))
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
    vote_from(1)
}

/// A vote request that says it comes from node `from`.
fn vote_from(from: u64) -> Message {
    Message {
        from: n(from),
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
    call_as(addr, Some(tls), 1).await
}

/// The same, saying the request comes from node `from`. Without `tls`
/// the call is made in the clear.
async fn call_as(addr: &str, tls: Option<ClientTlsConfig>, from: u64) -> Result<(), tonic::Status> {
    let endpoint = match tls {
        Some(tls) => Endpoint::from_shared(format!("https://{addr}"))
            .unwrap()
            .tls_config(tls)
            .unwrap(),
        None => Endpoint::from_shared(format!("http://{addr}")).unwrap(),
    };
    let channel = endpoint
        .connect_timeout(Duration::from_millis(300))
        .timeout(Duration::from_secs(2))
        .connect_lazy();
    let Some(wire::Request::Vote(request)) = wire::request(vote_from(from)) else {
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

/// The cluster as node 2 sees it. Nothing connects to these names. They
/// are what a caller's certificate is checked against.
fn members() -> PeerMap {
    PeerMap::parse([
        "1=one.example:7001",
        "2=two.example:7001",
        "3=three.example:7001",
    ])
    .unwrap()
}

#[tokio::test]
async fn a_member_is_known_by_its_certificate() {
    let ca = TestCa::new("cluster");
    let addr = serve_checked(Some(&ca.issue(&[HOST])), Some(&members())).await;

    let one = ca.issue(&["one.example"]);
    call_as(&addr, Some(one.client()), 1).await.unwrap();

    // The same through the transport, which sends as node 1.
    let (sender, mut received) = transport(&addr, Some(one));
    assert!(answered(&sender, &mut received).await);
}

#[tokio::test]
async fn a_certificate_speaks_only_for_its_own_member() {
    let ca = TestCa::new("cluster");
    let addr = serve_checked(Some(&ca.issue(&[HOST])), Some(&members())).await;
    let refused = |result: Result<(), tonic::Status>| {
        assert_eq!(result.unwrap_err().code(), Code::PermissionDenied);
    };

    // Node 3 can speak as node 3, and not as node 1.
    let three = ca.issue(&["three.example"]).client();
    call_as(&addr, Some(three.clone()), 3).await.unwrap();
    refused(call_as(&addr, Some(three.clone()), 1).await);

    // Nobody can speak as a node the cluster does not have.
    refused(call_as(&addr, Some(three), 9).await);

    // The authority signed this one too, but for a client.
    let client = ca.issue(&["client.example"]).client();
    for member in [1, 2, 3] {
        refused(call_as(&addr, Some(client.clone()), member).await);
    }

    // Through the transport the refusal shows as silence.
    let (sender, mut received) = transport(&addr, Some(ca.issue(&["client.example"])));
    assert!(!answered(&sender, &mut received).await);
}

#[tokio::test]
async fn a_checking_service_without_tls_refuses_everyone() {
    // Nothing should be set up this way. If it is, nobody gets in.
    let addr = serve_checked(None, Some(&members())).await;
    let status = call_as(&addr, None, 1).await.unwrap_err();
    assert_eq!(status.code(), Code::Unauthenticated);
}

#[test]
fn an_address_without_a_host_cannot_be_checked() {
    let sink: RequestSink = Arc::new(|_, _| true);
    let peers = PeerMap::parse(["1=:7001"]).unwrap();
    let service = RaftService::new(n(1), sink).with_members(&peers);
    assert!(matches!(service, Err(PeerError::NoHost(addr)) if addr == ":7001"));
}
