//! The receiving side: the `Raft` gRPC service.

use std::collections::BTreeMap;
use std::sync::Arc;

use fl_proto::pb;
use fl_raft::Message;
use fl_types::NodeId;
use rustls_pki_types::{CertificateDer, ServerName};
use tokio::sync::oneshot;
use tonic::{Request, Response, Status};
use webpki::EndEntityCert;

use crate::peers::{PeerError, PeerMap};
use crate::wire;

/// Where incoming requests are handed to the node.
///
/// The function receives the request as a message, and a channel for the
/// node's answer. It must not block. It returns `false` if the node cannot
/// take the request right now, for example because its queue is full.
///
/// Dropping the channel without sending means there is no answer, and the
/// caller gets an error.
pub type RequestSink = Arc<dyn Fn(Message, oneshot::Sender<Message>) -> bool + Send + Sync>;

/// Implements the `Raft` gRPC service for one node.
pub struct RaftService {
    me: NodeId,
    sink: RequestSink,
    /// The name each member's certificate must carry. `None` means
    /// callers are not checked.
    members: Option<BTreeMap<NodeId, ServerName<'static>>>,
}

impl RaftService {
    /// A service for node `me` that hands requests to `sink`.
    pub fn new(me: NodeId, sink: RequestSink) -> Self {
        RaftService {
            me,
            sink,
            members: None,
        }
    }

    /// Makes the service check who is calling. Use it on a TLS port.
    ///
    /// A request says which member sent it. From now on it is accepted
    /// only if that member is in `peers` and the caller's certificate
    /// names the host of that member's address. So a certificate issued
    /// to a client cannot speak Raft, and a member cannot speak for
    /// another member.
    ///
    /// Members that share a host share a name, and this check cannot
    /// tell them apart. A client certificate must not carry the host
    /// name of a member.
    ///
    /// Fails if an address in `peers` has no host that a certificate
    /// could name.
    pub fn with_members(mut self, peers: &PeerMap) -> Result<Self, PeerError> {
        let mut members = BTreeMap::new();
        for (id, addr) in peers.iter() {
            let host = peers.host(id).unwrap_or_default();
            let name = ServerName::try_from(host.to_owned())
                .map_err(|_| PeerError::NoHost(addr.to_owned()))?;
            members.insert(id, name);
        }
        self.members = Some(members);
        Ok(self)
    }

    /// Refuses a request that claims to come from `from` unless the
    /// caller's certificate says so too. Does nothing if callers are not
    /// checked.
    fn check_caller(
        &self,
        from: NodeId,
        certs: Option<&[CertificateDer<'static>]>,
    ) -> Result<(), Status> {
        let Some(members) = &self.members else {
            return Ok(());
        };
        let Some(name) = members.get(&from) else {
            return Err(Status::permission_denied(format!(
                "node {from} is not a member of this cluster"
            )));
        };
        // The first certificate is the caller's own. The handshake has
        // already checked that the cluster's authority signed it.
        let Some(own) = certs.and_then(<[_]>::first) else {
            return Err(Status::unauthenticated(
                "a Raft request needs a client certificate",
            ));
        };
        let named = EndEntityCert::try_from(own)
            .and_then(|cert| cert.verify_is_valid_for_subject_name(name));
        named.map_err(|_| {
            Status::permission_denied(format!("the caller's certificate is not for node {from}"))
        })
    }

    async fn ask(&self, message: Message) -> Result<Message, Status> {
        let (answer, answered) = oneshot::channel();
        if !(self.sink)(message, answer) {
            return Err(Status::unavailable("the node is busy or shutting down"));
        }
        answered
            .await
            .map_err(|_| Status::unavailable("the node gave no answer"))
    }
}

fn wrong_kind() -> Status {
    Status::internal("the node answered with the wrong kind of message")
}

#[tonic::async_trait]
impl fl_proto::Raft for RaftService {
    async fn request_vote(
        &self,
        request: Request<pb::RequestVoteRequest>,
    ) -> Result<Response<pb::RequestVoteResponse>, Status> {
        let certs = request.peer_certs();
        let message = wire::vote_request(self.me, request.into_inner());
        self.check_caller(message.from, certs.as_ref().map(|certs| certs.as_slice()))?;
        let answer = self.ask(message).await?;
        wire::vote_response(&answer)
            .map(Response::new)
            .ok_or_else(wrong_kind)
    }

    async fn append_entries(
        &self,
        request: Request<pb::AppendEntriesRequest>,
    ) -> Result<Response<pb::AppendEntriesResponse>, Status> {
        let certs = request.peer_certs();
        let message = wire::append_request(self.me, request.into_inner())?;
        self.check_caller(message.from, certs.as_ref().map(|certs| certs.as_slice()))?;
        let answer = self.ask(message).await?;
        wire::append_response(&answer)
            .map(Response::new)
            .ok_or_else(wrong_kind)
    }
}
