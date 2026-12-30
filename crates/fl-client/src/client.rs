//! The client: endpoint selection, redirects, and retries.

use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use fl_proto::pb;
use fl_proto::redirect;
use fl_proto::{AdminClient, LogClient};
use fl_types::{Offset, ProducerStamp, Record, TopicId};
use tonic::transport::{Channel, Endpoint};
use tonic::{Status, Streaming};

use crate::config::{normalize, ClientConfig};
use crate::error::{is_transient, never_sent, tls_failure, Error, Result};
use crate::producer::Producer;
use crate::subscribe::Subscription;
use crate::types::{
    batch, Batch, FetchOptions, NodeStatus, Produced, ProducedOnce, Registration, StartAt,
    TopicCreated, TopicInfo,
};
use crate::verdict::{self, Verdict};

/// How often an idle connection is pinged. Keeps long-lived subscriptions
/// alive through NAT gateways and load balancers that drop quiet
/// connections.
const KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(20);

/// How long to wait for a ping reply before the connection is considered
/// dead.
const KEEP_ALIVE_TIMEOUT: Duration = Duration::from_secs(10);

/// Whether a call can be repeated when its outcome is unknown.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Repeat {
    /// Doing it twice is the same as doing it once.
    Safe,
    /// Doing it twice writes twice.
    Unsafe,
}

struct Node {
    url: String,
    channel: Channel,
    /// True once the node is known to accept this client's certificate,
    /// and from the start for a client that talks in the clear. See
    /// [`verdict`].
    accepted: bool,
}

struct Nodes {
    list: Vec<Node>,
    /// Position in `list` of the node calls go to first. After a redirect
    /// this is the leader.
    current: usize,
}

struct Inner {
    config: ClientConfig,
    nodes: Mutex<Nodes>,
}

/// A handle to a ferrumlog cluster.
///
/// Cloning is cheap and clones share connections, so make one client and
/// hand copies to every task that needs it.
#[derive(Clone)]
pub struct Client {
    inner: Arc<Inner>,
}

impl Client {
    /// Creates a client without touching the network. Connections are
    /// opened on first use.
    ///
    /// Must be called from inside a tokio runtime.
    pub fn new(config: ClientConfig) -> Result<Client> {
        if config.endpoints.is_empty() {
            return Err(Error::NoEndpoints);
        }
        let mut list: Vec<Node> = Vec::with_capacity(config.endpoints.len());
        for endpoint in &config.endpoints {
            let url = normalize(endpoint, config.tls.is_some())?;
            if list.iter().all(|node| node.url != url) {
                let channel = open_channel(&config, &url)?;
                let accepted = config.tls.is_none();
                list.push(Node {
                    url,
                    channel,
                    accepted,
                });
            }
        }
        Ok(Client {
            inner: Arc::new(Inner {
                config,
                nodes: Mutex::new(Nodes { list, current: 0 }),
            }),
        })
    }

    /// Creates a client and checks that a node answers.
    pub async fn connect(config: ClientConfig) -> Result<Client> {
        let client = Client::new(config)?;
        client.status().await?;
        Ok(client)
    }

    /// The endpoints the client knows, in the order it would try them. The
    /// list grows when a redirect names a node that was not configured.
    pub fn endpoints(&self) -> Vec<String> {
        let nodes = self.nodes();
        let count = nodes.list.len();
        (0..count)
            .map(|step| nodes.list[(nodes.current + step) % count].url.clone())
            .collect()
    }

    /// Creates a topic. Succeeds without change if it already exists.
    pub async fn create_topic(&self, name: &str) -> Result<TopicCreated> {
        let request = pb::CreateTopicRequest { name: name.into() };
        let reply = self
            .call(Repeat::Safe, |channel| {
                let request = request.clone();
                async move { LogClient::new(channel).create_topic(request).await }
            })
            .await?
            .into_inner();
        Ok(TopicCreated {
            id: TopicId::new(reply.topic_id),
            created: reply.created,
        })
    }

    /// Lists every topic.
    pub async fn list_topics(&self) -> Result<Vec<TopicInfo>> {
        let reply = self
            .call(Repeat::Safe, |channel| async move {
                LogClient::new(channel)
                    .list_topics(pb::ListTopicsRequest {})
                    .await
            })
            .await?
            .into_inner();
        Ok(reply.topics.into_iter().map(Into::into).collect())
    }

    /// Appends records to a topic. Returns once they are committed.
    ///
    /// See the crate documentation for what happens when this fails with
    /// [`Error::Unavailable`].
    pub async fn produce(&self, topic: &str, records: Vec<Record>) -> Result<Produced> {
        let request = pb::ProduceRequest {
            topic: topic.into(),
            records: records.into_iter().map(Into::into).collect(),
        };
        let reply = self
            .call(Repeat::Unsafe, |channel| {
                let request = request.clone();
                async move { LogClient::new(channel).produce(request).await }
            })
            .await?
            .into_inner();
        Ok(Produced {
            base_offset: Offset::new(reply.base_offset),
            count: reply.count,
        })
    }

    /// Registers a producer under `name` and returns the id and epoch its
    /// writes must carry, along with how far it has written. Most
    /// callers want [`Client::producer`], which does this and keeps
    /// track of the rest.
    ///
    /// Registering a name again raises its epoch. From then on the
    /// cluster refuses writes that carry an older one, so a producer
    /// that registers shuts out every earlier instance with its name.
    pub async fn init_producer(&self, name: &str) -> Result<Registration> {
        let request = pb::InitProducerRequest { name: name.into() };
        let reply = self
            .call(Repeat::Safe, |channel| {
                let request = request.clone();
                async move { LogClient::new(channel).init_producer(request).await }
            })
            .await?
            .into_inner();
        Ok(reply.into())
    }

    /// Registers a producer under `name` and returns a handle that
    /// numbers its batches and keeps to the rules for sending them. This
    /// is the way to write each batch once.
    ///
    /// Like [`Client::init_producer`], it shuts out every earlier
    /// instance with the same name.
    pub async fn producer(&self, name: &str) -> Result<Producer> {
        let registration = self.init_producer(name).await?;
        Ok(Producer::new(self.clone(), name.to_owned(), registration))
    }

    /// Appends a batch that carries a producer's stamp. Returns once it
    /// is committed.
    ///
    /// This is the call a [`Producer`] makes. Use it directly only when
    /// something else keeps track of the id, the epoch and the
    /// sequences.
    ///
    /// The cluster writes a stamped batch once, however often it is
    /// sent. So unlike [`Client::produce`], this is sent again when its
    /// outcome is unknown, whatever
    /// [`retry_writes`](crate::ClientConfig::retry_writes) says.
    ///
    /// If it still fails with [`Error::Unavailable`], the batch may or
    /// may not be in the topic. Call again with the same stamp and the
    /// same records to find out. A sequence stands for one batch: do not
    /// reuse it for other records, and do not move on to the next one
    /// until this one is answered.
    ///
    /// A refusal comes back as [`Error::Rejected`], and
    /// [`Error::producer_error`] says which one it is.
    pub async fn produce_idempotent(
        &self,
        topic: &str,
        stamp: ProducerStamp,
        records: Vec<Record>,
    ) -> Result<ProducedOnce> {
        let request = pb::ProduceIdempotentRequest {
            topic: topic.into(),
            records: records.into_iter().map(Into::into).collect(),
            producer_id: stamp.producer.get(),
            epoch: stamp.epoch.get(),
            sequence: stamp.sequence.get(),
        };
        let reply = self
            .call(Repeat::Safe, |channel| {
                let request = request.clone();
                async move { LogClient::new(channel).produce_idempotent(request).await }
            })
            .await?
            .into_inner();
        Ok(ProducedOnce {
            base_offset: Offset::new(reply.base_offset),
            count: reply.count,
            duplicate: reply.duplicate,
        })
    }

    /// Reads one batch of records starting at `offset`. The batch is empty
    /// if `offset` is at or past the high watermark.
    pub async fn fetch(&self, topic: &str, offset: Offset, options: FetchOptions) -> Result<Batch> {
        let request = pb::FetchRequest {
            topic: topic.into(),
            offset: offset.get(),
            max_records: options.max_records,
            max_bytes: options.max_bytes,
        };
        let reply = self
            .call(Repeat::Safe, |channel| {
                let request = request.clone();
                async move { LogClient::new(channel).fetch(request).await }
            })
            .await?
            .into_inner();
        batch(reply.records, reply.high_watermark)
    }

    /// Opens a subscription that delivers records as they are committed.
    ///
    /// Fails straight away if the topic does not exist.
    pub async fn subscribe(&self, topic: &str, start: StartAt) -> Result<Subscription> {
        let stream = self.open_stream(topic, start).await?;
        Ok(Subscription::new(self.clone(), topic.into(), start, stream))
    }

    /// Asks the node the client is currently using for its status.
    pub async fn status(&self) -> Result<NodeStatus> {
        let (url, reply) = self
            .call_with_url(Repeat::Safe, |channel| async move {
                AdminClient::new(channel).status(pb::StatusRequest {}).await
            })
            .await?;
        Ok(NodeStatus::from_wire(url, reply.into_inner()))
    }

    /// Asks one specific node for its status, with no retries and no
    /// failover. Use it to look at every node in turn.
    pub async fn status_of(&self, endpoint: &str) -> Result<NodeStatus> {
        let url = normalize(endpoint, self.inner.config.tls.is_some())?;
        let known = {
            let nodes = self.nodes();
            nodes
                .list
                .iter()
                .find(|node| node.url == url)
                .map(|node| (node.channel.clone(), node.accepted))
        };
        let (channel, accepted) = match known {
            Some(known) => known,
            None => (open_channel(&self.inner.config, &url)?, false),
        };
        if !accepted {
            if let Some(reason) = self.refusal(&url).await {
                return Err(Error::Tls {
                    endpoint: url,
                    reason,
                });
            }
        }
        let mut admin = AdminClient::new(channel);
        let call = admin.status(pb::StatusRequest {});
        let timeout = self.inner.config.request_timeout;
        let result = match tokio::time::timeout(timeout, call).await {
            Ok(result) => result,
            Err(_) => Err(timed_out(&url, timeout)),
        };
        match result {
            Ok(reply) => Ok(NodeStatus::from_wire(url, reply.into_inner())),
            Err(status) => match self.tls_failure(&status) {
                Some(reason) => Err(Error::Tls {
                    endpoint: url,
                    reason,
                }),
                None if is_transient(status.code()) => Err(Error::Unavailable {
                    attempts: 1,
                    status,
                }),
                None => Err(Error::Rejected(status)),
            },
        }
    }

    pub(crate) fn config(&self) -> &ClientConfig {
        &self.inner.config
    }

    /// Opens the server stream behind a subscription.
    pub(crate) async fn open_stream(
        &self,
        topic: &str,
        start: StartAt,
    ) -> Result<Streaming<pb::SubscribeResponse>> {
        let request = pb::SubscribeRequest {
            topic: topic.into(),
            start: Some(start.to_wire()),
        };
        let reply = self
            .call(Repeat::Safe, |channel| {
                let request = request.clone();
                async move { LogClient::new(channel).subscribe(request).await }
            })
            .await?;
        Ok(reply.into_inner())
    }

    async fn call<T, F, Fut>(&self, repeat: Repeat, f: F) -> Result<T>
    where
        F: Fn(Channel) -> Fut,
        Fut: Future<Output = std::result::Result<T, Status>>,
    {
        self.call_with_url(repeat, f).await.map(|(_, value)| value)
    }

    /// Runs one logical call, following redirects and retrying transient
    /// failures. Returns the URL of the node that answered along with the
    /// reply.
    async fn call_with_url<T, F, Fut>(&self, repeat: Repeat, f: F) -> Result<(String, T)>
    where
        F: Fn(Channel) -> Fut,
        Fut: Future<Output = std::result::Result<T, Status>>,
    {
        let config = &self.inner.config;
        let mut attempts = 0u32;
        // The node that most recently could not be reached at all.
        let mut unreachable: Option<String> = None;
        // How many times TLS could not be set up with a node.
        let mut tls_failures = 0usize;
        loop {
            let (url, channel, accepted) = self.current();
            attempts += 1;
            // A node is asked whether it accepts this client's
            // certificate before anything is sent to it.
            if !accepted {
                if let Some(reason) = self.refusal(&url).await {
                    match self.turned_away(url, reason, &mut tls_failures, attempts) {
                        Some(error) => return Err(error),
                        None => continue,
                    }
                }
            }
            let status = match tokio::time::timeout(config.request_timeout, f(channel)).await {
                Ok(Ok(value)) => {
                    if !accepted {
                        self.set_accepted(&url, true);
                    }
                    return Ok((url, value));
                }
                Ok(Err(status)) => status,
                Err(_) => timed_out(&url, config.request_timeout),
            };

            // Decide whether another try makes sense, and against whom.
            let mut wait = config.backoff(attempts);
            if let Some(reason) = self.tls_failure(&status) {
                match self.turned_away(url, reason, &mut tls_failures, attempts) {
                    Some(error) => return Err(error),
                    None => continue,
                }
            }
            if redirect::is_not_leader(&status) {
                // The node did nothing with the request, so trying again
                // elsewhere is always safe.
                // Right after a leader dies, the other nodes still name it
                // until they elect a new one. Going back to a node that
                // was just unreachable would only burn retries, so such a
                // hint is treated like no hint at all.
                let leader = redirect::leader_hint(&status)
                    .and_then(|hint| hint.addr)
                    .filter(|addr| !same_node(addr, unreachable.as_deref()));
                match leader {
                    Some(addr) if self.prefer(&addr) => wait = Duration::ZERO,
                    // No leader known yet, which happens mid-election, or
                    // an address we cannot use. Ask someone else.
                    _ => self.rotate(&url),
                }
            } else if is_transient(status.code()) {
                unreachable = Some(url.clone());
                // The connection is gone, and the node may come back with
                // other settings. It is asked again before the next
                // request goes to it.
                if config.tls.is_some() {
                    self.set_accepted(&url, false);
                }
                self.rotate(&url);
                // A write whose outcome is unknown is not sent twice
                // unless the caller asked for that. A refused connection
                // is not such a case: the write never left this machine.
                let ambiguous = !never_sent(&status);
                if repeat == Repeat::Unsafe && ambiguous && !config.retry_writes {
                    return Err(Error::Unavailable { attempts, status });
                }
            } else {
                return Err(Error::Rejected(status));
            }

            if attempts > config.max_retries {
                return Err(Error::Unavailable { attempts, status });
            }
            tokio::time::sleep(wait).await;
        }
    }

    fn nodes(&self) -> MutexGuard<'_, Nodes> {
        // Nothing panics while holding this lock, so poisoning carries no
        // information worth acting on.
        self.inner
            .nodes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Why TLS could not be set up, if that is why a call failed. Always
    /// `None` for a client that talks in the clear.
    fn tls_failure(&self, status: &Status) -> Option<String> {
        self.inner.config.tls.as_ref()?;
        tls_failure(status)
    }

    /// Asks the node at `url` whether it accepts this client's
    /// certificate, and remembers a yes. Returns the reason if TLS cannot
    /// be set up with it.
    ///
    /// `None` also means the node could not be asked. Then the call goes
    /// ahead and shows what is wrong.
    async fn refusal(&self, url: &str) -> Option<String> {
        let config = &self.inner.config;
        let tls = config.tls.as_ref()?;
        match verdict::ask(tls, url, config.connect_timeout).await {
            Verdict::Accepted => {
                self.set_accepted(url, true);
                None
            }
            Verdict::Refused(reason) => Some(reason),
            Verdict::Unknown => None,
        }
    }

    /// Notes that TLS could not be set up with the node at `url`, and
    /// moves on to the next node.
    ///
    /// The node never saw the request, so asking another one is safe even
    /// for a write. Waiting would change nothing, though. Once as many
    /// nodes as the client knows have turned it away, or the tries have
    /// run out, this returns the error to stop with.
    fn turned_away(
        &self,
        url: String,
        reason: String,
        failures: &mut usize,
        attempts: u32,
    ) -> Option<Error> {
        self.rotate(&url);
        *failures += 1;
        let spent =
            *failures >= self.nodes().list.len() || attempts > self.inner.config.max_retries;
        spent.then_some(Error::Tls {
            endpoint: url,
            reason,
        })
    }

    fn set_accepted(&self, url: &str, accepted: bool) {
        let mut nodes = self.nodes();
        if let Some(node) = nodes.list.iter_mut().find(|node| node.url == url) {
            node.accepted = accepted;
        }
    }

    fn current(&self) -> (String, Channel, bool) {
        let nodes = self.nodes();
        let node = &nodes.list[nodes.current];
        (node.url.clone(), node.channel.clone(), node.accepted)
    }

    /// Moves on to the next node, unless another task already moved away
    /// from `failed`.
    fn rotate(&self, failed: &str) {
        let mut nodes = self.nodes();
        if nodes.list[nodes.current].url == failed {
            nodes.current = (nodes.current + 1) % nodes.list.len();
        }
    }

    /// Makes `addr` the node calls go to first, adding it to the list if it
    /// is new. Returns false if the address cannot be used.
    fn prefer(&self, addr: &str) -> bool {
        let Ok(url) = normalize(addr, self.inner.config.tls.is_some()) else {
            return false;
        };
        let mut nodes = self.nodes();
        if let Some(position) = nodes.list.iter().position(|node| node.url == url) {
            nodes.current = position;
            return true;
        }
        let Ok(channel) = open_channel(&self.inner.config, &url) else {
            return false;
        };
        let accepted = self.inner.config.tls.is_none();
        nodes.list.push(Node {
            url,
            channel,
            accepted,
        });
        nodes.current = nodes.list.len() - 1;
        true
    }
}

/// Builds a channel that connects on first use and reconnects by itself
/// after a failure.
fn open_channel(config: &ClientConfig, url: &str) -> Result<Channel> {
    let invalid = |reason: String| Error::InvalidEndpoint {
        endpoint: url.to_owned(),
        reason,
    };
    let mut endpoint = Endpoint::from_shared(url.to_owned()).map_err(|e| invalid(e.to_string()))?;
    if let Some(tls) = &config.tls {
        endpoint = endpoint
            .tls_config(tls.client())
            .map_err(|e| invalid(e.to_string()))?;
    }
    Ok(endpoint
        .connect_timeout(config.connect_timeout)
        .tcp_nodelay(true)
        .http2_keep_alive_interval(KEEP_ALIVE_INTERVAL)
        .keep_alive_timeout(KEEP_ALIVE_TIMEOUT)
        .keep_alive_while_idle(true)
        .connect_lazy())
}

/// True if `addr` names the node at `url`. A hint carries a bare
/// `host:port` and the node list holds URLs.
fn same_node(addr: &str, url: Option<&str>) -> bool {
    let bare = |text: &str| {
        text.split_once("://")
            .map_or(text, |(_, rest)| rest)
            .trim_end_matches('/')
            .to_owned()
    };
    url.is_some_and(|url| bare(url) == bare(addr))
}

fn timed_out(url: &str, timeout: Duration) -> Status {
    Status::deadline_exceeded(format!("no reply from {url} within {timeout:?}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_hint_is_matched_to_a_node_url() {
        assert!(same_node("10.0.0.1:7001", Some("http://10.0.0.1:7001")));
        assert!(same_node(
            "http://10.0.0.1:7001/",
            Some("http://10.0.0.1:7001")
        ));
        assert!(!same_node("10.0.0.2:7001", Some("http://10.0.0.1:7001")));
        assert!(!same_node("10.0.0.1:7001", None));
    }

    fn client(endpoints: &[&str]) -> Client {
        Client::new(ClientConfig::new(endpoints.iter().copied())).unwrap()
    }

    #[tokio::test]
    async fn construction_checks_the_endpoints() {
        let none: [&str; 0] = [];
        assert!(matches!(
            Client::new(ClientConfig::new(none)),
            Err(Error::NoEndpoints)
        ));
        assert!(matches!(
            Client::new(ClientConfig::new(["ok:1", "not ok:2"])),
            Err(Error::InvalidEndpoint { .. })
        ));
        // Duplicates collapse, including ones that differ only in form.
        let client = client(&["a:1", "http://a:1", "b:2", "a:1/"]);
        assert_eq!(client.endpoints(), ["http://a:1", "http://b:2"]);
    }

    #[tokio::test]
    async fn rotate_moves_on_only_from_the_node_that_failed() {
        let client = client(&["a:1", "b:2", "c:3"]);
        assert_eq!(client.current().0, "http://a:1");

        client.rotate("http://a:1");
        assert_eq!(client.current().0, "http://b:2");
        // A second task reporting the same failure must not skip a node.
        client.rotate("http://a:1");
        assert_eq!(client.current().0, "http://b:2");

        client.rotate("http://b:2");
        client.rotate("http://c:3");
        assert_eq!(client.current().0, "http://a:1");
        assert_eq!(
            client.endpoints(),
            ["http://a:1", "http://b:2", "http://c:3"]
        );
    }

    #[tokio::test]
    async fn prefer_selects_a_known_node_or_learns_a_new_one() {
        let client = client(&["a:1", "b:2"]);
        assert!(client.prefer("b:2"));
        assert_eq!(client.current().0, "http://b:2");
        assert_eq!(client.endpoints(), ["http://b:2", "http://a:1"]);

        assert!(client.prefer("c:3"));
        assert_eq!(client.current().0, "http://c:3");
        assert_eq!(
            client.endpoints(),
            ["http://c:3", "http://a:1", "http://b:2"]
        );

        assert!(!client.prefer("not an address"));
        assert_eq!(client.current().0, "http://c:3");
    }
}
