//! The ferrumlog client library.
//!
//! [`Client`] wraps the generated gRPC stubs with the behaviour every
//! caller needs and nobody wants to write twice:
//!
//! * **Several endpoints.** Give it every node you know about. It talks to
//!   one at a time and moves to the next when that one stops answering.
//! * **Leader redirects.** A node that is not the leader says who is. The
//!   client follows the hint and remembers it for later calls.
//! * **Retries with backoff.** Reads and other idempotent calls are retried
//!   on transient failures. See below for writes.
//! * **Resumable subscriptions.** A [`Subscription`] remembers the next
//!   offset it needs. If the connection drops it reconnects and carries on
//!   from there, with no gaps and no repeats.
//!
//! # Writes and retries
//!
//! When a produce call fails with a transient error, the client cannot
//! tell whether the records were written. The request may have been lost
//! on the way out, or the reply on the way back.
//!
//! By default the client does not retry in that case. It returns
//! [`Error::Unavailable`] and the caller decides. Setting
//! [`ClientConfig::retry_writes`] makes it retry instead, which gives
//! at-least-once delivery: nothing acknowledged is lost, but a record can
//! appear twice.
//!
//! A redirect is different. A node that answers "not the leader" did not
//! write anything, so following a redirect is always safe.
//!
//! # Writing once
//!
//! A [`Producer`], from [`Client::producer`], registers under a name and
//! gets an id and an epoch. Every batch it sends carries them and a
//! sequence, and the cluster writes such a batch once however often it
//! arrives. So a batch whose outcome is unknown is sent again, and a
//! record cannot appear twice.
//!
//! The cluster refuses a batch that breaks the rules, for example one
//! that skips a sequence or comes from an instance that has since been
//! replaced. [`Error::producer_error`] tells these refusals apart.
//!
//! [`Client::init_producer`] and [`Client::produce_idempotent`] are the
//! two calls underneath, for a caller that keeps the id, the epoch and
//! the sequences itself.
//!
//! # TLS
//!
//! A cluster started with the `--tls-*` flags accepts only mutual TLS.
//! Give the client its own certificate and key and the certificate of
//! the cluster's authority, in [`ClientConfig::tls`]:
//!
//! ```no_run
//! use std::path::Path;
//! use fl_client::{Client, ClientConfig, TlsSettings};
//!
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! let mut config = ClientConfig::new(["node-1.internal:7001"]);
//! config.tls = Some(TlsSettings::load(
//!     Path::new("client.pem"),
//!     Path::new("client.key"),
//!     Path::new("ca.pem"),
//! )?);
//! let client = Client::connect(config).await?;
//! # Ok(())
//! # }
//! ```
//!
//! Every connection then uses TLS, the ones a redirect leads to
//! included, and a node is talked to only if its certificate names the
//! host in its address. If TLS cannot be set up, the call fails with
//! [`Error::Tls`] and is not retried, because a wrong certificate does
//! not get better with time.
//!
//! Before the first request to a node, and again after a connection to
//! it has broken, the client asks the node whether it accepts the
//! certificate. That costs one short connection. Without it, a node's
//! refusal is often lost on the way and looks like a node that is down.
//!
//! # Example
//!
//! ```no_run
//! use fl_client::{Client, ClientConfig, StartAt};
//! use fl_types::Record;
//!
//! # async fn example() -> Result<(), fl_client::Error> {
//! let client = Client::connect(ClientConfig::new(["127.0.0.1:7001"])).await?;
//! client.create_topic("quotes").await?;
//! client.produce("quotes", vec![Record::new("99.5")]).await?;
//!
//! let mut subscription = client.subscribe("quotes", StartAt::Earliest).await?;
//! let batch = subscription.next().await?;
//! println!("{} records", batch.records.len());
//! # Ok(())
//! # }
//! ```

mod client;
mod config;
mod error;
#[cfg(feature = "flags")]
mod flags;
mod producer;
mod subscribe;
mod types;
mod verdict;

pub use client::Client;
pub use config::ClientConfig;
pub use error::{Error, Result};
pub use fl_proto::ProducerError;
pub use fl_proto::{TlsError, TlsSettings};
#[cfg(feature = "flags")]
pub use flags::TlsFlags;
pub use producer::Producer;
pub use subscribe::Subscription;
pub use types::{
    Batch, ConsumedRecord, FetchOptions, NodeStatus, Peer, Produced, ProducedOnce, Registration,
    Role, StartAt, TopicCreated, TopicInfo, TopicProgress,
};
