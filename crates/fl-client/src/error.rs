//! Client errors.

use std::fmt;

use fl_proto::producer_error::{self, ProducerError};
use tonic::{Code, Status};

/// Result alias for this crate's [`Error`].
pub type Result<T> = std::result::Result<T, Error>;

/// A client call failed.
#[derive(Debug)]
pub enum Error {
    /// The configuration lists no endpoints.
    NoEndpoints,
    /// An endpoint could not be parsed as an address.
    InvalidEndpoint {
        /// The endpoint as given.
        endpoint: String,
        /// Why it was rejected.
        reason: String,
    },
    /// The server understood the request and said no. Retrying the same
    /// request will get the same answer.
    Rejected(Status),
    /// No node could complete the call.
    ///
    /// For a read, the retries ran out. For a write this is returned on the
    /// first transient failure unless
    /// [`retry_writes`](crate::ClientConfig::retry_writes) is set, and it
    /// means the outcome is unknown: the records may or may not have been
    /// written.
    Unavailable {
        /// How many times the call was tried.
        attempts: u32,
        /// The last failure.
        status: Status,
    },
    /// TLS could not be set up with any node that was tried. No node
    /// saw the request, so a write that fails this way was not written.
    ///
    /// The cause is a certificate, or TLS being on at one end only. It
    /// does not pass with time, so the call is not retried and sending
    /// it again is pointless until the cause is fixed. A
    /// [`Producer`](crate::Producer) keeps its batch.
    Tls {
        /// The last node that was tried.
        endpoint: String,
        /// What that node or this client objected to.
        reason: String,
    },
    /// A reply was missing something the protocol requires.
    Protocol(&'static str),
    /// A [`Producer`](crate::Producer) was given a different batch for a
    /// topic while an earlier batch for it has not been answered. Nothing
    /// was sent. Send the earlier one again first, for example with
    /// [`Producer::resend`](crate::Producer::resend).
    Unsettled {
        /// The topic with the unanswered batch.
        topic: String,
    },
}

impl Error {
    /// The gRPC status behind the error, if there is one.
    pub fn status(&self) -> Option<&Status> {
        match self {
            Error::Rejected(status) | Error::Unavailable { status, .. } => Some(status),
            _ => None,
        }
    }

    /// The gRPC status code behind the error, if there is one.
    pub fn code(&self) -> Option<Code> {
        self.status().map(Status::code)
    }

    /// Why the cluster refused a producer, if that is what happened.
    ///
    /// `None` for every other error, including a rejection that is about
    /// something else, such as a topic that does not exist.
    pub fn producer_error(&self) -> Option<ProducerError> {
        match self {
            Error::Rejected(status) => producer_error::from_status(status),
            _ => None,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::NoEndpoints => f.write_str("no endpoints were given"),
            Error::InvalidEndpoint { endpoint, reason } => {
                write!(f, "invalid endpoint {endpoint:?}: {reason}")
            }
            Error::Rejected(status) => write!(f, "{}", status.message()),
            Error::Unavailable { attempts, status } => {
                let tries = if *attempts == 1 { "try" } else { "tries" };
                write!(
                    f,
                    "no node could complete the call after {attempts} {tries}: {}",
                    status.message()
                )
            }
            Error::Tls { endpoint, reason } => {
                write!(f, "TLS could not be set up with {endpoint}: {reason}")
            }
            Error::Protocol(reason) => write!(f, "malformed reply: {reason}"),
            Error::Unsettled { topic } => write!(
                f,
                "an earlier batch for topic {topic:?} has not been answered"
            ),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.status()
            .map(|status| status as &(dyn std::error::Error + 'static))
    }
}

/// True if a different node, or the same node a moment later, might give a
/// different answer.
///
/// The codes treated as final are the ones a server returns after it has
/// looked at the request and decided: a bad argument, a missing topic, and
/// so on. Everything else can come from a connection that broke or a node
/// that is restarting.
pub(crate) fn is_transient(code: Code) -> bool {
    !matches!(
        code,
        Code::Ok
            | Code::InvalidArgument
            | Code::NotFound
            | Code::AlreadyExists
            | Code::PermissionDenied
            | Code::Unauthenticated
            | Code::ResourceExhausted
            | Code::FailedPrecondition
            | Code::OutOfRange
            | Code::Unimplemented
            | Code::DataLoss
    )
}

/// True if the request provably never reached a node, because the
/// connection was refused.
///
/// Nothing can have happened on the other side, so sending the request
/// again elsewhere is safe even for a write. Without this, a client whose
/// first endpoint is down could never write at all. Other failures, such
/// as a timeout or a connection that broke part way, say nothing about
/// whether the node acted on the request.
pub(crate) fn never_sent(status: &tonic::Status) -> bool {
    let mut source = std::error::Error::source(status);
    while let Some(error) = source {
        let refused = error
            .downcast_ref::<std::io::Error>()
            .is_some_and(|io| io.kind() == std::io::ErrorKind::ConnectionRefused);
        if refused {
            return true;
        }
        source = error.source();
    }
    false
}

/// Why TLS could not be set up, if that is why the call failed.
///
/// rustls reports every such failure as invalid data on the connection:
/// a certificate this side does not accept, an alert from a node that
/// does not accept ours, or an answer that is not TLS at all. Nothing
/// else on a TLS connection is reported that way. In each case the node
/// never saw the request.
///
/// Only meaningful for a client that has TLS settings.
pub(crate) fn tls_failure(status: &tonic::Status) -> Option<String> {
    let mut source = std::error::Error::source(status);
    while let Some(error) = source {
        if let Some(io) = error.downcast_ref::<std::io::Error>() {
            if io.kind() == std::io::ErrorKind::InvalidData {
                return Some(io.to_string());
            }
        }
        source = error.source();
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decisions_are_final_and_breakage_is_transient() {
        for code in [
            Code::InvalidArgument,
            Code::NotFound,
            Code::ResourceExhausted,
            Code::FailedPrecondition,
            Code::Unimplemented,
        ] {
            assert!(!is_transient(code), "{code:?}");
        }
        for code in [
            Code::Unavailable,
            Code::DeadlineExceeded,
            Code::Cancelled,
            Code::Unknown,
            Code::Internal,
            Code::Aborted,
        ] {
            assert!(is_transient(code), "{code:?}");
        }
    }

    #[test]
    fn a_refused_producer_can_be_told_from_other_errors() {
        let sequence = fl_types::Sequence::new(5);
        let skipped = ProducerError::OutOfSequence { expected: sequence };
        let refused = Error::Rejected(producer_error::status(skipped, "skipped"));
        assert_eq!(refused.producer_error(), Some(skipped));
        assert_eq!(refused.code(), Some(Code::OutOfRange));

        let missing = Error::Rejected(Status::not_found("no such topic"));
        assert_eq!(missing.producer_error(), None);
        // Only a rejection is a refusal. The same status under another
        // error is not one.
        let unknown = Error::Unavailable {
            attempts: 1,
            status: producer_error::status(skipped, "skipped"),
        };
        assert_eq!(unknown.producer_error(), None);
        assert_eq!(Error::NoEndpoints.producer_error(), None);
    }

    #[test]
    fn messages_read_well() {
        let rejected = Error::Rejected(Status::not_found("topic \"x\" does not exist"));
        assert_eq!(rejected.to_string(), "topic \"x\" does not exist");
        assert_eq!(rejected.code(), Some(Code::NotFound));

        let once = Error::Unavailable {
            attempts: 1,
            status: Status::unavailable("connection refused"),
        };
        assert_eq!(
            once.to_string(),
            "no node could complete the call after 1 try: connection refused"
        );
        let many = Error::Unavailable {
            attempts: 6,
            status: Status::unavailable("connection refused"),
        };
        assert!(many.to_string().contains("after 6 tries"));

        assert_eq!(Error::NoEndpoints.code(), None);
        assert_eq!(
            Error::Protocol("record missing").to_string(),
            "malformed reply: record missing"
        );
        let unsettled = Error::Unsettled {
            topic: "audit".into(),
        };
        assert_eq!(
            unsettled.to_string(),
            "an earlier batch for topic \"audit\" has not been answered"
        );
        assert_eq!(unsettled.code(), None);

        let tls = Error::Tls {
            endpoint: "https://a:7001".into(),
            reason: "invalid peer certificate: UnknownIssuer".into(),
        };
        assert_eq!(
            tls.to_string(),
            "TLS could not be set up with https://a:7001: \
             invalid peer certificate: UnknownIssuer"
        );
        assert_eq!(tls.code(), None);
    }

    #[test]
    fn only_invalid_data_on_the_connection_is_a_tls_failure() {
        use std::io::{Error as IoError, ErrorKind};
        let wrapped = |kind: ErrorKind, text: &str| {
            let mut status = Status::unknown("transport error");
            status.set_source(std::sync::Arc::new(IoError::new(kind, text.to_owned())));
            status
        };
        let alert = wrapped(ErrorKind::InvalidData, "received fatal alert: UnknownCA");
        assert_eq!(
            tls_failure(&alert).as_deref(),
            Some("received fatal alert: UnknownCA")
        );
        assert_eq!(
            tls_failure(&wrapped(ErrorKind::ConnectionRefused, "refused")),
            None
        );
        assert_eq!(tls_failure(&wrapped(ErrorKind::BrokenPipe, "broken")), None);
        assert_eq!(tls_failure(&Status::unavailable("no source")), None);
    }
}
