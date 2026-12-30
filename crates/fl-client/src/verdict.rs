//! Asking a node whether it accepts this client's certificate.
//!
//! A node that refuses a certificate says so right after the TLS
//! handshake, and closes the connection. On a connection that already
//! carries a request, that answer is often lost. The node closes while
//! the request is still unread, the connection is reset, and all the
//! client sees is a broken connection. That looks like a node that went
//! down, which is a different thing: it passes with time, and a write
//! sent into it may have been written.
//!
//! So the question is asked on a connection of its own, on which the
//! client sends nothing after the handshake. Then the answer always
//! arrives. A refusal arrives as a TLS alert. An acceptance arrives as
//! the first bytes of the node's HTTP/2 settings, which a node sends
//! without being asked.

use std::io;
use std::time::Duration;

use fl_proto::TlsSettings;
use rustls::pki_types::ServerName;
use tokio::io::AsyncReadExt;
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tonic::transport::Endpoint;

/// What a node made of this client's certificate.
#[derive(Clone, PartialEq, Eq, Debug)]
pub(crate) enum Verdict {
    /// The node accepts it.
    Accepted,
    /// TLS cannot be set up with the node, and this is why. Either side
    /// may be the one that objects.
    Refused(String),
    /// The node could not be asked, for example because it is down.
    Unknown,
}

/// Asks the node at `url`, waiting at most `patience` for the answer.
pub(crate) async fn ask(tls: &TlsSettings, url: &str, patience: Duration) -> Verdict {
    match tokio::time::timeout(patience, handshake(tls, url)).await {
        Ok(verdict) => verdict,
        Err(_) => Verdict::Unknown,
    }
}

async fn handshake(tls: &TlsSettings, url: &str) -> Verdict {
    let Some((host, port)) = host_and_port(url) else {
        return Verdict::Unknown;
    };
    let Ok(name) = ServerName::try_from(host.clone()) else {
        return Verdict::Unknown;
    };
    let Ok(tcp) = TcpStream::connect((host.as_str(), port)).await else {
        return Verdict::Unknown;
    };
    let connector = TlsConnector::from(tls.rustls_client());
    let mut stream = match connector.connect(name, tcp).await {
        Ok(stream) => stream,
        Err(e) => return from_error(&e),
    };
    // Nothing is written from here on. Whatever the node sends first is
    // its answer.
    let mut first = [0u8; 1];
    match stream.read(&mut first).await {
        Ok(0) => Verdict::Unknown,
        Ok(_) => Verdict::Accepted,
        Err(e) => from_error(&e),
    }
}

/// rustls reports a certificate that is not accepted, by either side, as
/// invalid data. Anything else says nothing about certificates.
fn from_error(error: &io::Error) -> Verdict {
    if error.kind() == io::ErrorKind::InvalidData {
        Verdict::Refused(error.to_string())
    } else {
        Verdict::Unknown
    }
}

/// The host and port in a node's URL, the host without the brackets an
/// IPv6 address is written in.
fn host_and_port(url: &str) -> Option<(String, u16)> {
    let endpoint = Endpoint::from_shared(url.to_owned()).ok()?;
    let uri = endpoint.uri();
    let host = uri.host()?.trim_start_matches('[').trim_end_matches(']');
    Some((host.to_owned(), uri.port_u16()?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_host_and_port_come_from_the_url() {
        let parts = |url: &str| host_and_port(url);
        assert_eq!(
            parts("https://node-1.internal:7001"),
            Some(("node-1.internal".to_owned(), 7001))
        );
        assert_eq!(
            parts("https://10.0.1.11:7001"),
            Some(("10.0.1.11".to_owned(), 7001))
        );
        assert_eq!(parts("https://[::1]:7001"), Some(("::1".to_owned(), 7001)));
        // Without a port there is nowhere to connect to.
        assert_eq!(parts("https://node-1.internal"), None);
    }

    #[test]
    fn only_invalid_data_is_about_certificates() {
        let error = |kind: io::ErrorKind| io::Error::new(kind, "why");
        assert_eq!(
            from_error(&error(io::ErrorKind::InvalidData)),
            Verdict::Refused("why".to_owned())
        );
        assert_eq!(
            from_error(&error(io::ErrorKind::ConnectionReset)),
            Verdict::Unknown
        );
        assert_eq!(
            from_error(&error(io::ErrorKind::UnexpectedEof)),
            Verdict::Unknown
        );
    }
}
