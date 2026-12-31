//! TLS settings for the gRPC connections.
//!
//! ferrumlog uses mutual TLS. Both ends of a connection present a
//! certificate, and each end accepts only a certificate signed by the
//! cluster's certificate authority. A [`TlsSettings`] holds what one
//! party needs for that: its own certificate, its private key, and the
//! certificate of the authority.
//!
//! This module loads and checks the three. `fl-net`, `fl-server`, and
//! `fl-client` decide which connections use them.

use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use rustls::client::verify_server_name;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::server::ParsedCertificate;
use tonic::transport::{Certificate, ClientTlsConfig, Endpoint, Identity, ServerTlsConfig};

/// One party's certificate and key, and the authority it trusts.
///
/// Cloning is cheap enough to do once per connection. The `Debug` output
/// never includes the key.
#[derive(Clone)]
pub struct TlsSettings {
    identity: Identity,
    ca: Certificate,
    /// This party's own certificate, to read its names from.
    own: CertificateDer<'static>,
    /// The same three, for a connection that is not made through tonic.
    rustls: Arc<rustls::ClientConfig>,
}

impl TlsSettings {
    /// Builds settings from PEM text: this party's certificate, its
    /// private key, and the certificate of the authority.
    ///
    /// Fails if any of the three is not what it should be. Whether the
    /// authority really signed the certificate only shows when a
    /// connection is made.
    pub fn from_pem(
        cert: impl AsRef<[u8]>,
        key: impl AsRef<[u8]>,
        ca: impl AsRef<[u8]>,
    ) -> Result<Self, TlsError> {
        let (cert, key, ca) = (cert.as_ref(), key.as_ref(), ca.as_ref());
        if !holds(cert, "CERTIFICATE-----") {
            return Err(invalid("the certificate holds no certificate"));
        }
        if !holds(key, "PRIVATE KEY-----") {
            return Err(invalid("the key holds no private key"));
        }
        if !holds(ca, "CERTIFICATE-----") {
            return Err(invalid("the CA file holds no certificate"));
        }
        // A file may hold a chain. The first certificate is the party's.
        let own = CertificateDer::pem_slice_iter(cert)
            .next()
            .and_then(Result::ok)
            .ok_or_else(|| invalid("the certificate cannot be read"))?;
        let settings = TlsSettings {
            identity: Identity::from_pem(cert, key),
            ca: Certificate::from_pem(ca),
            own,
            rustls: Arc::new(rustls_client(cert, key, ca).map_err(|e| invalid(&e))?),
        };
        // Building a connector parses all three, so a damaged file is
        // reported here and not on the first connection. Nothing is
        // connected to.
        Endpoint::from_static("https://localhost")
            .tls_config(settings.client())
            .map_err(|e| invalid(&source_text(&e)))?;
        Ok(settings)
    }

    /// Reads the three PEM files and builds settings from them.
    pub fn load(cert: &Path, key: &Path, ca: &Path) -> Result<Self, TlsError> {
        let read = |path: &Path| {
            std::fs::read(path).map_err(|error| TlsError::Read {
                path: path.to_owned(),
                error,
            })
        };
        TlsSettings::from_pem(read(cert)?, read(key)?, read(ca)?)
    }

    /// True if this party's own certificate names `host`, which is a
    /// DNS name or an IP address.
    ///
    /// A node's certificate has to name the host its peers know it by,
    /// because they check. This lets the node check first.
    pub fn names(&self, host: &str) -> bool {
        let Ok(name) = ServerName::try_from(host) else {
            return false;
        };
        ParsedCertificate::try_from(&self.own)
            .and_then(|cert| verify_server_name(&cert, &name))
            .is_ok()
    }

    /// For the side that opens a connection: present the certificate, and
    /// accept a server only if the authority signed its certificate and
    /// the certificate names the host being connected to.
    pub fn client(&self) -> ClientTlsConfig {
        ClientTlsConfig::new()
            .identity(self.identity.clone())
            .ca_certificate(self.ca.clone())
    }

    /// The same as [`TlsSettings::client`], for a caller that opens a TLS
    /// connection itself and not through tonic. `fl-client` does, to ask
    /// a node whether it accepts this certificate. The connection offers
    /// HTTP/2, as the gRPC ones do.
    pub fn rustls_client(&self) -> Arc<rustls::ClientConfig> {
        Arc::clone(&self.rustls)
    }

    /// For the side that listens: present the certificate, and refuse any
    /// caller that has no certificate signed by the authority.
    ///
    /// The first call also makes ring the crypto backend of the process,
    /// unless one is already chosen. A listener panics without a choice
    /// when a build holds two backends, and the `s3` feature of `fl-tier`
    /// brings in a second.
    pub fn server(&self) -> ServerTlsConfig {
        let _ = rustls::crypto::ring::default_provider().install_default();
        ServerTlsConfig::new()
            .identity(self.identity.clone())
            .client_ca_root(self.ca.clone())
    }
}

impl fmt::Debug for TlsSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TlsSettings").finish_non_exhaustive()
    }
}

/// True if `pem` has a PEM block whose label ends the way `label` does.
fn holds(pem: &[u8], label: &str) -> bool {
    let text = String::from_utf8_lossy(pem);
    text.lines()
        .any(|line| line.starts_with("-----BEGIN ") && line.trim_end().ends_with(label))
}

/// Builds the rustls settings of a connecting side from PEM text.
fn rustls_client(cert: &[u8], key: &[u8], ca: &[u8]) -> Result<rustls::ClientConfig, String> {
    let certs = |pem: &[u8]| {
        CertificateDer::pem_slice_iter(pem)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| e.to_string())
    };
    let mut roots = rustls::RootCertStore::empty();
    for cert in certs(ca)? {
        roots.add(cert).map_err(|e| e.to_string())?;
    }
    let key = PrivateKeyDer::from_pem_slice(key).map_err(|e| e.to_string())?;
    // The backend is named here, so this never depends on what the rest
    // of the process chose.
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| e.to_string())?
        .with_root_certificates(roots)
        .with_client_auth_cert(certs(cert)?, key)
        .map_err(|e| e.to_string())?;
    config.alpn_protocols = vec![b"h2".to_vec()];
    Ok(config)
}

fn invalid(reason: &str) -> TlsError {
    TlsError::Invalid(reason.to_owned())
}

/// The innermost cause of `error`, which is the part worth reading.
fn source_text(error: &dyn std::error::Error) -> String {
    let mut cause = error;
    while let Some(next) = cause.source() {
        cause = next;
    }
    cause.to_string()
}

/// TLS files that cannot be used.
#[derive(Debug)]
pub enum TlsError {
    /// A file could not be read.
    Read {
        /// The file.
        path: PathBuf,
        /// What went wrong.
        error: std::io::Error,
    },
    /// A file was read but does not hold what it should.
    Invalid(String),
}

impl fmt::Display for TlsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TlsError::Read { path, error } => {
                write!(f, "cannot read TLS file {}: {error}", path.display())
            }
            TlsError::Invalid(reason) => write!(f, "unusable TLS files: {reason}"),
        }
    }
}

impl std::error::Error for TlsError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            TlsError::Read { error, .. } => Some(error),
            TlsError::Invalid(_) => None,
        }
    }
}

// The `testutil` feature supplies the certificates. `cargo test
// --workspace` turns it on, because the tests of `fl-net` ask for it.
#[cfg(all(test, feature = "testutil"))]
mod tests {
    use super::*;
    use crate::testutil::TestCa;

    #[test]
    fn settings_are_built_from_text_and_from_files() {
        let ca = TestCa::new("test ca");
        let (cert, key) = ca.issue_pem(&["127.0.0.1"]);
        TlsSettings::from_pem(&cert, &key, ca.pem()).unwrap();

        let dir = std::env::temp_dir().join(format!("ferrumlog-tls-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = |name: &str| dir.join(name);
        std::fs::write(path("node.pem"), &cert).unwrap();
        std::fs::write(path("node.key"), &key).unwrap();
        std::fs::write(path("ca.pem"), ca.pem()).unwrap();
        TlsSettings::load(&path("node.pem"), &path("node.key"), &path("ca.pem")).unwrap();

        let missing = TlsSettings::load(&path("node.pem"), &path("nope.key"), &path("ca.pem"));
        let message = missing.unwrap_err().to_string();
        assert!(message.contains("nope.key"), "{message}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn files_in_the_wrong_place_are_rejected() {
        let ca = TestCa::new("test ca");
        let (cert, key) = ca.issue_pem(&["127.0.0.1"]);
        let rejected = |cert: &str, key: &str, ca: &str| {
            let error = TlsSettings::from_pem(cert, key, ca).unwrap_err();
            assert!(matches!(error, TlsError::Invalid(_)), "{error}");
            error.to_string()
        };
        // The key where the certificate goes, and the other way round.
        assert!(rejected(&key, &key, ca.pem()).contains("certificate"));
        assert!(rejected(&cert, &cert, ca.pem()).contains("private key"));
        assert!(rejected(&cert, &key, &key).contains("CA file"));
        assert!(rejected(&cert, &key, "").contains("CA file"));
        // The right labels around bytes that are not a key.
        let damaged = "-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n";
        rejected(&cert, damaged, ca.pem());
    }

    #[test]
    fn a_key_for_another_certificate_is_rejected() {
        let ca = TestCa::new("test ca");
        let (cert, _) = ca.issue_pem(&["127.0.0.1"]);
        let (_, other_key) = ca.issue_pem(&["127.0.0.1"]);
        let error = TlsSettings::from_pem(&cert, &other_key, ca.pem()).unwrap_err();
        assert!(matches!(error, TlsError::Invalid(_)), "{error}");
    }

    #[test]
    fn settings_know_the_names_in_their_certificate() {
        let ca = TestCa::new("test ca");
        let settings = ca.issue(&["node1.example", "10.0.0.5"]);
        assert!(settings.names("node1.example"));
        assert!(settings.names("10.0.0.5"));
        assert!(!settings.names("node2.example"));
        assert!(!settings.names("10.0.0.6"));
        // Not names a certificate could carry.
        assert!(!settings.names(""));
        assert!(!settings.names("not a host"));
    }

    #[test]
    fn the_key_is_never_printed() {
        let ca = TestCa::new("test ca");
        let settings = ca.issue(&["127.0.0.1"]);
        let printed = format!("{settings:?}");
        assert_eq!(printed, "TlsSettings { .. }");
    }
}
