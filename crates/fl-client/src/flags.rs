//! The TLS flags of the command line tools. Needs the `flags` feature.

use std::path::PathBuf;

use fl_proto::{TlsError, TlsSettings};

/// Where a command line tool finds its TLS files. Give all three to talk
/// to a cluster that was started with TLS, or none.
///
/// The names and the environment variables are the ones `fl-server`
/// uses, so on a node's own machine a tool can run with the node's
/// settings.
#[derive(clap::Args, Clone, Debug, Default)]
pub struct TlsFlags {
    /// PEM file with this client's certificate. Turns TLS on, for a
    /// cluster that was started with TLS. Needs --tls-key and --tls-ca.
    #[arg(
        id = "tls_cert",
        long = "tls-cert",
        env = "FERRUMLOG_TLS_CERT",
        value_name = "FILE",
        global = true
    )]
    pub cert: Option<PathBuf>,

    /// PEM file with the private key for --tls-cert.
    #[arg(
        id = "tls_key",
        long = "tls-key",
        env = "FERRUMLOG_TLS_KEY",
        value_name = "FILE",
        global = true
    )]
    pub key: Option<PathBuf>,

    /// PEM file with the certificate of the authority that signs the
    /// cluster's certificates.
    #[arg(
        id = "tls_ca",
        long = "tls-ca",
        env = "FERRUMLOG_TLS_CA",
        value_name = "FILE",
        global = true
    )]
    pub ca: Option<PathBuf>,
}

impl TlsFlags {
    /// Reads the files, for [`ClientConfig::tls`](crate::ClientConfig::tls).
    /// `None` means TLS is off.
    ///
    /// Fails if only some of the three are given, or if a file cannot be
    /// read or does not hold what it should.
    pub fn load(&self) -> Result<Option<TlsSettings>, TlsError> {
        match (&self.cert, &self.key, &self.ca) {
            (None, None, None) => Ok(None),
            (Some(cert), Some(key), Some(ca)) => TlsSettings::load(cert, key, ca).map(Some),
            _ => Err(TlsError::Invalid(
                "--tls-cert, --tls-key and --tls-ca go together".to_owned(),
            )),
        }
    }
}
