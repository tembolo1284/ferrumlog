//! Throwaway certificates for tests.
//!
//! Only built with the `testutil` feature, which the tests of the other
//! crates turn on. Every key here is made when a test runs and is gone
//! when it ends, so no key is ever stored in the repository.

use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
    KeyUsagePurpose,
};

use crate::tls::TlsSettings;

/// A certificate authority that exists for the length of a test.
pub struct TestCa {
    pem: String,
    issuer: Issuer<'static, KeyPair>,
}

impl TestCa {
    /// A new authority with its own key. `name` is its common name.
    pub fn new(name: &str) -> TestCa {
        let key = KeyPair::generate().expect("generating a key");
        let mut params = CertificateParams::new(Vec::<String>::new()).expect("no names to reject");
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        params.distinguished_name.push(DnType::CommonName, name);
        let pem = params.self_signed(&key).expect("signing the CA").pem();
        TestCa {
            pem,
            issuer: Issuer::new(params, key),
        }
    }

    /// The authority's certificate, as PEM text.
    pub fn pem(&self) -> &str {
        &self.pem
    }

    /// A certificate signed by this authority and its private key, both
    /// as PEM text.
    ///
    /// `names` are the hosts the certificate is valid for. Each is a DNS
    /// name or an IP address, for example `"127.0.0.1"`. The certificate
    /// can be used by a server and by a client.
    pub fn issue_pem(&self, names: &[&str]) -> (String, String) {
        let key = KeyPair::generate().expect("generating a key");
        let names: Vec<String> = names.iter().map(|name| (*name).to_owned()).collect();
        let common_name = names.first().cloned().unwrap_or_default();
        let mut params = CertificateParams::new(names).expect("a usable host name");
        params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        params.extended_key_usages = vec![
            ExtendedKeyUsagePurpose::ServerAuth,
            ExtendedKeyUsagePurpose::ClientAuth,
        ];
        params
            .distinguished_name
            .push(DnType::CommonName, common_name);
        let cert = params
            .signed_by(&key, &self.issuer)
            .expect("signing a certificate");
        (cert.pem(), key.serialize_pem())
    }

    /// The same as [`TestCa::issue_pem`], ready to use.
    pub fn issue(&self, names: &[&str]) -> TlsSettings {
        let (cert, key) = self.issue_pem(names);
        TlsSettings::from_pem(cert, key, &self.pem).expect("a fresh certificate is usable")
    }
}
