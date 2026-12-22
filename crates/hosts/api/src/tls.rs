//! The host's own TLS: its certificate chain and private key, read from PEM files when it starts
//! and offered over TLS 1.2 and 1.3 by rustls on the `ring` provider, the one the database
//! connections already use (ADR 0010).

use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::pki_types::pem::{self, PemObject as _};
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio_rustls::rustls::{self, ServerConfig};

/// Why the certificate or the key is refused. No message carries a byte of the key file, and
/// none chains the PEM reader's error for it, whose text can quote what it could not decode.
#[derive(Debug, thiserror::Error)]
pub enum TlsError {
    #[error("API_TLS_CERTIFICATE_FILE '{path}' could not be read.")]
    CertificateUnread {
        path: String,
        #[source]
        source: std::io::Error,
    },
    #[error("API_TLS_CERTIFICATE_FILE '{path}' does not read as PEM certificates.")]
    CertificateNotPem {
        path: String,
        #[source]
        source: pem::Error,
    },
    #[error("API_TLS_CERTIFICATE_FILE '{path}' holds no certificate.")]
    NoCertificate { path: String },
    #[error("API_TLS_PRIVATE_KEY_FILE '{path}' could not be read.")]
    KeyUnread {
        path: String,
        #[source]
        source: std::io::Error,
    },
    #[error("API_TLS_PRIVATE_KEY_FILE '{path}' holds no private key in PEM.")]
    NoPrivateKey { path: String },
    #[error("The certificate and the private key are refused together.")]
    Refused(#[source] rustls::Error),
}

/// The files the host's TLS is read from, and what was read from them.
#[derive(Clone)]
pub(crate) struct Tls {
    certificate_file: PathBuf,
    acceptor: TlsAcceptor,
}

impl Tls {
    /// Reads the chain and the key and checks that they belong together. The first certificate
    /// in the file is the host's own, as rustls and Kestrel both read a chain.
    pub(crate) fn read(certificate_file: &Path, private_key_file: &Path) -> Result<Self, TlsError> {
        let chain = certificates(certificate_file)?;
        let key = private_key(private_key_file)?;
        let mut config = ServerConfig::builder_with_provider(Arc::new(provider()))
            .with_safe_default_protocol_versions()
            .map_err(TlsError::Refused)?
            .with_no_client_auth()
            .with_single_cert(chain, key)
            .map_err(TlsError::Refused)?;
        // The host speaks HTTP/1.1 alone, so it says so to a client that offers more.
        config.alpn_protocols = vec![b"http/1.1".to_vec()];
        Ok(Self {
            certificate_file: certificate_file.to_owned(),
            acceptor: TlsAcceptor::from(Arc::new(config)),
        })
    }

    pub(crate) fn acceptor(&self) -> &TlsAcceptor {
        &self.acceptor
    }
}

/// The `ring` provider, which the database connections already use. rustls deprecated it in
/// 0.23.48 because it offers no post-quantum key exchange, so a handshake agrees an X25519 or
/// P-256 key. The provider that has one, aws-lc-rs, is a C library built from source, kept out of
/// the build as ADR 0009 keeps it out of the database connections (ADR 0010).
#[allow(
    deprecated,
    reason = "ring is the build's one TLS provider; ADR 0010 records the key exchange it lacks"
)]
fn provider() -> rustls::crypto::CryptoProvider {
    rustls::crypto::ring::default_provider()
}

/// The certificate's file, never the key's contents.
impl fmt::Debug for Tls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Tls")
            .field("certificate_file", &self.certificate_file)
            .finish_non_exhaustive()
    }
}

fn certificates(file: &Path) -> Result<Vec<CertificateDer<'static>>, TlsError> {
    let path = file.display().to_string();
    let text = std::fs::read(file).map_err(|source| TlsError::CertificateUnread {
        path: path.clone(),
        source,
    })?;
    let chain = CertificateDer::pem_slice_iter(&text)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|source| TlsError::CertificateNotPem {
            path: path.clone(),
            source,
        })?;
    if chain.is_empty() {
        return Err(TlsError::NoCertificate { path });
    }
    Ok(chain)
}

/// The key in PKCS #8, PKCS #1 or SEC 1, whichever the file holds first.
fn private_key(file: &Path) -> Result<PrivateKeyDer<'static>, TlsError> {
    let path = file.display().to_string();
    let text = std::fs::read(file).map_err(|source| TlsError::KeyUnread {
        path: path.clone(),
        source,
    })?;
    PrivateKeyDer::from_pem_slice(&text).map_err(|_| TlsError::NoPrivateKey { path })
}

/// Certificates for the unit tests, issued to `localhost` and written to files that are removed
/// when the test is done with them.
#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]
pub(crate) mod testing {
    use std::path::PathBuf;
    use std::sync::Arc;

    use rcgen::{CertifiedKey, KeyPair, generate_simple_self_signed};
    use tokio_rustls::rustls;

    /// A directory of its own under the system's temporary one, removed when dropped.
    pub(crate) struct Scratch(pub(crate) PathBuf);

    impl Scratch {
        pub(crate) fn new() -> Self {
            let directory = std::env::temp_dir().join(format!("api-tls-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir(&directory).unwrap();
            Self(directory)
        }

        pub(crate) fn file(&self, name: &str, contents: &[u8]) -> PathBuf {
            let path = self.0.join(name);
            std::fs::write(&path, contents).unwrap();
            path
        }

        /// A self-signed certificate for `localhost` and its key, each in a file of its own.
        pub(crate) fn issued(&self) -> (CertifiedKey<KeyPair>, PathBuf, PathBuf) {
            let issued = certified();
            let certificate = self.file("host.crt", issued.cert.pem().as_bytes());
            let key = self.file("host.key", issued.signing_key.serialize_pem().as_bytes());
            (issued, certificate, key)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            std::fs::remove_dir_all(&self.0).unwrap_or_default();
        }
    }

    pub(crate) fn certified() -> CertifiedKey<KeyPair> {
        generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap()
    }

    /// A client that trusts `issued` alone and offers HTTP/2 before HTTP/1.1, as a browser does.
    pub(crate) fn client_trusting(issued: &CertifiedKey<KeyPair>) -> tokio_rustls::TlsConnector {
        let mut roots = rustls::RootCertStore::empty();
        roots.add(issued.cert.der().clone()).unwrap();
        let mut config = rustls::ClientConfig::builder_with_provider(Arc::new(super::provider()))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        tokio_rustls::TlsConnector::from(Arc::new(config))
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]
mod tests {
    use super::testing::{Scratch, certified};
    use super::*;

    fn refusal(error: &TlsError) -> String {
        kernel::error_chain(error).to_string()
    }

    #[test]
    fn a_certificate_and_its_key_are_read() {
        let scratch = Scratch::new();
        let issued = certified();
        let certificate = scratch.file("host.crt", issued.cert.pem().as_bytes());
        let key = scratch.file("host.key", issued.signing_key.serialize_pem().as_bytes());

        let tls = Tls::read(&certificate, &key).unwrap();

        assert_eq!(
            format!("{tls:?}"),
            format!("Tls {{ certificate_file: {certificate:?}, .. }}")
        );
    }

    #[test]
    fn a_file_that_cannot_be_read_is_named() {
        let scratch = Scratch::new();
        let issued = certified();
        let certificate = scratch.file("host.crt", issued.cert.pem().as_bytes());
        let key = scratch.file("host.key", issued.signing_key.serialize_pem().as_bytes());
        let missing = scratch.0.join("missing.pem");

        let error = Tls::read(&missing, &key).unwrap_err();
        assert!(
            refusal(&error).starts_with(&format!(
                "API_TLS_CERTIFICATE_FILE '{}' could not be read.",
                missing.display()
            )),
            "{}",
            refusal(&error)
        );
        let error = Tls::read(&certificate, &missing).unwrap_err();
        assert!(
            refusal(&error).starts_with(&format!(
                "API_TLS_PRIVATE_KEY_FILE '{}' could not be read.",
                missing.display()
            )),
            "{}",
            refusal(&error)
        );
    }

    #[test]
    fn a_file_without_what_it_should_hold_is_refused() {
        let scratch = Scratch::new();
        let issued = certified();
        let certificate = scratch.file("host.crt", issued.cert.pem().as_bytes());
        let key = scratch.file("host.key", issued.signing_key.serialize_pem().as_bytes());
        let empty = scratch.file("empty.pem", b"");

        let error = Tls::read(&empty, &key).unwrap_err();
        assert!(
            matches!(error, TlsError::NoCertificate { .. }),
            "{}",
            refusal(&error)
        );
        // A key where the certificate belongs holds no certificate either.
        let error = Tls::read(&key, &key).unwrap_err();
        assert!(
            matches!(error, TlsError::NoCertificate { .. }),
            "{}",
            refusal(&error)
        );
        let error = Tls::read(&certificate, &certificate).unwrap_err();
        assert!(
            matches!(error, TlsError::NoPrivateKey { .. }),
            "{}",
            refusal(&error)
        );
    }

    #[test]
    fn a_key_that_does_not_read_is_refused_without_its_contents() {
        let scratch = Scratch::new();
        let issued = certified();
        let certificate = scratch.file("host.crt", issued.cert.pem().as_bytes());
        let key = scratch.file(
            "host.key",
            b"-----BEGIN PRIVATE KEY-----\nc2VjcmV0LWtleS1tYXRlcmlhbA*=\n-----END PRIVATE KEY-----\n",
        );

        let error = Tls::read(&certificate, &key).unwrap_err();

        assert!(
            matches!(error, TlsError::NoPrivateKey { .. }),
            "{}",
            refusal(&error)
        );
        assert!(!refusal(&error).contains("c2VjcmV0"), "{}", refusal(&error));
    }

    #[test]
    fn a_key_that_belongs_to_another_certificate_is_refused() {
        let scratch = Scratch::new();
        let certificate = scratch.file("host.crt", certified().cert.pem().as_bytes());
        let key = scratch.file(
            "other.key",
            certified().signing_key.serialize_pem().as_bytes(),
        );

        let error = Tls::read(&certificate, &key).unwrap_err();

        assert!(matches!(error, TlsError::Refused(_)), "{}", refusal(&error));
    }
}
