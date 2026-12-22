//! The API host's settings: the database every host reads, the secret the Web host signs
//! identities with, and where to listen and whether over TLS. Each is refused at startup, before
//! anything listens or connects.

use std::fmt;
use std::net::SocketAddr;
use std::path::Path;

use hosting::{DatabaseConfig, require_unicode};

use crate::identity::SigningKey;
use crate::tls::{Tls, TlsError};

/// The secret the Web host signs each forwarded identity with, as C# names it.
pub const FORWARDED_IDENTITY_SIGNING_SECRET: &str = "FORWARDED_IDENTITY_SIGNING_SECRET";

/// Where the host listens, as a URL whose scheme says whether it speaks TLS there:
/// `https://0.0.0.0:8443`, or `http://0.0.0.0:8080` for a host behind a proxy that ends TLS. The
/// scheme has no default, so a host speaks plain HTTP only where someone wrote `http`.
pub const API_LISTEN_URL: &str = "API_LISTEN_URL";

/// The PEM file holding the host's certificate chain, its own certificate first. Read when the
/// listen URL is `https`, and refused when it is `http`.
pub const API_TLS_CERTIFICATE_FILE: &str = "API_TLS_CERTIFICATE_FILE";

/// The PEM file holding the private key of the host's certificate. Read when the listen URL is
/// `https`, and refused when it is `http`.
pub const API_TLS_PRIVATE_KEY_FILE: &str = "API_TLS_PRIVATE_KEY_FILE";

/// A setting the host refuses. None repeats the secret or a connection string.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error(transparent)]
    Database(#[from] hosting::ConfigError),
    #[error("FORWARDED_IDENTITY_SIGNING_SECRET is not set.")]
    SecretNotSet,
    #[error("FORWARDED_IDENTITY_SIGNING_SECRET must be at least 32 characters.")]
    SecretTooShort,
    /// HMAC takes a key of any length, so no secret is refused here; the error is still named.
    #[error("FORWARDED_IDENTITY_SIGNING_SECRET is refused as an HMAC-SHA256 key.")]
    SigningKeyRefused,
    #[error("API_LISTEN_URL is not set.")]
    ListenUrlNotSet,
    #[error(
        "API_LISTEN_URL '{0}' is not an http or https URL of an address and a port, such as \
         https://0.0.0.0:8443."
    )]
    NotAListenUrl(String),
    #[error("{0} is not set, and API_LISTEN_URL asks for https.")]
    TlsFileNotSet(&'static str),
    #[error("{0} is set, and API_LISTEN_URL asks for plain http.")]
    TlsFileWithoutTls(&'static str),
    #[error(transparent)]
    Tls(#[from] TlsError),
}

/// Where the host listens, and the TLS it speaks there when it does.
#[derive(Clone, Debug)]
pub(crate) struct Listening {
    pub(crate) address: SocketAddr,
    pub(crate) tls: Option<Tls>,
}

/// The API host's settings, read and checked.
#[derive(Clone)]
pub struct Config {
    database: DatabaseConfig,
    signing_key: SigningKey,
    listening: Listening,
}

impl Config {
    /// The keys [`Config::read`] reads.
    pub const KEYS: [&'static str; 9] = [
        DatabaseConfig::KEYS[0],
        DatabaseConfig::KEYS[1],
        DatabaseConfig::KEYS[2],
        DatabaseConfig::KEYS[3],
        DatabaseConfig::KEYS[4],
        FORWARDED_IDENTITY_SIGNING_SECRET,
        API_LISTEN_URL,
        API_TLS_CERTIFICATE_FILE,
        API_TLS_PRIVATE_KEY_FILE,
    ];

    /// Reads the process environment. A value that is set but not Unicode is refused as such.
    pub fn from_env() -> Result<Self, ConfigError> {
        require_unicode(&Self::KEYS)?;
        Self::read(|key| std::env::var(key).ok())
    }

    /// Reads each key through `var`, which answers its value, or `None` when it is unset. With
    /// `https`, the certificate and the key are read from their files here, so a host whose TLS
    /// cannot start is refused before it listens.
    pub fn read(var: impl Fn(&str) -> Option<String>) -> Result<Self, ConfigError> {
        let database = DatabaseConfig::read(&var)?;
        let signing_key =
            SigningKey::from_secret(var(FORWARDED_IDENTITY_SIGNING_SECRET).as_deref())?;
        let listening = listening(&var)?;
        Ok(Self {
            database,
            signing_key,
            listening,
        })
    }

    pub fn database(&self) -> &DatabaseConfig {
        &self.database
    }

    pub fn signing_key(&self) -> &SigningKey {
        &self.signing_key
    }

    /// The address the host binds, whichever scheme it speaks there.
    pub fn listen_address(&self) -> SocketAddr {
        self.listening.address
    }

    /// Whether the host speaks TLS where it listens.
    pub fn serves_tls(&self) -> bool {
        self.listening.tls.is_some()
    }

    pub(crate) fn listening(&self) -> &Listening {
        &self.listening
    }
}

fn listening(var: &impl Fn(&str) -> Option<String>) -> Result<Listening, ConfigError> {
    let url = var(API_LISTEN_URL).ok_or(ConfigError::ListenUrlNotSet)?;
    let (secure, address) = listen_url(&url).ok_or(ConfigError::NotAListenUrl(url))?;
    let certificate = var(API_TLS_CERTIFICATE_FILE);
    let private_key = var(API_TLS_PRIVATE_KEY_FILE);
    if !secure {
        return match (certificate, private_key) {
            (None, None) => Ok(Listening { address, tls: None }),
            (Some(_), _) => Err(ConfigError::TlsFileWithoutTls(API_TLS_CERTIFICATE_FILE)),
            (None, Some(_)) => Err(ConfigError::TlsFileWithoutTls(API_TLS_PRIVATE_KEY_FILE)),
        };
    }
    let certificate = certificate.ok_or(ConfigError::TlsFileNotSet(API_TLS_CERTIFICATE_FILE))?;
    let private_key = private_key.ok_or(ConfigError::TlsFileNotSet(API_TLS_PRIVATE_KEY_FILE))?;
    let tls = Tls::read(Path::new(&certificate), Path::new(&private_key))?;
    Ok(Listening {
        address,
        tls: Some(tls),
    })
}

/// Whether a listen URL asks for TLS, and the address it names. The scheme is read without
/// regard to case, as URLs read it; what follows it is an IP address and a port, an IPv6 address
/// in brackets, with nothing after it but an optional slash.
fn listen_url(url: &str) -> Option<(bool, SocketAddr)> {
    let (scheme, rest) = url.split_once("://")?;
    let secure = if scheme.eq_ignore_ascii_case("https") {
        true
    } else if scheme.eq_ignore_ascii_case("http") {
        false
    } else {
        return None;
    };
    let authority = rest.strip_suffix('/').unwrap_or(rest);
    authority.parse().ok().map(|address| (secure, address))
}

/// Never the secret or the password: a configuration gets logged.
impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("database", &self.database)
            .field("listening", &self.listening)
            .finish_non_exhaustive()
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
    use std::collections::HashMap;

    use super::*;
    use crate::tls::testing::Scratch;

    fn listening_with(settings: &[(&str, &str)]) -> Result<Listening, ConfigError> {
        let settings: HashMap<String, String> = settings
            .iter()
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
            .collect();
        listening(&|key: &str| settings.get(key).cloned())
    }

    fn text(path: &Path) -> &str {
        path.to_str().unwrap()
    }

    #[test]
    fn a_listen_url_names_its_scheme_and_an_address_and_a_port() {
        let address = |text: &str| text.parse::<SocketAddr>().unwrap();

        assert_eq!(
            listen_url("https://0.0.0.0:8443"),
            Some((true, address("0.0.0.0:8443")))
        );
        assert_eq!(
            listen_url("http://127.0.0.1:8080/"),
            Some((false, address("127.0.0.1:8080")))
        );
        assert_eq!(
            listen_url("HTTPS://[::1]:443"),
            Some((true, address("[::1]:443")))
        );
        for refused in [
            "0.0.0.0:8080",
            "tcp://0.0.0.0:8080",
            "https://localhost:8443",
            "https://0.0.0.0",
            "https://0.0.0.0:8443/api",
            "https://0.0.0.0:8443?tls=1",
            "https://:8443",
            "https:/0.0.0.0:8443",
            "",
        ] {
            assert_eq!(listen_url(refused), None, "{refused}");
        }
    }

    #[test]
    fn plain_http_reads_no_certificate_and_refuses_one_it_is_given() {
        let listening = listening_with(&[(API_LISTEN_URL, "http://127.0.0.1:8080")]).unwrap();
        assert_eq!(listening.address, "127.0.0.1:8080".parse().unwrap());
        assert!(listening.tls.is_none());

        for key in [API_TLS_CERTIFICATE_FILE, API_TLS_PRIVATE_KEY_FILE] {
            let error = listening_with(&[
                (API_LISTEN_URL, "http://127.0.0.1:8080"),
                (key, "/etc/api/host.pem"),
            ])
            .unwrap_err();
            assert_eq!(
                error.to_string(),
                format!("{key} is set, and API_LISTEN_URL asks for plain http.")
            );
        }
    }

    #[test]
    fn https_reads_the_certificate_and_the_key_named() {
        let scratch = Scratch::new();
        let (_, certificate, key) = scratch.issued();

        let listening = listening_with(&[
            (API_LISTEN_URL, "https://127.0.0.1:8443"),
            (API_TLS_CERTIFICATE_FILE, text(&certificate)),
            (API_TLS_PRIVATE_KEY_FILE, text(&key)),
        ])
        .unwrap();

        assert_eq!(listening.address, "127.0.0.1:8443".parse().unwrap());
        assert!(listening.tls.is_some());
    }

    #[test]
    fn https_without_a_certificate_or_a_key_is_refused() {
        let scratch = Scratch::new();
        let (_, certificate, key) = scratch.issued();

        let error = listening_with(&[
            (API_LISTEN_URL, "https://127.0.0.1:8443"),
            (API_TLS_PRIVATE_KEY_FILE, text(&key)),
        ])
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "API_TLS_CERTIFICATE_FILE is not set, and API_LISTEN_URL asks for https."
        );
        let error = listening_with(&[
            (API_LISTEN_URL, "https://127.0.0.1:8443"),
            (API_TLS_CERTIFICATE_FILE, text(&certificate)),
        ])
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "API_TLS_PRIVATE_KEY_FILE is not set, and API_LISTEN_URL asks for https."
        );
    }

    #[test]
    fn a_listen_url_that_is_missing_or_does_not_read_is_refused() {
        let error = listening_with(&[]).unwrap_err();
        assert_eq!(error.to_string(), "API_LISTEN_URL is not set.");

        let error = listening_with(&[(API_LISTEN_URL, "0.0.0.0:8080")]).unwrap_err();
        assert_eq!(
            error.to_string(),
            "API_LISTEN_URL '0.0.0.0:8080' is not an http or https URL of an address and a \
             port, such as https://0.0.0.0:8443."
        );
    }
}
