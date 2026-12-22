//! The KurrentDB node or cluster a host connects to, read from the connection string the C# hosts
//! read (ADR 0015).
//!
//! The Rust client parses connection strings too, but it ignores an option it does not know,
//! ignores a keep-alive under ten seconds, percent-encodes a password and never decodes it, and
//! repeats the whole string in an error. This reader follows the C# client's grammar, honors every
//! option it accepts, and refuses the rest by name before anything connects. What it hands the
//! Rust client is a string of its own, with every default written out and no credentials in it.

use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

use kurrentdb::{ClientSettings, Credentials};
use tokio_rustls::rustls::pki_types::pem::PemObject as _;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};

/// KurrentDB's port when a connection string names none.
const DEFAULT_PORT: u16 = 2113;

/// The least keep-alive the Rust client honors.
const LEAST_KEEP_ALIVE_MS: u64 = 10_000;

/// What `-1`, never, becomes. The Rust client turns `-1` into the longest `Duration` there is,
/// which its HTTP and gRPC layers panic on.
const A_YEAR_MS: u64 = 365 * 24 * 60 * 60 * 1000;

/// Where and how a host signs in to KurrentDB. It never shows its password: neither its `Debug`
/// form nor an error made from it carries one.
#[derive(Clone)]
pub struct KurrentSettings {
    hosts: Vec<(String, u16)>,
    tls: bool,
    user: Option<(String, String)>,
    append_deadline: Option<Duration>,
    certificates: CertificateFiles,
    client: ClientSettings,
}

/// A connection string this edition refuses. None of the messages repeats a value, which may be a
/// password, and an option is named only when the C# client knows it.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum SettingsError {
    #[error(
        "the KurrentDB connection string has no scheme among esdb, kdb, kurrent and kurrentdb, \
         each with or without +discover"
    )]
    Scheme,
    #[error(
        "the KurrentDB connection string's credentials are not a user and a password with one colon between them"
    )]
    Credentials,
    #[error("the KurrentDB connection string names a host that is not host or host:port")]
    Host,
    #[error("the KurrentDB connection string discovers a cluster through more than one DNS name")]
    SeveralDiscoveryNames,
    #[error("the KurrentDB connection string has a path")]
    Path,
    #[error("the KurrentDB connection string holds an option that is not name=value")]
    Option,
    #[error("the KurrentDB connection string sets an option the KurrentDB client does not know")]
    Unknown,
    #[error("the KurrentDB connection string sets {0} twice")]
    Repeated(&'static str),
    #[error("the KurrentDB connection string's {option} is not {expected}")]
    Invalid {
        option: &'static str,
        expected: &'static str,
    },
    #[error(
        "the KurrentDB connection string sets one of userCertFile and userKeyFile without the other"
    )]
    HalfAUserCertificate,
    #[error("the file {0} names does not read as PEM")]
    Certificate(&'static str),
}

/// The PEM files the client reads each time it connects.
#[derive(Clone, Default)]
struct CertificateFiles {
    authority: Option<String>,
    user: Option<(String, String)>,
}

impl KurrentSettings {
    /// Reads a connection string as the C# client reads it:
    /// `scheme://[user:password@]host[:port][,host[:port]...][/][?name=value&...]`. An option's
    /// name matches in any case. The credentials and every value are taken as they stand: a `%40`
    /// in a password is those three characters, as it is to C#.
    pub fn parse(connection_string: &str) -> Result<Self, SettingsError> {
        let (scheme, rest) = connection_string
            .split_once("://")
            .ok_or(SettingsError::Scheme)?;
        let discover = discovers(scheme)?;
        let (user, rest) = match rest.split_once('@') {
            Some((user, rest)) => (Some(credentials(user)?), rest),
            None => (None, rest),
        };
        let (address, options) = match rest.split_once('?') {
            Some((address, options)) => (address, Options::parse(options)?),
            None => (rest, Options::default()),
        };
        let address = match address.split_once('/') {
            Some((address, "")) => address,
            Some(_) => return Err(SettingsError::Path),
            None => address,
        };
        let hosts = address
            .split(',')
            .map(host)
            .collect::<Result<Vec<_>, _>>()?;
        if discover && hosts.len() > 1 {
            return Err(SettingsError::SeveralDiscoveryNames);
        }
        Self::from_options(discover, hosts, user, &options)
    }

    fn from_options(
        discover: bool,
        hosts: Vec<(String, u16)>,
        user: Option<(String, String)>,
        options: &Options,
    ) -> Result<Self, SettingsError> {
        let tls = options.boolean(Name::Tls)?.unwrap_or(true);
        let verify = options.boolean(Name::TlsVerifyCert)?.unwrap_or(true);
        // C#'s adapter reads a conflict from the exception this turns off, so with it off a C#
        // host would take a refused append for a stored one.
        if options.boolean(Name::ThrowOnAppendFailure)? == Some(false) {
            return Err(Name::ThrowOnAppendFailure.is_not("true"));
        }
        let attempts = options.whole(Name::MaxDiscoverAttempts, 1)?.unwrap_or(10);
        let interval = options.whole(Name::DiscoveryInterval, 0)?.unwrap_or(100);
        let gossip = options.whole(Name::GossipTimeout, 1)?.unwrap_or(5_000);
        let preference = options.preference()?;
        let keep_alive = options.keep_alive(Name::KeepAliveInterval)?;
        let keep_alive_timeout = options.keep_alive(Name::KeepAliveTimeout)?;
        let deadline = options.deadline()?;
        let certificates = options.certificates()?;
        certificates.check()?;

        let scheme = if discover {
            "kurrentdb+discover"
        } else {
            "kurrentdb"
        };
        let addresses = hosts
            .iter()
            .map(|(host, port)| format!("{host}:{port}"))
            .collect::<Vec<_>>()
            .join(",");
        let mut text = format!(
            "{scheme}://{addresses}?tls={tls}&tlsVerifyCert={verify}\
             &maxDiscoverAttempts={attempts}&discoveryInterval={interval}&gossipTimeout={gossip}\
             &nodePreference={preference}&keepAliveInterval={keep_alive}\
             &keepAliveTimeout={keep_alive_timeout}&defaultDeadline={}",
            deadline.unwrap_or(A_YEAR_MS),
        );
        let (certificate, key) = certificates.user.clone().unzip();
        for (option, value) in [
            ("connectionName", options.connection_name()?),
            ("tlsCaFile", certificates.authority.clone()),
            ("userCertFile", certificate),
            ("userKeyFile", key),
        ] {
            if let Some(value) = value {
                text.push_str(&format!("&{option}={}", percent_encoded(&value)));
            }
        }

        Ok(Self {
            client: text.parse().map_err(|_| SettingsError::Host)?,
            hosts,
            tls,
            user,
            append_deadline: deadline.map(Duration::from_millis),
            certificates,
        })
    }

    /// Every host named, with its port.
    pub fn hosts(&self) -> &[(String, u16)] {
        &self.hosts
    }

    /// Whether the client picks one node among several.
    pub(crate) fn is_cluster(&self) -> bool {
        self.hosts.len() > 1 || self.client.is_dns_discovery_enabled()
    }

    /// How long an append may take. `None` waits as long as it takes, as `defaultDeadline=-1`
    /// does. C# puts no deadline on a read, and neither does this edition.
    pub(crate) fn append_deadline(&self) -> Option<Duration> {
        self.append_deadline
    }

    pub(crate) fn credentials(&self) -> Option<Credentials> {
        self.user
            .clone()
            .map(|(user, password)| Credentials::new(user, password))
    }

    pub(crate) fn client(&self) -> &ClientSettings {
        &self.client
    }

    /// Reads the certificate files again. The Rust client reads them each time it connects and
    /// panics on a certificate authority that is not PEM.
    pub(crate) fn check_certificates(&self) -> Result<(), SettingsError> {
        self.certificates.check()
    }
}

/// Never the password: settings get logged.
impl fmt::Debug for KurrentSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KurrentSettings")
            .field("hosts", &self.hosts)
            .field("tls", &self.tls)
            .field("user", &self.user.as_ref().map(|(user, _)| user))
            .finish_non_exhaustive()
    }
}

impl CertificateFiles {
    fn check(&self) -> Result<(), SettingsError> {
        if let Some(authority) = &self.authority {
            certificates_in(authority).ok_or(SettingsError::Certificate("tlsCaFile"))?;
        }
        if let Some((certificate, key)) = &self.user {
            certificates_in(certificate).ok_or(SettingsError::Certificate("userCertFile"))?;
            PrivateKeyDer::from_pem_file(key)
                .map_err(|_| SettingsError::Certificate("userKeyFile"))?;
        }
        Ok(())
    }
}

/// The certificates in a PEM file, or `None` when it cannot be read or holds none.
fn certificates_in(path: &str) -> Option<Vec<CertificateDer<'static>>> {
    CertificateDer::pem_file_iter(path)
        .ok()?
        .collect::<Result<Vec<_>, _>>()
        .ok()
        .filter(|certificates| !certificates.is_empty())
}

/// Whether the scheme asks for DNS discovery.
fn discovers(scheme: &str) -> Result<bool, SettingsError> {
    let scheme = scheme.to_ascii_lowercase();
    let (name, discover) = match scheme.strip_suffix("+discover") {
        Some(name) => (name, true),
        None => (scheme.as_str(), false),
    };
    if !["esdb", "kdb", "kurrent", "kurrentdb"].contains(&name) {
        return Err(SettingsError::Scheme);
    }
    Ok(discover)
}

fn credentials(text: &str) -> Result<(String, String), SettingsError> {
    match text.split_once(':') {
        Some((user, password)) if !password.contains(':') => {
            Ok((user.to_owned(), password.to_owned()))
        }
        _ => Err(SettingsError::Credentials),
    }
}

/// One `host` or `host:port`. A name outside the letters, digits, `.`, `-` and `_` a URI's host
/// holds would panic the Rust client, and the C# client refuses an IPv6 address too.
fn host(text: &str) -> Result<(String, u16), SettingsError> {
    let (host, port) = match text.split_once(':') {
        Some((host, port)) => (
            host,
            port.parse::<u16>()
                .ok()
                .filter(|&port| port > 0)
                .ok_or(SettingsError::Host)?,
        ),
        None => (text, DEFAULT_PORT),
    };
    let named = |byte: u8| byte.is_ascii_alphanumeric() || b".-_".contains(&byte);
    // One dot may end a full name; a label anywhere else holds something.
    let mut labels = host.strip_suffix('.').unwrap_or(host).split('.');
    if labels.any(str::is_empty) || !host.bytes().all(named) {
        return Err(SettingsError::Host);
    }
    Ok((host.to_owned(), port))
}

/// Percent-encodes everything a query value could be misread by.
fn percent_encoded(value: &str) -> String {
    value
        .bytes()
        .map(|byte| {
            if byte.is_ascii_alphanumeric() || b"-._~/".contains(&byte) {
                char::from(byte).to_string()
            } else {
                format!("%{byte:02X}")
            }
        })
        .collect()
}

/// The options the C# client knows.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Name {
    MaxDiscoverAttempts,
    DiscoveryInterval,
    GossipTimeout,
    NodePreference,
    Tls,
    TlsVerifyCert,
    TlsCaFile,
    DefaultDeadline,
    ThrowOnAppendFailure,
    KeepAliveInterval,
    KeepAliveTimeout,
    /// `connectionName`: what the server calls this client.
    Label,
    UserCertFile,
    UserKeyFile,
}

impl Name {
    const ALL: [Self; 14] = [
        Self::MaxDiscoverAttempts,
        Self::DiscoveryInterval,
        Self::GossipTimeout,
        Self::NodePreference,
        Self::Tls,
        Self::TlsVerifyCert,
        Self::TlsCaFile,
        Self::DefaultDeadline,
        Self::ThrowOnAppendFailure,
        Self::KeepAliveInterval,
        Self::KeepAliveTimeout,
        Self::Label,
        Self::UserCertFile,
        Self::UserKeyFile,
    ];

    fn as_str(self) -> &'static str {
        match self {
            Self::MaxDiscoverAttempts => "maxDiscoverAttempts",
            Self::DiscoveryInterval => "discoveryInterval",
            Self::GossipTimeout => "gossipTimeout",
            Self::NodePreference => "nodePreference",
            Self::Tls => "tls",
            Self::TlsVerifyCert => "tlsVerifyCert",
            Self::TlsCaFile => "tlsCaFile",
            Self::DefaultDeadline => "defaultDeadline",
            Self::ThrowOnAppendFailure => "throwOnAppendFailure",
            Self::KeepAliveInterval => "keepAliveInterval",
            Self::KeepAliveTimeout => "keepAliveTimeout",
            Self::Label => "connectionName",
            Self::UserCertFile => "userCertFile",
            Self::UserKeyFile => "userKeyFile",
        }
    }

    fn is_not(self, expected: &'static str) -> SettingsError {
        SettingsError::Invalid {
            option: self.as_str(),
            expected,
        }
    }
}

/// The options a connection string sets, each at most once.
#[derive(Default)]
struct Options(BTreeMap<Name, String>);

impl Options {
    fn parse(text: &str) -> Result<Self, SettingsError> {
        let mut options = BTreeMap::new();
        for pair in text.split('&') {
            let (name, value) = pair
                .split_once('=')
                .filter(|(_, value)| !value.contains('='))
                .ok_or(SettingsError::Option)?;
            let name = Name::ALL
                .into_iter()
                .find(|known| known.as_str().eq_ignore_ascii_case(name))
                .ok_or(SettingsError::Unknown)?;
            if options.insert(name, value.to_owned()).is_some() {
                return Err(SettingsError::Repeated(name.as_str()));
            }
        }
        Ok(Self(options))
    }

    fn text(&self, name: Name) -> Option<&str> {
        self.0.get(&name).map(String::as_str)
    }

    fn boolean(&self, name: Name) -> Result<Option<bool>, SettingsError> {
        self.text(name)
            .map(|text| match text.trim() {
                text if text.eq_ignore_ascii_case("true") => Ok(true),
                text if text.eq_ignore_ascii_case("false") => Ok(false),
                _ => Err(name.is_not("true or false")),
            })
            .transpose()
    }

    /// A whole number no less than `least` and no more than C#'s `int` holds.
    fn whole(&self, name: Name, least: u32) -> Result<Option<u64>, SettingsError> {
        self.text(name)
            .map(|text| {
                text.trim()
                    .parse::<i32>()
                    .ok()
                    .and_then(|value| u32::try_from(value).ok())
                    .filter(|&value| value >= least)
                    .map(u64::from)
                    .ok_or(name.is_not(if least == 0 {
                        "a whole number"
                    } else {
                        "a whole number above zero"
                    }))
            })
            .transpose()
    }

    /// Milliseconds, or never for `-1`, ten seconds when unset.
    fn keep_alive(&self, name: Name) -> Result<u64, SettingsError> {
        if self.text(name).is_some_and(|text| text.trim() == "-1") {
            return Ok(A_YEAR_MS);
        }
        let expected = "-1 or a number of milliseconds from 10000, the least this edition honors";
        match self.whole(name, 0) {
            Ok(None) => Ok(LEAST_KEEP_ALIVE_MS),
            Ok(Some(value)) if value >= LEAST_KEEP_ALIVE_MS => Ok(value),
            Ok(Some(_)) | Err(_) => Err(name.is_not(expected)),
        }
    }

    /// Milliseconds an append may take, ten seconds when unset and `None` for `-1`.
    fn deadline(&self) -> Result<Option<u64>, SettingsError> {
        let name = Name::DefaultDeadline;
        if self.text(name).is_some_and(|text| text.trim() == "-1") {
            return Ok(None);
        }
        self.whole(name, 1)
            .map(|value| Some(value.unwrap_or(10_000)))
            .map_err(|_| name.is_not("-1 or a number of milliseconds above zero"))
    }

    fn preference(&self) -> Result<&'static str, SettingsError> {
        let name = Name::NodePreference;
        let Some(text) = self.text(name) else {
            return Ok("leader");
        };
        ["leader", "follower", "random", "readOnlyReplica"]
            .into_iter()
            .find(|known| known.eq_ignore_ascii_case(text))
            .ok_or(name.is_not("leader, follower, random or readOnlyReplica"))
    }

    /// The name goes to the server in an HTTP header, which holds printable ASCII alone.
    fn connection_name(&self) -> Result<Option<String>, SettingsError> {
        let name = Name::Label;
        self.text(name)
            .map(|text| {
                if text.bytes().all(|byte| (b' '..=b'~').contains(&byte)) {
                    Ok(text.to_owned())
                } else {
                    Err(name.is_not("printable ASCII"))
                }
            })
            .transpose()
    }

    fn certificates(&self) -> Result<CertificateFiles, SettingsError> {
        let file = |name| self.text(name).map(str::to_owned);
        let user = match (file(Name::UserCertFile), file(Name::UserKeyFile)) {
            (Some(certificate), Some(key)) => Some((certificate, key)),
            (None, None) => None,
            _ => return Err(SettingsError::HalfAUserCertificate),
        };
        Ok(CertificateFiles {
            authority: file(Name::TlsCaFile),
            user,
        })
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
    use std::path::PathBuf;

    use kurrentdb::NodePreference;

    use super::*;

    fn parsed(text: &str) -> KurrentSettings {
        KurrentSettings::parse(text).unwrap_or_else(|error| panic!("{text}: {error}"))
    }

    fn refused(text: &str) -> SettingsError {
        match KurrentSettings::parse(text) {
            Ok(settings) => panic!("{text} was read as {settings:?}"),
            Err(error) => error,
        }
    }

    /// A file in the target directory's temporary folder, removed when it drops.
    struct TempFile(PathBuf);

    impl TempFile {
        fn holding(name: &str, text: &str) -> Self {
            let path = std::env::temp_dir().join(format!("{}-{name}", uuid::Uuid::new_v4()));
            std::fs::write(&path, text).unwrap();
            Self(path)
        }

        fn path(&self) -> &str {
            self.0.to_str().unwrap()
        }
    }

    impl Drop for TempFile {
        fn drop(&mut self) {
            std::fs::remove_file(&self.0).unwrap_or_default();
        }
    }

    #[test]
    fn every_scheme_the_csharp_client_reads_names_one_node_or_a_cluster() {
        for scheme in ["esdb", "kdb", "kurrent", "kurrentdb", "ESDB", "KurrentDB"] {
            let one = parsed(&format!("{scheme}://events.example"));
            assert_eq!(one.hosts(), [("events.example".to_owned(), 2113)]);
            assert!(!one.client().is_dns_discovery_enabled(), "{scheme}");

            let discovered = parsed(&format!("{scheme}+discover://events.example:1"));
            assert_eq!(discovered.hosts(), [("events.example".to_owned(), 1)]);
            assert!(discovered.client().is_dns_discovery_enabled(), "{scheme}");
        }
        for text in ["http://h", "h:2113", "", "://h", " esdb://h", "esdb+x://h"] {
            assert_eq!(refused(text), SettingsError::Scheme, "{text}");
        }
    }

    #[test]
    fn every_host_named_reaches_the_client_with_its_port() {
        let settings = parsed("esdb://a:1,b_2.example,c-3:65535?tls=false");

        let expected = [("a", 1), ("b_2.example", 2113), ("c-3", 65535)];
        let named: Vec<_> = settings
            .hosts()
            .iter()
            .map(|(host, port)| (host.as_str(), *port))
            .collect();
        assert_eq!(named, expected);
        let reached: Vec<_> = settings
            .client()
            .hosts()
            .iter()
            .map(|endpoint| (endpoint.host.as_str(), endpoint.port))
            .collect();
        assert_eq!(
            reached,
            expected.map(|(host, port)| (host, u32::from(port)))
        );
        assert!(!settings.client().is_secure_mode_enabled());
    }

    #[test]
    fn a_host_that_would_not_reach_a_server_is_refused() {
        for address in [
            "",
            ",",
            "a,",
            "h:",
            "h:0",
            "h:65536",
            "h:abc",
            "h:1:2",
            "[::1]:2113",
            "h ",
            "h\u{e9}",
            "a@b",
            ".",
            ".h",
            "h..x",
        ] {
            assert_eq!(
                refused(&format!("esdb://u:p@{address}")),
                SettingsError::Host,
                "{address:?}"
            );
        }
        assert_eq!(
            refused("esdb+discover://a,b"),
            SettingsError::SeveralDiscoveryNames
        );
        assert_eq!(refused("esdb://h/path"), SettingsError::Path);
        assert_eq!(refused("esdb://h/path?tls=false"), SettingsError::Path);
        assert_eq!(parsed("esdb://h/").hosts(), [("h".to_owned(), 2113)]);
        assert_eq!(parsed("esdb://h.x.").hosts(), [("h.x.".to_owned(), 2113)]);
        assert!(!parsed("esdb://h/?tls=false").tls);
    }

    #[test]
    fn credentials_are_taken_as_they_stand() {
        for (text, user, password) in [
            ("admin:changeit", "admin", "changeit"),
            ("admin:p%40ss", "admin", "p%40ss"),
            ("admin:p^s s/?#", "admin", "p^s s/?#"),
            (":pw", "", "pw"),
            ("admin:", "admin", ""),
        ] {
            assert_eq!(
                parsed(&format!("esdb://{text}@h")).user,
                Some((user.to_owned(), password.to_owned())),
                "{text}"
            );
        }
        assert_eq!(parsed("esdb://h").user, None);
        for text in ["admin", "admin:a:b", ""] {
            assert_eq!(
                refused(&format!("esdb://{text}@h")),
                SettingsError::Credentials,
                "{text:?}"
            );
        }
    }

    // The string made for the Rust client holds none, so nothing the client logs or answers can.
    #[test]
    fn the_password_shows_nowhere() {
        let settings = parsed("esdb://admin:hunter2@h?tls=false");
        assert_eq!(settings.client().default_authenticated_user(), &None);
        assert!(!format!("{:?}", settings.client()).contains("hunter2"));
        assert_eq!(
            format!("{settings:?}"),
            "KurrentSettings { hosts: [(\"h\", 2113)], tls: false, user: Some(\"admin\"), .. }"
        );

        for text in [
            "hunter2://h",
            "esdb://hunter2@h",
            "esdb://a:b@hunter2:x",
            "esdb://a:b@h/hunter2",
            "esdb://a:b@h?hunter2",
            "esdb://a:b@h?hunter2=1",
            "esdb://a:b@h?tls=hunter2",
            "esdb://a:b@h?nodePreference=hunter2",
            "esdb://a:b@h?connectionName=hunter2\u{e9}",
            "esdb://a:b@h?tlsCaFile=hunter2",
        ] {
            let error = refused(text);
            assert!(!format!("{error} {error:?}").contains("hunter2"), "{error}");
        }
    }

    #[test]
    fn an_option_left_out_takes_the_csharp_client_s_default() {
        let settings = parsed("esdb://h");
        let client = settings.client();

        assert!(client.is_secure_mode_enabled());
        assert!(client.is_tls_certificate_verification_enabled());
        assert_eq!(client.max_discover_attempts(), 10);
        assert_eq!(client.discovery_interval(), Duration::from_millis(100));
        assert_eq!(client.gossip_timeout(), Duration::from_secs(5));
        assert_eq!(client.node_preference(), NodePreference::Leader);
        assert_eq!(settings.append_deadline(), Some(Duration::from_secs(10)));
        let shown = format!("{client:?}");
        for part in [
            "keep_alive_interval: 10s",
            "keep_alive_timeout: 10s",
            "default_deadline: Some(10s)",
            "connection_name: None",
        ] {
            assert!(shown.contains(part), "{part} in {shown}");
        }
    }

    #[test]
    fn every_option_set_reaches_the_client() {
        let settings = parsed(
            "esdb://h?TLS=False&tlsverifycert=FALSE&MAXDISCOVERATTEMPTS=5&discoveryInterval=0\
             &gossipTimeout=7&nodePreference=READONLYREPLICA&keepAliveInterval=10000\
             &keepAliveTimeout=20000&defaultDeadline=5000&connectionName=my%20app, + one\
             &throwOnAppendFailure=true",
        );
        let client = settings.client();

        assert!(!client.is_secure_mode_enabled());
        assert!(!client.is_tls_certificate_verification_enabled());
        assert_eq!(client.max_discover_attempts(), 5);
        assert_eq!(client.discovery_interval(), Duration::ZERO);
        assert_eq!(client.gossip_timeout(), Duration::from_millis(7));
        assert_eq!(client.node_preference(), NodePreference::ReadOnlyReplica);
        assert_eq!(settings.append_deadline(), Some(Duration::from_secs(5)));
        let shown = format!("{client:?}");
        for part in [
            "keep_alive_interval: 10s",
            "keep_alive_timeout: 20s",
            "default_deadline: Some(5s)",
            // Literal, as C# keeps it.
            "connection_name: Some(\"my%20app, + one\")",
        ] {
            assert!(shown.contains(part), "{part} in {shown}");
        }
    }

    #[test]
    fn never_is_a_year_to_the_client() {
        let settings =
            parsed("esdb://h?keepAliveInterval=-1&keepAliveTimeout=-1&defaultDeadline=-1");

        assert_eq!(settings.append_deadline(), None);
        let shown = format!("{:?}", settings.client());
        for part in [
            "keep_alive_interval: 31536000s",
            "keep_alive_timeout: 31536000s",
            "default_deadline: Some(31536000s)",
        ] {
            assert!(shown.contains(part), "{part} in {shown}");
        }
    }

    #[test]
    fn an_option_this_edition_cannot_honor_is_refused_by_name() {
        for (option, name) in [
            ("tls=0", "tls"),
            ("tls=maybe", "tls"),
            ("tls=", "tls"),
            ("tlsVerifyCert=1", "tlsVerifyCert"),
            ("throwOnAppendFailure=false", "throwOnAppendFailure"),
            ("maxDiscoverAttempts=0", "maxDiscoverAttempts"),
            ("maxDiscoverAttempts=-1", "maxDiscoverAttempts"),
            ("discoveryInterval=-1", "discoveryInterval"),
            ("gossipTimeout=0", "gossipTimeout"),
            ("gossipTimeout=2147483648", "gossipTimeout"),
            ("nodePreference=x", "nodePreference"),
            ("keepAliveInterval=9999", "keepAliveInterval"),
            ("keepAliveInterval=-2", "keepAliveInterval"),
            ("keepAliveTimeout=0", "keepAliveTimeout"),
            ("defaultDeadline=0", "defaultDeadline"),
            ("defaultDeadline=-2", "defaultDeadline"),
            ("connectionName=\u{e9}", "connectionName"),
            ("connectionName=a\nb", "connectionName"),
        ] {
            match refused(&format!("esdb://h?{option}")) {
                SettingsError::Invalid { option, .. } => assert_eq!(option, name),
                other => panic!("{option}: {other}"),
            }
        }
        for options in ["", "tls", "tls=false&", "&tls=false", "connectionName=a=b"] {
            assert_eq!(
                refused(&format!("esdb://h?{options}")),
                SettingsError::Option,
                "{options}"
            );
        }
        assert_eq!(refused("esdb://h?bogus=1"), SettingsError::Unknown);
        assert_eq!(
            refused("esdb://h?tls=false&TLS=true"),
            SettingsError::Repeated("tls")
        );
    }

    // The Rust client reads the file again for each client it makes, and panics on one that no
    // longer holds a certificate.
    #[tokio::test]
    async fn a_certificate_file_that_broke_since_startup_is_an_error_and_not_a_panic() {
        let key = rcgen::KeyPair::generate().unwrap();
        let certificate = rcgen::CertificateParams::new(vec!["h".to_owned()])
            .unwrap()
            .self_signed(&key)
            .unwrap();
        let authority = TempFile::holding("authority.pem", &certificate.pem());
        let settings = parsed(&format!("esdb://h?tlsCaFile={}", authority.path()));

        std::fs::write(
            &authority.0,
            "-----BEGIN CERTIFICATE-----\n!\n-----END CERTIFICATE-----\n",
        )
        .unwrap();

        assert!(matches!(
            crate::KurrentConnection::new(settings),
            Err(crate::KurrentError::Settings(SettingsError::Certificate(
                "tlsCaFile"
            )))
        ));
    }

    #[test]
    fn a_certificate_file_is_read_before_anything_connects() {
        let key = rcgen::KeyPair::generate().unwrap();
        let certificate = rcgen::CertificateParams::new(vec!["h".to_owned()])
            .unwrap()
            .self_signed(&key)
            .unwrap();
        let certificate = TempFile::holding("cert, 1.pem", &certificate.pem());
        let key = TempFile::holding("key.pem", &key.serialize_pem());
        let broken = TempFile::holding(
            "broken.pem",
            "-----BEGIN CERTIFICATE-----\n!\n-----END CERTIFICATE-----\n",
        );
        let (certificate, key, broken) = (certificate.path(), key.path(), broken.path());

        let settings = parsed(&format!(
            "esdb://h?tlsCaFile={certificate}&userCertFile={certificate}&userKeyFile={key}"
        ));
        assert_eq!(
            settings.client().tls_ca_file().map(String::as_str),
            Some(certificate)
        );
        assert_eq!(
            settings
                .client()
                .user_certificate()
                .map(|(certificate, key)| (certificate.as_str(), key.as_str())),
            Some((certificate, key))
        );

        for (options, option) in [
            (format!("tlsCaFile={broken}"), "tlsCaFile"),
            (format!("tlsCaFile={key}"), "tlsCaFile"),
            ("tlsCaFile=/nope".to_owned(), "tlsCaFile"),
            (
                format!("userCertFile=/nope&userKeyFile={key}"),
                "userCertFile",
            ),
            (
                format!("userCertFile={certificate}&userKeyFile={certificate}"),
                "userKeyFile",
            ),
        ] {
            assert_eq!(
                refused(&format!("esdb://h?{options}")),
                SettingsError::Certificate(option),
                "{options}"
            );
        }
        for options in ["userCertFile=/a", "userKeyFile=/a"] {
            assert_eq!(
                refused(&format!("esdb://h?{options}")),
                SettingsError::HalfAUserCertificate
            );
        }
    }
}
