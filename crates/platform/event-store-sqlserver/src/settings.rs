//! The SQL Server a host connects to, read from the ADO.NET connection string the C# hosts read
//! (ADR 0014).
//!
//! tiberius parses connection strings too, but it ignores `Connect Timeout` and `Command Timeout`,
//! refuses `Encrypt=Mandatory`, and reads `Integrated Security=true` as SQL Server authentication
//! with no user. Each of those would run with a setting the operator did not write. This reader
//! follows SqlClient's grammar, honors every keyword it accepts, and refuses every other keyword
//! by name before anything connects.

use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

use tiberius::{AuthMethod, Config, EncryptionLevel};

/// SQL Server's port when a connection string names none.
const DEFAULT_PORT: u16 = 1433;

/// SqlClient's `Connect Timeout` when a connection string sets none.
const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(15);

/// SqlClient's `Command Timeout` when a connection string sets none.
const DEFAULT_COMMAND_TIMEOUT: Duration = Duration::from_secs(30);

/// Where and how a host signs in to SQL Server. It never shows its password: neither its `Debug`
/// form nor an error made from it carries one.
#[derive(Clone)]
pub struct SqlServerSettings {
    host: String,
    port: u16,
    database: Option<String>,
    user: String,
    connect_timeout: Option<Duration>,
    config: Config,
}

/// A connection string this edition refuses. None of the messages repeats a value, which may be
/// a password, and a keyword is named only when SqlClient knows it, so a fragment of a password
/// split by an unquoted `;` is never named either.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum SettingsError {
    #[error("the SQL Server connection string is malformed at character {0}")]
    Malformed(usize),
    #[error("the SQL Server connection string sets '{0}', which this edition does not read")]
    Unsupported(&'static str),
    #[error("the SQL Server connection string sets a keyword SqlClient does not know")]
    Unknown,
    #[error("the SQL Server connection string sets no {0}")]
    Missing(&'static str),
    #[error("the SQL Server connection string's {keyword} is not {expected}")]
    Invalid {
        keyword: &'static str,
        expected: &'static str,
    },
    #[error(
        "the SQL Server connection string asks for {0}; this edition signs in with SQL Server \
         authentication, a User ID and a Password"
    )]
    Authentication(&'static str),
    #[error(
        "the SQL Server connection string names an instance; this edition connects to a host and \
         port, so name the instance's port in its place"
    )]
    NamedInstance,
    #[error("the SQL Server connection string names a protocol other than TCP")]
    Protocol,
}

impl SqlServerSettings {
    /// Reads an ADO.NET connection string as SqlClient reads it: `keyword=value` pairs split by
    /// `;`, keywords in any case and by any of their synonyms, a value quoted with `'` or `"`
    /// when it holds a `;`, and the last of two settings of one keyword winning.
    pub fn parse(connection_string: &str) -> Result<Self, SettingsError> {
        let mut values = BTreeMap::new();
        for (keyword, value) in pairs(connection_string)? {
            let keyword = Keyword::of(&keyword).ok_or_else(|| refused(&keyword))?;
            values.insert(keyword, value);
        }
        Self::from_values(&values)
    }

    fn from_values(values: &BTreeMap<Keyword, String>) -> Result<Self, SettingsError> {
        let value = |keyword: Keyword| values.get(&keyword).map(|value| value.trim());
        if let Some(integrated) = value(Keyword::IntegratedSecurity)
            && integrated_security(integrated)?
        {
            return Err(SettingsError::Authentication("Integrated Security"));
        }
        let (host, port) = data_source(value(Keyword::DataSource).unwrap_or_default())?;
        let database = value(Keyword::InitialCatalog)
            .filter(|database| !database.is_empty())
            .map(str::to_owned);
        let user = values
            .get(&Keyword::UserId)
            .ok_or(SettingsError::Missing("User ID"))?
            .clone();
        let password = values
            .get(&Keyword::Password)
            .ok_or(SettingsError::Missing("Password"))?;
        let encryption = value(Keyword::Encrypt).map_or(Ok(EncryptionLevel::Required), encrypt)?;
        let trust = value(Keyword::TrustServerCertificate).map_or(Ok(false), |text| {
            boolean(Keyword::TrustServerCertificate, text)
        })?;
        if let Some(persist) = value(Keyword::PersistSecurityInfo) {
            // Nothing in this edition hands a connection string back, so either answer holds.
            boolean(Keyword::PersistSecurityInfo, persist)?;
        }
        let connect_timeout = value(Keyword::ConnectTimeout)
            .map_or(Ok(Some(DEFAULT_CONNECT_TIMEOUT)), |text| {
                seconds(Keyword::ConnectTimeout, text)
            })?;
        let command_timeout = value(Keyword::CommandTimeout)
            .map_or(Ok(Some(DEFAULT_COMMAND_TIMEOUT)), |text| {
                seconds(Keyword::CommandTimeout, text)
            })?;

        let mut config = Config::new();
        config.host(&host);
        config.port(port);
        if let Some(database) = &database {
            config.database(database);
        }
        config.authentication(AuthMethod::sql_server(&user, password));
        config.encryption(encryption);
        if trust {
            config.trust_cert();
        }
        if let Some(name) = values.get(&Keyword::ApplicationName) {
            config.application_name(name);
        }
        if let Some(name) = value(Keyword::HostNameInCertificate) {
            config.hostname_in_certificate(name);
        }
        config.handshake_timeout(connect_timeout);
        config.command_timeout(command_timeout);
        Ok(Self {
            host,
            port,
            database,
            user,
            connect_timeout,
            config,
        })
    }

    /// The same server and sign-in, connected to another database, such as a test's own.
    pub fn with_database(&self, database: &str) -> Self {
        let mut settings = self.clone();
        settings.config.database(database);
        settings.database = Some(database.to_owned());
        settings
    }

    pub fn host(&self) -> &str {
        &self.host
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    /// The database named, or `None` for the login's default database.
    pub fn database(&self) -> Option<&str> {
        self.database.as_deref()
    }

    /// How long taking a session may last, a free one awaited and a new one opened alike, as
    /// SqlClient bounds `Open`. `None` waits as long as it takes, as `Connect Timeout=0` does.
    pub fn connect_timeout(&self) -> Option<Duration> {
        self.connect_timeout
    }

    pub(crate) fn config(&self) -> &Config {
        &self.config
    }
}

/// Never the password: settings get logged.
impl fmt::Debug for SqlServerSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SqlServerSettings")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("database", &self.database)
            .field("user", &self.user)
            .field("connect_timeout", &self.connect_timeout)
            .finish_non_exhaustive()
    }
}

/// The keywords this edition reads, each under every synonym SqlClient gives it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Keyword {
    DataSource,
    InitialCatalog,
    UserId,
    Password,
    IntegratedSecurity,
    Encrypt,
    TrustServerCertificate,
    HostNameInCertificate,
    ConnectTimeout,
    CommandTimeout,
    ApplicationName,
    PersistSecurityInfo,
}

impl Keyword {
    fn of(key: &str) -> Option<Self> {
        Some(match key {
            "data source" | "server" | "address" | "addr" | "network address" => Self::DataSource,
            "initial catalog" | "database" => Self::InitialCatalog,
            "user id" | "uid" | "user" => Self::UserId,
            "password" | "pwd" => Self::Password,
            "integrated security" | "trusted_connection" => Self::IntegratedSecurity,
            "encrypt" => Self::Encrypt,
            "trustservercertificate" | "trust server certificate" => Self::TrustServerCertificate,
            "hostnameincertificate" | "host name in certificate" => Self::HostNameInCertificate,
            "connect timeout" | "connection timeout" | "timeout" => Self::ConnectTimeout,
            "command timeout" => Self::CommandTimeout,
            "application name" | "app" => Self::ApplicationName,
            "persist security info" | "persistsecurityinfo" => Self::PersistSecurityInfo,
            _ => return None,
        })
    }

    fn name(self) -> &'static str {
        match self {
            Self::DataSource => "Data Source",
            Self::InitialCatalog => "Initial Catalog",
            Self::UserId => "User ID",
            Self::Password => "Password",
            Self::IntegratedSecurity => "Integrated Security",
            Self::Encrypt => "Encrypt",
            Self::TrustServerCertificate => "TrustServerCertificate",
            Self::HostNameInCertificate => "HostNameInCertificate",
            Self::ConnectTimeout => "Connect Timeout",
            Self::CommandTimeout => "Command Timeout",
            Self::ApplicationName => "Application Name",
            Self::PersistSecurityInfo => "Persist Security Info",
        }
    }
}

/// SqlClient's other keywords and their synonyms, which this edition does not read. A keyword in
/// this list is named when refused; one in neither list is not, because it may be a fragment of
/// a value.
const SQLCLIENT_ONLY: [(&str, &str); 43] = [
    ("application intent", "Application Intent"),
    ("applicationintent", "Application Intent"),
    ("attachdbfilename", "AttachDbFilename"),
    ("extended properties", "AttachDbFilename"),
    ("initial file name", "AttachDbFilename"),
    ("attestation protocol", "Attestation Protocol"),
    ("authentication", "Authentication"),
    ("column encryption setting", "Column Encryption Setting"),
    ("connect retry count", "Connect Retry Count"),
    ("connectretrycount", "Connect Retry Count"),
    ("connect retry interval", "Connect Retry Interval"),
    ("connectretryinterval", "Connect Retry Interval"),
    ("current language", "Current Language"),
    ("language", "Current Language"),
    ("enclave attestation url", "Enclave Attestation Url"),
    ("enlist", "Enlist"),
    ("failover partner", "Failover Partner"),
    ("failover partner spn", "Failover Partner SPN"),
    ("failoverpartnerspn", "Failover Partner SPN"),
    ("ip address preference", "IP Address Preference"),
    ("ipaddresspreference", "IP Address Preference"),
    ("load balance timeout", "Load Balance Timeout"),
    ("connection lifetime", "Load Balance Timeout"),
    ("max pool size", "Max Pool Size"),
    ("min pool size", "Min Pool Size"),
    ("multiple active result sets", "MultipleActiveResultSets"),
    ("multipleactiveresultsets", "MultipleActiveResultSets"),
    ("multi subnet failover", "MultiSubnetFailover"),
    ("multisubnetfailover", "MultiSubnetFailover"),
    ("packet size", "Packet Size"),
    ("pool blocking period", "Pool Blocking Period"),
    ("poolblockingperiod", "Pool Blocking Period"),
    ("pooling", "Pooling"),
    ("replication", "Replication"),
    ("server certificate", "Server Certificate"),
    ("servercertificate", "Server Certificate"),
    ("server spn", "Server SPN"),
    ("serverspn", "Server SPN"),
    ("transaction binding", "Transaction Binding"),
    ("type system version", "Type System Version"),
    ("user instance", "User Instance"),
    ("workstation id", "Workstation ID"),
    ("wsid", "Workstation ID"),
];

fn refused(key: &str) -> SettingsError {
    match SQLCLIENT_ONLY.iter().find(|(synonym, _)| *synonym == key) {
        Some((_, "Authentication")) => SettingsError::Authentication("Authentication"),
        Some((_, name)) => SettingsError::Unsupported(name),
        None => SettingsError::Unknown,
    }
}

/// Splits a connection string into its lowercase keywords and their values, by SqlClient's rules.
fn pairs(text: &str) -> Result<Vec<(String, String)>, SettingsError> {
    let chars: Vec<char> = text.chars().collect();
    let malformed = |index: usize| SettingsError::Malformed(index + 1);
    let mut pairs = Vec::new();
    let mut index = 0;
    loop {
        while index < chars.len() && (chars[index] == ';' || chars[index].is_whitespace()) {
            index += 1;
        }
        if index == chars.len() {
            return Ok(pairs);
        }

        // A keyword runs to the first `=` that is not doubled; `==` is a literal `=`.
        let start = index;
        let mut keyword = String::new();
        loop {
            match chars.get(index) {
                None | Some(';') => return Err(malformed(start)),
                Some('=') if chars.get(index + 1) == Some(&'=') => {
                    keyword.push('=');
                    index += 2;
                }
                Some('=') => {
                    index += 1;
                    break;
                }
                Some(&character) => {
                    keyword.push(character);
                    index += 1;
                }
            }
        }
        let keyword = keyword.trim().to_lowercase();
        if keyword.is_empty() {
            return Err(malformed(start));
        }

        while index < chars.len() && chars[index] != ';' && chars[index].is_whitespace() {
            index += 1;
        }
        let value = match chars.get(index) {
            Some(&quote @ ('"' | '\'')) => {
                let (value, end) = quoted(&chars, index + 1, quote).ok_or(malformed(index))?;
                index = end;
                while index < chars.len() && chars[index] != ';' && chars[index].is_whitespace() {
                    index += 1;
                }
                if index < chars.len() && chars[index] != ';' {
                    return Err(malformed(index));
                }
                value
            }
            _ => {
                let start = index;
                while index < chars.len() && chars[index] != ';' {
                    index += 1;
                }
                chars[start..index]
                    .iter()
                    .collect::<String>()
                    .trim_end()
                    .to_owned()
            }
        };
        pairs.push((keyword, value));
    }
}

/// The text of a quoted value from just after its opening quote, a doubled quote standing for
/// one, and the index just past its closing quote. `None` when the quote never closes.
fn quoted(chars: &[char], mut index: usize, quote: char) -> Option<(String, usize)> {
    let mut value = String::new();
    loop {
        let character = *chars.get(index)?;
        if character == quote {
            if chars.get(index + 1) == Some(&quote) {
                value.push(quote);
                index += 2;
                continue;
            }
            return Some((value, index + 1));
        }
        value.push(character);
        index += 1;
    }
}

/// `[tcp:]host[,port]`, as SqlClient reads a data source over TCP. `(local)` and `.` are this
/// machine, as they are to SqlClient.
fn data_source(value: &str) -> Result<(String, u16), SettingsError> {
    let mut rest = value;
    if let Some((protocol, after)) = value.split_once(':')
        && ["tcp", "np", "lpc", "admin"]
            .iter()
            .any(|known| protocol.trim().eq_ignore_ascii_case(known))
    {
        if !protocol.trim().eq_ignore_ascii_case("tcp") {
            return Err(SettingsError::Protocol);
        }
        rest = after;
    }
    let (host, port) = match rest.split_once(',') {
        Some((host, port)) => (host.trim(), Some(port.trim())),
        None => (rest.trim(), None),
    };
    if host.is_empty() {
        return Err(SettingsError::Missing("Data Source"));
    }
    if host.contains('\\') {
        return Err(SettingsError::NamedInstance);
    }
    let port = match port {
        None => DEFAULT_PORT,
        Some(port) => {
            port.parse::<u16>()
                .ok()
                .filter(|&port| port > 0)
                .ok_or(SettingsError::Invalid {
                    keyword: "Data Source",
                    expected: "a host, or a host and a port from 1 to 65535",
                })?
        }
    };
    let host = if host == "." || host.eq_ignore_ascii_case("(local)") {
        "localhost"
    } else {
        host
    };
    Ok((host.to_owned(), port))
}

fn boolean(keyword: Keyword, text: &str) -> Result<bool, SettingsError> {
    match text.to_ascii_lowercase().as_str() {
        "true" | "yes" => Ok(true),
        "false" | "no" => Ok(false),
        _ => Err(SettingsError::Invalid {
            keyword: keyword.name(),
            expected: "true, false, yes or no",
        }),
    }
}

/// SqlClient reads `SSPI` as true here.
fn integrated_security(text: &str) -> Result<bool, SettingsError> {
    if text.eq_ignore_ascii_case("sspi") {
        return Ok(true);
    }
    boolean(Keyword::IntegratedSecurity, text)
}

/// SqlClient's three answers. `Optional`, or false, encrypts the login and leaves the rest to the
/// server's own rule, as tiberius's `Off` does.
fn encrypt(text: &str) -> Result<EncryptionLevel, SettingsError> {
    match text.to_ascii_lowercase().as_str() {
        "true" | "yes" | "mandatory" => Ok(EncryptionLevel::Required),
        "false" | "no" | "optional" => Ok(EncryptionLevel::Off),
        "strict" => Ok(EncryptionLevel::Strict),
        _ => Err(SettingsError::Invalid {
            keyword: Keyword::Encrypt.name(),
            expected: "Mandatory, Optional, Strict, true, false, yes or no",
        }),
    }
}

/// A whole number of seconds; zero waits as long as it takes, as it does in SqlClient.
fn seconds(keyword: Keyword, text: &str) -> Result<Option<Duration>, SettingsError> {
    let seconds: u32 = text
        .parse()
        .ok()
        .filter(|&seconds| i32::try_from(seconds).is_ok())
        .ok_or(SettingsError::Invalid {
            keyword: keyword.name(),
            expected: "a whole number of seconds from 0 to 2147483647",
        })?;
    Ok((seconds > 0).then(|| Duration::from_secs(u64::from(seconds))))
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]
mod tests {
    use super::*;

    const PASSWORD: &str = "s3cr3t-pa55";

    fn parse(text: &str) -> Result<SqlServerSettings, SettingsError> {
        SqlServerSettings::parse(text)
    }

    #[test]
    fn the_csharp_tests_connection_string_reads() {
        let settings = parse(&format!(
            "Server=127.0.0.1,14330;Database=master;User Id=sa;Password={PASSWORD};\
             TrustServerCertificate=True"
        ))
        .unwrap();

        assert_eq!(settings.host(), "127.0.0.1");
        assert_eq!(settings.port(), 14330);
        assert_eq!(settings.database(), Some("master"));
        assert_eq!(settings.connect_timeout(), Some(Duration::from_secs(15)));
        assert_eq!(
            settings.config().get_command_timeout(),
            Some(Duration::from_secs(30))
        );
    }

    #[test]
    fn keywords_read_in_any_case_and_by_any_synonym() {
        for text in [
            format!("data source=db;initial catalog=orders;uid=app;pwd={PASSWORD}"),
            format!("ADDRESS=db;DATABASE=orders;USER=app;PASSWORD={PASSWORD}"),
            format!("Network Address=tcp:db;Database=orders;User ID=app;Password={PASSWORD}"),
            format!("  Addr = db , 1433 ; Database = orders ; User Id = app ; Pwd = {PASSWORD} ;"),
        ] {
            let settings = parse(&text).unwrap();
            assert_eq!(
                (settings.host(), settings.port(), settings.database()),
                ("db", 1433, Some("orders")),
                "{text}"
            );
        }
    }

    fn pair(keyword: &str, value: &str) -> (String, String) {
        (keyword.to_owned(), value.to_owned())
    }

    #[test]
    fn a_quoted_value_keeps_its_semicolons_spaces_and_doubled_quotes() {
        assert_eq!(
            pairs("User Id=' app ';Password=\"a;b\"\"c\" ;Application Name='it''s'").unwrap(),
            [
                pair("user id", " app "),
                pair("password", "a;b\"c"),
                pair("application name", "it's"),
            ]
        );
    }

    #[test]
    fn an_unquoted_value_is_trimmed_and_may_hold_an_equals_sign() {
        assert_eq!(
            pairs("  Password =  a=b c  ;;  ; Server=db;").unwrap(),
            [pair("password", "a=b c"), pair("server", "db")]
        );
    }

    #[test]
    fn a_doubled_equals_sign_belongs_to_the_keyword() {
        assert_eq!(pairs("a==b=c").unwrap(), [pair("a=b", "c")]);
    }

    #[test]
    fn the_last_setting_of_a_keyword_wins_across_its_synonyms() {
        let settings = parse(&format!(
            "Server=first;Data Source=second;User Id=app;Password={PASSWORD}"
        ))
        .unwrap();

        assert_eq!(settings.host(), "second");
    }

    #[test]
    fn malformed_text_is_refused_at_the_character_that_broke_it() {
        for (text, at) in [
            ("Server", 1),
            ("Server=db;Password", 11),
            ("=db", 1),
            ("Server=db;Password='open", 20),
            ("Server=db;Password='a'b", 23),
        ] {
            assert_eq!(
                parse(text).unwrap_err(),
                SettingsError::Malformed(at),
                "{text}"
            );
        }
    }

    #[test]
    fn user_and_password_are_required() {
        assert_eq!(
            parse(&format!("Server=db;Password={PASSWORD}")).unwrap_err(),
            SettingsError::Missing("User ID")
        );
        assert_eq!(
            parse("Server=db;User Id=app").unwrap_err(),
            SettingsError::Missing("Password")
        );
        assert_eq!(
            parse(&format!("User Id=app;Password={PASSWORD}")).unwrap_err(),
            SettingsError::Missing("Data Source")
        );
    }

    #[test]
    fn windows_and_entra_sign_ins_are_refused() {
        for text in [
            "Server=db;Integrated Security=true",
            "Server=db;Integrated Security=SSPI",
            "Server=db;Trusted_Connection=yes",
        ] {
            assert_eq!(
                parse(text).unwrap_err(),
                SettingsError::Authentication("Integrated Security"),
                "{text}"
            );
        }
        assert_eq!(
            parse("Server=db;Authentication=Active Directory Default").unwrap_err(),
            SettingsError::Authentication("Authentication")
        );
        assert!(
            parse(&format!(
                "Server=db;Integrated Security=false;User Id=app;Password={PASSWORD}"
            ))
            .is_ok()
        );
    }

    #[test]
    fn a_named_instance_and_other_protocols_are_refused() {
        assert_eq!(
            parse(&format!(
                "Server=db\\SQLEXPRESS;User Id=app;Password={PASSWORD}"
            ))
            .unwrap_err(),
            SettingsError::NamedInstance
        );
        assert_eq!(
            parse(&format!("Server=np:db;User Id=app;Password={PASSWORD}")).unwrap_err(),
            SettingsError::Protocol
        );
        for port in ["0", "65536", "port"] {
            assert!(matches!(
                parse(&format!("Server=db,{port};User Id=app;Password={PASSWORD}")),
                Err(SettingsError::Invalid {
                    keyword: "Data Source",
                    ..
                })
            ));
        }
    }

    #[test]
    fn this_machine_is_localhost() {
        for host in [".", "(local)", "(LOCAL)"] {
            let settings =
                parse(&format!("Server={host};User Id=app;Password={PASSWORD}")).unwrap();
            assert_eq!(settings.host(), "localhost", "{host}");
        }
    }

    #[test]
    fn timeouts_are_whole_seconds_and_zero_waits_as_long_as_it_takes() {
        let settings = parse(&format!(
            "Server=db;User Id=app;Password={PASSWORD};Connect Timeout=0;Command Timeout=90"
        ))
        .unwrap();
        assert_eq!(settings.connect_timeout(), None);
        assert_eq!(settings.config().get_handshake_timeout(), None);
        assert_eq!(
            settings.config().get_command_timeout(),
            Some(Duration::from_secs(90))
        );

        let settings = parse(&format!(
            "Server=db;User Id=app;Password={PASSWORD};Timeout=5"
        ))
        .unwrap();
        assert_eq!(settings.connect_timeout(), Some(Duration::from_secs(5)));

        for bad in ["-1", "1.5", "2147483648", "soon"] {
            assert!(
                matches!(
                    parse(&format!(
                        "Server=db;User Id=app;Password={PASSWORD};Command Timeout={bad}"
                    )),
                    Err(SettingsError::Invalid {
                        keyword: "Command Timeout",
                        ..
                    })
                ),
                "{bad}"
            );
        }
    }

    #[test]
    fn encrypt_takes_sqlclients_answers() {
        for (value, level) in [
            ("Mandatory", "Required"),
            ("true", "Required"),
            ("YES", "Required"),
            ("Optional", "Off"),
            ("False", "Off"),
            ("no", "Off"),
            ("Strict", "Strict"),
        ] {
            assert_eq!(format!("{:?}", encrypt(value).unwrap()), level, "{value}");
        }
        assert!(matches!(
            parse(&format!(
                "Server=db;User Id=app;Password={PASSWORD};Encrypt=maybe"
            )),
            Err(SettingsError::Invalid {
                keyword: "Encrypt",
                ..
            })
        ));
    }

    #[test]
    fn a_keyword_sqlclient_knows_is_refused_by_name() {
        assert_eq!(
            parse(&format!(
                "Server=db;User Id=app;Password={PASSWORD};Max Pool Size=50"
            ))
            .unwrap_err(),
            SettingsError::Unsupported("Max Pool Size")
        );
        assert_eq!(
            parse(&format!(
                "Server=db;User Id=app;Password={PASSWORD};MultipleActiveResultSets=true"
            ))
            .unwrap_err(),
            SettingsError::Unsupported("MultipleActiveResultSets")
        );
    }

    #[test]
    fn no_refusal_repeats_a_value() {
        // An unquoted semicolon splits the password, and the half after it reads as a keyword.
        let error =
            parse("Server=db;User Id=app;Password=first;second-half-of-secret=x").unwrap_err();
        assert_eq!(error, SettingsError::Unknown);
        assert!(!error.to_string().contains("second-half-of-secret"));

        let error = parse("Server=db;User Id=app;Password=hunter2;Encrypt=hunter2").unwrap_err();
        assert!(!error.to_string().contains("hunter2"));
    }

    #[test]
    fn debug_never_shows_the_password() {
        let settings = parse(&format!("Server=db;User Id=app;Password={PASSWORD}")).unwrap();

        assert!(!format!("{settings:?}").contains(PASSWORD));
    }

    #[test]
    fn another_database_keeps_the_server_and_sign_in() {
        let settings = parse(&format!("Server=db,1500;User Id=app;Password={PASSWORD}")).unwrap();

        let other = settings.with_database("check_1");

        assert_eq!(
            (other.host(), other.port(), other.database()),
            ("db", 1500, Some("check_1"))
        );
        assert_eq!(settings.database(), None);
    }
}
