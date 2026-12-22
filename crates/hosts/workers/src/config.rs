//! The worker's settings: the database every host reads, the user C# grants the Admin role
//! when it starts, and how long work may wait before `--status` calls for attention. Each is
//! refused at startup, before anything connects.

use std::fmt;

use hosting::{DatabaseConfig, require_unicode};
use uuid::Uuid;

use crate::status::AlertAfter;

/// The user the worker grants the Admin role when it starts, under the name .NET reads C#'s
/// `BootstrapAdministrator:AdministratorUserId` by from the environment. Unset, blank, or the nil
/// Guid grants no one, as in C#.
pub const BOOTSTRAP_ADMINISTRATOR: &str = "BootstrapAdministrator__AdministratorUserId";

/// How many seconds work may wait before `--status` reports that the worker needs attention,
/// under the name .NET reads C#'s `WorkerHealth:AlertAfterSeconds` by. Unset is a minute, as in
/// C#. Both modes refuse a bad value, as C#'s do, so an operator learns of it before a check
/// is needed.
pub const ALERT_AFTER_SECONDS: &str = "WorkerHealth__AlertAfterSeconds";

/// A setting the worker refuses. None repeats a connection string.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error(transparent)]
    Database(#[from] hosting::ConfigError),
    /// C# reads such a value as no administrator at all and starts without one. Refusing it
    /// tells the operator their typo before an administrator is missed.
    #[error(
        "{BOOTSTRAP_ADMINISTRATOR} '{0}' is not a Guid written hyphenated, as 32 hex digits, or in braces."
    )]
    NotAnAdministrator(String),
    /// C# refuses such a value too, once it has migrated the database: the normal run stops with
    /// exit code 1 and `--status` says only that it is unavailable.
    #[error(
        "{ALERT_AFTER_SECONDS} '{0}' is not a whole number of seconds from 1 to 2147483647, written in digits alone."
    )]
    NotAnAlertThreshold(String),
}

/// The worker's settings, read and checked.
#[derive(Clone)]
pub struct Config {
    database: DatabaseConfig,
    administrator: Option<Uuid>,
    alert_after: AlertAfter,
}

impl Config {
    /// The keys [`Config::read`] reads.
    pub const KEYS: [&'static str; 7] = [
        DatabaseConfig::KEYS[0],
        DatabaseConfig::KEYS[1],
        DatabaseConfig::KEYS[2],
        DatabaseConfig::KEYS[3],
        DatabaseConfig::KEYS[4],
        BOOTSTRAP_ADMINISTRATOR,
        ALERT_AFTER_SECONDS,
    ];

    /// Reads the process environment. A value that is set but not Unicode is refused as such.
    pub fn from_env() -> Result<Self, ConfigError> {
        require_unicode(&Self::KEYS)?;
        Self::read(|key| std::env::var(key).ok())
    }

    /// Reads each key through `var`, which answers its value, or `None` when it is unset.
    pub fn read(var: impl Fn(&str) -> Option<String>) -> Result<Self, ConfigError> {
        let database = DatabaseConfig::read(&var)?;
        let administrator = match var(BOOTSTRAP_ADMINISTRATOR) {
            None => None,
            Some(text) => administrator(&text)?,
        };
        let alert_after = match var(ALERT_AFTER_SECONDS) {
            None => AlertAfter::DEFAULT,
            Some(text) => AlertAfter::parse(&text).ok_or(ConfigError::NotAnAlertThreshold(text))?,
        };
        Ok(Self {
            database,
            administrator,
            alert_after,
        })
    }

    pub fn database(&self) -> &DatabaseConfig {
        &self.database
    }

    /// The user to grant the Admin role, if one is configured.
    pub fn administrator(&self) -> Option<Uuid> {
        self.administrator
    }

    /// How long work may wait before `--status` calls for attention.
    pub fn alert_after(&self) -> AlertAfter {
        self.alert_after
    }
}

/// The administrator a value names, in a form both editions read: hyphenated, 32 hex digits, or
/// hyphenated in braces, with whitespace around it ignored, as .NET ignores it. Those forms are
/// 36, 32 and 38 characters long. `uuid` also reads a URN, in any case, which .NET does not, and
/// a URN is longer, so the length alone refuses it.
fn administrator(text: &str) -> Result<Option<Uuid>, ConfigError> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let id = Some(trimmed)
        .filter(|form| matches!(form.len(), 32 | 36 | 38))
        .and_then(|form| Uuid::try_parse(form).ok())
        .ok_or_else(|| ConfigError::NotAnAdministrator(text.to_owned()))?;
    Ok((!id.is_nil()).then_some(id))
}

/// Never the password: a configuration gets logged.
impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("database", &self.database)
            .field("administrator", &self.administrator)
            .field("alert_after", &self.alert_after)
            .finish()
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
    use super::*;

    const URL: &str = "postgres://esrcq:s3cret@localhost:5432/esrcq";

    fn read_with(administrator: Option<&str>) -> Result<Config, ConfigError> {
        read_settings(administrator, None)
    }

    fn read_settings(
        administrator: Option<&str>,
        alert_after: Option<&str>,
    ) -> Result<Config, ConfigError> {
        Config::read(|key| match key {
            "EVENT_STORE_CONNECTION_STRING" | "READ_MODEL_CONNECTION_STRING" => {
                Some(URL.to_owned())
            }
            BOOTSTRAP_ADMINISTRATOR => administrator.map(str::to_owned),
            ALERT_AFTER_SECONDS => alert_after.map(str::to_owned),
            _ => None,
        })
    }

    #[test]
    fn the_alert_threshold_is_a_minute_unless_it_is_set() {
        assert_eq!(
            read_settings(None, None).unwrap().alert_after(),
            AlertAfter::DEFAULT
        );
        assert_eq!(
            read_settings(None, Some("75")).unwrap().alert_after(),
            AlertAfter::parse("75").unwrap()
        );
    }

    #[test]
    fn an_alert_threshold_that_is_not_a_positive_number_of_seconds_is_refused_and_named() {
        for text in ["", "0", "-1", "5m", " 60"] {
            let error = read_settings(None, Some(text)).unwrap_err();

            assert_eq!(
                error.to_string(),
                format!(
                    "WorkerHealth__AlertAfterSeconds '{text}' is not a whole number of seconds \
                     from 1 to 2147483647, written in digits alone."
                )
            );
        }
    }

    #[test]
    fn an_administrator_reads_in_each_form_a_guid_is_written() {
        let id = Uuid::from_u128(0x0a9f_7c2e_4d6b_4c1a_9f3e_2b8d_5e7a_1c40);
        for text in [
            "0a9f7c2e-4d6b-4c1a-9f3e-2b8d5e7a1c40",
            "0A9F7C2E-4D6B-4C1A-9F3E-2B8D5E7A1C40",
            "0a9f7c2e4d6b4c1a9f3e2b8d5e7a1c40",
            "{0a9f7c2e-4d6b-4c1a-9f3e-2b8d5e7a1c40}",
            "  0a9f7c2e-4d6b-4c1a-9f3e-2b8d5e7a1c40\n",
        ] {
            assert_eq!(
                read_with(Some(text)).unwrap().administrator(),
                Some(id),
                "{text:?}"
            );
        }
    }

    #[test]
    fn no_administrator_a_blank_one_or_the_nil_guid_grants_no_one() {
        assert_eq!(read_with(None).unwrap().administrator(), None);
        for text in [
            "",
            "  \t",
            "00000000-0000-0000-0000-000000000000",
            "00000000000000000000000000000000",
        ] {
            assert_eq!(
                read_with(Some(text)).unwrap().administrator(),
                None,
                "{text:?}"
            );
        }
    }

    #[test]
    fn an_administrator_that_is_not_a_guid_is_refused_and_named() {
        for text in [
            "admin@example.com",
            "urn:uuid:0a9f7c2e-4d6b-4c1a-9f3e-2b8d5e7a1c40",
            "URN:UUID:0a9f7c2e-4d6b-4c1a-9f3e-2b8d5e7a1c40",
            "UrN:uUiD:0a9f7c2e-4d6b-4c1a-9f3e-2b8d5e7a1c40",
            "(0a9f7c2e-4d6b-4c1a-9f3e-2b8d5e7a1c40)",
            "0a9f7c2e-4d6b-4c1a-9f3e-2b8d5e7a1c4",
        ] {
            let error = read_with(Some(text)).unwrap_err();

            assert_eq!(
                error.to_string(),
                format!(
                    "BootstrapAdministrator__AdministratorUserId '{text}' is not a Guid written \
                     hyphenated, as 32 hex digits, or in braces."
                )
            );
        }
    }
}
