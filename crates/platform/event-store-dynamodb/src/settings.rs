//! Where the table is: C#'s `EVENT_STORE_DYNAMODB_SERVICE_URL` and
//! `EVENT_STORE_DYNAMODB_TABLE_NAME`, refused at startup when no request could use them.

use std::net::{Ipv4Addr, Ipv6Addr};

/// The table C#'s adapter keeps when none is named.
pub const DEFAULT_TABLE: &str = "event_store_events";

/// The service the requests go to and the table they name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DynamoDbSettings {
    service_url: String,
    table: String,
}

/// A setting this edition refuses. None repeats the value: what lands in the wrong key is often a
/// connection string with a password in it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SettingsError {
    #[error(
        "the service URL is not an absolute http or https URL of a host and an optional port, such \
         as http://localhost:4566"
    )]
    ServiceUrl,
    #[error("the service URL holds a user name or a password; DynamoDB takes AWS credentials")]
    CredentialsInServiceUrl,
    #[error("the table name is not 3 to 255 letters, digits, underscores, hyphens and dots")]
    TableName,
}

impl DynamoDbSettings {
    /// Reads the two settings. No table name means [`DEFAULT_TABLE`].
    pub fn new(service_url: &str, table: Option<&str>) -> Result<Self, SettingsError> {
        check_service_url(service_url)?;
        let table = table.unwrap_or(DEFAULT_TABLE);
        if !is_table_name(table) {
            return Err(SettingsError::TableName);
        }
        Ok(Self {
            service_url: service_url.to_owned(),
            table: table.to_owned(),
        })
    }

    pub fn service_url(&self) -> &str {
        &self.service_url
    }

    pub fn table(&self) -> &str {
        &self.table
    }
}

fn check_service_url(url: &str) -> Result<(), SettingsError> {
    let (scheme, rest) = url.split_once("://").ok_or(SettingsError::ServiceUrl)?;
    if !(scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https")) {
        return Err(SettingsError::ServiceUrl);
    }
    if rest.contains('@') {
        return Err(SettingsError::CredentialsInServiceUrl);
    }
    // Every request goes to the root, so a path here would be a mistake about what is served.
    let authority = rest.strip_suffix('/').unwrap_or(rest);
    let (host, port) = match authority.strip_prefix('[') {
        Some(bracketed) => {
            let after = bracketed
                .split_once(']')
                .filter(|(address, _)| address.parse::<Ipv6Addr>().is_ok())
                .map(|(_, after)| after)
                .ok_or(SettingsError::ServiceUrl)?;
            return if after.is_empty() || after.strip_prefix(':').is_some_and(is_port) {
                Ok(())
            } else {
                Err(SettingsError::ServiceUrl)
            };
        }
        None => match authority.split_once(':') {
            Some((host, port)) => (host, Some(port)),
            None => (authority, None),
        },
    };
    if is_host(host) && port.is_none_or(is_port) {
        Ok(())
    } else {
        Err(SettingsError::ServiceUrl)
    }
}

fn is_port(text: &str) -> bool {
    text.bytes().all(|byte| byte.is_ascii_digit()) && text.parse::<u16>().is_ok_and(|port| port > 0)
}

/// A DNS name or an IPv4 address. A name that ends in a number is an address and must be a whole
/// one, or `http://10.1` would mean 10.0.0.1 to C#'s client and nothing to this one.
fn is_host(host: &str) -> bool {
    let name = host.strip_suffix('.').unwrap_or(host);
    let labels_read = name.split('.').all(|label| {
        !label.is_empty()
            && label.len() <= 63
            && !label.starts_with('-')
            && !label.ends_with('-')
            && label
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
    });
    let ends_in_a_number = name.rsplit('.').next().is_some_and(|label| {
        label.bytes().all(|byte| byte.is_ascii_digit())
            || label
                .get(..2)
                .is_some_and(|start| start.eq_ignore_ascii_case("0x"))
    });
    labels_read && (!ends_in_a_number || host.parse::<Ipv4Addr>().is_ok())
}

/// DynamoDB's own rule for a table's name.
fn is_table_name(name: &str) -> bool {
    (3..=255).contains(&name.len())
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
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

    #[test]
    fn a_service_url_is_a_scheme_a_host_and_an_optional_port() {
        for url in [
            "http://localhost:4566",
            "https://dynamodb.us-east-1.amazonaws.com",
            "HTTPS://dynamodb.us-east-1.amazonaws.com/",
            "http://local_stack:4566/",
            "http://10.0.0.7:8000",
            "http://[::1]:4566",
            "http://[::1]",
            "http://h:1",
            "http://h:65535",
            "http://h.",
        ] {
            let settings = DynamoDbSettings::new(url, None).unwrap();
            assert_eq!(settings.service_url(), url);
            assert_eq!(settings.table(), "event_store_events");
        }
    }

    #[test]
    fn anything_else_is_refused_without_being_repeated() {
        for url in [
            "",
            " ",
            "localhost:4566",
            "postgres://localhost/orders",
            "ftp://localhost",
            "http://",
            "http:///",
            "http://:4566",
            "http://h:",
            "http://h:0",
            "http://h:65536",
            "http://h:+80",
            "http://h:80x",
            "http://h/path",
            "http://h//",
            "http://h?query",
            "http://h#fragment",
            "http://h ",
            " http://h",
            "http://h h",
            "http://h..x",
            "http://-h",
            "http://h-",
            "http://caf\u{e9}",
            "http://10.1",
            "http://10.0.0.256",
            "http://0x7f.1",
            "http://0x7f",
            "http://[::1",
            "http://[]",
            "http://[::1]x",
            "http://[::1]:",
            "http://[::1]:0",
            "http://[h]:1",
        ] {
            assert_eq!(
                DynamoDbSettings::new(url, None),
                Err(SettingsError::ServiceUrl),
                "{url}"
            );
        }
        assert_eq!(
            DynamoDbSettings::new("http://key:hunter2@h", None),
            Err(SettingsError::CredentialsInServiceUrl)
        );
        for error in [
            SettingsError::ServiceUrl,
            SettingsError::CredentialsInServiceUrl,
        ] {
            assert!(!error.to_string().contains("hunter2"), "{error}");
        }
    }

    #[test]
    fn a_table_name_follows_dynamodbs_rule() {
        let longest = "a".repeat(255);
        for name in ["abc", "Orders_2026-1.v2", longest.as_str()] {
            let settings = DynamoDbSettings::new("http://h", Some(name)).unwrap();
            assert_eq!(settings.table(), name);
        }
        let too_long = "a".repeat(256);
        for name in ["", "ab", "a b", "events!", "caf\u{e9}s", too_long.as_str()] {
            assert_eq!(
                DynamoDbSettings::new("http://h", Some(name)),
                Err(SettingsError::TableName),
                "{name}"
            );
        }
    }
}
