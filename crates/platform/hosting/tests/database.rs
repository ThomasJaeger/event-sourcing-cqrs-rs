//! The database settings every host reads, and the ones a host refuses before it connects.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::collections::HashMap;

use hosting::{
    ConfigError, DatabaseConfig as Config, EVENT_STORE_CONNECTION_STRING as EVENT_STORE,
    EVENT_STORE_DYNAMODB_SERVICE_URL as SERVICE_URL, EVENT_STORE_DYNAMODB_TABLE_NAME as TABLE_NAME,
    EVENT_STORE_PROVIDER as PROVIDER, EventStoreDatabase,
    READ_MODEL_CONNECTION_STRING as READ_MODELS,
};

const URL: &str = "postgres://esrcq:s3cret@localhost:5432/esrcq";

/// SQL Server's connection string in the form the C# hosts take.
const ADO_NET: &str = "Server=sql.internal,1444;Database=events;User Id=esrcq;Password=s3cret2";

/// KurrentDB's connection string in the form the C# hosts take.
const KURRENT: &str = "esdb://esrcq:s3cret3@log.internal:2114?tls=true";

/// DynamoDB's address in the form the C# hosts take.
const DYNAMODB: &str = "https://dynamodb.us-east-1.amazonaws.com";

fn read(settings: &[(&str, &str)]) -> Result<Config, ConfigError> {
    let settings: HashMap<&str, &str> = settings.iter().copied().collect();
    Config::read(|key| settings.get(key).map(|value| (*value).to_owned()))
}

fn with_provider(provider: &str) -> Result<Config, ConfigError> {
    read(&[(PROVIDER, provider), (EVENT_STORE, URL), (READ_MODELS, URL)])
}

#[test]
fn one_database_named_by_both_keys_is_the_configuration() {
    // Both schemes libpq reads.
    let other_scheme = "postgresql://esrcq:s3cret@localhost:5432/esrcq";
    for (event_store, read_models) in [(URL, URL), (other_scheme, URL), (URL, other_scheme)] {
        let config = read(&[(EVENT_STORE, event_store), (READ_MODELS, read_models)]).unwrap();

        assert_eq!(config.postgres().get_host(), "localhost");
        assert_eq!(config.postgres().get_port(), 5432);
        assert_eq!(config.postgres().get_database(), Some("esrcq"));
    }
}

#[test]
fn a_missing_or_empty_connection_string_is_refused_by_name() {
    assert!(matches!(
        read(&[(READ_MODELS, URL)]),
        Err(ConfigError::Missing(EVENT_STORE))
    ));
    assert!(matches!(
        read(&[(EVENT_STORE, URL)]),
        Err(ConfigError::Missing(READ_MODELS))
    ));
    assert!(matches!(
        read(&[(EVENT_STORE, ""), (READ_MODELS, URL)]),
        Err(ConfigError::Missing(EVENT_STORE))
    ));
}

#[test]
fn postgres_in_any_case_or_no_provider_at_all_selects_postgresql() {
    for provider in ["", "  ", "Postgres", "postgres", "POSTGRES"] {
        let config = with_provider(provider).unwrap();
        assert!(
            matches!(config.event_store(), EventStoreDatabase::Postgres),
            "{provider:?}"
        );
    }
}

#[test]
fn sql_server_takes_csharps_connection_string_beside_the_read_models_url() {
    for provider in ["SqlServer", "sqlserver", "SQLSERVER"] {
        let config = read(&[
            (PROVIDER, provider),
            (EVENT_STORE, ADO_NET),
            (READ_MODELS, URL),
        ])
        .unwrap();

        let EventStoreDatabase::SqlServer(settings) = config.event_store() else {
            panic!("{provider:?} selected {:?}", config.event_store());
        };
        assert_eq!(
            (settings.host(), settings.port(), settings.database()),
            ("sql.internal", 1444, Some("events"))
        );
        assert_eq!(config.postgres().get_host(), "localhost");
        assert_eq!(config.postgres().get_database(), Some("esrcq"));
    }
}

#[test]
fn a_postgresql_url_given_to_sql_server_is_refused_without_repeating_it() {
    let refused = read(&[
        (PROVIDER, "SqlServer"),
        (EVENT_STORE, URL),
        (READ_MODELS, URL),
    ])
    .unwrap_err();

    assert!(
        matches!(refused, ConfigError::UnreadableSqlServer(_)),
        "{refused}"
    );
    let chain = kernel::error_chain(&refused);
    assert!(chain.contains(EVENT_STORE), "{chain}");
    assert!(!chain.contains("s3cret"), "{chain}");
}

#[test]
fn sql_server_still_needs_a_postgresql_url_for_the_read_models() {
    assert!(matches!(
        read(&[(PROVIDER, "SqlServer"), (EVENT_STORE, ADO_NET)]),
        Err(ConfigError::Missing(READ_MODELS))
    ));
    assert!(matches!(
        read(&[(PROVIDER, "SqlServer"), (READ_MODELS, URL)]),
        Err(ConfigError::Missing(EVENT_STORE))
    ));
    assert!(matches!(
        read(&[
            (PROVIDER, "SqlServer"),
            (EVENT_STORE, ADO_NET),
            (READ_MODELS, ADO_NET)
        ]),
        Err(ConfigError::NotAUrl(READ_MODELS))
    ));
}

#[test]
fn kurrentdb_takes_csharps_connection_string_beside_the_read_models_url() {
    for provider in ["Kurrent", "kurrent", "KURRENT"] {
        let config = read(&[
            (PROVIDER, provider),
            (EVENT_STORE, KURRENT),
            (READ_MODELS, URL),
        ])
        .unwrap();

        let EventStoreDatabase::Kurrent(settings) = config.event_store() else {
            panic!("{provider:?} selected {:?}", config.event_store());
        };
        assert_eq!(settings.hosts(), [("log.internal".to_owned(), 2114)]);
        assert_eq!(config.postgres().get_host(), "localhost");
        assert_eq!(config.postgres().get_database(), Some("esrcq"));
    }
}

#[test]
fn another_engines_connection_string_is_refused_on_kurrentdb_without_repeating_it() {
    for another in [URL, ADO_NET] {
        let refused = read(&[
            (PROVIDER, "Kurrent"),
            (EVENT_STORE, another),
            (READ_MODELS, URL),
        ])
        .unwrap_err();

        assert!(
            matches!(refused, ConfigError::UnreadableKurrent(_)),
            "{refused}"
        );
        let chain = kernel::error_chain(&refused);
        assert!(chain.contains(EVENT_STORE), "{chain}");
        assert!(!chain.contains("s3cret"), "{chain}");
    }
}

#[test]
fn kurrentdb_still_needs_a_postgresql_url_for_the_read_models() {
    assert!(matches!(
        read(&[(PROVIDER, "Kurrent"), (EVENT_STORE, KURRENT)]),
        Err(ConfigError::Missing(READ_MODELS))
    ));
    assert!(matches!(
        read(&[(PROVIDER, "Kurrent"), (READ_MODELS, URL)]),
        Err(ConfigError::Missing(EVENT_STORE))
    ));
    assert!(matches!(
        read(&[
            (PROVIDER, "Kurrent"),
            (EVENT_STORE, KURRENT),
            (READ_MODELS, KURRENT)
        ]),
        Err(ConfigError::NotAUrl(READ_MODELS))
    ));
}

#[test]
fn dynamodb_takes_a_service_url_and_a_table_beside_the_read_models_url() {
    for provider in ["DynamoDb", "dynamodb", "DYNAMODB"] {
        for (table, named) in [(None, "event_store_events"), (Some("events-2"), "events-2")] {
            let mut settings = vec![
                (PROVIDER, provider),
                (SERVICE_URL, DYNAMODB),
                (READ_MODELS, URL),
            ];
            settings.extend(table.map(|table| (TABLE_NAME, table)));
            let config = read(&settings).unwrap();

            let EventStoreDatabase::DynamoDb(settings) = config.event_store() else {
                panic!("{provider:?} selected {:?}", config.event_store());
            };
            assert_eq!(
                (settings.service_url(), settings.table()),
                (DYNAMODB, named)
            );
            assert_eq!(config.postgres().get_host(), "localhost");
            assert_eq!(config.postgres().get_database(), Some("esrcq"));
        }
    }
}

#[test]
fn dynamodb_needs_a_service_url_whatever_the_connection_string_says() {
    for blank in [None, Some(""), Some("  ")] {
        let mut settings = vec![
            (PROVIDER, "DynamoDb"),
            (EVENT_STORE, DYNAMODB),
            (READ_MODELS, URL),
        ];
        settings.extend(blank.map(|blank| (SERVICE_URL, blank)));
        assert!(
            matches!(read(&settings), Err(ConfigError::Missing(SERVICE_URL))),
            "{blank:?}"
        );
    }
}

#[test]
fn a_blank_table_name_is_a_mistake_and_not_the_default_table() {
    for blank in ["", "  "] {
        let refused = read(&[
            (PROVIDER, "DynamoDb"),
            (SERVICE_URL, DYNAMODB),
            (TABLE_NAME, blank),
            (READ_MODELS, URL),
        ])
        .unwrap_err();

        assert!(
            matches!(refused, ConfigError::BlankTableName),
            "{blank:?}: {refused}"
        );
        assert!(refused.to_string().contains(TABLE_NAME), "{refused}");
    }
}

#[test]
fn a_dynamodb_setting_that_does_not_read_is_named_and_never_repeated() {
    for (service_url, table, named) in [
        (URL, "events", SERVICE_URL),
        (ADO_NET, "events", SERVICE_URL),
        (
            "https://esrcq:s3cret@dynamodb.internal",
            "events",
            SERVICE_URL,
        ),
        (DYNAMODB, ADO_NET, TABLE_NAME),
    ] {
        let refused = read(&[
            (PROVIDER, "DynamoDb"),
            (SERVICE_URL, service_url),
            (TABLE_NAME, table),
            (READ_MODELS, URL),
        ])
        .unwrap_err();

        assert!(
            matches!(&refused, ConfigError::UnreadableDynamoDb { variable, .. } if *variable == named),
            "{refused}"
        );
        let chain = kernel::error_chain(&refused);
        assert!(chain.contains(named), "{chain}");
        assert!(!chain.contains("s3cret"), "{chain}");
    }
}

#[test]
fn dynamodb_still_needs_a_postgresql_url_for_the_read_models() {
    assert!(matches!(
        read(&[(PROVIDER, "DynamoDb"), (SERVICE_URL, DYNAMODB)]),
        Err(ConfigError::Missing(READ_MODELS))
    ));
    assert!(matches!(
        read(&[
            (PROVIDER, "DynamoDb"),
            (SERVICE_URL, DYNAMODB),
            (READ_MODELS, DYNAMODB)
        ]),
        Err(ConfigError::NotAUrl(READ_MODELS))
    ));
}

#[test]
fn every_key_a_host_reads_is_among_the_ones_it_checks_for_unicode() {
    for provider in ["Postgres", "SqlServer", "Kurrent", "DynamoDb"] {
        let event_store = match provider {
            "SqlServer" => ADO_NET,
            "Kurrent" => KURRENT,
            _ => URL,
        };
        Config::read(|key| {
            assert!(Config::KEYS.contains(&key), "{key}");
            match key {
                PROVIDER => Some(provider.to_owned()),
                EVENT_STORE => Some(event_store.to_owned()),
                SERVICE_URL => Some(DYNAMODB.to_owned()),
                READ_MODELS => Some(URL.to_owned()),
                _ => None,
            }
        })
        .unwrap();
    }
}

#[test]
fn a_provider_nobody_composes_is_refused_with_its_value() {
    // C# compares the value as it stands, so padding is refused there too.
    for provider in ["Postgress", " Postgres "] {
        let refused = with_provider(provider).unwrap_err();
        assert!(
            matches!(&refused, ConfigError::UnknownProvider(named) if named == provider),
            "{refused}"
        );
    }
}

#[test]
fn an_npgsql_connection_string_is_refused_without_repeating_it() {
    let npgsql = "Host=localhost;Port=5432;Database=esrcq;Username=esrcq;Password=s3cret";

    let refused = read(&[(EVENT_STORE, npgsql), (READ_MODELS, URL)]).unwrap_err();

    assert!(
        matches!(refused, ConfigError::NotAUrl(EVENT_STORE)),
        "{refused}"
    );
    assert!(!refused.to_string().contains("s3cret"), "{refused}");
}

#[test]
fn a_host_and_port_alone_are_not_taken_for_a_url() {
    let refused = read(&[(EVENT_STORE, URL), (READ_MODELS, "localhost:5432")]).unwrap_err();

    assert!(
        matches!(refused, ConfigError::NotAUrl(READ_MODELS)),
        "{refused}"
    );
}

#[test]
fn a_url_that_does_not_read_is_refused_without_repeating_it() {
    let broken = "postgres://esrcq:s3cret@localhost:notaport/esrcq";

    let refused = read(&[(EVENT_STORE, broken), (READ_MODELS, URL)]).unwrap_err();

    assert!(
        matches!(
            refused,
            ConfigError::Unreadable {
                variable: EVENT_STORE,
                ..
            }
        ),
        "{refused}"
    );
    let chain = kernel::error_chain(&refused);
    assert!(!chain.contains("s3cret"), "{chain}");
}

#[test]
fn read_models_in_another_database_are_refused() {
    for elsewhere in [
        "postgres://esrcq:s3cret@localhost:5432/read_models",
        "postgres://esrcq:s3cret@replica:5432/esrcq",
        "postgres://esrcq:s3cret@localhost:5433/esrcq",
    ] {
        let refused = read(&[(EVENT_STORE, URL), (READ_MODELS, elsewhere)]).unwrap_err();

        assert!(
            matches!(refused, ConfigError::SplitDatabases),
            "{elsewhere}: {refused}"
        );
    }
}

#[test]
fn a_configuration_never_prints_its_password() {
    let config = read(&[(EVENT_STORE, URL), (READ_MODELS, URL)]).unwrap();

    let printed = format!("{config:?}");

    assert!(!printed.contains("s3cret"), "{printed}");
    assert!(printed.contains("esrcq"), "{printed}");
}

#[test]
fn a_configuration_on_sql_server_names_both_databases_and_neither_password() {
    let config = read(&[
        (PROVIDER, "SqlServer"),
        (EVENT_STORE, ADO_NET),
        (READ_MODELS, URL),
    ])
    .unwrap();

    let printed = format!("{config:?}");

    assert!(!printed.contains("s3cret"), "{printed}");
    for named in ["sql.internal", "1444", "events", "localhost", "esrcq"] {
        assert!(printed.contains(named), "{named}: {printed}");
    }
}

#[test]
fn a_configuration_on_kurrentdb_names_both_databases_and_neither_password() {
    let config = read(&[
        (PROVIDER, "Kurrent"),
        (EVENT_STORE, KURRENT),
        (READ_MODELS, URL),
    ])
    .unwrap();

    let printed = format!("{config:?}");

    assert!(!printed.contains("s3cret"), "{printed}");
    for named in ["log.internal", "2114", "localhost", "esrcq"] {
        assert!(printed.contains(named), "{named}: {printed}");
    }
}

#[test]
fn a_configuration_on_dynamodb_names_the_table_and_the_read_models_database() {
    let config = read(&[
        (PROVIDER, "DynamoDb"),
        (SERVICE_URL, DYNAMODB),
        (TABLE_NAME, "events-2"),
        (READ_MODELS, URL),
    ])
    .unwrap();

    let printed = format!("{config:?}");

    assert!(!printed.contains("s3cret"), "{printed}");
    for named in [DYNAMODB, "events-2", "localhost", "esrcq"] {
        assert!(printed.contains(named), "{named}: {printed}");
    }
}
