//! The migration runner. It keeps the C# `MigrationRunner`'s ledger exactly: the same table,
//! the same rows, the same SHA-256 checksums over the same files, and the same advisory lock. A
//! database either implementation migrated is one the other recognizes as up to date.
//!
//! The `.sql` files under `migrations/` are compiled into the binary, so a host never depends on
//! a working directory to find its schema.

use std::collections::BTreeMap;

use sha2::{Digest, Sha256};
use sqlx::Connection;
use sqlx::postgres::{PgConnection, PgPool};

/// The `pg_advisory_lock` key the runner holds across a whole batch, in both implementations.
/// The eight bytes spell ASCII "ESRCQ_MR". Two runners started together take turns; the second
/// finds nothing left to do.
pub const MIGRATION_LOCK_KEY: i64 = 0x4553_5243_515F_4D52;

/// A migration this run applied.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AppliedMigration {
    pub version: i32,
    pub name: &'static str,
}

#[derive(Debug, thiserror::Error)]
pub enum MigrationError {
    #[error(
        "Migration {version:04}_{name} checksum mismatch. Stored: {stored}. Computed: {computed}. \
         The migration file was edited after being applied. Revert the file to its original \
         contents or write a new migration that supersedes it."
    )]
    ChecksumMismatch {
        version: i32,
        name: &'static str,
        stored: String,
        computed: String,
    },
    #[error(
        "Migration {version:04}_{name} is out of order. Highest applied version: \
         {highest_applied:04}. A migration numbered below what is already applied would run \
         against a schema that later migrations have already shaped. Renumber it above the \
         highest applied version."
    )]
    OutOfOrder {
        version: i32,
        name: &'static str,
        highest_applied: i32,
    },
    #[error("embedded migration '{file_name}' does not match the NNNN_description.sql pattern")]
    BadFileName { file_name: &'static str },
    #[error("embedded migrations '{first}' and '{second}' are not in strictly ascending order")]
    NotAscending {
        first: &'static str,
        second: &'static str,
    },
    #[error("migration {version:04}_{name} failed and was rolled back")]
    Failed {
        version: i32,
        name: &'static str,
        #[source]
        source: sqlx::Error,
    },
    #[error("the migration runner could not lock or read the ledger")]
    Database(#[source] sqlx::Error),
}

/// Applies every embedded migration the ledger does not list, in version order, each in its own
/// transaction with its ledger row. Returns what this run applied, which is empty when the
/// database was already current.
///
/// Before applying anything it refuses two states, as the C# runner does: an applied migration
/// whose file has changed since, and a pending migration numbered below the highest applied one.
pub async fn migrate(pool: &PgPool) -> Result<Vec<AppliedMigration>, MigrationError> {
    let migrations = embedded()?;

    // The session lock must never return to the pool with the connection, so the connection
    // leaves the pool for good. When it drops, on success, failure or cancellation alike, the
    // session ends and PostgreSQL releases the lock.
    let mut connection = pool
        .acquire()
        .await
        .map_err(MigrationError::Database)?
        .detach();
    sqlx::query("SELECT pg_advisory_lock($1)")
        .bind(MIGRATION_LOCK_KEY)
        .execute(&mut connection)
        .await
        .map_err(MigrationError::Database)?;

    let applied = read_applied(&mut connection).await?;
    verify_checksums(&migrations, &applied)?;
    verify_pending_follows_applied(&migrations, &applied)?;

    let mut done = Vec::new();
    for migration in migrations
        .iter()
        .filter(|migration| !applied.contains_key(&migration.version))
    {
        apply(&mut connection, migration).await?;
        done.push(AppliedMigration {
            version: migration.version,
            name: migration.name,
        });
    }
    Ok(done)
}

struct Migration {
    version: i32,
    name: &'static str,
    file_name: &'static str,
    sql: &'static str,
    checksum: String,
}

struct EmbeddedFile {
    file_name: &'static str,
    sql: &'static str,
}

macro_rules! embed {
    ($($file:literal),+ $(,)?) => {
        &[$(EmbeddedFile {
            file_name: $file,
            sql: include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/../../../migrations/", $file)),
        }),+]
    };
}

// Adding a migration means adding its file name here. A test compares this list with the
// directory, so a file left out fails the build's tests rather than a deployment.
const FILES: &[EmbeddedFile] = embed![
    "0001_initial_event_store.sql",
    "0002_add_outbox_global_position.sql",
    "0003_initial_read_models.sql",
    "0004_add_order_list_read_model.sql",
    "0005_add_outbox_notify_trigger.sql",
    "0006_stream_id_to_text.sql",
    "0007_add_command_idempotency.sql",
    "0008_add_delayed_commands.sql",
    "0009_add_sku_to_inventory_id_lookup.sql",
    "0010_add_order_id_to_payment_id_lookup.sql",
    "0011_add_order_list_return_state.sql",
    "0012_add_customer_summary.sql",
    "0013_add_inventory_dashboard.sql",
    "0014_add_order_detail.sql",
    "0015_add_current_user_roles.sql",
    "0016_add_events_tenant_id.sql",
    "0017_add_read_model_tenant_id.sql",
    "0018_tenant_scoped_sku_uniqueness.sql",
    "0019_tenant_scoped_command_idempotency.sql",
    "0020_tenant_scoped_delayed_commands.sql",
    "0021_create_order_throughput.sql",
    "0022_add_outbox_event_version.sql",
    "0023_add_snapshots.sql",
    "0024_tenant_scoped_order_detail_keys.sql",
    "0025_tenant_scoped_customer_summary_keys.sql",
    "0026_tenant_scoped_inventory_dashboard_keys.sql",
    "0027_tenant_scoped_order_list_keys.sql",
    "0028_tenant_scoped_order_id_to_payment_id_key.sql",
    "0029_create_inventory_sku_registry.sql",
    "0030_widen_customer_lifetime_value.sql",
    "0031_bind_command_intents.sql",
    "0032_worker_health.sql",
];

fn embedded() -> Result<Vec<Migration>, MigrationError> {
    let mut migrations: Vec<Migration> = Vec::with_capacity(FILES.len());
    for file in FILES {
        let (version, name) = parse_file_name(file.file_name)?;
        if let Some(previous) = migrations.last()
            && previous.version >= version
        {
            return Err(MigrationError::NotAscending {
                first: previous.file_name,
                second: file.file_name,
            });
        }
        migrations.push(Migration {
            version,
            name,
            file_name: file.file_name,
            sql: file.sql,
            checksum: sha256_hex(file.sql.as_bytes()),
        });
    }
    Ok(migrations)
}

// NNNN_description.sql, where the ledger's name is the description.
fn parse_file_name(file_name: &'static str) -> Result<(i32, &'static str), MigrationError> {
    let bad = || MigrationError::BadFileName { file_name };
    let stem = file_name.strip_suffix(".sql").ok_or_else(bad)?;
    let (digits, name) = stem.split_at_checked(4).ok_or_else(bad)?;
    let name = name
        .strip_prefix('_')
        .filter(|name| !name.is_empty())
        .ok_or_else(bad)?;
    if !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(bad());
    }
    let version = digits.parse().map_err(|_| bad())?;
    Ok((version, name))
}

fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

// to_regclass answers NULL, without raising, while migration 0001 has not yet created the ledger.
async fn read_applied(
    connection: &mut PgConnection,
) -> Result<BTreeMap<i32, String>, MigrationError> {
    let ledger: Option<String> =
        sqlx::query_scalar("SELECT to_regclass('event_store.schema_migrations')::text")
            .fetch_one(&mut *connection)
            .await
            .map_err(MigrationError::Database)?;
    if ledger.is_none() {
        return Ok(BTreeMap::new());
    }
    let rows: Vec<(i32, String)> =
        sqlx::query_as("SELECT version, checksum FROM event_store.schema_migrations")
            .fetch_all(&mut *connection)
            .await
            .map_err(MigrationError::Database)?;
    Ok(rows.into_iter().collect())
}

// Checksums run first, so a set that is both edited and back-filled reports the edit.
fn verify_checksums(
    migrations: &[Migration],
    applied: &BTreeMap<i32, String>,
) -> Result<(), MigrationError> {
    for migration in migrations {
        if let Some(stored) = applied.get(&migration.version)
            && *stored != migration.checksum
        {
            return Err(MigrationError::ChecksumMismatch {
                version: migration.version,
                name: migration.name,
                stored: stored.clone(),
                computed: migration.checksum.clone(),
            });
        }
    }
    Ok(())
}

// A migration back-filled below the highest applied version would run against a schema that
// later migrations already shaped. Refusing is the only safe answer; the fix is to renumber it.
fn verify_pending_follows_applied(
    migrations: &[Migration],
    applied: &BTreeMap<i32, String>,
) -> Result<(), MigrationError> {
    let Some(&highest_applied) = applied.keys().next_back() else {
        return Ok(());
    };
    match migrations.iter().find(|migration| {
        !applied.contains_key(&migration.version) && migration.version < highest_applied
    }) {
        Some(migration) => Err(MigrationError::OutOfOrder {
            version: migration.version,
            name: migration.name,
            highest_applied,
        }),
        None => Ok(()),
    }
}

async fn apply(connection: &mut PgConnection, migration: &Migration) -> Result<(), MigrationError> {
    let failed = |source| MigrationError::Failed {
        version: migration.version,
        name: migration.name,
        source,
    };
    let mut transaction = connection.begin().await.map_err(failed)?;
    // A migration file holds several statements, so it runs over the simple query protocol.
    sqlx::raw_sql(migration.sql)
        .execute(&mut *transaction)
        .await
        .map_err(failed)?;
    sqlx::query(
        "INSERT INTO event_store.schema_migrations (version, name, checksum) VALUES ($1, $2, $3)",
    )
    .bind(migration.version)
    .bind(migration.name)
    .bind(&migration.checksum)
    .execute(&mut *transaction)
    .await
    .map_err(failed)?;
    transaction.commit().await.map_err(failed)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    #[test]
    fn every_file_in_the_migrations_directory_is_embedded_and_nothing_else() {
        let directory = concat!(env!("CARGO_MANIFEST_DIR"), "/../../../migrations");
        let on_disk: BTreeSet<String> = std::fs::read_dir(directory)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .filter(|name| name.ends_with(".sql"))
            .collect();
        let embedded: BTreeSet<String> =
            FILES.iter().map(|file| file.file_name.to_owned()).collect();
        assert_eq!(embedded, on_disk);
    }

    #[test]
    fn the_embedded_set_parses_in_strictly_ascending_order() {
        let migrations = embedded().unwrap();
        assert_eq!(migrations.len(), FILES.len());
        assert_eq!(migrations[0].version, 1);
        assert_eq!(migrations[0].name, "initial_event_store");
    }

    #[test]
    fn the_checksum_is_lowercase_hex_sha256_of_the_file_bytes() {
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn file_names_outside_the_pattern_are_refused() {
        for name in [
            "001_short.sql",
            "0001-dash.sql",
            "0001_.sql",
            "00a1_letters.sql",
            "0001_no_suffix",
        ] {
            assert!(
                matches!(
                    parse_file_name(name),
                    Err(MigrationError::BadFileName { .. })
                ),
                "{name}"
            );
        }
        assert_eq!(
            parse_file_name("0042_add_things.sql").unwrap(),
            (42, "add_things")
        );
    }

    fn migration(version: i32) -> Migration {
        Migration {
            version,
            name: "m",
            file_name: "m",
            sql: "",
            checksum: format!("sum{version}"),
        }
    }

    #[test]
    fn an_edited_applied_migration_is_refused() {
        let applied = BTreeMap::from([(1, "sum1".to_owned()), (2, "edited".to_owned())]);
        let result = verify_checksums(&[migration(1), migration(2)], &applied);
        assert!(matches!(
            result,
            Err(MigrationError::ChecksumMismatch { version: 2, .. })
        ));
    }

    #[test]
    fn a_pending_migration_below_the_highest_applied_is_refused() {
        let applied = BTreeMap::from([(1, "sum1".to_owned()), (3, "sum3".to_owned())]);
        let result =
            verify_pending_follows_applied(&[migration(1), migration(2), migration(3)], &applied);
        assert!(matches!(
            result,
            Err(MigrationError::OutOfOrder {
                version: 2,
                highest_applied: 3,
                ..
            })
        ));
    }

    #[test]
    fn applied_versions_the_code_does_not_know_are_tolerated() {
        // A newer deployment may have migrated past this binary. The C# runner tolerates it too.
        let applied = BTreeMap::from([(1, "sum1".to_owned()), (99, "future".to_owned())]);
        assert!(verify_checksums(&[migration(1)], &applied).is_ok());
        assert!(verify_pending_follows_applied(&[migration(1)], &applied).is_ok());
    }
}
