//! The migration runner. It keeps the C# `SqlServerMigrationRunner`'s ledger exactly: the same
//! table, the same rows, the same SHA-256 checksums over the same nine files, and the same
//! session lock. A database either implementation migrated is one the other finds up to date.
//!
//! The `.sql` files under `migrations/sqlserver/` are compiled into the binary, so a host never
//! depends on a working directory to find its schema.

use std::collections::BTreeMap;

use sha2::{Digest, Sha256};

use crate::pool::Client;
use crate::sql::{SqlError, column, only_row, text};
use crate::{PoolError, SqlServerPool};

/// The `sp_getapplock` resource the runner holds across a whole run, in both implementations.
/// Two runners started together take turns; the second finds nothing left to do.
pub const MIGRATION_LOCK_RESOURCE: &str = "esrcq_migration_runner";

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
    #[error("Migration {file_name} contains no executable statements.")]
    Empty { file_name: &'static str },
    #[error("migration {version:04}_{name} failed and was rolled back")]
    Failed {
        version: i32,
        name: &'static str,
        #[source]
        source: SqlError,
    },
    #[error("the migration runner could not lock or read the ledger")]
    Database(#[source] SqlError),
}

/// Applies every embedded migration the ledger does not list, in version order, each with its
/// ledger row in one transaction. Returns what this run applied, which is empty when the database
/// was already current.
///
/// Before applying anything it refuses two states, as the C# runner does: an applied migration
/// whose file has changed since, and a pending migration numbered below the highest applied one.
pub async fn migrate(pool: &SqlServerPool) -> Result<Vec<AppliedMigration>, MigrationError> {
    let migrations = embedded()?;
    let database = |error: PoolError| MigrationError::Database(SqlError::Pool(error));

    // The session holds the lock, so it never goes back to the pool: when it drops, on success,
    // failure or cancellation alike, the session ends and SQL Server releases the lock and rolls
    // back a migration left half applied.
    let mut session = pool.acquire().await.map_err(database)?;
    let client = session.client();
    lock(client).await.map_err(MigrationError::Database)?;
    let applied = read_applied(client)
        .await
        .map_err(MigrationError::Database)?;
    verify_checksums(&migrations, &applied)?;
    verify_pending_follows_applied(&migrations, &applied)?;

    let mut done = Vec::new();
    for migration in migrations
        .iter()
        .filter(|migration| !applied.contains_key(&migration.version))
    {
        apply(client, migration)
            .await
            .map_err(|source| MigrationError::Failed {
                version: migration.version,
                name: migration.name,
                source,
            })?;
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
    batches: Vec<String>,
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
            sql: include_str!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../../migrations/sqlserver/",
                $file
            )),
        }),+]
    };
}

// Adding a migration means adding its file name here. A test compares this list with the
// directory, so a file left out fails the build's tests rather than a deployment.
const FILES: &[EmbeddedFile] = embed![
    "0001_initial_event_store.sql",
    "0002_add_outbox.sql",
    "0003_add_command_idempotency.sql",
    "0004_add_delayed_commands.sql",
    "0005_add_outbox_event_version.sql",
    "0006_add_snapshots.sql",
    "0007_exact_idempotency_keys.sql",
    "0008_bind_command_intents.sql",
    "0009_worker_health.sql",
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
        let batches = split_on_go(file.sql);
        if batches.is_empty() {
            return Err(MigrationError::Empty {
                file_name: file.file_name,
            });
        }
        migrations.push(Migration {
            version,
            name,
            file_name: file.file_name,
            batches,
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

/// The batches of a file, split as C# splits them: `GO` alone on a line, in any case and with any
/// space around it, separates two batches, and a line that merely contains it does not. `GO` is
/// sqlcmd's separator, not T-SQL, and `CREATE SCHEMA` must open a batch of its own.
fn split_on_go(sql: &str) -> Vec<String> {
    let mut batches = Vec::new();
    let mut current = String::new();
    for line in sql.split('\n') {
        if line.trim().eq_ignore_ascii_case("GO") {
            push_unless_blank(&mut batches, &mut current);
            continue;
        }
        current.push_str(line.trim_end_matches('\r'));
        current.push('\n');
    }
    push_unless_blank(&mut batches, &mut current);
    batches
}

fn push_unless_blank(batches: &mut Vec<String>, current: &mut String) {
    let batch = std::mem::take(current);
    if !batch.trim().is_empty() {
        batches.push(batch);
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

// Session scope, as C#'s runner takes it, so the lock spans the gaps between migrations. 0 is
// granted at once and 1 after waiting; anything else means the run would not be serialized.
async fn lock(client: &mut Client) -> Result<(), SqlError> {
    let rows = client
        .query(
            "DECLARE @result int; \
             EXEC @result = sp_getapplock @Resource = @P1, @LockMode = 'Exclusive', \
                 @LockOwner = 'Session', @LockTimeout = -1; \
             SELECT @result",
            &[&MIGRATION_LOCK_RESOURCE],
        )
        .await?
        .into_first_result()
        .await?;
    match column::<i32>(&only_row(rows)?, 0)? {
        0 | 1 => Ok(()),
        result => Err(SqlError::Lock {
            resource: MIGRATION_LOCK_RESOURCE,
            result,
        }),
    }
}

// OBJECT_ID answers NULL, without raising, while migration 0001 has not yet created the ledger.
async fn read_applied(client: &mut Client) -> Result<BTreeMap<i32, String>, SqlError> {
    let probe = client
        .simple_query("SELECT OBJECT_ID('event_store.schema_migrations', 'U')")
        .await?
        .into_first_result()
        .await?;
    if only_row(probe)?.try_get::<i32, _>(0)?.is_none() {
        return Ok(BTreeMap::new());
    }
    let rows = client
        .simple_query("SELECT version, checksum FROM event_store.schema_migrations")
        .await?
        .into_first_result()
        .await?;
    rows.iter()
        .map(|row| Ok((column::<i32>(row, 0)?, text(row, 1)?)))
        .collect()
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

// Every batch of the file and the ledger row, in one transaction. SQL Server rolls DDL back, so
// a migration is all or nothing. A failure leaves the transaction open on a session that is then
// dropped, which rolls it back.
async fn apply(client: &mut Client, migration: &Migration) -> Result<(), SqlError> {
    client.begin_transaction().await?;
    for batch in &migration.batches {
        client
            .simple_query(batch.as_str())
            .await?
            .into_results()
            .await?;
    }
    client
        .execute(
            "INSERT INTO event_store.schema_migrations (version, name, checksum) \
             VALUES (@P1, @P2, @P3)",
            &[
                &migration.version,
                &migration.name,
                &migration.checksum.as_str(),
            ],
        )
        .await?;
    client.commit_transaction().await?;
    Ok(())
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    #[test]
    fn every_file_in_the_sqlserver_migrations_directory_is_embedded_and_nothing_else() {
        let directory = concat!(env!("CARGO_MANIFEST_DIR"), "/../../../migrations/sqlserver");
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
    fn the_embedded_set_parses_in_strictly_ascending_order_with_csharps_batches() {
        let migrations = embedded().unwrap();
        let batches: Vec<usize> = migrations
            .iter()
            .map(|migration| migration.batches.len())
            .collect();

        assert_eq!(migrations[0].name, "initial_event_store");
        // Pinned, so a splitter change that merges or drops a batch fails here. 0001 must split,
        // because CREATE SCHEMA has to open a batch of its own.
        assert_eq!(batches, [5, 4, 2, 4, 1, 1, 2, 2, 2]);
    }

    #[test]
    fn go_separates_batches_only_when_it_stands_alone_on_its_line() {
        let sql = "CREATE SCHEMA s;\r\n  go  \r\nSELECT 'go';\nGOTO done;\n\tGO\n\nGO\n";

        assert_eq!(
            split_on_go(sql),
            ["CREATE SCHEMA s;\n", "SELECT 'go';\nGOTO done;\n"]
        );
    }

    #[test]
    fn a_file_of_separators_alone_has_no_batch() {
        assert!(split_on_go("GO\n  \nGO\n").is_empty());
    }

    #[test]
    fn the_checksum_is_lowercase_hex_sha256_of_the_file_bytes() {
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(
            embedded().unwrap()[0].checksum,
            "1a1f8eb239feffd583f75aadc7ea3983d882ec67c4bb9ad7d54e243f8db330e8",
            "the checksum C#'s runner stores for 0001"
        );
    }

    fn migration(version: i32) -> Migration {
        Migration {
            version,
            name: "m",
            file_name: "m",
            batches: Vec::new(),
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
        let applied = BTreeMap::from([(1, "sum1".to_owned()), (99, "future".to_owned())]);
        assert!(verify_checksums(&[migration(1)], &applied).is_ok());
        assert!(verify_pending_follows_applied(&[migration(1)], &applied).is_ok());
    }
}
