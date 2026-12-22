//! The TLS provider every connection a host opens runs on.

use std::process::ExitCode;

use tokio_rustls::rustls::crypto::ring;

/// Installs `ring` as rustls's process default, or answers the code the process should exit with.
/// A host calls it before anything connects.
///
/// The build compiles a second provider, aws-lc-rs, because the SQL Server driver and the
/// KurrentDB client ask for it (ADR 0005, amendments for the two event stores). With two compiled,
/// rustls picks neither. sqlx panics when `sslmode=verify-ca` makes it ask for the default, and the
/// other two fall back to aws-lc-rs.
#[allow(
    deprecated,
    reason = "ring is the hosts' one TLS provider; ADR 0010 records the key exchange it lacks"
)]
pub fn install_tls_provider() -> Result<(), ExitCode> {
    // Only a provider installed earlier in this process refuses; nothing else installs one.
    ring::default_provider()
        .install_default()
        .map_err(|_| ExitCode::FAILURE)
}
