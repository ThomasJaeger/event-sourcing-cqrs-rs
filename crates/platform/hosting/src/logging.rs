//! The log a host writes: lines on standard output, filtered by `RUST_LOG`, `info` when it is
//! unset.

use std::env::VarError;
use std::process::ExitCode;

use tracing_subscriber::EnvFilter;

/// sysexits' `EX_CONFIG`, the code a host exits with when a setting is refused, as the C# hosts
/// do.
pub const EX_CONFIG: u8 = 78;

/// Starts the log, or answers the code the process should exit with. A `RUST_LOG` that does not
/// read is refused once the log can say so, rather than replaced in silence.
pub fn start_logging() -> Result<(), ExitCode> {
    let (filter, refused_filter) = log_filter();
    // Only a subscriber installed earlier in this process refuses; nothing installs one.
    if tracing_subscriber::fmt()
        .with_env_filter(filter)
        .try_init()
        .is_err()
    {
        return Err(ExitCode::FAILURE);
    }
    if let Some(refusal) = refused_filter {
        tracing::error!(%refusal, "RUST_LOG is refused");
        return Err(ExitCode::from(EX_CONFIG));
    }
    Ok(())
}

/// `RUST_LOG`'s directives, or `info` when it is unset, with the reason a set value is refused.
fn log_filter() -> (EnvFilter, Option<String>) {
    match std::env::var("RUST_LOG") {
        Err(VarError::NotPresent) => (EnvFilter::new("info"), None),
        Err(VarError::NotUnicode(_)) => {
            (EnvFilter::new("info"), Some("it is not Unicode".to_owned()))
        }
        Ok(directives) => match EnvFilter::try_new(&directives) {
            Ok(filter) => (filter, None),
            Err(error) => (EnvFilter::new("info"), Some(error.to_string())),
        },
    }
}
