//! Runs the Workers host until SIGINT or SIGTERM, or with `--status`, reports what its lanes have
//! left to do and exits.
//!
//! The exit codes are C#'s: 78 (sysexits' `EX_CONFIG`) when a setting is refused, 1 when the
//! worker stops on a failure, and 0 when it stops because it was asked to. Log lines go to
//! standard output, filtered by `RUST_LOG`, `info` when it is unset.
//!
//! `--status` writes no log, so its report is the one line on standard output. It exits 0 when
//! the worker needs nothing, 2 when it needs attention, 3 when the check could not tell, 1 when it
//! fails, 78 when a setting is refused, and 64 (`EX_USAGE`) when another argument comes with it, as
//! C#'s does. Every reason goes to standard error.

use std::ffi::OsString;
use std::io::{self, Write as _};
use std::process::ExitCode;

use hosting::EX_CONFIG;
use kernel::{SystemClock, error_chain};
use workers::Config;

/// sysexits' `EX_USAGE`, C#'s exit code for `--status` with another argument.
const EX_USAGE: u8 = 64;

#[tokio::main]
async fn main() -> ExitCode {
    if let Err(code) = hosting::install_tls_provider() {
        return code;
    }
    // C# looks for the flag anywhere and compares it exactly, so `--STATUS` runs the worker.
    let arguments: Vec<OsString> = std::env::args_os().skip(1).collect();
    if arguments.iter().any(|argument| argument == "--status") {
        return status(&arguments).await;
    }
    if let Err(code) = hosting::start_logging() {
        return code;
    }
    let config = match Config::from_env() {
        Ok(config) => config,
        Err(error) => {
            tracing::error!(error = %error_chain(&error), "the configuration is refused");
            return ExitCode::from(EX_CONFIG);
        }
    };
    tracing::info!(?config, "starting");
    match workers::run(&config, SystemClock, hosting::shutdown()).await {
        Ok(()) => {
            tracing::info!("stopped");
            ExitCode::SUCCESS
        }
        Err(error) => {
            tracing::error!(error = %error_chain(&error), "the worker failed");
            ExitCode::FAILURE
        }
    }
}

/// `--status` in C#'s order: the settings first, then the arguments, then one check, which
/// SIGINT or SIGTERM cuts short.
async fn status(arguments: &[OsString]) -> ExitCode {
    let config = match Config::from_env() {
        Ok(config) => config,
        Err(error) => return refuse(&error_chain(&error), EX_CONFIG),
    };
    if arguments.len() != 1 {
        return refuse("Usage: workers --status", EX_USAGE);
    }
    let health = match workers::status::check(&config, SystemClock, hosting::shutdown()).await {
        Ok(health) => health,
        Err(error) => {
            return refuse(
                &format!(
                    "Worker status unavailable ({}). Check configuration, migrations and \
                     connectivity.",
                    error_chain(&error)
                ),
                1,
            );
        }
    };
    let written = health
        .to_json()
        .map_err(io::Error::from)
        .and_then(|report| {
            let mut stdout = io::stdout().lock();
            writeln!(stdout, "{report}")?;
            stdout.flush()
        });
    match written {
        Ok(()) => ExitCode::from(health.exit_code()),
        // A monitor that reads no report gets no status either.
        Err(error) => refuse(
            &format!("The worker status report could not be written ({error})."),
            1,
        ),
    }
}

/// Says why on standard error and answers `code`. When standard error is closed as well, the
/// code is all that is left to say it, and it does.
fn refuse(reason: &str, code: u8) -> ExitCode {
    writeln!(io::stderr().lock(), "{reason}").unwrap_or_default();
    ExitCode::from(code)
}
