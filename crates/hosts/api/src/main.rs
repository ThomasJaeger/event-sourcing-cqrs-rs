//! Runs the API host until SIGINT or SIGTERM.
//!
//! The exit codes are the Workers host's: 78 (sysexits' `EX_CONFIG`) when a setting is refused,
//! 1 when the host stops on a failure, and 0 when it stops because it was asked to. Log lines go
//! to standard output, filtered by `RUST_LOG`, `info` when it is unset.

use std::process::ExitCode;

use api::Config;
use hosting::EX_CONFIG;
use kernel::{SystemClock, error_chain};

#[tokio::main]
async fn main() -> ExitCode {
    if let Err(code) = hosting::install_tls_provider().and_then(|()| hosting::start_logging()) {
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
    match api::run(&config, SystemClock, hosting::shutdown()).await {
        Ok(()) => {
            tracing::info!("stopped");
            ExitCode::SUCCESS
        }
        Err(error) => {
            tracing::error!(error = %error_chain(&error), "the host failed");
            ExitCode::FAILURE
        }
    }
}
