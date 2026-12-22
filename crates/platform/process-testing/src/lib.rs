//! A host's binary run as an operator runs it, its log lines read as they come, for the process
//! tests of every host. Only ever a dev-dependency (ADR 0010).
//!
//! A wait that runs out fails the test that asked for it, with everything the process said, so
//! a test reads as the operator's steps and nothing else.

#![allow(
    clippy::expect_used,
    clippy::panic,
    reason = "test support: a broken assumption fails the test that relied on it, at its step"
)]

use std::ffi::OsStr;
use std::fmt;
use std::io::{BufRead, BufReader};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::time::{Duration, Instant};

/// How long any one step waits for the process.
const PATIENCE: Duration = Duration::from_secs(20);

/// A binary running with nothing in its environment but the settings it was started with, its
/// standard output read line by line as it comes. Dropping it kills the process, so a failed test
/// leaves nothing running.
pub struct Running {
    child: Child,
    lines: Receiver<String>,
    seen: Vec<String>,
}

impl Running {
    /// Starts `binary`, such as `env!("CARGO_BIN_EXE_api")`, with `settings` as its whole
    /// environment. Its standard error goes to the test's.
    pub fn start(binary: &str, settings: &[(&str, &OsStr)]) -> Self {
        let mut child = Command::new(binary)
            .env_clear()
            .envs(settings.iter().copied())
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("the binary should start");
        let stdout = child
            .stdout
            .take()
            .expect("standard output should be piped");
        let (send, lines) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { break };
                if send.send(line).is_err() {
                    break;
                }
            }
        });
        Self {
            child,
            lines,
            seen: Vec::new(),
        }
    }

    /// Reads lines until one contains `text`, for up to twenty seconds, and answers that line.
    pub fn wait_for(&mut self, text: &str) -> String {
        let deadline = Instant::now() + PATIENCE;
        loop {
            match self
                .lines
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            {
                Ok(line) => {
                    let found = line.contains(text);
                    self.seen.push(line.clone());
                    if found {
                        return line;
                    }
                }
                Err(RecvTimeoutError::Timeout) => {
                    panic!(
                        "no line said {text:?} within twenty seconds:\n{}",
                        self.output()
                    )
                }
                Err(RecvTimeoutError::Disconnected) => {
                    panic!(
                        "the process exited before it said {text:?}:\n{}",
                        self.output()
                    )
                }
            }
        }
    }

    /// Sends the signal `name`, such as `INT` or `TERM`.
    pub fn signal(&self, name: &str) {
        let sent = Command::new("kill")
            .arg(format!("-{name}"))
            .arg(self.child.id().to_string())
            .status()
            .expect("kill should run");
        assert!(sent.success(), "kill -{name} failed: {sent}");
    }

    /// Waits up to twenty seconds for the process to exit, then reads what it said last.
    pub fn exit_status(&mut self) -> ExitStatus {
        let deadline = Instant::now() + PATIENCE;
        let status = loop {
            if let Some(status) = self
                .child
                .try_wait()
                .expect("the process's status should read")
            {
                break status;
            }
            assert!(
                Instant::now() < deadline,
                "the process did not exit within twenty seconds:\n{}",
                self.output()
            );
            std::thread::sleep(Duration::from_millis(20));
        };
        // The pipe closes with the process, which ends the reader.
        while let Ok(line) = self.lines.recv_timeout(Duration::from_secs(5)) {
            self.seen.push(line);
        }
        status
    }

    /// Every line read so far.
    pub fn output(&self) -> String {
        self.seen.join("\n")
    }
}

impl fmt::Debug for Running {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Running")
            .field("pid", &self.child.id())
            .finish_non_exhaustive()
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        // Already exited when the test passed; killed when it failed first.
        self.child.kill().unwrap_or_default();
        self.child.wait().map(drop).unwrap_or_default();
    }
}
