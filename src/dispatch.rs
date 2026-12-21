use std::io;
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use crate::config::Config;

#[derive(Debug, thiserror::Error)]
pub(crate) enum QueueError {
    #[error("could not launch {bin}: {source}")]
    NotStarted { bin: String, source: io::Error },
    #[error(transparent)]
    UnknownDelivery(#[from] io::Error),
}

pub(crate) fn queue(
    config: &Config,
    thread_id: &str,
    message: &str,
    deadline: Instant,
) -> Result<(), QueueError> {
    let mut child = Command::new(&config.codex_bin)
        .env("CODEX_HOME", &config.codex_home)
        .args(["queue", "--thread", thread_id, "--message", message])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|source| QueueError::NotStarted {
            bin: config.codex_bin.display().to_string(),
            source,
        })?;
    loop {
        if let Some(status) = child.try_wait()? {
            return if status.success() {
                Ok(())
            } else {
                Err(io::Error::other(format!("codex queue exited with {status}")).into())
            };
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            let _ = child.kill();
            let _ = child.wait();
            return Err(io::Error::new(io::ErrorKind::TimedOut, "codex queue timed out").into());
        }
        thread::sleep(remaining.min(Duration::from_millis(20)));
    }
}
