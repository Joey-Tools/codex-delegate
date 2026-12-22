use std::path::PathBuf;

use clap::{Parser, Subcommand};

use crate::bridge::BridgeCommand;

#[derive(Debug, Parser)]
#[command(
    name = "codex-delegate",
    version,
    about = "Deterministic local broker and stdio MCP server for delegating tasks to Codex Desktop"
)]
pub struct Cli {
    /// Override the configured Codex CLI executable.
    #[arg(long, global = true)]
    pub codex_bin: Option<PathBuf>,
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Initialize local configuration and register the Codex Desktop Hub thread.
    Init {
        #[arg(long)]
        hub_thread: String,
    },
    /// Manage reusable Codex Desktop worker threads.
    Thread {
        #[command(subcommand)]
        action: ThreadCommand,
    },
    /// Submit a verification task and block until completion.
    Run {
        /// Existing Codex Desktop thread ID, or "new" to spawn via Hub.
        #[arg(long)]
        thread: String,
        /// Path to a TaskRequest or TaskSpec v1 JSON file.
        #[arg(long)]
        spec: PathBuf,
        /// Optional caller idempotency key.
        #[arg(long)]
        idempotency_key: Option<String>,
        /// Optional resource lock key for tasks sharing a window/app.
        #[arg(long)]
        lock_key: Option<String>,
        /// Mark the worker finished after a terminal result that needs no user input.
        #[arg(long)]
        close: bool,
        /// Overall wait timeout in seconds.
        #[arg(long, default_value_t = 900)]
        timeout_sec: u64,
    },
    /// Submit a task asynchronously and return the job handle immediately.
    Start {
        #[arg(long)]
        thread: String,
        #[arg(long)]
        spec: PathBuf,
        #[arg(long)]
        idempotency_key: Option<String>,
        #[arg(long)]
        lock_key: Option<String>,
        /// Mark the worker finished after a terminal result that needs no user input.
        #[arg(long)]
        close: bool,
    },
    /// Wait for an existing job to finish without LLM polling.
    Wait {
        #[arg(long)]
        job_id: String,
        #[arg(long, default_value_t = 300)]
        timeout_sec: u64,
    },
    /// Inspect the persisted status and result of a job.
    Status {
        #[arg(long)]
        job_id: String,
    },
    /// Observe Copilot Desktop and Grok Build Desktop sessions.
    Bridge {
        #[command(subcommand)]
        action: BridgeCommand,
    },
    /// Run the newline-delimited JSON-RPC stdio MCP server.
    Mcp,
    #[command(hide = true)]
    ExecuteJob { job_id: String },
}

#[derive(Debug, Subcommand)]
pub enum ThreadCommand {
    /// Spawn a new native Codex Desktop thread via the configured Hub thread.
    Create {
        #[arg(long)]
        cwd: PathBuf,
        #[arg(long)]
        title: Option<String>,
        #[arg(long)]
        model: Option<String>,
        #[arg(long)]
        thinking: Option<String>,
        #[arg(long)]
        allow_projectless: bool,
    },
    /// List registered reusable threads known to codex-delegate.
    List {
        #[arg(long)]
        cwd: Option<PathBuf>,
        #[arg(long)]
        include_finished: bool,
    },
    /// Mark a worker finished and post an archive notice in Codex Desktop.
    Finish {
        #[arg(long)]
        thread: String,
        #[arg(long)]
        summary: Option<String>,
        #[arg(long)]
        no_wait: bool,
        #[arg(long, default_value_t = 60)]
        timeout_sec: u64,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_run_subcommand_defaults() {
        let cli = Cli::try_parse_from([
            "codex-delegate",
            "run",
            "--thread",
            "01a299cc-217d-70e2-b4d6-db1d8a59f5bc",
            "--spec",
            "/tmp/spec.json",
        ])
        .expect("run command should parse");

        match cli.command {
            Command::Run {
                thread,
                spec,
                timeout_sec,
                lock_key,
                idempotency_key,
                close,
            } => {
                assert_eq!(thread, "01a299cc-217d-70e2-b4d6-db1d8a59f5bc");
                assert_eq!(spec, PathBuf::from("/tmp/spec.json"));
                assert_eq!(timeout_sec, 900);
                assert!(lock_key.is_none());
                assert!(idempotency_key.is_none());
                assert!(!close);
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn parses_mcp_subcommand() {
        let cli = Cli::try_parse_from(["codex-delegate", "mcp"]).expect("mcp should parse");
        assert!(matches!(cli.command, Command::Mcp));
    }
}
