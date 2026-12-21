use std::process::ExitCode;

use clap::Parser;
use codex_delegate::cli::{Cli, Command, ThreadCommand};

fn main() -> ExitCode {
    let cli = Cli::parse();

    let message = match cli.command {
        Command::Init { .. } => "init is not yet implemented",
        Command::Thread {
            action: ThreadCommand::Create { .. },
        } => "thread create is not yet implemented",
        Command::Thread {
            action: ThreadCommand::List { .. },
        } => "thread list is not yet implemented",
        Command::Run { .. } => "run is not yet implemented",
        Command::Start { .. } => "start is not yet implemented",
        Command::Wait { .. } => "wait is not yet implemented",
        Command::Status { .. } => "status is not yet implemented",
        Command::Mcp => "mcp server is not yet implemented",
    };

    eprintln!("codex-delegate: {message}");
    ExitCode::from(2)
}
