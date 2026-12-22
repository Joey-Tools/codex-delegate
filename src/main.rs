use std::io::{self, Write};
use std::process::ExitCode;

use clap::Parser;
use codex_delegate::broker::{Broker, BrokerError, SpawnRequest, normalize_cwd};
use codex_delegate::cli::{Cli, Command, ThreadCommand};
use codex_delegate::config::Paths;
use serde::Serialize;

fn main() -> ExitCode {
    let cli = Cli::parse();
    match execute(cli) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            let response = match &error {
                BrokerError::Bridge(error) => error.response(),
                _ => serde_json::json!({"error": error.kind(), "message": error.to_string()}),
            };
            eprintln!("{response}");
            ExitCode::FAILURE
        }
    }
}

fn execute(cli: Cli) -> Result<(), BrokerError> {
    if let Command::Bridge { action } = cli.command {
        return emit(&codex_delegate::bridge::run(action)?);
    }
    let paths = Paths::from_env()?;
    let broker = Broker::new(paths, cli.codex_bin);
    match cli.command {
        Command::Init { hub_thread } => emit(&broker.init(hub_thread)?),
        Command::Thread {
            action:
                ThreadCommand::Create {
                    cwd,
                    title,
                    model,
                    thinking,
                    allow_projectless,
                },
        } => emit(&broker.create(SpawnRequest {
            cwd: Some(normalize_cwd(&cwd)?),
            title,
            model,
            thinking,
            allow_projectless,
        })?),
        Command::Thread {
            action:
                ThreadCommand::List {
                    cwd,
                    include_finished,
                },
        } => emit(&broker.list_with_finished(cwd.as_deref(), include_finished)?),
        Command::Thread {
            action:
                ThreadCommand::Finish {
                    thread,
                    summary,
                    no_wait,
                    timeout_sec,
                },
        } => emit(&broker.finish_thread(thread, summary, no_wait, timeout_sec)?),
        Command::Start {
            thread,
            spec,
            idempotency_key,
            lock_key,
            close,
        } => {
            let job = broker.submit_with_close(thread, &spec, idempotency_key, lock_key, close)?;
            broker.ensure_runner(&job)?;
            emit(&job)
        }
        Command::Run {
            thread,
            spec,
            idempotency_key,
            lock_key,
            timeout_sec,
            close,
        } => {
            if timeout_sec == 0 {
                return Err(BrokerError::Invalid(
                    "timeout_sec must be greater than zero".into(),
                ));
            }
            let job = broker.submit_with_close(thread, &spec, idempotency_key, lock_key, close)?;
            broker.ensure_runner(&job)?;
            emit(&broker.wait(&job, timeout_sec)?)
        }
        Command::Wait {
            job_id,
            timeout_sec,
        } => {
            if timeout_sec == 0 {
                return Err(BrokerError::Invalid(
                    "timeout_sec must be greater than zero".into(),
                ));
            }
            let job = broker.status(&job_id)?.job;
            broker.ensure_runner(&job)?;
            emit(&broker.wait(&job, timeout_sec)?)
        }
        Command::Status { job_id } => emit(&broker.status(&job_id)?),
        Command::ExecuteJob { job_id } => broker.execute(&job_id),
        Command::Mcp => codex_delegate::mcp::serve(broker),
        Command::Bridge { .. } => unreachable!("bridge handled before broker initialization"),
    }
}

fn emit(value: &impl Serialize) -> Result<(), BrokerError> {
    let mut stdout = io::BufWriter::new(io::stdout().lock());
    serde_json::to_writer(&mut stdout, value)?;
    writeln!(stdout)?;
    stdout.flush()?;
    Ok(())
}
