use std::io::{self, Write};
use std::os::unix::process::CommandExt;
use std::process::{Command as Process, ExitCode, Stdio};
use std::thread;

use clap::Parser;
use codex_delegate::broker::{Broker, BrokerError, SpawnRequest, normalize_cwd};
use codex_delegate::cli::{Cli, Command, ThreadCommand};
use codex_delegate::config::Paths;
use codex_delegate::schema::JobPhase;
use serde::Serialize;

fn main() -> ExitCode {
    let cli = Cli::parse();
    if matches!(cli.command, Command::Mcp) {
        eprintln!("codex-delegate: mcp server is not yet implemented");
        return ExitCode::from(2);
    }
    match execute(cli) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!(
                "{}",
                serde_json::json!({"error": error.kind(), "message": error.to_string()})
            );
            ExitCode::FAILURE
        }
    }
}

fn execute(cli: Cli) -> Result<(), BrokerError> {
    let paths = Paths::from_env()?;
    let broker = Broker::new(paths.clone(), cli.codex_bin);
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
            action: ThreadCommand::List { cwd },
        } => emit(&broker.list(cwd.as_deref())?),
        Command::Start {
            thread,
            spec,
            idempotency_key,
            lock_key,
        } => {
            let job = broker.submit(thread, &spec, idempotency_key, lock_key)?;
            ensure_runner(&paths, &job.job_id, job.phase)?;
            emit(&job)
        }
        Command::Run {
            thread,
            spec,
            idempotency_key,
            lock_key,
            timeout_sec,
        } => {
            if timeout_sec == 0 {
                return Err(BrokerError::Invalid(
                    "timeout_sec must be greater than zero".into(),
                ));
            }
            let job = broker.submit(thread, &spec, idempotency_key, lock_key)?;
            ensure_runner(&paths, &job.job_id, job.phase)?;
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
            ensure_runner(&paths, &job_id, job.phase)?;
            emit(&broker.wait(&job, timeout_sec)?)
        }
        Command::Status { job_id } => emit(&broker.status(&job_id)?),
        Command::ExecuteJob { job_id } => broker.execute(&job_id),
        Command::Mcp => unreachable!("handled before broker initialization"),
    }
}

fn ensure_runner(paths: &Paths, job_id: &str, phase: JobPhase) -> Result<(), BrokerError> {
    if matches!(phase, JobPhase::Completed | JobPhase::Failed) {
        return Ok(());
    }

    let mut command = Process::new(std::env::current_exe()?);
    command
        .args(["execute-job", job_id])
        .env("CODEX_DELEGATE_HOME", &paths.home)
        .env("CODEX_DELEGATE_EXCHANGE_DIR", &paths.exchange)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    // setsid is async-signal-safe. The runner must outlive the invoking CLI
    // and must not keep the caller's stdio pipes open.
    unsafe {
        command.pre_exec(|| {
            if libc::setsid() == -1 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let mut child = command.spawn().map_err(|error| BrokerError::Unfinished {
        job_id: job_id.to_owned(),
        detail: format!("could not launch runner: {error}"),
    })?;
    thread::spawn(move || {
        let _ = child.wait();
    });
    Ok(())
}

fn emit(value: &impl Serialize) -> Result<(), BrokerError> {
    let mut stdout = io::BufWriter::new(io::stdout().lock());
    serde_json::to_writer(&mut stdout, value)?;
    writeln!(stdout)?;
    stdout.flush()?;
    Ok(())
}
