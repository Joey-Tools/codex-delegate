use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::config::{
    self, CachedProject, Config, Paths, private_dir, read_exchange, read_json, read_optional,
    write_json,
};
use crate::dispatch;
use crate::lock::{Locks, resource_key};
use crate::observer::{self, Correlation, Observer, ThreadInfo, Turn, marker, sanitize};
use crate::registry::{self, ThreadEntry};
use crate::schema::{
    JobPhase, ResultStatus, SCHEMA_VERSION_V1, SpawnReceipt, TaskMode, TaskResult, TaskSpec,
};

const POLL: Duration = Duration::from_millis(50);
const RESULT_GRACE: Duration = Duration::from_millis(300);
const RESULT_SCHEMA_FILE: &str = "result-schema.json";
pub const DEFAULT_TIMEOUT: u64 = 900;

#[derive(Debug, thiserror::Error)]
pub enum BrokerError {
    #[error("{0}")]
    Invalid(String),
    #[error("idempotency conflict for key {0:?}")]
    IdempotencyConflict(String),
    #[error("job {job_id}: {detail}")]
    Unfinished { job_id: String, detail: String },
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Schema(#[from] crate::schema::SchemaError),
    #[error(transparent)]
    Observer(#[from] observer::ObserverError),
    #[error(transparent)]
    Bridge(#[from] crate::bridge::BridgeError),
}

impl BrokerError {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Invalid(_) => "invalid_request",
            Self::IdempotencyConflict(_) => "idempotency_conflict",
            Self::Unfinished { .. } => "job_unfinished",
            Self::Io(_) => "io_error",
            Self::Json(_) | Self::Schema(_) => "invalid_schema",
            Self::Bridge(error) => error.kind(),
            Self::Observer(error) => match error.kind {
                observer::ErrorKind::DbMissing => "db_missing",
                observer::ErrorKind::PermissionDenied => "permission_denied",
                observer::ErrorKind::SchemaMismatch => "schema_mismatch",
                observer::ErrorKind::BusyTimeout => "busy_timeout",
                observer::ErrorKind::SqliteError => "sqlite_error",
            },
        }
    }
}

type Result<T> = std::result::Result<T, BrokerError>;

fn invalid(detail: impl Into<String>) -> BrokerError {
    BrokerError::Invalid(detail.into())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskRequest {
    pub goal: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default = "default_mode")]
    pub mode: TaskMode,
    #[serde(default)]
    pub target_cwd: Option<String>,
    #[serde(default)]
    pub allow_projectless: bool,
    #[serde(default)]
    pub target_url: Option<String>,
    #[serde(default)]
    pub target_app: Option<String>,
    #[serde(default)]
    pub steps: Vec<String>,
    #[serde(default)]
    pub assertions: Vec<String>,
    #[serde(default)]
    pub lock_key: Option<String>,
    #[serde(default = "default_timeout")]
    pub timeout_sec: u64,
}

fn default_mode() -> TaskMode {
    TaskMode::Hybrid
}

fn default_timeout() -> u64 {
    DEFAULT_TIMEOUT
}

impl TaskRequest {
    fn from_spec(spec: &TaskSpec) -> Self {
        Self {
            goal: spec.goal.clone(),
            title: None,
            mode: spec.mode,
            target_cwd: spec.target_cwd.clone(),
            allow_projectless: spec.allow_projectless,
            target_url: spec.target_url.clone(),
            target_app: spec.target_app.clone(),
            steps: spec.steps.clone(),
            assertions: spec.assertions.clone(),
            lock_key: spec.lock_key.clone(),
            timeout_sec: spec.timeout_sec,
        }
    }

    fn materialize(self, job_id: String, attempt_id: String, exchange: &Path) -> Result<TaskSpec> {
        let spec = TaskSpec {
            schema_version: SCHEMA_VERSION_V1.into(),
            job_id,
            attempt_id,
            mode: self.mode,
            goal: self.goal,
            target_cwd: self.target_cwd,
            allow_projectless: self.allow_projectless,
            target_url: self.target_url,
            target_app: self.target_app,
            steps: self.steps,
            assertions: self.assertions,
            lock_key: self.lock_key,
            timeout_sec: self.timeout_sec,
            artifacts_dir: path_string(&exchange.join("artifacts"))?,
            result_path: path_string(&exchange.join("result.json"))?,
        };
        spec.validate()?;
        Ok(spec)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SpawnRequest {
    pub cwd: Option<String>,
    pub title: Option<String>,
    pub model: Option<String>,
    pub thinking: Option<String>,
    pub allow_projectless: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobRecord {
    pub job_id: String,
    pub attempt_id: String,
    pub thread_id: String,
    pub phase: JobPhase,
    pub idempotency_key: Option<String>,
    pub lock_keys: Vec<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub dispatch_intent_recorded_at: Option<DateTime<Utc>>,
    pub correlated_turn_id: Option<String>,
    pub exchange_dir: PathBuf,
    pub archived_result_path: Option<PathBuf>,
    pub last_error: Option<String>,
    pub diagnostic_summary: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
struct Ledger {
    #[serde(flatten)]
    record: JobRecord,
    plan: Plan,
    codex: Config,
    dispatch_message: Option<String>,
    #[serde(default)]
    process_not_started: bool,
    #[serde(default)]
    terminal_turn: Option<Turn>,
    #[serde(default)]
    spawned: Option<ThreadEntry>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Plan {
    Task {
        spec: Box<TaskSpec>,
        spawn_job_id: Option<String>,
        #[serde(default)]
        title: Option<String>,
        #[serde(default)]
        close_on_complete: bool,
    },
    Spawn {
        request: SpawnRequest,
    },
    Finish,
}

#[derive(Debug, Serialize)]
pub struct JobStatus {
    #[serde(flatten)]
    pub job: JobRecord,
    pub result: Option<TaskResult>,
}

pub(crate) enum WaitOutcome {
    Finished(TaskResult),
    TimedOut {
        phase: JobPhase,
        last_error: Option<String>,
    },
    Cancelled,
}

#[derive(Debug, Serialize, Deserialize)]
struct Reservation {
    job_id: String,
    attempt_id: String,
    request_hash: String,
    canonical_request: String,
}

type Idempotency = BTreeMap<String, Reservation>;

pub struct Broker {
    paths: Paths,
    bin_override: Option<PathBuf>,
}

impl Broker {
    pub fn new(paths: Paths, bin_override: Option<PathBuf>) -> Self {
        Self {
            paths,
            bin_override,
        }
    }

    pub fn init(&self, hub_thread_id: String) -> Result<Config> {
        safe_id(&hub_thread_id)?;
        if hub_thread_id == "new" {
            return Err(invalid("Hub thread ID cannot be 'new'"));
        }
        self.paths.prepare()?;
        let _catalog = self.catalog_lock()?;
        let mut config = match read_optional::<Config>(&self.paths.config())? {
            Some(mut saved) => {
                if saved.hub_thread_id != hub_thread_id {
                    saved.project_cache.clear();
                }
                saved.hub_thread_id = hub_thread_id;
                saved
            }
            None => Config::defaults(hub_thread_id)?,
        };
        self.apply_overrides(&mut config)?;
        let idempotency = self.idempotency()?;
        let threads = registry::read(&self.paths.home)?;
        write_json(&self.paths.config(), &config)?;
        write_json(&self.paths.home.join("idempotency.json"), &idempotency)?;
        registry::write(&self.paths.home, &threads)?;
        Ok(config)
    }

    pub fn list(&self, cwd: Option<&Path>) -> Result<Vec<ThreadEntry>> {
        self.list_with_finished(cwd, false)
    }

    pub fn list_with_finished(
        &self,
        cwd: Option<&Path>,
        include_finished: bool,
    ) -> Result<Vec<ThreadEntry>> {
        let cwd = cwd.map(normalize_cwd).transpose()?;
        let threads = registry::read(&self.paths.home)?;
        Ok(threads
            .into_values()
            .filter(|entry| include_finished || entry.finished_at.is_none())
            .filter(|entry| cwd.as_ref().is_none_or(|cwd| &entry.cwd == cwd))
            .collect())
    }

    pub fn create(&self, request: SpawnRequest) -> Result<ThreadEntry> {
        self.paths.prepare()?;
        let mut ledger = self.create_spawn(new_id(), request, self.config()?)?;
        let job_id = ledger.record.job_id.clone();
        let _job = self.job_lock(&job_id, deadline(DEFAULT_TIMEOUT)?)?;
        self.drive(&mut ledger)?;
        ledger
            .spawned
            .ok_or_else(|| unfinished(&ledger.record, "spawn did not complete"))
    }

    pub fn finish_thread(
        &self,
        thread_id: String,
        summary: Option<String>,
        no_wait: bool,
        seconds: u64,
    ) -> Result<serde_json::Value> {
        self.finish_thread_with_cancel(
            thread_id,
            summary,
            no_wait,
            seconds,
            &AtomicBool::new(false),
        )?
        .ok_or_else(|| io::Error::other("finish cancelled").into())
    }

    pub(crate) fn finish_thread_with_cancel(
        &self,
        thread_id: String,
        summary: Option<String>,
        no_wait: bool,
        seconds: u64,
        cancelled: &AtomicBool,
    ) -> Result<Option<serde_json::Value>> {
        safe_id(&thread_id)?;
        let deadline = deadline(seconds)?;
        let codex = self.config()?;
        if thread_id == codex.hub_thread_id {
            return Err(invalid(
                "the configured Hub is reserved for thread creation",
            ));
        }
        let mut ledger = self.new_ledger(new_id(), new_id(), thread_id, Plan::Finish, codex);
        let thread_id = ledger.record.thread_id.clone();
        let keys = [format!("thread-{thread_id}")];
        let _lock = loop {
            if cancelled.load(Ordering::Relaxed) {
                return Ok(None);
            }
            if Instant::now() >= deadline {
                return Err(unfinished(
                    &ledger.record,
                    "thread lock acquisition timed out",
                ));
            }
            if let Some(lock) = Locks::try_acquire(&self.locks(), &keys, &ledger.record.job_id)? {
                break lock;
            }
            pause(deadline);
        };
        let mut observer = Observer::new(&ledger.codex.codex_home);
        let info = observer
            .thread(&thread_id)?
            .ok_or_else(|| invalid(format!("thread {thread_id} was not found")))?;
        verify_thread(&info, None)?;
        self.check_prior_intents(&ledger, &keys)?;
        if cancelled.load(Ordering::Relaxed) {
            return Ok(None);
        }
        let summary = summary
            .map(|value| collapse_whitespace(&value))
            .filter(|value| !value.is_empty());
        let suffix = summary
            .as_ref()
            .map_or_else(String::new, |value| format!(" ({value})"));
        let existing_title = registry::read(&self.paths.home)?
            .get(&thread_id)
            .map(|entry| entry.title.clone())
            .filter(|value| !value.trim().is_empty())
            .or_else(|| (!info.title.trim().is_empty()).then(|| info.title.clone()));
        let archivable_title = archivable_thread_title(
            existing_title.as_deref(),
            Some(info.cwd.as_str()),
            None,
            &thread_id,
        );
        let token = marker(&ledger.record.job_id, &ledger.record.attempt_id);
        let message = format!(
            "{token}\nCall mcp__codex_app__set_thread_title with source=\"codex\", threadId={}, title={} (skip silently if unavailable). \
             Do not run any other tools. Reply with ONLY the following line verbatim:\n\
             ✅ [codex-delegate] All delegated tasks completed{suffix}. Safe to archive.",
            serde_json::to_string(&thread_id)?,
            serde_json::to_string(&archivable_title)?,
        );
        self.enqueue(&mut ledger, keys.into(), message, deadline)?;
        if let Some(error) = &ledger.record.last_error {
            return Err(unfinished(&ledger.record, error));
        }
        let mut updated_info = info;
        updated_info.title = archivable_title.clone();
        self.update_thread(&thread_id, Some(updated_info), true, summary)?;
        if no_wait {
            return Ok(Some(serde_json::json!({
                "thread_id": thread_id,
                "finished": true,
                "notice_queued": true,
                "archivable_title": archivable_title,
                "safe_to_archive": true
            })));
        }
        while !cancelled.load(Ordering::Relaxed) {
            if let Some(turn) = self.poll_turn(&mut ledger, &mut observer, deadline)? {
                ledger.record.phase = JobPhase::Completed;
                self.persist(&mut ledger)?;
                return Ok(Some(serde_json::json!({
                    "thread_id": thread_id,
                    "finished": true,
                    "notice_turn_id": ledger.record.correlated_turn_id,
                    "notice_status": turn.status,
                    "archivable_title": archivable_title,
                    "safe_to_archive": true
                })));
            }
            if Instant::now() >= deadline {
                return Err(unfinished(
                    &ledger.record,
                    "archive notice did not reach a verified terminal state before the deadline",
                ));
            }
            pause(deadline);
        }
        Ok(None)
    }

    /// Persist a job and its exchange spec before an asynchronous runner can act.
    pub fn submit(
        &self,
        target: String,
        input: &Path,
        idempotency_key: Option<String>,
        lock_key: Option<String>,
    ) -> Result<JobRecord> {
        self.submit_with_close(target, input, idempotency_key, lock_key, false)
    }

    pub fn submit_with_close(
        &self,
        target: String,
        input: &Path,
        idempotency_key: Option<String>,
        lock_key: Option<String>,
        close_on_complete: bool,
    ) -> Result<JobRecord> {
        let value = serde_json::from_reader(io::BufReader::new(fs::File::open(input)?))?;
        self.submit_value(target, value, idempotency_key, lock_key, close_on_complete)
    }

    pub(crate) fn submit_value(
        &self,
        target: String,
        value: serde_json::Value,
        idempotency_key: Option<String>,
        lock_key: Option<String>,
        close_on_complete: bool,
    ) -> Result<JobRecord> {
        safe_id(&target)?;
        self.paths.prepare()?;
        let codex = self.config()?;
        if target == codex.hub_thread_id {
            return Err(invalid(
                "the configured Hub is reserved for thread creation",
            ));
        }
        let (mut request, identity) = if value.get("schema_version").is_some() {
            let spec: TaskSpec = serde_json::from_value(value)?;
            spec.validate()?;
            safe_id(&spec.job_id)?;
            safe_id(&spec.attempt_id)?;
            (
                TaskRequest::from_spec(&spec),
                Some((spec.job_id, spec.attempt_id)),
            )
        } else {
            (serde_json::from_value::<TaskRequest>(value)?, None)
        };
        request.target_cwd = request
            .target_cwd
            .as_deref()
            .map(|cwd| normalize_cwd(Path::new(cwd)))
            .transpose()?;
        if lock_key.is_some() {
            request.lock_key = lock_key;
        }
        if let Some(key) = &request.lock_key {
            resource_key(key)?;
        }
        if request.goal.trim().is_empty() {
            return Err(invalid("goal must not be empty"));
        }
        if target == "new" && request.target_cwd.is_none() && !request.allow_projectless {
            return Err(invalid(
                "a new thread requires target_cwd or explicit allow_projectless",
            ));
        }
        deadline(request.timeout_sec)?;
        if idempotency_key
            .as_deref()
            .is_some_and(|key| key.trim().is_empty())
        {
            return Err(invalid("idempotency key must not be empty"));
        }

        // Keep reservations made by older versions valid for the default behavior.
        let canonical_request = if close_on_complete {
            serde_json::to_string(&(&target, &request, close_on_complete))?
        } else {
            serde_json::to_string(&(&target, &request))?
        };
        let request_hash = fingerprint(&canonical_request);
        let _catalog = self.catalog_lock()?;
        let mut index = self.idempotency()?;
        let (mut job_id, mut attempt_id) = identity.unwrap_or_else(|| (new_id(), new_id()));
        if let Some(key) = &idempotency_key {
            if let Some(previous) = index.get(key) {
                if previous.request_hash != request_hash
                    || previous.canonical_request != canonical_request
                {
                    return Err(BrokerError::IdempotencyConflict(key.clone()));
                }
                job_id.clone_from(&previous.job_id);
                attempt_id.clone_from(&previous.attempt_id);
                if let Some(existing) = self.load_optional(&job_id)? {
                    return Ok(existing.record);
                }
            } else {
                self.require_unused(&job_id, &index)?;
                // Reserve the identity first. A retry can finish an interrupted submission
                // with exactly these IDs, before any runner is allowed to dispatch.
                index.insert(
                    key.clone(),
                    Reservation {
                        job_id: job_id.clone(),
                        attempt_id: attempt_id.clone(),
                        request_hash,
                        canonical_request,
                    },
                );
                write_json(&self.paths.home.join("idempotency.json"), &index)?;
            }
        } else {
            self.require_unused(&job_id, &index)?;
        }
        let exchange = self.paths.exchange_job(&job_id);
        let title = request.title.take();
        let spec = request.materialize(job_id.clone(), attempt_id.clone(), &exchange)?;
        let spawn_job_id = (target == "new").then(new_id);
        let mut ledger = self.new_ledger(
            job_id,
            attempt_id,
            target,
            Plan::Task {
                spec: Box::new(spec),
                spawn_job_id,
                title,
                close_on_complete,
            },
            codex,
        );
        ledger.record.idempotency_key = idempotency_key;
        let Plan::Task { spec, .. } = &ledger.plan else {
            unreachable!()
        };
        private_dir(&exchange)?;
        private_dir(&exchange.join("artifacts"))?;
        write_json(&exchange.join("spec.json"), spec)?;
        write_json(
            &exchange.join(RESULT_SCHEMA_FILE),
            &TaskResult::json_schema(),
        )?;
        self.persist(&mut ledger)?;
        Ok(ledger.record)
    }

    pub fn status(&self, job_id: &str) -> Result<JobStatus> {
        let ledger = self.load(job_id)?;
        let result = if ledger.record.archived_result_path.is_some() {
            Some(read_json(&self.paths.job(job_id).join("result.json"))?)
        } else {
            None
        };
        Ok(JobStatus {
            job: ledger.record,
            result,
        })
    }

    pub fn wait(&self, initial: &JobRecord, seconds: u64) -> Result<TaskResult> {
        match self.wait_with_cancel(initial, seconds, &AtomicBool::new(false))? {
            WaitOutcome::Finished(result) => Ok(result),
            WaitOutcome::TimedOut { last_error, .. } => {
                let detail = last_error.map_or_else(
                    || "wait timed out".to_string(),
                    |error| format!("wait timed out ({error})"),
                );
                Err(unfinished(initial, &detail))
            }
            WaitOutcome::Cancelled => unreachable!("CLI wait does not receive cancellation"),
        }
    }

    pub(crate) fn wait_with_cancel(
        &self,
        initial: &JobRecord,
        seconds: u64,
        cancelled: &AtomicBool,
    ) -> Result<WaitOutcome> {
        let deadline = deadline(seconds)?;
        loop {
            if cancelled.load(Ordering::Relaxed) {
                return Ok(WaitOutcome::Cancelled);
            }
            let status = self.status(&initial.job_id)?;
            let record = &status.job;
            if matches!(record.phase, JobPhase::Completed | JobPhase::Failed) {
                return status.result.map(WaitOutcome::Finished).ok_or_else(|| {
                    unfinished(
                        record,
                        record
                            .last_error
                            .as_deref()
                            .unwrap_or("job has no task result"),
                    )
                });
            }
            if record.updated_at != initial.updated_at {
                if let Some(error) = &record.last_error {
                    let runner = Locks::try_acquire(
                        &self.locks(),
                        &[format!("job-{}", record.job_id)],
                        &record.job_id,
                    )?;
                    if runner.is_some() {
                        return Err(unfinished(record, error));
                    }
                }
            }
            if Instant::now() >= deadline {
                return Ok(WaitOutcome::TimedOut {
                    phase: record.phase,
                    last_error: record.last_error.clone(),
                });
            }
            pause(deadline);
        }
    }

    /// Launch the same detached runner for CLI and MCP jobs. The runner takes
    /// the job lock before dispatch so repeated waits can safely request recovery.
    pub fn ensure_runner(&self, job: &JobRecord) -> Result<()> {
        if matches!(job.phase, JobPhase::Completed | JobPhase::Failed) {
            return Ok(());
        }
        let mut command = Command::new(std::env::current_exe()?);
        command
            .args(["execute-job", &job.job_id])
            .env("CODEX_DELEGATE_HOME", &self.paths.home)
            .env("CODEX_DELEGATE_EXCHANGE_DIR", &self.paths.exchange)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        // setsid is async-signal-safe. The runner outlives the caller and must
        // never keep its stdio pipes open.
        unsafe {
            command.pre_exec(|| {
                if libc::setsid() == -1 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let mut child = command
            .spawn()
            .map_err(|error| unfinished(job, &format!("could not launch runner: {error}")))?;
        thread::spawn(move || {
            let _ = child.wait();
        });
        Ok(())
    }

    /// The CLI invokes this inside an independent process. Only one runner can
    /// operate on a ledger, even when separate clients request recovery.
    pub fn execute(&self, job_id: &str) -> Result<()> {
        safe_id(job_id)?;
        let Some(_job) = Locks::try_acquire(&self.locks(), &[format!("job-{job_id}")], job_id)?
        else {
            return Ok(());
        };
        let mut ledger = self.load(job_id)?;
        self.drive(&mut ledger)
    }

    fn drive(&self, ledger: &mut Ledger) -> Result<()> {
        if matches!(ledger.record.phase, JobPhase::Completed | JobPhase::Failed) {
            return Ok(());
        }
        let seconds = match &ledger.plan {
            Plan::Task { spec, .. } => spec.timeout_sec,
            Plan::Spawn { .. } => DEFAULT_TIMEOUT,
            Plan::Finish => return Err(invalid("finish notices are managed by thread finish")),
        };
        self.drive_until(ledger, deadline(seconds)?)
    }

    fn drive_until(&self, ledger: &mut Ledger, deadline: Instant) -> Result<()> {
        if matches!(ledger.record.phase, JobPhase::Completed | JobPhase::Failed) {
            return Ok(());
        }
        if let Err(error) = self.drive_inner(ledger, deadline) {
            ledger.record.last_error = Some(sanitize(&error.to_string()));
            // The queue may have received an intent even when the CLI or observer failed.
            if ledger.process_not_started {
                ledger.record.phase = JobPhase::Failed;
            } else if ledger.record.dispatch_intent_recorded_at.is_some()
                && ledger.terminal_turn.is_none()
            {
                ledger.record.phase = JobPhase::Unknown;
            } else if matches!(&error, BrokerError::Invalid(_) | BrokerError::Schema(_)) {
                ledger.record.phase = JobPhase::Failed;
            }
            self.persist(ledger)?;
            return Err(error);
        }
        Ok(())
    }

    fn drive_inner(&self, ledger: &mut Ledger, deadline: Instant) -> Result<()> {
        if ledger.record.thread_id == "new" {
            self.resolve_child(ledger, deadline)?;
        }
        let thread_id = ledger.record.thread_id.clone();
        let mut keys = vec![format!("thread-{thread_id}")];
        if let Plan::Task { spec, .. } = &ledger.plan {
            if let Some(resource) = &spec.lock_key {
                keys.push(resource_key(resource)?);
            }
        }
        keys.sort_unstable();
        let _locks = Locks::acquire(&self.locks(), &keys, &ledger.record.job_id, deadline)?;
        let mut observer = Observer::new(&ledger.codex.codex_home);

        if ledger.record.dispatch_intent_recorded_at.is_none() {
            self.check_prior_intents(ledger, &keys)?;
            let info = observer
                .thread(&thread_id)?
                .ok_or_else(|| invalid(format!("thread {thread_id} was not found")))?;
            let mut expected_cwd = None;
            if let Plan::Task { spec, .. } = &ledger.plan {
                expected_cwd = spec.target_cwd.as_deref();
                if spec.allow_projectless
                    && expected_cwd.is_some_and(|cwd| cwd != info.cwd)
                    && registry::read(&self.paths.home)?
                        .get(&thread_id)
                        .is_some_and(|entry| {
                            entry.thread_id == info.id
                                && entry.cwd == info.cwd
                                && entry.project_id.is_none()
                                && entry.projectless_codex_home.as_ref()
                                    == Some(&ledger.codex.codex_home)
                        })
                {
                    expected_cwd = None;
                }
            }
            verify_thread(&info, expected_cwd)?;
            let reopened_title = if matches!(ledger.plan, Plan::Task { .. }) {
                self.reopen_thread_if_finished(&thread_id, &info)?
            } else {
                None
            };
            let message = self.message(ledger, reopened_title.as_deref())?;
            self.enqueue(ledger, keys, message, deadline)?;
        } else {
            // Queue presence is diagnostic only. An empty queue cannot prove
            // non-delivery because Codex consumes the row as the turn starts.
            self.inspect_queue(ledger, &mut observer)?;
        }

        if matches!(ledger.plan, Plan::Task { .. }) {
            self.finish_task(ledger, &mut observer, deadline)
        } else {
            self.finish_spawn(ledger, &mut observer, deadline)
        }
    }

    fn enqueue(
        &self,
        ledger: &mut Ledger,
        keys: Vec<String>,
        message: String,
        deadline: Instant,
    ) -> Result<()> {
        if Instant::now() >= deadline {
            return Err(unfinished(
                &ledger.record,
                "execution budget exhausted before dispatch",
            ));
        }
        ledger.record.lock_keys = keys;
        ledger.record.phase = JobPhase::Queued;
        ledger.record.dispatch_intent_recorded_at = Some(Utc::now());
        ledger.record.last_error = None;
        ledger.dispatch_message = Some(message);
        self.persist(ledger)?;
        if let Err(error) = dispatch::queue(
            &ledger.codex,
            &ledger.record.thread_id,
            ledger.dispatch_message.as_deref().expect("intent saved"),
            deadline,
        ) {
            ledger.record.last_error = Some(sanitize(&error.to_string()));
            ledger.process_not_started = matches!(error, dispatch::QueueError::NotStarted { .. });
            if ledger.process_not_started {
                ledger.record.phase = JobPhase::Failed;
            }
            self.persist(ledger)?;
            if ledger.process_not_started {
                return Err(unfinished(&ledger.record, &error.to_string()));
            }
        }
        Ok(())
    }

    fn resolve_child(&self, ledger: &mut Ledger, deadline: Instant) -> Result<()> {
        let Plan::Task {
            spec,
            spawn_job_id: Some(spawn_id),
            title,
            ..
        } = &ledger.plan
        else {
            return Err(invalid("missing spawn plan for new thread"));
        };
        let spawn_id = spawn_id.clone();
        let request = SpawnRequest {
            cwd: spec.target_cwd.clone(),
            title: Some(derive_thread_title(
                title.as_deref(),
                spec.target_cwd.as_deref(),
                Some(&spec.goal),
                &spawn_id,
            )),
            model: None,
            thinking: None,
            allow_projectless: spec.allow_projectless,
        };
        ledger.record.phase = JobPhase::Spawning;
        self.persist(ledger)?;
        let _job = self.job_lock(&spawn_id, deadline)?;
        let mut spawn = match self.load_optional(&spawn_id)? {
            Some(spawn) => spawn,
            None => self.create_spawn(spawn_id, request, ledger.codex.clone())?,
        };
        if let Err(error) = self.drive_until(&mut spawn, deadline) {
            if spawn.record.phase == JobPhase::Failed {
                ledger.record.phase = JobPhase::Failed;
            }
            return Err(error);
        }
        let Some(child) = spawn.spawned else {
            ledger.record.phase = JobPhase::Failed;
            return Err(unfinished(&spawn.record, "spawn did not produce a child"));
        };
        ledger.record.thread_id = child.thread_id;
        ledger.record.phase = JobPhase::Pending;
        self.persist(ledger)
    }

    fn finish_task(
        &self,
        ledger: &mut Ledger,
        observer: &mut Observer,
        deadline: Instant,
    ) -> Result<()> {
        let exchange_result = ledger.record.exchange_dir.join("result.json");
        let archive = self.paths.job(&ledger.record.job_id).join("result.json");
        let mut result: Option<TaskResult> = read_optional(&archive)?;
        let mut terminal = None;
        let mut grace = None;
        loop {
            let publication_error = if result.is_none() {
                match read_worker_result(ledger, &exchange_result) {
                    Ok(Some(published)) => {
                        write_json(&archive, &published)?;
                        result = Some(published);
                        ledger.record.archived_result_path = Some(archive.clone());
                        self.persist(ledger)?;
                        None
                    }
                    Ok(None) => None,
                    Err(error) => Some(sanitize(&error.to_string())),
                }
            } else {
                None
            };

            if terminal.is_none() {
                terminal = self.poll_turn(ledger, observer, deadline)?;
                if terminal.is_some() {
                    grace = Some((Instant::now() + RESULT_GRACE).min(deadline));
                }
            }
            if let Some(turn) = &terminal {
                if let Some(result) = result.as_ref() {
                    return self.complete_task(ledger, observer, &archive, result);
                }
                if grace.is_some_and(|until| Instant::now() >= until) {
                    let diagnostic =
                        match (&ledger.record.correlated_turn_id, &turn.final_agent_item_id) {
                            (Some(turn_id), Some(item_id)) => match observer.diagnostic(
                                &ledger.record.thread_id,
                                turn_id,
                                item_id,
                            ) {
                                Ok(diagnostic) => diagnostic,
                                Err(error) => Some(sanitize(&error.to_string())),
                            },
                            _ => None,
                        };
                    let status = if publication_error.is_some() || turn.status == "failed" {
                        ResultStatus::Error
                    } else {
                        ResultStatus::Incomplete
                    };
                    let reason = publication_error
                        .map(|error| format!("invalid result.json: {error}"))
                        .unwrap_or_else(|| "result.json was not published".into());
                    ledger.record.diagnostic_summary = diagnostic.clone();
                    let suffix = diagnostic
                        .map(|text| format!(" — {text}"))
                        .unwrap_or_default();
                    let summary = format!("Turn {}: {reason}{suffix}", sanitize(&turn.status));
                    let result = TaskResult {
                        schema_version: SCHEMA_VERSION_V1.into(),
                        job_id: ledger.record.job_id.clone(),
                        attempt_id: ledger.record.attempt_id.clone(),
                        thread_id: ledger.record.thread_id.clone(),
                        status,
                        summary,
                        checks: Vec::new(),
                        failed_artifacts: Vec::new(),
                        next_action_hint: None,
                    };
                    return self.complete_task(ledger, observer, &archive, &result);
                }
            }
            if Instant::now() >= deadline {
                self.inspect_queue(ledger, observer)?;
                return Err(unfinished(
                    &ledger.record,
                    if ledger.record.correlated_turn_id.is_none() {
                        "unknown_attribution: no turn matched the exact attempt marker"
                    } else {
                        "turn did not reach a verified terminal state before the execution deadline"
                    },
                ));
            }
            pause(grace.unwrap_or(deadline));
        }
    }

    fn complete_task(
        &self,
        ledger: &mut Ledger,
        observer: &mut Observer,
        archive: &Path,
        result: &TaskResult,
    ) -> Result<()> {
        result.validate_for(
            &ledger.record.job_id,
            &ledger.record.attempt_id,
            &ledger.record.thread_id,
        )?;
        write_json(archive, result)?;
        let close = matches!(
            ledger.plan,
            Plan::Task {
                close_on_complete: true,
                ..
            }
        ) && result.status != ResultStatus::BlockedNeedsUser;
        let thread_id = &ledger.record.thread_id;
        let info = if close && !registry::read(&self.paths.home)?.contains_key(thread_id) {
            // An unregistered Desktop worker was verified before dispatch.
            observer
                .thread(thread_id)?
                .filter(|info| info.source == "vscode")
        } else {
            None
        };
        self.update_thread(thread_id, info, close, None)?;
        ledger.record.archived_result_path = Some(archive.to_owned());
        ledger.record.last_error = None;
        ledger.record.phase = JobPhase::Completed;
        self.persist(ledger)
    }

    fn update_thread(
        &self,
        thread_id: &str,
        info: Option<ThreadInfo>,
        finished: bool,
        summary: Option<String>,
    ) -> Result<()> {
        let _catalog = self.catalog_lock()?;
        let mut threads = registry::read(&self.paths.home)?;
        let now = Utc::now();
        if let Some(info) = info {
            threads
                .entry(info.id.clone())
                .or_insert_with(|| ThreadEntry {
                    thread_id: info.id,
                    cwd: info.cwd,
                    title: info.title,
                    project_id: None,
                    projectless_codex_home: None,
                    created_at: now,
                    last_used_at: now,
                    label: None,
                    finished_at: None,
                    finish_summary: None,
                });
        }
        if let Some(entry) = threads.get_mut(thread_id) {
            entry.last_used_at = now;
            if finished {
                entry.finished_at.get_or_insert(now);
                entry.title = archivable_thread_title(
                    Some(entry.title.as_str()),
                    Some(entry.cwd.as_str()),
                    None,
                    &entry.thread_id,
                );
                if summary.is_some() {
                    entry.finish_summary = summary;
                }
            } else {
                entry.finished_at = None;
                entry.finish_summary = None;
                if has_archivable_prefix(&entry.title) {
                    entry.title = strip_archivable_prefix(
                        Some(entry.title.as_str()),
                        Some(entry.cwd.as_str()),
                        &entry.thread_id,
                    );
                }
            }
            registry::write(&self.paths.home, &threads)?;
        }
        Ok(())
    }

    fn reopen_thread_if_finished(
        &self,
        thread_id: &str,
        info: &ThreadInfo,
    ) -> Result<Option<String>> {
        let _catalog = self.catalog_lock()?;
        let mut threads = registry::read(&self.paths.home)?;
        let entry_retired = threads.get(thread_id).is_some_and(|entry| {
            entry.finished_at.is_some() || has_archivable_prefix(&entry.title)
        });
        let info_archivable = has_archivable_prefix(&info.title);
        if !entry_retired && !info_archivable {
            return Ok(None);
        }
        let current_title = threads
            .get(thread_id)
            .map(|entry| entry.title.as_str())
            .filter(|title| !title.trim().is_empty())
            .or_else(|| (!info.title.trim().is_empty()).then_some(info.title.as_str()));
        let restored = strip_archivable_prefix(current_title, Some(info.cwd.as_str()), thread_id);
        if let Some(entry) = threads.get_mut(thread_id) {
            entry.finished_at = None;
            entry.finish_summary = None;
            entry.title = restored.clone();
            entry.last_used_at = Utc::now();
            registry::write(&self.paths.home, &threads)?;
        }
        Ok(Some(restored))
    }

    fn finish_spawn(
        &self,
        ledger: &mut Ledger,
        observer: &mut Observer,
        deadline: Instant,
    ) -> Result<()> {
        let mut grace = None;
        let receipt_path = ledger.record.exchange_dir.join("spawn.json");
        let receipt = loop {
            if grace.is_none() && self.poll_turn(ledger, observer, deadline)?.is_some() {
                grace = Some((Instant::now() + RESULT_GRACE).min(deadline));
            }
            if let Some(until) = grace {
                let read = read_exchange::<SpawnReceipt>(&receipt_path);
                match read {
                    Ok(Some(receipt)) => {
                        receipt.validate_for(&ledger.record.job_id, &ledger.record.attempt_id)?;
                        break receipt;
                    }
                    Ok(None) if Instant::now() >= until => {
                        return Err(invalid("Hub turn ended without spawn.json"));
                    }
                    Err(error) if Instant::now() >= until => return Err(error.into()),
                    _ => {}
                }
            }
            if Instant::now() >= deadline {
                self.inspect_queue(ledger, observer)?;
                return Err(unfinished(
                    &ledger.record,
                    if ledger.record.correlated_turn_id.is_none() {
                        "unknown_attribution: no Hub turn matched the exact attempt marker"
                    } else {
                        "Hub turn did not reach a verified terminal state"
                    },
                ));
            }
            pause(grace.unwrap_or(deadline));
        };
        if !receipt.created {
            return Err(invalid(format!(
                "Hub rejected thread creation: {}",
                sanitize(
                    receipt
                        .error
                        .as_deref()
                        .unwrap_or("no project or child thread was returned")
                )
            )));
        }
        let Plan::Spawn { request } = &ledger.plan else {
            unreachable!()
        };
        let child = receipt
            .child_thread_id
            .as_deref()
            .expect("receipt validated");
        safe_id(child)?;
        if child == ledger.codex.hub_thread_id || child == "new" {
            return Err(invalid(
                "Hub receipt did not identify a separate child thread",
            ));
        }
        let project_id = receipt.project_id;
        if project_id.as_ref().is_some_and(|id| id.trim().is_empty()) {
            return Err(invalid("Hub receipt supplied an empty project ID"));
        }
        if let Some(cached) = request
            .cwd
            .as_ref()
            .and_then(|cwd| ledger.codex.project_cache.get(cwd))
        {
            if project_id.as_ref() != Some(&cached.project_id) {
                return Err(invalid(
                    "Hub receipt did not use the requested cached project",
                ));
            }
        }
        if !request.allow_projectless && project_id.is_none() {
            return Err(invalid("Hub receipt omitted the required project ID"));
        }
        let expected = if project_id.is_some() || !request.allow_projectless {
            request.cwd.as_deref()
        } else {
            None
        };
        let bootstrap = marker(&ledger.record.job_id, &ledger.record.attempt_id);
        let info = loop {
            if let Some(info) = observer.thread(child)? {
                verify_thread(&info, expected)?;
                if receipt
                    .resolved_cwd
                    .as_ref()
                    .is_some_and(|cwd| &info.cwd != cwd)
                {
                    return Err(invalid("Hub receipt cwd differs from the child thread cwd"));
                }
                let (correlation, turn) = observer.observe(child, &bootstrap)?;
                if let Correlation::Conflict { turn_ids } = correlation {
                    return Err(invalid(format!(
                        "conflict: multiple child bootstrap turns: {turn_ids:?}"
                    )));
                }
                if let Some(turn) = turn.filter(Turn::terminal) {
                    if turn.status != "completed" {
                        return Err(invalid(format!(
                            "child bootstrap ended with {}",
                            sanitize(&turn.status)
                        )));
                    }
                    break info;
                }
            }
            if Instant::now() >= deadline {
                return Err(unfinished(
                    &ledger.record,
                    "child thread or terminal bootstrap turn was not observed",
                ));
            }
            pause(deadline);
        };

        let _catalog = self.catalog_lock()?;
        let mut threads = registry::read(&self.paths.home)?;
        let entry = ThreadEntry {
            thread_id: info.id,
            cwd: info.cwd,
            title: request.title.clone().unwrap_or(info.title),
            project_id: project_id.clone(),
            projectless_codex_home: project_id
                .is_none()
                .then(|| ledger.codex.codex_home.clone()),
            created_at: threads
                .get(child)
                .map_or_else(Utc::now, |entry| entry.created_at),
            last_used_at: Utc::now(),
            label: threads.get(child).and_then(|entry| entry.label.clone()),
            finished_at: threads.get(child).and_then(|entry| entry.finished_at),
            finish_summary: threads
                .get(child)
                .and_then(|entry| entry.finish_summary.clone()),
        };
        if let Some(project_id) = project_id {
            let mut config: Config = read_json(&self.paths.config())?;
            if self.same_project_scope(&config, &ledger.codex)?
                && request.cwd.as_deref() == Some(entry.cwd.as_str())
            {
                config.project_cache.insert(
                    entry.cwd.clone(),
                    CachedProject {
                        project_id,
                        updated_at: Utc::now(),
                    },
                );
                write_json(&self.paths.config(), &config)?;
            }
        }
        threads.insert(entry.thread_id.clone(), entry.clone());
        registry::write(&self.paths.home, &threads)?;
        ledger.spawned = Some(entry);
        ledger.record.last_error = None;
        ledger.record.phase = JobPhase::Completed;
        self.persist(ledger)
    }

    fn poll_turn(
        &self,
        ledger: &mut Ledger,
        observer: &mut Observer,
        deadline: Instant,
    ) -> Result<Option<Turn>> {
        match self.observe_turn(ledger, observer) {
            Err(BrokerError::Observer(error))
                if Instant::now() < deadline
                    && matches!(
                        error.kind,
                        observer::ErrorKind::DbMissing | observer::ErrorKind::BusyTimeout
                    ) =>
            {
                let detail = sanitize(&error.to_string());
                if ledger.record.diagnostic_summary.as_ref() != Some(&detail) {
                    ledger.record.diagnostic_summary = Some(detail);
                    self.persist(ledger)?;
                }
                Ok(None)
            }
            result => result,
        }
    }

    fn observe_turn(&self, ledger: &mut Ledger, observer: &mut Observer) -> Result<Option<Turn>> {
        if let Some(turn) = &ledger.terminal_turn {
            return Ok(Some(turn.clone()));
        }
        let marker = marker(&ledger.record.job_id, &ledger.record.attempt_id);
        let (correlation, turn) = observer.observe(&ledger.record.thread_id, &marker)?;
        match correlation {
            Correlation::None => {}
            Correlation::Conflict { turn_ids } => {
                return Err(unfinished(
                    &ledger.record,
                    &format!("conflict: attempt marker matched {turn_ids:?}"),
                ));
            }
            Correlation::Matched { turn_id } => {
                let terminal = turn.as_ref().is_some_and(Turn::terminal);
                if ledger
                    .record
                    .correlated_turn_id
                    .as_ref()
                    .is_some_and(|id| id != &turn_id)
                {
                    return Err(unfinished(
                        &ledger.record,
                        "conflict: correlated turn identity changed",
                    ));
                }
                if ledger.record.correlated_turn_id.is_none() || terminal {
                    ledger.record.correlated_turn_id = Some(turn_id);
                    ledger.record.phase = JobPhase::Running;
                    ledger.terminal_turn = turn.clone().filter(Turn::terminal);
                    self.persist(ledger)?;
                }
                if terminal {
                    return Ok(turn);
                }
            }
        }
        Ok(None)
    }

    fn inspect_queue(&self, ledger: &mut Ledger, observer: &mut Observer) -> Result<()> {
        let summary = match observer.queue_count(&ledger.record.thread_id) {
            Ok(count) => format!("queue contains {count} item(s) for this thread"),
            Err(error) => format!("queue inspection failed: {}", sanitize(&error.to_string())),
        };
        ledger.record.diagnostic_summary = Some(summary);
        self.persist(ledger)
    }

    fn check_prior_intents(&self, current: &Ledger, keys: &[String]) -> Result<()> {
        for entry in fs::read_dir(self.paths.home.join("jobs"))? {
            let entry = entry?;
            if !entry.file_type()?.is_dir() {
                continue;
            }
            let Some(prior) = read_optional::<Ledger>(&entry.path().join("job.json"))? else {
                continue;
            };
            if prior.record.job_id == current.record.job_id
                || prior.record.dispatch_intent_recorded_at.is_none()
                || prior.process_not_started
                || prior.terminal_turn.is_some()
                || !prior.record.lock_keys.iter().any(|key| keys.contains(key))
            {
                continue;
            }

            let mut observer = Observer::new(&prior.codex.codex_home);
            let thread = &prior.record.thread_id;
            let queue = observer.queue_count(thread).map_or_else(
                |error| format!("queue inspection failed: {error}"),
                |count| format!("queue contains {count} item(s) for the prior thread"),
            );
            let marker = marker(&prior.record.job_id, &prior.record.attempt_id);
            let history = observer.observe(thread, &marker);
            if let Ok((Correlation::Matched { turn_id }, Some(turn))) = &history {
                if turn.terminal()
                    && prior
                        .record
                        .correlated_turn_id
                        .as_ref()
                        .is_none_or(|id| id == turn_id)
                {
                    continue;
                }
            }
            let history = match history {
                Ok((correlation, turn)) => format!(
                    "{correlation:?}, turn status: {:?}",
                    turn.map(|turn| turn.status)
                ),
                Err(error) => error.to_string(),
            };
            return Err(unfinished(
                &current.record,
                &format!(
                    "prior dispatch {} remains unresolved and shares a lock: {queue}; {history}",
                    prior.record.job_id
                ),
            ));
        }
        Ok(())
    }

    fn message(&self, ledger: &mut Ledger, reopened_title: Option<&str>) -> Result<String> {
        let marker = marker(&ledger.record.job_id, &ledger.record.attempt_id);
        if let Plan::Spawn { request } = &mut ledger.plan {
            // A pending spawn persisted before titles became mandatory may lack one.
            request.title = Some(derive_thread_title(
                request.title.as_deref(),
                request.cwd.as_deref(),
                None,
                &ledger.record.job_id,
            ));
        }
        match &ledger.plan {
            Plan::Task {
                spec,
                title,
                close_on_complete,
                ..
            } => {
                let exchange = &ledger.record.exchange_dir;
                let schema_path = exchange.join(RESULT_SCHEMA_FILE);
                // Jobs submitted by an older broker can still be awaiting their first dispatch.
                if !schema_path.try_exists()? {
                    write_json(&schema_path, &TaskResult::json_schema())?;
                }
                let job_id = &ledger.record.job_id;
                let reopen_instruction = match reopened_title {
                    Some(restored) => format!(
                        "First, restore this reopened thread's sidebar title by calling mcp__codex_app__set_thread_title \
                         with source=\"codex\", threadId={}, title={} (skip silently if unavailable). ",
                        serde_json::to_string(&ledger.record.thread_id)?,
                        serde_json::to_string(restored)?,
                    ),
                    None => String::new(),
                };
                let completion_instruction = if *close_on_complete {
                    let current_title = title.clone().or_else(|| {
                        registry::read(&self.paths.home)
                            .ok()
                            .and_then(|threads| {
                                Some(threads.get(&ledger.record.thread_id)?.title.clone())
                            })
                            .filter(|value| !value.trim().is_empty())
                    });
                    let archivable = archivable_thread_title(
                        current_title.as_deref(),
                        spec.target_cwd.as_deref(),
                        Some(spec.goal.as_str()),
                        &ledger.record.thread_id,
                    );
                    format!(
                        "After publishing result.json and finishing cleanup: if the status is NOT \"blocked_needs_user\", \
                         call mcp__codex_app__set_thread_title with source=\"codex\", threadId={}, title={} (skip silently if unavailable) \
                         and end your final assistant reply with:\n\
                         ✅ [codex-delegate] Job {job_id} finished (<status>). Safe to archive.\n\
                         If the status IS \"blocked_needs_user\", do not rename the thread and end with:\n\
                         [codex-delegate] Job {job_id} finished (blocked_needs_user). Thread kept open for follow-ups.",
                        serde_json::to_string(&ledger.record.thread_id)?,
                        serde_json::to_string(&archivable)?,
                    )
                } else {
                    format!(
                        "After publishing result.json and finishing cleanup, end your final assistant reply with the following line, \
                         replacing <status> with the exact status written in result.json:\n\
                         [codex-delegate] Job {job_id} finished (<status>). Thread kept open for follow-ups."
                    )
                };
                Ok(format!(
                    "{marker}\n{reopen_instruction}Read the TaskSpec v1 at {} and perform the task. Follow the TaskResult v1 JSON Schema and example at {}. \
                     Required fields: {}. Set schema_version to \"{SCHEMA_VERSION_V1}\", copy job_id and attempt_id from the spec, and use thread_id {}. \
                     Permitted status values: {}. Provide a nonblank summary. \
                     If included, checks is an array of objects with id, passed (boolean), and evidence. \
                     Use paths relative to the spec's artifacts_dir in failed_artifacts and put requested artifacts in that directory. \
                     Write the JSON to {} and atomically rename it to {} in the same directory. \
                     {completion_instruction}",
                    serde_json::to_string(&exchange.join("spec.json"))?,
                    serde_json::to_string(&schema_path)?,
                    serde_json::to_string(&TaskResult::REQUIRED_FIELDS)?,
                    serde_json::to_string(&ledger.record.thread_id)?,
                    serde_json::to_string(&ResultStatus::ALL)?,
                    serde_json::to_string(&exchange.join("result.json.tmp"))?,
                    serde_json::to_string(&spec.result_path)?,
                ))
            }
            Plan::Spawn { request } => {
                let config: Config = read_json(&self.paths.config())?;
                let project = if self.same_project_scope(&config, &ledger.codex)? {
                    request
                        .cwd
                        .as_ref()
                        .and_then(|cwd| config.project_cache.get(cwd))
                } else {
                    None
                };
                if let (Some(cwd), Some(project)) = (&request.cwd, project) {
                    ledger
                        .codex
                        .project_cache
                        .insert(cwd.clone(), project.clone());
                }
                let title = request.title.as_deref().expect("spawn title resolved");
                let bootstrap_prompt = format!(
                    "{marker}\nWorker session: {title}\nReply with ONLY: Ready. The broker will send the task in a separate turn."
                );
                let input = serde_json::json!({
                    "schema_version": SCHEMA_VERSION_V1,
                    "job_id": ledger.record.job_id, "attempt_id": ledger.record.attempt_id,
                    "request": request, "cached_project_id": project.map(|project| &project.project_id),
                    "bootstrap_prompt": bootstrap_prompt,
                    "spawn_path": ledger.record.exchange_dir.join("spawn.json"),
                    "temporary_path": ledger.record.exchange_dir.join("spawn.json.tmp"),
                });
                Ok(format!(
                    "{marker}\nCreate one native Codex Desktop child thread using the broker input below. \
                     If cached_project_id is present, use it for the exact requested cwd. Otherwise, when cwd is \
                     present, call mcp__codex_app__list_projects and find the exact matching local project cwd. \
                     Call mcp__codex_app__create_thread with target {{type:\"project\",projectId,environment:{{type:\"local\"}}}} \
                     for that project. Only choose a projectless target when allow_projectless is true and there \
                     is no exact local project. If projectless is forbidden and there is no match, create no thread. \
                     Use bootstrap_prompt verbatim as the entire initial user prompt. Apply title, and apply model and \
                     thinking when specified. Write one SpawnReceipt v1 with schema_version, job_id, attempt_id, \
                     created, child_thread_id, project_id, resolved_cwd and error. Use a project_id only for a project \
                     target and report the actual resolved cwd if known. For failures set created=false and include \
                     an error. Write temporary_path first and atomically rename to spawn_path.\n{}",
                    serde_json::to_string(&input)?
                ))
            }
            Plan::Finish => unreachable!("finish has its own notice prompt"),
        }
    }

    fn create_spawn(
        &self,
        job_id: String,
        mut request: SpawnRequest,
        codex: Config,
    ) -> Result<Ledger> {
        request.cwd = request
            .cwd
            .as_deref()
            .map(|cwd| normalize_cwd(Path::new(cwd)))
            .transpose()?;
        if request.cwd.is_none() && !request.allow_projectless {
            return Err(invalid(
                "spawn requires a cwd or explicit allow_projectless",
            ));
        }
        let mut ledger = self.new_ledger(
            job_id,
            new_id(),
            codex.hub_thread_id.clone(),
            Plan::Spawn { request },
            codex,
        );
        private_dir(&ledger.record.exchange_dir)?;
        self.persist(&mut ledger)?;
        Ok(ledger)
    }

    fn new_ledger(
        &self,
        job_id: String,
        attempt_id: String,
        thread_id: String,
        plan: Plan,
        mut codex: Config,
    ) -> Ledger {
        let now = Utc::now();
        let exchange_dir = self.paths.exchange_job(&job_id);
        codex.project_cache.clear();
        Ledger {
            record: JobRecord {
                job_id,
                attempt_id,
                thread_id,
                phase: JobPhase::Pending,
                idempotency_key: None,
                lock_keys: Vec::new(),
                created_at: now,
                updated_at: now,
                dispatch_intent_recorded_at: None,
                correlated_turn_id: None,
                exchange_dir,
                archived_result_path: None,
                last_error: None,
                diagnostic_summary: None,
            },
            plan,
            codex,
            dispatch_message: None,
            process_not_started: false,
            terminal_turn: None,
            spawned: None,
        }
    }

    fn persist(&self, ledger: &mut Ledger) -> Result<()> {
        let job = self.paths.job(&ledger.record.job_id);
        private_dir(&job)?;
        ledger.record.updated_at = Utc::now();
        write_json(&job.join("job.json"), ledger)?;
        Ok(())
    }

    fn load_optional(&self, job_id: &str) -> Result<Option<Ledger>> {
        safe_id(job_id)?;
        Ok(read_optional(&self.paths.job(job_id).join("job.json"))?)
    }

    fn load(&self, job_id: &str) -> Result<Ledger> {
        self.load_optional(job_id)?
            .ok_or_else(|| invalid(format!("unknown job {job_id}")))
    }

    fn idempotency(&self) -> Result<Idempotency> {
        Ok(read_optional(&self.paths.home.join("idempotency.json"))?.unwrap_or_default())
    }

    fn require_unused(&self, id: &str, index: &Idempotency) -> Result<()> {
        if index.values().any(|entry| entry.job_id == id) || self.load_optional(id)?.is_some() {
            return Err(invalid(format!("job ID {id} is already in use")));
        }
        Ok(())
    }

    fn config(&self) -> Result<Config> {
        let mut config: Config = read_optional(&self.paths.config())?
            .ok_or_else(|| invalid("broker is uninitialized; run init --hub-thread first"))?;
        self.apply_overrides(&mut config)?;
        safe_id(&config.hub_thread_id)?;
        if config.hub_thread_id == "new" {
            return Err(invalid("Hub thread ID cannot be 'new'"));
        }
        Ok(config)
    }

    fn apply_overrides(&self, config: &mut Config) -> Result<()> {
        if let Some(bin) = self.bin_override.clone() {
            config.codex_bin = config::normalize_bin(bin)?;
        }
        if let Some(home) = config::codex_home_override()? {
            if config.codex_home != home {
                config.project_cache.clear();
                config.codex_home = home;
            }
        }
        Ok(())
    }

    fn same_project_scope(&self, saved: &Config, pinned: &Config) -> Result<bool> {
        Ok(saved.hub_thread_id == pinned.hub_thread_id
            && std::path::absolute(&saved.codex_home)? == std::path::absolute(&pinned.codex_home)?)
    }

    fn locks(&self) -> PathBuf {
        self.paths.home.join("locks")
    }

    fn catalog_lock(&self) -> Result<Locks> {
        Ok(Locks::acquire(
            &self.locks(),
            &["catalog".into()],
            "catalog",
            deadline(10)?,
        )?)
    }

    fn job_lock(&self, job_id: &str, deadline: Instant) -> Result<Locks> {
        Ok(Locks::acquire(
            &self.locks(),
            &[format!("job-{job_id}")],
            job_id,
            deadline,
        )?)
    }
}

fn read_worker_result(ledger: &Ledger, path: &Path) -> Result<Option<TaskResult>> {
    let result: Option<TaskResult> = read_exchange(path)?;
    if let Some(result) = &result {
        result.validate_for(
            &ledger.record.job_id,
            &ledger.record.attempt_id,
            &ledger.record.thread_id,
        )?;
    }
    Ok(result)
}

fn verify_thread(info: &ThreadInfo, expected: Option<&str>) -> Result<()> {
    if info.source != "vscode" || info.archived {
        return Err(invalid(format!(
            "thread {} is not an active native Desktop thread",
            info.id
        )));
    }
    if let Some(expected) = expected {
        if info.cwd != expected {
            return Err(invalid(format!(
                "thread {} cwd mismatch: expected {expected:?}, found {:?}",
                info.id, info.cwd
            )));
        }
    }
    Ok(())
}

fn fingerprint(request: &str) -> String {
    // The full canonical JSON is compared too, so collisions cannot admit a different request.
    let hash = request.bytes().fold(0xcbf29ce484222325_u64, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x100000001b3)
    });
    format!("{hash:016x}")
}

fn unfinished(record: &JobRecord, fallback: &str) -> BrokerError {
    BrokerError::Unfinished {
        job_id: record.job_id.clone(),
        detail: fallback.to_string(),
    }
}

fn new_id() -> String {
    Uuid::now_v7().to_string()
}

fn collapse_whitespace(value: &str) -> String {
    value.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn first_sentence(line: &str) -> &str {
    for (offset, ch) in line.char_indices() {
        let end = offset + ch.len_utf8();
        if matches!(ch, '。' | '！' | '？')
            || (matches!(ch, '.' | '!' | '?')
                && line[end..].chars().next().is_none_or(char::is_whitespace))
        {
            return &line[..end];
        }
    }
    line
}

pub fn derive_thread_title(
    explicit_title: Option<&str>,
    cwd: Option<&str>,
    goal: Option<&str>,
    fallback_id: &str,
) -> String {
    let explicit = explicit_title
        .map(collapse_whitespace)
        .filter(|title| !title.is_empty());
    let repo = cwd
        .and_then(|cwd| Path::new(cwd).file_name()?.to_str())
        .map(collapse_whitespace)
        .filter(|repo| !repo.is_empty());
    let goal_summary = goal.and_then(|goal| {
        goal.trim()
            .split(['\n', '\r', '\u{0085}', '\u{2028}', '\u{2029}'])
            .next()
            .filter(|line| !line.is_empty())
            .map(|line| collapse_whitespace(first_sentence(line)))
    });
    let title = explicit.unwrap_or_else(|| match (repo, goal_summary) {
        (Some(repo), Some(goal)) => format!("{repo}: {goal}"),
        (None, Some(goal)) => goal,
        (Some(repo), None) => format!("Delegate: {repo}"),
        (None, None) => {
            let prefix: String = fallback_id.chars().take(8).collect();
            format!("Delegate: worker-{prefix}")
        }
    });
    truncate_title(title)
}

fn has_archivable_prefix(title: &str) -> bool {
    let collapsed = collapse_whitespace(title);
    collapsed.starts_with("✅ [Archivable] ") || collapsed.starts_with("[Archivable] ")
}

fn strip_archivable_prefix(
    current_title: Option<&str>,
    cwd: Option<&str>,
    fallback_id: &str,
) -> String {
    let cleaned = current_title.map(|value| {
        let collapsed = collapse_whitespace(value);
        collapsed
            .strip_prefix("✅ [Archivable] ")
            .or_else(|| collapsed.strip_prefix("[Archivable] "))
            .unwrap_or(&collapsed)
            .trim()
            .to_string()
    });
    derive_thread_title(
        cleaned.as_deref().filter(|value| !value.is_empty()),
        cwd,
        None,
        fallback_id,
    )
}

pub fn archivable_thread_title(
    current_title: Option<&str>,
    cwd: Option<&str>,
    goal: Option<&str>,
    fallback_id: &str,
) -> String {
    let cleaned = current_title.map(|value| {
        let collapsed = collapse_whitespace(value);
        collapsed
            .strip_prefix("✅ [Archivable] ")
            .or_else(|| collapsed.strip_prefix("[Archivable] "))
            .unwrap_or(&collapsed)
            .trim()
            .to_string()
    });
    let base = derive_thread_title(
        cleaned.as_deref().filter(|value| !value.is_empty()),
        cwd,
        goal,
        fallback_id,
    );
    truncate_title(format!("✅ [Archivable] {base}"))
}

fn truncate_title(title: String) -> String {
    if let Some((end, _)) = title.char_indices().nth(72) {
        let (ellipsis_at, _) = title[..end]
            .char_indices()
            .next_back()
            .expect("72 characters");
        format!("{}…", title[..ellipsis_at].trim_end())
    } else {
        title
    }
}

fn safe_id(id: &str) -> Result<()> {
    if id.is_empty()
        || id.len() > 128
        || !id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_".contains(&byte))
    {
        return Err(invalid(
            "IDs must contain 1–128 ASCII letters, digits, hyphens or underscores",
        ));
    }
    Ok(())
}

fn path_string(path: &Path) -> Result<String> {
    path.to_str()
        .map(str::to_owned)
        .ok_or_else(|| invalid("exchange and target paths must be UTF-8"))
}

pub fn normalize_cwd(cwd: &Path) -> Result<String> {
    if cwd.as_os_str().is_empty() {
        return Err(invalid("cwd must not be empty"));
    }
    path_string(&std::path::absolute(cwd)?)
}

fn deadline(seconds: u64) -> Result<Instant> {
    if seconds == 0 {
        return Err(invalid("timeout_sec must be greater than zero"));
    }
    Instant::now()
        .checked_add(Duration::from_secs(seconds))
        .ok_or_else(|| invalid("timeout_sec is too large"))
}

fn pause(deadline: Instant) {
    thread::sleep(POLL.min(deadline.saturating_duration_since(Instant::now())));
}

#[cfg(test)]
mod tests {
    use super::{archivable_thread_title, derive_thread_title};

    #[test]
    fn archivable_title_prefixes_idempotently_and_respects_char_limit() {
        assert_eq!(
            archivable_thread_title(
                Some("RoomTwin: verify login"),
                Some("/src/RoomTwin"),
                None,
                "1234"
            ),
            "✅ [Archivable] RoomTwin: verify login"
        );
        assert_eq!(
            archivable_thread_title(
                Some("✅ [Archivable] RoomTwin: verify login"),
                Some("/src/RoomTwin"),
                None,
                "1234"
            ),
            "✅ [Archivable] RoomTwin: verify login"
        );
        let long = archivable_thread_title(Some(&"界".repeat(80)), None, None, "1234");
        assert!(long.starts_with("✅ [Archivable] "));
        assert_eq!(long.chars().count(), 72);
        assert!(long.ends_with('…'));
    }

    #[test]
    fn explicit_title_overrides_repo_and_goal_and_collapses_whitespace() {
        assert_eq!(
            derive_thread_title(
                Some("  Check\t界面\u{3000} now\n "),
                Some("/src/app"),
                Some("A goal"),
                "1234"
            ),
            "Check 界面 now"
        );
    }

    #[test]
    fn goal_uses_first_line_and_sentence_with_optional_repo() {
        assert_eq!(
            derive_thread_title(
                Some(" \t"),
                Some("/src/my  app/"),
                Some("\n Verify\u{00a0}video. Check sound.\nMore"),
                "1234"
            ),
            "my app: Verify video."
        );
        assert_eq!(
            derive_thread_title(None, None, Some("检查画面。检查声音\n更多"), "1234"),
            "检查画面。"
        );
        assert_eq!(
            derive_thread_title(None, Some("/"), Some("Check video\r\nCheck sound"), "1234"),
            "Check video"
        );
    }

    #[test]
    fn long_multibyte_titles_are_truncated_at_character_boundaries() {
        let long = "界".repeat(90);
        assert_eq!(
            derive_thread_title(Some(&long), None, None, "1234"),
            format!("{}…", "界".repeat(71))
        );
        let title = derive_thread_title(None, Some("/app"), Some(&long), "1234");
        assert_eq!(title.chars().count(), 72);
        assert!(title.starts_with("app: 界"));
        assert!(title.ends_with('…'));
        let exact = "界".repeat(72);
        assert_eq!(derive_thread_title(Some(&exact), None, None, "1234"), exact);
    }

    #[test]
    fn falls_back_to_repo_then_worker_id() {
        assert_eq!(
            derive_thread_title(None, Some("/src/app"), Some(" "), "0123456789"),
            "Delegate: app"
        );
        assert_eq!(
            derive_thread_title(None, Some("/"), None, "0123456789"),
            "Delegate: worker-01234567"
        );
        assert_eq!(
            derive_thread_title(None, None, None, "甲乙丙丁戊己庚辛壬"),
            "Delegate: worker-甲乙丙丁戊己庚辛"
        );
    }
}
