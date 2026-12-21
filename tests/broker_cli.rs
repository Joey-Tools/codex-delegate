mod support;

use std::fs;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::thread;
use std::time::{Duration, Instant};

use codex_delegate::broker::Broker;
use codex_delegate::config::Paths;
use codex_delegate::lock::Locks;
use codex_delegate::schema::TaskResult;
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use support::{HISTORY_DDL, QUEUE_DDL, STATE_DDL, wal_db};

struct Fixture {
    temp: tempfile::TempDir,
    state: Connection,
    history: Connection,
    _queue: Connection,
}

impl Fixture {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let state = wal_db(temp.path(), "state_5.sqlite", STATE_DDL);
        let history = wal_db(temp.path(), "thread_history_1.sqlite", HISTORY_DDL);
        let queue = wal_db(temp.path(), "queue_1.sqlite", QUEUE_DDL);
        let fixture = Self {
            temp,
            state,
            history,
            _queue: queue,
        };
        let bin = fixture.path("codex-fake");
        fs::write(&bin, include_str!("support/fake-codex.sh")).unwrap();
        fs::set_permissions(&bin, fs::Permissions::from_mode(0o700)).unwrap();
        for thread_id in ["hub", "worker", "other"] {
            fixture
                .state
                .execute(
                    "INSERT INTO threads VALUES (?1, 'vscode', ?2, ?1, 0)",
                    params![thread_id, fixture.temp.path().to_str().unwrap()],
                )
                .unwrap();
        }
        let config = fixture.ok(&[
            "--codex-bin",
            bin.to_str().unwrap(),
            "init",
            "--hub-thread",
            "hub",
        ]);
        assert_eq!(config["hub_thread_id"], "hub");
        for name in ["broker", "exchange", "exchange/jobs"] {
            assert_eq!(
                fixture.path(name).metadata().unwrap().permissions().mode() & 0o777,
                0o700
            );
        }
        fixture
    }

    fn path(&self, name: &str) -> PathBuf {
        self.temp.path().join(name)
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_codex-delegate"));
        command
            .args(args)
            .env("CODEX_DELEGATE_HOME", self.path("broker"))
            .env("CODEX_DELEGATE_EXCHANGE_DIR", self.path("exchange"))
            .env("CODEX_HOME", self.temp.path())
            .env("FAKE_TEST_EXE", std::env::current_exe().unwrap());
        command
    }

    fn ok(&self, args: &[&str]) -> Value {
        let output = self.command(args).output().unwrap();
        success(output)
    }

    fn spec(&self, request: Value) -> PathBuf {
        let path = self.path("input.json");
        fs::write(&path, serde_json::to_vec(&request).unwrap()).unwrap();
        path
    }

    fn submit(&self, verb: &str, target: &str, request: Value, extras: &[&str]) -> Value {
        let input = self.spec(request);
        let mut args = vec![verb, "--thread", target, "--spec", input.to_str().unwrap()];
        args.extend_from_slice(extras);
        self.ok(&args)
    }

    fn status(&self, id: &str) -> Value {
        self.ok(&["status", "--job-id", id])
    }

    fn wait(&self, id: &str) -> Value {
        self.ok(&["wait", "--job-id", id, "--timeout-sec", "5"])
    }

    fn dispatches(&self) -> String {
        fs::read_to_string(self.path("dispatches")).unwrap_or_default()
    }

    fn finish_turn(&self, thread: &str) {
        assert_eq!(self.history.execute(
            "UPDATE thread_turns SET status = 'completed' WHERE thread_id = ?1 AND status = 'inProgress'",
            [thread],
        ).unwrap(), 1);
    }
}

fn success(output: Output) -> Value {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        output.stderr.is_empty(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

fn eventually(mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !condition() {
        assert!(Instant::now() < deadline, "condition did not become true");
        thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn run_materializes_request_and_reuses_same_normalized_idempotency_key() {
    let f = Fixture::new();
    let result = f.submit(
        "run",
        "worker",
        json!({"goal":"verify the page"}),
        &[
            "--idempotency-key",
            "request",
            "--lock-key",
            "tab/1",
            "--timeout-sec",
            "5",
        ],
    );
    assert_eq!(result["status"], "pass");
    let id = result["job_id"].as_str().unwrap();
    let canonical: Value = serde_json::from_slice(
        &fs::read(f.path(&format!("exchange/jobs/{id}/spec.json"))).unwrap(),
    )
    .unwrap();
    assert_eq!(canonical["schema_version"], "v1");
    assert_eq!(canonical["attempt_id"], result["attempt_id"]);
    assert_eq!(canonical["lock_key"], "tab/1");
    let status = f.status(id);
    assert_eq!(status["phase"], "completed");
    assert_eq!(
        status["lock_keys"],
        json!(["resource-tab%2F1", "thread-worker"])
    );
    assert_eq!(status["result"], result);
    assert!(status["dispatch_intent_recorded_at"].is_string());

    let hit = f.submit(
        "start",
        "worker",
        json!({
            "timeout_sec":900, "mode":"hybrid", "allow_projectless":false,
            "lock_key":"tab/1", "goal":"verify the page",
        }),
        &["--idempotency-key", "request"],
    );
    assert_eq!(hit["job_id"], id);
    assert_eq!(f.dispatches().lines().count(), 1);

    let input = f.spec(json!({"goal":"different goal", "lock_key":"tab/1"}));
    let conflict = f
        .command(&[
            "run",
            "--thread",
            "worker",
            "--spec",
            input.to_str().unwrap(),
            "--idempotency-key",
            "request",
        ])
        .output()
        .unwrap();
    assert!(!conflict.status.success());
    assert!(conflict.stdout.is_empty());
    let error: Value = serde_json::from_slice(&conflict.stderr).unwrap();
    assert_eq!(error["error"], "idempotency_conflict");
    assert_eq!(f.dispatches().lines().count(), 1);
}

#[test]
fn worker_receives_the_result_schema_and_inline_contract() {
    let f = Fixture::new();
    let result = f.submit("run", "worker", json!({"goal":"verify the page"}), &[]);
    let job = result["job_id"].as_str().unwrap();
    let schema_path = f.path(&format!("exchange/jobs/{job}/result-schema.json"));
    let schema: Value = serde_json::from_slice(&fs::read(&schema_path).unwrap()).unwrap();
    let required = [
        "schema_version",
        "job_id",
        "attempt_id",
        "thread_id",
        "status",
        "summary",
    ];
    let statuses = [
        "pass",
        "fail",
        "blocked_needs_user",
        "incomplete",
        "timeout",
        "error",
    ];
    assert_eq!(schema["required"], json!(required));
    assert_eq!(schema["properties"]["status"]["enum"], json!(statuses));
    assert_eq!(
        schema["properties"]["checks"]["items"]["required"],
        json!(["id", "passed", "evidence"])
    );
    assert_eq!(
        schema["properties"]["checks"]["items"]["properties"]["passed"]["type"],
        "boolean"
    );
    let artifact = &schema["properties"]["failed_artifacts"]["items"];
    assert_eq!(artifact["type"], "string");
    assert!(
        artifact["description"]
            .as_str()
            .unwrap()
            .contains("relative")
    );

    let example = &schema["examples"][0];
    let decoded: TaskResult = serde_json::from_value(example.clone()).unwrap();
    decoded
        .validate_for("example-job", "example-attempt", "example-thread")
        .unwrap();
    for field in required {
        let mut missing = example.clone();
        missing.as_object_mut().unwrap().remove(field);
        assert!(
            serde_json::from_value::<TaskResult>(missing).is_err(),
            "{field}"
        );
    }
    let mut minimal = example.clone();
    minimal
        .as_object_mut()
        .unwrap()
        .retain(|field, _| required.contains(&field.as_str()));
    for status in statuses {
        minimal["status"] = json!(status);
        serde_json::from_value::<TaskResult>(minimal.clone()).unwrap();
    }
    minimal["status"] = json!("success");
    assert!(serde_json::from_value::<TaskResult>(minimal).is_err());

    let ledger: Value =
        serde_json::from_slice(&fs::read(f.path(&format!("broker/jobs/{job}/job.json"))).unwrap())
            .unwrap();
    let message = ledger["dispatch_message"].as_str().unwrap();
    let path = serde_json::to_string(&schema_path).unwrap();
    let fields = serde_json::to_string(&required).unwrap();
    let statuses = serde_json::to_string(&statuses).unwrap();
    assert!(message.contains(&path));
    assert!(message.contains(&format!("Required fields: {fields}.")));
    assert!(message.contains(&format!("Permitted status values: {statuses}.")));
}

#[test]
fn start_archives_early_but_keeps_resource_and_thread_locks() {
    let f = Fixture::new();
    let job = f.submit(
        "start",
        "worker",
        json!({"goal":"early", "lock_key":"shared"}),
        &[],
    );
    let id = job["job_id"].as_str().unwrap();
    eventually(|| {
        let status = f.status(id);
        status["result"]["status"] == "pass" && status["phase"] == "running"
    });
    let locks = f.path("broker/locks");
    for key in ["thread-worker", "resource-shared"] {
        assert!(
            Locks::try_acquire(&locks, &[key.into()], "probe")
                .unwrap()
                .is_none()
        );
    }
    let second = f.submit(
        "start",
        "other",
        json!({"goal":"follow up", "lock_key":"shared"}),
        &[],
    );
    assert_eq!(f.dispatches().lines().count(), 1);
    f.finish_turn("worker");
    assert_eq!(f.wait(id)["status"], "pass");
    assert_eq!(f.wait(second["job_id"].as_str().unwrap())["status"], "pass");
    assert_eq!(f.status(id)["phase"], "completed");
    assert_eq!(f.dispatches().lines().count(), 2);
}

#[test]
fn accepts_full_spec_and_synthesizes_missing_and_invalid_results() {
    let f = Fixture::new();
    let result = f.submit(
        "run",
        "worker",
        json!({
            "schema_version": "v1", "job_id":"caller-job", "attempt_id":"caller-attempt",
            "mode":"browser", "goal":"missing", "artifacts_dir":"/caller/artifacts",
            "result_path":"/caller/result.json", "timeout_sec":5
        }),
        &["--timeout-sec", "5"],
    );
    assert_eq!(result["status"], "incomplete");
    assert_eq!(result["job_id"], "caller-job");
    assert_eq!(result["attempt_id"], "caller-attempt");
    assert!(
        result["summary"]
            .as_str()
            .unwrap()
            .contains("bounded diagnostic")
    );
    assert_eq!(
        f.status("caller-job")["diagnostic_summary"],
        "bounded diagnostic"
    );
    let canon: Value =
        serde_json::from_slice(&fs::read(f.path("exchange/jobs/caller-job/spec.json")).unwrap())
            .unwrap();
    assert_eq!(
        canon["result_path"],
        f.path("exchange/jobs/caller-job/result.json")
            .to_str()
            .unwrap()
    );

    let result = f.submit(
        "run",
        "worker",
        json!({"goal":"invalid"}),
        &["--timeout-sec", "5"],
    );
    assert_eq!(result["status"], "error");
    assert!(
        result["summary"]
            .as_str()
            .unwrap()
            .contains("invalid result.json")
    );
}

#[test]
fn hub_create_checks_project_cwd_and_new_waits_for_child_bootstrap() {
    let f = Fixture::new();
    let cwd = f.path("registered");
    fs::create_dir(&cwd).unwrap();
    let cwd = cwd.to_str().unwrap();
    let worker = f.ok(&[
        "thread",
        "create",
        "--cwd",
        cwd,
        "--title",
        "Worker one",
        "--model",
        "test-model",
        "--thinking",
        "high",
    ]);
    assert_eq!(worker["title"], "Worker one");
    assert_eq!(worker["cwd"], cwd);
    assert_eq!(worker["project_id"], "local-project");
    assert_eq!(f.ok(&["thread", "list", "--cwd", cwd]), json!([worker]));
    let config: Value =
        serde_json::from_slice(&fs::read(f.path("broker/config.json")).unwrap()).unwrap();
    assert_eq!(config["project_cache"][cwd]["project_id"], "local-project");

    let new_job = f.submit(
        "start",
        "new",
        json!({"goal":"check new worker", "target_cwd":cwd}),
        &[],
    );
    let new_id = new_job["job_id"].as_str().unwrap();
    assert_eq!(f.wait(new_id)["status"], "pass");

    let hold_cwd = f.path("hold-bootstrap");
    fs::create_dir(&hold_cwd).unwrap();
    let job = f.submit(
        "start",
        "new",
        json!({"goal":"after bootstrap", "target_cwd":hold_cwd}),
        &[],
    );
    let mut child_id = None;
    eventually(|| {
        child_id = f
            .state
            .query_row(
                "SELECT id FROM threads WHERE cwd = ?1",
                [hold_cwd.to_str().unwrap()],
                |row| row.get::<_, String>(0),
            )
            .ok();
        child_id.is_some()
    });
    let child_id = child_id.unwrap();
    eventually(|| {
        f.history
            .query_row(
                "SELECT count(*) FROM thread_turns WHERE thread_id = ?1 AND status = 'inProgress'",
                [&child_id],
                |row| row.get::<_, u64>(0),
            )
            .unwrap()
            == 1
    });
    assert!(
        !f.dispatches()
            .lines()
            .any(|line| line.starts_with(&child_id))
    );
    assert!(
        Locks::try_acquire(&f.path("broker/locks"), &["thread-hub".into()], "probe")
            .unwrap()
            .is_none()
    );
    f.finish_turn(&child_id);
    assert_eq!(
        f.wait(job["job_id"].as_str().unwrap())["thread_id"],
        child_id
    );

    for (name, reason) in [
        ("unregistered", "no exact local project"),
        ("wrong-cwd", "cwd mismatch"),
    ] {
        let cwd = f.path(name);
        fs::create_dir(&cwd).unwrap();
        let failed = f
            .command(&["thread", "create", "--cwd", cwd.to_str().unwrap()])
            .output()
            .unwrap();
        assert!(!failed.status.success());
        assert!(failed.stdout.is_empty());
        assert!(String::from_utf8_lossy(&failed.stderr).contains(reason));
    }
    let projectless = f.ok(&[
        "thread",
        "create",
        "--cwd",
        f.path("unregistered").to_str().unwrap(),
        "--allow-projectless",
    ]);
    assert!(projectless["project_id"].is_null());
    assert_eq!(f.ok(&["thread", "list"]).as_array().unwrap().len(), 4);
}

#[test]
fn cwd_mismatch_only_allows_a_verified_projectless_worker() {
    let f = Fixture::new();
    let project_a = f.path("project-a");
    let project_b = f.path("project-b");
    let unregistered = f.path("unregistered");
    for path in [&project_a, &project_b, &unregistered] {
        fs::create_dir(path).unwrap();
    }
    let project_worker = f.ok(&["thread", "create", "--cwd", project_b.to_str().unwrap()]);
    assert_eq!(project_worker["project_id"], "local-project");
    let fallback = f.ok(&[
        "thread",
        "create",
        "--cwd",
        unregistered.to_str().unwrap(),
        "--allow-projectless",
    ]);
    assert!(fallback["project_id"].is_null());
    assert_ne!(fallback["cwd"], project_a.to_str().unwrap());
    let fallback = fallback["thread_id"].as_str().unwrap();
    let request = json!({
        "goal": "check project A",
        "target_cwd": project_a,
        "allow_projectless": true,
        "timeout_sec": 5
    });

    let dispatches_before = f.dispatches();
    for thread in [project_worker["thread_id"].as_str().unwrap(), "worker"] {
        let input = f.spec(request.clone());
        let output = f
            .command(&["run", "--thread", thread, "--spec", input.to_str().unwrap()])
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("cwd mismatch"));
    }
    assert_eq!(f.dispatches(), dispatches_before);

    let result = f.submit("run", fallback, request, &[]);
    assert_eq!(result["thread_id"], fallback);
    assert_eq!(result["status"], "pass");
}

#[test]
fn recovers_after_runner_death_without_reenqueuing_or_releasing_the_resource_early() {
    let f = Fixture::new();
    let input = f.spec(json!({"goal":"early", "lock_key":"recovery"}));
    let broker = Broker::new(
        Paths {
            home: f.path("broker"),
            exchange: f.path("exchange"),
        },
        None,
    );
    let job = broker
        .submit("worker".into(), &input, Some("recover".into()), None)
        .unwrap();
    let mut runner = f.command(&["execute-job", &job.job_id]).spawn().unwrap();
    eventually(|| f.status(&job.job_id)["result"]["status"] == "pass");
    runner.kill().unwrap();
    runner.wait().unwrap();
    let second = f.submit(
        "start",
        "other",
        json!({"goal":"follow up","lock_key":"recovery"}),
        &[],
    );
    let second_id = second["job_id"].as_str().unwrap();
    eventually(|| {
        f.status(second_id)["last_error"]
            .as_str()
            .is_some_and(|error| error.contains("prior dispatch"))
    });
    assert_eq!(f.dispatches().lines().count(), 1);
    f.finish_turn("worker");
    assert_eq!(f.wait(&job.job_id)["status"], "pass");
    assert_eq!(f.wait(second_id)["status"], "pass");
    assert_eq!(f.dispatches().lines().count(), 2);
}

#[test]
fn reports_unknown_attribution_when_queue_entry_has_no_turn() {
    let f = Fixture::new();
    let job = f.submit(
        "start",
        "worker",
        json!({
            "goal": "unattributed", "timeout_sec": 1,
        }),
        &[],
    );
    let id = job["job_id"].as_str().unwrap();
    eventually(|| f.status(id)["phase"] == "unknown");
    let status = f.status(id);
    assert!(
        status["last_error"]
            .as_str()
            .unwrap()
            .contains("unknown_attribution")
    );
    assert!(status["correlated_turn_id"].is_null());
    assert!(status["result"].is_null());
    assert_eq!(
        status["diagnostic_summary"],
        "queue contains 1 item(s) for this thread"
    );
    assert_eq!(f.dispatches().lines().count(), 1);
}

#[test]
fn nonexistent_cli_fails_without_blocking_a_later_dispatch() {
    let f = Fixture::new();
    let input = f.spec(json!({"goal":"not started"}));
    let bin = f.path("not-an-executable");
    let failed = f
        .command(&[
            "run",
            "--thread",
            "worker",
            "--spec",
            input.to_str().unwrap(),
            "--codex-bin",
            bin.to_str().unwrap(),
            "--timeout-sec",
            "5",
        ])
        .output()
        .unwrap();
    assert!(!failed.status.success());
    assert!(String::from_utf8_lossy(&failed.stderr).contains("could not launch"));
    assert!(f.dispatches().is_empty());
    let result = f.submit(
        "run",
        "worker",
        json!({"goal":"verify the page"}),
        &["--timeout-sec", "5"],
    );
    assert_eq!(result["status"], "pass");
}

#[test]
fn mcp_stub_exits_two_without_stdout() {
    let output = Command::new(env!("CARGO_BIN_EXE_codex-delegate"))
        .arg("mcp")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert!(output.stdout.is_empty());
    assert!(!output.stderr.is_empty());
}

// Invoked by the shell fixture in a fresh process, with isolated real WAL databases.
#[test]
fn fake_backend() {
    use std::io::Write;

    let Ok(thread) = std::env::var("FAKE_THREAD") else {
        return;
    };
    let message = std::env::var("FAKE_MESSAGE").unwrap();
    let home = PathBuf::from(std::env::var_os("CODEX_HOME").unwrap());
    let exchange = PathBuf::from(std::env::var_os("CODEX_DELEGATE_EXCHANGE_DIR").unwrap());
    let token = message.lines().next().unwrap();
    let (job, attempt) = token
        .strip_prefix("[codex-delegate job=")
        .unwrap()
        .strip_suffix(']')
        .unwrap()
        .split_once(" attempt=")
        .unwrap();
    let dir = exchange.join("jobs").join(job);
    let ledger: Value = serde_json::from_slice(
        &fs::read(
            PathBuf::from(std::env::var_os("CODEX_DELEGATE_HOME").unwrap())
                .join("jobs")
                .join(job)
                .join("job.json"),
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(ledger["attempt_id"], attempt);
    assert_eq!(ledger["thread_id"], thread);
    assert!(ledger["dispatch_intent_recorded_at"].is_string());
    assert_eq!(ledger["dispatch_message"], message);

    let mut log = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .mode(0o600)
        .open(home.join("dispatches"))
        .unwrap();
    writeln!(log, "{thread} {job}").unwrap();
    let queue = Connection::open(home.join("queue_1.sqlite")).unwrap();
    queue
        .execute(
            "INSERT INTO queued_items VALUES (?1, ?2, ?3, 0, 0, 0)",
            params![job, thread, json!({"text": message}).to_string()],
        )
        .unwrap();
    if thread != "hub" {
        let spec: Value =
            serde_json::from_slice(&fs::read(dir.join("spec.json")).unwrap()).unwrap();
        if spec["goal"] == "unattributed" {
            return;
        }
    }
    let mut history = Connection::open(home.join("thread_history_1.sqlite")).unwrap();
    let turn = format!("turn-{job}");
    insert_turn(&mut history, &thread, &turn, &message, false);
    queue
        .execute("DELETE FROM queued_items WHERE id = ?1", [job])
        .unwrap();

    if thread == "hub" {
        let input: Value = serde_json::from_str(message.lines().last().unwrap()).unwrap();
        let request = &input["request"];
        let cwd = request["cwd"].as_str().unwrap();
        let registered = !cwd.ends_with("/unregistered");
        let allow_projectless = request["allow_projectless"].as_bool().unwrap();
        let receipt = if registered || allow_projectless {
            let state = Connection::open(home.join("state_5.sqlite")).unwrap();
            let child = format!("child-{job}");
            let actual_cwd = if cwd.ends_with("/wrong-cwd") {
                "/unexpected"
            } else {
                cwd
            };
            let title = request["title"].as_str().unwrap_or("Child");
            state
                .execute(
                    "INSERT INTO threads VALUES (?1, 'vscode', ?2, ?3, 0)",
                    params![child, actual_cwd, title],
                )
                .unwrap();
            insert_turn(
                &mut history,
                &child,
                "bootstrap",
                input["bootstrap_prompt"].as_str().unwrap(),
                !cwd.ends_with("/hold-bootstrap"),
            );
            if input["cached_project_id"].is_string() {
                assert_eq!(input["cached_project_id"], "local-project");
            }
            json!({"schema_version":"v1", "job_id":job, "attempt_id":attempt, "created":true,
                "child_thread_id":child, "project_id":registered.then_some("local-project"),
                "resolved_cwd":actual_cwd})
        } else {
            json!({"schema_version":"v1", "job_id":job, "attempt_id":attempt, "created":false,
                "error":"no exact local project"})
        };
        publish(&dir, "spawn.json", &receipt);
    } else {
        let spec: Value =
            serde_json::from_slice(&fs::read(dir.join("spec.json")).unwrap()).unwrap();
        let goal = spec["goal"].as_str().unwrap();
        if goal != "missing" {
            publish(
                &dir,
                "result.json",
                &json!({
                    "schema_version":"v1", "job_id":job,
                    "attempt_id":if goal == "invalid" { "wrong-id" } else { attempt },
                    "thread_id":thread, "status":"pass", "summary":"fake passed"
                }),
            );
        }
        if goal == "early" {
            return;
        }
    }
    history
        .execute(
            "UPDATE thread_turns SET status = 'completed' WHERE thread_id = ?1 AND turn_id = ?2",
            params![thread, turn],
        )
        .unwrap();
}

fn insert_turn(db: &mut Connection, thread: &str, turn: &str, prompt: &str, completed: bool) {
    let tx = db.transaction().unwrap();
    let status = if completed { "completed" } else { "inProgress" };
    tx.execute("INSERT INTO thread_turns (thread_id, turn_id, rollout_ordinal, status, final_agent_item_id)
                VALUES (?1, ?2, 0, ?3, 'agent')", params![thread, turn, status]).unwrap();
    for (id, value) in [
        (
            "user",
            json!({"type":"userMessage","content":[{"type":"text","text":prompt}]}),
        ),
        (
            "agent",
            json!({"type":"agentMessage","text":"bounded\n diagnostic"}),
        ),
    ] {
        tx.execute(
            "INSERT INTO thread_items VALUES (?1, ?2, ?3, 0, 0, ?4)",
            params![thread, turn, id, value.to_string()],
        )
        .unwrap();
    }
    tx.commit().unwrap();
}

fn publish(dir: &Path, name: &str, value: &Value) {
    let temporary = dir.join(format!("{name}.tmp"));
    fs::write(&temporary, serde_json::to_vec(value).unwrap()).unwrap();
    fs::rename(temporary, dir.join(name)).unwrap();
}
