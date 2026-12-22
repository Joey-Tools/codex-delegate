mod support;

#[path = "support/broker.rs"]
mod fixture;

use fixture::Fixture;

use std::fs;
use std::path::PathBuf;
use std::process::Stdio;
use std::thread;
use std::time::{Duration, Instant};

use codex_delegate::broker::Broker;
use codex_delegate::config::Paths;
use codex_delegate::lock::Locks;
use codex_delegate::schema::TaskResult;
use serde_json::{Value, json};

impl Fixture {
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

    let input = f.spec(json!({"goal":"verify the page", "lock_key":"tab/1"}));
    let conflict = f
        .command(&[
            "start",
            "--thread",
            "worker",
            "--spec",
            input.to_str().unwrap(),
            "--idempotency-key",
            "request",
            "--close",
        ])
        .output()
        .unwrap();
    assert!(!conflict.status.success());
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
    assert!(message.ends_with(&format!(
        "[codex-delegate] Job {job} finished (<status>). Thread kept open for follow-ups."
    )));
}

#[test]
fn create_sends_and_persists_a_default_title_even_if_desktop_reports_ready() {
    let f = Fixture::new();
    let cwd = f.path("default-title");
    fs::create_dir(&cwd).unwrap();
    let created = f.ok(&["thread", "create", "--cwd", cwd.to_str().unwrap()]);
    let tid = created["thread_id"].as_str().unwrap();
    let spawn_id = tid.strip_prefix("child-").unwrap();
    let ledger = f.ledger(spawn_id);
    let prompt = ledger["dispatch_message"].as_str().unwrap();
    let input: Value = serde_json::from_str(prompt.lines().last().unwrap()).unwrap();
    assert_eq!(input["request"]["title"], "Delegate: default-title");
    assert!(
        input["bootstrap_prompt"]
            .as_str()
            .unwrap()
            .contains("\nWorker session: Delegate: default-title\nReply with ONLY: Ready.")
    );
    assert_eq!(created["title"], "Delegate: default-title");
    assert_eq!(f.registry()[tid]["title"], "Delegate: default-title");
}

#[test]
fn run_new_derives_or_applies_the_title_and_close_retires_the_worker() {
    let f = Fixture::new();
    let cwd = f.path("archive-project");
    fs::create_dir(&cwd).unwrap();
    for (title, expected) in [
        (None, "archive-project: Check playback."),
        (Some("  Verify\tvideo "), "Verify video"),
    ] {
        let mut request =
            json!({"goal":"Check playback. Watch for dropped frames.", "target_cwd":cwd});
        if let Some(title) = title {
            request["title"] = json!(title);
        }
        let result = f.submit("run", "new", request, &["--close", "--timeout-sec", "5"]);
        let tid = result["thread_id"].as_str().unwrap();
        let job = result["job_id"].as_str().unwrap();
        let ledger = f.ledger(job);
        let spawn = f.ledger(ledger["plan"]["spawn_job_id"].as_str().unwrap());
        assert_eq!(spawn["plan"]["request"]["title"], expected);
        assert_eq!(result["status"], "pass");
        assert_eq!(
            f.registry()[tid]["title"],
            format!("✅ [Archivable] {expected}")
        );
        assert!(f.registry()[tid]["finished_at"].is_string());
        let dispatch = ledger["dispatch_message"].as_str().unwrap();
        assert!(dispatch.contains("mcp__codex_app__set_thread_title"));
        assert!(dispatch.contains(&format!(
            "✅ [codex-delegate] Job {job} finished (<status>). Safe to archive."
        )));
        assert!(dispatch.contains("blocked_needs_user"));
    }
    assert_eq!(f.ok(&["thread", "list"]), json!([]));
    assert_eq!(
        f.ok(&["thread", "list", "--include-finished"])
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(f.dispatches().lines().count(), 4);
}

#[test]
fn close_retires_only_terminal_results_that_need_no_user_input() {
    let f = Fixture::new();
    for (goal, status) in [
        ("blocked_needs_user", "blocked_needs_user"),
        ("fail", "fail"),
        ("missing", "incomplete"),
        ("invalid", "error"),
        ("timeout", "timeout"),
    ] {
        let worker = f.ok(&[
            "thread",
            "create",
            "--cwd",
            f.path("project").to_str().unwrap(),
        ]);
        let tid = worker["thread_id"].as_str().unwrap();
        let result = f.submit(
            "run",
            tid,
            json!({"goal":goal}),
            &["--close", "--timeout-sec", "5"],
        );
        assert_eq!(result["status"], status);
        assert_eq!(
            f.registry()[tid]["finished_at"].is_string(),
            status != "blocked_needs_user"
        );
    }
    assert_eq!(f.ok(&["thread", "list"]).as_array().unwrap().len(), 1);
}

#[test]
fn thread_finish_rejects_hub_and_waits_for_the_exact_notice_under_lock() {
    let f = Fixture::new();
    let failed = f
        .command(&["thread", "finish", "--thread", "hub"])
        .output()
        .unwrap();
    assert!(!failed.status.success());
    assert!(
        String::from_utf8_lossy(&failed.stderr)
            .contains("the configured Hub is reserved for thread creation")
    );
    assert!(f.dispatches().is_empty());

    f.submit("run", "worker", json!({"goal":"verify the page"}), &[]);
    let mut child = f
        .command(&[
            "thread",
            "finish",
            "--thread",
            "worker",
            "--summary",
            "  Checked\n both views  ",
            "--timeout-sec",
            "5",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    eventually(|| {
        f.active_turn("worker").is_some() && f.registry()["worker"]["finished_at"].is_string()
    });
    let turn = f.active_turn("worker").unwrap();
    let ledger = f.ledger(turn.strip_prefix("turn-").unwrap());
    let prompt = ledger["dispatch_message"].as_str().unwrap();
    assert!(prompt.contains("mcp__codex_app__set_thread_title"));
    assert!(prompt.contains("✅ [Archivable]"));
    assert!(prompt.contains("Do not run any other tools. Reply with ONLY"));
    assert!(prompt.ends_with(
        "✅ [codex-delegate] All delegated tasks completed (Checked both views). Safe to archive."
    ));
    assert_eq!(
        f.registry()["worker"]["finish_summary"],
        "Checked both views"
    );
    assert_eq!(f.ok(&["thread", "list"]), json!([]));
    assert_eq!(
        f.ok(&["thread", "list", "--include-finished"])[0]["thread_id"],
        "worker"
    );
    assert!(child.try_wait().unwrap().is_none());
    assert!(
        Locks::try_acquire(&f.path("broker/locks"), &["thread-worker".into()], "probe")
            .unwrap()
            .is_none()
    );
    f.finish_turn("worker");
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let finish: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        finish,
        json!({
            "thread_id": "worker",
            "finished": true,
            "notice_turn_id": turn,
            "notice_status": "completed",
            "archivable_title": "✅ [Archivable] worker",
            "safe_to_archive": true
        })
    );
    assert_eq!(f.dispatches().lines().count(), 2);
}

#[test]
fn finish_timeout_preserves_the_notice_and_blocks_another_dispatch_until_it_ends() {
    let f = Fixture::new();
    let args = [
        "thread",
        "finish",
        "--thread",
        "worker",
        "--timeout-sec",
        "3",
    ];
    let output = f.command(&args).output().unwrap();
    assert!(!output.status.success());
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        error.contains("archive notice did not reach a verified terminal state"),
        "{error}"
    );
    assert!(f.registry()["worker"]["finished_at"].is_string());
    assert!(f.active_turn("worker").is_some());
    assert!(
        Locks::try_acquire(&f.path("broker/locks"), &["thread-worker".into()], "probe")
            .unwrap()
            .is_some()
    );

    let retry = f.command(&args).output().unwrap();
    assert!(!retry.status.success());
    let error = String::from_utf8_lossy(&retry.stderr);
    assert!(error.contains("prior dispatch"), "{error}");
    assert_eq!(f.dispatches().lines().count(), 1);
    f.finish_turn("worker");
}

#[test]
fn reusing_a_finished_worker_reopens_registry_and_clears_archivable_title() {
    let f = Fixture::new();
    let cwd = f.path("reopen-project");
    fs::create_dir(&cwd).unwrap();
    let first = f.submit(
        "run",
        "new",
        json!({"goal":"Check initial view.", "target_cwd":cwd}),
        &["--close", "--timeout-sec", "5"],
    );
    let tid = first["thread_id"].as_str().unwrap().to_string();
    assert_eq!(
        f.registry()[&tid]["title"],
        "✅ [Archivable] reopen-project: Check initial view."
    );
    assert!(f.registry()[&tid]["finished_at"].is_string());
    assert_eq!(f.ok(&["thread", "list"]), json!([]));

    let followup = f.submit(
        "run",
        &tid,
        json!({"goal":"Re-check after fix.", "target_cwd":cwd}),
        &["--timeout-sec", "5"],
    );
    let job = followup["job_id"].as_str().unwrap();
    assert_eq!(followup["status"], "pass");
    let dispatch = f.ledger(job)["dispatch_message"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(dispatch.contains("mcp__codex_app__set_thread_title"));
    assert!(dispatch.contains("reopen-project: Check initial view."));
    assert_eq!(
        f.registry()[&tid]["title"],
        "reopen-project: Check initial view."
    );
    assert!(f.registry()[&tid]["finished_at"].is_null());
    assert!(f.registry()[&tid]["finish_summary"].is_null());
    assert_eq!(f.ok(&["thread", "list"])[0]["thread_id"], tid);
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
fn fake_backend() {
    fixture::fake_backend();
}
