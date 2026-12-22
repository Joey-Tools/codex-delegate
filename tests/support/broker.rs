use std::fs;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use rusqlite::{Connection, params};
use serde_json::{Value, json};

use super::support::{HISTORY_DDL, QUEUE_DDL, STATE_DDL, wal_db};

pub struct Fixture {
    temp: tempfile::TempDir,
    pub state: Connection,
    pub history: Connection,
    _queue: Connection,
}

impl Fixture {
    pub fn new() -> Self {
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
        fs::write(&bin, include_str!("fake-codex.sh")).unwrap();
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

    pub fn path(&self, name: &str) -> PathBuf {
        self.temp.path().join(name)
    }

    pub fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_codex-delegate"));
        command
            .args(args)
            .env("CODEX_DELEGATE_HOME", self.path("broker"))
            .env("CODEX_DELEGATE_EXCHANGE_DIR", self.path("exchange"))
            .env("CODEX_HOME", self.temp.path())
            .env("FAKE_TEST_EXE", std::env::current_exe().unwrap());
        command
    }

    pub fn ok(&self, args: &[&str]) -> Value {
        let output = self.command(args).output().unwrap();
        success(output)
    }

    pub fn finish_turn(&self, thread: &str) {
        assert_eq!(self.history.execute(
            "UPDATE thread_turns SET status = 'completed' WHERE thread_id = ?1 AND status = 'inProgress'",
            [thread],
        ).unwrap(), 1);
    }

    pub fn registry(&self) -> Value {
        serde_json::from_slice(&fs::read(self.path("broker/registry.json")).unwrap()).unwrap()
    }

    pub fn ledger(&self, job: &str) -> Value {
        let path = self.path(&format!("broker/jobs/{job}/job.json"));
        serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
    }

    pub fn active_turn(&self, thread: &str) -> Option<String> {
        use rusqlite::OptionalExtension;
        self.history
            .query_row(
                "SELECT turn_id FROM thread_turns WHERE thread_id = ?1 AND status = 'inProgress'",
                [thread],
                |row| row.get(0),
            )
            .optional()
            .unwrap()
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

// Invoked by the shell fixture in a fresh process, with isolated real WAL databases.
pub fn fake_backend() {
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
    let finish_notice = ledger["plan"]["kind"] == "finish";
    if thread != "hub" && !finish_notice {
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
            let title = if cwd.ends_with("/default-title") {
                "Ready"
            } else {
                request["title"].as_str().unwrap_or("Child")
            };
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
    } else if finish_notice {
        return;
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
                    "thread_id":thread,
                    "status":match goal {
                        "blocked_needs_user" | "fail" | "timeout" => goal,
                        _ => "pass",
                    },
                    "summary":"fake result",
                    "next_action_hint":(goal == "blocked_needs_user").then_some("Sign in")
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
