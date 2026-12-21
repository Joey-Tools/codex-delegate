use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::thread;
use std::time::Duration;

use chrono::{SecondsFormat, Utc};
use rusqlite::Connection;
use serde_json::{Value, json};
use tempfile::{TempDir, tempdir};

const FINAL: &str = "# Résumé 🧪\n\n- café\n\n```rust\nlet π = 3;\n```\n";
const FINAL_SHA: &str = "ef4511b42d34a09e0ac1fd8f7c37d0b02302ca8342b954913626f27188836ead";

struct Fixture {
    root: TempDir,
    copilot: PathBuf,
    grok: PathBuf,
    hooks: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let root = tempdir().unwrap();
        let copilot = root.path().join("Copilot ?#%");
        let grok = root.path().join("grok");
        let hooks = root.path().join("hooks");
        for dir in [&copilot, &grok, &hooks] {
            fs::create_dir(dir).unwrap();
        }
        Self {
            root,
            copilot,
            grok,
            hooks,
        }
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_codex-delegate"));
        command
            .args(args)
            .env("CODEX_DELEGATE_COPILOT_HOME", &self.copilot)
            .env("CODEX_DELEGATE_GROK_HOME", &self.grok)
            .env("CODEX_DELEGATE_BRIDGE_GROK_HOOKS_DIR", &self.hooks)
            .env("CODEX_DELEGATE_HOME", self.root.path().join("broker"))
            .env(
                "CODEX_DELEGATE_EXCHANGE_DIR",
                self.root.path().join("exchange"),
            );
        command
    }

    fn bridge(&self, args: &[&str]) -> Output {
        self.command(&["bridge"]).args(args).output().unwrap()
    }

    fn ok(&self, args: &[&str]) -> Value {
        success(self.bridge(args))
    }

    fn log(&self, app: &str, id: &str) -> PathBuf {
        let path = match app {
            "copilot" => self
                .copilot
                .join(format!("session-state/{id}/events.jsonl")),
            "grok" => self.grok.join(format!(
                "agent-host-daemon/projects/project%20one/agent-transcripts/{id}/{id}.jsonl"
            )),
            _ => panic!("unknown app"),
        };
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        File::create(&path).unwrap();
        path
    }

    fn prep(&self, app: &str, id: &str, message: &str) -> Value {
        self.ok(&[
            "prepare-send",
            "--app",
            app,
            "--session",
            id,
            "--message",
            message,
        ])
    }

    fn wait(&self, app: &str, id: &str, prepared: &Value) -> Value {
        self.ok(&wait_args(app, id, prepared, "0"))
    }
}

fn wait_args<'a>(app: &'a str, id: &'a str, prepared: &'a Value, timeout: &'a str) -> Vec<&'a str> {
    let cursor = prepared
        .get("resume_cursor")
        .unwrap_or(&prepared["cursor"])
        .as_str()
        .unwrap();
    let mut args = vec![
        "wait",
        "--app",
        app,
        "--session",
        id,
        "--after-cursor",
        cursor,
        "--timeout-sec",
        timeout,
    ];
    if let Some(hash) = prepared["expected_sha256"].as_str() {
        args.extend(["--expected-sha256", hash]);
    }
    args
}

fn success(output: Output) -> Value {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.stderr.is_empty());
    serde_json::from_slice(&output.stdout).unwrap()
}

fn error(output: Output, kind: &str) -> Value {
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    let json: Value = serde_json::from_slice(&output.stderr).unwrap();
    assert_eq!(json["error"], kind, "{json}");
    json
}

fn append(path: &Path, values: &[Value]) {
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap();
    for value in values {
        writeln!(file, "{value}").unwrap();
    }
}

fn event(kind: &str, data: Value) -> Value {
    json!({ "type": kind, "data": data })
}

fn user(id: &str, text: &str) -> Value {
    event(
        "user.message",
        json!({"messageId": id, "interactionId": format!("i-{id}"), "content": text}),
    )
}

fn assistant(id: &str, text: &str, tool: bool) -> Value {
    event(
        "assistant.message",
        json!({
            "originatingMessageId": id, "content": text,
            "toolRequests": if tool { json!([{"name":"lookup"}]) } else { json!([]) },
        }),
    )
}

fn stop() -> [Value; 2] {
    [
        event(
            "hook.start",
            json!({"hookType": "agentStop", "input": {"stopReason": "end_turn"}}),
        ),
        event("hook.end", json!({"hookType": "agentStop", "output": {}})),
    ]
}

fn assert_reply(value: &Value, text: &str, hash: &str) {
    assert_eq!(value["text"], text);
    assert_eq!(value["byte_len"], text.len());
    assert_eq!(value["sha256"], hash);
}

#[test]
fn copilot_lists_committed_db_wal_rows_and_optional_metadata() {
    let f = Fixture::new();
    let db = f.copilot.join("data.db");
    let writer = Connection::open(&db).unwrap();
    writer.execute_batch(
        "PRAGMA journal_mode=WAL;
         PRAGMA wal_autocheckpoint=0;
         CREATE TABLE sessions(id TEXT PRIMARY KEY, title TEXT, is_running INTEGER, was_interrupted INTEGER,
                               updated_at TEXT, archived_at TEXT, app_url TEXT);
         CREATE TABLE workspaces(id TEXT PRIMARY KEY, session_id TEXT, project_id TEXT, name TEXT, branch TEXT, archived_at TEXT);
         CREATE TABLE projects(id TEXT PRIMARY KEY, name TEXT);
         PRAGMA wal_checkpoint(TRUNCATE);
         INSERT INTO sessions VALUES
          ('fresh','Latest',0,1,'2026-03-11T00:00:00Z',NULL,'github-app://session/fresh'),
          ('older','Earlier',1,0,'2026-02-01T00:00:00Z',NULL,'https://example.test/older'),
          ('archived','Ignore',1,0,'2026-04-01T00:00:00Z','2026-04-02',NULL);
         INSERT INTO workspaces VALUES ('w','fresh','p',NULL,'feature',NULL);
         INSERT INTO projects VALUES ('p','Workspace fallback');"
    ).unwrap();
    assert!(f.copilot.join("data.db-wal").metadata().unwrap().len() > 0);
    assert!(f.copilot.join("data.db-shm").exists());
    let path = f.log("copilot", "fresh");
    append(
        &path,
        &[
            user("u", "ask"),
            event(
                "tool.execution_start",
                json!({
                    "toolName":"ask_user", "toolCallId":"q", "arguments":{"message":"Pick"}
                }),
            ),
        ],
    );
    let response = f.ok(&["list", "--app", "copilot"]);
    let rows = response["sessions"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(
        rows[0],
        json!({
            "app":"copilot","session_id":"fresh","title":"Latest","is_running":false,
            "was_interrupted":true,"updated_at":"2026-03-11T00:00:00Z",
            "app_url":"github-app://session/fresh","awaiting_input":true,
            "workspace_name":"Workspace fallback","branch":"feature",
        })
    );
    assert!(rows[1].get("app_url").is_none());
    assert_eq!(
        f.ok(&["list", "--app", "copilot", "--active-only", "--limit", "1"])["sessions"],
        json!([rows[0]])
    );

    drop(writer);
    fs::remove_file(&db).unwrap();
    let minimal = Connection::open(db).unwrap();
    minimal
        .execute_batch("CREATE TABLE sessions(id TEXT); INSERT INTO sessions VALUES ('minimal')")
        .unwrap();
    assert_eq!(
        f.ok(&["list", "--app", "copilot"])["sessions"][0]["session_id"],
        "minimal"
    );
}

#[test]
fn copilot_db_errors_fail_closed() {
    let f = Fixture::new();
    error(f.bridge(&["list", "--app", "copilot"]), "db_missing");
    let path = f.copilot.join("data.db");
    fs::write(&path, b"this is not SQLite").unwrap();
    error(f.bridge(&["list", "--app", "copilot"]), "sqlite_error");
    fs::remove_file(&path).unwrap();
    let writer = Connection::open(&path).unwrap();
    writer
        .execute_batch("CREATE TABLE unrelated(id TEXT)")
        .unwrap();
    error(f.bridge(&["list", "--app", "copilot"]), "schema_mismatch");
}

#[test]
fn copilot_wait_ignores_subturns_unpaired_hooks_and_continuation() {
    let f = Fixture::new();
    let path = f.log("copilot", "s");
    let prep = f.prep("copilot", "s", "work");
    append(&path, &[user("u", "work")]);
    for _ in 0..3 {
        append(
            &path,
            &[
                event("assistant.turn_start", json!({})),
                assistant("u", "Thinking…\n", true),
                event("assistant.turn_end", json!({})),
            ],
        );
    }
    append(
        &path,
        &[
            assistant("other", "unrelated", false),
            event("hook.end", json!({"hookType":"agentStop"})),
            stop()[0].clone(),
            event(
                "hook.end",
                json!({"hookType":"agentStop","output":{"decision":"block","prompt":"Keep going"}}),
            ),
            stop()[0].clone(),
            event(
                "hook.end",
                json!({"hookType":"agentStop","output":"{\"continue\": true}"}),
            ),
        ],
    );
    let observed = f.wait("copilot", "s", &prep);
    assert_eq!(observed["delivery_state"], "matched");
    assert_eq!(observed["request_state"], "running");
    assert_eq!(observed["observation_outcome"], "timeout");
    assert_eq!(observed["messages"].as_array().unwrap().len(), 3);

    let child = f
        .command(&["bridge"])
        .args(wait_args("copilot", "s", &observed, "4"))
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    thread::sleep(Duration::from_millis(150));
    append(
        &path,
        &[event(
            "assistant.message",
            json!({"interactionId":"i-u","content":FINAL}),
        )],
    );
    append(&path, &stop());
    let completed = success(child.wait_with_output().unwrap());
    assert_eq!(completed["request_state"], "completed");
    assert_eq!(completed["observation_outcome"], "terminal");
    assert_reply(&completed["messages"][3], FINAL, FINAL_SHA);

    let read = f.ok(&["read", "--app", "copilot", "--session", "s"]);
    assert_eq!(read["turns"][0]["messages"].as_array().unwrap().len(), 2);
    let read = f.ok(&[
        "read",
        "--app",
        "copilot",
        "--session",
        "s",
        "--include-commentary",
    ]);
    assert_eq!(read["turns"][0]["messages"].as_array().unwrap().len(), 5);
    assert_eq!(read["turns"][0]["messages"][1]["kind"], "commentary");
}

#[test]
fn copilot_ask_user_pauses_and_resumes_after_exact_tool_call_is_answered() {
    let f = Fixture::new();
    let path = f.log("copilot", "s");
    let prep = f.prep("copilot", "s", "ask");
    let schema = json!({"type":"object","properties":{"answer":{"enum":["甲","β"]}}});
    append(
        &path,
        &[
            user("u", "ask"),
            event(
                "tool.execution_start",
                json!({"toolName":"ask_user", "toolCallId":"q", "arguments":{
                    "message":"Pick one\n甲 or β?", "requestedSchema":schema
                }}),
            ),
            event(
                "human_response.recorded",
                json!({"toolCallId":"other","requestId":"other"}),
            ),
        ],
    );
    let paused = f.wait("copilot", "s", &prep);
    assert_eq!(paused["delivery_state"], "matched");
    assert_eq!(paused["request_state"], "awaiting_user_input");
    assert_eq!(paused["observation_outcome"], "paused_for_input");
    assert_eq!(
        paused["pending_question"],
        json!({
            "tool_call_id":"q","message":"Pick one\n甲 or β?","requested_schema":schema
        })
    );
    append(
        &path,
        &[
            event(
                "human_response.recorded",
                json!({"toolCallId":"q","requestId":"r"}),
            ),
            assistant("u", FINAL, false),
        ],
    );
    append(&path, &stop());
    let resumed = f.wait("copilot", "s", &paused);
    assert_eq!(resumed["request_state"], "completed");
    assert!(resumed.get("pending_question").is_none());
    assert_reply(&resumed["messages"][0], FINAL, FINAL_SHA);
}

#[test]
fn copilot_exact_digest_ambiguity_abort_and_request_boundary() {
    let f = Fixture::new();
    let path = f.log("copilot", "s");
    let prep = f.prep("copilot", "s", "same");
    append(&path, &[user("x", "same suffix")]);
    assert_eq!(f.wait("copilot", "s", &prep)["delivery_state"], "unseen");
    append(
        &path,
        &[
            user("u", "same"),
            user("u", "same"),
            event("abort", json!({"reason":"cancelled"})),
        ],
    );
    let aborted = f.wait("copilot", "s", &prep);
    assert_eq!(aborted["request_state"], "aborted");
    assert_eq!(aborted["reason"], "cancelled");
    assert_eq!(aborted["observation_outcome"], "terminal");
    append(&path, &[user("v", "same")]);
    let ambiguous = f.wait("copilot", "s", &prep);
    assert_eq!(ambiguous["delivery_state"], "ambiguous");
    assert_eq!(ambiguous["observation_outcome"], "log_error");

    let boundary = f.prep("copilot", "s", "original");
    append(
        &path,
        &[
            user("u2", "original"),
            assistant("u2", FINAL, false),
            user("other", "later"),
        ],
    );
    append(&path, &stop());
    let result = f.wait("copilot", "s", &boundary);
    assert_eq!(result["delivery_state"], "matched");
    assert_eq!(result["request_state"], "unknown");
    assert_eq!(result["observation_outcome"], "timeout");
}

#[test]
fn partial_utf8_and_unterminated_jsonl_are_held_back() {
    let f = Fixture::new();
    let path = f.log("copilot", "s");
    let prep = f.prep("copilot", "s", "β");
    let mut writer = OpenOptions::new().append(true).open(path).unwrap();
    let record = user("u", "β").to_string();
    let split = record.find('β').unwrap() + 1;
    writer.write_all(&record.as_bytes()[..split]).unwrap();
    let partial = f.wait("copilot", "s", &prep);
    assert_eq!(partial["delivery_state"], "unseen");
    assert_eq!(partial["resume_cursor"], prep["cursor"]);
    writer.write_all(&record.as_bytes()[split..]).unwrap();
    assert_eq!(f.wait("copilot", "s", &prep)["delivery_state"], "unseen");
    writer.write_all(b"\n").unwrap();
    assert_eq!(f.wait("copilot", "s", &prep)["delivery_state"], "matched");
    writer.write_all(b"{bad-json}\n").unwrap();
    let err = error(
        f.bridge(&wait_args("copilot", "s", &prep, "0")),
        "log_error",
    );
    assert_eq!(err["observation_outcome"], "log_error");
}

#[test]
fn cursor_distinguishes_rewrite_truncation_replacement_missing_and_permissions() {
    let f = Fixture::new();
    let path = f.log("copilot", "s");
    append(&path, &[user("u", "old content")]);
    let prep = f.prep("copilot", "s", "work");
    let wait = wait_args("copilot", "s", &prep, "0");
    let read = [
        "read",
        "--app",
        "copilot",
        "--session",
        "s",
        "--after-cursor",
        prep["cursor"].as_str().unwrap(),
    ];
    fs::write(&path, format!("{}\n", user("u", "new content"))).unwrap();
    assert_eq!(
        error(f.bridge(&wait), "prefix_rewritten")["observation_outcome"],
        "log_error"
    );
    error(f.bridge(&read), "prefix_rewritten");
    fs::write(&path, b"").unwrap();
    error(f.bridge(&wait), "file_truncated");
    fs::write(&path, format!("{}\n", user("u", "old content"))).unwrap();
    if unsafe { libc::geteuid() } != 0 {
        fs::set_permissions(&path, fs::Permissions::from_mode(0o000)).unwrap();
        error(f.bridge(&wait), "permission_denied");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    }
    fs::rename(&path, path.with_extension("old")).unwrap();
    error(f.bridge(&wait), "file_missing");
    append(&path, &[user("u", "old content")]);
    error(f.bridge(&wait), "file_replaced");
    error(
        f.bridge(&[
            "read",
            "--app",
            "copilot",
            "--session",
            "s",
            "--after-cursor",
            "not-a-token",
        ]),
        "invalid_cursor",
    );
    error(
        f.bridge(&[
            "read",
            "--app",
            "copilot",
            "--session",
            "other",
            "--after-cursor",
            prep["cursor"].as_str().unwrap(),
        ]),
        "invalid_cursor",
    );
}

#[test]
fn copilot_utf8_pagination_reassembles_verbatim_long_markdown() {
    let f = Fixture::new();
    let path = f.log("copilot", "s");
    let draft = f.root.path().join("draft.md");
    fs::write(&draft, FINAL).unwrap();
    let before = f.ok(&[
        "prepare-send",
        "--app",
        "copilot",
        "--session",
        "s",
        "--message-file",
        draft.to_str().unwrap(),
    ]);
    assert_eq!(before["expected_sha256"], FINAL_SHA);
    let long = FINAL.repeat(1400);
    append(&path, &[user("u", "query"), assistant("u", &long, false)]);
    let cursor = before["cursor"].as_str().unwrap();
    let mut offset = 0;
    let mut result = String::new();
    let mut hash = None;
    loop {
        let page = f.ok(&[
            "read",
            "--app",
            "copilot",
            "--session",
            "s",
            "--last-turns",
            "1",
            "--after-cursor",
            cursor,
            "--offset-chars",
            &offset.to_string(),
            "--max-chars",
            "1801",
        ]);
        assert_eq!(page["offset_chars"], offset);
        assert_eq!(page["max_chars"], 1801);
        for message in page["turns"][0]["messages"].as_array().unwrap() {
            if message["role"] == "assistant" {
                assert_eq!(message["byte_len"], long.len());
                let page_hash = message["sha256"].as_str().unwrap().to_owned();
                assert_eq!(*hash.get_or_insert(page_hash.clone()), page_hash);
                result.push_str(message["text"].as_str().unwrap());
            }
        }
        if page["has_more"] == false {
            assert!(page["next_offset_chars"].is_null());
            break;
        }
        offset = page["next_offset_chars"].as_u64().unwrap();
    }
    assert_eq!(result.as_bytes(), long.as_bytes());
}

fn grok_message(role: &str, generation: Option<&str>, time: &str, blocks: Value) -> Value {
    json!({"role":role,"generation_id":generation,"timestamp":time,"message":{"content":blocks}})
}

fn receipt(id: &str, generation: &str, event: &str, status: &str, time: &str) -> Value {
    json!({"conversation_id":id,"generation_id":generation,"event":event,"status":status,"timestamp":time})
}

#[test]
fn grok_lists_reads_and_waits_only_for_correlated_hook_evidence() {
    let f = Fixture::new();
    let path = f.log("grok", "g");
    let other = f.log("grok", "older");
    File::open(other)
        .unwrap()
        .set_modified(std::time::UNIX_EPOCH)
        .unwrap();
    let list = f.ok(&["list", "--app", "grok"]);
    assert_eq!(list["sessions"][0]["session_id"], "g");
    assert_eq!(list["sessions"][0]["project_slug"], "project%20one");
    assert_eq!(
        list["sessions"][0]["transcript_path"],
        path.to_str().unwrap()
    );
    assert_eq!(list["sessions"][0]["live_state"], "unknown");
    assert_eq!(
        f.ok(&["list", "--app", "grok", "--active-only"])["sessions"],
        json!([])
    );

    let prep = f.prep("grok", "g", "work\n");
    let t0 = "2026-03-01T10:00:00Z";
    let t1 = "2026-03-01T10:00:01Z";
    let t2 = "2026-03-01T10:00:02Z";
    let text = json!([{"type":"text","text":"work\n"}]);
    let blocks = json!([
        {"type":"text","text":"A\n"},
        {"type":"tool_use","id":"one","name":"read"},
        {"type":"text","text":"β 🚀\n"}
    ]);
    append(
        &path,
        &[
            grok_message("user", Some("new"), t0, text),
            grok_message("assistant", Some("new"), t1, blocks),
        ],
    );
    let read = f.ok(&["read", "--app", "grok", "--session", "g"]);
    let reply = &read["turns"][0]["messages"][1];
    let hash = "dfe20f296bc2d7629e989d5069d3dea949b67722762b61004efc45702670b984";
    assert_reply(reply, "A\nβ 🚀\n", hash);
    assert_eq!(reply["has_tool_use"], true);
    let unknown = f.wait("grok", "g", &prep);
    assert_eq!(unknown["delivery_state"], "matched");
    assert_eq!(unknown["request_state"], "unknown");
    assert_eq!(unknown["observation_outcome"], "timeout");
    assert_reply(&unknown["messages"][0], "A\nβ 🚀\n", hash);

    let hooks = f.hooks.join("g.jsonl");
    append(
        &hooks,
        &[
            receipt("other", "new", "stop", "completed", t2),
            receipt("g", "old", "stop", "completed", t2),
            receipt("g", "new", "stop", "completed", t0),
        ],
    );
    assert_eq!(f.wait("grok", "g", &unknown)["request_state"], "unknown");
    let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
    append(
        &hooks,
        &[receipt("g", "new", "afterAgentResponse", "running", &now)],
    );
    append(
        &f.hooks.join("older.jsonl"),
        &[receipt("older", "old", "beforeSubmitPrompt", "running", t0)],
    );
    let active = f.ok(&["list", "--app", "grok", "--active-only"]);
    assert_eq!(active["sessions"].as_array().unwrap().len(), 1);
    assert_eq!(active["sessions"][0]["live_state"], "active");
    append(&hooks, &[receipt("g", "new", "stop", "completed", &now)]);
    let complete = f.wait("grok", "g", &unknown);
    assert_eq!(complete["request_state"], "completed");
    assert_eq!(complete["observation_outcome"], "terminal");
    assert_reply(&complete["messages"][0], "A\nβ 🚀\n", hash);
    assert_eq!(
        f.ok(&["list", "--app", "grok", "--active-only"])["sessions"],
        json!([])
    );
}

#[test]
fn grok_timestamp_only_attribution_and_aborted_or_error_stops() {
    let f = Fixture::new();
    for (status, state) in [("aborted", "aborted"), ("error", "unknown")] {
        let path = f.log("grok", status);
        let prep = f.prep("grok", status, "work");
        let t0 = "2026-03-01T10:00:00Z";
        let t1 = "2026-03-01T10:00:01Z";
        append(
            &path,
            &[grok_message(
                "user",
                None,
                t0,
                json!([{"type":"text","text":"work"}]),
            )],
        );
        let hooks = f.hooks.join(format!("{status}.jsonl"));
        append(&hooks, &[receipt(status, "gen", "stop", status, t1)]);
        assert_eq!(
            f.wait("grok", status, &prep)["observation_outcome"],
            "timeout"
        );
        fs::remove_file(&hooks).unwrap();
        append(
            &hooks,
            &[
                receipt(status, "gen", "beforeSubmitPrompt", "running", t0),
                receipt(status, "gen", "stop", status, t1),
            ],
        );
        let result = f.wait("grok", status, &prep);
        assert_eq!(result["request_state"], state);
        assert_eq!(result["observation_outcome"], "terminal");
        assert_eq!(result["stop_receipt"]["status"], status);
    }
}

#[test]
fn grok_same_prompt_in_two_generations_is_ambiguous() {
    let f = Fixture::new();
    let path = f.log("grok", "g");
    let prep = f.prep("grok", "g", "work");
    let blocks = json!([{"type":"text","text":"work"}]);
    append(
        &path,
        &[
            grok_message(
                "user",
                Some("first"),
                "2026-03-01T10:00:00Z",
                blocks.clone(),
            ),
            grok_message("user", Some("second"), "2026-03-01T10:00:01Z", blocks),
        ],
    );
    assert_eq!(f.wait("grok", "g", &prep)["delivery_state"], "ambiguous");
}

#[test]
fn mcp_exposes_only_forward_delegation_tools() {
    let f = Fixture::new();
    let mut child = f
        .command(&["mcp"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    for request in [
        json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"bridge-test","version":"1"}}}),
        json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
        json!({"jsonrpc":"2.0","id":2,"method":"tools/list"}),
    ] {
        writeln!(input, "{request}").unwrap();
    }
    drop(input);
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let reply = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .find(|response| response["id"] == 2)
        .unwrap();
    let names = reply["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        names,
        [
            "delegate_start",
            "delegate_wait",
            "delegate_run",
            "delegate_status",
            "delegate_threads"
        ]
    );
}

#[test]
fn bridge_list_all_returns_grok_when_copilot_db_is_missing() {
    let f = Fixture::new();
    let path = f.log("grok", "grok-only-session");
    append(
        &path,
        &[grok_message(
            "user",
            Some("g1"),
            "2026-03-01T10:00:00Z",
            json!([{"type":"text","text":"hello grok"}]),
        )],
    );

    let all = f.ok(&["list", "--app", "all"]);
    let sessions = all["sessions"].as_array().unwrap();
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0]["app"], "grok");
    assert_eq!(sessions[0]["session_id"], "grok-only-session");

    error(f.bridge(&["list", "--app", "copilot"]), "db_missing");
}

#[test]
fn copilot_read_groups_replayed_user_records_into_original_turn() {
    let f = Fixture::new();
    let path = f.log("copilot", "s-replay");
    append(
        &path,
        &[
            user("1", "first turn"),
            assistant("1", "first reply", false),
            user("2", "second turn"),
            assistant("2", "reply before replay", false),
            user("2", "second turn"),
            assistant("2", "reply after replay", false),
        ],
    );

    let read = f.ok(&[
        "read",
        "--app",
        "copilot",
        "--session",
        "s-replay",
        "--last-turns",
        "2",
    ]);
    let turns = read["turns"].as_array().unwrap();
    assert_eq!(turns.len(), 2);
    assert_eq!(turns[0]["message_id"], "1");
    assert_eq!(turns[1]["message_id"], "2");
    let second_texts = turns[1]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["text"].as_str().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        second_texts,
        ["second turn", "reply before replay", "reply after replay"]
    );
}

#[test]
fn copilot_pending_question_survives_replayed_user_record() {
    let f = Fixture::new();
    let path = f.log("copilot", "s-ask-replay");
    append(
        &path,
        &[
            user("1", "ask me"),
            event(
                "tool.execution_start",
                json!({
                    "toolCallId": "call-replay-ask",
                    "toolName": "ask_user",
                    "arguments": {
                        "message": "Pick an option",
                        "requestedSchema": {"properties": {"choice": {"type": "string"}}}
                    }
                }),
            ),
            user("1", "ask me"),
        ],
    );

    let prep = f.prep("copilot", "s-ask-replay", "next");
    assert_eq!(prep["session_state"], "awaiting_user_input");
    assert!(prep["warning"].as_str().is_some());
}
