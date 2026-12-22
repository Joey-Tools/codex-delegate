mod support;

#[path = "support/broker.rs"]
mod fixture;

use std::io::{BufRead, BufReader, Write};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::thread;
use std::time::{Duration, Instant};

use codex_delegate::{lock::Locks, schema::TaskResult};
use fixture::Fixture;
use serde_json::{Value, json};

const RAPID: Duration = Duration::from_secs(2);
const TEST_TIMEOUT: Duration = Duration::from_secs(5);

struct Client {
    child: Child,
    input: Option<ChildStdin>,
    responses: Receiver<Value>,
}

impl Client {
    fn new(command: &mut Command) -> Self {
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let input = child.stdin.take();
        let stdout = child.stdout.take().unwrap();
        let (sender, responses) = mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let frame = serde_json::from_str(&line.unwrap()).expect("stdout must be JSON-RPC");
                if sender.send(frame).is_err() {
                    break;
                }
            }
        });
        Self {
            child,
            input,
            responses,
        }
    }

    fn send(&mut self, message: Value) {
        self.raw(format!("{message}\n").as_bytes());
    }

    fn raw(&mut self, bytes: &[u8]) {
        self.input.as_mut().unwrap().write_all(bytes).unwrap();
    }

    fn tool(&mut self, id: impl Into<Value>, name: &str, arguments: Value) {
        self.send(json!({
            "jsonrpc": "2.0", "id": id.into(), "method": "tools/call",
            "params": {"name": name, "arguments": arguments}
        }));
    }

    fn receive(&self, timeout: Duration) -> Value {
        let reply = self
            .responses
            .recv_timeout(timeout)
            .expect("expected an MCP reply");
        assert_eq!(reply["jsonrpc"], "2.0");
        reply
    }

    fn shutdown(&mut self) {
        drop(self.input.take());
        assert_eq!(
            self.responses.recv_timeout(RAPID),
            Err(RecvTimeoutError::Disconnected)
        );
        let deadline = Instant::now() + RAPID;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                assert!(status.success());
                break;
            }
            assert!(
                Instant::now() < deadline,
                "MCP process stayed alive after stdin EOF"
            );
            thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn client() -> Client {
    Client::new(Command::new(env!("CARGO_BIN_EXE_codex-delegate")).arg("mcp"))
}

fn success(reply: &Value, id: impl Into<Value>) -> &Value {
    assert_eq!(reply["id"], id.into(), "{reply}");
    let result = &reply["result"];
    assert_eq!(result["isError"], false, "{reply}");
    assert_eq!(result["content"][0]["type"], "text");
    let text = result["content"][0]["text"].as_str().unwrap();
    assert_eq!(text, result["structuredContent"].to_string());
    &result["structuredContent"]
}

fn start(client: &mut Client, goal: &str) -> Value {
    client.tool(
        1,
        "delegate_start",
        json!({
            "thread": "worker", "request": {"goal": goal, "timeout_sec": 30},
            "idempotency_key": "test-job", "lock_key": "test-window"
        }),
    );
    let reply = client.receive(TEST_TIMEOUT);
    let handle = success(&reply, 1);
    assert_eq!(handle["thread_id"], "worker");
    assert_eq!(handle["codex_url"], "codex://threads/worker");
    assert_eq!(handle["phase"], "pending");
    assert!(handle["job_id"].is_string());
    assert!(handle["attempt_id"].is_string());
    handle.clone()
}

fn wait_until_running(fixture: &Fixture, job_id: &str) {
    let deadline = Instant::now() + TEST_TIMEOUT;
    loop {
        if fixture.ok(&["status", "--job-id", job_id])["phase"] == "running" {
            return;
        }
        assert!(Instant::now() < deadline, "fake job did not become active");
        thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn handshake_and_list_tools() {
    let mut client = client();
    for (index, (requested, expected)) in [
        ("2025-11-25", "2025-11-25"),
        ("2025-06-18", "2025-06-18"),
        ("2025-03-26", "2025-03-26"),
        ("2024-11-05", "2024-11-05"),
        ("future-version", "2025-11-25"),
    ]
    .into_iter()
    .enumerate()
    {
        client.send(json!({"jsonrpc": "2.0", "id": index, "method": "initialize",
            "params": {"protocolVersion": requested, "capabilities": {}, "clientInfo": {"name": "test", "version": "1"}}}));
        let reply = client.receive(TEST_TIMEOUT);
        assert_eq!(reply["id"], index);
        assert_eq!(
            reply["result"],
            json!({
                "protocolVersion": expected,
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "codex-delegate", "version": env!("CARGO_PKG_VERSION")}
            })
        );
    }
    client.send(json!({"jsonrpc": "2.0", "method": "notifications/initialized"}));
    client.send(json!({"jsonrpc": "2.0", "id": "list", "method": "tools/list"}));
    let reply = client.receive(TEST_TIMEOUT);
    assert_eq!(reply["id"], "list");
    let tools = reply["result"]["tools"].as_array().unwrap();
    let names: Vec<_> = tools
        .iter()
        .map(|tool| {
            assert_eq!(tool["inputSchema"]["type"], "object");
            tool["name"].as_str().unwrap()
        })
        .collect();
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
    for tool in [&tools[0], &tools[2]] {
        let schema = &tool["inputSchema"]["properties"];
        assert_eq!(schema["close_on_complete"]["default"], false);
        assert_eq!(schema["request"]["properties"]["title"]["type"], "string");
    }
    let threads = &tools[4]["inputSchema"]["properties"];
    assert_eq!(
        threads["action"]["enum"],
        json!(["list", "create", "finish"])
    );
    assert_eq!(threads["include_finished"]["default"], false);
    assert_eq!(threads["timeout_sec"]["default"], 60);
    client.shutdown();
}

#[test]
fn ping_and_status_respond_while_wait_is_blocked() {
    let fixture = Fixture::new();
    let mut client = Client::new(&mut fixture.command(&["mcp"]));
    let handle = start(&mut client, "early");
    let job_id = handle["job_id"].as_str().unwrap();
    wait_until_running(&fixture, job_id);

    client.tool(
        "wait",
        "delegate_wait",
        json!({"job_id": job_id, "timeout_sec": 30}),
    );
    client.send(json!({"jsonrpc": "2.0", "id": "ping", "method": "ping"}));
    client.tool("status", "delegate_status", json!({"job_id": job_id}));
    let start = Instant::now();
    let mut replies = [client.receive(RAPID), client.receive(RAPID)];
    assert!(start.elapsed() < RAPID);
    replies.sort_by(|left, right| left["id"].as_str().cmp(&right["id"].as_str()));
    assert_eq!(
        replies[0],
        json!({"jsonrpc": "2.0", "id": "ping", "result": {}})
    );
    let status = success(&replies[1], "status");
    assert_eq!(status["job_id"], job_id);
    assert_eq!(status["phase"], "running");
    assert_eq!(
        client.responses.recv_timeout(Duration::from_millis(100)),
        Err(RecvTimeoutError::Timeout)
    );

    fixture.finish_turn("worker");
    assert_eq!(
        success(&client.receive(TEST_TIMEOUT), "wait")["status"],
        "pass"
    );
    client.shutdown();
}

#[test]
fn cancellation_releases_a_worker_slot_and_preserves_the_job_through_eof() {
    let fixture = Fixture::new();
    let mut client = Client::new(&mut fixture.command(&["mcp"]));
    let handle = start(&mut client, "early");
    let job_id = handle["job_id"].as_str().unwrap();
    wait_until_running(&fixture, job_id);

    // Occupy all 14 general slots with waits. A busy reply proves the
    // cancelled request was admitted and held a worker slot.
    for id in 10..24 {
        client.tool(
            id,
            "delegate_wait",
            json!({"job_id": job_id, "timeout_sec": 30}),
        );
    }
    client.tool(24, "delegate_threads", json!({"action": "list"}));
    let busy = client.receive(RAPID);
    assert_eq!(busy["id"], 24);
    assert_eq!(busy["result"]["isError"], true);
    assert_eq!(busy["result"]["structuredContent"]["error"], "server_busy");
    client.tool(25, "delegate_status", json!({"job_id": job_id}));
    assert_eq!(success(&client.receive(RAPID), 25)["phase"], "running");

    client.send(
        json!({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": 10}}),
    );
    let deadline = Instant::now() + RAPID;
    for id in 26.. {
        client.tool(id, "delegate_threads", json!({"action": "list"}));
        let reply = client.receive(deadline.saturating_duration_since(Instant::now()));
        assert_eq!(reply["id"], id, "{reply}");
        if reply["result"]["isError"] == false {
            assert!(success(&reply, id)["threads"].is_array());
            break;
        }
        assert_eq!(reply["result"]["structuredContent"]["error"], "server_busy");
        assert!(
            Instant::now() < deadline,
            "cancelled wait did not release its slot"
        );
        thread::sleep(Duration::from_millis(10));
    }

    client.tool("status", "delegate_status", json!({"job_id": job_id}));
    assert_eq!(
        success(&client.receive(RAPID), "status")["phase"],
        "running"
    );
    client.shutdown();
    assert_eq!(
        fixture.ok(&["status", "--job-id", job_id])["phase"],
        "running"
    );
    fixture.finish_turn("worker");
    assert_eq!(
        fixture.ok(&["wait", "--job-id", job_id, "--timeout-sec", "5"])["status"],
        "pass"
    );
}

#[test]
fn start_wait_and_status_return_the_same_validated_result() {
    let fixture = Fixture::new();
    let mut client = Client::new(&mut fixture.command(&["mcp"]));
    let handle = start(&mut client, "verify dashboard");
    let job_id = handle["job_id"].as_str().unwrap();

    client.tool(2, "delegate_wait", json!({"job_id": job_id}));
    let reply = client.receive(TEST_TIMEOUT);
    let structured = success(&reply, 2);
    let result: TaskResult = serde_json::from_value(structured.clone()).unwrap();
    result
        .validate_for(job_id, handle["attempt_id"].as_str().unwrap(), "worker")
        .unwrap();
    assert_eq!(structured["status"], "pass");

    client.tool(3, "delegate_status", json!({"job_id": job_id}));
    let status = client.receive(TEST_TIMEOUT);
    assert_eq!(success(&status, 3)["result"], *structured);
    client.shutdown();
}

#[test]
fn run_timeout_returns_a_handle_and_hub_creation_registers_a_thread() {
    let fixture = Fixture::new();
    let mut client = Client::new(&mut fixture.command(&["mcp"]));
    let cwd = fixture.path("project");
    client.tool(
        1,
        "delegate_threads",
        json!({"action": "create", "cwd": cwd, "title": "Project worker"}),
    );
    let created = client.receive(TEST_TIMEOUT);
    let thread = success(&created, 1)["thread_id"].as_str().unwrap();
    client.tool(2, "delegate_threads", json!({"action": "list", "cwd": cwd}));
    assert_eq!(
        success(&client.receive(TEST_TIMEOUT), 2)["threads"][0]["thread_id"],
        thread
    );

    client.tool(
        3,
        "delegate_run",
        json!({
            "thread": thread, "spec": {"goal": "early", "timeout_sec": 30}, "timeout_sec": 1
        }),
    );
    let reply = client.receive(TEST_TIMEOUT);
    let running = success(&reply, 3);
    assert_eq!(running["status"], "running");
    assert!(running["phase"].is_string());
    assert!(running["elapsed_sec"].as_u64().unwrap() >= 1);

    wait_until_running(&fixture, running["job_id"].as_str().unwrap());
    fixture.finish_turn(thread);
    client.tool(4, "delegate_wait", json!({"job_id": running["job_id"]}));
    assert_eq!(success(&client.receive(TEST_TIMEOUT), 4)["status"], "pass");
    client.shutdown();
}

#[test]
fn run_and_start_accept_close_on_complete() {
    let fixture = Fixture::new();
    let mut client = Client::new(&mut fixture.command(&["mcp"]));
    client.tool(
        1,
        "delegate_run",
        json!({
            "thread": "worker", "request": {"goal": "Check the page"},
            "close_on_complete": true, "timeout_sec": 5
        }),
    );
    assert_eq!(success(&client.receive(TEST_TIMEOUT), 1)["status"], "pass");
    assert!(fixture.registry()["worker"]["finished_at"].is_string());

    client.tool(
        2,
        "delegate_start",
        json!({
            "thread": "other", "request": {"goal": "early"}, "close_on_complete": true
        }),
    );
    let started = client.receive(TEST_TIMEOUT);
    let job = success(&started, 2)["job_id"].as_str().unwrap();
    wait_until_running(&fixture, job);
    assert!(fixture.registry()["other"].is_null());
    let dispatch = fixture.ledger(job)["dispatch_message"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(dispatch.contains("mcp__codex_app__set_thread_title"));
    assert!(dispatch.contains("Safe to archive."));
    fixture.finish_turn("other");
    client.tool(3, "delegate_wait", json!({"job_id": job, "timeout_sec": 5}));
    assert_eq!(success(&client.receive(TEST_TIMEOUT), 3)["status"], "pass");
    assert!(fixture.registry()["other"]["finished_at"].is_string());
    client.shutdown();
}

#[test]
fn finish_supports_queue_only_discovery_and_cancellation() {
    let fixture = Fixture::new();
    let mut client = Client::new(&mut fixture.command(&["mcp"]));
    client.tool(
        1,
        "delegate_threads",
        json!({
            "action": "finish", "thread": "worker", "no_wait": true
        }),
    );
    assert_eq!(
        success(&client.receive(TEST_TIMEOUT), 1),
        &json!({
            "thread_id": "worker",
            "finished": true,
            "notice_queued": true,
            "archivable_title": "✅ [Archivable] worker",
            "safe_to_archive": true
        })
    );
    let turn = fixture.active_turn("worker").unwrap();
    let ledger = fixture.ledger(turn.strip_prefix("turn-").unwrap());
    assert!(
        ledger["dispatch_message"]
            .as_str()
            .unwrap()
            .ends_with("All delegated tasks completed. Safe to archive.")
    );
    assert!(
        Locks::try_acquire(
            &fixture.path("broker/locks"),
            &["thread-worker".into()],
            "probe"
        )
        .unwrap()
        .is_some()
    );

    client.tool(2, "delegate_threads", json!({"action": "list"}));
    assert_eq!(
        success(&client.receive(TEST_TIMEOUT), 2)["threads"],
        json!([])
    );
    client.tool(
        3,
        "delegate_threads",
        json!({"action": "list", "include_finished": true}),
    );
    assert_eq!(
        success(&client.receive(TEST_TIMEOUT), 3)["threads"][0]["thread_id"],
        "worker"
    );
    fixture.finish_turn("worker");

    client.tool(4, "delegate_threads", json!({
        "action": "finish", "thread": "other", "summary": "All rounds checked", "timeout_sec": 30
    }));
    let deadline = Instant::now() + TEST_TIMEOUT;
    while !fixture.registry()["other"]["finished_at"].is_string() {
        assert!(Instant::now() < deadline, "archive notice was not queued");
        thread::sleep(Duration::from_millis(10));
    }
    let keys = ["thread-other".into()];
    assert!(
        Locks::try_acquire(&fixture.path("broker/locks"), &keys, "probe")
            .unwrap()
            .is_none()
    );
    client.send(
        json!({"jsonrpc":"2.0", "method":"notifications/cancelled", "params":{"requestId":4}}),
    );
    let deadline = Instant::now() + RAPID;
    while Locks::try_acquire(&fixture.path("broker/locks"), &keys, "probe")
        .unwrap()
        .is_none()
    {
        assert!(
            Instant::now() < deadline,
            "cancelled finish retained the thread lock"
        );
        thread::sleep(Duration::from_millis(10));
    }
    assert!(fixture.active_turn("other").is_some());
    fixture.finish_turn("other");
    client.shutdown();
}

#[test]
fn malformed_unknown_and_oversized_frames_do_not_break_framing() {
    let mut client = client();
    client.raw(b"{malformed}\n");
    client.send(json!({"jsonrpc": "2.0", "id": 2, "method": "unknown"}));
    client.send(json!({"method": "ping", "id": 3}));
    let mut oversized = vec![b'x'; 1024 * 1024 + 1];
    oversized.push(b'\n');
    client.raw(&oversized);
    client.send(json!({"jsonrpc": "2.0", "id": 4, "method": "ping"}));
    for (id, code) in [
        (Value::Null, -32700),
        (json!(2), -32601),
        (Value::Null, -32600),
        (Value::Null, -32600),
    ] {
        let reply = client.receive(TEST_TIMEOUT);
        assert_eq!(reply["id"], id);
        assert_eq!(reply["error"]["code"], code);
    }
    assert_eq!(
        client.receive(TEST_TIMEOUT),
        json!({"jsonrpc": "2.0", "id": 4, "result": {}})
    );
    client.shutdown();
}

#[test]
fn fake_backend() {
    fixture::fake_backend();
}
