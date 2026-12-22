use std::collections::BTreeMap;
use std::io::{self, BufRead, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::Instant;

use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};

use crate::broker::{Broker, BrokerError, JobRecord, SpawnRequest, WaitOutcome};

const MAX_FRAME_BYTES: usize = 1024 * 1024;
const MAX_TOOL_JSON_BYTES: usize = 256 * 1024;
const MAX_WORKERS: usize = 16;
const STATUS_WORKERS: usize = 2;
const MAX_WAIT_SECONDS: u64 = 900;
const WAIT_DEFAULT: u64 = 180;
const RUN_DEFAULT: u64 = 600;
const FINISH_DEFAULT: u64 = 60;
const PROTOCOLS: [&str; 4] = ["2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"];

struct Pending {
    cancelled: Arc<AtomicBool>,
    status: bool,
}

struct Session {
    output: mpsc::SyncSender<String>,
    pending: Mutex<BTreeMap<String, Pending>>,
}

pub fn serve(broker: Broker) -> Result<(), BrokerError> {
    // Limit buffered responses if the client stops draining stdout.
    let (output, responses) = mpsc::sync_channel::<String>(MAX_WORKERS);
    let writer = thread::Builder::new()
        .name("mcp-writer".into())
        .spawn(move || {
            let mut stdout = io::BufWriter::new(io::stdout().lock());
            for line in responses {
                writeln!(stdout, "{line}")?;
                stdout.flush()?;
            }
            Ok::<(), io::Error>(())
        })?;
    let session = Arc::new(Session {
        output,
        pending: Mutex::default(),
    });
    let read_result = read_requests(&session, &Arc::new(broker));
    for pending in session.pending.lock().unwrap().values() {
        pending.cancelled.store(true, Ordering::Relaxed);
    }
    // Workers hold a weak session reference so an unrelated Hub call cannot
    // keep the stdio transport open after the client disconnects.
    drop(session);
    let write_result = writer
        .join()
        .map_err(|_| io::Error::other("MCP writer panicked"))?;
    read_result?;
    write_result?;
    Ok(())
}

fn read_requests(session: &Arc<Session>, broker: &Arc<Broker>) -> io::Result<()> {
    // This thread owns stdin and never executes broker operations.
    let mut input = io::stdin().lock();
    let mut frame = Vec::new();
    let mut oversized = false;
    loop {
        let chunk = input.fill_buf()?;
        let newline = chunk.iter().position(|byte| *byte == b'\n');
        let len = newline.unwrap_or(chunk.len());
        let eof = chunk.is_empty();
        if eof && frame.is_empty() && !oversized {
            return Ok(());
        }
        oversized |= len > MAX_FRAME_BYTES - frame.len();
        if !oversized {
            frame.extend_from_slice(&chunk[..len]);
        }
        input.consume(len + usize::from(newline.is_some()));
        if newline.is_some() || eof {
            if oversized {
                session.send(rpc_error(Value::Null, -32600, "Frame exceeds 1 MiB"));
            } else {
                handle_frame(session, broker, &frame);
            }
            frame.clear();
            oversized = false;
        }
        if eof {
            return Ok(());
        }
    }
}

fn handle_frame(session: &Arc<Session>, broker: &Arc<Broker>, frame: &[u8]) {
    let Ok(request) = serde_json::from_slice::<Value>(frame) else {
        session.send(rpc_error(Value::Null, -32700, "Parse error"));
        return;
    };
    let id = request.get("id");
    let method = request.get("method").and_then(Value::as_str);
    let params = &request["params"];
    if request["jsonrpc"] != "2.0" || method.is_none() || id.is_some_and(|id| !valid_id(id)) {
        session.send(rpc_error(Value::Null, -32600, "Invalid Request"));
        return;
    }
    let method = method.unwrap();
    let Some(id) = id.cloned() else {
        if method == "notifications/cancelled" {
            if let Some(id) = params.get("requestId").filter(|id| valid_id(id)) {
                if let Some(pending) = session.pending.lock().unwrap().get(&id.to_string()) {
                    pending.cancelled.store(true, Ordering::Relaxed);
                }
            }
        }
        return;
    };

    let response = match method {
        "initialize" => match params["protocolVersion"].as_str() {
            Some(client) => success(
                id,
                json!({
                    "protocolVersion": PROTOCOLS.iter().copied().find(|version| *version == client)
                        .unwrap_or(PROTOCOLS[0]),
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "codex-delegate", "version": env!("CARGO_PKG_VERSION")}
                }),
            ),
            None => rpc_error(id, -32602, "Expected params.protocolVersion string"),
        },
        "ping" => success(id, json!({})),
        "tools/list" => success(id, tools_list()),
        "tools/call" => {
            let Some(name) = params["name"].as_str() else {
                session.send(rpc_error(id, -32602, "Expected params.name string"));
                return;
            };
            let args = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            if !args.is_object() {
                session.send(rpc_error(id, -32602, "Expected params.arguments object"));
                return;
            }
            start_worker(session, broker, id, name.to_owned(), args);
            return;
        }
        _ => rpc_error(id, -32601, "Method not found"),
    };
    session.send(response);
}

fn valid_id(id: &Value) -> bool {
    id.is_string() || id.is_i64() || id.is_u64()
}

fn start_worker(
    session: &Arc<Session>,
    broker: &Arc<Broker>,
    id: Value,
    name: String,
    args: Value,
) {
    let key = id.to_string();
    let cancelled = Arc::new(AtomicBool::new(false));
    let status = name == "delegate_status";
    {
        let mut pending = session.pending.lock().unwrap();
        if pending.contains_key(&key) {
            drop(pending);
            session.send(rpc_error(Value::Null, -32600, "Request ID already in use"));
            return;
        }
        // Keep a separate allowance for persisted status reads when waits fill
        // every general worker slot.
        let occupied = pending
            .values()
            .filter(|request| request.status == status)
            .count();
        let limit = if status {
            STATUS_WORKERS
        } else {
            MAX_WORKERS - STATUS_WORKERS
        };
        if occupied >= limit {
            drop(pending);
            session.send(success(
                id,
                tool_response(Err(json!({
                    "error": "server_busy",
                    "message": "All worker slots for this tool are occupied"
                }))),
            ));
            return;
        }
        pending.insert(
            key.clone(),
            Pending {
                cancelled: Arc::clone(&cancelled),
                status,
            },
        );
    }

    let broker = Arc::clone(broker);
    let weak_session = Arc::downgrade(session);
    let response_id = id.clone();
    let worker_key = key.clone();
    let spawn = thread::Builder::new()
        .name("mcp-tool".into())
        .spawn(move || {
            let response =
                if cancelled.load(Ordering::Relaxed) {
                    None
                } else {
                    let result = call_tool(&broker, &name, args, &cancelled);
                    result.transpose().map(|result| {
                        success(response_id, tool_response(
                result.map_err(|error| json!({"error": error.kind(), "message": error.to_string()}))
            ))
                    })
                };
            if let Some(session) = weak_session.upgrade() {
                // Commit the response against cancellation under the same lock.
                // Keep the worker slot until the writer accepts the response.
                let should_reply = {
                    let _pending = session.pending.lock().unwrap();
                    !cancelled.load(Ordering::Relaxed)
                };
                if should_reply {
                    if let Some(response) = response {
                        session.send(response);
                    }
                }
                session.pending.lock().unwrap().remove(&worker_key);
            }
        });
    if let Err(error) = spawn {
        session.pending.lock().unwrap().remove(&key);
        eprintln!("codex-delegate: could not start MCP worker: {error}");
        session.send(rpc_error(id, -32603, "Could not start worker"));
    }
}

impl Session {
    fn send(&self, response: Value) {
        let mut line = response.to_string();
        if line.len() > MAX_FRAME_BYTES {
            line = rpc_error(Value::Null, -32603, "Response exceeds 1 MiB").to_string();
        }
        let _ = self.output.send(line);
    }
}

fn success(id: Value, result: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "result": result})
}

fn rpc_error(id: Value, code: i32, message: &str) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}})
}

fn tool_response(result: Result<Value, Value>) -> Value {
    let (mut value, mut is_error) = match result {
        Ok(value) => (value, false),
        Err(error) => (error, true),
    };
    let mut text = value.to_string();
    if text.len() > MAX_TOOL_JSON_BYTES {
        value = json!({"error": "result_too_large", "message": "Tool JSON exceeds 256 KiB"});
        is_error = true;
        text = value.to_string();
    }
    json!({
        "content": [{"type": "text", "text": text}],
        "structuredContent": value,
        "isError": is_error
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SubmitArgs {
    thread: String,
    #[serde(alias = "spec")]
    request: Value,
    idempotency_key: Option<String>,
    lock_key: Option<String>,
    #[serde(default)]
    close_on_complete: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WaitArgs {
    job_id: String,
    timeout_sec: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StatusArgs {
    job_id: String,
}

#[derive(Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
enum ThreadsArgs {
    List {
        cwd: Option<PathBuf>,
        #[serde(default)]
        include_finished: bool,
    },
    Create {
        cwd: String,
        title: Option<String>,
        model: Option<String>,
        thinking: Option<String>,
        #[serde(default)]
        allow_projectless: bool,
    },
    Finish {
        thread: String,
        summary: Option<String>,
        #[serde(default)]
        no_wait: bool,
        timeout_sec: Option<u64>,
    },
}

fn parse_args<T: DeserializeOwned>(args: Value) -> Result<T, BrokerError> {
    serde_json::from_value(args).map_err(|error| BrokerError::Invalid(error.to_string()))
}

fn call_tool(
    broker: &Broker,
    name: &str,
    mut args: Value,
    cancelled: &AtomicBool,
) -> Result<Option<Value>, BrokerError> {
    let result = match name {
        "delegate_start" | "delegate_run" => {
            let timeout = if name == "delegate_run" {
                let seconds = args.as_object_mut().unwrap().remove("timeout_sec");
                Some(wait_seconds(
                    seconds.map(parse_args).transpose()?,
                    RUN_DEFAULT,
                )?)
            } else {
                None
            };
            let request: SubmitArgs = parse_args(args)?;
            let job = broker.submit_value(
                request.thread,
                request.request,
                request.idempotency_key,
                request.lock_key,
                request.close_on_complete,
            )?;
            broker.ensure_runner(&job)?;
            if let Some(seconds) = timeout {
                return wait(broker, &job, seconds, cancelled);
            }
            let codex_url =
                (job.thread_id != "new").then(|| format!("codex://threads/{}", job.thread_id));
            json!({
                "job_id": job.job_id, "attempt_id": job.attempt_id, "thread_id": job.thread_id,
                "phase": job.phase, "codex_url": codex_url
            })
        }
        "delegate_wait" => {
            let args: WaitArgs = parse_args(args)?;
            let seconds = wait_seconds(args.timeout_sec, WAIT_DEFAULT)?;
            let job = broker.status(&args.job_id)?.job;
            if cancelled.load(Ordering::Relaxed) {
                return Ok(None);
            }
            broker.ensure_runner(&job)?;
            return wait(broker, &job, seconds, cancelled);
        }
        "delegate_status" => {
            let args: StatusArgs = parse_args(args)?;
            serde_json::to_value(broker.status(&args.job_id)?)?
        }
        "delegate_threads" => match parse_args(args)? {
            ThreadsArgs::List {
                cwd,
                include_finished,
            } => {
                json!({"threads": broker.list_with_finished(cwd.as_deref(), include_finished)?})
            }
            ThreadsArgs::Create {
                cwd,
                title,
                model,
                thinking,
                allow_projectless,
            } => serde_json::to_value(broker.create(SpawnRequest {
                cwd: Some(cwd),
                title,
                model,
                thinking,
                allow_projectless,
            })?)?,
            ThreadsArgs::Finish {
                thread,
                summary,
                no_wait,
                timeout_sec,
            } => {
                let seconds = wait_seconds(timeout_sec, FINISH_DEFAULT)?;
                return broker
                    .finish_thread_with_cancel(thread, summary, no_wait, seconds, cancelled);
            }
        },
        _ => return Err(BrokerError::Invalid(format!("Unknown tool {name:?}"))),
    };
    Ok(Some(result))
}

fn wait_seconds(seconds: Option<u64>, default: u64) -> Result<u64, BrokerError> {
    let seconds = seconds.unwrap_or(default);
    if !(1..=MAX_WAIT_SECONDS).contains(&seconds) {
        return Err(BrokerError::Invalid(format!(
            "timeout_sec must be between 1 and {MAX_WAIT_SECONDS}"
        )));
    }
    Ok(seconds)
}

fn wait(
    broker: &Broker,
    job: &JobRecord,
    seconds: u64,
    cancelled: &AtomicBool,
) -> Result<Option<Value>, BrokerError> {
    let start = Instant::now();
    match broker.wait_with_cancel(job, seconds, cancelled)? {
        WaitOutcome::Finished(result) => Ok(Some(serde_json::to_value(result)?)),
        WaitOutcome::TimedOut { phase, .. } => Ok(Some(json!({
            "status": "running", "job_id": job.job_id, "phase": phase,
            "elapsed_sec": start.elapsed().as_secs()
        }))),
        WaitOutcome::Cancelled => Ok(None),
    }
}

fn tools_list() -> Value {
    let string = json!({"type": "string"});
    let job_id = json!({"type": "string", "description": "Persisted job ID."});
    let timeout = |default| {
        json!({
            "type": "integer", "minimum": 1, "maximum": MAX_WAIT_SECONDS, "default": default,
            "description": "Caller wait budget in seconds."
        })
    };
    let strings = json!({"type": "array", "items": string});
    let submit = json!({
        "type": "object",
        "required": ["thread"],
        "oneOf": [{"required": ["request"]}, {"required": ["spec"]}],
        "additionalProperties": false,
        "properties": {
            "thread": {"type": "string", "description": "Native thread ID or 'new' to spawn via Hub."},
            "idempotency_key": {"type": "string", "description": "Reuse for retries of the same job."},
            "lock_key": {"type": "string", "description": "Shared window or app resource key."},
            "close_on_complete": {"type": "boolean", "default": false,
                "description": "Show an archive notice in the worker reply and retire the worker after a terminal result that needs no user input."},
            "request": {
                "type": "object", "required": ["goal"], "additionalProperties": false,
                "properties": {
                    "goal": string, "title": string, "mode": {"enum": ["computer_use", "browser", "hybrid"]},
                    "target_cwd": string, "allow_projectless": {"type": "boolean"},
                    "target_url": string, "target_app": string, "steps": strings,
                    "assertions": strings, "lock_key": string,
                    "timeout_sec": {"type": "integer", "minimum": 1, "description": "Execution budget in seconds."}
                }
            },
            "spec": {
                "type": "object", "description": "TaskSpec v1 object or the same fields as request.",
                "required": ["goal"]
            }
        }
    });
    let mut run = submit.clone();
    run["properties"]["timeout_sec"] = timeout(RUN_DEFAULT);
    json!({"tools": [
        {
            "name": "delegate_start", "description": "Submit a verification job and return its persisted handle.",
            "inputSchema": submit
        },
        {
            "name": "delegate_wait", "description": "Wait for a job result or return its running state when the wait budget expires.",
            "inputSchema": {"type": "object", "required": ["job_id"], "additionalProperties": false,
                "properties": {"job_id": job_id, "timeout_sec": timeout(WAIT_DEFAULT)}}
        },
        {
            "name": "delegate_run", "description": "Submit a verification job and wait within a caller-supplied budget.",
            "inputSchema": run
        },
        {
            "name": "delegate_status", "description": "Read the persisted job status and available archived result.",
            "inputSchema": {"type": "object", "required": ["job_id"], "additionalProperties": false,
                "properties": {"job_id": job_id}}
        },
        {
            "name": "delegate_threads", "description": "List registered workers, create a worker via Hub, or finish a worker with an archive notice.",
            "inputSchema": {
                "type": "object", "required": ["action"], "additionalProperties": false,
                "properties": {
                    "action": {"enum": ["list", "create", "finish"]}, "cwd": string, "title": string,
                    "model": string, "thinking": string, "allow_projectless": {"type": "boolean"},
                    "thread": string, "summary": string, "no_wait": {"type": "boolean", "default": false},
                    "include_finished": {"type": "boolean", "default": false},
                    "timeout_sec": timeout(FINISH_DEFAULT)
                },
                "oneOf": [
                    {"properties": {"action": {"const": "list"}, "cwd": true, "include_finished": true},
                        "additionalProperties": false},
                    {"properties": {"action": {"const": "create"}, "cwd": true, "title": true, "model": true,
                        "thinking": true, "allow_projectless": true}, "required": ["cwd"], "additionalProperties": false},
                    {"properties": {"action": {"const": "finish"}, "thread": true, "summary": true, "no_wait": true,
                        "timeout_sec": true}, "required": ["thread"], "additionalProperties": false}
                ]
            }
        }
    ]})
}
