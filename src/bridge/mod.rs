mod copilot;
mod encoding;
mod grok;
mod log;
mod wait;

use std::collections::HashMap;
use std::env;
use std::fs;
use std::io;
use std::path::{Component, Path, PathBuf};

use chrono::{DateTime, Utc};
use clap::{Subcommand, ValueEnum};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use self::encoding::sha256;
use self::log::{BridgeCursor, Record, snapshot};

type Result<T> = std::result::Result<T, BridgeError>;

#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub struct BridgeError {
    kind: &'static str,
    message: String,
    wait_delivery: Option<&'static str>,
}

impl BridgeError {
    fn new(kind: &'static str, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
            wait_delivery: None,
        }
    }

    pub fn kind(&self) -> &'static str {
        self.kind
    }

    pub fn response(&self) -> Value {
        let mut response = json!({"error": self.kind, "message": self.message});
        if let Some(delivery) = self.wait_delivery {
            response["delivery_state"] = json!(delivery);
            response["request_state"] = json!("unknown");
            response["observation_outcome"] = json!("log_error");
        }
        response
    }
}

impl From<io::Error> for BridgeError {
    fn from(error: io::Error) -> Self {
        let kind = match error.kind() {
            io::ErrorKind::NotFound => "file_missing",
            io::ErrorKind::PermissionDenied => "permission_denied",
            _ => "log_error",
        };
        Self::new(kind, error.to_string())
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize, ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum App {
    Copilot,
    Grok,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
pub enum ListApp {
    All,
    Copilot,
    Grok,
}

#[derive(Debug, Subcommand)]
pub enum BridgeCommand {
    /// Discover local desktop sessions.
    List {
        #[arg(long, value_enum, default_value = "all")]
        app: ListApp,
        #[arg(long, default_value_t = 20)]
        limit: usize,
        #[arg(long)]
        active_only: bool,
    },
    /// Read verbatim messages from complete transcript records.
    Read {
        #[arg(long, value_enum)]
        app: App,
        #[arg(long)]
        session: String,
        #[arg(long, default_value_t = 2)]
        last_turns: usize,
        #[arg(long)]
        after_cursor: Option<String>,
        #[arg(long)]
        include_commentary: bool,
        #[arg(long, default_value_t = 0)]
        offset_chars: usize,
        #[arg(long, default_value_t = 32_000)]
        max_chars: usize,
    },
    /// Capture the pre-send cursor and exact UTF-8 message digest.
    PrepareSend {
        #[arg(long, value_enum)]
        app: App,
        #[arg(long)]
        session: String,
        #[arg(long, conflicts_with = "message")]
        message_file: Option<PathBuf>,
        #[arg(long, allow_hyphen_values = true)]
        message: Option<String>,
    },
    /// Wait for evidence about a submission after the supplied cursor.
    Wait {
        #[arg(long, value_enum)]
        app: App,
        #[arg(long)]
        session: String,
        #[arg(long)]
        after_cursor: String,
        #[arg(long)]
        expected_sha256: Option<String>,
        #[arg(long, default_value_t = 600)]
        timeout_sec: u64,
    },
}

struct Session {
    active: bool,
    updated: Option<DateTime<Utc>>,
    value: Value,
}

struct Message {
    role: &'static str,
    text: String,
    tool_use: bool,
    message_id: Option<String>,
    interaction_id: Option<String>,
}

impl Message {
    fn readable_reply(&self) -> bool {
        self.role == "assistant" && !self.text.is_empty()
    }

    fn output(&self, app: App, offset: usize, max: usize, record_offset: u64) -> Value {
        let chars = self.text.chars().count();
        let text: String = self.text.chars().skip(offset).take(max).collect();
        let next = offset.saturating_add(max).min(chars);
        let mut output = json!({
            "role": self.role,
            "text": text,
            "byte_len": self.text.len(),
            "sha256": sha256(self.text.as_bytes()),
            "char_len": chars,
            "offset_chars": offset,
            "has_more": next < chars,
            "next_offset_chars": (next < chars).then_some(next),
            "record_offset": record_offset,
            "has_tool_use": self.tool_use,
        });
        if self.role == "assistant" {
            output["kind"] = json!(if app == App::Copilot && self.tool_use {
                "commentary"
            } else {
                "reply"
            });
        }
        if let Some(id) = &self.message_id {
            output["message_id"] = json!(id);
        }
        if let Some(id) = &self.interaction_id {
            output["interaction_id"] = json!(id);
        }
        output
    }
}

impl App {
    fn home(self) -> Result<PathBuf> {
        match self {
            Self::Copilot => home("CODEX_DELEGATE_COPILOT_HOME", ".copilot"),
            Self::Grok => home("CODEX_DELEGATE_GROK_HOME", ".grok"),
        }
    }

    fn path(self, id: &str) -> Result<PathBuf> {
        validate_session_id(id)?;
        let home = self.home()?;
        match self {
            Self::Copilot => copilot::path(&home, id),
            Self::Grok => grok::path(&home, id),
        }
    }

    fn message(self, record: &Record) -> Option<Message> {
        match self {
            Self::Copilot => copilot::message(record),
            Self::Grok => grok::message(record),
        }
    }

    fn is_user(self, record: &Record) -> bool {
        match self {
            Self::Copilot => copilot::is_user(record),
            Self::Grok => grok::is_user(record),
        }
    }

    fn same_user(self, first: &Record, second: &Record) -> bool {
        match self {
            Self::Copilot => copilot::same_user(first, second),
            Self::Grok => grok::same_user(first, second),
        }
    }

    fn linked(self, user: &Record, assistant: &Record) -> bool {
        match self {
            Self::Copilot => copilot::linked(user, assistant),
            Self::Grok => grok::linked(user, assistant),
        }
    }
}

fn home(variable: &str, fallback: &str) -> Result<PathBuf> {
    let path = env::var_os(variable).map(PathBuf::from).map_or_else(
        || crate::config::user_home().map(|path| path.join(fallback)),
        Ok,
    )?;
    Ok(std::path::absolute(path)?)
}

fn hooks_dir() -> Result<PathBuf> {
    home(
        "CODEX_DELEGATE_BRIDGE_GROK_HOOKS_DIR",
        ".codex-delegate/bridge/grok-hooks",
    )
}

fn validate_session_id(id: &str) -> Result<()> {
    let mut components = Path::new(id).components();
    if !matches!(components.next(), Some(Component::Normal(name)) if name == id)
        || components.next().is_some()
        || id.contains('\0')
    {
        return Err(BridgeError::new(
            "invalid_session",
            "session ID must be one path component",
        ));
    }
    Ok(())
}

fn timestamp(value: &Value) -> Option<DateTime<Utc>> {
    if let Some(text) = value.as_str() {
        return DateTime::parse_from_rfc3339(text)
            .ok()
            .map(|time| time.to_utc())
            .or_else(|| {
                chrono::NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f")
                    .ok()
                    .map(|time| time.and_utc())
            })
            .or_else(|| text.parse::<i64>().ok().and_then(epoch));
    }
    value.as_i64().and_then(epoch)
}

fn epoch(value: i64) -> Option<DateTime<Utc>> {
    if value.unsigned_abs() >= 100_000_000_000 {
        DateTime::from_timestamp_millis(value)
    } else {
        DateTime::from_timestamp(value, 0)
    }
}

pub fn run(action: BridgeCommand) -> Result<Value> {
    match action {
        BridgeCommand::List {
            app,
            limit,
            active_only,
        } => list(app, limit, active_only),
        BridgeCommand::PrepareSend {
            app,
            session,
            message_file,
            message,
        } => {
            let hash = match message_file {
                Some(path) => {
                    let text = fs::read_to_string(path)?;
                    Some(sha256(text.as_bytes()))
                }
                None => message.map(|text| sha256(text.as_bytes())),
            };
            let path = app.path(&session)?;
            let log = snapshot(&path, None, false)?;
            let question = (app == App::Copilot)
                .then(|| copilot::latest_question(&log.records))
                .flatten();
            let state = if question.is_some() {
                "awaiting_user_input"
            } else {
                "unknown"
            };
            let mut response = json!({
                "app": app, "session_id": session, "expected_sha256": hash,
                "cursor": log.cursor(app, &session, &path, log.end).encode()?,
                "session_state": state,
            });
            if question.is_some() {
                response["warning"] =
                    json!("Answer the pending question in the target session before submitting.");
            } else if hash.is_none() {
                response["warning"] =
                    json!("No message digest was supplied for exact delivery matching.");
            }
            Ok(response)
        }
        BridgeCommand::Read {
            app,
            session,
            last_turns,
            after_cursor,
            include_commentary,
            offset_chars,
            max_chars,
        } => {
            if max_chars == 0 {
                return Err(BridgeError::new(
                    "invalid_request",
                    "max_chars must be greater than zero",
                ));
            }
            let cursor = after_cursor
                .as_deref()
                .map(|token| BridgeCursor::decode(token, app, &session))
                .transpose()?;
            let path = app.path(&session)?;
            let log = snapshot(&path, cursor.as_ref(), false)?;
            let (turns, total) = read_turns(
                app,
                &log.records,
                cursor.map_or(0, |cursor| cursor.byte_offset),
                last_turns,
                include_commentary,
                offset_chars,
                max_chars,
            );
            let next = offset_chars.saturating_add(max_chars);
            Ok(json!({
                "app": app, "session_id": session,
                "cursor": log.cursor(app, &session, &path, log.end).encode()?,
                "turns": turns,
                "offset_chars": offset_chars, "max_chars": max_chars,
                "total_chars": total, "has_more": next < total,
                "next_offset_chars": (next < total).then_some(next),
            }))
        }
        BridgeCommand::Wait {
            app,
            session,
            after_cursor,
            expected_sha256,
            timeout_sec,
        } => wait::wait(
            app,
            &session,
            &after_cursor,
            expected_sha256.as_deref(),
            timeout_sec,
        )
        .map_err(|mut error| {
            error.wait_delivery.get_or_insert("unseen");
            error
        }),
    }
}

fn list(app: ListApp, limit: usize, active_only: bool) -> Result<Value> {
    let mut sessions = Vec::new();
    let copilot_home = matches!(app, ListApp::All | ListApp::Copilot)
        .then(|| App::Copilot.home())
        .transpose()?;
    if let Some(home) = &copilot_home {
        match copilot::list(home) {
            Ok(found) => sessions.extend(found),
            Err(error) if matches!(app, ListApp::All) && error.kind == "db_missing" => {}
            Err(error) => return Err(error),
        }
    }
    if matches!(app, ListApp::All | ListApp::Grok) {
        sessions.extend(grok::list(&App::Grok.home()?, &hooks_dir()?)?);
    }
    sessions.sort_by(|first, second| {
        second.updated.cmp(&first.updated).then_with(|| {
            ["app", "session_id", "project_slug"]
                .into_iter()
                .map(|key| first.value[key].as_str().cmp(&second.value[key].as_str()))
                .find(|ordering| !ordering.is_eq())
                .unwrap_or(std::cmp::Ordering::Equal)
        })
    });
    let sessions: Vec<_> = sessions
        .into_iter()
        .map(|mut session| {
            if let Some(home) = copilot_home
                .as_ref()
                .filter(|_| session.value["app"] == "copilot")
            {
                copilot::observe_session(home, &mut session);
            }
            session
        })
        .filter(|session| !active_only || session.active)
        .take(limit)
        .map(|session| session.value)
        .collect();
    Ok(json!({ "sessions": sessions }))
}

fn read_turns(
    app: App,
    records: &[Record],
    after: u64,
    last_turns: usize,
    include_commentary: bool,
    offset: usize,
    max: usize,
) -> (Vec<Value>, usize) {
    // Group by original submission while consuming the character budget in
    // transcript order. Grok records without a preceding user form a group.
    let mut users: Vec<Option<&Record>> = vec![None];
    let mut submissions = HashMap::new();
    let mut interactions = HashMap::new();
    let mut current_grok_turn = 0usize;
    let mut messages = Vec::new();
    for record in records {
        if app.is_user(record) {
            let existing = users
                .iter()
                .enumerate()
                .skip(1)
                .rev()
                .find_map(|(index, user)| {
                    user.filter(|user| app.same_user(user, record))
                        .map(|_| index)
                });
            let (turn, is_replay) = match existing {
                Some(index) => (index, true),
                None => {
                    users.push(Some(record));
                    (users.len() - 1, false)
                }
            };
            current_grok_turn = turn;
            if !is_replay && app == App::Copilot {
                let data = &record.value["data"];
                if let Some(id) = data["messageId"].as_str().filter(|id| !id.is_empty()) {
                    submissions.insert(id, turn);
                }
                if let Some(id) = data["interactionId"].as_str().filter(|id| !id.is_empty()) {
                    interactions.insert(id, turn);
                }
            }
            let original_already_in_window =
                is_replay && users[turn].is_some_and(|orig| orig.start >= after);
            if record.start >= after && !original_already_in_window {
                if let Some(message) = app.message(record) {
                    messages.push((turn, record.start, message));
                }
            }
        } else if record.start >= after {
            let Some(message) = app.message(record) else {
                continue;
            };
            if app == App::Copilot && message.tool_use && !include_commentary {
                continue;
            }
            let turn = match app {
                App::Copilot => record.value["data"]["originatingMessageId"]
                    .as_str()
                    .and_then(|id| submissions.get(id).copied())
                    .or_else(|| {
                        message
                            .interaction_id
                            .as_deref()
                            .and_then(|id| interactions.get(id).copied())
                    }),
                App::Grok => Some(current_grok_turn)
                    .filter(|&index| users[index].is_none_or(|user| grok::linked(user, record))),
            };
            if let Some(turn) = turn {
                messages.push((turn, record.start, message));
            }
        }
    }

    let mut visible = vec![false; users.len()];
    for (turn, _, _) in &messages {
        visible[*turn] = true;
    }
    let mut selected: Vec<_> = users
        .iter()
        .enumerate()
        .filter(|&(index, user)| user.is_some_and(|user| user.start >= after) || visible[index])
        .map(|(index, _)| index)
        .collect();
    selected.drain(..selected.len().saturating_sub(last_turns));
    let mut pages = vec![Vec::new(); selected.len()];
    let page_end = offset.saturating_add(max);
    let mut total: usize = 0;
    for (turn, record_offset, message) in messages {
        let Ok(index) = selected.binary_search(&turn) else {
            continue;
        };
        let start = total;
        let chars = message.text.chars().count();
        total = total.saturating_add(chars);
        let included = if chars == 0 {
            (start == 0 && offset == 0) || (start > offset && start <= page_end)
        } else {
            start < page_end && total > offset
        };
        if included {
            pages[index].push(message.output(
                app,
                offset.saturating_sub(start),
                page_end - start.max(offset),
                record_offset,
            ));
        }
    }
    let turns = selected.into_iter().zip(pages)
        .filter(|(_, messages)| !messages.is_empty())
        .map(|(index, messages)| {
            let user = users[index];
            let message = user.and_then(|user| app.message(user));
            json!({
                "user_record_offset": user.map(|user| user.start),
                "message_id": message.as_ref().and_then(|message| message.message_id.as_deref()),
                "interaction_id": message.as_ref().and_then(|message| message.interaction_id.as_deref()),
                "messages": messages,
            })
        })
        .collect();
    (turns, total)
}
