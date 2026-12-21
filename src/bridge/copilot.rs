use std::collections::BTreeMap;
use std::path::Path;

use rusqlite::Transaction;
use serde::Serialize;
use serde_json::{Value, json};

use super::log::{Record, snapshot};
use super::{BridgeError, Message, Result, Session, timestamp};
use crate::observer::{Database, ErrorKind, ObserverError};

fn db_error(error: ObserverError) -> BridgeError {
    let kind = match error.kind {
        ErrorKind::DbMissing => "db_missing",
        ErrorKind::PermissionDenied => "permission_denied",
        ErrorKind::SchemaMismatch => "schema_mismatch",
        ErrorKind::BusyTimeout => "busy_timeout",
        ErrorKind::SqliteError => "sqlite_error",
    };
    BridgeError::new(kind, error.to_string())
}

fn columns(tx: &Transaction<'_>, table: &str) -> rusqlite::Result<Vec<String>> {
    let mut statement = tx.prepare("SELECT name FROM pragma_table_info(?1)")?;
    statement.query_map([table], |row| row.get(0))?.collect()
}

fn col(columns: &[String], name: &str, expression: &str, fallback: &'static str) -> String {
    if columns.iter().any(|column| column == name) {
        expression.to_owned()
    } else {
        fallback.to_owned()
    }
}

pub(super) fn list(home: &Path) -> Result<Vec<Session>> {
    let mut database = Database::new(home.join("data.db"));
    let mut sessions = database
        .read(|tx| {
            let sessions = columns(tx, "sessions")?;
            let workspaces = columns(tx, "workspaces")?;
            let projects = columns(tx, "projects")?;
            let has = |columns: &[String], name: &str| columns.iter().any(|column| column == name);
            let workspace_join = has(&workspaces, "session_id");
            let project_join =
                workspace_join && has(&workspaces, "project_id") && has(&projects, "id");
            let workspace_cols = if workspace_join { &workspaces[..] } else { &[] };
            let project_cols = if project_join { &projects[..] } else { &[] };
            let workspace_name = col(workspace_cols, "name", "w.name", "NULL");
            let project_name = col(project_cols, "name", "p.name", "NULL");
            let branch = col(workspace_cols, "branch", "w.branch", "NULL");
            let workspace_archive = col(
                workspace_cols,
                "archived_at",
                " AND w.archived_at IS NULL",
                "",
            );
            let workspace_join = if workspace_join {
                format!("LEFT JOIN workspaces w ON w.session_id = s.id{workspace_archive}")
            } else {
                String::new()
            };
            let project_join = if project_join {
                "LEFT JOIN projects p ON p.id = w.project_id"
            } else {
                ""
            };
            let title = col(&sessions, "title", "s.title", "NULL");
            let running = col(&sessions, "is_running", "s.is_running", "NULL");
            let interrupted = col(&sessions, "was_interrupted", "s.was_interrupted", "NULL");
            let updated_at = col(&sessions, "updated_at", "s.updated_at", "NULL");
            let archived = col(&sessions, "archived_at", "WHERE s.archived_at IS NULL", "");
            let app_url = col(&sessions, "app_url", "s.app_url", "NULL");
            let query = format!(
                "SELECT s.id, {title}, COALESCE({workspace_name}, {project_name}), {branch},
                    {running}, {interrupted}, {updated_at}, {app_url}
             FROM sessions s {workspace_join} {project_join} {archived}
             ORDER BY s.id, {workspace_name}, {branch}, {project_name}"
            );
            let mut statement = tx.prepare(&query)?;
            let rows = statement.query_map([], |row| {
                use rusqlite::types::ValueRef;
                let updated_at = match row.get_ref(6)? {
                    ValueRef::Null => Value::Null,
                    ValueRef::Integer(value) => json!(value),
                    ValueRef::Real(value) => json!(value),
                    _ => json!(row.get::<_, String>(6)?),
                };
                let mut session = json!({
                    "app": "copilot",
                    "session_id": row.get::<_, String>(0)?,
                    "title": row.get::<_, Option<String>>(1)?,
                    "workspace_name": row.get::<_, Option<String>>(2)?,
                    "branch": row.get::<_, Option<String>>(3)?,
                    "is_running": row.get::<_, Option<bool>>(4)?,
                    "was_interrupted": row.get::<_, Option<bool>>(5)?,
                    "updated_at": updated_at,
                });
                if let Some(url) = row.get::<_, Option<String>>(7)?.filter(|url| {
                    url.strip_prefix("github-app://")
                        .is_some_and(|target| !target.is_empty())
                }) {
                    session["app_url"] = json!(url);
                }
                Ok(session)
            })?;
            rows.collect::<rusqlite::Result<Vec<Value>>>()
        })
        .map_err(db_error)?;

    sessions.dedup_by(|a, b| a["session_id"] == b["session_id"]);
    sessions
        .into_iter()
        .map(|row| {
            let id = row["session_id"].as_str().expect("selected as a string");
            super::validate_session_id(id)
                .map_err(|error| BridgeError::new("schema_mismatch", error.to_string()))?;
            Ok(Session {
                active: row["is_running"] == true,
                updated: timestamp(&row["updated_at"]),
                value: row,
            })
        })
        .collect()
}

pub(super) fn observe_session(home: &Path, session: &mut Session) {
    let id = session.value["session_id"]
        .as_str()
        .expect("selected as a string");
    let awaiting = path(home, id).and_then(|path| snapshot(&path, None, false));
    let awaiting = match awaiting {
        Ok(log) => Some(latest_question(&log.records).is_some()),
        Err(error) if error.kind() == "file_missing" => Some(false),
        Err(_) => None,
    };
    session.active |= awaiting == Some(true);
    session.value["awaiting_input"] = json!(awaiting);
}

pub(super) fn path(home: &Path, id: &str) -> Result<std::path::PathBuf> {
    let state = home.join("session-state");
    let session = state.join(id);
    for dir in [&state, &session] {
        if !std::fs::symlink_metadata(dir)?.is_dir() {
            return Err(BridgeError::new(
                "file_replaced",
                "session path is not a directory",
            ));
        }
    }
    Ok(session.join("events.jsonl"))
}

pub(super) fn latest_question(records: &[Record]) -> Option<Question> {
    let latest = records.iter().rposition(is_user);
    match latest {
        Some(last_index) => {
            let start = records[..=last_index]
                .iter()
                .position(|record| is_user(record) && same_user(record, &records[last_index]))
                .unwrap_or(last_index);
            pending_question(
                records[start + 1..]
                    .iter()
                    .filter(|record| belongs(&records[start], record)),
            )
        }
        None => pending_question(records.iter()),
    }
}

pub(super) fn is_user(record: &Record) -> bool {
    record.value["type"] == "user.message"
}

pub(super) fn message(record: &Record) -> Option<Message> {
    let data = &record.value["data"];
    let role = match record.value["type"].as_str()? {
        "user.message" => "user",
        "assistant.message" => "assistant",
        _ => return None,
    };
    let tool_use = data["toolRequests"]
        .as_array()
        .is_some_and(|tools| !tools.is_empty());
    Some(Message {
        role,
        text: data["content"].as_str()?.to_owned(),
        tool_use,
        message_id: data["messageId"].as_str().map(str::to_owned),
        interaction_id: data["interactionId"].as_str().map(str::to_owned),
    })
}

pub(super) fn same_user(first: &Record, second: &Record) -> bool {
    let first = &first.value["data"];
    let second = &second.value["data"];
    same_id(&first["messageId"], &second["messageId"])
        && first["interactionId"] == second["interactionId"]
        && first["content"] == second["content"]
}

fn same_id(first: &Value, second: &Value) -> bool {
    first
        .as_str()
        .is_some_and(|id| !id.is_empty() && second.as_str() == Some(id))
}

pub(super) fn linked(user: &Record, assistant: &Record) -> bool {
    let user = &user.value["data"];
    let assistant = &assistant.value["data"];
    same_id(&user["messageId"], &assistant["originatingMessageId"])
        || same_id(&user["interactionId"], &assistant["interactionId"])
}

pub(super) fn belongs(user: &Record, event: &Record) -> bool {
    let data = &event.value["data"];
    if data["originatingMessageId"].is_null() && data["interactionId"].is_null() {
        return true;
    }
    linked(user, event)
}

#[derive(Serialize)]
pub(super) struct Question {
    tool_call_id: String,
    message: Value,
    requested_schema: Value,
}

pub(super) fn pending_question<'a>(
    records: impl IntoIterator<Item = &'a Record>,
) -> Option<Question> {
    let mut pending = BTreeMap::new();
    for record in records {
        let data = &record.value["data"];
        if record.value["type"] == "abort" {
            pending.clear();
        }
        let Some(id) = data["toolCallId"].as_str().filter(|id| !id.is_empty()) else {
            continue;
        };
        match record.value["type"].as_str() {
            Some("tool.execution_start") if data["toolName"] == "ask_user" => {
                pending.insert(id, (record.start, &data["arguments"]));
            }
            Some("human_response.recorded" | "tool.execution_complete") => {
                pending.remove(id);
            }
            _ => {}
        }
    }
    pending
        .into_iter()
        .min_by_key(|(_, (offset, _))| *offset)
        .map(|(id, (_, args))| Question {
            tool_call_id: id.to_owned(),
            message: args["message"].clone(),
            requested_schema: args["requestedSchema"].clone(),
        })
}

pub(super) fn stop<'a>(records: impl IntoIterator<Item = &'a Record>) -> bool {
    let mut started = Vec::new();
    let mut terminal = false;
    for record in records {
        let data = &record.value["data"];
        if data["hookType"] != "agentStop" {
            continue;
        }
        let id = ["hookCallId", "hookId", "executionId"]
            .into_iter()
            .find_map(|key| data[key].as_str().map(|id| (key, id)));
        match record.value["type"].as_str() {
            Some("hook.start") => {
                started.push((id, &data["input"]["stopReason"]));
                terminal = false;
            }
            Some("hook.end") => {
                let pair = started.iter().rposition(|(start_id, reason)| {
                    *start_id == id
                        && (id.is_some() || started.len() == 1)
                        && (reason.is_null()
                            || data["input"]["stopReason"].is_null()
                            || **reason == data["input"]["stopReason"])
                });
                terminal = pair.is_some_and(|index| {
                    started.remove(index);
                    !continuation(&data["output"])
                });
            }
            _ => {}
        }
    }
    terminal && started.is_empty()
}

fn continuation(output: &Value) -> bool {
    match output {
        Value::Object(fields) => fields.iter().any(|(key, value)| {
            let key = key.to_ascii_lowercase().replace(['_', '-'], "");
            match key.as_str() {
                "continue" | "shouldcontinue" => *value != false && !value.is_null(),
                "decision" => value.as_str().is_some_and(|decision| {
                    decision.eq_ignore_ascii_case("block")
                        || decision.eq_ignore_ascii_case("continue")
                }),
                "prompt" | "continuation" | "continuationprompt" | "followupprompt" | "reason" => {
                    !value.is_null() && *value != false && value.as_str() != Some("")
                }
                _ => match value {
                    Value::Object(_) | Value::Array(_) => continuation(value),
                    _ if matches!(key.as_str(), "output" | "stdout" | "result" | "response") => {
                        continuation(value)
                    }
                    _ => false,
                },
            }
        }),
        Value::Array(items) => items.iter().any(continuation),
        Value::String(text) if !text.trim().is_empty() => {
            serde_json::from_str::<Value>(text).map_or(true, |decoded| continuation(&decoded))
        }
        _ => false,
    }
}
