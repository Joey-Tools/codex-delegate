use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};

use chrono::{DateTime, Utc};
use serde_json::{Value, json};

use super::log::{Record, snapshot};
use super::{BridgeError, Message, Result, Session, timestamp, validate_session_id};

struct Transcript {
    id: String,
    project: String,
    path: PathBuf,
    updated: DateTime<Utc>,
}

fn directories(path: &Path) -> Result<Vec<fs::DirEntry>> {
    let entries = match fs::read_dir(path) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    let mut directories = Vec::new();
    for entry in entries {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            directories.push(entry);
        }
    }
    Ok(directories)
}

fn discover(home: &Path, session: Option<&str>) -> Result<Vec<Transcript>> {
    let projects = home.join("agent-host-daemon/projects");
    let mut transcripts = Vec::new();
    for project in directories(&projects)? {
        let Ok(slug) = project.file_name().into_string() else {
            continue;
        };
        let root = project.path().join("agent-transcripts");
        match fs::symlink_metadata(&root) {
            Ok(metadata) if metadata.is_dir() => {}
            Ok(_) => continue,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error.into()),
        }
        let ids = if let Some(id) = session {
            vec![id.to_owned()]
        } else {
            directories(&root)?
                .into_iter()
                .filter_map(|entry| entry.file_name().into_string().ok())
                .collect()
        };
        for id in ids {
            validate_session_id(&id)?;
            let dir = root.join(&id);
            match fs::symlink_metadata(&dir) {
                Ok(metadata) if metadata.is_dir() => {}
                Ok(_) => continue,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error.into()),
            }
            let path = dir.join(format!("{id}.jsonl"));
            match fs::symlink_metadata(&path) {
                Ok(metadata) if metadata.is_file() || session.is_some() => {
                    transcripts.push(Transcript {
                        id,
                        project: slug.clone(),
                        path,
                        updated: metadata.modified()?.into(),
                    });
                }
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
    }
    Ok(transcripts)
}

pub(super) fn path(home: &Path, id: &str) -> Result<PathBuf> {
    let mut transcripts = discover(home, Some(id))?.into_iter();
    let transcript = transcripts
        .next()
        .ok_or_else(|| BridgeError::new("file_missing", "Grok session transcript not found"))?;
    if transcripts.next().is_some() {
        return Err(BridgeError::new(
            "ambiguous_session",
            "Grok session exists in multiple project directories",
        ));
    }
    Ok(transcript.path)
}

pub(super) fn list(home: &Path, hooks: &Path) -> Result<Vec<Session>> {
    let now = Utc::now();
    let transcripts = discover(home, None)?;
    let mut seen = HashSet::new();
    let mut duplicate = HashSet::new();
    for transcript in &transcripts {
        if !seen.insert(transcript.id.as_str()) {
            duplicate.insert(transcript.id.as_str());
        }
    }
    let sessions = transcripts
        .iter()
        .map(|transcript| {
            let live_state = if duplicate.contains(transcript.id.as_str()) {
                "unknown"
            } else {
                live_state(hooks, &transcript.id, now)
            };
            Session {
                active: live_state == "active",
                updated: Some(transcript.updated),
                value: json!({
                    "app": "grok",
                    "session_id": transcript.id,
                    "project_slug": transcript.project,
                    "transcript_path": transcript.path,
                    "updated_at": transcript.updated,
                    "live_state": live_state,
                }),
            }
        })
        .collect();
    Ok(sessions)
}

fn live_state(hooks: &Path, id: &str, now: DateTime<Utc>) -> &'static str {
    receipts(hooks, id)
        .ok()
        .and_then(|receipts| receipts.into_iter().max_by_key(|receipt| receipt.time))
        .filter(|receipt| {
            receipt.time <= now && now - receipt.time <= chrono::TimeDelta::minutes(5)
        })
        .map_or("unknown", |receipt| match receipt.event.as_str() {
            "beforeSubmitPrompt" => "active",
            "afterAgentResponse"
                if matches!(receipt.status.as_deref(), Some("running" | "active")) =>
            {
                "active"
            }
            "stop" if valid_status(receipt.status.as_deref()) => "inactive",
            _ => "unknown",
        })
}

pub(super) fn is_user(record: &Record) -> bool {
    record.value["role"] == "user"
}

pub(super) fn message(record: &Record) -> Option<Message> {
    let role = match record.value["role"].as_str()? {
        "user" => "user",
        "assistant" => "assistant",
        _ => return None,
    };
    let data = &record.value["message"];
    let mut blocks = data["content"].as_array()?.iter();
    let mut text = String::new();
    let mut has_text = false;
    let mut tool_use = false;
    for block in &mut blocks {
        match block["type"].as_str() {
            Some("text") => {
                text.push_str(block["text"].as_str()?);
                has_text = true;
            }
            Some("tool_use") => tool_use = true,
            _ => {}
        }
    }
    if !has_text && (!tool_use || role == "user") {
        return None;
    }
    Some(Message {
        role,
        text,
        tool_use,
        message_id: data["id"].as_str().map(str::to_owned),
        interaction_id: None,
    })
}

fn generation(value: &Value) -> Option<&str> {
    value["generation_id"]
        .as_str()
        .or_else(|| value["generationId"].as_str())
        .filter(|id| !id.is_empty())
}

fn record_time(value: &Value) -> Option<DateTime<Utc>> {
    timestamp(&value["timestamp"]).or_else(|| timestamp(&value["message"]["timestamp"]))
}

struct Receipt {
    generation: String,
    event: String,
    status: Option<String>,
    time: DateTime<Utc>,
    detail: Value,
}

fn receipts(hooks: &Path, id: &str) -> Result<Vec<Receipt>> {
    let log = match snapshot(&hooks.join(format!("{id}.jsonl")), None, false) {
        Ok(log) => log,
        Err(error) if error.kind() == "file_missing" => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    Ok(log
        .records
        .into_iter()
        .filter_map(|record| {
            let value = record.value;
            if value["conversation_id"].as_str() != Some(id) {
                return None;
            }
            let event = value["event"].as_str()?;
            if !matches!(event, "beforeSubmitPrompt" | "afterAgentResponse" | "stop") {
                return None;
            }
            Some(Receipt {
                generation: generation(&value)?.to_owned(),
                event: event.to_owned(),
                status: value["status"].as_str().map(str::to_owned),
                time: record_time(&value)?,
                detail: value,
            })
        })
        .collect())
}

fn valid_status(status: Option<&str>) -> bool {
    matches!(status, Some("completed" | "aborted" | "error"))
}

pub(super) fn stop(
    hooks: &Path,
    id: &str,
    user: &Record,
    next: Option<&Record>,
) -> Result<Option<Value>> {
    let log = receipts(hooks, id)?;
    let submitted = record_time(&user.value);
    let next_time = next.and_then(|record| record_time(&record.value));
    let explicit_generation =
        generation(&user.value).or_else(|| generation(&user.value["message"]));
    // With no generation on the transcript, require a hook start identifying
    // the same submission timestamp. A later stop by itself could be from an
    // unrelated generation still running when the user sent this prompt.
    let mut possible = log
        .iter()
        .filter(|receipt| receipt.event == "beforeSubmitPrompt" && Some(receipt.time) == submitted);
    let generation = explicit_generation.or_else(|| {
        let first = &possible.next()?.generation;
        possible
            .all(|receipt| receipt.generation == *first)
            .then_some(first.as_str())
    });
    let Some(generation) = generation else {
        return Ok(None);
    };
    let mut matches = log.iter().filter(|receipt| {
        receipt.event == "stop"
            && receipt.generation == generation
            && receipt.time <= Utc::now()
            && submitted.is_none_or(|submitted| receipt.time > submitted)
            && next_time.is_none_or(|next_time| receipt.time < next_time)
    });
    let Some(first) = matches.next() else {
        return Ok(None);
    };
    if !valid_status(first.status.as_deref()) || matches.any(|next| next.status != first.status) {
        return Ok(None);
    }
    Ok(Some(first.detail.clone()))
}

pub(super) fn same_user(first: &Record, second: &Record) -> bool {
    let first_gen = generation(&first.value).or_else(|| generation(&first.value["message"]));
    let second_gen = generation(&second.value).or_else(|| generation(&second.value["message"]));
    first_gen.is_some()
        && first_gen == second_gen
        && first.value["message"] == second.value["message"]
}

pub(super) fn linked(user: &Record, assistant: &Record) -> bool {
    let user = generation(&user.value).or_else(|| generation(&user.value["message"]));
    let assistant =
        generation(&assistant.value).or_else(|| generation(&assistant.value["message"]));
    user.is_none() || assistant.is_none() || user == assistant
}
