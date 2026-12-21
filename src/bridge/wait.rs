use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use super::encoding::sha256;
use super::log::{BridgeCursor, Record, snapshot};
use super::{App, BridgeError, Result, copilot, grok, hooks_dir, validate_session_id};

const POLL: Duration = Duration::from_millis(100);

pub(super) fn wait(
    app: App,
    session: &str,
    token: &str,
    expected: Option<&str>,
    timeout_sec: u64,
) -> Result<Value> {
    validate_session_id(session)?;
    let expected = expected
        .map(|hash| {
            if hash.len() != 64 || !hash.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                return Err(BridgeError::new(
                    "invalid_request",
                    "expected_sha256 must contain exactly 64 hex digits",
                ));
            }
            Ok(hash.to_ascii_lowercase())
        })
        .transpose()?;
    let original = BridgeCursor::decode(token, app, session)?;
    let path = app.path(session)?;
    let hooks = (app == App::Grok).then(hooks_dir).transpose()?;
    let started = Instant::now();
    let timeout = Duration::from_secs(timeout_sec);
    let mut progress = original.clone();
    let mut records = Vec::new();
    let mut delivery = "unseen";
    let mut confirming_question = false;

    loop {
        let mut log = snapshot(&path, Some(&progress), true).map_err(|mut error| {
            error.wait_delivery = Some(delivery);
            error
        })?;
        progress = log.cursor(app, session, &path, log.end);
        records.append(&mut log.records);
        let mut candidates = records.iter().enumerate().filter(|(_, record)| {
            app.is_user(record)
                && app.message(record).is_some_and(|message| {
                    expected
                        .as_ref()
                        .is_none_or(|hash| sha256(message.text.as_bytes()) == *hash)
                })
        });
        let matched = candidates.next();
        if let Some((_, user)) = matched {
            if candidates.any(|(_, other)| !app.same_user(user, other)) {
                return Ok(json!({
                    "app": app, "session_id": session,
                    "delivery_state": "ambiguous", "request_state": "unknown",
                    "observation_outcome": "log_error", "error": "ambiguous_delivery",
                    "messages": [], "resume_cursor": original.encode()?,
                    "cursor": progress.encode()?,
                }));
            }
            delivery = "matched";
        }
        let mut response = json!({
            "app": app, "session_id": session,
            "delivery_state": delivery, "request_state": "unknown",
            "observation_outcome": "timeout", "messages": [],
            "cursor": progress.encode()?,
            "resume_cursor": progress.encode()?,
        });
        if let Some((index, user)) = matched {
            // Replay the matched user on resume. This retains attribution and
            // allows the next wait to observe a question answer or a competitor.
            response["resume_cursor"] =
                json!(log.cursor(app, session, &path, user.start).encode()?);
            match observe(
                app,
                session,
                hooks.as_deref(),
                user,
                &records[index + 1..],
                &mut response,
            ) {
                Ok(Observation::Terminal) => {
                    response["observation_outcome"] = json!("terminal");
                    return Ok(response);
                }
                Ok(Observation::Question) => {
                    if confirming_question {
                        response["observation_outcome"] = json!("paused_for_input");
                        return Ok(response);
                    }
                    confirming_question = true;
                    continue;
                }
                Ok(Observation::Waiting) => {}
                Err(mut error) => {
                    error.wait_delivery = Some(delivery);
                    return Err(error);
                }
            }
        }
        confirming_question = false;
        let remaining = timeout.saturating_sub(started.elapsed());
        if remaining.is_zero() {
            return Ok(response);
        }
        thread::sleep(POLL.min(remaining));
    }
}

enum Observation {
    Waiting,
    Question,
    Terminal,
}

fn next_user<'a>(app: App, user: &Record, records: &'a [Record]) -> Option<(usize, &'a Record)> {
    records
        .iter()
        .enumerate()
        .find(|(_, record)| app.is_user(record) && !app.same_user(user, record))
}

fn observe(
    app: App,
    session: &str,
    hooks: Option<&std::path::Path>,
    user: &Record,
    records: &[Record],
    response: &mut Value,
) -> Result<Observation> {
    let next = next_user(app, user, records);
    let request = &records[..next.map_or(records.len(), |(index, _)| index)];
    let messages: Vec<_> = request
        .iter()
        .filter(|record| app.linked(user, record))
        .filter_map(|record| {
            let message = app.message(record)?;
            (message.role == "assistant").then_some((record.start, message))
        })
        .collect();
    let has_reply = messages.iter().any(|(_, message)| message.readable_reply());
    response["messages"] = json!(
        messages
            .iter()
            .map(|(start, message)| { message.output(app, 0, usize::MAX, *start) })
            .collect::<Vec<_>>()
    );

    if let Some(message) = app.message(user) {
        response["message_id"] = json!(message.message_id);
        response["interaction_id"] = json!(message.interaction_id);
    }

    match app {
        App::Copilot => {
            let events = || {
                request
                    .iter()
                    .filter(|record| copilot::belongs(user, record))
            };
            if let Some(abort) = events().find(|record| record.value["type"] == "abort") {
                response["request_state"] = json!("aborted");
                response["reason"] = abort.value["data"]["reason"].clone();
                return Ok(Observation::Terminal);
            }
            if let Some(question) = copilot::pending_question(events()) {
                response["request_state"] = json!("awaiting_user_input");
                response["pending_question"] = json!(question);
                return Ok(Observation::Question);
            }
            if has_reply && copilot::stop(events()) {
                response["request_state"] = json!("completed");
                return Ok(Observation::Terminal);
            }
            if next.is_none() {
                response["request_state"] = json!("running");
            }
        }
        App::Grok => {
            let hooks = hooks.expect("Grok hooks path resolved");
            if let Some(receipt) = grok::stop(hooks, session, user, next.map(|(_, record)| record))?
            {
                response["request_state"] = match receipt["status"].as_str() {
                    Some("completed") if has_reply => json!("completed"),
                    Some("aborted") => json!("aborted"),
                    Some("error") => json!("unknown"),
                    _ => return Ok(Observation::Waiting),
                };
                response["stop_receipt"] = receipt;
                return Ok(Observation::Terminal);
            }
        }
    }
    Ok(Observation::Waiting)
}
