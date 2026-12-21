use std::io;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::Duration;

use rusqlite::{Connection, Error, ErrorCode, OpenFlags, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorKind {
    DbMissing,
    PermissionDenied,
    SchemaMismatch,
    BusyTimeout,
    SqliteError,
}

#[derive(Debug, thiserror::Error)]
#[error("{kind:?} ({path}): {detail}")]
pub struct ObserverError {
    pub kind: ErrorKind,
    pub path: PathBuf,
    pub detail: String,
}

pub(crate) struct Database {
    path: PathBuf,
    connection: Option<((u64, u64), Connection)>,
}

impl Database {
    pub(crate) fn new(path: PathBuf) -> Self {
        Self {
            path: Path::new(".").join(path),
            connection: None,
        }
    }

    fn error(&self, kind: ErrorKind, detail: impl ToString) -> ObserverError {
        ObserverError {
            kind,
            path: self.path.clone(),
            detail: detail.to_string(),
        }
    }

    fn identity(&self) -> Result<(u64, u64), ObserverError> {
        let metadata = std::fs::metadata(&self.path).map_err(|error| {
            let kind = match error.kind() {
                io::ErrorKind::NotFound => ErrorKind::DbMissing,
                io::ErrorKind::PermissionDenied => ErrorKind::PermissionDenied,
                _ => ErrorKind::SqliteError,
            };
            self.error(kind, error)
        })?;
        Ok((metadata.dev(), metadata.ino()))
    }

    fn classify(&self, error: Error) -> ObserverError {
        let kind = match &error {
            Error::SqliteFailure(code, message) => {
                self.classify_sqlite(code.code, message.as_deref())
            }
            Error::SqlInputError { error, msg, .. } => self.classify_sqlite(error.code, Some(msg)),
            Error::InvalidColumnType(..)
            | Error::InvalidColumnName(_)
            | Error::InvalidColumnIndex(_)
            | Error::FromSqlConversionFailure(..) => ErrorKind::SchemaMismatch,
            _ => ErrorKind::SqliteError,
        };
        self.error(kind, error)
    }

    fn classify_sqlite(&self, code: ErrorCode, message: Option<&str>) -> ErrorKind {
        match code {
            ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked => ErrorKind::BusyTimeout,
            ErrorCode::PermissionDenied | ErrorCode::ReadOnly => ErrorKind::PermissionDenied,
            ErrorCode::CannotOpen => {
                if let Err(error) = self.identity() {
                    return error.kind;
                }
                // A read-only WAL connection also needs access to its sidecars.
                let sidecar = |suffix| {
                    let mut name = self.path.as_os_str().to_os_string();
                    name.push(suffix);
                    PathBuf::from(name)
                };
                let wal = sidecar("-wal");
                let shm = sidecar("-shm");
                if [&self.path, &wal, &shm].iter().any(|path| {
                    std::fs::File::open(path)
                        .is_err_and(|error| error.kind() == io::ErrorKind::PermissionDenied)
                }) {
                    ErrorKind::PermissionDenied
                } else {
                    ErrorKind::SqliteError
                }
            }
            ErrorCode::SchemaChanged => ErrorKind::SchemaMismatch,
            ErrorCode::Unknown
                if message.is_some_and(|text| {
                    text.starts_with("no such table:") || text.starts_with("no such column:")
                }) =>
            {
                ErrorKind::SchemaMismatch
            }
            _ => ErrorKind::SqliteError,
        }
    }

    pub(crate) fn read<T>(
        &mut self,
        query: impl Fn(&Transaction<'_>) -> rusqlite::Result<T>,
    ) -> Result<T, ObserverError> {
        for delay in [Some(5), Some(10), Some(20), Some(40), None] {
            let identity = self.identity()?;
            if self
                .connection
                .as_ref()
                .is_none_or(|(id, _)| *id != identity)
            {
                self.connection = None;
                let flags = OpenFlags::SQLITE_OPEN_READ_ONLY
                    | OpenFlags::SQLITE_OPEN_URI
                    | OpenFlags::SQLITE_OPEN_NO_MUTEX;
                let connect =
                    Connection::open_with_flags(&self.path, flags).and_then(|connection| {
                        connection.busy_timeout(Duration::ZERO)?;
                        Ok(connection)
                    });
                match connect {
                    Ok(connection) => self.connection = Some((identity, connection)),
                    Err(error) => {
                        let error = self.classify(error);
                        if let Some(delay) = delay.filter(|_| error.kind == ErrorKind::BusyTimeout)
                        {
                            thread::sleep(Duration::from_millis(delay));
                            continue;
                        }
                        return Err(error);
                    }
                }
            }

            let (_, connection) = self.connection.as_mut().expect("opened above");
            let result = connection
                .transaction()
                .and_then(|transaction| query(&transaction));
            // An unlinked main database can remain readable through the old connection.
            // Compare device/inode only. WAL writes need not preserve size or timestamps.
            let current = self.identity()?;
            if current != identity {
                self.connection = None;
                if delay.is_some() {
                    continue;
                }
                return Err(self.error(
                    ErrorKind::SqliteError,
                    "database repeatedly replaced during read",
                ));
            }
            match result.map_err(|error| self.classify(error)) {
                Err(error) if error.kind == ErrorKind::BusyTimeout && delay.is_some() => {
                    thread::sleep(Duration::from_millis(delay.expect("checked above")));
                }
                result => return result,
            }
        }
        unreachable!("last read attempt returns")
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Correlation {
    None,
    Matched { turn_id: String },
    Conflict { turn_ids: Vec<String> },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Turn {
    pub status: String,
    pub final_agent_item_id: Option<String>,
}

impl Turn {
    pub fn terminal(&self) -> bool {
        matches!(self.status.as_str(), "completed" | "interrupted" | "failed")
    }
}

#[derive(Debug, Clone)]
pub struct ThreadInfo {
    pub id: String,
    pub source: String,
    pub cwd: String,
    pub title: String,
    pub archived: bool,
}

pub struct Observer {
    history: Database,
    state: Database,
    queue: Database,
}

impl Observer {
    pub fn new(home: &Path) -> Self {
        Self {
            history: Database::new(home.join("thread_history_1.sqlite")),
            state: Database::new(home.join("state_5.sqlite")),
            queue: Database::new(home.join("queue_1.sqlite")),
        }
    }

    pub fn thread(&mut self, thread_id: &str) -> Result<Option<ThreadInfo>, ObserverError> {
        self.state.read(|tx| {
            tx.query_row(
                "SELECT id, source, cwd, title, archived FROM threads WHERE id = ?1",
                [thread_id],
                |row| {
                    Ok(ThreadInfo {
                        id: row.get(0)?,
                        source: row.get(1)?,
                        cwd: row.get(2)?,
                        title: row.get(3)?,
                        archived: row.get(4)?,
                    })
                },
            )
            .optional()
        })
    }

    pub fn queue_count(&mut self, thread_id: &str) -> Result<u64, ObserverError> {
        self.queue.read(|tx| {
            tx.query_row(
                "SELECT count(*) FROM queued_items WHERE thread_id = ?1",
                [thread_id],
                |row| row.get(0),
            )
        })
    }

    pub fn correlate(
        &mut self,
        thread_id: &str,
        marker: &str,
    ) -> Result<Correlation, ObserverError> {
        self.observe(thread_id, marker)
            .map(|(correlation, _)| correlation)
    }

    pub fn observe(
        &mut self,
        thread_id: &str,
        marker: &str,
    ) -> Result<(Correlation, Option<Turn>), ObserverError> {
        self.history.read(|tx| {
            let correlation = correlate(tx, thread_id, marker)?;
            let turn = match &correlation {
                Correlation::Matched { turn_id } => find_turn(tx, thread_id, turn_id)?,
                _ => None,
            };
            Ok((correlation, turn))
        })
    }

    pub fn turn(&mut self, thread_id: &str, turn_id: &str) -> Result<Option<Turn>, ObserverError> {
        self.history.read(|tx| find_turn(tx, thread_id, turn_id))
    }

    pub fn diagnostic(
        &mut self,
        thread_id: &str,
        turn_id: &str,
        item_id: &str,
    ) -> Result<Option<String>, ObserverError> {
        self.history.read(|tx| {
            let columns = tx.prepare("SELECT * FROM thread_items LIMIT 0")?;
            let id_column = if columns.column_names().contains(&"item_id") {
                "item_id"
            } else {
                "id"
            };
            let sql = format!(
                "SELECT substr(json_extract(item_json, '$.text'), 1, 4096)
                 FROM thread_items
                 WHERE thread_id = ?1 AND turn_id = ?2 AND {id_column} = ?3
                   AND json_extract(item_json, '$.type') = 'agentMessage'"
            );
            let text: Option<String> = tx
                .query_row(&sql, params![thread_id, turn_id, item_id], |row| {
                    row.get::<_, Option<String>>(0)
                })
                .optional()?
                .flatten();
            Ok(text
                .map(|text| sanitize(&text))
                .filter(|text| !text.is_empty()))
        })
    }
}

pub fn marker(job_id: &str, attempt_id: &str) -> String {
    format!("[codex-delegate job={job_id} attempt={attempt_id}]")
}

fn correlate(tx: &Transaction<'_>, thread_id: &str, marker: &str) -> rusqlite::Result<Correlation> {
    let columns = tx.prepare("SELECT * FROM thread_items LIMIT 0")?;
    let has_item_type = columns.column_names().contains(&"item_type");
    let item_type = if has_item_type {
        "item_type = 'userMessage'"
    } else {
        "json_extract(item_json, '$.type') = 'userMessage'"
    };
    let mut statement = tx.prepare(&format!(
        "SELECT turn_id, item_json FROM thread_items
         WHERE thread_id = ?1 AND {item_type}
         ORDER BY turn_id"
    ))?;
    let mut rows = statement.query([thread_id])?;
    let mut turn_ids = Vec::new();
    while let Some(row) = rows.next()? {
        let json = row.get_ref(1)?.as_str()?;
        let item: Value = serde_json::from_str(json).map_err(|error| {
            Error::FromSqlConversionFailure(1, rusqlite::types::Type::Text, Box::new(error))
        })?;
        if contains_marker(&item, marker, has_item_type) {
            turn_ids.push(row.get(0)?);
        }
    }
    Ok(match turn_ids.len() {
        0 => Correlation::None,
        1 => Correlation::Matched {
            turn_id: turn_ids.remove(0),
        },
        _ => Correlation::Conflict { turn_ids },
    })
}

fn contains_marker(item: &Value, marker: &str, typed_column: bool) -> bool {
    match item.get("type") {
        Some(kind) if kind.as_str() == Some("userMessage") => {}
        None if typed_column => {}
        _ => return false,
    }
    let is_marked = |text: &str| text.lines().any(|line| line == marker);
    item["text"].as_str().is_some_and(is_marked)
        || item["content"].as_array().is_some_and(|items| {
            items.iter().any(|part| {
                matches!(part["type"].as_str(), Some("text" | "inputText"))
                    && part["text"].as_str().is_some_and(is_marked)
            })
        })
}

fn find_turn(
    tx: &Transaction<'_>,
    thread_id: &str,
    turn_id: &str,
) -> rusqlite::Result<Option<Turn>> {
    tx.query_row(
        "SELECT status, final_agent_item_id FROM thread_turns WHERE thread_id = ?1 AND turn_id = ?2",
        params![thread_id, turn_id],
        |row| Ok(Turn { status: row.get(0)?, final_agent_item_id: row.get(1)? }),
    ).optional()
}

pub(crate) fn sanitize(text: &str) -> String {
    text.chars()
        .take(1024)
        .map(|ch| {
            if ch.is_control() || matches!(ch, '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}') {
                ' '
            } else {
                ch
            }
        })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}
