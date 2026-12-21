use std::path::Path;

use rusqlite::Connection;

pub fn wal_db(home: &Path, file: &str, ddl: &str) -> Connection {
    let db = Connection::open(home.join(file)).unwrap();
    db.execute_batch("PRAGMA journal_mode = wal; PRAGMA wal_autocheckpoint = 0;")
        .unwrap();
    db.execute_batch(ddl).unwrap();
    db
}

pub const HISTORY_DDL: &str = "
    CREATE TABLE thread_turns (
        thread_id TEXT NOT NULL, turn_id TEXT NOT NULL, rollout_ordinal INTEGER NOT NULL,
        status TEXT NOT NULL, error_json TEXT, started_at INTEGER, completed_at INTEGER,
        duration_ms INTEGER, first_user_item_id TEXT, final_agent_item_id TEXT,
        PRIMARY KEY (thread_id, turn_id)
    );
    CREATE TABLE thread_items (
        thread_id TEXT NOT NULL, turn_id TEXT NOT NULL, item_id TEXT NOT NULL,
        rollout_ordinal INTEGER NOT NULL, created_at_ms INTEGER NOT NULL, item_json TEXT NOT NULL,
        PRIMARY KEY (thread_id, turn_id, item_id)
    );";

pub const STATE_DDL: &str = "
    CREATE TABLE threads (id TEXT PRIMARY KEY, source TEXT, cwd TEXT, title TEXT, archived INTEGER);";

pub const QUEUE_DDL: &str = "
    CREATE TABLE queued_items (
        id TEXT PRIMARY KEY, thread_id TEXT NOT NULL, payload_json TEXT NOT NULL,
        queue_order INTEGER NOT NULL, created_at_ms INTEGER NOT NULL, updated_at_ms INTEGER NOT NULL
    );";
