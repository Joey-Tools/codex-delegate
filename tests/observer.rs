mod support;

use std::fs;
use std::os::unix::fs::MetadataExt;

use codex_delegate::observer::{Correlation, ErrorKind, Observer, marker};
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use support::{HISTORY_DDL, QUEUE_DDL, STATE_DDL, wal_db};

fn item(db: &Connection, thread: &str, turn: &str, id: &str, body: Value) {
    db.execute(
        "INSERT INTO thread_items VALUES (?1, ?2, ?3, 0, 0, ?4)",
        params![thread, turn, id, body.to_string()],
    )
    .unwrap();
}

#[test]
fn wal_visibility_and_exact_user_correlation() {
    let home = tempfile::tempdir().unwrap();
    let db = wal_db(home.path(), "thread_history_1.sqlite", HISTORY_DDL);
    let mut observer = Observer::new(home.path());
    let token = marker("job-1", "attempt-1");
    assert_eq!(
        observer.correlate("worker", &token).unwrap(),
        Correlation::None
    );
    item(
        &db,
        "worker",
        "manual",
        "user",
        json!({
            "type":"userMessage", "content":[{"type":"text","text":"I typed this manually"}]
        }),
    );
    item(
        &db,
        "worker",
        "quote",
        "agent",
        json!({"type":"agentMessage", "text":token}),
    );
    item(
        &db,
        "worker",
        "tool",
        "tool",
        json!({"type":"commandExecution", "aggregatedOutput": token}),
    );
    item(
        &db,
        "worker",
        "markup",
        "user",
        json!({
            "type":"userMessage", "content":[{"type":"image","text":token}],
            "metadata":{"text":token}
        }),
    );
    item(
        &db,
        "worker",
        "substring",
        "user",
        json!({
            "type":"userMessage","text":format!("quoted {token} and more")
        }),
    );
    item(
        &db,
        "worker",
        "other-attempt",
        "user",
        json!({
            "type":"userMessage", "text":marker("job-1", "attempt-11")
        }),
    );
    item(
        &db,
        "another-thread",
        "named",
        "user",
        json!({"type":"userMessage","text":token}),
    );
    assert_eq!(
        observer.correlate("worker", &token).unwrap(),
        Correlation::None
    );

    item(
        &db,
        "worker",
        "target",
        "user",
        json!({
            "type":"userMessage", "content":[{"type":"text","text":format!("{token}\r\nDo the work")}]
        }),
    );
    db.execute("INSERT INTO thread_turns (thread_id, turn_id, rollout_ordinal, status, final_agent_item_id)
                VALUES ('worker','target',1,'inProgress','final')", []).unwrap();
    item(
        &db,
        "worker",
        "other-turn",
        "final",
        json!({"type":"agentMessage","text":"WRONG TURN"}),
    );
    item(
        &db,
        "worker",
        "target",
        "final",
        json!({
            "type":"agentMessage", "text":format!("done\u{001b}\n {}", "x".repeat(2000))
        }),
    );

    let (correlation, turn) = observer.observe("worker", &token).unwrap();
    assert_eq!(
        correlation,
        Correlation::Matched {
            turn_id: "target".into()
        }
    );
    assert!(!turn.unwrap().terminal());
    assert!(
        observer
            .diagnostic("wrong-thread", "target", "final")
            .unwrap()
            .is_none()
    );
    db.execute(
        "UPDATE thread_turns SET status = 'completed' WHERE thread_id = 'worker'",
        [],
    )
    .unwrap();
    let turn = observer.turn("worker", "target").unwrap().unwrap();
    assert!(turn.terminal());
    assert_eq!(turn.final_agent_item_id.as_deref(), Some("final"));
    let diagnostic = observer
        .diagnostic("worker", "target", "final")
        .unwrap()
        .unwrap();
    assert!(diagnostic.starts_with("done "));
    assert!(diagnostic.len() <= 1024);
    assert!(!diagnostic.contains('\u{001b}'));

    item(
        &db,
        "worker",
        "duplicate",
        "user",
        json!({"type":"userMessage","text":token}),
    );
    assert_eq!(
        observer.correlate("worker", &token).unwrap(),
        Correlation::Conflict {
            turn_ids: vec!["duplicate".into(), "target".into()]
        }
    );
}

#[test]
fn observes_state_queue_and_reconnects_on_inode_replacement() {
    let home = tempfile::tempdir().unwrap();
    let state_path = home.path().join("state_5.sqlite");
    let state = wal_db(home.path(), "state_5.sqlite", STATE_DDL);
    let queue = wal_db(home.path(), "queue_1.sqlite", QUEUE_DDL);
    let mut observer = Observer::new(home.path());
    assert!(observer.thread("worker").unwrap().is_none());
    state
        .execute(
            "INSERT INTO threads VALUES ('worker','vscode','/old','Old',0)",
            [],
        )
        .unwrap();
    assert_eq!(observer.thread("worker").unwrap().unwrap().cwd, "/old");
    queue
        .execute(
            "INSERT INTO queued_items VALUES ('i','worker','{}',0,0,0)",
            [],
        )
        .unwrap();
    assert_eq!(observer.queue_count("worker").unwrap(), 1);
    assert_eq!(observer.queue_count("other").unwrap(), 0);

    let inode = state_path.metadata().unwrap().ino();
    state
        .execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
        .unwrap();
    drop(state);
    let replacement = home.path().join("new.sqlite");
    let new = Connection::open(&replacement).unwrap();
    new.execute_batch(STATE_DDL).unwrap();
    new.execute(
        "INSERT INTO threads VALUES ('worker','vscode','/new','New',0)",
        [],
    )
    .unwrap();
    drop(new);
    for suffix in ["wal", "shm"] {
        let sidecar = home.path().join(format!("state_5.sqlite-{suffix}"));
        if sidecar.exists() {
            fs::rename(sidecar, home.path().join(format!("old-{suffix}"))).unwrap();
        }
    }
    fs::rename(replacement, &state_path).unwrap();
    assert_ne!(state_path.metadata().unwrap().ino(), inode);
    assert_eq!(observer.thread("worker").unwrap().unwrap().cwd, "/new");
}

#[test]
fn distinguishes_missing_schema_error_and_readable_empty() {
    let home = tempfile::tempdir().unwrap();
    let mut observer = Observer::new(home.path());
    assert_eq!(
        observer.queue_count("worker").unwrap_err().kind,
        ErrorKind::DbMissing
    );
    let queue = wal_db(
        home.path(),
        "queue_1.sqlite",
        "CREATE TABLE unrelated (id TEXT)",
    );
    assert_eq!(
        observer.queue_count("worker").unwrap_err().kind,
        ErrorKind::SchemaMismatch
    );
    queue
        .execute_batch("CREATE TABLE queued_items (id TEXT)")
        .unwrap();
    assert_eq!(
        observer.queue_count("worker").unwrap_err().kind,
        ErrorKind::SchemaMismatch
    );
    queue.execute_batch("DROP TABLE queued_items;").unwrap();
    queue.execute_batch(QUEUE_DDL).unwrap();
    assert_eq!(observer.queue_count("worker").unwrap(), 0);
}

#[test]
fn discriminates_using_typed_item_schema_too() {
    let home = tempfile::tempdir().unwrap();
    let db = wal_db(home.path(), "thread_history_1.sqlite", HISTORY_DDL);
    db.execute_batch("ALTER TABLE thread_items ADD COLUMN item_type TEXT")
        .unwrap();
    let token = marker("job", "attempt");
    let user = json!({"type":"userMessage","text":token}).to_string();
    db.execute(
        "INSERT INTO thread_items VALUES ('worker','spoof','a',0,0,?1,'agentMessage')",
        [&user],
    )
    .unwrap();
    db.execute(
        "INSERT INTO thread_items VALUES ('worker','right','b',0,0,?1,'userMessage')",
        [&user],
    )
    .unwrap();
    let mut observer = Observer::new(home.path());
    assert_eq!(
        observer.correlate("worker", &token).unwrap(),
        Correlation::Matched {
            turn_id: "right".into()
        }
    );
}

#[test]
fn busy_wal_read_times_out_then_recovers() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("queue_1.sqlite");
    let writer = Connection::open(path).unwrap();
    writer
        .execute_batch("PRAGMA journal_mode=wal; PRAGMA locking_mode=exclusive;")
        .unwrap();
    writer.execute_batch(QUEUE_DDL).unwrap();
    let mut observer = Observer::new(home.path());
    assert_eq!(
        observer.queue_count("worker").unwrap_err().kind,
        ErrorKind::BusyTimeout
    );
    drop(writer);
    assert_eq!(observer.queue_count("worker").unwrap(), 0);
}
