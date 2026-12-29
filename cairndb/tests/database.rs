//! The `Database` handle itself: opening files, reopening them, and sharing
//! one handle between threads. Statement behaviour lives in `sql_*.rs`.

use std::sync::Arc;
use std::thread;

use cairndb::{Database, Error};
use serde_json::json;

#[test]
fn sql_writes_survive_closing_and_reopening_the_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cairn.db");

    let (kept, deleted, erased) = {
        let db = Database::open(&path).unwrap();
        let id = |sql: &str| db.sql(sql).unwrap().documents()[0].id().to_string();
        let kept = id("INSERT INTO events {name: 'kept', n: 1}");
        let deleted = id("INSERT INTO events {name: 'deleted'}");
        let erased = id("INSERT INTO events {name: 'erased'}");

        db.sql(&format!("UPDATE events SET n = 2 WHERE _id = '{kept}'"))
            .unwrap();
        db.sql(&format!("DELETE FROM events WHERE _id = '{deleted}'"))
            .unwrap();
        db.sql(&format!("ERASE FROM events WHERE _id = '{erased}'"))
            .unwrap();
        (kept, deleted, erased)
    }; // the handle is dropped here, closing the file

    let db = Database::open(&path).unwrap();

    // Current state: only the updated document is live.
    let current = db.sql("SELECT * FROM events").unwrap();
    assert_eq!(current.len(), 1);
    assert_eq!(current.documents()[0].id(), kept);
    assert_eq!(current.documents()[0].get("n"), Some(&json!(2)));

    // History: the superseded version and the deleted document are retained,
    // and the erased document is gone from every version.
    let all = db.sql("SELECT * FROM events FOR SYSTEM_TIME ALL").unwrap();
    let versions = |id: &str| all.documents().iter().filter(|d| d.id() == id).count();
    assert_eq!(versions(&kept), 2);
    assert_eq!(versions(&deleted), 1);
    assert_eq!(versions(&erased), 0);

    // The reopened file is writable, not just readable.
    db.sql("INSERT INTO events {name: 'after reopen'}").unwrap();
    assert_eq!(db.sql("SELECT * FROM events").unwrap().len(), 2);
}

#[test]
fn open_reports_a_missing_directory_as_an_invalid_path() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("no-such-dir").join("cairn.db");

    let err = Database::open(&path).unwrap_err();

    assert!(
        matches!(err, Error::Core(cairndb::CoreError::InvalidPath(_))),
        "got {err:?}"
    );
    assert!(!path.exists());
}

#[test]
fn one_handle_is_shared_between_threads() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Database>();

    const THREADS: usize = 4;
    const PER_THREAD: usize = 25;

    let db = Arc::new(Database::open_in_memory().unwrap());
    db.sql("CREATE TABLE events").unwrap();

    let workers: Vec<_> = (0..THREADS)
        .map(|worker| {
            let db = Arc::clone(&db);
            thread::spawn(move || {
                for n in 0..PER_THREAD {
                    let inserted = db
                        .sql(&format!("INSERT INTO events {{worker: {worker}, n: {n}}}"))
                        .unwrap();
                    let id = inserted.documents()[0].id().to_string();
                    db.sql(&format!("UPDATE events SET done = true WHERE _id = '{id}'"))
                        .unwrap();
                }
            })
        })
        .collect();
    for worker in workers {
        worker.join().unwrap();
    }

    // Every write landed exactly once: one live document and one superseded
    // version per insert, each marked done.
    let current = db.sql("SELECT * FROM events").unwrap();
    assert_eq!(current.len(), THREADS * PER_THREAD);
    assert!(current
        .documents()
        .iter()
        .all(|d| d.get("done") == Some(&json!(true))));
    let all = db.sql("SELECT * FROM events FOR SYSTEM_TIME ALL").unwrap();
    assert_eq!(all.len(), 2 * THREADS * PER_THREAD);
}
