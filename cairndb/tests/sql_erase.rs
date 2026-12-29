use cairndb::Database;
use serde_json::json;

#[test]
fn erase_returns_empty_result_and_removes_current_and_history() {
    let db = Database::open_in_memory().unwrap();
    let doc = db.insert("events", json!({"x": 1})).unwrap();
    db.update("events", doc.id(), json!({"x": 2})).unwrap();
    let other = db.insert("events", json!({"x": 3})).unwrap();

    let result = db
        .sql(&format!("ERASE FROM events WHERE _id = '{}'", doc.id()))
        .unwrap();
    assert!(result.is_empty());

    // Gone from current state...
    let current = db.query("events").unwrap();
    assert_eq!(current.len(), 1);
    assert_eq!(current.documents()[0].id(), other.id());
    // ...and, unlike DELETE, from history too.
    let all = db.query_all("events").unwrap();
    assert_eq!(all.len(), 1);
    assert_eq!(all.documents()[0].id(), other.id());
}

#[test]
fn erased_document_is_invisible_to_sql_time_travel() {
    let db = Database::open_in_memory().unwrap();
    let inserted = db.sql("INSERT INTO events {x: 1}").unwrap();
    let id = inserted.documents()[0].id().to_string();

    db.sql(&format!("erase from events where _id = '{id}';"))
        .unwrap();

    assert!(db.sql("SELECT * FROM events").unwrap().is_empty());
    assert!(db
        .sql("SELECT * FROM events FOR SYSTEM_TIME ALL")
        .unwrap()
        .is_empty());
    assert!(db
        .sql("SELECT * FROM events FOR SYSTEM_TIME AS OF '2999-01-01T00:00:00.000Z'")
        .unwrap()
        .is_empty());
}

#[test]
fn erase_also_removes_a_soft_deleted_document() {
    let db = Database::open_in_memory().unwrap();
    let doc = db.insert("events", json!({"x": 1})).unwrap();
    let id = doc.id();

    db.sql(&format!("DELETE FROM events WHERE _id = '{id}'"))
        .unwrap();
    assert_eq!(db.query_all("events").unwrap().len(), 1);

    db.sql(&format!("ERASE FROM events WHERE _id = '{id}'"))
        .unwrap();
    assert!(db.query_all("events").unwrap().is_empty());
}

#[test]
fn erase_is_idempotent_for_unknown_ids_and_tables() {
    // Erasure is idempotent in the storage engine (`Database::erase`), so
    // unlike UPDATE and DELETE an unknown target is not an error.
    let db = Database::open_in_memory().unwrap();
    let doc = db.insert("events", json!({"x": 1})).unwrap();

    assert!(db
        .sql("ERASE FROM events WHERE _id = 'does-not-exist'")
        .unwrap()
        .is_empty());
    assert!(db
        .sql("ERASE FROM missing WHERE _id = 'x'")
        .unwrap()
        .is_empty());

    assert_eq!(db.get("events", doc.id()).unwrap(), doc);
}

#[test]
fn rejected_erases_change_nothing() {
    let db = Database::open_in_memory().unwrap();
    let doc = db.insert("events", json!({"x": 1})).unwrap();
    let id = doc.id();

    for sql in [
        "ERASE FROM events".to_string(),
        "ERASE FROM events WHERE x = 1".to_string(),
        format!("ERASE FROM events WHERE _id = '{id}' AND x = 2"),
        format!("ERASE FROM events WHERE _id = '{id}' OR 1 = 1"),
        format!("ERASE FROM events WHERE _id = '{id}' garbage"),
        format!("ERASE FROM events WHERE _id = '{id}' FOR SYSTEM_TIME ALL"),
        format!("ERASE events WHERE _id = '{id}'"),
    ] {
        let err = db.sql(&sql).unwrap_err();
        assert!(matches!(err, cairndb::Error::Parse(_)), "{sql}: {err}");
    }

    assert_eq!(db.get("events", id).unwrap(), doc);
    assert_eq!(db.query_all("events").unwrap().len(), 1);
}

#[test]
fn erase_missing_where_names_the_requirement() {
    let db = Database::open_in_memory().unwrap();
    db.sql("CREATE TABLE events").unwrap();

    let err = db.sql("ERASE FROM events").unwrap_err();
    assert!(
        err.to_string().contains("ERASE requires WHERE _id"),
        "error was: {err}"
    );
}
