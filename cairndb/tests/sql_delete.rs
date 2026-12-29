use cairndb::Database;
use serde_json::json;

#[test]
fn delete_returns_empty_result_and_removes_from_current_state() {
    let db = Database::open_in_memory().unwrap();
    let doc = db.insert("events", json!({"x": 1})).unwrap();
    let other = db.insert("events", json!({"x": 2})).unwrap();

    let result = db
        .sql(&format!("DELETE FROM events WHERE _id = '{}'", doc.id()))
        .unwrap();
    assert!(result.is_empty());

    let current = db.query("events").unwrap();
    assert_eq!(current.len(), 1);
    assert_eq!(current.documents()[0].id(), other.id());
    assert!(db.get("events", doc.id()).is_err());
}

#[test]
fn delete_is_soft_history_is_preserved() {
    let db = Database::open_in_memory().unwrap();
    let doc = db.insert("events", json!({"x": 1})).unwrap();

    db.sql(&format!("DELETE FROM events WHERE _id = '{}'", doc.id()))
        .unwrap();

    let all = db.query_all("events").unwrap();
    assert_eq!(all.len(), 1);
    let version = &all.documents()[0];
    assert_eq!(version.id(), doc.id());
    assert_eq!(version.get("x"), Some(&json!(1)));
    assert_eq!(version.op(), Some("DELETE"));
}

#[test]
fn deleted_document_is_visible_through_sql_time_travel() {
    let db = Database::open_in_memory().unwrap();
    let inserted = db.sql("INSERT INTO events {x: 1}").unwrap();
    let id = inserted.documents()[0].id().to_string();

    db.sql(&format!("DELETE FROM events WHERE _id = '{id}'"))
        .unwrap();

    assert!(db.sql("SELECT * FROM events").unwrap().is_empty());
    let all = db.sql("SELECT * FROM events FOR SYSTEM_TIME ALL").unwrap();
    assert_eq!(all.len(), 1);
    assert_eq!(all.documents()[0].id(), id);
}

#[test]
fn delete_unknown_id_surfaces_document_not_found() {
    let db = Database::open_in_memory().unwrap();
    db.sql("CREATE TABLE events").unwrap();

    let err = db
        .sql("DELETE FROM events WHERE _id = 'does-not-exist'")
        .unwrap_err();
    assert!(matches!(err, cairndb::Error::Core(_)), "error was: {err}");
    assert!(err.to_string().contains("document not found"));
}

#[test]
fn delete_unknown_table_surfaces_table_not_found() {
    let db = Database::open_in_memory().unwrap();

    let err = db.sql("DELETE FROM missing WHERE _id = 'x'").unwrap_err();
    assert!(matches!(err, cairndb::Error::Core(_)), "error was: {err}");
    assert!(err.to_string().contains("table not found"));
}

#[test]
fn rejected_deletes_change_nothing() {
    let db = Database::open_in_memory().unwrap();
    let doc = db.insert("events", json!({"x": 1})).unwrap();
    let id = doc.id();

    for sql in [
        "DELETE FROM events".to_string(),
        "DELETE FROM events WHERE x = 1".to_string(),
        format!("DELETE FROM events WHERE _id = '{id}' OR 1 = 1"),
        format!("DELETE FROM events WHERE _id = '{id}' RETURNING *"),
        format!("DELETE FROM events WHERE _id = '{id}' FOR SYSTEM_TIME ALL"),
    ] {
        let err = db.sql(&sql).unwrap_err();
        assert!(matches!(err, cairndb::Error::Parse(_)), "{sql}: {err}");
    }

    assert_eq!(db.get("events", id).unwrap(), doc);
    assert_eq!(db.query_all("events").unwrap().len(), 1);
}

#[test]
fn delete_missing_where_names_the_requirement() {
    let db = Database::open_in_memory().unwrap();
    db.sql("CREATE TABLE events").unwrap();

    let err = db.sql("DELETE FROM events").unwrap_err();
    assert!(
        err.to_string().contains("DELETE requires WHERE _id"),
        "error was: {err}"
    );
}
