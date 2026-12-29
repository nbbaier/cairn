use cairndb::Database;
use serde_json::json;

#[test]
fn update_patches_one_field_and_returns_the_document() {
    let db = Database::open_in_memory().unwrap();
    let doc = db
        .insert("events", json!({"name": "deploy", "status": "pending"}))
        .unwrap();

    let result = db
        .sql(&format!(
            "UPDATE events SET status = 'done' WHERE _id = '{}'",
            doc.id()
        ))
        .unwrap();

    assert_eq!(result.len(), 1);
    let updated = &result.documents()[0];
    assert_eq!(updated.id(), doc.id());
    assert_eq!(updated.get("status"), Some(&json!("done")));
    // Merge-patch semantics: fields not mentioned in SET are preserved.
    assert_eq!(updated.get("name"), Some(&json!("deploy")));
}

#[test]
fn update_result_equals_a_subsequent_get() {
    let db = Database::open_in_memory().unwrap();
    let doc = db
        .insert("t", json!({"a": 1, "nested": {"k": [1, 2]}}))
        .unwrap();

    let result = db
        .sql(&format!(
            "UPDATE t SET a = 2, b = 'x', c = true, d = 1.5, e = -3 WHERE _id = '{}'",
            doc.id()
        ))
        .unwrap();

    let stored = db.get("t", doc.id()).unwrap();
    assert_eq!(result.documents()[0], stored);
    assert_eq!(
        serde_json::Value::Object(stored.data().clone()),
        json!({"a": 2, "nested": {"k": [1, 2]}, "b": "x", "c": true, "d": 1.5, "e": -3})
    );
}

#[test]
fn update_set_null_removes_the_field() {
    let db = Database::open_in_memory().unwrap();
    let doc = db.insert("t", json!({"keep": 1, "x": 2})).unwrap();

    db.sql(&format!("UPDATE t SET x = NULL WHERE _id = '{}'", doc.id()))
        .unwrap();

    let stored = db.get("t", doc.id()).unwrap();
    assert_eq!(stored.get("x"), None, "null in SET removes the field");
    assert_eq!(stored.get("keep"), Some(&json!(1)));
}

#[test]
fn update_keeps_the_previous_version_in_history() {
    let db = Database::open_in_memory().unwrap();
    let doc = db.insert("t", json!({"n": 1})).unwrap();

    db.sql(&format!("UPDATE t SET n = 2 WHERE _id = '{}'", doc.id()))
        .unwrap();

    // SQL-only round trip: the superseded version is still in full history.
    let all = db.sql("SELECT * FROM t FOR SYSTEM_TIME ALL").unwrap();
    let mut values: Vec<_> = all
        .documents()
        .iter()
        .map(|d| d.get("n").cloned())
        .collect();
    values.sort_by_key(|v| v.as_ref().and_then(|v| v.as_i64()));
    assert_eq!(values, [Some(json!(1)), Some(json!(2))]);

    let current = db.sql("SELECT * FROM t").unwrap();
    assert_eq!(current.len(), 1);
    assert_eq!(current.documents()[0].get("n"), Some(&json!(2)));
}

#[test]
fn update_unknown_id_surfaces_document_not_found() {
    let db = Database::open_in_memory().unwrap();
    db.sql("CREATE TABLE t").unwrap();

    let err = db
        .sql("UPDATE t SET a = 1 WHERE _id = 'does-not-exist'")
        .unwrap_err();
    assert!(matches!(err, cairndb::Error::Core(_)), "error was: {err}");
    assert!(err.to_string().contains("document not found"));
}

#[test]
fn update_unknown_table_surfaces_table_not_found() {
    let db = Database::open_in_memory().unwrap();

    let err = db
        .sql("UPDATE missing SET a = 1 WHERE _id = 'x'")
        .unwrap_err();
    assert!(matches!(err, cairndb::Error::Core(_)), "error was: {err}");
    assert!(err.to_string().contains("table not found"));
}

#[test]
fn rejected_updates_change_nothing() {
    let db = Database::open_in_memory().unwrap();
    let doc = db.insert("t", json!({"a": 1})).unwrap();
    let id = doc.id();

    for sql in [
        "UPDATE t SET a = 2".to_string(),
        "UPDATE t SET a = 2 WHERE a = 1".to_string(),
        format!("UPDATE t SET _id = 'z' WHERE _id = '{id}'"),
        format!("UPDATE t SET a = a + 1 WHERE _id = '{id}'"),
        format!("UPDATE t SET a = 2, a = 3 WHERE _id = '{id}'"),
        format!("UPDATE t SET a = 2 WHERE _id = '{id}' RETURNING *"),
        format!("UPDATE t SET a = 2 WHERE _id = '{id}' FOR SYSTEM_TIME ALL"),
    ] {
        let err = db.sql(&sql).unwrap_err();
        assert!(matches!(err, cairndb::Error::Parse(_)), "{sql}: {err}");
    }

    assert_eq!(db.get("t", id).unwrap(), doc, "document must be untouched");
    assert_eq!(
        db.query_all("t").unwrap().len(),
        1,
        "no version was written"
    );
}

#[test]
fn update_missing_where_names_the_requirement() {
    let db = Database::open_in_memory().unwrap();
    db.sql("CREATE TABLE t").unwrap();

    let err = db.sql("UPDATE t SET a = 1").unwrap_err();
    assert!(
        err.to_string().contains("UPDATE requires WHERE _id"),
        "error was: {err}"
    );
}
