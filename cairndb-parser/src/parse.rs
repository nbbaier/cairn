use crate::erase;
use crate::error::Result;
use crate::insert;
use crate::ir::Statement;
use crate::standard;
use crate::temporal;

/// Parses one SQL statement into a [`Statement`].
///
/// Returns [`Error::Parse`](crate::Error::Parse) for malformed input
/// (including empty input and more than one statement) and
/// [`Error::Unsupported`](crate::Error::Unsupported) for SQL outside the
/// supported subset. A trailing `;` is allowed.
pub fn parse(sql: &str) -> Result<Statement> {
    let trimmed = sql.trim();
    if trimmed.is_empty() {
        return Err(crate::error::Error::Parse("empty input".to_string()));
    }

    // Detect statement type by first keyword. Custom parsers (INSERT, ERASE)
    // run before the temporal pre-processor and sqlparser-rs fallback
    // (decision #18). They get the untrimmed text, so error offsets index
    // into what the caller wrote.
    let first = trimmed.split_whitespace().next().unwrap_or("");
    if first.eq_ignore_ascii_case("INSERT") {
        return insert::parse_insert(sql);
    }
    if first.eq_ignore_ascii_case("ERASE") {
        return erase::parse_erase(sql);
    }

    // Everything else routes to sqlparser-rs, after stripping the
    // non-standard `FOR SYSTEM_TIME` clause sqlparser-rs cannot parse.
    let (stripped, temporal) = temporal::strip_system_time(trimmed)?;
    standard::parse_standard(&stripped, temporal)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ir::Statement;

    #[test]
    fn parse_create_table() {
        let stmt = parse("CREATE TABLE events").unwrap();
        assert_eq!(
            stmt,
            Statement::CreateTable {
                table: "events".to_string()
            }
        );
    }

    #[test]
    fn parse_with_whitespace() {
        let stmt = parse("  CREATE TABLE events  ").unwrap();
        assert_eq!(
            stmt,
            Statement::CreateTable {
                table: "events".to_string()
            }
        );
    }

    #[test]
    fn parse_empty_input() {
        let err = parse("").unwrap_err();
        assert!(err.to_string().contains("empty input"));
    }

    #[test]
    fn parse_whitespace_only() {
        let err = parse("   ").unwrap_err();
        assert!(err.to_string().contains("empty input"));
    }

    #[test]
    fn parse_invalid_sql() {
        let err = parse("GIBBERISH NONSENSE").unwrap_err();
        assert!(matches!(err, crate::error::Error::Parse(_)));
    }

    #[test]
    fn parse_update() {
        let stmt = parse("UPDATE events SET status = 'done' WHERE _id = 'abc'").unwrap();
        let mut data = serde_json::Map::new();
        data.insert("status".to_string(), serde_json::json!("done"));
        assert_eq!(
            stmt,
            Statement::Update {
                table: "events".to_string(),
                data,
                filter: crate::ir::Filter::ById("abc".to_string()),
            }
        );
    }

    #[test]
    fn parse_update_with_for_system_time_is_rejected() {
        let err = parse("UPDATE t SET a = 1 WHERE _id = 'x' FOR SYSTEM_TIME ALL").unwrap_err();
        assert!(matches!(err, crate::error::Error::Parse(_)));
        assert!(err.to_string().contains("only valid on SELECT"));
    }

    #[test]
    fn parse_update_string_value_containing_temporal_keywords_is_data() {
        let stmt = parse("UPDATE t SET note = 'FOR SYSTEM_TIME ALL' WHERE _id = 'x'").unwrap();
        let Statement::Update { data, .. } = stmt else {
            panic!("expected Update");
        };
        assert_eq!(data["note"], serde_json::json!("FOR SYSTEM_TIME ALL"));
    }

    #[test]
    fn parse_delete() {
        let stmt = parse("DELETE FROM events WHERE _id = 'abc'").unwrap();
        assert_eq!(
            stmt,
            Statement::Delete {
                table: "events".to_string(),
                filter: crate::ir::Filter::ById("abc".to_string()),
            }
        );
    }

    #[test]
    fn parse_delete_with_for_system_time_is_rejected() {
        let err = parse("DELETE FROM t WHERE _id = 'x' FOR SYSTEM_TIME ALL").unwrap_err();
        assert!(matches!(err, crate::error::Error::Parse(_)));
        assert!(err.to_string().contains("only valid on SELECT"));
    }

    #[test]
    fn parse_erase_routes_to_custom_parser() {
        for sql in [
            "ERASE FROM events WHERE _id = 'abc'",
            "  erase from events where _id = 'abc';  ",
        ] {
            assert_eq!(
                parse(sql).unwrap(),
                Statement::Erase {
                    table: "events".to_string(),
                    filter: crate::ir::Filter::ById("abc".to_string()),
                },
                "{sql}"
            );
        }
    }

    #[test]
    fn parse_erase_id_containing_temporal_keywords_is_data() {
        let stmt = parse("ERASE FROM t WHERE _id = 'FOR SYSTEM_TIME ALL'").unwrap();
        assert_eq!(
            stmt,
            Statement::Erase {
                table: "t".to_string(),
                filter: crate::ir::Filter::ById("FOR SYSTEM_TIME ALL".to_string()),
            }
        );
    }

    #[test]
    fn parse_insert_routes_to_custom_parser() {
        let stmt = parse("INSERT INTO events (name) VALUES ('x')").unwrap();
        let mut data = serde_json::Map::new();
        data.insert("name".to_string(), serde_json::json!("x"));
        assert_eq!(
            stmt,
            Statement::Insert {
                table: "events".to_string(),
                data,
            }
        );
    }

    #[test]
    fn parse_insert_lowercase() {
        let stmt = parse("insert into t (a) values (1)").unwrap();
        let mut data = serde_json::Map::new();
        data.insert("a".to_string(), serde_json::json!(1));
        assert_eq!(
            stmt,
            Statement::Insert {
                table: "t".to_string(),
                data,
            }
        );
    }

    #[test]
    fn document_literal_error_offsets_index_into_the_statement() {
        //                    0         1         2
        //                    0123456789012345678901234
        let err = parse("  INSERT INTO events {a 1}").unwrap_err();
        assert!(err.to_string().contains("byte 24"), "error was: {err}");

        let err = parse("INSERT INTO events {a: [1, 2").unwrap_err();
        assert!(
            err.to_string().contains("unclosed bracket at byte 23"),
            "error was: {err}"
        );
    }

    #[test]
    fn parse_insert_with_leading_whitespace() {
        let stmt = parse("   INSERT INTO t (a) VALUES (1)   ").unwrap();
        assert!(matches!(stmt, Statement::Insert { .. }));
    }
}
