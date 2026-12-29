use serde_json::{Map, Value};

use crate::error::{Error, Result};
use crate::ir::Statement;
use crate::scanner::Scanner;

/// Parses column/value and Endb-style document-literal INSERT statements.
pub(crate) fn parse_insert(sql: &str) -> Result<Statement> {
    let mut s = Scanner::new(sql);

    s.expect_keyword("INSERT")?;
    s.expect_keyword("INTO")?;
    let table = s.table_identifier()?;

    s.skip_whitespace();
    match s.peek() {
        Some('{') => {
            let data = crate::doc_literal::parse_document(&mut s)?;
            return Ok(Statement::Insert { table, data });
        }
        Some('(') => {}
        _ => {
            if s.peek_word().eq_ignore_ascii_case("SELECT") {
                return Err(Error::Unsupported(
                    "INSERT ... SELECT is not supported".to_string(),
                ));
            }
            return Err(Error::Parse(
                "expected a column list after the table name".to_string(),
            ));
        }
    }

    let columns = parse_column_list(&mut s)?;

    s.skip_whitespace();
    if s.peek_word().eq_ignore_ascii_case("SELECT") {
        return Err(Error::Unsupported(
            "INSERT ... SELECT is not supported".to_string(),
        ));
    }
    s.expect_keyword("VALUES")?;
    let values = parse_value_list(&mut s)?;

    s.skip_whitespace();
    if s.peek() == Some(',') {
        return Err(Error::Unsupported(
            "multi-row VALUES is not supported".to_string(),
        ));
    }
    s.expect_end()?;

    if columns.len() != values.len() {
        return Err(Error::Parse(format!(
            "expected {} values, got {}",
            columns.len(),
            values.len()
        )));
    }

    let mut data = Map::new();
    for (column, value) in columns.into_iter().zip(values) {
        if data.insert(column.clone(), value).is_some() {
            return Err(Error::Parse(format!("duplicate column '{column}'")));
        }
    }
    Ok(Statement::Insert { table, data })
}

fn parse_column_list(s: &mut Scanner) -> Result<Vec<String>> {
    s.skip_whitespace();
    if s.bump() != Some('(') {
        return Err(Error::Parse(
            "expected '(' to start the column list".to_string(),
        ));
    }
    s.skip_whitespace();
    if s.peek() == Some(')') {
        return Err(Error::Parse("empty column list".to_string()));
    }
    let mut columns = Vec::new();
    loop {
        columns.push(s.identifier("column name")?);
        s.skip_whitespace();
        match s.bump() {
            Some(',') => continue,
            Some(')') => return Ok(columns),
            _ => {
                return Err(Error::Parse(
                    "expected ',' or ')' in the column list".to_string(),
                ));
            }
        }
    }
}

fn parse_value_list(s: &mut Scanner) -> Result<Vec<Value>> {
    s.skip_whitespace();
    if s.bump() != Some('(') {
        return Err(Error::Parse(
            "expected '(' to start the VALUES list".to_string(),
        ));
    }
    s.skip_whitespace();
    if s.peek() == Some(')') {
        return Err(Error::Parse("empty VALUES list".to_string()));
    }
    let mut values = Vec::new();
    loop {
        values.push(parse_value(s)?);
        s.skip_whitespace();
        match s.bump() {
            Some(',') => continue,
            Some(')') => return Ok(values),
            _ => {
                return Err(Error::Parse(
                    "expected ',' or ')' in the VALUES list".to_string(),
                ));
            }
        }
    }
}

fn parse_value(s: &mut Scanner) -> Result<Value> {
    s.skip_whitespace();
    match s.peek() {
        None => Err(Error::Parse(
            "expected a value, found end of input".to_string(),
        )),
        Some('\'') => s
            .string_literal()
            .map(Value::String)
            .ok_or_else(|| Error::Parse("unterminated string literal".to_string())),
        Some(c) if c == '-' || c.is_ascii_digit() => s
            .number_literal()
            .map_err(|text| Error::Parse(format!("invalid number literal '{text}'"))),
        _ => {
            let word = s.peek_word();
            if word.eq_ignore_ascii_case("TRUE") {
                s.consume_word();
                Ok(Value::Bool(true))
            } else if word.eq_ignore_ascii_case("FALSE") {
                s.consume_word();
                Ok(Value::Bool(false))
            } else if word.eq_ignore_ascii_case("NULL") {
                s.consume_word();
                Ok(Value::Null)
            } else if word.is_empty() {
                Err(Error::Parse(format!(
                    "unsupported value starting at '{}'",
                    s.rest().chars().take(10).collect::<String>()
                )))
            } else {
                Err(Error::Parse(format!("unsupported value '{word}'")))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn data_of(stmt: Statement) -> (String, Map<String, Value>) {
        match stmt {
            Statement::Insert { table, data } => (table, data),
            other => panic!("expected Insert, got {other:?}"),
        }
    }

    #[test]
    fn single_string_column() {
        let stmt = parse_insert("INSERT INTO events (name) VALUES ('deploy')").unwrap();
        let (table, data) = data_of(stmt);
        assert_eq!(table, "events");
        assert_eq!(data.len(), 1);
        assert_eq!(data["name"], json!("deploy"));
    }

    #[test]
    fn multi_column_preserves_order_and_types() {
        let stmt =
            parse_insert("INSERT INTO events (name, status) VALUES ('deploy', 'pending')").unwrap();
        let (table, data) = data_of(stmt);
        assert_eq!(table, "events");
        let keys: Vec<&String> = data.keys().collect();
        assert_eq!(keys, ["name", "status"]);
        assert_eq!(data["name"], json!("deploy"));
        assert_eq!(data["status"], json!("pending"));
    }

    #[test]
    fn integer_value() {
        let (_, data) = data_of(parse_insert("INSERT INTO t (a) VALUES (42)").unwrap());
        assert_eq!(data["a"], json!(42));
        assert!(data["a"].is_i64());
    }

    #[test]
    fn float_value() {
        let (_, data) = data_of(parse_insert("INSERT INTO t (a) VALUES (3.25)").unwrap());
        assert_eq!(data["a"], json!(3.25));
        assert!(data["a"].is_f64());
    }

    #[test]
    fn negative_numbers() {
        let (_, data) = data_of(parse_insert("INSERT INTO t (a, b) VALUES (-7, -0.5)").unwrap());
        assert_eq!(data["a"], json!(-7));
        assert_eq!(data["b"], json!(-0.5));
    }

    #[test]
    fn negative_zero_integer() {
        let (_, data) = data_of(parse_insert("INSERT INTO t (a) VALUES (-0)").unwrap());
        assert_eq!(data["a"], json!(0));
    }

    #[test]
    fn boolean_values() {
        let (_, data) = data_of(parse_insert("INSERT INTO t (a, b) VALUES (true, FALSE)").unwrap());
        assert_eq!(data["a"], json!(true));
        assert_eq!(data["b"], json!(false));
    }

    #[test]
    fn null_value() {
        let (_, data) = data_of(parse_insert("INSERT INTO t (a) VALUES (NULL)").unwrap());
        assert_eq!(data["a"], Value::Null);
    }

    #[test]
    fn escaped_quote_in_string() {
        let (_, data) = data_of(parse_insert("INSERT INTO t (a) VALUES ('it''s fine')").unwrap());
        assert_eq!(data["a"], json!("it's fine"));
    }

    #[test]
    fn case_insensitive_keywords() {
        let stmt = parse_insert("insert into t (a) values (1)").unwrap();
        let (table, data) = data_of(stmt);
        assert_eq!(table, "t");
        assert_eq!(data["a"], json!(1));
    }

    #[test]
    fn trailing_semicolon_and_whitespace() {
        let stmt = parse_insert("  INSERT INTO t (a) VALUES (1) ;  ").unwrap();
        let (_, data) = data_of(stmt);
        assert_eq!(data["a"], json!(1));
    }

    #[test]
    fn no_space_before_parens() {
        let stmt = parse_insert("INSERT INTO t(a) VALUES(1)").unwrap();
        let (table, data) = data_of(stmt);
        assert_eq!(table, "t");
        assert_eq!(data["a"], json!(1));
    }

    #[test]
    fn count_mismatch_rejected() {
        let err = parse_insert("INSERT INTO t (a) VALUES (1, 2)").unwrap_err();
        assert!(matches!(err, Error::Parse(_)));
        assert!(
            err.to_string().contains("expected 1 values, got 2"),
            "error was: {err}"
        );
    }

    #[test]
    fn empty_column_list_rejected() {
        let err = parse_insert("INSERT INTO t () VALUES (1)").unwrap_err();
        assert!(matches!(err, Error::Parse(_)));
        assert!(err.to_string().contains("empty column list"));
    }

    #[test]
    fn empty_values_list_rejected() {
        let err = parse_insert("INSERT INTO t (a) VALUES ()").unwrap_err();
        assert!(matches!(err, Error::Parse(_)));
        assert!(err.to_string().contains("empty VALUES list"));
    }

    #[test]
    fn multi_row_values_rejected() {
        let err = parse_insert("INSERT INTO t (a) VALUES (1), (2)").unwrap_err();
        assert!(matches!(err, Error::Unsupported(_)));
        assert!(err.to_string().contains("multi-row"), "error was: {err}");
    }

    #[test]
    fn insert_select_rejected() {
        let err = parse_insert("INSERT INTO t SELECT * FROM u").unwrap_err();
        assert!(matches!(err, Error::Unsupported(_)));
        assert!(err.to_string().contains("SELECT"), "error was: {err}");
    }

    #[test]
    fn insert_columns_then_select_rejected() {
        let err = parse_insert("INSERT INTO t (a) SELECT a FROM u").unwrap_err();
        assert!(matches!(err, Error::Unsupported(_)));
        assert!(err.to_string().contains("SELECT"), "error was: {err}");
    }

    #[test]
    fn document_literal_produces_insert_statement() {
        let statement = parse_insert("INSERT INTO events {name: 'deploy'}").unwrap();
        let (table, data) = data_of(statement);
        assert_eq!(table, "events");
        assert_eq!(data["name"], json!("deploy"));
    }

    #[test]
    fn multiple_document_literals_are_rejected() {
        for sql in [
            "INSERT INTO t {a: 1}, {a: 2}",
            "INSERT INTO t {a: 1}, {a: 2}, {a: 3}",
        ] {
            let error = parse_insert(sql).unwrap_err();
            assert!(matches!(error, Error::Unsupported(_)), "{sql}: {error}");
            assert!(error.to_string().contains("multiple document literals"));
        }
    }

    #[test]
    fn non_document_trailing_content_is_a_parse_error() {
        for sql in ["INSERT INTO t {a: 1},", "INSERT INTO t {a: 1}, nope"] {
            let error = parse_insert(sql).unwrap_err();
            assert!(matches!(error, Error::Parse(_)), "{sql}: {error}");
            assert!(error.to_string().contains("unexpected trailing input"));
        }
    }

    #[test]
    fn missing_values_keyword_rejected() {
        let err = parse_insert("INSERT INTO t (a) (1)").unwrap_err();
        assert!(matches!(err, Error::Parse(_)));
        assert!(err.to_string().contains("VALUES"), "error was: {err}");
    }

    #[test]
    fn unterminated_string_rejected() {
        let err = parse_insert("INSERT INTO t (a) VALUES ('oops)").unwrap_err();
        assert!(matches!(err, Error::Parse(_)));
        assert!(err.to_string().contains("unterminated"));
    }

    #[test]
    fn trailing_garbage_rejected() {
        let err = parse_insert("INSERT INTO t (a) VALUES (1) garbage").unwrap_err();
        assert!(matches!(err, Error::Parse(_)));
        assert!(err.to_string().contains("trailing"), "error was: {err}");
    }

    #[test]
    fn missing_table_name_rejected() {
        let err = parse_insert("INSERT INTO (a) VALUES (1)").unwrap_err();
        assert!(matches!(err, Error::Parse(_)));
        assert!(err.to_string().contains("table name"), "error was: {err}");
    }

    #[test]
    fn bare_word_value_rejected() {
        let err = parse_insert("INSERT INTO t (a) VALUES (banana)").unwrap_err();
        assert!(matches!(err, Error::Parse(_)));
        assert!(err.to_string().contains("banana"), "error was: {err}");
    }

    #[test]
    fn duplicate_columns_rejected() {
        let err = parse_insert("INSERT INTO t (a, a) VALUES (1, 2)").unwrap_err();
        assert!(matches!(err, Error::Parse(_)));
        assert!(
            err.to_string().contains("duplicate column 'a'"),
            "error was: {err}"
        );
    }

    #[test]
    fn quoted_table_and_column_names() {
        let stmt = parse_insert(r#"INSERT INTO "events" ("name") VALUES ('x')"#).unwrap();
        let (table, data) = data_of(stmt);
        assert_eq!(table, "events");
        assert_eq!(data["name"], json!("x"));
    }

    #[test]
    fn quoted_invalid_table_name_rejected_by_parser() {
        let err = parse_insert(r#"INSERT INTO "bad name" (a) VALUES (1)"#).unwrap_err();
        assert!(matches!(err, Error::Parse(_)));
        assert!(err.to_string().contains("invalid table name"));
    }

    #[test]
    fn quoted_identifier_with_escaped_quote() {
        let stmt = parse_insert(r#"INSERT INTO t ("a""b") VALUES (1)"#).unwrap();
        let (_, data) = data_of(stmt);
        assert_eq!(data[r#"a"b"#], json!(1));
    }

    #[test]
    fn empty_quoted_identifier_rejected() {
        let err = parse_insert(r#"INSERT INTO "" (a) VALUES (1)"#).unwrap_err();
        assert!(matches!(err, Error::Parse(_)));
        assert!(err.to_string().contains("empty quoted"), "error was: {err}");
    }

    #[test]
    fn unterminated_quoted_identifier_rejected() {
        let err = parse_insert(r#"INSERT INTO "events (a) VALUES (1)"#).unwrap_err();
        assert!(matches!(err, Error::Parse(_)));
        assert!(
            err.to_string().contains("unterminated quoted"),
            "error was: {err}"
        );
    }

    #[test]
    fn multibyte_chars_in_string_are_safe() {
        let (_, data) = data_of(parse_insert("INSERT INTO t (a) VALUES ('héllo 🎉')").unwrap());
        assert_eq!(data["a"], json!("héllo 🎉"));
    }
}
