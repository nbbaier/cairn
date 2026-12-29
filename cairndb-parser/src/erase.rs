use crate::error::{Error, Result};
use crate::ir::{Filter, Statement};
use crate::scanner::Scanner;

/// Parses `ERASE FROM <table> WHERE _id = '<id>'` (keywords case-insensitive,
/// trailing `;` tolerated).
///
/// ERASE permanently removes a document from current state *and* history, so
/// the grammar is deliberately narrow: exactly one document, addressed by ID,
/// and nothing after the ID that could be silently ignored.
pub(crate) fn parse_erase(sql: &str) -> Result<Statement> {
    let mut s = Scanner::new(sql);

    s.expect_keyword("ERASE")?;
    s.expect_keyword("FROM")?;
    let table = s.table_identifier()?;

    s.skip_whitespace();
    if matches!(s.peek(), None | Some(';')) {
        return Err(Error::Unsupported(
            "ERASE requires WHERE _id = '<id>'".to_string(),
        ));
    }
    s.expect_keyword("WHERE")?;

    // `_id = '<string>'` and nothing else, the same filter `standard.rs`
    // accepts for SELECT, UPDATE and DELETE.
    let arbitrary_where = || {
        Error::Unsupported(
            "arbitrary WHERE clauses are not supported (only WHERE _id = '<id>')".to_string(),
        )
    };
    if s.identifier("column name")? != "_id" {
        return Err(arbitrary_where());
    }
    s.skip_whitespace();
    if s.bump() != Some('=') {
        return Err(arbitrary_where());
    }
    s.skip_whitespace();
    if s.peek() != Some('\'') {
        return Err(arbitrary_where());
    }
    let id = s
        .string_literal()
        .ok_or_else(|| Error::Parse("unterminated string literal".to_string()))?;

    // `... AND x = 1` must not erase by ID alone.
    s.skip_whitespace();
    let next = s.peek_word();
    if next.eq_ignore_ascii_case("AND") || next.eq_ignore_ascii_case("OR") {
        return Err(arbitrary_where());
    }
    s.expect_end()?;

    Ok(Statement::Erase {
        table,
        filter: Filter::ById(id),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn erase(table: &str, id: &str) -> Statement {
        Statement::Erase {
            table: table.to_string(),
            filter: Filter::ById(id.to_string()),
        }
    }

    #[test]
    fn erase_by_id() {
        assert_eq!(
            parse_erase("ERASE FROM events WHERE _id = 'abc'").unwrap(),
            erase("events", "abc")
        );
    }

    #[test]
    fn keywords_are_case_insensitive() {
        assert_eq!(
            parse_erase("erase from events where _id = 'abc'").unwrap(),
            erase("events", "abc")
        );
    }

    #[test]
    fn whitespace_and_trailing_semicolon_are_tolerated() {
        for sql in [
            "ERASE FROM events WHERE _id = 'abc';",
            "  ERASE\n  FROM events\n  WHERE _id='abc' ;  ",
            "ERASE FROM events WHERE _id ='abc'",
        ] {
            assert_eq!(parse_erase(sql).unwrap(), erase("events", "abc"), "{sql}");
        }
    }

    #[test]
    fn quoted_table_and_id_column_match_the_sqlparser_statements() {
        assert_eq!(
            parse_erase(r#"ERASE FROM "events" WHERE "_id" = 'abc'"#).unwrap(),
            erase("events", "abc")
        );
    }

    #[test]
    fn id_keeps_escaped_quotes_and_multibyte_chars() {
        assert_eq!(
            parse_erase("ERASE FROM t WHERE _id = 'it''s é 🎉'").unwrap(),
            erase("t", "it's é 🎉")
        );
    }

    #[test]
    fn missing_where_is_unsupported() {
        for sql in [
            "ERASE FROM events",
            "ERASE FROM events;",
            "ERASE FROM events  ",
        ] {
            let err = parse_erase(sql).unwrap_err();
            assert!(matches!(err, Error::Unsupported(_)), "{sql}: {err}");
            assert!(
                err.to_string().contains("ERASE requires WHERE _id"),
                "{sql}: {err}"
            );
        }
    }

    #[test]
    fn anything_but_an_id_equality_is_unsupported() {
        for sql in [
            "ERASE FROM t WHERE name = 'x'",
            "ERASE FROM t WHERE _id > 'x'",
            "ERASE FROM t WHERE _id = 42",
            "ERASE FROM t WHERE _id = other",
            "ERASE FROM t WHERE _id = 'x' AND name = 'y'",
            "ERASE FROM t WHERE _id = 'x' or _id = 'y'",
            "ERASE FROM t WHERE _ID = 'x'",
        ] {
            let err = parse_erase(sql).unwrap_err();
            assert!(matches!(err, Error::Unsupported(_)), "{sql}: {err}");
            assert!(err.to_string().contains("arbitrary WHERE"), "{sql}: {err}");
        }
    }

    #[test]
    fn malformed_statements_are_parse_errors() {
        for (sql, expected) in [
            ("ERASE events WHERE _id = 'x'", "expected FROM"),
            // With no table name, `WHERE` is read as the (valid) name.
            ("ERASE FROM WHERE _id = 'x'", "expected WHERE, found '_id'"),
            ("ERASE FROM 1abc WHERE _id = 'x'", "expected table name"),
            (
                r#"ERASE FROM "bad name" WHERE _id = 'x'"#,
                "invalid table name",
            ),
            ("ERASE FROM t WHEN _id = 'x'", "expected WHERE"),
            ("ERASE FROM t WHERE", "expected column name"),
            ("ERASE FROM t WHERE _id = 'x", "unterminated string literal"),
            (
                "ERASE FROM t WHERE _id = 'x' garbage",
                "unexpected trailing input",
            ),
            (
                "ERASE FROM t WHERE _id = 'x'; ERASE FROM t WHERE _id = 'y'",
                "trailing",
            ),
            (
                "ERASE FROM t WHERE _id = 'x' FOR SYSTEM_TIME ALL",
                "trailing",
            ),
            ("ERASE", "expected FROM"),
        ] {
            let err = parse_erase(sql).unwrap_err();
            assert!(err.to_string().contains(expected), "{sql}: {err}");
        }
    }
}
