//! The cursor shared by the hand-written parsers.
//!
//! `sqlparser-rs` cannot parse cairndb's non-standard statements (Decision
//! #18), so those are scanned by hand. Every such parser drives this one
//! [`Scanner`] rather than growing its own tokenizer, so identifiers, string
//! literals and numbers mean the same thing in every statement.

use serde_json::{Number, Value};

use crate::error::{Error, Result};

/// Checks `name` against the table-name shape `cairndb-core` requires,
/// `^[a-zA-Z_][a-zA-Z0-9_]*$`.
///
/// Core validates again and remains the authority (the two crates cannot
/// share code, Decision #3). Checking here as well means every statement
/// reports a bad name the same way, as a parse error, whether the name was
/// quoted or not.
pub(crate) fn validate_table_name(name: &str) -> Result<()> {
    let mut chars = name.chars();
    let valid = chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_');
    if valid {
        Ok(())
    } else {
        Err(Error::Parse(format!(
            "invalid table name '{name}': expected a letter or underscore \
             followed by letters, digits or underscores"
        )))
    }
}

/// Char-boundary-safe cursor over the SQL text. `pos` is a byte offset that
/// only ever advances by whole chars, so slicing at it never splits a char.
pub(crate) struct Scanner<'a> {
    src: &'a str,
    pos: usize,
}

impl<'a> Scanner<'a> {
    pub(crate) fn new(src: &'a str) -> Self {
        Scanner { src, pos: 0 }
    }

    /// Byte offset of the cursor from the start of the text.
    pub(crate) fn pos(&self) -> usize {
        self.pos
    }

    pub(crate) fn rest(&self) -> &'a str {
        &self.src[self.pos..]
    }

    pub(crate) fn peek(&self) -> Option<char> {
        self.rest().chars().next()
    }

    pub(crate) fn bump(&mut self) -> Option<char> {
        let c = self.peek()?;
        self.pos += c.len_utf8();
        Some(c)
    }

    pub(crate) fn skip_whitespace(&mut self) {
        while self.peek().is_some_and(char::is_whitespace) {
            self.bump();
        }
    }

    fn skip_digits(&mut self) {
        while self.peek().is_some_and(|c| c.is_ascii_digit()) {
            self.bump();
        }
    }

    /// The bare word (identifier chars) at the cursor, without consuming it.
    pub(crate) fn peek_word(&self) -> &'a str {
        let rest = self.rest();
        let end = rest
            .char_indices()
            .find(|&(_, c)| !(c.is_ascii_alphanumeric() || c == '_'))
            .map_or(rest.len(), |(i, _)| i);
        &rest[..end]
    }

    pub(crate) fn consume_word(&mut self) {
        self.pos += self.peek_word().len();
    }

    pub(crate) fn expect_keyword(&mut self, keyword: &str) -> Result<()> {
        self.skip_whitespace();
        let word = self.peek_word();
        if word.eq_ignore_ascii_case(keyword) {
            self.consume_word();
            Ok(())
        } else if word.is_empty() && self.peek().is_none() {
            Err(Error::Parse(format!(
                "expected {keyword}, found end of input"
            )))
        } else if word.is_empty() {
            Err(Error::Parse(format!("expected {keyword}")))
        } else {
            Err(Error::Parse(format!("expected {keyword}, found '{word}'")))
        }
    }

    pub(crate) fn identifier(&mut self, what: &str) -> Result<String> {
        self.skip_whitespace();
        if self.peek() == Some('"') {
            return self.quoted_identifier(what);
        }
        let word = self.peek_word();
        match word.chars().next() {
            Some(c) if c.is_ascii_alphabetic() || c == '_' => {
                self.consume_word();
                Ok(word.to_string())
            }
            _ => Err(Error::Parse(format!("expected {what}"))),
        }
    }

    /// Parses a bare or quoted table identifier and validates it with
    /// [`validate_table_name`].
    pub(crate) fn table_identifier(&mut self) -> Result<String> {
        let table = self.identifier("table name")?;
        validate_table_name(&table)?;
        Ok(table)
    }

    /// Double-quoted identifier, matching what sqlparser-rs accepts for
    /// CREATE/SELECT; `""` inside is an escaped quote. The unquoted name is
    /// returned as-is — core re-validates table names.
    fn quoted_identifier(&mut self, what: &str) -> Result<String> {
        self.bump(); // opening quote
        let mut out = String::new();
        loop {
            match self.bump() {
                None => return Err(Error::Parse(format!("unterminated quoted {what}"))),
                Some('"') => {
                    if self.peek() == Some('"') {
                        self.bump();
                        out.push('"');
                    } else if out.is_empty() {
                        return Err(Error::Parse(format!("empty quoted {what}")));
                    } else {
                        return Ok(out);
                    }
                }
                Some(c) => out.push(c),
            }
        }
    }

    /// Single-quoted string at the cursor; `''` inside is an escaped quote.
    ///
    /// Returns `None` if the input ends before the closing quote, leaving the
    /// caller to word the error for its own grammar.
    pub(crate) fn string_literal(&mut self) -> Option<String> {
        self.bump(); // opening quote
        let mut out = String::new();
        loop {
            match self.bump()? {
                '\'' if self.peek() == Some('\'') => {
                    self.bump();
                    out.push('\'');
                }
                '\'' => return Some(out),
                c => out.push(c),
            }
        }
    }

    /// Number at the cursor: an optional leading `-`, digits, and an optional
    /// fraction. Integers that fit `i64` or `u64` stay exact integers;
    /// everything else is a float.
    ///
    /// On failure returns the text that was scanned, leaving the caller to
    /// word the error for its own grammar.
    pub(crate) fn number_literal(&mut self) -> std::result::Result<Value, &'a str> {
        let start = self.pos;
        if self.peek() == Some('-') {
            self.bump();
        }
        self.skip_digits();
        if self.peek() == Some('.') {
            self.bump();
            self.skip_digits();
        }
        let text = &self.src[start..self.pos];
        if let Ok(i) = text.parse::<i64>() {
            return Ok(Value::Number(i.into()));
        }
        // Above i64::MAX but still exactly representable: without this the
        // f64 fallback would silently round it.
        if let Ok(u) = text.parse::<u64>() {
            return Ok(Value::Number(u.into()));
        }
        if let Ok(f) = text.parse::<f64>() {
            if let Some(n) = Number::from_f64(f) {
                return Ok(Value::Number(n));
            }
        }
        Err(text)
    }

    /// Consumes an optional trailing `;` and asserts nothing else remains.
    pub(crate) fn expect_end(&mut self) -> Result<()> {
        self.skip_whitespace();
        if self.peek() == Some(';') {
            self.bump();
            self.skip_whitespace();
        }
        if self.pos == self.src.len() {
            Ok(())
        } else {
            Err(Error::Parse(format!(
                "unexpected trailing input '{}'",
                self.rest().trim()
            )))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn number(text: &str) -> std::result::Result<Value, &str> {
        Scanner::new(text).number_literal()
    }

    #[test]
    fn integers_stay_exact_across_the_i64_and_u64_ranges() {
        assert_eq!(number("0"), Ok(json!(0)));
        assert_eq!(number("-9223372036854775808"), Ok(json!(i64::MIN)));
        assert_eq!(number("9223372036854775807"), Ok(json!(i64::MAX)));
        assert_eq!(
            number("9223372036854775808"),
            Ok(json!(9223372036854775808u64))
        );
        assert_eq!(number("18446744073709551615"), Ok(json!(u64::MAX)));
        assert!(number("18446744073709551615").unwrap().is_u64());
    }

    #[test]
    fn integers_beyond_u64_and_fractions_are_floats() {
        assert_eq!(
            number("18446744073709551616"),
            Ok(json!(18446744073709551616.0))
        );
        assert_eq!(
            number("-9223372036854775809"),
            Ok(json!(-9223372036854775809.0))
        );
        assert_eq!(number("2.5"), Ok(json!(2.5)));
        assert_eq!(number("-0.5"), Ok(json!(-0.5)));
    }

    #[test]
    fn number_stops_at_the_first_char_outside_the_grammar() {
        let mut s = Scanner::new("1.5.2");
        assert_eq!(s.number_literal(), Ok(json!(1.5)));
        assert_eq!(s.rest(), ".2");

        assert_eq!(number("-"), Err("-"));
        assert_eq!(number("-x"), Err("-"));
    }

    #[test]
    fn string_literal_unescapes_doubled_quotes_and_reports_unterminated() {
        let mut s = Scanner::new("'it''s' tail");
        assert_eq!(s.string_literal().as_deref(), Some("it's"));
        assert_eq!(s.rest(), " tail");

        assert_eq!(Scanner::new("'open").string_literal(), None);
        assert_eq!(Scanner::new("'ends with escape''").string_literal(), None);
    }

    #[test]
    fn table_names_are_validated_after_unquoting() {
        for ok in ["events", "_private", "Table1", "_"] {
            assert!(validate_table_name(ok).is_ok(), "{ok}");
        }
        for bad in ["", "1abc", "bad name", "semi;colon", "naïve", "a-b", "a.b"] {
            let err = validate_table_name(bad).unwrap_err();
            assert!(matches!(err, Error::Parse(_)), "{bad}: {err}");
            assert!(err.to_string().contains("invalid table name"), "{bad}");
        }

        assert_eq!(
            Scanner::new(r#" "events" rest"#)
                .table_identifier()
                .unwrap(),
            "events"
        );
        assert!(Scanner::new(r#""bad name""#).table_identifier().is_err());
    }

    #[test]
    fn expect_keyword_names_what_it_found() {
        let err = Scanner::new("  (1)").expect_keyword("VALUES").unwrap_err();
        assert_eq!(err.to_string(), "parse error: expected VALUES");

        let err = Scanner::new("   ").expect_keyword("VALUES").unwrap_err();
        assert!(err.to_string().contains("found end of input"));

        let err = Scanner::new("SET").expect_keyword("VALUES").unwrap_err();
        assert!(err.to_string().contains("found 'SET'"));
    }
}
