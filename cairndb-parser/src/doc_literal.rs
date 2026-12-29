use serde_json::{Map, Value};

use crate::error::{Error, Result};
use crate::scanner::Scanner;

/// Parses one Endb-style document literal starting at the scanner's cursor,
/// and requires that nothing but an optional `;` follows it.
///
/// Error positions are byte offsets into the scanner's whole text, so when
/// the literal is part of a statement they point into that statement.
pub(crate) fn parse_document(scanner: &mut Scanner<'_>) -> Result<Map<String, Value>> {
    let mut parser = Parser { scanner, depth: 0 };
    parser.scanner.skip_whitespace();
    let document = parser.object()?;

    let s = &mut *parser.scanner;
    s.skip_whitespace();
    if s.peek() == Some(';') {
        s.bump();
        s.skip_whitespace();
    }
    let trailing = s.pos();
    if s.peek() == Some(',') {
        s.bump();
        s.skip_whitespace();
        if s.peek() == Some('{') {
            return Err(Error::Unsupported(
                "multiple document literals are not supported".to_string(),
            ));
        }
    }
    if trailing != s.pos() || s.peek().is_some() {
        return Err(Error::Parse(format!(
            "unexpected trailing input at byte {trailing}"
        )));
    }
    Ok(document)
}

/// Deepest nesting of objects and arrays a document literal may have, counting
/// the document itself as level 1.
///
/// The parser is recursive, so without a bound a literal like `{a: [[[[...`
/// overflows the stack and aborts the process. 127 is also the deepest
/// document `cairndb-core` can store and read back.
const MAX_NESTING_DEPTH: usize = 127;

/// The document-literal grammar, driven over the shared [`Scanner`].
struct Parser<'s, 'a> {
    scanner: &'s mut Scanner<'a>,
    /// Number of objects and arrays currently open around the cursor.
    depth: usize,
}

impl Parser<'_, '_> {
    fn error(&self, message: &str) -> Error {
        Error::Parse(format!("{message} at byte {}", self.scanner.pos()))
    }

    /// Records that a `{` or `[` at the cursor opens one more level.
    fn enter(&mut self) -> Result<()> {
        if self.depth == MAX_NESTING_DEPTH {
            return Err(self.error(&format!(
                "document literal is nested more than {MAX_NESTING_DEPTH} levels deep"
            )));
        }
        self.depth += 1;
        Ok(())
    }

    fn object(&mut self) -> Result<Map<String, Value>> {
        self.enter()?;
        let map = self.object_body()?;
        self.depth -= 1;
        Ok(map)
    }

    fn object_body(&mut self) -> Result<Map<String, Value>> {
        let start = self.scanner.pos();
        if self.scanner.bump() != Some('{') {
            return Err(self.error("expected '{'"));
        }
        self.scanner.skip_whitespace();
        let mut map = Map::new();
        if self.scanner.peek() == Some('}') {
            self.scanner.bump();
            return Ok(map);
        }
        loop {
            let key = self.key()?;
            self.scanner.skip_whitespace();
            if self.scanner.peek() != Some(':') {
                return Err(self.error("expected ':' after object key"));
            }
            self.scanner.bump();
            let value = self.value()?;
            map.insert(key, value);
            self.scanner.skip_whitespace();
            match self.scanner.peek() {
                Some('}') => {
                    self.scanner.bump();
                    return Ok(map);
                }
                Some(',') => {
                    self.scanner.bump();
                    self.scanner.skip_whitespace();
                    if self.scanner.peek() == Some('}') {
                        return Err(self.error("trailing comma in object"));
                    }
                }
                None => {
                    return Err(Error::Parse(format!("unclosed brace at byte {start}")));
                }
                _ => return Err(self.error("expected ',' or '}' in object")),
            }
        }
    }

    fn array(&mut self) -> Result<Vec<Value>> {
        self.enter()?;
        let values = self.array_body()?;
        self.depth -= 1;
        Ok(values)
    }

    fn array_body(&mut self) -> Result<Vec<Value>> {
        let start = self.scanner.pos();
        self.scanner.bump();
        self.scanner.skip_whitespace();
        let mut values = Vec::new();
        if self.scanner.peek() == Some(']') {
            self.scanner.bump();
            return Ok(values);
        }
        loop {
            values.push(self.value()?);
            self.scanner.skip_whitespace();
            match self.scanner.peek() {
                Some(']') => {
                    self.scanner.bump();
                    return Ok(values);
                }
                Some(',') => {
                    self.scanner.bump();
                    self.scanner.skip_whitespace();
                    if self.scanner.peek() == Some(']') {
                        return Err(self.error("trailing comma in array"));
                    }
                }
                None => {
                    return Err(Error::Parse(format!("unclosed bracket at byte {start}")));
                }
                _ => return Err(self.error("expected ',' or ']' in array")),
            }
        }
    }

    /// A bare identifier or a single-quoted string.
    fn key(&mut self) -> Result<String> {
        self.scanner.skip_whitespace();
        match self.scanner.peek() {
            None => return Err(self.error("expected object key")),
            Some('\'') => return self.string(),
            Some(_) => {}
        }
        let word = self.scanner.peek_word();
        if !word.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_') {
            return Err(self.error("invalid object key"));
        }
        self.scanner.consume_word();
        Ok(word.to_string())
    }

    fn value(&mut self) -> Result<Value> {
        self.scanner.skip_whitespace();
        match self.scanner.peek() {
            Some('{') => Ok(Value::Object(self.object()?)),
            Some('[') => Ok(Value::Array(self.array()?)),
            Some('\'') => Ok(Value::String(self.string()?)),
            Some('-' | '0'..='9') => self.number(),
            Some(ch) if ch.is_ascii_alphabetic() || ch == '_' => self.keyword(),
            _ => Err(self.error("expected value")),
        }
    }

    fn string(&mut self) -> Result<String> {
        let start = self.scanner.pos();
        self.scanner
            .string_literal()
            .ok_or_else(|| Error::Parse(format!("unclosed quote at byte {start}")))
    }

    fn number(&mut self) -> Result<Value> {
        let start = self.scanner.pos();
        self.scanner.number_literal().map_err(|text| {
            Error::Parse(format!("invalid number literal '{text}' at byte {start}"))
        })
    }

    /// `true`, `false` or `null`, in any case.
    fn keyword(&mut self) -> Result<Value> {
        let start = self.scanner.pos();
        let word = self.scanner.peek_word();
        self.scanner.consume_word();
        if word.eq_ignore_ascii_case("true") {
            Ok(Value::Bool(true))
        } else if word.eq_ignore_ascii_case("false") {
            Ok(Value::Bool(false))
        } else if word.eq_ignore_ascii_case("null") {
            Ok(Value::Null)
        } else {
            Err(Error::Parse(format!(
                "bare value '{word}' is not supported at byte {start}"
            )))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// Parses `input` as a statement consisting of just a document literal.
    fn parse_document(input: &str) -> Result<Map<String, Value>> {
        super::parse_document(&mut Scanner::new(input))
    }

    #[test]
    fn parses_scalars_nested_values_and_unicode() {
        let value = parse_document(
            "{s: 'it''s こんにちは', i: 1, f: -2.5, yes: TRUE, no: false, n: NULL, nested: {x: 2}, arr: [1, 'x', {ok: true}], empty: []}",
        )
        .unwrap();
        assert_eq!(
            Value::Object(value),
            json!({
                "s": "it's こんにちは", "i": 1, "f": -2.5, "yes": true,
                "no": false, "n": null, "nested": {"x": 2},
                "arr": [1, "x", {"ok": true}], "empty": []
            })
        );
    }

    #[test]
    fn accepts_empty_object_and_single_quoted_keys() {
        assert_eq!(parse_document("{}").unwrap(), Map::new());
        assert_eq!(
            parse_document("{'my key': 'v'};").unwrap()["my key"],
            json!("v")
        );
    }

    #[test]
    fn duplicate_keys_use_last_value() {
        assert_eq!(parse_document("{a: 1, a: 2}").unwrap()["a"], json!(2));
    }

    #[test]
    fn named_syntax_errors_include_position() {
        for input in [
            "{a: 1",
            "{a: [1",
            "{a: 'x",
            "{a: 1,}",
            "{a: [1,]}",
            "{a 1}",
            "{1: 2}",
            "{a: nope}",
            "{} garbage",
        ] {
            let error = parse_document(input).unwrap_err();
            assert!(matches!(error, Error::Parse(_)), "{input}: {error}");
            assert!(error.to_string().contains("byte"), "{input}: {error}");
        }
    }

    #[test]
    fn trailing_non_document_content_is_a_parse_error() {
        for input in ["{a: 1},", "{a: 1}, nope"] {
            let error = parse_document(input).unwrap_err();
            assert!(matches!(error, Error::Parse(_)), "{input}: {error}");
            assert!(error.to_string().contains("unexpected trailing input"));
        }
    }

    /// `{a: [[...[1]...]]}` with `levels` levels of nesting in total.
    fn nested_literal(levels: usize) -> String {
        format!(
            "{{a: {}1{}}}",
            "[".repeat(levels - 1),
            "]".repeat(levels - 1)
        )
    }

    #[test]
    fn nesting_up_to_the_limit_is_accepted() {
        let document = parse_document(&nested_literal(MAX_NESTING_DEPTH)).unwrap();
        let mut value = &document["a"];
        let mut levels = 1;
        while let Value::Array(items) = value {
            value = &items[0];
            levels += 1;
        }
        assert_eq!(levels, MAX_NESTING_DEPTH);
    }

    #[test]
    fn nesting_beyond_the_limit_is_a_parse_error_not_a_stack_overflow() {
        for levels in [MAX_NESTING_DEPTH + 1, 100_000] {
            let error = parse_document(&nested_literal(levels)).unwrap_err();
            assert!(matches!(error, Error::Parse(_)), "{levels}: {error}");
            assert!(error.to_string().contains("nested"), "{levels}: {error}");
        }
        // Deep objects take the same path as deep arrays.
        let objects = format!("{}1{}", "{a: ".repeat(1_000), "}".repeat(1_000));
        assert!(parse_document(&objects).is_err());
    }

    #[test]
    fn sibling_containers_do_not_accumulate_depth() {
        let wide = format!("{{a: [{}]}}", vec!["[{}]"; 1_000].join(", "));
        assert!(parse_document(&wide).is_ok());
    }

    #[test]
    fn two_or_more_documents_are_unsupported() {
        for input in ["{a: 1}, {a: 2}", "{a: 1}, {a: 2}, {a: 3}"] {
            let error = parse_document(input).unwrap_err();
            assert!(matches!(error, Error::Unsupported(_)), "{input}: {error}");
            assert!(error.to_string().contains("multiple document literals"));
        }
    }

    #[test]
    fn errors_point_at_unexpected_delimiter() {
        let missing_colon = parse_document("{a 1}").unwrap_err();
        assert!(missing_colon.to_string().contains("byte 3"));

        let bad_object_delimiter = parse_document("{a: 1 x}").unwrap_err();
        assert!(bad_object_delimiter.to_string().contains("byte 6"));

        let bad_array_delimiter = parse_document("{a: [1 x]}").unwrap_err();
        assert!(bad_array_delimiter.to_string().contains("byte 7"));
    }
}
