//! The parser's error type.

/// Why a statement was not turned into a [`Statement`](crate::Statement).
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The text is not a well-formed statement.
    #[error("parse error: {0}")]
    Parse(String),

    /// The statement is well-formed SQL that cairndb does not implement
    /// (yet); the message names the construct.
    #[error("unsupported: {0}")]
    Unsupported(String),
}

/// `Result` with the parser's [`Error`].
pub type Result<T> = std::result::Result<T, Error>;
