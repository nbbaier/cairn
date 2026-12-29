//! The facade's error type.

/// The storage engine's error, carried by [`Error::Core`].
pub use cairndb_core::Error as CoreError;
/// The SQL parser's error, carried by [`Error::Parse`].
pub use cairndb_parser::Error as ParseError;

/// Any error a [`Database`](crate::Database) operation can return.
///
/// Each layer keeps its own error type; this enum is where they meet. Match
/// on the inner error to tell failures apart:
///
/// ```
/// use cairndb::{CoreError, Database, Error, ParseError};
///
/// let db = Database::open_in_memory().unwrap();
///
/// let err = db.sql("SELECT * FROM missing").unwrap_err();
/// assert!(matches!(err, Error::Core(CoreError::TableNotFound(_))));
///
/// let err = db.sql("SELECT name FROM events").unwrap_err();
/// assert!(matches!(err, Error::Parse(ParseError::Unsupported(_))));
/// ```
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The storage engine rejected or failed the operation.
    #[error(transparent)]
    Core(#[from] CoreError),

    /// [`Database::sql`](crate::Database::sql) could not parse the statement,
    /// or the statement is outside the supported SQL subset.
    #[error("{0}")]
    Parse(#[from] ParseError),
}

/// `Result` with the facade's [`Error`].
pub type Result<T> = std::result::Result<T, Error>;
