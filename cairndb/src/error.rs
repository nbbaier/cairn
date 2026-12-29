//! The facade's error type.

/// Any error a [`Database`](crate::Database) operation can return.
///
/// Each layer keeps its own error type; this enum is where they meet.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The storage engine rejected or failed the operation.
    #[error(transparent)]
    Core(#[from] cairndb_core::Error),

    /// [`Database::sql`](crate::Database::sql) could not parse the statement,
    /// or the statement is outside the supported SQL subset.
    #[error("{0}")]
    Parse(#[from] cairndb_parser::Error),
}

/// `Result` with the facade's [`Error`].
pub type Result<T> = std::result::Result<T, Error>;
