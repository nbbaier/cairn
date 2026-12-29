//! cairndb is an embedded temporal document database built on SQLite.
//!
//! Documents are schema-last JSON objects grouped into tables. Every update
//! and delete keeps the previous version, so a table can be read as it is
//! now, as it was at any past moment, or as its full history. Nothing is
//! removed for good unless it is explicitly erased.
//!
//! [`Database`] is the whole API. It can be driven with typed methods
//! ([`insert`](Database::insert), [`update`](Database::update),
//! [`query_at`](Database::query_at), …) or with SQL through
//! [`Database::sql`]; both run against the same storage engine.
//!
//! ```
//! use cairndb::Database;
//! use serde_json::json;
//!
//! # fn main() -> cairndb::Result<()> {
//! let db = Database::open_in_memory()?;
//!
//! // Tables are created on first insert.
//! let doc = db.insert("sensors", json!({"device": "thermometer-1", "reading": 72.4}))?;
//!
//! // An update is a JSON Merge Patch and keeps the previous version.
//! let updated = db.update("sensors", doc.id(), json!({"reading": 73.1}))?;
//! assert_eq!(updated.get("device"), Some(&json!("thermometer-1")));
//!
//! assert_eq!(db.query("sensors")?.len(), 1); // current state
//! assert_eq!(db.query_all("sensors")?.len(), 2); // every version
//!
//! // The same engine, through SQL.
//! let all = db.sql("SELECT * FROM sensors FOR SYSTEM_TIME ALL")?;
//! assert_eq!(all.len(), 2);
//! # Ok(())
//! # }
//! ```
//!
//! # Timestamps
//!
//! Timestamps cross the API as ISO 8601 UTC strings in exactly the form
//! `YYYY-MM-DDTHH:MM:SS.mmmZ`, for example `2026-04-01T00:00:00.000Z`.
//!
//! # Table names
//!
//! Table names must match `[A-Za-z_][A-Za-z0-9_]*` and, as in SQLite, are
//! case-insensitive.

#![warn(missing_docs)]

pub mod error;
mod sql;

pub use cairndb_core::{Document, QueryResult};
pub use error::{CoreError, Error, ParseError, Result};

use std::path::Path;

use serde_json::Value;

/// A cairndb database: a single SQLite file, or an in-memory database.
///
/// `Database` is `Send + Sync`; share it between threads with an `Arc`.
/// Operations are serialised internally, so each call is atomic.
#[derive(Debug)]
pub struct Database {
    inner: cairndb_core::Database,
}

impl Database {
    /// Opens the database file at `path`, creating it if it does not exist.
    ///
    /// The parent directory must already exist.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Ok(Self {
            inner: cairndb_core::Database::open(path)?,
        })
    }

    /// Creates a new, empty in-memory database.
    ///
    /// Its contents are gone when the `Database` is dropped.
    pub fn open_in_memory() -> Result<Self> {
        Ok(Self {
            inner: cairndb_core::Database::open_in_memory()?,
        })
    }

    /// Creates the table `name` if it does not exist yet.
    ///
    /// Optional: [`insert`](Self::insert) creates a missing table on its own.
    pub fn create_table(&self, name: &str) -> Result<()> {
        Ok(self.inner.create_table(name)?)
    }

    /// Inserts `data`, which must be a JSON object, as a new document in
    /// `table`, creating the table if needed.
    ///
    /// Returns the stored document with its assigned UUIDv7 ID.
    pub fn insert(&self, table: &str, data: Value) -> Result<Document> {
        Ok(self.inner.insert(table, data)?)
    }

    /// Applies `patch`, a JSON Merge Patch (RFC 7396), to the document `id`.
    ///
    /// Fields absent from the patch are kept and a field set to `null` is
    /// removed. The previous version moves to history. Returns the new
    /// current version.
    pub fn update(&self, table: &str, id: &str, patch: Value) -> Result<Document> {
        Ok(self.inner.update(table, id, patch)?)
    }

    /// Deletes the document `id` from the current state of `table`.
    ///
    /// Its versions stay in history; use [`erase`](Self::erase) to remove
    /// those too.
    pub fn delete(&self, table: &str, id: &str) -> Result<()> {
        Ok(self.inner.delete(table, id)?)
    }

    /// Permanently removes the document `id` from current state and from
    /// history, leaving only an audit record that the erasure happened.
    ///
    /// Idempotent: erasing an unknown document or table is not an error.
    pub fn erase(&self, table: &str, id: &str) -> Result<()> {
        Ok(self.inner.erase(table, id)?)
    }

    /// Returns the current version of the document `id`.
    pub fn get(&self, table: &str, id: &str) -> Result<Document> {
        Ok(self.inner.get(table, id)?)
    }

    /// Returns the current version of every document in `table`.
    pub fn query(&self, table: &str) -> Result<QueryResult> {
        Ok(self.inner.query(table)?)
    }

    /// Returns every retained version of every document in `table`:
    /// historical versions (including those of deleted documents) and
    /// current ones.
    pub fn query_all(&self, table: &str) -> Result<QueryResult> {
        Ok(self.inner.query_all(table)?)
    }

    /// Returns the versions that were current at `timestamp_iso`.
    ///
    /// A version that started exactly at that time is included; one that
    /// ended exactly then is not.
    pub fn query_at(&self, table: &str, timestamp_iso: &str) -> Result<QueryResult> {
        Ok(self.inner.query_at(table, timestamp_iso)?)
    }

    /// Returns every version that was current at some point in the half-open
    /// range `[from_iso, to_iso)`.
    pub fn query_between(&self, table: &str, from_iso: &str, to_iso: &str) -> Result<QueryResult> {
        Ok(self.inner.query_between(table, from_iso, to_iso)?)
    }

    /// Parses and runs one SQL statement.
    ///
    /// Supported statements, each equivalent to the method named:
    ///
    /// | Statement | Method |
    /// |---|---|
    /// | `CREATE TABLE t` | [`create_table`](Self::create_table) |
    /// | `INSERT INTO t (a, b) VALUES (1, 'x')` | [`insert`](Self::insert) |
    /// | `INSERT INTO t {a: 1, nested: {b: [1, 2]}}` | [`insert`](Self::insert) |
    /// | `SELECT * FROM t` | [`query`](Self::query) |
    /// | `SELECT * FROM t WHERE _id = '<id>'` | [`get`](Self::get) |
    /// | `SELECT * FROM t FOR SYSTEM_TIME AS OF '<ts>'` | [`query_at`](Self::query_at) |
    /// | `SELECT * FROM t FOR SYSTEM_TIME BETWEEN '<ts>' AND '<ts>'` | [`query_between`](Self::query_between) |
    /// | `SELECT * FROM t FOR SYSTEM_TIME ALL` | [`query_all`](Self::query_all) |
    /// | `UPDATE t SET a = 1, b = NULL WHERE _id = '<id>'` | [`update`](Self::update) |
    /// | `DELETE FROM t WHERE _id = '<id>'` | [`delete`](Self::delete) |
    /// | `ERASE FROM t WHERE _id = '<id>'` | [`erase`](Self::erase) |
    ///
    /// The result holds the documents the statement read or wrote; it is
    /// empty for `CREATE TABLE`, `DELETE` and `ERASE`.
    ///
    /// SQL outside this subset fails with [`Error::Parse`] wrapping
    /// [`cairndb_parser::Error::Unsupported`], naming the construct, and
    /// changes nothing.
    ///
    /// ```
    /// # use cairndb::Database;
    /// # fn main() -> cairndb::Result<()> {
    /// let db = Database::open_in_memory()?;
    ///
    /// let inserted = db.sql("INSERT INTO events {name: 'deploy', status: 'pending'}")?;
    /// let id = inserted.documents()[0].id();
    ///
    /// let updated = db.sql(&format!("UPDATE events SET status = 'done' WHERE _id = '{id}'"))?;
    /// assert_eq!(updated.documents()[0].get("status"), Some(&"done".into()));
    ///
    /// db.sql(&format!("DELETE FROM events WHERE _id = '{id}'"))?;
    /// assert!(db.sql("SELECT * FROM events")?.is_empty());
    /// // A delete is soft: both versions are still in history.
    /// assert_eq!(db.sql("SELECT * FROM events FOR SYSTEM_TIME ALL")?.len(), 2);
    ///
    /// assert!(db.sql("SELECT name FROM events").is_err()); // projections: unsupported
    /// # Ok(())
    /// # }
    /// ```
    pub fn sql(&self, query: &str) -> Result<QueryResult> {
        sql::execute(self, query)
    }
}
