//! The storage engine behind cairndb: an embedded temporal document database
//! built on vanilla SQLite.
//!
//! Most users want the `cairndb` crate, which wraps this one and adds a SQL
//! interface. This crate is the engine on its own: [`Database`] stores JSON
//! documents in tables, keeps every superseded version in history, and
//! answers current-state, as-of, range and full-history queries.
//!
//! ```
//! use cairndb_core::Database;
//! use serde_json::json;
//!
//! # fn main() -> cairndb_core::Result<()> {
//! let db = Database::open_in_memory()?;
//! let doc = db.insert("events", json!({"name": "deploy", "status": "pending"}))?;
//! db.update("events", doc.id(), json!({"status": "done"}))?;
//! db.delete("events", doc.id())?;
//!
//! assert!(db.query("events")?.is_empty()); // nothing is current...
//! let history = db.query_all("events")?; // ...but both versions are retained
//! let ops: Vec<_> = history.documents().iter().map(|d| d.op()).collect();
//! assert_eq!(ops, [Some("UPDATE"), Some("DELETE")]);
//! # Ok(())
//! # }
//! ```
//!
//! # Physical layout
//!
//! cairndb owns the SQLite schema. A table `t` is stored as `_t_current`
//! (one row per live document) and `_t_history` (superseded versions), kept
//! in step by `BEFORE UPDATE` / `BEFORE DELETE` triggers. Timestamps are
//! integer epoch milliseconds internally and ISO 8601 UTC strings
//! (`YYYY-MM-DDTHH:MM:SS.mmmZ`) at the API.

#![warn(missing_docs)]

pub mod db;
pub mod document;
pub mod error;
pub(crate) mod schema;
pub(crate) mod storage;
pub(crate) mod versioning;

pub use db::Database;
pub use document::{Document, QueryResult};
pub use error::{Error, Result};
