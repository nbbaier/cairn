//! The SQL front end of cairndb: turns one SQL statement into a typed
//! [`Statement`].
//!
//! The parser never produces SQL text and knows nothing about storage. The
//! `cairndb` crate matches on the [`Statement`] it returns and calls the
//! storage engine, which is what keeps this crate and `cairndb-core`
//! independent of each other.
//!
//! ```
//! use cairndb_parser::{parse, Error, Filter, Statement, TemporalClause};
//!
//! let stmt = parse("SELECT * FROM events FOR SYSTEM_TIME ALL").unwrap();
//! assert_eq!(
//!     stmt,
//!     Statement::Select {
//!         table: "events".to_string(),
//!         filter: None,
//!         temporal: Some(TemporalClause::All),
//!     }
//! );
//!
//! let stmt = parse("DELETE FROM events WHERE _id = 'abc'").unwrap();
//! assert_eq!(
//!     stmt,
//!     Statement::Delete {
//!         table: "events".to_string(),
//!         filter: Filter::ById("abc".to_string()),
//!     }
//! );
//!
//! // SQL outside the supported subset is rejected, never partly parsed.
//! let err = parse("SELECT name FROM events ORDER BY name").unwrap_err();
//! assert!(matches!(err, Error::Unsupported(_)));
//! ```
//!
//! # How statements are parsed
//!
//! `INSERT` (for its Endb-style document literals) and `ERASE` are not
//! standard SQL and have small hand-written parsers. Everything else goes
//! through [`sqlparser`], after the non-standard `FOR SYSTEM_TIME` clause has
//! been lifted out of the text.

#![warn(missing_docs)]

pub mod error;
pub mod ir;

mod doc_literal;
mod erase;
mod insert;
mod parse;
mod scanner;
mod standard;
mod temporal;

pub use error::{Error, Result};
pub use ir::{Filter, Statement, TemporalClause};
pub use parse::parse;
