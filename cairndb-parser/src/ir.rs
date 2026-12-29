//! The typed intermediate representation the parser produces.

use serde_json::{Map, Value};

/// One parsed SQL statement.
///
/// The variants mirror the SQL that was written, not the storage calls that
/// will run it; mapping one to the other is the facade's job.
#[derive(Debug, Clone, PartialEq)]
pub enum Statement {
    /// `CREATE TABLE <table>`.
    CreateTable {
        /// The table to create.
        table: String,
    },
    /// `INSERT INTO <table> ...`, in either the column/value or the
    /// document-literal form.
    Insert {
        /// The table to insert into.
        table: String,
        /// The document to insert.
        data: Map<String, Value>,
    },
    /// `SELECT * FROM <table> ...`.
    Select {
        /// The table to read.
        table: String,
        /// The `WHERE` clause, if any.
        filter: Option<Filter>,
        /// The `FOR SYSTEM_TIME` clause, if any. `None` reads current state.
        temporal: Option<TemporalClause>,
    },
    /// `UPDATE <table> SET ... WHERE ...`.
    Update {
        /// The table holding the document.
        table: String,
        /// The `SET` list as a JSON Merge Patch (RFC 7396): a `null` value
        /// removes the field.
        data: Map<String, Value>,
        /// Which document to update.
        filter: Filter,
    },
    /// `DELETE FROM <table> WHERE ...`: ends the document's current version
    /// and keeps its history.
    Delete {
        /// The table holding the document.
        table: String,
        /// Which document to delete.
        filter: Filter,
    },
    /// `ERASE FROM <table> WHERE ...`: removes the document's current and
    /// historical versions.
    Erase {
        /// The table holding the document.
        table: String,
        /// Which document to erase.
        filter: Filter,
    },
}

/// The documents a statement applies to.
#[derive(Debug, Clone, PartialEq)]
pub enum Filter {
    /// `WHERE _id = '<id>'`: the one document with this ID.
    ById(String),
}

/// A `FOR SYSTEM_TIME` clause.
///
/// Timestamps are carried as written; the storage engine validates them.
#[derive(Debug, Clone, PartialEq)]
pub enum TemporalClause {
    /// `AS OF '<ts>'`: the versions current at that time.
    AsOf(String),
    /// `BETWEEN '<from>' AND '<to>'`: the versions current at some point in
    /// the half-open range `[from, to)`.
    Between(String, String),
    /// `ALL`: every retained version.
    All,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn create_table_construction() {
        let stmt = Statement::CreateTable {
            table: "events".to_string(),
        };
        assert_eq!(
            stmt,
            Statement::CreateTable {
                table: "events".to_string()
            }
        );
    }

    #[test]
    fn insert_construction() {
        let mut data = Map::new();
        data.insert("name".to_string(), json!("Alice"));
        let stmt = Statement::Insert {
            table: "users".to_string(),
            data: data.clone(),
        };
        if let Statement::Insert { table, data: d } = stmt {
            assert_eq!(table, "users");
            assert_eq!(d, data);
        } else {
            panic!("expected Insert");
        }
    }

    #[test]
    fn select_construction() {
        let stmt = Statement::Select {
            table: "events".to_string(),
            filter: Some(Filter::ById("abc".to_string())),
            temporal: Some(TemporalClause::All),
        };
        if let Statement::Select {
            table,
            filter,
            temporal,
        } = stmt
        {
            assert_eq!(table, "events");
            assert_eq!(filter, Some(Filter::ById("abc".to_string())));
            assert_eq!(temporal, Some(TemporalClause::All));
        } else {
            panic!("expected Select");
        }
    }

    #[test]
    fn temporal_clause_variants() {
        let as_of = TemporalClause::AsOf("2025-01-01T00:00:00.000Z".to_string());
        let between = TemporalClause::Between(
            "2025-01-01T00:00:00.000Z".to_string(),
            "2025-12-31T00:00:00.000Z".to_string(),
        );
        let all = TemporalClause::All;

        assert_ne!(as_of, between);
        assert_ne!(between, all);
        assert_ne!(as_of, all);
    }

    #[test]
    fn clone_and_debug() {
        let stmt = Statement::CreateTable {
            table: "t".to_string(),
        };
        let cloned = stmt.clone();
        assert_eq!(stmt, cloned);
        let debug = format!("{:?}", stmt);
        assert!(debug.contains("CreateTable"));
    }
}
