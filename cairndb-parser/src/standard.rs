use serde_json::{Map, Number, Value};
use sqlparser::ast;
use sqlparser::ast::helpers::stmt_create_table::CreateTableBuilder;
use sqlparser::dialect::SQLiteDialect;
use sqlparser::parser::Parser;

use crate::error::{Error, Result};
use crate::ir::{Filter, Statement, TemporalClause};

pub(crate) fn parse_standard(sql: &str, temporal: Option<TemporalClause>) -> Result<Statement> {
    let dialect = SQLiteDialect {};
    let statements = Parser::parse_sql(&dialect, sql).map_err(|e| Error::Parse(e.to_string()))?;

    let stmt = match <[ast::Statement; 1]>::try_from(statements) {
        Ok([stmt]) => stmt,
        Err(statements) => {
            return Err(Error::Parse(format!(
                "expected exactly one statement, got {}",
                statements.len()
            )));
        }
    };
    match stmt {
        ast::Statement::CreateTable(ct) => {
            reject_temporal(&temporal)?;
            parse_create_table(ct)
        }
        ast::Statement::Query(query) => parse_select(query, temporal),
        ast::Statement::Update {
            table,
            assignments,
            from,
            selection,
            returning,
            or,
        } => {
            reject_temporal(&temporal)?;
            unsupported_if(from.is_some(), "UPDATE ... FROM is not supported")?;
            unsupported_if(returning.is_some(), "RETURNING is not supported")?;
            if let Some(conflict) = or {
                return Err(Error::Unsupported(format!(
                    "UPDATE {conflict} is not supported"
                )));
            }
            parse_update(&table, assignments, selection.as_ref())
        }
        ast::Statement::Delete(delete) => {
            reject_temporal(&temporal)?;
            parse_delete(delete)
        }
        _ => {
            reject_temporal(&temporal)?;
            Err(Error::Unsupported(format!(
                "statement type not yet supported: {}",
                stmt
            )))
        }
    }
}

/// `FOR SYSTEM_TIME` only makes sense on a read.
fn reject_temporal(temporal: &Option<TemporalClause>) -> Result<()> {
    if temporal.is_some() {
        return Err(Error::Parse(
            "FOR SYSTEM_TIME is only valid on SELECT".to_string(),
        ));
    }
    Ok(())
}

fn parse_create_table(ct: ast::CreateTable) -> Result<Statement> {
    if ct.query.is_some() {
        return Err(Error::Unsupported(
            "CREATE TABLE ... AS SELECT is not supported".to_string(),
        ));
    }

    if ct.or_replace {
        return Err(Error::Unsupported(
            "CREATE OR REPLACE TABLE is not supported".to_string(),
        ));
    }

    if ct.temporary {
        return Err(Error::Unsupported(
            "CREATE TEMPORARY TABLE is not supported".to_string(),
        ));
    }

    if ct.external {
        return Err(Error::Unsupported(
            "CREATE EXTERNAL TABLE is not supported".to_string(),
        ));
    }

    if ct.like.is_some() {
        return Err(Error::Unsupported(
            "CREATE TABLE ... LIKE is not supported".to_string(),
        ));
    }

    if ct.clone.is_some() {
        return Err(Error::Unsupported(
            "CREATE TABLE ... CLONE is not supported".to_string(),
        ));
    }

    if !ct.columns.is_empty() {
        return Err(Error::Unsupported(
            "column definitions in CREATE TABLE are not supported (cairndb is schemaless)"
                .to_string(),
        ));
    }

    if !ct.constraints.is_empty() {
        return Err(Error::Unsupported(
            "table constraints in CREATE TABLE are not supported".to_string(),
        ));
    }

    // Table options sqlparser-rs accepts in the SQLite dialect. cairndb owns
    // the physical schema, so none of them can be honoured.
    let named_options = [
        (ct.global.is_some(), "GLOBAL"),
        (ct.transient, "TRANSIENT"),
        (ct.without_rowid, "WITHOUT ROWID"),
        (ct.strict, "STRICT"),
        (ct.engine.is_some(), "ENGINE"),
        (ct.comment.is_some(), "COMMENT"),
        (ct.auto_increment_offset.is_some(), "AUTO_INCREMENT"),
        (ct.default_charset.is_some(), "DEFAULT CHARSET"),
        (ct.collation.is_some(), "COLLATE"),
        (ct.on_commit.is_some(), "ON COMMIT"),
        (ct.on_cluster.is_some(), "ON CLUSTER"),
        (ct.order_by.is_some(), "ORDER BY"),
        (!ct.with_options.is_empty(), "WITH (...)"),
        (!ct.table_properties.is_empty(), "TBLPROPERTIES"),
    ];
    if let Some((_, option)) = named_options.iter().find(|(present, _)| *present) {
        return Err(Error::Unsupported(format!(
            "{option} in CREATE TABLE is not supported"
        )));
    }

    // Everything else: the statement must be exactly what a bare
    // `CREATE TABLE [IF NOT EXISTS] <name>` parses to. Comparing against that
    // rather than checking fields one by one means an option this function
    // has never heard of (including ones a newer sqlparser-rs adds) is
    // rejected instead of silently ignored.
    let bare = CreateTableBuilder::new(ct.name.clone())
        .if_not_exists(ct.if_not_exists)
        .hive_formats(Some(ast::HiveFormat::default()))
        .build();
    if bare != ast::Statement::CreateTable(ct.clone()) {
        return Err(Error::Unsupported(
            "table options in CREATE TABLE are not supported (only CREATE TABLE <name>)"
                .to_string(),
        ));
    }

    let table = table_name(&ct.name)?;

    Ok(Statement::CreateTable { table })
}

fn parse_select(query: Box<ast::Query>, temporal: Option<TemporalClause>) -> Result<Statement> {
    // `Query` and `Select` are destructured without `..` so that a clause a
    // newer sqlparser-rs adds is a compile error here rather than a clause
    // this function silently ignores.
    let ast::Query {
        with,
        body,
        order_by,
        limit,
        limit_by,
        offset,
        fetch,
        locks,
        for_clause,
        settings,
        format_clause,
    } = *query;

    unsupported_if(
        with.is_some(),
        "WITH (common table expressions) is not supported",
    )?;
    unsupported_if(order_by.is_some(), "ORDER BY is not supported")?;
    unsupported_if(limit.is_some(), "LIMIT is not supported")?;
    unsupported_if(!limit_by.is_empty(), "LIMIT BY is not supported")?;
    unsupported_if(offset.is_some(), "OFFSET is not supported")?;
    unsupported_if(fetch.is_some(), "FETCH is not supported")?;
    unsupported_if(!locks.is_empty(), "FOR UPDATE/SHARE is not supported")?;
    unsupported_if(for_clause.is_some(), "FOR XML/JSON is not supported")?;
    unsupported_if(settings.is_some(), "SETTINGS is not supported")?;
    unsupported_if(format_clause.is_some(), "FORMAT is not supported")?;

    let ast::SetExpr::Select(select) = *body else {
        return Err(Error::Unsupported(
            "set operations (UNION/EXCEPT/INTERSECT) are not supported".to_string(),
        ));
    };
    let ast::Select {
        select_token: _,
        distinct,
        top,
        // Only meaningful alongside `top`/`distinct`, both rejected below.
        top_before_distinct: _,
        projection,
        into,
        from,
        lateral_views,
        prewhere,
        selection,
        group_by,
        cluster_by,
        distribute_by,
        sort_by,
        having,
        named_window,
        qualify,
        // Only meaningful alongside `named_window`/`qualify`, both rejected below.
        window_before_qualify: _,
        value_table_mode,
        connect_by,
        flavor,
    } = *select;

    unsupported_if(
        !matches!(flavor, ast::SelectFlavor::Standard),
        "FROM-first SELECT is not supported",
    )?;
    unsupported_if(distinct.is_some(), "DISTINCT is not supported")?;
    unsupported_if(top.is_some(), "TOP is not supported")?;
    unsupported_if(into.is_some(), "SELECT INTO is not supported")?;

    let plain_wildcard = matches!(
        projection.as_slice(),
        [ast::SelectItem::Wildcard(ast::WildcardAdditionalOptions {
            wildcard_token: _,
            opt_ilike: None,
            opt_exclude: None,
            opt_except: None,
            opt_replace: None,
            opt_rename: None,
        })]
    );
    unsupported_if(
        !plain_wildcard,
        "projections are not supported (only SELECT * is supported)",
    )?;

    unsupported_if(!lateral_views.is_empty(), "LATERAL VIEW is not supported")?;
    unsupported_if(prewhere.is_some(), "PREWHERE is not supported")?;

    let table = match from.as_slice() {
        [table] => plain_table(table)?,
        [] => {
            return Err(Error::Unsupported(
                "SELECT without FROM is not supported".to_string(),
            ));
        }
        _ => {
            return Err(Error::Unsupported(
                "joins are not supported (only a single table is supported)".to_string(),
            ));
        }
    };

    let group_by_present = match &group_by {
        ast::GroupByExpr::All(_) => true,
        ast::GroupByExpr::Expressions(exprs, modifiers) => {
            !exprs.is_empty() || !modifiers.is_empty()
        }
    };
    unsupported_if(group_by_present, "GROUP BY is not supported")?;
    unsupported_if(!cluster_by.is_empty(), "CLUSTER BY is not supported")?;
    unsupported_if(!distribute_by.is_empty(), "DISTRIBUTE BY is not supported")?;
    unsupported_if(!sort_by.is_empty(), "SORT BY is not supported")?;
    unsupported_if(having.is_some(), "HAVING is not supported")?;
    unsupported_if(!named_window.is_empty(), "WINDOW is not supported")?;
    unsupported_if(qualify.is_some(), "QUALIFY is not supported")?;
    unsupported_if(
        value_table_mode.is_some(),
        "SELECT AS VALUE/STRUCT is not supported",
    )?;
    unsupported_if(connect_by.is_some(), "CONNECT BY is not supported")?;

    let filter = match &selection {
        None => None,
        Some(expr) => Some(parse_id_filter(expr)?),
    };

    if filter.is_some() && temporal.is_some() {
        return Err(Error::Unsupported(
            "WHERE _id combined with FOR SYSTEM_TIME is not supported".to_string(),
        ));
    }

    Ok(Statement::Select {
        table,
        filter,
        temporal,
    })
}

/// `UPDATE <table> SET <column> = <literal>, ... WHERE _id = '<id>'`.
///
/// The assignments become a JSON Merge Patch (RFC 7396), the same thing
/// `Database::update` takes: columns not mentioned are left alone and
/// `SET x = NULL` removes `x`.
fn parse_update(
    table: &ast::TableWithJoins,
    assignments: Vec<ast::Assignment>,
    selection: Option<&ast::Expr>,
) -> Result<Statement> {
    let table = plain_table(table)?;

    let Some(selection) = selection else {
        return Err(Error::Unsupported(
            "UPDATE requires WHERE _id = '<id>'".to_string(),
        ));
    };
    let filter = parse_id_filter(selection)?;

    let mut data = Map::new();
    for ast::Assignment { target, value } in assignments {
        let ast::AssignmentTarget::ColumnName(name) = target else {
            return Err(Error::Unsupported(
                "tuple assignments in SET are not supported".to_string(),
            ));
        };
        let [part] = name.0.as_slice() else {
            return Err(Error::Unsupported(
                "qualified column names in SET are not supported".to_string(),
            ));
        };
        let column = part
            .as_ident()
            .ok_or_else(|| Error::Parse("expected a column name in SET".to_string()))?
            .value
            .clone();
        if column == "_id" {
            return Err(Error::Unsupported(
                "_id is immutable and cannot be SET".to_string(),
            ));
        }
        let value = literal_to_json(&value).map_err(|e| match e {
            Error::Unsupported(detail) => {
                Error::Unsupported(format!("SET {column} = {value}: {detail}"))
            }
            other => other,
        })?;
        // No silent data loss: a repeated column would overwrite the first value.
        if data.insert(column.clone(), value).is_some() {
            return Err(Error::Parse(format!("duplicate column '{column}'")));
        }
    }

    Ok(Statement::Update {
        table,
        data,
        filter,
    })
}

/// `DELETE FROM <table> WHERE _id = '<id>'`: a soft delete of one document.
fn parse_delete(delete: ast::Delete) -> Result<Statement> {
    // Destructured without `..`, as in `parse_select`.
    let ast::Delete {
        tables,
        from,
        using,
        selection,
        returning,
        order_by,
        limit,
    } = delete;

    unsupported_if(!tables.is_empty(), "multi-table DELETE is not supported")?;
    unsupported_if(using.is_some(), "DELETE ... USING is not supported")?;
    unsupported_if(returning.is_some(), "RETURNING is not supported")?;
    unsupported_if(!order_by.is_empty(), "ORDER BY is not supported")?;
    unsupported_if(limit.is_some(), "LIMIT is not supported")?;

    let ast::FromTable::WithFromKeyword(from) = from else {
        return Err(Error::Unsupported(
            "DELETE without FROM is not supported".to_string(),
        ));
    };
    let [table] = from.as_slice() else {
        return Err(Error::Unsupported(
            "multi-table DELETE is not supported".to_string(),
        ));
    };
    let table = plain_table(table)?;

    let Some(selection) = selection else {
        return Err(Error::Unsupported(
            "DELETE requires WHERE _id = '<id>'".to_string(),
        ));
    };
    let filter = parse_id_filter(&selection)?;

    Ok(Statement::Delete { table, filter })
}

/// Converts a literal SQL expression (as produced by sqlparser-rs) to a JSON
/// value: single-quoted string, integer, float, boolean, NULL, and unary
/// minus on numbers. Anything else (identifiers, arithmetic, functions,
/// subqueries) is `Unsupported`.
fn literal_to_json(expr: &ast::Expr) -> Result<Value> {
    let unsupported = || Error::Unsupported("only literal values are supported".to_string());

    match expr {
        ast::Expr::Value(literal) => match &literal.value {
            ast::Value::SingleQuotedString(s) => Ok(Value::String(s.clone())),
            ast::Value::Number(text, _) => number_to_json(text),
            ast::Value::Boolean(b) => Ok(Value::Bool(*b)),
            ast::Value::Null => Ok(Value::Null),
            _ => Err(unsupported()),
        },
        ast::Expr::UnaryOp {
            op: ast::UnaryOperator::Minus,
            expr: operand,
        } => match operand.as_ref() {
            ast::Expr::Value(literal) => match &literal.value {
                ast::Value::Number(text, _) => number_to_json(&format!("-{text}")),
                _ => Err(unsupported()),
            },
            _ => Err(unsupported()),
        },
        _ => Err(unsupported()),
    }
}

/// Parses numeric literal text: exact `i64`/`u64` when it is an integer that
/// fits, otherwise a finite `f64`.
fn number_to_json(text: &str) -> Result<Value> {
    if let Ok(i) = text.parse::<i64>() {
        return Ok(Value::Number(i.into()));
    }
    if let Ok(u) = text.parse::<u64>() {
        return Ok(Value::Number(u.into()));
    }
    text.parse::<f64>()
        .ok()
        .and_then(Number::from_f64)
        .map(Value::Number)
        .ok_or_else(|| Error::Parse(format!("invalid number literal '{text}'")))
}

/// `Err(Unsupported(message))` if the construct `message` names is present.
fn unsupported_if(present: bool, message: &str) -> Result<()> {
    if present {
        Err(Error::Unsupported(message.to_string()))
    } else {
        Ok(())
    }
}

/// Extracts the table name from a table reference that must be nothing more
/// than a single unqualified name: no join, alias, table function, hint,
/// sampling or other modifier.
///
/// The `Table` variant is matched without `..` for the same reason as in
/// [`parse_select`]: an unknown modifier must not be silently dropped.
fn plain_table(table: &ast::TableWithJoins) -> Result<String> {
    unsupported_if(!table.joins.is_empty(), "joins are not supported")?;

    let ast::TableFactor::Table {
        name,
        alias,
        args,
        with_hints,
        version,
        with_ordinality,
        partitions,
        json_path,
        sample,
        index_hints,
    } = &table.relation
    else {
        return Err(Error::Unsupported(
            "only plain table references are supported in FROM".to_string(),
        ));
    };

    unsupported_if(alias.is_some(), "table aliases are not supported")?;
    unsupported_if(args.is_some(), "table-valued functions are not supported")?;
    unsupported_if(
        !with_hints.is_empty(),
        "table hints (WITH (...)) are not supported",
    )?;
    unsupported_if(version.is_some(), "table version clauses are not supported")?;
    unsupported_if(*with_ordinality, "WITH ORDINALITY is not supported")?;
    unsupported_if(
        !partitions.is_empty(),
        "PARTITION selection is not supported",
    )?;
    unsupported_if(
        json_path.is_some(),
        "JSON paths on tables are not supported",
    )?;
    unsupported_if(sample.is_some(), "TABLESAMPLE is not supported")?;
    unsupported_if(!index_hints.is_empty(), "index hints are not supported")?;

    table_name(name)
}

/// Extracts a single unqualified table name and validates its shape, so an
/// invalid name is a parse error here exactly as it is in the hand-written
/// parsers.
fn table_name(name: &ast::ObjectName) -> Result<String> {
    let [part] = name.0.as_slice() else {
        return Err(Error::Unsupported(
            "qualified table names are not supported".to_string(),
        ));
    };
    let ident = part
        .as_ident()
        .ok_or_else(|| Error::Parse("expected a simple identifier for table name".to_string()))?;
    crate::scanner::validate_table_name(&ident.value)?;
    Ok(ident.value.clone())
}

/// Accepts only `_id = '<string>'`, matching decision #16/#18's minimal
/// WHERE support. Anything else is rejected with a specific message so
/// users know exactly what's missing (v0.2 will add general expressions).
fn parse_id_filter(expr: &ast::Expr) -> Result<Filter> {
    if let ast::Expr::BinaryOp { left, op, right } = expr {
        if matches!(op, ast::BinaryOperator::Eq) {
            if let ast::Expr::Identifier(ident) = left.as_ref() {
                if ident.value == "_id" {
                    if let ast::Expr::Value(v) = right.as_ref() {
                        if let ast::Value::SingleQuotedString(s) = &v.value {
                            return Ok(Filter::ById(s.clone()));
                        }
                    }
                }
            }
        }
    }

    Err(Error::Unsupported(
        "arbitrary WHERE clauses are not supported (only WHERE _id = '<id>')".to_string(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn create_table_basic() {
        let stmt = parse_standard("CREATE TABLE events", None).unwrap();
        assert_eq!(
            stmt,
            Statement::CreateTable {
                table: "events".to_string()
            }
        );
    }

    #[test]
    fn create_table_case_insensitive() {
        let stmt = parse_standard("create table Events", None).unwrap();
        assert_eq!(
            stmt,
            Statement::CreateTable {
                table: "Events".to_string()
            }
        );
    }

    #[test]
    fn create_table_with_columns_rejected() {
        let err = parse_standard("CREATE TABLE events (id TEXT, name TEXT)", None).unwrap_err();
        assert!(matches!(err, Error::Unsupported(_)));
        assert!(err.to_string().contains("column definitions"));
    }

    #[test]
    fn create_table_with_semicolon() {
        let stmt = parse_standard("CREATE TABLE events;", None).unwrap();
        assert_eq!(
            stmt,
            Statement::CreateTable {
                table: "events".to_string()
            }
        );
    }

    #[test]
    fn invalid_sql_returns_parse_error() {
        let err = parse_standard("NOT VALID SQL", None).unwrap_err();
        assert!(matches!(err, Error::Parse(_)));
    }

    #[test]
    fn multiple_statements_rejected() {
        let err = parse_standard("CREATE TABLE a; CREATE TABLE b", None).unwrap_err();
        assert!(matches!(err, Error::Parse(_)));
        assert!(err.to_string().contains("exactly one statement"));
    }

    #[test]
    fn unsupported_statement_type() {
        let err = parse_standard("DROP TABLE events", None).unwrap_err();
        assert!(matches!(err, Error::Unsupported(_)));
    }

    #[test]
    fn create_table_as_select_rejected() {
        let err = parse_standard("CREATE TABLE dst AS SELECT * FROM src", None).unwrap_err();
        assert!(matches!(err, Error::Unsupported(_)));
        assert!(err.to_string().contains("AS SELECT"));
    }

    #[test]
    fn create_temp_table_rejected() {
        let err = parse_standard("CREATE TEMPORARY TABLE t", None).unwrap_err();
        assert!(matches!(err, Error::Unsupported(_)));
        assert!(err.to_string().contains("TEMPORARY"));
    }

    #[test]
    fn create_table_if_not_exists_and_empty_parens_are_plain_creates() {
        for sql in [
            "CREATE TABLE IF NOT EXISTS events",
            "CREATE TABLE events ()",
        ] {
            assert_eq!(
                parse_standard(sql, None).unwrap(),
                Statement::CreateTable {
                    table: "events".to_string()
                },
                "{sql}"
            );
        }
    }

    #[test]
    fn create_table_options_rejected_by_name() {
        for (sql, option) in [
            ("CREATE TABLE t WITHOUT ROWID", "WITHOUT ROWID"),
            ("CREATE TABLE t STRICT", "STRICT"),
            ("CREATE TABLE t COMMENT 'x'", "COMMENT"),
            ("CREATE TABLE t ENGINE=InnoDB", "ENGINE"),
            ("CREATE TABLE t AUTO_INCREMENT=5", "AUTO_INCREMENT"),
            ("CREATE TABLE t DEFAULT CHARSET=utf8", "DEFAULT CHARSET"),
            ("CREATE TABLE t COLLATE=x", "COLLATE"),
            ("CREATE TABLE t ON COMMIT DROP", "ON COMMIT"),
            ("CREATE TABLE t ON CLUSTER c", "ON CLUSTER"),
            ("CREATE TABLE t ORDER BY x", "ORDER BY"),
            ("CREATE TABLE t WITH (a = 1)", "WITH (...)"),
            ("CREATE TABLE t TBLPROPERTIES ('a' = 'b')", "TBLPROPERTIES"),
            ("CREATE TRANSIENT TABLE t", "TRANSIENT"),
        ] {
            let err = parse_standard(sql, None).unwrap_err();
            assert!(matches!(err, Error::Unsupported(_)), "{sql}: {err}");
            assert!(err.to_string().contains(option), "{sql}: {err}");
        }
    }

    #[test]
    fn create_table_options_without_a_named_check_are_still_rejected() {
        for sql in [
            "CREATE TABLE t STORED AS PARQUET",
            "CREATE TABLE t LOCATION 'x'",
            "CREATE TABLE t ROW FORMAT DELIMITED",
        ] {
            let err = parse_standard(sql, None).unwrap_err();
            assert!(matches!(err, Error::Unsupported(_)), "{sql}: {err}");
            assert!(err.to_string().contains("table options"), "{sql}: {err}");
        }
    }

    #[test]
    fn create_table_quoted_identifier() {
        let stmt = parse_standard(r#"CREATE TABLE "events""#, None).unwrap();
        assert_eq!(
            stmt,
            Statement::CreateTable {
                table: "events".to_string()
            }
        );
    }

    #[test]
    fn invalid_table_names_are_parse_errors() {
        for sql in [
            r#"CREATE TABLE "bad name""#,
            r#"SELECT * FROM "bad name""#,
            r#"SELECT * FROM "1abc""#,
        ] {
            let err = parse_standard(sql, None).unwrap_err();
            assert!(matches!(err, Error::Parse(_)), "{sql}: {err}");
            assert!(
                err.to_string().contains("invalid table name"),
                "{sql}: {err}"
            );
        }
    }

    #[test]
    fn create_table_qualified_name_rejected() {
        let err = parse_standard("CREATE TABLE schema1.events", None).unwrap_err();
        assert!(matches!(err, Error::Unsupported(_)));
        assert!(err.to_string().contains("qualified table names"));
    }

    // ------------------------------------------------------------------
    // SELECT
    // ------------------------------------------------------------------

    #[test]
    fn select_star_basic() {
        let stmt = parse_standard("SELECT * FROM events", None).unwrap();
        assert_eq!(
            stmt,
            Statement::Select {
                table: "events".to_string(),
                filter: None,
                temporal: None,
            }
        );
    }

    #[test]
    fn select_with_id_filter() {
        let stmt = parse_standard("SELECT * FROM events WHERE _id = 'abc'", None).unwrap();
        assert_eq!(
            stmt,
            Statement::Select {
                table: "events".to_string(),
                filter: Some(Filter::ById("abc".to_string())),
                temporal: None,
            }
        );
    }

    #[test]
    fn select_with_temporal_clause() {
        let stmt = parse_standard("SELECT * FROM events", Some(TemporalClause::All)).unwrap();
        assert_eq!(
            stmt,
            Statement::Select {
                table: "events".to_string(),
                filter: None,
                temporal: Some(TemporalClause::All),
            }
        );
    }

    #[test]
    fn select_projections_rejected() {
        let err = parse_standard("SELECT a, b FROM events", None).unwrap_err();
        assert!(matches!(err, Error::Unsupported(_)));
        assert!(err.to_string().contains("projections"));
    }

    #[test]
    fn select_arbitrary_where_rejected() {
        let err = parse_standard("SELECT * FROM events WHERE x = 1", None).unwrap_err();
        assert!(matches!(err, Error::Unsupported(_)));
        assert!(err.to_string().contains("arbitrary WHERE"));
    }

    #[test]
    fn select_order_by_rejected() {
        let err = parse_standard("SELECT * FROM events ORDER BY _id", None).unwrap_err();
        assert!(matches!(err, Error::Unsupported(_)));
        assert!(err.to_string().contains("ORDER BY"));
    }

    #[test]
    fn select_joins_rejected() {
        let err = parse_standard(
            "SELECT * FROM events JOIN other ON events._id = other._id",
            None,
        )
        .unwrap_err();
        assert!(matches!(err, Error::Unsupported(_)));
        assert!(err.to_string().contains("joins"));
    }

    #[test]
    fn select_table_alias_rejected() {
        let err = parse_standard("SELECT * FROM events e", None).unwrap_err();
        assert!(matches!(err, Error::Unsupported(_)));
        assert!(err.to_string().contains("aliases"));
    }

    #[test]
    fn select_table_modifiers_rejected() {
        for (sql, construct) in [
            ("SELECT * FROM events(1)", "table-valued functions"),
            ("SELECT * FROM events WITH (NOLOCK)", "table hints"),
            ("SELECT * FROM events TABLESAMPLE (10)", "TABLESAMPLE"),
            ("SELECT * FROM events WITH ORDINALITY", "WITH ORDINALITY"),
        ] {
            let err = parse_standard(sql, None).unwrap_err();
            assert!(matches!(err, Error::Unsupported(_)), "{sql}: {err}");
            assert!(err.to_string().contains(construct), "{sql}: {err}");
        }
    }

    #[test]
    fn select_qualified_table_name_rejected() {
        let err = parse_standard("SELECT * FROM main.events", None).unwrap_err();
        assert!(matches!(err, Error::Unsupported(_)));
        assert!(err.to_string().contains("qualified table names"));
    }

    #[test]
    fn select_derived_table_rejected() {
        let err = parse_standard("SELECT * FROM (SELECT * FROM events) AS e", None).unwrap_err();
        assert!(matches!(err, Error::Unsupported(_)));
        assert!(err.to_string().contains("plain table references"));
    }

    #[test]
    fn select_without_from_rejected() {
        let err = parse_standard("SELECT *", None).unwrap_err();
        assert!(matches!(err, Error::Unsupported(_)));
        assert!(err.to_string().contains("without FROM"), "error was: {err}");
    }

    #[test]
    fn select_comma_join_rejected() {
        let err = parse_standard("SELECT * FROM events, other", None).unwrap_err();
        assert!(matches!(err, Error::Unsupported(_)));
        assert!(err.to_string().contains("joins"));
    }

    #[test]
    fn select_all_is_plain_select() {
        // `ALL` is the default set quantifier; it changes nothing.
        assert_eq!(
            parse_standard("SELECT ALL * FROM events", None).unwrap(),
            parse_standard("SELECT * FROM events", None).unwrap()
        );
    }

    #[test]
    fn select_distinct_rejected() {
        let err = parse_standard("SELECT DISTINCT * FROM events", None).unwrap_err();
        assert!(matches!(err, Error::Unsupported(_)));
        assert!(err.to_string().contains("DISTINCT"));
    }

    #[test]
    fn select_having_and_cte_and_union_rejected() {
        for (sql, construct) in [
            ("SELECT * FROM events HAVING 1 = 1", "HAVING"),
            ("WITH c AS (SELECT * FROM events) SELECT * FROM c", "WITH"),
            (
                "SELECT * FROM events UNION SELECT * FROM other",
                "set operations",
            ),
            ("SELECT * FROM events FOR UPDATE", "FOR UPDATE"),
        ] {
            let err = parse_standard(sql, None).unwrap_err();
            assert!(matches!(err, Error::Unsupported(_)), "{sql}: {err}");
            assert!(err.to_string().contains(construct), "{sql}: {err}");
        }
    }

    #[test]
    fn select_group_by_rejected() {
        let err = parse_standard("SELECT * FROM events GROUP BY _id", None).unwrap_err();
        assert!(matches!(err, Error::Unsupported(_)));
        assert!(err.to_string().contains("GROUP BY"));
    }

    #[test]
    fn select_limit_rejected() {
        let err = parse_standard("SELECT * FROM events LIMIT 1", None).unwrap_err();
        assert!(matches!(err, Error::Unsupported(_)));
        assert!(err.to_string().contains("LIMIT"));
    }

    #[test]
    fn select_offset_rejected() {
        let err = parse_standard("SELECT * FROM events OFFSET 1 ROWS", None).unwrap_err();
        assert!(matches!(err, Error::Unsupported(_)));
        assert!(err.to_string().contains("OFFSET"));
    }

    #[test]
    fn select_fetch_rejected() {
        let err = parse_standard("SELECT * FROM events FETCH FIRST 1 ROWS ONLY", None).unwrap_err();
        assert!(matches!(err, Error::Unsupported(_)));
        assert!(err.to_string().contains("FETCH"));
    }

    #[test]
    fn select_qualify_rejected() {
        let err = parse_standard("SELECT * FROM events QUALIFY 1 = 0", None).unwrap_err();
        assert!(matches!(err, Error::Unsupported(_)));
        assert!(err.to_string().contains("QUALIFY"));
    }

    #[test]
    fn select_sort_by_rejected() {
        let err = parse_standard("SELECT * FROM events SORT BY _id", None).unwrap_err();
        assert!(matches!(err, Error::Unsupported(_)));
        assert!(err.to_string().contains("SORT BY"));
    }

    #[test]
    fn select_cluster_by_rejected() {
        let err = parse_standard("SELECT * FROM events CLUSTER BY _id", None).unwrap_err();
        assert!(matches!(err, Error::Unsupported(_)));
        assert!(err.to_string().contains("CLUSTER BY"));
    }

    #[test]
    fn select_window_rejected() {
        let err = parse_standard("SELECT * FROM events WINDOW w AS (PARTITION BY _id)", None)
            .unwrap_err();
        assert!(matches!(err, Error::Unsupported(_)));
        assert!(err.to_string().contains("WINDOW"));
    }

    #[test]
    fn select_filter_and_temporal_combination_rejected() {
        let err = parse_standard(
            "SELECT * FROM events WHERE _id = 'abc'",
            Some(TemporalClause::All),
        )
        .unwrap_err();
        assert!(matches!(err, Error::Unsupported(_)));
        assert!(err.to_string().contains("FOR SYSTEM_TIME"));
    }

    // ------------------------------------------------------------------
    // UPDATE
    // ------------------------------------------------------------------

    fn update_parts(sql: &str) -> (String, Map<String, Value>, Filter) {
        match parse_standard(sql, None).unwrap() {
            Statement::Update {
                table,
                data,
                filter,
            } => (table, data, filter),
            other => panic!("expected Update, got {other:?}"),
        }
    }

    #[test]
    fn update_single_assignment() {
        let (table, data, filter) =
            update_parts("UPDATE events SET status = 'done' WHERE _id = 'abc'");
        assert_eq!(table, "events");
        assert_eq!(Value::Object(data), json!({"status": "done"}));
        assert_eq!(filter, Filter::ById("abc".to_string()));
    }

    #[test]
    fn update_multiple_assignments_with_mixed_types_keep_order() {
        let (_, data, _) = update_parts(
            "UPDATE t SET a = 1, b = 'x', c = true, d = 1.5, e = -2, f = -0.25, g = FALSE \
             WHERE _id = 'x'",
        );
        let keys: Vec<&String> = data.keys().collect();
        assert_eq!(keys, ["a", "b", "c", "d", "e", "f", "g"]);
        assert_eq!(
            Value::Object(data.clone()),
            json!({"a": 1, "b": "x", "c": true, "d": 1.5, "e": -2, "f": -0.25, "g": false})
        );
        assert!(data["a"].is_i64());
        assert!(data["d"].is_f64());
        assert!(data["e"].is_i64());
    }

    #[test]
    fn update_set_null_reaches_the_patch_as_json_null() {
        let (_, data, _) = update_parts("UPDATE t SET x = NULL WHERE _id = 'x'");
        assert_eq!(data.get("x"), Some(&Value::Null));
    }

    #[test]
    fn update_integer_literals_stay_exact_at_the_range_edges() {
        let (_, data, _) = update_parts(
            "UPDATE t SET lo = -9223372036854775808, hi = 18446744073709551615 WHERE _id = 'x'",
        );
        assert_eq!(data["lo"], json!(i64::MIN));
        assert_eq!(data["hi"], json!(u64::MAX));
    }

    #[test]
    fn update_quoted_column_and_escaped_string() {
        let (_, data, _) =
            update_parts(r#"UPDATE "events" SET "my key" = 'it''s' WHERE _id = 'x'"#);
        assert_eq!(data["my key"], json!("it's"));
    }

    #[test]
    fn update_case_insensitive_keywords_and_semicolon() {
        let (table, data, filter) = update_parts("update t set a = 1 where _id = 'x';");
        assert_eq!(table, "t");
        assert_eq!(data["a"], json!(1));
        assert_eq!(filter, Filter::ById("x".to_string()));
    }

    #[test]
    fn update_unsupported_forms_rejected_by_name() {
        for (sql, construct) in [
            ("UPDATE t SET a = 1", "UPDATE requires WHERE _id"),
            ("UPDATE t SET a = 1 WHERE x = 1", "arbitrary WHERE"),
            ("UPDATE t SET _id = 'z' WHERE _id = 'x'", "_id is immutable"),
            (
                "UPDATE t SET a = b + 1 WHERE _id = 'x'",
                "only literal values",
            ),
            ("UPDATE t SET a = b WHERE _id = 'x'", "only literal values"),
            ("UPDATE t SET a = +1 WHERE _id = 'x'", "only literal values"),
            (
                "UPDATE t SET a = -'x' WHERE _id = 'x'",
                "only literal values",
            ),
            (
                "UPDATE t SET a = lower('X') WHERE _id = 'x'",
                "only literal values",
            ),
            (
                "UPDATE t SET a = 1 WHERE _id = 'x' RETURNING *",
                "RETURNING",
            ),
            (
                "UPDATE t SET a = 1 FROM u WHERE _id = 'x'",
                "UPDATE ... FROM",
            ),
            ("UPDATE OR IGNORE t SET a = 1 WHERE _id = 'x'", "OR IGNORE"),
            (
                "UPDATE t SET (a, b) = (1, 2) WHERE _id = 'x'",
                "tuple assignments",
            ),
            (
                "UPDATE t SET t.a = 1 WHERE _id = 'x'",
                "qualified column names",
            ),
            ("UPDATE t AS x SET a = 1 WHERE _id = 'x'", "aliases"),
            (
                "UPDATE s.t SET a = 1 WHERE _id = 'x'",
                "qualified table names",
            ),
            (
                "UPDATE t JOIN u ON 1 = 1 SET a = 1 WHERE _id = 'x'",
                "joins",
            ),
        ] {
            let err = parse_standard(sql, None).unwrap_err();
            assert!(matches!(err, Error::Unsupported(_)), "{sql}: {err}");
            assert!(err.to_string().contains(construct), "{sql}: {err}");
        }
    }

    #[test]
    fn update_rejected_value_names_the_assignment() {
        let err =
            parse_standard("UPDATE t SET total = price * 2 WHERE _id = 'x'", None).unwrap_err();
        assert!(
            err.to_string().contains("SET total = price * 2"),
            "error was: {err}"
        );
    }

    #[test]
    fn update_duplicate_column_is_a_parse_error() {
        let err = parse_standard("UPDATE t SET a = 1, a = 2 WHERE _id = 'x'", None).unwrap_err();
        assert!(matches!(err, Error::Parse(_)));
        assert!(
            err.to_string().contains("duplicate column 'a'"),
            "error was: {err}"
        );
    }

    #[test]
    fn update_invalid_table_name_is_a_parse_error() {
        let err =
            parse_standard(r#"UPDATE "bad name" SET a = 1 WHERE _id = 'x'"#, None).unwrap_err();
        assert!(matches!(err, Error::Parse(_)));
        assert!(err.to_string().contains("invalid table name"));
    }

    #[test]
    fn update_with_temporal_clause_rejected() {
        let err = parse_standard(
            "UPDATE t SET a = 1 WHERE _id = 'x'",
            Some(TemporalClause::All),
        )
        .unwrap_err();
        assert!(matches!(err, Error::Parse(_)));
        assert!(err.to_string().contains("only valid on SELECT"));
    }

    // ------------------------------------------------------------------
    // DELETE
    // ------------------------------------------------------------------

    #[test]
    fn delete_by_id() {
        for sql in [
            "DELETE FROM events WHERE _id = 'abc'",
            "delete from events where _id = 'abc';",
            r#"DELETE FROM "events" WHERE _id = 'abc'"#,
        ] {
            assert_eq!(
                parse_standard(sql, None).unwrap(),
                Statement::Delete {
                    table: "events".to_string(),
                    filter: Filter::ById("abc".to_string()),
                },
                "{sql}"
            );
        }
    }

    #[test]
    fn delete_unsupported_forms_rejected_by_name() {
        for (sql, construct) in [
            ("DELETE FROM t", "DELETE requires WHERE _id"),
            ("DELETE FROM t WHERE x = 1", "arbitrary WHERE"),
            (
                "DELETE FROM t WHERE _id = 'x' OR _id = 'y'",
                "arbitrary WHERE",
            ),
            ("DELETE FROM t WHERE _id = 'x' AND 1 = 1", "arbitrary WHERE"),
            ("DELETE FROM t USING u WHERE _id = 'x'", "USING"),
            ("DELETE FROM t WHERE _id = 'x' RETURNING *", "RETURNING"),
            ("DELETE FROM t WHERE _id = 'x' ORDER BY a", "ORDER BY"),
            ("DELETE FROM t WHERE _id = 'x' LIMIT 1", "LIMIT"),
            ("DELETE FROM t AS a WHERE _id = 'x'", "aliases"),
            ("DELETE FROM s.t WHERE _id = 'x'", "qualified table names"),
            ("DELETE FROM t, u WHERE _id = 'x'", "multi-table DELETE"),
            ("DELETE t FROM t WHERE _id = 'x'", "multi-table DELETE"),
        ] {
            let err = parse_standard(sql, None).unwrap_err();
            assert!(matches!(err, Error::Unsupported(_)), "{sql}: {err}");
            assert!(err.to_string().contains(construct), "{sql}: {err}");
        }
    }

    #[test]
    fn delete_invalid_table_name_is_a_parse_error() {
        let err = parse_standard(r#"DELETE FROM "bad name" WHERE _id = 'x'"#, None).unwrap_err();
        assert!(matches!(err, Error::Parse(_)));
        assert!(err.to_string().contains("invalid table name"));
    }

    #[test]
    fn delete_with_temporal_clause_rejected() {
        let err =
            parse_standard("DELETE FROM t WHERE _id = 'x'", Some(TemporalClause::All)).unwrap_err();
        assert!(matches!(err, Error::Parse(_)));
        assert!(err.to_string().contains("only valid on SELECT"));
    }

    #[test]
    fn create_table_with_temporal_clause_rejected() {
        let err = parse_standard("CREATE TABLE events", Some(TemporalClause::All)).unwrap_err();
        assert!(matches!(err, Error::Parse(_)));
        assert!(err.to_string().contains("FOR SYSTEM_TIME"));
    }

    #[test]
    fn unsupported_statement_with_temporal_clause_rejected() {
        let err = parse_standard("DROP TABLE events", Some(TemporalClause::All)).unwrap_err();
        assert!(matches!(err, Error::Parse(_)));
        assert!(err.to_string().contains("FOR SYSTEM_TIME"));
    }
}
