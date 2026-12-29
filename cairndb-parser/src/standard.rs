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
            if temporal.is_some() {
                return Err(Error::Parse(
                    "FOR SYSTEM_TIME is only valid on SELECT".to_string(),
                ));
            }
            parse_create_table(ct)
        }
        ast::Statement::Query(query) => parse_select(query, temporal),
        _ => {
            if temporal.is_some() {
                return Err(Error::Parse(
                    "FOR SYSTEM_TIME is only valid on SELECT".to_string(),
                ));
            }
            Err(Error::Unsupported(format!(
                "statement type not yet supported: {}",
                stmt
            )))
        }
    }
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
