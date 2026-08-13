// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Extraction of `/*+ ... */` query hints.
//!
//! sqlparser parses optimizer-hint comments that directly follow the `SELECT`
//! keyword under the PostgreSQL dialect (pg_hint_plan syntax), but DataFusion
//! discards them during planning. We read them from the AST between parsing
//! and planning to support Restate-specific per-query switches.

use datafusion::sql::parser::Statement as DFStatement;
use datafusion::sql::sqlparser::ast::{SetExpr, Statement as SQLStatement};

/// Returns the trimmed texts of the optimizer hints attached to a statement's
/// outermost `SELECT`: `EXPLAIN` is unwrapped, and for set operations
/// (`UNION` etc.) the leftmost branch is inspected, matching where a hint
/// written right after the first `SELECT` keyword ends up in the AST.
pub(crate) fn statement_hints(statement: &DFStatement) -> Vec<String> {
    let mut out = Vec::new();
    collect_df(statement, &mut out);
    out
}

/// True if the hint text is the `enable pushdown` hint (case-insensitive,
/// whitespace-normalized).
pub(crate) fn is_enable_pushdown_hint(hint: &str) -> bool {
    let mut words = hint.split_whitespace();
    matches!(
        (words.next(), words.next(), words.next()),
        (Some(first), Some(second), None)
            if first.eq_ignore_ascii_case("enable") && second.eq_ignore_ascii_case("pushdown")
    )
}

fn collect_df(statement: &DFStatement, out: &mut Vec<String>) {
    match statement {
        DFStatement::Statement(stmt) => collect_sql(stmt, out),
        DFStatement::Explain(explain) => collect_df(&explain.statement, out),
        _ => {}
    }
}

fn collect_sql(statement: &SQLStatement, out: &mut Vec<String>) {
    match statement {
        SQLStatement::Query(query) => collect_set_expr(&query.body, out),
        SQLStatement::Explain { statement, .. } => collect_sql(statement, out),
        _ => {}
    }
}

fn collect_set_expr(body: &SetExpr, out: &mut Vec<String>) {
    match body {
        SetExpr::Select(select) => out.extend(
            select
                .optimizer_hints
                .iter()
                .map(|hint| hint.text.trim().to_owned()),
        ),
        SetExpr::Query(query) => collect_set_expr(&query.body, out),
        SetExpr::SetOperation { left, .. } => collect_set_expr(left, out),
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use datafusion::sql::parser::DFParser;
    use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;

    use super::*;

    fn hints_of(sql: &str) -> Vec<String> {
        let statements =
            DFParser::parse_sql_with_dialect(sql, &PostgreSqlDialect {}).expect("sql must parse");
        statement_hints(statements.front().expect("one statement"))
    }

    #[test]
    fn extracts_hints_from_selects() {
        assert_eq!(
            hints_of("SELECT /*+ enable pushdown */ a FROM t"),
            vec!["enable pushdown"]
        );
        assert_eq!(
            hints_of("EXPLAIN SELECT /*+ enable pushdown */ a FROM t"),
            vec!["enable pushdown"]
        );
        assert_eq!(
            hints_of("SELECT /*+ enable pushdown */ a FROM t UNION ALL SELECT a FROM u"),
            vec!["enable pushdown"]
        );
        assert_eq!(
            hints_of("WITH c AS (SELECT 1) SELECT /*+ custom(hint) */ a FROM t"),
            vec!["custom(hint)"]
        );
        assert!(hints_of("SELECT a FROM t").is_empty());
        // hint before the SELECT keyword is a plain comment, not a hint
        assert!(hints_of("/*+ enable pushdown */ SELECT a FROM t").is_empty());
    }

    #[test]
    fn recognizes_enable_pushdown() {
        assert!(is_enable_pushdown_hint("enable pushdown"));
        assert!(is_enable_pushdown_hint("Enable  PUSHDOWN"));
        assert!(!is_enable_pushdown_hint("enable pushdown now"));
        assert!(!is_enable_pushdown_hint("disable pushdown"));
        assert!(!is_enable_pushdown_hint(""));
    }
}
