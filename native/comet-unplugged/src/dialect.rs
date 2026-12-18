// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! sqlparser's Spark dialect, plus the Spark syntax it does not parse yet:
//!
//! - `VALUES (...), (...) AS t(a, b)` as a statement, which is read as
//!   `SELECT * FROM (VALUES (...), (...)) AS t(a, b)`.
//!
//! [`parse_sql`] also applies the rewrites of [`crate::rewrite`] to what it parses with it.

use std::collections::VecDeque;

use datafusion::common::config::ConfigOptions;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::SessionState;
use datafusion::logical_expr::LogicalPlan;
use datafusion::sql::parser::{DFParserBuilder, Statement as DFStatement};
use datafusion::sql::sqlparser::ast::{Expr, SetExpr, Statement, TableFactor};
use datafusion::sql::sqlparser::dialect::{dialect_from_str, Dialect, SparkSqlDialect};
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::parser::{Parser, ParserError};
use datafusion::sql::sqlparser::tokenizer::Token;

/// [`SparkSqlDialect`], with the statements listed in the module docs.
///
/// Every method that `SparkSqlDialect` overrides is passed on to it, so that this dialect parses
/// everything it does. `parses_what_spark_sql_dialect_parses` checks a sample of them.
#[derive(Debug, Default)]
pub struct CometSparkDialect {
    spark: SparkSqlDialect,
}

impl Dialect for CometSparkDialect {
    fn is_delimited_identifier_start(&self, ch: char) -> bool {
        self.spark.is_delimited_identifier_start(ch)
    }
    fn identifier_quote_style(&self, identifier: &str) -> Option<char> {
        self.spark.identifier_quote_style(identifier)
    }
    fn is_identifier_start(&self, ch: char) -> bool {
        self.spark.is_identifier_start(ch)
    }
    fn is_identifier_part(&self, ch: char) -> bool {
        self.spark.is_identifier_part(ch)
    }
    fn supports_filter_during_aggregation(&self) -> bool {
        self.spark.supports_filter_during_aggregation()
    }
    fn supports_group_by_expr(&self) -> bool {
        self.spark.supports_group_by_expr()
    }
    fn supports_group_by_with_modifier(&self) -> bool {
        self.spark.supports_group_by_with_modifier()
    }
    fn supports_lambda_functions(&self) -> bool {
        self.spark.supports_lambda_functions()
    }
    fn supports_select_wildcard_except(&self) -> bool {
        self.spark.supports_select_wildcard_except()
    }
    fn supports_struct_literal(&self) -> bool {
        self.spark.supports_struct_literal()
    }
    fn supports_nested_comments(&self) -> bool {
        self.spark.supports_nested_comments()
    }
    fn supports_create_table_using(&self) -> bool {
        self.spark.supports_create_table_using()
    }
    fn supports_long_type_as_bigint(&self) -> bool {
        self.spark.supports_long_type_as_bigint()
    }
    fn supports_values_as_table_factor(&self) -> bool {
        self.spark.supports_values_as_table_factor()
    }
    fn require_interval_qualifier(&self) -> bool {
        self.spark.require_interval_qualifier()
    }
    fn supports_bang_not_operator(&self) -> bool {
        self.spark.supports_bang_not_operator()
    }
    fn supports_select_item_multi_column_alias(&self) -> bool {
        self.spark.supports_select_item_multi_column_alias()
    }
    fn supports_cte_without_as(&self) -> bool {
        self.spark.supports_cte_without_as()
    }
    fn supports_map_literal_with_angle_brackets(&self) -> bool {
        self.spark.supports_map_literal_with_angle_brackets()
    }
    fn supports_pipe_operator(&self) -> bool {
        self.spark.supports_pipe_operator()
    }
    fn parse_infix(
        &self,
        parser: &mut Parser,
        expr: &Expr,
        precedence: u8,
    ) -> Option<Result<Expr, ParserError>> {
        self.spark.parse_infix(parser, expr, precedence)
    }

    fn parse_statement(&self, parser: &mut Parser) -> Option<Result<Statement, ParserError>> {
        match &parser.peek_token().token {
            Token::Word(w) if w.keyword == Keyword::VALUES => Some(values_statement(parser)),
            _ => None,
        }
    }
}

/// `VALUES ... [AS] t(a, b)`: the alias names the rows as a table, which a query takes from.
fn values_statement(parser: &mut Parser) -> Result<Statement, ParserError> {
    let values = parser.parse_query()?;
    let Some(alias) = parser.maybe_parse_table_alias()? else {
        return Ok(Statement::Query(values));
    };
    // Built from a parsed template, so that it carries every field the AST has.
    let mut query = Parser::parse_sql(&SparkSqlDialect {}, "SELECT * FROM (VALUES (1)) AS t")?;
    let Some(Statement::Query(mut template)) = query.pop() else {
        unreachable!("the template is one query");
    };
    let SetExpr::Select(select) = template.body.as_mut() else {
        unreachable!("the template is a select");
    };
    let TableFactor::Derived {
        subquery,
        alias: template_alias,
        ..
    } = &mut select.from[0].relation
    else {
        unreachable!("the template selects from a subquery");
    };
    *subquery = values;
    *template_alias = Some(alias);
    Ok(Statement::Query(template))
}

/// The dialect the session's `datafusion.sql_parser.dialect` names, with [`CometSparkDialect`]
/// for Spark.
fn dialect(options: &ConfigOptions) -> Result<Box<dyn Dialect>> {
    let name = options.sql_parser.dialect.to_string();
    if name.eq_ignore_ascii_case("spark") || name.eq_ignore_ascii_case("sparksql") {
        return Ok(Box::new(CometSparkDialect::default()));
    }
    dialect_from_str(&name)
        .ok_or_else(|| DataFusionError::Plan(format!("Unsupported SQL dialect: {name}")))
}

/// Parses `sql` as the session's settings say.
pub fn parse_sql(state: &SessionState, sql: &str) -> Result<VecDeque<DFStatement>> {
    let options = state.config().options();
    let dialect = dialect(options)?;
    let mut statements = DFParserBuilder::new(sql)
        .with_dialect(dialect.as_ref())
        .with_recursion_limit(options.sql_parser.recursion_limit.get())
        .build()?
        .parse_statements()?;
    if dialect.is::<CometSparkDialect>() {
        for statement in statements.iter_mut() {
            if let DFStatement::Statement(s) = statement {
                crate::rewrite::spark_semantics(s);
            }
        }
    }
    Ok(statements)
}

/// Plans the one statement in `sql`, as [`SessionState::create_logical_plan`] does but with
/// [`CometSparkDialect`] for Spark.
pub async fn plan_sql(state: &SessionState, sql: &str) -> Result<LogicalPlan> {
    let mut statements = parse_sql(state, sql)?;
    let statement = match (statements.pop_front(), statements.is_empty()) {
        (Some(s), true) => s,
        (None, _) => {
            return Err(DataFusionError::Plan(
                "No SQL statements were provided in the query string".into(),
            ))
        }
        (Some(_), false) => {
            return Err(DataFusionError::NotImplemented(
                "The context currently only supports a single SQL statement".into(),
            ))
        }
    };
    state.statement_to_plan(statement).await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(sql: &str) -> String {
        Parser::parse_sql(&CometSparkDialect::default(), sql)
            .unwrap()
            .iter()
            .map(|s| s.to_string())
            .collect::<Vec<_>>()
            .join("; ")
    }

    #[test]
    fn reads_values_with_an_alias_as_a_query() {
        assert_eq!(
            parse("VALUES (0, 1), (1, 2) AS t1(c1, c2)"),
            "SELECT * FROM (VALUES (0, 1), (1, 2)) AS t1 (c1, c2)"
        );
        assert_eq!(
            parse("VALUES (0, 1) t(a, b)"),
            "SELECT * FROM (VALUES (0, 1)) t (a, b)"
        );
        assert_eq!(parse("VALUES (0, 1), (1, 2)"), "VALUES (0, 1), (1, 2)");
    }

    #[test]
    fn parses_what_spark_sql_dialect_parses() {
        for sql in [
            "SELECT `a b` FROM t",
            "SELECT 10 DIV 3",
            "SELECT transform(xs, x -> x + 1) FROM t",
            "SELECT * EXCEPT (a) FROM t",
            "SELECT * FROM VALUES (1, 2) AS t(a, b)",
            "SELECT !true",
            "SELECT CAST(1 AS LONG)",
            "SELECT count(*) FILTER (WHERE a > 1) FROM t",
            "SELECT a FROM t GROUP BY a WITH ROLLUP",
            "SELECT 1 /* outer /* nested */ comment */",
        ] {
            let spark = Parser::parse_sql(&SparkSqlDialect {}, sql)
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
            let ours = Parser::parse_sql(&CometSparkDialect::default(), sql)
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert_eq!(ours, spark, "{sql}");
        }
    }
}
