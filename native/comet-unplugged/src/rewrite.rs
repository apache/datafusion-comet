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

//! Rewrites of parsed Spark SQL that give it Spark's meaning where DataFusion plans the same
//! syntax differently:
//!
//! - An integer literal is an `INT` when it fits one, as in Spark, not a `BIGINT`. A literal
//!   with Spark's `L` suffix stays a `BIGINT`. Literals that DataFusion needs as plain numbers
//!   are left alone: `LIMIT`, `OFFSET`, positions in `GROUP BY` and `ORDER BY`, window frame
//!   offsets, interval values, and the arguments of DataFusion's `range` and `generate_series`.
//! - A select item without an alias gets the name Spark gives it, such as `(a + 1)` and
//!   `upper(s)`, where DataFusion would name it `a + Int64(1)` and `upper(t.s)`.
//! - The fields of `struct(a, 1)` are named `a` and `col2`, as in Spark, not `c0` and `c1`.
//! - Spark's `map(k1, v1, k2, v2)` becomes DataFusion's `map(make_array(k1, k2),
//!   make_array(v1, v2))`.

use std::collections::HashSet;
use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::{
    Array, ArrayElemTypeDef, BinaryOperator, CastKind, DataType, Expr, Function, FunctionArg,
    FunctionArgExpr, FunctionArguments, GroupByExpr, Ident, LimitClause, ObjectName, OrderByKind,
    Query, Select, SelectItem, Statement, TableFactor, UnaryOperator, Value, VisitMut, VisitorMut,
    WindowFrameBound, WindowType,
};

/// Applies the rewrites in the module docs to `statement`.
pub fn spark_semantics(statement: &mut Statement) {
    let _ = statement.visit(&mut SparkRewriter::default());
}

#[derive(Default)]
struct SparkRewriter {
    /// Number literals to leave as they are, by address. The tree is not moved while it is
    /// visited, and a parent is visited before its children.
    keep: HashSet<*const Expr>,
}

impl SparkRewriter {
    fn keep_number(&mut self, e: &Expr) {
        if matches!(e, Expr::Value(_)) {
            self.keep.insert(e as *const Expr);
        }
    }
}

impl VisitorMut for SparkRewriter {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
        if let Some(order_by) = &query.order_by {
            if let OrderByKind::Expressions(exprs) = &order_by.kind {
                for o in exprs {
                    self.keep_number(&o.expr);
                }
            }
        }
        match &query.limit_clause {
            Some(LimitClause::LimitOffset { limit, offset, .. }) => {
                if let Some(limit) = limit {
                    self.keep_number(limit);
                }
                if let Some(offset) = offset {
                    self.keep_number(&offset.value);
                }
            }
            Some(LimitClause::OffsetCommaLimit { offset, limit }) => {
                self.keep_number(offset);
                self.keep_number(limit);
            }
            None => {}
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<()> {
        if let GroupByExpr::Expressions(exprs, _) = &select.group_by {
            for e in exprs {
                self.keep_number(e);
            }
        }
        for item in select.projection.iter_mut() {
            if let SelectItem::UnnamedExpr(e) = item {
                if !matches!(e, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
                    let alias = Ident::with_quote('`', spark_name(e));
                    let expr = std::mem::replace(e, Expr::value(Value::Null));
                    *item = SelectItem::ExprWithAlias { expr, alias };
                }
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<()> {
        if let TableFactor::Table {
            name,
            args: Some(args),
            ..
        } = factor
        {
            let function = name.to_string().to_ascii_lowercase();
            if function == "range" || function == "generate_series" {
                for arg in &args.args {
                    if let FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) = arg {
                        self.keep_number(e);
                    }
                }
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        match expr {
            Expr::Interval(i) => self.keep_number(&i.value),
            Expr::Function(f) => {
                if let Some(WindowType::WindowSpec(spec)) = &f.over {
                    if let Some(frame) = &spec.window_frame {
                        for bound in [Some(&frame.start_bound), frame.end_bound.as_ref()]
                            .into_iter()
                            .flatten()
                        {
                            if let WindowFrameBound::Preceding(Some(e))
                            | WindowFrameBound::Following(Some(e)) = bound
                            {
                                self.keep_number(e);
                            }
                        }
                    }
                }
            }
            Expr::Struct { values, fields } if fields.is_empty() => {
                for (i, value) in values.iter_mut().enumerate() {
                    let name = match value {
                        Expr::Named { .. } => continue,
                        Expr::Identifier(id) => id.value.clone(),
                        Expr::CompoundIdentifier(ids) => {
                            ids.last().map(|i| i.value.clone()).unwrap_or_default()
                        }
                        _ => format!("col{}", i + 1),
                    };
                    let inner = Box::new(std::mem::replace(value, Expr::value(Value::Null)));
                    *value = Expr::Named {
                        expr: inner,
                        name: Ident::with_quote('`', name),
                    };
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        if self.keep.contains(&(expr as *const Expr)) {
            return ControlFlow::Continue(());
        }
        if let Expr::Function(f) = expr {
            spark_map(f);
        }
        if let Expr::Value(v) = expr {
            if let Value::Number(n, false) = &v.value {
                if n.parse::<i32>().is_ok() {
                    let literal = std::mem::replace(expr, Expr::value(Value::Null));
                    *expr = Expr::Cast {
                        kind: CastKind::Cast,
                        expr: Box::new(literal),
                        data_type: DataType::Int(None),
                        format: None,
                    };
                }
            }
        }
        ControlFlow::Continue(())
    }
}

/// Spark's `map(k1, v1, k2, v2, ...)` as DataFusion's `map(array(k1, k2), array(v1, v2))`.
fn spark_map(f: &mut Function) {
    let is_map = matches!(f.name.0.as_slice(), [part]
        if part.as_ident().is_some_and(|i| i.value.eq_ignore_ascii_case("map")));
    let template = f.clone();
    let FunctionArguments::List(list) = &mut f.args else {
        return;
    };
    if !is_map || !list.args.len().is_multiple_of(2) {
        return;
    }
    if list.args.is_empty() {
        // An empty map is a `map<string,string>`.
        let empty = Expr::Cast {
            kind: CastKind::Cast,
            expr: Box::new(Expr::Array(Array {
                elem: vec![],
                named: false,
            })),
            data_type: DataType::Array(ArrayElemTypeDef::AngleBracket(Box::new(DataType::String(
                None,
            )))),
            format: None,
        };
        let empty = FunctionArg::Unnamed(FunctionArgExpr::Expr(empty));
        list.args = vec![empty.clone(), empty];
        return;
    }
    let array = |args: Vec<FunctionArg>| {
        let mut array = template.clone();
        array.name = ObjectName::from(vec![Ident::new("make_array")]);
        if let FunctionArguments::List(l) = &mut array.args {
            l.args = args;
        }
        FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Function(array)))
    };
    let keys = list.args.iter().step_by(2).cloned().collect();
    let values = list.args.iter().skip(1).step_by(2).cloned().collect();
    list.args = vec![array(keys), array(values)];
}

/// The name Spark gives the column of an unaliased select item.
fn spark_name(e: &Expr) -> String {
    match e {
        Expr::Value(v) => match &v.value {
            Value::Number(n, _) => n.clone(),
            Value::SingleQuotedString(s) | Value::DoubleQuotedString(s) => s.clone(),
            Value::Boolean(b) => b.to_string(),
            Value::Null => "NULL".into(),
            other => other.to_string(),
        },
        Expr::Identifier(id) => id.value.clone(),
        Expr::CompoundIdentifier(ids) => ids.last().map(|i| i.value.clone()).unwrap_or_default(),
        Expr::Nested(e) => spark_name(e),
        Expr::Subquery(_) => "scalarsubquery()".into(),
        Expr::Exists { negated: false, .. } => "exists()".into(),
        Expr::Exists { negated: true, .. } => "(NOT exists())".into(),
        Expr::InSubquery { expr, negated, .. } => format!(
            "({}{} IN (listquery()))",
            if *negated { "NOT " } else { "" },
            spark_name(expr)
        ),
        Expr::BinaryOp { left, op, right } => {
            let (l, r) = (spark_name(left), spark_name(right));
            match op {
                BinaryOperator::StringConcat => format!("concat({l}, {r})"),
                BinaryOperator::NotEq => format!("(NOT ({l} = {r}))"),
                BinaryOperator::Spaceship => format!("({l} <=> {r})"),
                op => format!("({l} {op} {r})"),
            }
        }
        Expr::UnaryOp { op, expr } => match op {
            UnaryOperator::Minus => format!("(- {})", spark_name(expr)),
            UnaryOperator::Not => format!("(NOT {})", spark_name(expr)),
            UnaryOperator::Plus => format!("(+ {})", spark_name(expr)),
            op => format!("({op} {})", spark_name(expr)),
        },
        Expr::IsNull(e) => format!("({} IS NULL)", spark_name(e)),
        Expr::IsNotNull(e) => format!("({} IS NOT NULL)", spark_name(e)),
        Expr::Cast {
            kind: CastKind::Cast | CastKind::DoubleColon,
            expr,
            data_type,
            ..
        } => format!(
            "CAST({} AS {})",
            spark_name(expr),
            data_type.to_string().to_ascii_uppercase()
        ),
        Expr::Function(f) if f.over.is_none() && f.filter.is_none() => {
            let name = f.name.to_string().to_ascii_lowercase();
            let FunctionArguments::List(list) = &f.args else {
                return format!("{name}()");
            };
            let args: Vec<String> = list
                .args
                .iter()
                .map(|a| match a {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => spark_name(e),
                    FunctionArg::Unnamed(FunctionArgExpr::Wildcard) if name == "count" => {
                        "1".into()
                    }
                    other => other.to_string(),
                })
                .collect();
            let distinct = if list.duplicate_treatment.is_some() {
                "DISTINCT "
            } else {
                ""
            };
            format!("{name}({distinct}{})", args.join(", "))
        }
        other => other.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use datafusion::sql::sqlparser::dialect::SparkSqlDialect;
    use datafusion::sql::sqlparser::parser::Parser;

    use super::*;

    fn rewrite(sql: &str) -> String {
        let mut statement = Parser::parse_sql(&SparkSqlDialect {}, sql)
            .unwrap()
            .remove(0);
        spark_semantics(&mut statement);
        statement.to_string()
    }

    #[test]
    fn types_integer_literals_as_int() {
        assert_eq!(
            rewrite("SELECT a FROM t WHERE b = 1 AND c = 3000000000 AND d = 2L"),
            "SELECT a FROM t WHERE b = CAST(1 AS INT) AND c = 3000000000 AND d = 2L"
        );
        assert_eq!(
            rewrite("SELECT a, count(*) FROM t GROUP BY 1 ORDER BY 2 LIMIT 5 OFFSET 1"),
            "SELECT a, count(*) AS `count(1)` FROM t GROUP BY 1 ORDER BY 2 LIMIT 5 OFFSET 1"
        );
        assert_eq!(rewrite("SELECT * FROM range(3)"), "SELECT * FROM range(3)");
        assert_eq!(
            rewrite("SELECT map('a', 1L, 'b', 2L) AS m"),
            "SELECT map(make_array('a', 'b'), make_array(1L, 2L)) AS m"
        );
    }

    #[test]
    fn names_select_items_as_spark_does() {
        assert_eq!(
            rewrite("SELECT a, t.b, a + 1, upper(s), -a, CAST(a AS STRING) FROM t"),
            "SELECT a, t.b, a + CAST(1 AS INT) AS `(a + 1)`, upper(s) AS `upper(s)`, -a AS `(- a)`, \
             CAST(a AS STRING) AS `CAST(a AS STRING)` FROM t"
        );
        assert_eq!(
            rewrite("SELECT struct(a, 1) AS s FROM t"),
            "SELECT STRUCT(a AS `a`, CAST(1 AS INT) AS `col2`) AS s FROM t"
        );
    }
}
