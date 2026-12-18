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

//! Subqueries and lateral joins. A Connect subquery names a plan of the enclosing
//! `WithRelations` by its plan id. A column that a subquery cannot resolve is resolved in the
//! queries around it, innermost first, as an outer reference: PySpark's `Column.outer()` sends
//! nothing of its own.
//!
//! Expressions are planned synchronously and relations asynchronously, so an operator plans the
//! subqueries its expressions use, with its input's schema as the outer scope, before it plans
//! the expressions.

use std::sync::Arc;

use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DFSchema, DFSchemaRef, Spans};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::expr::{Exists, InSubquery};
use datafusion::logical_expr::expr_rewriter::strip_outer_reference;
use datafusion::logical_expr::{lit, Expr, JoinType, LogicalPlan, LogicalPlanBuilder, Subquery};

use super::plan::{required, Planner};
use super::proto::expression::ExprType;
use super::proto::subquery_expression::SubqueryType;
use super::proto::{self, Expression, SubqueryExpression};

/// The plan ids of the subqueries in `e`, outside of the subqueries themselves.
fn subquery_ids(e: &Expression, out: &mut Vec<i64>) {
    let Some(t) = &e.expr_type else {
        return;
    };
    let mut visit = |e: &Expression| subquery_ids(e, out);
    match t {
        ExprType::SubqueryExpression(s) => {
            s.in_subquery_values.iter().for_each(&mut visit);
            out.push(s.plan_id);
        }
        ExprType::UnresolvedFunction(f) => f.arguments.iter().for_each(visit),
        ExprType::CallFunction(f) => f.arguments.iter().for_each(visit),
        ExprType::Alias(a) => a.expr.iter().for_each(|e| visit(e)),
        ExprType::Cast(c) => c.expr.iter().for_each(|e| visit(e)),
        ExprType::SortOrder(o) => o.child.iter().for_each(|e| visit(e)),
        ExprType::UnresolvedExtractValue(x) => {
            x.child.iter().for_each(|e| visit(e));
            x.extraction.iter().for_each(|e| visit(e));
        }
        ExprType::Window(w) => {
            w.window_function.iter().for_each(|e| visit(e));
            w.partition_spec.iter().for_each(&mut visit);
            w.order_spec
                .iter()
                .filter_map(|o| o.child.as_deref())
                .for_each(visit);
        }
        _ => {}
    }
}

impl Planner {
    /// Plans the subqueries that `exprs` use, with `outer` as the scope around them.
    pub(super) async fn prepare_subqueries<'e>(
        &mut self,
        exprs: impl IntoIterator<Item = &'e Expression>,
        outer: &DFSchemaRef,
    ) -> Result<()> {
        let mut ids = vec![];
        for e in exprs {
            subquery_ids(e, &mut ids);
        }
        for id in ids {
            if self.subqueries.contains_key(&id) {
                continue;
            }
            let reference = self.references.get(&id).cloned().ok_or_else(|| {
                DataFusionError::Plan(format!("a subquery refers to plan {id}, which is not sent"))
            })?;
            let plan = self.in_scope(outer, &reference).await?;
            self.subqueries.insert(id, plan);
        }
        Ok(())
    }

    /// Plans `rel` with `outer` as the innermost scope around it.
    async fn in_scope(
        &mut self,
        outer: &DFSchemaRef,
        rel: &proto::Relation,
    ) -> Result<LogicalPlan> {
        self.outer.push(Arc::clone(outer));
        let plan = self.relation(rel).await;
        self.outer.pop();
        plan
    }

    /// A subquery expression, whose plan [`Self::prepare_subqueries`] has planned.
    pub(super) fn subquery(&self, s: &SubqueryExpression, schema: &DFSchema) -> Result<Expr> {
        let plan = self.subqueries.get(&s.plan_id).ok_or_else(|| {
            DataFusionError::Plan(format!("the subquery of plan {} is not planned", s.plan_id))
        })?;
        let subquery = Subquery {
            subquery: Arc::new(plan.clone()),
            outer_ref_columns: plan.all_out_ref_exprs(),
            spans: Spans::new(),
        };
        match SubqueryType::try_from(s.subquery_type) {
            Ok(SubqueryType::Scalar) => Ok(Expr::ScalarSubquery(subquery)),
            Ok(SubqueryType::Exists) => Ok(Expr::Exists(Exists::new(subquery, false))),
            Ok(SubqueryType::In) => {
                let [value] = s.in_subquery_values.as_slice() else {
                    return Err(DataFusionError::NotImplemented(
                        "Spark Connect: an IN subquery of more than one value".into(),
                    ));
                };
                let value = self.expr(value, schema)?;
                Ok(Expr::InSubquery(InSubquery::new(
                    Box::new(value),
                    subquery,
                    false,
                )))
            }
            _ => Err(DataFusionError::NotImplemented(
                "Spark Connect: table argument subqueries".into(),
            )),
        }
    }

    /// `left.lateralJoin(right, condition, how)`: `right` is planned with `left` as its outer
    /// scope. DataFusion's `decorrelate_lateral_join` decorrelates filters on outer columns but
    /// not projections of them, as in `spark.range(1).select(col("a").outer() + 1)`, so the
    /// projections at the top of `right` that use outer columns are done after the join instead,
    /// where the outer columns are those of `left`.
    pub(super) async fn lateral_join(&mut self, j: &proto::LateralJoin) -> Result<LogicalPlan> {
        use proto::join::JoinType as J;
        let left = self
            .relation(required(&j.left, "lateral join left")?)
            .await?;
        let outer = Arc::clone(left.schema());
        let mut right = self
            .in_scope(&outer, required(&j.right, "lateral join right")?)
            .await?;
        let join_type = match J::try_from(j.join_type) {
            Ok(J::Inner | J::Unspecified | J::Cross) => JoinType::Inner,
            Ok(J::LeftOuter) => JoinType::Left,
            _ => {
                return Err(DataFusionError::NotImplemented(
                    "Spark Connect: a lateral join other than inner, cross or left outer".into(),
                ))
            }
        };
        let mut lifted = vec![];
        while has_outer_references(&right)? {
            let LogicalPlan::Projection(p) = right else {
                break;
            };
            lifted.push(p.expr);
            right = Arc::unwrap_or_clone(p.input);
        }
        let right = if has_outer_references(&right)? {
            LogicalPlan::Subquery(Subquery {
                outer_ref_columns: right.all_out_ref_exprs(),
                subquery: Arc::new(right),
                spans: Spans::new(),
            })
        } else {
            right
        };
        // DataFusion's planner wants a condition on a left join.
        let mut plan = LogicalPlanBuilder::from(left)
            .join_on(right, join_type, [lit(true)])?
            .build()?;
        let left_columns: Vec<Expr> = outer.columns().into_iter().map(Expr::Column).collect();
        for exprs in lifted.into_iter().rev() {
            let exprs = exprs
                .into_iter()
                .map(strip_outer_reference)
                .chain(left_columns.iter().cloned());
            plan = LogicalPlanBuilder::from(plan).project(exprs)?.build()?;
        }
        // Left columns first, as Spark has them.
        let right_columns: Vec<Expr> = plan
            .schema()
            .columns()
            .into_iter()
            .filter(|c| !outer.has_column(c))
            .map(Expr::Column)
            .collect();
        plan = LogicalPlanBuilder::from(plan)
            .project(left_columns.into_iter().chain(right_columns))?
            .build()?;
        let Some(condition) = &j.join_condition else {
            return Ok(plan);
        };
        if join_type == JoinType::Left {
            return Err(DataFusionError::NotImplemented(
                "Spark Connect: a left lateral join with a condition".into(),
            ));
        }
        let schema = Arc::clone(plan.schema());
        self.prepare_subqueries([condition], &schema).await?;
        let condition = self.expr(condition, &schema)?;
        LogicalPlanBuilder::from(plan).filter(condition)?.build()
    }
}

fn has_outer_references(plan: &LogicalPlan) -> Result<bool> {
    let mut found = false;
    plan.apply_with_subqueries(|p| {
        found = p.contains_outer_reference();
        Ok(if found {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    Ok(found)
}
