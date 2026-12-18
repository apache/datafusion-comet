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

//! Evaluate invariant aggregate arguments before Expand. Keep one batch per
//! grouping set so the partial aggregate can still emit between sets under
//! memory pressure. Changing those boundaries can overflow a checked sum.

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::{
    physical_expr::{
        aggregate::{AggregateExprBuilder, AggregateFunctionExpr},
        expressions::{CastExpr, Column, Literal},
        PhysicalExpr,
    },
    physical_plan::{projection::ProjectionExec, ExecutionPlan},
};
use datafusion_comet_operators::ExpandExec;

use crate::execution::spark_plan::SparkPlan;

type Expr = Arc<dyn PhysicalExpr>;

fn column(schema: &SchemaRef, i: usize) -> Expr {
    Arc::new(Column::new(schema.field(i).name(), i))
}

/// Rebind an argument to the input of Expand. A masked key, grouping ID,
/// or other expression that differs across projections cannot move.
fn before_expand(arg: &Expr, expand: &ExpandExec, input: &SchemaRef) -> Option<Expr> {
    if let Some(c) = arg.downcast_ref::<Column>() {
        let i = c.index();
        let branches = expand.projections();
        let first = &branches[0][i];
        let source = first.downcast_ref::<Column>()?;
        if input.field(source.index()).data_type() != expand.schema().field(i).data_type()
            || !branches.iter().all(|p| p[i].eq(first))
        {
            return None;
        }
        return Some(Arc::clone(first));
    }
    if arg.is::<Literal>() {
        return Some(Arc::clone(arg));
    }
    // Spark checks determinism before serialization. Also reject volatile functions
    // introduced by the physical planner and leaves we cannot bind to the input.
    let children = arg.children();
    if arg.is_volatile_node() || children.is_empty() {
        return None;
    }
    let children = children
        .into_iter()
        .map(|e| before_expand(e, expand, input))
        .collect::<Option<Vec<_>>>()?;
    Arc::clone(arg).with_new_children(children).ok()
}

pub(super) fn share_arguments(
    child: &mut Arc<SparkPlan>,
    aggregates: &mut Vec<Arc<AggregateFunctionExpr>>,
) -> Option<Arc<dyn ExecutionPlan>> {
    let expand = child.native_plan.downcast_ref::<ExpandExec>()?;
    let rewritten = project_arguments(expand, aggregates)?;
    // Attribute the argument evaluation time to the aggregate as before.
    let projection = Arc::clone(rewritten.children()[0]);
    Arc::make_mut(child).native_plan = Arc::new(rewritten);
    Some(projection)
}

fn project_arguments(
    expand: &ExpandExec,
    aggregates: &mut Vec<Arc<AggregateFunctionExpr>>,
) -> Option<ExpandExec> {
    let branches = expand.projections();
    if branches.len() < 2
        || branches
            .iter()
            .flatten()
            .any(|e| !e.is::<Column>() && !e.is::<Literal>())
    {
        return None;
    }
    let input = Arc::clone(expand.children()[0]);
    let schema = input.schema();
    let mut computed = Vec::<Expr>::new();
    let mut arguments = Vec::with_capacity(aggregates.len());
    for agg in aggregates.iter() {
        if agg.is_distinct() || !agg.order_bys().is_empty() {
            return None;
        }
        let start = computed.len();
        let mut args = agg.expressions();
        for arg in &mut args {
            if arg.is::<Column>() || arg.is::<Literal>() {
                continue;
            }
            // Keep planner-added identity casts on the aggregate. They reuse the input.
            if let Some(cast) = arg.downcast_ref::<CastExpr>() {
                let input = cast.expr();
                if (input.is::<Column>() || input.is::<Literal>())
                    && input.data_type(&expand.schema()).ok()? == *cast.cast_type()
                {
                    continue;
                }
            }
            // Only the result array stays live across grouping sets. Its inputs can
            // be variable-width, for example a string comparison in a numeric CASE.
            let data_type = arg.data_type(&expand.schema()).ok()?;
            if !data_type.is_numeric() && data_type != DataType::Boolean {
                return None;
            }
            let expr = before_expand(arg, expand, &schema)?;
            let slot = branches[0].len() + computed.len();
            computed.push(expr);
            *arg = Arc::new(Column::new(&format!("col_{slot}"), slot));
        }
        arguments.push((computed.len() != start).then_some(args));
    }
    if computed.is_empty() {
        return None;
    }

    let width = schema.fields().len();
    let passthrough = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| (column(&schema, i), f.name().clone()));
    let extra = computed
        .into_iter()
        .enumerate()
        .map(|(i, e)| (e, format!("grouping_arg_{i}")));
    let projection = ProjectionExec::try_new(passthrough.chain(extra), input).ok()?;
    let projected = projection.schema();
    // The original columns keep their types and positions. Every branch appends
    // the same columns, so there are no new types to reconcile across branches.
    let mut fields = expand.schema().fields().to_vec();
    let mut extra = Vec::with_capacity(projected.fields().len() - width);
    for i in width..projected.fields().len() {
        let name = format!("col_{}", fields.len());
        fields.push(Arc::new(Field::new(
            name,
            projected.field(i).data_type().clone(),
            true,
        )));
        extra.push(column(&projected, i));
    }
    let output = Arc::new(Schema::new(fields));
    let projections = branches
        .iter()
        .map(|branch| branch.iter().chain(&extra).cloned().collect())
        .collect();
    let rewritten = aggregates
        .iter()
        .zip(arguments)
        .map(|(agg, args)| {
            let Some(args) = args else {
                return Ok(Arc::clone(agg));
            };
            AggregateExprBuilder::new(Arc::new(agg.fun().clone()), args)
                .schema(Arc::clone(&output))
                .alias(agg.name())
                .with_ignore_nulls(agg.ignore_nulls())
                .build()
                .map(Arc::new)
        })
        .collect::<Result<Vec<_>, _>>()
        .ok()?;
    *aggregates = rewritten;
    Some(ExpandExec::new(projections, Arc::new(projection), output))
}
