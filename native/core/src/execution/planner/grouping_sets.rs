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
//! projection so the partial aggregate checks its reservation at the same
//! points. Moving the masks into the aggregate can split a checked sum at a
//! different row and overflow a partial that used to fit.

use std::sync::Arc;

use arrow::datatypes::{DataType, SchemaRef};
use datafusion::{
    physical_expr::{
        aggregate::{AggregateExprBuilder, AggregateFunctionExpr},
        expressions::{Column, Literal},
        PhysicalExpr,
    },
    physical_plan::{projection::ProjectionExec, ExecutionPlan},
};
use datafusion_comet_operators::ExpandExec;
use datafusion_comet_proto::spark_expression::{agg_expr::ExprStruct, AggExpr};
use datafusion_comet_spark_expr::{jvm_udf::JvmScalarUdfExpr, ShuffleExpr};

use crate::execution::spark_plan::SparkPlan;

type Expr = Arc<dyn PhysicalExpr>;

fn column(schema: &SchemaRef, i: usize) -> Expr {
    Arc::new(Column::new(schema.field(i).name(), i))
}

/// Rebind an argument to the input of Expand. A masked key, grouping ID,
/// or other expression that differs across projections cannot move.
fn before_expand(arg: &Expr, expand: &ExpandExec, input: &SchemaRef) -> Option<Expr> {
    let data_type = arg.data_type(&expand.schema()).ok()?;
    if !data_type.is_numeric() && data_type != DataType::Boolean {
        return None;
    }
    if let Some(c) = arg.downcast_ref::<Column>() {
        let i = c.index();
        let branches = expand.projections();
        let first = &branches[0][i];
        let source = first.downcast_ref::<Column>()?;
        if input.field(source.index()).data_type() != &data_type
            || !branches.iter().all(|p| p[i].eq(first))
        {
            return None;
        }
        return Some(Arc::clone(first));
    }
    if arg.is::<Literal>() {
        return Some(Arc::clone(arg));
    }
    // Some Comet expressions have state even when DataFusion reports them as immutable.
    if arg.is_volatile_node()
        || arg.snapshot_generation() != 0
        || arg.is::<JvmScalarUdfExpr>()
        || arg.is::<ShuffleExpr>()
        || arg.children().is_empty()
    {
        return None;
    }
    let children = arg
        .children()
        .into_iter()
        .map(|e| before_expand(e, expand, input))
        .collect::<Option<Vec<_>>>()?;
    Arc::clone(arg).with_new_children(children).ok()
}

pub(super) fn share_arguments(
    child: &mut Arc<SparkPlan>,
    proto: &[AggExpr],
    aggregates: &mut Vec<Arc<AggregateFunctionExpr>>,
) -> Option<Arc<dyn ExecutionPlan>> {
    if !proto.iter().all(|a| {
        a.filter.is_none()
            && matches!(
                a.expr_struct.as_ref(),
                Some(
                    ExprStruct::Count(_)
                        | ExprStruct::Sum(_)
                        | ExprStruct::Avg(_)
                        | ExprStruct::Min(_)
                        | ExprStruct::Max(_)
                )
            )
    }) {
        return None;
    }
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
        let mut args = agg.expressions();
        for arg in &mut args {
            if arg.is::<Column>() || arg.is::<Literal>() {
                continue;
            }
            let expr = before_expand(arg, expand, &schema)?;
            let slot = branches[0].len() + computed.len();
            computed.push(expr);
            *arg = Arc::new(Column::new(&format!("col_{slot}"), slot));
        }
        arguments.push(args);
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
    let mut projections = branches.to_vec();
    for branch in &mut projections {
        branch.extend((width..projected.fields().len()).map(|i| column(&projected, i)));
    }
    let output = ExpandExec::build_schema(&projections, &projected).ok()?;
    let rewritten = aggregates
        .iter()
        .zip(arguments)
        .map(|(agg, args)| {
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

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{ArrayRef, Int32Array, RecordBatch};
    use datafusion::{
        common::ScalarValue, datasource::memory::MemorySourceConfig, execution::TaskContext,
        functions_aggregate::count::count_udaf, logical_expr::Operator,
        physical_expr::expressions::BinaryExpr, physical_plan::collect,
    };

    #[tokio::test]
    async fn shares_only_unchanged_arguments_and_keeps_separate_batches() {
        let batch = RecordBatch::try_from_iter([
            ("key", Arc::new(Int32Array::from(vec![4])) as ArrayRef),
            ("value", Arc::new(Int32Array::from(vec![7]))),
        ])
        .unwrap();
        let schema = batch.schema();
        let input =
            MemorySourceConfig::try_new_exec(&[vec![batch]], Arc::clone(&schema), None).unwrap();
        // Expand reorders the input. Only the second output is masked.
        let branches = vec![
            vec![column(&schema, 1), column(&schema, 0)],
            vec![
                column(&schema, 1),
                Arc::new(Literal::new(ScalarValue::Int32(None))),
            ],
        ];
        let output = ExpandExec::build_schema(&branches, &schema).unwrap();
        let expand = ExpandExec::new(branches, input, Arc::clone(&output));
        let count = |index| {
            let arg = Arc::new(BinaryExpr::new(
                column(&output, index),
                Operator::Plus,
                Arc::new(Literal::new(ScalarValue::Int32(Some(1)))),
            ));
            Arc::new(
                AggregateExprBuilder::new(count_udaf(), vec![arg])
                    .schema(Arc::clone(&output))
                    .alias("count")
                    .build()
                    .unwrap(),
            )
        };
        let mut mixed = vec![count(0), count(1)];
        assert!(project_arguments(&expand, &mut mixed).is_none());
        assert!(mixed[0].expressions()[0].is::<BinaryExpr>());

        let mut aggregates = vec![count(0)];
        let shared = project_arguments(&expand, &mut aggregates).unwrap();
        let args = aggregates[0].expressions();
        assert_eq!(args[0].downcast_ref::<Column>().unwrap().index(), 2);
        let batches = collect(Arc::new(shared), Arc::new(TaskContext::default()))
            .await
            .unwrap();
        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].column(1).null_count(), 0);
        assert_eq!(batches[1].column(1).null_count(), 1);
        assert_eq!(batches[0].column(2).data_type(), &DataType::Int32);
        assert_eq!(
            batches[0]
                .column(2)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .value(0),
            8
        );
        assert!(Arc::ptr_eq(batches[0].column(2), batches[1].column(2)));
    }
}
