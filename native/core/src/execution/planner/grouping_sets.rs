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

//! Move ordinary grouping masks into DataFusion's partial aggregate. A single detail
//! batch supplies the aggregate arguments for all masks. Reject grand totals because
//! synthesizing a group for empty input would change Spark's partial output.

use std::collections::HashSet;
use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion::{
    common::{tree_node::TreeNode, ScalarValue},
    physical_expr::{
        aggregate::AggregateFunctionExpr,
        expressions::{Column, Literal, TryCastExpr},
        PhysicalExpr,
    },
    physical_plan::{aggregates::PhysicalGroupBy, projection::ProjectionExec, ExecutionPlan},
};
use datafusion_comet_operators::ExpandExec;
use datafusion_comet_proto::{
    spark_expression::agg_expr::ExprStruct, spark_operator::HashAggregate,
};
use datafusion_comet_spark_expr::{jvm_udf::JvmScalarUdfExpr, ShuffleExpr};

use super::PhysicalPlanner;
use crate::execution::spark_plan::SparkPlan;

type Expr = Arc<dyn PhysicalExpr>;

// DataFusion checks the partial hash table reservation after all masks for one
// batch. Bound the number of batches' worth of new groups it can insert between
// checks. Expand checks after each copy and remains preferable for large sets.
const MAX_MASKS: usize = 8;

/// Replace the copies with a single detail projection. The partial aggregate
/// updates all masks from the same argument arrays. Return the grouping ID column
/// to restore before passing the partial states to Spark's shuffle.
pub(super) fn rewrite(
    planner: &PhysicalPlanner,
    agg: &HashAggregate,
    child: &mut Arc<SparkPlan>,
    group_by: &mut PhysicalGroupBy,
    aggregates: &[Arc<AggregateFunctionExpr>],
) -> Option<(usize, String)> {
    let expand = child.native_plan.downcast_ref::<ExpandExec>()?;
    if !agg.agg_exprs.iter().all(|a| {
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
    // DataFusion only probes for partial aggregation bypass on single grouping
    // sets. Preserve the probe when this session allows it.
    let config = planner.session_ctx.copied_config();
    if config
        .options()
        .execution
        .skip_partial_aggregation_probe_ratio_threshold
        < 1.0
    {
        return None;
    }
    let groups = group_by.expr();
    let masks = match_masks(expand, groups, aggregates)?;
    let (index, name) = (groups.len() - 1, groups.last()?.1.clone());
    let detail = expand.projections().first()?.clone();
    let input = Arc::new(ExpandExec::new(
        vec![detail],
        Arc::clone(expand.children()[0]),
        expand.schema(),
    ));
    Arc::make_mut(child).native_plan = input;
    *group_by = masks;
    Some((index, name))
}

// The hash table retains the keys and accumulator states of all masks until the
// next reservation check. Even two masks can overflow Arrow's 32-bit offsets
// for a large string or binary column. COUNT(string) is safe because only the
// fixed-width count is retained, whereas MIN(string) retains the string itself.
fn fixed_width(data_type: &DataType) -> bool {
    data_type.primitive_width().is_some() || matches!(data_type, DataType::Boolean)
}

fn match_masks(
    expand: &ExpandExec,
    groups: &[(Expr, String)],
    aggregates: &[Arc<AggregateFunctionExpr>],
) -> Option<PhysicalGroupBy> {
    let schema = expand.schema();
    let branches = expand.projections();
    let detail = branches.first()?;
    let ((id, _), keys) = groups.split_last()?;
    let id = id.downcast_ref::<Column>()?.index();
    if aggregates.is_empty()
        || !(2..=MAX_MASKS).contains(&branches.len())
        || !(1..=63).contains(&keys.len())
        || detail.get(id)?.downcast_ref::<Literal>()?.value() != &ScalarValue::Int64(Some(0))
        || detail
            .iter()
            .enumerate()
            .any(|(i, e)| i != id && !e.is::<Column>())
    {
        return None;
    }
    // Map each Expand column back to its position in Spark's grouping ID.
    let mut slots = vec![None; detail.len()];
    let mut nulls = Vec::with_capacity(keys.len());
    for (k, (expr, name)) in keys.iter().enumerate() {
        let slot = expr.downcast_ref::<Column>()?.index();
        if slot == id || slots.get_mut(slot)?.replace(k).is_some() {
            return None;
        }
        let data_type = schema.field(slot).data_type();
        if !fixed_width(data_type) {
            return None;
        }
        let value = ScalarValue::try_from(data_type).ok()?;
        nulls.push((Arc::new(Literal::new(value)) as Expr, name.clone()));
    }
    // An expression such as COUNT(masked_key) must see the projected null.
    // Only reuse arguments that read invariant columns and are repeatable.
    for agg in aggregates {
        if agg.is_distinct()
            || !agg.order_bys().is_empty()
            || !agg
                .state_fields()
                .ok()?
                .iter()
                .all(|f| fixed_width(f.data_type()))
        {
            return None;
        }
        for arg in agg.expressions() {
            if arg
                .exists(|node| {
                    // Comet also has stateful expressions (e.g. rand and shuffle)
                    // that do not advertise volatility to DataFusion.
                    Ok(node.is_volatile_node()
                        || node.snapshot_generation() != 0
                        || node.is::<JvmScalarUdfExpr>()
                        || node.is::<ShuffleExpr>()
                        || (node.children().is_empty()
                            && !node.is::<Column>()
                            && !node.is::<Literal>())
                        || node.downcast_ref::<Column>().is_some_and(|col| {
                            col.index() == id || !matches!(slots.get(col.index()), Some(None))
                        }))
                })
                .ok()?
            {
                return None;
            }
        }
    }
    let mut seen = HashSet::with_capacity(branches.len());
    let mut masks = Vec::with_capacity(branches.len());
    for branch in branches {
        if branch.len() != detail.len() {
            return None;
        }
        let mut mask = vec![false; keys.len()];
        for (i, expr) in branch.iter().enumerate() {
            if i == id || expr.eq(&detail[i]) {
                continue;
            }
            let k = slots[i]?;
            let value = expr.downcast_ref::<Literal>()?.value();
            if !value.is_null() || &value.data_type() != schema.field(i).data_type() {
                return None;
            }
            mask[k] = true;
        }
        let bits = mask.iter().fold(0i64, |n, &b| (n << 1) | i64::from(b));
        if mask.iter().all(|&b| b)
            || !seen.insert(bits)
            || branch[id].downcast_ref::<Literal>()?.value() != &ScalarValue::Int64(Some(bits))
        {
            return None;
        }
        masks.push(mask);
    }
    Some(PhysicalGroupBy::new(keys.to_vec(), nulls, masks, true))
}

/// Spark expects the original column name and nullable Int64 type. DataFusion
/// emits a non-null unsigned ID. The 63-key limit proves this cast always fits.
pub(super) fn restore(
    input: Arc<dyn ExecutionPlan>,
    index: usize,
    name: String,
) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
    let columns: Vec<_> = input
        .schema()
        .fields()
        .iter()
        .enumerate()
        .map(|(i, field)| {
            let col = Arc::new(Column::new(field.name(), i)) as Expr;
            if i == index {
                (
                    Arc::new(TryCastExpr::new(col, DataType::Int64)) as Expr,
                    name.clone(),
                )
            } else {
                (col, field.name().clone())
            }
        })
        .collect();
    Ok(Arc::new(ProjectionExec::try_new(columns, input)?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{Field, Schema};
    use datafusion::functions_aggregate::{count::count_udaf, min_max::min_udaf};
    use datafusion::logical_expr::AggregateUDF;
    use datafusion::physical_expr::aggregate::AggregateExprBuilder;
    use datafusion::physical_plan::empty::EmptyExec;

    fn col(index: usize) -> Expr {
        Arc::new(Column::new(&format!("col_{index}"), index))
    }

    fn id(value: i64) -> Expr {
        Arc::new(Literal::new(ScalarValue::Int64(Some(value))))
    }

    fn null() -> Expr {
        Arc::new(Literal::new(ScalarValue::Int32(None)))
    }

    fn eligible(projections: Vec<Vec<Expr>>, num_keys: usize, argument: usize) -> bool {
        eligible_for(
            projections,
            vec![DataType::Int32; num_keys + 1],
            count_udaf(),
            argument,
        )
    }

    fn eligible_for(
        projections: Vec<Vec<Expr>>,
        types: Vec<DataType>,
        function: Arc<AggregateUDF>,
        argument: usize,
    ) -> bool {
        let num_keys = types.len() - 1;
        let schema = Arc::new(Schema::new(
            types
                .into_iter()
                .enumerate()
                .map(|(i, t)| Field::new(format!("col_{i}"), t, true))
                .collect::<Vec<_>>(),
        ));
        let output = ExpandExec::build_schema(&projections, &schema).unwrap();
        let input = ExpandExec::new(
            projections,
            Arc::new(EmptyExec::new(schema)),
            Arc::clone(&output),
        );
        let mut keys: Vec<_> = (0..num_keys).map(|i| (col(i), format!("k{i}"))).collect();
        keys.push((col(num_keys + 1), "id".into()));
        let aggregate = AggregateExprBuilder::new(function, vec![col(argument)])
            .schema(output)
            .alias("aggregate")
            .build()
            .unwrap();
        match_masks(&input, &keys, &[Arc::new(aggregate)]).is_some()
    }

    #[test]
    fn require_fixed_width_keys_and_states() {
        use DataType::{Binary, Boolean, Int32, Utf8};

        let eligible = |key, argument, function| {
            eligible_for(
                vec![
                    vec![col(0), col(1), col(2), id(0)],
                    vec![col(0), null(), col(2), id(1)],
                ],
                vec![key, Int32, argument],
                function,
                2,
            )
        };
        assert!(eligible(Boolean, Utf8, count_udaf()));
        assert!(eligible(Int32, Int32, min_udaf()));
        for variable in [Utf8, Binary] {
            assert!(!eligible(variable.clone(), Int32, count_udaf()));
            assert!(!eligible(Int32, variable, min_udaf()));
        }
    }

    #[test]
    fn bound_groups_created_before_a_memory_check() {
        let mut projections: Vec<_> = (0..=8)
            .map(|bits| {
                let mut row: Vec<_> = (0..4)
                    .map(|i| {
                        if bits & (1 << (3 - i)) == 0 {
                            col(i)
                        } else {
                            null()
                        }
                    })
                    .collect();
                row.extend([col(4), id(bits)]);
                row
            })
            .collect();
        assert!(!eligible(projections.clone(), 4, 4));
        projections.pop();
        assert!(eligible(projections, 4, 4));
    }

    #[test]
    fn require_exact_masks_and_unchanged_arguments() {
        let eligible = |copies: Vec<Vec<Expr>>, argument| {
            let mut projections = vec![vec![col(0), col(1), col(2), id(0)]];
            projections.extend(copies);
            eligible(projections, 2, argument)
        };
        let subtotal = vec![col(0), null(), col(2), id(1)];
        assert!(eligible(vec![subtotal.clone()], 2));
        // A grand total can synthesize a row on empty input. Duplicate masks
        // get extra ID bits in DataFusion. Neither preserves Spark's output.
        assert!(!eligible(vec![vec![null(), null(), col(2), id(3)]], 2));
        assert!(!eligible(vec![subtotal.clone(), subtotal.clone()], 2));
        assert!(!eligible(vec![vec![col(0), null(), col(2), id(2)]], 2));
        assert!(!eligible(vec![vec![col(0), null(), col(1), id(1)]], 2));
        assert!(!eligible(vec![subtotal.clone()], 1));
        assert!(!eligible(vec![subtotal], 3));
    }
}
