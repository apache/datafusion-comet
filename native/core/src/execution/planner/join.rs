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

//! Builders for the native join operators (hash join, sort-merge join, broadcast nested loop
//! join, and cross join), and the join-key and join-filter planning they share.

use std::{collections::HashMap, sync::Arc};

use arrow::datatypes::{DataType, Field, Schema};
use datafusion::{
    arrow::compute::SortOptions,
    common::{
        tree_node::{
            Transformed, TransformedResult, TreeNode, TreeNodeRecursion, TreeNodeRewriter,
        },
        DataFusionError, JoinType as DFJoinType, NullEquality,
    },
    config::ConfigOptions,
    physical_expr::{
        expressions::{CastExpr, Column},
        LexOrdering, PhysicalExpr, PhysicalSortExpr,
    },
    physical_plan::{
        empty::EmptyExec,
        filter::FilterExec,
        joins::{
            utils::JoinFilter, CrossJoinExec, HashJoinExec, NestedLoopJoinExec, PartitionMode,
            SortMergeJoinExec,
        },
        projection::ProjectionExec,
        sorts::sort::SortExec,
        ChildrenPropertiesMode, ExecutionPlan, ExecutionPlanProperties, ReplaceChildrenOptions,
    },
};
use datafusion_comet_operators::{
    BatchSplitExec, CometFilterExec, CometProjectionExec, MembershipKeyReductionExec,
    SortInputCoalesceExec, SortMergeFallback, SpillingHashJoinConfig, SpillingHashJoinExec,
};
use datafusion_comet_proto::{
    spark_expression::Expr,
    spark_operator::{operator::OpStruct, BuildSide, HashJoin, JoinType, Operator},
};
use datafusion_datasource::{file_scan_config::FileScanConfig, source::DataSourceExec};
use itertools::Itertools;
use jni::objects::{Global, JObject, JValue};

use super::{operator_registry::OperatorBuilder, PhysicalPlanner, PlanCreationResult};
use crate::{
    errors::CometError,
    execution::{
        operators::{
            DynamicFilterJoinExec, ExecutionError, ScanExec, ShuffleScanExec, SortedInputExec,
        },
        spark_plan::SparkPlan,
    },
    extract_op,
    jvm_bridge::{check_exception, JVMClasses},
};

use ExecutionError::GeneralError;

struct JoinParameters {
    pub left: Arc<SparkPlan>,
    pub right: Arc<SparkPlan>,
    pub join_on: Vec<(Arc<dyn PhysicalExpr>, Arc<dyn PhysicalExpr>)>,
    pub join_filter: Option<JoinFilter>,
    pub join_type: DFJoinType,
}

/// Builder for `HashJoin`.
pub struct HashJoinBuilder;

impl OperatorBuilder for HashJoinBuilder {
    fn build(
        &self,
        spark_plan: &Operator,
        inputs: &mut Vec<Arc<Global<JObject<'static>>>>,
        partition_count: usize,
        planner: &PhysicalPlanner,
    ) -> PlanCreationResult {
        let join = extract_op!(spark_plan, HashJoin);
        let children = &spark_plan.children;

        let (mut join_params, scans, shuffle_scans) = planner.parse_join_parameters(
            inputs,
            children,
            &join.left_join_keys,
            &join.right_join_keys,
            join.join_type,
            &join.condition,
            partition_count,
        )?;

        // Reader attachment and early placement recursively replace probe-side
        // filters and projections. Keep metrics owned by their Spark nodes.
        if join.dynamic_filter_enabled && !join.null_aware_anti_join {
            let (probe, source) = if join.build_side == BuildSide::BuildLeft as i32 {
                (&mut join_params.right, &children[1])
            } else {
                (&mut join_params.left, &children[0])
            };
            *probe = PhysicalPlanner::prepare_probe_for_runtime_filters(
                Arc::clone(probe),
                Some(source),
            )?;
        }

        let mut left = Arc::clone(&join_params.left.native_plan);
        let mut right = Arc::clone(&join_params.right.native_plan);

        // Spark dropped any sort above this join that the streamed side's order
        // satisfies, and the native join keeps that order only if the probe input
        // declares it; see `SortedInputExec`.
        if !join.streamed_sort_orders.is_empty() {
            let probe = if join.build_side == BuildSide::BuildLeft as i32 {
                &mut right
            } else {
                &mut left
            };
            *probe = planner.with_declared_order(Arc::clone(probe), &join.streamed_sort_orders)?;
        }

        // Null-aware anti-join must run in CollectLeft mode. In Partitioned mode
        // each partition only sees per-partition null/emptiness state, which can
        // produce wrong NOT IN results across partitions. DataFusion's JoinSelection
        // rewrites null-aware joins to CollectLeft for this reason, but Comet
        // executes the physical plan directly so we must pick the mode here.
        let partition_mode = if join.null_aware_anti_join {
            PartitionMode::CollectLeft
        } else {
            PartitionMode::Partitioned
        };

        let filter = join_params.join_filter.clone();
        let hash_join = Arc::new(HashJoinExec::try_new(
            left,
            right,
            join_params.join_on,
            join_params.join_filter,
            &join_params.join_type,
            None,
            partition_mode,
            // null doesn't equal to null in Spark join key. If the join key is
            // `EqualNullSafe`, Spark will rewrite it during planning.
            NullEquality::NullEqualsNothing,
            join.null_aware_anti_join,
        )?);

        // If the hash join is build right, we need to swap the left and right.
        // Exception: null-aware anti-join requires LeftAnti + build-right semantics
        // (which matches DataFusion's default), and swap_inputs would turn LeftAnti
        // into RightAnti, which DataFusion rejects with null_aware=true.
        if join.build_side == BuildSide::BuildLeft as i32 || join.null_aware_anti_join {
            let hash_join = PhysicalPlanner::apply_join_dynamic_filter(
                hash_join,
                join.dynamic_filter_enabled && !join.null_aware_anti_join,
                planner.session_ctx.copied_config().options(),
            )?;
            let hash_join = PhysicalPlanner::apply_spilling_hash_join(hash_join, join)?;
            let hash_join = planner.bound_join_filter_expansion(hash_join, filter.as_ref());
            Ok((
                scans,
                shuffle_scans,
                Arc::new(SparkPlan::new(
                    spark_plan.plan_id,
                    hash_join,
                    vec![join_params.left, join_params.right],
                )),
            ))
        } else {
            let swapped_hash_join = hash_join.as_ref().swap_inputs(PartitionMode::Partitioned)?;
            let swapped_hash_join = PhysicalPlanner::apply_join_dynamic_filter(
                swapped_hash_join,
                join.dynamic_filter_enabled,
                planner.session_ctx.copied_config().options(),
            )?;
            let swapped_hash_join =
                PhysicalPlanner::apply_spilling_hash_join(swapped_hash_join, join)?;

            let mut additional_native_plans = vec![];
            if swapped_hash_join.is::<ProjectionExec>() {
                // a projection was added to the hash join
                additional_native_plans.push(Arc::clone(swapped_hash_join.children()[0]));
            }
            let swapped_hash_join =
                planner.bound_join_filter_expansion(swapped_hash_join, filter.as_ref());

            Ok((
                scans,
                shuffle_scans,
                Arc::new(SparkPlan::new_with_additional(
                    spark_plan.plan_id,
                    swapped_hash_join,
                    vec![join_params.left, join_params.right],
                    additional_native_plans,
                )),
            ))
        }
    }
}

/// Builder for `SortMergeJoin`.
pub struct SortMergeJoinBuilder;

/// Whether another Spark consumer in this task holds execution memory, so that a native request
/// Comet's fair share does not stop would make Spark spill it. A best-effort check that runs once
/// at first execution, after input iterator construction; it cannot see consumers that allocate
/// later. False outside a Spark task.
pub(super) fn other_spark_consumer_holds_memory(
    planner: &PhysicalPlanner,
) -> Result<bool, CometError> {
    let Some(context) = &planner.task_context else {
        return Ok(false);
    };
    JVMClasses::with_env(|env| -> Result<bool, CometError> {
        let result = env.call_static_method(
            jni::jni_str!("org/apache/comet/CometExecIterator"),
            jni::jni_str!("hasOtherExecutionMemory"),
            jni::jni_sig!("(Lorg/apache/spark/TaskContext;)Z"),
            &[JValue::Object(context.as_obj())],
        );
        if let Some(error) = check_exception(env)? {
            return Err(error);
        }
        Ok(result?.z()?)
    })
}

/// Spark identifies the shuffle input. Check the actual sort and its key before replacing its child.
fn reduce_before_sort(
    planner: &PhysicalPlanner,
    params: &mut JoinParameters,
    sort_options: &[SortOptions],
) -> Result<Option<Arc<dyn ExecutionPlan>>, ExecutionError> {
    if params.join_type != DFJoinType::LeftSemi || params.join_filter.is_some() {
        return Ok(None);
    }
    let right = Arc::make_mut(&mut params.right);
    let Some(sort) = right.native_plan.downcast_ref::<SortExec>() else {
        return Ok(None);
    };
    // Removing duplicates before a fetch can bring new keys into the first N rows.
    if sort.fetch().is_some() {
        return Ok(None);
    }
    // A coalescer stays above the reducer, which forwards short blocks it cannot reduce
    // unchanged.
    let coalescer = sort
        .input()
        .is::<SortInputCoalesceExec>()
        .then(|| Arc::clone(sort.input()));
    let input = SortInputCoalesceExec::unwrap_input(sort.input());
    let ([(_, key)], [options]) = (params.join_on.as_mut_slice(), sort_options) else {
        return Ok(None);
    };
    let schema = input.schema();
    let order = sort.expr().first();
    if !(input.is::<ScanExec>() || input.is::<ShuffleScanExec>())
        || !key.data_type(&schema).is_ok_and(|t| t.is_signed_integer())
        || (key.is::<Column>() && schema.fields().len() != 1)
        || sort.expr().len() != 1
        || order.options != *options
        || !order.expr.eq(key)
    {
        return Ok(None);
    }
    // A smaller sort reservation can pass Comet's fair-share limit and reach Spark's
    // acquireExecutionMemory, spilling a resident JVM consumer where the unreduced sort
    // would have spilled natively.
    if other_spark_consumer_holds_memory(planner)? {
        log::debug!(
            "Skipping semi-join right-key reduction before sort {}: another Spark \
             consumer holds execution memory in this task",
            right.plan_id
        );
        return Ok(None);
    }
    // A projected FFI column can keep the entire imported batch alive while the
    // sort only accounts for that column. Successful reductions already copy via take.
    let copy_bypassed_keys = input.is::<ScanExec>() && schema.fields().len() > 1;
    let (input, ordering) = if key.is::<Column>() {
        (Arc::clone(input), sort.expr().clone())
    } else {
        // Spark admitted an integer coalesce. Evaluate it once and use that column for
        // reduction, sorting, and the join. A left-semi join needs no other right columns.
        let name = "membership_key";
        let projected: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
            [(Arc::clone(key), name.to_owned())],
            Arc::clone(input),
        )?);
        // Key evaluation moves out of the sort but still contributes to its compute time.
        right.additional_native_plans.push(Arc::clone(&projected));
        *key = Arc::new(Column::new(name, 0));
        let ordering = LexOrdering::from([PhysicalSortExpr::new(Arc::clone(key), *options)]);
        (projected, ordering)
    };
    let reducer: Arc<dyn ExecutionPlan> =
        Arc::new(MembershipKeyReductionExec::new(input).with_bypass_copy(copy_bypassed_keys));
    // The rebuilt coalescer shares the metrics the sort already reports.
    let sort_input = match coalescer {
        Some(coalescer) => coalescer.replace_children(
            vec![Arc::clone(&reducer)],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?,
        None => Arc::clone(&reducer),
    };
    let sort = Arc::new(
        SortExec::new(ordering, sort_input)
            .with_preserve_partitioning(sort.preserve_partitioning()),
    );
    right.native_plan = sort;
    // The Spark sort collects from its replacement. The join owns the reducer's named metrics.
    Ok(Some(reducer))
}

impl OperatorBuilder for SortMergeJoinBuilder {
    fn build(
        &self,
        spark_plan: &Operator,
        inputs: &mut Vec<Arc<Global<JObject<'static>>>>,
        partition_count: usize,
        planner: &PhysicalPlanner,
    ) -> PlanCreationResult {
        let join = extract_op!(spark_plan, SortMergeJoin);
        let children = &spark_plan.children;

        let (mut join_params, scans, shuffle_scans) = planner.parse_join_parameters(
            inputs,
            children,
            &join.left_join_keys,
            &join.right_join_keys,
            join.join_type,
            &join.condition,
            partition_count,
        )?;

        let sort_options: Vec<_> = join
            .sort_options
            .iter()
            .map(|sort_option| {
                let sort_expr = planner
                    .create_sort_expr(sort_option, join_params.left.schema())
                    .unwrap();
                SortOptions {
                    descending: sort_expr.options.descending,
                    nulls_first: sort_expr.options.nulls_first,
                }
            })
            .collect();

        let reducer = if join.right_key_reduction_enabled
            && matches!(&children[1].op_struct, Some(OpStruct::Sort(sort)) if sort.skip.is_none())
        {
            reduce_before_sort(planner, &mut join_params, &sort_options)?
        } else {
            None
        };
        let left = Arc::clone(&join_params.left.native_plan);
        let right = Arc::clone(&join_params.right.native_plan);

        let left_schema = left.schema();
        let right_schema = right.schema();
        let join_on = join_params
            .join_on
            .into_iter()
            .map(|(l, r)| {
                Ok((
                    strip_timestamp_tz(l, left_schema.as_ref())?,
                    strip_timestamp_tz(r, right_schema.as_ref())?,
                ))
            })
            .collect::<Result<Vec<_>, ExecutionError>>()?;

        let filter = join_params.join_filter.clone();
        let join = Arc::new(SortMergeJoinExec::try_new(
            Arc::clone(&left),
            Arc::clone(&right),
            join_on,
            join_params.join_filter,
            join_params.join_type,
            sort_options,
            // null doesn't equal to null in Spark join key. If the join key is
            // `EqualNullSafe`, Spark will rewrite it during planning.
            NullEquality::NullEqualsNothing,
        )?);
        let join = planner.bound_join_filter_expansion(join, filter.as_ref());

        Ok((
            scans,
            shuffle_scans,
            Arc::new(SparkPlan::new_with_additional(
                spark_plan.plan_id,
                join,
                vec![join_params.left, join_params.right],
                reducer.into_iter().collect(),
            )),
        ))
    }
}

/// Builder for `BroadcastNestedLoopJoin`.
pub struct BroadcastNestedLoopJoinBuilder;

impl OperatorBuilder for BroadcastNestedLoopJoinBuilder {
    fn build(
        &self,
        spark_plan: &Operator,
        inputs: &mut Vec<Arc<Global<JObject<'static>>>>,
        partition_count: usize,
        planner: &PhysicalPlanner,
    ) -> PlanCreationResult {
        let bnlj = extract_op!(spark_plan, BroadcastNestedLoopJoin);
        let children = &spark_plan.children;

        let (join_params, scans, shuffle_scans) = planner.parse_join_parameters(
            inputs,
            children,
            &[],
            &[],
            bnlj.join_type,
            &bnlj.condition,
            partition_count,
        )?;

        let filter = join_params.join_filter.clone();
        let mut left = Arc::clone(&join_params.left.native_plan);
        let mut right = Arc::clone(&join_params.right.native_plan);
        if bnlj.build_side == BuildSide::BuildRight as i32 {
            left = planner.bound_join_filter_probe(left, filter.as_ref());
        } else {
            right = planner.bound_join_filter_probe(right, filter.as_ref());
        }

        let nested_loop_join = Arc::new(NestedLoopJoinExec::try_new(
            left,
            right,
            join_params.join_filter,
            &join_params.join_type,
            None,
        )?);

        if bnlj.build_side == BuildSide::BuildRight as i32 {
            let swapped_join = nested_loop_join.as_ref().swap_inputs()?;
            let mut additional_native_plans = vec![];
            if swapped_join.is::<ProjectionExec>() {
                additional_native_plans.push(Arc::clone(swapped_join.children()[0]));
            }
            let swapped_join = planner.bound_join_filter_expansion(swapped_join, filter.as_ref());
            Ok((
                scans,
                shuffle_scans,
                Arc::new(SparkPlan::new_with_additional(
                    spark_plan.plan_id,
                    swapped_join,
                    vec![join_params.left, join_params.right],
                    additional_native_plans,
                )),
            ))
        } else {
            Ok((
                scans,
                shuffle_scans,
                Arc::new(SparkPlan::new(
                    spark_plan.plan_id,
                    planner.bound_join_filter_expansion(nested_loop_join, filter.as_ref()),
                    vec![join_params.left, join_params.right],
                )),
            ))
        }
    }
}

/// `plan`, or its input when it is the batch split that bounds a scalar expansion. The
/// planner puts that split between an operator and its child, and the Spark tree has no
/// node for it.
fn through_batch_split(plan: &Arc<dyn ExecutionPlan>) -> &Arc<dyn ExecutionPlan> {
    match plan.downcast_ref::<BatchSplitExec>() {
        Some(split) => split.input(),
        None => plan,
    }
}

/// Builder for `CrossJoin` (Spark's `CartesianProductExec`).
pub struct CrossJoinBuilder;

impl OperatorBuilder for CrossJoinBuilder {
    fn build(
        &self,
        spark_plan: &Operator,
        inputs: &mut Vec<Arc<Global<JObject<'static>>>>,
        partition_count: usize,
        planner: &PhysicalPlanner,
    ) -> PlanCreationResult {
        let children = &spark_plan.children;

        // No keys or condition. The join type only satisfies the helper; CrossJoinExec emits left
        // then right columns, as Spark does.
        let (join_params, scans, shuffle_scans) = planner.parse_join_parameters(
            inputs,
            children,
            &[],
            &[],
            JoinType::Inner as i32,
            &None,
            partition_count,
        )?;

        let left = Arc::clone(&join_params.left.native_plan);
        let right = Arc::clone(&join_params.right.native_plan);

        let cross_join = Arc::new(CrossJoinExec::new(left, right));

        Ok((
            scans,
            shuffle_scans,
            Arc::new(SparkPlan::new(
                spark_plan.plan_id,
                cross_join,
                vec![join_params.left, join_params.right],
            )),
        ))
    }
}

impl PhysicalPlanner {
    /// Keep Spark metric identities for the small set of nodes whose children
    /// runtime-filter placement can replace. Stop at native/Spark tree boundaries.
    fn prepare_probe_for_runtime_filters(
        plan: Arc<SparkPlan>,
        source: Option<&Operator>,
    ) -> Result<Arc<SparkPlan>, ExecutionError> {
        // Walk the serialized and Spark trees together. A mismatch must not lend
        // another filter's permission to this node or any of its descendants.
        let source =
            source.filter(|source| {
                source.plan_id == plan.plan_id
                    && source.children.len() == plan.children.len()
                    && plan.children.len() == plan.native_plan.children().len()
                    && plan.native_plan.children().iter().zip(&plan.children).all(
                        |(native, spark)| {
                            Arc::ptr_eq(through_batch_split(native), &spark.native_plan)
                        },
                    )
                    && match &source.op_struct {
                        Some(OpStruct::Filter(_)) => plan.native_plan.is::<FilterExec>(),
                        Some(OpStruct::Projection(_)) => plan.native_plan.is::<ProjectionExec>(),
                        _ => false,
                    }
            });
        let mut native: Arc<dyn ExecutionPlan> =
            if let Some(filter) = plan.native_plan.downcast_ref::<FilterExec>() {
                let allowed = matches!(
                    source.and_then(|source| source.op_struct.as_ref()),
                    Some(OpStruct::Filter(filter)) if filter.allow_runtime_filter_pushdown
                );
                Arc::new(
                    CometFilterExec::from_datafusion(filter.clone())
                        .with_runtime_filter_pushdown(allowed),
                )
            } else if let Some(projection) = plan.native_plan.downcast_ref::<ProjectionExec>() {
                Arc::new(CometProjectionExec::from_datafusion(projection.clone()))
            } else {
                return Ok(plan);
            };
        let mut prepared = plan.as_ref().clone();
        if let ([child], [only]) = (plan.children.as_slice(), native.children().as_slice()) {
            if Arc::ptr_eq(through_batch_split(only), &child.native_plan) {
                let split_size = only
                    .downcast_ref::<BatchSplitExec>()
                    .map(|split| split.batch_size());
                let child = Self::prepare_probe_for_runtime_filters(
                    Arc::clone(child),
                    source.and_then(|source| source.children.first()),
                )?;
                let input = match split_size {
                    Some(size) => {
                        Arc::new(BatchSplitExec::new(Arc::clone(&child.native_plan), size))
                            as Arc<dyn ExecutionPlan>
                    }
                    None => Arc::clone(&child.native_plan),
                };
                native = native.replace_children(
                    vec![input],
                    ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
                )?;
                prepared.children = vec![child];
            }
        }
        prepared.native_plan = native;
        Ok(Arc::new(prepared))
    }

    /// `plan`, declaring `sort_orders` as the order its rows arrive in, unless the order it
    /// declares already satisfies them. Spark's plan knows the order of an input that enters the
    /// native plan from the JVM, and of a scan of sorted files, but the `ScanExec` or the file
    /// scan the rows arrive through declares none. Only that order is declared: when an operator
    /// in between may have moved rows, `plan` is left as it is.
    ///
    /// An input that declares only part of `sort_orders`, such as a window over another window,
    /// gets them declared next to its own order.
    ///
    /// The serde sends an order only when the Comet operators of a join's streamed side or of a
    /// window's input report it, and it checks that nothing under them moves rows
    /// (`mayReportFalseOrder`), while this walk asks the native operators the same thing through
    /// `maintains_input_order`. The two agree as long as a Comet operator that reports an order
    /// keeps it natively and says so, and a Comet leaf that reports one is a source this walk
    /// knows or declares its order itself, as the native range does. One that does not lands
    /// here with `plan` unchanged, and the join then moves its unmatched rows after Spark has
    /// dropped the sort above it, or the window rejects its input. Nothing here can fall back at
    /// that point, so the invariant is kept at the operator: see "Adding a New Operator" in the
    /// contributor guide.
    pub(super) fn with_declared_order(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        sort_orders: &[Expr],
    ) -> Result<Arc<dyn ExecutionPlan>, ExecutionError> {
        if sort_orders.is_empty() || !Self::keeps_source_order(&plan) {
            return Ok(plan);
        }
        let exprs = sort_orders
            .iter()
            .map(|expr| self.create_sort_expr(expr, plan.schema()))
            .collect::<Result<Vec<_>, _>>()?;
        match LexOrdering::new(exprs) {
            Some(ordering)
                if !plan
                    .equivalence_properties()
                    .ordering_satisfy(ordering.iter().cloned())? =>
            {
                Ok(Arc::new(SortedInputExec::new(plan, ordering)))
            }
            _ => Ok(plan),
        }
    }

    /// Whether `plan`'s rows come from a source whose order Spark knows through operators that
    /// keep their input's order, so that the order Spark reports for them still holds. A source is
    /// an input from the JVM, or a scan of files, which reads the files of its one file group one
    /// after the other: Spark reports an order for a file scan only when every partition reads one
    /// sorted file, as for a sorted bucketed table with one file per bucket. An `EmptyExec`, a
    /// bucket with no file, has no rows to be out of order. Any other operator may have moved
    /// rows, such as the null-aware anti join, whose streamed side Comet builds on, and declaring
    /// Spark's order over it would be wrong.
    pub(super) fn keeps_source_order(plan: &Arc<dyn ExecutionPlan>) -> bool {
        if plan.is::<ScanExec>() || plan.is::<ShuffleScanExec>() || plan.is::<EmptyExec>() {
            return true;
        }
        if let Some(scan) = plan.downcast_ref::<DataSourceExec>() {
            return scan
                .data_source()
                .downcast_ref::<FileScanConfig>()
                .is_some_and(|config| config.file_groups.len() == 1);
        }
        // DataFusion reports every right hash join as keeping its probe order, but a right outer
        // join keeps its unmatched probe rows in place only when the probe declares an order, as
        // the planner does for the join's streamed side. An inner join emits its matches probe
        // row by probe row, and a right semi, anti or mark join builds its probe indices in
        // ascending order, so none of them depends on a declaration. Any other join type keeps no
        // probe order at all.
        if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
            let keeps_probe_order = match join.join_type() {
                DFJoinType::Inner
                | DFJoinType::RightSemi
                | DFJoinType::RightAnti
                | DFJoinType::RightMark => true,
                DFJoinType::Right => join.right().output_ordering().is_some(),
                _ => false,
            };
            if !keeps_probe_order {
                return false;
            }
        }
        let mut kept = plan
            .children()
            .into_iter()
            .zip(plan.maintains_input_order())
            .filter_map(|(child, keeps)| keeps.then_some(child));
        match (kept.next(), kept.next()) {
            (Some(child), None) => Self::keeps_source_order(child),
            _ => false,
        }
    }

    /// Runs a shuffled hash join with `SpillingHashJoinExec` when the serde asked for it, after
    /// the build side is final. A projection that `swap_inputs` emitted stays above it. A join
    /// with a runtime filter keeps the filter instead, because an inner join's filter would cover
    /// only the buckets it holds.
    fn apply_spilling_hash_join(
        plan: Arc<dyn ExecutionPlan>,
        join: &HashJoin,
    ) -> Result<Arc<dyn ExecutionPlan>, ExecutionError> {
        if !join.spill_enabled || join.null_aware_anti_join || join.dynamic_filter_enabled {
            return Ok(plan);
        }
        if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
            let child = Self::apply_spilling_hash_join(Arc::clone(projection.input()), join)?;
            return Ok(plan.replace_children(
                vec![child],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )?);
        }
        let Some(hash_join) = plan.downcast_ref::<HashJoinExec>() else {
            return Ok(plan);
        };
        let config = SpillingHashJoinConfig {
            max_build_buffer_bytes: usize::try_from(join.spill_max_build_buffer_bytes)
                .ok()
                .filter(|bytes| *bytes > 0),
            sort_merge_fallback: join.spill_sort_merge_fallback.then(|| {
                if join.spill_sort_merge_fallback_always {
                    SortMergeFallback::always()
                } else {
                    SortMergeFallback::default()
                }
            }),
        };
        Ok(match SpillingHashJoinExec::try_new(hash_join, config)? {
            Some(spilling) => Arc::new(spilling),
            None => plan,
        })
    }

    /// Attach after choosing the final build side, including the projection emitted
    /// by `swap_inputs`, without running DataFusion's physical optimizer.
    pub(crate) fn apply_join_dynamic_filter(
        plan: Arc<dyn ExecutionPlan>,
        enabled: bool,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>, ExecutionError> {
        if !enabled {
            return Ok(plan);
        }
        if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
            let child =
                Self::apply_join_dynamic_filter(Arc::clone(projection.input()), enabled, config)?;
            return if !Arc::ptr_eq(&child, projection.input()) {
                Ok(plan.replace_children(
                    vec![child],
                    ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
                )?)
            } else {
                Ok(plan)
            };
        }
        let Some(join) = plan.downcast_ref::<HashJoinExec>() else {
            log::debug!(
                "Join dynamic filter skipped: unexpected plan shape {}",
                plan.name()
            );
            return Ok(plan);
        };
        match DynamicFilterJoinExec::try_new(join, config)? {
            Some(wrapper) => Ok(Arc::new(wrapper)),
            None => Ok(plan),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn parse_join_parameters(
        &self,
        inputs: &mut Vec<Arc<Global<JObject<'static>>>>,
        children: &[Operator],
        left_join_keys: &[Expr],
        right_join_keys: &[Expr],
        join_type: i32,
        condition: &Option<Expr>,
        partition_count: usize,
    ) -> Result<(JoinParameters, Vec<ScanExec>, Vec<ShuffleScanExec>), ExecutionError> {
        assert_eq!(children.len(), 2);
        let (mut left_scans, mut left_shuffle_scans, left) =
            self.create_plan(&children[0], inputs, partition_count)?;
        let (mut right_scans, mut right_shuffle_scans, right) =
            self.create_plan(&children[1], inputs, partition_count)?;

        left_scans.append(&mut right_scans);
        left_shuffle_scans.append(&mut right_shuffle_scans);

        let left_join_exprs: Vec<_> = left_join_keys
            .iter()
            .map(|expr| self.create_expr(expr, left.schema()))
            .collect::<Result<Vec<_>, _>>()?;
        let right_join_exprs: Vec<_> = right_join_keys
            .iter()
            .map(|expr| self.create_expr(expr, right.schema()))
            .collect::<Result<Vec<_>, _>>()?;

        let join_on = left_join_exprs
            .into_iter()
            .zip(right_join_exprs)
            .collect::<Vec<_>>();

        let join_type = match join_type.try_into() {
            Ok(JoinType::Inner) => DFJoinType::Inner,
            Ok(JoinType::LeftOuter) => DFJoinType::Left,
            Ok(JoinType::RightOuter) => DFJoinType::Right,
            Ok(JoinType::FullOuter) => DFJoinType::Full,
            Ok(JoinType::LeftSemi) => DFJoinType::LeftSemi,
            Ok(JoinType::LeftAnti) => DFJoinType::LeftAnti,
            Ok(JoinType::Existence) => DFJoinType::LeftMark,
            Err(_) => {
                return Err(GeneralError(format!(
                    "Unsupported join type: {join_type:?}"
                )));
            }
        };

        // Handle join filter as DataFusion `JoinFilter` struct
        let join_filter = if let Some(expr) = condition {
            let left_schema = left.schema();
            let right_schema = right.schema();
            let left_fields = left_schema.fields();
            let right_fields = right_schema.fields();
            let all_fields: Vec<_> = left_fields
                .into_iter()
                .chain(right_fields)
                .cloned()
                .collect();
            let full_schema = Arc::new(Schema::new(all_fields));

            // Because we cast dictionary array to array in scan operator,
            // we need to change dictionary type to data type for join filter expression.
            let fields: Vec<_> = full_schema
                .fields()
                .iter()
                .map(|f| match f.data_type() {
                    DataType::Dictionary(_, val_type) => Arc::new(Field::new(
                        f.name(),
                        val_type.as_ref().clone(),
                        f.is_nullable(),
                    )),
                    _ => Arc::clone(f),
                })
                .collect();

            let full_schema = Arc::new(Schema::new(fields));

            let physical_expr = self.create_expr(expr, full_schema)?;
            let (left_field_indices, right_field_indices) =
                expr_to_columns(&physical_expr, left_fields.len(), right_fields.len())?;
            let column_indices = JoinFilter::build_column_indices(
                left_field_indices.clone(),
                right_field_indices.clone(),
            );

            let filter_fields: Vec<Field> = left_field_indices
                .clone()
                .into_iter()
                .map(|i| left.schema().field(i).clone())
                .chain(
                    right_field_indices
                        .clone()
                        .into_iter()
                        .map(|i| right.schema().field(i).clone()),
                )
                // Because we cast dictionary array to array in scan operator,
                // we need to change dictionary type to data type for join filter expression.
                .map(|f| match f.data_type() {
                    DataType::Dictionary(_, val_type) => {
                        Field::new(f.name(), val_type.as_ref().clone(), f.is_nullable())
                    }
                    _ => f.clone(),
                })
                .collect_vec();

            let filter_schema = Schema::new_with_metadata(filter_fields, HashMap::new());

            // Rewrite the physical expression to use the new column indices.
            // DataFusion's join filter is bound to intermediate schema which contains
            // only the fields used in the filter expression. But the Spark's join filter
            // expression is bound to the full schema. We need to rewrite the physical
            // expression to use the new column indices.
            let rewritten_physical_expr = rewrite_physical_expr(
                physical_expr,
                left_schema.fields.len(),
                right_schema.fields.len(),
                &left_field_indices,
                &right_field_indices,
            )?;

            Some(JoinFilter::new(
                rewritten_physical_expr,
                column_indices,
                filter_schema.into(),
            ))
        } else {
            None
        };

        Ok((
            JoinParameters {
                left: Arc::clone(&left),
                right: Arc::clone(&right),
                join_on,
                join_type,
                join_filter,
            },
            left_scans,
            left_shuffle_scans,
        ))
    }
}

/// If `expr` evaluates to `Timestamp(_, Some(_))` against `schema`, wrap it in a
/// metadata-only cast to `Timestamp(_, None)`. This is required because
/// DataFusion's `SortMergeJoinExec` comparator only supports timezone-less
/// timestamp types, while Spark's `TimestampType` serializes as
/// `Timestamp(µs, "UTC")`. The cast preserves ordering on the same time unit.
fn strip_timestamp_tz(
    expr: Arc<dyn PhysicalExpr>,
    schema: &Schema,
) -> Result<Arc<dyn PhysicalExpr>, ExecutionError> {
    match expr.data_type(schema)? {
        DataType::Timestamp(unit, Some(_)) => Ok(Arc::new(CastExpr::new(
            expr,
            DataType::Timestamp(unit, None),
            None,
        ))),
        _ => Ok(expr),
    }
}

/// Collects the indices of the columns in the input schema that are used in the expression
/// and returns them as a pair of vectors, one for the left side and one for the right side.
fn expr_to_columns(
    expr: &Arc<dyn PhysicalExpr>,
    left_field_len: usize,
    right_field_len: usize,
) -> Result<(Vec<usize>, Vec<usize>), ExecutionError> {
    let mut left_field_indices: Vec<usize> = vec![];
    let mut right_field_indices: Vec<usize> = vec![];

    expr.apply(&mut |expr: &Arc<dyn PhysicalExpr>| {
        Ok({
            if let Some(column) = expr.downcast_ref::<Column>() {
                if column.index() > left_field_len + right_field_len {
                    return Err(DataFusionError::Internal(format!(
                        "Column index {} out of range",
                        column.index()
                    )));
                } else if column.index() < left_field_len {
                    left_field_indices.push(column.index());
                } else {
                    right_field_indices.push(column.index() - left_field_len);
                }
            }
            TreeNodeRecursion::Continue
        })
    })?;

    left_field_indices.sort();
    right_field_indices.sort();

    Ok((left_field_indices, right_field_indices))
}

/// A physical join filter rewritter which rewrites the column indices in the expression
/// to use the new column indices. See `rewrite_physical_expr`.
struct JoinFilterRewriter<'a> {
    left_field_len: usize,
    right_field_len: usize,
    left_field_indices: &'a [usize],
    right_field_indices: &'a [usize],
}

impl JoinFilterRewriter<'_> {
    fn new<'a>(
        left_field_len: usize,
        right_field_len: usize,
        left_field_indices: &'a [usize],
        right_field_indices: &'a [usize],
    ) -> JoinFilterRewriter<'a> {
        JoinFilterRewriter {
            left_field_len,
            right_field_len,
            left_field_indices,
            right_field_indices,
        }
    }
}

impl TreeNodeRewriter for JoinFilterRewriter<'_> {
    type Node = Arc<dyn PhysicalExpr>;

    fn f_down(&mut self, node: Self::Node) -> datafusion::common::Result<Transformed<Self::Node>> {
        if let Some(column) = node.downcast_ref::<Column>() {
            if column.index() < self.left_field_len {
                // left side
                let new_index = self
                    .left_field_indices
                    .iter()
                    .position(|&x| x == column.index())
                    .ok_or_else(|| {
                        DataFusionError::Internal(format!(
                            "Column index {} not found in left field indices",
                            column.index()
                        ))
                    })?;
                Ok(Transformed::yes(Arc::new(Column::new(
                    column.name(),
                    new_index,
                ))))
            } else if column.index() < self.left_field_len + self.right_field_len {
                // right side
                let new_index = self
                    .right_field_indices
                    .iter()
                    .position(|&x| x + self.left_field_len == column.index())
                    .ok_or_else(|| {
                        DataFusionError::Internal(format!(
                            "Column index {} not found in right field indices",
                            column.index()
                        ))
                    })?;
                Ok(Transformed::yes(Arc::new(Column::new(
                    column.name(),
                    new_index + self.left_field_indices.len(),
                ))))
            } else {
                Err(DataFusionError::Internal(format!(
                    "Column index {} out of range",
                    column.index()
                )))
            }
        } else {
            Ok(Transformed::no(node))
        }
    }
}

/// Rewrites the physical expression to use the new column indices.
/// This is necessary when the physical expression is used in a join filter, as the column
/// indices are different from the original schema.
fn rewrite_physical_expr(
    expr: Arc<dyn PhysicalExpr>,
    left_field_len: usize,
    right_field_len: usize,
    left_field_indices: &[usize],
    right_field_indices: &[usize],
) -> Result<Arc<dyn PhysicalExpr>, ExecutionError> {
    let mut rewriter = JoinFilterRewriter::new(
        left_field_len,
        right_field_len,
        left_field_indices,
        right_field_indices,
    );

    Ok(expr.rewrite(&mut rewriter).data()?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion_comet_proto::spark_expression::expr::ExprStruct;
    use datafusion_comet_proto::{spark_expression, spark_operator};

    fn column() -> Expr {
        Expr {
            expr_struct: Some(spark_expression::expr::ExprStruct::Bound(
                spark_expression::BoundReference {
                    index: 0,
                    datatype: Some(spark_expression::DataType::default()),
                },
            )),
            ..Default::default()
        }
    }

    fn scan() -> Operator {
        Operator {
            op_struct: Some(OpStruct::Scan(spark_operator::Scan {
                fields: vec![spark_expression::DataType::default()],
                ..Default::default()
            })),
            ..Default::default()
        }
    }

    fn filter(child: Operator, allowed: bool) -> Operator {
        Operator {
            plan_id: child.plan_id + 1,
            children: vec![child],
            op_struct: Some(OpStruct::Filter(spark_operator::Filter {
                predicate: Some(column()),
                allow_runtime_filter_pushdown: allowed,
            })),
            ..Default::default()
        }
    }

    fn string_type() -> spark_expression::DataType {
        spark_expression::DataType {
            type_id: spark_expression::data_type::DataTypeId::String as i32,
            type_info: None,
        }
    }

    fn string_scan() -> Operator {
        Operator {
            op_struct: Some(OpStruct::Scan(spark_operator::Scan {
                fields: vec![string_type()],
                ..Default::default()
            })),
            ..Default::default()
        }
    }

    /// A filter on `concat(column, 'x') = 'yx'`: the scalar inside the concatenation puts a
    /// batch split under the filter. A scalar compared directly is never expanded.
    fn string_filter(child: Operator, allowed: bool) -> Operator {
        let column = Expr {
            expr_struct: Some(ExprStruct::Bound(spark_expression::BoundReference {
                index: 0,
                datatype: Some(string_type()),
            })),
            ..Default::default()
        };
        let literal = |value: &str| Expr {
            expr_struct: Some(ExprStruct::Literal(spark_expression::Literal {
                value: Some(spark_expression::literal::Value::StringVal(
                    value.to_string(),
                )),
                datatype: Some(string_type()),
                is_null: false,
            })),
            ..Default::default()
        };
        let concatenated = Expr {
            expr_struct: Some(ExprStruct::ScalarFunc(spark_expression::ScalarFunc {
                func: "concat".to_string(),
                args: vec![column, literal("x")],
                return_type: Some(string_type()),
                ..Default::default()
            })),
            ..Default::default()
        };
        Operator {
            plan_id: child.plan_id + 1,
            children: vec![child],
            op_struct: Some(OpStruct::Filter(spark_operator::Filter {
                predicate: Some(Expr {
                    expr_struct: Some(ExprStruct::Eq(Box::new(spark_expression::BinaryExpr {
                        left: Some(Box::new(concatenated)),
                        right: Some(Box::new(literal("yx"))),
                    }))),
                    ..Default::default()
                }),
                allow_runtime_filter_pushdown: allowed,
            })),
            ..Default::default()
        }
    }

    fn projection(child: Operator) -> Operator {
        Operator {
            plan_id: child.plan_id + 1,
            children: vec![child],
            op_struct: Some(OpStruct::Projection(spark_operator::Projection {
                project_list: vec![column()],
            })),
            ..Default::default()
        }
    }

    fn plan(source: &Operator) -> Arc<SparkPlan> {
        PhysicalPlanner::default()
            .create_plan(source, &mut vec![], 1)
            .unwrap()
            .2
    }

    fn allowed(plan: &SparkPlan) -> bool {
        plan.native_plan
            .downcast_ref::<CometFilterExec>()
            .unwrap()
            .allows_runtime_filter_pushdown()
    }

    #[test]
    fn probe_filter_permission_below_projection_follows_its_source() {
        for permission in [false, true] {
            let source = projection(filter(scan(), permission));
            let prepared =
                PhysicalPlanner::prepare_probe_for_runtime_filters(plan(&source), Some(&source))
                    .unwrap();
            assert!(prepared.native_plan.is::<CometProjectionExec>());
            assert_eq!(allowed(&prepared.children[0]), permission);
            assert!(Arc::ptr_eq(
                prepared.native_plan.children()[0],
                &prepared.children[0].native_plan
            ));
        }
    }

    #[test]
    fn probe_filter_permission_survives_a_scalar_batch_split() {
        for permission in [false, true] {
            let source = string_filter(string_scan(), permission);
            let planned = plan(&source);
            assert!(planned.native_plan.children()[0].is::<BatchSplitExec>());
            let prepared =
                PhysicalPlanner::prepare_probe_for_runtime_filters(planned, Some(&source)).unwrap();
            assert_eq!(allowed(&prepared), permission);
            let split = prepared.native_plan.children()[0]
                .downcast_ref::<BatchSplitExec>()
                .unwrap();
            assert!(Arc::ptr_eq(
                split.children()[0],
                &prepared.children[0].native_plan
            ));
        }
    }

    #[test]
    fn stacked_probe_filters_keep_independent_permissions() {
        for outer in [false, true] {
            for inner in [false, true] {
                let source = filter(filter(scan(), inner), outer);
                let prepared = PhysicalPlanner::prepare_probe_for_runtime_filters(
                    plan(&source),
                    Some(&source),
                )
                .unwrap();
                assert_eq!(allowed(&prepared), outer);
                assert_eq!(allowed(&prepared.children[0]), inner);
                assert!(Arc::ptr_eq(
                    prepared.native_plan.children()[0],
                    &prepared.children[0].native_plan
                ));
            }
        }
    }

    #[test]
    fn probe_filter_permissions_default_to_false_on_source_mismatch() {
        let source = filter(filter(scan(), true), true);
        let original = plan(&source);
        let mut wrong_id = source.clone();
        wrong_id.plan_id += 1;
        let mut wrong_arity = source.clone();
        wrong_arity.children.push(scan());
        let wrong_type = projection(source.children[0].clone());
        for mismatched in [None, Some(&wrong_id), Some(&wrong_arity), Some(&wrong_type)] {
            let prepared = PhysicalPlanner::prepare_probe_for_runtime_filters(
                Arc::clone(&original),
                mismatched,
            )
            .unwrap();
            assert!(!allowed(&prepared));
            assert!(!allowed(&prepared.children[0]));
        }

        // A mismatch below an otherwise matching node cannot borrow its permission.
        let mut wrong_child = source.clone();
        wrong_child.children[0] = scan();
        let prepared = PhysicalPlanner::prepare_probe_for_runtime_filters(
            Arc::clone(&original),
            Some(&wrong_child),
        )
        .unwrap();
        assert!(allowed(&prepared));
        assert!(!allowed(&prepared.children[0]));

        // Native and Spark children can differ at planner-generated boundaries.
        let mut mismatched = original.as_ref().clone();
        mismatched.children = vec![plan(&scan())];
        let prepared =
            PhysicalPlanner::prepare_probe_for_runtime_filters(Arc::new(mismatched), Some(&source))
                .unwrap();
        assert!(!allowed(&prepared));
        assert!(prepared.native_plan.children()[0].is::<FilterExec>());
    }
}
