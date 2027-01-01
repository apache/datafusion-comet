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

//! Place a live ancestor filter before an intermediate join's probe work.
//!
//! This is decoded-batch filtering only. It leaves scan/schema conversion and
//! arbitrary expressions in place, and never propagates into an intermediate
//! hash-join build side. For an eligible inner sort-merge join, it can filter
//! the streamed input before its sort and publish that input's end-of-stream
//! bound to filter the buffered input before its sort. The downstream
//! join remains the authority for matching rows.

use std::any::Any;
use std::sync::Arc;

use crate::execution::operators::{ScanExec, ShuffleScanExec, UnorderedInputExec};
use arrow::array::AsArray;
use arrow::compute::{max, min};
use arrow::datatypes::{DataType, Int32Type, Int64Type};
use datafusion::common::{internal_err, JoinSide, JoinType, NullEquality, Result};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::async_try_stream;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{lit, BinaryExpr, Column, DynamicFilterPhysicalExpr};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::joins::SortMergeJoinExec;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, ExecutionPlan, ExecutionPlanProperties, ReplaceChildrenOptions,
};
use datafusion_comet_operators::{CometFilterExec, CometProjectionExec, SortInputCoalesceExec};
use datafusion_comet_spark_expr::Cast;
use futures::TryStreamExt;

use super::parquet_reader::is_direct_column_null_checks;
use super::{DynamicFilterExec, DynamicFilterJoinExec};

pub(super) fn place_early_filter(
    input: &Arc<dyn ExecutionPlan>,
    predicate: Arc<DynamicFilterPhysicalExpr>,
    metrics: &ExecutionPlanMetricsSet,
    allow_merge: bool,
) -> Result<Arc<dyn ExecutionPlan>> {
    Ok(place(input, predicate, metrics, allow_merge, false)?.unwrap_or_else(|| Arc::clone(input)))
}

fn remap(
    predicate: Arc<DynamicFilterPhysicalExpr>,
    column: Arc<dyn PhysicalExpr>,
) -> Result<Arc<DynamicFilterPhysicalExpr>> {
    // Derived expressions share producer updates. Taking current() here would
    // capture the initial TRUE placeholder instead of the completed build domain.
    let mapped: Arc<dyn Any + Send + Sync> = predicate.with_new_children(vec![column])?;
    mapped.downcast::<DynamicFilterPhysicalExpr>().map_err(|_| {
        datafusion::common::DataFusionError::Internal(
            "Dynamic filter remapping changed type".into(),
        )
    })
}

// The right predicate belongs to a single runtime probe. Only the first
// pre-sort filter produces the bound: later filters can only shrink its output.
#[derive(Clone, Debug)]
pub(super) struct MergeBound {
    index: usize,
    op: Operator,
    buffered_is_int32: bool,
    predicate: Arc<DynamicFilterPhysicalExpr>,
}

impl MergeBound {
    fn try_new(join: &SortMergeJoinExec, sort: &SortExec) -> Option<Self> {
        if SortInputCoalesceExec::unwrap_input(sort.input()).is::<DynamicFilterExec>()
            || sort.input().output_partitioning().partition_count() != 1
        {
            return None;
        }
        let filter = join.filter().as_ref()?;
        let cmp = filter.expression().downcast_ref::<BinaryExpr>()?;
        // Normalize to buffered OP streamed, using the join filter's column mapping.
        let source = |expr: &Arc<dyn PhysicalExpr>| {
            let raw = expr.downcast_ref::<Cast>().map_or(expr, |c| &c.child);
            let col = raw.downcast_ref::<Column>()?;
            filter.column_indices().get(col.index())
        };
        let lhs = source(cmp.left())?;
        let rhs = source(cmp.right())?;
        let (index, right, op) = match (lhs.side, rhs.side) {
            (JoinSide::Right, JoinSide::Left) => (rhs.index, lhs.index, *cmp.op()),
            (JoinSide::Left, JoinSide::Right) => (lhs.index, rhs.index, cmp.op().swap()?),
            _ => return None,
        };
        let schema = join.right().schema();
        let field = schema.fields().get(right)?;
        if !matches!(field.data_type(), DataType::Int32 | DataType::Int64)
            || !matches!(
                join.left().schema().fields().get(index)?.data_type(),
                DataType::Int32 | DataType::Int64
            )
        {
            return None;
        }
        let column = Arc::new(Column::new(field.name(), right));
        Some(Self {
            index,
            op,
            buffered_is_int32: field.data_type() == &DataType::Int32,
            predicate: Arc::new(DynamicFilterPhysicalExpr::new(vec![column], lit(true))),
        })
    }

    pub(super) fn track(&self, mut input: SendableRecordBatchStream) -> SendableRecordBatchStream {
        let schema = input.schema();
        let Self {
            index,
            op,
            buffered_is_int32,
            predicate,
        } = self.clone();
        let upper = matches!(op, Operator::Lt | Operator::LtEq);
        let stream = async_try_stream(move |mut out| async move {
            let mut limit = None;
            while let Some(batch) = input.try_next().await? {
                let values = batch.column(index);
                let extreme = match (values.data_type(), upper) {
                    (DataType::Int32, true) => {
                        max(values.as_primitive::<Int32Type>()).map(i64::from)
                    }
                    (DataType::Int32, false) => {
                        min(values.as_primitive::<Int32Type>()).map(i64::from)
                    }
                    (DataType::Int64, true) => max(values.as_primitive::<Int64Type>()),
                    (DataType::Int64, false) => min(values.as_primitive::<Int64Type>()),
                    _ => return internal_err!("Unexpected merge bound type"),
                };
                if let Some(value) = extreme {
                    let previous = limit.unwrap_or(value);
                    limit = Some(if upper {
                        value.max(previous)
                    } else {
                        value.min(previous)
                    });
                }
                out.emit(batch).await;
            }
            // A later batch could loosen the bound. Keep TRUE until clean EOF,
            // including when the probe is cancelled or the input fails.
            let Some(limit) = limit else { return Ok(()) };
            let literal = if buffered_is_int32 {
                match i32::try_from(limit) {
                    Ok(value) => lit(value),
                    // Outside the INT range either every non-null value or none can match.
                    Err(_) => {
                        let all_match = if upper {
                            limit > i64::from(i32::MAX)
                        } else {
                            limit < i64::from(i32::MIN)
                        };
                        return predicate.update(lit(all_match));
                    }
                }
            } else {
                lit(limit)
            };
            predicate.update(Arc::new(BinaryExpr::new(
                Arc::clone(predicate.children()[0]),
                op,
                literal,
            )))
        });
        Box::pin(RecordBatchStreamAdapter::new(schema, stream))
    }
}

// Filtering before the merge can suppress evaluation of a residual, or end
// the other input early. Any residual must be a total comparison, and both
// inputs must have no user expressions left to evaluate.
fn merge_probe(join: &SortMergeJoinExec, output: usize) -> Option<(&SortExec, usize)> {
    if join.join_type() != JoinType::Inner || join.null_equality != NullEquality::NullEqualsNothing
    {
        return None;
    }
    let [(left, right)] = join.on() else {
        return None;
    };
    let left_sort = join.left().downcast_ref::<SortExec>()?;
    let right_sort = UnorderedInputExec::unwrap_input(join.right()).downcast_ref::<SortExec>()?;
    let mut bound = None;
    for (sort, key, probe) in [(left_sort, left, true), (right_sort, right, false)] {
        let mut input = SortInputCoalesceExec::unwrap_input(sort.input());
        while let Some(previous) = input.downcast_ref::<DynamicFilterExec>() {
            if probe && previous.preserve_nonempty {
                if let Some(producer) = &previous.merge_bound {
                    bound = Some(&producer.predicate);
                }
            } else if probe
                || !bound
                    .take()
                    .is_some_and(|p| Arc::ptr_eq(p, &previous.predicate))
            {
                return None;
            }
            input = &previous.input;
        }
        let source = input;
        // SortExec can pass an already ordered stream through without
        // consuming it. Only a blocking sort surfaces all input errors.
        if sort
            .input()
            .equivalence_properties()
            .ordering_satisfy(sort.expr().clone())
            .ok()?
            || sort.fetch().is_some()
            || sort.expr().len() != 1
            || !sort.expr().first().expr.eq(key)
            || !key.is::<Column>()
            || !key.data_type(&input.schema()).ok()?.is_signed_integer()
            || !(source.is::<ScanExec>()
                || source.is::<ShuffleScanExec>()
                || source.downcast_ref::<DataSourceExec>().is_some_and(|scan| {
                    scan.data_source()
                        .downcast_ref::<MemorySourceConfig>()
                        .is_some()
                }))
        {
            return None;
        }
    }
    if let Some(filter) = join.filter() {
        let cmp = filter.expression().downcast_ref::<BinaryExpr>()?;
        if !matches!(
            cmp.op(),
            Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq
        ) {
            return None;
        }
        let schema = filter.schema();
        for expr in [cmp.left(), cmp.right()] {
            if let Some(cast) = expr.downcast_ref::<Cast>() {
                if cast.data_type != DataType::Int64
                    || !cast.child.is::<Column>()
                    || cast.child.data_type(schema).ok()? != DataType::Int32
                {
                    return None;
                }
            } else if !expr.is::<Column>() || !expr.data_type(schema).ok()?.is_signed_integer() {
                return None;
            }
        }
        if cmp.left().data_type(schema).ok()? != cmp.right().data_type(schema).ok()? {
            return None;
        }
    }
    let index = match &join.projection {
        Some(cols) => *cols.get(output)?,
        None => output,
    };
    (index < join.left().schema().fields().len()).then_some((left_sort, index))
}

fn wrap_sort_input(
    sort: &Arc<dyn ExecutionPlan>,
    wrap: impl FnOnce(Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let sort_exec = sort
        .downcast_ref::<SortExec>()
        .ok_or_else(|| datafusion::common::DataFusionError::Internal("Expected SortExec".into()))?;
    let sort_input = sort_exec.input();
    // Keep any input coalescer above the filter so dropped rows are not copied
    // and surviving rows can still be coalesced before sorting.
    let new_input = if sort_input.is::<SortInputCoalesceExec>() {
        let inner = Arc::clone(SortInputCoalesceExec::unwrap_input(sort_input));
        Arc::clone(sort_input).replace_children(
            vec![wrap(inner)],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Keep),
        )?
    } else {
        wrap(Arc::clone(sort_input))
    };
    Arc::clone(sort).replace_children(
        vec![new_input],
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Keep),
    )
}

fn place(
    input: &Arc<dyn ExecutionPlan>,
    predicate: Arc<DynamicFilterPhysicalExpr>,
    metrics: &ExecutionPlanMetricsSet,
    allow_merge: bool,
    crossed_join: bool,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let children = predicate.children();
    let [key] = children.as_slice() else {
        return internal_err!("Early join filtering requires one key");
    };
    let Some(key) = key.downcast_ref::<Column>() else {
        return internal_err!("Early join filtering requires a column key");
    };
    if input.fetch().is_none() {
        if let Some(join) = input.downcast_ref::<DynamicFilterJoinExec>() {
            let template = join.template();
            // This wrapper is already limited to ordinary inner, single-key joins.
            // Do not skip fallible join residuals, or guess an embedded projection.
            if template.filter().is_none() && !template.contains_projection() {
                let build_columns = template.left().schema().fields().len();
                if let Some(index) = key.index().checked_sub(build_columns) {
                    if let Some(field) = template.right().schema().fields().get(index) {
                        let mapped = remap(
                            Arc::clone(&predicate),
                            Arc::new(Column::new(field.name(), index)),
                        )?;
                        if let Some(probe) =
                            place(template.right(), mapped, metrics, allow_merge, true)?
                        {
                            return Ok(Some(join.with_execution_probe(probe)?));
                        }
                    }
                }
            }
        } else if let Some(join) = input
            .downcast_ref::<SortMergeJoinExec>()
            .filter(|_| allow_merge)
        {
            if let Some((sort, index)) = merge_probe(join, key.index()) {
                let schema = join.left().schema();
                let column = Arc::new(Column::new(schema.field(index).name(), index));
                let mapped = remap(Arc::clone(&predicate), column)?;
                // Clone the merge to preserve its Spark counters. SortExec and
                // SortInputCoalesceExec already share counters when replacing their input.
                let mut filtered = join.clone();
                let merge_bound = MergeBound::try_new(join, sort);
                if let Some(bound) = &merge_bound {
                    let bound_pred = Arc::clone(&bound.predicate);
                    let bound_metrics = metrics.clone();
                    let buffered_sort = UnorderedInputExec::unwrap_input(join.right());
                    let filtered_sort = wrap_sort_input(buffered_sort, |inner| {
                        Arc::new(DynamicFilterExec::new(
                            inner,
                            bound_pred,
                            bound_metrics,
                            "dynamic_filter_merge",
                        ))
                    })?;
                    filtered.right = if join.right().is::<UnorderedInputExec>() {
                        Arc::new(UnorderedInputExec::new(filtered_sort))
                    } else {
                        filtered_sort
                    };
                }
                let consumer_metrics = metrics.clone();
                filtered.left = wrap_sort_input(join.left(), |inner| {
                    // Tiny shuffle batches can match twice before selective batches
                    // arrive. Do not use the two-batch bypass before a blocking sort.
                    let mut consumer = DynamicFilterExec::new(
                        inner,
                        mapped,
                        consumer_metrics,
                        "dynamic_filter_early",
                    );
                    consumer.preserve_nonempty = true;
                    consumer.merge_bound = merge_bound;
                    Arc::new(consumer)
                })?;
                return Ok(Some(Arc::new(filtered)));
            }
        } else if let Some(projection) = input.downcast_ref::<CometProjectionExec>() {
            let exprs = projection.projection().expr();
            // Even an unrelated computed expression may fail or be stateful.
            if exprs.iter().all(|expr| expr.expr.is::<Column>()) {
                if let Some(expr) = exprs.get(key.index()) {
                    let mapped = remap(Arc::clone(&predicate), Arc::clone(&expr.expr))?;
                    if let Some(child) = place(
                        projection.input(),
                        mapped,
                        metrics,
                        allow_merge,
                        crossed_join,
                    )? {
                        return Ok(Some(projection.with_execution_input(child)?));
                    }
                }
            }
        } else if let Some(filter) = input.downcast_ref::<CometFilterExec>() {
            // Runtime-filter pushdown permission controls reader pruning only;
            // it must not relax the expression barriers for early consumers.
            // Once below a join, leave the terminal consumer above Spark's
            // inferred null checks. Rejected nulls otherwise make an unselective
            // ancestor look selective and prevent adaptive bypass. Early consumers
            // do not prune readers, so descending farther offers no I/O benefit.
            if !crossed_join
                && !filter.has_projection()
                && is_direct_column_null_checks(filter.predicate())
            {
                if let Some(child) = place(
                    filter.input(),
                    Arc::clone(&predicate),
                    metrics,
                    allow_merge,
                    crossed_join,
                )? {
                    return Ok(Some(filter.with_execution_input(child)?));
                }
            }
        } else if let Some(filter) = input.downcast_ref::<DynamicFilterExec>() {
            if let Some(child) = place(
                &filter.input,
                Arc::clone(&predicate),
                metrics,
                allow_merge,
                crossed_join,
            )? {
                return Ok(Some(filter.with_execution_input(child)));
            }
        }
    }
    // A terminal consumer is useful only after crossing a join. Above other
    // boundaries the existing final consumer already performs the same work.
    Ok(crossed_join.then(|| {
        Arc::new(
            DynamicFilterExec::new(
                Arc::clone(input),
                predicate,
                metrics.clone(),
                "dynamic_filter_early",
            )
            .adaptive(),
        ) as Arc<dyn ExecutionPlan>
    }))
}
