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

//! Runtime-filter wiring and shared filtering of decoded batches.

mod early;
mod join;
mod min_max;
mod parquet_reader;
mod topk;

#[cfg(test)]
mod test_utils;

pub(crate) use join::DynamicFilterJoinExec;
pub(crate) use min_max::MinMaxReaderFilterExec;
pub(crate) use topk::TopKReaderFilterExec;

use std::fmt::Formatter;
use std::sync::Arc;

use arrow::compute::filter_record_batch;
use datafusion::common::cast::as_boolean_array;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{internal_err, Result, ScalarValue};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::ColumnarValue;
use datafusion::physical_expr::expressions::{lit, Column, DynamicFilterPhysicalExpr};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::execution_plan::CardinalityEffect;
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricBuilder, MetricsSet};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    apply_expression_roots, ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan,
    PlanProperties, ReplaceChildrenOptions, SendableRecordBatchStream,
};
use futures::StreamExt;

/// Execute an owned runtime plan, retaining its metric handles but releasing its
/// predicates and buffers when the returned stream finishes or is dropped.
fn execute_runtime_plan(
    plan: Arc<dyn ExecutionPlan>,
    partition: usize,
    context: Arc<TaskContext>,
    metrics: &ExecutionPlanMetricsSet,
) -> Result<SendableRecordBatchStream> {
    let schema = plan.schema();
    let result = plan.execute(partition, context);
    // Runtime operators register their metrics synchronously in execute(). Keep
    // the live counters, including on error, without retaining the runtime plan.
    for metric in plan.metrics().unwrap_or_default().iter() {
        metrics.register(Arc::clone(metric));
    }
    drop(plan);
    let input = result?;
    // Release the input at EOF or error even if the caller retains the exhausted
    // stream. Cancellation drops this stream and its input together.
    let stream = futures::stream::unfold(Some(input), |input| async move {
        let mut input = input?;
        let batch = input.next().await?;
        let remaining = if batch.is_ok() { Some(input) } else { None };
        Some((batch, remaining))
    });
    Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
}

/// A task-local consumer of a live runtime predicate.
#[derive(Debug, Clone)]
pub(crate) struct DynamicFilterExec {
    input: Arc<dyn ExecutionPlan>,
    predicate: Arc<DynamicFilterPhysicalExpr>,
    metrics: ExecutionPlanMetricsSet,
    metric_prefix: &'static str,
    adaptive: bool,
    preserve_nonempty: bool,
    merge_bound: Option<early::MergeBound>,
}

impl DynamicFilterExec {
    pub(super) fn new(
        input: Arc<dyn ExecutionPlan>,
        predicate: Arc<DynamicFilterPhysicalExpr>,
        metrics: ExecutionPlanMetricsSet,
        metric_prefix: &'static str,
    ) -> Self {
        Self {
            input,
            predicate,
            metrics,
            metric_prefix,
            adaptive: false,
            preserve_nonempty: false,
            merge_bound: None,
        }
    }

    fn adaptive(mut self) -> Self {
        self.adaptive = true;
        self
    }

    fn with_execution_input(&self, input: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        Arc::new(Self {
            input,
            ..self.clone()
        })
    }
}

impl DisplayAs for DynamicFilterExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "CometDynamicFilterExec")
    }
}

impl ExecutionPlan for DynamicFilterExec {
    fn name(&self) -> &str {
        "CometDynamicFilterExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        // Removing rows preserves the input's schema, ordering and partitioning.
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        apply_expression_roots([Arc::clone(&self.predicate) as Arc<dyn PhysicalExpr>], f)
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::LowerEqual
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn replace_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return internal_err!("CometDynamicFilterExec requires one child");
        }
        Ok(Arc::new(Self {
            input: children.remove(0),
            metrics: ExecutionPlanMetricsSet::new(),
            merge_bound: None,
            ..self.as_ref().clone()
        }))
    }

    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        // HashJoinExec resets its producer on reexecution. Never retain a previous
        // build's domain in the consumer. A reset plan safely bypasses filtering;
        // ordinary Spark task attempts each construct a fresh, connected plan.
        let predicate = Arc::new(DynamicFilterPhysicalExpr::new(
            self.predicate.children().into_iter().cloned().collect(),
            lit(true),
        ));
        Ok(Arc::new(Self {
            predicate,
            metrics: ExecutionPlanMetricsSet::new(),
            merge_bound: None,
            ..self.as_ref().clone()
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let children = self.predicate.children();
        let [key] = children.as_slice() else {
            return internal_err!("CometDynamicFilterExec requires one join-key column");
        };
        let Some(key) = key.downcast_ref::<Column>() else {
            return internal_err!("CometDynamicFilterExec requires a direct join-key column");
        };
        let key_index = key.index();
        let predicate = Arc::clone(&self.predicate)
            .with_new_children(vec![Arc::new(Column::new(key.name(), 0))])?;
        let input = self.input.execute(partition, context)?;
        let evaluated = MetricBuilder::new(&self.metrics)
            .counter(format!("{}_rows_evaluated", self.metric_prefix), partition);
        let pruned = MetricBuilder::new(&self.metrics)
            .counter(format!("{}_rows_pruned", self.metric_prefix), partition);
        let bypassed = MetricBuilder::new(&self.metrics)
            .counter(format!("{}_rows_bypassed", self.metric_prefix), partition);
        // Only dedicated metrics: merging this helper into the Spark join must not
        // add its input/output counts or elapsed time to the join's existing metrics.
        let eval_time = MetricBuilder::new(&self.metrics)
            .subset_time(format!("{}_eval_time", self.metric_prefix), partition);
        // Early filtering duplicates the final consumer. Stop that extra work after
        // two nonempty evaluated batches remove nothing. The downstream join still
        // verifies every row, so later selectivity changes only lose an optimization.
        // Exact zero avoids a workload-specific break-even ratio: even a small
        // reduction may save substantial work in an intermediate join. Permanent
        // bypass bounds duplicate evaluation; clustered inputs may lose later
        // pruning, but the final consumer preserves correctness. Resampling and
        // ratio thresholds would need workload evidence before adding more policy.
        // Keep this decision per stream; an inactive TRUE placeholder is not a sample.
        // An inner merge join never polls the buffered sort if its streamed
        // side is empty. Keep one otherwise rejected
        // row if necessary so the sort still reports input errors. The final
        // hash join checks that row like any other false positive.
        let mut preserve_nonempty = self.preserve_nonempty;
        let adaptive = self.adaptive;
        let mut unselective_batches = 0;
        let stream = input.map(move |batch| {
            let batch = batch?;
            let retain_one = preserve_nonempty && batch.num_rows() != 0;
            preserve_nonempty &= batch.num_rows() == 0;
            if adaptive && unselective_batches >= 2 {
                bypassed.add(batch.num_rows());
                return Ok(batch);
            }
            let _timer = eval_time.timer();
            // AND may prefilter its input before evaluating hash membership. A
            // zero-copy key projection keeps payload columns out of that temporary
            // batch. The remapped expression still observes live producer updates.
            let key_batch = batch.project(&[key_index])?;
            match predicate.evaluate(&key_batch)? {
                // DataFusion leaves this placeholder unchanged until the complete
                // build is available, or if it declines to populate the filter.
                ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))) => {
                    bypassed.add(batch.num_rows());
                    Ok(batch)
                }
                ColumnarValue::Scalar(ScalarValue::Boolean(Some(false) | None)) => {
                    if adaptive {
                        unselective_batches = 0;
                    }
                    evaluated.add(batch.num_rows());
                    let kept = usize::from(retain_one);
                    pruned.add(batch.num_rows() - kept);
                    Ok(batch.slice(0, kept))
                }
                ColumnarValue::Array(mask) => {
                    let mut filtered = filter_record_batch(&batch, as_boolean_array(&mask)?)?;
                    if retain_one && filtered.num_rows() == 0 {
                        filtered = batch.slice(0, 1);
                    }
                    if adaptive && batch.num_rows() > 0 {
                        unselective_batches = if filtered.num_rows() == batch.num_rows() {
                            unselective_batches + 1
                        } else {
                            0
                        };
                    }
                    evaluated.add(batch.num_rows());
                    pruned.add(batch.num_rows() - filtered.num_rows());
                    Ok(filtered)
                }
                _ => internal_err!("Join dynamic filter must evaluate to a Boolean"),
            }
        });
        // Return even empty batches. Each poll consumes at most one input batch,
        // so a selective filter cannot drain a ready input in an unbounded loop.
        let stream: SendableRecordBatchStream =
            Box::pin(RecordBatchStreamAdapter::new(self.schema(), stream));
        Ok(match &self.merge_bound {
            Some(bound) => bound.track(stream),
            None => stream,
        })
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

#[cfg(test)]
mod tests;
