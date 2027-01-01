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

//! An input whose order is hidden from the operator above it.

use std::fmt::Formatter;
use std::sync::Arc;

use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{internal_err, Result, Statistics};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::execution_plan::CardinalityEffect;
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::statistics::{ChildStats, StatisticsArgs};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
    SendableRecordBatchStream,
};

/// Passes `input` through unchanged and reports no order for it.
///
/// DataFusion before 57 reports a sort-merge join's output as ordered by the streamed side's order
/// followed by the other side's (apache/datafusion#25052). Streamed rows that tie on their order
/// each repeat the other side's rows, so the second part does not hold, and a sort or window
/// above the join that trusts it leaves the rows unsorted. The planner puts this on the other
/// side's input, so the join reports only the streamed side's order. The constants and
/// equivalence classes the input knows of stay visible.
///
/// apache/datafusion#25053 fixes the join. Remove this operator once Comet uses a DataFusion
/// release that has it, which should be 57.
#[derive(Debug)]
pub struct UnorderedInputExec {
    input: Arc<dyn ExecutionPlan>,
    cache: Arc<PlanProperties>,
}

impl UnorderedInputExec {
    pub fn new(input: Arc<dyn ExecutionPlan>) -> Self {
        let input_properties = input.properties();
        let mut equivalence_properties = input.equivalence_properties().clone();
        equivalence_properties.clear_orderings();
        let cache = Arc::new(PlanProperties::new(
            equivalence_properties,
            input_properties.output_partitioning().clone(),
            input_properties.emission_type,
            input_properties.boundedness,
        ));
        Self { input, cache }
    }

    pub(super) fn unwrap_input(plan: &Arc<dyn ExecutionPlan>) -> &Arc<dyn ExecutionPlan> {
        plan.downcast_ref::<Self>()
            .map_or(plan, |wrapper| &wrapper.input)
    }
}

impl DisplayAs for UnorderedInputExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "UnorderedInputExec")
    }
}

impl ExecutionPlan for UnorderedInputExec {
    fn name(&self) -> &str {
        "UnorderedInputExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    /// The rows pass through, so the input's metrics are this operator's.
    fn metrics(&self) -> Option<MetricsSet> {
        self.input.metrics()
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        match input_stats {
            [input] => Ok(Arc::clone(input)),
            _ => internal_err!("UnorderedInputExec requires one child's statistics"),
        }
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::Equal
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return internal_err!("UnorderedInputExec requires one child");
        }
        Ok(Arc::new(Self::new(children.remove(0))))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        self.input.execute(partition, context)
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::Int32Array;
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use datafusion::common::stats::Precision;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::physical_expr::expressions::col;
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
    use datafusion::physical_plan::collect;
    use datafusion::physical_plan::sorts::sort::SortExec;
    use datafusion::physical_plan::statistics::StatisticsContext;

    use super::*;

    #[tokio::test]
    async fn hides_the_order_and_passes_statistics_and_metrics_through() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(vec![3, 1, 2]))],
        )?;
        let source = MemorySourceConfig::try_new_exec(&[vec![batch]], Arc::clone(&schema), None)?;
        let ordering = LexOrdering::new([PhysicalSortExpr::new_default(col("a", &schema)?)])
            .expect("one sort key");
        let sorted: Arc<dyn ExecutionPlan> = Arc::new(SortExec::new(ordering, source));
        let unordered: Arc<dyn ExecutionPlan> =
            Arc::new(UnorderedInputExec::new(Arc::clone(&sorted)));

        assert!(sorted.output_ordering().is_some());
        assert!(unordered.output_ordering().is_none());

        // Without `child_stats_requests`, the input's statistics would not reach this operator.
        let statistics =
            StatisticsContext::new().compute(unordered.as_ref(), &StatisticsArgs::new())?;
        assert_eq!(statistics.num_rows, Precision::Exact(3));

        collect(Arc::clone(&unordered), Arc::new(TaskContext::default())).await?;
        assert_eq!(unordered.metrics().and_then(|m| m.output_rows()), Some(3));
        Ok(())
    }
}
