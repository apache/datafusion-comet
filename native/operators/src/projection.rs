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

//! [`CometProjectionExec`], a DataFusion projection backed by the shared [MetricOwningExec]
//! adapter, and [`ExplodeProjectionExec`], which projects the rest of an exploded input row
//! before it returns rows from it.

use std::collections::VecDeque;
use std::sync::Arc;

use arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::utils::memory::RecordBatchMemoryCounter;
use datafusion::common::{internal_err, Result};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::projection::Projector;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet, RecordOutput,
};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
};
use futures::{stream, TryStreamExt};

use crate::explode::{ExplodeExec, ExplodeStream};
use crate::metric_owning::{MetricOwningExec, UnaryExec};

pub type CometProjectionExec = MetricOwningExec<ProjectionExec>;

impl UnaryExec for ProjectionExec {
    type Settings = ();

    fn input(&self) -> &Arc<dyn ExecutionPlan> {
        ProjectionExec::input(self)
    }
}

impl CometProjectionExec {
    pub fn projection(&self) -> &ProjectionExec {
        self.inner()
    }
}

/// Evaluate a projection through the end of the fetched explode row, even if it spans batches.
#[derive(Debug)]
pub struct ExplodeProjectionExec {
    project: ProjectionExec,
    fetch: usize,
    metrics: ExecutionPlanMetricsSet,
}

impl ExplodeProjectionExec {
    pub fn wrap(project: ProjectionExec) -> Arc<dyn ExecutionPlan> {
        match project
            .input()
            .downcast_ref::<ExplodeExec>()
            .and_then(ExplodeExec::source_row_fetch)
        {
            Some(fetch) => Arc::new(Self {
                project,
                fetch,
                metrics: ExecutionPlanMetricsSet::new(),
            }),
            None => Arc::new(project),
        }
    }
}

impl DisplayAs for ExplodeProjectionExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "FinishExplodeRow(fetch={}): ", self.fetch)?;
        self.project.fmt_as(t, f)
    }
}

impl ExecutionPlan for ExplodeProjectionExec {
    fn name(&self) -> &str {
        "ExplodeProjectionExec"
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.project.children()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.project.properties()
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        self.project.apply_expressions(f)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [child] = children.as_slice() else {
            return internal_err!("ExplodeProjectionExec expects one child");
        };
        if child
            .downcast_ref::<ExplodeExec>()
            .and_then(ExplodeExec::source_row_fetch)
            != Some(self.fetch)
        {
            return internal_err!("ExplodeProjectionExec lost its bounded explode input");
        }
        Ok(Self::wrap(ProjectionExec::try_new(
            self.project.expr().iter().cloned(),
            Arc::clone(child),
        )?))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let Some(explode) = self.project.input().downcast_ref::<ExplodeExec>() else {
            return internal_err!("Expected an explode below the projection");
        };
        let projector = self
            .project
            .projection_expr()
            .make_projector(&explode.schema())?
            .with_metrics(&self.metrics, partition);
        let reservation = MemoryConsumer::new(format!("ExplodeProjectionExec[{partition}]"))
            .register(context.memory_pool());
        let state = ExplodeProjectionStream {
            input: explode.explode_stream(partition, context)?,
            projector,
            remaining: self.fetch,
            buffered: VecDeque::new(),
            buffered_memory: RecordBatchMemoryCounter::new(),
            reservation,
            metrics: BaselineMetrics::new(&self.metrics, partition),
        };
        let output = stream::try_unfold(state, |mut state| async move {
            let batch = state.next_batch().await?;
            if let Some(batch) = &batch {
                batch.record_output(&state.metrics);
            }
            Ok(batch.map(|batch| (batch, state)))
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            output,
        )))
    }
}

struct ExplodeProjectionStream {
    input: ExplodeStream,
    projector: Projector,
    remaining: usize,
    /// Exploded rows the limit takes from an array that spans chunks, held until the whole array
    /// has been projected without an error.
    buffered: VecDeque<RecordBatch>,
    /// The batches in `buffered` can be slices of the same buffers, so each buffer is counted
    /// once, and the reservation is freed when `buffered` empties.
    buffered_memory: RecordBatchMemoryCounter,
    reservation: MemoryReservation,
    metrics: BaselineMetrics,
}

impl ExplodeProjectionStream {
    async fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        if self.buffered.is_empty() && self.remaining > 0 {
            loop {
                let Some(chunk) = self.input.try_next().await? else {
                    return Ok(None);
                };
                let timer = self.metrics.elapsed_compute().timer();
                let projected = self.projector.project_batch(&chunk)?;
                timer.done();
                let continued = self.input.inside_source_row();
                let keep = self.remaining.min(projected.num_rows());
                self.remaining -= keep;
                if keep > 0 {
                    if !continued && self.buffered.is_empty() {
                        return Ok(Some(projected.slice(0, keep)));
                    }
                    // Hold the exploded rows rather than their projection, which can be much
                    // larger, and project them again once the rest of the array has passed.
                    let rows = chunk.slice(0, keep);
                    self.reservation
                        .try_grow(self.buffered_memory.count_batch(&rows))?;
                    self.buffered.push_back(rows);
                }
                if !continued {
                    break;
                }
            }
        }
        let batch = match self.buffered.pop_front() {
            Some(rows) => {
                let timer = self.metrics.elapsed_compute().timer();
                let projected = self.projector.project_batch(&rows)?;
                timer.done();
                Some(projected)
            }
            None => None,
        };
        if self.buffered.is_empty() {
            self.reservation.free();
            self.buffered_memory = RecordBatchMemoryCounter::new();
        }
        Ok(batch)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int32Array;
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use datafusion::common::stats::Precision;
    use datafusion::common::tree_node::TreeNodeRecursion;
    use datafusion::common::Result;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{binary, col, lit};
    use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};

    fn projection() -> Result<ProjectionExec> {
        let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int32, false)]));
        let partitions = [1..11, 11..41]
            .into_iter()
            .map(|values| {
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(Int32Array::from_iter_values(values))],
                )
                .map(|batch| vec![batch])
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let input = MemorySourceConfig::try_new_exec(&partitions, Arc::clone(&schema), None)?;
        ProjectionExec::try_new(
            vec![
                (
                    binary(col("key", &schema)?, Operator::Plus, lit(5i32), &schema)?,
                    "offset".into(),
                ),
                (col("key", &schema)?, "key".into()),
            ],
            input,
        )
    }

    #[test]
    fn expression_visitor_preserves_roots_and_recursion() -> Result<()> {
        let wrapper = CometProjectionExec::from_datafusion(projection()?);
        assert_eq!(wrapper.projection().expr()[0].expr.children().len(), 2);
        for recursion in [TreeNodeRecursion::Continue, TreeNodeRecursion::Stop] {
            let mut visits = 0;
            let result = wrapper.apply_expressions(&mut |expression| {
                assert!(Arc::ptr_eq(
                    expression,
                    &wrapper.projection().expr()[visits].expr
                ));
                visits += 1;
                Ok(recursion)
            })?;
            assert_eq!(
                visits,
                if recursion == TreeNodeRecursion::Stop {
                    1
                } else {
                    2
                }
            );
            assert_eq!(result, recursion);
        }
        Ok(())
    }

    #[test]
    fn statistics_match_datafusion_for_each_partition() -> Result<()> {
        let projection = projection()?;
        let wrapper = CometProjectionExec::from_datafusion(projection.clone());
        let context = StatisticsContext::new();
        let mut row_counts = Vec::new();
        for partition in [None, Some(0), Some(1)] {
            let args = StatisticsArgs::new().with_partition(partition);
            let expected = context.compute(&projection, &args)?;
            let actual = context.compute(&wrapper, &args)?;
            assert_eq!(actual, expected);
            assert_ne!(actual.num_rows, Precision::Absent);
            row_counts.push(actual.num_rows);
        }
        assert_ne!(row_counts[0], row_counts[1]);
        assert_ne!(row_counts[1], row_counts[2]);
        Ok(())
    }

    #[tokio::test]
    async fn split_row_counts_shared_buffers_once() -> Result<()> {
        use crate::explode::tests::{explode_plan, list_batch};
        use datafusion::common::NullHandling;
        use datafusion::execution::runtime_env::RuntimeEnvBuilder;
        use datafusion::prelude::SessionConfig;

        // One array of a million elements, in 1024-row chunks. The projection holds the chunks
        // the limit keeps until the array ends, and their `l` columns share buffers.
        let batch = list_batch(&[Some(1_000_000)]);
        let child = MemorySourceConfig::try_new_exec(&[vec![batch.clone()]], batch.schema(), None)?;
        let explode =
            explode_plan(child, NullHandling::Drop)?.with_source_row_fetch(Some(100_000))?;
        let schema = explode.schema();
        let plus_one = binary(col("l", &schema)?, Operator::Plus, lit(1i32), &schema)?;
        let project = ProjectionExec::try_new(
            [
                (col("l", &schema)?, String::from("l")),
                (plus_one, String::from("x")),
            ],
            Arc::new(explode),
        )?;
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_limit(16 * 1024 * 1024, 1.0)
            .build_arc()?;
        let ctx = Arc::new(
            TaskContext::default()
                .with_session_config(SessionConfig::new().with_batch_size(1024))
                .with_runtime(runtime),
        );
        let batches = ExplodeProjectionExec::wrap(project)
            .execute(0, ctx)?
            .try_collect::<Vec<_>>()
            .await?;
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            100_000
        );
        Ok(())
    }

    #[tokio::test]
    async fn split_row_holds_exploded_rows_not_their_projection() -> Result<()> {
        use crate::explode::tests::{explode_plan, list_batch};
        use datafusion::common::NullHandling;
        use datafusion::execution::runtime_env::RuntimeEnvBuilder;
        use datafusion::prelude::SessionConfig;

        // One array of 32768 elements in 256-row chunks, and a limit that takes half of it. Each
        // projected chunk has 64 new columns, 64 KiB, so holding the projected half would take
        // 4 MiB. The exploded rows share the array's 128 KiB of values.
        let batch = list_batch(&[Some(32_768)]);
        let child = MemorySourceConfig::try_new_exec(&[vec![batch.clone()]], batch.schema(), None)?;
        let explode =
            explode_plan(child, NullHandling::Drop)?.with_source_row_fetch(Some(16_384))?;
        let schema = explode.schema();
        let columns = (0..64)
            .map(|k| {
                let column = binary(col("l", &schema)?, Operator::Plus, lit(k), &schema)?;
                Ok((column, format!("c{k}")))
            })
            .collect::<Result<Vec<_>>>()?;
        let project = ProjectionExec::try_new(columns, Arc::new(explode))?;
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_limit(1024 * 1024, 1.0)
            .build_arc()?;
        let ctx = Arc::new(
            TaskContext::default()
                .with_session_config(SessionConfig::new().with_batch_size(256))
                .with_runtime(runtime),
        );
        let batches = ExplodeProjectionExec::wrap(project)
            .execute(0, ctx)?
            .try_collect::<Vec<_>>()
            .await?;
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            16_384
        );
        Ok(())
    }

    #[tokio::test]
    async fn projection_checks_a_split_row_before_yielding() -> Result<()> {
        use crate::explode::tests::{explode_plan, list_batch};
        use datafusion::common::NullHandling;
        use datafusion::prelude::SessionConfig;
        use futures::StreamExt;

        let batch = list_batch(&[Some(3), Some(2)]);
        let child = MemorySourceConfig::try_new_exec(&[vec![batch.clone()]], batch.schema(), None)?;
        let explode = explode_plan(child, NullHandling::Drop)?.with_source_row_fetch(Some(4))?;
        let schema = explode.schema();
        let divisor = binary(lit(2i32), Operator::Minus, col("l", &schema)?, &schema)?;
        let division = binary(lit(1i32), Operator::Divide, divisor, &schema)?;
        let project = ProjectionExec::try_new([(division, String::from("x"))], Arc::new(explode))?;
        let ctx = Arc::new(
            TaskContext::default().with_session_config(SessionConfig::new().with_batch_size(2)),
        );
        let mut output = ExplodeProjectionExec::wrap(project).execute(0, ctx)?;
        assert!(output.next().await.unwrap().is_err());
        assert!(output.next().await.is_none());
        Ok(())
    }
}
