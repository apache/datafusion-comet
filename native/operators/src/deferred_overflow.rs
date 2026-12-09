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

//! Preserve buffered output before a later Spark reader batch fails.

use std::{fmt, sync::Arc, task::Poll};

use datafusion::common::{
    internal_err, tree_node::TreeNodeRecursion, DataFusionError, Result, Statistics,
};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::distribution_requirements::InputDistributionRequirements;
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::statistics::{ChildStats, StatisticsArgs};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties,
    ReplaceChildrenOptions, SendableRecordBatchStream,
};
use datafusion_comet_common::{error_chain, SparkError};
use futures::{future, stream, StreamExt};
use parking_lot::Mutex;

/// DataFusion flushes buffered filter and join results at EOF but propagates
/// errors immediately. Let a short consumer take earlier results before raising
/// a later Spark batch's overflow. Only use this when EOF cannot produce extra rows.
pub fn defer_timestamp_overflow(
    input: Arc<dyn ExecutionPlan>,
    execute: impl FnOnce(Arc<dyn ExecutionPlan>) -> Result<SendableRecordBatchStream>,
) -> Result<SendableRecordBatchStream> {
    let overflow = Arc::new(Mutex::new(None));
    let output = execute(Arc::new(DeferOverflowInput {
        input,
        overflow: Arc::clone(&overflow),
    }))?;
    let tail = stream::poll_fn(move |_| Poll::Ready(overflow.lock().take().map(Err)));
    Ok(Box::pin(RecordBatchStreamAdapter::new(
        output.schema(),
        output.chain(tail),
    )))
}

#[derive(Debug)]
struct DeferOverflowInput {
    input: Arc<dyn ExecutionPlan>,
    overflow: Arc<Mutex<Option<DataFusionError>>>,
}

impl DisplayAs for DeferOverflowInput {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl ExecutionPlan for DeferOverflowInput {
    fn name(&self) -> &'static str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return internal_err!("DeferOverflowInput requires one child");
        }
        Ok(Arc::new(Self {
            input: children.remove(0),
            overflow: Arc::clone(&self.overflow),
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let input = self.input.execute(partition, context)?;
        let overflow = Arc::clone(&self.overflow);
        let stream = input.scan((), move |_, item| {
            future::ready(match item {
                Err(error) if is_aligned_overflow(&error) => {
                    *overflow.lock() = Some(error);
                    None
                }
                other => Some(other),
            })
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }
}

fn is_aligned_overflow(error: &DataFusionError) -> bool {
    error_chain(error).any(|e| {
        matches!(
            e.downcast_ref::<SparkError>(),
            Some(SparkError::ParquetTimestampOverflow {
                batch_aligned: true,
                ..
            })
        )
    })
}

/// A hash or nested-loop join whose output depends only on the probe rows
/// already seen. Its physical right input is the probe after any input swap.
#[derive(Debug)]
pub struct DrainProbeExec {
    join: Arc<dyn ExecutionPlan>,
    metrics: ExecutionPlanMetricsSet,
}

impl DrainProbeExec {
    pub fn new(join: Arc<dyn ExecutionPlan>) -> Self {
        Self {
            join,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }
}

impl DisplayAs for DrainProbeExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        self.join.fmt_as(t, f)
    }
}

impl ExecutionPlan for DrainProbeExec {
    fn name(&self) -> &str {
        self.join.name()
    }

    // Keep the physical join visible to Comet's probe ordering checks.
    fn downcast_delegate(&self) -> Option<&dyn ExecutionPlan> {
        Some(self.join.as_ref())
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.join.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.join.children()
    }

    fn input_distribution_requirements(&self) -> InputDistributionRequirements {
        self.join.input_distribution_requirements()
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        self.join.maintains_input_order()
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        self.join.child_stats_requests(partition)
    }

    fn statistics_from_inputs(
        &self,
        inputs: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        self.join.statistics_from_inputs(inputs, args)
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        self.join.apply_expressions(f)
    }

    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let join = Arc::clone(&self.join).replace_children(children, options)?;
        Ok(Arc::new(Self::new(join)))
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

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let children = self.join.children();
        let [build, probe] = children.as_slice() else {
            return internal_err!("DrainProbeExec requires a binary join");
        };
        defer_timestamp_overflow(Arc::clone(probe), |probe| {
            let join = Arc::clone(&self.join).reset_state()?.replace_children(
                vec![Arc::clone(build), probe],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Keep),
            )?;
            let result = join.execute(partition, context);
            for metric in join.metrics().unwrap_or_default().iter() {
                self.metrics.register(Arc::clone(metric));
            }
            result
        })
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}
