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

//! Connect a hash join's completed build domain to its probe input.
//!
//! Comet does not run DataFusion's physical optimizer, which normally connects
//! dynamic-filter producers and consumers. This targeted wiring filters probe
//! batches and lets a direct Parquet reader use the same live predicate for
//! pruning. The original join verifies matches, including hash collisions.
//! This leaves Spark's operator tree and partitioning intact and does
//! not cross Spark exchanges or JVM/Arrow boundaries.

use std::fmt::Formatter;
use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{internal_datafusion_err, JoinType, NullEquality, Result, Statistics};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::expressions::{lit, Column, DynamicFilterPhysicalExpr};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::distribution_requirements::InputDistributionRequirements;
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterPushdownPhase, PushedDownPredicate,
};
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricBuilder, MetricsSet};
use datafusion::physical_plan::statistics::{ChildStats, StatisticsArgs};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties,
    PlanProperties, ReplaceChildrenOptions, SendableRecordBatchStream,
};
use futures::StreamExt;

use super::early::place_early_filter;
use super::parquet_reader::try_attach_parquet_reader_filter;
use super::DynamicFilterExec;

/// A permanent plan must not own a completed join's filter or build accumulator:
/// those can retain the hash map after its stream-owned reservation is released.
/// Keep an unexecuted template here and create the producer and consumer together
/// for each stream. Only their metric handles are retained by the Spark plan.
#[derive(Debug)]
pub(crate) struct DynamicFilterJoinExec {
    template: HashJoinExec,
    config: ConfigOptions,
    metrics: ExecutionPlanMetricsSet,
    allow_merge: bool,
}

/// Per-execution join state. The permanent plan keeps no live filter; this value
/// records whether this execution also connected its filter to the Parquet reader.
struct RuntimeDynamicFilterJoin {
    join: HashJoinExec,
    reader_filter_attached: bool,
}

impl DynamicFilterJoinExec {
    /// Return no wrapper when the join cannot safely use a runtime filter.
    pub(crate) fn try_new(join: &HashJoinExec, config: &ConfigOptions) -> Result<Option<Self>> {
        if let Some(reason) = ineligible_reason(join, config)? {
            log::debug!("Join dynamic filter skipped: {reason}");
            return Ok(None);
        }
        Ok(Some(Self::new(join, config.clone())?))
    }

    fn new(join: &HashJoinExec, config: ConfigOptions) -> Result<Self> {
        Ok(Self {
            template: join.builder().reset_state().build()?,
            config,
            metrics: ExecutionPlanMetricsSet::new(),
            allow_merge: false,
        })
    }

    pub(crate) fn with_merge_filtering(mut self, enabled: bool) -> Self {
        self.allow_merge = enabled;
        self
    }

    pub(super) fn template(&self) -> &HashJoinExec {
        &self.template
    }

    pub(super) fn with_execution_probe(
        &self,
        probe: Arc<dyn ExecutionPlan>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self {
            template: self
                .template
                .builder()
                .reset_state()
                .with_new_children(vec![Arc::clone(self.template.left()), probe])?
                .build()?,
            config: self.config.clone(),
            metrics: self.metrics.clone(),
            allow_merge: self.allow_merge,
        }))
    }

    fn build_runtime_join(&self) -> Result<RuntimeDynamicFilterJoin> {
        let predicate = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::clone(&self.template.on()[0].1)],
            lit(true),
        ));
        // Changing merge batches changes which residuals run before a consumer stops.
        let probe = place_early_filter(
            self.template.right(),
            Arc::clone(&predicate),
            &self.metrics,
            self.allow_merge && self.template.filter().is_none(),
        )?;
        let reader =
            try_attach_parquet_reader_filter(&probe, Arc::clone(&predicate), &self.config)?;
        let reader_filter_attached = reader.is_some();
        let consumer = Arc::new(DynamicFilterExec::new(
            reader.unwrap_or(probe),
            Arc::clone(&predicate),
            self.metrics.clone(),
            "dynamic_filter_join",
        ));
        // In particular, do not share CollectLeft's cached build future with the
        // template, another execution, or a reset plan.
        let join = self
            .template
            .builder()
            .reset_state()
            .with_new_children(vec![Arc::clone(self.template.left()), consumer])?
            .build()?;
        let join = install_probe_filter(&join, predicate, &self.config)?;
        Ok(RuntimeDynamicFilterJoin {
            join,
            reader_filter_attached,
        })
    }

    fn execute_runtime_join(
        &self,
        join: HashJoinExec,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        // DataFusion can materialize one IN-list literal per build row,
        // despite admitting the list by packed-array bytes and distinct-key count.
        // Avoid that unreserved allocation. Map membership
        // reuses the join's already-reserved hash table and preserves duplicates.
        let mut config = context.session_config().clone();
        config
            .options_mut()
            .optimizer
            .hash_join_inlist_pushdown_max_size = 0;
        config
            .options_mut()
            .optimizer
            .hash_join_inlist_pushdown_max_distinct_values = 0;
        let context = Arc::new(TaskContext::new(
            context.task_id(),
            context.session_id(),
            config,
            context.scalar_functions().clone(),
            context.higher_order_functions().clone(),
            context.aggregate_functions().clone(),
            context.window_functions().clone(),
            context.runtime_env(),
        ));
        let result = join.execute(partition, context);
        // HashJoinExec registers its metrics synchronously in execute(). Keep the
        // live counters, including on error, without retaining the producer plan.
        for metric in join.metrics().unwrap_or_default().iter() {
            self.metrics.register(Arc::clone(metric));
        }
        drop(join);
        let input = result?;
        // Drop execution state at EOF or error even if the caller retains the
        // exhausted stream. Dropping a pending stream also drops all of its state.
        let stream = futures::stream::unfold(Some(input), |input| async move {
            let mut input = input?;
            let batch = input.next().await?;
            let remaining = if batch.is_ok() { Some(input) } else { None };
            Some((batch, remaining))
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }
}

impl DisplayAs for DynamicFilterJoinExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "CometDynamicFilterJoinExec: ")?;
        self.template.fmt_as(t, f)
    }
}

impl ExecutionPlan for DynamicFilterJoinExec {
    fn name(&self) -> &str {
        "CometDynamicFilterJoinExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.template.properties()
    }

    fn input_distribution_requirements(&self) -> InputDistributionRequirements {
        self.template.input_distribution_requirements()
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        self.template.maintains_input_order()
    }

    fn fetch(&self) -> Option<usize> {
        self.template.fetch()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.template.children()
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        self.template.apply_expressions(f)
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
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let join = self
            .template
            .builder()
            .reset_state()
            .with_new_children(children)?
            .build()?;
        match Self::try_new(&join, &self.config)? {
            Some(wrapper) => Ok(Arc::new(wrapper.with_merge_filtering(self.allow_merge))),
            None => Ok(Arc::new(join)),
        }
    }

    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(
            Self::new(&self.template, self.config.clone())?.with_merge_filtering(self.allow_merge),
        ))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let runtime = self.build_runtime_join()?;
        let attachment_metric = if runtime.reader_filter_attached {
            "dynamic_filter_join_filters_attached"
        } else {
            "dynamic_filter_join_filters_skipped"
        };
        MetricBuilder::new(&self.metrics)
            .counter(attachment_metric, partition)
            .add(1);
        self.execute_runtime_join(runtime.join, partition, context)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        self.template.child_stats_requests(partition)
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        self.template.statistics_from_inputs(input_stats, args)
    }
}

/// Have `join` produce `predicate` for its probe side, which already holds the consumer.
///
/// Comet does not run DataFusion's `FilterPushdown` rule, so this reports the result that rule
/// would: the join's probe-side self filter was pushed down. `HashJoinExec` then installs
/// `predicate` itself, after checking that a node in its probe subtree holds it.
fn install_probe_filter(
    join: &HashJoinExec,
    predicate: Arc<DynamicFilterPhysicalExpr>,
    config: &ConfigOptions,
) -> Result<HashJoinExec> {
    let pushdown = ChildPushdownResult {
        parent_filters: vec![],
        self_filters: vec![vec![], vec![PushedDownPredicate::supported(predicate)]],
    };
    let updated = join
        .handle_child_pushdown_result(FilterPushdownPhase::Post, pushdown, config)?
        .updated_node
        .ok_or_else(|| {
            internal_datafusion_err!("HashJoinExec did not find its dynamic filter's consumer")
        })?;
    updated
        .downcast_ref::<HashJoinExec>()
        .ok_or_else(|| internal_datafusion_err!("HashJoinExec pushdown returned another node"))?
        .builder()
        .build()
}

fn ineligible_reason(join: &HashJoinExec, config: &ConfigOptions) -> Result<Option<&'static str>> {
    if !config.optimizer.enable_dynamic_filter_pushdown
        || !config.optimizer.enable_join_dynamic_filter_pushdown
    {
        return Ok(Some("disabled by DataFusion session options"));
    }
    if join.join_type() != &JoinType::Inner
        || join.null_equality() != NullEquality::NullEqualsNothing
    {
        return Ok(Some("only ordinary inner equijoins are supported"));
    }
    if !matches!(
        join.partition_mode(),
        PartitionMode::Partitioned | PartitionMode::CollectLeft
    ) {
        return Ok(Some("unresolved hash join partition mode"));
    }
    if config.optimizer.preserve_file_partitions > 0
        && matches!(join.partition_mode(), PartitionMode::Partitioned)
    {
        return Ok(Some("DataFusion preserve_file_partitions is enabled"));
    }
    // Spark, not DataFusion, routes rows across tasks. Restrict the filter to the
    // single native partition executed by this Spark task: no shared domains or
    // assumptions about DataFusion's repartition hash across Spark partitions.
    if join.left().output_partitioning().partition_count() != 1
        || join.right().output_partitioning().partition_count() != 1
    {
        return Ok(Some("requires one native partition per input"));
    }
    let [(build_key, probe_key)] = join.on() else {
        return Ok(Some("requires one join key"));
    };
    if !build_key.is::<Column>() || !probe_key.is::<Column>() {
        return Ok(Some("computed join keys are not supported"));
    }
    let build_type = build_key.data_type(join.left().schema().as_ref())?;
    let probe_type = probe_key.data_type(join.right().schema().as_ref())?;
    if build_type != probe_type
        || !matches!(
            build_type,
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
        )
    {
        return Ok(Some("requires matching signed integer keys"));
    }
    Ok(None)
}

#[cfg(test)]
mod tests;
