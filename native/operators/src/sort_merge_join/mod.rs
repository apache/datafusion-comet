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

//! A sort-merge equi-join that accounts for all the memory it holds.
//!
//! Both inputs arrive sorted on the join keys. The join reads one side (the streamed side) a
//! batch at a time and, for each key it finds on both sides, collects every row of the other
//! side (the buffered side) with that key into a key group. The memory the join holds is:
//!
//! - the current batch of each input, with its keys in row format,
//! - the key group, which is the only part that grows with the data and the only part that
//!   spills: when a reservation fails, the group's batches are written to disk and read back
//!   once per streamed batch that joins with them,
//! - the output in progress, which is at most one output batch of row references and a bounded
//!   number of input batches those references keep alive.
//!
//! Every input batch is reserved before the join keeps it and released when the last reference
//! to it is dropped, so the reservation follows what is held rather than an estimate.
//!
//! Only joins without a filter are supported. Without a filter a key group either matches a
//! streamed row entirely or not at all, so no per-row match state is needed.

mod keys;
mod output;
mod spill;
mod stream;
#[cfg(test)]
mod tests;

use std::fmt::Formatter;
use std::sync::Arc;

use arrow::compute::SortOptions;
use arrow::datatypes::{DataType, SchemaRef};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{plan_err, DataFusionError, JoinSide, JoinType, Result};
use datafusion::execution::memory_pool::MemoryConsumer;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::equivalence::join_equivalence_properties;
use datafusion::physical_expr::{PhysicalExpr, PhysicalExprRef};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::joins::utils::{build_join_schema, check_join_is_valid};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning,
    PlanProperties, SendableRecordBatchStream,
};

pub use stream::is_supported_join_type;

/// Sort-merge join on equal keys, without a join filter. See the module documentation.
#[derive(Debug)]
pub struct CometSortMergeJoinExec {
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    on: Vec<(PhysicalExprRef, PhysicalExprRef)>,
    join_type: JoinType,
    sort_options: Vec<SortOptions>,
    schema: SchemaRef,
    metrics: ExecutionPlanMetricsSet,
    cache: Arc<PlanProperties>,
}

impl CometSortMergeJoinExec {
    pub fn try_new(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        on: Vec<(PhysicalExprRef, PhysicalExprRef)>,
        join_type: JoinType,
        sort_options: Vec<SortOptions>,
    ) -> Result<Self> {
        if !is_supported_join_type(join_type) {
            return plan_err!("CometSortMergeJoinExec does not support {join_type} joins");
        }
        if on.is_empty() {
            return plan_err!("CometSortMergeJoinExec requires at least one join key");
        }
        if on.len() != sort_options.len() {
            return plan_err!(
                "CometSortMergeJoinExec has {} join keys but {} sort options",
                on.len(),
                sort_options.len()
            );
        }
        let left_schema = left.schema();
        let right_schema = right.schema();
        check_join_is_valid(&left_schema, &right_schema, &on)?;
        for (l, r) in &on {
            let (lt, rt) = (l.data_type(&left_schema)?, r.data_type(&right_schema)?);
            if lt != rt {
                return plan_err!(
                    "CometSortMergeJoinExec requires join keys of the same type, got {lt} and {rt}"
                );
            }
        }
        let schema = Arc::new(build_join_schema(&left_schema, &right_schema, &join_type).0);
        let cache = Arc::new(Self::compute_properties(
            &left,
            &right,
            Arc::clone(&schema),
            join_type,
            &on,
        )?);
        Ok(Self {
            left,
            right,
            on,
            join_type,
            sort_options,
            schema,
            metrics: ExecutionPlanMetricsSet::new(),
            cache,
        })
    }

    /// Returns true if every key type can be compared by this join.
    pub fn supports_key_type(data_type: &DataType) -> bool {
        arrow::row::RowConverter::supports_fields(&[arrow::row::SortField::new(data_type.clone())])
    }

    fn streamed_side(join_type: JoinType) -> JoinSide {
        match join_type {
            JoinType::Right => JoinSide::Right,
            _ => JoinSide::Left,
        }
    }

    fn maintains_input_order(join_type: JoinType) -> Vec<bool> {
        match Self::streamed_side(join_type) {
            JoinSide::Right => vec![false, true],
            _ if join_type == JoinType::Full => vec![false, false],
            _ => vec![true, false],
        }
    }

    fn compute_properties(
        left: &Arc<dyn ExecutionPlan>,
        right: &Arc<dyn ExecutionPlan>,
        schema: SchemaRef,
        join_type: JoinType,
        on: &[(PhysicalExprRef, PhysicalExprRef)],
    ) -> Result<PlanProperties> {
        let eq_properties = join_equivalence_properties(
            left.equivalence_properties().clone(),
            right.equivalence_properties().clone(),
            &join_type,
            schema,
            &Self::maintains_input_order(join_type),
            Some(Self::streamed_side(join_type)),
            on,
        )?;
        Ok(PlanProperties::new(
            eq_properties,
            Partitioning::UnknownPartitioning(left.output_partitioning().partition_count()),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ))
    }

    pub fn join_type(&self) -> JoinType {
        self.join_type
    }

    pub fn on(&self) -> &[(PhysicalExprRef, PhysicalExprRef)] {
        &self.on
    }
}

impl DisplayAs for CometSortMergeJoinExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        let on = self
            .on
            .iter()
            .map(|(l, r)| format!("({l}, {r})"))
            .collect::<Vec<_>>()
            .join(", ");
        write!(
            f,
            "CometSortMergeJoinExec: join_type={:?}, on=[{on}]",
            self.join_type
        )
    }
}

impl ExecutionPlan for CometSortMergeJoinExec {
    fn name(&self) -> &str {
        "CometSortMergeJoinExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        Self::maintains_input_order(self.join_type)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.left, &self.right]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        for (l, r) in &self.on {
            if f(l)? == TreeNodeRecursion::Stop || f(r)? == TreeNodeRecursion::Stop {
                return Ok(TreeNodeRecursion::Stop);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [left, right]: [_; 2] = children.try_into().map_err(|_| {
            DataFusionError::Internal("CometSortMergeJoinExec requires two children".into())
        })?;
        Ok(Arc::new(Self::try_new(
            left,
            right,
            self.on.clone(),
            self.join_type,
            self.sort_options.clone(),
        )?))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let (left_keys, right_keys): (Vec<_>, Vec<_>) = self.on.iter().cloned().unzip();
        let left = self.left.execute(partition, Arc::clone(&context))?;
        let right = self.right.execute(partition, Arc::clone(&context))?;
        let reservation = MemoryConsumer::new(format!("CometSortMergeJoin[{partition}]"))
            .register(context.memory_pool());
        stream::create_stream(stream::StreamArgs {
            schema: Arc::clone(&self.schema),
            join_type: self.join_type,
            sort_options: self.sort_options.clone(),
            left,
            right,
            left_keys,
            right_keys,
            batch_size: context.session_config().batch_size(),
            reservation,
            context,
            metrics: &self.metrics,
            partition,
        })
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}
