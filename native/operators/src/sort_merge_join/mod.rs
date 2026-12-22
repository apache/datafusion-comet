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
//! An embedded projection limits the join to the columns it emits: each input batch keeps only
//! those columns once its keys are encoded, so neither the held batches, the spilled key groups
//! nor the output carry the others.
//!
//! Inner, left, right and full joins take a join filter, which drops pairs before they are
//! materialized (see the `filter` module). Semi and anti joins have none: without a filter a key
//! group either matches a streamed row entirely or not at all, so no per-row match state is
//! needed.

mod filter;
mod keys;
mod output;
mod spill;
mod stream;
#[cfg(test)]
mod tests;

use std::fmt::Formatter;
use std::sync::Arc;

use arrow::compute::SortOptions;
use arrow::datatypes::SchemaRef;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{plan_err, DataFusionError, JoinSide, JoinType, Result};
use datafusion::execution::memory_pool::MemoryConsumer;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::equivalence::join_equivalence_properties;
use datafusion::physical_expr::projection::ProjectionMapping;
use datafusion::physical_expr::{
    add_offset_to_expr, PhysicalExpr, PhysicalExprRef, PhysicalSortExpr,
};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::joins::utils::{build_join_schema, check_join_is_valid, JoinFilter};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning,
    PlanProperties, SendableRecordBatchStream,
};

use filter::{FilterColumn, OuterRows, PairFilter};
use keys::KeyEncoder;
use stream::is_supported_join_type;

/// Sort-merge join on equal keys, with a join filter for inner, left, right and full joins. See the
/// module documentation.
#[derive(Debug)]
pub struct CometSortMergeJoinExec {
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    on: Vec<(PhysicalExprRef, PhysicalExprRef)>,
    filter: Option<JoinFilter>,
    join_type: JoinType,
    sort_options: Vec<SortOptions>,
    /// Ascending indices of the join schema's columns that the join emits.
    projection: Option<Vec<usize>>,
    /// The join schema before the projection.
    join_schema: SchemaRef,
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
        let mut key_types = Vec::with_capacity(on.len());
        for (l, r) in &on {
            let (lt, rt) = (l.data_type(&left_schema)?, r.data_type(&right_schema)?);
            if lt != rt {
                return plan_err!(
                    "CometSortMergeJoinExec requires join keys of the same type, got {lt} and {rt}"
                );
            }
            key_types.push(lt);
        }
        KeyEncoder::try_new(key_types, &sort_options)?;
        let join_schema = Arc::new(build_join_schema(&left_schema, &right_schema, &join_type).0);
        let cache = Arc::new(Self::compute_properties(
            &left,
            &right,
            Arc::clone(&join_schema),
            None,
            join_type,
            &on,
            &sort_options,
        )?);
        Ok(Self {
            left,
            right,
            on,
            filter: None,
            join_type,
            sort_options,
            projection: None,
            schema: Arc::clone(&join_schema),
            join_schema,
            metrics: ExecutionPlanMetricsSet::new(),
            cache,
        })
    }

    /// Keeps only the pairs for which `filter` is true. Semi and anti joins take no filter.
    pub fn with_filter(mut self, filter: Option<JoinFilter>) -> Result<Self> {
        if let Some(f) = &filter {
            if !matches!(
                self.join_type,
                JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full
            ) {
                return plan_err!(
                    "CometSortMergeJoinExec supports a join filter only in inner, left, right and \
                     full joins, not {} joins",
                    self.join_type
                );
            }
            let left_len = self.left.schema().fields().len();
            let right_len = self.right.schema().fields().len();
            for c in f.column_indices() {
                let len = match c.side {
                    JoinSide::Left => left_len,
                    JoinSide::Right => right_len,
                    JoinSide::None => {
                        return plan_err!("CometSortMergeJoinExec join filter reads no input")
                    }
                };
                if c.index >= len {
                    return plan_err!(
                        "CometSortMergeJoinExec join filter column {} of the {} input is out of \
                         range",
                        c.index,
                        c.side
                    );
                }
            }
            if f.column_indices().len() != f.schema().fields().len() {
                return plan_err!(
                    "CometSortMergeJoinExec join filter has {} columns but a schema of {} fields",
                    f.column_indices().len(),
                    f.schema().fields().len()
                );
            }
        }
        self.filter = filter;
        Ok(self)
    }

    /// Emits only the columns of the join schema at `projection`, which must ascend.
    pub fn with_projection(mut self, projection: Option<Vec<usize>>) -> Result<Self> {
        if let Some(p) = &projection {
            if p.windows(2).any(|w| w[0] >= w[1]) {
                return plan_err!("CometSortMergeJoinExec projection must ascend, got {p:?}");
            }
            if p.last()
                .is_some_and(|&i| i >= self.join_schema.fields().len())
            {
                return plan_err!("CometSortMergeJoinExec projection {p:?} is out of range");
            }
        }
        self.schema = match &projection {
            Some(p) => Arc::new(self.join_schema.project(p)?),
            None => Arc::clone(&self.join_schema),
        };
        self.cache = Arc::new(Self::compute_properties(
            &self.left,
            &self.right,
            Arc::clone(&self.join_schema),
            projection.as_deref(),
            self.join_type,
            &self.on,
            &self.sort_options,
        )?);
        self.projection = projection;
        Ok(self)
    }

    /// A copy of this join that emits only the columns of its join schema at `projection`.
    pub fn projected(&self, projection: Vec<usize>) -> Result<Self> {
        Self::try_new(
            Arc::clone(&self.left),
            Arc::clone(&self.right),
            self.on.clone(),
            self.join_type,
            self.sort_options.clone(),
        )?
        .with_filter(self.filter.clone())?
        .with_projection(Some(projection))
    }

    /// The columns of each input that the join keeps and emits, as `(left, right)`: the columns
    /// it emits, plus those only the filter reads.
    fn input_columns(&self) -> (InputColumns, InputColumns) {
        let left_len = self.left.schema().fields().len();
        let emits_right = !matches!(self.join_type, JoinType::LeftSemi | JoinType::LeftAnti);
        let (left, right) = match &self.projection {
            None => (None, (!emits_right).then(Vec::new)),
            Some(p) => {
                let left = p.iter().copied().filter(|&i| i < left_len).collect();
                let right = p
                    .iter()
                    .filter(|&&i| emits_right && i >= left_len)
                    .map(|&i| i - left_len)
                    .collect();
                (Some(left), Some(right))
            }
        };
        let filter_columns = |side: JoinSide| -> Vec<usize> {
            self.filter
                .iter()
                .flat_map(|f| f.column_indices())
                .filter(|c| c.side == side)
                .map(|c| c.index)
                .collect()
        };
        (
            InputColumns::new(left, filter_columns(JoinSide::Left)),
            InputColumns::new(right, filter_columns(JoinSide::Right)),
        )
    }

    /// The join filter over the batches the join holds of each input.
    fn pair_filter(&self, left: &InputColumns, right: &InputColumns) -> Option<PairFilter> {
        let filter = self.filter.as_ref()?;
        let streamed_is_left = Self::streamed_side(self.join_type) == JoinSide::Left;
        let columns = filter
            .column_indices()
            .iter()
            .map(|c| {
                let is_left = c.side == JoinSide::Left;
                let held = if is_left { left } else { right }.held_index(c.index);
                if is_left == streamed_is_left {
                    FilterColumn::Streamed(held)
                } else {
                    FilterColumn::Buffered(held)
                }
            })
            .collect();
        let outer_rows = match self.join_type {
            JoinType::Left | JoinType::Right => OuterRows::Streamed,
            JoinType::Full => OuterRows::Both,
            _ => OuterRows::None,
        };
        Some(PairFilter {
            expression: Arc::clone(filter.expression()),
            schema: Arc::clone(filter.schema()),
            columns,
            outer_rows,
        })
    }

    fn streamed_side(join_type: JoinType) -> JoinSide {
        match join_type {
            JoinType::Right => JoinSide::Right,
            _ => JoinSide::Left,
        }
    }

    /// Semi and anti joins emit the streamed rows they keep in input order. The other joins keep
    /// only the order of the join keys (see [`Self::key_ordering`]): a key group that spans
    /// buffered batches or has spilled is joined a chunk at a time, each chunk with every streamed
    /// row of the key, so the streamed rows of one key do not stay in input order.
    fn maintains_input_order(join_type: JoinType) -> Vec<bool> {
        match join_type {
            JoinType::LeftSemi | JoinType::LeftAnti => vec![true, false],
            _ => vec![false, false],
        }
    }

    /// The order of the join keys that an inner, left or right join keeps, in the join schema: the
    /// streamed side's keys, which in an inner join equal the buffered side's. It is the order
    /// Spark's sort-merge join reports. Semi and anti joins keep their streamed input's order
    /// instead, and a full join keeps none, since its buffered rows that match nothing have no
    /// streamed keys.
    fn key_ordering(
        join_type: JoinType,
        on: &[(PhysicalExprRef, PhysicalExprRef)],
        sort_options: &[SortOptions],
        left_len: usize,
    ) -> Result<Vec<PhysicalSortExpr>> {
        let keys = match join_type {
            JoinType::Inner | JoinType::Left => on.iter().map(|(l, _)| Arc::clone(l)).collect(),
            JoinType::Right => on
                .iter()
                .map(|(_, r)| add_offset_to_expr(Arc::clone(r), left_len as isize))
                .collect::<Result<Vec<_>>>()?,
            _ => vec![],
        };
        Ok(keys
            .into_iter()
            .zip(sort_options)
            .map(|(key, options)| PhysicalSortExpr::new(key, *options))
            .collect())
    }

    fn compute_properties(
        left: &Arc<dyn ExecutionPlan>,
        right: &Arc<dyn ExecutionPlan>,
        join_schema: SchemaRef,
        projection: Option<&[usize]>,
        join_type: JoinType,
        on: &[(PhysicalExprRef, PhysicalExprRef)],
        sort_options: &[SortOptions],
    ) -> Result<PlanProperties> {
        let mut eq_properties = join_equivalence_properties(
            left.equivalence_properties().clone(),
            right.equivalence_properties().clone(),
            &join_type,
            Arc::clone(&join_schema),
            &Self::maintains_input_order(join_type),
            Some(Self::streamed_side(join_type)),
            on,
        )?;
        let key_ordering =
            Self::key_ordering(join_type, on, sort_options, left.schema().fields().len())?;
        if !key_ordering.is_empty() {
            eq_properties.add_ordering(key_ordering);
        }
        if let Some(p) = projection {
            let mapping = ProjectionMapping::from_indices(p, &join_schema)?;
            eq_properties = eq_properties.project(&mapping, Arc::new(join_schema.project(p)?));
        }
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

    pub fn projection(&self) -> Option<&[usize]> {
        self.projection.as_deref()
    }
}

/// The columns of one input that the join keeps once its keys are encoded, and the positions
/// among them of the columns it emits.
struct InputColumns {
    /// Ascending, or `None` for all of them.
    kept: Option<Vec<usize>>,
    /// `None` when the join emits every kept column.
    emit: Option<Vec<usize>>,
}

impl InputColumns {
    /// `emitted` columns (ascending, `None` for all) and the columns the filter reads.
    fn new(emitted: Option<Vec<usize>>, mut filter: Vec<usize>) -> Self {
        let Some(emitted) = emitted else {
            return Self {
                kept: None,
                emit: None,
            };
        };
        filter.retain(|c| emitted.binary_search(c).is_err());
        if filter.is_empty() {
            return Self {
                kept: Some(emitted),
                emit: None,
            };
        }
        let mut kept = emitted.clone();
        kept.extend(filter);
        kept.sort_unstable();
        kept.dedup();
        let emit = emitted
            .iter()
            .map(|c| kept.binary_search(c).expect("emitted columns are kept"))
            .collect();
        Self {
            kept: Some(kept),
            emit: Some(emit),
        }
    }

    /// The index of input column `column` in the batches the join holds.
    fn held_index(&self, column: usize) -> usize {
        match &self.kept {
            Some(kept) => kept
                .binary_search(&column)
                .expect("filter columns are kept"),
            None => column,
        }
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
        )?;
        if let Some(filter) = &self.filter {
            write!(f, ", filter={filter}")?;
        }
        if let Some(p) = &self.projection {
            let names = p
                .iter()
                .map(|&i| format!("{}@{i}", self.join_schema.field(i).name()))
                .collect::<Vec<_>>()
                .join(", ");
            write!(f, ", projection=[{names}]")?;
        }
        Ok(())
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
        if let Some(filter) = &self.filter {
            return f(filter.expression());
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
        Ok(Arc::new(
            Self::try_new(
                left,
                right,
                self.on.clone(),
                self.join_type,
                self.sort_options.clone(),
            )?
            .with_filter(self.filter.clone())?
            .with_projection(self.projection.clone())?,
        ))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let (left_keys, right_keys): (Vec<_>, Vec<_>) = self.on.iter().cloned().unzip();
        let (left_columns, right_columns) = self.input_columns();
        let filter = self.pair_filter(&left_columns, &right_columns);
        let left = self.left.execute(partition, Arc::clone(&context))?;
        let right = self.right.execute(partition, Arc::clone(&context))?;
        let reservation = MemoryConsumer::new(format!("CometSortMergeJoin[{partition}]"))
            .with_can_spill(true)
            .register(context.memory_pool());
        stream::create_stream(stream::StreamArgs {
            schema: Arc::clone(&self.schema),
            join_type: self.join_type,
            sort_options: self.sort_options.clone(),
            left,
            right,
            left_keys,
            right_keys,
            left_columns: left_columns.kept,
            right_columns: right_columns.kept,
            left_emit: left_columns.emit,
            right_emit: right_columns.emit,
            filter,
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
