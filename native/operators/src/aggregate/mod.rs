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

//! A grouped hash aggregate for Spark's partial and final aggregation stages.
//!
//! It keeps groups the way DataFusion's aggregate does, in a [`GroupValues`] and one
//! [`GroupsAccumulator`] per aggregate, so the aggregates and their states are exactly
//! DataFusion's and either stage can run next to a DataFusion `AggregateExec`. What differs is
//! how it lives within its memory:
//!
//! - It reserves memory for a batch's groups before it aggregates the batch, from the bytes per
//!   group it has seen, instead of finding out afterwards that the memory wasn't there.
//! - A partial aggregate never spills. Spark's final stage merges whatever it emits, so when its
//!   memory runs short it emits its groups and starts again.
//! - A final aggregate spills its groups' states by hash into partitions, and once its input is
//!   done it aggregates one partition at a time. A partition that still doesn't fit splits again
//!   on fresh hash bits. Nothing is sorted and no spill files are merged, so reading back needs
//!   only one partition's groups, not a buffer per spill file. The groups it still holds when
//!   the input ends stay in memory, grouped by partition, when there is room for them. A spill
//!   uses more partitions the more groups it writes, so each partition's table stays small
//!   enough to aggregate in cache.
//! - It emits batches that own their buffers, so an operator above it that counts a batch's
//!   memory is not charged for every group the aggregate emitted.
//!
//! [`GroupValues`]: datafusion::physical_plan::aggregates::group_values::GroupValues
//! [`GroupsAccumulator`]: datafusion::logical_expr::GroupsAccumulator

mod spill;
mod table;

use std::fmt;
use std::sync::Arc;

use arrow::array::{make_array, Array, ArrayRef, AsArray, BooleanArray, MutableArrayData};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{internal_err, Result};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::aggregate::AggregateFunctionExpr;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::aggregates::{
    aggregate_expressions, AggregateExec, AggregateMode, PhysicalGroupBy,
};
use datafusion::physical_plan::apply_expression_roots;
use datafusion::physical_plan::metrics::{
    BaselineMetrics, Count, ExecutionPlanMetricsSet, Gauge, MetricBuilder, MetricsSet,
};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, InputOrderMode, PlanProperties,
    SendableRecordBatchStream,
};
use futures::StreamExt;

use spill::{
    partition_batches, PartitionedSpill, Resident, SpillContext, SpilledPartition, READ_BUFFER,
};
use table::GroupTable;

/// What the aggregate assumes a group takes before it has seen any.
const INITIAL_BYTES_PER_GROUP: usize = 64;

/// The fewest groups a spill aims to write to each partition: fewer partitions with more rows
/// each, rather than many small batches and files.
const MIN_ROWS_PER_PARTITION: usize = 8192;

/// The fewest partitions a level of spilling splits into.
const MIN_PARTITION_BITS: u32 = 4;
/// The most: a row's partition number is kept in a byte.
const MAX_PARTITION_BITS: u32 = 8;

/// Settings of [`CometPartitionedAggregateExec`].
#[derive(Debug, Clone, Copy)]
pub struct CometPartitionedAggregateConfig {
    /// Each level of spilling splits the groups into at most `2^spill_partition_bits`
    /// partitions, and at least 16 and at most 256. It uses fewer than the most when the groups it starts with
    /// are few, so that each partition gets [`MIN_ROWS_PER_PARTITION`] of them. More partitions
    /// make each one's table small enough to stay in cache when it is read back.
    pub spill_partition_bits: u32,
    /// The most levels of partitioning. A partition at the last level that doesn't fit is
    /// aggregated in memory anyway, past the aggregate's share.
    pub max_spill_levels: u32,
}

impl Default for CometPartitionedAggregateConfig {
    fn default() -> Self {
        Self {
            spill_partition_bits: 8,
            max_spill_levels: 6,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stage {
    /// Raw rows in, states out. Spark's `Partial`.
    Partial,
    /// States in, results out. Spark's `Final`.
    Final,
}

/// See the [module documentation](self).
#[derive(Debug)]
pub struct CometPartitionedAggregateExec {
    stage: Stage,
    group_by: Arc<PhysicalGroupBy>,
    aggr_expr: Vec<Arc<AggregateFunctionExpr>>,
    filter_expr: Vec<Option<Arc<dyn PhysicalExpr>>>,
    /// The arguments each aggregate reads from an input batch: values for `Partial`, the state
    /// columns for `Final`.
    args: Vec<Vec<Arc<dyn PhysicalExpr>>>,
    input: Arc<dyn ExecutionPlan>,
    group_schema: SchemaRef,
    /// Keys and then states: what the aggregate spills.
    spill_schema: SchemaRef,
    schema: SchemaRef,
    config: CometPartitionedAggregateConfig,
    metrics: ExecutionPlanMetricsSet,
    cache: Arc<PlanProperties>,
}

impl CometPartitionedAggregateExec {
    /// Builds the operator to run `agg` in its place, or returns `None` when `agg` is one this
    /// operator doesn't run.
    pub fn try_from_aggregate(
        agg: &AggregateExec,
        config: CometPartitionedAggregateConfig,
    ) -> Result<Option<Self>> {
        let stage = match agg.mode() {
            AggregateMode::Partial => Stage::Partial,
            AggregateMode::Final | AggregateMode::FinalPartitioned => Stage::Final,
            _ => return Ok(None),
        };
        let group_by = agg.group_expr();
        if !group_by.is_single()
            || group_by.expr().is_empty()
            || agg.limit_options().is_some()
            || *agg.input_order_mode() != InputOrderMode::Linear
        {
            return Ok(None);
        }
        for expr in agg.aggr_expr() {
            if !Self::supports(expr)? {
                return Ok(None);
            }
        }
        if stage == Stage::Final && agg.filter_expr().iter().any(Option::is_some) {
            return Ok(None);
        }

        let input_schema = agg.input().schema();
        let group_schema = group_by.group_schema(&input_schema)?;
        let mut spill_fields: Vec<Field> = group_schema
            .fields()
            .iter()
            .map(|f| f.as_ref().clone().with_nullable(true))
            .collect();
        for expr in agg.aggr_expr() {
            spill_fields.extend(
                expr.state_fields()?
                    .iter()
                    .map(|f| f.as_ref().clone().with_nullable(true)),
            );
        }
        let args = aggregate_expressions(agg.aggr_expr(), agg.mode(), group_by.expr().len())?;

        Ok(Some(Self {
            stage,
            group_by: Arc::new(group_by.clone()),
            aggr_expr: agg.aggr_expr().to_vec(),
            filter_expr: agg.filter_expr().to_vec(),
            args,
            input: Arc::clone(agg.input()),
            group_schema,
            spill_schema: Arc::new(Schema::new(spill_fields)),
            schema: agg.schema(),
            config,
            metrics: ExecutionPlanMetricsSet::new(),
            cache: Arc::clone(agg.properties()),
        }))
    }

    /// Whether this operator runs `expr`. Its state must be fixed width, since DataFusion's
    /// accumulators under-report what variable-width states hold (#6936), and the aggregate
    /// sizes its memory from what they report.
    fn supports(expr: &AggregateFunctionExpr) -> Result<bool> {
        Ok(!expr.is_distinct()
            && expr.order_bys().is_empty()
            && expr.groups_accumulator_supported()
            && expr
                .state_fields()?
                .iter()
                .all(|f| is_fixed_width(f.data_type())))
    }
}

fn is_fixed_width(data_type: &DataType) -> bool {
    data_type.is_primitive() || matches!(data_type, DataType::Boolean | DataType::Null)
}

impl DisplayAs for CometPartitionedAggregateExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                let keys: Vec<String> = self
                    .group_by
                    .expr()
                    .iter()
                    .map(|(e, name)| format!("{e} as {name}"))
                    .collect();
                let aggs: Vec<&str> = self.aggr_expr.iter().map(|e| e.name()).collect();
                write!(
                    f,
                    "CometPartitionedAggregateExec: mode={:?}, gby=[{}], aggr=[{}]",
                    self.stage,
                    keys.join(", "),
                    aggs.join(", ")
                )
            }
            DisplayFormatType::TreeRender => write!(f, "mode={:?}", self.stage),
        }
    }
}

impl ExecutionPlan for CometPartitionedAggregateExec {
    fn name(&self) -> &str {
        "CometPartitionedAggregateExec"
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        apply_expression_roots(
            self.group_by
                .input_exprs()
                .iter()
                .chain(self.args.iter().flatten())
                .chain(self.filter_expr.iter().flatten()),
            f,
        )
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return internal_err!("CometPartitionedAggregateExec takes one child");
        }
        Ok(Arc::new(Self {
            stage: self.stage,
            group_by: Arc::clone(&self.group_by),
            aggr_expr: self.aggr_expr.clone(),
            filter_expr: self.filter_expr.clone(),
            args: self.args.clone(),
            input: children.remove(0),
            group_schema: Arc::clone(&self.group_schema),
            spill_schema: Arc::clone(&self.spill_schema),
            schema: Arc::clone(&self.schema),
            config: self.config,
            metrics: ExecutionPlanMetricsSet::new(),
            cache: Arc::clone(&self.cache),
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let input = self.input.execute(partition, Arc::clone(&context))?;
        let reservation = MemoryConsumer::new(format!("CometPartitionedAggregate[{partition}]"))
            .with_can_spill(true)
            .register(context.memory_pool());
        let batch_size = context.session_config().batch_size();
        let spill = SpillContext {
            disk_manager: Arc::clone(&context.runtime_env().disk_manager),
            schema: Arc::clone(&self.spill_schema),
            compression: context.session_config().spill_compression(),
            batch_size,
        };
        let state = AggregateStream {
            stage: self.stage,
            group_exprs: self.group_by.input_exprs(),
            args: self.args.clone(),
            filters: self.filter_expr.clone(),
            schema: Arc::clone(&self.schema),
            num_keys: self.group_by.expr().len(),
            config: self.config,
            batch_size,
            input,
            input_done: false,
            pending: None,
            table: GroupTable::try_new(Arc::clone(&self.group_schema), &self.aggr_expr)?,
            spill_reservation: reservation.new_empty(),
            reservation,
            output: None,
            input_spill: None,
            queue: Vec::new(),
            resident: None,
            spill,
            metrics: AggregateMetrics::new(&self.metrics, partition),
        };
        let stream = futures::stream::try_unfold(state, |mut state| async move {
            Ok(state.next_batch().await?.map(|batch| (batch, state)))
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            stream,
        )))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

struct AggregateMetrics {
    baseline: BaselineMetrics,
    spill_count: Count,
    spilled_bytes: Count,
    spilled_rows: Count,
    partitions_read: Count,
    spill_levels: Gauge,
    peak_mem_used: Gauge,
}

impl AggregateMetrics {
    fn new(metrics: &ExecutionPlanMetricsSet, partition: usize) -> Self {
        Self {
            baseline: BaselineMetrics::new(metrics, partition),
            spill_count: MetricBuilder::new(metrics).spill_count(partition),
            spilled_bytes: MetricBuilder::new(metrics).spilled_bytes(partition),
            spilled_rows: MetricBuilder::new(metrics).spilled_rows(partition),
            partitions_read: MetricBuilder::new(metrics)
                .counter("spill_partitions_read", partition),
            spill_levels: MetricBuilder::new(metrics).gauge("spill_levels", partition),
            peak_mem_used: MetricBuilder::new(metrics).gauge("peak_mem_used", partition),
        }
    }
}

/// Batches of one set of emitted columns, each holding only its own rows.
struct Emitter {
    schema: SchemaRef,
    columns: Vec<ArrayRef>,
    offset: usize,
    batch_size: usize,
    /// The memory of `columns`, held until they are all emitted.
    _reservation: MemoryReservation,
}

impl Emitter {
    fn next(&mut self) -> Result<Option<RecordBatch>> {
        let len = self.columns.first().map_or(0, |c| c.len());
        if self.offset >= len {
            return Ok(None);
        }
        let n = self.batch_size.min(len - self.offset);
        let columns = if n == len {
            std::mem::take(&mut self.columns)
        } else {
            self.columns
                .iter()
                .map(|c| copy_rows(c, self.offset, n))
                .collect::<Result<_>>()?
        };
        self.offset += n;
        Ok(Some(RecordBatch::try_new(
            Arc::clone(&self.schema),
            columns,
        )?))
    }
}

/// Copies `len` rows from `offset` into an array of their own, where a slice would keep every
/// row's buffers alive and be counted at their full size.
fn copy_rows(array: &ArrayRef, offset: usize, len: usize) -> Result<ArrayRef> {
    let data = array.to_data();
    let mut copy = MutableArrayData::new(vec![&data], false, len);
    copy.try_extend(0, offset, offset + len)?;
    Ok(make_array(copy.freeze()))
}

/// A batch's keys, each aggregate's arguments, and each aggregate's filter.
type EvaluatedBatch = (Vec<ArrayRef>, Vec<Vec<ArrayRef>>, Vec<Option<BooleanArray>>);

struct AggregateStream {
    stage: Stage,
    group_exprs: Vec<Arc<dyn PhysicalExpr>>,
    args: Vec<Vec<Arc<dyn PhysicalExpr>>>,
    filters: Vec<Option<Arc<dyn PhysicalExpr>>>,
    schema: SchemaRef,
    num_keys: usize,
    config: CometPartitionedAggregateConfig,
    batch_size: usize,
    input: SendableRecordBatchStream,
    input_done: bool,
    /// An input batch that waits for a partial aggregate's emitted groups to go out first.
    pending: Option<RecordBatch>,
    table: GroupTable,
    reservation: MemoryReservation,
    /// What spilling holds besides the table: open files' buffers, a partition's batch being
    /// read back, and the scratch of writing a spill. It belongs to the same consumer, so it
    /// counts against the same share as the table.
    spill_reservation: MemoryReservation,
    output: Option<Emitter>,
    /// Where a final aggregate spills while it reads its input.
    input_spill: Option<PartitionedSpill>,
    /// Spilled partitions still to aggregate.
    queue: Vec<SpilledPartition>,
    /// The groups held when the input ended, while a queued partition still reads them. Kept
    /// here only to report their memory.
    resident: Option<Arc<Resident>>,
    spill: SpillContext,
    metrics: AggregateMetrics,
}

impl AggregateStream {
    async fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        loop {
            if let Some(output) = &mut self.output {
                let timer = self.metrics.baseline.elapsed_compute().timer();
                let batch = output.next()?;
                timer.done();
                match batch {
                    Some(batch) => {
                        self.metrics.baseline.record_output(batch.num_rows());
                        return Ok(Some(batch));
                    }
                    None => self.output = None,
                }
            }
            if let Some(batch) = self.pending.take() {
                self.aggregate_input(batch)?;
                continue;
            }
            if !self.input_done {
                match self.input.next().await {
                    Some(batch) => self.aggregate_input(batch?)?,
                    None => {
                        self.input_done = true;
                        self.finish_input()?;
                    }
                }
                continue;
            }
            if let Some(partition) = self.queue.pop() {
                self.aggregate_partition(partition)?;
                if !self.queue.iter().any(|p| p.resident.is_some()) {
                    self.resident = None;
                }
                continue;
            }
            return Ok(None);
        }
    }

    /// Reserves memory for the table as it is plus a batch of `rows` new groups.
    fn reserve_for(&mut self, rows: usize) -> bool {
        let groups = self.table.len();
        let size = self.table.size();
        let per_group = if groups == 0 {
            INITIAL_BYTES_PER_GROUP
        } else {
            size.div_ceil(groups)
        };
        self.reservation.try_resize(size + rows * per_group).is_ok()
    }

    /// Sets the reservation to what the table holds now, and returns false if the pool refused.
    fn fit_reservation(&mut self) -> bool {
        let ok = self.reservation.try_resize(self.table.size()).is_ok();
        self.note_peak();
        ok
    }

    fn note_peak(&self) {
        self.metrics.peak_mem_used.set_max(
            self.reservation.size()
                + self.spill_reservation.size()
                + self.resident.as_ref().map_or(0, |r| r.size()),
        );
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<EvaluatedBatch> {
        let n = batch.num_rows();
        let keys = self
            .group_exprs
            .iter()
            .map(|e| e.evaluate(batch)?.into_array(n))
            .collect::<Result<_>>()?;
        let args = self
            .args
            .iter()
            .map(|exprs| {
                exprs
                    .iter()
                    .map(|e| e.evaluate(batch)?.into_array(n))
                    .collect::<Result<_>>()
            })
            .collect::<Result<_>>()?;
        let filters = self
            .filters
            .iter()
            .map(|f| match f {
                Some(f) => Ok(Some(f.evaluate(batch)?.into_array(n)?.as_boolean().clone())),
                None => Ok(None),
            })
            .collect::<Result<_>>()?;
        Ok((keys, args, filters))
    }

    fn aggregate_input(&mut self, batch: RecordBatch) -> Result<()> {
        let elapsed = self.metrics.baseline.elapsed_compute().clone();
        let _timer = elapsed.timer();
        let rows = batch.num_rows();
        if rows == 0 {
            return Ok(());
        }
        if !self.reserve_for(rows) && !self.table.is_empty() {
            match self.stage {
                Stage::Partial => {
                    self.pending = Some(batch);
                    return self.emit_states();
                }
                Stage::Final => self.spill_input_table()?,
            }
        }
        let (keys, args, filters) = self.evaluate(&batch)?;
        self.table
            .aggregate(&keys, &args, &filters, self.stage == Stage::Final)?;
        if !self.fit_reservation() {
            match self.stage {
                Stage::Partial => self.emit_states()?,
                Stage::Final => self.spill_input_table()?,
            }
        }
        Ok(())
    }

    fn finish_input(&mut self) -> Result<()> {
        let elapsed = self.metrics.baseline.elapsed_compute().clone();
        let _timer = elapsed.timer();
        match (self.stage, self.input_spill.is_some()) {
            (Stage::Partial, _) => self.emit_states(),
            (Stage::Final, false) => self.emit_results(),
            (Stage::Final, true) => self.finish_spilled_input(),
        }
    }

    /// Queues the spilled partitions of a final aggregate whose input has ended. The groups it
    /// still holds stay in memory, grouped by partition, when their states take at most half of
    /// what the table held and the pool has room for them; otherwise they are spilled with the
    /// rest.
    fn finish_spilled_input(&mut self) -> Result<()> {
        let mut spill = self.input_spill.take().unwrap();
        let mut resident = None;
        if !self.table.is_empty() {
            let rows = self.table.len();
            let held = self.reservation.size();
            let columns = self.table.take_states()?;
            let batch = RecordBatch::try_new(Arc::clone(&self.spill.schema), columns)?;
            self.reservation.resize(self.table.size());
            let keep = self.reservation.new_empty();
            let states = batch.get_array_memory_size();
            // Held states leave the partitions' tables the rest of the share, so keep them only
            // when that rest is at least half of it.
            if states <= held / 2
                && keep
                    .try_resize(states + PartitionedSpill::scratch(rows, self.batch_size))
                    .is_ok()
            {
                let partitioned = spill.partition_rows(&batch, self.batch_size)?;
                keep.resize(states + partitioned.size());
                resident = Some(Arc::new(Resident::new(batch, partitioned, keep)));
            } else {
                drop(keep);
                let base = self.reserve_spill_scratch(&spill, rows);
                self.write_spill(&mut spill, batch, base)?;
            }
        }
        self.queue_partitions(spill.finish(resident.clone())?);
        self.resident = resident;
        self.spill_reservation.resize(0);
        self.note_peak();
        Ok(())
    }

    fn emit_states(&mut self) -> Result<()> {
        if self.table.is_empty() {
            return Ok(());
        }
        let columns = self.table.take_states()?;
        self.start_output(columns)
    }

    fn emit_results(&mut self) -> Result<()> {
        if self.table.is_empty() {
            return Ok(());
        }
        let columns = self.table.take_results()?;
        self.start_output(columns)
    }

    /// Emits `columns` from a reservation of their own, and leaves the table's reservation
    /// holding what the now empty table does.
    fn start_output(&mut self, columns: Vec<ArrayRef>) -> Result<()> {
        let reservation = self.reservation.take();
        reservation.resize(columns.iter().map(|c| c.get_array_memory_size()).sum());
        self.reservation.resize(self.table.size());
        self.output = Some(Emitter {
            schema: Arc::clone(&self.schema),
            columns,
            offset: 0,
            batch_size: self.batch_size,
            _reservation: reservation,
        });
        Ok(())
    }

    fn spill_input_table(&mut self) -> Result<()> {
        let mut spill = self
            .input_spill
            .take()
            .unwrap_or_else(|| PartitionedSpill::new(0, self.num_partitions(), self.num_keys));
        let result = self.spill_table(&mut spill);
        self.input_spill = Some(spill);
        result
    }

    /// Writes the table's groups to `spill` and empties it.
    fn spill_table(&mut self, spill: &mut PartitionedSpill) -> Result<()> {
        if self.table.is_empty() {
            return Ok(());
        }
        let rows = self.table.len();
        let base = self.reserve_spill_scratch(spill, rows);
        let columns = self.table.take_states()?;
        let batch = RecordBatch::try_new(Arc::clone(&self.spill.schema), columns)?;
        self.write_spill(spill, batch, base)
    }

    /// Reserves what writing `rows` groups to `spill` takes besides the groups, and returns
    /// what the spill reservation held apart from `spill`'s open files.
    fn reserve_spill_scratch(&mut self, spill: &PartitionedSpill, rows: usize) -> usize {
        // The files this spill may open and its scratch go past the share: the memory they
        // need is small, and only spilling frees the table's.
        let base =
            self.spill_reservation.size() - spill.buffered().min(self.spill_reservation.size());
        self.spill_reservation
            .resize(base + spill.max_buffered() + PartitionedSpill::scratch(rows, self.batch_size));
        self.note_peak();
        base
    }

    fn write_spill(
        &mut self,
        spill: &mut PartitionedSpill,
        batch: RecordBatch,
        base: usize,
    ) -> Result<()> {
        let rows = batch.num_rows();
        spill.write(&batch, &self.spill)?;
        drop(batch);
        self.reservation.resize(self.table.size());
        self.spill_reservation.resize(base + spill.buffered());
        self.metrics.spill_count.add(1);
        self.metrics.spilled_rows.add(rows);
        self.metrics
            .spill_levels
            .set_max(spill.level() as usize + 1);
        Ok(())
    }

    /// Aggregates one spilled partition, and either emits its results or, when its groups don't
    /// fit, splits it into partitions of the next level and queues them.
    fn aggregate_partition(&mut self, partition: SpilledPartition) -> Result<()> {
        let elapsed = self.metrics.baseline.elapsed_compute().clone();
        let _timer = elapsed.timer();
        self.metrics.partitions_read.add(1);
        let can_split = partition.level + 1 < self.config.max_spill_levels;
        let mut split: Option<PartitionedSpill> = None;
        let no_filters = vec![None; self.args.len()];
        for batch in partition_batches(&partition, self.batch_size)? {
            let batch = batch?;
            self.spill_reservation.resize(
                split.as_ref().map_or(0, |s| s.buffered())
                    + READ_BUFFER
                    + batch.get_array_memory_size(),
            );
            if !self.reserve_for(batch.num_rows()) && !self.table.is_empty() && can_split {
                let split = split.get_or_insert_with(|| self.new_split(&partition));
                self.spill_table(split)?;
            }
            let (keys, args) = self.state_columns(&batch);
            self.table.aggregate(keys, &args, &no_filters, true)?;
            if !self.fit_reservation() {
                if can_split {
                    let split = split.get_or_insert_with(|| self.new_split(&partition));
                    self.spill_table(split)?;
                } else {
                    // The groups of this partition don't fit even after `max_spill_levels` of
                    // splitting. Finish it past the share rather than fail.
                    self.reservation.resize(self.table.size());
                    self.note_peak();
                }
            }
        }
        drop(partition);
        match split {
            Some(mut split) => {
                self.spill_table(&mut split)?;
                self.queue_partitions(split.finish(None)?);
                self.spill_reservation.resize(0);
                Ok(())
            }
            None => {
                self.spill_reservation.resize(0);
                self.emit_results()
            }
        }
    }

    /// Queues finished partitions and counts their files' bytes as spilled.
    fn queue_partitions(&mut self, partitions: Vec<SpilledPartition>) {
        let bytes: u64 = partitions
            .iter()
            .filter_map(|p| p.file.as_ref()?.size())
            .sum();
        self.metrics.spilled_bytes.add(bytes as usize);
        self.queue.extend(partitions);
    }

    fn new_split(&self, partition: &SpilledPartition) -> PartitionedSpill {
        PartitionedSpill::new(partition.level + 1, self.num_partitions(), self.num_keys)
    }

    /// How many partitions a spill of the table's groups splits them into.
    fn num_partitions(&self) -> usize {
        let wanted = (self.table.len() / MIN_ROWS_PER_PARTITION).max(1);
        let most = self
            .config
            .spill_partition_bits
            .clamp(MIN_PARTITION_BITS, MAX_PARTITION_BITS);
        let bits = wanted.ilog2().clamp(MIN_PARTITION_BITS, most);
        1 << bits
    }

    /// The keys and each aggregate's state columns of a spilled batch. Only a final aggregate
    /// spills, and its arguments are the state columns, so each has as many as its state.
    fn state_columns<'a>(&self, batch: &'a RecordBatch) -> (&'a [ArrayRef], Vec<Vec<ArrayRef>>) {
        let columns = batch.columns();
        let mut offset = self.num_keys;
        let args = self
            .args
            .iter()
            .map(|state| {
                let width = state.len();
                let cols = columns[offset..offset + width].to_vec();
                offset += width;
                cols
            })
            .collect();
        (&columns[..self.num_keys], args)
    }
}

#[cfg(test)]
mod tests;
