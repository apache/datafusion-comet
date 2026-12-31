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

//! Build each nested subtotal from the preceding level's unfinalized states.
//! Only one level consumes raw input. No copies of input batches are retained.

mod deferred;
mod ordered;
mod pruning;
#[cfg(test)]
mod tests;

use super::rollup_match::{recognize, Level, RollupSpec};
use arrow::{
    array::{make_array, Array, ArrayRef, Decimal128Array, MutableArrayData},
    datatypes::{DataType, Schema, SchemaRef},
    record_batch::RecordBatch,
};
use datafusion::{
    common::{internal_err, tree_node::TreeNodeRecursion, Result},
    execution::{
        memory_pool::{MemoryConsumer, MemoryReservation},
        TaskContext,
    },
    logical_expr::{EmitTo, GroupsAccumulator},
    physical_expr::{aggregate::AggregateFunctionExpr, PhysicalExpr},
    physical_plan::{
        aggregates::{
            group_values::{new_group_values, GroupValues},
            order::GroupOrdering,
            AggregateExec,
        },
        metrics::{
            BaselineMetrics, Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet,
            SpillMetrics,
        },
        spill::SpillManager,
        stream::RecordBatchStreamAdapter,
        DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
    },
};
use futures::{stream, TryStreamExt};
use pruning::Pruning;
use std::{collections::VecDeque, fmt::Formatter, sync::Arc, time::Instant};

#[derive(Debug, Clone)]
pub(super) struct RollupExec {
    defer_strings: bool,
    prune_limit: usize,
    input: Arc<dyn ExecutionPlan>,
    spec: Arc<RollupSpec>,
    sums: Vec<Arc<AggregateFunctionExpr>>,
    cache: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl RollupExec {
    pub(super) fn try_new(agg: &AggregateExec, prune_limit: usize) -> Option<Self> {
        let (spec, input) = recognize(agg)?;
        Some(Self {
            defer_strings: false,
            prune_limit: Pruning::checked_limit(&spec, prune_limit),
            input,
            spec: Arc::new(spec),
            sums: agg.aggr_expr().to_vec(),
            cache: Arc::clone(agg.properties()),
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }
}

impl DisplayAs for RollupExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(
            f,
            "CometHierarchicalRollupExec: levels={}, prune_limit={}",
            self.spec.levels.len(),
            self.prune_limit
        )
    }
}

impl ExecutionPlan for RollupExec {
    fn name(&self) -> &str {
        "CometHierarchicalRollupExec"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }
    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        // All expressions are evaluated below this operator. It only consumes column ordinals.
        Ok(TreeNodeRecursion::Continue)
    }
    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 || children[0].schema() != self.input.schema() {
            return internal_err!("Rollup replacement input requires an identical schema");
        }
        Ok(Arc::new(Self {
            input: children.remove(0),
            metrics: ExecutionPlanMetricsSet::new(),
            ..self.as_ref().clone()
        }))
    }
    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
    fn execute(
        &self,
        partition: usize,
        ctx: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let input = self.input.execute(partition, Arc::clone(&ctx))?;
        let counter = |name| MetricBuilder::new(&self.metrics).counter(name, partition);
        counter("rollup_tasks").add(1);
        let deferred = self.defer_strings;
        if deferred {
            counter("rollup_deferred_columns").add(
                self.spec
                    .sources
                    .iter()
                    .filter(|&&i| {
                        matches!(
                            input.schema().field(i).data_type(),
                            DataType::Dictionary(_, _)
                        )
                    })
                    .count(),
            );
        }
        let stream = RollupStream {
            pruning: (self.prune_limit > 0)
                .then(|| Pruning::new(self.prune_limit, &self.metrics, partition)),
            input,
            spec: Arc::clone(&self.spec),
            sums: self.sums.clone(),
            schema: self.schema(),
            batch_size: ctx.session_config().batch_size(),
            reservation: MemoryConsumer::new("CometHierarchicalRollup")
                .with_can_spill(true)
                .register(ctx.memory_pool()),
            spill: SpillManager::new(
                ctx.runtime_env(),
                SpillMetrics::new(&self.metrics, partition),
                self.schema(),
            )
            .with_compression_type(ctx.session_config().spill_compression()),
            // Any order is safe while every subset sum fits the decimal state.
            ctx: Arc::clone(&ctx),
            ordered: None,
            fallbacks: counter("rollup_fallbacks"),
            remaining: self
                .spec
                .precisions
                .iter()
                .map(|p| 10_u128.pow(*p as u32) - 1)
                .collect(),
            baseline: BaselineMetrics::new(&self.metrics, partition),
            deferred,
            deferred_rows: counter("rollup_deferred_rows"),
            decoded_rows: counter("rollup_decoded_rows"),
            inputs: counter("rollup_input_rows"),
            merges: counter("rollup_merge_rows"),
            flushes: counter("rollup_flushes"),
            compact_ns: counter("rollup_compact_ns"),
            compact_bytes: counter("rollup_compact_bytes"),
            compact_rows: counter("rollup_compact_rows"),
            slice_rows: counter("rollup_slice_rows"),
            pending: vec![],
            table: None,
            ids: vec![],
            done: false,
        };
        let batches = stream::try_unfold(stream, |mut state| async move {
            let next = state.next().await?;
            Ok(next.map(|batch| (batch, state)))
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            batches,
        )))
    }
}

/// The live hash table contains only keys that are present at this level.
/// Masked NULLs and grouping IDs are reconstructed only on output.
struct Table {
    keys: Option<Box<dyn GroupValues>>,
    sums: Vec<Box<dyn GroupsAccumulator>>,
    groups: usize,
    key_bytes: Vec<usize>,
}

impl Table {
    fn new(schema: &SchemaRef, level: &Level, sums: &[Arc<AggregateFunctionExpr>]) -> Result<Self> {
        let keys = if level.keys.is_empty() {
            None
        } else {
            let fields = level
                .keys
                .iter()
                .map(|i| Arc::clone(&schema.fields()[*i]))
                .collect::<Vec<_>>();
            Some(new_group_values(
                Arc::new(Schema::new(fields)),
                &GroupOrdering::None,
            )?)
        };
        let sums = sums
            .iter()
            .map(|a| a.create_groups_accumulator())
            .collect::<Result<_>>()?;
        Ok(Self {
            keys,
            sums,
            groups: 0,
            key_bytes: vec![0; level.keys.len()],
        })
    }
    fn size(&self) -> usize {
        self.keys.as_ref().map_or(0, |k| k.size())
            + self.sums.iter().map(|s| s.size()).sum::<usize>()
    }
    fn intern(
        &mut self,
        batch: &RecordBatch,
        columns: &[usize],
        ids: &mut Vec<usize>,
    ) -> Result<()> {
        ids.clear();
        if let Some(keys) = &mut self.keys {
            let cols = columns
                .iter()
                .map(|&i| deferred::materialize(batch.column(i)))
                .collect::<Result<Vec<_>>>()?;
            // A retained string key cannot occupy more payload than all occurrences
            // seen since the last emission. Track each offset buffer separately.
            for (bytes, col) in self.key_bytes.iter_mut().zip(&cols) {
                if matches!(col.data_type(), DataType::Utf8 | DataType::Binary) {
                    *bytes = bytes.saturating_add(col.to_data().get_slice_memory_size()?);
                }
            }
            keys.intern(&cols, ids)?;
            self.groups = keys.len();
        } else {
            // Only actually observed rows contribute to the grand total.
            ids.resize(batch.num_rows(), 0);
            self.groups = 1;
        }
        Ok(())
    }
    fn drain(mut self, level: usize) -> Result<Drain> {
        let mut cols = match self.keys.take() {
            Some(mut k) => k.emit(EmitTo::All)?,
            None => vec![],
        };
        for mut s in self.sums {
            cols.extend(s.state(EmitTo::All)?);
        }
        let size = cols.iter().map(|a| a.get_array_memory_size()).sum();
        Ok(Drain {
            level,
            cols,
            chunks: VecDeque::new(),
            replay: None,
            position: 0,
            groups: self.groups,
            size,
        })
    }
}

struct Drain {
    level: usize,
    cols: Vec<ArrayRef>,
    chunks: VecDeque<Vec<ArrayRef>>,
    replay: Option<SendableRecordBatchStream>,
    position: usize,
    groups: usize,
    size: usize,
}

// Only a denied reservation can be handled by changing the execution strategy.
// A Spark memory manager or JNI failure must still reach the caller.
fn reserve(reservation: &mut MemoryReservation, bytes: usize) -> Result<bool> {
    match reservation.try_resize(bytes) {
        Ok(()) => Ok(true),
        Err(datafusion::common::DataFusionError::ResourcesExhausted(_)) => Ok(false),
        Err(error) => Err(error),
    }
}

impl Drain {
    // Commit a column only once all its chunks fit. If the grant changes or
    // Arrow allocates more than anticipated, the committed prefix and untouched
    // suffix still describe the entire drain and can be streamed to disk.
    fn compact(
        &mut self,
        limit: usize,
        pending: usize,
        reservation: &mut MemoryReservation,
    ) -> Result<Option<usize>> {
        // Copying repeated string views can duplicate a shared payload.
        if self
            .cols
            .iter()
            .any(|c| matches!(c.data_type(), DataType::Utf8View | DataType::BinaryView))
        {
            return Ok(None);
        }
        let mut copied = 0;
        self.chunks
            .resize_with(self.groups.div_ceil(limit), Vec::new);
        while let Some(col) = self.cols.first() {
            let old = col.get_array_memory_size();
            let retained = pending + self.size;
            if !reserve(reservation, retained + old)? {
                return Ok(None);
            }
            let data = col.to_data();
            copied += data.get_slice_memory_size()?;
            let mut column = Vec::with_capacity(self.chunks.len());
            let mut bytes = 0;
            for start in (0..self.groups).step_by(limit) {
                let end = (start + limit).min(self.groups);
                let mut dst = MutableArrayData::new(vec![&data], false, end - start);
                dst.try_extend(0, start, end)?;
                let copy = make_array(dst.freeze());
                bytes += copy.get_array_memory_size();
                if retained + bytes > reservation.size() && !reserve(reservation, retained + bytes)?
                {
                    return Ok(None);
                }
                column.push(copy);
            }
            for (chunk, array) in self.chunks.iter_mut().zip(column) {
                chunk.push(array);
            }
            self.cols.remove(0);
            self.size = self.size - old + bytes;
        }
        Ok(Some(copied))
    }

    fn take_memory(
        &mut self,
        level: &Level,
        schema: &SchemaRef,
        limit: usize,
    ) -> Result<RecordBatch> {
        let n = (self.groups - self.position).min(limit);
        let mut data = self.chunks.pop_front().unwrap_or_default();
        self.size -= data
            .iter()
            .map(|a| a.get_array_memory_size())
            .sum::<usize>();
        data.extend(self.cols.iter().map(|a| a.slice(self.position, n)));
        for (i, value) in &level.constants {
            data.insert(*i, value.to_array_of_size(n)?);
        }
        let cols = data;
        self.position += n;
        RecordBatch::try_new(Arc::clone(schema), cols).map_err(Into::into)
    }

    // A pressure flush can itself exceed the current fair share. The output
    // already contains consumed input, so save it exactly once and resume at
    // the same point in the level chain. Never queue decoded batches.
    fn spill(&mut self, manager: &SpillManager, level: &Level, limit: usize) -> Result<()> {
        let mut file = manager.create_in_progress_file("hierarchical rollup")?;
        while self.position < self.groups {
            file.append_batch(&self.take_memory(level, manager.schema(), limit)?)?;
        }
        let Some(file) = file.finish()? else {
            return internal_err!("Empty rollup spill");
        };
        self.cols.clear();
        self.chunks = VecDeque::new();
        self.position = 0;
        self.size = 0;
        self.replay = Some(manager.read_spill_as_stream_unbuffered(file, None)?);
        Ok(())
    }

    async fn take(
        &mut self,
        level: &Level,
        schema: &SchemaRef,
        limit: usize,
    ) -> Result<RecordBatch> {
        if let Some(replay) = &mut self.replay {
            let Some(batch) = replay.try_next().await? else {
                return internal_err!("Incomplete rollup spill");
            };
            if batch.num_rows() != (self.groups - self.position).min(limit) {
                return internal_err!("Unexpected batch size in rollup spill");
            }
            self.position += batch.num_rows();
            Ok(batch)
        } else {
            self.take_memory(level, schema, limit)
        }
    }
}

struct RollupStream {
    pruning: Option<Pruning>,
    input: SendableRecordBatchStream,
    spec: Arc<RollupSpec>,
    sums: Vec<Arc<AggregateFunctionExpr>>,
    schema: SchemaRef,
    batch_size: usize,
    reservation: MemoryReservation,
    spill: SpillManager,
    remaining: Vec<u128>,
    ctx: Arc<TaskContext>,
    ordered: Option<SendableRecordBatchStream>,
    fallbacks: Count,
    baseline: BaselineMetrics,
    deferred: bool,
    deferred_rows: Count,
    decoded_rows: Count,
    inputs: Count,
    merges: Count,
    flushes: Count,
    compact_ns: Count,
    compact_bytes: Count,
    compact_rows: Count,
    slice_rows: Count,
    pending: Vec<Drain>,
    table: Option<Table>,
    ids: Vec<usize>,
    done: bool,
}

impl RollupStream {
    fn flush(&mut self, level: usize) -> Result<()> {
        if let Some(table) = self.table.take() {
            let mut drain = table.drain(level)?;
            let parents: usize = self.pending.iter().map(|b| b.size).sum();
            let pending = parents + self.ids.capacity() * size_of::<usize>();
            // Prune only at EOF. The ordered fallback must consume the original prefix.
            if level == 0 && self.done {
                self.prune_leaf(&mut drain, pending)?;
            }
            // Account for the drain pinned on both sides of the handoff and
            // the writer's row indices. The next grouping level can be much
            // smaller, so charge its actual growth in absorb instead of
            // assuming it will retain a second full set of keys.
            let indices = drain.groups * size_of::<(u32, u32)>();
            let overlap = pending + 2 * drain.size + indices;
            let mut spill = false;
            if drain.groups > self.batch_size && !reserve(&mut self.reservation, overlap)? {
                let start = Instant::now();
                if let Some(copied) =
                    drain.compact(self.batch_size, pending, &mut self.reservation)?
                {
                    self.compact_ns.add(start.elapsed().as_nanos() as usize);
                    self.compact_bytes.add(copied);
                    self.compact_rows.add(drain.groups);
                } else {
                    spill = true;
                }
            } else {
                // Before slicing, the drain still owns its grouping buffers. Trim
                // unused capacity now so the writer need not pin it for every level.
                // Keep the original admission decision and charge the resulting size.
                if drain.groups > self.batch_size {
                    let start = Instant::now();
                    for col in &mut drain.cols {
                        // Measure any buffers the allocator moved, including validity.
                        let buffers = |a: &ArrayRef| {
                            let d = a.to_data();
                            d.buffers()
                                .iter()
                                .chain(d.nulls().map(|n| n.inner().inner()))
                                .map(|b| (b.data_ptr(), b.len()))
                                .collect::<Vec<_>>()
                        };
                        let before = buffers(col);
                        col.shrink_to_fit();
                        for ((old, _), (new, len)) in before.into_iter().zip(buffers(col)) {
                            if old != new {
                                self.compact_bytes.add(len);
                            }
                        }
                    }
                    drain.size = drain.cols.iter().map(|a| a.get_array_memory_size()).sum();
                    self.compact_ns.add(start.elapsed().as_nanos() as usize);
                }
                self.slice_rows.add(drain.groups);
            }
            if spill || !reserve(&mut self.reservation, pending + drain.size)? {
                drain.spill(&self.spill, &self.spec.levels[level], self.batch_size)?;
                self.ids = vec![];
                // The older drains were already covered before this flush.
                self.reservation.try_resize(parents)?;
            }
            self.pending.push(drain);
        }
        Ok(())
    }
    fn absorb(&mut self, level: usize, batch: &RecordBatch) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        // Switch before mutating the leaf. The ordered suffix can decode in
        // smaller pieces after releasing or spilling the accumulated prefix.
        let scratch = self.reservation.new_empty();
        if level == 0 && self.deferred && !deferred::admit(batch, &self.spec.sources, &scratch)? {
            self.ordered = Some(self.resume_in_order(Some(batch.clone()))?);
            return Ok(());
        }
        let shape = &self.spec.levels[level];
        if self.table.is_none() {
            self.table = Some(Table::new(&self.schema, shape, &self.sums)?);
        }
        let Some(table) = self.table.as_mut() else {
            return internal_err!("Missing rollup table");
        };
        if level == 0 {
            if self.deferred {
                self.decoded_rows.add(batch.num_rows());
            }
            table.intern(batch, &self.spec.sources, &mut self.ids)?;
            scratch.free();
            for (sum, &i) in table.sums.iter_mut().zip(&self.spec.arguments) {
                let col = batch.column(i);
                sum.update_batch(std::slice::from_ref(col), &self.ids, None, table.groups)?;
            }
        } else {
            self.merges.add(batch.num_rows());
            table.intern(batch, &shape.keys, &mut self.ids)?;
            let first = shape.keys.len() + shape.constants.len();
            for (sum, state) in table
                .sums
                .iter_mut()
                .zip(batch.columns()[first..].as_chunks::<2>().0)
            {
                sum.merge_batch(state, &self.ids, table.groups)?;
            }
        }
        let bytes = table.size() + self.ids.capacity() * size_of::<usize>();
        let pending: usize = self.pending.iter().map(|b| b.size).sum();
        // Draining one decimal accumulator allocates a dense sum and two bitmaps
        // before dropping its old state. Charge that scratch space to the task pool.
        // There is no universal table-size limit. Flush on real memory pressure or
        // before a single column approaches Arrow's signed 32-bit offset capacity.
        let scratch = table.groups * size_of::<i128>() + 2 * table.groups.div_ceil(8);
        if !reserve(&mut self.reservation, pending + bytes + scratch)?
            || table.key_bytes.iter().any(|&n| n > i32::MAX as usize / 2)
            || table.groups > i32::MAX as usize / size_of::<i128>()
        {
            if level == 0 {
                // No output may escape before we know that the entire input can
                // be regrouped. A later cancellation can depend on this prefix.
                self.ordered = Some(self.resume_in_order(None)?);
            } else {
                self.flushes.add(1);
                self.flush(level)?;
            }
        }
        Ok(())
    }
    async fn next(&mut self) -> Result<Option<RecordBatch>> {
        let elapsed = self.baseline.elapsed_compute().clone();
        loop {
            if let Some(ordered) = &mut self.ordered {
                let batch = ordered.try_next().await?;
                if let Some(b) = &batch {
                    self.baseline.record_output(b.num_rows());
                } else {
                    self.ordered = None;
                    self.done = true;
                    return self.finish();
                }
                return Ok(batch);
            }
            if let Some(top) = self.pending.last_mut() {
                let _timer = elapsed.timer();
                let level = top.level;
                let out = top
                    .take(&self.spec.levels[level], &self.schema, self.batch_size)
                    .await?;
                let last = top.position == top.groups;
                if last {
                    self.pending.pop();
                }
                if level + 1 < self.spec.levels.len() {
                    self.absorb(level + 1, &out)?;
                    if last {
                        self.flush(level + 1)?;
                    }
                } else if last {
                    self.reservation.try_resize(
                        self.pending.iter().map(|b| b.size).sum::<usize>()
                            + self.ids.capacity() * size_of::<usize>(),
                    )?;
                }
                self.baseline.record_output(out.num_rows());
                return Ok(Some(out));
            }
            if self.done {
                return self.finish();
            }
            let batch = self.input.try_next().await?;
            let _timer = elapsed.timer();
            if let Some(batch) = batch {
                if self.deferred {
                    self.deferred_rows.add(batch.num_rows());
                }
                self.inputs.add(batch.num_rows());
                if self.certified(&batch)? {
                    if self.pruning.is_some() {
                        self.absorb_candidates(&batch)?;
                    } else {
                        self.absorb(0, &batch)?;
                    }
                } else {
                    self.ordered = Some(self.resume_in_order(Some(batch))?);
                }
            } else {
                self.done = true;
                self.flush(0)?;
            }
        }
    }
}
