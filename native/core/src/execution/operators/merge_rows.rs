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

use arrow::array::{Array, ArrayRef, BooleanArray, Int64Array, RecordBatch};
use arrow::buffer::BooleanBuffer;
use arrow::compute::kernels::boolean::{and, not};
use arrow::compute::{filter_record_batch, prep_null_mask_filter};
use arrow::datatypes::{DataType, SchemaRef};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::utils::memory::estimate_memory_size;
use datafusion::common::{DataFusionError, HashSet, ScalarValue};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::logical_expr::ColumnarValue;
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::metrics::{
    BaselineMetrics, Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet,
};
use datafusion::{
    execution::TaskContext,
    physical_plan::{
        apply_expression_roots, ChildrenPropertiesMode, DisplayAs, DisplayFormatType,
        ExecutionPlan, Partitioning, PlanProperties, RecordBatchStream, ReplaceChildrenOptions,
        SendableRecordBatchStream,
    },
};
use datafusion_comet_common::offset_limit::{concat_batches_within, BatchLimits};
use datafusion_comet_common::{cast_and_stamp_schema, SparkError};
use futures::{Stream, StreamExt};
use std::{
    collections::VecDeque,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergeActionContext {
    Copy,
    Delete,
    Insert,
    Update,
}

/// A MergeRows instruction: condition plus zero (Discard), one (Keep), or two (Split)
/// output row projections.
#[derive(Debug, Clone)]
pub struct MergeInstructionExec {
    pub condition: Arc<dyn PhysicalExpr>,
    pub outputs: Vec<Vec<Arc<dyn PhysicalExpr>>>,
    pub context: Option<MergeActionContext>,
}

#[derive(Debug, Default)]
struct MergeSemanticMetrics {
    copied: Count,
    inserted: Count,
    deleted: Count,
    updated: Count,
    matched_updated: Count,
    matched_deleted: Count,
    not_matched_by_source_updated: Count,
    not_matched_by_source_deleted: Count,
}

impl MergeSemanticMetrics {
    fn new(metrics: &ExecutionPlanMetricsSet, partition: usize) -> Self {
        Self {
            copied: MetricBuilder::new(metrics).counter("numTargetRowsCopied", partition),
            inserted: MetricBuilder::new(metrics).counter("numTargetRowsInserted", partition),
            deleted: MetricBuilder::new(metrics).counter("numTargetRowsDeleted", partition),
            updated: MetricBuilder::new(metrics).counter("numTargetRowsUpdated", partition),
            matched_updated: MetricBuilder::new(metrics)
                .counter("numTargetRowsMatchedUpdated", partition),
            matched_deleted: MetricBuilder::new(metrics)
                .counter("numTargetRowsMatchedDeleted", partition),
            not_matched_by_source_updated: MetricBuilder::new(metrics)
                .counter("numTargetRowsNotMatchedBySourceUpdated", partition),
            not_matched_by_source_deleted: MetricBuilder::new(metrics)
                .counter("numTargetRowsNotMatchedBySourceDeleted", partition),
        }
    }

    fn record_delete(&self, count: usize, source_present: bool) {
        self.deleted.add(count);
        if source_present {
            self.matched_deleted.add(count);
        } else {
            self.not_matched_by_source_deleted.add(count);
        }
    }

    fn record_update(&self, count: usize, source_present: bool) {
        self.updated.add(count);
        if source_present {
            self.matched_updated.add(count);
        } else {
            self.not_matched_by_source_updated.add(count);
        }
    }

    fn record_instruction(
        &self,
        instruction: &MergeInstructionExec,
        count: usize,
        source_present: bool,
    ) -> Result<(), DataFusionError> {
        match (instruction.outputs.len(), instruction.context) {
            (0, None) => self.record_delete(count, source_present),
            (1, Some(MergeActionContext::Copy)) => self.copied.add(count),
            (1, Some(MergeActionContext::Delete)) => self.record_delete(count, source_present),
            (1, Some(MergeActionContext::Insert)) => self.inserted.add(count),
            (1, Some(MergeActionContext::Update)) | (2, None) => {
                self.record_update(count, source_present)
            }
            (1, None) => (),
            (0 | 2, Some(_)) => {
                return Err(DataFusionError::Internal(
                    "MergeRows: action context is invalid for Discard or Split".to_string(),
                ));
            }
            (outputs, _) => {
                return Err(DataFusionError::Internal(format!(
                    "MergeRows: unsupported instruction output count {outputs}"
                )));
            }
        }
        Ok(())
    }
}

#[derive(Debug)]
struct MergeConfig {
    is_source_row_present: Arc<dyn PhysicalExpr>,
    is_target_row_present: Arc<dyn PhysicalExpr>,
    matched_instructions: Vec<MergeInstructionExec>,
    not_matched_instructions: Vec<MergeInstructionExec>,
    not_matched_by_source_instructions: Vec<MergeInstructionExec>,
    row_id_ordinal: Option<usize>,
    semantic_metrics_required: bool,
}

impl MergeConfig {
    fn validate(
        &self,
        child: &Arc<dyn ExecutionPlan>,
        output_schema: &SchemaRef,
    ) -> Result<(), DataFusionError> {
        if let Some(ordinal) = self.row_id_ordinal {
            let child_schema = child.schema();
            let child_fields = child_schema.fields().len();
            if ordinal >= child_fields {
                return Err(DataFusionError::Internal(format!(
                    "MergeRows: row id ordinal {ordinal} is out of range for a child with \
                     {child_fields} columns"
                )));
            }
            let data_type = child_schema.field(ordinal).data_type();
            if data_type != &DataType::Int64 {
                return Err(DataFusionError::Internal(format!(
                    "MergeRows: row id column at ordinal {ordinal} must be Int64, got {data_type}"
                )));
            }
        }

        let output_width = output_schema.fields().len();
        for (group, instructions) in [
            ("matched", &self.matched_instructions),
            ("not matched", &self.not_matched_instructions),
            (
                "not matched by source",
                &self.not_matched_by_source_instructions,
            ),
        ] {
            for (instruction_index, instruction) in instructions.iter().enumerate() {
                if instruction.outputs.len() > 2 {
                    return Err(DataFusionError::Internal(format!(
                        "MergeRows: {group} instruction {instruction_index} has {} output rows; expected at most 2",
                        instruction.outputs.len()
                    )));
                }
                let valid_context = match instruction.outputs.len() {
                    0 | 2 => instruction.context.is_none(),
                    1 => instruction.context.is_some() || !self.semantic_metrics_required,
                    _ => false,
                };
                if !valid_context {
                    return Err(DataFusionError::Internal(format!(
                        "MergeRows: {group} instruction {instruction_index} has invalid action context for {} output rows",
                        instruction.outputs.len()
                    )));
                }
                for (output_index, output) in instruction.outputs.iter().enumerate() {
                    if output.len() != output_width {
                        return Err(DataFusionError::Internal(format!(
                            "MergeRows: {group} instruction {instruction_index} output {output_index} has {} expressions; expected {output_width}",
                            output.len()
                        )));
                    }
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug)]
pub struct MergeRowsExec {
    config: Arc<MergeConfig>,
    child: Arc<dyn ExecutionPlan>,
    schema: SchemaRef,
    cache: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl MergeRowsExec {
    #[allow(clippy::too_many_arguments)]
    pub fn try_new(
        is_source_row_present: Arc<dyn PhysicalExpr>,
        is_target_row_present: Arc<dyn PhysicalExpr>,
        matched_instructions: Vec<MergeInstructionExec>,
        not_matched_instructions: Vec<MergeInstructionExec>,
        not_matched_by_source_instructions: Vec<MergeInstructionExec>,
        row_id_ordinal: Option<usize>,
        child: Arc<dyn ExecutionPlan>,
        schema: SchemaRef,
    ) -> Result<Self, DataFusionError> {
        Self::try_new_with_semantic_metrics(
            is_source_row_present,
            is_target_row_present,
            matched_instructions,
            not_matched_instructions,
            not_matched_by_source_instructions,
            row_id_ordinal,
            false,
            child,
            schema,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn try_new_with_semantic_metrics(
        is_source_row_present: Arc<dyn PhysicalExpr>,
        is_target_row_present: Arc<dyn PhysicalExpr>,
        matched_instructions: Vec<MergeInstructionExec>,
        not_matched_instructions: Vec<MergeInstructionExec>,
        not_matched_by_source_instructions: Vec<MergeInstructionExec>,
        row_id_ordinal: Option<usize>,
        semantic_metrics_required: bool,
        child: Arc<dyn ExecutionPlan>,
        schema: SchemaRef,
    ) -> Result<Self, DataFusionError> {
        let config = Arc::new(MergeConfig {
            is_source_row_present,
            is_target_row_present,
            matched_instructions,
            not_matched_instructions,
            not_matched_by_source_instructions,
            row_id_ordinal,
            semantic_metrics_required,
        });
        config.validate(&child, &schema)?;

        let cache = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));

        Ok(Self {
            config,
            child,
            schema,
            cache,
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }
}

impl DisplayAs for MergeRowsExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(f, "CometMergeRowsExec")
            }
            DisplayFormatType::TreeRender => unimplemented!(),
        }
    }
}

impl ExecutionPlan for MergeRowsExec {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.child]
    }

    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        let [child] = children.as_slice() else {
            return Err(DataFusionError::Internal(format!(
                "MergeRows expects exactly one child, got {}",
                children.len()
            )));
        };
        let child = Arc::clone(child);
        self.config.validate(&child, &self.schema)?;
        Ok(Arc::new(MergeRowsExec {
            config: Arc::clone(&self.config),
            child,
            schema: Arc::clone(&self.schema),
            cache: Arc::clone(&self.cache),
            metrics: self.metrics.clone(),
        }))
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> datafusion::common::Result<TreeNodeRecursion>,
    ) -> datafusion::common::Result<TreeNodeRecursion> {
        let instructions = self
            .config
            .matched_instructions
            .iter()
            .chain(self.config.not_matched_instructions.iter())
            .chain(self.config.not_matched_by_source_instructions.iter());
        let instruction_expressions = instructions.flat_map(|instruction| {
            std::iter::once(&instruction.condition)
                .chain(instruction.outputs.iter().flat_map(|output| output.iter()))
        });

        apply_expression_roots(
            [
                &self.config.is_source_row_present,
                &self.config.is_target_row_present,
            ]
            .into_iter()
            .chain(instruction_expressions),
            f,
        )
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion::common::Result<SendableRecordBatchStream> {
        let reservation = self.config.row_id_ordinal.map(|_| {
            MemoryConsumer::new(format!("CometMergeRowsExec[{partition}]"))
                .register(&context.runtime_env().memory_pool)
        });
        let child_stream = self.child.execute(partition, Arc::clone(&context))?;
        let semantic_metrics = self
            .config
            .semantic_metrics_required
            .then(|| MergeSemanticMetrics::new(&self.metrics, partition));
        Ok(Box::pin(MergeRowsStream {
            config: Arc::clone(&self.config),
            child_stream,
            schema: Arc::clone(&self.schema),
            seen: HashSet::new(),
            reservation,
            baseline: BaselineMetrics::new(&self.metrics, partition),
            semantic_metrics,
            limits: BatchLimits::new(context.session_config().batch_size()),
            pending: VecDeque::new(),
        }))
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn name(&self) -> &str {
        "CometMergeRowsExec"
    }
}

pub struct MergeRowsStream {
    config: Arc<MergeConfig>,
    child_stream: SendableRecordBatchStream,
    schema: SchemaRef,
    // Partition-scoped so duplicate matches across Arrow batches are still detected.
    seen: HashSet<i64>,
    reservation: Option<MemoryReservation>,
    baseline: BaselineMetrics,
    semantic_metrics: Option<MergeSemanticMetrics>,
    limits: BatchLimits,
    /// Output of the last input batch not yet returned. A split instruction emits two rows per
    /// input row, so one input batch can produce more than one output batch.
    pending: VecDeque<RecordBatch>,
}

const SEEN_FIXED_BYTES: usize = std::mem::size_of::<HashSet<i64>>();
// Covers hashbrown's mirrored control group and minimum small-table allocation.
const SEEN_HASH_TABLE_SLACK_BYTES: usize = 64;

fn estimate_seen_memory_size(num_elements: usize) -> Result<usize, DataFusionError> {
    estimate_memory_size::<i64>(num_elements, SEEN_FIXED_BYTES)?
        .checked_add(SEEN_HASH_TABLE_SLACK_BYTES)
        .ok_or_else(|| {
            DataFusionError::ResourcesExhausted(
                "MergeRows: cardinality memory estimate overflow".to_string(),
            )
        })
}

/// Spark predicates treat NULL as false; Arrow boolean kernels preserve NULL.
fn null_to_false(array: &BooleanArray) -> BooleanArray {
    if array.null_count() == 0 {
        array.clone()
    } else {
        prep_null_mask_filter(array)
    }
}

fn eval_bool(
    expr: &Arc<dyn PhysicalExpr>,
    batch: &RecordBatch,
) -> Result<BooleanArray, DataFusionError> {
    let array: ArrayRef = expr.evaluate(batch)?.into_array(batch.num_rows())?;
    array
        .as_any()
        .downcast_ref::<BooleanArray>()
        .map(null_to_false)
        .ok_or_else(|| DataFusionError::Internal("MergeRows: expected boolean array".to_string()))
}

fn project(
    batch: &RecordBatch,
    exprs: &[Arc<dyn PhysicalExpr>],
    schema: &SchemaRef,
) -> Result<RecordBatch, DataFusionError> {
    let mut columns = Vec::with_capacity(exprs.len());
    for expr in exprs {
        columns.push(expr.evaluate(batch)?.into_array(batch.num_rows())?);
    }
    // Different instructions can infer different nested nullability for the same output column.
    cast_and_stamp_schema("MergeRows", schema, columns, batch.num_rows())
}

fn filter_or_pass_through(
    batch: &RecordBatch,
    mask: &BooleanArray,
) -> Result<RecordBatch, DataFusionError> {
    if mask.true_count() == batch.num_rows() {
        Ok(batch.clone())
    } else {
        filter_record_batch(batch, mask).map_err(|e| e.into())
    }
}

/// Applies an ordered instruction group with Spark's first-match-wins semantics.
/// Output is grouped by the producing instruction; no physical row ordering is advertised.
fn run_group(
    batch: &RecordBatch,
    group_mask: &BooleanArray,
    instructions: &[MergeInstructionExec],
    schema: &SchemaRef,
    source_present: bool,
    metrics: Option<&MergeSemanticMetrics>,
) -> Result<Vec<RecordBatch>, DataFusionError> {
    if instructions.is_empty() || group_mask.true_count() == 0 {
        return Ok(vec![]);
    }

    // Only rows routed to this group may evaluate its clause predicates.
    let mut current = filter_or_pass_through(batch, group_mask)?;
    let mut out = Vec::new();
    let last = instructions.len() - 1;

    for (idx, instr) in instructions.iter().enumerate() {
        if current.num_rows() == 0 {
            break;
        }

        // Remove claimed rows before evaluating later clauses. This matters for ANSI errors in
        // predicates that Spark would never evaluate after an earlier clause matched.
        let fire = match instr.condition.evaluate(&current)? {
            ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))) => {
                BooleanArray::new(BooleanBuffer::new_set(current.num_rows()), None)
            }
            ColumnarValue::Scalar(ScalarValue::Boolean(Some(false) | None)) => continue,
            value => value
                .into_array(current.num_rows())?
                .as_any()
                .downcast_ref::<BooleanArray>()
                .map(null_to_false)
                .ok_or_else(|| {
                    DataFusionError::Internal("MergeRows: expected boolean array".to_string())
                })?,
        };

        if fire.true_count() == 0 {
            continue;
        }

        if let Some(metrics) = metrics {
            metrics.record_instruction(instr, fire.true_count(), source_present)?;
        }

        let filtered = filter_or_pass_through(&current, &fire)?;
        for output_exprs in &instr.outputs {
            out.push(project(&filtered, output_exprs, schema)?);
        }

        if idx != last {
            current = if fire.true_count() == current.num_rows() {
                current.slice(0, 0)
            } else {
                filter_record_batch(&current, &not(&fire)?)?
            };
        }
    }

    Ok(out)
}

fn cardinality_violation() -> DataFusionError {
    DataFusionError::External(Box::new(SparkError::MergeCardinalityViolation))
}

fn reserve_seen_growth(
    seen: &mut HashSet<i64>,
    reservation: &mut MemoryReservation,
) -> Result<(), DataFusionError> {
    let next_len = seen.len().checked_add(1).ok_or_else(|| {
        DataFusionError::ResourcesExhausted(
            "MergeRows: cardinality set length overflow".to_string(),
        )
    })?;
    let projected_bytes = estimate_seen_memory_size(next_len)?;
    let additional = projected_bytes.saturating_sub(reservation.size());
    reservation.try_grow(additional)?;

    if let Err(e) = seen.try_reserve(1) {
        if additional != 0 {
            reservation.shrink(additional);
        }
        return Err(DataFusionError::ResourcesExhausted(format!(
            "MergeRows: failed to allocate cardinality set: {e}"
        )));
    }
    Ok(())
}

/// Detects a target row matched by more than one source row.
fn check_cardinality(
    batch: &RecordBatch,
    matched_mask: &BooleanArray,
    row_id_ordinal: usize,
    seen: &mut HashSet<i64>,
    reservation: &mut MemoryReservation,
) -> Result<(), DataFusionError> {
    let row_ids = batch
        .column(row_id_ordinal)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| {
            DataFusionError::Internal("MergeRows: row id column must be Int64".to_string())
        })?;

    for i in matched_mask.values().set_indices() {
        // Spark's row-id read treats a null long slot as zero.
        let id = if row_ids.is_null(i) {
            0
        } else {
            row_ids.value(i)
        };

        if seen.len() < seen.capacity() {
            if !seen.insert(id) {
                return Err(cardinality_violation());
            }
        } else {
            // Preserve Spark's error precedence: detect duplicates before memory admission.
            if seen.contains(&id) {
                return Err(cardinality_violation());
            }
            reserve_seen_growth(seen, reservation)?;
            seen.insert(id);
        }
    }
    Ok(())
}

fn process_batch_with_metrics(
    batch: RecordBatch,
    config: &MergeConfig,
    seen: &mut HashSet<i64>,
    reservation: Option<&mut MemoryReservation>,
    schema: &SchemaRef,
    metrics: Option<&MergeSemanticMetrics>,
    limits: BatchLimits,
) -> Result<Vec<RecordBatch>, DataFusionError> {
    let source_present = eval_bool(&config.is_source_row_present, &batch)?;
    let target_present = eval_bool(&config.is_target_row_present, &batch)?;

    let matched_mask = and(&target_present, &source_present)?;
    // arrow 59's and_not is wrong for inputs with a non-zero offset (apache/arrow-rs#10698).
    // Go back to and_not once Comet is on arrow 60.
    let not_matched_mask = and(&source_present, &not(&target_present)?)?;
    let not_matched_by_source_mask = and(&target_present, &not(&source_present)?)?;

    // Vectorized cardinality validation can surface before an unrelated per-row expression error;
    // both paths fail the query, but the error selected can differ from Spark in that rare case.
    if let Some(row_id_ordinal) = config.row_id_ordinal {
        let reservation = reservation.ok_or_else(|| {
            DataFusionError::Internal(
                "MergeRows: cardinality checking requires a memory reservation".to_string(),
            )
        })?;
        check_cardinality(&batch, &matched_mask, row_id_ordinal, seen, reservation)?;
    }

    let mut batches = Vec::new();
    for (mask, instructions, source_present) in [
        (&matched_mask, &config.matched_instructions, true),
        (&not_matched_mask, &config.not_matched_instructions, true),
        (
            &not_matched_by_source_mask,
            &config.not_matched_by_source_instructions,
            false,
        ),
    ] {
        batches.extend(run_group(
            &batch,
            mask,
            instructions,
            schema,
            source_present,
            metrics,
        )?);
    }

    Ok(concat_batches_within(schema, &batches, limits)?)
}

#[cfg(test)]
fn process_batch(
    batch: RecordBatch,
    config: &MergeConfig,
    seen: &mut HashSet<i64>,
    reservation: Option<&mut MemoryReservation>,
    schema: &SchemaRef,
) -> Result<RecordBatch, DataFusionError> {
    let batches = process_batch_with_metrics(
        batch,
        config,
        seen,
        reservation,
        schema,
        None,
        BatchLimits::new(usize::MAX),
    )?;
    Ok(arrow::compute::concat_batches(schema, &batches)?)
}

// Bound synchronous all-discard processing so a delete-heavy stream yields cooperatively.
const MAX_DISCARDED_BATCHES_PER_POLL: u32 = 128;

impl Stream for MergeRowsStream {
    type Item = datafusion::common::Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let mut discarded_budget = MAX_DISCARDED_BATCHES_PER_POLL;
        loop {
            if let Some(batch) = this.pending.pop_front() {
                return this.baseline.record_poll(Poll::Ready(Some(Ok(batch))));
            }
            let poll = match this.child_stream.poll_next_unpin(cx) {
                Poll::Ready(Some(Ok(batch))) => {
                    // Keep elapsed_compute scoped to this operator, not the upstream poll.
                    let _timer = this.baseline.elapsed_compute().timer();
                    let result = process_batch_with_metrics(
                        batch,
                        &this.config,
                        &mut this.seen,
                        this.reservation.as_mut(),
                        &this.schema,
                        this.semantic_metrics.as_ref(),
                        this.limits,
                    );
                    match result {
                        Ok(batches) if batches.is_empty() => {
                            discarded_budget -= 1;
                            if discarded_budget == 0 {
                                cx.waker().wake_by_ref();
                                return Poll::Pending;
                            }
                            continue;
                        }
                        Ok(batches) => {
                            this.pending.extend(batches);
                            continue;
                        }
                        Err(e) => Poll::Ready(Some(Err(e))),
                    }
                }
                other => other,
            };
            return this.baseline.record_poll(poll);
        }
    }
}

impl RecordBatchStream for MergeRowsStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int32Array, StructArray};
    use arrow::datatypes::{Field, Schema};
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool, UnboundedMemoryPool};
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::logical_expr::Operator as DFOperator;
    use datafusion::physical_expr::expressions::{binary, col, lit};
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Debug, Default)]
    struct RegistrationCountingPool {
        inner: UnboundedMemoryPool,
        merge_rows_registrations: AtomicUsize,
    }

    impl std::fmt::Display for RegistrationCountingPool {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "RegistrationCountingPool")
        }
    }

    impl MemoryPool for RegistrationCountingPool {
        fn name(&self) -> &str {
            "RegistrationCountingPool"
        }

        fn register(&self, consumer: &MemoryConsumer) {
            if consumer.name().starts_with("CometMergeRowsExec[") {
                self.merge_rows_registrations.fetch_add(1, Ordering::SeqCst);
            }
            self.inner.register(consumer);
        }

        fn unregister(&self, consumer: &MemoryConsumer) {
            self.inner.unregister(consumer);
            if consumer.name().starts_with("CometMergeRowsExec[") {
                self.merge_rows_registrations.fetch_sub(1, Ordering::SeqCst);
            }
        }

        fn grow(&self, reservation: &MemoryReservation, additional: usize) {
            self.inner.grow(reservation, additional);
        }

        fn shrink(&self, reservation: &MemoryReservation, subtractive: usize) {
            self.inner.shrink(reservation, subtractive);
        }

        fn try_grow(
            &self,
            reservation: &MemoryReservation,
            additional: usize,
        ) -> Result<(), DataFusionError> {
            self.inner.try_grow(reservation, additional)
        }

        fn reserved(&self) -> usize {
            self.inner.reserved()
        }
    }

    fn task_context_with_registration_counter(
        pool: &Arc<RegistrationCountingPool>,
    ) -> Arc<TaskContext> {
        let memory_pool = Arc::clone(pool) as Arc<dyn MemoryPool>;
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(memory_pool)
            .build_arc()
            .unwrap();
        Arc::new(TaskContext::default().with_runtime(runtime))
    }

    fn test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("row_id", DataType::Int64, true),
            Field::new("val", DataType::Int32, true),
            Field::new("target_present", DataType::Boolean, false),
            Field::new("source_present", DataType::Boolean, false),
        ]))
    }

    fn test_batch(
        row_ids: Vec<i64>,
        vals: Vec<i32>,
        target: Vec<bool>,
        source: Vec<bool>,
    ) -> RecordBatch {
        RecordBatch::try_new(
            test_schema(),
            vec![
                Arc::new(Int64Array::from(row_ids)),
                Arc::new(Int32Array::from(vals)),
                Arc::new(BooleanArray::from(target)),
                Arc::new(BooleanArray::from(source)),
            ],
        )
        .unwrap()
    }

    fn test_reservation() -> MemoryReservation {
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        MemoryConsumer::new("test").register(&pool)
    }

    fn out_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("val", DataType::Int32, true)]))
    }

    fn keep_all() -> MergeInstructionExec {
        MergeInstructionExec {
            condition: lit(true),
            outputs: vec![vec![col("val", &test_schema()).unwrap()]],
            context: None,
        }
    }

    fn discard_all() -> MergeInstructionExec {
        MergeInstructionExec {
            condition: lit(true),
            outputs: vec![],
            context: None,
        }
    }

    fn test_config(
        matched_instructions: Vec<MergeInstructionExec>,
        not_matched_instructions: Vec<MergeInstructionExec>,
        not_matched_by_source_instructions: Vec<MergeInstructionExec>,
        row_id_ordinal: Option<usize>,
    ) -> MergeConfig {
        MergeConfig {
            is_source_row_present: col("source_present", &test_schema()).unwrap(),
            is_target_row_present: col("target_present", &test_schema()).unwrap(),
            matched_instructions,
            not_matched_instructions,
            not_matched_by_source_instructions,
            row_id_ordinal,
            semantic_metrics_required: false,
        }
    }

    /// A marker column that starts `offset` bits into its buffer.
    fn sliced_marker(values: &[bool], offset: usize) -> BooleanArray {
        let padded = [vec![false; offset], values.to_vec()].concat();
        BooleanArray::from(padded).slice(offset, values.len())
    }

    #[test]
    fn not_matched_masks_with_sliced_markers() {
        // The markers are IsNotNull over join output columns. On a sliced batch IsNotNull keeps
        // the slice's offset for a column with nulls and returns offset 0 for one without, so
        // the two masks can start at the same non-zero offset or at different offsets.
        // 1001 rows span several 64-bit words and end in a partial byte.
        let len = 1001;
        let target: Vec<bool> = (0..len).map(|i| i % 3 != 0).collect();
        let source: Vec<bool> = (0..len).map(|i| i % 5 == 0).collect();
        let rows = |keep: fn(bool, bool) -> bool| -> Vec<i32> {
            (0..len)
                .filter(|&i| keep(target[i], source[i]))
                .map(|i| i as i32)
                .collect()
        };
        let not_matched = test_config(
            vec![discard_all()],
            vec![keep_all()],
            vec![discard_all()],
            None,
        );
        let not_matched_by_source = test_config(
            vec![discard_all()],
            vec![discard_all()],
            vec![keep_all()],
            None,
        );
        let cases = [
            (&not_matched, rows(|t, s| s && !t)),
            (&not_matched_by_source, rows(|t, s| t && !s)),
        ];
        for (target_offset, source_offset) in [(0, 3), (3, 0), (7, 7), (64, 64)] {
            for (config, expected) in &cases {
                let batch = RecordBatch::try_new(
                    test_schema(),
                    vec![
                        Arc::new(Int64Array::from_iter_values(0..len as i64)),
                        Arc::new(Int32Array::from_iter_values(0..len as i32)),
                        Arc::new(sliced_marker(&target, target_offset)),
                        Arc::new(sliced_marker(&source, source_offset)),
                    ],
                )
                .unwrap();
                let out = process_batch(
                    batch,
                    config,
                    &mut HashSet::new(),
                    Some(&mut test_reservation()),
                    &out_schema(),
                )
                .unwrap();
                let vals = out.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
                let mut got: Vec<i32> = vals.iter().flatten().collect();
                got.sort();
                assert_eq!(
                    &got, expected,
                    "target offset {target_offset}, source offset {source_offset}"
                );
            }
        }
    }

    #[test]
    fn keep_matched_discard_rest() {
        let batch = test_batch(
            vec![1, 2, 3],
            vec![10, 20, 30],
            vec![true, false, true],
            vec![true, true, false],
        );
        let config = test_config(
            vec![keep_all()],
            vec![keep_all()],
            vec![discard_all()],
            None,
        );
        let out = process_batch(
            batch,
            &config,
            &mut HashSet::new(),
            Some(&mut test_reservation()),
            &out_schema(),
        )
        .unwrap();
        let vals = out.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
        let mut got: Vec<i32> = vals.iter().flatten().collect();
        got.sort();
        assert_eq!(got, vec![10, 20]);
    }

    #[test]
    fn first_match_wins_ordering() {
        let batch = test_batch(vec![1], vec![5], vec![true], vec![true]);
        let cond_false = MergeInstructionExec {
            condition: binary(
                col("val", &test_schema()).unwrap(),
                DFOperator::Gt,
                lit(100i32),
                &test_schema(),
            )
            .unwrap(),
            outputs: vec![vec![lit(1i32)]],
            context: None,
        };
        let cond_true = MergeInstructionExec {
            condition: lit(true),
            outputs: vec![vec![lit(2i32)]],
            context: None,
        };
        let config = test_config(vec![cond_false, cond_true], vec![], vec![], None);
        let out = process_batch(
            batch,
            &config,
            &mut HashSet::new(),
            Some(&mut test_reservation()),
            &out_schema(),
        )
        .unwrap();
        let vals = out.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(vals.value(0), 2);
    }

    #[test]
    fn later_condition_is_not_evaluated_on_an_already_claimed_row() {
        let batch = test_batch(vec![1, 2], vec![0, 2], vec![true, true], vec![true, true]);
        let claims_zero = MergeInstructionExec {
            condition: binary(
                col("val", &test_schema()).unwrap(),
                DFOperator::Eq,
                lit(0i32),
                &test_schema(),
            )
            .unwrap(),
            outputs: vec![vec![lit(111i32)]],
            context: None,
        };
        let divides_by_val = MergeInstructionExec {
            condition: binary(
                binary(
                    lit(2i32),
                    DFOperator::Divide,
                    col("val", &test_schema()).unwrap(),
                    &test_schema(),
                )
                .unwrap(),
                DFOperator::Gt,
                lit(0i32),
                &test_schema(),
            )
            .unwrap(),
            outputs: vec![vec![lit(222i32)]],
            context: None,
        };
        let config = test_config(vec![claims_zero, divides_by_val], vec![], vec![], None);
        let out = process_batch(
            batch,
            &config,
            &mut HashSet::new(),
            Some(&mut test_reservation()),
            &out_schema(),
        )
        .unwrap();
        let vals = out.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
        let mut got: Vec<i32> = vals.iter().flatten().collect();
        got.sort();
        assert_eq!(got, vec![111, 222]);
    }

    #[test]
    fn null_condition_falls_through_to_next_instruction() {
        let batch = RecordBatch::try_new(
            test_schema(),
            vec![
                Arc::new(Int64Array::from(vec![1i64])),
                Arc::new(Int32Array::from(vec![None::<i32>])),
                Arc::new(BooleanArray::from(vec![true])),
                Arc::new(BooleanArray::from(vec![true])),
            ],
        )
        .unwrap();
        let cond_null = MergeInstructionExec {
            condition: binary(
                col("val", &test_schema()).unwrap(),
                DFOperator::Gt,
                lit(100i32),
                &test_schema(),
            )
            .unwrap(),
            outputs: vec![vec![lit(1i32)]],
            context: None,
        };
        let keep_catch_all = MergeInstructionExec {
            condition: lit(true),
            outputs: vec![vec![lit(2i32)]],
            context: None,
        };
        let config = test_config(vec![cond_null, keep_catch_all], vec![], vec![], None);
        let out = process_batch(
            batch,
            &config,
            &mut HashSet::new(),
            Some(&mut test_reservation()),
            &out_schema(),
        )
        .unwrap();
        assert_eq!(
            out.num_rows(),
            1,
            "row with a NULL clause condition must fall through to the catch-all Keep, not \
             disappear from the rewritten data file"
        );
        let vals = out.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(vals.value(0), 2);
    }

    #[test]
    fn null_row_presence_flag_treated_as_false() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("row_id", DataType::Int64, true),
            Field::new("val", DataType::Int32, true),
            Field::new("target_present", DataType::Boolean, true),
            Field::new("source_present", DataType::Boolean, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1i64])),
                Arc::new(Int32Array::from(vec![10])),
                Arc::new(BooleanArray::from(vec![Some(true)])),
                Arc::new(BooleanArray::from(vec![None::<bool>])),
            ],
        )
        .unwrap();
        let config = MergeConfig {
            is_source_row_present: col("source_present", &schema).unwrap(),
            is_target_row_present: col("target_present", &schema).unwrap(),
            matched_instructions: vec![],
            not_matched_instructions: vec![],
            not_matched_by_source_instructions: vec![MergeInstructionExec {
                condition: lit(true),
                outputs: vec![vec![col("val", &schema).unwrap()]],
                context: None,
            }],
            row_id_ordinal: None,
            semantic_metrics_required: false,
        };
        let out = process_batch(
            batch,
            &config,
            &mut HashSet::new(),
            Some(&mut test_reservation()),
            &out_schema(),
        )
        .unwrap();
        assert_eq!(out.num_rows(), 1);
        let vals = out.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(vals.value(0), 10);
    }

    #[test]
    fn condition_not_evaluated_outside_its_group() {
        let batch = test_batch(vec![1, 2], vec![0, 5], vec![true, false], vec![true, true]);
        let div_cond = MergeInstructionExec {
            condition: binary(
                binary(
                    lit(10i32),
                    DFOperator::Divide,
                    col("val", &test_schema()).unwrap(),
                    &test_schema(),
                )
                .unwrap(),
                DFOperator::Gt,
                lit(1i32),
                &test_schema(),
            )
            .unwrap(),
            outputs: vec![vec![col("val", &test_schema()).unwrap()]],
            context: None,
        };
        assert!(
            eval_bool(&div_cond.condition, &batch).is_err(),
            "test is only meaningful if batch-wide evaluation of this condition errors"
        );
        let config = test_config(vec![keep_all()], vec![div_cond], vec![], None);
        let out = process_batch(
            batch,
            &config,
            &mut HashSet::new(),
            Some(&mut test_reservation()),
            &out_schema(),
        )
        .expect("not-matched condition must not be evaluated against the matched row");
        let vals = out.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
        let mut got: Vec<i32> = vals.iter().flatten().collect();
        got.sort();
        assert_eq!(got, vec![0, 5]);
    }

    fn bounded_reservation(limit: usize) -> MemoryReservation {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(limit));
        MemoryConsumer::new("test").register(&pool)
    }

    fn run_cardinality(
        n: usize,
        batch_rows: usize,
        reservation: &mut MemoryReservation,
    ) -> Result<HashSet<i64>, DataFusionError> {
        let mut seen = HashSet::new();
        let mut next = 0i64;
        while (next as usize) < n {
            let end = ((next as usize) + batch_rows).min(n) as i64;
            let ids: Vec<i64> = (next..end).collect();
            let len = ids.len();
            let batch = test_batch(ids, vec![0; len], vec![true; len], vec![true; len]);
            let mask = BooleanArray::from(vec![true; len]);
            check_cardinality(&batch, &mask, 0, &mut seen, reservation)?;
            next = end;
        }
        Ok(seen)
    }

    fn assert_seen_fully_reserved(seen: &HashSet<i64>, reservation: &MemoryReservation) {
        let actual = seen.allocation_size().saturating_add(SEEN_FIXED_BYTES);
        assert!(
            reservation.size() >= actual,
            "reserved {} bytes < actual HashSet footprint {} bytes (len={}, capacity={})",
            reservation.size(),
            actual,
            seen.len(),
            seen.capacity()
        );
    }

    #[test]
    fn insert_only_merge_does_not_register_memory_consumer() {
        use datafusion::datasource::memory::MemorySourceConfig;

        let source = MemorySourceConfig::try_new_exec(&[vec![]], test_schema(), None).unwrap();
        let exec = MergeRowsExec::try_new(
            col("source_present", &test_schema()).unwrap(),
            col("target_present", &test_schema()).unwrap(),
            vec![],
            vec![keep_all()],
            vec![],
            None,
            source,
            out_schema(),
        )
        .unwrap();
        let pool = Arc::new(RegistrationCountingPool::default());
        let stream = exec
            .execute(0, task_context_with_registration_counter(&pool))
            .unwrap();

        assert_eq!(
            pool.merge_rows_registrations.load(Ordering::SeqCst),
            0,
            "insert-only MERGE must not register an unused memory consumer"
        );
        drop(stream);
        assert_eq!(pool.merge_rows_registrations.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn cardinality_merge_registers_memory_consumer() {
        use datafusion::datasource::memory::MemorySourceConfig;

        let source = MemorySourceConfig::try_new_exec(&[vec![]], test_schema(), None).unwrap();
        let exec = MergeRowsExec::try_new(
            col("source_present", &test_schema()).unwrap(),
            col("target_present", &test_schema()).unwrap(),
            vec![keep_all()],
            vec![],
            vec![],
            Some(0),
            source,
            out_schema(),
        )
        .unwrap();
        let pool = Arc::new(RegistrationCountingPool::default());
        let stream = exec
            .execute(0, task_context_with_registration_counter(&pool))
            .unwrap();

        assert_eq!(pool.merge_rows_registrations.load(Ordering::SeqCst), 1);
        drop(stream);
        assert_eq!(
            pool.merge_rows_registrations.load(Ordering::SeqCst),
            0,
            "dropping the stream must unregister the memory consumer"
        );
    }

    #[test]
    fn cardinality_state_is_accounted_to_the_memory_pool() {
        let mut reservation = test_reservation();
        let seen = run_cardinality(9, 4, &mut reservation).unwrap();
        assert!(
            reservation.size() > 0,
            "`seen` must be visible to the memory pool"
        );
        assert_seen_fully_reserved(&seen, &reservation);
    }

    #[test]
    fn cardinality_reservation_covers_actual_hashbrown_allocations() {
        for &(n, batch_rows) in &[
            (1usize, 1usize),
            (2, 1),
            (3, 1),
            (7, 1),
            (8, 1),
            (9, 1),
            (17, 1),
            (64, 8),
            (200, 16),
        ] {
            let mut reservation = test_reservation();
            let seen = run_cardinality(n, batch_rows, &mut reservation).unwrap();
            assert_seen_fully_reserved(&seen, &reservation);
        }
    }

    #[test]
    fn cardinality_state_cannot_exceed_a_bounded_pool() {
        let n = 917_505;
        let mut reservation = bounded_reservation(16 * 1024 * 1024);
        let err = run_cardinality(n, 4096, &mut reservation).unwrap_err();
        assert!(
            matches!(err, DataFusionError::ResourcesExhausted(_)),
            "expected the pool to reject the oversized cardinality table, got {err}"
        );

        let needed = estimate_seen_memory_size(n).unwrap();
        let mut ok_reservation = bounded_reservation(needed + 8 * 1024 * 1024);
        let seen = run_cardinality(n, 4096, &mut ok_reservation).unwrap();
        assert_eq!(seen.len(), n);
        assert_seen_fully_reserved(&seen, &ok_reservation);
    }

    #[test]
    fn cardinality_violation_wins_over_memory_exhaustion() {
        let mut seen = HashSet::new();
        let mut warmup_reservation = test_reservation();
        let mut next_id = 1i64;

        while seen.len() < seen.capacity().max(1) {
            let batch = test_batch(vec![next_id], vec![0], vec![true], vec![true]);
            check_cardinality(
                &batch,
                &BooleanArray::from(vec![true]),
                0,
                &mut seen,
                &mut warmup_reservation,
            )
            .unwrap();
            next_id += 1;
        }
        assert_eq!(seen.len(), seen.capacity(), "table must be full");

        let duplicate = test_batch(vec![1], vec![0], vec![true], vec![true]);
        let mut zero_budget = bounded_reservation(0);
        let duplicate_err = check_cardinality(
            &duplicate,
            &BooleanArray::from(vec![true]),
            0,
            &mut seen,
            &mut zero_budget,
        )
        .unwrap_err();
        assert!(
            duplicate_err
                .to_string()
                .contains("MERGE_CARDINALITY_VIOLATION"),
            "expected cardinality violation before pool admission, got {duplicate_err}"
        );

        let new_id = test_batch(vec![next_id], vec![0], vec![true], vec![true]);
        let memory_err = check_cardinality(
            &new_id,
            &BooleanArray::from(vec![true]),
            0,
            &mut seen,
            &mut zero_budget,
        )
        .unwrap_err();
        assert!(
            matches!(memory_err, DataFusionError::ResourcesExhausted(_)),
            "expected memory exhaustion for a new id at capacity, got {memory_err}"
        );
    }

    #[test]
    fn cardinality_violation_detected() {
        let batch = test_batch(vec![1, 1], vec![10, 20], vec![true, true], vec![true, true]);
        let matched_mask = BooleanArray::from(vec![true, true]);
        let mut seen = HashSet::new();
        let result =
            check_cardinality(&batch, &matched_mask, 0, &mut seen, &mut test_reservation());
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("MERGE_CARDINALITY_VIOLATION"));
    }

    #[test]
    fn split_produces_two_rows() {
        let batch = test_batch(vec![1], vec![7], vec![true], vec![true]);
        let split = MergeInstructionExec {
            condition: lit(true),
            outputs: vec![vec![lit(1i32)], vec![lit(2i32)]],
            context: None,
        };
        let config = test_config(vec![split], vec![], vec![], None);
        let out = process_batch(
            batch,
            &config,
            &mut HashSet::new(),
            Some(&mut test_reservation()),
            &out_schema(),
        )
        .unwrap();
        let vals = out.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
        let got: Vec<i32> = vals.iter().flatten().collect();
        assert_eq!(got, vec![1, 2]);
    }

    fn string_split_output(max_rows: usize, offset_limit: usize) -> Vec<RecordBatch> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("val", DataType::Int32, true),
            Field::new("s", DataType::Utf8, true),
        ]));
        let split = MergeInstructionExec {
            condition: lit(true),
            outputs: vec![
                vec![col("val", &test_schema()).unwrap(), lit("xxxx")],
                vec![col("val", &test_schema()).unwrap(), lit("yy")],
            ],
            context: None,
        };
        let config = test_config(vec![split], vec![], vec![], None);
        let batch = test_batch(
            vec![1, 2, 3, 4],
            vec![10, 11, 12, 13],
            vec![true; 4],
            vec![true; 4],
        );
        process_batch_with_metrics(
            batch,
            &config,
            &mut HashSet::new(),
            None,
            &schema,
            None,
            BatchLimits {
                max_rows,
                offset_limit,
            },
        )
        .unwrap()
    }

    fn vals_and_strings(batches: &[RecordBatch]) -> Vec<Vec<(i32, String)>> {
        use arrow::array::AsArray;
        batches
            .iter()
            .map(|batch| {
                let vals = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                let strings = batch.column(1).as_string::<i32>();
                vals.values()
                    .iter()
                    .zip(strings.iter())
                    .map(|(v, s)| (*v, s.unwrap().to_string()))
                    .collect()
            })
            .collect()
    }

    #[test]
    fn split_output_keeps_one_batch_within_the_limits() {
        let out = string_split_output(8, i32::MAX as usize);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].num_rows(), 8);
    }

    #[test]
    fn split_output_is_cut_by_batch_size_and_offset_limit() {
        // The first output's rows hold 16 bytes of strings and the second's 8. A batch takes at
        // most 3 rows and 10 bytes, so the first output's rows go out two at a time.
        let out = string_split_output(3, 10);
        let x = |v| (v, "xxxx".to_string());
        let y = |v| (v, "yy".to_string());
        assert_eq!(
            vals_and_strings(&out),
            vec![
                vec![x(10), x(11)],
                vec![x(12), x(13)],
                vec![y(10), y(11), y(12)],
                vec![y(13)],
            ]
        );
    }

    #[tokio::test]
    async fn stream_returns_every_batch_of_one_input() {
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::prelude::{SessionConfig, SessionContext};

        let batch = test_batch(
            vec![1, 2, 3],
            vec![10, 11, 12],
            vec![true; 3],
            vec![true; 3],
        );
        let source = MemorySourceConfig::try_new_exec(&[vec![batch]], test_schema(), None).unwrap();
        let split = MergeInstructionExec {
            condition: lit(true),
            outputs: vec![vec![col("val", &test_schema()).unwrap()], vec![lit(0i32)]],
            context: None,
        };
        let exec = MergeRowsExec::try_new(
            col("source_present", &test_schema()).unwrap(),
            col("target_present", &test_schema()).unwrap(),
            vec![split],
            vec![],
            vec![],
            None,
            source,
            out_schema(),
        )
        .unwrap();

        let ctx = SessionContext::new_with_config(SessionConfig::new().with_batch_size(4));
        let mut stream = exec.execute(0, ctx.task_ctx()).unwrap();
        let mut batches = Vec::new();
        while let Some(batch) = stream.next().await {
            batches.push(batch.unwrap());
        }
        let vals: Vec<Vec<i32>> = batches
            .iter()
            .map(|b| {
                let vals = b.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
                vals.values().to_vec()
            })
            .collect();
        assert_eq!(vals, vec![vec![10, 11, 12], vec![0, 0, 0]]);
    }

    #[test]
    fn semantic_metrics_count_all_merge_actions_once_per_input_row() {
        let batch = test_batch(
            vec![1, 2, 3, 4, 5, 6],
            vec![10, 11, 12, 13, 14, 15],
            vec![true, true, true, true, false, true],
            vec![true, true, true, true, true, false],
        );
        let clause =
            |value: i32, outputs: Vec<Vec<Arc<dyn PhysicalExpr>>>, context| MergeInstructionExec {
                condition: binary(
                    col("val", &test_schema()).unwrap(),
                    DFOperator::Eq,
                    lit(value),
                    &test_schema(),
                )
                .unwrap(),
                outputs,
                context,
            };
        let value_projection = || vec![col("val", &test_schema()).unwrap()];
        let config = MergeConfig {
            is_source_row_present: col("source_present", &test_schema()).unwrap(),
            is_target_row_present: col("target_present", &test_schema()).unwrap(),
            matched_instructions: vec![
                clause(10, vec![value_projection()], Some(MergeActionContext::Copy)),
                clause(11, vec![], None),
                clause(
                    12,
                    vec![value_projection()],
                    Some(MergeActionContext::Update),
                ),
                clause(13, vec![vec![lit(13i32)], vec![lit(13i32)]], None),
            ],
            not_matched_instructions: vec![clause(
                14,
                vec![value_projection()],
                Some(MergeActionContext::Insert),
            )],
            not_matched_by_source_instructions: vec![clause(
                15,
                vec![value_projection()],
                Some(MergeActionContext::Delete),
            )],
            row_id_ordinal: None,
            semantic_metrics_required: true,
        };
        let metrics = MergeSemanticMetrics::default();
        let output = process_batch_with_metrics(
            batch,
            &config,
            &mut HashSet::new(),
            Some(&mut test_reservation()),
            &out_schema(),
            Some(&metrics),
            BatchLimits::new(8192),
        )
        .unwrap();

        assert_eq!(output.iter().map(RecordBatch::num_rows).sum::<usize>(), 6);
        assert_eq!(metrics.copied.value(), 1);
        assert_eq!(metrics.inserted.value(), 1);
        assert_eq!(metrics.deleted.value(), 2);
        assert_eq!(metrics.updated.value(), 2);
        assert_eq!(metrics.matched_updated.value(), 2);
        assert_eq!(metrics.matched_deleted.value(), 1);
        assert_eq!(metrics.not_matched_by_source_updated.value(), 0);
        assert_eq!(metrics.not_matched_by_source_deleted.value(), 1);
    }

    #[test]
    fn cardinality_violation_detected_for_null_row_ids() {
        let batch = RecordBatch::try_new(
            test_schema(),
            vec![
                Arc::new(Int64Array::from(vec![None, None])),
                Arc::new(Int32Array::from(vec![10, 20])),
                Arc::new(BooleanArray::from(vec![true, true])),
                Arc::new(BooleanArray::from(vec![true, true])),
            ],
        )
        .unwrap();
        let matched_mask = BooleanArray::from(vec![true, true]);
        let result = check_cardinality(
            &batch,
            &matched_mask,
            0,
            &mut HashSet::new(),
            &mut test_reservation(),
        );
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("MERGE_CARDINALITY_VIOLATION"));
    }

    #[tokio::test]
    async fn all_discarded_batch_is_not_emitted() {
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::prelude::SessionContext;

        let discarded = test_batch(vec![1], vec![10], vec![true], vec![true]);
        let kept = test_batch(vec![2], vec![20], vec![false], vec![true]);
        let source =
            MemorySourceConfig::try_new_exec(&[vec![discarded, kept]], test_schema(), None)
                .unwrap();

        let exec = MergeRowsExec::try_new(
            col("source_present", &test_schema()).unwrap(),
            col("target_present", &test_schema()).unwrap(),
            vec![discard_all()],
            vec![keep_all()],
            vec![],
            None,
            source,
            out_schema(),
        )
        .unwrap();

        let ctx = SessionContext::new();
        let mut stream = exec.execute(0, ctx.task_ctx()).unwrap();
        let mut batches = Vec::new();
        while let Some(batch) = stream.next().await {
            batches.push(batch.unwrap());
        }
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
    }

    #[test]
    fn instruction_with_more_than_two_outputs_is_rejected() {
        use datafusion::datasource::memory::MemorySourceConfig;
        let source = MemorySourceConfig::try_new_exec(&[vec![]], test_schema(), None).unwrap();
        let invalid = MergeInstructionExec {
            condition: lit(true),
            outputs: vec![vec![lit(1i32)], vec![lit(2i32)], vec![lit(3i32)]],
            context: None,
        };
        let err = MergeRowsExec::try_new(
            col("source_present", &test_schema()).unwrap(),
            col("target_present", &test_schema()).unwrap(),
            vec![invalid],
            vec![],
            vec![],
            None,
            source,
            out_schema(),
        )
        .unwrap_err();
        assert!(err.to_string().contains("expected at most 2"));
    }

    #[test]
    fn instruction_output_width_must_match_operator_schema() {
        use datafusion::datasource::memory::MemorySourceConfig;
        let source = MemorySourceConfig::try_new_exec(&[vec![]], test_schema(), None).unwrap();
        let invalid = MergeInstructionExec {
            condition: lit(true),
            outputs: vec![vec![lit(1i32), lit(2i32)]],
            context: None,
        };
        let err = MergeRowsExec::try_new(
            col("source_present", &test_schema()).unwrap(),
            col("target_present", &test_schema()).unwrap(),
            vec![invalid],
            vec![],
            vec![],
            None,
            source,
            out_schema(),
        )
        .unwrap_err();
        assert!(err.to_string().contains("expected 1"));
    }

    #[test]
    fn out_of_range_row_id_ordinal_is_rejected() {
        use datafusion::datasource::memory::MemorySourceConfig;
        let source = MemorySourceConfig::try_new_exec(&[vec![]], test_schema(), None).unwrap();
        let err = MergeRowsExec::try_new(
            col("source_present", &test_schema()).unwrap(),
            col("target_present", &test_schema()).unwrap(),
            vec![keep_all()],
            vec![],
            vec![],
            Some(99),
            source,
            out_schema(),
        )
        .unwrap_err();
        assert!(err.to_string().contains("row id ordinal"));
    }

    #[test]
    fn non_int64_row_id_is_rejected_at_plan_construction() {
        use datafusion::datasource::memory::MemorySourceConfig;
        let wrong_schema = Arc::new(Schema::new(vec![
            Field::new("row_id", DataType::Int32, true),
            Field::new("val", DataType::Int32, true),
            Field::new("target_present", DataType::Boolean, false),
            Field::new("source_present", DataType::Boolean, false),
        ]));
        let source =
            MemorySourceConfig::try_new_exec(&[vec![]], Arc::clone(&wrong_schema), None).unwrap();
        let err = MergeRowsExec::try_new(
            col("source_present", &wrong_schema).unwrap(),
            col("target_present", &wrong_schema).unwrap(),
            vec![],
            vec![],
            vec![],
            Some(0),
            source,
            out_schema(),
        )
        .unwrap_err();
        assert!(err.to_string().contains("must be Int64"));
    }

    #[test]
    fn replace_children_rejects_ordinal_out_of_range_for_new_child() {
        use datafusion::datasource::memory::MemorySourceConfig;
        let original_schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
            Field::new("c", DataType::Int32, true),
            Field::new("row_id", DataType::Int64, true),
        ]));
        let source =
            MemorySourceConfig::try_new_exec(&[vec![]], Arc::clone(&original_schema), None)
                .unwrap();
        let exec = Arc::new(
            MergeRowsExec::try_new(
                lit(true),
                lit(true),
                vec![],
                vec![],
                vec![],
                Some(3),
                source,
                out_schema(),
            )
            .unwrap(),
        );

        let narrow_schema = Arc::new(Schema::new(vec![Field::new(
            "row_id",
            DataType::Int64,
            true,
        )]));
        let narrow_child =
            MemorySourceConfig::try_new_exec(&[vec![]], narrow_schema, None).unwrap();
        let err = exec
            .replace_children(
                vec![narrow_child],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
            .unwrap_err();
        assert!(
            err.to_string().contains("out of range"),
            "expected an out-of-range ordinal error, got: {err}"
        );
    }

    #[test]
    fn replace_children_rejects_wrong_arity() {
        use datafusion::datasource::memory::MemorySourceConfig;
        let source = MemorySourceConfig::try_new_exec(&[vec![]], test_schema(), None).unwrap();
        let exec = Arc::new(
            MergeRowsExec::try_new(
                col("source_present", &test_schema()).unwrap(),
                col("target_present", &test_schema()).unwrap(),
                vec![keep_all()],
                vec![],
                vec![],
                Some(0),
                source,
                out_schema(),
            )
            .unwrap(),
        );
        let no_children = Arc::clone(&exec)
            .replace_children(
                vec![],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
            .unwrap_err();
        assert!(no_children.to_string().contains("exactly one child"));

        let child_a = MemorySourceConfig::try_new_exec(&[vec![]], test_schema(), None).unwrap();
        let child_b = MemorySourceConfig::try_new_exec(&[vec![]], test_schema(), None).unwrap();
        let two_children = exec
            .replace_children(
                vec![child_a, child_b],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
            .unwrap_err();
        assert!(two_children.to_string().contains("exactly one child"));
    }

    #[test]
    fn replace_children_revalidates_row_id_schema() {
        use datafusion::datasource::memory::MemorySourceConfig;
        let source = MemorySourceConfig::try_new_exec(&[vec![]], test_schema(), None).unwrap();
        let exec = Arc::new(
            MergeRowsExec::try_new(
                col("source_present", &test_schema()).unwrap(),
                col("target_present", &test_schema()).unwrap(),
                vec![keep_all()],
                vec![],
                vec![],
                Some(0),
                source,
                out_schema(),
            )
            .unwrap(),
        );

        let narrow_schema = Arc::new(Schema::new(vec![Field::new(
            "only_col",
            DataType::Int32,
            true,
        )]));
        let narrow_child =
            MemorySourceConfig::try_new_exec(&[vec![]], narrow_schema, None).unwrap();
        let err = exec
            .replace_children(
                vec![narrow_child],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
            .unwrap_err();
        assert!(err.to_string().contains("must be Int64"));
    }

    #[test]
    fn cardinality_violation_detected_across_batches() {
        let mut seen = HashSet::new();
        let batch1 = test_batch(vec![1], vec![10], vec![true], vec![true]);
        let batch2 = test_batch(vec![1], vec![20], vec![true], vec![true]);
        let config = test_config(vec![keep_all()], vec![], vec![], Some(0));

        let first = process_batch(
            batch1,
            &config,
            &mut seen,
            Some(&mut test_reservation()),
            &out_schema(),
        );
        assert!(first.is_ok());

        let second = process_batch(
            batch2,
            &config,
            &mut seen,
            Some(&mut test_reservation()),
            &out_schema(),
        );
        assert!(second.is_err());
        assert!(second
            .unwrap_err()
            .to_string()
            .contains("MERGE_CARDINALITY_VIOLATION"));
    }

    #[test]
    fn project_reconciles_nested_struct_nullability_with_declared_schema() {
        let source_field = Field::new("n", DataType::Boolean, false);
        let source_schema = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Struct(vec![source_field.clone()].into()),
            true,
        )]));
        let inner_values: ArrayRef = Arc::new(BooleanArray::from(vec![true]));
        let payload_array: ArrayRef = Arc::new(StructArray::new(
            vec![source_field].into(),
            vec![inner_values],
            None,
        ));
        let batch = RecordBatch::try_new(Arc::clone(&source_schema), vec![payload_array]).unwrap();

        let target_field = Field::new("n", DataType::Boolean, true);
        let out_schema = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Struct(vec![target_field].into()),
            true,
        )]));

        let out = project(
            &batch,
            &[col("payload", &source_schema).unwrap()],
            &out_schema,
        )
        .expect("project must reconcile projected nested nullability with the declared schema");
        assert_eq!(
            out.schema().field(0).data_type(),
            out_schema.field(0).data_type()
        );
    }
}
