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

//! Remove rows that already have K strictly better rows in their input batch.
//! The original sort and streaming rank limit still decide the result across batches.

use super::{build_key_encoder, KeyEncoder, WindowFnKind};
use arrow::array::{Array, AsArray, BooleanArray, RecordBatch};
use arrow::compute::filter_record_batch;
use arrow::datatypes::DataType;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, HashMap, Result};
use datafusion::execution::{memory_pool::MemoryConsumer, TaskContext};
use datafusion::physical_expr::{expressions::Column, PhysicalExpr, PhysicalSortExpr};
use datafusion::physical_plan::execution_plan::CardinalityEffect;
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    apply_expression_roots, DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties,
    PlanProperties, SendableRecordBatchStream,
};
use futures::StreamExt;
use std::fmt::Formatter;
use std::sync::Arc;

const MAX_SCRATCH: usize = 8 << 20;

#[derive(Debug)]
pub struct RankCandidatesExec {
    input: Arc<dyn ExecutionPlan>,
    partition: Vec<PhysicalSortExpr>,
    order: Vec<PhysicalSortExpr>,
    fetch: usize,
    metrics: ExecutionPlanMetricsSet,
}

impl RankCandidatesExec {
    pub fn try_new(
        input: &Arc<dyn ExecutionPlan>,
        partition: &[PhysicalSortExpr],
        order: &[PhysicalSortExpr],
        fetch: usize,
        kind: WindowFnKind,
    ) -> Option<Self> {
        // ROW_NUMBER breaks ties by position. DENSE_RANK counts distinct keys.
        let sort = input.downcast_ref::<SortExec>()?;
        if kind != WindowFnKind::Rank
            || fetch == 0
            || partition.is_empty()
            || order.is_empty()
            || sort.fetch().is_some()
            || !sort.expr().iter().eq(partition.iter().chain(order))
            || sort
                .input()
                .equivalence_properties()
                .ordering_satisfy(sort.expr().clone())
                .ok()?
        {
            return None;
        }
        // Evaluating arbitrary expressions twice could change their values or errors.
        let schema = sort.input().schema();
        for key in partition.iter().chain(order) {
            let column = key.expr.downcast_ref::<Column>()?;
            let ty = schema.fields().get(column.index())?.data_type();
            if !(ty.is_integer()
                || matches!(
                    ty,
                    DataType::Utf8
                        | DataType::Binary
                        | DataType::Boolean
                        | DataType::Date32
                        | DataType::Date64
                        | DataType::Timestamp(_, _)
                        | DataType::Decimal128(_, _)
                ))
            {
                return None;
            }
        }
        Some(Self {
            input: Arc::clone(sort.input()),
            partition: partition.to_vec(),
            order: order.to_vec(),
            fetch,
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }
}

impl DisplayAs for RankCandidatesExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "CometRankCandidatesExec: fetch={}", self.fetch)
    }
}

impl ExecutionPlan for RankCandidatesExec {
    fn name(&self) -> &str {
        "CometRankCandidatesExec"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }
    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }
    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::LowerEqual
    }
    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        apply_expression_roots(self.partition.iter().chain(&self.order).map(|e| &e.expr), f)
    }
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [input] = children
            .try_into()
            .map_err(|_| DataFusionError::Internal("Rank candidates require one input".into()))?;
        Ok(Arc::new(Self {
            input,
            partition: self.partition.clone(),
            order: self.order.clone(),
            fetch: self.fetch,
            metrics: ExecutionPlanMetricsSet::new(),
        }))
    }
    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let input = self.input.execute(partition, Arc::clone(&context))?;
        let reservation = MemoryConsumer::new("RankCandidates").register(context.memory_pool());
        let (Some(groups), Some(orders)) = (
            build_key_encoder(&self.partition, &self.schema())?,
            build_key_encoder(&self.order, &self.schema())?,
        ) else {
            return Err(DataFusionError::Internal(
                "Rank candidates require both keys".into(),
            ));
        };
        let fetch = self.fetch;
        let metrics = BaselineMetrics::new(&self.metrics, partition);
        let mut bypass = false;
        let stream = input.map(move |batch| {
            let batch = batch?;
            let _timer = metrics.elapsed_compute().timer();
            let rows = batch.num_rows();
            if bypass || rows < fetch.saturating_mul(2) {
                return Ok(batch);
            }
            let bytes = scratch_bytes(&batch, &groups, &orders);
            if bytes > MAX_SCRATCH {
                return Ok(batch);
            }
            // The sort needs its merge reservation as soon as it receives a batch.
            // Never carry scratch or any group state across that boundary.
            let scratch = reservation.new_empty();
            match scratch.try_grow(bytes) {
                Ok(()) => {
                    let selected = select(batch, &groups, &orders, fetch)?;
                    // Avoid repeatedly grouping high-cardinality or all-tied input.
                    bypass = selected.num_rows() == rows;
                    Ok(selected)
                }
                Err(DataFusionError::ResourcesExhausted(_)) => Ok(batch),
                Err(e) => Err(e),
            }
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }
}

// Allow for the group map, row indices, mask and both encoders' offsets and lengths.
// For variable keys use the slice's offset range plus room for Arrow's block padding.
fn scratch_bytes(batch: &RecordBatch, groups: &KeyEncoder, orders: &KeyEncoder) -> usize {
    let n = batch.num_rows();
    let mut bytes = 256usize.saturating_mul(n);
    for key in groups.exprs.iter().chain(&orders.exprs) {
        let Some(column) = key.downcast_ref::<Column>() else {
            return usize::MAX;
        };
        let array = batch.column(column.index());
        let offsets = match array.data_type() {
            DataType::Utf8 => Some(array.as_string::<i32>().value_offsets()),
            DataType::Binary => Some(array.as_binary::<i32>().value_offsets()),
            _ => None,
        };
        bytes = bytes.saturating_add(64usize.saturating_mul(n));
        if let Some(offsets) = offsets {
            bytes = bytes.saturating_add(2 * (offsets[n] - offsets[0]) as usize);
        }
    }
    bytes
}

fn select(
    batch: RecordBatch,
    partition: &KeyEncoder,
    order: &KeyEncoder,
    fetch: usize,
) -> Result<RecordBatch> {
    let partitions = partition.encode(&batch)?;
    let mut groups = HashMap::new();
    for (i, key) in partitions.iter().enumerate() {
        groups.entry(key).or_insert_with(Vec::new).push(i);
        if groups.len() > batch.num_rows() / 2 {
            return Ok(batch);
        }
    }
    if groups.values().all(|g| g.len() <= fetch) {
        return Ok(batch);
    }
    let keys = order.encode(&batch)?;
    let mut keep = vec![true; batch.num_rows()];
    for indices in groups.values_mut().filter(|g| g.len() > fetch) {
        // The Kth row includes duplicates. Only rows strictly after its entire
        // peer group have at least K better rows, regardless of other batches.
        let (_, kth, rest) =
            indices.select_nth_unstable_by(fetch - 1, |&a, &b| keys.row(a).cmp(&keys.row(b)));
        let threshold = keys.row(*kth);
        for &i in rest.iter() {
            keep[i] = keys.row(i) == threshold;
        }
    }
    filter_record_batch(&batch, &BooleanArray::from(keep)).map_err(Into::into)
}
