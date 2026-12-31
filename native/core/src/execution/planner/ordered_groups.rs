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

//! A partial aggregate can flush the same group more than once. Count occupied
//! hash slots, never partial rows, as a lower bound on distinct final groups.

use std::{fmt::Formatter, sync::Arc};

use arrow::{
    array::Array, compute::filter_record_batch, datatypes::DataType, record_batch::RecordBatch,
};
use datafusion::{
    common::{internal_err, tree_node::TreeNodeRecursion, DataFusionError, Result},
    execution::{
        memory_pool::{MemoryConsumer, MemoryReservation},
        TaskContext,
    },
    physical_expr::PhysicalExpr,
    physical_plan::{
        metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet},
        stream::RecordBatchStreamAdapter,
        DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
    },
};
use datafusion_comet_spark_expr::murmur3::create_murmur3_hashes;
use futures::TryStreamExt;

const SLOTS: usize = 4096;

#[derive(Debug, Clone)]
pub(super) struct OrderedGroupsExec {
    input: Arc<dyn ExecutionPlan>,
    keys: usize,
    limit: usize,
    metrics: ExecutionPlanMetricsSet,
}

impl OrderedGroupsExec {
    pub(super) fn wrap(
        input: Arc<dyn ExecutionPlan>,
        keys: usize,
        limit: usize,
    ) -> Arc<dyn ExecutionPlan> {
        let schema = input.schema();
        if !(1..=SLOTS).contains(&limit)
            || keys < 2
            || keys > schema.fields().len()
            || !schema.fields()[..keys].iter().all(|f| {
                matches!(
                    f.data_type(),
                    DataType::Int8
                        | DataType::Int16
                        | DataType::Int32
                        | DataType::Int64
                        | DataType::Date32
                        | DataType::Utf8
                        | DataType::Decimal128(_, _)
                )
            })
        {
            return input;
        }
        Arc::new(Self {
            input,
            keys,
            limit,
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }
}

impl DisplayAs for OrderedGroupsExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(
            f,
            "OrderedGroupsExec: keys={}, limit={}",
            self.keys, self.limit
        )
    }
}

impl ExecutionPlan for OrderedGroupsExec {
    fn name(&self) -> &str {
        "OrderedGroupsExec"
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
        if children.len() != 1 || children[0].schema() != self.input.schema() {
            return internal_err!(
                "Ordered group pruning requires one input with the original schema"
            );
        }
        Ok(Self::wrap(children.remove(0), self.keys, self.limit))
    }
    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
    fn execute(
        &self,
        partition: usize,
        ctx: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let mut proof = Proof {
            left: self.limit,
            seen: [0; SLOTS / 64],
        };
        let reservation = MemoryConsumer::new(self.name()).register(ctx.memory_pool());
        let metrics = BaselineMetrics::new(&self.metrics, partition);
        let keys = self.keys;
        let stream = self
            .input
            .execute(partition, ctx)?
            .map_ok(move |batch| {
                let _timer = metrics.elapsed_compute().timer();
                let kept = proof.prune(batch, keys, &reservation)?;
                metrics.record_output(kept.num_rows());
                Ok(kept)
            })
            .and_then(futures::future::ready)
            .try_filter(|batch| futures::future::ready(batch.num_rows() != 0));
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }
}

struct Proof {
    left: usize,
    seen: [u64; SLOTS / 64],
}

impl Proof {
    fn prune(
        &mut self,
        batch: RecordBatch,
        keys: usize,
        reservation: &MemoryReservation,
    ) -> Result<RecordBatch> {
        let leading = batch.column(0);
        let count = leading.null_count();
        if count == 0 {
            return Ok(if self.left == 0 {
                RecordBatch::new_empty(batch.schema())
            } else {
                batch
            });
        }

        // A denied grant leaves the batch untouched, even after a previous
        // batch proved the limit. A later batch can still benefit.
        let scratch = reservation.new_empty();
        let bytes = batch
            .get_array_memory_size()
            .saturating_add(batch.num_rows().saturating_mul(16));
        match scratch.try_grow(bytes) {
            Ok(()) => {}
            Err(DataFusionError::ResourcesExhausted(_)) => return Ok(batch),
            Err(e) => return Err(e),
        }
        if self.left > 0 {
            let mut hashes = vec![42; batch.num_rows()];
            create_murmur3_hashes(&batch.columns()[..keys], &mut hashes)?;
            for (i, hash) in hashes.into_iter().enumerate() {
                if leading.is_null(i) {
                    let slot = hash as usize % SLOTS;
                    let word = &mut self.seen[slot / 64];
                    let bit = 1 << (slot % 64);
                    if *word & bit == 0 {
                        *word |= bit;
                        self.left -= 1;
                        if self.left == 0 {
                            break;
                        }
                    }
                }
            }
        }
        if self.left > 0 || count == batch.num_rows() {
            return Ok(batch);
        }
        // Retain all NULL-leading groups, including any grand total. The
        // aggregate already incorporated every input row into that total.
        let keep = arrow::compute::is_null(leading.as_ref())?;
        Ok(filter_record_batch(&batch, &keep)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{ArrayRef, Int32Array};
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};

    fn batch(a: Vec<Option<i32>>, b: Vec<Option<i32>>) -> Result<RecordBatch> {
        let key: ArrayRef = Arc::new(Int32Array::from(a));
        let sub: ArrayRef = Arc::new(Int32Array::from(b));
        Ok(RecordBatch::try_from_iter_with_nullable([
            ("key", key, true),
            ("sub", sub, true),
        ])?)
    }

    #[test]
    fn repeated_partials_and_grand_total() -> Result<()> {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 20));
        let reservation = MemoryConsumer::new("proof").register(&pool);
        let mut proof = Proof {
            left: 2,
            seen: [0; SLOTS / 64],
        };
        let first = batch(vec![None, Some(9)], vec![Some(1), Some(2)])?;
        for _ in 0..3 {
            assert_eq!(proof.prune(first.clone(), 2, &reservation)?, first);
            assert_eq!(proof.left, 1);
        }
        // The last row completes the proof. Discard the first group of
        // the same batch, but keep both a real NULL and the grand total.
        let trigger = batch(vec![Some(5), None, None], vec![Some(3), Some(1), None])?;
        assert_eq!(
            proof.prune(trigger, 2, &reservation)?,
            batch(vec![None, None], vec![Some(1), None])?
        );
        assert_eq!(
            proof
                .prune(batch(vec![Some(7)], vec![None])?, 2, &reservation)?
                .num_rows(),
            0
        );
        assert_eq!(pool.reserved(), 0);
        Ok(())
    }

    #[test]
    fn insufficient_scratch_preserves_the_batch() -> Result<()> {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(0));
        let reservation = MemoryConsumer::new("proof").register(&pool);
        let input = batch(vec![None, Some(1)], vec![Some(2), None])?;
        for left in [0, 1] {
            let mut proof = Proof {
                left,
                seen: [0; SLOTS / 64],
            };
            assert_eq!(proof.prune(input.clone(), 2, &reservation)?, input);
            assert_eq!(proof.left, left);
        }
        Ok(())
    }
}
