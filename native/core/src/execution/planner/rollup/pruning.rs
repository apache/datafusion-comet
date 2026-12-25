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

//! Only an ordered LIMIT whose first partition is NULL can enable this path.
//! The consumer and whole-input decimal proofs are checked on the driver.

use super::*;
use arrow::{
    array::BooleanArray,
    compute::{filter_record_batch, FilterBuilder},
};

const BITS: usize = 4096;

pub(super) struct Pruning {
    left: usize,
    seen: [u64; BITS / 64],
    skipped: Option<Table>,
    proofs: Count,
    witnesses: Count,
    pruned: Count,
    side_states: Count,
}

impl Pruning {
    pub(super) fn checked_limit(spec: &RollupSpec, k: usize) -> usize {
        let n = spec.sources.len();
        // Every level except the grand total has to retain the leading key.
        // The driver's rank key is group column zero, and the ID is last.
        if k > BITS
            || n == 0
            || spec.levels.len() != n + 1
            || spec.levels.iter().enumerate().any(|(i, level)| {
                !level.keys.iter().copied().eq(0..n - i)
                    || !level
                        .constants
                        .iter()
                        .any(|(pos, value)| *pos == n && !value.is_null())
            })
        {
            return 0;
        }
        k
    }

    pub(super) fn new(k: usize, metrics: &ExecutionPlanMetricsSet, partition: usize) -> Self {
        let counter = |name| MetricBuilder::new(metrics).counter(name, partition);
        Self {
            left: k,
            seen: [0; BITS / 64],
            skipped: None,
            proofs: counter("rollup_proofs"),
            witnesses: counter("rollup_witness_rows"),
            pruned: counter("rollup_pruned_rows"),
            side_states: counter("rollup_side_states"),
        }
    }

    // IDs come from the actual finest-level hash table. The table is never
    // reset while observing witnesses. Collisions can only delay the proof.
    fn observe(&mut self, leading: &ArrayRef, ids: &[usize]) {
        self.witnesses.add(leading.len());
        let Some(nulls) = leading.logical_nulls() else {
            return;
        };
        if nulls.null_count() == 0 {
            return;
        }
        for (i, &id) in ids.iter().enumerate() {
            if nulls.is_null(i) {
                let word = &mut self.seen[(id % BITS) / 64];
                let bit = 1_u64 << (id % 64);
                if *word & bit == 0 {
                    *word |= bit;
                    self.left -= 1;
                    if self.left == 0 {
                        self.proofs.add(1);
                        break;
                    }
                }
            }
        }
    }
}

impl RollupStream {
    pub(super) fn absorb_candidates(&mut self, batch: &RecordBatch) -> Result<()> {
        let leading = batch.column(self.spec.sources[0]);
        let p = self.pruning.as_mut().unwrap();
        if p.left > 0 {
            self.absorb(0, batch)?;
            if self.ordered.is_none() {
                self.pruning.as_mut().unwrap().observe(leading, &self.ids);
            }
            return Ok(());
        }

        let logical = leading.logical_nulls();
        let keep = logical.as_ref().map_or(0, |n| n.null_count());
        let skip = batch.num_rows() - keep;
        // Avoid copying dense batches when little of the work would disappear.
        if skip == 0 || keep > skip {
            return self.absorb(0, batch);
        }
        let scratch = self.reservation.new_empty();
        let mut bytes = batch.num_rows().saturating_mul(size_of::<usize>());
        if keep != 0 {
            // Filtering dictionary keys shares their existing dictionary values.
            let copied = batch.columns().iter().fold(0usize, |n, a| {
                n.saturating_add(if matches!(a.data_type(), DataType::Dictionary(_, _)) {
                    a.len()
                        .saturating_mul(4)
                        .saturating_add(a.len().div_ceil(8))
                } else {
                    a.get_array_memory_size()
                })
            });
            bytes = bytes
                .saturating_add(copied)
                .saturating_add(batch.num_rows().saturating_mul(16));
        }
        match scratch.try_grow(bytes) {
            Ok(()) => {}
            Err(datafusion::common::DataFusionError::ResourcesExhausted(_)) => {
                return self.absorb(0, batch)
            }
            Err(e) => return Err(e),
        }
        let mask = logical
            .filter(|n| n.null_count() != 0)
            .map(|n| BooleanArray::new(n.inner().clone(), None));

        // Exactly the omitted rows contribute to this second grand total.
        // Reuse SUM's normal state and empty flag, including all-null inputs.
        let grand = self.spec.levels.last().unwrap();
        if p.skipped.is_none() {
            p.skipped = Some(Table::new(&self.schema, grand, &self.sums)?);
        }
        let side = p.skipped.as_mut().unwrap();
        let mut zeros = Vec::with_capacity(batch.num_rows());
        side.intern(batch, &[], &mut zeros)?;
        for (sum, &i) in side.sums.iter_mut().zip(&self.spec.arguments) {
            sum.update_batch(
                std::slice::from_ref(batch.column(i)),
                &zeros,
                mask.as_ref(),
                1,
            )?;
        }
        p.pruned.add(skip);
        if let Some(mask) = mask {
            let kept = filter_record_batch(batch, &BooleanArray::new(!mask.values(), None))?;
            self.absorb(0, &kept)?;
        }
        Ok(())
    }

    // A successful witness also covers the groups inserted before the proof
    // and any dense or unfiltered batches admitted afterward. At this point
    // the leaf columns are [unmasked keys..., (sum, is_empty)...], without ID.
    pub(super) fn prune_leaf(&mut self, drain: &mut Drain, pending: usize) -> Result<()> {
        let Some(p) = self.pruning.as_mut().filter(|p| p.left == 0) else {
            return Ok(());
        };
        let leading = &drain.cols[0];
        let keep = leading.null_count();
        if keep == 0 || keep == drain.groups {
            return Ok(());
        }

        // Admit the original arrays, a filtered copy, the inverted bitmap,
        // and at most one batch of dropped decimal states and group indices.
        // FilterBuilder without optimize() streams the mask without index
        // vectors. No mutation is allowed before this grant succeeds.
        let chunk = self.batch_size.min(drain.groups);
        let working = pending
            .saturating_add(drain.size.saturating_mul(2))
            .saturating_add(drain.groups.div_ceil(8))
            .saturating_add(chunk.saturating_mul(32))
            .saturating_add(drain.cols.len().saturating_mul(512));
        match self.reservation.try_resize(working) {
            Ok(()) => {}
            Err(datafusion::common::DataFusionError::ResourcesExhausted(_)) => return Ok(()),
            Err(e) => return Err(e),
        }

        let dropped = BooleanArray::new(leading.nulls().unwrap().inner().clone(), None);
        let select = FilterBuilder::new(&BooleanArray::new(!dropped.values(), None)).build();
        let cols = drain
            .cols
            .iter()
            .map(|a| select.filter(a.as_ref()))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let size = cols
            .iter()
            .map(|a| a.get_array_memory_size())
            .sum::<usize>();
        if size
            > drain
                .size
                .saturating_add(drain.cols.len().saturating_mul(512))
        {
            return Ok(());
        }

        // Each discarded leaf contributes exactly once, regardless of how
        // many levels would normally have been generated from it.
        if p.skipped.is_none() {
            let grand = self.spec.levels.last().unwrap();
            p.skipped = Some(Table::new(&self.schema, grand, &self.sums)?);
        }
        let side = p.skipped.as_mut().unwrap();
        side.groups = 1;
        let zeros = vec![0; chunk];
        let states = &drain.cols[self.spec.sources.len()..];
        for start in (0..drain.groups).step_by(chunk) {
            let n = chunk.min(drain.groups - start);
            let mask = dropped.slice(start, n);
            let count = mask.true_count();
            if count == 0 {
                continue;
            }
            let filter = FilterBuilder::new(&mask).build();
            for (sum, pair) in side.sums.iter_mut().zip(states.as_chunks::<2>().0) {
                let state = [
                    filter.filter(pair[0].slice(start, n).as_ref())?,
                    filter.filter(pair[1].slice(start, n).as_ref())?,
                ];
                sum.merge_batch(&state, &zeros[..count], 1)?;
            }
        }
        drain.cols = cols;
        drain.groups = keep;
        drain.size = size;
        self.reservation.try_resize(pending + size)?;
        Ok(())
    }

    // Both the hierarchical drain and the ordered pressure fallback arrive
    // here. The tail of an ordered fallback was never pruned.
    pub(super) fn finish(&mut self) -> Result<Option<RecordBatch>> {
        if let Some(mut p) = self.pruning.take() {
            if let Some(side) = p.skipped.take() {
                let i = self.spec.levels.len() - 1;
                let batch = side
                    .drain(i)?
                    .take_memory(&self.spec.levels[i], &self.schema, 1)?;
                p.side_states.add(1);
                self.baseline.record_output(1);
                return Ok(Some(batch));
            }
        }
        self.baseline.done();
        Ok(None)
    }
}
