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

use arrow::array::RecordBatch;
use arrow::compute::concat_batches;
use arrow::datatypes::{DataType, Schema};
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use std::collections::BTreeMap;
use std::mem::size_of;
use std::sync::Arc;

/// A batch to send as one frame. Its staging memory stays reserved until the frame is dropped.
pub(super) struct Frame {
    pub(super) partition_id: i32,
    pub(super) batch: RecordBatch,
    _reservation: Option<MemoryReservation>,
}

impl Frame {
    fn unstaged(partition_id: i32, batch: RecordBatch) -> Self {
        Self {
            partition_id,
            batch,
            _reservation: None,
        }
    }
}

#[derive(Default)]
struct Tail {
    batches: Vec<RecordBatch>,
    rows: usize,
    reserved: usize,
}

/// Stages small batches for each partition so they leave as one frame. All partitions share one
/// memory budget.
pub(super) struct BatchBuffer {
    /// Ordered so that releasing every tail sends partitions in ascending order.
    tails: BTreeMap<i32, Tail>,
    reservation: MemoryReservation,
    target_rows: usize,
    budget: usize,
}

impl BatchBuffer {
    pub(super) fn new(
        schema: &Schema,
        target_rows: usize,
        budget: usize,
        pool: &Arc<dyn MemoryPool>,
    ) -> Option<Self> {
        let concatenable = schema.fields().iter().all(|f| can_stage(f.data_type()));
        (concatenable && !schema.fields().is_empty() && target_rows > 1).then(|| Self {
            tails: BTreeMap::new(),
            reservation: MemoryConsumer::new("RSS partition tails").register(pool),
            target_rows,
            budget,
        })
    }

    /// Stages `batch` and returns the frames to send now, in order.
    pub(super) fn push(&mut self, partition_id: i32, batch: RecordBatch) -> Result<Vec<Frame>> {
        let rows = batch.num_rows();
        let mut frames = Vec::new();
        let tail_rows = self.tails.get(&partition_id).map_or(0, |tail| tail.rows);
        if tail_rows + rows > self.target_rows {
            frames.extend(self.take(partition_id)?);
        }
        if rows >= self.target_rows {
            frames.push(Frame::unstaged(partition_id, batch));
            return Ok(frames);
        }

        let size = staged_size(&batch);
        if size > self.budget.saturating_sub(self.reservation.size()) {
            frames.extend(self.take(partition_id)?);
            frames.push(Frame::unstaged(partition_id, batch));
            return Ok(frames);
        }
        match self.reservation.try_grow(size) {
            Ok(()) => {}
            Err(DataFusionError::ResourcesExhausted(_)) => {
                // The pool needs memory back, so release every tail and not only this partition's.
                frames.extend(self.take_all()?);
                frames.push(Frame::unstaged(partition_id, batch));
                return Ok(frames);
            }
            Err(error) => return Err(error),
        }

        let tail = self.tails.entry(partition_id).or_default();
        tail.rows += rows;
        tail.reserved += size;
        tail.batches.push(batch);
        if tail.rows == self.target_rows {
            frames.extend(self.take(partition_id)?);
        }
        Ok(frames)
    }

    /// Removes the partition's staged rows as one frame.
    pub(super) fn take(&mut self, partition_id: i32) -> Result<Option<Frame>> {
        self.tails
            .remove(&partition_id)
            .map(|tail| self.frame(partition_id, tail))
            .transpose()
    }

    fn take_all(&mut self) -> Result<Vec<Frame>> {
        std::mem::take(&mut self.tails)
            .into_iter()
            .map(|(partition_id, tail)| self.frame(partition_id, tail))
            .collect()
    }

    fn frame(&mut self, partition_id: i32, tail: Tail) -> Result<Frame> {
        let reservation = self.reservation.split(tail.reserved);
        let batch = match <[RecordBatch; 1]>::try_from(tail.batches) {
            Ok([batch]) => batch,
            Err(batches) => concat_batches(batches[0].schema_ref(), &batches)?,
        };
        Ok(Frame {
            partition_id,
            batch,
            _reservation: Some(reservation),
        })
    }
}

/// Dictionaries are left out because concatenating them merges their values, which can overflow
/// the key type.
fn can_stage(data_type: &DataType) -> bool {
    match data_type {
        DataType::Boolean
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::FixedSizeBinary(_) => true,
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => can_stage(field.data_type()),
        DataType::Struct(fields) => fields.iter().all(|field| can_stage(field.data_type())),
        other => other.is_primitive(),
    }
}

/// The batch and its bookkeeping, plus as much again for the frame `concat_batches` builds from it.
fn staged_size(batch: &RecordBatch) -> usize {
    const BOOKKEEPING: usize = size_of::<Tail>() + 4 * size_of::<RecordBatch>();
    batch
        .get_array_memory_size()
        .saturating_add(BOOKKEEPING)
        .saturating_mul(2)
}
