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

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;

use arrow::array::{new_null_array, Array, ArrayRef, RecordBatch, RecordBatchOptions, UInt32Array};
use arrow::buffer::{BooleanBuffer, NullBuffer};
use arrow::compute::{concat, interleave, take};
use arrow::datatypes::SchemaRef;
use datafusion::common::Result;
use datafusion::physical_plan::spill::get_record_batch_memory_size;

use super::stream::{HeldBatch, MemTracker, Tracked};

/// A reference to no row: the output takes nulls for that side.
const NULL_SLOT: u32 = u32::MAX;

/// Most input batches one side of the output in progress keeps alive. Sparse matches spread
/// over many input batches flush a smaller output batch instead of holding every batch.
const MAX_SLOTS: usize = 8;

/// The average run of references from one slot above which the output takes each run and
/// concatenates instead of interleaving.
const MIN_RUN_ROWS: usize = 32;

/// The row references of one side of the output in progress.
struct SideRefs {
    slots: Vec<Arc<HeldBatch>>,
    slot: Vec<u32>,
    row: Vec<u32>,
    has_null: bool,
    /// Whether the references are consecutive rows of one batch, which the output can slice
    /// instead of copying.
    contiguous: bool,
    /// One row of nulls in this side's schema, as the interleave source of null references.
    null_row: Option<Vec<ArrayRef>>,
    schema: SchemaRef,
}

impl SideRefs {
    fn new(schema: SchemaRef, capacity: usize) -> Self {
        Self {
            slots: Vec::new(),
            slot: Vec::with_capacity(capacity),
            row: Vec::with_capacity(capacity),
            has_null: false,
            contiguous: true,
            null_row: None,
            schema,
        }
    }

    /// Returns the slot of `batch`, or `None` if adding it would exceed `MAX_SLOTS`.
    fn slot_of(&mut self, batch: &Arc<HeldBatch>) -> Option<u32> {
        if let Some(i) = self.slots.iter().rposition(|b| Arc::ptr_eq(b, batch)) {
            return Some(i as u32);
        }
        if self.slots.len() == MAX_SLOTS {
            return None;
        }
        self.slots.push(Arc::clone(batch));
        Some((self.slots.len() - 1) as u32)
    }

    fn push_range(&mut self, slot: u32, rows: Range<usize>) {
        self.note_contiguous(slot, rows.start, rows.len());
        self.slot.extend(std::iter::repeat_n(slot, rows.len()));
        self.row.extend(rows.start as u32..rows.end as u32);
    }

    fn push_repeated(&mut self, slot: u32, row: usize, n: usize) {
        self.note_contiguous(slot, row, n.min(1));
        if n > 1 {
            self.contiguous = false;
        }
        self.slot.extend(std::iter::repeat_n(slot, n));
        self.row.extend(std::iter::repeat_n(row as u32, n));
    }

    #[inline]
    fn note_contiguous(&mut self, slot: u32, start: usize, n: usize) {
        if self.contiguous && n > 0 {
            if let (Some(&last_slot), Some(&last_row)) = (self.slot.last(), self.row.last()) {
                self.contiguous = last_slot == slot && last_row as usize + 1 == start;
            }
        }
    }

    fn push_nulls(&mut self, n: usize) {
        if n > 0 {
            self.has_null = true;
            self.contiguous = false;
            self.slot.extend(std::iter::repeat_n(NULL_SLOT, n));
            self.row.extend(std::iter::repeat_n(0, n));
        }
    }

    fn take_columns(&mut self) -> Result<Vec<ArrayRef>> {
        let n = self.slot.len();
        let columns = match self.slots.len() {
            0 => self
                .schema
                .fields()
                .iter()
                .map(|f| new_null_array(f.data_type(), n))
                .collect(),
            1 if self.contiguous => {
                let start = self.row[0] as usize;
                let batch = &self.slots[0].batch;
                batch.columns().iter().map(|c| c.slice(start, n)).collect()
            }
            1 => {
                let nulls = self.has_null.then(|| {
                    NullBuffer::new(BooleanBuffer::collect_bool(n, |i| {
                        self.slot[i] != NULL_SLOT
                    }))
                });
                let indices = UInt32Array::new(std::mem::take(&mut self.row).into(), nulls);
                self.slots[0]
                    .batch
                    .columns()
                    .iter()
                    .map(|c| take(c.as_ref(), &indices, None))
                    .collect::<std::result::Result<_, _>>()?
            }
            _ if self.long_runs() => self.take_runs()?,
            _ => {
                let null_slot = self.slots.len();
                if self.has_null && self.null_row.is_none() {
                    self.null_row = Some(
                        self.schema
                            .fields()
                            .iter()
                            .map(|f| new_null_array(f.data_type(), 1))
                            .collect(),
                    );
                }
                let indices: Vec<(usize, usize)> = self
                    .slot
                    .iter()
                    .zip(&self.row)
                    .map(|(&s, &r)| {
                        if s == NULL_SLOT {
                            (null_slot, 0)
                        } else {
                            (s as usize, r as usize)
                        }
                    })
                    .collect();
                (0..self.schema.fields().len())
                    .map(|c| {
                        let mut sources: Vec<&dyn Array> = self
                            .slots
                            .iter()
                            .map(|b| b.batch.column(c).as_ref())
                            .collect();
                        if let Some(null_row) = &self.null_row {
                            sources.push(null_row[c].as_ref());
                        }
                        interleave(&sources, &indices)
                    })
                    .collect::<std::result::Result<_, _>>()?
            }
        };
        self.clear();
        Ok(columns)
    }

    /// Whether the references come from one slot at a time in runs long enough that taking each
    /// run from its batch and concatenating beats interleaving, which looks up the batch of every
    /// row. Sparse matches over many buffered batches give runs of a whole batch's matches.
    fn long_runs(&self) -> bool {
        let runs = 1 + self.slot.windows(2).filter(|w| w[0] != w[1]).count();
        self.slot.len() >= MIN_RUN_ROWS * runs
    }

    fn take_runs(&self) -> Result<Vec<ArrayRef>> {
        let mut parts: Vec<Vec<ArrayRef>> = Vec::new();
        let mut start = 0;
        while start < self.slot.len() {
            let slot = self.slot[start];
            let len = self.slot[start..]
                .iter()
                .position(|&s| s != slot)
                .unwrap_or(self.slot.len() - start);
            let rows = &self.row[start..start + len];
            let fields = self.schema.fields();
            parts.push(if slot == NULL_SLOT {
                fields
                    .iter()
                    .map(|f| new_null_array(f.data_type(), len))
                    .collect()
            } else {
                let batch = &self.slots[slot as usize].batch;
                let first = rows[0] as usize;
                if rows
                    .iter()
                    .enumerate()
                    .all(|(i, &r)| r as usize == first + i)
                {
                    batch
                        .columns()
                        .iter()
                        .map(|c| c.slice(first, len))
                        .collect()
                } else {
                    let indices = UInt32Array::from(rows.to_vec());
                    batch
                        .columns()
                        .iter()
                        .map(|c| take(c.as_ref(), &indices, None))
                        .collect::<std::result::Result<_, _>>()?
                }
            });
            start += len;
        }
        (0..self.schema.fields().len())
            .map(|c| {
                let arrays: Vec<&dyn Array> = parts.iter().map(|p| p[c].as_ref()).collect();
                Ok(concat(&arrays)?)
            })
            .collect()
    }

    fn clear(&mut self) {
        self.slots.clear();
        self.slot.clear();
        self.row.clear();
        self.has_null = false;
        self.contiguous = true;
    }
}

/// Collects references to the rows of the output in progress and materializes them into output
/// batches of at most `batch_size` rows.
pub(super) struct OutputBuilder {
    schema: SchemaRef,
    batch_size: usize,
    streamed: SideRefs,
    /// `None` for semi and anti joins, whose output has only the streamed side's columns.
    buffered: Option<SideRefs>,
    streamed_is_left: bool,
    rows: usize,
    ready: VecDeque<(RecordBatch, Tracked)>,
    tracker: Arc<MemTracker>,
}

impl OutputBuilder {
    pub fn new(
        schema: SchemaRef,
        streamed_schema: SchemaRef,
        buffered_schema: Option<SchemaRef>,
        streamed_is_left: bool,
        batch_size: usize,
        tracker: Arc<MemTracker>,
    ) -> Self {
        Self {
            schema,
            batch_size,
            streamed: SideRefs::new(streamed_schema, batch_size),
            buffered: buffered_schema.map(|s| SideRefs::new(s, batch_size)),
            streamed_is_left,
            rows: 0,
            ready: VecDeque::new(),
            tracker,
        }
    }

    pub fn is_full(&self) -> bool {
        self.rows >= self.batch_size
    }

    pub fn remaining(&self) -> usize {
        self.batch_size.saturating_sub(self.rows)
    }

    pub fn has_ready(&self) -> bool {
        !self.ready.is_empty()
    }

    pub fn pop_ready(&mut self) -> Option<RecordBatch> {
        // The reservation of an output batch ends when it leaves the join.
        self.ready.pop_front().map(|(batch, _tracked)| batch)
    }

    /// Streamed rows with no buffered row: the buffered columns are null.
    pub fn push_streamed(&mut self, batch: &Arc<HeldBatch>, mut rows: Range<usize>) -> Result<()> {
        while !rows.is_empty() {
            let slot = self.streamed_slot(batch)?;
            let n = rows.len().min(self.remaining());
            self.streamed.push_range(slot, rows.start..rows.start + n);
            if let Some(b) = &mut self.buffered {
                b.push_nulls(n);
            }
            rows.start += n;
            self.add_rows(n)?;
        }
        Ok(())
    }

    /// Buffered rows with no streamed row: the streamed columns are null.
    pub fn push_buffered(&mut self, batch: &Arc<HeldBatch>, mut rows: Range<usize>) -> Result<()> {
        while !rows.is_empty() {
            let slot = self.buffered_slot(batch)?;
            let n = rows.len().min(self.remaining());
            self.buffered
                .as_mut()
                .expect("buffered output")
                .push_range(slot, rows.start..rows.start + n);
            self.streamed.push_nulls(n);
            rows.start += n;
            self.add_rows(n)?;
        }
        Ok(())
    }

    /// The rows `streamed_row × buffered_rows`. The caller keeps `buffered_rows` within
    /// [`Self::remaining`] so a key group can pause between output batches.
    pub fn push_pairs(
        &mut self,
        streamed: &Arc<HeldBatch>,
        streamed_row: usize,
        buffered: &Arc<HeldBatch>,
        buffered_rows: Range<usize>,
    ) -> Result<()> {
        let n = buffered_rows.len();
        debug_assert!(n <= self.remaining().max(1));
        let (s, b) = self.pair_slots(streamed, buffered)?;
        self.streamed.push_repeated(s, streamed_row, n);
        self.buffered
            .as_mut()
            .expect("buffered output")
            .push_range(b, buffered_rows);
        self.add_rows(n)
    }

    fn streamed_slot(&mut self, batch: &Arc<HeldBatch>) -> Result<u32> {
        if self.is_full() {
            self.flush()?;
        }
        match self.streamed.slot_of(batch) {
            Some(s) => Ok(s),
            None => {
                self.flush()?;
                Ok(self
                    .streamed
                    .slot_of(batch)
                    .expect("empty output has free slots"))
            }
        }
    }

    fn buffered_slot(&mut self, batch: &Arc<HeldBatch>) -> Result<u32> {
        if self.is_full() {
            self.flush()?;
        }
        let refs = self.buffered.as_mut().expect("buffered output");
        match refs.slot_of(batch) {
            Some(s) => Ok(s),
            None => {
                self.flush()?;
                let refs = self.buffered.as_mut().expect("buffered output");
                Ok(refs.slot_of(batch).expect("empty output has free slots"))
            }
        }
    }

    fn pair_slots(
        &mut self,
        streamed: &Arc<HeldBatch>,
        buffered: &Arc<HeldBatch>,
    ) -> Result<(u32, u32)> {
        if self.is_full() {
            self.flush()?;
        }
        let refs = self.buffered.as_mut().expect("buffered output");
        if let (Some(s), Some(b)) = (self.streamed.slot_of(streamed), refs.slot_of(buffered)) {
            return Ok((s, b));
        }
        self.flush()?;
        let refs = self.buffered.as_mut().expect("buffered output");
        Ok((
            self.streamed
                .slot_of(streamed)
                .expect("empty output has free slots"),
            refs.slot_of(buffered).expect("empty output has free slots"),
        ))
    }

    fn add_rows(&mut self, n: usize) -> Result<()> {
        self.rows += n;
        if self.is_full() {
            self.flush()?;
        }
        Ok(())
    }

    /// Materializes the rows in progress into a ready output batch.
    pub fn flush(&mut self) -> Result<()> {
        if self.rows == 0 {
            return Ok(());
        }
        let streamed = self.streamed.take_columns()?;
        let columns = match &mut self.buffered {
            None => streamed,
            Some(b) => {
                let buffered = b.take_columns()?;
                if self.streamed_is_left {
                    streamed.into_iter().chain(buffered).collect()
                } else {
                    buffered.into_iter().chain(streamed).collect()
                }
            }
        };
        let options = RecordBatchOptions::new().with_row_count(Some(self.rows));
        let batch = RecordBatch::try_new_with_options(Arc::clone(&self.schema), columns, &options)?;
        self.rows = 0;
        // The batch is already allocated, so its reservation cannot be refused: it is bounded by
        // one output batch and is returned when the batch leaves the join.
        let tracked = self
            .tracker
            .track_infallible(get_record_batch_memory_size(&batch));
        self.ready.push_back((batch, tracked));
        Ok(())
    }
}
