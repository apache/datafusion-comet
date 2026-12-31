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

//! The output in progress, and the output batches built from it.
//!
//! Each side of the output keeps the input batches it reads from and runs of their rows: a range of
//! rows, one row repeated (a streamed row joined with a range of buffered rows), or nulls (the side
//! that a row without a match lacks). A flush copies runs that average at least
//! [`MIN_COPIED_RUN_LEN`] rows with range and repeat kernels, as apache/datafusion#27928 does in
//! DataFusion's join, and gathers shorter runs with `take` or `interleave`. Runs that short cost
//! more to record than a reference per row, so a side whose runs turn out short records references
//! for the rest of the batch. A filter that keeps pairs scattered over long runs, as TPC-DS q72's
//! does, would cut them into runs of a pair or so: the output reads such pairs a word of the
//! filter's bits at a time instead, as one repeated row and a reference per row of the other side.

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;

use arrow::array::types::{BinaryType, ByteArrayType, LargeBinaryType, LargeUtf8Type, Utf8Type};
use arrow::array::{
    downcast_primitive_array, new_null_array, Array, ArrayRef, AsArray, BooleanArray,
    BooleanBufferBuilder, GenericByteArray, PrimitiveArray, RecordBatch, RecordBatchOptions,
    UInt32Array,
};
use arrow::buffer::{BooleanBuffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow::compute::{concat, interleave, take};
use arrow::datatypes::{ArrowNativeType, ArrowPrimitiveType, DataType, SchemaRef};
use arrow::util::bit_iterator::BitSliceIterator;
use arrow::util::bit_util::{apply_bitwise_binary_op, apply_bitwise_unary_op};
use datafusion::common::{exec_err, Result};
use datafusion::physical_plan::spill::get_record_batch_memory_size;

use super::filter::{
    Extra, OuterRows, PairFilter, PairRun, PendingPairs, Track, GROUP_TRACKER, NO_TRACKER,
    ROWS_COMPLETE, SMALL_GROUP_END,
};
use super::stream::{HeldBatch, MemTracker, Side, Tracked};

/// The slot of a reference to no row: the output takes nulls for that side.
const NULL_SLOT: u32 = u32::MAX;

/// Most input batches one side of the output in progress keeps alive. Sparse matches spread
/// over many input batches flush a smaller output batch instead of holding every batch.
pub(super) const MAX_SLOTS: usize = 8;

/// The average run of gathered rows from one slot above which the output takes each run and
/// concatenates instead of interleaving.
const MIN_RUN_ROWS: usize = 32;

/// Runs shorter than this on average are gathered rather than copied. apache/datafusion#27928
/// measured copying to break even at runs of 12 `Int64` rows, and earlier with strings.
pub(super) const MIN_COPIED_RUN_LEN: usize = 12;

/// The runs a side records before it may find them too short to copy.
const MIN_RUNS_TO_DECIDE: usize = 64;

/// The average pairs per run from which the output looks for passing pairs scattered over long
/// runs, and the shortest run it reads a word of bits at a time.
const MIN_SCATTERED_RUN_LEN: usize = 64;

/// The average length of the pieces of passing pairs below which the output reads them a word of
/// bits at a time rather than piece by piece. A piece costs a run on both sides of the output and
/// a reference costs a row of `take` at the flush, so pieces of about 10 pairs are faster piece by
/// piece, and the bound sits below the copy threshold of [`MIN_COPIED_RUN_LEN`].
const MAX_SCATTERED_PIECE_LEN: usize = 4;

/// A run of output rows of one side.
#[derive(Clone, Copy)]
pub(super) enum Run {
    /// Rows `start..start + len` of `slot`.
    Range { slot: u32, start: u32, len: u32 },
    /// Row `row` of `slot`, `len` times.
    Repeat { slot: u32, row: u32, len: u32 },
    /// `len` null rows.
    Nulls { len: u32 },
}

impl Run {
    fn len(&self) -> usize {
        match *self {
            Run::Range { len, .. } | Run::Repeat { len, .. } | Run::Nulls { len } => len as usize,
        }
    }

    fn slot(&self) -> Option<usize> {
        match *self {
            Run::Range { slot, .. } | Run::Repeat { slot, .. } => Some(slot as usize),
            Run::Nulls { .. } => None,
        }
    }

    /// The slot, row and length of a run of one row, repeated or not.
    fn one_row(self) -> Option<(u32, u32, u32)> {
        match self {
            Run::Range {
                slot,
                start,
                len: 1,
            } => Some((slot, start, 1)),
            Run::Repeat { slot, row, len } => Some((slot, row, len)),
            _ => None,
        }
    }

    /// This run followed by `next`, as one repeated row if both are runs of the same row. The
    /// pushes extend a range, a repeat or nulls before they get here.
    fn merge(self, next: Run) -> Option<Run> {
        let (slot, row, len) = self.one_row()?;
        let (next_slot, next_row, next_len) = next.one_row()?;
        (slot == next_slot && row == next_row).then_some(Run::Repeat {
            slot,
            row,
            len: len + next_len,
        })
    }

    /// Appends the rows as `take` indices into their slot, 0 for nulls.
    fn extend_indices(&self, indices: &mut Vec<u32>) {
        match *self {
            Run::Range { start, len, .. } => indices.extend(start..start + len),
            Run::Repeat { row, len, .. } => indices.extend(std::iter::repeat_n(row, len as usize)),
            Run::Nulls { len } => indices.extend(std::iter::repeat_n(0, len as usize)),
        }
    }

    fn extend_refs(&self, slots: &mut Vec<u32>, rows: &mut Vec<u32>) {
        let slot = self.slot().map_or(NULL_SLOT, |s| s as u32);
        slots.extend(std::iter::repeat_n(slot, self.len()));
        self.extend_indices(rows);
    }
}

/// The rows of one side of the output in progress.
enum Rows {
    Runs(Vec<Run>),
    /// The slot and row of each output row, `NULL_SLOT` for a null row, and the emptied run buffer,
    /// which the next batch records its runs into.
    Refs {
        slots: Vec<u32>,
        rows: Vec<u32>,
        runs: Vec<Run>,
    },
}

/// The columns one side of the output emits: their schema, and their indices in the batches the
/// join holds of that side, or `None` when it emits every column it holds.
pub(super) struct SideColumns {
    pub schema: SchemaRef,
    pub emit: Option<Vec<usize>>,
}

/// One side of the output in progress.
struct SideOutput {
    /// The input batches the rows come from.
    slots: Vec<Arc<HeldBatch>>,
    rows: Rows,
    num_rows: usize,
    /// One row of nulls in this side's schema, as the interleave source of null rows.
    null_row: Option<Vec<ArrayRef>>,
    schema: SchemaRef,
    emit: Option<Vec<usize>>,
    batch_size: usize,
}

/// Returns the slot of `batch` in `slots`, or `None` if adding it would exceed `MAX_SLOTS`.
#[inline]
pub(super) fn slot_of(slots: &mut Vec<Arc<HeldBatch>>, batch: &Arc<HeldBatch>) -> Option<u32> {
    // Nearly every push is from the batch of the last slot. Keeping the search out of line
    // keeps the per-pair callers small enough to inline.
    match slots.last() {
        Some(last) if Arc::ptr_eq(last, batch) => Some((slots.len() - 1) as u32),
        _ => find_or_add_slot(slots, batch),
    }
}

#[cold]
fn find_or_add_slot(slots: &mut Vec<Arc<HeldBatch>>, batch: &Arc<HeldBatch>) -> Option<u32> {
    if let Some(i) = slots.iter().rposition(|b| Arc::ptr_eq(b, batch)) {
        return Some(i as u32);
    }
    if slots.len() == MAX_SLOTS {
        return None;
    }
    slots.push(Arc::clone(batch));
    Some((slots.len() - 1) as u32)
}

/// The rows of `runs` of `sources` as one array of `n` rows: copied when the runs are long enough,
/// gathered otherwise, with the gather of `runs` built once into `gather`. The runs have no nulls.
pub(super) fn materialize_runs(
    sources: &[&ArrayRef],
    runs: &[Run],
    n: usize,
    data_type: &DataType,
    gather: &mut Option<Gather>,
) -> Result<ArrayRef> {
    if let [Run::Range { slot, start, len }] = runs {
        return Ok(sources[*slot as usize].slice(*start as usize, *len as usize));
    }
    if n >= runs.len() * MIN_COPIED_RUN_LEN {
        if let Some(column) = copy_runs(sources, runs, n)? {
            return Ok(column);
        }
    }
    gather
        .get_or_insert_with(|| Gather::from_runs(runs, n, sources.len()))
        .column(sources, None, data_type)
}

impl SideOutput {
    fn new(side: SideColumns, batch_size: usize) -> Self {
        Self {
            slots: Vec::with_capacity(MAX_SLOTS),
            rows: Rows::Runs(Vec::with_capacity(MIN_RUNS_TO_DECIDE)),
            num_rows: 0,
            null_row: None,
            schema: side.schema,
            emit: side.emit,
            batch_size,
        }
    }

    #[inline]
    fn slot_of(&mut self, batch: &Arc<HeldBatch>) -> Option<u32> {
        slot_of(&mut self.slots, batch)
    }

    /// The index in the held batches of output column `column`.
    fn held_column(&self, column: usize) -> usize {
        self.emit.as_ref().map_or(column, |c| c[column])
    }

    /// Appends rows `rows` of `slot`. Extending the last run, or appending references once the
    /// side has switched to them, skips [`Self::push_run`].
    fn push_range(&mut self, slot: u32, rows: Range<usize>) {
        let n = rows.len();
        if n == 0 {
            return;
        }
        self.num_rows += n;
        let (start, len) = (rows.start as u32, n as u32);
        match &mut self.rows {
            Rows::Refs { slots, rows, .. } => {
                slots.extend(std::iter::repeat_n(slot, n));
                rows.extend(start..start + len);
            }
            Rows::Runs(runs) => match runs.last_mut() {
                Some(Run::Range {
                    slot: last_slot,
                    start: last_start,
                    len: last_len,
                }) if *last_slot == slot && *last_start + *last_len == start => *last_len += len,
                Some(Run::Repeat {
                    slot: last_slot,
                    row,
                    len: last_len,
                }) if len == 1 && *last_slot == slot && *row == start => *last_len += 1,
                _ => self.push_run(Run::Range { slot, start, len }),
            },
        }
    }

    /// Appends row `row` of `slot`, `n` times.
    fn push_repeated(&mut self, slot: u32, row: usize, n: usize) {
        if n <= 1 {
            return self.push_range(slot, row..row + n);
        }
        self.num_rows += n;
        let row = row as u32;
        match &mut self.rows {
            Rows::Refs { slots, rows, .. } => {
                slots.extend(std::iter::repeat_n(slot, n));
                rows.extend(std::iter::repeat_n(row, n));
            }
            Rows::Runs(runs) => match runs.last_mut() {
                Some(Run::Repeat {
                    slot: last_slot,
                    row: last_row,
                    len,
                }) if *last_slot == slot && *last_row == row => *len += n as u32,
                _ => self.push_run(Run::Repeat {
                    slot,
                    row,
                    len: n as u32,
                }),
            },
        }
    }

    fn push_nulls(&mut self, n: usize) {
        if n == 0 {
            return;
        }
        self.num_rows += n;
        match &mut self.rows {
            Rows::Refs { slots, rows, .. } => {
                slots.extend(std::iter::repeat_n(NULL_SLOT, n));
                rows.extend(std::iter::repeat_n(0, n));
            }
            Rows::Runs(runs) => match runs.last_mut() {
                Some(Run::Nulls { len }) => *len += n as u32,
                _ => self.push_run(Run::Nulls { len: n as u32 }),
            },
        }
    }

    /// Appends the rows `rows` of the slots `slot_map[slots[i]]`, as references.
    fn push_refs(&mut self, slots: &[u32], slot_map: &[u32], rows: &[u32]) {
        if matches!(self.rows, Rows::Runs(_)) {
            self.switch_to_refs();
        }
        let Rows::Refs {
            slots: ref_slots,
            rows: ref_rows,
            ..
        } = &mut self.rows
        else {
            unreachable!("the side records references");
        };
        ref_slots.extend(slots.iter().map(|&s| slot_map[s as usize]));
        ref_rows.extend_from_slice(rows);
        self.num_rows += rows.len();
    }

    /// The buffer of rows of the references, switching to references first. The caller pushes
    /// rows to it and then counts them with [`Self::count_refs`].
    fn refs_rows(&mut self) -> &mut Vec<u32> {
        if matches!(self.rows, Rows::Runs(_)) {
            self.switch_to_refs();
        }
        let Rows::Refs { rows, .. } = &mut self.rows else {
            unreachable!("the side records references");
        };
        rows
    }

    /// Counts the last `n` rows pushed to [`Self::refs_rows`] as rows of `slot`.
    fn count_refs(&mut self, slot: u32, n: usize) {
        let Rows::Refs { slots, .. } = &mut self.rows else {
            unreachable!("the side records references");
        };
        slots.resize(slots.len() + n, slot);
        self.num_rows += n;
    }

    /// Appends `run`, whose rows `num_rows` already counts, as a new run unless it merges with
    /// the last one, then switches to references if the runs are too short to copy.
    fn push_run(&mut self, run: Run) {
        let Rows::Runs(runs) = &mut self.rows else {
            unreachable!("only runs take new runs");
        };
        match runs
            .last_mut()
            .and_then(|last| last.merge(run).map(|merged| (last, merged)))
        {
            Some((last, merged)) => *last = merged,
            None => runs.push(run),
        }
        if runs.len() >= MIN_RUNS_TO_DECIDE && self.num_rows < runs.len() * MIN_COPIED_RUN_LEN {
            self.switch_to_refs();
        }
    }

    /// Records the rows of the batch in progress as references from now on.
    #[cold]
    fn switch_to_refs(&mut self) {
        let Rows::Runs(runs) = &mut self.rows else {
            unreachable!("the side records runs");
        };
        let mut slots = Vec::with_capacity(self.batch_size);
        let mut rows = Vec::with_capacity(self.batch_size);
        for run in runs.iter() {
            run.extend_refs(&mut slots, &mut rows);
        }
        let mut runs = std::mem::take(runs);
        runs.clear();
        self.rows = Rows::Refs { slots, rows, runs };
    }

    fn take_columns(&mut self) -> Result<Vec<ArrayRef>> {
        let columns = match std::mem::replace(&mut self.rows, Rows::Runs(Vec::new())) {
            Rows::Runs(mut runs) => {
                let columns = self.run_columns(&runs)?;
                runs.clear();
                self.rows = Rows::Runs(runs);
                columns
            }
            Rows::Refs { slots, rows, runs } => {
                self.rows = Rows::Runs(runs);
                let gather = Gather::from_refs(slots, rows, self.slots.len());
                (0..self.schema.fields().len())
                    .map(|c| self.gather(&gather, c))
                    .collect::<Result<_>>()?
            }
        };
        self.slots.clear();
        self.num_rows = 0;
        Ok(columns)
    }

    fn run_columns(&mut self, runs: &[Run]) -> Result<Vec<ArrayRef>> {
        let n = self.num_rows;
        let fields = self.schema.fields();
        if self.slots.is_empty() {
            return Ok(fields
                .iter()
                .map(|f| new_null_array(f.data_type(), n))
                .collect());
        }
        if let [Run::Range { slot, start, len }] = runs {
            let batch = &self.slots[*slot as usize].batch;
            return Ok((0..fields.len())
                .map(|c| {
                    batch
                        .column(self.held_column(c))
                        .slice(*start as usize, *len as usize)
                })
                .collect());
        }
        let num_columns = fields.len();
        let copy = n >= runs.len() * MIN_COPIED_RUN_LEN;
        let mut gather = None;
        let mut columns = Vec::with_capacity(num_columns);
        for c in 0..num_columns {
            if copy {
                if let Some(column) = copy_runs(&self.sources(c), runs, n)? {
                    columns.push(column);
                    continue;
                }
            }
            let gather = gather.get_or_insert_with(|| Gather::from_runs(runs, n, self.slots.len()));
            columns.push(self.gather(gather, c)?);
        }
        Ok(columns)
    }

    fn sources(&self, column: usize) -> Vec<&ArrayRef> {
        let held = self.held_column(column);
        self.slots.iter().map(|b| b.batch.column(held)).collect()
    }

    fn gather(&mut self, gather: &Gather, column: usize) -> Result<ArrayRef> {
        if matches!(gather, Gather::Interleave { nulls: true, .. }) && self.null_row.is_none() {
            self.null_row = Some(
                self.schema
                    .fields()
                    .iter()
                    .map(|f| new_null_array(f.data_type(), 1))
                    .collect(),
            );
        }
        let data_type = self.schema.field(column).data_type();
        let null_row = self.null_row.as_ref().map(|r| &r[column]);
        gather.column(&self.sources(column), null_row, data_type)
    }
}

/// The lowest slot in `mask`, or 0 when it has none.
fn first_slot(mask: u32) -> usize {
    if mask == 0 {
        0
    } else {
        mask.trailing_zeros() as usize
    }
}

/// The rows of a run of one source batch, or of nulls, for [`Gather::Runs`].
pub(super) enum RunRows {
    Slice {
        slot: usize,
        start: usize,
        len: usize,
    },
    Take {
        slot: usize,
        indices: UInt32Array,
    },
    Nulls(usize),
}

/// How the columns that are not copied gather their rows.
pub(super) enum Gather {
    /// One source batch: `take` with these indices, null where a row has no source.
    Take { slot: usize, indices: UInt32Array },
    /// Several source batches in long runs of one batch each: each run sliced or taken from its
    /// batch, then concatenated.
    Runs(Vec<RunRows>),
    /// Several source batches: `interleave` with these `(source, row)` indices. When `nulls` is
    /// set, the source after the batches is a null row.
    Interleave {
        indices: Vec<(usize, usize)>,
        nulls: bool,
    },
}

impl Gather {
    fn from_runs(runs: &[Run], n: usize, num_slots: usize) -> Self {
        let mut mask = 0u32;
        let mut nulls = false;
        for run in runs {
            match run.slot() {
                Some(slot) => mask |= 1 << slot,
                None => nulls = true,
            }
        }
        if mask.count_ones() <= 1 {
            let mut indices = Vec::with_capacity(n);
            let mut validity = nulls.then(|| BooleanBufferBuilder::new(n));
            for run in runs {
                run.extend_indices(&mut indices);
                if let Some(v) = &mut validity {
                    v.append_n(run.len(), run.slot().is_some());
                }
            }
            let nulls = validity.map(|mut v| NullBuffer::new(v.finish()));
            return Gather::Take {
                slot: first_slot(mask),
                indices: UInt32Array::new(indices.into(), nulls),
            };
        }
        let groups = runs.chunk_by(|a, b| a.slot() == b.slot());
        let num_groups = groups.clone().count();
        if n >= MIN_RUN_ROWS * num_groups {
            return Gather::Runs(
                groups
                    .map(|group| match (group[0].slot(), group) {
                        (None, _) => RunRows::Nulls(group.iter().map(Run::len).sum()),
                        (Some(slot), [Run::Range { start, len, .. }]) => RunRows::Slice {
                            slot,
                            start: *start as usize,
                            len: *len as usize,
                        },
                        (Some(slot), _) => {
                            let mut indices = Vec::with_capacity(group.iter().map(Run::len).sum());
                            for run in group {
                                run.extend_indices(&mut indices);
                            }
                            RunRows::Take {
                                slot,
                                indices: UInt32Array::from(indices),
                            }
                        }
                    })
                    .collect(),
            );
        }
        let mut indices = Vec::with_capacity(n);
        for run in runs {
            match *run {
                Run::Range { slot, start, len } => {
                    indices.extend((start..start + len).map(|r| (slot as usize, r as usize)))
                }
                Run::Repeat { slot, row, len } => indices.extend(std::iter::repeat_n(
                    (slot as usize, row as usize),
                    len as usize,
                )),
                Run::Nulls { len } => {
                    indices.extend(std::iter::repeat_n((num_slots, 0), len as usize))
                }
            }
        }
        Gather::Interleave { indices, nulls }
    }

    fn from_refs(slots: Vec<u32>, rows: Vec<u32>, num_slots: usize) -> Self {
        let n = slots.len();
        let mut mask = 0u32;
        let mut nulls = false;
        for &slot in &slots {
            if slot == NULL_SLOT {
                nulls = true;
            } else {
                mask |= 1 << slot;
            }
        }
        if mask.count_ones() <= 1 {
            // One range of one batch, as the streamed rows an outer join takes in bulk usually
            // are, is a slice rather than a copy.
            if !nulls && rows.windows(2).all(|w| w[0] + 1 == w[1]) {
                return Gather::Runs(vec![RunRows::Slice {
                    slot: first_slot(mask),
                    start: rows[0] as usize,
                    len: n,
                }]);
            }
            let validity = nulls.then(|| {
                NullBuffer::new(BooleanBuffer::collect_bool(n, |i| slots[i] != NULL_SLOT))
            });
            return Gather::Take {
                slot: first_slot(mask),
                indices: UInt32Array::new(rows.into(), validity),
            };
        }
        // A group per batch in turn, the null rows joining the group they fall in, so that an
        // outer join's output, whose rows of two batches alternate with nulls, takes each batch
        // once rather than interleaving row by row.
        let mut starts: Vec<(usize, u32)> = vec![];
        for (i, &slot) in slots.iter().enumerate() {
            if slot != NULL_SLOT && starts.last().is_none_or(|&(_, last)| last != slot) {
                starts.push((if starts.is_empty() { 0 } else { i }, slot));
            }
        }
        if n >= MIN_RUN_ROWS * starts.len() {
            // Each group takes its rows as a slice of the one buffer of rows.
            let rows = ScalarBuffer::from(rows);
            let ends = starts.iter().skip(1).map(|&(start, _)| start);
            return Gather::Runs(
                starts
                    .iter()
                    .zip(ends.chain(std::iter::once(n)))
                    .map(|(&(start, slot), end)| {
                        let (slot, len) = (slot as usize, end - start);
                        let run_rows = rows.slice(start, len);
                        let group = &slots[start..end];
                        let first = run_rows[0] as usize;
                        if !group.contains(&NULL_SLOT)
                            && run_rows
                                .iter()
                                .enumerate()
                                .all(|(i, &r)| r as usize == first + i)
                        {
                            return RunRows::Slice {
                                slot,
                                start: first,
                                len,
                            };
                        }
                        let validity = group.contains(&NULL_SLOT).then(|| {
                            NullBuffer::new(BooleanBuffer::collect_bool(len, |i| {
                                group[i] != NULL_SLOT
                            }))
                        });
                        RunRows::Take {
                            slot,
                            indices: UInt32Array::new(run_rows, validity),
                        }
                    })
                    .collect(),
            );
        }
        let indices = slots
            .iter()
            .zip(&rows)
            .map(|(&s, &r)| {
                if s == NULL_SLOT {
                    (num_slots, 0)
                } else {
                    (s as usize, r as usize)
                }
            })
            .collect();
        Gather::Interleave { indices, nulls }
    }

    fn column(
        &self,
        sources: &[&ArrayRef],
        null_row: Option<&ArrayRef>,
        data_type: &DataType,
    ) -> Result<ArrayRef> {
        match self {
            Gather::Take { slot, indices } => Ok(take(sources[*slot].as_ref(), indices, None)?),
            Gather::Runs(runs) => {
                let parts = runs
                    .iter()
                    .map(|rows| -> Result<ArrayRef> {
                        Ok(match rows {
                            RunRows::Slice { slot, start, len } => {
                                sources[*slot].slice(*start, *len)
                            }
                            RunRows::Take { slot, indices } => {
                                take(sources[*slot].as_ref(), indices, None)?
                            }
                            RunRows::Nulls(len) => new_null_array(data_type, *len),
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                let arrays: Vec<&dyn Array> = parts.iter().map(|p| p.as_ref()).collect();
                Ok(concat(&arrays)?)
            }
            Gather::Interleave { indices, nulls } => {
                let mut arrays: Vec<&dyn Array> = Vec::with_capacity(sources.len() + 1);
                arrays.extend(sources.iter().map(|a| a.as_ref()));
                if *nulls {
                    arrays.push(null_row.expect("null row").as_ref());
                }
                Ok(interleave(&arrays, indices)?)
            }
        }
    }
}

/// Copies the runs of `sources` into one array of `n` rows, or returns `None` for a type the
/// kernels do not copy: they copy primitives and booleans, and byte arrays whose sources have no
/// nulls, since a null value can still span bytes (for example after `nullif`), which `take`
/// skips but a copy would repeat.
fn copy_runs(sources: &[&ArrayRef], runs: &[Run], n: usize) -> Result<Option<ArrayRef>> {
    let first = sources[0];
    downcast_primitive_array!(
        first => Ok(Some(copy_primitive_runs(first, sources, runs, n))),
        DataType::Boolean => Ok(Some(copy_boolean_runs(sources, runs, n))),
        DataType::Utf8 => copy_byte_runs::<Utf8Type>(sources, runs, n),
        DataType::LargeUtf8 => copy_byte_runs::<LargeUtf8Type>(sources, runs, n),
        DataType::Binary => copy_byte_runs::<BinaryType>(sources, runs, n),
        DataType::LargeBinary => copy_byte_runs::<LargeBinaryType>(sources, runs, n),
        _ => Ok(None),
    )
}

fn copy_primitive_runs<T: ArrowPrimitiveType>(
    first: &PrimitiveArray<T>,
    sources: &[&ArrayRef],
    runs: &[Run],
    n: usize,
) -> ArrayRef {
    let arrays: Vec<&PrimitiveArray<T>> = sources.iter().map(|a| a.as_primitive::<T>()).collect();
    let mut values: Vec<T::Native> = Vec::with_capacity(n);
    for run in runs {
        match *run {
            Run::Range { slot, start, len } => {
                let (start, len) = (start as usize, len as usize);
                values.extend_from_slice(&arrays[slot as usize].values()[start..start + len])
            }
            Run::Repeat { slot, row, len } => {
                let value = arrays[slot as usize].values()[row as usize];
                values.resize(values.len() + len as usize, value)
            }
            Run::Nulls { len } => values.resize(values.len() + len as usize, T::Native::default()),
        }
    }
    let nulls = copy_nulls(sources, runs, n);
    Arc::new(
        PrimitiveArray::<T>::new(values.into(), nulls).with_data_type(first.data_type().clone()),
    )
}

fn copy_boolean_runs(sources: &[&ArrayRef], runs: &[Run], n: usize) -> ArrayRef {
    let arrays: Vec<&BooleanArray> = sources.iter().map(|a| a.as_boolean()).collect();
    let mut values = BooleanBufferBuilder::new(n);
    for run in runs {
        match *run {
            Run::Range { slot, start, len } => {
                let bits = arrays[slot as usize].values();
                let start = bits.offset() + start as usize;
                values.append_packed_range(start..start + len as usize, bits.values());
            }
            Run::Repeat { slot, row, len } => values.append_n(
                len as usize,
                arrays[slot as usize].values().value(row as usize),
            ),
            Run::Nulls { len } => values.append_n(len as usize, false),
        }
    }
    let nulls = copy_nulls(sources, runs, n);
    Arc::new(BooleanArray::new(values.finish(), nulls))
}

fn copy_byte_runs<T: ByteArrayType>(
    sources: &[&ArrayRef],
    runs: &[Run],
    n: usize,
) -> Result<Option<ArrayRef>> {
    if sources.iter().any(|a| a.null_count() > 0) {
        return Ok(None);
    }
    let arrays: Vec<&GenericByteArray<T>> = sources.iter().map(|a| a.as_bytes::<T>()).collect();
    let mut num_bytes = 0usize;
    for run in runs {
        match *run {
            Run::Range { slot, start, len } => {
                let offsets = arrays[slot as usize].value_offsets();
                num_bytes += (offsets[(start + len) as usize] - offsets[start as usize]).as_usize();
            }
            Run::Repeat { slot, row, len } => {
                let offsets = arrays[slot as usize].value_offsets();
                let value_len = (offsets[row as usize + 1] - offsets[row as usize]).as_usize();
                num_bytes += value_len * len as usize;
            }
            Run::Nulls { .. } => {}
        }
    }
    if T::Offset::from_usize(num_bytes).is_none() {
        return exec_err!("{num_bytes} bytes overflow the offsets of {}", T::DATA_TYPE);
    }
    let mut values: Vec<u8> = Vec::with_capacity(num_bytes);
    let mut offsets: Vec<T::Offset> = Vec::with_capacity(n + 1);
    offsets.push(T::Offset::default());
    let mut end = T::Offset::default();
    for run in runs {
        match *run {
            Run::Range { slot, start, len } => {
                let array = arrays[slot as usize];
                let (start, len) = (start as usize, len as usize);
                let source_offsets = &array.value_offsets()[start..=start + len];
                let base = source_offsets[0];
                offsets.extend(source_offsets[1..].iter().map(|&o| end + (o - base)));
                let last = source_offsets[len];
                values.extend_from_slice(&array.value_data()[base.as_usize()..last.as_usize()]);
                end += last - base;
            }
            Run::Repeat { slot, row, len } => {
                let array = arrays[slot as usize];
                let source_offsets = array.value_offsets();
                let (first, last) = (
                    source_offsets[row as usize],
                    source_offsets[row as usize + 1],
                );
                let value = &array.value_data()[first.as_usize()..last.as_usize()];
                // One copy of the value, then the copied bytes doubled until they hold `len`
                // copies: a few large copies rather than one small copy per row.
                let start = values.len();
                let total = value.len() * len as usize;
                values.extend_from_slice(value);
                while values.len() - start < total {
                    let copied = values.len() - start;
                    values.extend_from_within(start..start + copied.min(total - copied));
                }
                let width = last - first;
                offsets.extend((1..=len as usize).map(|i| end + width * T::Offset::usize_as(i)));
                end += width * T::Offset::usize_as(len as usize);
            }
            Run::Nulls { len } => offsets.resize(offsets.len() + len as usize, end),
        }
    }
    let nulls = copy_nulls(sources, runs, n);
    // SAFETY: the offsets start at 0 and grow by the length of each value copied, up to
    // `num_bytes`, which fits the offset type. The values are whole values of arrays of the same
    // type, so they are valid (for example UTF-8).
    let offsets = unsafe { OffsetBuffer::new_unchecked(ScalarBuffer::from(offsets)) };
    Ok(Some(Arc::new(unsafe {
        GenericByteArray::<T>::new_unchecked(offsets, values.into(), nulls)
    })))
}

/// The validity of the runs of `sources`, or `None` if every row is valid.
fn copy_nulls(sources: &[&ArrayRef], runs: &[Run], n: usize) -> Option<NullBuffer> {
    if !runs.iter().any(|r| matches!(r, Run::Nulls { .. }))
        && sources.iter().all(|a| a.null_count() == 0)
    {
        return None;
    }
    let mut validity = BooleanBufferBuilder::new(n);
    for run in runs {
        match *run {
            Run::Nulls { len } => validity.append_n(len as usize, false),
            Run::Range { slot, start, len } => match sources[slot as usize].nulls() {
                Some(nulls) if nulls.null_count() > 0 => {
                    let bits = nulls.inner();
                    let start = bits.offset() + start as usize;
                    validity.append_packed_range(start..start + len as usize, bits.values());
                }
                _ => validity.append_n(len as usize, true),
            },
            Run::Repeat { slot, row, len } => {
                validity.append_n(len as usize, sources[slot as usize].is_valid(row as usize))
            }
        }
    }
    Some(NullBuffer::new(validity.finish()))
}

/// Collects the rows of the output in progress and materializes them into output batches of at
/// most `batch_size` rows.
pub(super) struct OutputBuilder {
    schema: SchemaRef,
    batch_size: usize,
    streamed: SideOutput,
    /// `None` for semi and anti joins, whose output has only the streamed side's columns.
    buffered: Option<SideOutput>,
    streamed_is_left: bool,
    ready: VecDeque<(RecordBatch, Tracked)>,
    memory: Arc<MemTracker>,
    /// The pairs waiting for the join filter, if the join has one.
    pending: Option<PendingPairs>,
    /// The rows an outer join with a filter outputs with nulls when none of their pairs passes.
    outer_rows: OuterRows,
    /// Rows whose pairs are not all filtered yet, by id, in the order they started. They finish
    /// in that order too, so the tracker a lookup wants is at the front.
    trackers: VecDeque<(u32, RowTracker)>,
    next_tracker: u32,
    /// The passing buffered rows of the small group whose runs are being output run by run.
    small_group: u64,
    /// The buffered rows of the key group, by their position in the group, that passed with some
    /// pair (a full join with a filter).
    group_passed: Option<GroupBits>,
    refs: PassingRefs,
}

/// One bit per buffered row of the key group, which grows with the group, and its reservation.
struct GroupBits {
    passed: BooleanBufferBuilder,
    tracked: Option<Tracked>,
    reserved: usize,
}

impl GroupBits {
    /// Reserves the bits' capacity once it outgrows the reservation. The buffer doubles, so this
    /// reserves a few times per group.
    fn reserve(&mut self, memory: &Arc<MemTracker>) {
        let bytes = self.passed.capacity() / 8;
        if bytes > self.reserved {
            self.tracked = Some(memory.track_infallible(bytes));
            self.reserved = bytes;
        }
    }
}

/// The slot of a reference to no row in [`PassingRefs`], whose slot maps send it to `NULL_SLOT`.
const NULL_REF: u32 = MAX_SLOTS as u32;

/// Output rows as references into the slots of the pending pairs, built a set of pending pairs at
/// a time and reused, so that its buffers are allocated once.
#[derive(Default)]
struct PassingRefs {
    streamed_slots: Vec<u32>,
    streamed_rows: Vec<u32>,
    buffered_slots: Vec<u32>,
    buffered_rows: Vec<u32>,
    len: usize,
}

impl PassingRefs {
    /// Empties the references and makes room for `capacity` rows, which [`Self::write`] fills
    /// without growing. Only the rows below `len` are read, so the others keep what an earlier
    /// set wrote rather than being cleared.
    fn reset(&mut self, capacity: usize) {
        for v in [
            &mut self.streamed_slots,
            &mut self.streamed_rows,
            &mut self.buffered_slots,
            &mut self.buffered_rows,
        ] {
            if v.len() < capacity {
                v.resize(capacity, 0);
            }
        }
        self.len = 0;
    }

    /// Writes a row at the end without counting it: the caller adds 1 to `len` to keep it, or 0
    /// to let the next row overwrite it.
    #[inline(always)]
    fn write(&mut self, streamed: (u32, u32), buffered: (u32, u32)) {
        let i = self.len;
        self.streamed_slots[i] = streamed.0;
        self.streamed_rows[i] = streamed.1;
        self.buffered_slots[i] = buffered.0;
        self.buffered_rows[i] = buffered.1;
    }

    fn push_extra(&mut self, extra: Extra) {
        match extra {
            Extra::Streamed { slot, start, len } => {
                for row in start..start + len {
                    self.write((slot, row), (NULL_REF, 0));
                    self.len += 1;
                }
            }
            Extra::Buffered { slot, start, len } => {
                for row in start..start + len {
                    self.write((NULL_REF, 0), (slot, row));
                    self.len += 1;
                }
            }
            Extra::End(_) => unreachable!("pending pairs taken in bulk end no tracker"),
        }
    }
}

/// Whether the output takes the pending pairs in bulk, a pass over every pair, rather than run
/// by run: when the runs it would output are too short for that. Those are the pair runs, or,
/// with a diagonal run, the pieces of the pair runs that the ranges of passing pairs cut, about
/// as many as the larger of the two counts and at most one per passing pair. A set of short
/// diagonal runs, as 1:1 keys with gaps make, outputs a run per pair run even when every pair
/// passes, and a set whose pairs all fail outputs nothing.
fn takes_in_bulk(pending: &PendingPairs, passing: &BooleanBuffer) -> bool {
    if pending.diagonal {
        let (set, ranges) = count_set_ranges(passing);
        let output_runs = set.min(ranges.max(pending.runs.len()));
        pending.num_pairs() < output_runs * MIN_COPIED_RUN_LEN
    } else {
        pending.num_pairs() < pending.runs.len() * MIN_COPIED_RUN_LEN
    }
}

/// Whether the passing pairs of pending pairs in long runs make pieces too short to output one by
/// one, as a filter that keeps a few pairs of a many-to-many key group at random does. It takes a
/// pass over the bits, so it is only asked of runs long enough to hold such pieces.
fn is_scattered(pending: &PendingPairs, passing: &BooleanBuffer) -> bool {
    if pending.num_pairs() < pending.runs.len() * MIN_SCATTERED_RUN_LEN {
        return false;
    }
    let (set, ranges) = count_set_ranges(passing);
    set < ranges * MAX_SCATTERED_PIECE_LEN
}

/// The positions of the set bits of a bit range, read a word at a time.
struct SetBits<I> {
    words: I,
    /// The word being read, its bits read so far cleared.
    word: u64,
    /// The position of the first bit of `word`, and of the next word.
    base: u32,
    next_base: u32,
}

impl<I: Iterator<Item = u64>> SetBits<I> {
    fn new(words: I) -> Self {
        Self {
            words,
            word: 0,
            base: 0,
            next_base: 0,
        }
    }

    /// Whether a set bit is left, moving on to the next word that has one.
    #[inline(always)]
    fn has_next(&mut self) -> bool {
        while self.word == 0 {
            let Some(word) = self.words.next() else {
                return false;
            };
            self.word = word;
            self.base = self.next_base;
            self.next_base += 64;
        }
        true
    }

    /// Appends `start` plus the position of each set bit of the word that [`Self::has_next`]
    /// found, at most `max`, to `rows`, and returns how many it appended.
    #[inline(always)]
    fn extend_rows(&mut self, rows: &mut Vec<u32>, start: u32, max: usize) -> usize {
        let n = (self.word.count_ones() as usize).min(max);
        let base = start + self.base;
        let word = &mut self.word;
        // An exact length, so the rows are written without a capacity check each.
        rows.extend((0..n).map(|_| {
            let row = base + word.trailing_zeros();
            *word &= *word - 1;
            row
        }));
        n
    }
}

/// The number of set bits in `bits` and of the ranges they make, counted a word at a time.
fn count_set_ranges(bits: &BooleanBuffer) -> (usize, usize) {
    let (mut set, mut ranges) = (0, 0);
    // The last bit of the previous word, so that a range across two words counts once.
    let mut carry = 0;
    for word in bits.bit_chunks().iter_padded() {
        set += word.count_ones() as usize;
        ranges += (word & !(word << 1 | carry)).count_ones() as usize;
        carry = word >> 63;
    }
    (set, ranges)
}

/// Rows of one input batch, and which of them passed with some pair.
struct RowTracker {
    side: Side,
    batch: Arc<HeldBatch>,
    start: usize,
    passed: BooleanBufferBuilder,
}

/// The `len` bits of `bits` from `offset`, at most 64, as a word.
fn bits_word(bits: &BooleanBuffer, offset: usize, len: usize) -> u64 {
    debug_assert!(len <= 64);
    let chunks = bits.inner().bit_chunks(offset, len);
    chunks.iter().next().unwrap_or(chunks.remainder_bits())
}

/// Marks `range` of `bits` set, growing `bits` as needed.
fn set_bits(bits: &mut BooleanBufferBuilder, range: Range<usize>) {
    if bits.len() < range.end {
        bits.append_n(range.end - bits.len(), false);
    }
    apply_bitwise_unary_op(bits.as_slice_mut(), range.start, range.len(), |_| u64::MAX);
}

/// Sets the bits of `into` from `at` on whose bit of the `len` bits of `passing` from `offset` is
/// set, a word at a time, growing `into` as needed.
fn or_bits(
    into: &mut BooleanBufferBuilder,
    at: usize,
    passing: &BooleanBuffer,
    offset: usize,
    len: usize,
) {
    if into.len() < at + len {
        into.append_n(at + len - into.len(), false);
    }
    apply_bitwise_binary_op(
        into.as_slice_mut(),
        at,
        passing.values(),
        offset,
        len,
        |a, b| a | b,
    );
}

/// The ranges of `0..len` whose bits in `bits` from `offset` on are unset. Bits past the end of
/// `bits` count as unset.
pub(super) fn unset_ranges(
    bits: &BooleanBuffer,
    offset: usize,
    len: usize,
) -> impl Iterator<Item = Range<usize>> + '_ {
    let known = bits.len().saturating_sub(offset).min(len);
    let mut next = 0;
    // The gap before each set slice, then the gap before `len`.
    BitSliceIterator::new(bits.values(), bits.offset() + offset, known)
        .chain(std::iter::once((len, len)))
        .filter_map(move |(start, end)| {
            let gap = next..start;
            next = end;
            (!gap.is_empty()).then_some(gap)
        })
}

impl OutputBuilder {
    pub fn new(
        schema: SchemaRef,
        streamed: SideColumns,
        buffered: Option<SideColumns>,
        streamed_is_left: bool,
        batch_size: usize,
        memory: Arc<MemTracker>,
        filter: Option<PairFilter>,
    ) -> Self {
        Self {
            schema,
            batch_size,
            streamed: SideOutput::new(streamed, batch_size),
            buffered: buffered.map(|s| SideOutput::new(s, batch_size)),
            streamed_is_left,
            ready: VecDeque::new(),
            memory,
            outer_rows: filter.as_ref().map_or(OuterRows::None, |f| f.outer_rows),
            pending: filter.map(|f| PendingPairs::new(f, batch_size)),
            trackers: VecDeque::new(),
            next_tracker: 0,
            small_group: 0,
            group_passed: None,
            refs: PassingRefs::default(),
        }
    }

    /// Whether the join outputs, with nulls, the streamed rows whose pairs all fail its filter.
    pub fn tracks_streamed(&self) -> bool {
        self.outer_rows != OuterRows::None
    }

    /// Whether the join outputs, with nulls, the buffered rows whose pairs all fail its filter.
    pub fn tracks_buffered(&self) -> bool {
        self.outer_rows == OuterRows::Both
    }

    /// Starts tracking which of `rows` of `batch` pass with some pair, for pairs pushed with the
    /// returned tracker. See [`Self::end_tracker`].
    pub fn start_tracker(&mut self, side: Side, batch: &Arc<HeldBatch>, rows: Range<usize>) -> u32 {
        let id = self.next_tracker;
        // Ids stay below the markers.
        self.next_tracker = if id + 1 >= SMALL_GROUP_END { 0 } else { id + 1 };
        let mut passed = BooleanBufferBuilder::new(rows.len());
        passed.append_n(rows.len(), false);
        self.trackers.push_back((
            id,
            RowTracker {
                side,
                batch: Arc::clone(batch),
                start: rows.start,
                passed,
            },
        ));
        id
    }

    /// Every pair of the rows of tracker `id` has been pushed. Once they are filtered, the rows
    /// that none passed with are output with nulls.
    pub fn end_tracker(&mut self, id: u32) -> Result<()> {
        match &mut self.pending {
            Some(pending) if !pending.is_empty() => {
                pending.push_extra(Extra::End(id));
                Ok(())
            }
            _ => self.finish_tracker(id),
        }
    }

    fn finish_tracker(&mut self, id: u32) -> Result<()> {
        let i = self
            .trackers
            .iter()
            .position(|(t, _)| *t == id)
            .expect("an open tracker");
        debug_assert_eq!(i, 0, "trackers finish in the order they start");
        let (_, mut tracker) = self.trackers.remove(i).expect("an open tracker");
        let passed = tracker.passed.finish();
        for range in unset_ranges(&passed, 0, passed.len()) {
            let rows = tracker.start + range.start..tracker.start + range.end;
            match tracker.side {
                Side::Streamed => self.push_streamed_rows(&tracker.batch, rows)?,
                Side::Buffered => self.push_buffered_rows(&tracker.batch, rows)?,
            }
        }
        Ok(())
    }

    /// Starts tracking which buffered rows of a new key group pass with some pair, for pairs
    /// pushed with [`GROUP_TRACKER`].
    pub fn start_group(&mut self) {
        if self.tracks_buffered() {
            debug_assert!(self.group_passed.is_none(), "the last key group has ended");
            self.group_passed = Some(GroupBits {
                passed: BooleanBufferBuilder::new(0),
                tracked: None,
                reserved: 0,
            });
        }
    }

    /// Filters the pending pairs, and returns which buffered rows of the key group passed with
    /// some pair, by position in the group, if the join tracks them, with their reservation.
    pub fn finish_group(&mut self) -> Result<Option<(BooleanBuffer, Option<Tracked>)>> {
        if self.group_passed.is_none() {
            return Ok(None);
        }
        self.apply_filter()?;
        Ok(self
            .group_passed
            .take()
            .map(|mut bits| (bits.passed.finish(), bits.tracked)))
    }

    /// The rows in progress. Every push extends both sides by the same rows.
    fn num_rows(&self) -> usize {
        self.streamed.num_rows
    }

    fn is_full(&self) -> bool {
        self.num_rows() >= self.batch_size
    }

    /// The pairs [`Self::push_pairs`] takes before the next output batch is ready, or, with a
    /// filter, before the pending pairs are filtered.
    pub fn remaining(&self) -> usize {
        match &self.pending {
            Some(pending) => pending.remaining(),
            None => self.output_remaining(),
        }
    }

    fn output_remaining(&self) -> usize {
        self.batch_size.saturating_sub(self.num_rows())
    }

    pub fn has_ready(&self) -> bool {
        !self.ready.is_empty()
    }

    pub fn pop_ready(&mut self) -> Option<RecordBatch> {
        // The reservation of an output batch ends when it leaves the join.
        self.ready.pop_front().map(|(batch, _tracked)| batch)
    }

    /// Streamed rows with no buffered row: the buffered columns are null.
    // Out of line, so that the merge loop that calls it stays small.
    #[inline(never)]
    pub fn push_streamed(&mut self, batch: &Arc<HeldBatch>, rows: Range<usize>) -> Result<()> {
        if self.pending.as_ref().is_some_and(|p| !p.is_empty())
            && self.push_pending_rows(Side::Streamed, batch, rows.clone())?
        {
            return Ok(());
        }
        self.push_streamed_rows(batch, rows)
    }

    /// Buffered rows with no streamed row: the streamed columns are null.
    #[inline(never)]
    pub fn push_buffered(&mut self, batch: &Arc<HeldBatch>, rows: Range<usize>) -> Result<()> {
        if self.pending.as_ref().is_some_and(|p| !p.is_empty())
            && self.push_pending_rows(Side::Buffered, batch, rows.clone())?
        {
            return Ok(());
        }
        self.push_buffered_rows(batch, rows)
    }

    /// Queues rows of one side with nulls behind the pending pairs, so that the output keeps the
    /// order of the join. Returns false if the pending pairs were filtered instead, so that the
    /// output can take the rows now.
    #[inline(never)]
    fn push_pending_rows(
        &mut self,
        side: Side,
        batch: &Arc<HeldBatch>,
        rows: Range<usize>,
    ) -> Result<bool> {
        let pending = self.pending.as_mut().expect("pending pairs");
        if !pending.push_rows(side, batch, rows) {
            self.apply_filter()?;
            return Ok(false);
        }
        if pending.is_full() {
            self.apply_filter()?;
        }
        Ok(true)
    }

    #[inline(always)]
    fn push_streamed_rows(&mut self, batch: &Arc<HeldBatch>, mut rows: Range<usize>) -> Result<()> {
        while !rows.is_empty() {
            let slot = self.streamed_slot(batch)?;
            let n = rows.len().min(self.output_remaining());
            self.streamed.push_range(slot, rows.start..rows.start + n);
            if let Some(b) = &mut self.buffered {
                b.push_nulls(n);
            }
            rows.start += n;
            self.flush_if_full()?;
        }
        Ok(())
    }

    #[inline(always)]
    fn push_buffered_rows(&mut self, batch: &Arc<HeldBatch>, mut rows: Range<usize>) -> Result<()> {
        while !rows.is_empty() {
            let slot = self.buffered_slot(batch)?;
            let n = rows.len().min(self.output_remaining());
            self.buffered
                .as_mut()
                .expect("buffered output")
                .push_range(slot, rows.start..rows.start + n);
            self.streamed.push_nulls(n);
            rows.start += n;
            self.flush_if_full()?;
        }
        Ok(())
    }

    /// The rows `streamed_rows × buffered_rows`, where one side is a single row: a streamed row
    /// with a range of buffered rows, or, as in an N:1 join, a range of streamed rows with one
    /// buffered row. The caller keeps the pairs within [`Self::remaining`] so a key group can
    /// pause between output batches. With a filter, only the pairs that pass it are output.
    pub fn push_pairs(
        &mut self,
        streamed: &Arc<HeldBatch>,
        streamed_rows: Range<usize>,
        buffered: &Arc<HeldBatch>,
        buffered_rows: Range<usize>,
    ) -> Result<()> {
        if self.pending.is_some() {
            return self.push_pending_pairs(
                streamed,
                streamed_rows,
                buffered,
                buffered_rows,
                Track::NONE,
            );
        }
        self.push_output_pairs(streamed, streamed_rows, buffered, buffered_rows)
    }

    /// The rows `streamed_rows × buffered_rows` of an outer join with a filter, with `track`
    /// telling which of the pairs' rows the join outputs with nulls if none of their pairs passes.
    /// Unlike [`Self::push_pairs`], both sides may hold several rows.
    pub fn push_tracked_pairs(
        &mut self,
        streamed: &Arc<HeldBatch>,
        streamed_rows: Range<usize>,
        buffered: &Arc<HeldBatch>,
        buffered_rows: Range<usize>,
        track: Track,
    ) -> Result<()> {
        if buffered_rows.len() == 1 {
            return self.push_pending_pairs(
                streamed,
                streamed_rows,
                buffered,
                buffered_rows,
                track,
            );
        }
        for row in streamed_rows {
            self.push_pending_pairs(
                streamed,
                row..row + 1,
                buffered,
                buffered_rows.clone(),
                track,
            )?;
        }
        Ok(())
    }

    // Out of line, so that `push_pairs` inlines only the push without a filter.
    #[inline(never)]
    fn push_pending_pairs(
        &mut self,
        streamed: &Arc<HeldBatch>,
        streamed_rows: Range<usize>,
        buffered: &Arc<HeldBatch>,
        buffered_rows: Range<usize>,
        track: Track,
    ) -> Result<()> {
        let pending = self.pending.as_mut().expect("pending pairs");
        debug_assert!(streamed_rows.len() * buffered_rows.len() <= pending.remaining().max(1));
        if !pending.push(
            streamed,
            streamed_rows.clone(),
            buffered,
            buffered_rows.clone(),
            track,
        ) {
            self.apply_filter()?;
            let pending = self.pending.as_mut().expect("pending pairs");
            let pushed = pending.push(streamed, streamed_rows, buffered, buffered_rows, track);
            debug_assert!(pushed, "no pending pairs leave free slots");
        }
        if self.pending.as_ref().is_some_and(PendingPairs::is_full) {
            self.apply_filter()?;
        }
        Ok(())
    }

    // Runs once per push without a filter.
    #[inline(always)]
    fn push_output_pairs(
        &mut self,
        streamed: &Arc<HeldBatch>,
        streamed_rows: Range<usize>,
        buffered: &Arc<HeldBatch>,
        buffered_rows: Range<usize>,
    ) -> Result<()> {
        debug_assert!(streamed_rows.len() == 1 || buffered_rows.len() == 1);
        let n = streamed_rows.len() * buffered_rows.len();
        debug_assert!(n <= self.output_remaining().max(1));
        let (s, b) = self.pair_slots(streamed, buffered)?;
        let buffered_output = self.buffered.as_mut().expect("buffered output");
        if streamed_rows.len() == 1 {
            self.streamed.push_repeated(s, streamed_rows.start, n);
            buffered_output.push_range(b, buffered_rows);
        } else {
            self.streamed.push_range(s, streamed_rows);
            buffered_output.push_repeated(b, buffered_rows.start, n);
        }
        self.flush_if_full()
    }

    /// Filters the pending pairs and outputs the ones that pass.
    #[inline(never)]
    fn apply_filter(&mut self) -> Result<()> {
        let Some(mut pending) = self.pending.take() else {
            return Ok(());
        };
        let result = self.push_passing(&pending);
        pending.clear();
        self.pending = Some(pending);
        result
    }

    fn push_passing(&mut self, pending: &PendingPairs) -> Result<()> {
        if pending.is_empty() {
            return Ok(());
        }
        let passing = pending.evaluate()?;
        if pending.complete && takes_in_bulk(pending, &passing) {
            // An inner join's loop is compiled without the tracks of outer joins.
            return if pending.tracks_rows {
                self.push_passing_refs::<true>(pending, &passing)
            } else {
                self.push_passing_refs::<false>(pending, &passing)
            };
        }
        let scattered = is_scattered(pending, &passing);
        if pending.tracks_rows {
            return self.push_passing_in_order(pending, &passing, scattered);
        }
        if scattered {
            let mut run_start = 0;
            for run in &pending.runs {
                let len = run.len();
                let bits = passing.slice(run_start, len);
                if run.is_diagonal() || len < MIN_SCATTERED_RUN_LEN {
                    for (a, e) in bits.set_slices() {
                        let (s, b) = run.rows(a..e);
                        self.push_output_run(
                            &pending.streamed[run.streamed_slot as usize],
                            s,
                            &pending.buffered[run.buffered_slot as usize],
                            b,
                        )?;
                    }
                } else {
                    self.push_scattered_run(pending, run, &bits)?;
                }
                run_start += len;
            }
            return Ok(());
        }
        // An inner join has no tracks or extras, so it walks the passing pairs across all the runs
        // at once, without the bit counting per run of `push_passing_in_order`.
        let mut runs = pending.runs.iter();
        let mut run = runs.next().expect("a pending run");
        // The position of `run`'s first pair among the pending pairs.
        let mut run_start = 0;
        for (start, end) in passing.set_slices() {
            let mut pos = start;
            while pos < end {
                let run_end = run_start + run.len();
                if pos >= run_end {
                    run_start = run_end;
                    run = runs.next().expect("a passing pair within the pending runs");
                    continue;
                }
                let piece_end = end.min(run_end);
                let (streamed_rows, buffered_rows) =
                    run.rows(pos - run_start..piece_end - run_start);
                self.push_output_run(
                    &pending.streamed[run.streamed_slot as usize],
                    streamed_rows,
                    &pending.buffered[run.buffered_slot as usize],
                    buffered_rows,
                )?;
                pos = piece_end;
            }
        }
        Ok(())
    }

    /// Outputs the passing pairs run by run, in order with the extras, and records which rows of
    /// an outer join passed with some pair.
    fn push_passing_in_order(
        &mut self,
        pending: &PendingPairs,
        passing: &BooleanBuffer,
        scattered: bool,
    ) -> Result<()> {
        let mut extras = pending.extras.iter().peekable();
        let mut start = 0;
        for (i, run) in pending.runs.iter().enumerate() {
            while let Some(&(_, extra)) = extras.next_if(|(at, _)| *at <= i) {
                self.push_extra(pending, extra)?;
            }
            self.push_passing_run(pending, run, pending.tracks[i], passing, start, scattered)?;
            start += run.len();
        }
        for &(_, extra) in extras {
            self.push_extra(pending, extra)?;
        }
        debug_assert_eq!(
            self.small_group, 0,
            "a small group's runs are filtered together"
        );
        Ok(())
    }

    fn push_extra(&mut self, pending: &PendingPairs, extra: Extra) -> Result<()> {
        match extra {
            Extra::Streamed { slot, start, len } => {
                let (start, len) = (start as usize, len as usize);
                self.push_streamed_rows(&pending.streamed[slot as usize], start..start + len)
            }
            Extra::Buffered { slot, start, len } => {
                let (start, len) = (start as usize, len as usize);
                self.push_buffered_rows(&pending.buffered[slot as usize], start..start + len)
            }
            Extra::End(id) => self.finish_tracker(id),
        }
    }

    /// Outputs the passing pairs of `run`, whose pairs start at `start` of `passing`, and records
    /// or outputs the rows of an outer join that they decide.
    fn push_passing_run(
        &mut self,
        pending: &PendingPairs,
        run: &PairRun,
        track: Track,
        passing: &BooleanBuffer,
        start: usize,
        scattered: bool,
    ) -> Result<()> {
        if run.is_diagonal() {
            debug_assert!(
                track.decides_rows(),
                "a diagonal run tracks nothing row by row"
            );
            return self.push_passing_diagonal(pending, run, passing, start);
        }
        let len = run.len();
        let offset = passing.offset() + start;
        let num_passing = passing.inner().count_set_bits_offset(offset, len);
        let streamed = &pending.streamed[run.streamed_slot as usize];
        let buffered = &pending.buffered[run.buffered_slot as usize];
        let slices = || BitSliceIterator::new(passing.values(), offset, len);
        if num_passing == len {
            let (s, b) = run.rows(0..len);
            self.push_output_run(streamed, s, buffered, b)?;
        } else if num_passing > 0 {
            if scattered && len >= MIN_SCATTERED_RUN_LEN {
                self.push_scattered_run(pending, run, &passing.slice(start, len))?;
            } else {
                for (a, e) in slices() {
                    let (s, b) = run.rows(a..e);
                    self.push_output_run(streamed, s, buffered, b)?;
                }
            }
        }
        let one_streamed_row = run.streamed_len == 1;
        let streamed_start = run.streamed_start as usize;
        if track.streamed == ROWS_COMPLETE {
            if one_streamed_row {
                if num_passing == 0 {
                    self.push_streamed_rows(streamed, streamed_start..streamed_start + 1)?;
                }
            } else if num_passing < len {
                // Each of the streamed rows has the one buffered row as its only pair.
                let failed = unset_ranges(passing, start, len);
                for range in failed {
                    let rows = streamed_start + range.start..streamed_start + range.end;
                    self.push_streamed_rows(streamed, rows)?;
                }
            }
        } else if num_passing > 0 {
            let tracker = self.tracker_mut(track.streamed);
            let base = streamed_start - tracker.start;
            if one_streamed_row {
                tracker.passed.set_bit(base, true);
            } else {
                or_bits(&mut tracker.passed, base, passing, offset, len);
            }
        }
        if track.in_small_group() {
            // A small group's run: its buffered rows are those of every run of the group.
            self.small_group |= bits_word(passing, offset, len);
            if track.buffered == SMALL_GROUP_END {
                let passed =
                    BooleanBuffer::new(self.small_group.to_le_bytes().to_vec().into(), 0, len);
                self.small_group = 0;
                for range in unset_ranges(&passed, 0, len) {
                    self.push_buffered_rows(buffered, run.rows(range).1)?;
                }
            }
        } else if track.buffered == ROWS_COMPLETE {
            // The run holds every pair of its buffered rows too.
            if num_passing == 0 {
                self.push_buffered_rows(buffered, run.rows(0..len).1)?;
            } else if one_streamed_row && num_passing < len {
                // Each of the buffered rows has the one streamed row as its only pair.
                for range in unset_ranges(passing, start, len) {
                    self.push_buffered_rows(buffered, run.rows(range).1)?;
                }
            }
        } else if track.buffered != NO_TRACKER && num_passing > 0 {
            let base = track.buffered_offset;
            let passed = if track.buffered == GROUP_TRACKER {
                &mut self
                    .group_passed
                    .as_mut()
                    .expect("a tracked key group")
                    .passed
            } else {
                &mut self.tracker_mut(track.buffered).passed
            };
            if one_streamed_row {
                or_bits(passed, base, passing, offset, len);
            } else {
                set_bits(passed, base..base + 1);
            }
            if track.buffered == GROUP_TRACKER {
                let memory = Arc::clone(&self.memory);
                self.group_passed
                    .as_mut()
                    .expect("a tracked key group")
                    .reserve(&memory);
            }
        }
        Ok(())
    }

    /// Outputs the passing pairs of `run`, one row of a side with a range of the other, whose
    /// bits are `bits`, when they make pieces too short to output one by one: the one row
    /// repeated, and the passing rows of the range as references, found a word at a time, across
    /// as many output batches as they need.
    fn push_scattered_run(
        &mut self,
        pending: &PendingPairs,
        run: &PairRun,
        bits: &BooleanBuffer,
    ) -> Result<()> {
        debug_assert!(
            !run.is_diagonal(),
            "a diagonal run pairs ranges of both sides"
        );
        let streamed = &pending.streamed[run.streamed_slot as usize];
        let buffered = &pending.buffered[run.buffered_slot as usize];
        let one_streamed = run.streamed_len == 1;
        let (row, range_start) = if one_streamed {
            (run.streamed_start, run.buffered_start)
        } else {
            (run.buffered_start, run.streamed_start)
        };
        let chunks = bits.bit_chunks();
        let mut set = SetBits::new(chunks.iter_padded());
        while set.has_next() {
            let (s, b) = self.pair_slots(streamed, buffered)?;
            let room = self.output_remaining();
            let buffered_output = self.buffered.as_mut().expect("buffered output");
            let (single, many, single_slot, many_slot) = if one_streamed {
                (&mut self.streamed, buffered_output, s, b)
            } else {
                (buffered_output, &mut self.streamed, b, s)
            };
            let rows = many.refs_rows();
            let mut n = 0;
            while n < room && set.has_next() {
                n += set.extend_rows(rows, range_start, room - n);
            }
            many.count_refs(many_slot, n);
            single.push_repeated(single_slot, row as usize, n);
            self.flush_if_full()?;
        }
        Ok(())
    }

    /// Outputs the passing pairs of a diagonal run of an outer join and, in their place, the
    /// streamed rows whose pair fails, with nulls. Each pair has a key of its own, so the failed
    /// rows keep their place rather than following the run.
    fn push_passing_diagonal(
        &mut self,
        pending: &PendingPairs,
        run: &PairRun,
        passing: &BooleanBuffer,
        start: usize,
    ) -> Result<()> {
        let streamed = &pending.streamed[run.streamed_slot as usize];
        let buffered = &pending.buffered[run.buffered_slot as usize];
        let (s, b, len) = (
            run.streamed_start as usize,
            run.buffered_start as usize,
            run.len(),
        );
        // A full join also outputs, with nulls, the buffered row of each pair that fails.
        let full = pending.outputs_failed_buffered();
        let mut end = 0;
        for (a, e) in BitSliceIterator::new(passing.values(), passing.offset() + start, len) {
            self.push_streamed_rows(streamed, s + end..s + a)?;
            if full {
                self.push_buffered_rows(buffered, b + end..b + a)?;
            }
            self.push_output_diagonal(streamed, s + a..s + e, buffered, b + a..b + e)?;
            end = e;
        }
        self.push_streamed_rows(streamed, s + end..s + len)?;
        if full {
            self.push_buffered_rows(buffered, b + end..b + len)?;
        }
        Ok(())
    }

    fn tracker_mut(&mut self, id: u32) -> &mut RowTracker {
        &mut self
            .trackers
            .iter_mut()
            .find(|(t, _)| *t == id)
            .expect("an open tracker")
            .1
    }

    /// Outputs runs too short to copy as references, a batch at a time, rather than run by run:
    /// the passing pairs, and in an outer join the streamed rows whose pairs all fail, with nulls,
    /// in order with the extras. Whether a pair passes picks what is written, or whether the next
    /// row overwrites it, rather than which code runs, so that a filter that keeps about half of
    /// the pairs costs no mispredicted branch per pair.
    fn push_passing_refs<const OUTER: bool>(
        &mut self,
        pending: &PendingPairs,
        passing: &BooleanBuffer,
    ) -> Result<()> {
        // Every run of an outer join here holds every pair of its streamed rows, and in a full
        // join of its buffered rows too, unless a key group decides them.
        let outer = OUTER;
        let full = OUTER && pending.outputs_failed_buffered();
        let mut refs = std::mem::take(&mut self.refs);
        // No row is written past the pairs and extra rows seen so far, and in a full join past a
        // second row per pair and one per run, a failed row of each side.
        let extra_rows = if full {
            pending.num_pairs() + pending.runs.len()
        } else {
            0
        };
        refs.reset(pending.num_rows() + extra_rows);
        let mut extras = pending.extras.iter().peekable();
        let mut bits = passing.iter();
        // The position of the run's first pair among the pending pairs.
        let mut pos = 0;
        // The passing buffered rows of the small group being output.
        let mut small_group = 0u64;
        for (i, run) in pending.runs.iter().enumerate() {
            while let Some(&(_, extra)) = extras.next_if(|(at, _)| *at <= i) {
                refs.push_extra(extra);
            }
            let track = if OUTER {
                pending.tracks[i]
            } else {
                Track::NONE
            };
            // Unless a key group marks them, a full join's run decides its buffered rows.
            let full = full && track.buffered == ROWS_COMPLETE;
            let small = OUTER && track.in_small_group();
            let (s_slot, b_slot) = (run.streamed_slot, run.buffered_slot);
            let (s_start, b_start) = (run.streamed_start, run.buffered_start);
            let mut passed = 0;
            if run.streamed_len == 1 && run.len() > 1 {
                // One streamed row with several pairs: an outer join outputs it with nulls if none
                // passes, and a full join each buffered row, whose only pair it is, if it fails.
                for b_row in b_start..b_start + run.len() as u32 {
                    let pass = bits.next().expect("a bit per pending pair");
                    passed += pass as usize;
                    refs.write((s_slot, s_start), (b_slot, b_row));
                    refs.len += pass as usize;
                    if full {
                        refs.write((NULL_REF, 0), (b_slot, b_row));
                        refs.len += !pass as usize;
                    }
                    if small {
                        small_group |= (pass as u64) << (b_row - b_start);
                    }
                }
                if outer && passed == 0 {
                    refs.write((s_slot, s_start), (NULL_REF, 0));
                    refs.len += 1;
                }
                if small && track.buffered == SMALL_GROUP_END {
                    // The group's buffered rows that no pair passed with.
                    for b_row in b_start..b_start + run.len() as u32 {
                        refs.write((NULL_REF, 0), (b_slot, b_row));
                        refs.len += (small_group >> (b_row - b_start) & 1 == 0) as usize;
                    }
                    small_group = 0;
                }
            } else {
                // Streamed rows with one pair each, with the one buffered row or, in a diagonal
                // run, the buffered row at their position: an outer join outputs each once, with
                // nulls if its pair fails. A full join outputs a buffered row with nulls when its
                // pairs all fail: each pair's own row in a diagonal run, the one row otherwise.
                let step = u32::from(run.is_diagonal());
                let own_buffered = run.is_diagonal() || run.streamed_len == 1;
                for offset in 0..run.streamed_len {
                    let pass = bits.next().expect("a bit per pending pair");
                    passed += pass as usize;
                    let b_row = b_start + offset * step;
                    let buffered = if pass { (b_slot, b_row) } else { (NULL_REF, 0) };
                    refs.write((s_slot, s_start + offset), buffered);
                    refs.len += (pass || outer) as usize;
                    if full && own_buffered {
                        refs.write((NULL_REF, 0), (b_slot, b_row));
                        refs.len += !pass as usize;
                    }
                }
                if full && !own_buffered && passed == 0 {
                    refs.write((NULL_REF, 0), (b_slot, b_start));
                    refs.len += 1;
                }
            }
            if OUTER && track.buffered == GROUP_TRACKER && passed > 0 {
                let group = self.group_passed.as_mut().expect("a tracked key group");
                let base = track.buffered_offset;
                if run.streamed_len == 1 {
                    let offset = passing.offset() + pos;
                    or_bits(&mut group.passed, base, passing, offset, run.len());
                } else {
                    set_bits(&mut group.passed, base..base + 1);
                }
                let memory = Arc::clone(&self.memory);
                group.reserve(&memory);
            }
            if OUTER {
                pos += run.len();
            }
        }
        for &(_, extra) in extras {
            refs.push_extra(extra);
        }
        debug_assert_eq!(small_group, 0, "a small group's runs are filtered together");
        let result = self.push_output_refs(pending, &refs);
        self.refs = refs;
        result
    }

    /// Outputs `refs`, references into the slots of `pending`, across as many output batches as
    /// they need.
    fn push_output_refs(&mut self, pending: &PendingPairs, refs: &PassingRefs) -> Result<()> {
        let mut start = 0;
        while start < refs.len {
            if self.is_full() {
                self.flush_output()?;
            }
            let end = refs.len.min(start + self.output_remaining());
            // The batches these rows refer to, per side. One whose pairs all failed has no row
            // here, so the output does not keep it alive.
            let used = [&refs.streamed_slots, &refs.buffered_slots]
                .map(|slots| slots[start..end].iter().fold(0u32, |used, s| used | 1 << s));
            let Some((streamed_map, buffered_map)) = self.output_slots(pending, used) else {
                // An empty output has a slot for every batch of the pending pairs.
                self.flush_output()?;
                continue;
            };
            let only_nulls = 1 << NULL_REF;
            if used[0] == only_nulls {
                self.streamed.push_nulls(end - start);
            } else {
                self.streamed.push_refs(
                    &refs.streamed_slots[start..end],
                    &streamed_map,
                    &refs.streamed_rows[start..end],
                );
            }
            let buffered = self.buffered.as_mut().expect("buffered output");
            if used[1] == only_nulls {
                buffered.push_nulls(end - start);
            } else {
                buffered.push_refs(
                    &refs.buffered_slots[start..end],
                    &buffered_map,
                    &refs.buffered_rows[start..end],
                );
            }
            self.flush_if_full()?;
            start = end;
        }
        Ok(())
    }

    /// The output slot of each batch of the pending pairs in `used`, a mask of their slots per
    /// side, or `None` if the output cannot take them all.
    fn output_slots(
        &mut self,
        pending: &PendingPairs,
        used: [u32; 2],
    ) -> Option<([u32; MAX_SLOTS + 1], [u32; MAX_SLOTS + 1])> {
        let mut streamed = [NULL_SLOT; MAX_SLOTS + 1];
        for (i, batch) in pending.streamed.iter().enumerate() {
            if used[0] & 1 << i != 0 {
                streamed[i] = self.streamed.slot_of(batch)?;
            }
        }
        let output = self.buffered.as_mut().expect("buffered output");
        let mut buffered = [NULL_SLOT; MAX_SLOTS + 1];
        for (i, batch) in pending.buffered.iter().enumerate() {
            if used[1] & 1 << i != 0 {
                buffered[i] = output.slot_of(batch)?;
            }
        }
        Some((streamed, buffered))
    }

    /// Outputs the pairs of `streamed_rows` and `buffered_rows`, as [`PairRun::rows`] gives them,
    /// across as many output batches as they need.
    fn push_output_run(
        &mut self,
        streamed: &Arc<HeldBatch>,
        mut streamed_rows: Range<usize>,
        buffered: &Arc<HeldBatch>,
        mut buffered_rows: Range<usize>,
    ) -> Result<()> {
        if streamed_rows.len() > 1 && buffered_rows.len() > 1 {
            return self.push_output_diagonal(streamed, streamed_rows, buffered, buffered_rows);
        }
        loop {
            // A full output batch is flushed as it fills, so there is room for a row.
            let room = self.output_remaining();
            if streamed_rows.len() == 1 {
                let end = buffered_rows.end.min(buffered_rows.start + room);
                self.push_output_pairs(
                    streamed,
                    streamed_rows.clone(),
                    buffered,
                    buffered_rows.start..end,
                )?;
                buffered_rows.start = end;
                if buffered_rows.is_empty() {
                    return Ok(());
                }
            } else {
                let end = streamed_rows.end.min(streamed_rows.start + room);
                self.push_output_pairs(
                    streamed,
                    streamed_rows.start..end,
                    buffered,
                    buffered_rows.clone(),
                )?;
                streamed_rows.start = end;
                if streamed_rows.is_empty() {
                    return Ok(());
                }
            }
        }
    }

    /// Outputs each of `streamed_rows` with the row at its position of `buffered_rows`, a range
    /// of the same length, across as many output batches as they need.
    fn push_output_diagonal(
        &mut self,
        streamed: &Arc<HeldBatch>,
        mut streamed_rows: Range<usize>,
        buffered: &Arc<HeldBatch>,
        mut buffered_rows: Range<usize>,
    ) -> Result<()> {
        debug_assert_eq!(streamed_rows.len(), buffered_rows.len());
        while !streamed_rows.is_empty() {
            let (s, b) = self.pair_slots(streamed, buffered)?;
            let n = streamed_rows.len().min(self.output_remaining());
            let (s_rows, b_rows) = (
                streamed_rows.start..streamed_rows.start + n,
                buffered_rows.start..buffered_rows.start + n,
            );
            self.streamed.push_range(s, s_rows);
            self.buffered
                .as_mut()
                .expect("buffered output")
                .push_range(b, b_rows);
            streamed_rows.start += n;
            buffered_rows.start += n;
            self.flush_if_full()?;
        }
        Ok(())
    }

    fn streamed_slot(&mut self, batch: &Arc<HeldBatch>) -> Result<u32> {
        if self.is_full() {
            self.flush_output()?;
        }
        match self.streamed.slot_of(batch) {
            Some(s) => Ok(s),
            None => {
                self.flush_output()?;
                Ok(self
                    .streamed
                    .slot_of(batch)
                    .expect("empty output has free slots"))
            }
        }
    }

    fn buffered_slot(&mut self, batch: &Arc<HeldBatch>) -> Result<u32> {
        if self.is_full() {
            self.flush_output()?;
        }
        let buffered_output = self.buffered.as_mut().expect("buffered output");
        match buffered_output.slot_of(batch) {
            Some(s) => Ok(s),
            None => {
                self.flush_output()?;
                let buffered_output = self.buffered.as_mut().expect("buffered output");
                Ok(buffered_output
                    .slot_of(batch)
                    .expect("empty output has free slots"))
            }
        }
    }

    // Runs once per output pair, so it has to inline: the flush that frees slots is in a cold
    // function.
    #[inline]
    fn pair_slots(
        &mut self,
        streamed: &Arc<HeldBatch>,
        buffered: &Arc<HeldBatch>,
    ) -> Result<(u32, u32)> {
        if !self.is_full() {
            let buffered_output = self.buffered.as_mut().expect("buffered output");
            if let (Some(s), Some(b)) = (
                self.streamed.slot_of(streamed),
                buffered_output.slot_of(buffered),
            ) {
                return Ok((s, b));
            }
        }
        self.pair_slots_after_flush(streamed, buffered)
    }

    #[cold]
    fn pair_slots_after_flush(
        &mut self,
        streamed: &Arc<HeldBatch>,
        buffered: &Arc<HeldBatch>,
    ) -> Result<(u32, u32)> {
        self.flush_output()?;
        let buffered_output = self.buffered.as_mut().expect("buffered output");
        Ok((
            self.streamed
                .slot_of(streamed)
                .expect("empty output has free slots"),
            buffered_output
                .slot_of(buffered)
                .expect("empty output has free slots"),
        ))
    }

    fn flush_if_full(&mut self) -> Result<()> {
        if self.is_full() {
            self.flush_output()?;
        }
        Ok(())
    }

    /// Filters the pending pairs and materializes the rows in progress into a ready output batch,
    /// so that the output refers to no input batch.
    pub fn flush(&mut self) -> Result<()> {
        self.apply_filter()?;
        self.flush_output()
    }

    /// Materializes the rows in progress into a ready output batch.
    fn flush_output(&mut self) -> Result<()> {
        let num_rows = self.num_rows();
        if num_rows == 0 {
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
        let options = RecordBatchOptions::new().with_row_count(Some(num_rows));
        let batch = RecordBatch::try_new_with_options(Arc::clone(&self.schema), columns, &options)?;
        // The batch is already allocated, so its reservation cannot be refused: it is bounded by
        // one output batch and is returned when the batch leaves the join.
        let tracked = self
            .memory
            .track_infallible(get_record_batch_memory_size(&batch));
        self.ready.push_back((batch, tracked));
        Ok(())
    }
}
