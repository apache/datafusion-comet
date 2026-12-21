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
//! for the rest of the batch.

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
use datafusion::common::{exec_err, Result};
use datafusion::physical_plan::spill::get_record_batch_memory_size;

use super::stream::{HeldBatch, MemTracker, Tracked};

/// The slot of a reference to no row: the output takes nulls for that side.
const NULL_SLOT: u32 = u32::MAX;

/// Most input batches one side of the output in progress keeps alive. Sparse matches spread
/// over many input batches flush a smaller output batch instead of holding every batch.
const MAX_SLOTS: usize = 8;

/// The average run of gathered rows from one slot above which the output takes each run and
/// concatenates instead of interleaving.
const MIN_RUN_ROWS: usize = 32;

/// Runs shorter than this on average are gathered rather than copied. apache/datafusion#27928
/// measured copying to break even at runs of 12 `Int64` rows, and earlier with strings.
const MIN_COPIED_RUN_LEN: usize = 12;

/// The runs a side records before it may find them too short to copy.
const MIN_RUNS_TO_DECIDE: usize = 64;

/// A run of output rows of one side.
#[derive(Clone, Copy)]
enum Run {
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

    /// This run followed by `next`, as one run if they make one.
    fn merge(self, next: Run) -> Option<Run> {
        match (self, next) {
            (
                Run::Range { slot, start, len },
                Run::Range {
                    slot: next_slot,
                    start: next_start,
                    len: next_len,
                },
            ) if slot == next_slot && start + len == next_start => Some(Run::Range {
                slot,
                start,
                len: len + next_len,
            }),
            (Run::Nulls { len }, Run::Nulls { len: next_len }) => Some(Run::Nulls {
                len: len + next_len,
            }),
            _ => {
                let (slot, row, len) = self.one_row()?;
                let (next_slot, next_row, next_len) = next.one_row()?;
                (slot == next_slot && row == next_row).then_some(Run::Repeat {
                    slot,
                    row,
                    len: len + next_len,
                })
            }
        }
    }

    /// Appends the rows as `take` indices into their slot, 0 for nulls.
    fn extend_indices(&self, indices: &mut Vec<u32>) {
        match *self {
            Run::Range { start, len, .. } => indices.extend(start..start + len),
            Run::Repeat { row, len, .. } => indices.extend(std::iter::repeat_n(row, len as usize)),
            Run::Nulls { len } => indices.extend(std::iter::repeat_n(0, len as usize)),
        }
    }

    /// Appends the rows as references.
    fn extend_refs(&self, slots: &mut Vec<u32>, rows: &mut Vec<u32>) {
        let slot = self.slot().map_or(NULL_SLOT, |s| s as u32);
        slots.extend(std::iter::repeat_n(slot, self.len()));
        self.extend_indices(rows);
    }
}

/// The rows of one side of the output in progress.
enum Rows {
    Runs(Vec<Run>),
    /// The slot and row of each output row, `NULL_SLOT` for a null row.
    Refs {
        slots: Vec<u32>,
        rows: Vec<u32>,
    },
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
    batch_size: usize,
}

impl SideOutput {
    fn new(schema: SchemaRef, batch_size: usize) -> Self {
        Self {
            slots: Vec::new(),
            rows: Rows::Runs(Vec::new()),
            num_rows: 0,
            null_row: None,
            schema,
            batch_size,
        }
    }

    /// Returns the slot of `batch`, or `None` if adding it would exceed `MAX_SLOTS`.
    #[inline]
    fn slot_of(&mut self, batch: &Arc<HeldBatch>) -> Option<u32> {
        // Nearly every push is from the batch of the last slot. Keeping the search out of line
        // keeps the per-pair callers small enough to inline.
        match self.slots.last() {
            Some(last) if Arc::ptr_eq(last, batch) => Some((self.slots.len() - 1) as u32),
            _ => self.find_or_add_slot(batch),
        }
    }

    #[cold]
    fn find_or_add_slot(&mut self, batch: &Arc<HeldBatch>) -> Option<u32> {
        if let Some(i) = self.slots.iter().rposition(|b| Arc::ptr_eq(b, batch)) {
            return Some(i as u32);
        }
        if self.slots.len() == MAX_SLOTS {
            return None;
        }
        self.slots.push(Arc::clone(batch));
        Some((self.slots.len() - 1) as u32)
    }

    /// Appends rows `rows` of `slot`. Extending the last run, or appending references once the
    /// side has switched to them, skips the general merge.
    fn push_range(&mut self, slot: u32, rows: Range<usize>) {
        let n = rows.len();
        if n == 0 {
            return;
        }
        self.num_rows += n;
        let (start, len) = (rows.start as u32, n as u32);
        match &mut self.rows {
            Rows::Refs { slots, rows } => {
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
            Rows::Refs { slots, rows } => {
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
            Rows::Refs { slots, rows } => {
                slots.extend(std::iter::repeat_n(NULL_SLOT, n));
                rows.extend(std::iter::repeat_n(0, n));
            }
            Rows::Runs(runs) => match runs.last_mut() {
                Some(Run::Nulls { len }) => *len += n as u32,
                _ => self.push_run(Run::Nulls { len: n as u32 }),
            },
        }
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
            let mut slots = Vec::with_capacity(self.batch_size);
            let mut rows = Vec::with_capacity(self.batch_size);
            for run in runs.iter() {
                run.extend_refs(&mut slots, &mut rows);
            }
            self.rows = Rows::Refs { slots, rows };
        }
    }

    fn take_columns(&mut self) -> Result<Vec<ArrayRef>> {
        let n = self.num_rows;
        let rows = std::mem::replace(&mut self.rows, Rows::Runs(Vec::new()));
        let fields = self.schema.fields();
        let columns = if self.slots.is_empty() {
            fields
                .iter()
                .map(|f| new_null_array(f.data_type(), n))
                .collect()
        } else {
            match rows {
                Rows::Runs(runs) => match runs[..] {
                    [Run::Range { slot, start, len }] => self.slots[slot as usize]
                        .batch
                        .columns()
                        .iter()
                        .map(|c| c.slice(start as usize, len as usize))
                        .collect(),
                    _ => {
                        let copy = n >= runs.len() * MIN_COPIED_RUN_LEN;
                        let mut gather = None;
                        let mut columns = Vec::with_capacity(fields.len());
                        for c in 0..fields.len() {
                            let sources = self.sources(c);
                            if copy {
                                if let Some(column) = copy_runs(&sources, &runs, n)? {
                                    columns.push(column);
                                    continue;
                                }
                            }
                            let gather = gather.get_or_insert_with(|| {
                                Gather::from_runs(&runs, n, self.slots.len())
                            });
                            columns.push(self.gather(gather, c)?);
                        }
                        columns
                    }
                },
                Rows::Refs { slots, rows } => {
                    let gather = Gather::from_refs(slots, rows, self.slots.len());
                    (0..fields.len())
                        .map(|c| self.gather(&gather, c))
                        .collect::<Result<_>>()?
                }
            }
        };
        self.slots.clear();
        self.num_rows = 0;
        Ok(columns)
    }

    fn sources(&self, column: usize) -> Vec<&ArrayRef> {
        self.slots.iter().map(|b| b.batch.column(column)).collect()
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

/// The rows of a run of one source batch, for [`Gather::Runs`].
enum RunRows {
    Slice(usize, usize),
    Take(UInt32Array),
    Nulls(usize),
}

/// How the columns that are not copied gather their rows.
enum Gather {
    /// One source batch: `take` with these indices, null where a row has no source.
    Take { slot: usize, indices: UInt32Array },
    /// Several source batches in long runs of one batch each: each run sliced or taken from its
    /// batch, then concatenated.
    Runs(Vec<(Option<usize>, RunRows)>),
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
        let num_runs = 1 + runs
            .windows(2)
            .filter(|w| w[0].slot() != w[1].slot())
            .count();
        if n >= MIN_RUN_ROWS * num_runs {
            let mut by_slot: Vec<(Option<usize>, Vec<Run>)> = Vec::with_capacity(num_runs);
            for run in runs {
                match by_slot.last_mut() {
                    Some((slot, slot_runs)) if *slot == run.slot() => slot_runs.push(*run),
                    _ => by_slot.push((run.slot(), vec![*run])),
                }
            }
            return Gather::Runs(
                by_slot
                    .into_iter()
                    .map(|(slot, slot_runs)| {
                        let rows = match (slot, &slot_runs[..]) {
                            (None, _) => RunRows::Nulls(slot_runs.iter().map(Run::len).sum()),
                            (Some(_), [Run::Range { start, len, .. }]) => {
                                RunRows::Slice(*start as usize, *len as usize)
                            }
                            (Some(_), _) => {
                                let mut indices = Vec::new();
                                for run in &slot_runs {
                                    run.extend_indices(&mut indices);
                                }
                                RunRows::Take(UInt32Array::from(indices))
                            }
                        };
                        (slot, rows)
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
            let validity = nulls.then(|| {
                NullBuffer::new(BooleanBuffer::collect_bool(n, |i| slots[i] != NULL_SLOT))
            });
            return Gather::Take {
                slot: first_slot(mask),
                indices: UInt32Array::new(rows.into(), validity),
            };
        }
        let num_runs = 1 + slots.windows(2).filter(|w| w[0] != w[1]).count();
        if n >= MIN_RUN_ROWS * num_runs {
            let mut runs = Vec::with_capacity(num_runs);
            let mut start = 0;
            while start < n {
                let slot = slots[start];
                let len = slots[start..]
                    .iter()
                    .position(|&s| s != slot)
                    .unwrap_or(n - start);
                let run_rows = &rows[start..start + len];
                let first = run_rows[0] as usize;
                runs.push(if slot == NULL_SLOT {
                    (None, RunRows::Nulls(len))
                } else if run_rows
                    .iter()
                    .enumerate()
                    .all(|(i, &r)| r as usize == first + i)
                {
                    (Some(slot as usize), RunRows::Slice(first, len))
                } else {
                    (
                        Some(slot as usize),
                        RunRows::Take(UInt32Array::from(run_rows.to_vec())),
                    )
                });
                start += len;
            }
            return Gather::Runs(runs);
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
                    .map(|(slot, rows)| -> Result<ArrayRef> {
                        Ok(match (slot, rows) {
                            (Some(s), RunRows::Slice(start, len)) => {
                                sources[*s].slice(*start, *len)
                            }
                            (Some(s), RunRows::Take(indices)) => {
                                take(sources[*s].as_ref(), indices, None)?
                            }
                            (_, RunRows::Nulls(len)) => new_null_array(data_type, *len),
                            (None, _) => unreachable!("a run without a source is nulls"),
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                let arrays: Vec<&dyn Array> = parts.iter().map(|p| p.as_ref()).collect();
                Ok(concat(&arrays)?)
            }
            Gather::Interleave { indices, nulls } => {
                let mut arrays: Vec<&dyn Array> = sources.iter().map(|a| a.as_ref()).collect();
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
    let source_nulls: Vec<_> = arrays.iter().map(|a| a.nulls()).collect();
    let nulls = copy_nulls(&source_nulls, runs, n);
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
    let source_nulls: Vec<_> = arrays.iter().map(|a| a.nulls()).collect();
    let nulls = copy_nulls(&source_nulls, runs, n);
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
                for _ in 0..len {
                    end += width;
                    offsets.push(end);
                }
            }
            Run::Nulls { len } => offsets.resize(offsets.len() + len as usize, end),
        }
    }
    let nulls = copy_nulls(&vec![None; arrays.len()], runs, n);
    // SAFETY: the offsets start at 0 and grow by the length of each value copied, up to
    // `num_bytes`, which fits the offset type. The values are whole values of arrays of the same
    // type, so they are valid (for example UTF-8).
    let offsets = unsafe { OffsetBuffer::new_unchecked(ScalarBuffer::from(offsets)) };
    Ok(Some(Arc::new(unsafe {
        GenericByteArray::<T>::new_unchecked(offsets, values.into(), nulls)
    })))
}

/// The validity of the runs of sources with the validity `source_nulls`, or `None` if every row
/// is valid.
fn copy_nulls(source_nulls: &[Option<&NullBuffer>], runs: &[Run], n: usize) -> Option<NullBuffer> {
    if !runs.iter().any(|r| matches!(r, Run::Nulls { .. }))
        && source_nulls
            .iter()
            .all(|nulls| nulls.is_none_or(|nulls| nulls.null_count() == 0))
    {
        return None;
    }
    let mut validity = BooleanBufferBuilder::new(n);
    for run in runs {
        match *run {
            Run::Nulls { len } => validity.append_n(len as usize, false),
            Run::Range { slot, start, len } => match source_nulls[slot as usize] {
                Some(nulls) if nulls.null_count() > 0 => {
                    let bits = nulls.inner();
                    let start = bits.offset() + start as usize;
                    validity.append_packed_range(start..start + len as usize, bits.values());
                }
                _ => validity.append_n(len as usize, true),
            },
            Run::Repeat { slot, row, len } => {
                let valid = source_nulls[slot as usize].is_none_or(|n| n.is_valid(row as usize));
                validity.append_n(len as usize, valid)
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
            streamed: SideOutput::new(streamed_schema, batch_size),
            buffered: buffered_schema.map(|s| SideOutput::new(s, batch_size)),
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

    /// The rows `streamed_rows × buffered_row`: a run of streamed rows that all pair with one
    /// buffered row, as in an N:1 join. The caller keeps `streamed_rows` within
    /// [`Self::remaining`].
    pub fn push_rows_with_row(
        &mut self,
        streamed: &Arc<HeldBatch>,
        streamed_rows: Range<usize>,
        buffered: &Arc<HeldBatch>,
        buffered_row: usize,
    ) -> Result<()> {
        let n = streamed_rows.len();
        debug_assert!(n <= self.remaining().max(1));
        let (s, b) = self.pair_slots(streamed, buffered)?;
        self.streamed.push_range(s, streamed_rows);
        self.buffered
            .as_mut()
            .expect("buffered output")
            .push_repeated(b, buffered_row, n);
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

    // Runs once per output pair, from two callers. Out of line, it made a 1:1 join 6% slower,
    // so the flush that frees slots is in a cold function.
    #[inline]
    fn pair_slots(
        &mut self,
        streamed: &Arc<HeldBatch>,
        buffered: &Arc<HeldBatch>,
    ) -> Result<(u32, u32)> {
        if !self.is_full() {
            let refs = self.buffered.as_mut().expect("buffered output");
            if let (Some(s), Some(b)) = (self.streamed.slot_of(streamed), refs.slot_of(buffered)) {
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
