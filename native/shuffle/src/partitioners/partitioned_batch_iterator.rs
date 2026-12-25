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

use crate::shuffle_writer::contains_view_type;
use arrow::array::{cast::AsArray, Array, ArrayRef, BooleanArray, RecordBatch};
use arrow::buffer::{BooleanBuffer, NullBuffer};
use arrow::compute::{concat_batches, interleave, interleave_record_batch};
use arrow::datatypes::{DataType, Schema};
use arrow::error::ArrowError;
#[cfg(test)]
use datafusion::common::utils::proxy::VecAllocExt;
use datafusion::common::DataFusionError;
use datafusion::execution::memory_pool::MemoryReservation;
use datafusion::physical_plan::metrics::Time;
use std::sync::Arc;

/// A contiguous run of rows within one buffered batch, bound for one output partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BufferedRun {
    pub batch: u32,
    pub start: u32,
    pub len: u32,
}

/// Per-partition record of which buffered rows belong to that partition.
///
/// The two shapes are not interchangeable and a repartitioner picks one for its lifetime, from
/// the partitioning it was built with. Anything that places rows individually has to name them
/// individually; positional round robin places whole spans and can say so in a twelfth of the
/// space at a 64-row group, which matters because this list is charged against the spill
/// reservation. The payoff is at flush: a run is copied with one bulk copy per buffer, where a
/// row list has to be gathered a row at a time through `interleave_record_batch`, re-walking
/// every column and every nested child, unless its rows happen to be contiguous (see
/// [`RowIterator`]).
pub(crate) enum PartitionIndices {
    /// One `(batch, row)` pair per row, in the order the rows should be written.
    Rows(Vec<Vec<(u32, u32)>>),
    /// One `(batch, start, len)` run per contiguous span, in the order they should be written.
    Runs(Vec<Vec<BufferedRun>>),
}

impl PartitionIndices {
    /// An empty index of the same shape and partition count, for after the buffered batches it
    /// pointed into have drained.
    pub(crate) fn empty_like(&self) -> Self {
        let num_partitions = self.num_partitions();
        match self {
            Self::Rows(_) => Self::Rows(vec![vec![]; num_partitions]),
            Self::Runs(_) => Self::Runs(vec![vec![]; num_partitions]),
        }
    }

    pub(crate) fn num_partitions(&self) -> usize {
        match self {
            Self::Rows(indices) => indices.len(),
            Self::Runs(runs) => runs.len(),
        }
    }

    /// Bytes the per-partition lists have allocated, which the spill reservation is charged for.
    #[cfg(test)]
    pub(crate) fn allocated_size(&self) -> usize {
        match self {
            Self::Rows(indices) => indices.iter().map(|i| i.allocated_size()).sum(),
            Self::Runs(runs) => runs.iter().map(|r| r.allocated_size()).sum(),
        }
    }

    /// Number of entries recorded across all partitions: rows for [`Self::Rows`], runs for
    /// [`Self::Runs`].
    #[cfg(test)]
    pub(crate) fn entry_count(&self) -> usize {
        match self {
            Self::Rows(indices) => indices.iter().map(Vec::len).sum(),
            Self::Runs(runs) => runs.iter().map(Vec::len).sum(),
        }
    }
}

// Each descriptor borrows all three buffers from the same valid StringArray.
struct StringSource<'a> {
    offsets: &'a [i32],
    values: &'a [u8],
    nulls: Option<&'a NullBuffer>,
}

pub(super) struct BatchRefs<'a> {
    batches: Vec<&'a RecordBatch>,
    // Indexed by field ordinal. Empty for non-UTF8 columns and when scratch was refused.
    strings: Vec<Vec<StringSource<'a>>>,
    prefetch_offsets: bool,
}

/// A helper struct to produce shuffled batches.
/// This struct takes ownership of the buffered batches and partition indices from the
/// ShuffleRepartitioner, and provides an iterator over the batches in the specified partitions.
pub(super) struct PartitionedBatchesProducer {
    utf8_scratch: Option<MemoryReservation>,
    buffered_batches: Vec<RecordBatch>,
    partition_indices: PartitionIndices,
    batch_size: usize,
    // Every partition borrows the same immutable schema. Check it once per flush.
    has_boolean_columns: bool,
    /// Whether rows are gathered even when they sit in long runs (see `always_gathered`).
    always_gather: bool,
}

impl PartitionedBatchesProducer {
    pub(super) fn new(
        buffered_batches: Vec<RecordBatch>,
        indices: PartitionIndices,
        batch_size: usize,
    ) -> Self {
        let has_boolean_columns = buffered_batches.first().is_some_and(|batch| {
            batch
                .schema_ref()
                .fields()
                .iter()
                .any(|field| field.data_type() == &DataType::Boolean)
        });
        let always_gather = buffered_batches
            .first()
            .is_some_and(|batch| always_gathered(batch.schema_ref()));
        Self {
            utf8_scratch: None,
            partition_indices: indices,
            buffered_batches,
            batch_size,
            has_boolean_columns,
            always_gather,
        }
    }

    // All destinations flush serially. Charge the per-source descriptors
    // and one chunk of borrowed string spans, shared across columns.
    pub(super) fn reserve_utf8(&mut self, writer: &MemoryReservation) {
        let PartitionIndices::Rows(partitions) = &self.partition_indices else {
            return;
        };
        // Small flushes do not amortize building a cache across destinations.
        if self.buffered_batches.len() < 8 || partitions.len() < 8 {
            return;
        }
        let fields = self.buffered_batches[0].schema_ref().fields();
        let count = fields
            .iter()
            .filter(|f| f.data_type() == &DataType::Utf8)
            .count();
        if count == 0 {
            return;
        }
        let rows = partitions
            .iter()
            .map(Vec::len)
            .max()
            .unwrap_or(0)
            .min(self.batch_size);
        let bytes = (|| {
            let sources = self
                .buffered_batches
                .len()
                .checked_mul(count)?
                .checked_mul(size_of::<StringSource>())?;
            let columns = fields.len().checked_mul(size_of::<Vec<StringSource>>())?;
            let spans = rows.checked_mul(size_of::<&[u8]>())?;
            sources.checked_add(columns)?.checked_add(spans)
        })();
        let grant = writer.new_empty();
        if let Some(bytes) = bytes.filter(|_| rows > 0) {
            match grant.try_grow(bytes) {
                Ok(()) => self.utf8_scratch = Some(grant),
                Err(DataFusionError::ResourcesExhausted(_)) => (),
                Err(e) => log::warn!("Could not reserve UTF-8 shuffle scratch: {e}"),
            }
        }
    }

    pub(super) fn batch_refs(&self) -> BatchRefs<'_> {
        let mut strings = Vec::new();
        if self.utf8_scratch.is_some() {
            let fields = self.buffered_batches[0].schema_ref().fields();
            strings.reserve_exact(fields.len());
            for (column, field) in fields.iter().enumerate() {
                let mut sources = Vec::new();
                if field.data_type() == &DataType::Utf8 {
                    sources.reserve_exact(self.buffered_batches.len());
                    for batch in &self.buffered_batches {
                        let array = batch.column(column).as_string::<i32>();
                        sources.push(StringSource {
                            offsets: array.value_offsets(),
                            values: array.value_data(),
                            nulls: array.nulls().filter(|n| n.null_count() != 0),
                        });
                    }
                }
                strings.push(sources);
            }
        }
        BatchRefs {
            batches: self.buffered_batches.iter().collect(),
            strings,
            // With few destinations, adjacent selections often share an offset
            // cache line. Explicit hints then cost more than they save.
            prefetch_offsets: self.partition_indices.num_partitions() >= 64,
        }
    }

    /// `interleave_time` is the shuffle writer's `interleave_time` metric, which times the gather
    /// out of the partition index for either shape: `interleave_record_batch` over scattered
    /// rows, or the slicing and concatenation of runs.
    pub(super) fn produce<'a>(
        &'a self,
        refs: &'a BatchRefs<'a>,
        partition_id: usize,
        interleave_time: &'a Time,
    ) -> PartitionedBatchIterator<'a> {
        // Partition indices index into `buffered_batches`; a refs slice built from a
        // different producer would silently interleave wrong rows.
        debug_assert_eq!(
            refs.batches.len(),
            self.buffered_batches.len(),
            "refs slice must cover every buffered batch"
        );
        match &self.partition_indices {
            PartitionIndices::Rows(indices) => PartitionedBatchIterator::Rows(RowIterator::new(
                &indices[partition_id],
                refs,
                self.batch_size,
                interleave_time,
                self.has_boolean_columns,
                self.always_gather,
            )),
            PartitionIndices::Runs(runs) => PartitionedBatchIterator::Runs(RunIterator::new(
                &runs[partition_id],
                &refs.batches,
                self.batch_size,
                interleave_time,
            )),
        }
    }
}

/// Iterates over the shuffled record batches belonging to a single output partition.
///
/// One concrete type covering both index shapes, because [`crate::writers::PartitionWriter`] is
/// generic over a single iterator type rather than taking a trait object.
pub(crate) enum PartitionedBatchIterator<'a> {
    Rows(RowIterator<'a>),
    Runs(RunIterator<'a>),
}

impl Iterator for PartitionedBatchIterator<'_> {
    type Item = datafusion::common::Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Rows(iter) => iter.next(),
            Self::Runs(iter) => iter.next(),
        }
    }
}

/// Produces a partition's output by gathering individually named rows.
///
/// Rows that already sit together, such as a batch whose rows all hash to one partition, are
/// sliced out instead of copied a row at a time. See [`has_long_runs`], and `always_gathered` for
/// the schemas whose rows are gathered whatever their runs.
pub(crate) struct RowIterator<'a> {
    has_boolean_columns: bool,
    always_gather: bool,
    refs: &'a BatchRefs<'a>,
    batch_size: usize,
    indices: &'a [(u32, u32)],
    /// Scratch for the current chunk's indices widened to what `interleave_record_batch`
    /// expects. Reused across chunks so each partition costs one small allocation
    /// (capacity at most `batch_size`) rather than re-materializing its whole index list.
    chunk_scratch: Vec<(usize, usize)>,
    /// Scratch for the slices cut from the current chunk's runs. Grown only by chunks that
    /// take the slice path, so scattered partitions never allocate it.
    slice_scratch: Vec<RecordBatch>,
    pos: usize,
    interleave_time: &'a Time,
}

impl<'a> RowIterator<'a> {
    fn new(
        indices: &'a [(u32, u32)],
        refs: &'a BatchRefs<'a>,
        batch_size: usize,
        interleave_time: &'a Time,
        has_boolean_columns: bool,
        always_gather: bool,
    ) -> Self {
        if indices.is_empty() {
            // Avoid unnecessary allocations when the partition is empty
            return Self {
                has_boolean_columns,
                always_gather,
                refs,
                batch_size,
                indices: &[],
                chunk_scratch: vec![],
                slice_scratch: vec![],
                pos: 0,
                interleave_time,
            };
        }
        Self {
            has_boolean_columns,
            always_gather,
            refs,
            batch_size,
            indices,
            chunk_scratch: Vec::with_capacity(batch_size.min(indices.len())),
            slice_scratch: vec![],
            pos: 0,
            interleave_time,
        }
    }
}

impl Iterator for RowIterator<'_> {
    type Item = datafusion::common::Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.pos >= self.indices.len() {
            return None;
        }

        let indices_end = std::cmp::min(self.pos + self.batch_size, self.indices.len());
        let chunk = &self.indices[self.pos..indices_end];
        let mut timer = self.interleave_time.timer();
        let result = if !self.always_gather && has_long_runs(chunk) {
            self.slice_scratch.clear();
            self.slice_scratch.extend(contiguous_runs(chunk).map(|run| {
                let (batch, start) = run[0];
                self.refs.batches[batch as usize].slice(start as usize, run.len())
            }));
            concat_slices(&mut self.slice_scratch)
        } else {
            self.chunk_scratch.clear();
            self.chunk_scratch.extend(
                chunk
                    .iter()
                    .map(|(i_batch, i_row)| (*i_batch as usize, *i_row as usize)),
            );
            if self.has_boolean_columns || !self.refs.strings.is_empty() {
                interleave_shuffle_batches(self.refs, &self.chunk_scratch)
            } else {
                interleave_record_batch(&self.refs.batches, &self.chunk_scratch)
            }
        };
        timer.stop();
        match result {
            Ok(batch) => {
                self.pos = indices_end;
                Some(Ok(batch))
            }
            Err(e) => Some(Err(DataFusionError::ArrowError(
                Box::from(e),
                Some(DataFusionError::get_back_trace()),
            ))),
        }
    }
}

/// The shortest average run that [`RowIterator`] slices out of a chunk rather than gathering row
/// by row. Slicing costs a fixed amount per run and array, gathering a fixed amount per row and
/// array. Slicing wins from runs of about 32 rows on flat schemas and breaks even at about 64 on
/// nested ones.
const MIN_AVG_RUN_ROWS: usize = 64;

/// The maximal runs of consecutive rows of one buffered batch in `chunk`, in order.
fn contiguous_runs(chunk: &[(u32, u32)]) -> impl Iterator<Item = &[(u32, u32)]> {
    chunk.chunk_by(|&(batch, row), &(next_batch, next_row)| {
        next_batch == batch && next_row == row + 1
    })
}

/// Whether the runs of `chunk` average at least [`MIN_AVG_RUN_ROWS`] rows.
///
/// The exact count stops one run past the budget, which for runs just under the minimum is most
/// of the chunk, all of it wasted before the gather. So a lower bound comes first. A stretch of
/// `MIN_AVG_RUN_ROWS` steps whose ends are not that many rows apart in one batch holds a run
/// boundary, and the stretches are disjoint, so one probe per stretch rules out any chunk whose
/// runs are all shorter than the minimum.
fn has_long_runs(chunk: &[(u32, u32)]) -> bool {
    let max_runs = chunk.len() / MIN_AVG_RUN_ROWS;
    if max_runs == 0 {
        return false;
    }
    let last = chunk.len() - 1;
    let broken = (0..last)
        .step_by(MIN_AVG_RUN_ROWS)
        .filter(|&start| {
            let end = (start + MIN_AVG_RUN_ROWS).min(last);
            let (batch, row) = chunk[start];
            chunk[end] != (batch, row + (end - start) as u32)
        })
        .count();
    broken < max_runs && contiguous_runs(chunk).take(max_runs + 1).count() <= max_runs
}

/// Whether [`RowIterator`] gathers the rows of `schema` even when they sit in long runs. The IPC
/// writer truncates a sliced array's buffers for every type but two: it writes every data buffer
/// a view array shares (see `contains_view_type`) and the whole values array of a dictionary. A
/// slice of either, at any depth, can carry far more than its rows into the shuffle block.
fn always_gathered(schema: &Schema) -> bool {
    schema
        .fields()
        .iter()
        .any(|field| contains_view_type(field.data_type()))
        || schema
            .flattened_fields()
            .iter()
            .any(|field| matches!(field.data_type(), DataType::Dictionary(_, _)))
}

/// One output batch from the slices making up a chunk.
///
/// `concat_batches` over a single slice returns the slice rather than compacting it (arrow's
/// `concat` short-circuits at one input), so skip the call and let the slice through: the IPC
/// writer truncates a sliced array's buffers per type. Of the two families it does not, view
/// types never reach here (see `contains_view_type`), and dictionaries only under positional
/// placement, since [`RowIterator`] gathers them (see `always_gathered`).
fn concat_slices(slices: &mut Vec<RecordBatch>) -> Result<RecordBatch, ArrowError> {
    if slices.len() == 1 {
        Ok(slices.pop().expect("one slice"))
    } else {
        concat_batches(&slices[0].schema(), slices.iter())
    }
}

/// Hint only. The slice is borrowed from an immutable Arrow array that outlives
/// this gather. Never form or prefetch an address beyond that slice.
#[inline(always)]
fn prefetch<T>(value: &[T]) {
    if value.is_empty() {
        return;
    }
    // SAFETY: the address is valid for at least one byte. PRFM and PREFETCHT0
    // request a cache line without changing the underlying data.
    #[cfg(target_arch = "aarch64")]
    unsafe {
        std::arch::asm!("prfm pldl1keep, [{ptr}]", ptr = in(reg) value.as_ptr(),
             options(readonly, nostack, preserves_flags));
    }
    #[cfg(target_arch = "x86_64")]
    unsafe {
        std::arch::x86_64::_mm_prefetch::<{ std::arch::x86_64::_MM_HINT_T0 }>(
            value.as_ptr().cast(),
        );
    }
}

// The offsets of a sliced StringArray are relative to its original
// values buffer. Read each pair once, then copy into one exact allocation.
fn interleave_utf8<'a, const PREFETCH_OFFSETS: bool>(
    sources: &[StringSource<'a>],
    indices: &[(usize, usize)],
    spans: &mut Vec<&'a [u8]>,
) -> Result<ArrayRef, ArrowError> {
    use arrow::array::{BooleanBufferBuilder, StringArray};
    use arrow::buffer::OffsetBuffer;

    const AHEAD: usize = 16;
    let mut offsets = Vec::with_capacity(indices.len() + 1);
    offsets.push(0i32);
    let mut bytes = 0usize;
    let mut validity = None;
    spans.clear();
    spans.reserve_exact(indices.len());
    for (block, chunk) in indices.chunks(64).enumerate() {
        let mut word = 0u64;
        for (bit, &(source, row)) in chunk.iter().enumerate() {
            if PREFETCH_OFFSETS {
                if let Some(&(ahead, r)) = indices.get(block * 64 + bit + AHEAD) {
                    prefetch(&sources[ahead].offsets[r..]);
                }
            }
            let src = &sources[source];
            if src.nulls.is_none_or(|n| n.is_valid(row)) {
                word |= 1u64 << bit;
                let value = &src.values[src.offsets[row] as usize..src.offsets[row + 1] as usize];
                bytes += value.len();
                spans.push(value);
            }
            offsets.push(i32::try_from(bytes).map_err(|_| ArrowError::OffsetOverflowError(bytes))?);
        }
        if spans.len() != block * 64 + chunk.len() {
            let bits = validity.get_or_insert_with(|| {
                let mut bits = BooleanBufferBuilder::new(indices.len());
                bits.append_n(block * 64, true);
                bits
            });
            bits.append_word(word, chunk.len());
        }
    }

    let mut values = Vec::with_capacity(bytes);
    let mut blocks = spans.chunks(AHEAD).peekable();
    while let Some(block) = blocks.next() {
        if let Some(next) = blocks.peek() {
            for &value in *next {
                prefetch(value);
            }
        }
        for &value in block {
            values.extend_from_slice(value);
        }
    }
    let nulls = validity.map(|mut bits| NullBuffer::new(bits.finish()));
    // SAFETY: each non-null span is one complete UTF-8 value. Null rows
    // repeat the preceding offset. The checked offsets begin at zero and
    // end at values.len(), with one validity bit per selected row.
    let array = unsafe {
        StringArray::new_unchecked(
            OffsetBuffer::new_unchecked(offsets.into()),
            values.into(),
            nulls,
        )
    };
    Ok(Arc::new(array))
}

/// Gather scattered strings and Boolean state directly. Clustered
/// selections retain Arrow's range copies.
/// Upstream tracking: https://github.com/apache/arrow-rs/issues/11379
/// The producer supplies matching immutable batches and valid row indices, just as
/// for the ordinary Arrow interleave path.
fn interleave_shuffle_batches(
    refs: &BatchRefs,
    indices: &[(usize, usize)],
) -> Result<RecordBatch, ArrowError> {
    let batches = &refs.batches;
    let schema = batches[0].schema_ref();
    // Keep Arrow's efficient range copying for long clusters. Short hash runs still
    // benefit from direct Boolean gathering, especially with few output partitions.
    let clustered = has_long_contiguous_run(indices);
    if clustered {
        return interleave_record_batch(batches, indices);
    }
    let mut spans = Vec::new();
    let columns = (0..schema.fields().len())
        .map(|column| {
            if let Some(sources) = refs.strings.get(column).filter(|s| !s.is_empty()) {
                return if refs.prefetch_offsets {
                    interleave_utf8::<true>(sources, indices, &mut spans)
                } else {
                    interleave_utf8::<false>(sources, indices, &mut spans)
                };
            }
            if schema.field(column).data_type() != &DataType::Boolean {
                let arrays: Vec<&dyn Array> =
                    batches.iter().map(|b| b.column(column).as_ref()).collect();
                return interleave(&arrays, indices);
            }
            let booleans: Vec<_> = batches
                .iter()
                .map(|b| b.column(column).as_boolean())
                .collect();
            let values = BooleanBuffer::collect_bool(indices.len(), |i| {
                let (batch, row) = indices[i];
                booleans[batch].value(row)
            });
            let nulls = booleans.iter().any(|a| a.null_count() != 0).then(|| {
                NullBuffer::new(BooleanBuffer::collect_bool(indices.len(), |i| {
                    let (batch, row) = indices[i];
                    booleans[batch].is_valid(row)
                }))
            });
            Ok(Arc::new(BooleanArray::new(values, nulls)) as ArrayRef)
        })
        .collect::<Result<Vec<_>, _>>()?;
    RecordBatch::try_new(Arc::clone(schema), columns)
}

/// Sample at a 32-row stride and distance: every 64-row contiguous run is
/// detected regardless of alignment. False positives only choose Arrow's path.
fn has_long_contiguous_run(indices: &[(usize, usize)]) -> bool {
    (0..indices.len().saturating_sub(32)).step_by(32).any(|i| {
        indices[i].0 == indices[i + 32].0 && indices[i].1.checked_add(32) == Some(indices[i + 32].1)
    })
}

/// Produces a partition's output by copying contiguous runs of rows.
pub(crate) struct RunIterator<'a> {
    record_batches: &'a [&'a RecordBatch],
    batch_size: usize,
    runs: &'a [BufferedRun],
    /// Scratch for the slices making up the current output chunk.
    chunk_scratch: Vec<RecordBatch>,
    /// Index of the next run to consume.
    pos: usize,
    /// Rows already taken from `runs[pos]`, non-zero only when a run straddled a chunk boundary.
    consumed: u32,
    interleave_time: &'a Time,
}

impl<'a> RunIterator<'a> {
    fn new(
        runs: &'a [BufferedRun],
        record_batches: &'a [&'a RecordBatch],
        batch_size: usize,
        interleave_time: &'a Time,
    ) -> Self {
        Self {
            record_batches,
            batch_size,
            runs,
            chunk_scratch: Vec::with_capacity(runs.len().min(batch_size)),
            pos: 0,
            consumed: 0,
            interleave_time,
        }
    }
}

impl Iterator for RunIterator<'_> {
    type Item = datafusion::common::Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.pos >= self.runs.len() {
            return None;
        }
        let mut timer = self.interleave_time.timer();

        // Zero-copy path: the next run is an entire buffered batch of exactly `batch_size` rows,
        // so it is already the chunk the copying path below would build, and can be handed
        // straight through. This is the case a group as large as the batch size is chosen to
        // hit. A buffered batch is never longer than `batch_size`, since `insert_batch` slices
        // its input to that, so both paths emit the same chunk sizes.
        if self.consumed == 0 {
            let run = self.runs[self.pos];
            let source = self.record_batches[run.batch as usize];
            if run.start == 0
                && run.len as usize == source.num_rows()
                && run.len as usize == self.batch_size
            {
                self.pos += 1;
                timer.stop();
                return Some(Ok((*source).clone()));
            }
        }

        // Otherwise accumulate whole runs until the chunk is full, splitting the run that
        // straddles the boundary, so that every chunk but a partition's last is `batch_size` rows
        // however long the runs happen to be.
        self.chunk_scratch.clear();
        let mut rows = 0usize;
        while self.pos < self.runs.len() && rows < self.batch_size {
            let run = self.runs[self.pos];
            let source = self.record_batches[run.batch as usize];
            let available = (run.len - self.consumed) as usize;
            let take = available.min(self.batch_size - rows);
            self.chunk_scratch
                .push(source.slice((run.start + self.consumed) as usize, take));
            rows += take;
            if take == available {
                self.pos += 1;
                self.consumed = 0;
            } else {
                self.consumed += take as u32;
            }
        }

        let result = concat_slices(&mut self.chunk_scratch);
        timer.stop();
        match result {
            Ok(batch) => Some(Ok(batch)),
            Err(e) => Some(Err(DataFusionError::ArrowError(
                Box::from(e),
                Some(DataFusionError::get_back_trace()),
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{
        ArrayData, Decimal128Array, DictionaryArray, Int32Array, Int64Array, StringArray,
        StringViewArray, StructArray,
    };
    use arrow::datatypes::{DataType, Field, Int32Type, Schema};
    use std::sync::Arc;

    fn batches() -> Vec<RecordBatch> {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)]));
        (0..3)
            .map(|b| {
                let values: Vec<i32> = (0..5).map(|r| b * 100 + r).collect();
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(Int32Array::from(values))],
                )
                .unwrap()
            })
            .collect()
    }

    #[test]
    fn utf8_gather_matches_arrow_with_and_without_scratch() {
        use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool};

        let batches: Vec<_> = (0..8)
            .map(|source| {
                let strings = StringArray::from_iter((0..96).map(|row| match (source + row) % 5 {
                    0 if source % 2 == 0 => None,
                    1 => Some(String::new()),
                    _ => Some(format!("東京🦀-{source}-{row}")),
                }));
                RecordBatch::try_from_iter([
                    ("s", Arc::new(strings) as ArrayRef),
                    ("id", Arc::new(Int32Array::from_iter_values(0..96))),
                    ("empty", Arc::new(StringArray::new_null(96))),
                ])
                .unwrap()
                .slice(source + 1, 79)
            })
            .collect();
        let mut partitions = vec![vec![]; 64];
        partitions[0] = (0..143).map(|i| (i % 8, (i * 13) % 79)).collect();
        partitions[1] = (0..79).map(|row| (2, row)).collect();
        partitions[2] = vec![(3, 2), (3, 2), (0, 0)];
        for (limit, destinations) in [(1, 64), (65536, 64), (65536, 8)] {
            partitions.truncate(destinations);
            let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(limit));
            let writer = MemoryConsumer::new("shuffle").register(&pool);
            let mut producer = PartitionedBatchesProducer::new(
                batches.clone(),
                PartitionIndices::Rows(partitions.clone()),
                65,
            );
            producer.reserve_utf8(&writer);
            let refs = producer.batch_refs();
            assert_eq!(pool.reserved() > 0, limit > 1);
            assert_eq!(refs.strings.is_empty(), limit == 1);
            assert_eq!(refs.prefetch_offsets, destinations == 64);
            let time = Time::default();
            for (pid, rows) in partitions.iter().enumerate() {
                let mut actual = producer.produce(&refs, pid, &time);
                for chunk in rows.chunks(65) {
                    let indices: Vec<_> = chunk
                        .iter()
                        .map(|&(b, r)| (b as usize, r as usize))
                        .collect();
                    let batch = actual.next().unwrap().unwrap();
                    assert_eq!(
                        batch,
                        interleave_record_batch(&refs.batches, &indices).unwrap()
                    );
                    for array in batch.columns() {
                        array.to_data().validate_full().unwrap();
                    }
                }
                assert!(actual.next().is_none());
            }
            drop(producer);
            assert_eq!(pool.reserved(), 0);
        }
    }

    #[test]
    fn utf8_gather_rejects_offset_overflow_before_allocating_values() {
        let values = vec![b'x'; 1 << 20];
        let source = StringSource {
            offsets: &[0, 1 << 20],
            values: &values,
            nulls: None,
        };
        let result = interleave_utf8::<true>(&[source], &vec![(0, 0); 2048], &mut Vec::new());
        assert!(matches!(
            result,
            Err(ArrowError::OffsetOverflowError(2_147_483_648))
        ));
    }

    #[test]
    fn boolean_gather_probe_preserves_short_hash_runs() {
        for run in [1, 2, 4, 8, 16] {
            let indices: Vec<_> = (0..8192)
                .map(|row| ((row / run) % 4, (row / (4 * run)) * run + row % run))
                .collect();
            assert!(!has_long_contiguous_run(&indices), "run={run}");
        }
        assert!(!has_long_contiguous_run(&[]));
        assert!(!has_long_contiguous_run(&[(0, 0); 32]));
        for offset in 0..32 {
            let mut indices = vec![(1, 0); offset];
            indices.extend((0..64).map(|row| (0, row)));
            assert!(has_long_contiguous_run(&indices), "offset={offset}");
        }
        let mut overflow = vec![(0, 0); 33];
        overflow[0] = (0, usize::MAX);
        overflow[32] = (0, 31);
        assert!(!has_long_contiguous_run(&overflow));
    }

    /// Compare mixed aggregate states against Arrow across non-byte-aligned slices, null
    /// patterns, contiguous and reordered rows, and chunks smaller than a bitmap word.
    #[test]
    fn boolean_interleave_matches_arrow_for_sliced_nullable_states() {
        for nullable in [false, true] {
            let schema = Arc::new(Schema::new(vec![
                Field::new("key", DataType::Int64, false),
                Field::new("sum", DataType::Decimal128(38, 2), true),
                Field::new("is_empty", DataType::Boolean, nullable),
                Field::new("all_null", DataType::Boolean, true),
            ]));
            let batches: Vec<_> = (0..4)
                .map(|source| {
                    let bools = BooleanArray::from(
                        (0..97)
                            .map(|row| {
                                if nullable && source % 2 == 0 && (row + source) % 5 == 0 {
                                    None
                                } else {
                                    Some((row + source) % 3 == 0)
                                }
                            })
                            .collect::<Vec<_>>(),
                    );
                    let decimals = Decimal128Array::from(
                        (0..97)
                            .map(|row| {
                                ((row + source) % 7 != 0).then_some((source * 100 + row) as i128)
                            })
                            .collect::<Vec<_>>(),
                    )
                    .with_precision_and_scale(38, 2)
                    .unwrap();
                    RecordBatch::try_new(
                        Arc::clone(&schema),
                        vec![
                            Arc::new(Int64Array::from_iter_values(0..97)),
                            Arc::new(decimals),
                            Arc::new(bools),
                            Arc::new(BooleanArray::new_null(97)),
                        ],
                    )
                    .unwrap()
                    .slice(source + 1, 79)
                })
                .collect();
            let refs: Vec<_> = batches.iter().collect();
            let mut selections = vec![
                (0..257)
                    .map(|i| ((i * 3 % 4) as u32, (i * 17 % 79) as u32))
                    .collect::<Vec<_>>(),
                (0..79).map(|row| (1, row)).collect(),
                (0..4)
                    .flat_map(|batch| (3..20).chain(31..47).map(move |row| (batch, row)))
                    .collect(),
            ];
            // Stable hash partitioning can place scattered rows before eight-row runs.
            for prefix in [1, 4] {
                selections.push(
                    (0..2 * prefix)
                        .step_by(2)
                        .chain((2 * prefix..79).filter(|row| ((row - 2 * prefix) / 8) % 2 == 0))
                        .map(|row| (0, row))
                        .collect(),
                );
            }
            for indices in selections {
                for chunk_size in [1, 7, 64, 8192] {
                    let time = Time::default();
                    let producer = PartitionedBatchesProducer::new(
                        batches.clone(),
                        PartitionIndices::Rows(vec![indices.clone()]),
                        chunk_size,
                    );
                    let input_refs = producer.batch_refs();
                    let actual = producer
                        .produce(&input_refs, 0, &time)
                        .collect::<datafusion::common::Result<Vec<_>>>()
                        .unwrap();
                    for (actual, chunk) in actual.iter().zip(indices.chunks(chunk_size)) {
                        let selected: Vec<_> = chunk
                            .iter()
                            .map(|&(b, r)| (b as usize, r as usize))
                            .collect();
                        assert_eq!(*actual, interleave_record_batch(&refs, &selected).unwrap());
                    }
                    assert_eq!(
                        actual.iter().map(RecordBatch::num_rows).sum::<usize>(),
                        indices.len()
                    );
                }
            }
        }
    }

    /// Chunked index conversion must interleave exactly like converting the whole partition's
    /// index list up front, including the short tail chunk, and share one batch-ref slice
    /// across partitions.
    #[test]
    fn chunked_interleave_matches_full_conversion() {
        let buffered = batches();
        let indices: Vec<(u32, u32)> = vec![
            (0, 0),
            (2, 4),
            (1, 1),
            (0, 3),
            (2, 0),
            (1, 4),
            (0, 1),
            (2, 2),
            (1, 0),
            (0, 4),
        ];
        let batch_size = 4; // chunks of 4, 4, and a tail of 2
        let producer = PartitionedBatchesProducer::new(
            buffered.clone(),
            PartitionIndices::Rows(vec![indices.clone(), Vec::new()]),
            batch_size,
        );
        let refs = producer.batch_refs();
        let time = Time::default();

        let produced: Vec<RecordBatch> = producer
            .produce(&refs, 0, &time)
            .collect::<datafusion::common::Result<_>>()
            .unwrap();

        let expected_refs: Vec<&RecordBatch> = buffered.iter().collect();
        let full: Vec<(usize, usize)> = indices
            .iter()
            .map(|(b, r)| (*b as usize, *r as usize))
            .collect();
        let expected: Vec<RecordBatch> = full
            .chunks(batch_size)
            .map(|chunk| interleave_record_batch(&expected_refs, chunk).unwrap())
            .collect();

        assert_eq!(produced, expected);
        assert_eq!(produced.last().unwrap().num_rows(), 2, "tail chunk");

        let empty: Vec<RecordBatch> = producer
            .produce(&refs, 1, &time)
            .collect::<datafusion::common::Result<_>>()
            .unwrap();
        assert!(empty.is_empty());
    }

    /// A refs slice that does not cover every buffered batch (e.g. built from a different
    /// producer) must fail fast in debug builds instead of interleaving wrong rows.
    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "refs slice must cover every buffered batch")]
    fn produce_rejects_mismatched_refs() {
        let buffered = batches();
        let producer = PartitionedBatchesProducer::new(
            buffered,
            PartitionIndices::Rows(vec![vec![(0, 0), (2, 1)]]),
            4,
        );
        let mut refs = producer.batch_refs();
        refs.batches.pop();
        let time = Time::default();
        let _ = producer.produce(&refs, 0, &time);
    }

    fn run_values(runs: Vec<BufferedRun>, batch_size: usize) -> (Vec<Vec<i32>>, Vec<RecordBatch>) {
        let buffered = batches();
        let producer = PartitionedBatchesProducer::new(
            buffered,
            PartitionIndices::Runs(vec![runs]),
            batch_size,
        );
        let refs = producer.batch_refs();
        let time = Time::default();
        let produced: Vec<RecordBatch> = producer
            .produce(&refs, 0, &time)
            .collect::<datafusion::common::Result<_>>()
            .unwrap();
        let values = produced
            .iter()
            .map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect();
        (values, produced)
    }

    /// Runs are emitted in order, concatenated up to `batch_size`, with the run that straddles a
    /// chunk boundary split across the two chunks.
    #[test]
    fn runs_concatenate_into_fixed_size_chunks() {
        let runs = vec![
            BufferedRun {
                batch: 0,
                start: 1,
                len: 3,
            }, // 1, 2, 3
            BufferedRun {
                batch: 2,
                start: 0,
                len: 2,
            }, // 200, 201
            BufferedRun {
                batch: 1,
                start: 3,
                len: 2,
            }, // 103, 104
        ];
        let (values, _) = run_values(runs, 4);
        assert_eq!(values, vec![vec![1, 2, 3, 200], vec![201, 103, 104]]);
    }

    /// A run covering a whole buffered batch of `batch_size` rows is already a full chunk, so it
    /// is handed through without copying. Identity rather than equality, because the point is that the
    /// output shares the input's buffers.
    #[test]
    fn whole_batch_run_is_returned_without_copying() {
        let buffered = batches();
        let source_ptr = buffered[1].column(0).as_ref() as *const dyn arrow::array::Array;
        let producer = PartitionedBatchesProducer::new(
            buffered,
            PartitionIndices::Runs(vec![vec![BufferedRun {
                batch: 1,
                start: 0,
                len: 5,
            }]]),
            5,
        );
        let refs = producer.batch_refs();
        let time = Time::default();
        let produced: Vec<RecordBatch> = producer
            .produce(&refs, 0, &time)
            .collect::<datafusion::common::Result<_>>()
            .unwrap();
        assert_eq!(produced.len(), 1);
        assert!(std::ptr::addr_eq(
            produced[0].column(0).as_ref() as *const dyn arrow::array::Array,
            source_ptr
        ));
    }

    /// A single run that is a strict sub-range is sliced rather than copied, which is the cheap
    /// outcome and one the IPC writer truncates correctly for every non-view type.
    #[test]
    fn single_sub_range_run_stays_a_slice() {
        let buffered = batches();
        let source = buffered[2].column(0).to_data().buffers()[0].clone();
        let producer = PartitionedBatchesProducer::new(
            buffered,
            PartitionIndices::Runs(vec![vec![BufferedRun {
                batch: 2,
                start: 1,
                len: 3,
            }]]),
            8,
        );
        let refs = producer.batch_refs();
        let time = Time::default();
        let produced: Vec<RecordBatch> = producer
            .produce(&refs, 0, &time)
            .collect::<datafusion::common::Result<_>>()
            .unwrap();

        assert_eq!(
            produced[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values()
                .to_vec(),
            vec![201, 202, 203]
        );
        // Three i32s starting one element into the source allocation: `data_ptr` (the allocation)
        // is unchanged and `as_ptr` (the slice) has advanced, so nothing was copied.
        let produced_buffer = produced[0].column(0).to_data().buffers()[0].clone();
        assert_eq!(
            produced_buffer.data_ptr().as_ptr() as usize,
            source.data_ptr().as_ptr() as usize,
            "expected the source allocation, not a copy"
        );
        assert_eq!(
            produced_buffer.as_ptr() as usize,
            source.as_ptr() as usize + size_of::<i32>()
        );
    }

    #[test]
    fn empty_run_list_produces_nothing() {
        let (values, _) = run_values(vec![], 4);
        assert!(values.is_empty());
    }

    /// Rows that sit in long runs are sliced out rather than gathered, and come out the same as
    /// the gather. The chunks of 300 rows are one whole batch, two runs, and part of a batch, over
    /// sources that are themselves slices. The whole-batch chunk shares its source buffers, which
    /// shows that the slice path was taken.
    #[test]
    fn contiguous_rows_are_sliced_not_gathered() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("v", DataType::Int64, false),
            Field::new("s", DataType::Utf8, true),
            Field::new("b", DataType::Boolean, true),
        ]));
        let buffered: Vec<RecordBatch> = (0..3)
            .map(|b| {
                let rows = b * 1000..b * 1000 + 305;
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(Int64Array::from_iter_values(rows.clone())),
                        Arc::new(StringArray::from_iter(
                            rows.clone()
                                .map(|r| (r % 7 != 0).then(|| format!("row {r}"))),
                        )),
                        Arc::new(BooleanArray::from_iter(
                            rows.map(|r| (r % 5 != 0).then_some(r % 3 == 0)),
                        )),
                    ],
                )
                .unwrap()
                .slice(5, 300)
            })
            .collect();
        let indices: Vec<(u32, u32)> = (0..300)
            .map(|r| (0, r))
            .chain((20..220).map(|r| (1, r)))
            .chain((0..300).map(|r| (2, r)))
            .collect();
        let batch_size = 300;
        let producer = PartitionedBatchesProducer::new(
            buffered.clone(),
            PartitionIndices::Rows(vec![indices.clone()]),
            batch_size,
        );
        let refs = producer.batch_refs();
        let time = Time::default();
        let produced: Vec<RecordBatch> = producer
            .produce(&refs, 0, &time)
            .collect::<datafusion::common::Result<_>>()
            .unwrap();

        let expected: Vec<RecordBatch> = indices
            .chunks(batch_size)
            .map(|chunk| {
                let chunk: Vec<_> = chunk
                    .iter()
                    .map(|&(b, r)| (b as usize, r as usize))
                    .collect();
                interleave_record_batch(&refs.batches, &chunk).unwrap()
            })
            .collect();
        assert_eq!(produced, expected);
        assert_eq!(
            produced[0].column(0).to_data().buffers()[0]
                .data_ptr()
                .as_ptr() as usize,
            buffered[0].column(0).to_data().buffers()[0]
                .data_ptr()
                .as_ptr() as usize,
            "expected the source allocation, not a copy"
        );
    }

    /// A sliced view array keeps every data buffer it shares, and a sliced dictionary its whole
    /// values array, so view and dictionary columns, nested or not, are gathered even when their
    /// rows are contiguous.
    #[test]
    fn view_and_dictionary_columns_are_gathered_even_when_contiguous() {
        // The first buffer a column owns, looking through a struct to its child.
        fn first_buffer(data: &ArrayData) -> usize {
            match data.buffers().first() {
                Some(buffer) => buffer.data_ptr().as_ptr() as usize,
                None => first_buffer(&data.child_data()[0]),
            }
        }
        let views: ArrayRef = Arc::new(StringViewArray::from_iter_values(
            (0..300).map(|r| format!("a view value longer than twelve bytes {r}")),
        ));
        let dictionary: ArrayRef = Arc::new(
            (0..300)
                .map(|r| ["a", "b", "c"][r % 3])
                .collect::<DictionaryArray<Int32Type>>(),
        );
        let nested: ArrayRef = Arc::new(StructArray::from(vec![(
            Arc::new(Field::new("d", dictionary.data_type().clone(), false)),
            Arc::clone(&dictionary),
        )]));
        for column in [views, dictionary, nested] {
            let batch = RecordBatch::try_from_iter([("c", Arc::clone(&column))]).unwrap();
            // Long enough to take the slice path if the schema allowed it.
            let producer = PartitionedBatchesProducer::new(
                vec![batch.clone()],
                PartitionIndices::Rows(vec![(0..300).map(|r| (0, r)).collect()]),
                300,
            );
            let refs = producer.batch_refs();
            let time = Time::default();
            let produced: Vec<RecordBatch> = producer
                .produce(&refs, 0, &time)
                .collect::<datafusion::common::Result<_>>()
                .unwrap();

            assert_eq!(produced, vec![batch], "{}", column.data_type());
            assert_ne!(
                first_buffer(&produced[0].column(0).to_data()),
                first_buffer(&column.to_data()),
                "expected {} to be gathered, not sliced",
                column.data_type()
            );
        }
    }

    /// The probe-per-stretch lower bound in `has_long_runs` never changes the exact count's
    /// decision, on random mixes of short and long runs that need not follow each other in row
    /// order.
    #[test]
    fn long_run_bound_matches_exact_count() {
        let mut state = 0x9E37_79B9_7F4A_7C15_u64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for case in 0..500 {
            let len = 1 + (next() % 9_000) as usize;
            let mut chunk = Vec::with_capacity(len);
            while chunk.len() < len {
                let run = 1 + (next() % [2, 40, 70, 200, 9_000][case % 5]) as usize;
                let (batch, row) = ((next() % 16) as u32, (next() % 4_096) as u32);
                chunk.extend((0..run.min(len - chunk.len())).map(|k| (batch, row + k as u32)));
            }
            let max_runs = chunk.len() / MIN_AVG_RUN_ROWS;
            let exact = max_runs > 0 && contiguous_runs(&chunk).count() <= max_runs;
            assert_eq!(has_long_runs(&chunk), exact, "case {case}");
        }
    }
}
