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

use crate::comet_partitioning::{hash_partition_ids, positional_runs};
use crate::metrics::ShufflePartitionerMetrics;
use crate::partitioners::partitioned_batch_iterator::{
    BufferedRun, PartitionIndices, PartitionedBatchesProducer,
};
use crate::partitioners::ShufflePartitioner;
use crate::writers::PartitionWriter;
use crate::{CometPartitioning, RoundRobinStrategy};
use arrow::array::{make_array, Array, ArrayData, AsArray, MutableArrayData, RecordBatch};
use arrow::buffer::OffsetBuffer;
use arrow::datatypes::{ArrowNativeType, DataType};
use arrow_data::transform::Capacities;
use datafusion::common::utils::proxy::VecAllocExt;
use datafusion::common::{DataFusionError, HashSet};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion_comet_common::tracing::{with_trace, with_trace_async};
use datafusion_comet_spark_expr::murmur3::create_murmur3_hashes;
use itertools::Itertools;
use std::fmt;
use std::fmt::{Debug, Formatter};
use std::sync::Arc;
use tokio::time::Instant;

/// Reusable scratch buffers for computing row-to-partition assignments.
#[derive(Default)]
struct ScratchSpace {
    /// Hashes for each row in the current batch.
    hashes_buf: Vec<u32>,
    /// Partition ids for each row in the current batch.
    partition_ids: Vec<u32>,
    /// The row indices of the rows in each partition. This array is conceptually divided into
    /// partitions, where each partition contains the row indices of the rows in that partition.
    /// The length of this array is the same as the number of rows in the batch.
    partition_row_indices: Vec<u32>,
    /// The start indices of partitions in partition_row_indices. partition_starts[K] and
    /// partition_starts[K + 1] are the start and end indices of partition K in partition_row_indices.
    /// The length of this array is 1 + the number of partitions.
    partition_starts: Vec<u32>,
}

impl ScratchSpace {
    fn map_partition_ids_to_starts_and_indices(
        &mut self,
        num_output_partitions: usize,
        num_rows: usize,
    ) {
        let partition_ids = &mut self.partition_ids[..num_rows];

        // count each partition size, while leaving the last extra element as 0
        let partition_counters = &mut self.partition_starts;
        partition_counters.resize(num_output_partitions + 1, 0);
        partition_counters.fill(0);
        partition_ids
            .iter()
            .for_each(|partition_id| partition_counters[*partition_id as usize] += 1);

        // accumulate partition counters into partition ends
        // e.g. partition counter: [1, 3, 2, 1, 0] => [1, 4, 6, 7, 7]
        let partition_ends = partition_counters;
        let mut accum = 0;
        partition_ends.iter_mut().for_each(|v| {
            *v += accum;
            accum = *v;
        });

        // calculate partition row indices and partition starts
        // e.g. partition ids: [3, 1, 1, 1, 2, 2, 0] will produce the following partition_row_indices
        // and partition_starts arrays:
        //
        //  partition_row_indices: [6, 1, 2, 3, 4, 5, 0]
        //  partition_starts: [0, 1, 4, 6, 7]
        //
        // partition_starts conceptually splits partition_row_indices into smaller slices.
        // Each slice partition_row_indices[partition_starts[K]..partition_starts[K + 1]] contains the
        // row indices of the input batch that are partitioned into partition K. For example,
        // first partition 0 has one row index [6], partition 1 has row indices [1, 2, 3], etc.
        let partition_row_indices = &mut self.partition_row_indices;
        partition_row_indices.resize(num_rows, 0);
        for (index, partition_id) in partition_ids.iter().enumerate().rev() {
            partition_ends[*partition_id as usize] -= 1;
            let end = partition_ends[*partition_id as usize];
            partition_row_indices[end as usize] = index as u32;
        }

        // after calculating, partition ends become partition starts
    }
}

/// A partitioner that uses a hash function to partition data into multiple partitions
pub(crate) struct MultiPartitionShuffleRepartitioner<T: PartitionWriter> {
    buffered_batches: Vec<RecordBatch>,
    partition_indices: PartitionIndices,
    partition_writer: T,
    /// Partitioning scheme to use
    partitioning: CometPartitioning,
    metrics: ShufflePartitionerMetrics,
    /// Reused scratch space for computing partition indices
    scratch: ScratchSpace,
    /// The configured batch size
    batch_size: usize,
    /// Reservation for repartitioning
    reservation: MemoryReservation,
    /// Spill once the reservation reaches this many bytes, independently of whether the memory
    /// pool still has capacity. `None` disables the limit, leaving pool pressure as the only
    /// spill trigger.
    max_buffer_bytes: Option<usize>,
    tracing_enabled: bool,
    /// Start addresses (as `usize`, since raw pointers are not `Send`) of the backing buffers
    /// currently pinned by `buffered_batches`, so the spill reservation charges each distinct
    /// allocation once rather than once per slice that references it. Cleared whenever the
    /// buffered batches drain (spill / shuffle_write). See `count_new_buffers`.
    pinned_buffers: HashSet<usize>,
    /// Only these pins may be undone when replacing the incoming batch with a copy.
    new_pins: Vec<usize>,
    /// Rows this task has placed so far, which is the ordinal positional round robin keys on.
    /// A `u64` because it counts a whole task's input, not one batch.
    row_seq: u64,
}

/// Sum of the capacities of the backing buffers reachable from `batch` whose start address is
/// not already in `seen` (recursing through child data: dictionary values, list children, and so
/// on). `seen` is kept across every buffered batch, so this returns the bytes a batch newly
/// pins, which is the memory the shuffle writer holds resident by buffering it.
///
/// Cheaper measures do not match resident memory for the batches this writer sees. A partial
/// `HashAggregate` emits one group-values buffer sliced into batch_size chunks, and every
/// buffered chunk shares that one allocation:
///
///   * `RecordBatch::get_array_memory_size()` charges a buffer's capacity once per array that
///     references it, counting the shared allocation once per chunk and overstating memory by the
///     chunk count. Reserving against that figure trips the memory limit on nearly every batch
///     and spills spuriously.
///   * the sum of `ArrayData::get_slice_memory_size()` charges only the live rows of each slice,
///     but holding a slice pins its whole backing allocation. The group-values `Vec` rounds
///     capacity up to the next power of two, so that figure undercounts resident memory and lets
///     the writer hold well past its limit before spilling.
///
/// Counting each distinct allocation once, keyed by start address, is the measure that tracks
/// resident memory regardless of how arrays share or slice their buffers.
fn count_new_buffers(
    batch: &RecordBatch,
    seen: &mut HashSet<usize>,
    added: &mut Vec<usize>,
) -> usize {
    fn visit(
        data: &ArrayData,
        seen: &mut HashSet<usize>,
        added: &mut Vec<usize>,
        total: &mut usize,
    ) {
        for buffer in data.buffers() {
            let address = buffer.data_ptr().as_ptr() as usize;
            if seen.insert(address) {
                added.push(address);
                *total += buffer.capacity();
            }
        }
        if let Some(nulls) = data.nulls() {
            let inner = nulls.inner().inner();
            let address = inner.data_ptr().as_ptr() as usize;
            if seen.insert(address) {
                added.push(address);
                *total += inner.capacity();
            }
        }
        for child in data.child_data() {
            visit(child, seen, added, total);
        }
    }
    added.clear();
    let mut total = 0;
    for column in batch.columns() {
        visit(&column.to_data(), seen, added, &mut total);
    }
    total
}

// Compaction can bring several large slices into one flush, including the input
// whose reservation failed. Both Arrow offsets and local IPC blocks have a
// signed 32-bit limit. Leave headroom for framing and codec expansion.
fn output_batch_size(batches: &[RecordBatch], rows: usize) -> usize {
    const TARGET: usize = 1 << 30;
    if batches.len() < 2 {
        return rows;
    }

    fn payload<T: ArrowNativeType>(o: &OffsetBuffer<T>, widest: bool) -> usize {
        if widest {
            o.lengths().max().unwrap_or(0)
        } else {
            o[o.len() - 1].as_usize() - o[0].as_usize()
        }
    }

    let columns = batches[0].columns().iter().enumerate().filter(|(_, col)| {
        matches!(
            col.data_type(),
            DataType::Utf8 | DataType::Binary | DataType::LargeUtf8 | DataType::LargeBinary
        )
    });
    let sizes = |i: usize, widest: bool| {
        batches.iter().map(move |b| {
            let col = b.column(i);
            match col.data_type() {
                DataType::Utf8 => payload(col.as_string::<i32>().offsets(), widest),
                DataType::Binary => payload(col.as_binary::<i32>().offsets(), widest),
                DataType::LargeUtf8 => payload(col.as_string::<i64>().offsets(), widest),
                _ => payload(col.as_binary::<i64>().offsets(), widest),
            }
        })
    };
    // Each input row is placed once. Scan individual lengths only if the
    // combined payload could exceed the target.
    if columns
        .clone()
        .flat_map(|(i, _)| sizes(i, false))
        .sum::<usize>()
        <= TARGET
    {
        return rows;
    }
    let row_bound: usize = columns
        .map(|(i, _)| sizes(i, true).max().unwrap_or(0))
        .sum();
    rows.min((TARGET / row_bound).max(1))
}

impl<T: PartitionWriter> MultiPartitionShuffleRepartitioner<T> {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn try_new(
        partition: usize,
        partition_writer: T,
        partitioning: CometPartitioning,
        metrics: ShufflePartitionerMetrics,
        runtime: Arc<RuntimeEnv>,
        batch_size: usize,
        tracing_enabled: bool,
        max_buffer_bytes: Option<usize>,
    ) -> datafusion::common::Result<Self> {
        let num_output_partitions = partitioning.partition_count();
        assert_ne!(
            num_output_partitions, 1,
            "Use SinglePartitionShufflePartitioner for 1 output partition."
        );

        // Positional round robin is the one strategy that never looks at a row's contents. It
        // needs none of the row-level scratch (~64 KB a task), and it records contiguous runs
        // rather than individual rows.
        let places_rows_individually = !matches!(
            partitioning,
            CometPartitioning::RoundRobin(_, RoundRobinStrategy::RowGroups { .. })
        );

        // Vectors in the scratch space will be filled with valid values before being used, this
        // initialization code is simply initializing the vectors to the desired size.
        // The initial values are not used.
        let scratch = ScratchSpace {
            hashes_buf: match &partitioning {
                // Allocate hashes_buf for hash and hash-all-columns round robin partitioning.
                // Positional round robin does no per-row hashing.
                CometPartitioning::Hash(_, _)
                | CometPartitioning::RoundRobin(_, RoundRobinStrategy::HashAll { .. }) => {
                    vec![0; batch_size]
                }
                _ => vec![],
            },
            partition_ids: if places_rows_individually {
                vec![0; batch_size]
            } else {
                vec![]
            },
            partition_row_indices: if places_rows_individually {
                vec![0; batch_size]
            } else {
                vec![]
            },
            partition_starts: if places_rows_individually {
                vec![0; num_output_partitions + 1]
            } else {
                vec![]
            },
        };

        let reservation = MemoryConsumer::new(format!("ShuffleRepartitioner[{partition}]"))
            .with_can_spill(true)
            .register(&runtime.memory_pool);

        Ok(Self {
            buffered_batches: vec![],
            partition_indices: if places_rows_individually {
                PartitionIndices::Rows(vec![vec![]; num_output_partitions])
            } else {
                PartitionIndices::Runs(vec![vec![]; num_output_partitions])
            },
            partition_writer,
            partitioning,
            metrics,
            scratch,
            batch_size,
            reservation,
            max_buffer_bytes,
            tracing_enabled,
            pinned_buffers: HashSet::new(),
            new_pins: Vec::new(),
            row_seq: 0,
        })
    }

    /// Shuffles rows in input batch into corresponding partition buffer.
    /// This function first calculates hashes for rows and then takes rows in same
    /// partition as a record batch which is appended into partition buffer.
    /// This should not be called directly. Use `insert_batch` instead.
    async fn partitioning_batch(&mut self, input: RecordBatch) -> datafusion::common::Result<()> {
        if input.num_rows() == 0 {
            // skip empty batch
            return Ok(());
        }

        if input.num_rows() > self.batch_size {
            return Err(DataFusionError::Internal(
                "Input batch size exceeds configured batch size. Call `insert_batch` instead."
                    .to_string(),
            ));
        }

        // NOTE: in shuffle writer exec, the output_rows metrics represents the
        // number of rows those are written to output data file.
        self.metrics.baseline.record_output(input.num_rows());

        match &self.partitioning {
            CometPartitioning::Hash(exprs, num_output_partitions) => {
                let mut scratch = std::mem::take(&mut self.scratch);
                let (partition_starts, partition_row_indices): (&Vec<u32>, &Vec<u32>) = {
                    let mut timer = self.metrics.repart_time.timer();

                    // Evaluate partition expressions to get rows to apply partitioning scheme.
                    let arrays = exprs
                        .iter()
                        .map(|expr| expr.evaluate(&input)?.into_array(input.num_rows()))
                        .collect::<datafusion::common::Result<Vec<_>>>()?;

                    let num_rows = arrays[0].len();

                    // Use identical seed as Spark hash partitioning.
                    let hashes_buf = &mut scratch.hashes_buf[..num_rows];
                    hashes_buf.fill(42_u32);

                    // Generate partition ids for every row.
                    {
                        // Hash arrays and compute partition ids based on number of partitions.
                        let partition_ids = &mut scratch.partition_ids[..num_rows];
                        let hashes = create_murmur3_hashes(&arrays, hashes_buf)?;
                        hash_partition_ids(hashes, *num_output_partitions, partition_ids);
                    }

                    // We now have partition ids for every input row, map that to partition starts
                    // and partition indices to eventually right these rows to partition buffers.
                    scratch
                        .map_partition_ids_to_starts_and_indices(*num_output_partitions, num_rows);

                    timer.stop();
                    Ok::<(&Vec<u32>, &Vec<u32>), DataFusionError>((
                        &scratch.partition_starts,
                        &scratch.partition_row_indices,
                    ))
                }?;

                self.buffer_partitioned_batch_may_spill(
                    input,
                    partition_row_indices,
                    partition_starts,
                )
                .await?;
                self.scratch = scratch;
            }
            CometPartitioning::RangePartitioning(
                lex_ordering,
                num_output_partitions,
                row_converter,
                bounds,
            ) => {
                let mut scratch = std::mem::take(&mut self.scratch);
                let (partition_starts, partition_row_indices): (&Vec<u32>, &Vec<u32>) = {
                    let mut timer = self.metrics.repart_time.timer();

                    // Evaluate partition expressions for values to apply partitioning scheme on.
                    let arrays = lex_ordering
                        .iter()
                        .map(|expr| expr.expr.evaluate(&input)?.into_array(input.num_rows()))
                        .collect::<datafusion::common::Result<Vec<_>>>()?;

                    let num_rows = arrays[0].len();

                    // Generate partition ids for every row, first by converting the partition
                    // arrays to Rows, and then doing binary search for each Row against the
                    // bounds Rows.
                    {
                        let row_batch = row_converter.convert_columns(arrays.as_slice())?;
                        let partition_ids = &mut scratch.partition_ids[..num_rows];

                        row_batch.iter().enumerate().for_each(|(row_idx, row)| {
                            partition_ids[row_idx] = bounds
                                .as_slice()
                                .partition_point(|bound| bound.row() <= row)
                                as u32
                        });
                    }

                    // We now have partition ids for every input row, map that to partition starts
                    // and partition indices to eventually right these rows to partition buffers.
                    scratch
                        .map_partition_ids_to_starts_and_indices(*num_output_partitions, num_rows);

                    timer.stop();
                    Ok::<(&Vec<u32>, &Vec<u32>), DataFusionError>((
                        &scratch.partition_starts,
                        &scratch.partition_row_indices,
                    ))
                }?;

                self.buffer_partitioned_batch_may_spill(
                    input,
                    partition_row_indices,
                    partition_starts,
                )
                .await?;
                self.scratch = scratch;
            }
            CometPartitioning::RoundRobin(
                num_output_partitions,
                RoundRobinStrategy::RowGroups {
                    start_partition,
                    group_rows,
                    ..
                },
            ) => {
                let (num_partitions, start_partition, group_rows) =
                    (*num_output_partitions, *start_partition, *group_rows);
                self.buffer_positional_batch_may_spill(
                    input,
                    start_partition,
                    group_rows,
                    num_partitions,
                )
                .await?;
            }
            CometPartitioning::RoundRobin(
                num_output_partitions,
                RoundRobinStrategy::HashAll { max_hash_columns },
            ) => {
                let mut scratch = std::mem::take(&mut self.scratch);
                let num_rows = input.num_rows();

                // Comet implements this flavour of "round robin" as hash partitioning on
                // columns: even distribution without semantic grouping, and deterministic
                // for fault tolerance regardless of input order.
                //
                // Note: This produces different partition assignments than Spark's round
                // robin, which sorts by UnsafeRow binary representation before assigning
                // partitions.
                let (partition_starts, partition_row_indices): (&Vec<u32>, &Vec<u32>) = {
                    let mut timer = self.metrics.repart_time.timer();

                    // Collect columns for hashing, respecting max_hash_columns limit
                    // max_hash_columns of 0 means no limit (hash all columns)
                    // Negative values are normalized to 0 in the planner
                    let num_columns_to_hash = if *max_hash_columns == 0 {
                        input.num_columns()
                    } else {
                        (*max_hash_columns).min(input.num_columns())
                    };
                    let columns_to_hash = &input.columns()[..num_columns_to_hash];

                    // Use identical seed as Spark hash partitioning.
                    let hashes_buf = &mut scratch.hashes_buf[..num_rows];
                    hashes_buf.fill(42_u32);

                    // Compute hash for selected columns
                    create_murmur3_hashes(columns_to_hash, hashes_buf)?;

                    // Assign partition IDs based on hash (same as hash partitioning)
                    let partition_ids = &mut scratch.partition_ids[..num_rows];
                    hash_partition_ids(hashes_buf, *num_output_partitions, partition_ids);

                    // We now have partition ids for every input row, map that to partition
                    // starts and partition indices to eventually write these rows to
                    // partition buffers.
                    scratch
                        .map_partition_ids_to_starts_and_indices(*num_output_partitions, num_rows);

                    timer.stop();
                    Ok::<(&Vec<u32>, &Vec<u32>), DataFusionError>((
                        &scratch.partition_starts,
                        &scratch.partition_row_indices,
                    ))
                }?;

                self.buffer_partitioned_batch_may_spill(
                    input,
                    partition_row_indices,
                    partition_starts,
                )
                .await?;
                self.scratch = scratch;
            }
            other => {
                // this should be unreachable as long as the validation logic
                // in the constructor is kept up-to-date
                return Err(DataFusionError::NotImplemented(format!(
                    "Unsupported shuffle partitioning scheme {other:?}"
                )));
            }
        }
        Ok(())
    }

    async fn buffer_partitioned_batch_may_spill(
        &mut self,
        input: RecordBatch,
        partition_row_indices: &[u32],
        partition_starts: &[u32],
    ) -> datafusion::common::Result<()> {
        let buffered_partition_idx = self.buffered_batches.len() as u32;
        let mut mem_growth = 0;

        let PartitionIndices::Rows(partition_indices) = &mut self.partition_indices else {
            return Err(DataFusionError::Internal(
                "row-level placement against a run-indexed repartitioner".to_string(),
            ));
        };

        // partition_starts conceptually slices partition_row_indices into smaller slices,
        // each slice contains the indices of rows in input that will go into the corresponding
        // partition. The following loop iterates over the slices and put the row indices into
        // the indices array of the corresponding partition.
        for (partition_id, (&start, &end)) in partition_starts
            .iter()
            .tuple_windows()
            .enumerate()
            .filter(|(_, (start, end))| start < end)
        {
            let row_indices = &partition_row_indices[start as usize..end as usize];

            // Put row indices for the current partition into the indices array of that partition.
            // This indices array will be used for calling interleave_record_batch to produce
            // shuffled batches.
            let indices = &mut partition_indices[partition_id];
            let before_size = indices.allocated_size();
            indices.reserve(row_indices.len());
            for row_idx in row_indices {
                indices.push((buffered_partition_idx, *row_idx));
            }
            let after_size = indices.allocated_size();
            mem_growth += after_size.saturating_sub(before_size);
        }

        self.buffer_input(input, mem_growth)
    }

    /// Buffers `input` as the runs positional round robin splits it into, then advances the row
    /// ordinal past it. See `RoundRobinStrategy::RowGroups`.
    async fn buffer_positional_batch_may_spill(
        &mut self,
        input: RecordBatch,
        start_partition: usize,
        group_rows: usize,
        num_partitions: usize,
    ) -> datafusion::common::Result<()> {
        let num_rows = input.num_rows();
        let buffered_partition_idx = self.buffered_batches.len() as u32;
        let mut mem_growth = 0;

        let PartitionIndices::Runs(partition_runs) = &mut self.partition_indices else {
            return Err(DataFusionError::Internal(
                "positional placement against a row-indexed repartitioner".to_string(),
            ));
        };
        {
            let mut timer = self.metrics.repart_time.timer();
            for (partition, rows) in positional_runs(
                self.row_seq,
                num_rows,
                start_partition,
                group_rows,
                num_partitions,
            ) {
                let runs = &mut partition_runs[partition];
                let before_size = runs.allocated_size();
                runs.push(BufferedRun {
                    batch: buffered_partition_idx,
                    start: rows.start,
                    len: rows.end - rows.start,
                });
                mem_growth += runs.allocated_size().saturating_sub(before_size);
            }
            timer.stop();
        }
        // Count rows, not batches: a group this batch leaves part-way through is finished by the
        // next one, so placement does not depend on where the reader put the batch boundary.
        self.row_seq += num_rows as u64;

        self.buffer_input(input, mem_growth)
    }

    fn buffer_input(
        &mut self,
        mut input: RecordBatch,
        index_bytes: usize,
    ) -> datafusion::common::Result<()> {
        let mut bytes = count_new_buffers(&input, &mut self.pinned_buffers, &mut self.new_pins);
        let mut unreserved = 0;
        if self.reservation.try_grow(bytes + index_bytes).is_err() {
            // A small slice can pin a parent too large to admit even in an empty writer.
            // Spilling each such slice separately keeps recharging the same parent.
            if let Some((copy, grant)) = self.compact_slice(&input, bytes, index_bytes) {
                for address in self.new_pins.drain(..) {
                    self.pinned_buffers.remove(&address);
                }
                input = copy;
                bytes = count_new_buffers(&input, &mut self.pinned_buffers, &mut self.new_pins);
                let actual = bytes + index_bytes;
                if actual <= grant {
                    self.reservation.shrink(grant - actual);
                } else {
                    unreserved = actual - grant;
                }
            } else {
                unreserved = bytes + index_bytes;
            }
        }
        self.new_pins.clear();
        self.metrics.data_size.add(bytes);
        self.buffered_batches.push(input);
        if unreserved != 0
            || self
                .max_buffer_bytes
                .is_some_and(|limit| self.reservation.size() >= limit)
        {
            self.spill(unreserved)?;
        }
        Ok(())
    }

    fn compact_slice(
        &self,
        input: &RecordBatch,
        pinned: usize,
        index_bytes: usize,
    ) -> Option<(RecordBatch, usize)> {
        if pinned == 0
            || self
                .max_buffer_bytes
                .is_some_and(|limit| self.used().saturating_add(index_bytes) >= limit)
        {
            return None;
        }
        let mut bound = 0usize;
        let mut columns = Vec::with_capacity(input.num_columns());
        for col in input.columns() {
            let data = col.to_data();
            let n = data.len();
            let offset_width = match data.data_type() {
                DataType::Utf8 | DataType::Binary => 4,
                DataType::LargeUtf8 | DataType::LargeBinary => 8,
                DataType::Boolean => 0,
                t if t.is_primitive() => 0,
                // Views, dictionaries and nested arrays can retain shared child allocations.
                _ => return None,
            };
            let logical = data.get_slice_memory_size().ok()?;
            let capacity = if offset_width == 0 {
                Capacities::Array(n)
            } else {
                // Supply the exact payload capacity to avoid growing the copy mid-flight.
                let offsets = n.checked_add(1)?.checked_mul(offset_width)?;
                let validity = if data.nulls().is_some() {
                    n.div_ceil(8)
                } else {
                    0
                };
                // Arrow reserves n + 1 offsets after writing the initial zero.
                Capacities::Binary(
                    n.checked_add(1)?,
                    Some(logical.checked_sub(offsets)?.checked_sub(validity)?),
                )
            };
            // At most two value buffers plus validity, each rounded to 64 bytes.
            bound = bound
                .checked_add(logical)?
                .checked_add(offset_width + 3 * 64)?;
            if bound > pinned / 2 {
                return None;
            }
            columns.push((data, capacity));
        }
        let grant = bound.checked_add(index_bytes)?;
        self.reservation.try_grow(grant).ok()?;
        let copy = (|| {
            let mut arrays = Vec::with_capacity(columns.len());
            for (data, capacity) in columns {
                let mut out = MutableArrayData::with_capacities(vec![&data], false, capacity);
                out.try_extend(0, 0, data.len()).ok()?;
                arrays.push(make_array(out.freeze()));
            }
            RecordBatch::try_new(input.schema(), arrays).ok()
        })();
        if copy.is_none() {
            self.reservation.shrink(grant);
        }
        Some((copy?, grant))
    }

    fn used(&self) -> usize {
        self.reservation.size()
    }

    fn spilled_bytes(&self) -> usize {
        self.metrics.spilled_bytes.value()
    }

    fn spill_count(&self) -> usize {
        self.metrics.spill_count.value()
    }

    fn data_size(&self) -> usize {
        self.metrics.data_size.value()
    }

    /// This function transfers the ownership of the buffered batches and partition indices from the
    /// ShuffleRepartitioner to a new PartitionedBatches struct. The returned PartitionedBatches struct
    /// can be used to produce shuffled batches.
    fn partitioned_batches(&mut self) -> PartitionedBatchesProducer {
        let buffered_batches = std::mem::take(&mut self.buffered_batches);
        let empty = self.partition_indices.empty_like();
        let indices = std::mem::replace(&mut self.partition_indices, empty);
        let batch_size = output_batch_size(&buffered_batches, self.batch_size);
        PartitionedBatchesProducer::new(buffered_batches, indices, batch_size)
    }

    pub(crate) fn spill(&mut self, unreserved_bytes: usize) -> datafusion::common::Result<()> {
        log::info!(
            "ShuffleRepartitioner spilling {} bytes to its partition writer ({} previous spills)",
            self.used(),
            self.spill_count()
        );

        // we could always get a chance to free some memory as long as we are holding some
        if self.buffered_batches.is_empty() {
            return Ok(());
        }

        with_trace("shuffle_spill", self.tracing_enabled, || {
            let num_output_partitions = self.partition_indices.num_partitions();
            let write_result = {
                let partitioned_batches = self.partitioned_batches();
                // Build the batch-ref slice once and share it across all partitions.
                let batch_refs = partitioned_batches.batch_refs();
                (0..num_output_partitions).try_for_each(|partition_id| {
                    self.partition_writer.write(
                        partition_id,
                        &mut partitioned_batches.produce(
                            &batch_refs,
                            partition_id,
                            &self.metrics.interleave_time,
                        ),
                        &self.metrics,
                    )
                })
            };
            self.partition_writer.write_burst_complete();

            // Count the input capacity released from buffering by this spill, including a
            // rejected reservation. Shared allocations are charged once within a spill, but
            // contribute again if buffered for a later spill, regardless of input batching.
            // Also release and count all buffered inputs when the writer fails partway through.
            let memory_spilled_bytes = self.reservation.free().saturating_add(unreserved_bytes);
            self.metrics.memory_spilled_bytes.add(memory_spilled_bytes);
            self.pinned_buffers.clear();
            self.metrics.spill_count.add(1);
            write_result
        })
    }

    #[cfg(test)]
    pub(crate) fn partition_writer(&self) -> &T {
        &self.partition_writer
    }
}

#[async_trait::async_trait]
impl<T: PartitionWriter> ShufflePartitioner for MultiPartitionShuffleRepartitioner<T> {
    /// Shuffles rows in input batch into corresponding partition buffer.
    /// This function will slice input batch according to configured batch size and then
    /// shuffle rows into corresponding partition buffer.
    async fn insert_batch(&mut self, batch: RecordBatch) -> datafusion::common::Result<()> {
        with_trace_async("shuffle_insert_batch", self.tracing_enabled, || async {
            let start_time = Instant::now();
            let mut start = 0;
            while start < batch.num_rows() {
                let end = (start + self.batch_size).min(batch.num_rows());
                let batch = batch.slice(start, end - start);
                self.partitioning_batch(batch).await?;
                start = end;
            }
            self.metrics.input_batches.add(1);
            self.metrics
                .baseline
                .elapsed_compute()
                .add_duration(start_time.elapsed());
            Ok(())
        })
        .await
    }

    /// Writes buffered shuffled record batches into Arrow IPC bytes.
    fn shuffle_write(&mut self) -> datafusion::common::Result<()> {
        with_trace("shuffle_write", self.tracing_enabled, || {
            let start_time = Instant::now();

            let partitioned_batches = self.partitioned_batches();
            self.pinned_buffers.clear();
            let num_output_partitions = self.partition_indices.num_partitions();

            // Build the batch-ref slice once and share it across all partitions.
            let batch_refs = partitioned_batches.batch_refs();
            #[allow(clippy::needless_range_loop)]
            for i in 0..num_output_partitions {
                self.partition_writer.finish_partition(
                    i,
                    &mut partitioned_batches.produce(&batch_refs, i, &self.metrics.interleave_time),
                    &self.metrics,
                )?;
            }

            self.partition_writer.finish_all(&self.metrics)?;

            self.metrics
                .baseline
                .elapsed_compute()
                .add_duration(start_time.elapsed());
            Ok(())
        })
    }
}

impl<T: PartitionWriter> Debug for MultiPartitionShuffleRepartitioner<T> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("ShuffleRepartitioner")
            .field("memory_used", &self.used())
            .field("spilled_bytes", &self.spilled_bytes())
            .field("spilled_count", &self.spill_count())
            .field("data_size", &self.data_size())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{ArrayRef, Int64Array};
    use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;

    #[derive(Default)]
    struct FailingPartitionWriter {
        fail: bool,
        consume_before_failure: bool,
        write_calls: usize,
    }

    impl PartitionWriter for FailingPartitionWriter {
        fn write<I>(
            &mut self,
            _pid: usize,
            iter: &mut I,
            _metrics: &ShufflePartitionerMetrics,
        ) -> datafusion::common::Result<()>
        where
            I: Iterator<Item = datafusion::common::Result<RecordBatch>>,
        {
            self.write_calls += 1;
            if self.fail {
                if self.consume_before_failure {
                    iter.next().transpose()?;
                }
                return Err(DataFusionError::Execution(
                    "injected write failure".to_string(),
                ));
            }
            iter.try_for_each(|batch| batch.map(|_| ()))
        }

        fn finish_partition<I>(
            &mut self,
            pid: usize,
            iter: &mut I,
            metrics: &ShufflePartitionerMetrics,
        ) -> datafusion::common::Result<()>
        where
            I: Iterator<Item = datafusion::common::Result<RecordBatch>>,
        {
            self.write(pid, iter, metrics)
        }

        fn finish_all(
            &mut self,
            _metrics: &ShufflePartitionerMetrics,
        ) -> datafusion::common::Result<()> {
            Ok(())
        }
    }

    async fn check_spill_metrics_count_input_buffers(batch: RecordBatch, input_bytes: usize) {
        // Row-indexed and run-indexed placement charge the reservation through the same
        // accounting, so hold both to it.
        for partitioning in [
            CometPartitioning::RoundRobin(
                2,
                RoundRobinStrategy::HashAll {
                    max_hash_columns: 1,
                },
            ),
            CometPartitioning::RoundRobin(
                2,
                RoundRobinStrategy::RowGroups {
                    start_partition: 0,
                    group_rows: 16,
                    max_hash_columns: 0,
                },
            ),
        ] {
            let runtime = Arc::new(RuntimeEnv::default());
            let metrics_set = ExecutionPlanMetricsSet::new();
            let mut repartitioner = MultiPartitionShuffleRepartitioner::try_new(
                0,
                FailingPartitionWriter::default(),
                partitioning,
                ShufflePartitionerMetrics::new(&metrics_set, 0),
                Arc::clone(&runtime),
                64,
                false,
                None,
            )
            .unwrap();
            repartitioner.insert_batch(batch.clone()).await.unwrap();
            let index_bytes = repartitioner.partition_indices.allocated_size();
            let reserved_bytes = repartitioner.reservation.size();
            assert_eq!(repartitioner.spill_count(), 0);
            assert_eq!(reserved_bytes, input_bytes + index_bytes);

            repartitioner.spill(0).unwrap();

            assert_eq!(
                repartitioner.metrics.memory_spilled_bytes.value(),
                reserved_bytes
            );
            assert_eq!(runtime.memory_pool.reserved(), 0);
        }
    }

    #[tokio::test]
    async fn spill_metrics_count_input_allocation_capacity() {
        // Only 8 KiB of rows are populated, but the input pins the full 1 MiB allocation.
        let mut values = Vec::with_capacity(1024 * 1024 / std::mem::size_of::<i64>());
        values.extend(0..1024i64);
        let values = Int64Array::from(values);
        let input_bytes = values.get_buffer_memory_size();
        assert_eq!(input_bytes, 1024 * 1024);
        let batch = RecordBatch::try_from_iter([("a", Arc::new(values) as ArrayRef)]).unwrap();
        check_spill_metrics_count_input_buffers(batch, input_bytes).await;
    }

    #[tokio::test]
    async fn spill_metrics_count_aliased_input_columns_once() {
        let values: ArrayRef = Arc::new(Int64Array::from_iter_values(0..1024));
        let input_bytes = values.get_buffer_memory_size();
        let batch =
            RecordBatch::try_from_iter([("a", Arc::clone(&values)), ("b", values)]).unwrap();
        check_spill_metrics_count_input_buffers(batch, input_bytes).await;
    }

    #[tokio::test]
    async fn spill_metrics_count_shared_view_payload_once() {
        use arrow::array::StringViewArray;

        // Interleaved output batches retain the same out-of-line input payload buffers.
        let values = StringViewArray::from_iter_values(
            (0..1024).map(|i| format!("shared string view payload {i}")),
        );
        // Partition on integers, since the native hasher does not support string views.
        let keys = Int64Array::from_iter_values(0..1024);
        let input_bytes = keys.get_buffer_memory_size() + values.get_buffer_memory_size();
        let batch = RecordBatch::try_from_iter([
            ("key", Arc::new(keys) as ArrayRef),
            ("a", Arc::new(values) as ArrayRef),
        ])
        .unwrap();
        check_spill_metrics_count_input_buffers(batch, input_bytes).await;
    }

    #[tokio::test]
    async fn spill_metrics_count_shared_dictionary_values_once() {
        use arrow::array::{DictionaryArray, Int32Array, StringArray};
        use arrow::datatypes::Int32Type;

        let values = DictionaryArray::<Int32Type>::try_new(
            Int32Array::from_iter_values((0..1024).map(|i| i % 2)),
            Arc::new(StringArray::from(vec![
                "first shared dictionary value",
                "second shared dictionary value",
            ])),
        )
        .unwrap();
        let input_bytes = values.get_buffer_memory_size();
        let batch = RecordBatch::try_from_iter([("a", Arc::new(values) as ArrayRef)]).unwrap();
        check_spill_metrics_count_input_buffers(batch, input_bytes).await;
    }

    #[tokio::test]
    async fn spill_write_error_releases_buffered_memory() {
        check_spill_write_error_releases_buffered_memory(false).await;
        check_spill_write_error_releases_buffered_memory(true).await;
    }

    async fn check_spill_write_error_releases_buffered_memory(consume_before_failure: bool) {
        let batch = RecordBatch::try_from_iter([(
            "a",
            Arc::new(Int64Array::from(vec![0, 1, 2, 3])) as ArrayRef,
        )])
        .unwrap();
        let backing_buffer = batch.column(0).to_data().buffers()[0].clone();
        let buffer_bytes = backing_buffer.capacity();
        let input_owners = backing_buffer.strong_count();
        let runtime = Arc::new(RuntimeEnv::default());
        let metrics_set = ExecutionPlanMetricsSet::new();
        let mut repartitioner = MultiPartitionShuffleRepartitioner::try_new(
            0,
            FailingPartitionWriter::default(),
            CometPartitioning::RoundRobin(2, RoundRobinStrategy::default()),
            ShufflePartitionerMetrics::new(&metrics_set, 0),
            Arc::clone(&runtime),
            2,
            false,
            Some(1),
        )
        .unwrap();

        repartitioner
            .buffer_partitioned_batch_may_spill(batch.slice(0, 2), &[0, 1], &[0, 1, 2])
            .await
            .unwrap();
        assert_eq!(repartitioner.reservation.size(), 0);
        assert_eq!(runtime.memory_pool.reserved(), 0);
        assert!(repartitioner.pinned_buffers.is_empty());
        assert!(repartitioner.buffered_batches.is_empty());
        assert_eq!(repartitioner.partition_indices.entry_count(), 0);
        assert_eq!(repartitioner.partition_writer.write_calls, 2);
        assert_eq!(backing_buffer.strong_count(), input_owners);
        let successful_spill_bytes = repartitioner.metrics.memory_spilled_bytes.value();
        assert_eq!(repartitioner.spill_count(), 1);
        assert!(successful_spill_bytes > buffer_bytes);
        assert_eq!(repartitioner.spilled_bytes(), 0);
        assert_eq!(repartitioner.data_size(), buffer_bytes);

        repartitioner.max_buffer_bytes = None;
        repartitioner
            .buffer_partitioned_batch_may_spill(batch.slice(2, 2), &[0, 1], &[0, 1, 2])
            .await
            .unwrap();
        let reservation_before_failure = repartitioner.reservation.size();
        let index_bytes_before_failure = repartitioner.partition_indices.allocated_size();
        let metrics_before_failure = (
            repartitioner.spill_count(),
            repartitioner.metrics.memory_spilled_bytes.value(),
            repartitioner.spilled_bytes(),
            repartitioner.data_size(),
        );
        assert_eq!(
            reservation_before_failure,
            buffer_bytes + index_bytes_before_failure
        );
        assert_eq!(runtime.memory_pool.reserved(), reservation_before_failure);
        assert_eq!(repartitioner.pinned_buffers.len(), 1);
        assert_eq!(repartitioner.buffered_batches.len(), 1);
        assert_eq!(repartitioner.partition_indices.entry_count(), 2);
        assert_eq!(repartitioner.partition_writer.write_calls, 2);
        assert_eq!(
            metrics_before_failure,
            (1, successful_spill_bytes, 0, buffer_bytes * 2)
        );

        repartitioner.partition_writer.fail = true;
        repartitioner.partition_writer.consume_before_failure = consume_before_failure;
        let error = repartitioner.spill(0).unwrap_err();
        assert!(matches!(
            error,
            DataFusionError::Execution(message) if message == "injected write failure"
        ));
        assert_eq!(repartitioner.reservation.size(), 0);
        assert_eq!(runtime.memory_pool.reserved(), 0);
        assert!(repartitioner.pinned_buffers.is_empty());
        assert!(repartitioner.buffered_batches.is_empty());
        assert_eq!(repartitioner.partition_indices.entry_count(), 0);
        assert_eq!(repartitioner.partition_writer.write_calls, 3);
        assert_eq!(backing_buffer.strong_count(), input_owners);
        assert_eq!(
            (
                repartitioner.spill_count(),
                repartitioner.metrics.memory_spilled_bytes.value(),
                repartitioner.spilled_bytes(),
                repartitioner.data_size(),
            ),
            (
                metrics_before_failure.0 + 1,
                metrics_before_failure.1 + reservation_before_failure,
                metrics_before_failure.2,
                metrics_before_failure.3,
            )
        );
    }

    #[tokio::test]
    async fn pressure_compacts_shared_slices_without_reusing_discarded_pins() {
        use arrow::array::StringArray;
        use datafusion::execution::runtime_env::RuntimeEnvBuilder;

        let parent = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int64Array::from_iter_values(0..32768)) as ArrayRef,
            ),
            (
                "s",
                Arc::new(StringArray::from_iter(
                    (0..32768).map(|i| (i % 3 != 0).then(|| &"variable"[..i % 9])),
                )) as ArrayRef,
            ),
        ])
        .unwrap();
        let input = parent.slice(31, 128);
        for strategy in [
            RoundRobinStrategy::HashAll {
                max_hash_columns: 1,
            },
            RoundRobinStrategy::RowGroups {
                start_partition: 0,
                group_rows: 16,
                max_hash_columns: 0,
            },
        ] {
            let runtime = Arc::new(
                RuntimeEnvBuilder::new()
                    .with_memory_limit(16 * 1024, 1.0)
                    .build()
                    .unwrap(),
            );
            let mut writer = MultiPartitionShuffleRepartitioner::try_new(
                0,
                FailingPartitionWriter::default(),
                CometPartitioning::RoundRobin(2, strategy),
                ShufflePartitionerMetrics::new(&ExecutionPlanMetricsSet::new(), 0),
                Arc::clone(&runtime),
                64,
                false,
                None,
            )
            .unwrap();
            writer.insert_batch(input.clone()).await.unwrap();
            assert_eq!(writer.spill_count(), 0);
            assert_eq!(
                writer.buffered_batches,
                vec![input.slice(0, 64), input.slice(64, 64)]
            );
            let copied: usize = writer
                .buffered_batches
                .iter()
                .flat_map(|b| b.columns())
                .map(|c| c.get_buffer_memory_size())
                .sum();
            assert_eq!(
                writer.reservation.size(),
                copied + writer.partition_indices.allocated_size()
            );
            assert!(copied < 16 * 1024);
            writer.spill(0).unwrap();
            assert_eq!(runtime.memory_pool.reserved(), 0);
            assert!(writer.pinned_buffers.is_empty());
        }
    }

    #[tokio::test]
    async fn compact_aligned_offsets_unless_indices_already_force_a_spill() {
        use arrow::array::{LargeBinaryArray, StringArray};
        use datafusion::execution::runtime_env::RuntimeEnvBuilder;

        let parent = RecordBatch::try_from_iter([
            (
                "s",
                Arc::new(StringArray::from(vec!["x"; 32768])) as ArrayRef,
            ),
            (
                "b",
                Arc::new(LargeBinaryArray::from_iter(
                    (0..32768).map(|i| (i % 3 != 0).then_some(&b"y"[..])),
                )) as ArrayRef,
            ),
        ])
        .unwrap();
        let input = parent.slice(17, 8191);
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_limit(192 * 1024, 1.0)
            .build()
            .unwrap();
        let mut writer = MultiPartitionShuffleRepartitioner::try_new(
            0,
            FailingPartitionWriter::default(),
            CometPartitioning::RoundRobin(
                2,
                RoundRobinStrategy::HashAll {
                    max_hash_columns: 1,
                },
            ),
            ShufflePartitionerMetrics::new(&ExecutionPlanMetricsSet::new(), 0),
            Arc::new(runtime),
            8192,
            false,
            None,
        )
        .unwrap();
        writer.insert_batch(input.clone()).await.unwrap();
        assert_eq!(writer.spill_count(), 0);
        assert_eq!(writer.buffered_batches, vec![input.clone()]);
        let indices = writer.partition_indices.allocated_size();
        let pinned = input
            .columns()
            .iter()
            .map(|c| c.get_buffer_memory_size())
            .sum::<usize>();
        assert!(writer.used() < pinned);
        writer.spill(0).unwrap();

        writer.max_buffer_bytes = Some(indices);
        let before = writer.data_size();
        writer.insert_batch(input).await.unwrap();
        assert_eq!(writer.spill_count(), 2);
        assert_eq!(writer.data_size() - before, pinned);
        assert_eq!(writer.used(), 0);
    }

    #[test]
    fn limit_combined_binary_output_by_its_widest_value() {
        use arrow::array::BinaryArray;

        // Shared storage keeps the test small while the selected values exceed 2 GiB.
        let value = vec![42u8; 512 * 1024];
        let parent = BinaryArray::from(vec![value.as_slice(), value.as_slice(), &[]]);
        let batch = RecordBatch::try_from_iter([("b", Arc::new(parent) as ArrayRef)])
            .unwrap()
            .slice(1, 2);
        let batches = vec![batch; 4320];
        assert_eq!(output_batch_size(&batches[..2048], 8192), 8192);
        assert_eq!(output_batch_size(&batches, 8192), 2048);
        assert_eq!(output_batch_size(&batches, 1024), 1024);

        let col = batches[0].column(0);
        let pair = RecordBatch::try_from_iter([("a", col.clone()), ("b", col.clone())]).unwrap();
        assert_eq!(output_batch_size(&vec![pair; 1440], 8192), 1024);
    }

    #[tokio::test]
    async fn rejected_growth_counts_existing_reservation_and_unreserved_input() {
        use datafusion::execution::runtime_env::RuntimeEnvBuilder;

        for share_buffer in [false, true] {
            for (fail, consume_before_failure) in [(false, false), (true, false), (true, true)] {
                let batch = RecordBatch::try_from_iter([(
                    "a",
                    Arc::new(Int64Array::from_iter_values(0..64)) as ArrayRef,
                )])
                .unwrap();
                let next_batch = if share_buffer {
                    batch.clone()
                } else {
                    RecordBatch::try_from_iter([(
                        "a",
                        Arc::new(Int64Array::from_iter_values(64..128)) as ArrayRef,
                    )])
                    .unwrap()
                };
                let runtime = Arc::new(
                    RuntimeEnvBuilder::new()
                        .with_memory_limit(1024, 1.0)
                        .build()
                        .unwrap(),
                );
                let metrics_set = ExecutionPlanMetricsSet::new();
                let mut repartitioner = MultiPartitionShuffleRepartitioner::try_new(
                    0,
                    FailingPartitionWriter::default(),
                    CometPartitioning::RoundRobin(2, RoundRobinStrategy::default()),
                    ShufflePartitionerMetrics::new(&metrics_set, 0),
                    Arc::clone(&runtime),
                    64,
                    false,
                    None,
                )
                .unwrap();
                let row_indices = (0..64).collect::<Vec<_>>();
                repartitioner
                    .buffer_partitioned_batch_may_spill(batch, &row_indices, &[0, 32, 64])
                    .await
                    .unwrap();
                // The first reservation includes 512 bytes of input and 512 bytes of indices.
                assert_eq!(repartitioner.reservation.size(), 1024);
                assert_eq!(repartitioner.spill_count(), 0);

                repartitioner.partition_writer.fail = fail;
                repartitioner.partition_writer.consume_before_failure = consume_before_failure;
                let result = repartitioner
                    .buffer_partitioned_batch_may_spill(next_batch, &row_indices, &[0, 32, 64])
                    .await;
                assert_eq!(result.is_err(), fail);
                // The indices grow by 512 bytes. Only independent input adds another 512.
                assert_eq!(
                    repartitioner.metrics.memory_spilled_bytes.value(),
                    if share_buffer { 1536 } else { 2048 }
                );
                assert_eq!(repartitioner.spill_count(), 1);
                assert_eq!(runtime.memory_pool.reserved(), 0);
            }
        }
    }

    #[tokio::test]
    async fn heterogeneous_spill_metrics_do_not_depend_on_input_batching() {
        use arrow::array::{DictionaryArray, Int32Array, ListArray, StringArray, StringViewArray};
        use arrow::datatypes::{Int32Type, Int64Type};
        use datafusion::physical_expr::expressions::Column;

        let num_rows = 64usize;
        let batch_size = 4usize;
        let strings = (0..num_rows)
            .map(|i| format!("long string view payload {i}"))
            .collect::<Vec<_>>();
        let views = StringViewArray::from_iter(
            strings
                .iter()
                .enumerate()
                .map(|(i, value)| (i % 7 != 0).then_some(value.as_str())),
        );
        let dictionary = DictionaryArray::<Int32Type>::try_new(
            Int32Array::from_iter((0..num_rows).map(|i| (i % 7 != 0).then_some((i % 3) as i32))),
            Arc::new(StringArray::from(vec![
                "first dictionary value",
                "second dictionary value",
                "third dictionary value",
            ])),
        )
        .unwrap();
        let lists = ListArray::from_iter_primitive::<Int64Type, _, _>(
            (0..num_rows)
                .map(|i| (i % 5 != 0).then_some(vec![Some(i as i64), None, Some(i as i64 + 1)])),
        );
        let batch = RecordBatch::try_from_iter([
            (
                "a",
                Arc::new(Int64Array::from_iter_values(0..num_rows as i64)) as ArrayRef,
            ),
            ("view", Arc::new(views) as ArrayRef),
            ("dictionary", Arc::new(dictionary) as ArrayRef),
            ("list", Arc::new(lists) as ArrayRef),
        ])
        .unwrap();

        // Shared child allocations contribute once per spill, independently of whether the
        // caller or insert_batch slices the input. They are not counted per output batch.
        for partitioning in [
            CometPartitioning::Hash(vec![Arc::new(Column::new("a", 0))], 2),
            // One-row groups alternate between the two partitions, so every spill hands each
            // partition two runs to slice out of the batch and concatenate, across every type in
            // the schema.
            CometPartitioning::RoundRobin(
                2,
                RoundRobinStrategy::RowGroups {
                    start_partition: 0,
                    group_rows: 1,
                    max_hash_columns: 0,
                },
            ),
        ] {
            let mut spill_bytes = Vec::new();
            for input_batch_rows in [num_rows, batch_size] {
                let runtime = Arc::new(RuntimeEnv::default());
                let metrics_set = ExecutionPlanMetricsSet::new();
                let mut repartitioner = MultiPartitionShuffleRepartitioner::try_new(
                    0,
                    FailingPartitionWriter::default(),
                    partitioning.clone(),
                    ShufflePartitionerMetrics::new(&metrics_set, 0),
                    Arc::clone(&runtime),
                    batch_size,
                    false,
                    Some(1),
                )
                .unwrap();
                for start in (0..num_rows).step_by(input_batch_rows) {
                    repartitioner
                        .insert_batch(batch.slice(start, input_batch_rows))
                        .await
                        .unwrap();
                }
                assert_eq!(repartitioner.spill_count(), num_rows / batch_size);
                assert_eq!(repartitioner.reservation.size(), 0);
                assert_eq!(runtime.memory_pool.reserved(), 0);
                assert!(repartitioner.pinned_buffers.is_empty());
                assert!(repartitioner.buffered_batches.is_empty());
                assert_eq!(repartitioner.partition_indices.entry_count(), 0);
                spill_bytes.push(repartitioner.metrics.memory_spilled_bytes.value());
            }
            assert!(spill_bytes[0] > 0);
            assert_eq!(spill_bytes[0], spill_bytes[1]);
        }
    }

    /// Collects every batch handed to it, per partition, so a whole write can be compared.
    #[derive(Default)]
    struct CollectingPartitionWriter {
        written: std::collections::BTreeMap<usize, Vec<i64>>,
    }

    impl PartitionWriter for CollectingPartitionWriter {
        fn write<I>(
            &mut self,
            pid: usize,
            iter: &mut I,
            _metrics: &ShufflePartitionerMetrics,
        ) -> datafusion::common::Result<()>
        where
            I: Iterator<Item = datafusion::common::Result<RecordBatch>>,
        {
            for batch in iter {
                let batch = batch?;
                let values = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("int64 test column");
                self.written.entry(pid).or_default().extend(values.values());
            }
            Ok(())
        }

        fn finish_partition<I>(
            &mut self,
            pid: usize,
            iter: &mut I,
            metrics: &ShufflePartitionerMetrics,
        ) -> datafusion::common::Result<()>
        where
            I: Iterator<Item = datafusion::common::Result<RecordBatch>>,
        {
            self.write(pid, iter, metrics)
        }

        fn finish_all(
            &mut self,
            _metrics: &ShufflePartitionerMetrics,
        ) -> datafusion::common::Result<()> {
            Ok(())
        }
    }

    /// A positional repartitioner over a single non-null i64 column.
    fn positional_repartitioner<W: PartitionWriter + Default>(
        num_partitions: usize,
        group_rows: usize,
        start_partition: usize,
        batch_size: usize,
    ) -> MultiPartitionShuffleRepartitioner<W> {
        let runtime = Arc::new(
            datafusion::execution::runtime_env::RuntimeEnvBuilder::new()
                .build()
                .unwrap(),
        );
        MultiPartitionShuffleRepartitioner::try_new(
            0,
            W::default(),
            CometPartitioning::RoundRobin(
                num_partitions,
                RoundRobinStrategy::RowGroups {
                    start_partition,
                    group_rows,
                    max_hash_columns: 0,
                },
            ),
            ShufflePartitionerMetrics::new(&ExecutionPlanMetricsSet::new(), 0),
            runtime,
            batch_size,
            false,
            None,
        )
        .unwrap()
    }

    fn int64_batch(values: std::ops::Range<i64>) -> RecordBatch {
        let schema = Arc::new(arrow::datatypes::Schema::new(vec![
            arrow::datatypes::Field::new("v", arrow::datatypes::DataType::Int64, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![Arc::new(Int64Array::from_iter_values(values)) as ArrayRef],
        )
        .unwrap()
    }

    /// Runs `total_rows` sequential i64 values through a positional repartitioner, framed into
    /// batches of the given sizes, and returns the values each output partition received.
    async fn positional_placement(
        framing: &[usize],
        num_partitions: usize,
        group_rows: usize,
        start_partition: usize,
        batch_size: usize,
    ) -> std::collections::BTreeMap<usize, Vec<i64>> {
        let mut repartitioner = positional_repartitioner::<CollectingPartitionWriter>(
            num_partitions,
            group_rows,
            start_partition,
            batch_size,
        );
        let mut next = 0i64;
        for rows in framing {
            let batch = int64_batch(next..next + *rows as i64);
            next += *rows as i64;
            repartitioner.insert_batch(batch).await.unwrap();
        }
        repartitioner.shuffle_write().unwrap();
        repartitioner.partition_writer().written.clone()
    }

    /// The property the whole strategy rests on: the same rows, framed differently, produce the
    /// same partitioning. A retried map task whose upstream reframes (a spilling operator under
    /// different memory pressure, say) still writes what the attempt it replaces wrote.
    #[tokio::test]
    async fn positional_placement_survives_reframing() {
        let baseline = positional_placement(&[1000], 8, 64, 0, 256).await;

        for framing in [
            vec![1000],
            vec![1; 1000],
            vec![256, 256, 256, 232],
            vec![7; 142].into_iter().chain([6]).collect::<Vec<_>>(),
            vec![500, 500],
        ] {
            assert_eq!(framing.iter().sum::<usize>(), 1000, "bad framing fixture");
            assert_eq!(
                positional_placement(&framing, 8, 64, 0, 256).await,
                baseline,
                "framing {framing:?} placed rows differently"
            );
        }
    }

    /// Every input row is written exactly once, and each partition gets its rows in input order.
    #[tokio::test]
    async fn positional_placement_is_a_partition_of_the_input() {
        let written = positional_placement(&[300, 17, 683], 8, 64, 3, 256).await;

        let mut all: Vec<i64> = written.values().flatten().copied().collect();
        all.sort_unstable();
        assert_eq!(all, (0..1000).collect::<Vec<i64>>());
        for (pid, values) in &written {
            assert!(
                values.windows(2).all(|w| w[0] < w[1]),
                "partition {pid} received rows out of input order"
            );
        }
    }

    /// A task's groups walk *consecutive* partitions from its start, wrapping at the partition
    /// count, which is what makes the stage-wide spread a function of how the starts are chosen
    /// rather than of the data. The JVM chooses them
    /// (`CometShuffleExchangeExec.positionalStartPartition`); this pins why it has to scramble
    /// them, since adjacent starts overlap and leave the tail of the partition space empty.
    #[tokio::test]
    async fn positional_placement_walks_consecutive_partitions_from_its_start() {
        let num_partitions = 32;
        let group_rows = 16;
        let groups = 5;

        let stage = |starts: Vec<usize>| async move {
            let mut covered = std::collections::BTreeSet::new();
            for start in starts {
                let written = positional_placement(
                    &[groups * group_rows],
                    num_partitions,
                    group_rows,
                    start,
                    256,
                )
                .await;
                assert_eq!(written.len(), groups, "a task starting at {start}");
                for group in 0..groups {
                    let rows = (group * group_rows) as i64..((group + 1) * group_rows) as i64;
                    assert_eq!(
                        written[&((start + group) % num_partitions)],
                        rows.collect::<Vec<_>>(),
                        "group {group} of a task starting at {start}"
                    );
                }
                covered.extend(written.into_keys());
            }
            covered.len()
        };

        // Spread-out starts reach twenty of the thirty-two partitions, the last task wrapping
        // from 31 round to 0.
        assert_eq!(stage(vec![4, 12, 20, 28]).await, 20);
        // Adjacent starts overlap instead, and twenty-four reducers get nothing.
        assert_eq!(stage(vec![0, 1, 2, 3]).await, 8);
    }

    /// Spilling is where the run index is most likely to go wrong: the buffered batches drain,
    /// the batches buffered after them are numbered from zero again, and the row ordinal has to
    /// carry on regardless. Whether the spill is forced by the buffer limit or by the pool
    /// refusing to grow, every row has to land exactly where it would have without spilling,
    /// each partition still in input order.
    #[tokio::test]
    async fn positional_placement_survives_spilling() {
        use datafusion::execution::runtime_env::RuntimeEnvBuilder;

        // Ragged, so that groups and slices straddle batch and spill boundaries.
        let framing = [300, 17, 683, 64, 1, 191];
        let (num_partitions, group_rows, start_partition, batch_size) = (8, 48, 3, 256);
        let baseline = positional_placement(
            &framing,
            num_partitions,
            group_rows,
            start_partition,
            batch_size,
        )
        .await;

        for (trigger, memory_limit, max_buffer_bytes) in [
            ("buffer limit", None, Some(1)),
            ("pool refusal", Some(4096), None),
        ] {
            let mut builder = RuntimeEnvBuilder::new();
            if let Some(limit) = memory_limit {
                builder = builder.with_memory_limit(limit, 1.0);
            }
            let mut repartitioner = MultiPartitionShuffleRepartitioner::try_new(
                0,
                CollectingPartitionWriter::default(),
                CometPartitioning::RoundRobin(
                    num_partitions,
                    RoundRobinStrategy::RowGroups {
                        start_partition,
                        group_rows,
                        max_hash_columns: 0,
                    },
                ),
                ShufflePartitionerMetrics::new(&ExecutionPlanMetricsSet::new(), 0),
                Arc::new(builder.build().unwrap()),
                batch_size,
                false,
                max_buffer_bytes,
            )
            .unwrap();
            let mut next = 0i64;
            for rows in framing {
                repartitioner
                    .insert_batch(int64_batch(next..next + rows as i64))
                    .await
                    .unwrap();
                next += rows as i64;
            }
            assert!(
                repartitioner.spill_count() > 1,
                "{trigger}: expected several spills, got {}",
                repartitioner.spill_count()
            );
            repartitioner.shuffle_write().unwrap();
            assert_eq!(
                repartitioner.partition_writer().written,
                baseline,
                "{trigger}: spilling changed where rows landed"
            );
        }
    }

    /// Imbalance stays within one group regardless of how the input was framed, which is what
    /// counting rows rather than batches buys over assigning whole batches.
    #[tokio::test]
    async fn positional_placement_is_balanced_within_one_group() {
        let group_rows = 64;
        // Ragged framing: whole-batch assignment would give partitions of wildly different sizes.
        let framing = vec![1000, 3, 7, 200, 1, 1, 1, 500, 87];
        let total: usize = framing.iter().sum();
        let written = positional_placement(&framing, 8, group_rows, 0, 256).await;

        let sizes: Vec<usize> = written.values().map(Vec::len).collect();
        assert_eq!(sizes.iter().sum::<usize>(), total);
        let spread = sizes.iter().max().unwrap() - sizes.iter().min().unwrap();
        assert!(
            spread <= group_rows,
            "partition sizes {sizes:?} spread by {spread}, more than one group of {group_rows}"
        );
    }

    /// Positional placement records runs, not rows, and skips the row-level scratch entirely.
    #[tokio::test]
    async fn positional_placement_records_runs_not_rows() {
        let mut repartitioner = positional_repartitioner::<FailingPartitionWriter>(8, 64, 0, 256);

        assert!(
            repartitioner.scratch.partition_ids.is_empty()
                && repartitioner.scratch.partition_row_indices.is_empty()
                && repartitioner.scratch.partition_starts.is_empty()
                && repartitioner.scratch.hashes_buf.is_empty(),
            "positional placement should allocate no per-row scratch"
        );

        repartitioner
            .insert_batch(int64_batch(0..256))
            .await
            .unwrap();

        // 256 rows in groups of 64 is four runs, not 256 row entries.
        assert_eq!(repartitioner.partition_indices.entry_count(), 4);
        assert!(matches!(
            repartitioner.partition_indices,
            PartitionIndices::Runs(_)
        ));
    }
}
