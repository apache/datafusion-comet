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

use std::fs::File;
use std::io::{BufReader, BufWriter};
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, RecordBatch, UInt32Array};
use arrow::compute::take;
use arrow::datatypes::SchemaRef;
use arrow::ipc::reader::StreamReader;
use arrow::ipc::writer::{IpcWriteOptions, StreamWriter};
use arrow::ipc::CompressionType;
use datafusion::common::hash_utils::{create_hashes, RandomState};
use datafusion::common::{internal_datafusion_err, Result};
use datafusion::config::SpillCompression;
use datafusion::execution::disk_manager::DiskManager;
use datafusion::execution::memory_pool::MemoryReservation;
use datafusion::execution::{SpillFile, SpillWriter};

/// Where and how the aggregate writes its spill files.
pub(super) struct SpillContext {
    pub(super) disk_manager: Arc<DiskManager>,
    pub(super) schema: SchemaRef,
    pub(super) compression: SpillCompression,
    pub(super) batch_size: usize,
}

/// The write buffers of a level's open partition files together, at most.
const WRITE_BUFFERS: usize = 1 << 20;
/// The write buffer of one partition file: a share of [`WRITE_BUFFERS`] within these bounds.
const MIN_WRITE_BUFFER: usize = 8 << 10;
const MAX_WRITE_BUFFER: usize = 64 << 10;
/// The read buffer of a partition being read back.
pub(super) const READ_BUFFER: usize = 64 << 10;

struct PartitionFile {
    file: Arc<dyn SpillFile>,
    writer: StreamWriter<BufWriter<Box<dyn SpillWriter>>>,
}

impl PartitionFile {
    fn create(ctx: &SpillContext, write_buffer: usize) -> Result<Self> {
        let file = ctx
            .disk_manager
            .create_tmp_file("CometPartitionedAggregate spill")?;
        let compression = match ctx.compression {
            SpillCompression::Zstd => Some(CompressionType::ZSTD),
            SpillCompression::Lz4Frame => Some(CompressionType::LZ4_FRAME),
            SpillCompression::Uncompressed => None,
        };
        let options = IpcWriteOptions::default().try_with_compression(compression)?;
        let writer = StreamWriter::try_new_with_options(
            BufWriter::with_capacity(write_buffer, file.open_writer()?),
            &ctx.schema,
            options,
        )?;
        Ok(Self { file, writer })
    }

    fn finish(mut self) -> Result<Arc<dyn SpillFile>> {
        self.writer.finish()?;
        let mut inner = self
            .writer
            .into_inner()?
            .into_inner()
            .map_err(|e| internal_datafusion_err!("flushing aggregate spill: {e}"))?;
        inner.finish()?;
        Ok(self.file)
    }
}

/// The hash bits that pick a row's partition at `level`. Seeding the hasher with the level
/// isn't enough: foldhash's top bits under seeds that differ in a few bits are correlated, so a
/// partition split into only about 4 of its 16 pieces. The splitmix64 finalizer of the hash plus
/// a per-level constant gives each level independent bits.
fn mix(hash: u64, level: u32) -> u64 {
    let mut z = hash.wrapping_add(0x9E37_79B9_7F4A_7C15_u64.wrapping_mul(u64::from(level) + 1));
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// The batches of one partition: its resident rows, then what its file holds in the order they
/// were written.
pub(super) fn partition_batches(
    partition: &SpilledPartition,
    batch_size: usize,
) -> Result<Box<dyn Iterator<Item = Result<RecordBatch>> + '_>> {
    let resident = partition
        .resident
        .iter()
        .flat_map(move |(r, p)| take_chunks(&r.batch, r.rows.rows(*p), batch_size));
    let file = match &partition.file {
        Some(file) => {
            let path = file.path().ok_or_else(|| {
                internal_datafusion_err!("CometPartitionedAggregate needs a local spill directory")
            })?;
            Some(StreamReader::try_new(
                BufReader::with_capacity(READ_BUFFER, File::open(path)?),
                None,
            )?)
        }
        None => None,
    };
    let file = file.into_iter().flatten().map(|batch| Ok(batch?));
    Ok(Box::new(resident.chain(file)))
}

/// The rows of `batch` at `indices`, at most `batch_size` at a time.
fn take_chunks(
    batch: &RecordBatch,
    indices: UInt32Array,
    batch_size: usize,
) -> impl Iterator<Item = Result<RecordBatch>> + '_ {
    let batch_size = batch_size.max(1);
    (0..indices.len()).step_by(batch_size).map(move |offset| {
        let chunk = indices.slice(offset, batch_size.min(indices.len() - offset));
        let columns = batch
            .columns()
            .iter()
            .map(|c| take(c, &chunk, None))
            .collect::<std::result::Result<Vec<ArrayRef>, _>>()?;
        Ok(RecordBatch::try_new(batch.schema(), columns)?)
    })
}

/// The rows of a batch grouped by partition: `order[starts[p]..starts[p + 1]]` are the rows of
/// partition `p`, in row order.
pub(super) struct PartitionedRows {
    order: UInt32Array,
    starts: Vec<usize>,
}

impl PartitionedRows {
    fn rows(&self, partition: usize) -> UInt32Array {
        let start = self.starts[partition];
        self.order.slice(start, self.starts[partition + 1] - start)
    }

    pub(super) fn size(&self) -> usize {
        self.order.get_array_memory_size() + self.starts.capacity() * size_of::<usize>()
    }
}

/// The groups a final aggregate held when its input ended, kept in memory and read with the
/// partitions they belong to instead of being spilled and read back.
pub(super) struct Resident {
    batch: RecordBatch,
    rows: PartitionedRows,
    reservation: MemoryReservation,
}

impl Resident {
    pub(super) fn new(
        batch: RecordBatch,
        rows: PartitionedRows,
        reservation: MemoryReservation,
    ) -> Self {
        Self {
            batch,
            rows,
            reservation,
        }
    }

    pub(super) fn size(&self) -> usize {
        self.reservation.size()
    }
}

/// Group states spilled by hash into partitions, each written to its own file.
///
/// Every level of partitioning takes its bits from its own mix of the keys' hash (see [`mix`]),
/// so a partition that is still too large to aggregate in memory splits again on independent
/// bits.
pub(super) struct PartitionedSpill {
    level: u32,
    hasher: RandomState,
    num_keys: usize,
    files: Vec<Option<PartitionFile>>,
}

/// One partition of group states, to be read back and aggregated on its own.
pub(super) struct SpilledPartition {
    pub(super) file: Option<Arc<dyn SpillFile>>,
    /// Resident groups of this partition: the resident set and the partition's number in it.
    pub(super) resident: Option<(Arc<Resident>, usize)>,
    /// The level of partitioning that wrote it. Splitting it again uses `level + 1`.
    pub(super) level: u32,
}

impl PartitionedSpill {
    pub(super) fn new(level: u32, num_partitions: usize, num_keys: usize) -> Self {
        Self {
            level,
            hasher: RandomState::with_seed(0),
            num_keys,
            files: (0..num_partitions).map(|_| None).collect(),
        }
    }

    /// The most memory the partition files hold once they are all open.
    pub(super) fn max_buffered(&self) -> usize {
        self.files.len() * self.write_buffer()
    }

    /// The memory the open partition files hold.
    pub(super) fn buffered(&self) -> usize {
        self.files.iter().flatten().count() * self.write_buffer()
    }

    fn write_buffer(&self) -> usize {
        (WRITE_BUFFERS / self.files.len().max(1)).clamp(MIN_WRITE_BUFFER, MAX_WRITE_BUFFER)
    }

    /// The scratch memory that [`Self::write`] and [`Self::partition_rows`] take for a batch of
    /// `rows` rows: a partition byte and a row index per row, and a batch of hashes.
    pub(super) fn scratch(rows: usize, batch_size: usize) -> usize {
        rows * (size_of::<u8>() + size_of::<u32>()) + batch_size * size_of::<u64>()
    }

    pub(super) fn level(&self) -> u32 {
        self.level
    }

    /// Writes `batch`, in the spill format (keys, then states), to the partitions of its rows,
    /// at most `batch_size` rows at a time.
    pub(super) fn write(&mut self, batch: &RecordBatch, ctx: &SpillContext) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let rows = self.partition_rows(batch, ctx.batch_size)?;
        let write_buffer = self.write_buffer();
        for (p, slot) in self.files.iter_mut().enumerate() {
            let indices = rows.rows(p);
            if indices.is_empty() {
                continue;
            }
            let file = match slot {
                Some(file) => file,
                slot => slot.insert(PartitionFile::create(ctx, write_buffer)?),
            };
            for part in take_chunks(batch, indices, ctx.batch_size) {
                file.writer.write(&part?)?;
            }
        }
        Ok(())
    }

    /// Groups the rows of `batch`, in the spill format, by the partition each belongs to at
    /// this level.
    pub(super) fn partition_rows(
        &self,
        batch: &RecordBatch,
        batch_size: usize,
    ) -> Result<PartitionedRows> {
        let n = batch.num_rows();
        let num_partitions = self.files.len();
        let shift = 64 - num_partitions.trailing_zeros();
        let batch_size = batch_size.max(1);

        // Each row's partition, from the top bits of its hash, one byte per row.
        let mut partitions = Vec::with_capacity(n);
        let mut hashes = vec![0u64; batch_size];
        let keys = &batch.columns()[..self.num_keys];
        for offset in (0..n).step_by(batch_size) {
            let len = batch_size.min(n - offset);
            let slices: Vec<ArrayRef> = keys.iter().map(|k| k.slice(offset, len)).collect();
            let hashes = &mut hashes[..len];
            // `create_hashes` leaves the hash of a null key as it finds it, so every null key
            // must start from the same value to land in the same partition.
            hashes.fill(0);
            create_hashes(&slices, &self.hasher, hashes)?;
            partitions.extend(hashes.iter().map(|&h| (mix(h, self.level) >> shift) as u8));
        }
        drop(hashes);

        // A counting sort of the rows by partition, in one pass over them.
        let mut starts = vec![0usize; num_partitions + 1];
        for &p in &partitions {
            starts[p as usize + 1] += 1;
        }
        for p in 0..num_partitions {
            starts[p + 1] += starts[p];
        }
        let mut next = starts[..num_partitions].to_vec();
        let mut order = vec![0u32; n];
        for (row, &p) in partitions.iter().enumerate() {
            let slot = &mut next[p as usize];
            order[*slot] = row as u32;
            *slot += 1;
        }
        Ok(PartitionedRows {
            order: UInt32Array::from(order),
            starts,
        })
    }

    /// Closes every partition's file and returns the partitions that hold rows, in the files or
    /// in `resident`, which must be partitioned the way this level partitions.
    pub(super) fn finish(self, resident: Option<Arc<Resident>>) -> Result<Vec<SpilledPartition>> {
        let level = self.level;
        let mut out = Vec::new();
        for (p, file) in self.files.into_iter().enumerate() {
            let file = file.map(PartitionFile::finish).transpose()?;
            let resident = resident
                .as_ref()
                .filter(|r| !r.rows.rows(p).is_empty())
                .map(|r| (Arc::clone(r), p));
            if file.is_some() || resident.is_some() {
                out.push(SpilledPartition {
                    file,
                    resident,
                    level,
                });
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int64Array;

    /// The keys of one partition at a level spread over every partition at the next level.
    #[test]
    fn each_level_splits_on_fresh_bits() {
        let keys: ArrayRef = Arc::new(Int64Array::from_iter_values(0..200_000));
        let mut hashes = vec![0u64; keys.len()];
        create_hashes(&[keys], &RandomState::with_seed(0), &mut hashes).unwrap();
        for level in 0..5 {
            let mut pieces = [0usize; 16];
            for &h in hashes.iter().filter(|&&h| mix(h, level) >> 60 == 0) {
                pieces[(mix(h, level + 1) >> 60) as usize] += 1;
            }
            let (min, max) = (pieces.iter().min().unwrap(), pieces.iter().max().unwrap());
            assert!(*min * 2 > *max, "level {level}: {pieces:?}");
        }
    }

    /// Every row lands in exactly one partition, in row order, and a key always lands in the
    /// same partition.
    #[test]
    fn partition_rows_groups_each_row_once() {
        use arrow::datatypes::{DataType, Field, Schema};
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
        let keys = Int64Array::from_iter((0..50_000).map(|i| (i % 7 != 0).then_some(i % 9_000)));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(keys.clone())]).unwrap();
        let spill = PartitionedSpill::new(1, 256, 1);
        let rows = spill.partition_rows(&batch, 1024).unwrap();
        let mut seen = vec![false; batch.num_rows()];
        let mut partition_of_key = std::collections::HashMap::new();
        for p in 0..256 {
            let indices = rows.rows(p);
            assert!(indices.values().windows(2).all(|w| w[0] < w[1]));
            for &row in indices.values() {
                assert!(!std::mem::replace(&mut seen[row as usize], true));
                let key = keys
                    .is_valid(row as usize)
                    .then(|| keys.value(row as usize));
                assert_eq!(*partition_of_key.entry(key).or_insert(p), p);
            }
        }
        assert!(seen.iter().all(|&s| s));
    }
}
