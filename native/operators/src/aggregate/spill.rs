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
use datafusion::execution::{SpillFile, SpillWriter};

/// Where and how the aggregate writes its spill files.
pub(super) struct SpillContext {
    pub(super) disk_manager: Arc<DiskManager>,
    pub(super) schema: SchemaRef,
    pub(super) compression: SpillCompression,
    pub(super) batch_size: usize,
}

/// The write buffer of each open partition file.
pub(super) const WRITE_BUFFER: usize = 64 << 10;
/// The read buffer of a partition being read back.
pub(super) const READ_BUFFER: usize = 64 << 10;

struct PartitionFile {
    file: Arc<dyn SpillFile>,
    writer: StreamWriter<BufWriter<Box<dyn SpillWriter>>>,
}

impl PartitionFile {
    fn create(ctx: &SpillContext) -> Result<Self> {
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
            BufWriter::with_capacity(WRITE_BUFFER, file.open_writer()?),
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

/// Reads back the batches of one spilled partition, in the order they were written.
pub(super) fn read_partition(
    partition: &SpilledPartition,
) -> Result<StreamReader<BufReader<File>>> {
    let path = partition.file.path().ok_or_else(|| {
        internal_datafusion_err!("CometPartitionedAggregate needs a local spill directory")
    })?;
    Ok(StreamReader::try_new(
        BufReader::with_capacity(READ_BUFFER, File::open(path)?),
        None,
    )?)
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

/// One partition of spilled group states, to be read back and aggregated on its own.
pub(super) struct SpilledPartition {
    pub(super) file: Arc<dyn SpillFile>,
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
        self.files.len() * WRITE_BUFFER
    }

    /// The memory the open partition files hold.
    pub(super) fn buffered(&self) -> usize {
        self.files.iter().flatten().count() * WRITE_BUFFER
    }

    /// The scratch memory that [`Self::write`] takes for a batch of `rows` rows.
    pub(super) fn scratch(rows: usize, batch_size: usize) -> usize {
        rows + batch_size * (size_of::<u64>() + size_of::<u32>())
    }

    pub(super) fn level(&self) -> u32 {
        self.level
    }

    /// Writes `batch`, in the spill format (keys, then states), to the partitions of its rows,
    /// at most `batch_size` rows at a time. Returns the bytes written.
    pub(super) fn write(&mut self, batch: &RecordBatch, ctx: &SpillContext) -> Result<usize> {
        let n = batch.num_rows();
        if n == 0 {
            return Ok(0);
        }
        let num_partitions = self.files.len();
        let shift = 64 - num_partitions.trailing_zeros();
        let batch_size = ctx.batch_size.max(1);

        // Each row's partition, from the top bits of its hash, one byte per row: the only
        // scratch that grows with the groups.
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

        let mut bytes = 0;
        let mut indices: Vec<u32> = Vec::with_capacity(batch_size);
        for (p, slot) in self.files.iter_mut().enumerate() {
            let mut rows = partitions
                .iter()
                .enumerate()
                .filter(|(_, &part)| part as usize == p)
                .map(|(row, _)| row as u32)
                .peekable();
            if rows.peek().is_none() {
                continue;
            }
            let file = match slot {
                Some(file) => file,
                slot => slot.insert(PartitionFile::create(ctx)?),
            };
            loop {
                indices.clear();
                indices.extend(rows.by_ref().take(batch_size));
                if indices.is_empty() {
                    break;
                }
                let chunk = UInt32Array::from(std::mem::take(&mut indices));
                let columns = batch
                    .columns()
                    .iter()
                    .map(|c| take(c, &chunk, None))
                    .collect::<std::result::Result<Vec<ArrayRef>, _>>()?;
                indices = chunk
                    .into_parts()
                    .1
                    .into_inner()
                    .into_vec()
                    .unwrap_or_default();
                let part = RecordBatch::try_new(Arc::clone(&ctx.schema), columns)?;
                bytes += part.get_array_memory_size();
                file.writer.write(&part)?;
            }
        }
        Ok(bytes)
    }

    /// Closes every partition's file and returns the partitions that hold rows.
    pub(super) fn finish(self) -> Result<Vec<SpilledPartition>> {
        let level = self.level;
        let mut out = Vec::new();
        for file in self.files.into_iter().flatten() {
            out.push(SpilledPartition {
                file: file.finish()?,
                level,
            });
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
}
