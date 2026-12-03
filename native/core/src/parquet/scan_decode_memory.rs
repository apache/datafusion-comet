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

//! Estimate decoder scratch and one output batch from the column chunks actually fetched.

use datafusion::common::DataFusionError;
use datafusion::execution::memory_pool::MemoryReservation;
use datafusion::physical_plan::metrics::Count;
use object_store::path::Path;
use object_store::ObjectMeta;
use parquet::basic::Type;
use parquet::errors::{ParquetError, Result};
use parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaData};
use std::collections::{HashMap, HashSet};
use std::ops::Range;
use std::sync::{Arc, Mutex, OnceLock, Weak};

#[derive(Debug, Default)]
pub(super) struct DecodeFiles {
    // Bloom pruning replaces a live reader without calling get_metadata on its replacement.
    files: Mutex<HashMap<Path, (ObjectMeta, Weak<FileDecodeLayout>)>>,
}

impl DecodeFiles {
    pub(super) fn open(
        &self,
        file: &ObjectMeta,
        reservation: MemoryReservation,
        batch_size: usize,
    ) -> DecodeMemory {
        let mut files = self.files.lock().unwrap();
        files.retain(|_, (_, layout)| layout.strong_count() != 0);
        let layout = files
            .get(&file.location)
            .filter(|(meta, _)| meta == file)
            .and_then(|(_, layout)| layout.upgrade())
            .unwrap_or_else(|| {
                let layout = Arc::new(FileDecodeLayout::default());
                files.insert(
                    file.location.clone(),
                    (file.clone(), Arc::downgrade(&layout)),
                );
                layout
            });
        DecodeMemory {
            layout,
            batch_size,
            reservation,
            group: None,
            leaves: HashSet::new(),
            group_bytes: 0,
        }
    }
}

#[derive(Debug, Default)]
struct FileDecodeLayout {
    metadata: OnceLock<Arc<ParquetMetaData>>,
    chunks: OnceLock<Vec<Chunk>>,
}

#[derive(Debug)]
struct Chunk {
    range: Range<u64>,
    group: usize,
    bytes: usize,
}

fn chunk_estimate(column: &ColumnChunkMetaData, rows: u64, batch_size: usize) -> usize {
    const PAGE_TARGET: u64 = 1024 * 1024;
    let uncompressed = column.uncompressed_size().max(0) as u64;
    if rows == 0 || uncompressed == 0 {
        return 0;
    }
    let values = column.num_values().max(0) as u64;
    let desc = column.column_descr();
    let bytes = match column.column_type() {
        Type::BOOLEAN => values.div_ceil(8),
        Type::INT32 | Type::FLOAT => values.saturating_mul(4),
        Type::INT64 | Type::INT96 | Type::DOUBLE => values.saturating_mul(8),
        Type::FIXED_LEN_BYTE_ARRAY => values.saturating_mul(desc.type_length().max(0) as u64),
        Type::BYTE_ARRAY => {
            // The unencoded size includes all repeated dictionary values, when the writer
            // reports it. Encoded chunk bytes provide a fallback for older files.
            let payload = column
                .unencoded_byte_array_data_bytes()
                .and_then(|v| u64::try_from(v).ok())
                .unwrap_or(uncompressed);
            payload.saturating_add(values.saturating_add(1).saturating_mul(4))
        }
    };
    // Count repeated values rather than just parent rows for List, Map and nested structs.
    // Shared ancestor offsets and validity may contribute to more than one leaf's estimate.
    let offsets = values
        .saturating_add(1)
        .saturating_mul(4)
        .saturating_mul(desc.max_rep_level() as u64);
    let validity = values
        .div_ceil(8)
        .saturating_mul(desc.max_def_level() as u64);
    let batch = (u128::from(bytes.saturating_add(offsets).saturating_add(validity))
        * u128::from(rows.min(batch_size as u64)))
    .div_ceil(u128::from(rows));
    usize::try_from(batch + u128::from(PAGE_TARGET.min(uncompressed))).unwrap_or(usize::MAX)
}

fn chunks(metadata: &ParquetMetaData, batch_size: usize) -> Vec<Chunk> {
    let mut chunks = Vec::new();
    for (group, rg) in metadata.row_groups().iter().enumerate() {
        for column in rg.columns() {
            let offset = column
                .dictionary_page_offset()
                .unwrap_or_else(|| column.data_page_offset());
            // Invalid offsets are handled by the Parquet reader. Avoid its asserting byte_range
            // accessor while inspecting unselected chunks on the first fetch.
            if let (Ok(start), Ok(length)) = (
                u64::try_from(offset),
                u64::try_from(column.compressed_size()),
            ) {
                if length != 0 {
                    chunks.push(Chunk {
                        range: start..start.saturating_add(length),
                        group,
                        bytes: chunk_estimate(column, rg.num_rows().max(0) as u64, batch_size),
                    });
                }
            }
        }
    }
    chunks.sort_unstable_by_key(|c| c.range.start);
    chunks
}

#[derive(Debug)]
pub(super) struct DecodeMemory {
    layout: Arc<FileDecodeLayout>,
    batch_size: usize,
    reservation: MemoryReservation,
    group: Option<usize>,
    leaves: HashSet<usize>,
    group_bytes: usize,
}

impl DecodeMemory {
    pub(super) fn loaded(&self, metadata: &Arc<ParquetMetaData>) {
        self.layout.metadata.get_or_init(|| Arc::clone(metadata));
    }

    pub(super) fn observe(
        &mut self,
        ranges: &[Range<u64>],
        granted: &Count,
        refused: &Count,
    ) -> Result<()> {
        if ranges.iter().all(Range::is_empty) {
            return Ok(());
        }
        let Some(metadata) = self.layout.metadata.get() else {
            return Ok(());
        };
        let chunks = self
            .layout
            .chunks
            .get_or_init(|| chunks(metadata, self.batch_size));
        let mut required = 0;
        for range in ranges.iter().filter(|r| !r.is_empty()) {
            // Column chunks in a Parquet file occupy disjoint intervals.
            let first = chunks.partition_point(|c| c.range.end <= range.start);
            for (index, chunk) in chunks[first..]
                .iter()
                .enumerate()
                .take_while(|(_, c)| c.range.start < range.end)
            {
                if self.group != Some(chunk.group) {
                    self.group = Some(chunk.group);
                    self.leaves.clear();
                    self.group_bytes = 0;
                }
                if self.leaves.insert(first + index) {
                    self.group_bytes = self.group_bytes.saturating_add(chunk.bytes);
                    required = required.max(self.group_bytes);
                }
            }
        }
        let additional = required.saturating_sub(self.reservation.size());
        if additional != 0 {
            // The reader decodes row groups sequentially. Keep its high-water estimate until
            // close, retrying a refusal only when another leaf or row group is reached.
            match self.reservation.try_grow(additional) {
                Ok(()) => granted.add(additional),
                Err(DataFusionError::ResourcesExhausted(_)) => refused.add(additional),
                Err(e) => return Err(ParquetError::External(Box::new(e))),
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool};
    use datafusion_datasource::PartitionedFile;
    use parquet::file::metadata::{FileMetaData, RowGroupMetaData};
    use parquet::schema::parser::parse_message_type;
    use parquet::schema::types::SchemaDescriptor;

    fn small_file(leaves: usize, groups: usize) -> Arc<ParquetMetaData> {
        let fields: String = (0..leaves)
            .map(|i| format!(" required int32 c{i};"))
            .collect();
        let schema = Arc::new(SchemaDescriptor::new(Arc::new(
            parse_message_type(&format!("message file {{ {fields} }}")).unwrap(),
        )));
        let meta = FileMetaData::new(1, groups as i64, None, None, Arc::clone(&schema), None);
        let groups = (0..groups)
            .map(|group| {
                let columns = (0..leaves)
                    .map(|i| {
                        ColumnChunkMetaData::builder(schema.column(i))
                            .set_num_values(1)
                            .set_total_uncompressed_size(4)
                            .set_total_compressed_size(4)
                            .set_data_page_offset(((group * leaves + i) * 4) as i64)
                            .build()
                            .unwrap()
                    })
                    .collect();
                RowGroupMetaData::builder(Arc::clone(&schema))
                    .set_num_rows(1)
                    .set_column_metadata(columns)
                    .build()
                    .unwrap()
            })
            .collect();
        Arc::new(ParquetMetaData::new(meta, groups))
    }

    #[test]
    fn replacement_reader_accounts_only_fetched_columns_of_a_tiny_wide_file() {
        let files = DecodeFiles::default();
        let file = PartitionedFile::new("wide", 2000).object_meta;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(4000));
        let reservation = MemoryConsumer::new("scan").register(&pool);
        let opener = files.open(&file, reservation.new_empty(), 8192);
        opener.loaded(&small_file(500, 1));
        let mut reader = files.open(&file, reservation.new_empty(), 8192);
        drop(opener);
        let granted = Count::new();
        let refused = Count::new();
        reader.observe(&[], &granted, &refused).unwrap();
        assert_eq!(pool.reserved(), 0);
        reader
            .observe(&[0..1, 1..3, 1996..2000], &granted, &refused)
            .unwrap();
        assert_eq!(pool.reserved(), 16);
        reader
            .observe(std::slice::from_ref(&(0..2000)), &granted, &refused)
            .unwrap();
        assert_eq!(granted.value(), 4000);
        assert_eq!(pool.reserved(), 4000);
        drop(reader);
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn refused_decode_estimate_retries_on_the_next_row_group() {
        let files = DecodeFiles::default();
        let file = PartitionedFile::new("two-groups", 8).object_meta;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(8));
        let other = MemoryConsumer::new("other").register(&pool);
        other.try_grow(8).unwrap();
        let mut reader = files.open(&file, MemoryConsumer::new("scan").register(&pool), 1024);
        reader.loaded(&small_file(1, 2));
        let granted = Count::new();
        let refused = Count::new();
        reader
            .observe(std::slice::from_ref(&(0..2)), &granted, &refused)
            .unwrap();
        drop(other);
        reader
            .observe(std::slice::from_ref(&(2..4)), &granted, &refused)
            .unwrap();
        assert_eq!(pool.reserved(), 0);
        assert_eq!(refused.value(), 8);
        reader
            .observe(std::slice::from_ref(&(4..8)), &granted, &refused)
            .unwrap();
        assert_eq!(pool.reserved(), 8);
        assert_eq!(granted.value(), 8);
        drop(reader);
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn repeated_dictionary_values_contribute_to_batch_estimate() {
        let schema = SchemaDescriptor::new(Arc::new(parse_message_type(
            "message file { optional group list (LIST) { repeated group list { required group element { required binary s (UTF8); } } } }",
        ).unwrap()));
        let column = ColumnChunkMetaData::builder(schema.column(0))
            .set_num_values(1000)
            .set_total_uncompressed_size(128)
            .set_unencoded_byte_array_data_bytes(Some(30_000))
            .build()
            .unwrap();
        let bytes = chunk_estimate(&column, 100, 10);
        assert!(
            bytes >= 128 + 3000 + 400,
            "dictionary output and offsets: {bytes}"
        );
        assert!(bytes < chunk_estimate(&column, 100, 100));
        assert_eq!(
            chunk_estimate(&column, 100, 100),
            chunk_estimate(&column, 100, 8192)
        );
    }
}
