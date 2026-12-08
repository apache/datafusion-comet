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

//! The spill file of one key group.
//!
//! DataFusion's spill reader decodes batches in place from 128 KiB read buffers, so every batch
//! read back holds a whole buffer however few rows it has. This file is read with Arrow's IPC
//! stream reader instead, which gives each batch buffers of its own size, so the memory a batch
//! read back is reserved for is the memory it holds.

use std::fs::File;
use std::io::{BufReader, BufWriter};
use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use arrow::ipc::reader::StreamReader;
use arrow::ipc::writer::{IpcWriteOptions, StreamWriter};
use arrow::ipc::CompressionType;
use datafusion::common::config::SpillCompression;
use datafusion::common::{exec_datafusion_err, Result};
use datafusion::execution::disk_manager::DiskManager;
use datafusion::execution::spill_file::{SpillFile, SpillWriter};
use datafusion::physical_plan::metrics::SpillMetrics;

pub(super) type SpillReader = StreamReader<BufReader<File>>;

pub(super) struct GroupSpill {
    file: Arc<dyn SpillFile>,
    writer: Option<StreamWriter<BufWriter<Box<dyn SpillWriter>>>>,
}

impl GroupSpill {
    pub fn try_new(
        disk_manager: &Arc<DiskManager>,
        schema: &SchemaRef,
        compression: SpillCompression,
        metrics: &SpillMetrics,
    ) -> Result<Self> {
        let file = disk_manager.create_tmp_file("CometSortMergeJoin key group")?;
        let compression = match compression {
            SpillCompression::Zstd => Some(CompressionType::ZSTD),
            SpillCompression::Lz4Frame => Some(CompressionType::LZ4_FRAME),
            SpillCompression::Uncompressed => None,
        };
        let options = IpcWriteOptions::default().try_with_compression(compression)?;
        let writer = StreamWriter::try_new_with_options(
            BufWriter::new(file.open_writer()?),
            schema,
            options,
        )?;
        metrics.spill_file_count.add(1);
        Ok(Self {
            file,
            writer: Some(writer),
        })
    }

    pub fn append(&mut self, batch: &RecordBatch, metrics: &SpillMetrics) -> Result<()> {
        let writer = self
            .writer
            .as_mut()
            .ok_or_else(|| exec_datafusion_err!("append to a finished key group spill"))?;
        writer.write(batch)?;
        metrics.spilled_rows.add(batch.num_rows());
        Ok(())
    }

    /// Ends the file so it can be read. Does nothing if it has ended already.
    pub fn finish(&mut self, metrics: &SpillMetrics) -> Result<()> {
        if let Some(mut writer) = self.writer.take() {
            writer.finish()?;
            let mut inner = writer
                .into_inner()?
                .into_inner()
                .map_err(|e| exec_datafusion_err!("flushing a key group spill: {e}"))?;
            inner.finish()?;
            metrics
                .spilled_bytes
                .add(self.file.size().unwrap_or_default() as usize);
        }
        Ok(())
    }

    pub fn reader(&self) -> Result<SpillReader> {
        let path = self
            .file
            .path()
            .ok_or_else(|| exec_datafusion_err!("key group spill file has no local path"))?;
        Ok(StreamReader::try_new(
            BufReader::new(File::open(path)?),
            None,
        )?)
    }
}
