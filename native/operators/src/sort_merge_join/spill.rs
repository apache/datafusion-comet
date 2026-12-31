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
use datafusion::common::{exec_datafusion_err, exec_err, Result};
use datafusion::execution::disk_manager::DiskManager;
use datafusion::execution::spill_file::{SpillFile, SpillWriter};
use datafusion::physical_plan::metrics::SpillMetrics;

/// The spill files of one key group. Rows are appended to an open file. A finished file is
/// read back, and rows appended after that start another file.
#[derive(Default)]
pub(super) struct GroupSpill {
    files: Vec<Arc<dyn SpillFile>>,
    writer: Option<OpenFile>,
}

struct OpenFile {
    file: Arc<dyn SpillFile>,
    writer: StreamWriter<BufWriter<Box<dyn SpillWriter>>>,
}

pub(super) struct SpillArgs<'a> {
    pub disk_manager: &'a Arc<DiskManager>,
    pub schema: &'a SchemaRef,
    pub compression: SpillCompression,
    pub metrics: &'a SpillMetrics,
}

impl GroupSpill {
    pub fn append(&mut self, batch: &RecordBatch, args: &SpillArgs<'_>) -> Result<()> {
        if self.writer.is_none() {
            let file = args
                .disk_manager
                .create_tmp_file("CometSortMergeJoin key group")?;
            let compression = match args.compression {
                SpillCompression::Zstd => Some(CompressionType::ZSTD),
                SpillCompression::Lz4Frame => Some(CompressionType::LZ4_FRAME),
                SpillCompression::Uncompressed => None,
            };
            let options = IpcWriteOptions::default().try_with_compression(compression)?;
            let writer = StreamWriter::try_new_with_options(
                BufWriter::new(file.open_writer()?),
                args.schema,
                options,
            )?;
            args.metrics.spill_file_count.add(1);
            self.writer = Some(OpenFile { file, writer });
        }
        let open = self.writer.as_mut().expect("open spill file");
        open.writer.write(batch)?;
        args.metrics.spilled_rows.add(batch.num_rows());
        Ok(())
    }

    /// Ends the open file, if any, so it can be read.
    pub fn finish(&mut self, metrics: &SpillMetrics) -> Result<()> {
        if let Some(OpenFile { file, mut writer }) = self.writer.take() {
            writer.finish()?;
            let mut inner = writer
                .into_inner()?
                .into_inner()
                .map_err(|e| exec_datafusion_err!("flushing a key group spill: {e}"))?;
            inner.finish()?;
            metrics
                .spilled_bytes
                .add(file.size().unwrap_or_default() as usize);
            self.files.push(file);
        }
        Ok(())
    }

    pub fn is_empty(&self) -> bool {
        self.files.is_empty() && self.writer.is_none()
    }
}

/// Reads a key group's spill files in order. It opens each file when it reaches it, so a file
/// finished after the reader started is still read.
#[derive(Default)]
pub(super) struct SpillReader {
    next_file: usize,
    current: Option<StreamReader<BufReader<File>>>,
}

impl SpillReader {
    pub fn next(&mut self, spill: &GroupSpill) -> Result<Option<RecordBatch>> {
        loop {
            if let Some(reader) = &mut self.current {
                match reader.next() {
                    Some(batch) => return Ok(Some(batch?)),
                    None => self.current = None,
                }
            }
            let Some(file) = spill.files.get(self.next_file) else {
                if spill.writer.is_some() {
                    return exec_err!("reading a key group spill file that is not finished");
                }
                return Ok(None);
            };
            self.next_file += 1;
            let path = file
                .path()
                .ok_or_else(|| exec_datafusion_err!("key group spill file has no local path"))?;
            self.current = Some(StreamReader::try_new(
                BufReader::new(File::open(path)?),
                None,
            )?);
        }
    }
}
