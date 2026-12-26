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

//! Native Iceberg write operator using iceberg-rust.
//!
//! Drains the upstream Arrow stream through iceberg-rust's writer stack
//! (`ParquetWriterBuilder` -> `RollingFileWriterBuilder` -> `DataFileWriterBuilder`, assembled
//! per partition by [`PartitionWriterBuilder`], under an `Unpartitioned`/`Fanout`/`Clustered`
//! writer) and emits a single-row, single-column Arrow batch carrying the `Vec<DataFile>`
//! produced for the task, packed as an Iceberg V2 data manifest via iceberg-rust's
//! `ManifestWriter` against an in-memory `FileIO`. The JVM decodes the bytes with
//! `ManifestFiles.read(...)` to recover the `DataFile`s for commit.

use std::cmp::Reverse;
use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow::array::{
    make_array, Array, ArrayRef, AsArray, BinaryArray, ListArray, MapArray, RecordBatch,
    StructArray, UInt32Array,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::datatypes::{DataType, Field, Schema as ArrowSchema, SchemaRef};
use bytes::Bytes;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::metrics::{
    Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet, Time,
};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning,
    PlanProperties, SendableRecordBatchStream,
};
use futures::stream::BoxStream;
use futures::TryStreamExt;
use iceberg::arrow::arrow_struct_to_literal;
use iceberg::io::{FileIO, FileMetadata, FileRead, FileWrite, InputFile, OutputFile, Storage};
use iceberg::spec::{
    DataFile, DataFileBuilder, DataFileFormat, Literal, ManifestWriterBuilder, PartitionKey,
    PartitionSpec, PartitionSpecRef, PrimitiveType, Schema as IcebergSchema,
    SchemaRef as IcebergSchemaRef, Struct as IcebergStruct, StructType, Type,
};
use iceberg::writer::base_writer::data_file_writer::{DataFileWriter, DataFileWriterBuilder};
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, LocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::file_writer::{
    FileWriter, FileWriterBuilder, ParquetWriter, ParquetWriterBuilder,
};
use iceberg::writer::partitioning::clustered_writer::ClusteredWriter;
use iceberg::writer::partitioning::unpartitioned_writer::UnpartitionedWriter;
use iceberg::writer::partitioning::PartitioningWriter;
use iceberg::writer::{CurrentFileStatus, IcebergWriter, IcebergWriterBuilder};
use iceberg::ErrorKind;
use parquet::arrow::ArrowSchemaConverter;
#[cfg(test)]
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use parquet::basic::{BrotliLevel, Compression, GzipLevel, ZstdLevel};
use parquet::file::properties::{BloomFilterPosition, EnabledStatistics, WriterProperties};
use parquet::schema::types::ColumnPath;
use serde::{Deserialize, Serialize};

#[cfg(test)]
use datafusion_comet_proto::spark_operator::IcebergColumnBloomFilterProps;
use datafusion_comet_proto::spark_operator::{
    CompressionCodec as ProtoCompressionCodec, IcebergParquetWriteSettings, IcebergWrite,
    IcebergWriteCommon, IcebergWriterMode as ProtoIcebergWriterMode,
};

use crate::cloud::s3::credential_bridge::AccessMode;
use crate::errors::CometError;
use crate::execution::operators::iceberg_common::{load_file_io, scheme_of};
use crate::execution::operators::iceberg_dictionary::DictionaryChooser;
use crate::execution::operators::iceberg_partition_path::{
    partition_to_path, CometLocationGenerator,
};
use crate::execution::operators::iceberg_partition_value::PartitionValueCalculator;

/// The writer every partition gets: iceberg-rust's own data file writer, rolling Parquet files
/// that report what they hold in memory.
type PartitionDataFileWriter = DataFileWriter<
    MeteredParquetWriterBuilder,
    TrackingLocationGenerator,
    DefaultFileNameGenerator,
>;

/// Opens each partition's data file writer with the Parquet writer properties chosen for that
/// partition.
///
/// A `ParquetWriterBuilder` fixes one set of writer properties for every file it opens, but which
/// columns keep dictionary encoding is decided per partition (see [`DictionaryChooser`]). So the
/// partitioning writers get this builder instead, and it assembles iceberg-rust's usual
/// `ParquetWriterBuilder` -> `RollingFileWriterBuilder` -> `DataFileWriterBuilder` chain once per
/// partition, with that partition's properties. Every file the partition rolls into keeps them.
/// The location and file name generators are shared, so file names still count up across the
/// task and every location is still tracked for cleanup, and the files all report to one
/// [`OpenFileMemory`].
struct PartitionWriterBuilder {
    schema: IcebergSchemaRef,
    target_file_size: usize,
    file_io: FileIO,
    location_generator: TrackingLocationGenerator,
    file_name_generator: DefaultFileNameGenerator,
    properties: Arc<PartitionProperties>,
    bloom_filter_bytes: usize,
    open_files: OpenFileMemory,
    storage: StorageWrites,
}

impl PartitionWriterBuilder {
    /// The data file writer for `partition_key`, writing with `properties`, whose files report
    /// what they hold to `open_files`.
    async fn build_with(
        &self,
        partition_key: Option<PartitionKey>,
        properties: WriterProperties,
        open_files: OpenFileMemory,
    ) -> iceberg::Result<PartitionDataFileWriter> {
        let parquet_builder = MeteredParquetWriterBuilder {
            inner: ParquetWriterBuilder::new(properties, Arc::clone(&self.schema)),
            bloom_filter_bytes: self.bloom_filter_bytes,
            open_files,
            storage: self.storage,
        };
        let rolling_builder = RollingFileWriterBuilder::new(
            parquet_builder,
            self.target_file_size,
            self.file_io.clone(),
            self.location_generator.clone(),
            self.file_name_generator.clone(),
        );
        DataFileWriterBuilder::new(rolling_builder)
            .build(partition_key)
            .await
    }
}

/// How the unpartitioned and clustered writers open a partition's writer: once, with the
/// properties chosen for it.
#[async_trait::async_trait]
impl IcebergWriterBuilder for PartitionWriterBuilder {
    type R = PartitionDataFileWriter;

    async fn build(&self, partition_key: Option<PartitionKey>) -> iceberg::Result<Self::R> {
        let properties = self
            .properties
            .take(partition_key.as_ref().map(PartitionKey::data));
        self.build_with(partition_key, properties, self.open_files.clone())
            .await
    }
}

/// The Parquet writer properties each partition's files are written with: the table's, with the
/// dictionary choice [`DictionaryChooser`] made from the partition's first rows.
///
/// A partition's [`PartitionFeed`] records the choice before it hands the partition's first rows
/// to the writer, and the partition takes it back out when that first write opens the partition's
/// writer, once per task. A fanout partition keeps what it took for the files it opens after
/// closing one early (see [`FanoutPartition`]).
struct PartitionProperties {
    chooser: DictionaryChooser,
    /// Keyed by partition value; `None` is the whole task of an unpartitioned write.
    chosen: Mutex<HashMap<Option<IcebergStruct>, WriterProperties>>,
}

impl PartitionProperties {
    fn new(chooser: DictionaryChooser) -> Self {
        Self {
            chooser,
            chosen: Mutex::new(HashMap::new()),
        }
    }

    /// Chooses the properties for `partition`, whose rows start with `sample`.
    fn choose(&self, partition: &Option<IcebergStruct>, sample: &[RecordBatch]) {
        let properties = self.chooser.choose(sample);
        self.chosen
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(partition.clone(), properties);
    }

    /// The properties chosen for `partition`, or the table's own if none were.
    fn take(&self, partition: Option<&IcebergStruct>) -> WriterProperties {
        let chosen = self
            .chosen
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&partition.cloned());
        debug_assert!(
            chosen.is_some(),
            "a partition's writer opened before its dictionary choice was made"
        );
        chosen.unwrap_or_else(|| self.chooser.base().clone())
    }
}

/// What a task's open data files hold in memory between them.
///
/// iceberg-rust keeps each open file writer private inside its rolling writer, so the files report
/// their own shares here through [`MeteredParquetWriter`], and `run_write_task` reserves the
/// total. A fanout write keeps one file open per partition, so this is what grows with the
/// partition count. Each fanout partition's files report to a [`child`](Self::child) of it, which
/// is how the write finds the partitions to close when the pool refuses the total.
#[derive(Clone, Debug, Default)]
struct OpenFileMemory {
    bytes: Arc<AtomicUsize>,
    /// The total this one is part of, for a fanout partition's.
    parent: Option<Arc<AtomicUsize>>,
}

impl OpenFileMemory {
    fn bytes(&self) -> usize {
        self.bytes.load(Ordering::Relaxed)
    }

    /// A counter for one fanout partition's files, which also counts towards this one. Only the
    /// task's total has children: a share counts towards its own counter and that counter's
    /// parent, so a child's child would never reach the total `run_write_task` reserves.
    fn child(&self) -> OpenFileMemory {
        debug_assert!(
            self.parent.is_none(),
            "a child's child would not count towards the task's total"
        );
        OpenFileMemory {
            bytes: Arc::default(),
            parent: Some(Arc::clone(&self.bytes)),
        }
    }

    fn share(&self) -> OpenFileShare {
        OpenFileShare {
            total: self.clone(),
            bytes: 0,
        }
    }
}

/// One open file's part of [`OpenFileMemory`], given back when the file closes, or when it is
/// dropped because the task failed mid-write.
#[derive(Debug)]
struct OpenFileShare {
    total: OpenFileMemory,
    bytes: usize,
}

impl OpenFileShare {
    fn set(&mut self, bytes: usize) {
        for total in std::iter::once(&self.total.bytes).chain(&self.total.parent) {
            if bytes > self.bytes {
                total.fetch_add(bytes - self.bytes, Ordering::Relaxed);
            } else {
                total.fetch_sub(self.bytes - bytes, Ordering::Relaxed);
            }
        }
        self.bytes = bytes;
    }
}

impl Drop for OpenFileShare {
    fn drop(&mut self) {
        self.set(0);
    }
}

/// The full Bloom bitsets allocated for one row group, using the same physical leaf paths and
/// sizing as parquet-rs. Dictionary choices do not change these properties, so every partition
/// and rolled file can use the allowance computed once for the task.
fn bloom_filter_memory_bytes(
    properties: &WriterProperties,
    schema: &ArrowSchema,
) -> DFResult<usize> {
    let parquet_schema = ArrowSchemaConverter::new()
        .with_coerce_types(properties.coerce_types())
        .convert(schema)?;
    Ok(parquet_schema
        .columns()
        .iter()
        .filter_map(|column| properties.bloom_filter_properties(column.path()))
        .map(|bloom| parquet_rs_bloom_filter_bytes(bloom.ndv(), bloom.fpp()))
        .sum())
}

/// [`ParquetWriterBuilder`] whose files report what they hold in memory to an
/// [`OpenFileMemory`].
#[derive(Clone, Debug)]
struct MeteredParquetWriterBuilder {
    inner: ParquetWriterBuilder,
    bloom_filter_bytes: usize,
    open_files: OpenFileMemory,
    /// How the files' storage takes the row groups they flush.
    storage: StorageWrites,
}

impl FileWriterBuilder for MeteredParquetWriterBuilder {
    type R = MeteredParquetWriter;

    async fn build(&self, output_file: OutputFile) -> iceberg::Result<Self::R> {
        let released = Arc::new(AtomicUsize::new(0));
        let output_file = CountedOutput::wrap(output_file, self.storage, Arc::clone(&released));
        let mut share = self.open_files.share();
        share.set(self.bloom_filter_bytes);
        Ok(MeteredParquetWriter {
            inner: self.inner.build(output_file).await?,
            share,
            bloom_filter_bytes: self.bloom_filter_bytes,
            released,
        })
    }
}

/// iceberg-rust's [`ParquetWriter`], reporting after every write how much of its file it still
/// holds in memory.
///
/// parquet-rs keeps a file's in-progress row group in memory and hands it to storage once it
/// reaches the row-group size. `ParquetWriter` does not expose parquet-rs's estimate of that
/// memory, only `current_written_size`: every byte the file has written, the in-progress row
/// group's encoded size included. So the file's writer counts the bytes that leave memory on
/// their way to storage (see [`CountedOutput`]), and the share is what the file has written less
/// those: its in-progress row group, the few KiB parquet-rs buffers in front of storage, and what
/// the storage still holds of the row groups the file has flushed (see [`StorageWrites`]).
///
/// The share also includes a fixed allowance for all configured Bloom bitsets, which the encoded
/// estimate excludes. Each row group's column writers allocate their full targets on creation.
/// With `AfterRowGroup` placement, those filters are dropped when the row group flushes, so one
/// set of targets per open file suffices. The allowance stays reserved between row groups and
/// until close or drop; serialized filters still buffered for storage are counted separately.
/// Dictionary encoders' hash tables and unencoded indices, and buffer capacity past what is used,
/// remain outside the estimate.
struct MeteredParquetWriter {
    inner: ParquetWriter,
    share: OpenFileShare,
    bloom_filter_bytes: usize,
    /// The bytes of the file that have left memory, counted by its [`CountingFileWrite`].
    released: Arc<AtomicUsize>,
}

impl FileWriter for MeteredParquetWriter {
    async fn write(&mut self, batch: &RecordBatch) -> iceberg::Result<()> {
        self.inner.write(batch).await?;
        let released = self.released.load(Ordering::Relaxed);
        self.share.set(
            self.inner
                .current_written_size()
                .saturating_sub(released)
                .saturating_add(self.bloom_filter_bytes),
        );
        Ok(())
    }

    async fn close(self) -> iceberg::Result<Vec<DataFileBuilder>> {
        // Closing flushes the last row group, and the file's buffers go with the writer. The share
        // is given back when it drops at the end of this call, whether or not the close succeeded.
        let Self {
            inner,
            share: _share,
            ..
        } = self;
        inner.close().await
    }
}

impl CurrentFileStatus for MeteredParquetWriter {
    fn current_file_path(&self) -> String {
        self.inner.current_file_path()
    }

    fn current_row_num(&self) -> usize {
        self.inner.current_row_num()
    }

    fn current_written_size(&self) -> usize {
        self.inner.current_written_size()
    }
}

/// How the storage behind a task's data files takes the row groups a file flushes, which decides
/// when they leave memory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StorageWrites {
    /// A local file is written as it goes, so a flushed row group leaves memory at once.
    Through,
    /// S3 and GCS take a file in parts. OpenDAL collects what a file flushes until it makes a part
    /// of at least [`MIN_PART_BYTES`], and holds each part until the next one is complete or the
    /// file closes, because only then does it know whether the part is the last. So a file whose
    /// row groups are at least a part each keeps the last one it flushed in memory.
    InParts,
}

/// The smallest part OpenDAL uploads, its `write_multi_min_size` for both S3 and GCS.
const MIN_PART_BYTES: usize = 5 * 1024 * 1024;

impl StorageWrites {
    /// How the storage `load_file_io` builds for `location` takes a file. Native writes support
    /// local storage (`file`, `memory`), S3 and GCS, and any other scheme is taken to upload in
    /// parts, the way that reserves more.
    fn for_location(location: &str) -> Self {
        match scheme_of(location) {
            "file" | "memory" => StorageWrites::Through,
            _ => StorageWrites::InParts,
        }
    }
}

/// What a file's storage holds of the bytes the file has handed it, following [`StorageWrites`].
#[derive(Debug)]
struct HeldByStorage {
    writes: StorageWrites,
    /// Handed over since the last part was complete.
    collecting: usize,
    /// The last complete part, held until the next one.
    last_part: usize,
}

impl HeldByStorage {
    fn new(writes: StorageWrites) -> Self {
        Self {
            writes,
            collecting: 0,
            last_part: 0,
        }
    }

    /// Takes `len` more bytes and returns how many bytes leave memory as it does: for a local
    /// file these bytes, and for a file taken in parts the part held until now, if these complete
    /// the next one.
    fn hand_on(&mut self, len: usize) -> usize {
        match self.writes {
            StorageWrites::Through => len,
            StorageWrites::InParts => {
                self.collecting += len;
                if self.collecting < MIN_PART_BYTES {
                    return 0;
                }
                std::mem::replace(&mut self.last_part, std::mem::take(&mut self.collecting))
            }
        }
    }
}

/// The [`Storage`] behind one data file's [`OutputFile`], which opens the file's writer as a
/// [`CountingFileWrite`].
///
/// `ParquetWriter` opens its file's writer through the `OutputFile` it is built with, and an
/// `OutputFile` can only be made over a `Storage`. This one serves the one file it was made for,
/// through the `OutputFile` iceberg-rust made for it, and refuses what `ParquetWriter` never does
/// with its file. Serde exists only to satisfy the `Storage` typetag supertraits; Comet never
/// serializes it.
#[derive(Debug, Default, Serialize, Deserialize)]
struct CountedOutput {
    #[serde(skip)]
    file: Option<CountedFile>,
}

#[derive(Debug)]
struct CountedFile {
    output: OutputFile,
    writes: StorageWrites,
    released: Arc<AtomicUsize>,
}

impl CountedOutput {
    /// `output`, its writer counting into `released` the bytes that leave memory.
    fn wrap(output: OutputFile, writes: StorageWrites, released: Arc<AtomicUsize>) -> OutputFile {
        let path = output.location().to_string();
        let file = CountedFile {
            output,
            writes,
            released,
        };
        OutputFile::new(Arc::new(CountedOutput { file: Some(file) }), path)
    }

    fn file(&self, path: &str) -> iceberg::Result<&CountedFile> {
        self.file
            .as_ref()
            .filter(|file| file.output.location() == path)
            .ok_or_else(|| {
                iceberg::Error::new(
                    ErrorKind::Unexpected,
                    format!("{path} is not the data file this output was made for"),
                )
            })
    }

    fn unsupported(operation: &str, path: &str) -> iceberg::Error {
        iceberg::Error::new(
            ErrorKind::FeatureUnsupported,
            format!("{operation} is not supported on the output of data file {path}"),
        )
    }
}

#[async_trait::async_trait]
#[typetag::serde(name = "CometCountedOutputStorage")]
impl Storage for CountedOutput {
    async fn exists(&self, path: &str) -> iceberg::Result<bool> {
        self.file(path)?.output.exists().await
    }

    async fn metadata(&self, path: &str) -> iceberg::Result<FileMetadata> {
        Err(Self::unsupported("metadata", path))
    }

    async fn read(&self, path: &str) -> iceberg::Result<Bytes> {
        Err(Self::unsupported("read", path))
    }

    async fn reader(&self, path: &str) -> iceberg::Result<Box<dyn FileRead>> {
        Err(Self::unsupported("reader", path))
    }

    async fn write(&self, path: &str, _bs: Bytes) -> iceberg::Result<()> {
        Err(Self::unsupported("write", path))
    }

    async fn writer(&self, path: &str) -> iceberg::Result<Box<dyn FileWrite>> {
        let file = self.file(path)?;
        Ok(Box::new(CountingFileWrite {
            inner: file.output.writer().await?,
            storage: HeldByStorage::new(file.writes),
            released: Arc::clone(&file.released),
        }))
    }

    async fn delete(&self, path: &str) -> iceberg::Result<()> {
        // `ParquetWriter` deletes a file it closes without having written a row.
        self.file(path)?.output.delete().await
    }

    async fn delete_prefix(&self, path: &str) -> iceberg::Result<()> {
        Err(Self::unsupported("delete_prefix", path))
    }

    async fn delete_stream(&self, _paths: BoxStream<'static, String>) -> iceberg::Result<()> {
        Err(Self::unsupported("delete_stream", "<stream>"))
    }

    fn new_input(&self, path: &str) -> iceberg::Result<InputFile> {
        Err(Self::unsupported("new_input", path))
    }

    fn new_output(&self, path: &str) -> iceberg::Result<OutputFile> {
        Err(Self::unsupported("new_output", path))
    }
}

/// A data file's writer, counting into `released` the bytes that leave memory as the file hands
/// them to the storage's own writer, `inner`.
///
/// parquet-rs hands a file's bytes on when it flushes a row group: everything it has written
/// since the last flush, except what is still in its write buffer.
struct CountingFileWrite {
    inner: Box<dyn FileWrite>,
    storage: HeldByStorage,
    released: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl FileWrite for CountingFileWrite {
    async fn write(&mut self, bs: Bytes) -> iceberg::Result<()> {
        let len = bs.len();
        self.inner.write(bs).await?;
        self.released
            .fetch_add(self.storage.hand_on(len), Ordering::Relaxed);
        Ok(())
    }

    async fn close(&mut self) -> iceberg::Result<FileMetadata> {
        self.inner.close().await
    }
}

/// [`CometLocationGenerator`] that records every location it hands to a file writer.
///
/// iceberg-rust's writers keep the `DataFile`s they have finalized private until `close`, and
/// have no abort hook, so when a task fails partway through there is no other way to learn which
/// files it created. The recorded locations let `delete_task_files` clean up after a failure the
/// way iceberg-java's `DataWriter.abort()` does.
#[derive(Clone, Debug)]
struct TrackingLocationGenerator {
    inner: CometLocationGenerator,
    locations: Arc<Mutex<Vec<String>>>,
}

impl TrackingLocationGenerator {
    fn new(inner: CometLocationGenerator) -> Self {
        Self {
            inner,
            locations: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn locations(&self) -> Vec<String> {
        self.locations
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }
}

impl LocationGenerator for TrackingLocationGenerator {
    fn generate_location(&self, partition_key: Option<&PartitionKey>, file_name: &str) -> String {
        let location = self.inner.generate_location(partition_key, file_name);
        self.locations
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(location.clone());
        location
    }
}

/// Deletes the tracked files if the write task is dropped before the JVM acknowledges its output.
///
/// A task can end without its future ever observing an error: when the JVM-side input iterator
/// throws, `executePlan` returns that error straight from the JNI batch pull and the JVM then
/// releases the plan, dropping this future mid-flight. The guard turns that drop into the same
/// cleanup the explicit error path performs. It stays armed until the JVM polls past the output
/// batch, after recording the locations in its task-failure listener.
struct AbortOnDrop {
    file_io: FileIO,
    generator: TrackingLocationGenerator,
    armed: bool,
}

impl AbortOnDrop {
    /// Every location the task's writers were handed, in the order they were generated.
    fn locations(&self) -> Vec<String> {
        self.generator.locations()
    }

    /// Give up ownership without deleting: the files are now someone else's responsibility.
    fn disarm(&mut self) {
        self.armed = false;
    }

    /// Delete the tracked files, awaiting completion, and give up ownership. Preferred over the
    /// `Drop` path wherever the failure is observed inside the task's own future, so the deletes
    /// finish before the task reports its error rather than racing the runtime's shutdown.
    ///
    /// Ownership is given up only after the deletes have finished. Clearing `armed` first would
    /// remove the cancellation fallback while deletion is still in progress: if this future is
    /// dropped after one delete has yielded, `Drop` would see a disarmed guard, return
    /// immediately, and leave the remaining files with no owner. Re-deleting a file that the
    /// cancelled run already removed is harmless, since `delete_task_files` is best effort and
    /// logs rather than fails.
    async fn abort(&mut self) {
        delete_task_files(&self.file_io, self.generator.locations()).await;
        self.armed = false;
    }
}

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let locations = self.generator.locations();
        if locations.is_empty() {
            return;
        }
        let file_io = self.file_io.clone();
        match tokio::runtime::Handle::try_current() {
            // Dropped from inside a runtime (the stream was dropped while being polled): the
            // delete cannot block here, so hand it to the runtime.
            Ok(handle) => {
                handle.spawn(async move { delete_task_files(&file_io, locations).await });
            }
            // Dropped from a plain JVM thread (`releasePlan`): run the delete to completion so the
            // files are gone before the task reports its failure.
            Err(_) => match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(runtime) => runtime.block_on(delete_task_files(&file_io, locations)),
                Err(e) => log::warn!(
                    "Could not build a runtime to delete {} data file(s) left by a failed \
                     Iceberg write task: {e}",
                    locations.len()
                ),
            },
        }
    }
}

/// The JVM reads the locations from the single output batch, registers its cleanup listener,
/// and then polls once more to verify that the stream ended. Keep native cleanup armed through
/// that last poll: a cancelled task or a failure decoding the locations before then must still
/// delete the files, even though the output batch was successfully constructed.
fn output_with_cleanup_ack(
    batch: RecordBatch,
    abort_guard: AbortOnDrop,
) -> impl futures::Stream<Item = DFResult<RecordBatch>> + Send {
    futures::stream::unfold(
        (Some(batch), abort_guard),
        |(batch, mut abort_guard)| async move {
            match batch {
                Some(batch) => Some((Ok::<_, DataFusionError>(batch), (None, abort_guard))),
                None => {
                    abort_guard.disarm();
                    None
                }
            }
        },
    )
}

/// Best-effort deletion of every file a failed task attempt created, the native counterpart of
/// iceberg-java's `SparkCleanupUtil.deleteTaskFiles`. Failures are logged rather than returned:
/// the original task failure must stay the one Spark reports, and anything left behind is still
/// invisible to readers and reclaimed by `remove_orphan_files`.
async fn delete_task_files(file_io: &FileIO, locations: Vec<String>) {
    if locations.is_empty() {
        return;
    }
    let mut deleted = 0usize;
    for location in &locations {
        match file_io.delete(location).await {
            Ok(()) => deleted += 1,
            Err(e) => log::warn!(
                "Failed to delete data file {location} left by a failed Iceberg write task: {e}"
            ),
        }
    }
    log::info!(
        "Deleted {deleted} of {} data file(s) left by a failed Iceberg write task",
        locations.len()
    );
}

/// How many rows the rolling writer may take before it re-checks the target file size.
///
/// iceberg-java's `RollingFileWriter` re-checks once every 1000 rows
/// (`RollingFileWriter.ROWS_DIVISOR`), counted per open file, so a JVM-written file overshoots
/// `write.target-file-size-bytes` by less than 1000 rows and every roll lands on a 1000-row
/// boundary. iceberg-rust's `RollingFileWriter` re-checks once per `write` call instead, which here
/// means once per input batch: a task whose rows all arrive in one batch never rolls at all, a file
/// overshoots by up to a whole batch, and the roll point depends on how Spark happened to batch the
/// rows. Handing the writer rows in `ROWS_DIVISOR`-row units (see [`RowPacer`]) restores
/// iceberg-java's grid without changing iceberg-rust.
const ROWS_DIVISOR: usize = 1000;

/// Native Iceberg write operator. Owns the parsed Iceberg schema/spec and the parquet writer
/// properties; at task execution it builds the iceberg-rust writer stack, drains the upstream
/// Arrow stream into it, and emits a single Avro-encoded `Vec<DataFile>` row.
pub struct IcebergWriteExec {
    input: Arc<dyn ExecutionPlan>,
    common: Arc<IcebergWriteCommon>,
    iceberg_schema: IcebergSchemaRef,
    partition_spec: PartitionSpecRef,
    writer_mode: ProtoIcebergWriterMode,
    writer_properties: Arc<WriterProperties>,
    partition_id: Option<i32>,
    task_attempt_id: Option<i64>,
    output_schema: SchemaRef,
    plan_properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl IcebergWriteExec {
    pub fn try_new(input: Arc<dyn ExecutionPlan>, proto: IcebergWrite) -> DFResult<Self> {
        let IcebergWrite {
            common,
            partition_id,
            task_attempt_id,
        } = proto;
        let common = common.ok_or_else(|| {
            DataFusionError::Internal("IcebergWrite missing common payload".into())
        })?;
        let settings = common.parquet_settings.as_ref().ok_or_else(|| {
            DataFusionError::Internal("IcebergWriteCommon missing parquet_settings".into())
        })?;
        let writer_properties = build_writer_properties(settings)?;
        let iceberg_schema = parse_iceberg_schema(&common.iceberg_schema_json)?;
        let partition_spec = parse_partition_spec(&common.partition_spec_json)?;
        let writer_mode = ProtoIcebergWriterMode::try_from(common.writer_mode).map_err(|_| {
            DataFusionError::Internal(format!(
                "Unknown IcebergWriterMode proto value: {}",
                common.writer_mode
            ))
        })?;
        let output_schema = build_output_schema();
        let plan_properties = Self::compute_properties(&input, Arc::clone(&output_schema));
        Ok(Self {
            input,
            common: Arc::new(common),
            iceberg_schema,
            partition_spec,
            writer_mode,
            writer_properties: Arc::new(writer_properties),
            partition_id,
            task_attempt_id,
            output_schema,
            plan_properties,
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }

    fn compute_properties(
        input: &Arc<dyn ExecutionPlan>,
        schema: SchemaRef,
    ) -> Arc<PlanProperties> {
        Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(input.output_partitioning().partition_count()),
            EmissionType::Final,
            Boundedness::Bounded,
        ))
    }
}

impl ExecutionPlan for IcebergWriteExec {
    fn name(&self) -> &str {
        "IcebergWriteExec"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.output_schema)
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.plan_properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        // IcebergWriteExec holds no physical expressions; the write is driven by the input
        // stream and the table's partition spec, so there is nothing to visit here.
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return Err(DataFusionError::Internal(
                "IcebergWriteExec requires exactly one child".into(),
            ));
        }
        Ok(Arc::new(Self {
            input: children.pop().unwrap(),
            common: Arc::clone(&self.common),
            iceberg_schema: Arc::clone(&self.iceberg_schema),
            partition_spec: Arc::clone(&self.partition_spec),
            writer_mode: self.writer_mode,
            writer_properties: Arc::clone(&self.writer_properties),
            partition_id: self.partition_id,
            task_attempt_id: self.task_attempt_id,
            output_schema: Arc::clone(&self.output_schema),
            plan_properties: Arc::clone(&self.plan_properties),
            metrics: self.metrics.clone(),
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let metrics = WriteMetrics::new(&self.metrics, partition);
        let reservation =
            write_consumer(partition, self.writer_mode).register(context.memory_pool());
        let input_stream = self.input.execute(partition, context)?;
        let common = Arc::clone(&self.common);
        let iceberg_schema = Arc::clone(&self.iceberg_schema);
        let partition_spec = Arc::clone(&self.partition_spec);
        let writer_mode = self.writer_mode;
        let writer_properties = Arc::clone(&self.writer_properties);
        let partition_id = self.partition_id;
        let task_attempt_id = self.task_attempt_id;
        let output_schema = Arc::clone(&self.output_schema);

        let task = async move {
            let (data_files, mut abort_guard) = run_write_task(
                input_stream,
                Arc::clone(&common),
                Arc::clone(&iceberg_schema),
                Arc::clone(&partition_spec),
                writer_mode,
                writer_properties.as_ref().clone(),
                partition_id,
                task_attempt_id,
                metrics,
                reservation,
            )
            .await?;
            // The guard is still armed: until the output batch reaches the JVM nothing else knows
            // which files this attempt created, so a failure while packaging it has to delete
            // them here.
            let locations = abort_guard.locations();
            let packaged = async {
                let manifest_bytes = encode_data_files_as_manifest(
                    data_files,
                    iceberg_schema,
                    partition_spec,
                    partition_id,
                    task_attempt_id,
                    &common.operation_id,
                )
                .await?;
                build_output_batch(manifest_bytes, &locations, &output_schema)
            }
            .await;
            match packaged {
                // The JVM registers the locations before polling for EOF. Keep the guard armed
                // until that poll, so dropping the stream during the handoff still cleans up.
                Ok(batch) => Ok::<_, DataFusionError>(output_with_cleanup_ack(batch, abort_guard)),
                Err(e) => {
                    abort_guard.abort().await;
                    Err(e)
                }
            }
        };

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.output_schema),
            futures::stream::once(task).try_flatten(),
        )))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

impl fmt::Debug for IcebergWriteExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IcebergWriteExec")
            .field("metadata_location", &self.common.metadata_location)
            .field("data_location", &self.common.data_location)
            .field("operation_id", &self.common.operation_id)
            .field("writer_mode", &self.writer_mode)
            .field("partition_id", &self.partition_id)
            .field("task_attempt_id", &self.task_attempt_id)
            .finish()
    }
}

impl DisplayAs for IcebergWriteExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "IcebergWriteExec: metadata_location={}, data_location={}, operation_id={}",
            self.common.metadata_location, self.common.data_location, self.common.operation_id
        )
    }
}

/// What a write task reports, surfaced on the JVM exec's SQL metrics by name.
#[derive(Clone, Debug, Default)]
struct WriteMetrics {
    /// Time spent inside the iceberg-rust writer stack (write + close), excluding time spent
    /// waiting on the upstream input stream.
    write_time: Time,
    /// Data files a fanout write closed before the task ended, to give back the memory they held.
    files_closed_early: Count,
}

impl WriteMetrics {
    fn new(metrics: &ExecutionPlanMetricsSet, partition: usize) -> Self {
        Self {
            write_time: MetricBuilder::new(metrics).subset_time("write_time", partition),
            files_closed_early: MetricBuilder::new(metrics)
                .counter("files_closed_early", partition),
        }
    }
}

/// One-shot per-task write coroutine. Builds the iceberg-rust writer stack, decorates each input
/// batch with `PARQUET_FIELD_ID_META_KEY` metadata so iceberg-rust can match Arrow columns to
/// Iceberg field IDs, and routes through `UnpartitionedWriter`/[`FanoutPartitions`]/
/// `ClusteredWriter` depending on `writer_mode`.
///
/// After every batch, `reservation` is resized to what the task's writers hold between batches
/// (see [`InnerWriter::reserve`]), and a fanout write the pool refuses closes partitions early
/// until what is left fits. The other writers cannot close a file early, so a reservation the pool
/// refuses fails the task.
///
/// On success the still-armed [`AbortOnDrop`] is returned along with the data files: the caller
/// owns cleanup until the JVM acknowledges the output after recording its locations.
#[allow(clippy::too_many_arguments)]
async fn run_write_task(
    mut input: SendableRecordBatchStream,
    common: Arc<IcebergWriteCommon>,
    iceberg_schema: IcebergSchemaRef,
    partition_spec: PartitionSpecRef,
    writer_mode: ProtoIcebergWriterMode,
    writer_properties: WriterProperties,
    partition_id: Option<i32>,
    task_attempt_id: Option<i64>,
    metrics: WriteMetrics,
    reservation: MemoryReservation,
) -> DFResult<(Vec<DataFile>, AbortOnDrop)> {
    // The JVM exec wrapper stamps both ids per task; a missing id means the plan template was
    // executed directly, and defaulting would make every task collide on the same file names.
    let partition_id = partition_id.ok_or_else(|| {
        DataFusionError::Internal("IcebergWrite executed without a partition_id".into())
    })?;
    let task_attempt_id = task_attempt_id.ok_or_else(|| {
        DataFusionError::Internal("IcebergWrite executed without a task_attempt_id".into())
    })?;
    let catalog_properties = common
        .catalog_properties
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let file_io = load_file_io(
        &catalog_properties,
        &common.data_location,
        &common.catalog_name,
        AccessMode::Write,
    )?;

    // Resolves the write's partition type once per task, before any data is written, so a spec the
    // location generator could not render fails the task cleanly rather than panicking inside the
    // infallible `LocationGenerator::generate_location`.
    let location_generator = TrackingLocationGenerator::new(
        CometLocationGenerator::try_new(
            common.data_location.clone(),
            &partition_spec,
            &iceberg_schema,
        )
        .map_err(iceberg_err)?,
    );
    let file_name_generator = DefaultFileNameGenerator::new(
        file_name_prefix(partition_id, task_attempt_id, &common.operation_id),
        None,
        DataFileFormat::Parquet,
    );
    // Build the field-id-decorated target schema once per task; every batch is cast against it.
    let target_schema =
        Arc::new(iceberg::arrow::schema_to_arrow_schema(&iceberg_schema).map_err(iceberg_err)?);
    let slicer = RowSlicer::for_schema(&target_schema);
    let nests_floats = target_schema
        .fields()
        .iter()
        .any(|field| float_in_container(field.data_type()));
    let bloom_filter_bytes = bloom_filter_memory_bytes(&writer_properties, &target_schema)?;
    let properties = Arc::new(PartitionProperties::new(DictionaryChooser::try_new(
        writer_properties,
        &target_schema,
    )?));
    let open_files = OpenFileMemory::default();
    let data_file_builder = PartitionWriterBuilder {
        schema: Arc::clone(&iceberg_schema),
        target_file_size: common.target_file_size_bytes as usize,
        file_io: file_io.clone(),
        location_generator: location_generator.clone(),
        file_name_generator,
        properties: Arc::clone(&properties),
        bloom_filter_bytes,
        open_files: open_files.clone(),
        storage: StorageWrites::for_location(&common.data_location),
    };
    let mut abort_guard = AbortOnDrop {
        file_io,
        generator: location_generator,
        armed: true,
    };

    let unpartitioned = partition_spec.is_unpartitioned();
    let splitter = || {
        PartitionSplitter::try_new(
            Arc::clone(&partition_spec),
            Arc::clone(&iceberg_schema),
            slicer,
        )
    };
    let mut writer = match (unpartitioned, writer_mode) {
        (true, ProtoIcebergWriterMode::IcebergWriterUnpartitioned) => InnerWriter::Unpartitioned(
            UnpartitionedWriter::new(data_file_builder),
            PartitionFeed::new(None, slicer),
        ),
        (false, ProtoIcebergWriterMode::IcebergWriterFanout) => {
            InnerWriter::Fanout(FanoutPartitions::new(data_file_builder), splitter()?)
        }
        (false, ProtoIcebergWriterMode::IcebergWriterClustered) => {
            InnerWriter::Clustered(ClusteredWriter::new(data_file_builder), splitter()?, None)
        }
        (actual, mode) => {
            return Err(DataFusionError::Internal(format!(
                "IcebergWrite writer_mode {mode:?} is inconsistent with the partition spec \
                 (unpartitioned={actual})"
            )))
        }
    };

    let outcome = async move {
        while let Some(batch) = input.try_next().await? {
            let mut decorated = decorate_batch_with_field_ids(batch, &target_schema)?;
            if nests_floats {
                decorated = drop_unwritten_values(decorated)?;
            }
            let timer = metrics.write_time.timer();
            writer.write(decorated, &properties).await?;
            let closed = writer
                .reserve(&reservation, &open_files, &properties)
                .await?;
            metrics.files_closed_early.add(closed);
            timer.done();
        }
        let _timer = metrics.write_time.timer();
        writer.close(&properties).await
    }
    .await;
    match outcome {
        // Hand the still-armed guard to the caller: manifest encoding and output-batch
        // construction can still fail, and until the batch reaches the JVM nothing else knows
        // which files this attempt created.
        Ok(data_files) => Ok((data_files, abort_guard)),
        // Whether the input stream, a write, or the close failed, every file this attempt created
        // is orphaned from here on: nothing will commit it, and the retry uses attempt-unique
        // names.
        Err(e) => {
            abort_guard.abort().await;
            Err(e)
        }
    }
}

/// A fanout write: like iceberg-rust's `FanoutWriter`, a data file writer open for every
/// partition the task has written to, except that a partition can be closed before the task ends,
/// to give back the memory it holds. Its next rows then open a new file, with the same properties.
/// `FanoutWriter` keeps its writers private and closes them only all at once, so the fanout path
/// keeps its own.
///
/// iceberg-java's fanout writer keeps every file open until the task ends, its buffers growing on
/// the JVM heap. The native writer's buffers count against the task's memory pool instead, so when
/// the pool refuses them, closing partitions early lets the write finish with more, smaller files
/// rather than fail (see [`InnerWriter::reserve`]).
struct FanoutPartitions {
    builder: PartitionWriterBuilder,
    /// Every partition the task has seen, in the order it first saw them.
    partitions: Vec<FanoutPartition>,
    /// Where each partition value sits in `partitions`.
    index: HashMap<IcebergStruct, usize>,
    /// Bytes the feeds hold back for their dictionary choice, across all partitions. Every
    /// partition stays in `partitions` until the task ends, so the rows they hold back share one
    /// limit: once they reach it, every partition still holding makes its choice from the rows it
    /// has. A task fanning out to many partitions that each get less than a page would otherwise
    /// hold all of its rows back, uncompressed, until it closed.
    ///
    /// Always the sum of the feeds' [`PartitionFeed::held_bytes`], kept in step wherever a feed
    /// changes what it holds back: a push, the release once the limit is reached, and an early
    /// close. `write` checks this in debug builds.
    held_bytes: usize,
    /// The data files of the partitions closed early.
    closed: Vec<DataFile>,
}

/// One partition of a fanout write.
struct FanoutPartition {
    /// What each of the partition's files is opened with: its first, and any it opens after
    /// closing one early.
    key: PartitionKey,
    feed: PartitionFeed,
    /// The writer of the partition's open file, if it has one open.
    writer: Option<PartitionDataFileWriter>,
    /// What the open file holds, as part of the task's [`OpenFileMemory`].
    memory: OpenFileMemory,
    /// The properties the partition's files are written with, taken when its first file opens and
    /// kept for the files it opens after closing one early.
    properties: Option<WriterProperties>,
}

impl FanoutPartition {
    /// What the partition holds: its open file and the rows its feed has not handed over.
    fn bytes(&self) -> usize {
        self.memory.bytes() + self.feed.pending_bytes()
    }

    /// Writes `unit` to the partition's open file, opening one first if it has none.
    async fn write(
        &mut self,
        builder: &PartitionWriterBuilder,
        unit: RecordBatch,
    ) -> iceberg::Result<()> {
        let writer = match self.writer.as_mut() {
            Some(writer) => writer,
            None => {
                let properties = self
                    .properties
                    .get_or_insert_with(|| builder.properties.take(Some(self.key.data())))
                    .clone();
                self.writer.insert(
                    builder
                        .build_with(Some(self.key.clone()), properties, self.memory.clone())
                        .await?,
                )
            }
        };
        writer.write(unit).await
    }

    /// Writes out every row the partition still holds back and closes its file, returning that
    /// file's data files. A file closed at a partial unit ends off iceberg-java's row grid, as the
    /// last file of a task does.
    async fn close(
        &mut self,
        builder: &PartitionWriterBuilder,
        properties: &PartitionProperties,
    ) -> DFResult<Vec<DataFile>> {
        for unit in self.feed.finish(properties)? {
            self.write(builder, unit).await.map_err(iceberg_err)?;
        }
        match self.writer.take() {
            Some(mut writer) => writer.close().await.map_err(iceberg_err),
            None => Ok(Vec::new()),
        }
    }
}

impl FanoutPartitions {
    fn new(builder: PartitionWriterBuilder) -> Self {
        Self {
            builder,
            partitions: Vec::new(),
            index: HashMap::new(),
            held_bytes: 0,
            closed: Vec::new(),
        }
    }

    /// Memory held by the rows waiting in the feeds, for every partition the task has seen.
    fn pending_bytes(&self) -> usize {
        self.partitions
            .iter()
            .map(|partition| partition.feed.pending_bytes())
            .sum()
    }

    /// Writes `batch`, feeding each of its partitions separately.
    async fn write(
        &mut self,
        splitter: &PartitionSplitter,
        batch: &RecordBatch,
        properties: &PartitionProperties,
    ) -> DFResult<()> {
        for (key, part) in splitter.split_groups(batch)? {
            let next = self.partitions.len();
            let i = *self.index.entry(key.data().clone()).or_insert(next);
            if i == next {
                self.partitions.push(FanoutPartition {
                    feed: PartitionFeed::new(Some(key.data().clone()), splitter.slicer),
                    key,
                    writer: None,
                    memory: self.builder.open_files.child(),
                    properties: None,
                });
            }
            let partition = &mut self.partitions[i];
            let held_before = partition.feed.held_bytes();
            let units = partition.feed.push(part, properties)?;
            self.held_bytes = self.held_bytes - held_before + partition.feed.held_bytes();
            for unit in units {
                partition
                    .write(&self.builder, unit)
                    .await
                    .map_err(iceberg_err)?;
            }
        }
        if !properties.chooser.may_hold(self.held_bytes) {
            for partition in &mut self.partitions {
                for unit in partition.feed.release(properties)? {
                    partition
                        .write(&self.builder, unit)
                        .await
                        .map_err(iceberg_err)?;
                }
            }
            self.held_bytes = 0;
        }
        debug_assert_eq!(
            self.held_bytes,
            self.partitions
                .iter()
                .map(|partition| partition.feed.held_bytes())
                .sum::<usize>(),
            "the held-back total drifted from what the feeds hold back"
        );
        Ok(())
    }

    /// The partitions holding memory, as indexes into `partitions`, the most first. Of two holding
    /// as much, the one seen first comes first, so which files a write closes early does not
    /// depend on `HashMap` order. Indexes rather than references, because `reserve` closes each
    /// partition it picks while it walks the ranking, and a close borrows the whole
    /// `FanoutPartitions` mutably.
    fn by_memory(&self) -> Vec<usize> {
        let mut holding: Vec<(usize, usize)> = self
            .partitions
            .iter()
            .enumerate()
            .map(|(i, partition)| (partition.bytes(), i))
            .filter(|&(bytes, _)| bytes > 0)
            .collect();
        holding.sort_unstable_by_key(|&(bytes, i)| (Reverse(bytes), i));
        holding.into_iter().map(|(_, i)| i).collect()
    }

    /// Closes the partition at `i` before the task ends, keeping its data files for the output.
    async fn close_early(&mut self, i: usize, properties: &PartitionProperties) -> DFResult<()> {
        let partition = &mut self.partitions[i];
        self.held_bytes -= partition.feed.held_bytes();
        let data_files = partition.close(&self.builder, properties).await?;
        self.closed.extend(data_files);
        Ok(())
    }

    /// Closes every partition and returns the task's data files in file-path order.
    async fn close(mut self, properties: &PartitionProperties) -> DFResult<Vec<DataFile>> {
        let mut data_files = std::mem::take(&mut self.closed);
        for partition in &mut self.partitions {
            data_files.extend(partition.close(&self.builder, properties).await?);
        }
        // The files come back in the order the partitions closed, which depends on the order the
        // rows arrived in and on which partitions closed early. That order becomes the manifest
        // entry order, then the scan-task order, then the row order of an unordered `SELECT *`,
        // which Iceberg's own
        // `TestMetadataTablesWithPartitionEvolution.testPartitionColumnNamedPartition` compares
        // positionally against what iceberg-java wrote (apache/datafusion-comet#5776).
        //
        // Sorting by path is what makes the task's output reproducible. Path order sorts by
        // partition directory, then by the file name counter within a partition, and needs nothing
        // from the write order. The clustered and unpartitioned writers append in creation order
        // and are already deterministic, so only the fanout path sorts.
        data_files.sort_unstable_by(|a, b| a.file_path().cmp(b.file_path()));
        Ok(data_files)
    }
}

/// Enum-based dispatch over the three partitioning writers, each paired with the
/// [`PartitionFeed`] state that holds a partition's first rows back for its dictionary choice and
/// keeps its rolling writer on iceberg-java's row grid, and the two partitioned ones with the
/// [`PartitionSplitter`] that cuts their input. Each variant takes the same builder so we can keep
/// the type fixed.
#[allow(clippy::large_enum_variant)]
enum InnerWriter {
    Unpartitioned(UnpartitionedWriter<PartitionWriterBuilder>, PartitionFeed),
    /// The fanout writer keeps one file open per partition, so every partition is fed separately.
    Fanout(FanoutPartitions, PartitionSplitter),
    /// The clustered writer closes a partition's file as soon as the next key arrives, so only the
    /// current key's held rows are live; they are written out before the switch.
    Clustered(
        ClusteredWriter<PartitionWriterBuilder>,
        PartitionSplitter,
        Option<(PartitionKey, PartitionFeed)>,
    ),
}

impl InnerWriter {
    /// Memory held by the rows waiting in the feeds: those held back for a dictionary choice, and
    /// up to `ROWS_DIVISOR - 1` rows for the rest of a unit, for every partition the task has
    /// seen, in a fanout write.
    fn pending_bytes(&self) -> usize {
        match self {
            InnerWriter::Unpartitioned(_, feed) => feed.pending_bytes(),
            InnerWriter::Fanout(fanout, _) => fanout.pending_bytes(),
            InnerWriter::Clustered(_, _, live) => {
                live.as_ref().map_or(0, |(_, feed)| feed.pending_bytes())
            }
        }
    }

    /// Resizes `reservation` to what the task's writers hold between batches: the open files'
    /// shares (`open_files`, see [`MeteredParquetWriter`]) and the rows waiting in their
    /// [`PartitionFeed`]s. When the pool refuses, a fanout write writes out and closes its
    /// partitions, the one holding the most first, until what is left fits, and this returns how
    /// many it closed. The unpartitioned and clustered writers hold one file open and cannot close
    /// it early, so the pool's refusal stands. Any other error from a resize fails the task (see
    /// [`is_refusal`]).
    async fn reserve(
        &mut self,
        reservation: &MemoryReservation,
        open_files: &OpenFileMemory,
        properties: &PartitionProperties,
    ) -> DFResult<usize> {
        let mut pending = self.pending_bytes();
        let mut refused = match reservation.try_resize(open_files.bytes() + pending) {
            Ok(()) => return Ok(0),
            Err(e) if is_refusal(&e) => e,
            Err(e) => return Err(e),
        };
        let InnerWriter::Fanout(fanout, _) = self else {
            return Err(refused);
        };
        for (closed, i) in fanout.by_memory().into_iter().enumerate() {
            pending -= fanout.partitions[i].feed.pending_bytes();
            fanout.close_early(i, properties).await?;
            match reservation.try_resize(open_files.bytes() + pending) {
                Ok(()) => return Ok(closed + 1),
                Err(e) if is_refusal(&e) => refused = e,
                Err(e) => return Err(e),
            }
        }
        // Not reached: everything a fanout write reserves belongs to one of its partitions, so
        // once every partition holding memory is closed the resize is down to nothing, which the
        // pool cannot refuse.
        Err(refused)
    }

    /// Writes `batch` through the writer this task built, in the [`ROWS_DIVISOR`]-row units the
    /// rolling writer needs to re-check the target file size on iceberg-java's cadence. Rows are
    /// fed after partition splitting, so each partition's dictionary choice is made from its own
    /// rows, and each partition's file is measured against its own row count the way the JVM
    /// writer measures it.
    async fn write(
        &mut self,
        batch: RecordBatch,
        properties: &PartitionProperties,
    ) -> DFResult<()> {
        match self {
            InnerWriter::Unpartitioned(w, feed) => {
                for unit in feed.push(batch, properties)? {
                    w.write(unit).await.map_err(iceberg_err)?;
                }
                Ok(())
            }
            InnerWriter::Fanout(fanout, splitter) => {
                fanout.write(splitter, &batch, properties).await
            }
            InnerWriter::Clustered(w, splitter, live) => {
                for (key, part) in splitter.split_runs(&batch)? {
                    // A new key closes the previous partition's file, so its held rows have to go
                    // out first -- and neither its row grid nor its dictionary choice carries over
                    // to the new partition.
                    if let Some((open, mut feed)) =
                        live.take_if(|(open, _)| open.data() != key.data())
                    {
                        for unit in feed.finish(properties)? {
                            w.write(open.clone(), unit)
                                .await
                                .map_err(|e| clustered_write_err(e, &open, splitter))?;
                        }
                    }
                    let (_, feed) = live.get_or_insert_with(|| {
                        (
                            key.clone(),
                            PartitionFeed::new(Some(key.data().clone()), splitter.slicer),
                        )
                    });
                    for unit in feed.push(part, properties)? {
                        w.write(key.clone(), unit)
                            .await
                            .map_err(|e| clustered_write_err(e, &key, splitter))?;
                    }
                }
                Ok(())
            }
        }
    }

    /// Hands over whatever rows are still waiting, then closes. iceberg-java's writer does the
    /// same at close: the leftovers land in the file that is open at that point, unless the
    /// pending target-size check rolls first -- exactly as they would have on the JVM path.
    async fn close(self, properties: &PartitionProperties) -> DFResult<Vec<DataFile>> {
        match self {
            InnerWriter::Unpartitioned(mut w, mut feed) => {
                for unit in feed.finish(properties)? {
                    w.write(unit).await.map_err(iceberg_err)?;
                }
                w.close().await.map_err(iceberg_err)
            }
            InnerWriter::Fanout(fanout, _) => fanout.close(properties).await,
            InnerWriter::Clustered(mut w, splitter, live) => {
                if let Some((key, mut feed)) = live {
                    // Feeding defers a partition's rows to here, so the unclustered-input
                    // rejection can surface at close rather than during `write`. It still has to
                    // read as iceberg-java's error.
                    for unit in feed.finish(properties)? {
                        w.write(key.clone(), unit)
                            .await
                            .map_err(|e| clustered_write_err(e, &key, &splitter))?;
                    }
                }
                w.close().await.map_err(iceberg_err)
            }
        }
    }
}

// --- helpers -------------------------------------------------------------

/// The consumer that a task's writer reserves through, one for the whole task however many files it
/// opens. A fanout write answers a refused resize by closing partitions early (see
/// [`InnerWriter::reserve`]), which gives the memory back, so the pool treats it as a consumer
/// that can spill: it limits it to a share, and the task's other consumers that can spill, such as
/// a sort, are not left with less because the write grew. The unpartitioned and clustered writers
/// keep their one file open, so a refusal fails the task and the pool must not hold them to a
/// share.
fn write_consumer(partition: usize, writer_mode: ProtoIcebergWriterMode) -> MemoryConsumer {
    MemoryConsumer::new(format!("IcebergWriteExec[{partition}]"))
        .with_can_spill(writer_mode == ProtoIcebergWriterMode::IcebergWriterFanout)
}

/// Whether `e`, from resizing a reservation, is the pool refusing the memory, which every pool
/// reports as `ResourcesExhausted` and a fanout write answers by closing partitions early. A pool
/// backed by Spark can also fail a resize with an exception Spark threw: a spill of another
/// consumer that failed, or the `InterruptedException` of a task killed while it waited for
/// memory. That comes back as another kind of error and has to fail the task. Closing partitions
/// would swallow it, because once the resize is down to a shrink it no longer calls Spark.
fn is_refusal(e: &DataFusionError) -> bool {
    matches!(e.find_root(), DataFusionError::ResourcesExhausted(_))
}

fn parse_iceberg_schema(json: &str) -> DFResult<IcebergSchemaRef> {
    let schema: IcebergSchema = serde_json::from_str(json).map_err(|e| {
        DataFusionError::Internal(format!("Failed to parse iceberg schema JSON: {e}"))
    })?;
    // iceberg-java writes no column for a top-level `unknown` field.
    let fields = schema.as_struct().fields();
    let kept: Vec<_> = fields
        .iter()
        .filter(|f| *f.field_type != Type::Primitive(PrimitiveType::Unknown))
        .cloned()
        .collect();
    if kept.len() == fields.len() {
        return Ok(Arc::new(schema));
    }
    let schema = IcebergSchema::builder()
        .with_schema_id(schema.schema_id())
        .with_identifier_field_ids(schema.identifier_field_ids())
        .with_fields(kept)
        .build()
        .map_err(|e| DataFusionError::Internal(format!("Failed to prune iceberg schema: {e}")))?;
    Ok(Arc::new(schema))
}

fn parse_partition_spec(json: &str) -> DFResult<PartitionSpecRef> {
    let spec: PartitionSpec = serde_json::from_str(json).map_err(|e| {
        DataFusionError::Internal(format!("Failed to parse partition spec JSON: {e}"))
    })?;
    Ok(Arc::new(spec))
}

fn iceberg_err(e: iceberg::Error) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}

/// iceberg-java's `ClusteredWriter` preamble, copied verbatim from
/// `core/src/main/java/org/apache/iceberg/io/ClusteredWriter.java`. Applications catch that
/// writer's `IllegalStateException` and match on this text -- Iceberg's own
/// `TestRequiredDistributionAndOrdering` does both -- so the native writer reproduces it instead
/// of surfacing iceberg-rust's differently worded error.
const NOT_CLUSTERED_ROWS_ERROR_MSG_TEMPLATE: &str = "Incoming records violate the writer \
     assumption that records are clustered by spec and by partition within each spec. Either \
     cluster the incoming records or switch to fanout writers.\n\
     Encountered records that belong to already closed files:\n";

/// The message iceberg-rust's `ClusteredWriter` raises for the same condition.
const UNSORTED_INPUT_MESSAGE_PREFIX: &str = "The input is not sorted!";

/// Restates iceberg-rust's unclustered-input failure as iceberg-java's, passing every other
/// failure through unchanged.
///
/// Leaving `ClusteredWriter` as the sole judge of whether the input is clustered means coupling to
/// its message text, which is the cheaper of the two couplings available: re-deriving the
/// condition here would need a copy of the writer's closed-partition bookkeeping, and because that
/// copy would fire first, no test could catch it drifting from the original. A wording change
/// upstream instead makes `clustered_write_rejects_unclustered_input_like_iceberg_java` fail, since
/// that test drives the real writer.
fn clustered_write_err(
    e: iceberg::Error,
    key: &PartitionKey,
    splitter: &PartitionSplitter,
) -> DataFusionError {
    if e.kind() == ErrorKind::Unexpected && e.message().starts_with(UNSORTED_INPUT_MESSAGE_PREFIX) {
        not_clustered_error(key, splitter.calculator.partition_type())
    } else {
        iceberg_err(e)
    }
}

/// The error iceberg-java's `ClusteredWriter.write` raises when a closed partition is revisited,
/// down to the `partition '<path>' in spec <spec>` context. Only the partition branch of that
/// check is reachable here: a task writes through a single output spec, so the spec can never
/// change mid-stream.
///
/// The path comes from the same Java-compatible renderer that names the data directories, not from
/// `PartitionKey::to_path`: iceberg-rust hex-encodes binary where iceberg-java base64-encodes it,
/// and panics outright on a pre-epoch `timestamptz` with a sub-second part.
fn not_clustered_error(key: &PartitionKey, partition_type: &StructType) -> DataFusionError {
    DataFusionError::from(CometError::IllegalState(format!(
        "{NOT_CLUSTERED_ROWS_ERROR_MSG_TEMPLATE}partition '{}' in spec {}",
        partition_to_path(partition_type, key),
        format_partition_spec(key.spec())
    )))
}

/// Renders a partition spec the way iceberg-java's `PartitionSpec.toString` and
/// `PartitionField.toString` do, so the error context matches character for character.
fn format_partition_spec(spec: &PartitionSpec) -> String {
    let fields: String = spec
        .fields()
        .iter()
        .map(|field| {
            format!(
                "\n  {}: {}: {}({})",
                field.field_id, field.name, field.transform, field.source_id
            )
        })
        .collect();
    if fields.is_empty() {
        "[]".to_string()
    } else {
        format!("[{fields}\n]")
    }
}

/// The per-task output: the V2 data manifest the JVM decodes into `DataFile`s, plus the plain
/// list of locations the task's writers were handed.
///
/// The locations are redundant with the manifest, and deliberately so: they let the JVM take
/// cleanup ownership of the written files with a `ByteBuffer` walk, before it runs the far more
/// allocation-hungry Avro decode that recovers the `DataFile`s. A failure in that decode would
/// otherwise leave files that only the failed decode could have named. See `decodeLocations` and
/// `WrittenFileCleanup` on the JVM side (`CometIcebergWriteExec`).
fn build_output_schema() -> SchemaRef {
    Arc::new(ArrowSchema::new(vec![
        Field::new("iceberg_manifest", DataType::Binary, false),
        Field::new("written_file_locations", DataType::Binary, false),
    ]))
}

/// Align an input batch with the field-id-decorated target schema by casting each column. The
/// caller is responsible for building `target_schema` once per task via
/// `iceberg::arrow::schema_to_arrow_schema` — it carries `PARQUET_FIELD_ID_META_KEY` on every
/// nested field, and `arrow::compute::cast` rebuilds the column structure to match while
/// reusing data buffers. This is the same conformance step the iceberg-rust DataFusion
/// integration gets for free from DataFusion's `INSERT INTO` planner.
fn decorate_batch_with_field_ids(
    batch: RecordBatch,
    target_schema: &SchemaRef,
) -> DFResult<RecordBatch> {
    // `unknown` columns arrive as Null; `parse_iceberg_schema` dropped their fields.
    let columns: Vec<&ArrayRef> = batch
        .columns()
        .iter()
        .filter(|c| c.data_type() != &DataType::Null)
        .collect();
    if columns.len() != target_schema.fields().len() {
        return Err(DataFusionError::Plan(format!(
            "Iceberg write column count mismatch: arrow batch has {} columns but schema has {}",
            columns.len(),
            target_schema.fields().len()
        )));
    }
    // safe:false so a lossy type divergence fails the task instead of writing silent NULLs.
    let cast_options = arrow::compute::CastOptions {
        safe: false,
        ..Default::default()
    };
    let casted: Vec<ArrayRef> = columns
        .into_iter()
        .zip(target_schema.fields().iter())
        .map(|(col, target)| {
            arrow::compute::cast_with_options(col, target.data_type(), &cast_options)
        })
        .collect::<Result<_, _>>()
        .map_err(DataFusionError::from)?;
    RecordBatch::try_new(Arc::clone(target_schema), casted).map_err(DataFusionError::from)
}

fn file_name_prefix(partition_id: i32, task_attempt_id: i64, operation_id: &str) -> String {
    format!("{partition_id:05}-{task_attempt_id:05}-{operation_id}")
}

/// Splits each batch by partition value for the two partitioned writers, computing the values
/// once per batch with Comet's [`PartitionValueCalculator`].
///
/// This replaces iceberg-rust's `RecordBatchPartitionSplitter`, which computes the values with
/// iceberg-rust's own transforms -- they turn a `year` or `month` past `chrono`'s calendar into a
/// NULL (apache/datafusion-comet#6145) and put some pre-epoch timestamps in a different time
/// partition from iceberg-java (apache/datafusion-comet#6426) -- and groups rows through a
/// HashMap, which emits parts in unspecified order.
struct PartitionSplitter {
    calculator: PartitionValueCalculator,
    partition_spec: PartitionSpecRef,
    schema: IcebergSchemaRef,
    slicer: RowSlicer,
}

impl PartitionSplitter {
    fn try_new(
        partition_spec: PartitionSpecRef,
        schema: IcebergSchemaRef,
        slicer: RowSlicer,
    ) -> DFResult<Self> {
        Ok(Self {
            calculator: PartitionValueCalculator::try_new(&partition_spec, &schema)
                .map_err(iceberg_err)?,
            partition_spec,
            schema,
            slicer,
        })
    }

    /// `batch`'s rows as contiguous runs of equal partition value, in batch order, each as
    /// `(value, first row, row count)`. The transforms run once per batch.
    fn runs(&self, batch: &RecordBatch) -> DFResult<Vec<(IcebergStruct, usize, usize)>> {
        let partition_array = self.calculator.calculate(batch).map_err(iceberg_err)?;
        let literals = arrow_struct_to_literal(&partition_array, self.calculator.partition_type())
            .map_err(iceberg_err)?;
        let mut runs: Vec<(IcebergStruct, usize, usize)> = Vec::new();
        for (row, literal) in literals.into_iter().enumerate() {
            let value = match literal {
                Some(Literal::Struct(value)) => value,
                other => {
                    return Err(DataFusionError::Internal(format!(
                        "partition value is not a struct literal: {other:?}"
                    )))
                }
            };
            match runs.last_mut() {
                Some((current, _, len)) if *current == value => *len += 1,
                _ => runs.push((value, row, 1)),
            }
        }
        Ok(runs)
    }

    /// Splits `batch` into its runs, in batch order, for the clustered writer.
    ///
    /// `ClusteredWriter` hard-errors when a closed partition is revisited, so the clustered path
    /// needs the batch's own (partition-clustered) order back. Splitting on run boundaries
    /// preserves that order by construction. Input that is not actually clustered yields multiple
    /// runs with the same key and surfaces the same `ClusteredWriter` error a grouping splitter
    /// would have produced.
    fn split_runs(&self, batch: &RecordBatch) -> DFResult<Vec<(PartitionKey, RecordBatch)>> {
        // A single-run batch (the common case: one partition per task batch) is the whole batch,
        // which `RowSlicer::slice` hands back as-is.
        self.runs(batch)?
            .into_iter()
            .map(|(value, start, len)| {
                let part = self.slicer.slice(batch, start, len)?;
                Ok((self.partition_key(value), part))
            })
            .collect()
    }

    /// Splits `batch` into one part per distinct partition value, in order of first appearance,
    /// for the fanout writer.
    ///
    /// Rows are grouped a run at a time, so input that arrives clustered costs one hash per run.
    /// Every part can wait in its partition's pacer after this batch is gone, so it is gathered
    /// into arrays of its own, as [`RowSlicer::detach`] does, unless it is the whole batch.
    fn split_groups(&self, batch: &RecordBatch) -> DFResult<Vec<(PartitionKey, RecordBatch)>> {
        let mut groups: Vec<(IcebergStruct, Vec<(usize, usize)>)> = Vec::new();
        let mut group_of: HashMap<IcebergStruct, usize> = HashMap::new();
        for (value, start, len) in self.runs(batch)? {
            match group_of.get(&value) {
                Some(&group) => groups[group].1.push((start, len)),
                None => {
                    group_of.insert(value.clone(), groups.len());
                    groups.push((value, vec![(start, len)]));
                }
            }
        }
        groups
            .into_iter()
            .map(|(value, runs)| {
                let part = match runs.as_slice() {
                    [(start, len)] => self.slicer.detach(batch, *start, *len)?,
                    _ => {
                        let rows = runs
                            .iter()
                            .flat_map(|&(start, len)| start as u32..(start + len) as u32);
                        arrow::compute::take_record_batch(
                            batch,
                            &UInt32Array::from_iter_values(rows),
                        )?
                    }
                };
                Ok((self.partition_key(value), part))
            })
            .collect()
    }

    // `PartitionKey::new` takes its `PartitionSpec` by value (`copy_with_data` clones too), so
    // one spec clone per run is the floor with the current iceberg-rust API.
    fn partition_key(&self, value: IcebergStruct) -> PartitionKey {
        PartitionKey::new(
            self.partition_spec.as_ref().clone(),
            Arc::clone(&self.schema),
            value,
        )
    }
}

/// Cuts contiguous row ranges out of a batch: the partition runs the clustered writer needs, and
/// the [`ROWS_DIVISOR`]-row pieces the rolling writer needs.
///
/// A zero-copy `RecordBatch::slice` is the cheap way to cut a range, but it is only exact when
/// the parquet writer's NaN-count visitor sees every float through the slice. The visitor reaches
/// list elements and map entries through `list_array.values()` / `map_array.entries()`, which
/// ignore the parent's offset window, so a sliced `list<float>` column would have every NaN in
/// the batch counted once per range cut from it -- and since the JVM carries the native writer's
/// NaN counts into the manifest, a `nan_value_count` that reaches `record_count` makes Iceberg's
/// metrics evaluator prune the file from ordinary comparison predicates. Struct children are
/// safe, because `StructArray::slice` slices them, so the only schemas that need the fix are the
/// ones with a float or double under a list or map; those ranges go through `take`, which gathers
/// the referenced children into fresh compacted arrays.
///
/// A range that covers its whole batch is handed on as-is, which is exact only if the batch itself
/// spans its children. A batch can arrive already sliced, for example from a `GlobalLimitExec`
/// whose `OFFSET` hands on `batch.slice(skip, n)`, but [`drop_unwritten_values`] has gathered its
/// columns that nest a float before it gets here.
#[derive(Clone, Copy)]
struct RowSlicer {
    gather: bool,
}

impl RowSlicer {
    /// `schema` is the field-id-decorated target schema every batch is cast to, so this decision
    /// is made once per task rather than per batch.
    fn for_schema(schema: &ArrowSchema) -> Self {
        Self {
            gather: schema
                .fields()
                .iter()
                .any(|field| float_under_list_or_map(field.data_type())),
        }
    }

    fn slice(&self, batch: &RecordBatch, offset: usize, len: usize) -> DFResult<RecordBatch> {
        if offset == 0 && len == batch.num_rows() {
            return Ok(batch.clone());
        }
        if self.gather {
            gather_rows(batch, offset, len)
        } else {
            Ok(batch.slice(offset, len))
        }
    }

    /// Cuts a range that outlives the batch it came from, because it is waiting for the rows that
    /// complete its unit. Always gathers: a zero-copy slice would pin every buffer of its parent
    /// batch for the wait, and a partition that receives a handful of rows per batch would pin one
    /// parent per batch until its unit fills.
    fn detach(&self, batch: &RecordBatch, offset: usize, len: usize) -> DFResult<RecordBatch> {
        if offset == 0 && len == batch.num_rows() {
            // The range is the whole batch, so it pins nothing beyond the rows it holds.
            return Ok(batch.clone());
        }
        gather_rows(batch, offset, len)
    }
}

fn gather_rows(batch: &RecordBatch, offset: usize, len: usize) -> DFResult<RecordBatch> {
    let indices = UInt32Array::from_iter_values(offset as u32..(offset + len) as u32);
    arrow::compute::take_record_batch(batch, &indices).map_err(DataFusionError::from)
}

/// Hands one iceberg-rust writer exactly [`ROWS_DIVISOR`] rows at a time, so the rolling writer
/// underneath re-checks the target file size on the same row boundaries iceberg-java's
/// `RollingFileWriter` checks on -- multiples of 1000 rows since the current file opened -- however
/// Spark happened to batch the rows.
///
/// Pacing, rather than just cutting each batch up, is what makes the roll point independent of the
/// batch shape: a task fed 800-row batches would otherwise be offered a boundary every 800 rows
/// and roll into 800-row files where the JVM writer produces 1000-row ones. Rows left over from a
/// batch wait here for the rows that complete their unit, so at most `ROWS_DIVISOR - 1` rows per
/// open file are held back.
struct RowPacer {
    slicer: RowSlicer,
    /// Rows handed in but not yet handed over; fewer than [`ROWS_DIVISOR`] in total.
    pending: Vec<RecordBatch>,
    pending_rows: usize,
    /// Memory held by `pending`.
    pending_bytes: usize,
}

impl RowPacer {
    fn new(slicer: RowSlicer) -> Self {
        Self {
            slicer,
            pending: Vec::new(),
            pending_rows: 0,
            pending_bytes: 0,
        }
    }

    /// The complete units `batch` makes available, in row order. Whatever does not fill a unit is
    /// held for the next call.
    fn push(&mut self, batch: RecordBatch) -> DFResult<Vec<RecordBatch>> {
        debug_assert!(
            self.pending_rows < ROWS_DIVISOR,
            "a complete unit was left pending"
        );
        let rows = batch.num_rows();
        let mut units = Vec::with_capacity((self.pending_rows + rows) / ROWS_DIVISOR);
        let mut offset = 0;
        while self.pending_rows + (rows - offset) >= ROWS_DIVISOR {
            let len = ROWS_DIVISOR - self.pending_rows;
            let piece = self.slicer.slice(&batch, offset, len)?;
            offset += len;
            units.push(self.drain_pending_into(piece)?);
        }
        if offset < rows {
            let rest = self.slicer.detach(&batch, offset, rows - offset)?;
            self.pending_rows += rest.num_rows();
            self.pending_bytes += rest.get_array_memory_size();
            self.pending.push(rest);
        }
        Ok(units)
    }

    /// The rows still waiting, if any, so a close does not lose them.
    fn flush(&mut self) -> DFResult<Option<RecordBatch>> {
        if self.pending_rows == 0 {
            return Ok(None);
        }
        self.concat_pending().map(Some)
    }

    /// Completes a unit from the held rows plus `piece`, which together are exactly
    /// [`ROWS_DIVISOR`] rows.
    fn drain_pending_into(&mut self, piece: RecordBatch) -> DFResult<RecordBatch> {
        if self.pending.is_empty() {
            debug_assert_eq!(self.pending_rows, 0, "no held rows but a non-zero count");
            return Ok(piece);
        }
        self.pending.push(piece);
        self.concat_pending()
    }

    fn concat_pending(&mut self) -> DFResult<RecordBatch> {
        self.pending_rows = 0;
        self.pending_bytes = 0;
        if self.pending.len() == 1 {
            return Ok(self.pending.pop().expect("pending has one batch"));
        }
        let schema = self.pending[0].schema();
        let unit = arrow::compute::concat_batches(&schema, &self.pending)
            .map_err(DataFusionError::from)?;
        self.pending.clear();
        Ok(unit)
    }
}

/// One partition's rows on their way to its writer.
///
/// The partition's first rows are held back until they make up the first data page of every
/// column, or the partition runs out of rows, so that its dictionary choice sees what parquet-mr's
/// would. The choice is recorded before any row reaches the writer, since the first write opens
/// the partition's writer with it. From then on rows are paced by a [`RowPacer`]. Holding rows back
/// does not move a roll point: the rolling writer receives the same units, cut at the same rows and
/// in the same order, only later.
///
/// Held batches are kept as they arrive. The fanout splitter's parts are already copies, and only
/// the live partition of a clustered write holds any, so the slices it holds pin at most the input
/// batches that one partition's first page spans.
struct PartitionFeed {
    /// The partition value, or `None` for the whole task of an unpartitioned write.
    partition: Option<IcebergStruct>,
    pacer: RowPacer,
    /// The rows held back while the choice is pending, or `None` once it is made.
    held: Option<HeldRows>,
}

#[derive(Default)]
struct HeldRows {
    batches: Vec<RecordBatch>,
    rows: usize,
    bytes: usize,
}

impl PartitionFeed {
    fn new(partition: Option<IcebergStruct>, slicer: RowSlicer) -> Self {
        Self {
            partition,
            pacer: RowPacer::new(slicer),
            held: Some(HeldRows::default()),
        }
    }

    /// Memory taken by the rows held back.
    fn held_bytes(&self) -> usize {
        self.held.as_ref().map_or(0, |held| held.bytes)
    }

    /// Memory taken by every row the feed has not handed to the writer: those held back for the
    /// dictionary choice and those waiting in the pacer for the rest of their unit.
    fn pending_bytes(&self) -> usize {
        self.held_bytes() + self.pacer.pending_bytes
    }

    /// The complete units `batch` makes available, in row order.
    fn push(
        &mut self,
        batch: RecordBatch,
        properties: &PartitionProperties,
    ) -> DFResult<Vec<RecordBatch>> {
        let Some(held) = &mut self.held else {
            return self.pacer.push(batch);
        };
        held.rows += batch.num_rows();
        held.bytes += batch.get_array_memory_size();
        held.batches.push(batch);
        if properties.chooser.wants_more(held.rows, held.bytes) {
            return Ok(Vec::new());
        }
        self.release(properties)
    }

    /// Every row still waiting, as the units it makes up followed by any partial unit, so a close
    /// or a partition switch does not lose it. A partition that never filled a first page makes
    /// its choice from the rows it has.
    fn finish(&mut self, properties: &PartitionProperties) -> DFResult<Vec<RecordBatch>> {
        let mut units = self.release(properties)?;
        units.extend(self.pacer.flush()?);
        Ok(units)
    }

    /// Makes the choice from the held rows, if it is still pending, and hands them to the pacer,
    /// returning the complete units they make up.
    fn release(&mut self, properties: &PartitionProperties) -> DFResult<Vec<RecordBatch>> {
        let Some(held) = self.held.take() else {
            return Ok(Vec::new());
        };
        properties.choose(&self.partition, &held.batches);
        let mut units = Vec::new();
        for batch in held.batches {
            units.extend(self.pacer.push(batch)?);
        }
        Ok(units)
    }
}

/// `true` when `data_type` puts a float or double under a list or map, where a slice's offset
/// window is invisible to iceberg-rust's NaN-count visitor.
fn float_under_list_or_map(data_type: &DataType) -> bool {
    match data_type {
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::FixedSizeList(field, _) => contains_float(field.data_type()),
        DataType::Map(entries, _) => contains_float(entries.data_type()),
        DataType::Struct(fields) => fields
            .iter()
            .any(|field| float_under_list_or_map(field.data_type())),
        _ => false,
    }
}

/// `true` when `data_type` is, or nests, a float or double. `Float16` is unreachable from an
/// Iceberg schema and is listed only so a future half-float stays on the safe side.
fn contains_float(data_type: &DataType) -> bool {
    match data_type {
        DataType::Float16 | DataType::Float32 | DataType::Float64 => true,
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::FixedSizeList(field, _) => contains_float(field.data_type()),
        DataType::Map(entries, _) => contains_float(entries.data_type()),
        DataType::Struct(fields) => fields.iter().any(|field| contains_float(field.data_type())),
        _ => false,
    }
}

/// `true` when `data_type` nests a float or double inside a struct, list or map.
fn float_in_container(data_type: &DataType) -> bool {
    !matches!(
        data_type,
        DataType::Float16 | DataType::Float32 | DataType::Float64
    ) && contains_float(data_type)
}

/// Rebuilds the columns of `batch` that nest a float or double so they hold nothing Parquet does
/// not write. iceberg-rust's NaN-count visitor reads each child array whole and with only the
/// child's own validity, so it also counts a NaN under a NULL struct, under a NULL list or map
/// entry that still points at elements, or outside a sliced list's or map's offset window. Parquet
/// writes none of them, and the JVM carries the native NaN counts into the manifest. `nullif`
/// leaves both kinds of NULL parent in place, and Comet runs `IF(cond, col, NULL)` over a nested
/// column through it.
/// See https://github.com/apache/datafusion-comet/issues/6562.
fn drop_unwritten_values(batch: RecordBatch) -> DFResult<RecordBatch> {
    let columns = batch
        .columns()
        .iter()
        .map(drop_unwritten)
        .collect::<DFResult<Vec<_>>>()?;
    if columns
        .iter()
        .zip(batch.columns())
        .all(|(column, original)| Arc::ptr_eq(column, original))
    {
        return Ok(batch);
    }
    RecordBatch::try_new(batch.schema(), columns).map_err(DataFusionError::from)
}

/// `array` without the values Parquet does not write: a struct's fields are NULL wherever the
/// struct is, and a list or map keeps only the elements its non-NULL entries point at, at every
/// depth. Only containers that nest a float are rebuilt, and an array with nothing to drop is
/// handed back as-is. `iceberg::arrow::schema_to_arrow_schema` nests nothing but structs, lists
/// and maps, so any other container is handed back as-is too.
fn drop_unwritten(array: &ArrayRef) -> DFResult<ArrayRef> {
    if !contains_float(array.data_type()) {
        return Ok(Arc::clone(array));
    }
    let rebuilt: ArrayRef = match array.data_type() {
        DataType::Struct(fields) => {
            let parent = array.as_struct();
            let mut changed = false;
            let mut children = Vec::with_capacity(fields.len());
            for child in parent.columns() {
                let written = drop_unwritten(&null_under(child, parent.nulls())?)?;
                changed |= !Arc::ptr_eq(&written, child);
                children.push(written);
            }
            if !changed {
                return Ok(Arc::clone(array));
            }
            Arc::new(StructArray::try_new(
                fields.clone(),
                children,
                parent.nulls().cloned(),
            )?)
        }
        DataType::List(field) => {
            let list = array.as_list::<i32>();
            let Some((offsets, values)) =
                written_elements(list.offsets(), list.nulls(), list.values())?
            else {
                return Ok(Arc::clone(array));
            };
            Arc::new(ListArray::try_new(
                Arc::clone(field),
                offsets,
                values,
                list.nulls().cloned(),
            )?)
        }
        DataType::Map(field, ordered) => {
            let map = array.as_map();
            let entries: ArrayRef = Arc::new(map.entries().clone());
            let Some((offsets, entries)) = written_elements(map.offsets(), map.nulls(), &entries)?
            else {
                return Ok(Arc::clone(array));
            };
            Arc::new(MapArray::try_new(
                Arc::clone(field),
                offsets,
                entries.as_struct().clone(),
                map.nulls().cloned(),
                *ordered,
            )?)
        }
        _ => return Ok(Arc::clone(array)),
    };
    Ok(rebuilt)
}

/// `child` with a NULL wherever its struct is NULL. A child that is NULL there already, or that
/// nests no float, is handed back as-is.
fn null_under(child: &ArrayRef, parent: Option<&NullBuffer>) -> DFResult<ArrayRef> {
    let Some(parent) = parent.filter(|parent| parent.null_count() > 0) else {
        return Ok(Arc::clone(child));
    };
    if !contains_float(child.data_type()) || child.nulls().is_some_and(|own| own.contains(parent)) {
        return Ok(Arc::clone(child));
    }
    let nulls = NullBuffer::union(child.nulls(), Some(parent));
    let data = child.to_data().into_builder().nulls(nulls).build()?;
    Ok(make_array(data))
}

/// A list's or map's elements with nothing Parquet does not write, as fresh offsets and a fresh
/// child, or `None` when the child holds nothing else already. Each entry keeps its elements, with
/// what is unwritten under them dropped too, unless it is NULL, which then points at none. So a
/// sliced list or map no longer reaches past its offset window either.
fn written_elements(
    offsets: &OffsetBuffer<i32>,
    nulls: Option<&NullBuffer>,
    values: &ArrayRef,
) -> DFResult<Option<(OffsetBuffer<i32>, ArrayRef)>> {
    let entries = offsets.len() - 1;
    let is_null = |entry: usize| nulls.is_some_and(|nulls| nulls.is_null(entry));
    let compact = offsets[0] == 0
        && offsets[entries] as usize == values.len()
        && !(0..entries).any(|entry| is_null(entry) && offsets[entry] != offsets[entry + 1]);
    if compact {
        let written = drop_unwritten(values)?;
        if Arc::ptr_eq(&written, values) {
            return Ok(None);
        }
        return Ok(Some((offsets.clone(), written)));
    }
    let mut indices = Vec::with_capacity(values.len());
    let lengths: Vec<usize> = (0..entries)
        .map(|entry| {
            if is_null(entry) {
                return 0;
            }
            let (start, end) = (offsets[entry] as u32, offsets[entry + 1] as u32);
            indices.extend(start..end);
            (end - start) as usize
        })
        .collect();
    let gathered = arrow::compute::take(values.as_ref(), &UInt32Array::from(indices), None)?;
    Ok(Some((
        OffsetBuffer::from_lengths(lengths),
        drop_unwritten(&gathered)?,
    )))
}

/// Serialise the produced data files as an in-memory Iceberg V2 data manifest, then read the
/// manifest bytes back out. The JVM side decodes these bytes with `ManifestFiles.read(...)` to
/// recover the `DataFile`s.
///
/// The manifest entries carry a placeholder `snapshot_id` (`None` -> `UNASSIGNED_SNAPSHOT_ID =
/// -1`) and a placeholder `sequence_number` of `0`. Neither is meaningful here: the JVM ignores
/// the entry-level fields and only consumes the embedded `DataFile`s, which the driver later
/// re-stamps with the real snapshot id during `BatchWrite.commit`.
async fn encode_data_files_as_manifest(
    data_files: Vec<DataFile>,
    iceberg_schema: IcebergSchemaRef,
    partition_spec: PartitionSpecRef,
    partition_id: Option<i32>,
    task_attempt_id: Option<i64>,
    operation_id: &str,
) -> DFResult<Vec<u8>> {
    // The manifest is assembled entirely in-process via the `memory` scheme, so the credential
    // dispatch key / access mode are inert here. Each opendal memory backend owns a fresh
    // in-process store (no process-global state), so the manifest bytes are freed when this
    // `FileIO` drops at function return.
    let memory_io = load_file_io(&HashMap::new(), "memory:///", "", AccessMode::Write)?;
    let path = format!(
        "memory:///comet-manifest-{:05}-{:05}-{}.avro",
        partition_id.unwrap_or(0),
        task_attempt_id.unwrap_or(0),
        operation_id,
    );
    let output_file = memory_io.new_output(&path).map_err(iceberg_err)?;
    let mut manifest_writer = ManifestWriterBuilder::new(
        output_file,
        None,
        iceberg_schema,
        manifest_partition_spec(&partition_spec),
    )
    .build_v2_data();
    for data_file in data_files {
        manifest_writer
            .add_file(data_file, 0)
            .map_err(iceberg_err)?;
    }
    manifest_writer
        .write_manifest_file()
        .await
        .map_err(iceberg_err)?;
    let bytes = memory_io
        .new_input(&path)
        .map_err(iceberg_err)?
        .read()
        .await
        .map_err(iceberg_err)?;
    Ok(bytes.to_vec())
}

/// The partition spec the per-task transport manifest is encoded against.
///
/// Normally the write's own spec, but a spec that `PartitionSpec::is_unpartitioned` accepts can
/// still carry fields: iceberg-java's `UpdatePartitionSpec` keeps a dropped partition field in a
/// format-version-1 spec as a `void` transform to preserve its field id, and "unpartitioned" means
/// *every* field is `void` on both the Java and Rust sides, not that there are none. `run_write_task`
/// routes such a write through `UnpartitionedWriter`, which stamps every data file with an empty
/// partition struct, while `ManifestWriter` derives its partition summaries from the spec's fields
/// and `zip_eq`s the two -- panicking across the JNI boundary on the length mismatch
/// (apache/datafusion-comet#5691). Encoding against a field-less spec of the same id makes the two
/// agree.
///
/// Nothing downstream loses information. The JVM re-reads this manifest with the spec embedded in
/// its own Avro metadata, then rebuilds each `DataFile` against the table's real output spec, whose
/// `DataFiles.Builder` drops partition data outright for an unpartitioned spec -- so the manifest
/// that reaches storage carries exactly what iceberg-java's own writer would have committed for a
/// `void`-only spec (a null per `void` field, filled in by `PartitionData.get` returning null past
/// the end of its backing array).
///
/// Dropping the fields also skips the `partition_type` resolution `ManifestWriter` would otherwise
/// do, which fails once the `void` field's source column has itself been dropped from the schema
/// (apache/datafusion-comet#5693).
fn manifest_partition_spec(partition_spec: &PartitionSpecRef) -> PartitionSpec {
    if partition_spec.is_unpartitioned() {
        // A no-op when the spec already has no fields, which is the common case.
        PartitionSpec::unpartition_spec().with_spec_id(partition_spec.spec_id())
    } else {
        (**partition_spec).clone()
    }
}

/// Frame the written-file locations for the `written_file_locations` column: a big-endian `i32`
/// count, then a big-endian `i32` byte length and the UTF-8 bytes for each location. Explicit
/// lengths rather than a separator so a path is never re-interpreted, whatever it contains.
fn encode_locations(locations: &[String]) -> Vec<u8> {
    let mut encoded = Vec::with_capacity(
        4 + locations.len() * 4 + locations.iter().map(|l| l.len()).sum::<usize>(),
    );
    encoded.extend_from_slice(&(locations.len() as i32).to_be_bytes());
    for location in locations {
        encoded.extend_from_slice(&(location.len() as i32).to_be_bytes());
        encoded.extend_from_slice(location.as_bytes());
    }
    encoded
}

fn build_output_batch(
    manifest_bytes: Vec<u8>,
    locations: &[String],
    output_schema: &SchemaRef,
) -> DFResult<RecordBatch> {
    let manifest: ArrayRef = Arc::new(BinaryArray::from(vec![manifest_bytes.as_slice()]));
    let encoded_locations = encode_locations(locations);
    let locations: ArrayRef = Arc::new(BinaryArray::from(vec![encoded_locations.as_slice()]));
    RecordBatch::try_new(Arc::clone(output_schema), vec![manifest, locations])
        .map_err(DataFusionError::from)
}

/// Translate `IcebergParquetWriteSettings` into parquet-rs `WriterProperties`.
///
/// Iceberg defaults are applied by the JVM-side translator; this function trusts the wire and
/// only re-applies parquet-rs-shaped settings.
///
/// Footer statistics are always written in full and never truncated, matching parquet-mr
/// (which has no footer-stat truncation). Iceberg's metrics modes
/// (`write.metadata.metrics.*`) do not apply here: they shape the *manifest* metrics, which
/// the JVM re-derives from the footer with Iceberg's own `MetricsConfig` logic before commit.
fn build_writer_properties(settings: &IcebergParquetWriteSettings) -> DFResult<WriterProperties> {
    let compression = compression_from_proto(settings.compression, settings.compression_level)?;
    let mut builder = WriterProperties::builder()
        // Bound the live Bloom allowance to one row group per file, even if parquet-rs changes
        // its default placement in a future release.
        .set_bloom_filter_position(BloomFilterPosition::AfterRowGroup)
        .set_compression(compression)
        .set_created_by(settings.created_by.clone())
        .set_max_row_group_bytes(Some(settings.row_group_size_bytes as usize))
        // parquet-rs also caps row groups at 1Mi rows by default; parquet-mr flushes purely by
        // estimated byte size (`parquet.block.size`), so drop the row cap for the same cadence.
        .set_max_row_group_row_count(None)
        .set_data_page_size_limit(settings.page_size_bytes as usize)
        .set_dictionary_page_size_limit(settings.dict_size_bytes as usize)
        .set_data_page_row_count_limit(settings.page_row_limit as usize)
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_statistics_truncate_length(None);
    for bloom_filter in &settings.bloom_filters {
        let path = parquet_column_path(&bloom_filter.parquet_path);
        let fpp = bloom_filter.fpp;
        let ndv = bloom_filter.ndv;
        let max_bytes = settings.bloom_filter_max_bytes as usize;
        validate_bloom_filter_inputs(fpp, max_bytes)?;
        let target_bytes = parquet_mr_bloom_filter_bytes(ndv, fpp, max_bytes);
        let synthetic_ndv = synthetic_ndv_for_bloom_filter_bytes(target_bytes, fpp)?;
        builder = builder
            .set_column_bloom_filter_enabled(path.clone(), true)
            .set_column_bloom_filter_fpp(path.clone(), fpp)
            .set_column_bloom_filter_max_ndv(path, synthetic_ndv);
    }
    Ok(builder.build())
}

/// Convert the dot-separated physical path supplied by Iceberg Java into parquet-rs path parts.
/// `ColumnPath::from(&str)` creates one literal part and therefore cannot represent nested leaves.
fn parquet_column_path(path: &str) -> ColumnPath {
    ColumnPath::from(path.split('.').map(str::to_owned).collect::<Vec<_>>())
}

// Match Apache Parquet Java's BlockSplitBloomFilter implementation bounds:
// https://github.com/apache/parquet-java/blob/78a8d3230eb4769db93de5f2f2e18363c04cae81/parquet-column/src/main/java/org/apache/parquet/column/values/bloomfilter/BlockSplitBloomFilter.java#L40-L50
const BLOOM_FILTER_MIN_BYTES: usize = 32;
const BLOOM_FILTER_MAX_BYTES: usize = 128 * 1024 * 1024;
const BLOOM_FILTER_HASH_PROBES: f64 = 8.0;
#[cfg(test)]
const ICEBERG_DEFAULT_BLOOM_FILTER_FPP: f64 = 0.01;
#[cfg(test)]
const ICEBERG_DEFAULT_BLOOM_FILTER_MAX_BYTES: usize = 1024 * 1024;

/// The positive denominator obtained by solving the Bloom-filter false-positive equation
/// `fpp = (1 - exp(-k * ndv / bits))^k` for `bits`, with the Parquet SBBF's `k = 8` probes.
///
/// See the Apache Arrow Rust `parquet` implementation and its cited paper:
/// https://github.com/apache/arrow-rs/blob/59.3.0/parquet/src/bloom_filter/mod.rs#L363-L376
/// http://algo2.iti.kit.edu/documents/cacheefficientbloomfilters-jea.pdf
fn bloom_filter_fpp_denominator(fpp: f64) -> f64 {
    -(1.0 - fpp.powf(1.0 / BLOOM_FILTER_HASH_PROBES)).ln()
}

/// Reproduce parquet-mr's non-adaptive allocation decision before translating the resulting
/// power-of-two byte size into parquet-rs's NDV-shaped API. An absent NDV requests the full cap;
/// an explicit NDV sizes from NDV/FPP and then applies the cap. The native eligibility gate only
/// admits representable power-of-two caps.
///
/// Apache Parquet Java implementation:
/// https://github.com/apache/parquet-java/blob/78a8d3230eb4769db93de5f2f2e18363c04cae81/parquet-column/src/main/java/org/apache/parquet/column/values/bloomfilter/BlockSplitBloomFilter.java#L277-L301
/// https://github.com/apache/parquet-java/blob/78a8d3230eb4769db93de5f2f2e18363c04cae81/parquet-column/src/main/java/org/apache/parquet/column/values/bloomfilter/BlockSplitBloomFilter.java#L195-L218
fn parquet_mr_bloom_filter_bytes(ndv: Option<u64>, fpp: f64, max_bytes: usize) -> usize {
    let Some(ndv) = ndv else {
        return max_bytes;
    };

    let calculated = BLOOM_FILTER_HASH_PROBES * ndv as f64 / bloom_filter_fpp_denominator(fpp);
    let mut num_bits = calculated as i32;
    let upper_bits = (BLOOM_FILTER_MAX_BYTES * 8) as i32;
    if num_bits > upper_bits || calculated < 0.0 {
        num_bits = upper_bits;
    }
    // This deliberately mirrors parquet-mr 1.17's integer expression, including its unusual
    // mask, so allocation thresholds remain compatible rather than merely mathematically close.
    num_bits = (num_bits + 255) & !256;
    num_bits = num_bits.max((BLOOM_FILTER_MIN_BYTES * 8) as i32);
    let requested = (num_bits as usize) / 8;
    let allocated = requested
        .clamp(BLOOM_FILTER_MIN_BYTES, BLOOM_FILTER_MAX_BYTES)
        .next_power_of_two();
    // The eligibility gate excludes max=32 when this cap would change parquet-mr's allocation.
    allocated.min(max_bytes)
}

/// Mirror the initial NDV/FPP sizing and power-of-two allocation used by version 59.3.0 of the
/// Apache Arrow Rust `parquet` crate. Its source derives the formula from the standard
/// Bloom-filter false-positive equation with eight hash probes and links the underlying
/// cache-efficient Bloom-filter paper. After values are inserted, the 59.3.0 writer folds a
/// sparse allocation to the smallest power-of-two size that maintains the target FPP:
/// https://github.com/apache/arrow-rs/blob/59.3.0/parquet/src/bloom_filter/mod.rs#L363-L395
/// https://github.com/apache/arrow-rs/blob/59.3.0/parquet/src/bloom_filter/mod.rs#L618-L623
fn parquet_rs_bloom_filter_bytes(ndv: u64, fpp: f64) -> usize {
    let num_bits =
        (BLOOM_FILTER_HASH_PROBES * ndv as f64 / bloom_filter_fpp_denominator(fpp)) as usize;
    (num_bits / 8)
        .clamp(BLOOM_FILTER_MIN_BYTES, BLOOM_FILTER_MAX_BYTES)
        .next_power_of_two()
}

/// Encode an exact initial power-of-two allocation using parquet-rs 59.3.0's public max-NDV/FPP
/// setters. The writer may subsequently fold that allocation based on the values inserted.
///
/// A target `B > 32` is selected by every raw byte count in `(B/2, B]`. Aim at `3B/4`, far from
/// either floating-point boundary, and verify using the exact parquet-rs sizing expression. The
/// binary-search fallback covers unusual but still representable FPP values without relying on
/// the inverse formula landing on a particular floating-point integer.
fn synthetic_ndv_for_bloom_filter_bytes(target_bytes: usize, fpp: f64) -> DFResult<u64> {
    let fpp_denominator = bloom_filter_fpp_denominator(fpp);
    // Any raw size in (B / 2, B] rounds up to the target power-of-two allocation B. Choose the
    // midpoint of that interval to stay away from floating-point boundaries at either end.
    let raw_target_bytes = target_bytes as f64 * 3.0 / 4.0;
    let candidate = ((raw_target_bytes * fpp_denominator).round() as u64).max(1);
    if parquet_rs_bloom_filter_bytes(candidate, fpp) == target_bytes {
        return Ok(candidate);
    }

    // Rust's standard binary-search helpers operate on materialized slices; this is a lower-bound
    // search over the implicit NDV domain `1..=u64::MAX / 8`, so keep the numeric search explicit.
    let mut low = 1_u64;
    let mut high = u64::MAX >> 3;
    while low < high {
        let mid = low + (high - low) / 2;
        if parquet_rs_bloom_filter_bytes(mid, fpp) < target_bytes {
            low = mid.saturating_add(1);
        } else {
            high = mid;
        }
    }
    if parquet_rs_bloom_filter_bytes(low, fpp) == target_bytes {
        Ok(low)
    } else {
        Err(DataFusionError::Internal(format!(
            "FPP {fpp} cannot represent a {target_bytes}-byte parquet-rs Bloom filter"
        )))
    }
}

fn validate_bloom_filter_inputs(fpp: f64, bytes: usize) -> DFResult<()> {
    if !fpp.is_finite() || !(fpp > 0.0 && fpp < 1.0) {
        return Err(DataFusionError::Internal(format!(
            "Bloom filter FPP must be finite and strictly between 0 and 1, got {fpp}"
        )));
    }
    if !(BLOOM_FILTER_MIN_BYTES..=BLOOM_FILTER_MAX_BYTES).contains(&bytes)
        || !bytes.is_power_of_two()
    {
        return Err(DataFusionError::Internal(format!(
            "Bloom filter byte size must be a power of two in [{BLOOM_FILTER_MIN_BYTES}, {BLOOM_FILTER_MAX_BYTES}], got {bytes}"
        )));
    }
    Ok(())
}

fn compression_from_proto(codec: i32, level: Option<i32>) -> DFResult<Compression> {
    let codec = ProtoCompressionCodec::try_from(codec).map_err(|_| {
        DataFusionError::Internal(format!("Unknown CompressionCodec proto value: {codec}"))
    })?;
    match codec {
        ProtoCompressionCodec::None => Ok(Compression::UNCOMPRESSED),
        ProtoCompressionCodec::Snappy => Ok(Compression::SNAPPY),
        ProtoCompressionCodec::Lz4 => Ok(Compression::LZ4),
        ProtoCompressionCodec::Zstd => {
            let lvl = level.unwrap_or(ZstdLevel::default().compression_level());
            let zstd = ZstdLevel::try_new(lvl).map_err(|e| {
                DataFusionError::Internal(format!("Invalid zstd compression level {lvl}: {e}"))
            })?;
            Ok(Compression::ZSTD(zstd))
        }
        ProtoCompressionCodec::Gzip => {
            let lvl = match level {
                Some(v) => u32::try_from(v).map_err(|_| {
                    DataFusionError::Internal(format!("Negative gzip compression level: {v}"))
                })?,
                None => GzipLevel::default().compression_level(),
            };
            let gzip = GzipLevel::try_new(lvl).map_err(|e| {
                DataFusionError::Internal(format!("Invalid gzip compression level {lvl}: {e}"))
            })?;
            Ok(Compression::GZIP(gzip))
        }
        ProtoCompressionCodec::Brotli => {
            let lvl = match level {
                Some(v) => u32::try_from(v).map_err(|_| {
                    DataFusionError::Internal(format!("Negative brotli compression level: {v}"))
                })?,
                None => BrotliLevel::default().compression_level(),
            };
            let brotli = BrotliLevel::try_new(lvl).map_err(|e| {
                DataFusionError::Internal(format!("Invalid brotli compression level {lvl}: {e}"))
            })?;
            Ok(Compression::BROTLI(brotli))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use bytes::Bytes;
    use futures::stream::BoxStream;
    use iceberg::io::{
        FileIOBuilder, FileMetadata, FileRead, FileWrite, InputFile, OutputFile, Storage,
        StorageConfig, StorageFactory,
    };
    use iceberg::spec::{NestedField, PrimitiveType, Type};
    use iceberg::Result as IcebergResult;
    use iceberg_storage_opendal::OpenDalStorageFactory;
    use serde::{Deserialize, Serialize};

    /// Tracking generator over an unpartitioned spec, the layout every tracking test writes to.
    fn tracking_generator(data_location: &str) -> TrackingLocationGenerator {
        let schema = Arc::new(
            IcebergSchema::builder()
                .with_schema_id(1)
                .with_fields(vec![NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Int),
                )
                .into()])
                .build()
                .unwrap(),
        );
        let spec = PartitionSpec::builder(Arc::clone(&schema)).build().unwrap();
        TrackingLocationGenerator::new(
            CometLocationGenerator::try_new(data_location.to_string(), &spec, &schema).unwrap(),
        )
    }

    #[tokio::test]
    async fn failed_task_deletes_every_tracked_location() {
        let file_io = FileIOBuilder::new(Arc::new(OpenDalStorageFactory::Memory)).build();
        let generator = tracking_generator("memory:/warehouse/data");
        // Two files the writer "created", plus one location that was handed out but never
        // written (the file open at the time of the failure): deleting it must not fail.
        let first = generator.generate_location(None, "00000-00001-op-00001.parquet");
        let second = generator.generate_location(None, "00000-00001-op-00002.parquet");
        let never_written = generator.generate_location(None, "00000-00001-op-00003.parquet");
        for location in [&first, &second] {
            file_io
                .new_output(location)
                .unwrap()
                .write(bytes::Bytes::from_static(b"parquet"))
                .await
                .unwrap();
        }
        assert_eq!(
            generator.locations(),
            vec![first.clone(), second.clone(), never_written.clone()]
        );
        assert!(file_io.exists(&first).await.unwrap());

        delete_task_files(&file_io, generator.locations()).await;

        assert!(!file_io.exists(&first).await.unwrap());
        assert!(!file_io.exists(&second).await.unwrap());
        assert!(!file_io.exists(&never_written).await.unwrap());
    }

    #[test]
    fn dropping_an_armed_guard_outside_a_runtime_deletes_the_files() {
        let file_io = FileIOBuilder::new(Arc::new(OpenDalStorageFactory::Memory)).build();
        let generator = tracking_generator("memory:/warehouse/data");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let armed = generator.generate_location(None, "armed.parquet");
        let disarmed = generator.generate_location(None, "disarmed.parquet");
        runtime.block_on(async {
            for location in [&armed, &disarmed] {
                file_io
                    .new_output(location)
                    .unwrap()
                    .write(bytes::Bytes::from_static(b"parquet"))
                    .await
                    .unwrap();
            }
        });

        // Disarmed: the task completed, nothing may be deleted.
        let mut guard = AbortOnDrop {
            file_io: file_io.clone(),
            generator: generator.clone(),
            armed: true,
        };
        guard.disarm();
        drop(guard);
        assert!(runtime.block_on(file_io.exists(&armed)).unwrap());

        // Armed and dropped from a thread without a runtime, as `releasePlan` does: the delete
        // runs to completion before `drop` returns.
        drop(AbortOnDrop {
            file_io: file_io.clone(),
            generator,
            armed: true,
        });
        assert!(!runtime.block_on(file_io.exists(&armed)).unwrap());
        assert!(!runtime.block_on(file_io.exists(&disarmed)).unwrap());
    }

    #[test]
    fn tracked_locations_follow_the_default_layout() {
        let generator = tracking_generator("s3://bucket/table/data");
        let location = generator.generate_location(None, "f.parquet");
        assert_eq!(location, "s3://bucket/table/data/f.parquet");
        assert_eq!(generator.locations(), vec![location]);
    }
    use datafusion_comet_proto::spark_operator::CompressionCodec as ProtoCodec;

    // Keep this table in sync with the cases in IcebergWriteProtoTranslationSuite. These fixed
    // expectations make JVM planning and native task sizing fail independently if either drifts.
    const BLOOM_FILTER_SIZING_CASES: &[(Option<u64>, f64, usize, usize)] = &[
        (None, 0.01, 1024 * 1024, 1024 * 1024),
        (Some(1), 0.01, 1024 * 1024, 32),
        (Some(1_000), 0.01, 1024 * 1024, 2 * 1024),
        (Some(1_000), 0.005, 1024 * 1024, 2 * 1024),
        (Some(1_000_000), 0.0001, 64, 64),
        (Some(100_000_000), 0.01, 4 * 1024, 4 * 1024),
    ];

    fn base_settings() -> IcebergParquetWriteSettings {
        IcebergParquetWriteSettings {
            compression: ProtoCodec::Zstd as i32,
            compression_level: Some(3),
            row_group_size_bytes: 128 * 1024 * 1024,
            page_size_bytes: 1024 * 1024,
            dict_size_bytes: 2 * 1024 * 1024,
            page_row_limit: 20_000,
            created_by: "Apache Iceberg (Comet test)".to_string(),
            bloom_filters: Vec::new(),
            bloom_filter_max_bytes: ICEBERG_DEFAULT_BLOOM_FILTER_MAX_BYTES as u64,
        }
    }

    #[test]
    fn translates_default_settings_to_zstd_3() {
        let props = build_writer_properties(&base_settings()).unwrap();
        assert!(matches!(
            props.compression(&"any".into()),
            Compression::ZSTD(_)
        ));
        if let Compression::ZSTD(level) = props.compression(&"any".into()) {
            assert_eq!(level.compression_level(), 3);
        } else {
            panic!("expected zstd compression");
        }
    }

    #[test]
    fn translates_each_codec_to_matching_parquet_compression() {
        let codecs = [
            (ProtoCodec::None, Compression::UNCOMPRESSED),
            (ProtoCodec::Snappy, Compression::SNAPPY),
            (ProtoCodec::Lz4, Compression::LZ4),
        ];
        for (proto, expected) in codecs {
            let mut settings = base_settings();
            settings.compression = proto as i32;
            settings.compression_level = None;
            let props = build_writer_properties(&settings).unwrap();
            assert_eq!(props.compression(&"c".into()), expected, "codec={proto:?}");
        }
    }

    #[test]
    fn translates_gzip_with_explicit_level() {
        let mut settings = base_settings();
        settings.compression = ProtoCodec::Gzip as i32;
        settings.compression_level = Some(9);
        let props = build_writer_properties(&settings).unwrap();
        match props.compression(&"c".into()) {
            Compression::GZIP(level) => assert_eq!(level.compression_level(), 9),
            other => panic!("expected gzip, got {other:?}"),
        }
    }

    #[test]
    fn translates_brotli_default_level_to_one() {
        let mut settings = base_settings();
        settings.compression = ProtoCodec::Brotli as i32;
        settings.compression_level = None;
        let props = build_writer_properties(&settings).unwrap();
        match props.compression(&"c".into()) {
            Compression::BROTLI(level) => assert_eq!(level.compression_level(), 1),
            other => panic!("expected brotli, got {other:?}"),
        }
    }

    #[test]
    fn translates_size_settings_to_parquet_setters() {
        let mut settings = base_settings();
        settings.row_group_size_bytes = 64 * 1024 * 1024;
        settings.page_size_bytes = 65_536;
        settings.dict_size_bytes = 1_048_576;
        settings.page_row_limit = 1_000;
        let props = build_writer_properties(&settings).unwrap();
        assert_eq!(props.max_row_group_bytes(), Some(64 * 1024 * 1024));
        assert_eq!(props.data_page_size_limit(), 65_536);
        assert_eq!(props.dictionary_page_size_limit(), 1_048_576);
        assert_eq!(props.data_page_row_count_limit(), 1_000);
    }

    #[test]
    fn passes_created_by_through() {
        let mut settings = base_settings();
        settings.created_by = "Apache Iceberg 1.7.1 (Comet 0.16.0)".to_string();
        let props = build_writer_properties(&settings).unwrap();
        assert_eq!(props.created_by(), "Apache Iceberg 1.7.1 (Comet 0.16.0)");
    }

    #[test]
    fn enables_bloom_filters_only_for_configured_columns() {
        let mut settings = base_settings();
        settings.bloom_filters = vec![
            IcebergColumnBloomFilterProps {
                parquet_path: "id".to_string(),
                fpp: ICEBERG_DEFAULT_BLOOM_FILTER_FPP,
                ndv: None,
            },
            IcebergColumnBloomFilterProps {
                parquet_path: "tags.list.element".to_string(),
                fpp: ICEBERG_DEFAULT_BLOOM_FILTER_FPP,
                ndv: None,
            },
            IcebergColumnBloomFilterProps {
                parquet_path: "attrs.key_value.value".to_string(),
                fpp: ICEBERG_DEFAULT_BLOOM_FILTER_FPP,
                ndv: None,
            },
        ];
        let props = build_writer_properties(&settings).unwrap();
        assert!(props
            .bloom_filter_properties(&parquet_column_path("id"))
            .is_some());
        assert!(props
            .bloom_filter_properties(&parquet_column_path("tags.list.element"))
            .is_some());
        assert!(props
            .bloom_filter_properties(&parquet_column_path("attrs.key_value.value"))
            .is_some());
        assert!(props
            .bloom_filter_properties(&parquet_column_path("other"))
            .is_none());
    }

    #[test]
    fn bloom_memory_counts_physical_leaves_and_ignores_unmatched_paths() {
        let schema = ArrowSchema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new(
                "tags",
                DataType::List(Arc::new(Field::new("element", DataType::Utf8, true))),
                true,
            ),
        ]);
        let mut builder = WriterProperties::builder();
        for (path, bytes) in [
            ("id", 1024),
            ("tags.list.element", 4096),
            ("missing", 1048576),
        ] {
            builder = builder
                .set_column_bloom_filter_enabled(parquet_column_path(path), true)
                .set_column_bloom_filter_fpp(
                    parquet_column_path(path),
                    ICEBERG_DEFAULT_BLOOM_FILTER_FPP,
                )
                .set_column_bloom_filter_max_ndv(
                    parquet_column_path(path),
                    synthetic_ndv_for_bloom_filter_bytes(bytes, ICEBERG_DEFAULT_BLOOM_FILTER_FPP)
                        .unwrap(),
                );
        }
        assert_eq!(
            bloom_filter_memory_bytes(&builder.build(), &schema).unwrap(),
            5120
        );
        assert_eq!(
            bloom_filter_memory_bytes(&WriterProperties::builder().build(), &schema).unwrap(),
            0
        );
    }

    #[test]
    fn bloom_filter_defaults_match_iceberg() {
        // Iceberg's documented write-property defaults:
        // https://iceberg.apache.org/docs/latest/configuration/#write-properties
        let mut settings = base_settings();
        settings.bloom_filters = vec![IcebergColumnBloomFilterProps {
            parquet_path: "id".to_string(),
            fpp: ICEBERG_DEFAULT_BLOOM_FILTER_FPP,
            ndv: None,
        }];
        let props = build_writer_properties(&settings).unwrap();
        assert_eq!(
            props.bloom_filter_position(),
            BloomFilterPosition::AfterRowGroup
        );
        let bloom = props.bloom_filter_properties(&"id".into()).unwrap();
        assert_eq!(bloom.fpp(), ICEBERG_DEFAULT_BLOOM_FILTER_FPP);
        assert_eq!(
            parquet_rs_bloom_filter_bytes(bloom.ndv(), bloom.fpp()),
            ICEBERG_DEFAULT_BLOOM_FILTER_MAX_BYTES
        );
    }

    #[test]
    fn bloom_sizing_arithmetic_stays_aligned_with_jvm_planning() {
        for &(ndv, fpp, max_bytes, expected_bytes) in BLOOM_FILTER_SIZING_CASES {
            assert_eq!(
                parquet_mr_bloom_filter_bytes(ndv, fpp, max_bytes),
                expected_bytes,
                "ndv={ndv:?} fpp={fpp} max_bytes={max_bytes}"
            );
            let synthetic_ndv = synthetic_ndv_for_bloom_filter_bytes(expected_bytes, fpp).unwrap();
            assert_eq!(
                parquet_rs_bloom_filter_bytes(synthetic_ndv, fpp),
                expected_bytes,
                "ndv={ndv:?} fpp={fpp} max_bytes={max_bytes}"
            );
        }
    }

    #[test]
    fn synthetic_ndv_hits_every_supported_size_away_from_float_boundaries() {
        for fpp in [0.0001, ICEBERG_DEFAULT_BLOOM_FILTER_FPP, 0.05, 0.5, 0.99] {
            let mut bytes = BLOOM_FILTER_MIN_BYTES;
            while bytes <= BLOOM_FILTER_MAX_BYTES {
                let ndv = synthetic_ndv_for_bloom_filter_bytes(bytes, fpp).unwrap();
                assert_eq!(parquet_rs_bloom_filter_bytes(ndv, fpp), bytes);
                bytes *= 2;
            }
        }
    }

    #[test]
    fn explicit_ndv_controls_requested_size_and_max_only_caps_it() {
        let small = parquet_mr_bloom_filter_bytes(
            Some(10),
            ICEBERG_DEFAULT_BLOOM_FILTER_FPP,
            64 * 1024 * 1024,
        );
        assert!(small < 64 * 1024 * 1024);

        let capped = parquet_mr_bloom_filter_bytes(
            Some(100_000_000),
            ICEBERG_DEFAULT_BLOOM_FILTER_FPP,
            ICEBERG_DEFAULT_BLOOM_FILTER_MAX_BYTES,
        );
        assert_eq!(capped, ICEBERG_DEFAULT_BLOOM_FILTER_MAX_BYTES);
        let uncapped =
            parquet_mr_bloom_filter_bytes(None, ICEBERG_DEFAULT_BLOOM_FILTER_FPP, 64 * 1024 * 1024);
        assert_eq!(uncapped, 64 * 1024 * 1024);
    }

    #[test]
    fn minimum_bloom_filter_size_is_representable() {
        assert_eq!(
            parquet_mr_bloom_filter_bytes(
                Some(1),
                ICEBERG_DEFAULT_BLOOM_FILTER_FPP,
                BLOOM_FILTER_MIN_BYTES,
            ),
            BLOOM_FILTER_MIN_BYTES
        );
        let ndv = synthetic_ndv_for_bloom_filter_bytes(
            BLOOM_FILTER_MIN_BYTES,
            ICEBERG_DEFAULT_BLOOM_FILTER_FPP,
        )
        .unwrap();
        assert_eq!(
            parquet_rs_bloom_filter_bytes(ndv, ICEBERG_DEFAULT_BLOOM_FILTER_FPP),
            BLOOM_FILTER_MIN_BYTES
        );
    }

    #[test]
    fn impossible_synthetic_ndv_is_rejected() {
        let err = synthetic_ndv_for_bloom_filter_bytes(
            ICEBERG_DEFAULT_BLOOM_FILTER_MAX_BYTES,
            f64::MIN_POSITIVE,
        )
        .unwrap_err();
        assert!(format!("{err}").contains("cannot represent"));
    }

    #[test]
    fn binary_search_finds_representable_ndv_when_inverse_candidate_misses() {
        const FPP_WITH_ROUNDING_SENSITIVE_INVERSE: f64 = f64::from_bits(0x3c6e_f871_5805_0dee);
        const TARGET_BYTES: usize = 256;

        let denominator = bloom_filter_fpp_denominator(FPP_WITH_ROUNDING_SENSITIVE_INVERSE);
        let inverse_candidate =
            ((TARGET_BYTES as f64 * 3.0 / 4.0 * denominator).round() as u64).max(1);
        assert_ne!(
            parquet_rs_bloom_filter_bytes(inverse_candidate, FPP_WITH_ROUNDING_SENSITIVE_INVERSE),
            TARGET_BYTES
        );

        let searched =
            synthetic_ndv_for_bloom_filter_bytes(TARGET_BYTES, FPP_WITH_ROUNDING_SENSITIVE_INVERSE)
                .unwrap();
        assert_eq!(
            parquet_rs_bloom_filter_bytes(searched, FPP_WITH_ROUNDING_SENSITIVE_INVERSE),
            TARGET_BYTES
        );
    }

    #[test]
    fn rejects_zero_bloom_filter_fpp() {
        let err =
            validate_bloom_filter_inputs(0.0, ICEBERG_DEFAULT_BLOOM_FILTER_MAX_BYTES).unwrap_err();
        assert!(format!("{err}").contains("strictly between 0 and 1"));
    }

    #[test]
    fn rejects_unknown_codec() {
        let mut settings = base_settings();
        settings.compression = 999;
        let err = build_writer_properties(&settings).unwrap_err();
        assert!(format!("{err}").contains("Unknown CompressionCodec"));
    }

    #[test]
    fn rejects_out_of_range_zstd_level() {
        let mut settings = base_settings();
        settings.compression = ProtoCodec::Zstd as i32;
        settings.compression_level = Some(100);
        let err = build_writer_properties(&settings).unwrap_err();
        assert!(format!("{err}").contains("zstd"));
    }

    #[test]
    fn build_output_schema_carries_the_manifest_and_the_written_locations() {
        let schema = build_output_schema();
        assert_eq!(schema.fields().len(), 2);
        assert_eq!(schema.field(0).name(), "iceberg_manifest");
        assert_eq!(schema.field(0).data_type(), &DataType::Binary);
        assert_eq!(schema.field(1).name(), "written_file_locations");
        assert_eq!(schema.field(1).data_type(), &DataType::Binary);
    }

    #[test]
    fn encoded_locations_round_trip_through_the_jvm_framing() {
        // Mirrors `CometIcebergWriteExec.decodeLocations`; a path containing a newline is decoded
        // as one location rather than two.
        fn decode(encoded: &[u8]) -> Vec<String> {
            let mut out = Vec::new();
            let count = i32::from_be_bytes(encoded[0..4].try_into().unwrap());
            let mut at = 4usize;
            for _ in 0..count {
                let len = i32::from_be_bytes(encoded[at..at + 4].try_into().unwrap()) as usize;
                at += 4;
                out.push(String::from_utf8(encoded[at..at + len].to_vec()).unwrap());
                at += len;
            }
            assert_eq!(at, encoded.len());
            out
        }
        let locations = vec![
            "s3://bucket/table/data/00000-00001-op-00001.parquet".to_string(),
            "file:/tmp/t/data/region=a%2Fb/00000-00001-op-00002.parquet".to_string(),
            "file:/tmp/t/data/odd\nname.parquet".to_string(),
            "file:/tmp/t/data/日本.parquet".to_string(),
        ];
        assert_eq!(decode(&encode_locations(&locations)), locations);
        assert_eq!(decode(&encode_locations(&[])), Vec::<String>::new());
    }

    #[test]
    fn file_name_prefix_pads_ids() {
        let prefix = file_name_prefix(7, 42, "op-abc");
        assert_eq!(prefix, "00007-00042-op-abc");
    }

    // -- Row slicing / rolling cadence ---------------------------------------

    fn list_of(data_type: DataType) -> DataType {
        DataType::List(Arc::new(Field::new("element", data_type, true)))
    }

    fn struct_of(name: &str, data_type: DataType) -> DataType {
        DataType::Struct(vec![Field::new(name, data_type, true)].into())
    }

    fn map_to(value: DataType) -> DataType {
        let entries = Field::new(
            "entries",
            DataType::Struct(
                vec![
                    Field::new("key", DataType::Utf8, false),
                    Field::new("value", value, true),
                ]
                .into(),
            ),
            false,
        );
        DataType::Map(Arc::new(entries), false)
    }

    fn slicer_for(columns: Vec<(&str, DataType)>) -> RowSlicer {
        let fields: Vec<Field> = columns
            .into_iter()
            .map(|(name, data_type)| Field::new(name, data_type, true))
            .collect();
        RowSlicer::for_schema(&ArrowSchema::new(fields))
    }

    #[test]
    fn row_slicer_slices_when_no_float_sits_under_a_list_or_map() {
        // A float is only a problem when the NaN-count visitor reaches it through a container
        // that ignores the slice window; top-level and struct floats are sliced exactly.
        let slicer = slicer_for(vec![
            ("i", DataType::Int32),
            ("f", DataType::Float64),
            ("s", struct_of("inner", DataType::Float32)),
            ("l", list_of(DataType::Utf8)),
            ("m", map_to(DataType::Utf8)),
            ("ls", list_of(struct_of("inner", DataType::Utf8))),
        ]);
        assert!(!slicer.gather);
    }

    #[test]
    fn row_slicer_gathers_when_a_float_sits_under_a_list_or_map() {
        let cases = vec![
            ("list of double", list_of(DataType::Float64)),
            ("list of float", list_of(DataType::Float32)),
            (
                "list of struct of float",
                list_of(struct_of("inner", DataType::Float32)),
            ),
            (
                "list of list of double",
                list_of(list_of(DataType::Float64)),
            ),
            ("map to double", map_to(DataType::Float64)),
            (
                "struct of list of double",
                struct_of("l", list_of(DataType::Float64)),
            ),
        ];
        for (label, data_type) in cases {
            assert!(
                slicer_for(vec![("c", data_type)]).gather,
                "{label} must be gathered, not sliced"
            );
        }
    }

    #[test]
    fn drop_unwritten_hands_back_a_column_with_nothing_to_drop() {
        use arrow::array::{Float64Array, ListArray, StructArray};
        use arrow::datatypes::{Float64Type, Int32Type};

        let doubles: ArrayRef = Arc::new(Float64Array::from(vec![Some(f64::NAN), None]));
        // An arrow builder leaves a NULL entry pointing at no elements.
        let built: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Float64Type, _, _>([
            Some(vec![Some(f64::NAN)]),
            None,
            Some(vec![]),
        ]));
        // The parquet reader NULLs a field wherever its struct is NULL.
        let read: ArrayRef = Arc::new(StructArray::new(
            vec![Field::new("x", DataType::Float64, true)].into(),
            vec![Arc::new(Float64Array::from(vec![Some(f64::NAN), None])) as ArrayRef],
            Some(NullBuffer::from(vec![true, false])),
        ));
        // A slice reaches past its window, but no float sits under it.
        let ints: ArrayRef = Arc::new(
            ListArray::from_iter_primitive::<Int32Type, _, _>(
                (0..4).map(|row| Some(vec![Some(row)])),
            )
            .slice(1, 2),
        );
        for column in [doubles, built, read, ints] {
            let written = drop_unwritten(&column).unwrap();
            assert!(
                Arc::ptr_eq(&written, &column),
                "{} was rebuilt",
                column.data_type()
            );
        }
    }

    #[test]
    fn drop_unwritten_keeps_the_written_values_and_nulls() {
        use arrow::array::{BooleanArray, Float64Array, ListArray, StructArray};
        use arrow::compute::nullif;
        use arrow::datatypes::Float64Type;

        // NULLs `rows` the way `nullif` does, leaving what is under them in place.
        let null_at = |array: ArrayRef, rows: &[usize]| -> ArrayRef {
            let mask =
                BooleanArray::from_iter((0..array.len()).map(|row| Some(rows.contains(&row))));
            nullif(&array, &mask).unwrap()
        };

        // Row 1 is NULL but still points at its two elements.
        let lists: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Float64Type, _, _>(
            (0..4).map(|row| Some(vec![Some(row as f64), Some(f64::NAN)])),
        ));
        let list = null_at(lists, &[1]);
        let written = drop_unwritten(&list).unwrap();
        assert_eq!(&written, &list, "the list's rows, values and NULLs stay");
        assert_eq!(
            written.as_list::<i32>().values().len(),
            6,
            "the NULL row's elements are gone"
        );

        // A slice keeps only the elements of its own rows.
        let window = list.slice(2, 2);
        let written = drop_unwritten(&window).unwrap();
        assert_eq!(
            &written, &window,
            "the window's rows, values and NULLs stay"
        );
        assert_eq!(written.as_list::<i32>().values().len(), 4);

        // Row 0 is NULL but still holds its NaN.
        let points: ArrayRef = Arc::new(StructArray::new(
            vec![Field::new("x", DataType::Float64, true)].into(),
            vec![Arc::new(Float64Array::from(vec![f64::NAN, 1.0])) as ArrayRef],
            None,
        ));
        let point = null_at(points, &[0]);
        let written = drop_unwritten(&point).unwrap();
        assert_eq!(&written, &point, "the struct's rows, values and NULLs stay");
        assert_eq!(
            written.as_struct().column(0).null_count(),
            1,
            "the NULL row's field is NULL too"
        );
    }

    /// Rows `first..first + rows`, so a sequence of batches carries distinguishable values.
    fn int_batch_from(first: i32, rows: usize) -> RecordBatch {
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "i",
            DataType::Int32,
            false,
        )]));
        RecordBatch::try_new(
            schema,
            vec![Arc::new(arrow::array::Int32Array::from_iter_values(
                first..first + rows as i32,
            ))],
        )
        .unwrap()
    }

    fn int_batch(rows: usize) -> RecordBatch {
        int_batch_from(0, rows)
    }

    /// Paces `batches` and returns the row count of every unit handed over, the trailing flush
    /// included.
    fn paced_rows(gather: bool, batches: &[usize]) -> Vec<usize> {
        let mut pacer = RowPacer::new(RowSlicer { gather });
        let mut rows = Vec::new();
        let mut first = 0;
        for &batch_rows in batches {
            for unit in pacer.push(int_batch_from(first, batch_rows)).unwrap() {
                rows.push(unit.num_rows());
            }
            first += batch_rows as i32;
        }
        rows.extend(pacer.flush().unwrap().map(|rest| rest.num_rows()));
        rows
    }

    #[test]
    fn pacer_hands_over_whole_units_whatever_the_batch_shape() {
        for gather in [false, true] {
            // Nothing to write, and nothing held back.
            assert_eq!(paced_rows(gather, &[]), Vec::<usize>::new(), "{gather}");
            assert_eq!(paced_rows(gather, &[0, 0]), Vec::<usize>::new(), "{gather}");
            // Short of a unit: everything waits for the flush.
            assert_eq!(paced_rows(gather, &[1]), vec![1], "{gather}");
            assert_eq!(
                paced_rows(gather, &[ROWS_DIVISOR - 1]),
                vec![ROWS_DIVISOR - 1],
                "{gather}"
            );
            // Exact units are handed over as they complete, with nothing left to flush.
            assert_eq!(
                paced_rows(gather, &[ROWS_DIVISOR]),
                vec![ROWS_DIVISOR],
                "{gather}"
            );
            assert_eq!(
                paced_rows(gather, &[2 * ROWS_DIVISOR + 500]),
                vec![ROWS_DIVISOR, ROWS_DIVISOR, 500],
                "{gather}"
            );
            // The case the batch-at-a-time cut got wrong: batches that are not a multiple of the
            // cadence still produce whole units, not one file boundary per batch.
            assert_eq!(paced_rows(gather, &[800; 5]), vec![1000; 4], "{gather}");
            assert_eq!(
                paced_rows(gather, &[8192, 1808]),
                vec![ROWS_DIVISOR; 10],
                "{gather}"
            );
            assert_eq!(
                paced_rows(gather, &[1; ROWS_DIVISOR + 1]),
                vec![ROWS_DIVISOR, 1],
                "{gather}"
            );
        }
    }

    #[test]
    fn pacer_preserves_every_row_in_order() {
        for gather in [false, true] {
            let batches: Vec<usize> = vec![800, 0, 1, 2500, 999];
            let mut pacer = RowPacer::new(RowSlicer { gather });
            let mut units = Vec::new();
            let mut first = 0;
            for batch_rows in &batches {
                units.extend(pacer.push(int_batch_from(first, *batch_rows)).unwrap());
                first += *batch_rows as i32;
            }
            units.extend(pacer.flush().unwrap());
            let schema = int_batch(1).schema();
            let rebuilt = arrow::compute::concat_batches(&schema, &units).unwrap();
            assert_eq!(rebuilt, int_batch(batches.iter().sum()), "gather={gather}");
        }
    }

    /// The task reserves what the pacers hold back, so the count has to follow the rows: up while
    /// they wait, and back to nothing once they are handed over.
    #[test]
    fn pacer_counts_the_memory_of_the_rows_it_holds_back() {
        for gather in [false, true] {
            let mut pacer = RowPacer::new(RowSlicer { gather });
            assert!(pacer.push(int_batch(800)).unwrap().is_empty());
            assert!(
                pacer.pending_bytes >= 800 * std::mem::size_of::<i32>(),
                "gather={gather}: {} bytes for 800 held rows",
                pacer.pending_bytes
            );
            // Completing the unit hands every held row over.
            assert_eq!(pacer.push(int_batch_from(800, 200)).unwrap().len(), 1);
            assert_eq!(pacer.pending_bytes, 0, "gather={gather}");
            assert!(pacer.push(int_batch(300)).unwrap().is_empty());
            assert!(pacer.pending_bytes > 0, "gather={gather}");
            assert!(pacer.flush().unwrap().is_some());
            assert_eq!(pacer.pending_bytes, 0, "gather={gather}");
        }
    }

    /// A local file keeps nothing it hands on. S3 and GCS take a file in parts: OpenDAL collects
    /// what it is handed until it makes a part of at least `MIN_PART_BYTES`, and holds each part
    /// until the next one is complete, so a part leaves memory only when the next one is made.
    #[test]
    fn storage_taken_in_parts_holds_the_last_part_until_the_next() {
        let mib = 1024 * 1024;
        let mut local = HeldByStorage::new(StorageWrites::Through);
        assert_eq!(local.hand_on(mib), mib);

        let mut parts = HeldByStorage::new(StorageWrites::InParts);
        // Small row groups are collected until they make a part, which is then held.
        for _ in 0..5 {
            assert_eq!(parts.hand_on(mib), 0);
        }
        // A row group of a part or more is a part of its own, and sends the one held before it.
        assert_eq!(parts.hand_on(6 * mib), 5 * mib);
        assert_eq!(parts.hand_on(mib), 0);
        assert_eq!(parts.hand_on(4 * mib), 6 * mib);
        assert_eq!(parts.hand_on(8 * mib), 5 * mib);
    }

    #[test]
    fn only_local_storage_writes_through() {
        for location in [
            "file:///tmp/warehouse",
            "/tmp/warehouse",
            "memory:///warehouse",
        ] {
            assert_eq!(
                StorageWrites::for_location(location),
                StorageWrites::Through,
                "{location}"
            );
        }
        for location in [
            "s3://bucket/warehouse",
            "s3a://bucket/warehouse",
            "gs://bucket/w",
        ] {
            assert_eq!(
                StorageWrites::for_location(location),
                StorageWrites::InParts,
                "{location}"
            );
        }
    }

    // -- Integration tests against the real iceberg-rust writer stack ---------

    mod integration {
        use super::super::*;
        use arrow::array::{BinaryArray, Int32Array, StringArray, TimestampMicrosecondArray};
        use arrow::datatypes::TimeUnit;
        use datafusion::common::Result as DFResult;
        use datafusion::execution::memory_pool::{MemoryPool, UnboundedMemoryPool};
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
        use datafusion_comet_proto::spark_operator::{
            CompressionCodec as ProtoCodec, IcebergParquetWriteSettings, IcebergWriteCommon,
            IcebergWriterMode as ProtoIcebergWriterMode,
        };
        use futures::StreamExt;
        use iceberg::io::FileIOBuilder;
        use iceberg::spec::{
            Manifest, NestedField, PartitionSpec, PrimitiveType, Schema, Transform, Type,
        };
        use iceberg_storage_opendal::OpenDalStorageFactory;
        use parquet::file::properties::WriterProperties;
        use std::collections::HashMap;
        use std::path::PathBuf;
        use std::sync::Arc;
        use std::time::Duration;
        use tempfile::TempDir;

        use crate::execution::memory_pools::testing::PeakMemoryPool;

        fn user_schema() -> SchemaRef {
            Arc::new(ArrowSchema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("region", DataType::Utf8, false),
            ]))
        }

        fn iceberg_user_schema() -> Schema {
            Schema::builder()
                .with_schema_id(1)
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                    NestedField::required(2, "region", Type::Primitive(PrimitiveType::String))
                        .into(),
                ])
                .build()
                .unwrap()
        }

        fn batch(ids: &[i32], regions: &[&str]) -> RecordBatch {
            RecordBatch::try_new(
                user_schema(),
                vec![
                    Arc::new(Int32Array::from(ids.to_vec())),
                    Arc::new(StringArray::from(regions.to_vec())),
                ],
            )
            .unwrap()
        }

        /// Streams `batches` under their own schema, so a test can use a column layout other than
        /// [`user_schema`].
        fn input_stream(batches: Vec<RecordBatch>) -> SendableRecordBatchStream {
            let schema = batches
                .first()
                .map(RecordBatch::schema)
                .unwrap_or_else(user_schema);
            Box::pin(RecordBatchStreamAdapter::new(
                schema,
                futures::stream::iter(batches.into_iter().map(Ok::<_, DataFusionError>)),
            ))
        }

        /// A reservation no write can outgrow, for the tests that are not about memory.
        fn unbounded_reservation() -> MemoryReservation {
            let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
            MemoryConsumer::new("IcebergWriteExec[0]").register(&pool)
        }

        fn common(
            data_location: String,
            spec_json: String,
            schema_json: String,
            writer_mode: ProtoIcebergWriterMode,
        ) -> Arc<IcebergWriteCommon> {
            let settings = IcebergParquetWriteSettings {
                compression: ProtoCodec::Zstd as i32,
                compression_level: Some(3),
                row_group_size_bytes: 128 * 1024 * 1024,
                page_size_bytes: 1024 * 1024,
                dict_size_bytes: 2 * 1024 * 1024,
                page_row_limit: 20_000,
                created_by: "Apache Iceberg (Comet integration test)".to_string(),
                bloom_filters: Vec::new(),
                bloom_filter_max_bytes: ICEBERG_DEFAULT_BLOOM_FILTER_MAX_BYTES as u64,
            };
            Arc::new(IcebergWriteCommon {
                catalog_properties: HashMap::new(),
                metadata_location: "file:/tmp/metadata.json".to_string(),
                iceberg_schema_json: schema_json,
                partition_spec_json: spec_json,
                sort_order_id: 0,
                data_location,
                operation_id: "test-op".to_string(),
                target_file_size_bytes: 512 * 1024 * 1024,
                writer_mode: writer_mode as i32,
                parquet_settings: Some(settings),
                catalog_name: String::new(),
            })
        }

        async fn run(
            common: Arc<IcebergWriteCommon>,
            schema: Schema,
            spec: PartitionSpec,
            writer_mode: ProtoIcebergWriterMode,
            batches: Vec<RecordBatch>,
        ) -> DFResult<Vec<DataFile>> {
            run_with_properties(
                common,
                schema,
                spec,
                writer_mode,
                batches,
                WriterProperties::builder().build(),
            )
            .await
        }

        async fn run_with_properties(
            common: Arc<IcebergWriteCommon>,
            schema: Schema,
            spec: PartitionSpec,
            writer_mode: ProtoIcebergWriterMode,
            batches: Vec<RecordBatch>,
            writer_properties: WriterProperties,
        ) -> DFResult<Vec<DataFile>> {
            let (data_files, mut abort_guard) = run_write_task(
                input_stream(batches),
                common,
                Arc::new(schema),
                Arc::new(spec),
                writer_mode,
                writer_properties,
                Some(0),
                Some(0),
                WriteMetrics::default(),
                unbounded_reservation(),
            )
            .await?;
            // These tests assert on the written files, so they stand in for the JVM taking
            // ownership of them.
            abort_guard.disarm();
            Ok(data_files)
        }

        fn with_target_file_size(
            common: Arc<IcebergWriteCommon>,
            target_file_size_bytes: u64,
        ) -> Arc<IcebergWriteCommon> {
            Arc::new(IcebergWriteCommon {
                target_file_size_bytes,
                ..(*common).clone()
            })
        }

        fn identity_region_spec(schema: &Schema) -> PartitionSpec {
            PartitionSpec::builder(Arc::new(schema.clone()))
                .with_spec_id(1)
                .add_partition_field("region", "region", Transform::Identity)
                .unwrap()
                .build()
                .unwrap()
        }

        /// One batch of `rows` rows, with `region` deciding each row's partition.
        fn region_batch(rows: usize, region: impl Fn(usize) -> &'static str) -> RecordBatch {
            let ids: Vec<i32> = (0..rows as i32).collect();
            let regions: Vec<&str> = (0..rows).map(region).collect();
            batch(&ids, &regions)
        }

        fn record_counts(data_files: &[DataFile]) -> Vec<u64> {
            data_files.iter().map(|file| file.record_count()).collect()
        }

        #[tokio::test]
        async fn unpartitioned_write_emits_single_file_with_all_rows() {
            let temp_dir = TempDir::new().unwrap();
            let data_location = format!("file://{}", temp_dir.path().display());
            let schema = iceberg_user_schema();
            let spec = PartitionSpec::builder(Arc::new(schema.clone()))
                .build()
                .unwrap();
            let common = common(
                data_location.clone(),
                serde_json::to_string(&spec).unwrap(),
                serde_json::to_string(&schema).unwrap(),
                ProtoIcebergWriterMode::IcebergWriterUnpartitioned,
            );

            let data_files = run(
                common,
                schema,
                spec,
                ProtoIcebergWriterMode::IcebergWriterUnpartitioned,
                vec![batch(&[1, 2, 3], &["us", "eu", "us"])],
            )
            .await
            .unwrap();

            assert_eq!(data_files.len(), 1);
            assert_eq!(data_files[0].record_count(), 3);
            assert!(data_files[0]
                .file_path()
                .contains(temp_dir.path().to_str().unwrap()));
            assert!(data_files[0].file_path().ends_with(".parquet"));
        }

        // Manifest encoding and output-batch construction run after the writer has closed and can
        // still fail. `run_write_task` therefore hands its caller a guard that is still armed, so
        // the files a successful writer produced are deleted if packaging them fails.
        #[tokio::test]
        async fn a_successful_write_returns_an_armed_guard_that_can_still_delete_its_files() {
            let temp_dir = TempDir::new().unwrap();
            let data_location = format!("file://{}", temp_dir.path().display());
            let schema = iceberg_user_schema();
            let spec = PartitionSpec::builder(Arc::new(schema.clone()))
                .build()
                .unwrap();
            let common = common(
                data_location,
                serde_json::to_string(&spec).unwrap(),
                serde_json::to_string(&schema).unwrap(),
                ProtoIcebergWriterMode::IcebergWriterUnpartitioned,
            );

            let (data_files, mut abort_guard) = run_write_task(
                input_stream(vec![batch(&[1, 2, 3], &["us", "eu", "us"])]),
                common,
                Arc::new(schema),
                Arc::new(spec),
                ProtoIcebergWriterMode::IcebergWriterUnpartitioned,
                WriterProperties::builder().build(),
                Some(0),
                Some(0),
                WriteMetrics::default(),
                unbounded_reservation(),
            )
            .await
            .unwrap();

            assert!(
                abort_guard.armed,
                "the caller owns cleanup until the JVM acknowledges the handoff"
            );
            let written: Vec<PathBuf> = data_files
                .iter()
                .map(|f| PathBuf::from(f.file_path().trim_start_matches("file:")))
                .collect();
            assert!(written.iter().all(|p| p.exists()), "{written:?}");
            assert_eq!(abort_guard.locations().len(), written.len());

            // What the outer task does when `encode_data_files_as_manifest` or
            // `build_output_batch` fails.
            abort_guard.abort().await;
            assert!(written.iter().all(|p| !p.exists()), "{written:?}");
            assert!(!abort_guard.armed, "aborting also gives up ownership");
        }

        #[tokio::test]
        async fn output_stream_waits_for_jvm_eof_poll_before_releasing_cleanup() {
            for acknowledge in [false, true] {
                let temp_dir = TempDir::new().unwrap();
                let data_location = format!("file://{}", temp_dir.path().display());
                let schema = iceberg_user_schema();
                let spec = PartitionSpec::builder(Arc::new(schema.clone()))
                    .build()
                    .unwrap();
                let common = common(
                    data_location,
                    serde_json::to_string(&spec).unwrap(),
                    serde_json::to_string(&schema).unwrap(),
                    ProtoIcebergWriterMode::IcebergWriterUnpartitioned,
                );
                let (data_files, guard) = run_write_task(
                    input_stream(vec![batch(&[1], &["us"])]),
                    common,
                    Arc::new(schema),
                    Arc::new(spec),
                    ProtoIcebergWriterMode::IcebergWriterUnpartitioned,
                    WriterProperties::builder().build(),
                    Some(0),
                    Some(0),
                    WriteMetrics::default(),
                    unbounded_reservation(),
                )
                .await
                .unwrap();

                let written: Vec<PathBuf> = data_files
                    .iter()
                    .map(|file| PathBuf::from(file.file_path().trim_start_matches("file:")))
                    .collect();
                assert!(!written.is_empty());
                assert!(written.iter().all(|path| path.exists()));

                let output =
                    build_output_batch(vec![], &guard.locations(), &build_output_schema()).unwrap();
                let mut stream = Box::pin(output_with_cleanup_ack(output, guard));
                assert!(stream.next().await.unwrap().is_ok());

                if acknowledge {
                    assert!(stream.next().await.is_none());
                }
                drop(stream);

                if acknowledge {
                    assert!(written.iter().all(|path| path.exists()));
                } else {
                    tokio::time::timeout(Duration::from_secs(5), async {
                        while written.iter().any(|path| path.exists()) {
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                    })
                    .await
                    .expect("dropping an unacknowledged output must delete its files");
                }
            }
        }

        #[tokio::test]
        async fn fanout_partitioned_write_produces_one_file_per_partition() {
            let temp_dir = TempDir::new().unwrap();
            let data_location = format!("file://{}", temp_dir.path().display());
            let schema = iceberg_user_schema();
            let spec = identity_region_spec(&schema);
            let common = common(
                data_location,
                serde_json::to_string(&spec).unwrap(),
                serde_json::to_string(&schema).unwrap(),
                ProtoIcebergWriterMode::IcebergWriterFanout,
            );

            let data_files = run(
                common,
                schema,
                spec,
                ProtoIcebergWriterMode::IcebergWriterFanout,
                vec![batch(&[1, 2, 3, 4], &["us", "eu", "us", "eu"])],
            )
            .await
            .unwrap();

            assert_eq!(data_files.len(), 2);
            let total: u64 = data_files.iter().map(|f| f.record_count()).sum();
            assert_eq!(total, 4);
        }

        /// A fanout task's data files must come back in a deterministic order.
        ///
        /// The order a fanout write closes its files in depends on the order its rows arrived in
        /// and on which partitions it closed early. That order would become the manifest entry
        /// order, which becomes the scan-task order, which becomes the row order of an unordered
        /// `SELECT *`. Iceberg's own
        /// `TestMetadataTablesWithPartitionEvolution.testPartitionColumnNamedPartition` compares
        /// such a `SELECT *` positionally against what iceberg-java wrote, and fails when the
        /// two disagree. See https://github.com/apache/datafusion-comet/issues/5776.
        ///
        /// Eight partitions rather than two: a random permutation matching sorted order by luck
        /// is 1 in 8!.
        #[tokio::test]
        async fn fanout_write_returns_data_files_in_a_deterministic_order() {
            let temp_dir = TempDir::new().unwrap();
            let data_location = format!("file://{}", temp_dir.path().display());
            let schema = iceberg_user_schema();
            let spec = identity_region_spec(&schema);
            let common = common(
                data_location,
                serde_json::to_string(&spec).unwrap(),
                serde_json::to_string(&schema).unwrap(),
                ProtoIcebergWriterMode::IcebergWriterFanout,
            );

            let regions = ["r0", "r1", "r2", "r3", "r4", "r5", "r6", "r7"];
            let data_files = run(
                common,
                schema,
                spec,
                ProtoIcebergWriterMode::IcebergWriterFanout,
                vec![batch(&[0, 1, 2, 3, 4, 5, 6, 7], &regions)],
            )
            .await
            .unwrap();

            assert_eq!(data_files.len(), regions.len());
            let paths: Vec<&str> = data_files.iter().map(|f| f.file_path()).collect();
            let mut sorted = paths.clone();
            sorted.sort_unstable();
            assert_eq!(
                paths, sorted,
                "fanout data files are not in file-path order"
            );
        }

        /// The fanout split keeps every row with its partition, in batch order, and emits the
        /// partitions in the order they first appear, so a task names its files in the same order
        /// on every run.
        #[test]
        fn fanout_split_groups_rows_in_first_appearance_order() {
            use arrow::array::AsArray;
            use arrow::datatypes::Int32Type;

            let schema = Arc::new(iceberg_user_schema());
            let spec = Arc::new(identity_region_spec(&schema));
            let splitter = PartitionSplitter::try_new(
                spec,
                schema,
                RowSlicer::for_schema(user_schema().as_ref()),
            )
            .unwrap();
            let groups = |batch: &RecordBatch| -> Vec<(IcebergStruct, Vec<i32>)> {
                splitter
                    .split_groups(batch)
                    .unwrap()
                    .into_iter()
                    .map(|(key, part)| {
                        let ids = part.column(0).as_primitive::<Int32Type>().values().to_vec();
                        (key.data().clone(), ids)
                    })
                    .collect()
            };
            let region = |name: &str| IcebergStruct::from_iter([Some(Literal::string(name))]);

            let interleaved = batch(&[0, 1, 2, 3, 4, 5], &["us", "eu", "us", "ap", "eu", "us"]);
            assert_eq!(
                groups(&interleaved),
                [
                    (region("us"), vec![0, 2, 5]),
                    (region("eu"), vec![1, 4]),
                    (region("ap"), vec![3]),
                ]
            );

            // A batch that is all one partition is handed back whole rather than gathered.
            let single = batch(&[0, 1, 2], &["eu", "eu", "eu"]);
            let parts = splitter.split_groups(&single).unwrap();
            assert_eq!(parts.len(), 1);
            assert!(parts[0]
                .1
                .column(1)
                .to_data()
                .ptr_eq(&single.column(1).to_data()));
            assert!(splitter
                .split_groups(&single.slice(0, 0))
                .unwrap()
                .is_empty());
        }

        #[tokio::test]
        async fn clustered_partitioned_write_handles_sorted_input() {
            let temp_dir = TempDir::new().unwrap();
            let data_location = format!("file://{}", temp_dir.path().display());
            let schema = iceberg_user_schema();
            let spec = identity_region_spec(&schema);
            let common = common(
                data_location,
                serde_json::to_string(&spec).unwrap(),
                serde_json::to_string(&schema).unwrap(),
                ProtoIcebergWriterMode::IcebergWriterClustered,
            );

            // ClusteredWriter requires partition-sorted input.
            let data_files = run(
                common,
                schema,
                spec,
                ProtoIcebergWriterMode::IcebergWriterClustered,
                vec![batch(&[1, 2, 3, 4], &["eu", "eu", "us", "us"])],
            )
            .await
            .unwrap();

            assert_eq!(data_files.len(), 2);
            let total: u64 = data_files.iter().map(|f| f.record_count()).sum();
            assert_eq!(total, 4);
        }

        // Regression: the partition splitter groups through a HashMap whose iteration order is
        // unspecified, but ClusteredWriter errors when a closed partition is revisited. With a
        // partition spanning a batch boundary and multiple partitions per batch, only the
        // first-occurrence write order is correct.
        #[tokio::test]
        async fn clustered_write_survives_partition_spanning_batch_boundary() {
            let temp_dir = TempDir::new().unwrap();
            let data_location = format!("file://{}", temp_dir.path().display());
            let schema = iceberg_user_schema();
            let spec = identity_region_spec(&schema);
            let common = common(
                data_location,
                serde_json::to_string(&spec).unwrap(),
                serde_json::to_string(&schema).unwrap(),
                ProtoIcebergWriterMode::IcebergWriterClustered,
            );

            // Partition "eu" continues from batch 1 into batch 2; each batch spans partitions.
            let data_files = run(
                common,
                schema,
                spec,
                ProtoIcebergWriterMode::IcebergWriterClustered,
                vec![
                    batch(&[1, 2, 3], &["de", "de", "eu"]),
                    batch(&[4, 5], &["eu", "us"]),
                ],
            )
            .await
            .unwrap();

            assert_eq!(data_files.len(), 3);
            let total: u64 = data_files.iter().map(|f| f.record_count()).sum();
            assert_eq!(total, 5);
        }

        /// Runs a clustered write over input that revisits a closed partition, and returns the
        /// `CometError::IllegalState` message it has to fail with.
        ///
        /// Driving the real iceberg-rust writer is what makes these tests the tripwire for
        /// [`UNSORTED_INPUT_MESSAGE_PREFIX`] going stale on an iceberg-rust bump: the translation
        /// stops matching and the error arrives as a plain `iceberg::Error` instead.
        async fn unclustered_write_message(
            schema: Schema,
            spec: PartitionSpec,
            batches: Vec<RecordBatch>,
        ) -> String {
            let temp_dir = TempDir::new().unwrap();
            let common = common(
                format!("file://{}", temp_dir.path().display()),
                serde_json::to_string(&spec).unwrap(),
                serde_json::to_string(&schema).unwrap(),
                ProtoIcebergWriterMode::IcebergWriterClustered,
            );
            let err = run(
                common,
                schema,
                spec,
                ProtoIcebergWriterMode::IcebergWriterClustered,
                batches,
            )
            .await
            .unwrap_err();
            let comet_error = match &err {
                DataFusionError::External(external) => external.downcast_ref::<CometError>(),
                _ => None,
            };
            match comet_error {
                Some(CometError::IllegalState(message)) => message.clone(),
                _ => panic!("expected CometError::IllegalState, got {err:?}"),
            }
        }

        /// Builds an identity-partitioned single-column spec over `schema`.
        fn identity_spec(schema: &Schema, column: &str) -> PartitionSpec {
            PartitionSpec::builder(Arc::new(schema.clone()))
                .with_spec_id(1)
                .add_partition_field(column, column, Transform::Identity)
                .unwrap()
                .build()
                .unwrap()
        }

        /// Unclustered input must be rejected with iceberg-java's `ClusteredWriter` error rather
        /// than iceberg-rust's "The input is not sorted!", and it has to reach the JVM as an
        /// `IllegalStateException`. Iceberg's own `TestRequiredDistributionAndOrdering` asserts
        /// both. See https://github.com/apache/datafusion-comet/issues/5698.
        #[tokio::test]
        async fn clustered_write_rejects_unclustered_input_like_iceberg_java() {
            let schema = iceberg_user_schema();
            let spec = identity_spec(&schema, "region");
            // "eu" is revisited after the writer has moved on to "us" and closed it.
            let message = unclustered_write_message(
                schema,
                spec,
                vec![batch(&[1, 2], &["eu", "us"]), batch(&[3], &["eu"])],
            )
            .await;

            // The wording itself is pinned against the real JVM writer by
            // CometIcebergWriteActionSuite; here it only has to carry the right context.
            assert_eq!(
                message,
                format!(
                    "{NOT_CLUSTERED_ROWS_ERROR_MSG_TEMPLATE}\
                     partition 'region=eu' in spec [\n  1000: region: identity(2)\n]"
                )
            );
        }

        /// iceberg-java base64-encodes a binary partition value where iceberg-rust's
        /// `PartitionKey::to_path` writes uppercase hex, so the error has to go through the same
        /// Java-compatible renderer that names the data directories.
        #[tokio::test]
        async fn unclustered_binary_partition_renders_like_iceberg_java() {
            let schema = Schema::builder()
                .with_schema_id(1)
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                    NestedField::required(2, "part", Type::Primitive(PrimitiveType::Binary)).into(),
                ])
                .build()
                .unwrap();
            let spec = identity_spec(&schema, "part");
            let arrow_schema = Arc::new(ArrowSchema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("part", DataType::Binary, false),
            ]));
            let batch = |ids: &[i32], parts: Vec<&[u8]>| {
                RecordBatch::try_new(
                    Arc::clone(&arrow_schema),
                    vec![
                        Arc::new(Int32Array::from(ids.to_vec())),
                        Arc::new(BinaryArray::from(parts)),
                    ],
                )
                .unwrap()
            };

            let message = unclustered_write_message(
                schema,
                spec,
                vec![
                    batch(&[1, 2], vec![&[0x00, 0x01, 0xFF], &[0x00]]),
                    batch(&[3], vec![&[0x00, 0x01, 0xFF]]),
                ],
            )
            .await;

            // base64(00 01 FF) = "AAH/", form-urlencoded to "AAH%2F". iceberg-rust would have
            // rendered the same bytes as "0001FF".
            assert!(
                message
                    .ends_with("partition 'part=AAH%2F' in spec [\n  1000: part: identity(2)\n]"),
                "{message}"
            );
        }

        /// iceberg-rust's `Transform::to_human_string` panics on a pre-epoch `timestamptz` with a
        /// sub-second part, so routing the error through `PartitionKey::to_path` would crash the
        /// task instead of raising `IllegalStateException`.
        #[tokio::test]
        async fn unclustered_negative_timestamptz_partition_renders_like_iceberg_java() {
            let schema = Schema::builder()
                .with_schema_id(1)
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                    NestedField::required(2, "ts", Type::Primitive(PrimitiveType::Timestamptz))
                        .into(),
                ])
                .build()
                .unwrap();
            let spec = identity_spec(&schema, "ts");
            let arrow_schema = Arc::new(ArrowSchema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new(
                    "ts",
                    DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into())),
                    false,
                ),
            ]));
            let batch = |ids: &[i32], micros: &[i64]| {
                RecordBatch::try_new(
                    Arc::clone(&arrow_schema),
                    vec![
                        Arc::new(Int32Array::from(ids.to_vec())),
                        Arc::new(
                            TimestampMicrosecondArray::from(micros.to_vec())
                                .with_timezone("+00:00"),
                        ),
                    ],
                )
                .unwrap()
            };

            // -1_500_000 micros is 1969-12-31T23:59:58.5Z -- negative with a sub-second part.
            let message = unclustered_write_message(
                schema,
                spec,
                vec![batch(&[1, 2], &[-1_500_000, 0]), batch(&[3], &[-1_500_000])],
            )
            .await;

            assert!(
                message.ends_with(
                    "partition 'ts=1969-12-31T23%3A59%3A58.5%2B00%3A00' in spec \
                     [\n  1000: ts: identity(2)\n]"
                ),
                "{message}"
            );
        }

        /// The transform rendering in [`format_partition_spec`] has to match iceberg-java's
        /// `PartitionField.toString` for the parameterised transforms too.
        #[test]
        fn partition_spec_renders_like_iceberg_java() {
            let schema = iceberg_user_schema();
            let spec = PartitionSpec::builder(Arc::new(schema))
                .with_spec_id(7)
                .add_partition_field("id", "id_bucket", Transform::Bucket(8))
                .unwrap()
                .add_partition_field("region", "region_trunc", Transform::Truncate(4))
                .unwrap()
                .build()
                .unwrap();
            assert_eq!(
                format_partition_spec(&spec),
                "[\n  1000: id_bucket: bucket[8](1)\n  1001: region_trunc: truncate[4](2)\n]"
            );
        }

        // -- Rolling cadence ------------------------------------------------

        /// Runs one task against a fresh table directory and returns the record count of every
        /// data file it produced, in write order.
        async fn write_and_count(
            writer_mode: ProtoIcebergWriterMode,
            target_file_size_bytes: u64,
            batches: Vec<RecordBatch>,
        ) -> Vec<u64> {
            let temp_dir = TempDir::new().unwrap();
            let data_location = format!("file://{}", temp_dir.path().display());
            let schema = iceberg_user_schema();
            let spec = match writer_mode {
                ProtoIcebergWriterMode::IcebergWriterUnpartitioned => {
                    PartitionSpec::builder(Arc::new(schema.clone()))
                        .build()
                        .unwrap()
                }
                _ => identity_region_spec(&schema),
            };
            let common = with_target_file_size(
                common(
                    data_location,
                    serde_json::to_string(&spec).unwrap(),
                    serde_json::to_string(&schema).unwrap(),
                    writer_mode,
                ),
                target_file_size_bytes,
            );
            let data_files = run(common, schema, spec, writer_mode, batches)
                .await
                .unwrap();
            record_counts(&data_files)
        }

        /// A target of one byte trips every check, so the file count is exactly the number of
        /// checks: iceberg-java checks every 1000 rows of the open file, which turns 4000 rows
        /// into four 1000-row files even when they all arrive in one batch. This is
        /// `TestSparkDataWrite.testUnpartitionedCreateWithTargetFileSizeViaTableProperties`
        /// reduced to a single task.
        #[tokio::test]
        async fn unpartitioned_write_rolls_every_thousand_rows_inside_one_batch() {
            let rows = write_and_count(
                ProtoIcebergWriterMode::IcebergWriterUnpartitioned,
                1,
                vec![region_batch(4000, |_| "us")],
            )
            .await;
            assert_eq!(rows, vec![1000; 4]);
        }

        /// The row-granular check must not roll a file that has not reached the target: the
        /// default 512 MiB target keeps 4000 rows in one file even though they are handed to the
        /// writer in four units.
        #[tokio::test]
        async fn unpartitioned_write_keeps_one_file_below_the_target() {
            let rows = write_and_count(
                ProtoIcebergWriterMode::IcebergWriterUnpartitioned,
                512 * 1024 * 1024,
                vec![region_batch(4000, |_| "us")],
            )
            .await;
            assert_eq!(rows, vec![4000]);
        }

        /// The roll point must not depend on how Spark batched the rows: 4000 rows arriving as
        /// five 800-row batches -- the shape a `coalesce(1)` over a local relation produces --
        /// roll into the same four 1000-row files as one batch of 4000 would. Cutting each batch
        /// on its own would give five 800-row files instead.
        #[tokio::test]
        async fn unpartitioned_write_rolls_on_the_same_grid_across_batches() {
            let rows = write_and_count(
                ProtoIcebergWriterMode::IcebergWriterUnpartitioned,
                1,
                (0..5).map(|_| region_batch(800, |_| "us")).collect(),
            )
            .await;
            assert_eq!(rows, vec![1000; 4]);
        }

        /// Every row still reaches a file when the batches do not add up to whole units: 4500 rows
        /// leave a 500-row remainder, which iceberg-java also writes as a trailing short file.
        #[tokio::test]
        async fn unpartitioned_write_flushes_the_trailing_partial_unit() {
            let rows = write_and_count(
                ProtoIcebergWriterMode::IcebergWriterUnpartitioned,
                1,
                (0..6)
                    .map(|batch| region_batch(if batch == 5 { 500 } else { 800 }, |_| "us"))
                    .collect(),
            )
            .await;
            assert_eq!(rows, vec![1000, 1000, 1000, 1000, 500]);
        }

        /// Rows are counted per partition file, not per input batch, so each of two interleaved
        /// partitions rolls on its own 1000-row boundaries. This is
        /// `TestSparkDataWrite.testPartitionedCreateWithTargetFileSizeViaOption` with the fanout
        /// writer.
        #[tokio::test]
        async fn fanout_write_rolls_each_partition_every_thousand_rows() {
            let rows = write_and_count(
                ProtoIcebergWriterMode::IcebergWriterFanout,
                1,
                vec![region_batch(
                    4000,
                    |row| {
                        if row % 2 == 0 {
                            "us"
                        } else {
                            "eu"
                        }
                    },
                )],
            )
            .await;
            assert_eq!(rows, vec![1000; 4]);
        }

        /// A fanout partition's grid follows its own rows across batches too: two partitions
        /// receiving 250 rows each per batch still roll every 1000 rows of that partition.
        #[tokio::test]
        async fn fanout_write_paces_each_partition_across_batches() {
            let rows = write_and_count(
                ProtoIcebergWriterMode::IcebergWriterFanout,
                1,
                (0..8)
                    .map(|_| region_batch(500, |row| if row % 2 == 0 { "us" } else { "eu" }))
                    .collect(),
            )
            .await;
            assert_eq!(rows, vec![1000; 4]);
        }

        /// The clustered writer sees the same cadence: 2000 sorted rows per partition roll into
        /// two 1000-row files each.
        #[tokio::test]
        async fn clustered_write_rolls_each_partition_every_thousand_rows() {
            let rows = write_and_count(
                ProtoIcebergWriterMode::IcebergWriterClustered,
                1,
                vec![region_batch(
                    4000,
                    |row| {
                        if row < 2000 {
                            "eu"
                        } else {
                            "us"
                        }
                    },
                )],
            )
            .await;
            assert_eq!(rows, vec![1000; 4]);
        }

        /// The clustered writer closes a partition's file when the next key arrives, so a
        /// partition's leftover rows must go out before the switch -- and the new partition starts
        /// a fresh grid, exactly as a new `RollingFileWriter` does on the JVM. Here 1500 sorted
        /// rows per partition arrive 500 at a time.
        #[tokio::test]
        async fn clustered_write_flushes_leftovers_before_the_next_partition() {
            let rows = write_and_count(
                ProtoIcebergWriterMode::IcebergWriterClustered,
                1,
                (0..6)
                    .map(|batch| region_batch(500, move |_| if batch < 3 { "eu" } else { "us" }))
                    .collect(),
            )
            .await;
            assert_eq!(rows, vec![1000, 500, 1000, 500]);
        }

        /// Writes `batches` through a fresh table partitioned by `region` (or not, for the
        /// unpartitioned mode) and returns its data files, with the directory they live in.
        async fn write_files(
            writer_mode: ProtoIcebergWriterMode,
            batches: Vec<RecordBatch>,
        ) -> (TempDir, Vec<DataFile>) {
            write_files_with_properties(writer_mode, batches, WriterProperties::builder().build())
                .await
        }

        async fn write_files_with_properties(
            writer_mode: ProtoIcebergWriterMode,
            batches: Vec<RecordBatch>,
            writer_properties: WriterProperties,
        ) -> (TempDir, Vec<DataFile>) {
            let temp_dir = TempDir::new().unwrap();
            let data_location = format!("file://{}", temp_dir.path().display());
            let schema = iceberg_user_schema();
            let spec = match writer_mode {
                ProtoIcebergWriterMode::IcebergWriterUnpartitioned => {
                    PartitionSpec::builder(Arc::new(schema.clone()))
                        .build()
                        .unwrap()
                }
                _ => identity_region_spec(&schema),
            };
            let common = common(
                data_location,
                serde_json::to_string(&spec).unwrap(),
                serde_json::to_string(&schema).unwrap(),
                writer_mode,
            );
            let data_files = run_with_properties(
                common,
                schema,
                spec,
                writer_mode,
                batches,
                writer_properties,
            )
            .await
            .unwrap();
            (temp_dir, data_files)
        }

        /// For every column chunk of `data_file`, its column and whether it has a dictionary page.
        fn dictionary_pages(data_file: &DataFile) -> Vec<(String, bool)> {
            use parquet::file::reader::{FileReader, SerializedFileReader};
            let path = data_file.file_path().trim_start_matches("file://");
            let reader = SerializedFileReader::new(std::fs::File::open(path).unwrap()).unwrap();
            reader
                .metadata()
                .row_groups()
                .iter()
                .flat_map(|row_group| row_group.columns())
                .map(|chunk| {
                    (
                        chunk.column_path().string(),
                        chunk.dictionary_page_offset().is_some(),
                    )
                })
                .collect()
        }

        /// A column of unique values gets no dictionary page, as iceberg-java writes it, while a
        /// repetitive one keeps its dictionary (apache/datafusion-comet#6114). parquet-rs alone
        /// would dictionary-encode `id` until its dictionary filled.
        #[tokio::test]
        async fn a_unique_column_is_written_without_a_dictionary() {
            let batches = (0..3)
                .map(|batch| {
                    let ids: Vec<i32> = (batch * 8192..(batch + 1) * 8192).collect();
                    let regions: Vec<&str> = ids
                        .iter()
                        .map(|id| if id % 2 == 0 { "us" } else { "eu" })
                        .collect();
                    self::batch(&ids, &regions)
                })
                .collect();
            let (_dir, data_files) =
                write_files(ProtoIcebergWriterMode::IcebergWriterUnpartitioned, batches).await;
            assert_eq!(data_files.len(), 1);
            assert_eq!(
                dictionary_pages(&data_files[0]),
                vec![("id".to_string(), false), ("region".to_string(), true)]
            );
        }

        /// Every partition chooses from its own rows. `id` is unique in `us` but cycles through
        /// three values in `eu`, so only the `eu` file keeps a dictionary for it, as it would from
        /// iceberg-java's per-partition writers. A choice made once for the whole task would treat
        /// both partitions alike.
        #[tokio::test]
        async fn each_partition_chooses_its_own_dictionaries() {
            let id = |row: i32, region: &str| if region == "us" { row } else { row % 3 };
            let interleaved: Vec<RecordBatch> = (0..2)
                .map(|batch| {
                    let rows = batch * 3000..(batch + 1) * 3000;
                    let regions: Vec<&str> = rows
                        .clone()
                        .map(|row| if row % 2 == 0 { "us" } else { "eu" })
                        .collect();
                    let ids: Vec<i32> = rows
                        .zip(&regions)
                        .map(|(row, region)| id(row, region))
                        .collect();
                    self::batch(&ids, &regions)
                })
                .collect();
            let sorted: Vec<RecordBatch> = ["eu", "us"]
                .into_iter()
                .map(|region| {
                    let ids: Vec<i32> = (0..3000).map(|row| id(row, region)).collect();
                    self::batch(&ids, &vec![region; 3000])
                })
                .collect();
            for (writer_mode, batches) in [
                (ProtoIcebergWriterMode::IcebergWriterFanout, interleaved),
                (ProtoIcebergWriterMode::IcebergWriterClustered, sorted),
            ] {
                let (_dir, data_files) = write_files(writer_mode, batches).await;
                let mut layouts: Vec<(bool, Vec<(String, bool)>)> = data_files
                    .iter()
                    .map(|file| {
                        (
                            file.file_path().contains("region=eu"),
                            dictionary_pages(file),
                        )
                    })
                    .collect();
                layouts.sort();
                assert_eq!(
                    layouts,
                    vec![
                        (
                            false,
                            vec![("id".to_string(), false), ("region".to_string(), true)]
                        ),
                        (
                            true,
                            vec![("id".to_string(), true), ("region".to_string(), true)]
                        ),
                    ],
                    "{writer_mode:?}"
                );
            }
        }

        /// The partitions of a fanout write hold back no more rows between them than one partition
        /// may. Ten partitions of 1000 unique ids fill the 50 KiB row group size between them,
        /// though none fills it alone, so each makes its choice from those rows and writes `id`
        /// plain -- where the 1000 repeats of one id each gets next would have kept a dictionary.
        #[tokio::test]
        async fn fanout_partitions_share_one_limit_on_held_rows() {
            let regions: Vec<String> = (0..10).map(|p| format!("r{p}")).collect();
            let batch_of = |id: &dyn Fn(i32) -> i32| {
                let ids: Vec<i32> = (0..10_000).map(id).collect();
                let rows: Vec<&str> = (0..10_000)
                    .map(|row| regions[row as usize / 1000].as_str())
                    .collect();
                self::batch(&ids, &rows)
            };
            let batches = vec![batch_of(&|row| row), batch_of(&|_| 7)];
            let properties = WriterProperties::builder()
                .set_max_row_group_bytes(Some(50 * 1024))
                .build();
            let (_dir, data_files) = write_files_with_properties(
                ProtoIcebergWriterMode::IcebergWriterFanout,
                batches,
                properties,
            )
            .await;
            assert_eq!(record_counts(&data_files), vec![2000; 10]);
            for file in &data_files {
                assert!(
                    dictionary_pages(file)
                        .iter()
                        .all(|(column, dictionary)| column != "id" || !dictionary),
                    "{} keeps a dictionary for id",
                    file.file_path()
                );
            }
        }

        /// Cutting a batch into pieces must not disturb the NaN counts the JVM carries into the
        /// manifest. iceberg-rust's visitor reads list children through `values()`, which ignores
        /// a slice's offset window, so a zero-copy slice would report every NaN in the batch once
        /// per piece -- three pieces here, and a `nan_value_count` that reaches `record_count`
        /// makes Iceberg's metrics evaluator prune the file from ordinary comparisons.
        #[tokio::test]
        async fn nan_counts_stay_exact_when_a_list_of_double_is_cut_into_pieces() {
            use arrow::array::{Array, ListArray};
            use arrow::datatypes::Float64Type;
            use iceberg::spec::ListType;

            let temp_dir = TempDir::new().unwrap();
            let data_location = format!("file://{}", temp_dir.path().display());
            let schema = Schema::builder()
                .with_schema_id(1)
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                    NestedField::optional(
                        2,
                        "vals",
                        Type::List(ListType {
                            element_field: NestedField::list_element(
                                3,
                                Type::Primitive(PrimitiveType::Double),
                                true,
                            )
                            .into(),
                        }),
                    )
                    .into(),
                ])
                .build()
                .unwrap();
            let spec = PartitionSpec::builder(Arc::new(schema.clone()))
                .build()
                .unwrap();
            let common = common(
                data_location,
                serde_json::to_string(&spec).unwrap(),
                serde_json::to_string(&schema).unwrap(),
                ProtoIcebergWriterMode::IcebergWriterUnpartitioned,
            );

            // 2500 rows -> three pieces; one NaN in each piece.
            let rows = 2 * ROWS_DIVISOR + 500;
            let nan_rows = [7usize, ROWS_DIVISOR + 7, 2 * ROWS_DIVISOR + 7];
            let vals = ListArray::from_iter_primitive::<Float64Type, _, _>((0..rows).map(|row| {
                Some(vec![
                    Some(row as f64),
                    Some(if nan_rows.contains(&row) {
                        f64::NAN
                    } else {
                        0.5
                    }),
                ])
            }));
            let input_schema = Arc::new(ArrowSchema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("vals", vals.data_type().clone(), true),
            ]));
            let batch = RecordBatch::try_new(
                input_schema,
                vec![
                    Arc::new(Int32Array::from_iter_values(0..rows as i32)),
                    Arc::new(vals),
                ],
            )
            .unwrap();

            let data_files = run(
                common,
                schema,
                spec,
                ProtoIcebergWriterMode::IcebergWriterUnpartitioned,
                vec![batch],
            )
            .await
            .unwrap();

            assert_eq!(record_counts(&data_files), vec![rows as u64]);
            assert_eq!(
                data_files[0].nan_value_counts().get(&3),
                Some(&(nan_rows.len() as u64)),
                "nan counts: {:?}",
                data_files[0].nan_value_counts()
            );
        }

        /// A batch can reach the writer already sliced, as a `LIMIT ... OFFSET` hands it on. Its
        /// list and map children then still hold the rows outside the slice, which are not
        /// written, so their NaNs must not be counted either -- by any of the three writers, each of
        /// which can pass a single-partition batch through whole. The nested columns hold doubles,
        /// floats and a struct of doubles, and every tenth row of each is NULL.
        /// See https://github.com/apache/datafusion-comet/issues/6146.
        #[tokio::test]
        async fn nan_counts_ignore_rows_outside_an_already_sliced_batch() {
            use arrow::array::{
                Array, Float64Array, Float64Builder, ListArray, MapBuilder, StringBuilder,
                StructArray,
            };
            use arrow::buffer::{NullBuffer, OffsetBuffer};
            use arrow::datatypes::{Float32Type, Float64Type};
            use iceberg::spec::{ListType, MapType, StructType};

            const ROWS: usize = ROWS_DIVISOR + 100;
            const NAN_ROWS: [usize; 5] = [3, 50, 60, 90, ROWS_DIVISOR + 70];
            let value = |row: usize| {
                if NAN_ROWS.contains(&row) {
                    f64::NAN
                } else {
                    row as f64
                }
            };
            // A NULL entry holds no elements, as arrow's builders lay one out.
            // `nan_counts_skip_values_under_null_parents` covers one that still holds some.
            let present = |row: usize| row % 10 != 7;
            let list_type = |id: i32, ty: Type| {
                Type::List(ListType {
                    element_field: NestedField::list_element(id, ty, false).into(),
                })
            };

            let schema = Schema::builder()
                .with_schema_id(1)
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                    NestedField::required(2, "region", Type::Primitive(PrimitiveType::String))
                        .into(),
                    NestedField::optional(
                        3,
                        "vals",
                        list_type(4, Type::Primitive(PrimitiveType::Double)),
                    )
                    .into(),
                    NestedField::optional(
                        5,
                        "m",
                        Type::Map(MapType {
                            key_field: NestedField::map_key_element(
                                6,
                                Type::Primitive(PrimitiveType::String),
                            )
                            .into(),
                            value_field: NestedField::map_value_element(
                                7,
                                Type::Primitive(PrimitiveType::Double),
                                false,
                            )
                            .into(),
                        }),
                    )
                    .into(),
                    NestedField::optional(
                        8,
                        "fvals",
                        list_type(9, Type::Primitive(PrimitiveType::Float)),
                    )
                    .into(),
                    NestedField::optional(
                        10,
                        "points",
                        list_type(
                            11,
                            Type::Struct(StructType::new(vec![NestedField::required(
                                12,
                                "x",
                                Type::Primitive(PrimitiveType::Double),
                            )
                            .into()])),
                        ),
                    )
                    .into(),
                ])
                .build()
                .unwrap();

            let vals = ListArray::from_iter_primitive::<Float64Type, _, _>(
                (0..ROWS).map(|row| present(row).then(|| vec![Some(value(row))])),
            );
            let mut map = MapBuilder::new(None, StringBuilder::new(), Float64Builder::new());
            for row in 0..ROWS {
                if present(row) {
                    map.keys().append_value("k");
                    map.values().append_value(value(row));
                }
                map.append(present(row)).unwrap();
            }
            let map = map.finish();
            let fvals = ListArray::from_iter_primitive::<Float32Type, _, _>(
                (0..ROWS).map(|row| present(row).then(|| vec![Some(value(row) as f32)])),
            );
            let xs =
                Float64Array::from_iter_values((0..ROWS).filter(|&row| present(row)).map(value));
            let points = StructArray::try_from(vec![("x", Arc::new(xs) as ArrayRef)]).unwrap();
            let points = ListArray::new(
                Arc::new(Field::new("element", points.data_type().clone(), false)),
                OffsetBuffer::from_lengths((0..ROWS).map(|row| usize::from(present(row)))),
                Arc::new(points),
                Some(NullBuffer::from_iter((0..ROWS).map(present))),
            );
            let full = RecordBatch::try_new(
                Arc::new(ArrowSchema::new(vec![
                    Field::new("id", DataType::Int32, false),
                    Field::new("region", DataType::Utf8, false),
                    Field::new("vals", vals.data_type().clone(), true),
                    Field::new("m", map.data_type().clone(), true),
                    Field::new("fvals", fvals.data_type().clone(), true),
                    Field::new("points", points.data_type().clone(), true),
                ])),
                vec![
                    Arc::new(Int32Array::from_iter_values(0..ROWS as i32)),
                    Arc::new(StringArray::from(vec!["us"; ROWS])),
                    Arc::new(vals),
                    Arc::new(map),
                    Arc::new(fvals),
                    Arc::new(points),
                ],
            )
            .unwrap();

            let unpartitioned = PartitionSpec::builder(Arc::new(schema.clone()))
                .build()
                .unwrap();
            let by_region = identity_region_spec(&schema);
            let writers = [
                (
                    ProtoIcebergWriterMode::IcebergWriterUnpartitioned,
                    &unpartitioned,
                ),
                (ProtoIcebergWriterMode::IcebergWriterFanout, &by_region),
                (ProtoIcebergWriterMode::IcebergWriterClustered, &by_region),
            ];
            // A limit's leading window, one that leaves rows out at both ends, and one that fills
            // exactly one unit, which `RowSlicer::slice` rather than `detach` hands on whole.
            for (offset, len) in [(0, 10), (40, 25), (50, ROWS_DIVISOR)] {
                let window = offset..offset + len;
                let expected = NAN_ROWS.iter().filter(|row| window.contains(*row)).count() as u64;
                for (mode, spec) in writers {
                    let temp_dir = TempDir::new().unwrap();
                    let common = common(
                        format!("file://{}", temp_dir.path().display()),
                        serde_json::to_string(spec).unwrap(),
                        serde_json::to_string(&schema).unwrap(),
                        mode,
                    );
                    let data_files = run(
                        common,
                        schema.clone(),
                        spec.clone(),
                        mode,
                        vec![full.slice(offset, len)],
                    )
                    .await
                    .unwrap();

                    let what = format!("{mode:?} over rows {window:?}");
                    assert_eq!(record_counts(&data_files), vec![len as u64], "{what}");
                    let nan_counts = data_files[0].nan_value_counts();
                    assert_eq!(nan_counts.get(&4), Some(&expected), "{what}: list NaNs");
                    assert_eq!(nan_counts.get(&7), Some(&expected), "{what}: map NaNs");
                    assert_eq!(nan_counts.get(&9), Some(&expected), "{what}: float NaNs");
                    assert_eq!(nan_counts.get(&12), Some(&expected), "{what}: struct NaNs");
                }
            }
        }

        /// A NULL struct keeps its fields' values, and a NULL list or map entry can still point at
        /// elements. `nullif` lays out both, since it replaces only the top-level validity, and
        /// Comet runs `IF(cond, col, NULL)` over a nested column through it. Parquet writes nothing
        /// under a NULL parent, so iceberg-java counts no NaN there, and the native writer must not
        /// either: through each of the three writers, over a whole batch and over a slice of one.
        /// Every float in the batch is NaN, so each count is the number of values written.
        /// See https://github.com/apache/datafusion-comet/issues/6562.
        #[tokio::test]
        async fn nan_counts_skip_values_under_null_parents() {
            use arrow::array::{
                BooleanArray, Float64Array, Float64Builder, ListArray, MapBuilder, StringBuilder,
                StructArray,
            };
            use arrow::buffer::OffsetBuffer;
            use arrow::compute::nullif;
            use iceberg::spec::{ListType, MapType, StructType};
            use std::collections::BTreeMap;

            const ROWS: usize = 12;
            // NULLs the slots where `null` holds and leaves everything under them in place.
            let null_where = |array: ArrayRef, null: fn(usize) -> bool| -> ArrayRef {
                let mask = BooleanArray::from_iter((0..array.len()).map(|i| Some(null(i))));
                nullif(&array, &mask).unwrap()
            };
            let nans =
                |len: usize| -> ArrayRef { Arc::new(Float64Array::from(vec![f64::NAN; len])) };
            let struct_of = |name: &str, child: ArrayRef| -> ArrayRef {
                let field = Field::new(name, child.data_type().clone(), true);
                Arc::new(StructArray::new(vec![field].into(), vec![child], None))
            };
            let list_of = |values: ArrayRef, entry_len: usize| -> ArrayRef {
                let entries = values.len() / entry_len;
                Arc::new(ListArray::new(
                    Arc::new(Field::new("element", values.data_type().clone(), true)),
                    OffsetBuffer::from_lengths(vec![entry_len; entries]),
                    values,
                    None,
                ))
            };
            let mut map = MapBuilder::new(None, StringBuilder::new(), Float64Builder::new());
            for _ in 0..ROWS {
                map.keys().append_value("k");
                map.values().append_value(f64::NAN);
                map.append(true).unwrap();
            }

            // Each column NULLs a different set of rows, so a count taken from the wrong set
            // shows up as a wrong number.
            let columns: Vec<(&str, ArrayRef)> = vec![
                ("id", Arc::new(Int32Array::from_iter_values(0..ROWS as i32))),
                ("region", Arc::new(StringArray::from(vec!["us"; ROWS]))),
                // NULL on odd rows.
                ("s", null_where(struct_of("x", nans(ROWS)), |r| r % 2 == 1)),
                // NULL on rows 0, 3, 6 and 9, each still pointing at its one element.
                ("xs", null_where(list_of(nans(ROWS), 1), |r| r % 3 == 0)),
                // NULL on rows 0, 4 and 8, each still pointing at its one entry.
                ("m", null_where(Arc::new(map.finish()), |r| r % 4 == 0)),
                // The inner struct is NULL on rows 0, 3, 6 and 9, the outer one on odd rows.
                (
                    "t",
                    null_where(
                        struct_of(
                            "inner",
                            null_where(struct_of("y", nans(ROWS)), |r| r % 3 == 0),
                        ),
                        |r| r % 2 == 1,
                    ),
                ),
                // Two elements per row, under a struct that is NULL on rows 3, 7 and 11.
                (
                    "sl",
                    null_where(struct_of("l", list_of(nans(2 * ROWS), 2)), |r| r % 4 == 3),
                ),
                // Two structs per row, the second one NULL, and the list NULL on rows 5 and 11.
                (
                    "ls",
                    null_where(
                        list_of(
                            null_where(struct_of("z", nans(2 * ROWS)), |e| e % 2 == 1),
                            2,
                        ),
                        |r| r % 6 == 5,
                    ),
                ),
                // Two inner lists per row, the second one NULL but still holding its element.
                (
                    "ll",
                    list_of(null_where(list_of(nans(2 * ROWS), 1), |e| e % 2 == 1), 2),
                ),
            ];
            let full = RecordBatch::try_new(
                Arc::new(ArrowSchema::new(
                    columns
                        .iter()
                        .map(|(name, array)| {
                            Field::new(*name, array.data_type().clone(), array.is_nullable())
                        })
                        .collect::<Vec<_>>(),
                )),
                columns.into_iter().map(|(_, array)| array).collect(),
            )
            .unwrap();

            let double = || Type::Primitive(PrimitiveType::Double);
            let struct_type = |id: i32, name: &str, ty: Type| {
                Type::Struct(StructType::new(vec![
                    NestedField::optional(id, name, ty).into()
                ]))
            };
            let list_type = |id: i32, ty: Type| {
                Type::List(ListType {
                    element_field: NestedField::list_element(id, ty, false).into(),
                })
            };
            let schema = Schema::builder()
                .with_schema_id(1)
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                    NestedField::required(2, "region", Type::Primitive(PrimitiveType::String))
                        .into(),
                    NestedField::optional(3, "s", struct_type(4, "x", double())).into(),
                    NestedField::optional(5, "xs", list_type(6, double())).into(),
                    NestedField::optional(
                        7,
                        "m",
                        Type::Map(MapType {
                            key_field: NestedField::map_key_element(
                                8,
                                Type::Primitive(PrimitiveType::String),
                            )
                            .into(),
                            value_field: NestedField::map_value_element(9, double(), false).into(),
                        }),
                    )
                    .into(),
                    NestedField::optional(
                        10,
                        "t",
                        struct_type(11, "inner", struct_type(12, "y", double())),
                    )
                    .into(),
                    NestedField::optional(13, "sl", struct_type(14, "l", list_type(15, double())))
                        .into(),
                    NestedField::optional(16, "ls", list_type(17, struct_type(18, "z", double())))
                        .into(),
                    NestedField::optional(19, "ll", list_type(20, list_type(21, double()))).into(),
                ])
                .build()
                .unwrap();

            let unpartitioned = PartitionSpec::builder(Arc::new(schema.clone()))
                .build()
                .unwrap();
            let by_region = identity_region_spec(&schema);
            let writers = [
                (
                    ProtoIcebergWriterMode::IcebergWriterUnpartitioned,
                    &unpartitioned,
                ),
                (ProtoIcebergWriterMode::IcebergWriterFanout, &by_region),
                (ProtoIcebergWriterMode::IcebergWriterClustered, &by_region),
            ];
            // NaN counts by field id: s.x, xs.element, m.value, t.inner.y, sl.l.element,
            // ls.element.z and ll.element.element.
            let ids = [4, 6, 9, 12, 15, 18, 21];
            let whole = (0, ROWS, [6, 8, 9, 4, 18, 10, 12]);
            // Rows 3 to 9.
            let window = (3, 7, [3, 4, 5, 2, 10, 6, 7]);
            for (offset, len, counts) in [whole, window] {
                let expected: BTreeMap<i32, u64> = ids.into_iter().zip(counts).collect();
                for (mode, spec) in writers {
                    let temp_dir = TempDir::new().unwrap();
                    let common = common(
                        format!("file://{}", temp_dir.path().display()),
                        serde_json::to_string(spec).unwrap(),
                        serde_json::to_string(&schema).unwrap(),
                        mode,
                    );
                    let data_files = run(
                        common,
                        schema.clone(),
                        spec.clone(),
                        mode,
                        vec![full.slice(offset, len)],
                    )
                    .await
                    .unwrap();

                    let what = format!("{mode:?} over rows {offset}..{}", offset + len);
                    assert_eq!(record_counts(&data_files), vec![len as u64], "{what}");
                    let actual: BTreeMap<i32, u64> = ids
                        .iter()
                        .map(|id| {
                            let count = data_files[0].nan_value_counts().get(id).copied();
                            (*id, count.unwrap_or_default())
                        })
                        .collect();
                    assert_eq!(actual, expected, "{what}");
                }
            }
        }

        #[tokio::test]
        async fn encoded_manifest_round_trips_through_iceberg_parser() {
            let temp_dir = TempDir::new().unwrap();
            let data_location = format!("file://{}", temp_dir.path().display());
            let schema = iceberg_user_schema();
            let spec = PartitionSpec::builder(Arc::new(schema.clone()))
                .build()
                .unwrap();
            let common = common(
                data_location,
                serde_json::to_string(&spec).unwrap(),
                serde_json::to_string(&schema).unwrap(),
                ProtoIcebergWriterMode::IcebergWriterUnpartitioned,
            );

            let schema_arc = Arc::new(schema);
            let spec_arc = Arc::new(spec);
            let (data_files, mut abort_guard) = run_write_task(
                input_stream(vec![batch(&[10, 20], &["x", "y"])]),
                Arc::clone(&common),
                Arc::clone(&schema_arc),
                Arc::clone(&spec_arc),
                ProtoIcebergWriterMode::IcebergWriterUnpartitioned,
                WriterProperties::builder().build(),
                Some(0),
                Some(0),
                WriteMetrics::default(),
                unbounded_reservation(),
            )
            .await
            .unwrap();
            let locations = abort_guard.locations();
            abort_guard.disarm();

            let manifest_bytes = encode_data_files_as_manifest(
                data_files.clone(),
                Arc::clone(&schema_arc),
                Arc::clone(&spec_arc),
                Some(0),
                Some(0),
                &common.operation_id,
            )
            .await
            .unwrap();
            let output_schema = build_output_schema();
            let batch =
                build_output_batch(manifest_bytes.clone(), &locations, &output_schema).unwrap();
            assert_eq!(batch.num_rows(), 1);
            // The locations column names every file the manifest does, so the JVM can clean up
            // without decoding the manifest.
            assert_eq!(
                locations,
                data_files
                    .iter()
                    .map(|f| f.file_path().to_string())
                    .collect::<Vec<_>>()
            );

            let manifest = Manifest::parse_avro(&manifest_bytes).unwrap();
            let entries = manifest.entries();
            assert_eq!(entries.len(), data_files.len());
            assert_eq!(
                entries[0].data_file().record_count(),
                data_files[0].record_count()
            );
            assert_eq!(
                entries[0].data_file().file_path(),
                data_files[0].file_path()
            );
        }

        #[tokio::test]
        async fn decorate_batch_adds_field_ids() {
            let schema = iceberg_user_schema();
            let target = Arc::new(iceberg::arrow::schema_to_arrow_schema(&schema).unwrap());
            let original = batch(&[1, 2], &["a", "b"]);
            let decorated = decorate_batch_with_field_ids(original, &target).unwrap();
            let arrow_schema = decorated.schema();
            assert_eq!(
                arrow_schema
                    .field(0)
                    .metadata()
                    .get(PARQUET_FIELD_ID_META_KEY),
                Some(&"1".to_string())
            );
            assert_eq!(
                arrow_schema
                    .field(1)
                    .metadata()
                    .get(PARQUET_FIELD_ID_META_KEY),
                Some(&"2".to_string())
            );
        }

        #[tokio::test]
        async fn decorate_batch_rejects_column_count_mismatch() {
            let schema = iceberg_user_schema();
            let target = Arc::new(iceberg::arrow::schema_to_arrow_schema(&schema).unwrap());
            let arrow_schema = Arc::new(ArrowSchema::new(vec![Field::new(
                "unknown",
                DataType::Int32,
                false,
            )]));
            let batch =
                RecordBatch::try_new(arrow_schema, vec![Arc::new(Int32Array::from(vec![1]))])
                    .unwrap();
            let err = decorate_batch_with_field_ids(batch, &target).unwrap_err();
            assert!(format!("{err}").contains("column count mismatch"));
        }

        #[tokio::test]
        async fn decorate_batch_drops_null_columns() {
            let schema = iceberg_user_schema();
            let target = Arc::new(iceberg::arrow::schema_to_arrow_schema(&schema).unwrap());
            let original = batch(&[1, 2], &["a", "b"]);
            let mut fields = original.schema().fields().to_vec();
            fields.insert(1, Arc::new(Field::new("u", DataType::Null, true)));
            let mut columns = original.columns().to_vec();
            columns.insert(1, arrow::array::new_null_array(&DataType::Null, 2));
            let with_null =
                RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).unwrap();
            let decorated = decorate_batch_with_field_ids(with_null, &target).unwrap();
            assert_eq!(decorated.schema(), target);
        }

        /// A spec whose only partition field is a `void` transform, as iceberg-java's
        /// `UpdatePartitionSpec` leaves a format-version-1 spec after `DROP PARTITION FIELD`.
        /// Built by deserialising the spec JSON rather than through `PartitionSpec::builder`,
        /// which is how the real path builds it (`parse_partition_spec`) and which is also the
        /// only way to reach a `void` field whose source column is gone.
        fn void_spec(source_id: i32) -> PartitionSpec {
            serde_json::from_str(&format!(
                r#"{{"spec-id":2,"fields":[
                     {{"source-id":{source_id},"field-id":1000,
                       "name":"region_part","transform":"void"}}]}}"#
            ))
            .unwrap()
        }

        /// Regression for apache/datafusion-comet#5691. `is_unpartitioned()` accepts a spec whose
        /// fields are all `void`, so the write routes through `UnpartitionedWriter` and every data
        /// file gets an empty partition struct -- while `ManifestWriter` derives one partition
        /// summary per spec field and `zip_eq`s the two, which used to panic (`itertools:
        /// .zip_eq() reached end of one iterator before the other`) instead of returning an error.
        #[tokio::test]
        async fn void_only_spec_write_round_trips_through_the_manifest() {
            let temp_dir = TempDir::new().unwrap();
            let data_location = format!("file://{}", temp_dir.path().display());
            let schema = iceberg_user_schema();
            // source-id 2 is `region`, still present in the schema.
            let spec = void_spec(2);
            assert!(spec.is_unpartitioned() && !spec.fields().is_empty());
            let common = common(
                data_location.clone(),
                serde_json::to_string(&spec).unwrap(),
                serde_json::to_string(&schema).unwrap(),
                ProtoIcebergWriterMode::IcebergWriterUnpartitioned,
            );

            let schema_arc = Arc::new(schema);
            let spec_arc = Arc::new(spec);
            let (data_files, mut abort_guard) = run_write_task(
                input_stream(vec![batch(&[1, 2], &["us", "eu"])]),
                Arc::clone(&common),
                Arc::clone(&schema_arc),
                Arc::clone(&spec_arc),
                ProtoIcebergWriterMode::IcebergWriterUnpartitioned,
                WriterProperties::builder().build(),
                Some(0),
                Some(0),
                WriteMetrics::default(),
                unbounded_reservation(),
            )
            .await
            .unwrap();
            // The write succeeded, so the guard must not delete what it produced.
            abort_guard.disarm();
            assert_eq!(data_files.len(), 1);
            // No partition directory, matching iceberg-java's `UnpartitionedDataWriter`: the file
            // sits directly under the data location.
            let file_path = data_files[0].file_path().to_string();
            let relative = file_path
                .strip_prefix(&format!("{data_location}/"))
                .unwrap_or_else(|| panic!("{file_path} is not under {data_location}"));
            assert!(
                !relative.contains('/'),
                "unexpected directory in {relative}"
            );

            let manifest_bytes = encode_data_files_as_manifest(
                data_files,
                schema_arc,
                Arc::clone(&spec_arc),
                Some(0),
                Some(0),
                &common.operation_id,
            )
            .await
            .unwrap();
            let manifest = Manifest::parse_avro(&manifest_bytes).unwrap();
            assert_eq!(manifest.entries().len(), 1);
            assert_eq!(manifest.entries()[0].data_file().record_count(), 2);
            // The transport manifest is encoded against a field-less spec of the same id, so the
            // JVM reads back an empty partition struct -- which is what `DataFiles.Builder` would
            // have kept for this spec anyway.
            assert_eq!(manifest.metadata().partition_spec().spec_id(), 2);
            assert!(manifest.metadata().partition_spec().fields().is_empty());
        }

        /// Regression for apache/datafusion-comet#5693, the same shape one step further along:
        /// the `void` field's source column has since been dropped from the schema, which used to
        /// fail the write with "No column with source column id 9 in schema" from the manifest
        /// encode. Nothing needs that column -- a `void` field contributes no partition value and
        /// no partition directory.
        #[tokio::test]
        async fn void_field_with_a_dropped_source_column_still_writes() {
            let temp_dir = TempDir::new().unwrap();
            let data_location = format!("file://{}", temp_dir.path().display());
            let schema = iceberg_user_schema();
            let spec = void_spec(9);
            let common = common(
                data_location,
                serde_json::to_string(&spec).unwrap(),
                serde_json::to_string(&schema).unwrap(),
                ProtoIcebergWriterMode::IcebergWriterUnpartitioned,
            );

            let schema_arc = Arc::new(schema);
            let spec_arc = Arc::new(spec);
            let (data_files, mut abort_guard) = run_write_task(
                input_stream(vec![batch(&[1], &["us"])]),
                Arc::clone(&common),
                Arc::clone(&schema_arc),
                Arc::clone(&spec_arc),
                ProtoIcebergWriterMode::IcebergWriterUnpartitioned,
                WriterProperties::builder().build(),
                Some(0),
                Some(0),
                WriteMetrics::default(),
                unbounded_reservation(),
            )
            .await
            .unwrap();
            // The write succeeded, so the guard must not delete what it produced.
            abort_guard.disarm();
            let manifest_bytes = encode_data_files_as_manifest(
                data_files,
                schema_arc,
                spec_arc,
                Some(0),
                Some(0),
                &common.operation_id,
            )
            .await
            .unwrap();
            assert_eq!(
                Manifest::parse_avro(&manifest_bytes)
                    .unwrap()
                    .entries()
                    .len(),
                1
            );
        }

        /// Regression for apache/datafusion-comet#5694. A pre-epoch `timestamptz` partition value
        /// used to panic while iceberg-rust rendered the partition directory name
        /// (`microseconds_to_datetimetz` unwraps a `None` for a negative sub-second remainder);
        /// Comet now renders the path itself, in iceberg-java's format.
        #[tokio::test]
        async fn pre_epoch_timestamptz_partition_gets_a_java_shaped_directory() {
            use arrow::array::TimestampMicrosecondArray;

            let temp_dir = TempDir::new().unwrap();
            let data_location = format!("file://{}", temp_dir.path().display());
            let schema = Schema::builder()
                .with_schema_id(1)
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                    NestedField::required(2, "ts", Type::Primitive(PrimitiveType::Timestamptz))
                        .into(),
                ])
                .build()
                .unwrap();
            let spec = PartitionSpec::builder(Arc::new(schema.clone()))
                .with_spec_id(1)
                .add_partition_field("ts", "ts_part", Transform::Identity)
                .unwrap()
                .build()
                .unwrap();
            let common = common(
                data_location,
                serde_json::to_string(&spec).unwrap(),
                serde_json::to_string(&schema).unwrap(),
                ProtoIcebergWriterMode::IcebergWriterFanout,
            );

            // 1969-12-31T23:59:58.5Z: negative micros with a sub-second remainder.
            let arrow_schema = Arc::new(ArrowSchema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new(
                    "ts",
                    DataType::Timestamp(
                        arrow::datatypes::TimeUnit::Microsecond,
                        Some("UTC".into()),
                    ),
                    false,
                ),
            ]));
            let batch = RecordBatch::try_new(
                Arc::clone(&arrow_schema),
                vec![
                    Arc::new(Int32Array::from(vec![1])),
                    Arc::new(
                        TimestampMicrosecondArray::from(vec![-1_500_000i64]).with_timezone("UTC"),
                    ),
                ],
            )
            .unwrap();

            let (data_files, mut abort_guard) = run_write_task(
                Box::pin(RecordBatchStreamAdapter::new(
                    arrow_schema,
                    futures::stream::iter(vec![Ok::<_, DataFusionError>(batch)]),
                )),
                common,
                Arc::new(schema),
                Arc::new(spec),
                ProtoIcebergWriterMode::IcebergWriterFanout,
                WriterProperties::builder().build(),
                Some(0),
                Some(0),
                WriteMetrics::default(),
                unbounded_reservation(),
            )
            .await
            .unwrap();
            // The write succeeded, so the guard must not delete what it produced.
            abort_guard.disarm();

            assert_eq!(data_files.len(), 1);
            assert!(
                data_files[0]
                    .file_path()
                    .contains("/ts_part=1969-12-31T23%3A59%3A58.5%2B00%3A00/"),
                "unexpected partition directory in {}",
                data_files[0].file_path()
            );
        }

        // -- Memory accounting ---------------------------------------------------------------

        const TARGET_FILE_SIZE: u64 = 512 * 1024 * 1024;

        const BLOOM_MEMORY_BYTES_PER_COLUMN: usize = 1024 * 1024;

        fn bloom_memory_properties() -> WriterProperties {
            WriterProperties::builder()
                .set_bloom_filter_enabled(true)
                .set_bloom_filter_fpp(ICEBERG_DEFAULT_BLOOM_FILTER_FPP)
                .set_bloom_filter_max_ndv(
                    synthetic_ndv_for_bloom_filter_bytes(
                        BLOOM_MEMORY_BYTES_PER_COLUMN,
                        ICEBERG_DEFAULT_BLOOM_FILTER_FPP,
                    )
                    .unwrap(),
                )
                .build()
        }

        /// parquet-rs writes a file through a `BufWriter` of the default capacity, so up to this
        /// much of a row group it has flushed can still be in memory after the flush.
        const PARQUET_WRITE_BUFFER_BYTES: usize = 8 * 1024;

        /// Rows `first..first + rows`, spread round robin over the regions `r0`..`r{partitions}`.
        fn round_robin_batch_from(first: usize, rows: usize, partitions: usize) -> RecordBatch {
            let ids: Vec<i32> = (first..first + rows).map(|id| id as i32).collect();
            let regions: Vec<String> = (0..rows)
                .map(|row| format!("r{}", row % partitions))
                .collect();
            let regions: Vec<&str> = regions.iter().map(String::as_str).collect();
            batch(&ids, &regions)
        }

        fn round_robin_batch(rows: usize, partitions: usize) -> RecordBatch {
            round_robin_batch_from(0, rows, partitions)
        }

        /// As many rows for each of the regions `r0`..`r{partitions}`, one region after another,
        /// the way a clustered write receives them.
        fn clustered_batch(rows: usize, partitions: usize) -> RecordBatch {
            let ids: Vec<i32> = (0..rows as i32).collect();
            let regions: Vec<String> = (0..rows)
                .map(|row| format!("r{}", row * partitions / rows))
                .collect();
            let regions: Vec<&str> = regions.iter().map(String::as_str).collect();
            batch(&ids, &regions)
        }

        /// [`iceberg_user_schema`] with a `payload` column, for rows large enough to fill row
        /// groups well past what parquet-rs buffers in front of storage.
        fn iceberg_payload_schema() -> Schema {
            Schema::builder()
                .with_schema_id(1)
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                    NestedField::required(2, "region", Type::Primitive(PrimitiveType::String))
                        .into(),
                    NestedField::required(3, "payload", Type::Primitive(PrimitiveType::String))
                        .into(),
                ])
                .build()
                .unwrap()
        }

        /// Rows `first..first + rows` of `region`, each with its own `payload_bytes`-byte payload.
        fn payload_batch_from(
            region: &str,
            first: usize,
            rows: usize,
            payload_bytes: usize,
        ) -> RecordBatch {
            payload_rows_from(first, vec![region; rows], payload_bytes)
        }

        /// [`round_robin_batch_from`]'s rows, each with its own `payload_bytes`-byte payload.
        fn round_robin_payload_batch_from(
            first: usize,
            rows: usize,
            partitions: usize,
            payload_bytes: usize,
        ) -> RecordBatch {
            let regions: Vec<String> = (0..rows)
                .map(|row| format!("r{}", row % partitions))
                .collect();
            let regions: Vec<&str> = regions.iter().map(String::as_str).collect();
            payload_rows_from(first, regions, payload_bytes)
        }

        /// One row for each of `regions`, numbered from `first`, each with its own
        /// `payload_bytes`-byte payload.
        fn payload_rows_from(
            first: usize,
            regions: Vec<&str>,
            payload_bytes: usize,
        ) -> RecordBatch {
            let rows = regions.len();
            let ids: Vec<i32> = (first..first + rows).map(|id| id as i32).collect();
            let payloads: Vec<String> = (first..first + rows)
                .map(|id| format!("{id:0>payload_bytes$}"))
                .collect();
            RecordBatch::try_new(
                Arc::new(ArrowSchema::new(vec![
                    Field::new("id", DataType::Int32, false),
                    Field::new("region", DataType::Utf8, false),
                    Field::new("payload", DataType::Utf8, false),
                ])),
                vec![
                    Arc::new(Int32Array::from(ids)),
                    Arc::new(StringArray::from(regions)),
                    Arc::new(StringArray::from(payloads)),
                ],
            )
            .unwrap()
        }

        /// Writes `batches` into a fresh table of `schema`, partitioned by `region` unless the
        /// mode is unpartitioned, reserving from `pool` the way `IcebergWriteExec::execute`
        /// reserves from the task's pool, and counting into `metrics`. A successful write's files
        /// are left for the caller to inspect.
        async fn write_reserving_from<P: MemoryPool>(
            pool: &Arc<P>,
            metrics: WriteMetrics,
            schema: Schema,
            writer_mode: ProtoIcebergWriterMode,
            batches: Vec<RecordBatch>,
            writer_properties: WriterProperties,
            target_file_size_bytes: u64,
        ) -> (TempDir, DFResult<Vec<DataFile>>) {
            let temp_dir = TempDir::new().unwrap();
            let spec = match writer_mode {
                ProtoIcebergWriterMode::IcebergWriterUnpartitioned => {
                    PartitionSpec::builder(Arc::new(schema.clone()))
                        .build()
                        .unwrap()
                }
                _ => identity_region_spec(&schema),
            };
            let common = with_target_file_size(
                common(
                    format!("file://{}", temp_dir.path().display()),
                    serde_json::to_string(&spec).unwrap(),
                    serde_json::to_string(&schema).unwrap(),
                    writer_mode,
                ),
                target_file_size_bytes,
            );
            let pool: Arc<dyn MemoryPool> = Arc::<P>::clone(pool);
            let reservation = write_consumer(0, writer_mode).register(&pool);
            let written = run_write_task(
                input_stream(batches),
                common,
                Arc::new(schema),
                Arc::new(spec),
                writer_mode,
                writer_properties,
                Some(0),
                Some(0),
                metrics,
                reservation,
            )
            .await
            .map(|(data_files, mut abort_guard)| {
                abort_guard.disarm();
                data_files
            });
            (temp_dir, written)
        }

        /// How many files one batch was written to, and the most the write had reserved. Every
        /// write has to give back what it reserved.
        async fn peak_reservation(
            writer_mode: ProtoIcebergWriterMode,
            batch: RecordBatch,
            target_file_size_bytes: u64,
        ) -> (usize, usize) {
            let pool = Arc::new(PeakMemoryPool::new(usize::MAX));
            // A partition's first page of rows is held back for its dictionary choice. One unit
            // is that page here, so every unit goes straight to its file.
            let properties = WriterProperties::builder()
                .set_data_page_row_count_limit(ROWS_DIVISOR)
                .build();
            let (_dir, written) = write_reserving_from(
                &pool,
                WriteMetrics::default(),
                iceberg_user_schema(),
                writer_mode,
                vec![batch],
                properties,
                target_file_size_bytes,
            )
            .await;
            let files = written.unwrap().len();
            assert_eq!(pool.reserved(), 0, "{writer_mode:?} kept a reservation");
            (files, pool.peak())
        }

        fn parquet_files_under(dir: &std::path::Path) -> Vec<PathBuf> {
            let mut found = Vec::new();
            let mut dirs = vec![dir.to_path_buf()];
            while let Some(dir) = dirs.pop() {
                for entry in std::fs::read_dir(dir).unwrap() {
                    let path = entry.unwrap().path();
                    if path.is_dir() {
                        dirs.push(path);
                    } else if path.extension().is_some_and(|ext| ext == "parquet") {
                        found.push(path);
                    }
                }
            }
            found
        }

        /// A fanout partition holds rows back until they fill a unit, and every partition value
        /// has its own. Here no partition fills one, so nothing reaches a file before the close:
        /// the reservation is the held-back rows alone, and it grows with the partitions holding
        /// them.
        #[tokio::test]
        async fn a_fanout_write_reserves_the_rows_its_partitions_hold_back() {
            let rows_per_partition = 900;
            let mut peaks = Vec::new();
            for partitions in [1, 8] {
                let pool = Arc::new(PeakMemoryPool::new(usize::MAX));
                let (_dir, written) = write_reserving_from(
                    &pool,
                    WriteMetrics::default(),
                    iceberg_user_schema(),
                    ProtoIcebergWriterMode::IcebergWriterFanout,
                    vec![round_robin_batch(
                        rows_per_partition * partitions,
                        partitions,
                    )],
                    WriterProperties::builder().build(),
                    TARGET_FILE_SIZE,
                )
                .await;
                assert_eq!(
                    record_counts(&written.unwrap()),
                    vec![rows_per_partition as u64; partitions]
                );
                assert_eq!(pool.reserved(), 0, "the write kept a reservation");
                peaks.push(pool.peak());
            }
            assert!(peaks[0] > 0, "held-back rows were not reserved: {peaks:?}");
            assert!(
                peaks[1] > 4 * peaks[0],
                "the reservation did not grow with the partitions holding rows back: {peaks:?}"
            );
        }

        /// An open file reserves what it holds and gives it back when it closes. A fanout write
        /// keeps every partition's file open, a clustered write one partition's at a time, and a
        /// rolling writer one file however many it rolls through.
        #[tokio::test]
        async fn the_reservation_follows_the_files_that_are_open() {
            // Eight partitions of exactly one unit each: no rows are waiting for a full unit, so
            // after the batch every row is in a file.
            let rows = 8 * ROWS_DIVISOR;
            let (fanout_files, fanout) = peak_reservation(
                ProtoIcebergWriterMode::IcebergWriterFanout,
                round_robin_batch(rows, 8),
                TARGET_FILE_SIZE,
            )
            .await;
            let (clustered_files, clustered) = peak_reservation(
                ProtoIcebergWriterMode::IcebergWriterClustered,
                clustered_batch(rows, 8),
                TARGET_FILE_SIZE,
            )
            .await;
            // A one-byte target rolls to a new file for every unit.
            let (rolled_files, rolled) = peak_reservation(
                ProtoIcebergWriterMode::IcebergWriterUnpartitioned,
                round_robin_batch(rows, 8),
                1,
            )
            .await;
            assert_eq!((fanout_files, clustered_files, rolled_files), (8, 8, 8));
            assert!(
                clustered > 0 && rolled > 0,
                "open files were not reserved: clustered {clustered}, rolled {rolled}"
            );
            // One file open against eight. A closed file that kept its share would leave the
            // clustered and rolled writes holding all eight too.
            assert!(
                4 * clustered < fanout,
                "clustered {clustered}, fanout {fanout}"
            );
            assert!(4 * rolled < fanout, "rolled {rolled}, fanout {fanout}");
        }

        /// parquet-rs holds only a file's in-progress row group and what it buffers in front of
        /// storage; a local file keeps none of the row groups it has flushed. A file written
        /// through many row groups reserves no more than one and that buffer, although its written
        /// size keeps growing.
        #[tokio::test]
        async fn a_file_reserves_no_more_than_one_row_group() {
            let row_group_bytes = 16 * 1024;
            let properties = WriterProperties::builder()
                .set_max_row_group_bytes(Some(row_group_bytes))
                .build();
            // Whole units, so nothing is held back between batches.
            let batches = (0..50)
                .map(|unit| round_robin_batch_from(unit * ROWS_DIVISOR, ROWS_DIVISOR, 8))
                .collect();
            let pool = Arc::new(PeakMemoryPool::new(usize::MAX));
            let (_dir, written) = write_reserving_from(
                &pool,
                WriteMetrics::default(),
                iceberg_user_schema(),
                ProtoIcebergWriterMode::IcebergWriterUnpartitioned,
                batches,
                properties,
                TARGET_FILE_SIZE,
            )
            .await;
            let data_files = written.unwrap();
            assert_eq!(data_files.len(), 1);
            let file_size = data_files[0].file_size_in_bytes() as usize;
            assert!(
                file_size > 8 * row_group_bytes,
                "the file never outgrew a row group: {file_size} bytes"
            );
            assert!(pool.peak() > 0, "the open file was not reserved");
            assert!(
                pool.peak() <= row_group_bytes + PARQUET_WRITE_BUFFER_BYTES,
                "reserved {} bytes for a {row_group_bytes}-byte row group",
                pool.peak()
            );
        }

        /// A local file keeps nothing of the row groups it has flushed, so a file that flushes
        /// gives back what it reserved for them. Here every partition's unit is larger than a row
        /// group and flushes as soon as it is written, so twelve open files together hold less
        /// than one row group, and a pool of eight row groups holds the write. Charging a flushed
        /// file a whole row group until it closed failed this write on its ninth partition.
        #[tokio::test]
        async fn files_that_flush_give_back_what_they_reserved() {
            let row_group_bytes = 128 * 1024;
            let properties = WriterProperties::builder()
                // One unit is one page, so no rows wait for the dictionary choice.
                .set_data_page_row_count_limit(ROWS_DIVISOR)
                .set_max_row_group_bytes(Some(row_group_bytes))
                .build();
            // One batch per partition, each a unit of distinct 256-byte payloads: about 256 KB.
            let batches = (0..12)
                .map(|partition| payload_batch_from(&format!("r{partition}"), 0, ROWS_DIVISOR, 256))
                .collect();
            let pool = Arc::new(PeakMemoryPool::new(8 * row_group_bytes));
            let (_dir, written) = write_reserving_from(
                &pool,
                WriteMetrics::default(),
                iceberg_payload_schema(),
                ProtoIcebergWriterMode::IcebergWriterFanout,
                batches,
                properties,
                TARGET_FILE_SIZE,
            )
            .await;
            let data_files = written.expect("flushed row groups stayed reserved");
            assert_eq!(data_files.len(), 12);
            assert!(
                data_files
                    .iter()
                    .all(|file| file.file_size_in_bytes() > row_group_bytes as u64),
                "a partition's file did not outgrow a row group"
            );
            assert!(
                pool.peak() < row_group_bytes,
                "twelve flushed files reserved {} bytes",
                pool.peak()
            );
            assert_eq!(pool.reserved(), 0, "the write kept a reservation");
        }

        /// Rows per partition in each data file of `data_files`, keyed by partition value.
        fn rows_per_partition(data_files: &[DataFile]) -> HashMap<IcebergStruct, u64> {
            let mut rows = HashMap::new();
            for file in data_files {
                *rows.entry(file.partition().clone()).or_default() += file.record_count();
            }
            rows
        }

        /// Writes `batches` into a fanout table of `schema` twice: with a pool to spare, then with
        /// a pool of the most that first write reserved divided by `divisor`, which it can only
        /// fit by closing partitions early. Returns both writes' data files and the second write's
        /// directory, after checking that the second fit, gave its reservation back and counted
        /// the files it closed early.
        async fn fanout_write_in_part_of_the_pool(
            divisor: usize,
            schema: Schema,
            batches: impl Fn() -> Vec<RecordBatch>,
            properties: impl Fn() -> WriterProperties,
        ) -> (Vec<DataFile>, Vec<DataFile>, TempDir) {
            let roomy = Arc::new(PeakMemoryPool::new(usize::MAX));
            let (_dir, written) = write_reserving_from(
                &roomy,
                WriteMetrics::default(),
                schema.clone(),
                ProtoIcebergWriterMode::IcebergWriterFanout,
                batches(),
                properties(),
                TARGET_FILE_SIZE,
            )
            .await;
            let roomy_files = written.unwrap();
            let tight = Arc::new(PeakMemoryPool::new(roomy.peak() / divisor));
            let metrics = WriteMetrics::default();
            let (dir, written) = write_reserving_from(
                &tight,
                metrics.clone(),
                schema,
                ProtoIcebergWriterMode::IcebergWriterFanout,
                batches(),
                properties(),
                TARGET_FILE_SIZE,
            )
            .await;
            let tight_files = written.expect("closing partitions early lets the write fit");
            assert_eq!(tight.reserved(), 0, "the write kept a reservation");
            // No file rolls at `TARGET_FILE_SIZE`, so each file was closed either early, and
            // counted, or when the task ended, which closes at most one file per partition.
            let closed_early = metrics.files_closed_early.value();
            let partitions = rows_per_partition(&roomy_files).len();
            assert!(
                closed_early > 0
                    && closed_early <= tight_files.len()
                    && tight_files.len() <= closed_early + partitions,
                "{closed_early} files counted as closed early, of {} for {partitions} partitions",
                tight_files.len()
            );
            (roomy_files, tight_files, dir)
        }

        /// Bloom bitsets dominate these tiny row groups. Even after every unit flushes, each
        /// open file keeps its allowance so the pool can find and close Bloom-heavy partitions.
        #[tokio::test]
        async fn bloom_memory_forces_fanout_files_to_close_without_losing_rows() {
            let partitions = 8;
            let batches = || {
                (0..3)
                    .map(|batch| {
                        round_robin_batch_from(
                            batch * partitions * ROWS_DIVISOR,
                            partitions * ROWS_DIVISOR,
                            partitions,
                        )
                    })
                    .collect()
            };
            let properties = || {
                bloom_memory_properties()
                    .into_builder()
                    .set_data_page_row_count_limit(ROWS_DIVISOR)
                    .set_max_row_group_row_count(Some(ROWS_DIVISOR))
                    .build()
            };
            let roomy = Arc::new(PeakMemoryPool::new(usize::MAX));
            let (_dir, written) = write_reserving_from(
                &roomy,
                WriteMetrics::default(),
                iceberg_user_schema(),
                ProtoIcebergWriterMode::IcebergWriterFanout,
                batches(),
                properties(),
                TARGET_FILE_SIZE,
            )
            .await;
            let roomy_files = written.unwrap();
            assert_eq!(roomy_files.len(), partitions);
            assert!(roomy.peak() >= partitions * 2 * BLOOM_MEMORY_BYTES_PER_COLUMN);
            assert_eq!(roomy.reserved(), 0);

            let tight = Arc::new(PeakMemoryPool::new(4 * BLOOM_MEMORY_BYTES_PER_COLUMN));
            let metrics = WriteMetrics::default();
            let (_dir, written) = write_reserving_from(
                &tight,
                metrics.clone(),
                iceberg_user_schema(),
                ProtoIcebergWriterMode::IcebergWriterFanout,
                batches(),
                properties(),
                TARGET_FILE_SIZE,
            )
            .await;
            let tight_files = written.expect("closing Bloom-heavy files must let the write finish");
            assert!(metrics.files_closed_early.value() > 0);
            assert!(tight_files.len() > roomy_files.len());
            assert_eq!(
                rows_per_partition(&tight_files),
                rows_per_partition(&roomy_files)
            );
            assert_eq!(tight.reserved(), 0);
        }

        /// A fanout write whose partitions outgrow what the pool grants writes out and closes the
        /// ones holding the most until what is left fits, and carries on: a closed partition's
        /// next rows open a new file. Every row still lands, in more files than partitions.
        #[tokio::test]
        async fn a_fanout_write_the_pool_cannot_hold_closes_partitions_until_it_fits() {
            // Four batches, each a unit for every one of 16 partitions, so a partition closed
            // early gets more rows after it. One unit is one page, so every unit goes straight to
            // its partition's file.
            let (roomy, tight, dir) = fanout_write_in_part_of_the_pool(
                2,
                iceberg_user_schema(),
                || {
                    (0..4)
                        .map(|batch| {
                            round_robin_batch_from(batch * 16 * ROWS_DIVISOR, 16 * ROWS_DIVISOR, 16)
                        })
                        .collect()
                },
                || {
                    WriterProperties::builder()
                        .set_data_page_row_count_limit(ROWS_DIVISOR)
                        .build()
                },
            )
            .await;
            assert_eq!(roomy.len(), 16);
            assert!(tight.len() > 16, "{} files for 16 partitions", tight.len());
            assert_eq!(rows_per_partition(&tight), rows_per_partition(&roomy));
            assert_eq!(parquet_files_under(dir.path()).len(), tight.len());
        }

        /// A partition's memory counts the rows its feed still holds back, and closing it writes
        /// them out first. Here every partition's rows wait for their dictionary choice, so no
        /// file is open when the pool refuses: the write only fits by writing partitions out.
        #[tokio::test]
        async fn closing_a_partition_early_writes_out_the_rows_it_holds_back() {
            let (roomy, tight, _dir) = fanout_write_in_part_of_the_pool(
                2,
                iceberg_user_schema(),
                || vec![round_robin_batch(16 * ROWS_DIVISOR, 16)],
                || WriterProperties::builder().build(),
            )
            .await;
            assert_eq!(record_counts(&tight), record_counts(&roomy));
        }

        /// Closing the partitions holding the most frees the most memory per file closed, so a
        /// write short of memory closes few files. Here 16 or 64 partitions take turns through 32
        /// batches, so every partition keeps getting rows, and the pool grants an eighth of what
        /// the write needs. The write ends with between four and five files per partition,
        /// however many partitions it has. Closing every partition at once would leave seven, and
        /// closing them in the order they were first seen, or smallest first, seventeen to twenty.
        #[tokio::test]
        async fn a_fanout_write_short_of_memory_closes_the_partitions_holding_the_most() {
            for partitions in [16, 64] {
                let (roomy, tight, _dir) = fanout_write_in_part_of_the_pool(
                    8,
                    iceberg_payload_schema(),
                    || {
                        (0..32)
                            .map(|batch| {
                                round_robin_payload_batch_from(batch * 1024, 1024, partitions, 100)
                            })
                            .collect()
                    },
                    || WriterProperties::builder().build(),
                )
                .await;
                assert_eq!(roomy.len(), partitions);
                assert_eq!(rows_per_partition(&tight), rows_per_partition(&roomy));
                assert!(
                    tight.len() < 6 * partitions,
                    "{} files for {partitions} partitions",
                    tight.len()
                );
            }
        }

        /// Only a fanout write, which closes partitions early when the pool refuses it, is a
        /// consumer that can spill. Under `fair_unified` it is held to a share, so it closes files
        /// rather than take what a sort in its task could use, while the other writers, which a
        /// refusal fails, are limited only by Spark.
        #[test]
        fn only_a_fanout_write_is_held_to_a_share_of_the_pool() {
            use crate::execution::memory_pools::testing::{hold, spillable};
            use crate::execution::memory_pools::{
                create_memory_pool_with_fake_spark, MemoryPoolConfig, MemoryPoolType,
            };

            for (writer_mode, task_attempt_id, held_to_a_share) in [
                (ProtoIcebergWriterMode::IcebergWriterFanout, -6301, true),
                (ProtoIcebergWriterMode::IcebergWriterClustered, -6302, false),
                (
                    ProtoIcebergWriterMode::IcebergWriterUnpartitioned,
                    -6303,
                    false,
                ),
            ] {
                let config = MemoryPoolConfig::new(MemoryPoolType::FairUnified, 100);
                let pool = create_memory_pool_with_fake_spark(&config, task_attempt_id, usize::MAX);
                let sort = spillable("ExternalSorter[0]", &pool);
                let write = write_consumer(0, writer_mode).register(&pool);
                hold(&sort, 10);

                // A write that can spill divides the task's 100 bytes with the sort, which is
                // active, so it is refused at its half. One that cannot takes more, and what it
                // holds comes out of the sort's share.
                write.try_grow(50).unwrap();
                assert_eq!(
                    write.try_grow(1).is_err(),
                    held_to_a_share,
                    "{writer_mode:?}"
                );
                assert_eq!(
                    sort.try_grow(40).is_ok(),
                    held_to_a_share,
                    "{writer_mode:?}"
                );
            }
        }

        /// A write whose open file outgrows what the pool grants, with no partition it can close
        /// early, fails with the pool's error rather than holding memory nothing accounts for,
        /// and deletes the files it had opened. An unpartitioned write keeps its one file open.
        #[tokio::test]
        async fn a_write_the_pool_cannot_hold_fails_and_deletes_its_files() {
            // One unit a batch, and one unit is one page, so the open file grows with every batch.
            let batches = || {
                (0..4)
                    .map(|batch| round_robin_batch_from(batch * ROWS_DIVISOR, ROWS_DIVISOR, 16))
                    .collect::<Vec<_>>()
            };
            let properties = || {
                WriterProperties::builder()
                    .set_data_page_row_count_limit(ROWS_DIVISOR)
                    .build()
            };

            // With room to spare, the rows reach one file.
            let roomy = Arc::new(PeakMemoryPool::new(usize::MAX));
            let (dir, written) = write_reserving_from(
                &roomy,
                WriteMetrics::default(),
                iceberg_user_schema(),
                ProtoIcebergWriterMode::IcebergWriterUnpartitioned,
                batches(),
                properties(),
                TARGET_FILE_SIZE,
            )
            .await;
            assert_eq!(written.unwrap().len(), 1);
            assert_eq!(parquet_files_under(dir.path()).len(), 1);

            let tight = Arc::new(PeakMemoryPool::new(roomy.peak() / 2));
            let (dir, written) = write_reserving_from(
                &tight,
                WriteMetrics::default(),
                iceberg_user_schema(),
                ProtoIcebergWriterMode::IcebergWriterUnpartitioned,
                batches(),
                properties(),
                TARGET_FILE_SIZE,
            )
            .await;
            let error = written.expect_err("a write that outgrows the pool must fail");
            assert!(
                matches!(error, DataFusionError::ResourcesExhausted(_)),
                "{error:?}"
            );
            assert!(error.to_string().contains("IcebergWriteExec[0]"), "{error}");
            assert_eq!(
                parquet_files_under(dir.path()),
                Vec::<PathBuf>::new(),
                "the failed write left files behind"
            );
            assert_eq!(tight.reserved(), 0, "the failed write kept a reservation");
        }

        /// A pool with room to spare that refuses the first `refusals` grows it is asked for, then
        /// fails the next with `error`, the way a pool backed by Spark passes on an exception
        /// Spark threw, and grants every grow after that.
        #[derive(Debug)]
        struct FailingPool {
            inner: UnboundedMemoryPool,
            refusals: AtomicUsize,
            error: Mutex<Option<DataFusionError>>,
        }

        impl FailingPool {
            fn new(refusals: usize, error: DataFusionError) -> Self {
                Self {
                    inner: UnboundedMemoryPool::default(),
                    refusals: AtomicUsize::new(refusals),
                    error: Mutex::new(Some(error)),
                }
            }
        }

        impl fmt::Display for FailingPool {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "FailingPool({})", self.inner)
            }
        }

        impl MemoryPool for FailingPool {
            fn name(&self) -> &str {
                "FailingPool"
            }

            fn grow(&self, reservation: &MemoryReservation, additional: usize) {
                self.inner.grow(reservation, additional);
            }

            fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
                self.inner.shrink(reservation, shrink);
            }

            fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> DFResult<()> {
                if self
                    .refusals
                    .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                        left.checked_sub(1)
                    })
                    .is_ok()
                {
                    return Err(DataFusionError::ResourcesExhausted(format!(
                        "refused {additional} bytes"
                    )));
                }
                if let Some(error) = self.error.lock().unwrap().take() {
                    return Err(error);
                }
                self.inner.try_grow(reservation, additional)
            }

            fn reserved(&self) -> usize {
                self.inner.reserved()
            }
        }

        /// Only the pool's refusal makes a fanout write close partitions early. Any other error
        /// from a resize, such as an exception Spark threw because a spill failed or the task was
        /// killed, fails the write, which deletes every file it created, the ones it closed early
        /// included.
        #[tokio::test]
        async fn a_fanout_write_fails_on_a_resize_error_that_is_not_a_refusal() {
            for error in [
                DataFusionError::External("an exception Spark threw".into()),
                DataFusionError::Execution("a JNI call that failed".into()),
            ] {
                let message = error.to_string();
                // Two refusals close two partitions early, then the third resize fails.
                let pool = Arc::new(FailingPool::new(2, error));
                let (dir, written) = write_reserving_from(
                    &pool,
                    WriteMetrics::default(),
                    iceberg_user_schema(),
                    ProtoIcebergWriterMode::IcebergWriterFanout,
                    // A unit for each of 16 partitions, and one unit is one page, so every
                    // partition has a file open when the pool refuses.
                    vec![round_robin_batch(16 * ROWS_DIVISOR, 16)],
                    WriterProperties::builder()
                        .set_data_page_row_count_limit(ROWS_DIVISOR)
                        .build(),
                    TARGET_FILE_SIZE,
                )
                .await;
                let error =
                    written.expect_err("an error that is not a refusal must fail the write");
                assert_eq!(error.to_string(), message);
                assert_eq!(
                    pool.refusals.load(Ordering::Relaxed),
                    0,
                    "the write did not close partitions early before the error"
                );
                assert_eq!(
                    parquet_files_under(dir.path()),
                    Vec::<PathBuf>::new(),
                    "the failed write left files behind"
                );
            }
        }

        /// A task that fails mid-write drops its open files without closing them, so a file's
        /// share has to come back either way.
        #[tokio::test]
        async fn an_open_file_gives_back_its_share_when_it_closes_or_is_dropped() {
            let schema = Arc::new(iceberg_user_schema());
            let target = Arc::new(iceberg::arrow::schema_to_arrow_schema(&schema).unwrap());
            let rows =
                decorate_batch_with_field_ids(round_robin_batch(ROWS_DIVISOR, 1), &target).unwrap();
            let file_io = FileIOBuilder::new(Arc::new(OpenDalStorageFactory::Memory)).build();
            for bloom_enabled in [false, true] {
                let properties = if bloom_enabled {
                    bloom_memory_properties()
                } else {
                    WriterProperties::builder().build()
                };
                let bloom_filter_bytes = bloom_filter_memory_bytes(&properties, &target).unwrap();
                assert_eq!(
                    bloom_filter_bytes,
                    if bloom_enabled {
                        2 * BLOOM_MEMORY_BYTES_PER_COLUMN
                    } else {
                        0
                    }
                );
                let open_files = OpenFileMemory::default();
                let builder = MeteredParquetWriterBuilder {
                    inner: ParquetWriterBuilder::new(properties, Arc::clone(&schema)),
                    bloom_filter_bytes,
                    open_files: open_files.clone(),
                    storage: StorageWrites::Through,
                };
                let mut closed = builder
                    .build(file_io.new_output("memory:/t/closed.parquet").unwrap())
                    .await
                    .unwrap();
                let mut dropped = builder
                    .build(file_io.new_output("memory:/t/dropped.parquet").unwrap())
                    .await
                    .unwrap();
                assert_eq!(open_files.bytes(), 2 * bloom_filter_bytes);

                closed.write(&rows).await.unwrap();
                let one = closed.share.bytes;
                assert!(
                    one > bloom_filter_bytes,
                    "a written file reported no encoded bytes"
                );
                dropped.write(&rows).await.unwrap();
                assert_eq!(open_files.bytes(), 2 * one);

                closed.close().await.unwrap();
                assert_eq!(open_files.bytes(), one);
                drop(dropped);
                assert_eq!(open_files.bytes(), 0);
            }
        }

        /// A file's share is what it has written and still holds. A local file keeps nothing it
        /// has flushed, so its share falls back whenever a row group flushes and never passes a
        /// row group, parquet-rs's write buffer and one set of Bloom targets. A file taken in parts
        /// keeps what it flushes until that makes a part, so here, short of a part, it holds
        /// everything it has written, in addition to its Bloom allowance.
        #[tokio::test]
        async fn a_files_share_is_what_it_still_holds() {
            let row_group_bytes = 128 * 1024;
            let schema = Arc::new(iceberg_payload_schema());
            let target = Arc::new(iceberg::arrow::schema_to_arrow_schema(&schema).unwrap());
            let file_io = FileIOBuilder::new(Arc::new(OpenDalStorageFactory::Memory)).build();
            for (storage, bloom_enabled) in [StorageWrites::Through, StorageWrites::InParts]
                .into_iter()
                .flat_map(|storage| [false, true].map(|enabled| (storage, enabled)))
            {
                let properties = if bloom_enabled {
                    bloom_memory_properties()
                } else {
                    WriterProperties::builder().build()
                }
                .into_builder()
                .set_max_row_group_bytes(Some(row_group_bytes))
                .build();
                let bloom_filter_bytes = bloom_filter_memory_bytes(&properties, &target).unwrap();
                assert_eq!(
                    bloom_filter_bytes,
                    if bloom_enabled {
                        3 * BLOOM_MEMORY_BYTES_PER_COLUMN
                    } else {
                        0
                    }
                );
                let open_files = OpenFileMemory::default();
                let builder = MeteredParquetWriterBuilder {
                    inner: ParquetWriterBuilder::new(properties, Arc::clone(&schema)),
                    bloom_filter_bytes,
                    open_files: open_files.clone(),
                    storage,
                };
                let location = format!("memory:/t/{storage:?}.parquet");
                let mut file = builder
                    .build(file_io.new_output(&location).unwrap())
                    .await
                    .unwrap();
                let mut fell_back = false;
                let mut previous = 0;
                // Units of about 40 KB, so a row group flushes every three or four.
                for unit in 0..20 {
                    let rows = payload_batch_from("r0", unit * ROWS_DIVISOR, ROWS_DIVISOR, 32);
                    let rows = decorate_batch_with_field_ids(rows, &target).unwrap();
                    file.write(&rows).await.unwrap();
                    let share = open_files.bytes();
                    assert!(
                        share >= bloom_filter_bytes,
                        "unit {unit}: Bloom allowance disappeared"
                    );
                    match storage {
                        StorageWrites::Through => assert!(
                            share
                                <= bloom_filter_bytes
                                    + row_group_bytes
                                    + PARQUET_WRITE_BUFFER_BYTES,
                            "unit {unit}: a local file reserved {share} bytes"
                        ),
                        StorageWrites::InParts => {
                            assert_eq!(
                                share,
                                file.current_written_size() + bloom_filter_bytes,
                                "unit {unit}"
                            )
                        }
                    }
                    fell_back |= share < previous;
                    previous = share;
                }
                assert!(
                    file.current_written_size() > 4 * row_group_bytes,
                    "{storage:?}: the file flushed too few row groups"
                );
                if storage == StorageWrites::Through {
                    assert!(fell_back, "the share never fell back as row groups flushed");
                }
                file.close().await.unwrap();
                assert_eq!(open_files.bytes(), 0, "{storage:?}");
            }
        }

        /// Regression for apache/datafusion-comet#6145. Past `chrono`'s calendar (year 262142) the
        /// `day` and `identity(date)` directory names used to panic the task while iceberg-rust
        /// rendered them, and `year` and `month` came back as NULL partition values. The expected
        /// directories and values are what iceberg-java 1.11 computes for the same rows and spec
        /// (`Transform#bind` and `PartitionSpec#partitionToPath` on a JDK 17 JVM).
        #[tokio::test]
        async fn partitions_past_chronos_calendar_match_iceberg_java() {
            use arrow::array::Date32Array;

            const DATE_COLUMNS: [&str; 4] = ["d_ident", "d_day", "d_month", "d_year"];
            const TIMESTAMP_COLUMNS: [&str; 4] = ["ts_hour", "ts_day", "ts_month", "ts_year"];
            let date = || Type::Primitive(PrimitiveType::Date);
            let timestamptz = || Type::Primitive(PrimitiveType::Timestamptz);
            // A spec takes one time transform per source column, so each field gets its own.
            let schema = Schema::builder()
                .with_schema_id(1)
                .with_fields(
                    [NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into()]
                        .into_iter()
                        .chain(
                            DATE_COLUMNS
                                .iter()
                                .zip(2..)
                                .map(|(name, id)| NestedField::required(id, *name, date()).into()),
                        )
                        .chain(TIMESTAMP_COLUMNS.iter().zip(6..).map(|(name, id)| {
                            NestedField::required(id, *name, timestamptz()).into()
                        })),
                )
                .build()
                .unwrap();
            let spec = PartitionSpec::builder(Arc::new(schema.clone()))
                .with_spec_id(1)
                .add_partition_field("d_ident", "d_ident", Transform::Identity)
                .unwrap()
                .add_partition_field("d_day", "dd", Transform::Day)
                .unwrap()
                .add_partition_field("d_month", "dm", Transform::Month)
                .unwrap()
                .add_partition_field("d_year", "dy", Transform::Year)
                .unwrap()
                .add_partition_field("ts_hour", "th", Transform::Hour)
                .unwrap()
                .add_partition_field("ts_day", "td", Transform::Day)
                .unwrap()
                .add_partition_field("ts_month", "tm", Transform::Month)
                .unwrap()
                .add_partition_field("ts_year", "ty", Transform::Year)
                .unwrap()
                .build()
                .unwrap();

            // `date_from_unix_date(100000000)` and `timestamp_micros(9000000000000000000)` from
            // the issue, their negations, and both ends of Spark's date and timestamp domains.
            let days = [100_000_000, -100_000_000, i32::MAX, i32::MIN];
            let micros = [
                9_000_000_000_000_000_000,
                -9_000_000_000_000_000_000,
                i64::MAX,
                i64::MIN,
            ];
            let partition = |values: [Literal; 8]| IcebergStruct::from_iter(values.map(Some));
            let expected: HashMap<&str, IcebergStruct> = HashMap::from([
                (
                    "d_ident=275760-09-13/dd=275760-09-13/dm=275760-09/dy=275760/\
                     th=-202799-02-07-00/td=287168-08-24/tm=287168-08/ty=287168",
                    partition([
                        Literal::date(100_000_000),
                        Literal::date(100_000_000),
                        Literal::int(3_285_488),
                        Literal::int(273_790),
                        Literal::int(-1_794_967_296),
                        Literal::date(104_166_666),
                        Literal::int(3_422_383),
                        Literal::int(285_198),
                    ]),
                ),
                (
                    "d_ident=-271821-04-20/dd=-271821-04-20/dm=-271821-04/dy=-271821/\
                     th=206738-11-25-00/td=-283229-05-10/tm=-283229-05/ty=-283229",
                    partition([
                        Literal::date(-100_000_000),
                        Literal::date(-100_000_000),
                        Literal::int(-3_285_489),
                        Literal::int(-273_791),
                        Literal::int(1_794_967_296),
                        Literal::date(-104_166_667),
                        Literal::int(-3_422_384),
                        Literal::int(-285_199),
                    ]),
                ),
                (
                    "d_ident=5881580-07-11/dd=5881580-07-11/dm=5881580-07/dy=5881580/\
                     th=-195721-06-25-12/td=294247-01-10/tm=294247-01/ty=294247",
                    partition([
                        Literal::date(i32::MAX),
                        Literal::date(i32::MAX),
                        Literal::int(70_555_326),
                        Literal::int(5_879_610),
                        Literal::int(-1_732_919_508),
                        Literal::date(106_751_991),
                        Literal::int(3_507_324),
                        Literal::int(292_277),
                    ]),
                ),
                (
                    "d_ident=-5877641-06-23/dd=-5877641-06-23/dm=-5877641-06/dy=-5877641/\
                     th=199660-07-08-11/td=-290308-12-21/tm=-290308-12/ty=-290308",
                    partition([
                        Literal::date(i32::MIN),
                        Literal::date(i32::MIN),
                        Literal::int(-70_555_327),
                        Literal::int(-5_879_611),
                        Literal::int(1_732_919_507),
                        Literal::date(-106_751_992),
                        Literal::int(-3_507_325),
                        Literal::int(-292_278),
                    ]),
                ),
            ]);

            let ids: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3, 4]));
            let dates: ArrayRef = Arc::new(Date32Array::from(days.to_vec()));
            let instants: ArrayRef =
                Arc::new(TimestampMicrosecondArray::from(micros.to_vec()).with_timezone("UTC"));
            let batch = RecordBatch::try_from_iter(
                [("id", ids)]
                    .into_iter()
                    .chain(DATE_COLUMNS.map(|name| (name, Arc::clone(&dates))))
                    .chain(TIMESTAMP_COLUMNS.map(|name| (name, Arc::clone(&instants)))),
            )
            .unwrap();

            // Every row is its own partition, so the rows are clustered in any order.
            for writer_mode in [
                ProtoIcebergWriterMode::IcebergWriterFanout,
                ProtoIcebergWriterMode::IcebergWriterClustered,
            ] {
                let temp_dir = TempDir::new().unwrap();
                let data_location = format!("file://{}", temp_dir.path().display());
                let common = common(
                    data_location.clone(),
                    serde_json::to_string(&spec).unwrap(),
                    serde_json::to_string(&schema).unwrap(),
                    writer_mode,
                );
                let data_files = run(
                    Arc::clone(&common),
                    schema.clone(),
                    spec.clone(),
                    writer_mode,
                    vec![batch.clone()],
                )
                .await
                .unwrap();

                // Checked on the transport manifest the JVM decodes, which carries every data file.
                let manifest_bytes = encode_data_files_as_manifest(
                    data_files,
                    Arc::new(schema.clone()),
                    Arc::new(spec.clone()),
                    Some(0),
                    Some(0),
                    &common.operation_id,
                )
                .await
                .unwrap();
                let manifest = Manifest::parse_avro(&manifest_bytes).unwrap();
                let prefix = format!("{data_location}/");
                let written: HashMap<&str, IcebergStruct> = manifest
                    .entries()
                    .iter()
                    .map(|entry| {
                        let data_file = entry.data_file();
                        let relative = data_file.file_path().strip_prefix(&prefix).unwrap();
                        let directory = &relative[..relative.rfind('/').unwrap()];
                        (directory, data_file.partition().clone())
                    })
                    .collect();
                // One file per partition, each in iceberg-java's directory with its value.
                assert_eq!(manifest.entries().len(), expected.len(), "{writer_mode:?}");
                assert_eq!(written, expected, "{writer_mode:?}");
            }
        }
    }

    /// Test-only [`StorageFactory`] whose storage yields to the runtime once before every
    /// delete, so a future that deletes through it is guaranteed to be `Pending` on its first
    /// poll. That is the precondition [`cancelling_abort_keeps_the_guard_armed`] needs, and no
    /// real backend provides it deterministically: the memory backend finishes every delete
    /// inside one poll, and the filesystem backend only *usually* yields. Its deletes are
    /// `spawn_blocking` calls whose join handles are ready immediately whenever the blocking
    /// thread beats the first poll, which under CPU contention on Linux happens for all of them
    /// in a row often enough to fail CI.
    #[derive(Debug, Serialize, Deserialize)]
    struct YieldBeforeDeleteStorageFactory;

    #[typetag::serde(name = "CometTestYieldBeforeDeleteStorageFactory")]
    impl StorageFactory for YieldBeforeDeleteStorageFactory {
        fn build(&self, config: &StorageConfig) -> IcebergResult<Arc<dyn Storage>> {
            let inner = OpenDalStorageFactory::Memory.build(config)?;
            Ok(Arc::new(YieldBeforeDeleteStorage { inner }))
        }
    }

    /// The [`Storage`] built by [`YieldBeforeDeleteStorageFactory`]: an in-memory store that
    /// yields once before each delete and delegates everything else untouched.
    #[derive(Debug, Serialize, Deserialize)]
    struct YieldBeforeDeleteStorage {
        inner: Arc<dyn Storage>,
    }

    #[async_trait]
    #[typetag::serde(name = "CometTestYieldBeforeDeleteStorage")]
    impl Storage for YieldBeforeDeleteStorage {
        async fn exists(&self, path: &str) -> IcebergResult<bool> {
            self.inner.exists(path).await
        }

        async fn metadata(&self, path: &str) -> IcebergResult<FileMetadata> {
            self.inner.metadata(path).await
        }

        async fn read(&self, path: &str) -> IcebergResult<Bytes> {
            self.inner.read(path).await
        }

        async fn reader(&self, path: &str) -> IcebergResult<Box<dyn FileRead>> {
            self.inner.reader(path).await
        }

        async fn write(&self, path: &str, bs: Bytes) -> IcebergResult<()> {
            self.inner.write(path, bs).await
        }

        async fn writer(&self, path: &str) -> IcebergResult<Box<dyn FileWrite>> {
            self.inner.writer(path).await
        }

        async fn delete(&self, path: &str) -> IcebergResult<()> {
            tokio::task::yield_now().await;
            self.inner.delete(path).await
        }

        async fn delete_prefix(&self, path: &str) -> IcebergResult<()> {
            tokio::task::yield_now().await;
            self.inner.delete_prefix(path).await
        }

        async fn delete_stream(&self, paths: BoxStream<'static, String>) -> IcebergResult<()> {
            tokio::task::yield_now().await;
            self.inner.delete_stream(paths).await
        }

        fn new_input(&self, path: &str) -> IcebergResult<InputFile> {
            self.inner.new_input(path)
        }

        fn new_output(&self, path: &str) -> IcebergResult<OutputFile> {
            self.inner.new_output(path)
        }
    }

    /// Cancelling `abort()` part way through must leave the guard armed, so `Drop` still owns
    /// the files the cancelled run did not reach. Clearing `armed` before the await made `Drop`
    /// return immediately and orphaned the remainder.
    ///
    /// The storage yields before every delete (see [`YieldBeforeDeleteStorageFactory`]), which
    /// makes the mid-deletion cancellation constructible on every run rather than only when a
    /// real backend happens to yield.
    #[tokio::test]
    async fn cancelling_abort_keeps_the_guard_armed() {
        use std::future::Future;
        use std::task::Context;

        let file_io = FileIOBuilder::new(Arc::new(YieldBeforeDeleteStorageFactory)).build();
        let generator = tracking_generator("memory:/warehouse/data");
        let mut locations = Vec::new();
        for i in 0..4 {
            let location = generator.generate_location(None, &format!("{i}.parquet"));
            file_io
                .new_output(&location)
                .unwrap()
                .write(bytes::Bytes::from_static(b"parquet"))
                .await
                .unwrap();
            locations.push(location);
        }

        let mut guard = AbortOnDrop {
            file_io: file_io.clone(),
            generator,
            armed: true,
        };
        {
            // A no-op waker means nothing ever wakes the future, so the first delete that yields
            // strands it. Dropping it there is the cancellation.
            let waker = futures::task::noop_waker();
            let mut cx = Context::from_waker(&waker);
            let mut fut = std::pin::pin!(guard.abort());
            assert!(
                fut.as_mut().poll(&mut cx).is_pending(),
                "expected the deletes to yield so the abort can be cancelled mid-flight"
            );
        }

        assert!(
            guard.armed,
            "a cancelled abort must not have given up ownership of the remaining files"
        );
        let mut survived = Vec::new();
        for location in &locations {
            if file_io.exists(location).await.unwrap() {
                survived.push(location.clone());
            }
        }
        assert!(
            !survived.is_empty(),
            "the cancellation left nothing behind, so this test would pass either way"
        );

        // The guard is still the owner, so its `Drop` has to finish the job. Inside a runtime it
        // spawns the delete, hence the bounded wait rather than an immediate assertion.
        drop(guard);
        for _ in 0..200 {
            let mut remaining = 0;
            for location in &locations {
                if file_io.exists(location).await.unwrap() {
                    remaining += 1;
                }
            }
            if remaining == 0 {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        panic!("dropping the still-armed guard did not delete {survived:?}");
    }
}

/// Pins Comet's Iceberg system-function kernels to iceberg-rust's partition transforms.
///
/// A partitioned write runs both: the sort in front of [`IcebergWriteExec`] is keyed on the
/// `datafusion-comet-spark-expr` kernels (Iceberg plans the sort as `bucket(...)`, `days(...)`,
/// ... system-function calls), while [`ClusteredWriter`] groups the sorted rows by the partition
/// values that [`PartitionValueCalculator`] computes -- with the same kernels for the time
/// transforms of dates and timestamps, and with iceberg-rust's transforms for everything else. The
/// writer requires the two to agree: when they do not it fails at runtime with "The input is not
/// sorted! Cannot write to partition that was previously closed". These tests make an iceberg-rust
/// bump that changes a transform break here first.
#[cfg(test)]
mod iceberg_rust_transform_parity {
    use arrow::array::{
        ArrayRef, BinaryArray, Date32Array, Decimal128Array, Int32Array, Int64Array, StringArray,
        TimestampMicrosecondArray,
    };
    use arrow::datatypes::{DataType, Field};
    use datafusion::common::ScalarValue;
    use datafusion::config::ConfigOptions;
    use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl};
    use datafusion_comet_spark_expr::{
        SparkIcebergBucket, SparkIcebergTemporalTransform, SparkIcebergTruncate,
    };
    use iceberg::spec::Transform;
    use iceberg::transform::create_transform_function;
    use std::sync::Arc;

    const MICROS_PER_DAY: i64 = 86_400_000_000;

    /// Runs a Comet kernel over `value`, prepending `parameter` for the two-argument transforms.
    fn comet(udf: &dyn ScalarUDFImpl, parameter: Option<i32>, value: &ArrayRef) -> ArrayRef {
        let mut args: Vec<ColumnarValue> = parameter
            .map(|p| ColumnarValue::Scalar(ScalarValue::Int32(Some(p))))
            .into_iter()
            .collect();
        args.push(ColumnarValue::Array(Arc::clone(value)));
        let arg_fields: Vec<_> = args
            .iter()
            .enumerate()
            .map(|(i, a)| Arc::new(Field::new(format!("arg{i}"), a.data_type(), true)))
            .collect();
        let arg_types: Vec<DataType> = arg_fields.iter().map(|f| f.data_type().clone()).collect();
        let return_type = udf.return_type(&arg_types).unwrap();
        udf.invoke_with_args(ScalarFunctionArgs {
            args,
            arg_fields,
            number_rows: value.len(),
            return_field: Arc::new(Field::new(udf.name(), return_type, true)),
            config_options: Arc::new(ConfigOptions::default()),
        })
        .unwrap()
        .to_array(value.len())
        .unwrap()
    }

    fn iceberg_rust(transform: Transform, value: &ArrayRef) -> ArrayRef {
        create_transform_function(&transform)
            .unwrap()
            .transform(Arc::clone(value))
            .unwrap()
    }

    fn assert_agree(label: &str, transform: Transform, udf: &dyn ScalarUDFImpl, value: &ArrayRef) {
        let parameter = match transform {
            Transform::Bucket(n) => Some(n as i32),
            Transform::Truncate(w) => Some(w as i32),
            _ => None,
        };
        assert_eq!(
            comet(udf, parameter, value).as_ref(),
            iceberg_rust(transform, value).as_ref(),
            "{label} disagrees with iceberg-rust's {transform}"
        );
    }

    fn timestamps(micros: Vec<Option<i64>>) -> Vec<(&'static str, ArrayRef)> {
        // The two tags Comet can produce: `TimestampNTZType` is untagged and `TimestampType` is
        // always tagged UTC.
        vec![
            (
                "timestamp_ntz",
                Arc::new(TimestampMicrosecondArray::from(micros.clone())) as ArrayRef,
            ),
            (
                "timestamp_utc",
                Arc::new(TimestampMicrosecondArray::from(micros).with_timezone("UTC")) as ArrayRef,
            ),
        ]
    }

    /// Every type both sides accept. `Int8` and `Int16` are missing on purpose: Iceberg binds
    /// tinyint and smallint to `BucketInt`, iceberg-rust has no arm for them, and Comet's kernel
    /// widens them to the same 8 little-endian bytes that the `Int32` case pins here.
    #[test]
    fn bucket_agrees_with_iceberg_rust() {
        let mut inputs: Vec<(&str, ArrayRef)> = vec![
            (
                "int",
                Arc::new(Int32Array::from(vec![
                    Some(i32::MIN),
                    Some(-1),
                    Some(0),
                    Some(34),
                    Some(i32::MAX),
                    None,
                ])),
            ),
            (
                "long",
                Arc::new(Int64Array::from(vec![
                    Some(i64::MIN),
                    Some(-1),
                    Some(0),
                    Some(34),
                    Some(i64::MAX),
                    None,
                ])),
            ),
            (
                "date",
                Arc::new(Date32Array::from(vec![
                    Some(i32::MIN),
                    Some(-1),
                    Some(0),
                    Some(17_486),
                    Some(i32::MAX),
                    None,
                ])),
            ),
            (
                "decimal",
                Arc::new(
                    Decimal128Array::from(vec![
                        Some(-(10i128.pow(38) - 1)),
                        Some(-129),
                        Some(0),
                        Some(1420),
                        Some(10i128.pow(38) - 1),
                        None,
                    ])
                    .with_precision_and_scale(38, 10)
                    .unwrap(),
                ),
            ),
            (
                "string",
                Arc::new(StringArray::from(vec![
                    Some(""),
                    Some("a"),
                    Some("iceberg"),
                    Some("日本語😀"),
                    None,
                ])),
            ),
            (
                "binary",
                Arc::new(BinaryArray::from(vec![
                    Some([].as_slice()),
                    Some([0u8, 1, 2, 3].as_slice()),
                    Some([0xffu8; 9].as_slice()),
                    None,
                ])),
            ),
        ];
        inputs.extend(timestamps(vec![
            Some(i64::MIN),
            Some(-1),
            Some(0),
            Some(1_510_871_468_000_000),
            Some(i64::MAX),
            None,
        ]));

        let udf = SparkIcebergBucket::new();
        for num_buckets in [1u32, 7, 16, i32::MAX as u32] {
            for (label, input) in &inputs {
                assert_agree(
                    &format!("bucket({num_buckets}, {label})"),
                    Transform::Bucket(num_buckets),
                    &udf,
                    input,
                );
            }
        }
    }

    /// `i32::MIN`, `i64::MIN`, and widths above 2^30 are left out: Java's `TruncateUtil` wraps
    /// there and iceberg-rust does not (`truncate_i32` uses `rem_euclid`, `truncate_i64` and the
    /// decimal kernel subtract without wrapping and overflow in a debug build). That is an
    /// iceberg-rust bug affecting the writer's own partition values, independent of these
    /// kernels -- apache/iceberg-rust#3141. The wrapping cases are pinned against the JVM in the
    /// kernel's own unit tests; add them here once that issue is fixed.
    #[test]
    fn truncate_agrees_with_iceberg_rust() {
        let inputs: Vec<(&str, ArrayRef)> = vec![
            (
                "int",
                Arc::new(Int32Array::from(vec![
                    Some(i32::MIN + 1_000_000),
                    Some(-1),
                    Some(0),
                    Some(1),
                    Some(i32::MAX - 1_000_000),
                    None,
                ])),
            ),
            (
                "long",
                Arc::new(Int64Array::from(vec![
                    Some(i64::MIN + 1_000_000),
                    Some(-1),
                    Some(0),
                    Some(1),
                    Some(i64::MAX - 1_000_000),
                    None,
                ])),
            ),
            (
                "decimal",
                Arc::new(
                    Decimal128Array::from(vec![Some(-1065), Some(0), Some(1065), None])
                        .with_precision_and_scale(18, 2)
                        .unwrap(),
                ),
            ),
            (
                "string",
                Arc::new(StringArray::from(vec![
                    Some(""),
                    Some("ic"),
                    Some("iceberg"),
                    Some("日本語テキスト"),
                    Some("a😀b😀c"),
                    None,
                ])),
            ),
            (
                "binary",
                Arc::new(BinaryArray::from(vec![
                    Some([].as_slice()),
                    Some([1u8].as_slice()),
                    Some([1u8, 2, 3, 4, 5].as_slice()),
                    None,
                ])),
            ),
        ];

        let udf = SparkIcebergTruncate::new();
        for width in [1u32, 3, 10, 1000, 1 << 30] {
            for (label, input) in &inputs {
                assert_agree(
                    &format!("truncate({width}, {label})"),
                    Transform::Truncate(width),
                    &udf,
                    input,
                );
            }
        }
    }

    /// `days` and `hours` agree with iceberg-rust except on the pre-epoch timestamps where
    /// iceberg-rust parts from iceberg-java (see `PartitionValueCalculator`), which is why the
    /// writer computes both for timestamps with the Comet kernels; agreeing here means the switch
    /// changed no other value. `day` of a date still goes through iceberg-rust.
    #[test]
    fn days_and_hours_agree_with_iceberg_rust() {
        let micros = vec![
            Some(0),
            Some(-1),
            Some(-MICROS_PER_DAY),
            Some(-MICROS_PER_DAY - 1),
            Some(1_510_871_468_000_000),
            Some(365 * MICROS_PER_DAY - 1),
            None,
        ];
        let days_udf = SparkIcebergTemporalTransform::days();
        let hours_udf = SparkIcebergTemporalTransform::hours();
        for (label, input) in timestamps(micros) {
            assert_agree(&format!("days({label})"), Transform::Day, &days_udf, &input);
            assert_agree(
                &format!("hours({label})"),
                Transform::Hour,
                &hours_udf,
                &input,
            );
        }
        let dates: ArrayRef = Arc::new(Date32Array::from(vec![
            Some(i32::MIN),
            Some(-366),
            Some(0),
            Some(17_486),
            Some(i32::MAX),
            None,
        ]));
        assert_agree("days(date)", Transform::Day, &days_udf, &dates);
    }

    /// `years` and `months` agree over the dates iceberg-rust can represent, apart from the
    /// pre-epoch timestamps where it parts from iceberg-java (see `PartitionValueCalculator`). It
    /// splits the calendar with `chrono`, so anything past year 262142 comes back NULL there while
    /// Comet and the JVM keep going (apache/iceberg-rust#3142; see the kernel's own unit tests for
    /// those). That is why the writer computes these two with the Comet kernels itself
    /// (apache/datafusion-comet#6145); agreeing here means the switch changed no other value.
    #[test]
    fn years_and_months_agree_with_iceberg_rust_within_its_range() {
        let years_udf = SparkIcebergTemporalTransform::years();
        let months_udf = SparkIcebergTemporalTransform::months();
        let dates: ArrayRef = Arc::new(Date32Array::from(vec![
            Some(-100_000),
            Some(-366),
            Some(-365),
            Some(-1),
            Some(0),
            Some(30),
            Some(17_486),
            Some(100_000),
            None,
        ]));
        assert_agree("years(date)", Transform::Year, &years_udf, &dates);
        assert_agree("months(date)", Transform::Month, &months_udf, &dates);
        for (label, input) in timestamps(vec![
            Some(-100_000 * MICROS_PER_DAY),
            Some(-1),
            Some(0),
            Some(1_510_871_468_000_000),
            None,
        ]) {
            assert_agree(
                &format!("years({label})"),
                Transform::Year,
                &years_udf,
                &input,
            );
            assert_agree(
                &format!("months({label})"),
                Transform::Month,
                &months_udf,
                &input,
            );
        }
    }

    /// Why `years` and `months` are not delegated to iceberg-rust even though `bucket` could be:
    /// its kernels go through Arrow's `date_part`, which honours the array's timezone tag, while
    /// Iceberg's Java `DateTimeUtil` is always UTC. Comet only ever produces `UTC` and untagged
    /// timestamps today, so the parity above holds; this pins one reason the local kernel exists.
    /// Reported as apache/iceberg-rust#3142; if this ever fails, iceberg-rust dropped the tag
    /// dependency. Delegating is still unsafe until it also covers dates past `chrono`'s calendar,
    /// which the writer's own partition values depend on too: see
    /// `years_and_months_past_chronos_calendar_match_iceberg_java` (`iceberg_partition_value`).
    /// Nor can `days` and `hours` be delegated: all four time transforms place some pre-epoch
    /// timestamps differently from iceberg-java, see
    /// `pre_epoch_timestamps_partition_like_iceberg_java` there.
    #[test]
    fn iceberg_rust_years_follow_the_timezone_tag() {
        // 1969-12-31T23:59:59.999999Z, which is 1970-01-01T05:44:59.999999 in Kathmandu.
        let tagged: ArrayRef =
            Arc::new(TimestampMicrosecondArray::from(vec![-1i64]).with_timezone("Asia/Kathmandu"));
        let comet_years = comet(&SparkIcebergTemporalTransform::years(), None, &tagged);
        let iceberg_years = iceberg_rust(Transform::Year, &tagged);
        assert_eq!(
            comet_years.as_ref(),
            &Int32Array::from(vec![-1]) as &dyn arrow::array::Array
        );
        assert_eq!(
            iceberg_years.as_ref(),
            &Int32Array::from(vec![0]) as &dyn arrow::array::Array
        );
    }
}
