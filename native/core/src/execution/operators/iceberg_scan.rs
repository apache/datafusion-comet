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

//! Native Iceberg table scan operator using iceberg-rust

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arrow::array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow::datatypes::SchemaRef;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result as DFResult};
use datafusion::execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::metrics::{
    BaselineMetrics, Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet,
};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, EmptyRecordBatchStream, ExecutionPlan, Partitioning,
    PlanProperties,
};
use futures::{Stream, StreamExt, TryStreamExt};
use iceberg::arrow::ScanMetrics;
use iceberg::io::FileIO;
use iceberg::Runtime as IcebergRuntime;
use iceberg::{Error, ErrorKind};

use crate::cloud::s3::credential_bridge::AccessMode;
use crate::execution::jni_api::get_runtime;
use crate::execution::operators::iceberg_common::load_file_io;
use crate::execution::operators::iceberg_narrow_types::{
    stores_narrow_filter_column, FileSchemas, SharedFooters,
};
use crate::execution::operators::ExecutionError;
use crate::parquet::objectstore::url_redaction::redacted_url_display;
use crate::parquet::parquet_exec::METADATA_SIZE_HINT;
use crate::parquet::parquet_support::SparkParquetOptions;
use crate::parquet::schema_adapter::SparkPhysicalExprAdapterFactory;
use datafusion_comet_spark_expr::EvalMode;
use datafusion_physical_expr_adapter::{PhysicalExprAdapter, PhysicalExprAdapterFactory};
use iceberg::expr::BoundPredicate;
use iceberg::scan::{FileScanTask, FileScanTaskDeleteFile};
use iceberg::spec::DataFileFormat;

/// A valid Parquet file ends with at least an 8-byte footer (4-byte metadata length + "PAR1").
/// A delete file that stats below this cannot be read, so we reject it in the fill step. opendal
/// returns size 0 from a successful HEAD whose response carries no Content-Length header (some
/// S3-compatible endpoints/proxies, or a path-style mismatch), and for a genuinely empty object;
/// neither errors at the stat layer, so without this floor the 0 would flow into the Parquet
/// reader and surface as an opaque "file size of 0 is less than footer".
const MIN_PARQUET_FILE_SIZE: u64 = 8;

/// Iceberg table scan operator that uses iceberg-rust to read Iceberg tables.
///
/// Executes pre-planned FileScanTasks for efficient parallel scanning.
pub struct IcebergScanExec {
    /// Iceberg table metadata location for FileIO initialization
    metadata_location: String,
    /// Output schema after projection
    output_schema: SchemaRef,
    /// Cached execution plan properties
    plan_properties: Arc<PlanProperties>,
    /// Catalog-specific configuration for FileIO. Holds the unfiltered FileIO property bag, which
    /// may contain OAuth tokens, REST `credentials.uri`, and other secrets the credential bridge
    /// needs. Redacted in `Debug` so plan dumps and tracing do not leak credentials.
    catalog_properties: HashMap<String, String>,
    /// Spark V2 catalog name; forwarded as dispatchKey to the credential bridge. Empty when the
    /// table has no catalog identity.
    catalog_name: String,
    /// Pre-planned file scan tasks
    tasks: Vec<FileScanTask>,
    /// Number of data files to read concurrently
    data_file_concurrency_limit: usize,
    /// Whether to check each data file's column types before pushing its residual (see
    /// iceberg_narrow_types)
    narrow_type_check: bool,
    /// Metrics
    metrics: ExecutionPlanMetricsSet,
}

impl IcebergScanExec {
    pub fn new(
        metadata_location: String,
        schema: SchemaRef,
        catalog_properties: HashMap<String, String>,
        catalog_name: String,
        tasks: Vec<FileScanTask>,
        data_file_concurrency_limit: usize,
        narrow_type_check: bool,
    ) -> Result<Self, ExecutionError> {
        let output_schema = schema;
        let plan_properties = Self::compute_properties(Arc::clone(&output_schema), 1);

        let metrics = ExecutionPlanMetricsSet::new();

        Ok(Self {
            metadata_location,
            output_schema,
            plan_properties,
            catalog_properties,
            catalog_name,
            tasks,
            data_file_concurrency_limit,
            narrow_type_check,
            metrics,
        })
    }

    fn compute_properties(schema: SchemaRef, num_partitions: usize) -> Arc<PlanProperties> {
        Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(num_partitions),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ))
    }
}

impl ExecutionPlan for IcebergScanExec {
    fn name(&self) -> &str {
        "IcebergScanExec"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.output_schema)
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.plan_properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    /// The projection expressions are derived per data file inside the stream, not held on the
    /// node, so there is nothing to visit here.
    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        _partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        self.execute_with_tasks(self.tasks.clone(), context)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

impl IcebergScanExec {
    /// Handles MOR (Merge-On-Read) tables by automatically applying positional and equality
    /// deletes via iceberg-rust's ArrowReader.
    fn execute_with_tasks(
        &self,
        tasks: Vec<FileScanTask>,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let output_schema = Arc::clone(&self.output_schema);
        // DPP can leave an empty execution partition so that global aggregates still run.
        // No files need reading, so do not initialize storage or request catalog credentials.
        if tasks.is_empty() {
            return Ok(Box::pin(EmptyRecordBatchStream::new(output_schema)));
        }
        let file_io = load_file_io(
            &self.catalog_properties,
            &self.metadata_location,
            &self.catalog_name,
            AccessMode::Read,
        )?;
        let batch_size = context.session_config().batch_size();

        let metrics = IcebergScanMetrics::new(&self.metrics);
        metrics.num_splits.add(tasks.len());
        let partition_files = PartitionFiles::new(&self.metadata_location, &tasks);

        // Fill delete-file sizes as the first step of the task stream so the stats run on the
        // iceberg runtime alongside the reads, not on the calling executor thread (see
        // fill_delete_file_sizes). Then drop the residual of each data file that stores a
        // filtered column with a narrower type (see iceberg_narrow_types).
        let task_io = Arc::new(file_io.clone());
        let concurrency_limit = self.data_file_concurrency_limit;
        let narrow_type_check = self.narrow_type_check;
        let narrow_type_splits = metrics.narrow_type_splits.clone();
        let footers = Arc::new(SharedFooters::new(&tasks));
        let reader_io = if narrow_type_check {
            footers.file_io(file_io)
        } else {
            file_io
        };
        let task_stream = futures::stream::once(async move {
            let mut tasks = tasks;
            Self::fill_delete_file_sizes(&mut tasks, &task_io, concurrency_limit).await?;
            let schemas = Arc::new(FileSchemas::new(&tasks, footers));
            let checked = futures::stream::iter(tasks)
                .map(move |task| {
                    let task_io = Arc::clone(&task_io);
                    let schemas = Arc::clone(&schemas);
                    let narrow_type_splits = narrow_type_splits.clone();
                    async move {
                        if !narrow_type_check
                            || !stores_narrow_filter_column(&task, &task_io, &schemas).await?
                        {
                            return Ok(task);
                        }
                        narrow_type_splits.add(1);
                        Self::rebuild_task(&task, task.deletes().to_vec(), None)
                    }
                })
                .buffer_unordered(concurrency_limit.max(1));
            Ok::<_, Error>(checked)
        })
        .try_flatten()
        .boxed();

        // iceberg-rust's ArrowReader spawns IO/CPU work onto an iceberg::Runtime, which only needs
        // a tokio handle. execute() runs on the JVM-called thread outside any tokio context, so we
        // enter Comet's global runtime to capture its handle (this is where the stream is later
        // polled). Capturing the handle rather than borrowing the runtime keeps it tear-downable
        // via release_runtime.
        let iceberg_runtime = {
            let handle = get_runtime();
            let _guard = handle.enter();
            IcebergRuntime::try_current().map_err(|e| {
                DataFusionError::Execution(format!("Failed to build Iceberg runtime: {e}"))
            })?
        };
        let reader = iceberg::arrow::ArrowReaderBuilder::new(reader_io, iceberg_runtime)
            .with_batch_size(batch_size)
            .with_data_file_concurrency_limit(self.data_file_concurrency_limit)
            .with_row_selection_enabled(true)
            .with_metadata_size_hint(METADATA_SIZE_HINT)
            .build();

        // Pass all tasks to iceberg-rust at once to utilize its flatten_unordered
        // parallelization, avoiding overhead of single-task streams
        let scan_result = reader.read(task_stream).map_err(|e| {
            DataFusionError::Execution(format!("Failed to read Iceberg tasks: {}", e))
        })?;

        let scan_metrics = scan_result.metrics().clone();
        let stream = scan_result.stream();

        let adapter_factory = SparkPhysicalExprAdapterFactory::new(iceberg_parquet_options(), None);

        let adapted_stream =
            stream.map_err(|e| DataFusionError::Execution(format!("Iceberg scan error: {}", e)));

        let wrapped_stream = IcebergStreamWrapper {
            inner: adapted_stream,
            schema: output_schema,
            adapter_factory,
            cached: None,
            baseline_metrics: metrics.baseline,
            scan_metrics,
            bytes_scanned: metrics.bytes_scanned,
            last_reported_bytes: 0,
            partition_files,
        };

        Ok(Box::pin(wrapped_stream))
    }

    /// Stats each unique delete file to fill its `file_size_in_bytes` (0 on arrival, since it is
    /// not serialized).
    ///
    /// iceberg-rust seeks the Parquet footer from this size, so it must be correct. A stat failure
    /// is fatal: reading with missing deletes would silently leak deleted rows.
    async fn fill_delete_file_sizes(
        tasks: &mut [FileScanTask],
        file_io: &FileIO,
        concurrency_limit: usize,
    ) -> Result<(), Error> {
        use datafusion::common::{HashMap, HashSet};
        use futures::TryStreamExt;

        // Dedup: the JVM pools delete-file lists, not individual files, so the same delete file
        // recurs across the tasks that share it. Owning the paths also avoids holding a borrow of
        // `tasks` into the mutable write-back below.
        let mut needed: HashSet<String> = HashSet::new();
        for task in tasks.iter() {
            for delete in task.deletes() {
                // Delete-file sizes are never serialized, so they always arrive as 0. If we ever
                // trust manifest sizes (pending the unreleased apache/iceberg#12554 fix), skip
                // already-sized files here instead of asserting.
                debug_assert_eq!(delete.file_size_in_bytes(), 0);
                // A deletion vector is range-read from content_offset, and iceberg-rust consults
                // file_size_in_bytes only on the Parquet delete path. Statting the Puffin file
                // would be one HEAD per file per Spark partition for a value nothing reads.
                if delete.file_format() == DataFileFormat::Puffin {
                    continue;
                }
                needed.insert(delete.file_path().to_string());
            }
        }
        if needed.is_empty() {
            return Ok(());
        }

        // Bound the in-flight stats to match the downstream read concurrency (iceberg-rust uses
        // try_buffer_unordered at the same limit for delete-file loads). An unbounded fan-out
        // would burst N HEAD requests at once for no gain, since the reads are throttled anyway.
        // Guaranteed > 0 by COMET_ICEBERG_DATA_FILE_CONCURRENCY_LIMIT; buffer_unordered(0) would
        // never poll.
        debug_assert!(concurrency_limit > 0);
        let sizes: Vec<(String, u64)> = futures::stream::iter(needed.into_iter().map(|path| {
            let file_io = file_io.clone();
            async move {
                let size = file_io
                    .new_input(&path)?
                    .metadata()
                    .await
                    .map_err(|e| {
                        Error::new(
                            ErrorKind::Unexpected,
                            format!(
                                "Failed to stat delete file '{}'",
                                redacted_url_display(&path)
                            ),
                        )
                        .with_source(e)
                    })?
                    .size;
                if size < MIN_PARQUET_FILE_SIZE {
                    return Err(Error::new(
                        ErrorKind::Unexpected,
                        format!(
                            "Delete file '{}' statted to {size} bytes, below the \
                             {MIN_PARQUET_FILE_SIZE}-byte Parquet minimum. The object is empty or \
                             truncated, or the stat returned no Content-Length (check the object \
                             store endpoint, TLS, and path-style config).",
                            redacted_url_display(&path)
                        ),
                    ));
                }
                Ok::<(String, u64), Error>((path, size))
            }
        }))
        .buffer_unordered(concurrency_limit)
        .try_collect()
        .await?;

        let size_map: HashMap<String, u64> = sizes.into_iter().collect();
        // iceberg-rust 665c64e made `FileScanTask::deletes` a private field exposed only through
        // a read-only accessor, so a task's delete files can no longer be sized in place. Rebuild
        // each task that carries deletes with sized copies; tasks without deletes are untouched.
        for task in tasks.iter_mut() {
            if task.deletes().is_empty() {
                continue;
            }
            let deletes = task
                .deletes()
                .iter()
                .map(|delete| match size_map.get(delete.file_path()) {
                    Some(&size) => Self::sized_delete_file(delete, size),
                    None => Ok(delete.clone()),
                })
                .collect::<Result<Vec<_>, Error>>()?;
            *task = Self::rebuild_task(task, deletes, task.predicate().cloned())?;
        }
        Ok(())
    }

    /// Copies a delete file with its size set to `size`.
    ///
    /// `FileScanTaskDeleteFile`'s fields are private with no mutator, so, as for the task in
    /// [`Self::rebuild_task`], the copy goes through the builder, forwarding every other field
    /// through its public accessors. The builder repeats the delete file's validation on `build()`.
    fn sized_delete_file(
        delete: &FileScanTaskDeleteFile,
        size: u64,
    ) -> Result<FileScanTaskDeleteFile, Error> {
        FileScanTaskDeleteFile::builder()
            .with_file_path(delete.file_path().to_string())
            .with_file_size_in_bytes(size)
            .with_file_type(delete.file_type())
            .with_file_format(delete.file_format())
            .with_partition_spec_id(delete.partition_spec_id())
            .with_equality_ids(delete.equality_ids().map(<[i32]>::to_vec))
            .with_referenced_data_file(delete.referenced_data_file().map(str::to_string))
            .with_content_offset(delete.content_offset())
            .with_content_size_in_bytes(delete.content_size_in_bytes())
            .with_record_count(delete.record_count())
            .with_key_metadata(delete.key_metadata().map(Box::from))
            .build()
    }

    /// Rebuilds a [`FileScanTask`] carrying a new set of delete files and a new residual.
    ///
    /// `FileScanTask`'s fields are private with no mutator, so the only way to change a task's
    /// delete files or predicate is to construct a fresh task via the builder, forwarding every
    /// other field through its public accessors. The builder runs `FileScanTask`'s validation on
    /// `build()`.
    fn rebuild_task(
        task: &FileScanTask,
        deletes: Vec<FileScanTaskDeleteFile>,
        predicate: Option<BoundPredicate>,
    ) -> Result<FileScanTask, Error> {
        FileScanTask::builder()
            .with_file_size_in_bytes(task.file_size_in_bytes())
            .with_start(task.start())
            .with_length(task.length())
            .with_record_count(task.record_count())
            .with_first_row_id(task.first_row_id())
            .with_data_sequence_number(task.data_sequence_number())
            .with_data_file_path(task.data_file_path().to_string())
            .with_data_file_format(task.data_file_format())
            .with_schema(task.schema_ref())
            .with_project_field_ids(task.project_field_ids().to_vec())
            .with_predicate(predicate)
            .with_deletes(deletes)
            .with_partition(task.partition().cloned())
            .with_partition_spec(task.partition_spec().cloned())
            .with_name_mapping(task.name_mapping().cloned())
            .with_unified_partition_type(task.unified_partition_type().cloned())
            .with_case_sensitive(task.case_sensitive())
            .with_key_metadata(task.key_metadata().map(Box::from))
            .build()
    }
}

/// Metrics for IcebergScanExec
struct IcebergScanMetrics {
    /// Baseline metrics (output rows, elapsed compute time)
    baseline: BaselineMetrics,
    /// Count of file splits (FileScanTasks) processed
    num_splits: Count,
    /// Total bytes read from storage
    bytes_scanned: Count,
    /// Splits whose residual was not pushed because their data file stores a filtered column
    /// with a narrower type (see iceberg_narrow_types)
    narrow_type_splits: Count,
}

impl IcebergScanMetrics {
    fn new(metrics: &ExecutionPlanMetricsSet) -> Self {
        Self {
            baseline: BaselineMetrics::new(metrics, 0),
            num_splits: MetricBuilder::new(metrics).counter("num_splits", 0),
            bytes_scanned: MetricBuilder::new(metrics).counter("bytes_scanned", 0),
            narrow_type_splits: MetricBuilder::new(metrics).counter("narrow_type_splits", 0),
        }
    }
}

/// Wrapper around iceberg-rust's stream that performs schema adaptation.
/// Handles batches from multiple files that may have different Arrow schemas
/// (metadata, field IDs, etc.).
struct IcebergStreamWrapper<S> {
    inner: S,
    schema: SchemaRef,
    /// Factory for creating adapters when file schema changes
    adapter_factory: SparkPhysicalExprAdapterFactory,
    /// Cached adapter and projection expressions for the current file schema,
    /// reused across batches with the same schema
    cached: Option<CachedProjection>,
    /// Metrics for output tracking
    baseline_metrics: BaselineMetrics,
    /// Iceberg scan metrics for bytes read tracking
    scan_metrics: ScanMetrics,
    /// DF metric counter bridging iceberg-rust's bytes_read to the metric tree
    bytes_scanned: Count,
    /// Last reported bytes_read value for delta computation
    last_reported_bytes: u64,
    partition_files: PartitionFiles,
}

const MAX_DATA_FILES_IN_ERROR: usize = 3;

/// The files one partition reads, kept for error messages. Batches cannot name their data file
/// because iceberg-rust merges every task of the partition into one stream.
struct PartitionFiles {
    metadata_location: String,
    first_data_files: Vec<String>,
    num_data_files: usize,
}

impl PartitionFiles {
    fn new(metadata_location: &str, tasks: &[FileScanTask]) -> Self {
        let mut seen = HashSet::new();
        let mut first_data_files = Vec::new();
        for path in tasks.iter().map(FileScanTask::data_file_path) {
            if seen.insert(path) && first_data_files.len() < MAX_DATA_FILES_IN_ERROR {
                first_data_files.push(path.to_string());
            }
        }
        Self {
            metadata_location: metadata_location.to_string(),
            first_data_files,
            num_data_files: seen.len(),
        }
    }
}

impl fmt::Display for PartitionFiles {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let noun = if self.num_data_files == 1 {
            "data file"
        } else {
            "data files"
        };
        write!(
            f,
            "the partition reads {} {noun} of table {}: ",
            self.num_data_files,
            redacted_url_display(&self.metadata_location)
        )?;
        for (i, path) in self.first_data_files.iter().enumerate() {
            if i > 0 {
                f.write_str(", ")?;
            }
            f.write_str(&redacted_url_display(path))?;
        }
        let hidden = self
            .num_data_files
            .saturating_sub(self.first_data_files.len());
        if hidden > 0 {
            write!(f, " and {hidden} more")?;
        }
        Ok(())
    }
}

/// Cached projection state: file schema, adapter, and pre-built projection expressions.
struct CachedProjection {
    file_schema: SchemaRef,
    projection_exprs: Vec<Arc<dyn PhysicalExpr>>,
}

impl<S> Stream for IcebergStreamWrapper<S>
where
    S: Stream<Item = DFResult<RecordBatch>> + Unpin,
{
    type Item = DFResult<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // Time the whole poll (driving the inner reader plus schema adaptation) as elapsed_compute.
        // record_poll only records output rows; without this explicit timer elapsed_compute stays
        // 0, so the Spark "scan time" metric never moves. Clone the Time metric (Arc-backed) so the
        // guard does not hold a borrow of self across the inner poll below.
        let elapsed_compute = self.baseline_metrics.elapsed_compute().clone();
        let _timer = elapsed_compute.timer();

        let poll_result = self.inner.poll_next_unpin(cx);

        let result = match poll_result {
            Poll::Ready(Some(Ok(batch))) => {
                let file_schema = batch.schema();

                // Reuse cached projection expressions if file schema hasn't changed.
                // Batches from the same file share the same Arc<Schema> pointer,
                // so pointer equality is sufficient here.
                let projection_exprs = match &self.cached {
                    Some(cached) if Arc::ptr_eq(&cached.file_schema, &file_schema) => {
                        &cached.projection_exprs
                    }
                    _ => {
                        let adapter = self
                            .adapter_factory
                            .create(Arc::clone(&self.schema), Arc::clone(&file_schema))?;
                        let exprs =
                            build_projection_expressions(&self.schema, &file_schema, &adapter)
                                .map_err(|e| {
                                    DataFusionError::Execution(format!(
                                        "Failed to build projection expressions: {} ({})",
                                        e, self.partition_files
                                    ))
                                })?;
                        self.cached = Some(CachedProjection {
                            file_schema,
                            projection_exprs: exprs,
                        });
                        &self.cached.as_ref().unwrap().projection_exprs
                    }
                };

                let result = adapt_batch_with_expressions(batch, &self.schema, projection_exprs)
                    .map_err(|e| {
                        DataFusionError::Execution(format!("Batch adaptation failed: {}", e))
                    });

                Poll::Ready(Some(result))
            }
            other => other,
        };

        // Bridge iceberg-rust's live AtomicU64 counter into the DF metric tree
        let current = self.scan_metrics.bytes_read();
        let delta = current - self.last_reported_bytes;
        if delta > 0 {
            self.bytes_scanned.add(delta as usize);
            self.last_reported_bytes = current;
        }

        self.baseline_metrics.record_poll(result)
    }
}

impl<S> RecordBatchStream for IcebergStreamWrapper<S>
where
    S: Stream<Item = DFResult<RecordBatch>> + Unpin,
{
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

impl DisplayAs for IcebergScanExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "IcebergScanExec: metadata_location={}, num_tasks={}",
            redacted_url_display(&self.metadata_location),
            self.tasks.len()
        )
    }
}

impl fmt::Debug for IcebergScanExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IcebergScanExec")
            .field(
                "metadata_location",
                &redacted_url_display(&self.metadata_location),
            )
            .field("catalog_name", &self.catalog_name)
            .field(
                "catalog_properties",
                &RedactedProperties(&self.catalog_properties),
            )
            .field("num_tasks", &self.tasks.len())
            .field(
                "data_file_concurrency_limit",
                &self.data_file_concurrency_limit,
            )
            .field("narrow_type_check", &self.narrow_type_check)
            .finish_non_exhaustive()
    }
}

/// Wraps a property map so `Debug` shows keys but elides values, since the unfiltered FileIO bag
/// may contain bearer tokens and OAuth secrets.
struct RedactedProperties<'a>(&'a HashMap<String, String>);

impl fmt::Debug for RedactedProperties<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut m = f.debug_map();
        for k in self.0.keys() {
            m.key(k).value(&"<redacted>");
        }
        m.finish()
    }
}

/// Exact name matching: iceberg-rust batches and Spark's attributes carry the table's own names.
fn iceberg_parquet_options() -> SparkParquetOptions {
    let mut options = SparkParquetOptions::new(EvalMode::Legacy, "UTC");
    options.case_sensitive = true;
    options
}

/// Build projection expressions that adapt batches from a file schema to the target schema.
///
/// The returned expressions can be cached and reused across multiple batches
/// that share the same file schema, avoiding repeated expression construction.
///
/// A top-level column absent from `file_schema` is a bug: iceberg-rust emits every one it projects.
fn build_projection_expressions(
    target_schema: &SchemaRef,
    file_schema: &SchemaRef,
    adapter: &Arc<dyn PhysicalExprAdapter>,
) -> DFResult<Vec<Arc<dyn PhysicalExpr>>> {
    target_schema
        .fields()
        .iter()
        .map(|field| {
            if file_schema.fields().find(field.name()).is_none() {
                return Err(DataFusionError::Execution(format!(
                    "Iceberg scan column '{}' is missing from the batch read by iceberg-rust",
                    field.name()
                )));
            }
            let col_expr: Arc<dyn PhysicalExpr> = Arc::new(Column::new_with_schema(
                field.name(),
                target_schema.as_ref(),
            )?);
            adapter.rewrite(col_expr)
        })
        .collect::<DFResult<Vec<_>>>()
}

/// Adapt a batch to match the target schema using pre-built projection expressions.
///
/// The caller provides pre-built `projection_exprs` (from [`build_projection_expressions`])
/// which can be cached and reused across multiple batches with the same file schema.
fn adapt_batch_with_expressions(
    batch: RecordBatch,
    target_schema: &SchemaRef,
    projection_exprs: &[Arc<dyn PhysicalExpr>],
) -> DFResult<RecordBatch> {
    // If schemas match, no adaptation needed
    if Arc::ptr_eq(&batch.schema(), target_schema) {
        return Ok(batch);
    }

    // Zero-column projection (e.g. SELECT count(*)), preserve row count
    if projection_exprs.is_empty() {
        return Ok(RecordBatch::try_new_with_options(
            Arc::clone(target_schema),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
        )?);
    }

    // Evaluate expressions against batch
    let columns: Vec<ArrayRef> = projection_exprs
        .iter()
        .map(|expr| expr.evaluate(&batch)?.into_array(batch.num_rows()))
        .collect::<DFResult<Vec<_>>>()?;

    RecordBatch::try_new(Arc::clone(target_schema), columns).map_err(|e| e.into())
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::sync::Arc;

    use iceberg::encryption::StandardKeyMetadata;
    use iceberg::io::{FileIO, FileIOBuilder};
    use iceberg::scan::{FileScanTask, FileScanTaskDeleteFile};
    use iceberg::spec::{DataContentType, DataFileFormat, Schema};
    use iceberg_storage_opendal::OpenDalStorageFactory;

    use super::IcebergScanExec;
    use crate::parquet::objectstore::url_redaction::tests::assert_no_url_marker;

    fn fs_file_io() -> FileIO {
        FileIOBuilder::new(Arc::new(OpenDalStorageFactory::Fs)).build()
    }

    #[test]
    fn issue_5783_projection_rejects_selected_duplicate_root() {
        use arrow::array::Int64Array;
        use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
        use datafusion_physical_expr_adapter::PhysicalExprAdapterFactory;

        let physical = Arc::new(ArrowSchema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]));
        let factory =
            super::SparkPhysicalExprAdapterFactory::new(super::iceberg_parquet_options(), None);
        for name in ["a", "b"] {
            let target = Arc::new(ArrowSchema::new(vec![Field::new(
                name,
                DataType::Int64,
                false,
            )]));
            let adapter = factory
                .create(Arc::clone(&target), Arc::clone(&physical))
                .unwrap();
            let result = super::build_projection_expressions(&target, &physical, &adapter);
            if name == "a" {
                let error = result
                    .expect_err("selected root must be ambiguous")
                    .to_string();
                assert!(error.contains("duplicate"), "{error}");
            } else {
                let batch = super::RecordBatch::try_new(
                    Arc::clone(&physical),
                    vec![
                        Arc::new(Int64Array::from(vec![1])),
                        Arc::new(Int64Array::from(vec![2])),
                        Arc::new(Int64Array::from(vec![3])),
                    ],
                )
                .unwrap();
                let output =
                    super::adapt_batch_with_expressions(batch, &target, &result.unwrap()).unwrap();
                assert_eq!(output.num_rows(), 1);
                assert_eq!(
                    output
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .value(0),
                    3
                );
            }
        }
    }

    #[test]
    fn projection_distinguishes_case_variant_roots() {
        use arrow::array::Int64Array;
        use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
        use datafusion_physical_expr_adapter::PhysicalExprAdapterFactory;

        let physical = Arc::new(ArrowSchema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("A", DataType::Int64, false),
        ]));
        let batch = super::RecordBatch::try_new(
            Arc::clone(&physical),
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(Int64Array::from(vec![2])),
            ],
        )
        .unwrap();
        let factory =
            super::SparkPhysicalExprAdapterFactory::new(super::iceberg_parquet_options(), None);
        for (names, expected) in [
            (vec!["a", "A"], vec![1, 2]),
            (vec!["A"], vec![2]),
            (vec!["a"], vec![1]),
        ] {
            let target = Arc::new(ArrowSchema::new(
                names
                    .iter()
                    .map(|name| Field::new(*name, DataType::Int64, false))
                    .collect::<Vec<_>>(),
            ));
            let adapter = factory
                .create(Arc::clone(&target), Arc::clone(&physical))
                .unwrap();
            let exprs = super::build_projection_expressions(&target, &physical, &adapter)
                .unwrap_or_else(|e| panic!("{names:?}: {e}"));
            let output =
                super::adapt_batch_with_expressions(batch.clone(), &target, &exprs).unwrap();
            let values: Vec<i64> = output
                .columns()
                .iter()
                .map(|c| c.as_any().downcast_ref::<Int64Array>().unwrap().value(0))
                .collect();
            assert_eq!(values, expected, "{names:?}");
        }
    }

    #[test]
    fn projection_rejects_missing_top_level_column() {
        use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
        use datafusion_physical_expr_adapter::PhysicalExprAdapterFactory;

        let physical = Arc::new(ArrowSchema::new(vec![Field::new(
            "a",
            DataType::Int64,
            true,
        )]));
        let target = Arc::new(ArrowSchema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Int64, true),
        ]));
        let factory =
            super::SparkPhysicalExprAdapterFactory::new(super::iceberg_parquet_options(), None);
        let adapter = factory
            .create(Arc::clone(&target), Arc::clone(&physical))
            .unwrap();
        let error = super::build_projection_expressions(&target, &physical, &adapter)
            .expect_err("a missing top-level column must not read as null")
            .to_string();
        assert!(error.contains("'b' is missing"), "{error}");
    }

    #[tokio::test]
    async fn missing_column_error_names_partition_files_redacted() {
        use arrow::array::Int64Array;
        use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
        use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
        use futures::StreamExt;

        let physical = Arc::new(ArrowSchema::new(vec![Field::new(
            "a",
            DataType::Int64,
            true,
        )]));
        let target = Arc::new(ArrowSchema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Int64, true),
        ]));
        let batch = super::RecordBatch::try_new(
            Arc::clone(&physical),
            vec![Arc::new(Int64Array::from(vec![1]))],
        )
        .unwrap();
        let tasks = vec![
            task_at(
                "s3://alice:SECRET@bucket/data/f1.parquet?X-Amz-Signature=SAS-MARKER",
                vec![],
            ),
            task_at(
                "s3://alice:SECRET@bucket/data/f2.parquet?sig=SAS-MARKER#FRAG-MARKER",
                vec![],
            ),
        ];
        let scan_metrics = iceberg::arrow::ArrowReaderBuilder::new(
            fs_file_io(),
            iceberg::Runtime::try_current().unwrap(),
        )
        .build()
        .read(futures::stream::empty().boxed())
        .unwrap()
        .metrics()
        .clone();
        let metrics = super::IcebergScanMetrics::new(&ExecutionPlanMetricsSet::new());
        let mut wrapper = super::IcebergStreamWrapper {
            inner: futures::stream::iter(vec![Ok::<_, super::DataFusionError>(batch)]),
            schema: target,
            adapter_factory: super::SparkPhysicalExprAdapterFactory::new(
                super::iceberg_parquet_options(),
                None,
            ),
            cached: None,
            baseline_metrics: metrics.baseline,
            scan_metrics,
            bytes_scanned: metrics.bytes_scanned,
            last_reported_bytes: 0,
            partition_files: super::PartitionFiles::new(
                "s3://alice:SECRET@bucket/metadata/v1.metadata.json?sig=SAS-MARKER",
                &tasks,
            ),
        };

        let error = wrapper
            .next()
            .await
            .expect("the wrapper yields the failed batch")
            .expect_err("a missing top-level column must fail")
            .to_string();

        assert!(error.contains("'b' is missing"), "{error}");
        assert!(
            error.ends_with(
                "(the partition reads 2 data files of table \
                 s3://***@bucket/metadata/v1.metadata.json: \
                 s3://***@bucket/data/f1.parquet, s3://***@bucket/data/f2.parquet)"
            ),
            "{error}"
        );
        assert_no_url_marker(&error);
    }

    #[test]
    fn partition_files_lists_at_most_the_cap() {
        let metadata = "s3://bucket/metadata/v1.metadata.json";
        for (files, expected) in [
            (
                vec![1],
                "the partition reads 1 data file of table \
                 s3://bucket/metadata/v1.metadata.json: s3://bucket/data/f1.parquet",
            ),
            (
                (1..=super::MAX_DATA_FILES_IN_ERROR).collect(),
                "the partition reads 3 data files of table \
                 s3://bucket/metadata/v1.metadata.json: s3://bucket/data/f1.parquet, \
                 s3://bucket/data/f2.parquet, s3://bucket/data/f3.parquet",
            ),
            (
                (1..=super::MAX_DATA_FILES_IN_ERROR + 2).collect(),
                "the partition reads 5 data files of table \
                 s3://bucket/metadata/v1.metadata.json: s3://bucket/data/f1.parquet, \
                 s3://bucket/data/f2.parquet, s3://bucket/data/f3.parquet and 2 more",
            ),
            (
                vec![1, 1, 2, 1, 3, 4],
                "the partition reads 4 data files of table \
                 s3://bucket/metadata/v1.metadata.json: s3://bucket/data/f1.parquet, \
                 s3://bucket/data/f2.parquet, s3://bucket/data/f3.parquet and 1 more",
            ),
        ] {
            let tasks: Vec<FileScanTask> = files
                .iter()
                .map(|i| task_at(&format!("s3://bucket/data/f{i}.parquet"), vec![]))
                .collect();
            let shown = super::PartitionFiles::new(metadata, &tasks).to_string();
            assert_eq!(shown, expected);
        }
    }

    fn task_with_deletes(deletes: Vec<FileScanTaskDeleteFile>) -> FileScanTask {
        task_at("data.parquet", deletes)
    }

    fn task_at(data_file_path: &str, deletes: Vec<FileScanTaskDeleteFile>) -> FileScanTask {
        FileScanTask::builder()
            .with_file_size_in_bytes(0)
            .with_start(0)
            .with_length(0)
            .with_data_file_path(data_file_path.to_string())
            .with_data_file_format(DataFileFormat::Parquet)
            .with_schema(Arc::new(Schema::builder().build().unwrap()))
            .with_project_field_ids(vec![])
            .with_deletes(deletes)
            .with_case_sensitive(true)
            .build()
            .unwrap()
    }

    fn delete_file(path: &str) -> FileScanTaskDeleteFile {
        FileScanTaskDeleteFile::builder()
            .with_file_path(path.to_string())
            .with_file_type(DataContentType::PositionDeletes)
            .with_file_format(DataFileFormat::Parquet)
            .with_file_size_in_bytes(0)
            .with_partition_spec_id(0)
            .build()
            .unwrap()
    }

    // The sized copy differs from the original in its size alone. Every optional field is set, so
    // one the copy failed to forward would show up as a difference.
    #[test]
    fn sized_delete_file_keeps_every_other_field() {
        let original = FileScanTaskDeleteFile::builder()
            .with_file_path("s3://bucket/eq-delete.parquet".to_string())
            .with_file_type(DataContentType::EqualityDeletes)
            .with_file_format(DataFileFormat::Parquet)
            .with_file_size_in_bytes(0)
            .with_partition_spec_id(3)
            .with_equality_ids(Some(vec![1, 4]))
            .with_referenced_data_file(Some("s3://bucket/data.parquet".to_string()))
            .with_content_offset(Some(4))
            .with_content_size_in_bytes(Some(40))
            .with_record_count(Some(7))
            .with_key_metadata(Some(Box::from(&b"key"[..])))
            .build()
            .unwrap();

        let sized = IcebergScanExec::sized_delete_file(&original, 1234).unwrap();

        assert_eq!(sized.file_size_in_bytes(), 1234);
        assert_eq!(
            IcebergScanExec::sized_delete_file(&sized, 0).unwrap(),
            original
        );
    }

    // A delete file we cannot stat must fail the scan, not be silently read with a missing/0 size.
    #[tokio::test]
    async fn fill_delete_file_sizes_errors_on_unreadable_delete_file() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("missing-delete.parquet");
        let mut tasks = vec![task_with_deletes(vec![delete_file(
            missing.to_str().unwrap(),
        )])];

        let result = IcebergScanExec::fill_delete_file_sizes(&mut tasks, &fs_file_io(), 4).await;

        assert!(
            result.is_err(),
            "expected an error when a delete file cannot be statted"
        );
        assert_eq!(tasks[0].deletes()[0].file_size_in_bytes(), 0);
    }

    // The real on-disk size is filled in from the FileIO, replacing the 0 placeholder.
    #[tokio::test]
    async fn fill_delete_file_sizes_populates_real_size() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("delete.parquet");
        let bytes = b"these bytes stand in for a delete file";
        let mut f = std::fs::File::create(&path).unwrap();
        f.write_all(bytes).unwrap();
        f.flush().unwrap();

        let mut tasks = vec![task_with_deletes(vec![delete_file(path.to_str().unwrap())])];
        IcebergScanExec::fill_delete_file_sizes(&mut tasks, &fs_file_io(), 4)
            .await
            .unwrap();

        assert_eq!(
            tasks[0].deletes()[0].file_size_in_bytes(),
            bytes.len() as u64
        );
    }

    // A present-but-undersized delete file (0-byte object, truncated write, or a HEAD with no
    // Content-Length that opendal reports as size 0) must fail loudly rather than passing a
    // sub-footer size into the Parquet reader.
    #[tokio::test]
    async fn fill_delete_file_sizes_errors_on_subfooter_delete_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("empty-delete.parquet");
        std::fs::File::create(&path).unwrap(); // 0 bytes on disk

        let mut tasks = vec![task_with_deletes(vec![delete_file(path.to_str().unwrap())])];
        let result = IcebergScanExec::fill_delete_file_sizes(&mut tasks, &fs_file_io(), 4).await;

        assert!(
            result.is_err(),
            "expected an error when a delete file is below the Parquet footer minimum"
        );
        assert_eq!(tasks[0].deletes()[0].file_size_in_bytes(), 0);
    }

    #[tokio::test]
    async fn fill_delete_file_sizes_subfooter_error_does_not_echo_a_signed_query() {
        let dir = tempfile::tempdir().unwrap();
        let empty = dir.path().join("empty-delete.parquet?sig=SAS-MARKER");
        std::fs::File::create(&empty).unwrap();
        let mut tasks = vec![task_with_deletes(vec![delete_file(
            empty.to_str().unwrap(),
        )])];

        let err = IcebergScanExec::fill_delete_file_sizes(&mut tasks, &fs_file_io(), 4)
            .await
            .expect_err("an empty delete file must fail the scan")
            .to_string();

        assert_no_url_marker(&err);
        assert!(
            err.contains("Delete file '<unparseable>' statted to 0 bytes"),
            "{err}"
        );
    }

    // The source error, kept for its cause, comes from the storage and is not checked here.
    #[tokio::test]
    async fn fill_delete_file_sizes_stat_error_does_not_echo_a_signed_query() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("missing-delete.parquet?sig=SAS-MARKER");
        let mut tasks = vec![task_with_deletes(vec![delete_file(
            missing.to_str().unwrap(),
        )])];

        let err = IcebergScanExec::fill_delete_file_sizes(&mut tasks, &fs_file_io(), 4)
            .await
            .expect_err("a missing delete file must fail the scan");

        assert_no_url_marker(err.message());
        assert_eq!(err.message(), "Failed to stat delete file '<unparseable>'");
    }

    #[test]
    fn plan_display_does_not_echo_credentials() {
        let exec = IcebergScanExec::new(
            "s3://alice:SECRET@bucket/t/metadata/v1.json?sig=SAS-MARKER#FRAG-MARKER".to_string(),
            Arc::new(arrow::datatypes::Schema::empty()),
            std::collections::HashMap::new(),
            String::new(),
            vec![],
            4,
            false,
        )
        .unwrap();

        let shown = datafusion::physical_plan::displayable(&exec)
            .one_line()
            .to_string();
        let debug = format!("{exec:?}");

        for (text, expected) in [
            (
                shown,
                "IcebergScanExec: metadata_location=s3://***@bucket/t/metadata/v1.json,",
            ),
            (
                debug,
                "metadata_location: \"s3://***@bucket/t/metadata/v1.json\"",
            ),
        ] {
            assert_no_url_marker(&text);
            assert!(text.contains(expected), "expected '{expected}' in: {text}");
        }
    }

    // No deletes means no stats and no error.
    #[tokio::test]
    async fn fill_delete_file_sizes_noop_without_deletes() {
        let mut tasks = vec![task_with_deletes(vec![])];
        IcebergScanExec::fill_delete_file_sizes(&mut tasks, &fs_file_io(), 4)
            .await
            .unwrap();
    }

    fn from_hex(s: &str) -> Vec<u8> {
        assert!(s.len().is_multiple_of(2), "odd-length hex string");
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).expect("invalid hex"))
            .collect()
    }

    // iceberg-rust encodes and decodes its own StandardKeyMetadata identically. Confirms the API
    // is present after the rev bump and the [version byte][Avro datum] format round-trips.
    #[test]
    fn standard_key_metadata_roundtrips() {
        let key: Vec<u8> = (0u8..16).collect();
        let aad: &[u8] = b"comet-aad-prefix";
        let km = StandardKeyMetadata::try_new(&key)
            .unwrap()
            .with_aad_prefix(aad);

        let encoded = km.encode().unwrap();
        assert_eq!(encoded[0], 0x01, "expected StandardKeyMetadata V1 marker");

        let decoded = StandardKeyMetadata::decode(&encoded).unwrap();
        assert_eq!(decoded.encryption_key().as_bytes(), key.as_slice());
        assert_eq!(decoded.aad_prefix(), Some(aad));
    }

    // Cross-language gate for the encrypted-read passthrough plan: iceberg-rust must decode the
    // exact StandardKeyMetadata bytes that Iceberg-Java writes into a data file's key_metadata,
    // because Comet forwards those bytes verbatim (no re-encoding, no KMS) into
    // FileScanTask::key_metadata. This fixture is a real Iceberg-Java blob produced by
    // StandardEncryptionManager. To regenerate (e.g. after a wire-format change), print the bytes
    // from CometIcebergEncryptionSuite's plaintext-DEK test and paste them here.
    const JAVA_KEY_METADATA_HEX: &str =
        "012084f49fba77f8ff1da0c115d1e46563cc0220f1d31d62b68808b469eb99fe9c57096000";
    const JAVA_DEK_HEX: &str = "84f49fba77f8ff1da0c115d1e46563cc";

    #[test]
    fn decodes_java_produced_key_metadata() {
        let blob = from_hex(JAVA_KEY_METADATA_HEX);
        let expected_dek = from_hex(JAVA_DEK_HEX);

        let decoded = StandardKeyMetadata::decode(&blob)
            .expect("iceberg-rust failed to decode a Java-produced StandardKeyMetadata blob");
        assert_eq!(
            decoded.encryption_key().as_bytes(),
            expected_dek.as_slice(),
            "DEK recovered by Rust differs from the Java plaintext DEK"
        );
        // The Java blob carries a 16-byte AAD prefix; confirm the optional-field union decodes too.
        assert_eq!(
            decoded.aad_prefix().map(|a| a.len()),
            Some(16),
            "expected a 16-byte AAD prefix from the Java blob"
        );
    }
}
