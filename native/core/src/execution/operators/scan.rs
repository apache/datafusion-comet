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

use crate::{errors::CometError, execution::planner::TEST_EXEC_CONTEXT_ID};
use arrow::array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow::compute::{cast_with_options, CastOptions};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::ffi_stream::ArrowArrayStreamReader;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{arrow_datafusion_err, DataFusionError, Result as DataFusionResult};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet, Time,
};
use datafusion::{
    execution::TaskContext,
    physical_expr::*,
    physical_plan::{ExecutionPlan, *},
};
use datafusion_comet_common::{decode_string_arrays, describe_timestamp_label_mismatch};
use futures::{task::AtomicWaker, Stream};
use itertools::Itertools;
use std::{
    pin::Pin,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    task::{Context, Poll},
};

/// `ScanExec` reads batches of data from Spark over the Arrow C Stream Interface. The
/// `input_source` is moved out of the JVM-exported `ArrowArrayStream` at plan-construction time;
/// dropping the reader (when this exec drops) fires the stream's release callback, which closes
/// the JVM-side `ArrowReader` and its `VectorSchemaRoot`.
#[derive(Debug, Clone)]
pub struct ScanExec {
    /// JVM execution-context id used to look up the `JNIEnv` for callbacks.
    pub exec_context_id: i64,
    /// The C Stream Interface reader. `None` only in unit tests that seed input via
    /// `set_input_batch`.
    pub input_source: Option<Arc<Mutex<ArrowArrayStreamReader>>>,
    pub input_source_description: String,
    pub data_types: Vec<DataType>,
    pub schema: SchemaRef,
    /// Fail on an input timestamp whose timezone label differs from `data_types` instead of
    /// casting it. Test-only; see `spark.comet.testing.strictTimestampLabels.enabled`.
    pub strict_timestamp_labels: bool,
    /// Used in unit tests to mock the input batch; otherwise written by `pull_next` on each
    /// poll.
    pub batch: Arc<Mutex<Option<InputBatch>>>,
    /// Woken when `batch` is refilled, so a poll that found it empty is repeated.
    waker: Arc<AtomicWaker>,
    /// Set by a poll that found `batch` empty and cleared by the pull that refills it, so only
    /// an input the plan is waiting on is read from the JVM.
    wants_input: Arc<AtomicBool>,
    cache: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
    baseline_metrics: BaselineMetrics,
}

impl ScanExec {
    pub fn new(
        exec_context_id: i64,
        input_source: Option<Arc<Mutex<ArrowArrayStreamReader>>>,
        input_source_description: &str,
        data_types: Vec<DataType>,
    ) -> Result<Self, CometError> {
        let metrics_set = ExecutionPlanMetricsSet::default();
        let baseline_metrics = BaselineMetrics::new(&metrics_set, 0);

        // The schema never carries a dictionary type, so `build_record_batch` unpacks any
        // dictionary column when it casts the input to this schema.
        let schema = schema_from_data_types(&data_types);

        let cache = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            // The partitioning is not important because we are not using DataFusion's
            // query planner or optimizer
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));

        Ok(Self {
            exec_context_id,
            input_source,
            input_source_description: input_source_description.to_string(),
            data_types,
            batch: Arc::new(Mutex::new(None)),
            waker: Arc::new(AtomicWaker::new()),
            wants_input: Arc::new(AtomicBool::new(false)),
            cache,
            metrics: metrics_set,
            baseline_metrics,
            schema,
            strict_timestamp_labels: false,
        })
    }

    pub fn with_strict_timestamp_labels(mut self, strict: bool) -> Self {
        self.strict_timestamp_labels = strict;
        self
    }

    /// Unpack all dictionary types because some DataFusion operators
    /// and expressions do not support dictionary types
    fn unpack_dictionary_type(dt: &DataType) -> DataType {
        if let DataType::Dictionary(_, vt) = dt {
            // return the underlying data type
            return vt.as_ref().clone();
        }
        dt.clone()
    }

    /// Feeds input batch into this `Scan`. Only used in unit test.
    pub fn set_input_batch(&mut self, input: InputBatch) {
        *self.batch.try_lock().unwrap() = Some(input);
        self.waker.wake();
    }

    /// Whether a poll of this scan's stream found no batch since the last pull: the plan is
    /// waiting on this input.
    pub fn wants_input(&self) -> bool {
        self.wants_input.load(Ordering::Acquire)
    }

    /// Pulls the next input batch from the upstream `ArrowArrayStreamReader` unless one is
    /// already buffered, then wakes the stream waiting for it.
    pub fn get_next_batch(&mut self) -> Result<(), CometError> {
        self.wants_input.store(false, Ordering::Release);
        if self.input_source.is_none() {
            // This is a unit test. Input batches are seeded via `set_input_batch`.
            return Ok(());
        }

        let mut current_batch = self.batch.try_lock().unwrap();
        if current_batch.is_some() {
            return Ok(());
        }

        let mut timer = self.baseline_metrics.elapsed_compute().timer();
        let next_batch =
            ScanExec::pull_next(self.exec_context_id, self.input_source.as_ref().unwrap())?;
        *current_batch = Some(next_batch);
        timer.stop();
        drop(current_batch);
        self.waker.wake();

        Ok(())
    }

    /// Pull the next `RecordBatch` from the stream and convert it to an `InputBatch`.
    fn pull_next(
        exec_context_id: i64,
        reader: &Arc<Mutex<ArrowArrayStreamReader>>,
    ) -> Result<InputBatch, CometError> {
        if exec_context_id == TEST_EXEC_CONTEXT_ID {
            // Unit test path; input batches are seeded directly.
            return Ok(InputBatch::EOF);
        }

        // The `Mutex` is for interior mutability (`next` needs `&mut`, but the exec holds the
        // reader behind an `Arc`); access is already serialized by the `self.batch` lock held in
        // `get_next_batch`, so a contended `try_lock` here would signal a caller bug, not races.
        let mut reader = reader
            .try_lock()
            .map_err(|_| CometError::Internal("ArrowArrayStreamReader contended".to_string()))?;

        let next = reader.next();
        match next {
            None => Ok(InputBatch::EOF),
            Some(Err(e)) => Err(CometError::from(e)),
            Some(Ok(record_batch)) => {
                let num_rows = record_batch.num_rows();
                let columns = record_batch.columns();
                let mut inputs: Vec<ArrayRef> = Vec::with_capacity(columns.len());
                for col in columns {
                    inputs.push(import_column(col)?);
                }
                Ok(InputBatch::new(inputs, Some(num_rows)))
            }
        }
    }
}

/// Prepare one FFI-imported column for native execution by decoding any invalid UTF-8 to the
/// Spark-rendered form, since arrow's `from_ffi` imports string buffers unchecked. Otherwise the
/// column keeps the imported buffers without a copy: the stream transfers ownership by reference
/// count, and the JVM decodes dictionaries before export.
fn import_column(col: &ArrayRef) -> Result<ArrayRef, CometError> {
    Ok(decode_string_arrays(col)?)
}

/// The schema of an input leaf whose columns have `data_types`, without dictionary types.
pub(crate) fn schema_from_data_types(data_types: &[DataType]) -> SchemaRef {
    let fields = data_types
        .iter()
        .enumerate()
        .map(|(idx, dt)| {
            let datatype = ScanExec::unpack_dictionary_type(dt);
            // We don't use the field name. Put a placeholder.
            Field::new(format!("col_{idx}"), datatype, true)
        })
        .collect::<Vec<Field>>();

    Arc::new(Schema::new(fields))
}

impl ExecutionPlan for ScanExec {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DataFusionResult<TreeNodeRecursion>,
    ) -> DataFusionResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        _: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        _: Arc<TaskContext>,
    ) -> datafusion::common::Result<SendableRecordBatchStream> {
        Ok(Box::pin(ScanStream::new(
            self.clone(),
            self.schema(),
            partition,
            self.baseline_metrics.clone(),
        )))
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn name(&self) -> &str {
        "ScanExec"
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

impl DisplayAs for ScanExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(f, "ScanExec: source=[{}], ", self.input_source_description)?;
                let fields: Vec<String> = self
                    .data_types
                    .iter()
                    .enumerate()
                    .map(|(idx, dt)| format!("col_{idx:}: {dt:}"))
                    .collect();
                write!(f, "schema=[{}]", fields.join(", "))?;
            }
            DisplayFormatType::TreeRender => unimplemented!(),
        }
        Ok(())
    }
}

/// A async-stream feeds input batch from `Scan` into DataFusion physical plan.
struct ScanStream<'a> {
    /// The `Scan` node producing input batches
    scan: ScanExec,
    /// Schema representing the data
    schema: SchemaRef,
    /// Metrics
    baseline_metrics: BaselineMetrics,
    /// Cast options
    cast_options: CastOptions<'a>,
    /// elapsed time for casting columns to different data types during scan
    cast_time: Time,
}

impl ScanStream<'_> {
    pub fn new(
        scan: ScanExec,
        schema: SchemaRef,
        partition: usize,
        baseline_metrics: BaselineMetrics,
    ) -> Self {
        let cast_time = MetricBuilder::new(&scan.metrics).subset_time("cast_time", partition);
        Self {
            scan,
            schema,
            baseline_metrics,
            cast_options: CastOptions::default(),
            cast_time,
        }
    }

    fn build_record_batch(
        &self,
        columns: &[ArrayRef],
        num_rows: usize,
    ) -> DataFusionResult<RecordBatch, DataFusionError> {
        let schema_fields = self.schema.fields();
        assert_eq!(columns.len(), schema_fields.len());

        // Cast dictionary-encoded primitive arrays to regular arrays and cast
        // Utf8/LargeUtf8/Binary arrays to dictionary-encoded if the schema is
        // defined as dictionary-encoded and the data in this batch is not
        // dictionary-encoded (could also be the other way around)
        let new_columns: Vec<ArrayRef> = columns
            .iter()
            .zip(schema_fields.iter())
            .enumerate()
            .map(|(idx, (column, f))| {
                if column.data_type() != f.data_type() {
                    self.check_timestamp_labels(idx, f, column)?;
                    let mut timer = self.cast_time.timer();
                    let cast_array = cast_with_options(column, f.data_type(), &self.cast_options);
                    timer.stop();
                    cast_array.map_err(DataFusionError::from)
                } else {
                    Ok(Arc::clone(column))
                }
            })
            .collect::<DataFusionResult<Vec<_>>>()?;
        let options = RecordBatchOptions::new().with_row_count(Some(num_rows));
        RecordBatch::try_new_with_options(Arc::clone(&self.schema), new_columns, &options)
            .map_err(|e| arrow_datafusion_err!(e))
    }

    /// In strict test runs, rejects an input column whose timestamps are labelled with a
    /// different timezone than the declared type, rather than letting the cast hide it.
    fn check_timestamp_labels(
        &self,
        idx: usize,
        field: &Field,
        column: &ArrayRef,
    ) -> DataFusionResult<()> {
        if !self.scan.strict_timestamp_labels {
            return Ok(());
        }
        match describe_timestamp_label_mismatch(field.name(), field.data_type(), column.data_type())
        {
            Some(detail) => Err(DataFusionError::Execution(format!(
                "ScanExec [{}] col[{idx}] labels a timestamp differently from the type Spark \
                 declared, at {detail}",
                self.scan.input_source_description
            ))),
            None => Ok(()),
        }
    }
}

impl Stream for ScanStream<'_> {
    type Item = DataFusionResult<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut timer = self.baseline_metrics.elapsed_compute().timer();
        let mut scan_batch = self.scan.batch.try_lock().unwrap();

        let result = match &*scan_batch {
            None => {
                self.scan.waker.register(cx.waker());
                self.scan.wants_input.store(true, Ordering::Release);
                Poll::Pending
            }
            // EOF stays buffered: a re-poll ends the stream again and `get_next_batch` has
            // nothing to pull.
            Some(InputBatch::EOF) => Poll::Ready(None),
            Some(InputBatch::Batch(columns, num_rows)) => {
                self.baseline_metrics.record_output(*num_rows);
                let maybe_batch = self.build_record_batch(columns, *num_rows);
                Poll::Ready(Some(maybe_batch))
            }
        };
        if matches!(result, Poll::Ready(Some(_))) {
            *scan_batch = None;
        }

        timer.stop();

        result
    }
}

impl RecordBatchStream for ScanStream<'_> {
    /// Get the schema
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

#[derive(Clone, Debug)]
pub enum InputBatch {
    /// The end of input batches.
    EOF,

    /// A normal batch with columns and a number of rows.
    /// It is possible to have a zero-column batch with a non-zero number of rows,
    /// i.e. reading empty schema from scan.
    Batch(Vec<ArrayRef>, usize),
}

impl InputBatch {
    /// Constructs an ` InputBatch ` from columns and an optional number of rows.
    /// If `num_rows` is none, this function will calculate it from given
    /// columns.
    pub fn new(columns: Vec<ArrayRef>, num_rows: Option<usize>) -> Self {
        let num_rows = num_rows.unwrap_or_else(|| {
            let lengths = columns.iter().map(|a| a.len()).unique().collect::<Vec<_>>();
            assert!(lengths.len() <= 1, "Columns have different lengths.");

            if lengths.is_empty() {
                // All are scalar values
                1
            } else {
                lengths[0]
            }
        });

        InputBatch::Batch(columns, num_rows)
    }
}

#[cfg(test)]
mod import_tests {
    use super::*;
    use arrow::array::{make_array, Array, ArrayData, ArrayRef, Decimal128Array, StringArray};
    use arrow::buffer::Buffer;
    use arrow::datatypes::DataType;
    use arrow::ffi::{FFI_ArrowArray, FFI_ArrowSchema};
    use arrow::ffi_stream::FFI_ArrowArrayStream;
    use std::ffi::{c_int, c_void};

    /// Private data of the stream built by [`one_batch_stream`].
    struct OneBatch {
        schema: SchemaRef,
        batch: Option<ArrayData>,
    }

    unsafe extern "C" fn one_batch_get_schema(
        stream: *mut FFI_ArrowArrayStream,
        out: *mut FFI_ArrowSchema,
    ) -> c_int {
        let private = unsafe { &*((*stream).private_data as *const OneBatch) };
        match FFI_ArrowSchema::try_from(private.schema.as_ref()) {
            Ok(schema) => {
                unsafe { std::ptr::write(out, schema) };
                0
            }
            Err(_) => 22, // EINVAL
        }
    }

    unsafe extern "C" fn one_batch_get_next(
        stream: *mut FFI_ArrowArrayStream,
        out: *mut FFI_ArrowArray,
    ) -> c_int {
        let private = unsafe { &mut *((*stream).private_data as *mut OneBatch) };
        // A released (empty) array marks the end of the stream.
        let array = match private.batch.take() {
            Some(batch) => FFI_ArrowArray::new(&batch),
            None => FFI_ArrowArray::empty(),
        };
        unsafe { std::ptr::write(out, array) };
        0
    }

    unsafe extern "C" fn one_batch_release(stream: *mut FFI_ArrowArrayStream) {
        let stream = unsafe { &mut *stream };
        drop(unsafe { Box::from_raw(stream.private_data as *mut OneBatch) });
        stream.release = None;
    }

    /// A C stream that yields `batch` once, with its buffers exactly as given. It stands in for a
    /// JVM producer: arrow-rs's own `FFI_ArrowArrayStream::new` exports from typed arrays, and a
    /// typed array cannot hold an under-aligned buffer.
    fn one_batch_stream(schema: SchemaRef, batch: ArrayData) -> FFI_ArrowArrayStream {
        let private = Box::new(OneBatch {
            schema,
            batch: Some(batch),
        });
        FFI_ArrowArrayStream {
            get_schema: Some(one_batch_get_schema),
            get_next: Some(one_batch_get_next),
            get_last_error: None,
            release: Some(one_batch_release),
            private_data: Box::into_raw(private) as *mut c_void,
        }
    }

    /// Comet counterpart to arrow-rs#10030's `test_decimal128_under_aligned_round_trip`, run
    /// through the stock `ArrowArrayStreamReader` that `ScanExec` reads from. A JVM producer
    /// (arrow-java's `NettyAllocationManager`) only guarantees the C Data Interface's recommended
    /// 8-byte alignment, so it can hand us a `Decimal128` buffer that is not 16-byte aligned.
    /// Since arrow 59, `from_ffi_and_data_type` realigns such buffers on import. Arrow 58 passed
    /// them through untouched, so building the typed `Decimal128Array` panicked in
    /// `ScalarBuffer::<i128>::from` (apache/arrow-rs#10028). This test guards against an arrow
    /// downgrade bringing that back.
    #[test]
    fn realigns_under_aligned_decimal128() {
        let decimal_type = DataType::Decimal128(10, 2);

        // Slice an aligned [0, 1, 2] i128 buffer 8 bytes in to land on an 8-aligned-not-16-aligned
        // address. The little-endian byte shift makes the two visible elements `1 << 64`, `2 << 64`.
        let under_aligned = Buffer::from_vec(vec![0_i128, 1_i128, 2_i128]).slice(8);
        assert_eq!(under_aligned.as_ptr().align_offset(8), 0);
        assert_ne!(under_aligned.as_ptr().align_offset(16), 0);

        // SAFETY: buffer holds room for 2 i128 values; under-alignment is the condition under test.
        // `build_unchecked` avoids the validation read that would itself panic on the misaligned i128s.
        let decimal = unsafe {
            ArrayData::builder(decimal_type.clone())
                .len(2)
                .add_buffer(under_aligned)
                .build_unchecked()
        };

        let schema: SchemaRef = Arc::new(Schema::new(vec![Field::new(
            "d",
            decimal_type.clone(),
            false,
        )]));
        let struct_data = unsafe {
            ArrayData::builder(DataType::Struct(schema.fields().clone()))
                .len(2)
                .add_child_data(decimal)
                .build_unchecked()
        };

        let stream = one_batch_stream(Arc::clone(&schema), struct_data);
        let mut reader = ArrowArrayStreamReader::try_new(stream).unwrap();
        let batch = reader.next().unwrap().unwrap();
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        assert_eq!(col.len(), 2);
        assert_eq!(col.value(0), 1_i128 << 64);
        assert_eq!(col.value(1), 2_i128 << 64);
        assert!(reader.next().is_none());
    }

    #[test]
    fn import_decodes_invalid_utf8_column() {
        // An FFI-imported Utf8 column with invalid bytes [0xFF] -> must be decoded, not passed
        // through, so downstream `value()` is sound.
        let data = unsafe {
            ArrayData::builder(DataType::Utf8)
                .len(1)
                .add_buffer(Buffer::from_slice_ref([0i32, 1]))
                .add_buffer(Buffer::from(vec![0xFFu8]))
                .build_unchecked()
        };
        let col: ArrayRef = make_array(data);
        let out = import_column(&col).unwrap();
        let s = out.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(s.value(0), "\u{FFFD}");
    }

    /// The cast repairs an input timestamp labelled with another zone, which is what hides the
    /// drift; a strict test run rejects it instead.
    #[test]
    fn strict_scan_rejects_relabelled_timestamps() {
        use arrow::array::TimestampMicrosecondArray;
        use arrow::datatypes::TimeUnit;
        use futures::StreamExt;

        let declared = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        let scan_one_batch = |strict: bool| {
            let mut scan =
                ScanExec::new(TEST_EXEC_CONTEXT_ID, None, "test", vec![declared.clone()])
                    .unwrap()
                    .with_strict_timestamp_labels(strict);
            let mut stream = scan.execute(0, Arc::new(TaskContext::default())).unwrap();
            let column: ArrayRef =
                Arc::new(TimestampMicrosecondArray::from(vec![1_i64, 2]).with_timezone("Etc/UTC"));
            scan.set_input_batch(InputBatch::new(vec![column], Some(2)));
            futures::executor::block_on(stream.next()).unwrap()
        };

        let batch = scan_one_batch(false).unwrap();
        assert_eq!(batch.column(0).data_type(), &declared);

        let err = scan_one_batch(true).unwrap_err().to_string();
        assert!(err.contains("ScanExec [test] col[0]"), "{err}");
        assert!(err.contains(r#"found Timestamp(µs, "Etc/UTC")"#), "{err}");
    }
}
