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

//! Preserve per-file reader settings and error context through Parquet planning and decoding.
//!
//! The schema adapter receives no file identity. Capture it when planning a file and retain it
//! through that file's pending planners and streams, and name the file in the per-file errors
//! they raise: read failures, schema conversions, missing or duplicate field ids and timestamp
//! overflow.
//! Delegate source operations to preserve Parquet's projection, filter, and sort pushdown.

use super::eager_page_index_reader_factory::ReplanFooter;
use crate::errors::with_scan_file_path;
use arrow::array::RecordBatch;
use datafusion::common::{
    config::ConfigOptions, tree_node::TreeNodeRecursion, DataFusionError, Result,
};
use datafusion::datasource::physical_plan::parquet::{
    ParquetAccessPlan, RowGroupAccess, RowGroupAccessPlanFilter,
};
use datafusion::datasource::physical_plan::{FileScanConfig, FileSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_expr::{
    projection::ProjectionExprs, EquivalenceProperties, LexOrdering, PhysicalExpr, PhysicalSortExpr,
};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::{
    filter_pushdown::FilterPushdownPropagation,
    metrics::{Count, ExecutionPlanMetricsSet, MetricBuilder},
    DisplayFormatType, SortOrderPushdownResult,
};
use datafusion_datasource::{
    file_stream::FileOpener,
    morsel::{Morsel, MorselPlan, MorselPlanner, Morselizer},
    PartitionedFile, TableSchema,
};
use futures::{stream, stream::BoxStream, StreamExt, TryStreamExt};
use object_store::ObjectStore;
use parquet::file::metadata::RowGroupMetaData;
use std::{fmt, sync::Arc};

/// The Spark file path to report in a timestamp overflow error.
#[derive(Debug, Clone)]
pub(crate) struct SparkFilePath(pub Arc<str>);

pub(crate) const REPLANNED_FILE_RANGES: &str = "replanned_file_ranges";

/// Spark's read boundary, attached to every file of a scan that might need it.
#[derive(Debug, Clone, Copy)]
pub(crate) struct SparkReaderBatchSize {
    pub spark: usize,
    pub comet: usize,
}

impl SparkReaderBatchSize {
    pub(crate) fn for_scan(config: &FileScanConfig) -> Option<Self> {
        config
            .file_groups
            .iter()
            .find_map(|group| group.files().first())?
            .extensions
            .get::<Self>()
            .copied()
    }

    fn decoder_size(self) -> usize {
        // Sub-batches must stay inside both Spark's error boundary and Comet's
        // original window, whose distinct values fit the Arrow dictionary key.
        num::integer::gcd(self.spark, self.comet)
    }
}

pub(crate) fn streams_checked_nested_timestamps(plan: &dyn ExecutionPlan) -> bool {
    if let Some(scan) = plan.downcast_ref::<DataSourceExec>() {
        return scan
            .downcast_to_file_source::<ParquetErrorContext>()
            .is_some_and(|(config, _)| SparkReaderBatchSize::for_scan(config).is_some());
    }
    // Some streaming operators (including Expand) advertise Final, which a projection
    // can inherit. Only a typed overflow from an aligned reader is ever deferred.
    plan.children()
        .iter()
        .any(|child| streams_checked_nested_timestamps(child.as_ref()))
}

/// Delegate scan planning and pushdown to ParquetSource, wrapping only its per-file work.
pub(crate) struct ParquetErrorContext(Arc<dyn FileSource>);

impl ParquetErrorContext {
    pub(crate) fn wrap(source: Arc<dyn FileSource>) -> Arc<dyn FileSource> {
        Arc::new(Self(source))
    }

    /// The wrapped source, for a caller that rebuilds it and then wraps the result again.
    pub(crate) fn inner(&self) -> &Arc<dyn FileSource> {
        &self.0
    }
}

impl FileSource for ParquetErrorContext {
    fn create_file_opener(
        &self,
        store: Arc<dyn ObjectStore>,
        config: &FileScanConfig,
        partition: usize,
    ) -> Result<Arc<dyn FileOpener>> {
        self.0.create_file_opener(store, config, partition)
    }

    fn create_morselizer(
        &self,
        store: Arc<dyn ObjectStore>,
        config: &FileScanConfig,
        partition: usize,
    ) -> Result<Box<dyn Morselizer>> {
        // The reader batch size is a scan-wide setting. DataFusion fixes it
        // here, before the footer reveals the timestamp units and bounds.
        let spark_morselizer = SparkReaderBatchSize::for_scan(config)
            .filter(|size| size.comet != size.spark)
            .map(|size| {
                self.0
                    .with_batch_size(size.decoder_size())
                    .create_morselizer(Arc::clone(&store), config, partition)
                    .map(|reader| {
                        let replans = MetricBuilder::new(self.metrics())
                            .counter(REPLANNED_FILE_RANGES, partition);
                        (Arc::from(reader), size, replans)
                    })
            })
            .transpose()?;
        Ok(Box::new(FileContextMorselizer {
            inner: self.0.create_morselizer(store, config, partition)?,
            spark_morselizer,
        }))
    }

    fn table_schema(&self) -> &TableSchema {
        self.0.table_schema()
    }

    fn with_batch_size(&self, batch_size: usize) -> Arc<dyn FileSource> {
        Self::wrap(self.0.with_batch_size(batch_size))
    }

    fn filter(&self) -> Option<Arc<dyn PhysicalExpr>> {
        self.0.filter()
    }

    fn projection(&self) -> Option<&ProjectionExprs> {
        self.0.projection()
    }

    fn metrics(&self) -> &ExecutionPlanMetricsSet {
        self.0.metrics()
    }

    fn file_type(&self) -> &str {
        self.0.file_type()
    }

    fn fmt_extra(&self, t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        self.0.fmt_extra(t, f)
    }

    fn supports_repartitioning(&self) -> bool {
        self.0.supports_repartitioning()
    }

    fn repartitioned(
        &self,
        target_partitions: usize,
        min_size: usize,
        ordering: Option<LexOrdering>,
        config: &FileScanConfig,
    ) -> Result<Option<FileScanConfig>> {
        self.0
            .repartitioned(target_partitions, min_size, ordering, config)
    }

    fn try_pushdown_filters(
        &self,
        filters: Vec<Arc<dyn PhysicalExpr>>,
        config: &ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn FileSource>>> {
        let mut result = self.0.try_pushdown_filters(filters, config)?;
        result.updated_node = result.updated_node.map(Self::wrap);
        Ok(result)
    }

    fn try_pushdown_sort(
        &self,
        order: &[PhysicalSortExpr],
        properties: &EquivalenceProperties,
    ) -> Result<SortOrderPushdownResult<Arc<dyn FileSource>>> {
        Ok(self.0.try_pushdown_sort(order, properties)?.map(Self::wrap))
    }

    fn reorder_files(&self, files: Vec<PartitionedFile>) -> Vec<PartitionedFile> {
        self.0.reorder_files(files)
    }

    fn try_pushdown_projection(
        &self,
        projection: &ProjectionExprs,
    ) -> Result<Option<Arc<dyn FileSource>>> {
        Ok(self.0.try_pushdown_projection(projection)?.map(Self::wrap))
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        self.0.apply_expressions(f)
    }
}

#[derive(Debug)]
struct FileContextMorselizer {
    inner: Box<dyn Morselizer>,
    spark_morselizer: Option<(Arc<dyn Morselizer>, SparkReaderBatchSize, Count)>,
}

#[derive(Debug)]
struct SparkBatchReplan {
    morselizer: Arc<dyn Morselizer>,
    file: PartitionedFile,
    footer: Arc<ReplanFooter>,
    size: SparkReaderBatchSize,
    replans: Count,
}

#[derive(Debug)]
struct SparkWindows {
    size: usize,
    row_groups: Vec<usize>,
}

impl SparkWindows {
    fn for_file(
        size: SparkReaderBatchSize,
        file: &PartitionedFile,
        groups: &[RowGroupMetaData],
    ) -> Option<Arc<Self>> {
        if size.decoder_size() == size.spark {
            return None;
        }
        let mut filter = RowGroupAccessPlanFilter::new(ParquetAccessPlan::new_all(groups.len()));
        if let Some(range) = &file.range {
            filter.prune_by_range(groups, range);
        }
        let access = file.extensions.get::<ParquetAccessPlan>();
        let row_groups = filter
            .row_group_indexes()
            .map(|i| match access.and_then(|plan| plan.inner().get(i)) {
                Some(RowGroupAccess::Skip) => 0,
                Some(RowGroupAccess::Selection(selection)) => selection.row_count(),
                _ => groups[i].num_rows() as usize,
            })
            .collect();
        Some(Arc::new(Self {
            size: size.spark,
            row_groups,
        }))
    }

    fn buffer(
        &self,
        input: BoxStream<'static, Result<RecordBatch>>,
    ) -> BoxStream<'static, Result<RecordBatch>> {
        // The unfiltered reader starts a fresh batch in each row group. Validate
        // the whole Spark window before exposing its first sub-batch to LIMIT.
        let size = self.size;
        let windows = self.row_groups.clone().into_iter().flat_map(move |rows| {
            (0..rows)
                .step_by(size)
                .map(move |start| size.min(rows - start))
        });
        stream::try_unfold(
            (input.fuse(), windows),
            |(mut input, mut windows)| async move {
                let mut batches = Vec::new();
                let mut remaining = windows.next().unwrap_or(1);
                while remaining > 0 {
                    let Some(batch) = input.try_next().await? else {
                        break;
                    };
                    remaining = remaining.saturating_sub(batch.num_rows());
                    batches.push(Ok::<_, DataFusionError>(batch));
                }
                Ok::<_, DataFusionError>(
                    (!batches.is_empty()).then_some((stream::iter(batches), (input, windows))),
                )
            },
        )
        .try_flatten()
        .boxed()
    }
}

impl Morselizer for FileContextMorselizer {
    fn plan_file(&self, mut file: PartitionedFile) -> Result<Box<dyn MorselPlanner>> {
        let path = file
            .extensions
            .get::<SparkFilePath>()
            .map(|path| Arc::clone(&path.0))
            .unwrap_or_else(|| Arc::from(file.object_meta.location.as_ref()));
        let replan = self
            .spark_morselizer
            .as_ref()
            .map(|(morselizer, size, replans)| {
                let footer = Arc::new(ReplanFooter::default());
                file.extensions.insert_arc(Arc::clone(&footer));
                Arc::new(SparkBatchReplan {
                    morselizer: Arc::clone(morselizer),
                    file: file.clone(),
                    footer,
                    size: *size,
                    replans: replans.clone(),
                })
            });
        Ok(Box::new(FilePlanner {
            inner: self
                .inner
                .plan_file(file)
                .map_err(|error| with_scan_file_path(error, &path))?,
            path,
            replan,
            windows: None,
        }))
    }
}

#[derive(Debug)]
struct FilePlanner {
    inner: Box<dyn MorselPlanner>,
    path: Arc<str>,
    replan: Option<Arc<SparkBatchReplan>>,
    windows: Option<Arc<SparkWindows>>,
}

impl MorselPlanner for FilePlanner {
    fn plan(self: Box<Self>) -> Result<Option<MorselPlan>> {
        let Self {
            mut inner,
            path,
            mut replan,
            mut windows,
        } = *self;
        // The first planner after the metadata load can switch readers
        // before decoding rows. The replacement uses the marked footer.
        if let Some(next) = &replan {
            if let Some(footer) = next.footer.0.get() {
                // A concurrent metrics snapshot can see the replacement's counters
                // as soon as plan_file registers them.
                next.replans.add(1);
                inner = next
                    .morselizer
                    .plan_file(next.file.clone())
                    .map_err(|error| with_scan_file_path(error, &path))?;
                windows = SparkWindows::for_file(next.size, &next.file, footer.row_groups());
                replan = None;
            }
        }
        // Planning reads the footer, so a corrupt or truncated file fails here.
        let Some(mut plan) = inner
            .plan()
            .map_err(|error| with_scan_file_path(error, &path))?
        else {
            return Ok(None);
        };
        let morsels = plan
            .take_morsels()
            .into_iter()
            .map(|inner| {
                Box::new(FileMorsel {
                    inner,
                    path: Arc::clone(&path),
                    windows: windows.clone(),
                }) as Box<dyn Morsel>
            })
            .collect();
        let planners = plan
            .take_ready_planners()
            .into_iter()
            .map(|inner| {
                Box::new(Self {
                    inner,
                    path: Arc::clone(&path),
                    windows: windows.clone(),
                    replan: replan.clone(),
                }) as Box<dyn MorselPlanner>
            })
            .collect();
        if let Some(pending) = plan.take_pending_planner() {
            plan.set_pending_planner(async move {
                let inner = pending
                    .await
                    .map_err(|error| with_scan_file_path(error, &path))?;
                Ok(Box::new(Self {
                    inner,
                    path,
                    replan,
                    windows,
                }) as Box<dyn MorselPlanner>)
            });
        }
        Ok(Some(plan.with_morsels(morsels).with_planners(planners)))
    }
}

#[derive(Debug)]
struct FileMorsel {
    windows: Option<Arc<SparkWindows>>,
    inner: Box<dyn Morsel>,
    path: Arc<str>,
}

impl Morsel for FileMorsel {
    fn into_stream(self: Box<Self>) -> BoxStream<'static, Result<RecordBatch>> {
        let Self {
            inner,
            path,
            windows,
        } = *self;
        let mut input = inner.into_stream();
        if let Some(windows) = windows {
            input = windows.buffer(input);
        }
        input
            .map_err(move |error| with_scan_file_path(error, &path))
            .boxed()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{ArrayRef, Int32Array};
    use datafusion_comet_common::SparkError;
    use parquet::arrow::{arrow_reader::RowSelector, ArrowWriter};
    use parquet::errors::ParquetError;

    fn batch(rows: usize) -> RecordBatch {
        let values: ArrayRef = Arc::new(Int32Array::from_iter_values(0..rows as i32));
        RecordBatch::try_from_iter([("id", values)]).unwrap()
    }

    #[test]
    fn windows_use_selected_rows_from_the_file_split() {
        let mut bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut bytes, batch(1).schema(), None).unwrap();
        for rows in [1, 7, 3, 8, 1] {
            writer.write(&batch(rows)).unwrap();
            writer.flush().unwrap();
        }
        let footer = writer.close().unwrap();
        let start = |i| footer.row_group(i).column(0).byte_range().0 as i64;
        let mut access = ParquetAccessPlan::new_all(5);
        access.skip(2);
        access.scan_selection(3, vec![RowSelector::skip(2), RowSelector::select(6)].into());
        let file = PartitionedFile::new("split.parquet".to_owned(), bytes.len() as u64)
            .with_range(start(1), start(4))
            .with_extension(access);
        let size = SparkReaderBatchSize { spark: 6, comet: 4 };
        assert_eq!(size.decoder_size(), 2);
        let windows = SparkWindows::for_file(size, &file, footer.row_groups()).unwrap();
        assert_eq!(windows.row_groups, [7, 0, 6]);

        let aligned = SparkReaderBatchSize { spark: 4, comet: 8 };
        assert!(SparkWindows::for_file(aligned, &file, footer.row_groups()).is_none());
    }

    #[tokio::test]
    async fn errors_hide_only_sub_batches_in_the_same_spark_window() {
        let windows = SparkWindows {
            size: 6,
            row_groups: vec![7, 6],
        };
        // An error in row 7 leaves the first 6 visible. An error in the second group
        // leaves all 7 visible, but must hide even its first successful sub-batch.
        for (decoded, visible) in [(3, 3), (5, 4)] {
            let batches = [2, 2, 2, 1, 2].into_iter().map(batch).take(decoded).map(Ok);
            let error = Err(DataFusionError::Execution("overflow".to_owned()));
            let mut output = windows.buffer(stream::iter(batches.chain([error])).boxed());
            for rows in [2, 2, 2, 1].into_iter().take(visible) {
                assert_eq!(output.try_next().await.unwrap().unwrap(), batch(rows));
            }
            assert!(
                matches!(output.try_next().await, Err(DataFusionError::Execution(e)) if e == "overflow")
            );
        }
    }

    #[derive(Debug)]
    struct FailedMorsel(SparkError);

    impl Morsel for FailedMorsel {
        fn into_stream(self: Box<Self>) -> BoxStream<'static, Result<RecordBatch>> {
            futures::stream::once(async move { Err(self.0.into()) }).boxed()
        }
    }

    /// A morsel whose stream fails the way the Parquet reader does on a corrupt page.
    #[derive(Debug)]
    struct CorruptMorsel;

    impl Morsel for CorruptMorsel {
        fn into_stream(self: Box<Self>) -> BoxStream<'static, Result<RecordBatch>> {
            futures::stream::once(async move {
                Err(DataFusionError::ParquetError(Box::new(
                    ParquetError::General("corrupt page".to_string()),
                )))
            })
            .boxed()
        }
    }

    /// A planner that fails the way opening a file with a corrupt footer does.
    #[derive(Debug)]
    struct CorruptFooterPlanner;

    impl MorselPlanner for CorruptFooterPlanner {
        fn plan(self: Box<Self>) -> Result<Option<MorselPlan>> {
            Err(DataFusionError::ParquetError(Box::new(
                ParquetError::General("Corrupt footer".to_string()),
            )))
        }
    }

    fn spark_error(error: &DataFusionError) -> &SparkError {
        match error {
            DataFusionError::External(source) => source
                .downcast_ref::<SparkError>()
                .expect("expected a structured Spark error"),
            other => panic!("expected a structured Spark error, got {other:?}"),
        }
    }

    /// A corrupt footer fails while the file is planned, and a corrupt page while it streams.
    /// Both must name the file before streams from a multi-file task are combined (#7213).
    #[tokio::test]
    async fn read_failures_name_their_file() {
        let path = "file:///data/part-00001.parquet";
        let Err(planned) = Box::new(FilePlanner {
            inner: Box::new(CorruptFooterPlanner),
            replan: None,
            windows: None,
            path: Arc::from(path),
        })
        .plan() else {
            panic!("planning a corrupt footer must fail");
        };
        let streamed = Box::new(FileMorsel {
            windows: None,
            inner: Box::new(CorruptMorsel),
            path: Arc::from(path),
        })
        .into_stream()
        .next()
        .await
        .unwrap()
        .unwrap_err();
        for (error, message) in [(planned, "Corrupt footer"), (streamed, "corrupt page")] {
            assert!(
                matches!(spark_error(&error),
                    SparkError::CannotReadFile { file_path, message: m }
                        if file_path == path && m.contains(message)),
                "{error:?}"
            );
        }
    }

    /// A schema-conversion rejection names the file it was raised for (#4316).
    #[tokio::test]
    async fn schema_conversion_names_its_file() {
        let path = "s3a://bucket/table/part-00000.parquet";
        let error = Box::new(FileMorsel {
            windows: None,
            inner: Box::new(FailedMorsel(SparkError::ParquetSchemaConvert {
                file_path: String::new(),
                column: "[a]".to_string(),
                physical_type: "BINARY".to_string(),
                spark_type: "int".to_string(),
            })),
            path: Arc::from(path),
        })
        .into_stream()
        .next()
        .await
        .unwrap()
        .unwrap_err();
        assert!(
            matches!(spark_error(&error),
                SparkError::ParquetSchemaConvert { file_path, column, .. }
                    if file_path == path && column == "[a]"),
            "{error:?}"
        );
    }

    #[tokio::test]
    async fn file_paths_stay_with_their_streams() {
        let stream = |path: &'static str, error| {
            Box::new(FileMorsel {
                inner: Box::new(FailedMorsel(error)),
                path: Arc::from(path),
                windows: None,
            })
            .into_stream()
        };
        let mut first = stream(
            "file:///first%20file.parquet",
            SparkError::ParquetTimestampOverflow {
                file_path: String::new(),
                batch_aligned: true,
            },
        );
        let mut second = stream(
            "s3a://bucket/second.parquet",
            SparkError::ParquetTimestampOverflow {
                file_path: String::new(),
                batch_aligned: true,
            },
        );
        // Consume in the opposite order from creation; no shared current-file state is involved.
        for (result, path) in [
            (second.next().await, "s3a://bucket/second.parquet"),
            (first.next().await, "file:///first%20file.parquet"),
        ] {
            let DataFusionError::External(error) = result.unwrap().unwrap_err() else {
                panic!("expected a structured Spark error");
            };
            assert!(matches!(error.downcast_ref::<SparkError>(),
                Some(SparkError::ParquetTimestampOverflow { file_path, batch_aligned: true }) if file_path == path));
        }
        let error = stream("file:///first%20file.parquet", SparkError::DivideByZero)
            .next()
            .await
            .unwrap()
            .unwrap_err();
        assert!(matches!(error, DataFusionError::External(source)
            if matches!(source.downcast_ref::<SparkError>(), Some(SparkError::DivideByZero))));
    }
}
