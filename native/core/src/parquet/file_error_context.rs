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

//! Preserve the file identity across Parquet's asynchronous planning and decoding.
//!
//! The schema adapter receives no file identity. Capture it when planning a file and retain it
//! through that file's pending planners and streams, and name the file in the per-file errors
//! they raise: read failures, schema conversions, missing or duplicate field ids and timestamp
//! overflow.
//! Delegate source operations to preserve Parquet's projection, filter, and sort pushdown.

use crate::errors::with_scan_file_path;
use arrow::array::RecordBatch;
use datafusion::common::{config::ConfigOptions, tree_node::TreeNodeRecursion, Result};
use datafusion::datasource::physical_plan::{FileScanConfig, FileSource};
use datafusion::physical_expr::{
    projection::ProjectionExprs, EquivalenceProperties, LexOrdering, PhysicalExpr, PhysicalSortExpr,
};
use datafusion::physical_plan::{
    filter_pushdown::FilterPushdownPropagation, metrics::ExecutionPlanMetricsSet,
    DisplayFormatType, SortOrderPushdownResult,
};
use datafusion_datasource::{
    file_stream::FileOpener,
    morsel::{Morsel, MorselPlan, MorselPlanner, Morselizer},
    PartitionedFile, TableSchema,
};
use futures::{stream::BoxStream, StreamExt, TryStreamExt};
use object_store::ObjectStore;
use std::{fmt, sync::Arc};

/// The Spark file path to report in a timestamp overflow error.
#[derive(Debug, Clone)]
pub(crate) struct SparkFilePath(pub Arc<str>);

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
        Ok(Box::new(FileContextMorselizer(
            self.0.create_morselizer(store, config, partition)?,
        )))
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
struct FileContextMorselizer(Box<dyn Morselizer>);

impl Morselizer for FileContextMorselizer {
    fn plan_file(&self, file: PartitionedFile) -> Result<Box<dyn MorselPlanner>> {
        let path = file
            .extensions
            .get::<SparkFilePath>()
            .map(|path| Arc::clone(&path.0))
            .unwrap_or_else(|| Arc::from(file.object_meta.location.as_ref()));
        Ok(Box::new(FileContext {
            inner: self.0.plan_file(file)?,
            path,
        }))
    }
}

#[derive(Debug)]
struct FileContext<T> {
    inner: T,
    path: Arc<str>,
}

impl MorselPlanner for FileContext<Box<dyn MorselPlanner>> {
    fn plan(self: Box<Self>) -> Result<Option<MorselPlan>> {
        let Self { inner, path } = *self;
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
                Box::new(FileContext {
                    inner,
                    path: Arc::clone(&path),
                }) as Box<dyn Morsel>
            })
            .collect();
        let planners = plan
            .take_ready_planners()
            .into_iter()
            .map(|inner| {
                Box::new(FileContext {
                    inner,
                    path: Arc::clone(&path),
                }) as Box<dyn MorselPlanner>
            })
            .collect();
        if let Some(pending) = plan.take_pending_planner() {
            plan.set_pending_planner(async move {
                let inner = pending
                    .await
                    .map_err(|error| with_scan_file_path(error, &path))?;
                Ok(Box::new(FileContext { inner, path }) as Box<dyn MorselPlanner>)
            });
        }
        Ok(Some(plan.with_morsels(morsels).with_planners(planners)))
    }
}

impl Morsel for FileContext<Box<dyn Morsel>> {
    fn into_stream(self: Box<Self>) -> BoxStream<'static, Result<RecordBatch>> {
        let Self { inner, path } = *self;
        // Conversion runs inside this file's stream, before batches from other files mix.
        inner
            .into_stream()
            .map_err(move |error| with_scan_file_path(error, &path))
            .boxed()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::common::DataFusionError;
    use datafusion_comet_common::SparkError;
    use parquet::errors::ParquetError;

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

    /// A planner that fails the way the footer check does when two requested fields select one
    /// field of the file: with the error wrapped as the Parquet reader wraps it, and no file.
    #[derive(Debug)]
    struct ConflictPlanner;

    impl MorselPlanner for ConflictPlanner {
        fn plan(self: Box<Self>) -> Result<Option<MorselPlan>> {
            Err(DataFusionError::ParquetError(Box::new(
                ParquetError::External(Box::new(SparkError::ParquetFieldRequestedMoreThanOnce {
                    requested_fields: "[`x`, `a`]".to_string(),
                    parquet_field: "`a`".to_string(),
                    file_path: String::new(),
                })),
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
        let Err(planned) = Box::new(FileContext {
            inner: Box::new(CorruptFooterPlanner) as Box<dyn MorselPlanner>,
            path: Arc::from(path),
        })
        .plan() else {
            panic!("planning a corrupt footer must fail");
        };
        let streamed = Box::new(FileContext {
            inner: Box::new(CorruptMorsel) as Box<dyn Morsel>,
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
        let error = Box::new(FileContext {
            inner: Box::new(FailedMorsel(SparkError::ParquetSchemaConvert {
                file_path: String::new(),
                column: "[a]".to_string(),
                physical_type: "BINARY".to_string(),
                spark_type: "int".to_string(),
            })) as Box<dyn Morsel>,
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

    /// Two requested fields selecting one field of a file is found while the file is planned,
    /// where nothing but the file's context knows the file (SPARK-60262).
    #[tokio::test]
    async fn field_requested_more_than_once_names_its_file() {
        let path = "s3a://bucket/table/part-00000.parquet";
        let Err(error) = Box::new(FileContext {
            inner: Box::new(ConflictPlanner) as Box<dyn MorselPlanner>,
            path: Arc::from(path),
        })
        .plan() else {
            panic!("planning a file with a conflicting field must fail");
        };
        assert!(
            matches!(spark_error(&error),
                SparkError::ParquetFieldRequestedMoreThanOnce { file_path, parquet_field, .. }
                    if file_path == path && parquet_field == "`a`"),
            "{error:?}"
        );
    }

    #[tokio::test]
    async fn file_paths_stay_with_their_streams() {
        let stream = |path: &'static str, error| {
            Box::new(FileContext {
                inner: Box::new(FailedMorsel(error)) as Box<dyn Morsel>,
                path: Arc::from(path),
            })
            .into_stream()
        };
        let mut first = stream(
            "file:///first%20file.parquet",
            SparkError::ParquetTimestampOverflow {
                file_path: String::new(),
            },
        );
        let mut second = stream(
            "s3a://bucket/second.parquet",
            SparkError::ParquetTimestampOverflow {
                file_path: String::new(),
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
                Some(SparkError::ParquetTimestampOverflow { file_path }) if file_path == path));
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
