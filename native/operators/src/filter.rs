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

//! A DataFusion filter backed by the shared [MetricOwningExec] adapter.

use std::{fmt, sync::Arc, task::Poll};

use datafusion::common::{internal_err, tree_node::TreeNodeRecursion, DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
};
use datafusion_comet_common::{error_chain, SparkError};
use futures::{future, stream, StreamExt};
use parking_lot::Mutex;

use crate::metric_owning::{MetricOwningExec, UnaryExec};

pub type CometFilterExec = MetricOwningExec<FilterExec>;

/// Comet settings that a filter keeps through every rebuild.
#[derive(Clone, Debug, Default)]
pub struct FilterSettings {
    allow_runtime_filter_pushdown: bool,
    defer_timestamp_overflow: bool,
}

impl UnaryExec for FilterExec {
    type Settings = FilterSettings;

    fn input(&self) -> &Arc<dyn ExecutionPlan> {
        FilterExec::input(self)
    }

    fn execute_with_settings(
        &self,
        settings: &Self::Settings,
        execute: impl FnOnce(Arc<dyn ExecutionPlan>) -> Result<SendableRecordBatchStream>,
    ) -> Result<SendableRecordBatchStream> {
        if !settings.defer_timestamp_overflow {
            return execute(Arc::clone(self.input()));
        }
        defer_timestamp_overflow(Arc::clone(self.input()), execute)
    }
}

/// DataFusion flushes buffered filter and hash join results at EOF but propagates
/// errors immediately. Let a short consumer take earlier results before raising
/// a later Spark batch's overflow. Only use this when EOF cannot produce extra rows.
pub fn defer_timestamp_overflow(
    input: Arc<dyn ExecutionPlan>,
    execute: impl FnOnce(Arc<dyn ExecutionPlan>) -> Result<SendableRecordBatchStream>,
) -> Result<SendableRecordBatchStream> {
    let overflow = Arc::new(Mutex::new(None));
    let output = execute(Arc::new(DeferOverflowInput {
        input,
        overflow: Arc::clone(&overflow),
    }))?;
    let tail = stream::poll_fn(move |_| Poll::Ready(overflow.lock().take().map(Err)));
    Ok(Box::pin(RecordBatchStreamAdapter::new(
        output.schema(),
        output.chain(tail),
    )))
}

#[derive(Debug)]
struct DeferOverflowInput {
    input: Arc<dyn ExecutionPlan>,
    overflow: Arc<Mutex<Option<DataFusionError>>>,
}

impl DisplayAs for DeferOverflowInput {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl ExecutionPlan for DeferOverflowInput {
    fn name(&self) -> &'static str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return internal_err!("DeferOverflowInput requires one child");
        }
        Ok(Arc::new(Self {
            input: children.remove(0),
            overflow: Arc::clone(&self.overflow),
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let input = self.input.execute(partition, context)?;
        let overflow = Arc::clone(&self.overflow);
        let stream = input.scan((), move |_, item| {
            future::ready(match item {
                Err(error) if is_aligned_overflow(&error) => {
                    *overflow.lock() = Some(error);
                    None
                }
                other => Some(other),
            })
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }
}

fn is_aligned_overflow(error: &DataFusionError) -> bool {
    error_chain(error).any(|e| {
        matches!(
            e.downcast_ref::<SparkError>(),
            Some(SparkError::ParquetTimestampOverflow {
                batch_aligned: true,
                ..
            })
        )
    })
}

impl CometFilterExec {
    pub fn with_deferred_timestamp_overflow(mut self) -> Self {
        self.settings_mut().defer_timestamp_overflow = true;
        self
    }

    pub fn as_filter(plan: &dyn ExecutionPlan) -> Option<&FilterExec> {
        plan.downcast_ref::<FilterExec>()
            .or_else(|| plan.downcast_ref::<Self>().map(Self::inner))
    }

    pub fn with_filter(&self, filter: FilterExec) -> Self {
        let mut rebuilt = Self::from_datafusion(filter);
        *rebuilt.settings_mut() = self.settings().clone();
        rebuilt
    }

    pub fn with_runtime_filter_pushdown(mut self, allowed: bool) -> Self {
        self.settings_mut().allow_runtime_filter_pushdown = allowed;
        self
    }

    pub fn allows_runtime_filter_pushdown(&self) -> bool {
        self.settings().allow_runtime_filter_pushdown
    }

    pub fn predicate(&self) -> &Arc<dyn PhysicalExpr> {
        self.inner().predicate()
    }

    pub fn has_projection(&self) -> bool {
        self.inner().projection().is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use arrow::array::Int32Array;
    use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use arrow::record_batch::RecordBatch;
    use datafusion::common::stats::Precision;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{binary, col, lit};
    use datafusion::physical_plan::execution_plan::{
        ChildrenPropertiesMode, ReplaceChildrenOptions,
    };
    use datafusion::physical_plan::filter::FilterExecBuilder;
    use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
    use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};

    fn filter() -> Result<FilterExec> {
        let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int32, false)]));
        let partitions = [1..11, 11..41]
            .into_iter()
            .map(|values| {
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(Int32Array::from_iter_values(values))],
                )
                .map(|batch| vec![batch])
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let input = MemorySourceConfig::try_new_exec(&partitions, Arc::clone(&schema), None)?;
        let predicate = binary(col("key", &schema)?, Operator::Gt, lit(5i32), &schema)?;
        FilterExecBuilder::new(predicate, input)
            .with_batch_size(5)
            .build()
    }

    #[derive(Debug)]
    struct SelectiveInput(SchemaRef, Option<SparkError>);

    impl PartitionStream for SelectiveInput {
        fn schema(&self) -> &SchemaRef {
            &self.0
        }

        fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
            let batch = RecordBatch::try_new(
                Arc::clone(&self.0),
                vec![Arc::new(Int32Array::from(vec![1, 6]))],
            )
            .unwrap();
            let batches = (0..6).map(move |_| Ok(batch.clone()));
            let error = self
                .1
                .clone()
                .map(|e| Err(DataFusionError::from(e).context("reading file")));
            Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&self.0),
                stream::iter(batches.chain(error)),
            ))
        }
    }

    #[tokio::test]
    async fn coalesce_matches_and_flush_only_before_timestamp_overflow() -> Result<()> {
        let filter = CometFilterExec::from_datafusion(filter()?).with_deferred_timestamp_overflow();
        let projected = FilterExecBuilder::from(filter.inner())
            .apply_projection(Some(vec![]))?
            .build()?;
        let filter = filter
            .with_filter(projected)
            .with_runtime_filter_pushdown(true);
        for error in [
            None,
            Some(SparkError::ParquetTimestampOverflow {
                file_path: "later.parquet".into(),
                batch_aligned: true,
            }),
            Some(SparkError::ParquetTimestampOverflow {
                file_path: "later.parquet".into(),
                batch_aligned: false,
            }),
            Some(SparkError::DivideByZero),
        ] {
            let schema = filter.input().schema();
            let input = StreamingTableExec::try_new(
                Arc::clone(&schema),
                vec![Arc::new(SelectiveInput(schema, error.clone()))],
                None,
                [],
                false,
                None,
            )?;
            let plan = filter.with_execution_input(Arc::new(input))?;
            let mut output = plan.execute(0, Arc::new(TaskContext::default()))?;
            // One match per input batch. Five fill the session batch, one is buffered.
            let first = output.next().await.unwrap()?;
            assert_eq!((first.num_rows(), first.num_columns()), (5, 0));
            if matches!(
                error,
                None | Some(SparkError::ParquetTimestampOverflow {
                    batch_aligned: true,
                    ..
                })
            ) {
                assert_eq!(output.next().await.unwrap()?.num_rows(), 1);
            }
            if let Some(error) = error {
                let actual = output.next().await.unwrap().unwrap_err();
                let cause = error_chain(&actual).find_map(|e| e.downcast_ref::<SparkError>());
                if matches!(error, SparkError::DivideByZero) {
                    assert!(matches!(cause, Some(SparkError::DivideByZero)));
                } else {
                    assert!(
                        matches!(cause, Some(SparkError::ParquetTimestampOverflow { file_path, .. })
                        if file_path == "later.parquet")
                    );
                }
            } else {
                assert!(output.next().await.is_none());
            }
        }
        Ok(())
    }

    #[test]
    fn runtime_filter_permission_survives_rebuilding() -> Result<()> {
        assert!(!CometFilterExec::from_datafusion(filter()?).allows_runtime_filter_pushdown());
        for allowed in [false, true] {
            let filter = Arc::new(
                CometFilterExec::from_datafusion(filter()?).with_runtime_filter_pushdown(allowed),
            );
            for rebuilt in [
                filter.with_execution_input(Arc::clone(filter.input()))?,
                Arc::clone(&filter).replace_children(
                    vec![Arc::clone(filter.input())],
                    ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
                )?,
                filter.with_fetch(Some(1)).unwrap(),
            ] {
                let rebuilt = rebuilt.downcast_ref::<CometFilterExec>().unwrap();
                assert_eq!(rebuilt.allows_runtime_filter_pushdown(), allowed);
                assert!(Arc::ptr_eq(rebuilt.predicate(), filter.predicate()));
                assert_eq!(rebuilt.inner().batch_size(), 5);
            }
        }
        Ok(())
    }

    #[test]
    fn expression_visitor_preserves_predicate_root_and_recursion() -> Result<()> {
        let filter = CometFilterExec::from_datafusion(filter()?);
        assert_eq!(filter.predicate().children().len(), 2);

        for recursion in [TreeNodeRecursion::Continue, TreeNodeRecursion::Stop] {
            let mut visits = 0;
            let result = filter.apply_expressions(&mut |expression| {
                visits += 1;
                assert!(Arc::ptr_eq(expression, filter.predicate()));
                Ok(recursion)
            })?;
            assert_eq!(visits, 1);
            assert_eq!(result, recursion);
        }
        Ok(())
    }

    #[test]
    fn statistics_match_datafusion_for_each_partition() -> Result<()> {
        let filter = filter()?;
        let wrapper = CometFilterExec::from_datafusion(filter.clone());
        let context = StatisticsContext::new();
        let mut row_counts = Vec::new();

        for partition in [None, Some(0), Some(1)] {
            let args = StatisticsArgs::new().with_partition(partition);
            let expected = context.compute(&filter, &args)?;
            let actual = context.compute(&wrapper, &args)?;
            assert_eq!(actual, expected);
            assert_ne!(actual.num_rows, Precision::Absent);
            row_counts.push(actual.num_rows);
        }
        assert_ne!(row_counts[0], row_counts[1]);
        assert_ne!(row_counts[1], row_counts[2]);
        Ok(())
    }
}
