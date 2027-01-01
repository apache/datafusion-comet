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

mod schema_errors;
mod timestamp_errors;

use super::*;
use std::fmt::Display;
use std::hash::{Hash, Hasher};

use crate::execution::planner::PhysicalPlanner;
use crate::parquet::parquet_exec::init_datasource_exec;
use crate::parquet::parquet_support::ObjectStoreBackend;
use arrow::array::{ArrayRef, BooleanArray, Int32Array, Int64Array, Int8Array, RecordBatch};
use arrow::compute::{cast, filter_record_batch};
use arrow::datatypes::{Field, Schema};
use datafusion::common::test_util::batches_to_sort_string;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::logical_expr::{ColumnarValue, Operator};
use datafusion::physical_expr::expressions::{BinaryExpr, IsNotNullExpr};
use datafusion::physical_plan::collect;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::metrics::MetricValue;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion::physical_plan::{ChildrenPropertiesMode, Distribution, ReplaceChildrenOptions};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_comet_operators::CometFilterExec;
use datafusion_comet_spark_expr::RandExpr;
use datafusion_datasource::file::FileSource;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::{EnabledStatistics, WriterProperties};

fn input(
    values: Vec<Option<i32>>,
    key_type: &DataType,
    key_index: usize,
) -> Arc<dyn ExecutionPlan> {
    let payload = Arc::new(Int32Array::from_iter_values(0..values.len() as i32)) as ArrayRef;
    let key = cast(&Int32Array::from(values), key_type).unwrap();
    let mut fields = vec![
        Field::new("key", key_type.clone(), true),
        Field::new("payload", DataType::Int32, false),
    ];
    let mut columns = vec![key, payload];
    fields.swap(0, key_index);
    columns.swap(0, key_index);
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(schema, columns).unwrap();
    // Multiple build batches prove that an early subset of keys cannot prune
    // matches belonging to a later batch.
    let batches = if batch.num_rows() == 0 {
        vec![batch]
    } else {
        (0..batch.num_rows())
            .step_by(2)
            .map(|offset| batch.slice(offset, 2.min(batch.num_rows() - offset)))
            .collect()
    };
    memory_exec(batches)
}

fn memory_exec(batches: Vec<RecordBatch>) -> Arc<dyn ExecutionPlan> {
    MemorySourceConfig::try_new_exec(std::slice::from_ref(&batches), batches[0].schema(), None)
        .unwrap()
}

fn produced_join_filter(join: &HashJoinExec) -> Arc<DynamicFilterPhysicalExpr> {
    let mut expressions = join.dynamic_expressions_produced();
    assert_eq!(expressions.len(), 1);
    let expression: Arc<dyn std::any::Any + Send + Sync> = expressions.pop().unwrap();
    expression.downcast::<DynamicFilterPhysicalExpr>().unwrap()
}

fn join(
    build: Arc<dyn ExecutionPlan>,
    probe: Arc<dyn ExecutionPlan>,
    swap: bool,
) -> Arc<dyn ExecutionPlan> {
    let build_key = Arc::new(Column::new("key", 1)) as Arc<dyn PhysicalExpr>;
    let probe_key = Arc::new(Column::new("key", 0)) as Arc<dyn PhysicalExpr>;
    let (left, right, on) = if swap {
        (probe, build, vec![(probe_key, build_key)])
    } else {
        (build, probe, vec![(build_key, probe_key)])
    };
    let join = HashJoinExec::try_new(
        left,
        right,
        on,
        None,
        &JoinType::Inner,
        None,
        PartitionMode::Partitioned,
        NullEquality::NullEqualsNothing,
        false,
    )
    .unwrap();
    if swap {
        join.swap_inputs(PartitionMode::Partitioned).unwrap()
    } else {
        Arc::new(join)
    }
}

fn metric(plan: &Arc<dyn ExecutionPlan>, name: &str) -> usize {
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        return metric(projection.input(), name);
    }
    plan.metrics()
        .unwrap()
        .sum_by_name(name)
        .unwrap()
        .as_usize()
}

fn row_count(batches: &[RecordBatch]) -> usize {
    batches.iter().map(RecordBatch::num_rows).sum()
}

/// Inspect the batch given to the real completed predicate, without changing its result.
#[derive(Debug, Eq)]
struct AssertKeyOnlyBatch {
    child: Arc<dyn PhysicalExpr>,
    key_values_ptr: usize,
}

impl PartialEq for AssertKeyOnlyBatch {
    fn eq(&self, other: &Self) -> bool {
        self.child.eq(&other.child) && self.key_values_ptr == other.key_values_ptr
    }
}

impl Hash for AssertKeyOnlyBatch {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.child.hash(state);
        self.key_values_ptr.hash(state);
    }
}

impl Display for AssertKeyOnlyBatch {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "AssertKeyOnlyBatch({})", self.child)
    }
}

impl PhysicalExpr for AssertKeyOnlyBatch {
    fn data_type(&self, input_schema: &Schema) -> Result<DataType> {
        self.child.data_type(input_schema)
    }

    fn nullable(&self, input_schema: &Schema) -> Result<bool> {
        self.child.nullable(input_schema)
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        assert_eq!(
            batch.num_columns(),
            1,
            "predicate must not receive payload columns"
        );
        let keys = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(
            keys.values().as_ptr() as usize,
            self.key_values_ptr,
            "projecting the join key must not copy its values"
        );
        self.child.evaluate(batch)
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![&self.child]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        assert_eq!(children.len(), 1);
        Ok(Arc::new(Self {
            child: children.remove(0),
            key_values_ptr: self.key_values_ptr,
        }))
    }

    fn fmt_sql(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        Display::fmt(self, f)
    }
}

#[tokio::test]
async fn completed_filter_evaluates_only_the_shared_probe_key() {
    // With no nulls and only 1/8 of rows inside the build bounds, DataFusion's AND
    // evaluation preselects those rows before evaluating hash_lookup. A permutation
    // spreads the selected rows throughout the batch, forcing payload copies if the
    // full probe batch reaches the predicate.
    let keys = Arc::new(Int32Array::from_iter_values(
        (0..8192).map(|row| (row * 641) % 8192),
    ));
    let mut fields = (0..32)
        .map(|column| Field::new(format!("payload_{column}"), DataType::Int64, false))
        .collect::<Vec<_>>();
    let mut columns = (0..32)
        .map(|column| {
            Arc::new(Int64Array::from_iter_values(
                (0..8192).map(move |row| i64::from(row) * 32 + i64::from(column)),
            )) as ArrayRef
        })
        .collect::<Vec<_>>();
    let key_index = 17;
    fields.insert(key_index, Field::new("key", DataType::Int32, false));
    columns.insert(key_index, Arc::clone(&keys) as ArrayRef);
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
    let probe = memory_exec(vec![batch.clone()]);
    let join = HashJoinExec::try_new(
        input((0..1024).map(Some).collect(), &DataType::Int32, 0),
        Arc::clone(&probe),
        vec![(
            Arc::new(Column::new("key", 0)),
            Arc::new(Column::new("key", key_index)),
        )],
        None,
        &JoinType::Inner,
        None,
        PartitionMode::Partitioned,
        NullEquality::NullEqualsNothing,
        false,
    )
    .unwrap();
    let session = SessionContext::new();
    let expected = collect(
        Arc::new(join.builder().build().unwrap()),
        session.task_ctx(),
    )
    .await
    .unwrap();
    let wrapper =
        DynamicFilterJoinExec::new(&join, session.copied_config().options().as_ref().clone())
            .unwrap();
    let runtime = wrapper.build_runtime_join().unwrap();
    let predicate = produced_join_filter(&runtime.join);
    let actual = datafusion::physical_plan::common::collect(
        wrapper
            .execute_runtime_join(runtime.join, 0, session.task_ctx())
            .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(
        batches_to_sort_string(&actual),
        batches_to_sort_string(&expected)
    );

    // Inspect the actual build-generated bounds AND hash-membership expression. Its key
    // remains at index 17 here, so the consumer must also remap every nested reference.
    let completed = predicate.current().unwrap();
    assert!(completed.to_string().contains("hash_lookup"));
    assert!(completed.to_string().contains("AND"));
    predicate
        .update(Arc::new(AssertKeyOnlyBatch {
            child: completed,
            key_values_ptr: keys.values().as_ptr() as usize,
        }))
        .unwrap();
    let consumer: Arc<dyn ExecutionPlan> = Arc::new(DynamicFilterExec::new(
        probe,
        predicate,
        ExecutionPlanMetricsSet::new(),
        "dynamic_filter_join",
    ));
    let filtered = collect(consumer, session.task_ctx()).await.unwrap();
    let selected = BooleanArray::from(
        keys.values()
            .iter()
            .map(|key| *key < 1024)
            .collect::<Vec<_>>(),
    );
    let expected = filter_record_batch(&batch, &selected).unwrap();
    assert_eq!(expected.num_rows(), 1024);
    assert_eq!(filtered, vec![expected]);
}

#[tokio::test]
async fn completed_build_filters_both_sides_and_session_inlist_settings() {
    for key_type in [
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
    ] {
        for swap in [false, true] {
            for max_inlist_size in [0, 1024 * 1024] {
                let mut config = SessionConfig::new();
                config
                    .options_mut()
                    .optimizer
                    .hash_join_inlist_pushdown_max_size = max_inlist_size;
                let session = SessionContext::new_with_config(config);
                for build_values in [
                    vec![Some(-5), Some(20), None, Some(20), Some(90)],
                    vec![],
                    vec![None, None],
                ] {
                    let build = input(build_values.clone(), &key_type, 1);
                    let probe = input((-100..=100).map(Some).chain([None]).collect(), &key_type, 0);
                    let plain = join(Arc::clone(&build), Arc::clone(&probe), swap);
                    let attached = PhysicalPlanner::default()
                        .apply_join_dynamic_filter(
                            join(build, probe, swap),
                            true,
                            session.copied_config().options(),
                        )
                        .unwrap();
                    let native_join =
                        if let Some(projection) = attached.downcast_ref::<ProjectionExec>() {
                            projection.input()
                        } else {
                            &attached
                        };
                    assert!(native_join.is::<DynamicFilterJoinExec>());
                    assert_eq!(plain.schema(), attached.schema());
                    let expected = collect(plain, session.task_ctx()).await.unwrap();
                    let actual = collect(Arc::clone(&attached), session.task_ctx())
                        .await
                        .unwrap();
                    assert_eq!(
                        batches_to_sort_string(&actual),
                        batches_to_sort_string(&expected)
                    );
                    if build_values.iter().any(Option::is_some) {
                        assert_eq!(
                            row_count(&actual),
                            4,
                            "duplicates and late build keys must match"
                        );
                        assert_eq!(metric(&attached, "dynamic_filter_join_rows_evaluated"), 202);
                        assert!(metric(&attached, "dynamic_filter_join_rows_pruned") >= 199);
                        assert_eq!(metric(&attached, "dynamic_filter_join_rows_bypassed"), 0);
                    } else {
                        assert_eq!(row_count(&actual), 0);
                    }
                }
            }
        }
    }
}

fn plain_join() -> HashJoinExec {
    let plan = join(
        input(vec![Some(10)], &DataType::Int32, 1),
        input(vec![Some(10), Some(20)], &DataType::Int32, 0),
        false,
    );
    plan.downcast_ref::<HashJoinExec>()
        .unwrap()
        .builder()
        .build()
        .unwrap()
}

fn assert_skipped(join: HashJoinExec, config: &ConfigOptions) {
    let plain: Arc<dyn ExecutionPlan> = Arc::new(join);
    let attached = PhysicalPlanner::default()
        .apply_join_dynamic_filter(Arc::clone(&plain), true, config)
        .unwrap();
    assert!(
        Arc::ptr_eq(&plain, &attached),
        "fallback must preserve the original plan"
    );
    assert!(attached
        .downcast_ref::<HashJoinExec>()
        .unwrap()
        .dynamic_expressions_produced()
        .is_empty());
}

#[test]
fn skips_unsupported_joins_and_session_disables() {
    let default = ConfigOptions::default();
    for join_type in [
        JoinType::Left,
        JoinType::Right,
        JoinType::Full,
        JoinType::LeftSemi,
        JoinType::RightSemi,
        JoinType::LeftAnti,
        JoinType::RightAnti,
        JoinType::LeftMark,
        JoinType::RightMark,
    ] {
        assert_skipped(
            plain_join().builder().with_type(join_type).build().unwrap(),
            &default,
        );
    }
    assert_skipped(
        plain_join()
            .builder()
            .with_null_equality(NullEquality::NullEqualsNull)
            .build()
            .unwrap(),
        &default,
    );
    assert_skipped(
        plain_join()
            .builder()
            .with_partition_mode(PartitionMode::Auto)
            .build()
            .unwrap(),
        &default,
    );
    assert_skipped(
        plain_join()
            .builder()
            .with_type(JoinType::LeftAnti)
            .with_null_aware(true)
            .with_partition_mode(PartitionMode::CollectLeft)
            .build()
            .unwrap(),
        &default,
    );
    for option in [
        "enable_dynamic_filter_pushdown",
        "enable_join_dynamic_filter_pushdown",
        "preserve_file_partitions",
    ] {
        let mut config = ConfigOptions::default();
        match option {
            "enable_dynamic_filter_pushdown" => {
                config.optimizer.enable_dynamic_filter_pushdown = false
            }
            "enable_join_dynamic_filter_pushdown" => {
                config.optimizer.enable_join_dynamic_filter_pushdown = false
            }
            _ => config.optimizer.preserve_file_partitions = 1,
        }
        assert_skipped(plain_join(), &config);
    }
}

#[test]
fn skips_unsupported_keys_and_multiple_native_partitions() {
    for key_type in [
        DataType::Float32,
        DataType::Float64,
        DataType::Utf8,
        DataType::Decimal128(10, 0),
    ] {
        let plan = join(
            input(vec![Some(10)], &key_type, 1),
            input(vec![Some(10)], &key_type, 0),
            false,
        );
        let same = PhysicalPlanner::default()
            .apply_join_dynamic_filter(Arc::clone(&plan), true, &ConfigOptions::default())
            .unwrap();
        assert!(Arc::ptr_eq(&plan, &same));
    }
    let plain = plain_join();
    let (build, probe) = plain.on()[0].clone();
    let computed = Arc::new(BinaryExpr::new(
        Arc::clone(&probe),
        Operator::Plus,
        lit(1i32),
    ));
    for keys in [
        vec![(Arc::clone(&build), computed as Arc<dyn PhysicalExpr>)],
        vec![(Arc::clone(&build), Arc::clone(&probe)), (build, probe)],
    ] {
        assert_skipped(
            plain.builder().with_on(keys).build().unwrap(),
            &ConfigOptions::default(),
        );
    }
    for replace_build in [false, true] {
        let schema = if replace_build {
            plain.left().schema()
        } else {
            plain.right().schema()
        };
        let two_partitions: Arc<dyn ExecutionPlan> = MemorySourceConfig::try_new_exec(
            &[
                vec![RecordBatch::new_empty(Arc::clone(&schema))],
                vec![RecordBatch::new_empty(Arc::clone(&schema))],
            ],
            schema,
            None,
        )
        .unwrap();
        let children = if replace_build {
            vec![two_partitions, Arc::clone(plain.right())]
        } else {
            vec![Arc::clone(plain.left()), two_partitions]
        };
        assert_skipped(
            plain
                .builder()
                .with_new_children(children)
                .unwrap()
                .build()
                .unwrap(),
            &ConfigOptions::default(),
        );
    }
}

#[tokio::test]
async fn independent_attempts_do_not_share_build_domains() {
    let session = SessionContext::new();
    for build_key in [5, 90] {
        let plan = join(
            input(vec![Some(build_key)], &DataType::Int32, 1),
            input(vec![Some(5), Some(90)], &DataType::Int32, 0),
            false,
        );
        let attached = PhysicalPlanner::default()
            .apply_join_dynamic_filter(plan, true, session.copied_config().options())
            .unwrap();
        let output = collect(Arc::clone(&attached), session.task_ctx())
            .await
            .unwrap();
        assert_eq!(row_count(&output), 1);
        let keys = output
            .iter()
            .flat_map(|batch| {
                batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect::<Vec<_>>();
        assert_eq!(keys, vec![build_key]);
        assert_eq!(metric(&attached, "dynamic_filter_join_rows_pruned"), 1);
    }
}

fn single_key_join_plans(
    build: Arc<dyn ExecutionPlan>,
    probe: Arc<dyn ExecutionPlan>,
    mode: PartitionMode,
) -> HashJoinExec {
    HashJoinExec::try_new(
        build,
        probe,
        vec![(
            Arc::new(Column::new("key", 0)),
            Arc::new(Column::new("key", 0)),
        )],
        None,
        &JoinType::Inner,
        None,
        mode,
        NullEquality::NullEqualsNothing,
        false,
    )
    .unwrap()
}

fn single_key_join(build: ArrayRef, probe: ArrayRef, mode: PartitionMode) -> HashJoinExec {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "key",
        build.data_type().clone(),
        true,
    )]));
    let build = memory_exec(vec![
        RecordBatch::try_new(Arc::clone(&schema), vec![build]).unwrap()
    ]);
    let probe = memory_exec(vec![RecordBatch::try_new(schema, vec![probe]).unwrap()]);
    single_key_join_plans(build, probe, mode)
}

fn parquet_probe(
    values: Vec<i32>,
    session: &Arc<SessionContext>,
    max_row_group_rows: usize,
) -> (tempfile::NamedTempFile, Arc<DataSourceExec>) {
    // Put the key after an unused physical column and project only the key.
    // Reader attachment must remap key@0 in the join to key@1 in the file.
    let file_schema = Arc::new(Schema::new(vec![
        Field::new("payload", DataType::Int32, false),
        Field::new("key", DataType::Int32, false),
    ]));
    let required_schema = Arc::new(Schema::new(vec![file_schema.field(1).clone()]));
    let row_count = values.len();
    let batch = RecordBatch::try_new(
        Arc::clone(&file_schema),
        vec![
            Arc::new(Int32Array::from_iter_values(0..row_count as i32)),
            Arc::new(Int32Array::from(values)),
        ],
    )
    .unwrap();
    let file = tempfile::NamedTempFile::new().unwrap();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(max_row_group_rows))
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .set_dictionary_enabled(false)
        .build();
    let mut writer = ArrowWriter::try_new(
        file.reopen().unwrap(),
        Arc::clone(&file_schema),
        Some(props),
    )
    .unwrap();
    writer.write(&batch).unwrap();
    let metadata = writer.close().unwrap();
    assert_eq!(
        metadata.num_row_groups(),
        row_count.div_ceil(max_row_group_rows)
    );
    assert!(metadata
        .row_groups()
        .iter()
        .all(|group| { group.num_rows() > 0 && group.num_rows() as usize <= max_row_group_rows }));

    let non_null: Arc<dyn PhysicalExpr> =
        Arc::new(IsNotNullExpr::new(Arc::new(Column::new("key", 0))));
    let scan = init_datasource_exec(
        required_schema,
        Some(file_schema),
        None,
        ObjectStoreUrl::local_filesystem(),
        ObjectStoreBackend::Local,
        vec![vec![PartitionedFile::from_path(
            file.path().to_string_lossy().into_owned(),
        )
        .unwrap()]],
        Some(vec![1]),
        Some(vec![non_null]),
        None,
        "UTC",
        true,
        false,
        false,
        false,
        session,
        false,
        false,
        false,
        false,
        "CORRECTED",
        "CORRECTED",
    )
    .unwrap();
    (file, scan)
}

fn filtered_probe(scan: &Arc<DataSourceExec>) -> Arc<CometFilterExec> {
    let predicate: Arc<dyn PhysicalExpr> =
        Arc::new(IsNotNullExpr::new(Arc::new(Column::new("key", 0))));
    Arc::new(CometFilterExec::from_datafusion(
        FilterExec::try_new(predicate, Arc::clone(scan) as Arc<dyn ExecutionPlan>).unwrap(),
    ))
}

#[tokio::test]
async fn deterministic_residual_opt_in_skips_errors_only_on_pruned_rows() {
    for (allowed, build_key) in [(false, 3), (true, 3), (true, 0)] {
        let session = Arc::new(SessionContext::new_with_config(
            SessionConfig::new().with_target_partitions(1),
        ));
        let (_file, scan) = parquet_probe((0..4).collect(), &session, 1);
        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                lit(10_i32),
                Operator::Divide,
                Arc::new(Column::new("key", 0)),
            )),
            Operator::Gt,
            lit(0_i32),
        ));
        let filter = Arc::new(
            CometFilterExec::from_datafusion(FilterExec::try_new(predicate, scan).unwrap())
                .with_runtime_filter_pushdown(allowed),
        );
        let build = memory_exec(vec![RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("key", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![build_key]))],
        )
        .unwrap()]);
        let join = single_key_join_plans(build, filter, PartitionMode::Partitioned);
        let wrapper =
            DynamicFilterJoinExec::new(&join, session.copied_config().options().as_ref().clone())
                .unwrap();
        assert_eq!(
            wrapper.build_runtime_join().unwrap().reader_filter_attached,
            allowed
        );
        let result = collect(Arc::new(wrapper), session.task_ctx()).await;
        if allowed && build_key != 0 {
            assert_eq!(row_count(&result.unwrap()), 1);
        } else {
            assert!(result
                .unwrap_err()
                .to_string()
                .to_lowercase()
                .contains("divide by zero"));
        }
    }
}

fn find_dynamic_filter(expr: &Arc<dyn PhysicalExpr>) -> Option<&DynamicFilterPhysicalExpr> {
    if let Some(filter) = expr.downcast_ref::<DynamicFilterPhysicalExpr>() {
        return Some(filter);
    }
    expr.children()
        .into_iter()
        .find_map(|child| find_dynamic_filter(child))
}

/// Exercise a real Parquet reader with three distinct nullable columns and
/// remapped projection. Both statistics-only and row-filter reads must retain
/// the AND residual: build keys 2 and 3 fail its payload checks, leaving key 1.
#[tokio::test]
async fn reader_filter_crosses_null_check_conjunction_and_retains_residual() {
    let file_schema = Arc::new(Schema::new(vec![
        Field::new("payload", DataType::Int32, true),
        Field::new("key", DataType::Int32, true),
        Field::new("other", DataType::Int32, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&file_schema),
        vec![
            Arc::new(Int32Array::from(vec![
                Some(10),
                None,
                Some(30),
                Some(40),
                Some(50),
            ])),
            Arc::new(Int32Array::from(vec![
                Some(1),
                Some(2),
                Some(3),
                Some(4),
                None,
            ])),
            Arc::new(Int32Array::from(vec![
                Some(1),
                Some(1),
                None,
                Some(1),
                Some(1),
            ])),
        ],
    )
    .unwrap();
    let file = tempfile::NamedTempFile::new().unwrap();
    let props = WriterProperties::builder()
        .set_dictionary_enabled(false)
        .build();
    let mut writer = ArrowWriter::try_new(
        file.reopen().unwrap(),
        Arc::clone(&file_schema),
        Some(props),
    )
    .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let required_schema = Arc::new(Schema::new(vec![
        file_schema.field(1).clone(),
        file_schema.field(0).clone(),
        file_schema.field(2).clone(),
    ]));
    let mut outputs = Vec::new();
    for (row_filter, enabled) in [(false, false), (false, true), (true, false), (true, true)] {
        let mut config = SessionConfig::new()
            .with_target_partitions(1)
            .with_parquet_page_index_pruning(false);
        config.options_mut().execution.parquet.pushdown_filters = row_filter;
        let session = Arc::new(SessionContext::new_with_config(config));
        let scan = init_datasource_exec(
            Arc::clone(&required_schema),
            Some(Arc::clone(&file_schema)),
            None,
            ObjectStoreUrl::local_filesystem(),
            ObjectStoreBackend::Local,
            vec![vec![PartitionedFile::from_path(
                file.path().to_string_lossy().into_owned(),
            )
            .unwrap()]],
            Some(vec![1, 0, 2]),
            None,
            None,
            "UTC",
            true,
            false,
            false,
            false,
            &session,
            false,
            false,
            false,
            false,
            "CORRECTED",
            "CORRECTED",
        )
        .unwrap();
        let checks = [("key", 0), ("payload", 1), ("other", 2)].map(|(name, index)| {
            Arc::new(IsNotNullExpr::new(Arc::new(Column::new(name, index))))
                as Arc<dyn PhysicalExpr>
        });
        let predicate: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                Arc::clone(&checks[0]),
                Operator::And,
                Arc::clone(&checks[1]),
            )),
            Operator::And,
            Arc::clone(&checks[2]),
        ));
        let filter = Arc::new(CometFilterExec::from_datafusion(
            FilterExec::try_new(
                Arc::clone(&predicate),
                Arc::clone(&scan) as Arc<dyn ExecutionPlan>,
            )
            .unwrap(),
        ));
        let build_schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int32, true)]));
        let build = memory_exec(vec![RecordBatch::try_new(
            build_schema,
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap()]);
        let join = single_key_join_plans(build, filter, PartitionMode::Partitioned);
        let plan: Arc<dyn ExecutionPlan> = if enabled {
            let wrapper = DynamicFilterJoinExec::new(
                &join,
                session.copied_config().options().as_ref().clone(),
            )
            .unwrap();
            let runtime = wrapper.build_runtime_join().unwrap();
            assert!(runtime.reader_filter_attached);
            let consumer = runtime
                .join
                .right()
                .downcast_ref::<DynamicFilterExec>()
                .unwrap();
            let retained = consumer.children()[0]
                .downcast_ref::<CometFilterExec>()
                .unwrap();
            assert_eq!(retained.predicate().to_string(), predicate.to_string());
            Arc::new(wrapper)
        } else {
            Arc::new(join)
        };
        let output = collect(Arc::clone(&plan), session.task_ctx())
            .await
            .unwrap();
        assert_eq!(row_count(&output), 1);
        if enabled {
            if row_filter {
                let metrics = scan.metrics().unwrap();
                assert!(
                    metrics
                        .sum_by_name("pushdown_rows_pruned")
                        .unwrap()
                        .as_usize()
                        > 0,
                    "{metrics}"
                );
            }
            assert_eq!(
                plan.metrics()
                    .unwrap()
                    .sum_by_name("dynamic_filter_join_filters_attached")
                    .unwrap()
                    .as_usize(),
                1
            );
        }
        outputs.push(batches_to_sort_string(&output));
    }
    assert!(outputs.windows(2).all(|pair| pair[0] == pair[1]));
}

#[tokio::test]
async fn reader_filter_does_not_cross_fetch_limits() {
    for limit_filter in [false, true] {
        let mut outputs = Vec::new();
        for enabled in [false, true] {
            let session = Arc::new(SessionContext::new_with_config(
                SessionConfig::new().with_target_partitions(1),
            ));
            let (_file, scan) = parquet_probe((0..4).collect(), &session, 1);
            let probe = if limit_filter {
                filtered_probe(&scan).with_fetch(Some(1)).unwrap()
            } else {
                scan.with_fetch(Some(1)).unwrap()
            };
            let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int32, false)]));
            let build = memory_exec(vec![RecordBatch::try_new(
                schema,
                vec![Arc::new(Int32Array::from(vec![3]))],
            )
            .unwrap()]);
            let join = single_key_join_plans(build, probe, PartitionMode::Partitioned);
            let plan: Arc<dyn ExecutionPlan> = if enabled {
                PhysicalPlanner::default()
                    .apply_join_dynamic_filter(
                        Arc::new(join),
                        true,
                        session.copied_config().options(),
                    )
                    .unwrap()
            } else {
                Arc::new(join)
            };
            let output = collect(Arc::clone(&plan), session.task_ctx())
                .await
                .unwrap();
            outputs.push(row_count(&output));
            if enabled {
                assert_eq!(metric(&plan, "dynamic_filter_join_filters_skipped"), 1);
            }
        }
        assert_eq!(outputs, vec![0, 0]);
    }
}

#[tokio::test]
async fn reader_filter_does_not_cross_seeded_rand_probe_filter() {
    let mut outputs = Vec::new();
    for enabled in [false, true] {
        let mut config = SessionConfig::new()
            .with_target_partitions(1)
            .with_parquet_page_index_pruning(false);
        config.options_mut().execution.parquet.pushdown_filters = false;
        let session = Arc::new(SessionContext::new_with_config(config));

        // Four one-row groups make reader pruning observable in Rand's state. Without the
        // filter boundary, pruning keys 0-2 makes key 3 receive the first draw (0.619...)
        // instead of the fourth (0.263...), changing whether it passes rand(42) < 0.5.
        let (_file, scan) = parquet_probe((0..4).collect(), &session, 1);
        let key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("key", 0));
        let is_not_null: Arc<dyn PhysicalExpr> = Arc::new(IsNotNullExpr::new(Arc::clone(&key)));
        let random_below_half: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(RandExpr::new(42)),
            Operator::Lt,
            lit(0.5_f64),
        ));
        let predicate: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            is_not_null,
            Operator::And,
            random_below_half,
        ));
        let filter = Arc::new(CometFilterExec::from_datafusion(
            FilterExec::try_new(predicate, Arc::clone(&scan) as Arc<dyn ExecutionPlan>).unwrap(),
        ));

        let build_schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int32, false)]));
        let build = memory_exec(vec![RecordBatch::try_new(
            build_schema,
            vec![Arc::new(Int32Array::from(vec![3]))],
        )
        .unwrap()]);
        let join = single_key_join_plans(
            build,
            Arc::clone(&filter) as Arc<dyn ExecutionPlan>,
            PartitionMode::Partitioned,
        );
        let plan: Arc<dyn ExecutionPlan> = if enabled {
            PhysicalPlanner::default()
                .apply_join_dynamic_filter(Arc::new(join), true, session.copied_config().options())
                .unwrap()
        } else {
            Arc::new(join)
        };
        let batches = collect(Arc::clone(&plan), session.task_ctx())
            .await
            .unwrap();
        let probe_keys = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect::<Vec<_>>();
        outputs.push(probe_keys);

        if enabled {
            let dynamic_metric = |name| {
                plan.metrics()
                    .and_then(|metrics| metrics.sum_by_name(name))
                    .map_or(0, |value| value.as_usize())
            };
            assert_eq!(dynamic_metric("dynamic_filter_join_filters_attached"), 0);
            assert_eq!(dynamic_metric("dynamic_filter_join_filters_skipped"), 1);
            assert_eq!(dynamic_metric("dynamic_filter_join_rows_evaluated"), 1);
            assert_eq!(dynamic_metric("dynamic_filter_join_rows_pruned"), 0);
            assert_eq!(pruning_metric(&scan, "row_groups_pruned_statistics"), 0);
            assert_eq!(filter.metrics().unwrap().output_rows().unwrap(), 1);
        }
    }
    assert_eq!(outputs, vec![vec![3], vec![3]]);
}

fn two_batch_build() -> Arc<dyn ExecutionPlan> {
    let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int32, false)]));
    memory_exec(
        [150, 250]
            .into_iter()
            .map(|key| {
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(Int32Array::from(vec![key]))],
                )
                .unwrap()
            })
            .collect(),
    )
}

fn pruning_metric(plan: &Arc<DataSourceExec>, name: &str) -> usize {
    let metrics = plan.metrics().unwrap();
    let Some(value) = metrics.sum_by_name(name) else {
        return 0;
    };
    let MetricValue::PruningMetrics {
        pruning_metrics, ..
    } = value
    else {
        panic!("expected pruning metric {name}: {metrics}");
    };
    pruning_metrics.pruned()
}

async fn run_parquet_join(values: Vec<i32>, enabled: bool) -> (usize, usize, usize, usize, usize) {
    let mut config = SessionConfig::new()
        .with_target_partitions(1)
        .with_parquet_page_index_pruning(false);
    // Isolate row-group pruning. The residual batch filter remains responsible
    // for membership filtering after the reader applies conservative statistics.
    config.options_mut().execution.parquet.pushdown_filters = false;
    let session = Arc::new(SessionContext::new_with_config(config));
    let (_file, scan) = parquet_probe(values, &session, 100);
    let filter = filtered_probe(&scan);
    let probe = Arc::clone(&filter) as Arc<dyn ExecutionPlan>;
    let join = single_key_join_plans(two_batch_build(), probe, PartitionMode::Partitioned);
    let plan: Arc<dyn ExecutionPlan> = if enabled {
        PhysicalPlanner::default()
            .apply_join_dynamic_filter(Arc::new(join), true, session.copied_config().options())
            .unwrap()
    } else {
        Arc::new(join)
    };
    let output = collect(Arc::clone(&plan), session.task_ctx())
        .await
        .unwrap();
    let attached = plan
        .metrics()
        .and_then(|metrics| metrics.sum_by_name("dynamic_filter_join_filters_attached"))
        .map_or(0, |metric| metric.as_usize());
    (
        row_count(&output),
        pruning_metric(&scan, "row_groups_pruned_statistics"),
        scan.metrics()
            .unwrap()
            .sum_by_name("bytes_scanned")
            .unwrap()
            .as_usize(),
        attached,
        filter.metrics().unwrap().output_rows().unwrap_or_default(),
    )
}

#[tokio::test]
async fn broadcast_filter_reaches_parquet_reader_after_complete_build() {
    let mut config = SessionConfig::new()
        .with_target_partitions(1)
        .with_parquet_page_index_pruning(false);
    config.options_mut().execution.parquet.pushdown_filters = false;
    let session = Arc::new(SessionContext::new_with_config(config));
    let (_file, scan) = parquet_probe((0..400).collect(), &session, 100);
    let join = single_key_join_plans(
        two_batch_build(),
        filtered_probe(&scan),
        PartitionMode::Partitioned,
    );
    let wrapper =
        DynamicFilterJoinExec::new(&join, session.copied_config().options().as_ref().clone())
            .unwrap();
    let runtime = wrapper.build_runtime_join().unwrap();
    assert!(runtime.reader_filter_attached);
    let consumer = runtime
        .join
        .right()
        .downcast_ref::<DynamicFilterExec>()
        .unwrap();
    let filter = consumer.children()[0]
        .downcast_ref::<CometFilterExec>()
        .unwrap();
    let reader = filter.input().downcast_ref::<DataSourceExec>().unwrap();
    let (_, source, wrapped) =
        crate::execution::operators::dynamic_filter::parquet_reader::concrete_parquet_source(
            reader,
        )
        .unwrap();
    // Attaching the reader filter keeps the read-error context of a native Parquet scan.
    assert!(wrapped);
    let reader_filter = source.filter().unwrap();
    let reader_filter = find_dynamic_filter(&reader_filter).unwrap();
    let join_filter = produced_join_filter(&runtime.join);
    assert_eq!(
        reader_filter.expression_id().unwrap(),
        join_filter.expression_id().unwrap()
    );
    let reader_keys = reader_filter.children();
    assert_eq!(reader_keys.len(), 1);
    let remapped_key = reader_keys[0].downcast_ref::<Column>().unwrap();
    assert_eq!(remapped_key.name(), "key");
    assert_eq!(remapped_key.index(), 1);

    let (disabled_rows, _, disabled_bytes, _, disabled_filter_rows) =
        run_parquet_join((0..400).collect(), false).await;
    let (enabled_rows, enabled_pruned, enabled_bytes, attached, enabled_filter_rows) =
        run_parquet_join((0..400).collect(), true).await;
    assert_eq!(disabled_rows, 2);
    assert_eq!(enabled_rows, disabled_rows);
    assert_eq!(enabled_pruned, 2);
    assert!(
        enabled_bytes < disabled_bytes,
        "reader filter should avoid data reads: enabled={enabled_bytes}, disabled={disabled_bytes}"
    );
    assert_eq!(attached, 1);
    assert_eq!(disabled_filter_rows, 400);
    assert_eq!(enabled_filter_rows, 200);

    // Every row group's bounds span both build keys, so the same attached
    // filter is safe but cannot avoid I/O on this deliberately poor layout.
    let mut unclustered = Vec::with_capacity(400);
    for group in 0..4 {
        unclustered.extend(0..50);
        unclustered.extend(350..400);
        if group == 0 {
            unclustered[group * 100 + 1] = 150;
            unclustered[group * 100 + 51] = 250;
        }
    }
    let (
        unclustered_disabled_rows,
        _,
        unclustered_disabled_bytes,
        _,
        unclustered_disabled_filter_rows,
    ) = run_parquet_join(unclustered.clone(), false).await;
    let (
        unclustered_enabled_rows,
        unclustered_pruned,
        unclustered_enabled_bytes,
        attached,
        unclustered_enabled_filter_rows,
    ) = run_parquet_join(unclustered, true).await;
    assert_eq!(unclustered_enabled_rows, 2);
    assert_eq!(unclustered_enabled_rows, unclustered_disabled_rows);
    assert_eq!(unclustered_pruned, 0);
    assert_eq!(unclustered_enabled_bytes, unclustered_disabled_bytes);
    assert_eq!(attached, 1);
    assert_eq!(unclustered_disabled_filter_rows, 400);
    assert_eq!(unclustered_enabled_filter_rows, 400);
}

fn limited_session(bytes: usize) -> (SessionContext, Arc<dyn MemoryPool>) {
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(bytes));
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&pool))
        .build_arc()
        .unwrap();
    (
        SessionContext::new_with_config_rt(SessionConfig::new(), runtime),
        pool,
    )
}

#[tokio::test]
async fn runtime_domains_release_with_streams_while_plans_remain_alive() {
    for mode in [PartitionMode::Partitioned, PartitionMode::CollectLeft] {
        for finish in [
            "eof",
            "cancel_before_poll",
            "cancel_after_output",
            "build_error",
        ] {
            let (session, pool) = limited_session(if finish == "build_error" {
                1
            } else {
                8 * 1024 * 1024
            });
            // Sparse keys and more than 150 distinct values require the map
            // strategy even without the IN-list override.
            let join = single_key_join(
                Arc::new(Int64Array::from_iter_values(
                    (0..4096).map(|i| i * 1_000_003),
                )),
                Arc::new(Int64Array::from(vec![0, 1])),
                mode,
            );
            let plan = DynamicFilterJoinExec::new(&join, ConfigOptions::default()).unwrap();
            let producer = plan.build_runtime_join().unwrap();
            let predicate = Arc::downgrade(&produced_join_filter(&producer.join));
            let mut stream = plan
                .execute_runtime_join(producer.join, 0, session.task_ctx())
                .unwrap();
            assert!(predicate.upgrade().is_some());

            match finish {
                "cancel_before_poll" => drop(stream),
                "build_error" => {
                    assert!(stream.next().await.unwrap().is_err());
                    assert!(stream.next().await.is_none());
                }
                _ => {
                    assert_eq!(stream.next().await.unwrap().unwrap().num_rows(), 1);
                    assert!(pool.reserved() > 0);
                    assert!(predicate.upgrade().is_some());
                    if finish == "eof" {
                        assert!(stream.next().await.is_none());
                        // Retain the exhausted stream as well as the plan.
                        assert_eq!(pool.reserved(), 0);
                        assert!(predicate.upgrade().is_none());
                    } else {
                        drop(stream);
                    }
                    let metrics = plan.metrics().unwrap();
                    assert_eq!(metrics.output_rows(), Some(1));
                    assert_eq!(
                        metrics
                            .sum_by_name("dynamic_filter_join_rows_pruned")
                            .unwrap()
                            .as_usize(),
                        1
                    );
                }
            }
            // The accumulator also owns this predicate. A zero reservation
            // alone would miss the old plan-owned, unaccounted map retention.
            assert_eq!(pool.reserved(), 0, "{mode:?}: {finish}");
            assert!(predicate.upgrade().is_none(), "{mode:?}: {finish}");
            assert!(plan.template.dynamic_expressions_produced().is_empty());
        }
    }
}

fn expression_nodes(expr: &Arc<dyn PhysicalExpr>) -> usize {
    1 + expr
        .children()
        .into_iter()
        .map(expression_nodes)
        .sum::<usize>()
}

#[tokio::test]
async fn duplicate_heavy_builds_do_not_materialize_unreserved_inlists() {
    for mode in [PartitionMode::Partitioned, PartitionMode::CollectLeft] {
        let (session, pool) = limited_session(1024 * 1024);
        let join = single_key_join(
            Arc::new(Int8Array::from(vec![1; 65_536])),
            Arc::new(Int8Array::from(vec![1, 2])),
            mode,
        );
        let config = session.copied_config();
        let configured_limit = config
            .options()
            .optimizer
            .hash_join_inlist_pushdown_max_size;
        assert!(configured_limit > 0);
        let plan = DynamicFilterJoinExec::new(&join, config.options().as_ref().clone()).unwrap();
        let producer = plan.build_runtime_join().unwrap();
        let predicate = Arc::downgrade(&produced_join_filter(&producer.join));
        let mut stream = plan
            .execute_runtime_join(producer.join, 0, session.task_ctx())
            .unwrap();
        let mut rows = stream.next().await.unwrap().unwrap().num_rows();
        {
            let predicate = predicate.upgrade().unwrap();
            let current = predicate.current().unwrap();
            // Bound the published expression, rather than relying on pool
            // reservations, which do not account for IN-list construction.
            assert!(expression_nodes(&current) < 32);
        }
        while let Some(batch) = stream.next().await {
            rows += batch.unwrap().num_rows();
        }
        assert_eq!(rows, 65_536, "duplicate build rows must still join");
        assert_eq!(pool.reserved(), 0);
        assert!(predicate.upgrade().is_none());
        assert_eq!(
            session
                .copied_config()
                .options()
                .optimizer
                .hash_join_inlist_pushdown_max_size,
            configured_limit,
            "the execution override must not change the session"
        );
        assert_eq!(
            plan.metrics()
                .unwrap()
                .sum_by_name("dynamic_filter_join_rows_pruned")
                .unwrap()
                .as_usize(),
            1
        );
    }
}

#[tokio::test]
async fn executions_and_resets_have_independent_producers() {
    for mode in [PartitionMode::Partitioned, PartitionMode::CollectLeft] {
        let (session, pool) = limited_session(1024 * 1024);
        let join = single_key_join(
            Arc::new(Int64Array::from(vec![5])),
            Arc::new(Int64Array::from(vec![5, 90])),
            mode,
        );
        let plan = Arc::new(DynamicFilterJoinExec::new(&join, ConfigOptions::default()).unwrap());
        let first = plan.build_runtime_join().unwrap();
        let first_filter = Arc::downgrade(&produced_join_filter(&first.join));
        let second = plan.build_runtime_join().unwrap();
        let second_filter = Arc::downgrade(&produced_join_filter(&second.join));
        assert!(!first_filter.ptr_eq(&second_filter));
        let mut first = plan
            .execute_runtime_join(first.join, 0, session.task_ctx())
            .unwrap();
        let mut second = plan
            .execute_runtime_join(second.join, 0, session.task_ctx())
            .unwrap();
        assert_eq!(first.next().await.unwrap().unwrap().num_rows(), 1);
        assert_eq!(second.next().await.unwrap().unwrap().num_rows(), 1);
        drop(first);
        assert!(first_filter.upgrade().is_none());
        assert!(second_filter.upgrade().is_some());
        assert!(pool.reserved() > 0);
        assert!(second.next().await.is_none());
        assert!(second_filter.upgrade().is_none());
        assert_eq!(pool.reserved(), 0);

        let reset = Arc::clone(&plan).reset_state().unwrap();
        assert_eq!(
            row_count(&collect(reset, session.task_ctx()).await.unwrap()),
            1
        );
        let replacement = single_key_join(
            Arc::new(Int64Array::from(vec![90])),
            Arc::new(Int64Array::from(vec![5, 90])),
            mode,
        );
        let rewritten = Arc::clone(&plan)
            .replace_children(
                vec![
                    Arc::clone(replacement.left()),
                    Arc::clone(replacement.right()),
                ],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
            .unwrap();
        let output = collect(rewritten, session.task_ctx()).await.unwrap();
        assert_eq!(row_count(&output), 1);
        assert_eq!(
            output[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            90
        );
        assert_eq!(pool.reserved(), 0);
    }
}

#[tokio::test]
async fn child_replacement_rechecks_join_key_types() {
    let session = SessionContext::new();
    for mode in [PartitionMode::Partitioned, PartitionMode::CollectLeft] {
        let join = plain_join()
            .builder()
            .with_partition_mode(mode)
            .build()
            .unwrap();
        let plan = Arc::new(
            DynamicFilterJoinExec::try_new(&join, &ConfigOptions::default())
                .unwrap()
                .unwrap(),
        );
        for (key_type, supported) in [
            (DataType::Int64, true),
            (DataType::Float64, false),
            (DataType::Utf8, false),
        ] {
            let rewritten = Arc::clone(&plan)
                .replace_children(
                    vec![
                        input(vec![Some(90)], &key_type, 1),
                        input(vec![Some(5), Some(90)], &key_type, 0),
                    ],
                    ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
                )
                .unwrap();
            assert_eq!(rewritten.is::<DynamicFilterJoinExec>(), supported);
            if !supported {
                assert!(rewritten
                    .downcast_ref::<HashJoinExec>()
                    .unwrap()
                    .dynamic_expressions_produced()
                    .is_empty());
            }
            let output = collect(Arc::clone(&rewritten), session.task_ctx())
                .await
                .unwrap();
            assert_eq!(row_count(&output), 1);
            if supported {
                assert_eq!(metric(&rewritten, "dynamic_filter_join_rows_pruned"), 1);
                let reset = rewritten.reset_state().unwrap();
                assert!(reset.is::<DynamicFilterJoinExec>());
                let reset_output = collect(Arc::clone(&reset), session.task_ctx())
                    .await
                    .unwrap();
                assert_eq!(row_count(&reset_output), 1);
                assert_eq!(metric(&reset, "dynamic_filter_join_rows_pruned"), 1);
            }
        }
    }
}

#[test]
fn child_replacement_rechecks_native_partition_counts() {
    for mode in [PartitionMode::Partitioned, PartitionMode::CollectLeft] {
        let join = plain_join()
            .builder()
            .with_partition_mode(mode)
            .build()
            .unwrap();
        let plan = Arc::new(
            DynamicFilterJoinExec::try_new(&join, &ConfigOptions::default())
                .unwrap()
                .unwrap(),
        );
        for replace_build in [false, true] {
            let schema = if replace_build {
                join.left().schema()
            } else {
                join.right().schema()
            };
            let two_partitions: Arc<dyn ExecutionPlan> = MemorySourceConfig::try_new_exec(
                &[
                    vec![RecordBatch::new_empty(Arc::clone(&schema))],
                    vec![RecordBatch::new_empty(Arc::clone(&schema))],
                ],
                schema,
                None,
            )
            .unwrap();
            let children = if replace_build {
                vec![two_partitions, Arc::clone(join.right())]
            } else {
                vec![Arc::clone(join.left()), two_partitions]
            };
            let rewritten = Arc::clone(&plan)
                .replace_children(
                    children,
                    ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
                )
                .unwrap();
            assert!(rewritten
                .downcast_ref::<HashJoinExec>()
                .unwrap()
                .dynamic_expressions_produced()
                .is_empty());
        }
    }
}

#[test]
fn runtime_filter_is_visible_to_expression_visitors() {
    let wrapper = DynamicFilterJoinExec::try_new(&plain_join(), &ConfigOptions::default())
        .unwrap()
        .unwrap();
    let runtime = wrapper.build_runtime_join().unwrap();
    let predicate = produced_join_filter(&runtime.join);
    let consumer = runtime.join.right();
    let mut consumer_expression_ids = Vec::new();
    consumer
        .apply_expressions(&mut |expression| {
            consumer_expression_ids.push(expression.expression_id());
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
    assert_eq!(
        consumer_expression_ids,
        vec![Some(predicate.expression_id().unwrap())]
    );
    assert_eq!(
        consumer
            .apply_expressions(&mut |_| Ok(TreeNodeRecursion::Stop))
            .unwrap(),
        TreeNodeRecursion::Stop
    );
    assert!(consumer.dynamic_expressions_produced().is_empty());
    assert!(wrapper.dynamic_expressions_produced().is_empty());

    let mut join_key_count = 0;
    wrapper
        .apply_expressions(&mut |expression| {
            assert!(expression.expression_id().is_none());
            join_key_count += 1;
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
    assert_eq!(join_key_count, 2);
}

#[test]
fn wrapper_preserves_join_statistics_and_distribution() {
    for mode in [PartitionMode::Partitioned, PartitionMode::CollectLeft] {
        let join = plain_join()
            .builder()
            .with_partition_mode(mode)
            .build()
            .unwrap();
        let wrapper = DynamicFilterJoinExec::try_new(&join, &ConfigOptions::default())
            .unwrap()
            .unwrap();
        for partition in [None, Some(0)] {
            let context = StatisticsContext::new();
            let args = StatisticsArgs::new().with_partition(partition);
            let expected = context.compute(&join, &args).unwrap();
            let actual = context.compute(&wrapper, &args).unwrap();
            assert!(expected.num_rows.get_value().is_some());
            assert_eq!(actual, expected, "{mode:?}: {partition:?}");
        }

        let expected = join.input_distribution_requirements();
        let actual = wrapper.input_distribution_requirements();
        assert_eq!(
            actual.per_child_distributions().len(),
            expected.per_child_distributions().len()
        );
        for (actual, expected) in actual
            .per_child_distributions()
            .zip(expected.per_child_distributions())
        {
            match (actual, expected) {
                (Distribution::SinglePartition, Distribution::SinglePartition)
                | (Distribution::UnspecifiedDistribution, Distribution::UnspecifiedDistribution) => {
                }
                (Distribution::KeyPartitioned(actual), Distribution::KeyPartitioned(expected)) => {
                    assert_eq!(actual, expected);
                }
                _ => panic!("distribution changed: {expected:?} -> {actual:?}"),
            }
        }
        let schema = join.right().schema();
        let two_partitions = MemorySourceConfig::try_new_exec(
            &[
                vec![RecordBatch::new_empty(Arc::clone(&schema))],
                vec![RecordBatch::new_empty(Arc::clone(&schema))],
            ],
            schema,
            None,
        )
        .unwrap();
        let candidate_children = [join.left().as_ref(), two_partitions.as_ref()];
        let expected_unsatisfied = expected
            .unsatisfied_co_partitioned_children(join.name(), &candidate_children)
            .unwrap();
        let actual_unsatisfied = actual
            .unsatisfied_co_partitioned_children(wrapper.name(), &candidate_children)
            .unwrap();
        assert_eq!(actual_unsatisfied, expected_unsatisfied);
        assert_eq!(
            actual_unsatisfied,
            if matches!(mode, PartitionMode::Partitioned) {
                vec![0, 1]
            } else {
                vec![]
            }
        );
    }
}

fn chain_join(
    build: Arc<dyn ExecutionPlan>,
    probe: Arc<dyn ExecutionPlan>,
    build_key: usize,
    probe_key: usize,
) -> HashJoinExec {
    let left = Arc::new(Column::new(
        build.schema().field(build_key).name(),
        build_key,
    ));
    let right = Arc::new(Column::new(
        probe.schema().field(probe_key).name(),
        probe_key,
    ));
    HashJoinExec::try_new(
        build,
        probe,
        vec![(left, right)],
        None,
        &JoinType::Inner,
        None,
        PartitionMode::Partitioned,
        NullEquality::NullEqualsNothing,
        false,
    )
    .unwrap()
}

#[tokio::test]
async fn ancestor_filter_prunes_before_intermediate_join_and_keeps_metric_owners() {
    use datafusion_comet_operators::CometProjectionExec;
    let ctx = SessionContext::new();
    let fact = input(
        vec![Some(0), Some(1), Some(2), Some(2), Some(3), None],
        &DataType::Int32,
        0,
    );
    let dimension = input(
        vec![Some(0), Some(1), Some(2), Some(2), Some(3)],
        &DataType::Int32,
        0,
    );
    let ancestor_build = input(vec![Some(2), Some(2)], &DataType::Int32, 0);
    let inner = chain_join(dimension, fact, 0, 0);
    let inner = Arc::new(
        DynamicFilterJoinExec::try_new(&inner, ctx.copied_config().options())
            .unwrap()
            .unwrap(),
    );
    let projection = Arc::new(CometProjectionExec::from_datafusion(
        ProjectionExec::try_new(
            vec![
                (
                    Arc::new(Column::new("payload", 3)) as Arc<dyn PhysicalExpr>,
                    "payload".into(),
                ),
                (
                    Arc::new(Column::new("key", 2)) as Arc<dyn PhysicalExpr>,
                    "key".into(),
                ),
            ],
            Arc::clone(&inner) as Arc<dyn ExecutionPlan>,
        )
        .unwrap(),
    ));
    let outer = chain_join(
        ancestor_build,
        Arc::clone(&projection) as Arc<dyn ExecutionPlan>,
        0,
        1,
    );
    let expected = collect(
        Arc::new(outer.builder().reset_state().build().unwrap()),
        ctx.task_ctx(),
    )
    .await
    .unwrap();
    assert_eq!(row_count(&expected), 8);
    // Start fresh metric owners after executing the ordinary reference plan.
    let before_inner = inner.metrics().unwrap().output_rows().unwrap_or(0);
    let before_projection = projection.metrics().unwrap().output_rows().unwrap_or(0);
    let outer = Arc::new(
        DynamicFilterJoinExec::try_new(&outer, ctx.copied_config().options())
            .unwrap()
            .unwrap(),
    ) as Arc<dyn ExecutionPlan>;
    for execution in 1..=2 {
        let actual = collect(Arc::clone(&outer), ctx.task_ctx()).await.unwrap();
        assert_eq!(
            batches_to_sort_string(&actual),
            batches_to_sort_string(&expected)
        );
        assert_eq!(
            metric(&outer, "dynamic_filter_early_rows_evaluated"),
            6 * execution
        );
        assert_eq!(
            metric(&outer, "dynamic_filter_early_rows_pruned"),
            4 * execution
        );
        assert_eq!(
            inner.metrics().unwrap().output_rows().unwrap(),
            before_inner + 4 * execution
        );
        assert_eq!(
            projection.metrics().unwrap().output_rows().unwrap(),
            before_projection + 4 * execution
        );
    }
}

#[tokio::test]
async fn early_filter_preserves_probe_limit_selection() {
    use datafusion::physical_plan::limit::LocalLimitExec;
    let ctx = SessionContext::new();
    let fact = Arc::new(LocalLimitExec::new(
        input(vec![Some(0), Some(1), Some(2)], &DataType::Int32, 0),
        2,
    ));
    let dimension = input(vec![Some(0), Some(1), Some(2)], &DataType::Int32, 0);
    let inner = chain_join(dimension, fact, 0, 0);
    let inner = Arc::new(
        DynamicFilterJoinExec::try_new(&inner, ctx.copied_config().options())
            .unwrap()
            .unwrap(),
    );
    let outer = chain_join(input(vec![Some(2)], &DataType::Int32, 0), inner, 0, 2);
    let expected = collect(
        Arc::new(outer.builder().reset_state().build().unwrap()),
        ctx.task_ctx(),
    )
    .await
    .unwrap();
    let outer = Arc::new(
        DynamicFilterJoinExec::try_new(&outer, ctx.copied_config().options())
            .unwrap()
            .unwrap(),
    ) as Arc<dyn ExecutionPlan>;
    let actual = collect(Arc::clone(&outer), ctx.task_ctx()).await.unwrap();
    assert_eq!(row_count(&expected), 0);
    assert_eq!(row_count(&actual), 0);
    // The early consumer sees exactly the two already-selected rows.
    assert_eq!(metric(&outer, "dynamic_filter_early_rows_evaluated"), 2);
    assert_eq!(metric(&outer, "dynamic_filter_early_rows_pruned"), 2);
}

#[tokio::test]
async fn early_filter_does_not_hide_computed_projection_errors() {
    use datafusion_comet_operators::CometProjectionExec;
    let ctx = SessionContext::new();
    let inner = chain_join(
        input(vec![Some(0), Some(2)], &DataType::Int32, 0),
        input(vec![Some(0), Some(2)], &DataType::Int32, 0),
        0,
        0,
    );
    let inner = Arc::new(
        DynamicFilterJoinExec::try_new(&inner, ctx.copied_config().options())
            .unwrap()
            .unwrap(),
    );
    let projection = Arc::new(CometProjectionExec::from_datafusion(
        ProjectionExec::try_new(
            vec![
                (
                    Arc::new(BinaryExpr::new(
                        lit(10i32),
                        Operator::Divide,
                        Arc::new(Column::new("key", 2)),
                    )) as Arc<dyn PhysicalExpr>,
                    "quotient".into(),
                ),
                (
                    Arc::new(Column::new("key", 2)) as Arc<dyn PhysicalExpr>,
                    "key".into(),
                ),
            ],
            inner,
        )
        .unwrap(),
    ));
    let outer = chain_join(input(vec![Some(2)], &DataType::Int32, 0), projection, 0, 1);
    for enabled in [false, true] {
        let plan = PhysicalPlanner::default()
            .apply_join_dynamic_filter(
                Arc::new(outer.builder().reset_state().build().unwrap()),
                enabled,
                ctx.copied_config().options(),
            )
            .unwrap();
        let error = collect(plan, ctx.task_ctx()).await.unwrap_err();
        assert!(error.to_string().to_lowercase().contains("zero"), "{error}");
    }
}

#[test]
fn early_filter_stops_at_build_columns_and_join_residuals() {
    use super::super::early::place_early_filter;
    use datafusion::physical_plan::joins::utils::JoinFilter;
    let config = ConfigOptions::default();
    let metrics = ExecutionPlanMetricsSet::new();
    let inner = plain_join();
    let wrapped = Arc::new(
        DynamicFilterJoinExec::try_new(&inner, &config)
            .unwrap()
            .unwrap(),
    ) as Arc<dyn ExecutionPlan>;
    // Column 1 belongs to this intermediate join's build; do not filter its probe.
    let predicate = Arc::new(DynamicFilterPhysicalExpr::new(
        vec![Arc::new(Column::new("key", 1))],
        lit(true),
    ));
    assert!(Arc::ptr_eq(
        &wrapped,
        &place_early_filter(&wrapped, predicate, &metrics, true).unwrap()
    ));
    let filtered = inner
        .builder()
        .with_filter(Some(JoinFilter::new(
            lit(true),
            vec![],
            Arc::new(Schema::empty()),
        )))
        .build()
        .unwrap();
    let wrapped = Arc::new(
        DynamicFilterJoinExec::try_new(&filtered, &config)
            .unwrap()
            .unwrap(),
    ) as Arc<dyn ExecutionPlan>;
    let predicate = Arc::new(DynamicFilterPhysicalExpr::new(
        vec![Arc::new(Column::new("key", 2))],
        lit(true),
    ));
    assert!(Arc::ptr_eq(
        &wrapped,
        &place_early_filter(&wrapped, predicate, &metrics, true).unwrap()
    ));
}

#[tokio::test]
async fn early_consumers_release_ancestor_domains_when_cancelled() {
    for after_output in [false, true] {
        let (session, pool) = limited_session(8 * 1024 * 1024);
        let inner = chain_join(
            input((0..4096).map(Some).collect(), &DataType::Int32, 0),
            input((0..4096).map(Some).collect(), &DataType::Int32, 0),
            0,
            0,
        );
        let inner = Arc::new(DynamicFilterJoinExec::new(&inner, ConfigOptions::default()).unwrap());
        let outer = chain_join(
            input(vec![Some(3)], &DataType::Int32, 0),
            Arc::clone(&inner) as Arc<dyn ExecutionPlan>,
            0,
            2,
        );
        let outer = DynamicFilterJoinExec::new(&outer, ConfigOptions::default()).unwrap();
        let runtime = outer.build_runtime_join().unwrap();
        let predicate = Arc::downgrade(&produced_join_filter(&runtime.join));
        let final_consumer = runtime
            .join
            .right()
            .downcast_ref::<DynamicFilterExec>()
            .unwrap();
        let intermediate = final_consumer
            .input
            .downcast_ref::<DynamicFilterJoinExec>()
            .unwrap();
        let early_consumer = intermediate
            .template
            .right()
            .downcast_ref::<DynamicFilterExec>()
            .unwrap();
        let early_predicate = Arc::downgrade(&early_consumer.predicate);
        let mut stream = outer
            .execute_runtime_join(runtime.join, 0, session.task_ctx())
            .unwrap();
        assert!(predicate.upgrade().is_some());
        if after_output {
            loop {
                if stream.next().await.unwrap().unwrap().num_rows() > 0 {
                    break;
                }
            }
            assert!(pool.reserved() > 0);
            assert!(
                outer
                    .metrics()
                    .unwrap()
                    .sum_by_name("dynamic_filter_early_rows_pruned")
                    .unwrap()
                    .as_usize()
                    > 0
            );
        }
        drop(stream);
        assert_eq!(pool.reserved(), 0);
        assert!(predicate.upgrade().is_none());
        assert!(early_predicate.upgrade().is_none());
        assert!(inner.template.dynamic_expressions_produced().is_empty());
        assert!(outer.template.dynamic_expressions_produced().is_empty());
    }
}

#[tokio::test]
async fn nullable_unselective_ancestor_bypasses_above_inferred_null_checks() {
    let ctx = SessionContext::new();
    // Every decoded batch has a null FK, as in nullable fact-table keys. Null
    // rejection must belong to Spark's inferred filter, not the adaptation sample.
    let fact = input(
        vec![
            Some(0),
            None,
            Some(1),
            None,
            Some(2),
            None,
            Some(3),
            None,
            Some(4),
            None,
        ],
        &DataType::Int32,
        0,
    );
    let checked = Arc::new(CometFilterExec::from_datafusion(
        FilterExec::try_new(
            Arc::new(IsNotNullExpr::new(Arc::new(Column::new("key", 0)))),
            fact,
        )
        .unwrap()
        .with_batch_size(1)
        .unwrap(),
    ));
    let inner = chain_join(
        input((0..5).map(Some).collect(), &DataType::Int32, 0),
        checked,
        0,
        0,
    );
    let inner = Arc::new(
        DynamicFilterJoinExec::try_new(&inner, ctx.copied_config().options())
            .unwrap()
            .unwrap(),
    );
    let outer = chain_join(
        input((0..5).map(Some).collect(), &DataType::Int32, 0),
        inner,
        0,
        2,
    );
    let expected = collect(
        Arc::new(outer.builder().reset_state().build().unwrap()),
        ctx.task_ctx(),
    )
    .await
    .unwrap();
    let outer = Arc::new(
        DynamicFilterJoinExec::try_new(&outer, ctx.copied_config().options())
            .unwrap()
            .unwrap(),
    ) as Arc<dyn ExecutionPlan>;
    let actual = collect(Arc::clone(&outer), ctx.task_ctx()).await.unwrap();
    assert_eq!(
        batches_to_sort_string(&actual),
        batches_to_sort_string(&expected)
    );
    assert_eq!(row_count(&actual), 5);
    assert_eq!(metric(&outer, "dynamic_filter_early_rows_evaluated"), 2);
    assert_eq!(metric(&outer, "dynamic_filter_early_rows_pruned"), 0);
    assert_eq!(metric(&outer, "dynamic_filter_early_rows_bypassed"), 3);
}

#[test]
fn early_filter_stops_at_intermediate_join_fetch() {
    use super::super::early::place_early_filter;
    let config = ConfigOptions::default();
    let limited = plain_join().with_fetch(Some(1)).unwrap();
    let wrapped = Arc::new(
        DynamicFilterJoinExec::try_new(limited.downcast_ref::<HashJoinExec>().unwrap(), &config)
            .unwrap()
            .unwrap(),
    ) as Arc<dyn ExecutionPlan>;
    assert_eq!(wrapped.fetch(), Some(1));
    let predicate = Arc::new(DynamicFilterPhysicalExpr::new(
        vec![Arc::new(Column::new("key", 2))],
        lit(true),
    ));
    assert!(Arc::ptr_eq(
        &wrapped,
        &place_early_filter(&wrapped, predicate, &ExecutionPlanMetricsSet::new(), true).unwrap()
    ));
}

mod filtered_merge {
    use super::*;
    use crate::execution::operators::UnorderedInputExec;
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
    use datafusion::physical_plan::joins::{utils::JoinFilter, SortMergeJoinExec};
    use datafusion::physical_plan::sorts::sort::SortExec;
    use datafusion_comet_spark_expr::{Cast, EvalMode, SparkCastOptions};

    fn sorted() -> Arc<dyn ExecutionPlan> {
        Arc::new(SortExec::new(
            LexOrdering::from([PhysicalSortExpr::new_default(Arc::new(Column::new(
                "key", 0,
            )))]),
            input(
                vec![Some(1), Some(1), Some(1), Some(2), None],
                &DataType::Int32,
                0,
            ),
        ))
    }
    fn residual(widen: bool, divide: bool) -> JoinFilter {
        let l = Arc::new(Column::new("l", 0)) as Arc<dyn PhysicalExpr>;
        let r = Arc::new(Column::new("r", 1)) as Arc<dyn PhysicalExpr>;
        let operand = |e: Arc<dyn PhysicalExpr>| -> Arc<dyn PhysicalExpr> {
            if widen {
                Arc::new(Cast::new(
                    e,
                    DataType::Int64,
                    SparkCastOptions::new_without_timezone(EvalMode::Ansi),
                    None,
                    None,
                ))
            } else {
                e
            }
        };
        let rhs = if divide {
            Arc::new(BinaryExpr::new(Arc::clone(&r), Operator::Divide, l)) as Arc<dyn PhysicalExpr>
        } else {
            l
        };
        JoinFilter::new(
            Arc::new(BinaryExpr::new(operand(r), Operator::Lt, operand(rhs))),
            JoinFilter::build_column_indices(vec![1], vec![1]),
            Arc::new(Schema::new(vec![
                Field::new("l", DataType::Int32, false),
                Field::new("r", DataType::Int32, false),
            ])),
        )
    }
    fn merge(
        kind: JoinType,
        right: Arc<dyn ExecutionPlan>,
        filter: Option<JoinFilter>,
    ) -> SortMergeJoinExec {
        let right = if kind == JoinType::Inner {
            Arc::new(UnorderedInputExec::new(right))
        } else {
            right
        };
        let right_key = Arc::new(Column::new(right.schema().field(0).name(), 0));
        SortMergeJoinExec::try_new(
            sorted(),
            right,
            vec![(Arc::new(Column::new("key", 0)), right_key)],
            filter,
            kind,
            vec![Default::default()],
            NullEquality::NullEqualsNothing,
        )
        .unwrap()
        .with_projection((kind == JoinType::Inner).then_some(vec![1, 3]))
        .unwrap()
    }
    fn wrap(join: HashJoinExec) -> Arc<dyn ExecutionPlan> {
        Arc::new(
            DynamicFilterJoinExec::try_new(&join, &ConfigOptions::default())
                .unwrap()
                .unwrap()
                .with_merge_filtering(true),
        )
    }
    fn quantities(values: ArrayRef) -> Arc<dyn ExecutionPlan> {
        let keys = Arc::new(Int32Array::from(vec![1; values.len()])) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("item", keys), ("quantity", values)]).unwrap();
        let split = batch.num_rows().min(2);
        Arc::new(SortExec::new(
            LexOrdering::from([PhysicalSortExpr::new_default(Arc::new(Column::new(
                "item", 0,
            )))]),
            memory_exec(vec![
                batch.slice(0, split),
                batch.slice(split, batch.num_rows() - split),
            ]),
        ))
    }

    // Expected rows pruned for buffered <, <=, >, >= streamed. None means no bound.
    async fn check_bounds(
        streamed: ArrayRef,
        buffered: ArrayRef,
        expected_pruning: Option<[usize; 4]>,
    ) {
        let [lt, le, gt, ge] = expected_pruning.map_or([None; 4], |counts| counts.map(Some));
        let ctx = SessionContext::new();
        let column = |name, index, values: &ArrayRef| -> Arc<dyn PhysicalExpr> {
            let col = Arc::new(Column::new(name, index));
            if streamed.data_type() != buffered.data_type()
                && values.data_type() == &DataType::Int32
            {
                Arc::new(Cast::new(
                    col,
                    DataType::Int64,
                    SparkCastOptions::new_without_timezone(EvalMode::Ansi),
                    None,
                    None,
                ))
            } else {
                col
            }
        };
        let sales = column("sales", 0, &streamed);
        let stock = column("stock", 1, &buffered);
        for (op, reversed, pruned) in [
            (Operator::Lt, false, lt),
            (Operator::LtEq, false, le),
            (Operator::Gt, false, gt),
            (Operator::GtEq, false, ge),
            (Operator::Gt, true, lt),
            (Operator::GtEq, true, le),
            (Operator::Lt, true, gt),
            (Operator::LtEq, true, ge),
        ] {
            let (lhs, rhs) = if reversed {
                (&sales, &stock)
            } else {
                (&stock, &sales)
            };
            let filter = JoinFilter::new(
                Arc::new(BinaryExpr::new(Arc::clone(lhs), op, Arc::clone(rhs))),
                JoinFilter::build_column_indices(vec![1], vec![1]),
                Arc::new(Schema::new(vec![
                    Field::new("sales", streamed.data_type().clone(), true),
                    Field::new("stock", buffered.data_type().clone(), true),
                ])),
            );
            let key = || Arc::new(Column::new("item", 0)) as Arc<dyn PhysicalExpr>;
            let right = quantities(Arc::clone(&buffered));
            let join = SortMergeJoinExec::try_new(
                quantities(Arc::clone(&streamed)),
                Arc::clone(&right),
                vec![(key(), key())],
                Some(filter),
                JoinType::Inner,
                vec![Default::default()],
                NullEquality::NullEqualsNothing,
            )
            .unwrap();
            let outer = chain_join(
                input(vec![Some(1)], &DataType::Int32, 0),
                Arc::new(join),
                0,
                0,
            );
            let expected = collect(
                Arc::new(outer.builder().reset_state().build().unwrap()),
                ctx.task_ctx(),
            )
            .await
            .unwrap();
            let wrapped = wrap(outer);
            let result = collect(Arc::clone(&wrapped), ctx.task_ctx()).await.unwrap();
            assert_eq!(
                batches_to_sort_string(&result),
                batches_to_sort_string(&expected),
                "{lhs} {op} {rhs}"
            );
            assert_eq!(
                wrapped
                    .metrics()
                    .unwrap()
                    .sum_by_name("dynamic_filter_merge_rows_pruned")
                    .map(|m| m.as_usize()),
                pruned,
                "{lhs} {op} {rhs}, streamed {streamed:?}, buffered {buffered:?}"
            );
            if !streamed.is_empty() {
                assert!(metric(&wrapped, "dynamic_filter_early_rows_evaluated") > 0);
                // The unfiltered run also contributes to the shared sort metrics.
                assert_eq!(
                    right.metrics().unwrap().output_rows(),
                    Some(2 * buffered.len() - pruned.unwrap_or(0))
                );
            }
        }
    }

    #[tokio::test]
    async fn merge_bounds_use_complete_extrema_in_either_operand_order() {
        // Both extrema arrive in the second batch. Include equality at each end.
        let sales = Int32Array::from(vec![Some(0), None, Some(-2), Some(2), Some(2)]);
        let stock = Int32Array::from(vec![
            None,
            Some(-3),
            Some(-2),
            Some(1),
            Some(2),
            Some(3),
            Some(4),
        ]);
        for left in [DataType::Int32, DataType::Int64] {
            for right in [DataType::Int32, DataType::Int64] {
                check_bounds(
                    cast(&sales, &left).unwrap(),
                    cast(&stock, &right).unwrap(),
                    Some([4, 3, 3, 2]),
                )
                .await;
            }
        }
        // A total SMALLINT comparison permits the key filter alone.
        check_bounds(
            cast(&sales, &DataType::Int16).unwrap(),
            cast(&stock, &DataType::Int16).unwrap(),
            None,
        )
        .await;
    }

    #[tokio::test]
    async fn merge_bounds_respect_integer_limits() {
        let ints = || {
            Arc::new(Int32Array::from(vec![
                Some(i32::MIN),
                Some(0),
                Some(i32::MAX),
                None,
            ])) as ArrayRef
        };
        let longs = || {
            Arc::new(Int64Array::from(vec![
                Some(i64::MIN),
                Some(0),
                Some(i64::MAX),
                None,
            ])) as ArrayRef
        };
        for (value, buffered, pruned) in [
            (i64::MIN, longs(), [4, 3, 2, 1]),
            (i64::MAX, longs(), [2, 1, 4, 3]),
            (i64::from(i32::MIN), ints(), [4, 3, 2, 1]),
            (i64::from(i32::MAX), ints(), [2, 1, 4, 3]),
            (i64::MIN, ints(), [4, 4, 0, 0]),
            (i64::MAX, ints(), [0, 0, 4, 4]),
            (i64::from(i32::MIN) - 1, ints(), [4, 4, 0, 0]),
            (i64::from(i32::MAX) + 1, ints(), [0, 0, 4, 4]),
        ] {
            for values in [vec![Some(value), None, None], vec![None, None, Some(value)]] {
                check_bounds(
                    Arc::new(Int64Array::from(values)),
                    Arc::clone(&buffered),
                    Some(pruned),
                )
                .await;
            }
        }
    }

    #[tokio::test]
    async fn no_merge_bound_without_a_non_null_streamed_value() {
        for len in [0, 3] {
            check_bounds(
                Arc::new(Int64Array::from(vec![None; len])),
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Some([0; 4]),
            )
            .await;
        }
    }

    #[test]
    fn merge_filters_preserve_hidden_buffered_order() {
        let plan = Arc::new(merge(
            JoinType::Inner,
            sorted(),
            Some(residual(false, false)),
        )) as Arc<dyn ExecutionPlan>;
        let predicate = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::new(Column::new("payload", 0))],
            lit(true),
        ));
        let filtered =
            place_early_filter(&plan, predicate, &ExecutionPlanMetricsSet::new(), true).unwrap();
        let join = filtered.downcast_ref::<SortMergeJoinExec>().unwrap();
        let streamed = join.left().downcast_ref::<SortExec>().unwrap();
        let producer = streamed
            .input()
            .downcast_ref::<DynamicFilterExec>()
            .expect("key filter should sit below the streamed sort");
        assert!(producer.merge_bound.is_some());

        assert!(join.right().is::<UnorderedInputExec>());
        assert!(join.right().output_ordering().is_none());
        let buffered = join.right().children()[0];
        assert!(buffered.output_ordering().is_some());
        let sort = buffered.downcast_ref::<SortExec>().unwrap();
        assert!(sort.input().is::<DynamicFilterExec>());
    }

    #[tokio::test]
    async fn concurrent_probes_publish_separate_bounds_only_at_eof() {
        use super::super::super::early::place_early_filter;
        use futures::TryStreamExt;

        let ctx = SessionContext::new();
        let template = Arc::new(merge(
            JoinType::Inner,
            sorted(),
            Some(residual(false, false)),
        )) as Arc<dyn ExecutionPlan>;
        let runtime = |limit: i32| {
            let key = Arc::new(Column::new("payload", 0)) as Arc<dyn PhysicalExpr>;
            let predicate = Arc::new(DynamicFilterPhysicalExpr::new(
                vec![Arc::clone(&key)],
                lit(true),
            ));
            predicate
                .update(Arc::new(BinaryExpr::new(key, Operator::Eq, lit(limit))))
                .unwrap();
            let plan = place_early_filter(
                &template,
                Arc::clone(&predicate),
                &ExecutionPlanMetricsSet::new(),
                true,
            )
            .unwrap();
            let join = plan.downcast_ref::<SortMergeJoinExec>().unwrap();
            let input = join.left().downcast_ref::<SortExec>().unwrap().input();
            (
                input.execute(0, ctx.task_ctx()).unwrap(),
                Arc::clone(join.right()),
                predicate,
            )
        };
        let (mut first, a, _) = runtime(2_i32);
        let (mut second, b, _) = runtime(4_i32);
        // The first batch holds the protected payload 0. Its partial maximum
        // cannot rule out any buffered row, even if another probe finishes.
        assert_eq!(second.try_next().await.unwrap().unwrap().num_rows(), 1);
        while first.try_next().await.unwrap().is_some() {}
        assert_eq!(row_count(&collect(a, ctx.task_ctx()).await.unwrap()), 2);
        assert_eq!(
            row_count(&collect(Arc::clone(&b), ctx.task_ctx()).await.unwrap()),
            5
        );
        while second.try_next().await.unwrap().is_some() {}
        assert_eq!(row_count(&collect(b, ctx.task_ctx()).await.unwrap()), 4);

        let (mut cancelled, right, _) = runtime(2);
        assert!(cancelled.try_next().await.unwrap().is_some());
        drop(cancelled);
        assert_eq!(row_count(&collect(right, ctx.task_ctx()).await.unwrap()), 5);

        let (mut failed, right, predicate) = runtime(2);
        assert!(failed.try_next().await.unwrap().is_some());
        predicate.update(lit(1i32)).unwrap();
        assert!(failed.try_next().await.is_err());
        assert_eq!(row_count(&collect(right, ctx.task_ctx()).await.unwrap()), 5);
    }

    #[tokio::test]
    async fn residual_free_merge_filters_only_the_streamed_sort() {
        let ctx = SessionContext::new();
        let right = sorted();
        let join = merge(JoinType::Inner, Arc::clone(&right), None);
        let dim = input(vec![Some(0), Some(0), None], &DataType::Int32, 0);
        let wrapped = wrap(chain_join(dim, Arc::new(join), 0, 0));
        let result = collect(Arc::clone(&wrapped), ctx.task_ctx()).await.unwrap();
        assert_eq!(row_count(&result), 6);
        assert_eq!(metric(&wrapped, "dynamic_filter_early_rows_pruned"), 4);
        assert_eq!(right.metrics().unwrap().output_rows(), Some(5));
        assert!(wrapped
            .metrics()
            .unwrap()
            .sum_by_name("dynamic_filter_merge_rows_evaluated")
            .is_none());
    }

    #[tokio::test]
    async fn preserves_multiplicity_and_merge_metrics() {
        let ctx = SessionContext::new();
        let inner = Arc::new(merge(
            JoinType::Inner,
            sorted(),
            Some(residual(false, false)),
        )) as Arc<dyn ExecutionPlan>;
        let dim = input(vec![Some(2), Some(2), None], &DataType::Int32, 0);
        let outer = chain_join(dim, Arc::clone(&inner), 0, 0);
        let expected = collect(
            Arc::new(outer.builder().reset_state().build().unwrap()),
            ctx.task_ctx(),
        )
        .await
        .unwrap();
        assert_eq!(row_count(&expected), 4);
        let baseline = inner.metrics().unwrap().output_rows().unwrap();
        assert_eq!(baseline, 3);
        let wrapped = wrap(outer);
        for n in 1..=2 {
            let actual = collect(Arc::clone(&wrapped), ctx.task_ctx()).await.unwrap();
            assert_eq!(
                batches_to_sort_string(&actual),
                batches_to_sort_string(&expected)
            );
            assert_eq!(
                inner.metrics().unwrap().output_rows().unwrap(),
                baseline + 2 * n
            );
            // The first input batch has no match. Keep one row to force
            // the buffered sort to run, then retain payload 2 in batch two.
            assert_eq!(metric(&wrapped, "dynamic_filter_early_rows_pruned"), 3 * n);
            let sort = inner.downcast_ref::<SortMergeJoinExec>().unwrap().left();
            assert_eq!(sort.metrics().unwrap().output_rows(), Some(5 + 2 * n));
            let right = inner.downcast_ref::<SortMergeJoinExec>().unwrap().right();
            assert_eq!(right.metrics().unwrap().output_rows(), Some(5 + 2 * n));
        }
    }

    #[tokio::test]
    async fn pre_sort_filter_checks_late_batches_after_two_small_matches() {
        let ctx = SessionContext::new();
        let inner = Arc::new(merge(
            JoinType::Inner,
            sorted(),
            Some(residual(false, false)),
        )) as Arc<dyn ExecutionPlan>;
        // Payloads 0..3 fill two matching batches. Only the last batch is rejected.
        let dim = input((0..4).map(Some).collect(), &DataType::Int32, 0);
        let outer = wrap(chain_join(dim, Arc::clone(&inner), 0, 0));
        let out = collect(Arc::clone(&outer), ctx.task_ctx()).await.unwrap();
        assert_eq!(row_count(&out), 3);
        let sort = inner.downcast_ref::<SortMergeJoinExec>().unwrap().left();
        assert_eq!(sort.metrics().unwrap().output_rows(), Some(4));
        assert_eq!(metric(&outer, "dynamic_filter_early_rows_pruned"), 1);
    }

    #[tokio::test]
    async fn stacks_ancestor_filters_across_a_widening_comparison() {
        let ctx = SessionContext::new();
        // A retained payload of 1 produces an extra merge match, which
        // the downstream hash join must reject. Payload 0 produces none.
        for (first_payload, merge_rows) in [(0, 2), (1, 3)] {
            let inner = Arc::new(merge(
                JoinType::Inner,
                sorted(),
                Some(residual(true, false)),
            )) as Arc<dyn ExecutionPlan>;
            let first = wrap(chain_join(
                input(vec![Some(2), Some(3)], &DataType::Int32, 0),
                Arc::clone(&inner),
                0,
                0,
            ));
            let outer = wrap(chain_join(
                input(
                    vec![Some(first_payload), Some(2), Some(4)],
                    &DataType::Int32,
                    0,
                ),
                first,
                0,
                2,
            ));
            let out = collect(outer, ctx.task_ctx()).await.unwrap();
            assert_eq!(row_count(&out), 2);
            let sort = inner.downcast_ref::<SortMergeJoinExec>().unwrap().left();
            assert_eq!(sort.metrics().unwrap().output_rows(), Some(2));
            assert_eq!(inner.metrics().unwrap().output_rows().unwrap(), merge_rows);
            // The first filter admits 4, the second drops it. The bound
            // computed over the first filter's superset must still be safe.
            let right = inner.downcast_ref::<SortMergeJoinExec>().unwrap().right();
            assert_eq!(right.metrics().unwrap().output_rows(), Some(4));
        }
    }
    #[tokio::test]
    async fn disjoint_domain_preserves_buffered_scan_errors() {
        let ctx = SessionContext::new();
        for (enabled, filter) in [
            (false, None),
            (true, None),
            (false, Some(residual(false, false))),
            (true, Some(residual(false, false))),
        ] {
            use crate::execution::operators::{scan::InputBatch, ScanExec};
            use crate::execution::planner::TEST_EXEC_CONTEXT_ID;
            use arrow::array::TimestampMicrosecondArray;
            use arrow::datatypes::TimeUnit;
            let mut scan = ScanExec::new(
                TEST_EXEC_CONTEXT_ID,
                None,
                "smj-right",
                vec![
                    DataType::Int32,
                    DataType::Int32,
                    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                ],
            )
            .unwrap()
            .with_strict_timestamp_labels(true);
            scan.set_input_batch(InputBatch::new(
                vec![
                    Arc::new(Int32Array::from(vec![1])),
                    Arc::new(Int32Array::from(vec![0])),
                    Arc::new(TimestampMicrosecondArray::from(vec![1_i64]).with_timezone("Etc/UTC")),
                ],
                Some(1),
            ));
            let right = Arc::new(SortExec::new(
                LexOrdering::from([PhysicalSortExpr::new_default(Arc::new(Column::new(
                    "col_0", 0,
                )))]),
                Arc::new(scan),
            ));

            let plan = Arc::new(merge(JoinType::Inner, right, filter));
            let outer = chain_join(input(vec![Some(99)], &DataType::Int32, 0), plan, 0, 0);
            let tested: Arc<dyn ExecutionPlan> = if enabled {
                wrap(outer)
            } else {
                Arc::new(outer)
            };
            let err = collect(tested, ctx.task_ctx())
                .await
                .unwrap_err()
                .to_string();
            assert!(err.contains("smj-right"), "{err}");
        }
    }
    #[tokio::test]
    async fn never_skips_a_fallible_residual() {
        let ctx = SessionContext::new();
        for enabled in [false, true] {
            let plan = Arc::new(merge(
                JoinType::Inner,
                sorted(),
                Some(residual(false, true)),
            ));
            let outer = chain_join(input(vec![Some(1)], &DataType::Int32, 0), plan, 0, 0);
            let tested: Arc<dyn ExecutionPlan> = if enabled {
                wrap(outer)
            } else {
                Arc::new(outer)
            };
            let err = collect(tested, ctx.task_ctx())
                .await
                .unwrap_err()
                .to_string();
            assert!(err.to_lowercase().contains("zero"), "{err}");
        }
    }

    #[test]
    fn merge_filter_stops_at_a_sort_over_native_parquet() {
        let (_file, scan) = parquet_probe(vec![2, 1], &Arc::new(SessionContext::new()), 2);
        let attaches_filter = |source: Arc<dyn ExecutionPlan>| {
            let key = || Arc::new(Column::new("key", 0)) as Arc<dyn PhysicalExpr>;
            let streamed = SortExec::new(
                LexOrdering::from([PhysicalSortExpr::new_default(key())]),
                source,
            );
            let join = SortMergeJoinExec::try_new(
                Arc::new(streamed),
                Arc::new(UnorderedInputExec::new(sorted())),
                vec![(key(), key())],
                None,
                JoinType::Inner,
                vec![Default::default()],
                NullEquality::NullEqualsNothing,
            )
            .unwrap();
            let plan = Arc::new(join) as Arc<dyn ExecutionPlan>;
            let predicate = Arc::new(DynamicFilterPhysicalExpr::new(vec![key()], lit(true)));
            let filtered =
                place_early_filter(&plan, predicate, &ExecutionPlanMetricsSet::new(), true)
                    .unwrap();
            !Arc::ptr_eq(&plan, &filtered)
        };
        let memory = memory_exec(vec![RecordBatch::new_empty(scan.schema())]);
        assert!(attaches_filter(memory));
        assert!(!attaches_filter(scan));
    }

    #[test]
    fn respects_merge_boundaries() {
        let safe = || Some(residual(false, false));
        let limited = Arc::new(
            sorted()
                .downcast_ref::<SortExec>()
                .unwrap()
                .clone()
                .with_fetch(Some(1)),
        );
        let sort = sorted();
        let sort = sort.downcast_ref::<SortExec>().unwrap();
        let ordered = sort
            .input()
            .downcast_ref::<DataSourceExec>()
            .unwrap()
            .data_source()
            .downcast_ref::<MemorySourceConfig>()
            .unwrap()
            .clone()
            .try_with_sort_information(vec![sort.expr().clone()])
            .unwrap();
        let passthrough = Arc::new(SortExec::new(
            sort.expr().clone(),
            DataSourceExec::from_data_source(ordered),
        ));
        let mut null_safe = merge(JoinType::Inner, sorted(), safe());
        null_safe.null_equality = NullEquality::NullEqualsNull;
        let mut multiple = merge(JoinType::Inner, sorted(), safe());
        multiple.on.push(multiple.on[0].clone());
        let rejected = |join, index| {
            let plan = Arc::new(join) as Arc<dyn ExecutionPlan>;
            let pred = Arc::new(DynamicFilterPhysicalExpr::new(
                vec![Arc::new(Column::new("payload", index))],
                lit(true),
            ));
            let result =
                place_early_filter(&plan, pred, &ExecutionPlanMetricsSet::new(), true).unwrap();
            assert!(Arc::ptr_eq(&plan, &result));
        };
        for kind in [
            JoinType::Left,
            JoinType::Right,
            JoinType::Full,
            JoinType::LeftSemi,
            JoinType::LeftAnti,
            JoinType::RightSemi,
            JoinType::RightAnti,
            JoinType::LeftMark,
            JoinType::RightMark,
        ] {
            rejected(merge(kind, sorted(), safe()), 0);
            rejected(merge(kind, sorted(), None), 0);
        }
        for (join, index) in [
            (null_safe, 0),
            (multiple, 0),
            (merge(JoinType::Inner, passthrough, safe()), 0),
            (merge(JoinType::Inner, sorted(), safe()), 1),
            (merge(JoinType::Inner, limited, safe()), 0),
            (
                merge(JoinType::Inner, sorted(), Some(residual(false, true))),
                0,
            ),
        ] {
            rejected(join, index);
        }
    }

    #[test]
    fn rejects_residuals_other_than_an_integer_inequality() {
        let l = Arc::new(Column::new("l", 0)) as Arc<dyn PhysicalExpr>;
        let r = Arc::new(Column::new("r", 1)) as Arc<dyn PhysicalExpr>;
        let to_double = |e: &Arc<dyn PhysicalExpr>| -> Arc<dyn PhysicalExpr> {
            Arc::new(Cast::new(
                Arc::clone(e),
                DataType::Float64,
                SparkCastOptions::new_without_timezone(EvalMode::Ansi),
                None,
                None,
            ))
        };
        let strict = Arc::new(BinaryExpr::new(
            Arc::clone(&r),
            Operator::Lt,
            Arc::clone(&l),
        )) as Arc<dyn PhysicalExpr>;
        let place = |expression: Arc<dyn PhysicalExpr>| {
            let filter = JoinFilter::new(
                expression,
                JoinFilter::build_column_indices(vec![1], vec![1]),
                Arc::new(Schema::new(vec![
                    Field::new("l", DataType::Int32, false),
                    Field::new("r", DataType::Int32, false),
                ])),
            );
            let plan =
                Arc::new(merge(JoinType::Inner, sorted(), Some(filter))) as Arc<dyn ExecutionPlan>;
            let pred = Arc::new(DynamicFilterPhysicalExpr::new(
                vec![Arc::new(Column::new("payload", 0))],
                lit(true),
            ));
            let result =
                place_early_filter(&plan, pred, &ExecutionPlanMetricsSet::new(), true).unwrap();
            Arc::ptr_eq(&plan, &result)
        };
        assert!(!place(Arc::clone(&strict)));
        for expression in [
            Arc::new(BinaryExpr::new(
                Arc::clone(&r),
                Operator::Eq,
                Arc::clone(&l),
            )) as Arc<dyn PhysicalExpr>,
            Arc::new(BinaryExpr::new(
                Arc::clone(&strict),
                Operator::Or,
                Arc::clone(&strict),
            )),
            Arc::new(BinaryExpr::new(to_double(&r), Operator::Lt, to_double(&l))),
        ] {
            assert!(place(expression));
        }
    }

    #[tokio::test]
    async fn limited_hash_residual_preserves_both_error_outcomes() {
        use datafusion::physical_plan::limit::LocalLimitExec;
        let ctx = SessionContext::new_with_config(SessionConfig::new().with_batch_size(3));
        // The limit must see the same first probe batch. Key 5 raises a
        // divide-by-zero error only if it arrives with the first matches.
        for (keys, fails) in [(vec![0, 1, 2, 3, 4, 5], true), (vec![0, 3, 4, 5], false)] {
            let sort = |values: Vec<i32>| -> Arc<dyn ExecutionPlan> {
                Arc::new(SortExec::new(
                    LexOrdering::from([PhysicalSortExpr::new_default(Arc::new(Column::new(
                        "key", 0,
                    )))]),
                    input(values.into_iter().map(Some).collect(), &DataType::Int32, 0),
                ))
            };
            let key = || Arc::new(Column::new("key", 0)) as Arc<dyn PhysicalExpr>;
            let smj = SortMergeJoinExec::try_new(
                sort(keys),
                sort(vec![3, 4, 5]),
                vec![(key(), key())],
                Some(residual(false, false)),
                JoinType::Inner,
                vec![Default::default()],
                NullEquality::NullEqualsNothing,
            )
            .unwrap();
            let denominator = BinaryExpr::new(
                lit(5i32),
                Operator::Minus,
                Arc::new(Column::new("probe", 1)),
            );
            let quotient = BinaryExpr::new(
                Arc::new(Column::new("build", 0)),
                Operator::Divide,
                Arc::new(denominator),
            );
            let filter = JoinFilter::new(
                Arc::new(BinaryExpr::new(Arc::new(quotient), Operator::Gt, lit(0i32))),
                JoinFilter::build_column_indices(vec![0], vec![0]),
                Arc::new(Schema::new(vec![
                    Field::new("build", DataType::Int32, true),
                    Field::new("probe", DataType::Int32, true),
                ])),
            );
            let dim = input(vec![Some(3), Some(4), Some(5)], &DataType::Int32, 0);
            let outer = chain_join(dim, Arc::new(smj), 0, 0)
                .builder()
                .with_filter(Some(filter))
                .build()
                .unwrap();
            for limited in [false, true] {
                let plain = Arc::new(outer.builder().reset_state().build().unwrap())
                    as Arc<dyn ExecutionPlan>;
                let wrapped = wrap(outer.builder().reset_state().build().unwrap());
                for mut plan in [plain, wrapped] {
                    if limited {
                        plan = Arc::new(LocalLimitExec::new(plan, 1));
                    }
                    let result = collect(plan, ctx.task_ctx()).await;
                    if fails || !limited {
                        assert!(result
                            .unwrap_err()
                            .to_string()
                            .to_lowercase()
                            .contains("zero"));
                    } else {
                        let rows = result.unwrap();
                        assert_eq!(row_count(&rows), 1);
                        assert_eq!(
                            rows[0]
                                .column(0)
                                .as_any()
                                .downcast_ref::<Int32Array>()
                                .unwrap()
                                .value(0),
                            3
                        );
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn pre_sort_filters_sit_below_sort_input_coalesce() {
        use datafusion_comet_operators::SortInputCoalesceExec;

        let ctx = SessionContext::new();
        let coalesced_sort =
            |keys: Vec<Option<i32>>| -> (Arc<SortInputCoalesceExec>, Arc<dyn ExecutionPlan>) {
                let src = input(keys, &DataType::Int32, 0);
                // gate_bytes = 0 forces the grouper to combine small surviving batches.
                let coalescer = Arc::new(SortInputCoalesceExec::new(src, 8192, 0));
                let sort = Arc::new(SortExec::new(
                    LexOrdering::from([PhysicalSortExpr::new_default(Arc::new(Column::new(
                        "key", 0,
                    )))]),
                    Arc::clone(&coalescer) as Arc<dyn ExecutionPlan>,
                )) as Arc<dyn ExecutionPlan>;
                (coalescer, sort)
            };
        let key = || Arc::new(Column::new("key", 0)) as Arc<dyn PhysicalExpr>;
        // Multiple two-row batches so surviving rows span batches and coalesce.
        let left_keys = vec![
            Some(1),
            Some(1),
            Some(1),
            Some(1),
            Some(1),
            Some(2),
            Some(3),
            None,
        ];
        let right_keys = vec![
            Some(1),
            Some(1),
            Some(1),
            Some(1),
            Some(1),
            Some(2),
            Some(3),
            None,
        ];
        let (left_coalescer, left_sort) = coalesced_sort(left_keys);
        let (right_coalescer, right_sort) = coalesced_sort(right_keys);
        let smj = SortMergeJoinExec::try_new(
            left_sort,
            Arc::new(UnorderedInputExec::new(right_sort)),
            vec![(key(), key())],
            Some(residual(false, false)),
            JoinType::Inner,
            vec![Default::default()],
            NullEquality::NullEqualsNothing,
        )
        .unwrap()
        .with_projection(Some(vec![1, 3]))
        .unwrap();
        let first_join = chain_join(
            input(
                vec![Some(0), Some(1), Some(2), Some(3)],
                &DataType::Int32,
                0,
            ),
            Arc::new(smj),
            0,
            0,
        );
        let expected_first = Arc::new(first_join.builder().reset_state().build().unwrap());
        let outer_baseline = chain_join(
            input(vec![Some(0), Some(2), Some(3)], &DataType::Int32, 0),
            expected_first,
            0,
            2,
        );
        let expected = collect(Arc::new(outer_baseline), ctx.task_ctx())
            .await
            .unwrap();

        let first_wrapped = wrap(first_join);
        let outer_join = chain_join(
            input(vec![Some(0), Some(2), Some(3)], &DataType::Int32, 0),
            first_wrapped,
            0,
            2,
        );
        let outer_wrapper = DynamicFilterJoinExec::try_new(&outer_join, &ConfigOptions::default())
            .unwrap()
            .unwrap()
            .with_merge_filtering(true);
        let runtime_outer = outer_wrapper.build_runtime_join().unwrap();
        let inner_wrapper = runtime_outer
            .join
            .right()
            .downcast_ref::<DynamicFilterExec>()
            .unwrap()
            .children()[0]
            .downcast_ref::<DynamicFilterJoinExec>()
            .unwrap();
        let runtime_inner = inner_wrapper.build_runtime_join().unwrap();
        let filtered_smj = runtime_inner
            .join
            .right()
            .downcast_ref::<DynamicFilterExec>()
            .unwrap()
            .children()[0]
            .downcast_ref::<SortMergeJoinExec>()
            .unwrap();

        // Both stacked left filters sit below the left coalescer; the merge bound sits below
        // the right coalescer.
        let left_coalescer_plan = filtered_smj
            .left()
            .downcast_ref::<SortExec>()
            .unwrap()
            .input()
            .downcast_ref::<SortInputCoalesceExec>()
            .expect("left coalescer should remain directly below SortExec");
        let left_top_filter = left_coalescer_plan
            .input()
            .downcast_ref::<DynamicFilterExec>()
            .expect("inner filter should sit below left coalescer");
        assert!(
            left_top_filter.children()[0].is::<DynamicFilterExec>(),
            "stacked outer filter should also sit below left coalescer"
        );
        assert!(filtered_smj.right().is::<UnorderedInputExec>());
        let right_coalescer_plan = filtered_smj.right().children()[0]
            .downcast_ref::<SortExec>()
            .unwrap()
            .input()
            .downcast_ref::<SortInputCoalesceExec>()
            .expect("right coalescer should remain directly below SortExec");
        assert!(
            right_coalescer_plan.input().is::<DynamicFilterExec>(),
            "merge bound filter should sit below right coalescer"
        );

        let coalesced_count = |coalescer: &Arc<SortInputCoalesceExec>| {
            coalescer
                .metrics()
                .unwrap()
                .sum_by_name("coalesced_input_batches")
                .unwrap()
                .as_usize()
        };
        let left_before = coalesced_count(&left_coalescer);
        let right_before = coalesced_count(&right_coalescer);
        assert_eq!(left_before, 4);
        assert_eq!(right_before, 4);

        let wrapped = Arc::new(outer_wrapper) as Arc<dyn ExecutionPlan>;
        let actual = collect(Arc::clone(&wrapped), ctx.task_ctx()).await.unwrap();
        assert_eq!(
            batches_to_sort_string(&actual),
            batches_to_sort_string(&expected)
        );
        assert!(metric(&wrapped, "dynamic_filter_early_rows_pruned") > 0);
        assert!(metric(&wrapped, "dynamic_filter_merge_rows_pruned") > 0);
        // The filters sit below the coalescers, so only the two surviving non-empty batches
        // reach each coalescer instead of all four unfiltered batches.
        assert_eq!(coalesced_count(&left_coalescer) - left_before, 2);
        assert_eq!(coalesced_count(&right_coalescer) - right_before, 2);
    }

    #[test]
    fn short_circuiting_ancestors_restrict_only_their_subtree() {
        use datafusion_comet_proto::{
            spark_expression::{self as ex, expr::ExprStruct},
            spark_operator::{self as op, operator::OpStruct},
            spark_partitioning::{partitioning::PartitioningStruct, Partitioning, SinglePartition},
        };
        let int = ex::DataType {
            type_id: 3,
            type_info: None,
        };
        let key = ex::Expr {
            expr_struct: Some(ExprStruct::Bound(ex::BoundReference {
                index: 0,
                datatype: Some(int.clone()),
            })),
            ..Default::default()
        };
        let node = |op, children| op::Operator {
            op_struct: Some(op),
            children,
            ..Default::default()
        };
        let scan = node(
            OpStruct::Scan(op::Scan {
                fields: vec![int],
                ..Default::default()
            }),
            vec![],
        );
        let join = node(
            OpStruct::HashJoin(op::HashJoin {
                left_join_keys: vec![key.clone()],
                right_join_keys: vec![key.clone()],
                join_type: op::JoinType::Inner as i32,
                build_side: op::BuildSide::BuildLeft as i32,
                dynamic_filter_enabled: true,
                ..Default::default()
            }),
            vec![scan.clone(), scan.clone()],
        );
        let project = node(
            OpStruct::Projection(op::Projection {
                project_list: vec![key.clone()],
            }),
            vec![join],
        );
        let order = ex::Expr {
            expr_struct: Some(ExprStruct::SortOrder(Box::new(ex::SortOrder {
                child: Some(Box::new(key.clone())),
                ..Default::default()
            }))),
            ..Default::default()
        };
        let sort = |fetch| {
            OpStruct::Sort(op::Sort {
                sort_orders: vec![order.clone()],
                fetch,
                ..Default::default()
            })
        };
        let shuffle_writer = |child| {
            node(
                OpStruct::ShuffleWriter(op::ShuffleWriter {
                    partitioning: Some(Partitioning {
                        partitioning_struct: Some(PartitioningStruct::SinglePartition(
                            SinglePartition {},
                        )),
                    }),
                    output_data_file: "/tmp/unused".to_string(),
                    ..Default::default()
                }),
                vec![child],
            )
        };
        let planner = PhysicalPlanner::default();
        // Without a ShuffleWriter root, external consumers (root LIMIT, take) can stop early.
        let unshuffled_root = node(sort(None), vec![project.clone()]);
        let (_, _, unshuffled_plan) = planner
            .create_plan(&unshuffled_root, &mut vec![], 1)
            .unwrap();
        let mut unshuffled_join = unshuffled_plan.native_plan.children()[0];
        while unshuffled_join.children().len() == 1 {
            unshuffled_join = unshuffled_join.children()[0];
        }
        assert_eq!(unshuffled_join.name(), "CometDynamicFilterJoinExec");
        assert!(
            !unshuffled_join
                .downcast_ref::<DynamicFilterJoinExec>()
                .unwrap()
                .allow_merge
        );

        for (parent, allowed) in [
            (
                OpStruct::Limit(op::Limit {
                    limit: 1,
                    offset: 0,
                }),
                false,
            ),
            (sort(Some(1)), false),
            (
                OpStruct::SortMergeJoin(op::SortMergeJoin {
                    left_join_keys: vec![key.clone()],
                    right_join_keys: vec![key.clone()],
                    join_type: op::JoinType::Inner as i32,
                    sort_options: vec![order.clone()],
                    ..Default::default()
                }),
                false,
            ),
            (
                OpStruct::WindowGroupLimit(op::WindowGroupLimit {
                    partition_by_list: vec![key.clone()],
                    order_by_list: vec![order.clone()],
                    limit: 1,
                    rank_like_function: op::RankLikeFunction::RowNumber as i32,
                }),
                false,
            ),
            (
                OpStruct::Sample(op::Sample {
                    lower_bound: 0.0,
                    upper_bound: 0.5,
                    seed: 13,
                }),
                false,
            ),
            (sort(None), true),
        ] {
            let mut inputs = vec![project.clone()];
            if matches!(parent, OpStruct::SortMergeJoin(_)) {
                inputs.push(scan.clone());
            }
            let root = shuffle_writer(node(parent, inputs));
            let (_, _, plan) = planner.create_plan(&root, &mut vec![], 1).unwrap();
            let mut join = plan.native_plan.children()[0].children()[0];
            while join.children().len() == 1 {
                join = join.children()[0];
            }
            assert_eq!(join.name(), "CometDynamicFilterJoinExec");
            let children = join.children().into_iter().cloned().collect();
            for p in [
                Arc::clone(join),
                Arc::clone(join).reset_state().unwrap(),
                Arc::clone(join)
                    .replace_children(
                        children,
                        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
                    )
                    .unwrap(),
            ] {
                assert_eq!(
                    p.downcast_ref::<DynamicFilterJoinExec>()
                        .unwrap()
                        .allow_merge,
                    allowed
                );
            }
        }
    }
}
