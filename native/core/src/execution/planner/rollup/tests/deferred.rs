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

use super::*;
use crate::execution::{metrics::utils::to_native_metric_node, spark_plan::SparkPlan};
use arrow::array::StringArray;
use datafusion::{
    common::{JoinType, NullEquality},
    physical_plan::{
        joins::{HashJoinExec, PartitionMode},
        projection::ProjectionExec,
    },
};

type Labels = BTreeMap<(Option<String>, Option<String>, i32), Option<i128>>;
fn label(a: &ArrayRef, i: usize) -> Option<String> {
    let a = a.as_any().downcast_ref::<StringArray>().unwrap();
    (!a.is_null(i)).then(|| a.value(i).to_string())
}

fn joined(
    k: usize,
    cast_label: bool,
    empty: bool,
    cancel: bool,
    wide: bool,
) -> (Arc<RollupExec>, Arc<SparkPlan>) {
    let build = |ks: Vec<Option<i32>>, aa: Vec<Option<&str>>, bb: Vec<Option<&str>>| {
        RecordBatch::try_from_iter_with_nullable([
            ("key", Arc::new(Int32Array::from(ks)) as ArrayRef, true),
            (
                "category",
                Arc::new(StringArray::from(aa)) as ArrayRef,
                true,
            ),
            ("brand", Arc::new(StringArray::from(bb)) as ArrayRef, true),
        ])
        .unwrap()
    };
    let label = if wide {
        "x".repeat(65536)
    } else {
        "x".to_string()
    };
    let b1 = build(
        vec![Some(1), Some(2), None, Some(3)],
        vec![None, None, Some("no match"), Some(&label)],
        vec![Some("a"), Some("b"), None, Some("c")],
    );
    let b2 = build(
        vec![Some(1), Some(2), Some(4), Some(5)],
        vec![Some("also"), None, Some("x"), Some("")],
        vec![None, Some("b"), Some("c"), Some("a")],
    );
    let build_rows = if empty {
        vec![b1.slice(0, 0)]
    } else {
        vec![b1, b2]
    };
    let bschema = build_rows[0].schema();
    let build = MemorySourceConfig::try_new_exec(&[build_rows], bschema, None).unwrap();
    let probe_batch = |keys: Vec<Option<i32>>, values: Vec<Option<i128>>| {
        RecordBatch::try_from_iter_with_nullable([
            ("probe", Arc::new(Int32Array::from(keys)) as ArrayRef, true),
            (
                "v",
                Arc::new(
                    Decimal128Array::from(values)
                        .with_precision_and_scale(38, 2)
                        .unwrap(),
                ) as ArrayRef,
                true,
            ),
        ])
        .unwrap()
    };
    let first = if cancel { 3 * 10_i128.pow(37) } else { 10 };
    let second = if cancel { -first } else { 20 };
    let probes = if wide {
        vec![probe_batch(vec![Some(3); 256], vec![Some(1); 256])]
    } else {
        vec![
            probe_batch(
                vec![Some(1), Some(2), Some(77), None],
                vec![Some(first), Some(second), Some(999), Some(111)],
            ),
            probe_batch(
                vec![Some(3), Some(4), Some(5), Some(3)],
                vec![Some(9), Some(3), Some(-8), None],
            ),
            probe_batch(
                vec![Some(1), Some(4), Some(77), None],
                vec![None, Some(13), Some(555), Some(-123)],
            ),
        ]
    };
    let pschema = probes[0].schema();
    let probe = MemorySourceConfig::try_new_exec(&[probes], pschema, None).unwrap();
    let c = |name, i| Arc::new(Column::new(name, i)) as Arc<dyn PhysicalExpr>;
    let join = HashJoinExec::try_new(
        probe,
        build,
        vec![(c("probe", 0), c("key", 0))],
        None,
        &JoinType::Inner,
        None,
        PartitionMode::Partitioned,
        NullEquality::NullEqualsNothing,
        false,
    )
    .unwrap();
    let swapped = join.swap_inputs(PartitionMode::Partitioned).unwrap();
    let a: Arc<dyn PhysicalExpr> = if cast_label {
        Arc::new(datafusion::physical_expr::expressions::CastExpr::new(
            c("category", 3),
            DataType::Utf8,
            None,
        ))
    } else {
        c("category", 3)
    };
    let src = Arc::new(
        ProjectionExec::try_new(
            [
                (a, "a".to_string()),
                (c("brand", 4), "b".to_string()),
                (c("v", 1), "v".to_string()),
            ],
            swapped,
        )
        .unwrap(),
    );
    let fields = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Utf8, true),
        Field::new("b", DataType::Utf8, true),
        Field::new("gid", DataType::Int32, false),
        Field::new("v", DataType::Decimal128(38, 2), true),
    ]));
    let l = |x: Option<i32>| {
        Arc::new(Literal::new(x.map_or(ScalarValue::Utf8(None), |v| {
            ScalarValue::Int32(Some(v))
        }))) as Arc<dyn PhysicalExpr>
    };

    let proj = vec![
        vec![c("a", 0), c("b", 1), l(Some(0)), c("v", 2)],
        vec![c("a", 0), l(None), l(Some(1)), c("v", 2)],
        vec![l(None), l(None), l(Some(3)), c("v", 2)],
    ];
    let expand = Arc::new(ExpandExec::new(proj, src, Arc::clone(&fields)));
    let group = PhysicalGroupBy::new_single(
        ["a", "b", "gid"]
            .into_iter()
            .enumerate()
            .map(|(i, s)| (c(s, i), s.to_string()))
            .collect(),
    );
    let udf = AggregateUDF::new_from_impl(
        SumDecimal::try_new(
            DataType::Decimal128(38, 2),
            EvalMode::Ansi,
            None,
            create_query_context_map(),
        )
        .unwrap(),
    );
    let sum = AggregateExprBuilder::new(Arc::new(udf), vec![c("v", 3)])
        .schema(Arc::clone(&fields))
        .alias("total")
        .build()
        .unwrap();
    let agg = AggregateExec::try_new(
        AggregateMode::Partial,
        group,
        vec![Arc::new(sum)],
        vec![None],
        expand,
        fields,
    )
    .unwrap();
    let plan = RollupExec::try_new(&agg, k).expect("hierarchy");
    let projected = Arc::clone(plan.children()[0]);
    let restore = Arc::clone(projected.children()[0]);
    let join = Arc::clone(restore.children()[0]);
    assert!(restore.is::<ProjectionExec>() && join.is::<HashJoinExec>());
    let owner = Arc::new(SparkPlan::new_with_additional(
        1,
        restore,
        vec![],
        vec![join],
    ));
    let mut project = Arc::new(SparkPlan::new(2, projected, vec![owner]));
    let plan = plan.with_deferred_strings(true, &mut project);
    (Arc::new(plan), project)
}

async fn join_run(k: usize, cast: bool, empty: bool, pressure: bool) -> Labels {
    let (plan, project) = joined(k, cast, empty, false, false);
    let join_node = &project.children[0];
    let pool = Arc::new(Pressure {
        pool: GreedyMemoryPool::new(512 << 20),
        deny_growth: pressure,
        denied: AtomicBool::new(false),
    });
    let rt = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::<Pressure>::clone(&pool))
        .build()
        .unwrap();
    let ctx = TaskContext::default()
        .with_runtime(Arc::new(rt))
        .with_session_config(
            datafusion::execution::context::SessionConfig::new().with_batch_size(4),
        );
    let output = collect(Arc::<RollupExec>::clone(&plan), Arc::new(ctx))
        .await
        .unwrap();
    assert_eq!(pool.reserved(), 0);
    assert_eq!(pool.denied.load(Ordering::SeqCst), pressure);
    let m = plan.metrics().unwrap();
    let metric = |s| m.sum_by_name(s).map(|v| v.as_usize()).unwrap_or(0);
    let eligible = k > 0 && !cast;
    assert_eq!(
        metric("rollup_deferred_columns"),
        if eligible { 2 } else { 0 }
    );
    assert_eq!(metric("rollup_fallbacks"), usize::from(pressure));
    let expected = if empty { 0 } else { 11 };
    assert_eq!(metric("rollup_input_rows"), expected);
    assert_eq!(export_rows(join_node), expected);
    assert_eq!(export_rows(&project), expected);
    assert_eq!(export_rows(&project), expected); // repeated publication
    assert!(to_native_metric_node(&project)
        .unwrap()
        .metrics
        .contains_key("elapsed_compute"));
    if eligible {
        assert_eq!(metric("rollup_deferred_rows"), expected);
        assert_eq!(
            metric("rollup_decoded_rows") + metric("rollup_pruned_rows"),
            expected
        );
    }
    if eligible && !empty && !pressure {
        assert_eq!(metric("rollup_deferred_rows"), 11);
        assert_eq!(metric("rollup_proofs"), usize::from(k <= 2));
        if k <= 2 {
            assert!(metric("rollup_decoded_rows") < 11);
        } else {
            assert_eq!(metric("rollup_decoded_rows"), 11);
        }
    }
    let mut states = Labels::new();
    for b in output {
        let sums = b
            .column(3)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        let empty = b.column(4).as_any().downcast_ref::<BooleanArray>().unwrap();
        for i in 0..b.num_rows() {
            let g = (
                label(b.column(0), i),
                label(b.column(1), i),
                nullable(b.column(2), i).unwrap(),
            );
            let s = states.entry(g).or_default();
            if !empty.value(i) {
                *s = Some(s.unwrap_or(0) + sums.value(i));
            }
        }
    }
    states
}
#[tokio::test]
async fn mixed_duplicate_matches_before_and_after_proof() {
    let mut base = join_run(0, false, false, false).await;
    assert_eq!(base[&(None, None, 3)], Some(77));
    assert_eq!(base[&(None, Some("b".to_string()), 0)], Some(40));
    base.retain(|k, _| k.0.is_none());
    let mut got = join_run(2, false, false, false).await;
    got.retain(|k, _| k.0.is_none());
    assert_eq!(got, base);
}
#[tokio::test]
async fn repeated_dictionary_values_exact_no_proof() {
    assert_eq!(
        join_run(3, false, false, false).await,
        join_run(0, false, false, false).await
    );
}
#[tokio::test]
async fn no_matches_no_spurious_grand_total() {
    assert!(join_run(2, false, true, false).await.is_empty());
}
#[tokio::test]
async fn computed_build_label_not_eligible() {
    assert_eq!(
        join_run(3, true, false, false).await,
        join_run(0, false, false, false).await
    );
}
#[tokio::test]
async fn memory_pressure_decodes_the_unconsumed_suffix() {
    assert_eq!(
        join_run(3, false, false, true).await,
        join_run(0, false, false, false).await
    );
}

fn export_rows(node: &Arc<SparkPlan>) -> usize {
    let m = to_native_metric_node(node).unwrap();
    *m.metrics.get("output_rows").expect("row counter") as usize
}
#[tokio::test]
async fn reject_unrelated_additional_join() {
    let (plan, project) = joined(2, false, false, false, false);
    let actual = Arc::clone(&project.children[0]);
    let mut wrong = Arc::clone(&joined(2, false, false, false, false).1.children[0]);
    Arc::make_mut(&mut wrong).additional_native_plans = actual.additional_native_plans.clone();
    collect(plan, Arc::new(TaskContext::default()))
        .await
        .unwrap();
    assert_eq!(export_rows(&actual), 11);
    assert!(!to_native_metric_node(&wrong)
        .unwrap()
        .metrics
        .contains_key("output_rows"));
}
#[tokio::test]
async fn deferred_uncertified_batch_and_tail_count_once() {
    let (plan, owner) = joined(2, false, false, true, false);
    let context = TaskContext::default().with_session_config(
        datafusion::execution::context::SessionConfig::new().with_batch_size(4),
    );
    let out = collect(Arc::<RollupExec>::clone(&plan), Arc::new(context))
        .await
        .unwrap();
    assert!(!out.is_empty());
    let m = plan.metrics().unwrap();
    let metric = |s| m.sum_by_name(s).map(|v| v.as_usize()).unwrap_or(0);
    assert_eq!(metric("rollup_fallbacks"), 1);
    assert_eq!(metric("rollup_input_rows"), 11);
    assert_eq!(metric("rollup_deferred_rows"), 11);
    assert_eq!(metric("rollup_decoded_rows"), 11);
    assert_eq!(export_rows(&owner), 11);
}

#[tokio::test]
async fn wide_labels_decode_in_bounded_slices() {
    // A single 64 KiB dictionary value would expand to 16 MiB.
    let (plan, project) = joined(2, false, false, false, true);
    let out = collect(
        Arc::<RollupExec>::clone(&plan),
        Arc::new(TaskContext::default()),
    )
    .await
    .unwrap();
    assert_eq!(export_rows(&project), 256);
    let metrics = plan.metrics().unwrap();
    let count = |name| metrics.sum_by_name(name).unwrap().as_usize();
    assert_eq!(count("rollup_fallbacks"), 1);
    assert_eq!(count("rollup_input_rows"), 256);
    assert_eq!(count("rollup_decoded_rows"), 256);
    let mut totals = BTreeMap::new();
    for batch in out {
        let sums = batch
            .column(3)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        for i in 0..batch.num_rows() {
            *totals
                .entry(nullable(batch.column(2), i).unwrap())
                .or_insert(0) += sums.value(i);
        }
    }
    assert_eq!(totals, BTreeMap::from([(0, 256), (1, 256), (3, 256)]));
}

#[test]
fn decode_reserves_repeated_payload_before_materializing() {
    use arrow::{array::DictionaryArray, datatypes::Int32Type};
    use datafusion::execution::memory_pool::MemoryConsumer;

    let labels = Arc::new(StringArray::from(vec!["x".repeat(512)]));
    let keys = Int32Array::from(vec![Some(0), None, Some(0), Some(0), Some(0)]);
    let column = DictionaryArray::<Int32Type>::try_new(keys, labels).unwrap();
    let batch = RecordBatch::try_from_iter([("label", Arc::new(column) as ArrayRef)]).unwrap();
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(2048));
    let scratch = MemoryConsumer::new("decode").register(&pool);
    let admit = super::super::deferred::admit;
    assert!(!admit(&batch, &[0], &scratch).unwrap());
    assert_eq!(pool.reserved(), 0);
    assert!(admit(&batch.slice(1, 3), &[0], &scratch).unwrap());
    assert!(pool.reserved() >= 1024);
    drop(scratch);
    assert_eq!(pool.reserved(), 0);
}
