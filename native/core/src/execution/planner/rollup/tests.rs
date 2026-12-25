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

use super::RollupExec;
use arrow::{
    array::{Array, ArrayRef, BooleanArray, Decimal128Array, Int32Array, RecordBatch},
    datatypes::{DataType, Field, Schema},
};
use datafusion::{
    common::{DataFusionError, ScalarValue},
    datasource::memory::MemorySourceConfig,
    execution::{
        memory_pool::{GreedyMemoryPool, MemoryLimit, MemoryPool, MemoryReservation},
        runtime_env::RuntimeEnvBuilder,
        TaskContext,
    },
    logical_expr::AggregateUDF,
    physical_expr::{
        aggregate::AggregateExprBuilder,
        expressions::{Column, Literal},
        PhysicalExpr,
    },
    physical_plan::{
        aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy},
        collect, ExecutionPlan,
    },
};
use datafusion_comet_operators::ExpandExec;
use datafusion_comet_spark_expr::{create_query_context_map, EvalMode, SumDecimal};
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};

#[derive(Debug)]
struct Pressure {
    pool: GreedyMemoryPool,
    deny_growth: bool,
    denied: AtomicBool,
}
impl std::fmt::Display for Pressure {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "Pressure")
    }
}
impl MemoryPool for Pressure {
    fn name(&self) -> &str {
        "Pressure"
    }
    fn grow(&self, r: &MemoryReservation, n: usize) {
        self.pool.grow(r, n)
    }
    fn shrink(&self, r: &MemoryReservation, n: usize) {
        self.pool.shrink(r, n)
    }
    fn reserved(&self) -> usize {
        self.pool.reserved()
    }
    fn memory_limit(&self) -> MemoryLimit {
        self.pool.memory_limit()
    }
    fn try_grow(&self, r: &MemoryReservation, n: usize) -> datafusion::common::Result<()> {
        if r.consumer().name() == "CometHierarchicalRollup"
            && self.deny_growth
            && r.size() > 0
            && !self.denied.swap(true, Ordering::SeqCst)
        {
            return Err(DataFusionError::ResourcesExhausted(
                "targeted pressure".into(),
            ));
        }
        self.pool.try_grow(r, n)
    }
}

type Input = (Option<i32>, Option<i32>, Option<i128>);
type States = BTreeMap<(Option<i32>, Option<i32>, i32), Option<i128>>;
fn batch(rows: &[Input]) -> RecordBatch {
    let keys = Int32Array::from_iter(rows.iter().map(|r| r.0));
    let detail = Int32Array::from_iter(rows.iter().map(|r| r.1));
    let sales = Decimal128Array::from_iter(rows.iter().map(|r| r.2))
        .with_precision_and_scale(12, 2)
        .unwrap();
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
            Field::new("v", DataType::Decimal128(12, 2), true),
        ])),
        vec![
            Arc::new(keys) as ArrayRef,
            Arc::new(detail),
            Arc::new(sales),
        ],
    )
    .unwrap()
}

fn aggregate(input: Vec<RecordBatch>, subtotal_id: i32) -> AggregateExec {
    let schema = input[0].schema();
    let src = MemorySourceConfig::try_new_exec(&[input], schema, None).unwrap();
    let fields = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int32, true),
        Field::new("b", DataType::Int32, true),
        Field::new("gid", DataType::Int32, false),
        Field::new("v", DataType::Decimal128(12, 2), true),
    ]));
    let c = |name, i| Arc::new(Column::new(name, i)) as Arc<dyn PhysicalExpr>;
    let l = |x| Arc::new(Literal::new(ScalarValue::Int32(x))) as Arc<dyn PhysicalExpr>;
    let proj = vec![
        vec![c("a", 0), c("b", 1), l(Some(0)), c("v", 2)],
        vec![c("a", 0), l(None), l(Some(subtotal_id)), c("v", 2)],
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
            DataType::Decimal128(22, 2),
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
    AggregateExec::try_new(
        AggregateMode::Partial,
        group,
        vec![Arc::new(sum)],
        vec![None],
        expand,
        fields,
    )
    .unwrap()
}
fn nullable(a: &ArrayRef, i: usize) -> Option<i32> {
    let a = a.as_any().downcast_ref::<Int32Array>().unwrap();
    (!a.is_null(i)).then(|| a.value(i))
}
async fn evaluate(input: Vec<RecordBatch>, deny_growth: bool) -> States {
    evaluate_limit(input, deny_growth, 0, 0, 0).await
}

async fn evaluate_limit(
    input: Vec<RecordBatch>,
    deny_growth: bool,
    limit: usize,
    proofs: usize,
    skipped: usize,
) -> States {
    let rows = input.iter().map(RecordBatch::num_rows).sum::<usize>();
    let agg = aggregate(input, 1);
    let plan = Arc::new(RollupExec::try_new(&agg, limit).unwrap());
    let pool = Arc::new(Pressure {
        pool: GreedyMemoryPool::new(512 << 20),
        deny_growth,
        denied: AtomicBool::new(false),
    });
    let rt = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::<Pressure>::clone(&pool))
        .build()
        .unwrap();
    let task = Arc::new(TaskContext::default().with_runtime(Arc::new(rt)));
    let output = collect(Arc::<RollupExec>::clone(&plan), task)
        .await
        .unwrap();
    assert_eq!(pool.reserved(), 0);
    assert_eq!(pool.denied.load(Ordering::SeqCst), deny_growth);
    let m = plan.metrics().unwrap();
    let metric = |s| m.sum_by_name(s).map(|v| v.as_usize()).unwrap_or(0);
    assert_eq!(metric("rollup_input_rows"), rows);
    assert_eq!(metric("rollup_fallbacks"), usize::from(deny_growth));
    assert_eq!(metric("rollup_proofs"), proofs);
    assert_eq!(metric("rollup_pruned_rows"), skipped);
    let mut states = States::new();
    for b in output {
        let sum = b
            .column(3)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        let empty = b.column(4).as_any().downcast_ref::<BooleanArray>().unwrap();
        for i in 0..b.num_rows() {
            let g = (
                nullable(b.column(0), i),
                nullable(b.column(1), i),
                nullable(b.column(2), i).unwrap(),
            );
            let s = states.entry(g).or_default();
            if !empty.value(i) {
                assert!(!sum.is_null(i));
                *s = Some(s.unwrap_or(0) + sum.value(i));
            }
        }
    }
    states
}

#[tokio::test]
async fn partial_compaction_spills_and_replays_every_chunk_once() {
    use super::{
        Drain, ExecutionPlanMetricsSet, Level, MemoryConsumer, SpillManager, SpillMetrics,
    };

    use futures::TryStreamExt;

    const LIMIT: usize = 1024;
    let rows = (0..4097)
        .map(|i| {
            (
                Some(i),
                Some(1),
                (i % 7 != 0).then_some(i128::from(i) - 2000),
            )
        })
        .collect::<Vec<_>>();
    let expected = batch(&rows);
    let level = Level {
        keys: vec![0],
        constants: vec![(1, ScalarValue::Int32(Some(1)))],
    };
    let cols = vec![
        Arc::clone(expected.column(0)),
        Arc::clone(expected.column(2)),
    ];
    let size = cols
        .iter()
        .map(|c| c.get_array_memory_size())
        .sum::<usize>();
    let mut drain = Drain {
        level: 0,
        cols,
        chunks: Default::default(),
        replay: None,
        position: 0,
        groups: rows.len(),
        size,
    };

    // Copy the 16 KiB key, then refuse the 64 KiB decimal column. The
    // spill must join the committed chunks to slices of the untouched column.
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(size + 32 * 1024));
    let mut reservation = MemoryConsumer::new("CometHierarchicalRollup").register(&pool);
    reservation.try_resize(size).unwrap();
    assert_eq!(drain.compact(LIMIT, 0, &mut reservation).unwrap(), None);
    assert_eq!(drain.cols.len(), 1);
    assert!(drain.chunks.iter().all(|chunk| chunk.len() == 1));

    let metrics = ExecutionPlanMetricsSet::new();
    let manager = SpillManager::new(
        TaskContext::default().runtime_env(),
        SpillMetrics::new(&metrics, 0),
        expected.schema(),
    );
    drain.spill(&manager, &level, LIMIT).unwrap();
    assert!(drain.replay.is_some());
    assert_eq!(drain.size, 0);
    assert!(drain.cols.is_empty() && drain.chunks.is_empty());
    drop(reservation);
    assert_eq!(pool.reserved(), 0);

    for start in (0..rows.len()).step_by(LIMIT) {
        let replayed = drain.take(&level, manager.schema(), LIMIT).await.unwrap();
        assert_eq!(
            replayed,
            expected.slice(start, LIMIT.min(rows.len() - start))
        );
    }
    assert_eq!(drain.position, rows.len());
    assert!(drain.replay.unwrap().try_next().await.unwrap().is_none());
}

#[tokio::test]
async fn nullable_children_preserve_distinct_masks_and_empty_sums() {
    let input = vec![
        batch(&[(None, None, Some(7)), (Some(2), None, None)]),
        batch(&[(Some(2), Some(3), Some(-5)), (None, None, Some(2))]),
    ];
    let expected = States::from([
        ((None, None, 0), Some(9)),
        ((Some(2), None, 0), None),
        ((Some(2), Some(3), 0), Some(-5)),
        ((None, None, 1), Some(9)),
        ((Some(2), None, 1), Some(-5)),
        ((None, None, 3), Some(4)),
    ]);
    assert_eq!(evaluate(input, false).await, expected);
    assert!(evaluate(vec![batch(&[])], false).await.is_empty());
}

#[tokio::test]
async fn pressure_replays_prefix_and_unread_tail_once() {
    let more = (0..200)
        .map(|i| (Some(i), None, Some(5)))
        .collect::<Vec<_>>();
    let input = vec![
        batch(&[(None, None, Some(11))]),
        batch(&more),
        batch(&[(Some(2), None, Some(-2)), (None, None, None)]),
    ];
    let expected = evaluate(input.clone(), false).await;
    assert_eq!(expected[&(None, None, 3)], Some(1009));
    assert_eq!(evaluate(input, true).await, expected);
}

#[test]
fn duplicate_grouping_ids_cannot_distinguish_real_nulls() {
    let agg = aggregate(vec![batch(&[(Some(1), None, Some(1))])], 0);
    assert!(RollupExec::try_new(&agg, 0).is_none());
}

#[tokio::test]
async fn skipped_rows_and_previously_accumulated_groups_contribute_once() {
    let first = batch(&[
        (Some(1), None, Some(10)),
        (None, None, Some(8)),
        (None, Some(2), Some(5)),
        (Some(1), None, Some(-3)),
    ]);
    let later = batch(&[
        (Some(1), Some(1), Some(999)),
        (Some(2), Some(1), Some(20)),
        (None, None, Some(-2)),
        (Some(2), Some(1), None),
    ]);
    let input = vec![first, later.slice(1, 3)];
    let mut expected = evaluate(input.clone(), false).await;
    expected.retain(|k, _| k.0.is_none());
    assert_eq!(expected[&(None, None, 3)], Some(38));
    assert_eq!(evaluate_limit(input, false, 2, 1, 2).await, expected);
}

#[tokio::test]
async fn repeated_keys_do_not_invent_groups() {
    let repeated = batch(&[(None, Some(1), Some(9)), (Some(1), None, None)]);
    let input = vec![repeated.clone(), repeated];
    let all = evaluate(input.clone(), false).await;
    assert_eq!(evaluate_limit(input, false, 2, 0, 0).await, all);
}

#[tokio::test]
async fn null_measures_keep_the_grand_total_empty() {
    let input = vec![
        batch(&[(None, None, None), (None, Some(2), None)]),
        batch(&[(Some(4), None, None)]),
    ];
    let states = evaluate_limit(input, false, 2, 1, 1).await;
    assert_eq!(states[&(None, None, 3)], None);
}

#[tokio::test]
async fn pressure_after_pruning_preserves_the_extra_grand_total() {
    let more = (0..200)
        .map(|i| (None, Some(i), Some(1)))
        .collect::<Vec<_>>();
    let input = vec![
        batch(&[(None, None, Some(8)), (None, Some(2), Some(5))]),
        batch(&[(Some(1), None, Some(20)), (Some(2), None, Some(-3))]),
        batch(&more),
        batch(&[(Some(2), None, Some(-2)), (None, None, None)]),
    ];
    let mut expected = evaluate(input.clone(), false).await;
    let mut actual = evaluate_limit(input, true, 2, 1, 2).await;
    expected.retain(|k, _| k.0.is_none());
    actual.retain(|k, _| k.0.is_none());
    assert_eq!(actual, expected);
    assert_eq!(actual[&(None, None, 3)], Some(228));
}

#[test]
fn only_a_complete_prefix_chain_with_a_bounded_limit_qualifies() {
    let agg = aggregate(vec![batch(&[(Some(1), None, Some(1))])], 1);
    let plan = RollupExec::try_new(&agg, 4097).unwrap();
    assert_eq!(plan.prune_limit, 0);
    let mut swapped = (*plan.spec).clone();
    swapped.levels[1].keys = vec![1];
    assert_eq!(super::pruning::Pruning::checked_limit(&swapped, 2), 0);
}

mod deferred;
