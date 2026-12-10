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

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, Decimal128Array, Float64Array, Int32Array, Int64Array, RecordBatch,
    StringArray,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::common::Result;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::TaskContext;
use datafusion::functions_aggregate::count::count_udaf;
use datafusion::functions_aggregate::min_max::{max_udaf, min_udaf};
use datafusion::functions_aggregate::sum::sum_udaf;
use datafusion::logical_expr::AggregateUDF;
use datafusion::physical_expr::aggregate::{AggregateExprBuilder, AggregateFunctionExpr};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::metrics::MetricValue;
use datafusion::physical_plan::{collect, ExecutionPlan};
use datafusion::prelude::SessionConfig;
use datafusion_comet_spark_expr::{Avg, EvalMode, QueryContextMap, SumDecimal, SumInteger};

use super::{CometPartitionedAggregateConfig, CometPartitionedAggregateExec};

struct Lcg(u64);

impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 33
    }
}

fn input_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("k2", DataType::Int32, true),
        Field::new("s", DataType::Utf8, true),
        Field::new("v", DataType::Int64, true),
        Field::new("f", DataType::Float64, true),
        Field::new("d", DataType::Decimal128(10, 2), true),
    ]))
}

fn input_batches(rows: usize, groups: u64, batch_size: usize, seed: u64) -> Vec<RecordBatch> {
    let mut rng = Lcg(seed);
    let mut batches = vec![];
    let mut done = 0;
    while done < rows {
        let n = batch_size.min(rows - done);
        let keys: Vec<u64> = (0..n).map(|_| rng.next() % groups).collect();
        let k =
            Int64Array::from_iter(
                keys.iter()
                    .map(|&g| if g % 97 == 0 { None } else { Some(g as i64) }),
            );
        let k2 = Int32Array::from_iter(keys.iter().map(|&g| Some((g % 7) as i32)));
        let s = StringArray::from_iter(keys.iter().map(|&g| {
            if g % 89 == 0 {
                None
            } else {
                Some(format!("group-{}", g / 7))
            }
        }));
        let v = Int64Array::from_iter((0..n).map(|i| {
            let x = rng.next();
            if x.is_multiple_of(13) {
                None
            } else {
                Some((x % 1000) as i64 - 500 + i as i64)
            }
        }));
        let f = Float64Array::from_iter((0..n).map(|_| {
            let x = rng.next();
            if x.is_multiple_of(11) {
                None
            } else {
                Some((x % 2000) as f64)
            }
        }));
        let d = Decimal128Array::from_iter((0..n).map(|_| {
            let x = rng.next();
            if x.is_multiple_of(17) {
                None
            } else {
                Some((x % 1_000_000) as i128 - 500_000)
            }
        }))
        .with_precision_and_scale(10, 2)
        .unwrap();
        let columns: Vec<ArrayRef> = vec![
            Arc::new(k),
            Arc::new(k2),
            Arc::new(s),
            Arc::new(v),
            Arc::new(f),
            Arc::new(d),
        ];
        batches.push(RecordBatch::try_new(input_schema(), columns).unwrap());
        done += n;
    }
    batches
}

fn col(name: &str, schema: &Schema) -> Arc<dyn PhysicalExpr> {
    Arc::new(Column::new_with_schema(name, schema).unwrap())
}

fn aggregates(schema: &SchemaRef) -> Vec<Arc<AggregateFunctionExpr>> {
    let build = |udaf: Arc<AggregateUDF>, arg: &str, alias: &str| {
        Arc::new(
            AggregateExprBuilder::new(udaf, vec![col(arg, schema)])
                .schema(Arc::clone(schema))
                .alias(alias)
                .build()
                .unwrap(),
        )
    };
    let sum_int = Arc::new(AggregateUDF::new_from_impl(
        SumInteger::try_new(DataType::Int64, EvalMode::Legacy).unwrap(),
    ));
    let sum_decimal = Arc::new(AggregateUDF::new_from_impl(
        SumDecimal::try_new(
            DataType::Decimal128(20, 2),
            EvalMode::Legacy,
            None,
            Arc::new(QueryContextMap::default()),
        )
        .unwrap(),
    ));
    let avg = Arc::new(AggregateUDF::new_from_impl(Avg::new(
        "avg",
        DataType::Float64,
    )));
    vec![
        build(count_udaf(), "v", "count"),
        build(sum_int, "v", "sum_v"),
        build(sum_udaf(), "f", "sum_f"),
        build(min_udaf(), "v", "min_v"),
        build(max_udaf(), "f", "max_f"),
        build(avg, "f", "avg_f"),
        build(sum_decimal, "d", "sum_d"),
    ]
}

#[derive(Clone, Copy)]
enum Impl {
    DataFusion,
    Comet,
}

fn wrap(agg: AggregateExec, which: Impl) -> Arc<dyn ExecutionPlan> {
    match which {
        Impl::DataFusion => Arc::new(agg),
        Impl::Comet => Arc::new(
            CometPartitionedAggregateExec::try_from_aggregate(
                &agg,
                CometPartitionedAggregateConfig::default(),
            )
            .unwrap()
            .expect("supported aggregate"),
        ),
    }
}

/// `keys` aggregated in two stages, each run by `partial` and `final_`.
fn plan(
    batches: Vec<RecordBatch>,
    keys: &[&str],
    partial: Impl,
    final_: Impl,
) -> Arc<dyn ExecutionPlan> {
    let schema = input_schema();
    let input = MemorySourceConfig::try_new_exec(&[batches], Arc::clone(&schema), None).unwrap();
    let aggr = aggregates(&schema);
    let group_by = PhysicalGroupBy::new_single(
        keys.iter()
            .map(|k| (col(k, &schema), k.to_string()))
            .collect(),
    );
    let partial_agg = AggregateExec::try_new(
        AggregateMode::Partial,
        group_by,
        aggr.clone(),
        vec![None; aggr.len()],
        input,
        Arc::clone(&schema),
    )
    .unwrap();
    let partial_plan = wrap(partial_agg, partial);
    let partial_schema = partial_plan.schema();
    let final_group_by = PhysicalGroupBy::new_single(
        keys.iter()
            .map(|k| (col(k, &partial_schema), k.to_string()))
            .collect(),
    );
    let final_agg = AggregateExec::try_new(
        AggregateMode::Final,
        final_group_by,
        aggr.clone(),
        vec![None; aggr.len()],
        partial_plan,
        schema,
    )
    .unwrap();
    wrap(final_agg, final_)
}

fn context(memory_limit: Option<usize>, batch_size: usize) -> Arc<TaskContext> {
    let mut runtime = RuntimeEnvBuilder::new();
    if let Some(limit) = memory_limit {
        runtime = runtime.with_memory_limit(limit, 1.0);
    }
    Arc::new(
        TaskContext::default()
            .with_session_config(SessionConfig::new().with_batch_size(batch_size))
            .with_runtime(runtime.build_arc().unwrap()),
    )
}

fn rows(batches: &[RecordBatch]) -> Vec<String> {
    let options = FormatOptions::default().with_null("NULL");
    let mut out = vec![];
    for batch in batches {
        let formatters: Vec<_> = batch
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &options).unwrap())
            .collect();
        for row in 0..batch.num_rows() {
            let cells: Vec<String> = formatters
                .iter()
                .map(|f| f.value(row).to_string())
                .collect();
            out.push(cells.join("|"));
        }
    }
    out.sort();
    out
}

fn metric(plan: &Arc<dyn ExecutionPlan>, name: &str) -> usize {
    plan.metrics()
        .unwrap()
        .iter()
        .filter(|m| m.value().name() == name)
        .map(|m| match m.value() {
            MetricValue::Gauge { gauge, .. } => gauge.value(),
            other => other.as_usize(),
        })
        .max()
        .unwrap_or(0)
}

async fn run(plan: &Arc<dyn ExecutionPlan>, ctx: Arc<TaskContext>) -> Result<Vec<RecordBatch>> {
    collect(Arc::clone(plan), ctx).await
}

async fn check(
    rows_in: usize,
    groups: u64,
    keys: &[&str],
    memory_limit: Option<usize>,
) -> Arc<dyn ExecutionPlan> {
    let batch_size = 1024;
    let batches = input_batches(rows_in, groups, batch_size, 42);
    let expected = rows(
        &run(
            &plan(batches.clone(), keys, Impl::DataFusion, Impl::DataFusion),
            context(None, batch_size),
        )
        .await
        .unwrap(),
    );
    let mut comet_final = None;
    for (partial, final_) in [
        (Impl::Comet, Impl::Comet),
        (Impl::DataFusion, Impl::Comet),
        (Impl::Comet, Impl::DataFusion),
    ] {
        let p = plan(batches.clone(), keys, partial, final_);
        let ctx = match final_ {
            Impl::Comet => context(memory_limit, batch_size),
            Impl::DataFusion => context(None, batch_size),
        };
        let out = run(&p, ctx).await.unwrap();
        assert!(out.iter().all(|b| b.num_rows() <= batch_size));
        assert_eq!(rows(&out), expected);
        if matches!(final_, Impl::Comet) && matches!(partial, Impl::Comet) {
            comet_final = Some(p);
        }
    }
    comet_final.unwrap()
}

#[tokio::test]
async fn few_groups_single_key() {
    let plan = check(50_000, 100, &["k"], None).await;
    assert_eq!(metric(&plan, "spill_count"), 0);
}

#[tokio::test]
async fn many_groups_multi_key() {
    check(60_000, 40_000, &["k2", "s"], None).await;
}

#[tokio::test]
async fn final_spills_by_partition() {
    let plan = check(200_000, 150_000, &["k"], Some(4 << 20)).await;
    assert!(metric(&plan, "spill_count") > 0);
    assert!(metric(&plan, "spilled_bytes") > 0);
    assert!(metric(&plan, "spill_partitions_read") > 0);
}

#[tokio::test]
async fn final_splits_partitions_that_do_not_fit() {
    let plan = check(200_000, 150_000, &["k2", "s"], Some(1 << 20)).await;
    assert!(
        metric(&plan, "spill_levels") >= 2,
        "{}",
        metric(&plan, "spill_levels")
    );
}

#[tokio::test]
async fn empty_input() {
    let p = plan(vec![], &["k"], Impl::Comet, Impl::Comet);
    let out = run(&p, context(None, 1024)).await.unwrap();
    assert_eq!(out.iter().map(|b| b.num_rows()).sum::<usize>(), 0);
}

#[test]
fn falls_back_without_group_by() {
    let schema = input_schema();
    let input = MemorySourceConfig::try_new_exec(&[vec![]], Arc::clone(&schema), None).unwrap();
    let aggr = aggregates(&schema);
    let agg = AggregateExec::try_new(
        AggregateMode::Partial,
        PhysicalGroupBy::new_single(vec![]),
        aggr.clone(),
        vec![None; aggr.len()],
        input,
        schema,
    )
    .unwrap();
    assert!(CometPartitionedAggregateExec::try_from_aggregate(
        &agg,
        CometPartitionedAggregateConfig::default()
    )
    .unwrap()
    .is_none());
}

#[test]
fn output_batches_own_their_buffers() {
    let column: ArrayRef = Arc::new(Int64Array::from_iter_values(0..10_000));
    let copy = super::copy_rows(&column, 5_000, 100).unwrap();
    assert_eq!(copy.len(), 100);
    assert!(copy.get_array_memory_size() < column.get_array_memory_size() / 10);
}
