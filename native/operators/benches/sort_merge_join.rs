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

//! Compares `CometSortMergeJoinExec` with DataFusion's `SortMergeJoinExec` on sorted inputs.

use std::sync::Arc;

use arrow::array::{Int64Array, RecordBatch, StringArray};
use arrow::compute::SortOptions;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion};
use datafusion::common::{JoinType, NullEquality};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::PhysicalExprRef;
use datafusion::physical_plan::joins::SortMergeJoinExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::{collect, ExecutionPlan};
use datafusion::prelude::SessionContext;
use datafusion_comet_operators::CometSortMergeJoinExec;
use tokio::runtime::Runtime;

const BATCH: usize = 8192;

fn schema(prefix: &str, string_key: bool) -> SchemaRef {
    let key_type = if string_key {
        DataType::Utf8
    } else {
        DataType::Int64
    };
    Arc::new(Schema::new(vec![
        Field::new(format!("{prefix}_k"), key_type, true),
        Field::new(format!("{prefix}_a"), DataType::Int64, false),
        Field::new(format!("{prefix}_b"), DataType::Utf8, false),
    ]))
}

fn batches(prefix: &str, keys: Vec<i64>, string_key: bool) -> (SchemaRef, Vec<RecordBatch>) {
    batches_of(prefix, keys, string_key, BATCH)
}

fn batches_of(
    prefix: &str,
    mut keys: Vec<i64>,
    string_key: bool,
    batch_size: usize,
) -> (SchemaRef, Vec<RecordBatch>) {
    keys.sort_unstable();
    let schema = schema(prefix, string_key);
    let batches = keys
        .chunks(batch_size)
        .map(|chunk| {
            let key: Arc<dyn arrow::array::Array> = if string_key {
                Arc::new(
                    chunk
                        .iter()
                        .map(|k| Some(format!("key-{k:012}")))
                        .collect::<StringArray>(),
                )
            } else {
                Arc::new(Int64Array::from(chunk.to_vec()))
            };
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    key,
                    Arc::new(Int64Array::from_iter_values(chunk.iter().map(|k| k * 3))),
                    Arc::new(StringArray::from_iter_values(
                        chunk.iter().map(|k| format!("payload-{k}")),
                    )),
                ],
            )
            .unwrap()
        })
        .collect();
    (schema, batches)
}

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> i64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n) as i64
    }
}

struct Inputs {
    name: &'static str,
    left: (SchemaRef, Vec<RecordBatch>),
    right: (SchemaRef, Vec<RecordBatch>),
}

fn inputs() -> Vec<Inputs> {
    const N: i64 = 1 << 20;
    let mut rng = Rng(0x2545_F491_4F6C_DD1D);
    vec![
        Inputs {
            name: "one_to_one",
            left: batches("l", (0..N).collect(), false),
            right: batches("r", (0..N).collect(), false),
        },
        Inputs {
            name: "fk_pk_x4",
            left: batches("l", (0..N).map(|i| i / 4).collect(), false),
            right: batches("r", (0..N / 4).collect(), false),
        },
        Inputs {
            name: "sparse_1_in_10",
            left: batches("l", (0..N).collect(), false),
            right: batches("r", (0..N / 10).map(|i| i * 10).collect(), false),
        },
        Inputs {
            name: "random_dups",
            left: batches(
                "l",
                (0..N).map(|_| rng.below(N as u64 / 2)).collect(),
                false,
            ),
            right: batches(
                "r",
                (0..N).map(|_| rng.below(N as u64 / 2)).collect(),
                false,
            ),
        },
        // Like TPC-H q5's orders/lineitem join: unique streamed keys, four buffered rows per key,
        // and only one key in six on the streamed side.
        Inputs {
            name: "sparse_pk_fk_x4",
            left: batches("l", (0..N / 4).map(|i| i * 6).collect(), false),
            right: batches("r", (0..N * 6).map(|i| i / 4).collect(), false),
        },
        Inputs {
            name: "string_key_fk_pk_x4",
            left: batches("l", (0..N).map(|i| i / 4).collect(), true),
            right: batches("r", (0..N / 4).collect(), true),
        },
        // Every key has 100 rows on each side, so each streamed row pairs with a run of 100
        // buffered rows.
        Inputs {
            name: "many_to_many_x100",
            left: batches("l", (0..20_000).map(|i| i / 100).collect(), false),
            right: batches("r", (0..20_000).map(|i| i / 100).collect(), false),
        },
        // Eight keys of 8,192 buffered rows in batches of 64 rows, so each key group spans 128
        // buffered batches, and four streamed rows per key.
        Inputs {
            name: "group_spans_small_batches",
            left: batches("l", (0..32).map(|i| i / 4).collect(), false),
            right: batches_of("r", (0..8 * 8192).map(|i| i / 8192).collect(), false, 64),
        },
    ]
}

fn plans(inputs: &Inputs, join_type: JoinType) -> (Arc<dyn ExecutionPlan>, Arc<dyn ExecutionPlan>) {
    let source = |(schema, batches): &(SchemaRef, Vec<RecordBatch>)| {
        MemorySourceConfig::try_new_exec(std::slice::from_ref(batches), Arc::clone(schema), None)
            .unwrap() as Arc<dyn ExecutionPlan>
    };
    let on = || {
        let l: PhysicalExprRef = Arc::new(Column::new("l_k", 0));
        let r: PhysicalExprRef = Arc::new(Column::new("r_k", 0));
        vec![(l, r)]
    };
    let comet = Arc::new(
        CometSortMergeJoinExec::try_new(
            source(&inputs.left),
            source(&inputs.right),
            on(),
            join_type,
            vec![SortOptions::default()],
        )
        .unwrap(),
    );
    let datafusion = Arc::new(
        SortMergeJoinExec::try_new(
            source(&inputs.left),
            source(&inputs.right),
            on(),
            None,
            join_type,
            vec![SortOptions::default()],
            NullEquality::NullEqualsNothing,
        )
        .unwrap(),
    );
    (comet, datafusion)
}

fn run(runtime: &Runtime, plan: &Arc<dyn ExecutionPlan>, ctx: &Arc<TaskContext>) -> usize {
    runtime.block_on(async {
        collect(Arc::clone(plan), Arc::clone(ctx))
            .await
            .unwrap()
            .iter()
            .map(|b| b.num_rows())
            .sum()
    })
}

fn criterion_benchmark(c: &mut Criterion) {
    let runtime = Runtime::new().unwrap();
    let ctx = SessionContext::new().task_ctx();
    let cases: &[(&str, &[JoinType])] = &[
        ("one_to_one", &[JoinType::Inner]),
        (
            "fk_pk_x4",
            &[
                JoinType::Inner,
                JoinType::Right,
                JoinType::LeftSemi,
                JoinType::LeftAnti,
            ],
        ),
        ("sparse_1_in_10", &[JoinType::Inner, JoinType::Left]),
        ("random_dups", &[JoinType::Inner, JoinType::Full]),
        ("sparse_pk_fk_x4", &[JoinType::Inner]),
        ("string_key_fk_pk_x4", &[JoinType::Inner]),
        ("many_to_many_x100", &[JoinType::Inner, JoinType::Full]),
        ("group_spans_small_batches", &[JoinType::Inner]),
    ];
    let all = inputs();
    for (name, join_types) in cases {
        let inputs = all.iter().find(|i| i.name == *name).unwrap();
        let mut group = c.benchmark_group(format!("smj_{name}"));
        group.sample_size(10);
        for join_type in *join_types {
            let (comet, datafusion) = plans(inputs, *join_type);
            assert_eq!(
                run(&runtime, &comet, &ctx),
                run(&runtime, &datafusion, &ctx)
            );
            group.bench_with_input(BenchmarkId::new("comet", join_type), join_type, |b, _| {
                b.iter(|| run(&runtime, &comet, &ctx))
            });
            group.bench_with_input(
                BenchmarkId::new("datafusion", join_type),
                join_type,
                |b, _| b.iter(|| run(&runtime, &datafusion, &ctx)),
            );
        }
        group.finish();
    }

    // Spark projects the join's output to `l_a` and `r_a`: once above the join, and once pushed
    // into it, so the join holds and copies only those columns.
    let projected: &[(&str, JoinType)] = &[
        ("fk_pk_x4", JoinType::Inner),
        ("random_dups", JoinType::Full),
        ("sparse_pk_fk_x4", JoinType::Inner),
        ("string_key_fk_pk_x4", JoinType::Inner),
        ("many_to_many_x100", JoinType::Inner),
    ];
    let mut group = c.benchmark_group("smj_projected");
    group.sample_size(10);
    for (name, join_type) in projected {
        let inputs = all.iter().find(|i| i.name == *name).unwrap();
        let (comet, _) = plans(inputs, *join_type);
        let project = |join: Arc<dyn ExecutionPlan>, indices: [usize; 2]| {
            let schema = join.schema();
            let exprs = indices.iter().enumerate().map(|(i, &c)| {
                let column: PhysicalExprRef = Arc::new(Column::new(schema.field(c).name(), c));
                (column, format!("col_{i}"))
            });
            Arc::new(ProjectionExec::try_new(exprs, join).unwrap()) as Arc<dyn ExecutionPlan>
        };
        let above = project(Arc::clone(&comet), [1, 4]);
        let join = comet.downcast_ref::<CometSortMergeJoinExec>().unwrap();
        let pushed = project(Arc::new(join.projected(vec![1, 4]).unwrap()), [0, 1]);
        assert_eq!(run(&runtime, &above, &ctx), run(&runtime, &pushed, &ctx));
        let id = format!("{name}/{join_type}");
        group.bench_with_input(BenchmarkId::new("project_above", &id), &id, |b, _| {
            b.iter(|| run(&runtime, &above, &ctx))
        });
        group.bench_with_input(BenchmarkId::new("project_pushed", &id), &id, |b, _| {
            b.iter(|| run(&runtime, &pushed, &ctx))
        });
    }
    group.finish();
}

criterion_group!(benches, criterion_benchmark);
criterion_main!(benches);
