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

use arrow::array::{ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow::compute::SortOptions;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion};
use datafusion::common::{JoinSide, JoinType, NullEquality, ScalarValue};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
use datafusion::physical_expr::PhysicalExprRef;
use datafusion::physical_plan::joins::utils::{ColumnIndex, JoinFilter};
use datafusion::physical_plan::joins::SortMergeJoinExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::{collect, ExecutionPlan};
use datafusion::prelude::SessionContext;
use datafusion_comet_operators::CometSortMergeJoinExec;
use tokio::runtime::Runtime;

const BATCH: usize = 8192;

/// An input's schema and sorted batches.
type Input = (SchemaRef, Vec<RecordBatch>);

fn memory_source((schema, batches): &Input) -> Arc<dyn ExecutionPlan> {
    MemorySourceConfig::try_new_exec(std::slice::from_ref(batches), Arc::clone(schema), None)
        .unwrap()
}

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

fn batches(prefix: &str, keys: Vec<i64>, string_key: bool) -> Input {
    batches_of(prefix, keys, string_key, BATCH)
}

fn batches_of(prefix: &str, mut keys: Vec<i64>, string_key: bool, batch_size: usize) -> Input {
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
    left: Input,
    right: Input,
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
        // 256 streamed rows and 4 buffered rows per key, as when events join the few versions of
        // their entity: one run per buffered row is 64 times longer than one per streamed row.
        Inputs {
            name: "x256_to_x4",
            left: batches("l", (0..N / 4).map(|i| i / 256).collect(), false),
            right: batches("r", (0..N / 256).map(|i| i / 4).collect(), false),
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
    let on = || {
        let l: PhysicalExprRef = Arc::new(Column::new("l_k", 0));
        let r: PhysicalExprRef = Arc::new(Column::new("r_k", 0));
        vec![(l, r)]
    };
    let comet = Arc::new(
        CometSortMergeJoinExec::try_new(
            memory_source(&inputs.left),
            memory_source(&inputs.right),
            on(),
            join_type,
            vec![SortOptions::default()],
        )
        .unwrap(),
    );
    let datafusion = Arc::new(
        SortMergeJoinExec::try_new(
            memory_source(&inputs.left),
            memory_source(&inputs.right),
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

/// A join on `left[left_key] = right[right_key]` with the filter
/// `right[right_col] < left[left_col] + offset`, emitting the join schema's `projection`.
struct FilteredCase {
    name: &'static str,
    join_type: JoinType,
    left: Input,
    right: Input,
    left_key: usize,
    right_key: usize,
    left_col: usize,
    right_col: usize,
    offset: i64,
    projection: Vec<usize>,
}

fn int32_input(names: &[&str], rows: Vec<Vec<Option<i32>>>) -> Input {
    let schema = Arc::new(Schema::new(
        names
            .iter()
            .map(|n| Field::new(*n, DataType::Int32, true))
            .collect::<Vec<_>>(),
    ));
    let batches = rows
        .chunks(BATCH)
        .map(|chunk| {
            let columns = (0..names.len())
                .map(|c| Arc::new(chunk.iter().map(|r| r[c]).collect::<Int32Array>()) as ArrayRef)
                .collect();
            RecordBatch::try_new(Arc::clone(&schema), columns).unwrap()
        })
        .collect();
    (schema, batches)
}

/// TPC-DS q72's `catalog_sales` x `inventory` join on the item, as one task of the 10 TB run
/// sees it, scaled down: for each of 8 items, 1000 streamed rows with `cs_quantity` in 1..=100
/// and 3000 buffered rows with `inv_quantity_on_hand` in 0..1000. All 12 columns are Int32, as in
/// the cluster profile, and the join emits 9 of them. `inv_quantity_on_hand < cs_quantity +
/// offset` keeps about 5% of the pairs at offset 0. With `sorted`, each item's inventory rows
/// ascend on the quantity, so the passing pairs are one range per streamed row rather than
/// scattered.
fn q72_case(name: &'static str, join_type: JoinType, sorted: bool, offset: i64) -> FilteredCase {
    let (items, cs, inv) = (8, 1000, 3000);
    let mut rng = Rng(0x2545_F491_4F6C_DD1D);
    let mut left = Vec::with_capacity(items as usize * cs);
    let mut right = Vec::with_capacity(items as usize * inv);
    let mut order = 0;
    for item in 0..items {
        let item_sk = 1 + item * 509;
        for _ in 0..cs {
            order += 1;
            let promo = (rng.below(200) != 0).then(|| rng.below(1500) as i32);
            left.push(vec![
                Some(2_450_000 + rng.below(365) as i32),
                Some(2_450_000 + rng.below(500) as i32),
                Some(rng.below(1_920_800) as i32),
                Some(rng.below(7200) as i32),
                Some(item_sk),
                promo,
                Some(order),
                Some(1 + rng.below(100) as i32),
            ]);
        }
        let mut group: Vec<Vec<Option<i32>>> = (0..inv)
            .map(|i| {
                vec![
                    Some(2_450_000 + 7 * (i / 25) as i32),
                    Some(item_sk),
                    Some(1 + (i % 25) as i32),
                    Some(rng.below(1000) as i32),
                ]
            })
            .collect();
        if sorted {
            group.sort_by_key(|r| r[3]);
        }
        right.extend(group);
    }
    FilteredCase {
        name,
        join_type,
        left: int32_input(
            &[
                "cs_sold_date_sk",
                "cs_ship_date_sk",
                "cs_bill_cdemo_sk",
                "cs_bill_hdemo_sk",
                "cs_item_sk",
                "cs_promo_sk",
                "cs_order_number",
                "cs_quantity",
            ],
            left,
        ),
        right: int32_input(
            &[
                "inv_date_sk",
                "inv_item_sk",
                "inv_warehouse_sk",
                "inv_quantity_on_hand",
            ],
            right,
        ),
        left_key: 4,
        right_key: 1,
        left_col: 7,
        right_col: 3,
        offset,
        projection: vec![0, 1, 2, 3, 4, 5, 6, 8, 10],
    }
}

/// Int64 keys from `keys`, an Int64 value below `value_range` and a string payload, sorted on
/// the key.
fn keyed_input(prefix: &str, keys: Vec<i64>, value_range: u64, rng: &mut Rng) -> Input {
    let mut keys = keys;
    keys.sort_unstable();
    let schema = Arc::new(Schema::new(vec![
        Field::new(format!("{prefix}_k"), DataType::Int64, true),
        Field::new(format!("{prefix}_v"), DataType::Int64, true),
        Field::new(format!("{prefix}_s"), DataType::Utf8, true),
    ]));
    let batches = keys
        .chunks(BATCH)
        .map(|chunk| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(chunk.to_vec())),
                    Arc::new(Int64Array::from_iter_values(
                        chunk.iter().map(|_| rng.below(value_range)),
                    )),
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

/// Short key groups, where a filter can save little copying and costs its per-pair overhead:
/// `r_v < l_v + offset` with values in 0..1000 on both sides keeps about half of the pairs at
/// offset 0.
fn keyed_case(
    name: &'static str,
    join_type: JoinType,
    left_keys: Vec<i64>,
    right_keys: Vec<i64>,
    left_range: u64,
    offset: i64,
) -> FilteredCase {
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    FilteredCase {
        name,
        join_type,
        left: keyed_input("l", left_keys, left_range, &mut rng),
        right: keyed_input("r", right_keys, 1000, &mut rng),
        left_key: 0,
        right_key: 0,
        left_col: 1,
        right_col: 1,
        offset,
        projection: vec![0, 2, 5],
    }
}

fn filtered_cases() -> Vec<FilteredCase> {
    const N: i64 = 1 << 18;
    let many_to_many = || (0..20_000).map(|i| i / 100).collect();
    let one_to_one = |name, join_type, offset| {
        keyed_case(
            name,
            join_type,
            (0..N).collect(),
            (0..N).collect(),
            1000,
            offset,
        )
    };
    vec![
        q72_case("q72", JoinType::Inner, false, 0),
        q72_case("q72_sorted", JoinType::Inner, true, 0),
        q72_case("q72_high_pass", JoinType::Inner, false, 900),
        one_to_one("one_to_one_half", JoinType::Inner, 0),
        keyed_case(
            "fk_pk_x4_half",
            JoinType::Inner,
            (0..4 * N).map(|i| i / 4).collect(),
            (0..N).collect(),
            1000,
            0,
        ),
        // 100 rows per key on both sides, with left values in 0..100: about 5% pass.
        keyed_case(
            "many_to_many_x100_selective",
            JoinType::Inner,
            many_to_many(),
            many_to_many(),
            100,
            0,
        ),
        // Outer joins also output the rows whose pairs all fail. In q72's shape few streamed rows
        // do, and a full join outputs the inventory rows that pass with no catalog_sales row.
        q72_case("q72_left", JoinType::Left, false, 0),
        q72_case("q72_full", JoinType::Full, false, 0),
        one_to_one("one_to_one_half_left", JoinType::Left, 0),
        // `one_to_one_half` and `one_to_one_half_left` with every pair passing, the
        // well-predicted case.
        one_to_one("one_to_one_all", JoinType::Inner, 1000),
        one_to_one("one_to_one_all_left", JoinType::Left, 1000),
        keyed_case(
            "many_to_many_x100_selective_full",
            JoinType::Full,
            many_to_many(),
            many_to_many(),
            100,
            0,
        ),
        // Many small key groups share one set of pending pairs: one row a side decides both sides
        // in its run, and two rows a side track the buffered rows.
        one_to_one("one_to_one_half_full", JoinType::Full, 0),
        keyed_case(
            "two_to_two_half_full",
            JoinType::Full,
            (0..N).map(|i| i / 2).collect(),
            (0..N).map(|i| i / 2).collect(),
            1000,
            0,
        ),
        // 256 streamed rows and 4 buffered rows per key.
        keyed_case(
            "x256_to_x4_half",
            JoinType::Inner,
            (0..N).map(|i| i / 256).collect(),
            (0..N / 64).map(|i| i / 4).collect(),
            1000,
            0,
        ),
    ]
}

/// The case's join filter, `right[right_col] < left[left_col] + offset`.
fn case_filter(case: &FilteredCase) -> JoinFilter {
    let left = case.left.0.field(case.left_col).clone();
    let right = case.right.0.field(case.right_col).clone();
    let l: PhysicalExprRef = Arc::new(Column::new(left.name(), 0));
    let r: PhysicalExprRef = Arc::new(Column::new(right.name(), 1));
    let offset = match (case.offset, left.data_type()) {
        (0, _) => None,
        (offset, DataType::Int32) => Some(ScalarValue::Int32(Some(offset as i32))),
        (offset, _) => Some(ScalarValue::Int64(Some(offset))),
    };
    let bound = match offset {
        Some(offset) => Arc::new(BinaryExpr::new(
            l,
            Operator::Plus,
            Arc::new(Literal::new(offset)),
        )),
        None => l,
    };
    JoinFilter::new(
        Arc::new(BinaryExpr::new(r, Operator::Lt, bound)),
        vec![
            ColumnIndex {
                index: case.left_col,
                side: JoinSide::Left,
            },
            ColumnIndex {
                index: case.right_col,
                side: JoinSide::Right,
            },
        ],
        Arc::new(Schema::new(vec![left, right])),
    )
}

fn case_on(case: &FilteredCase) -> Vec<(PhysicalExprRef, PhysicalExprRef)> {
    let l: PhysicalExprRef = Arc::new(Column::new(
        case.left.0.field(case.left_key).name(),
        case.left_key,
    ));
    let r: PhysicalExprRef = Arc::new(Column::new(
        case.right.0.field(case.right_key).name(),
        case.right_key,
    ));
    vec![(l, r)]
}

/// The case's filtered join with the projection pushed in, in Comet's operator and in
/// DataFusion's, as Comet plans each.
fn filtered_plans(case: &FilteredCase) -> (Arc<dyn ExecutionPlan>, Arc<dyn ExecutionPlan>) {
    let comet = CometSortMergeJoinExec::try_new(
        memory_source(&case.left),
        memory_source(&case.right),
        case_on(case),
        case.join_type,
        vec![SortOptions::default()],
    )
    .unwrap()
    .with_filter(Some(case_filter(case)))
    .unwrap()
    .with_projection(Some(case.projection.clone()))
    .unwrap();
    let datafusion = SortMergeJoinExec::try_new(
        memory_source(&case.left),
        memory_source(&case.right),
        case_on(case),
        Some(case_filter(case)),
        case.join_type,
        vec![SortOptions::default()],
        NullEquality::NullEqualsNothing,
    )
    .unwrap()
    .with_projection(Some(case.projection.clone()))
    .unwrap();
    (Arc::new(comet), Arc::new(datafusion))
}

fn filtered_benchmark(c: &mut Criterion, runtime: &Runtime, ctx: &Arc<TaskContext>) {
    let mut group = c.benchmark_group("smj_filtered");
    group.sample_size(10);
    for case in filtered_cases() {
        let (comet, datafusion) = filtered_plans(&case);
        assert_eq!(
            run(runtime, &comet, ctx),
            run(runtime, &datafusion, ctx),
            "{}",
            case.name
        );
        group.bench_with_input(BenchmarkId::new("comet", case.name), &case.name, |b, _| {
            b.iter(|| run(runtime, &comet, ctx))
        });
        group.bench_with_input(
            BenchmarkId::new("datafusion", case.name),
            &case.name,
            |b, _| b.iter(|| run(runtime, &datafusion, ctx)),
        );
    }
    group.finish();
}

fn criterion_benchmark(c: &mut Criterion) {
    let runtime = Runtime::new().unwrap();
    let ctx = SessionContext::new().task_ctx();
    filtered_benchmark(c, &runtime, &ctx);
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
        ("x256_to_x4", &[JoinType::Inner]),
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
        let pushed = project(
            Arc::new(join.with_projection(Some(vec![1, 4])).unwrap()),
            [0, 1],
        );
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
