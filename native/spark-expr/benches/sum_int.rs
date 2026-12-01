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

//! Integer SUM row and grouped accumulators (`Legacy`, `Ansi`, `Try`) across
//! `Int8`/`Int16`/`Int32`/`Int64`, null densities, optional filters, and `merge_batch`,
//! driven directly through `Accumulator` and `GroupsAccumulator`.

use arrow::array::{ArrayRef, BooleanArray, Int16Array, Int32Array, Int64Array, Int8Array};
use arrow::datatypes::{DataType, Field, Schema};
use criterion::{criterion_group, criterion_main, Criterion};
use datafusion::logical_expr::function::AccumulatorArgs;
use datafusion::logical_expr::{AggregateUDFImpl, EmitTo};
use datafusion_comet_spark_expr::{EvalMode, SumInteger};
use std::hint::black_box;
use std::sync::Arc;

#[path = "common/mod.rs"]
mod common;
use common::is_null;

const ROWS: usize = 8192;
const BATCHES: usize = 10;
const NUM_GROUPS: usize = 1024;

const MODES: [(&str, EvalMode); 3] = [
    ("legacy", EvalMode::Legacy),
    ("ansi", EvalMode::Ansi),
    ("try", EvalMode::Try),
];

fn int_inputs(null_ratio: f64) -> Vec<(&'static str, DataType, ArrayRef)> {
    let i8_arr: ArrayRef = Arc::new(
        (0..ROWS)
            .map(|i| (!is_null(i, null_ratio)).then_some((i % 100) as i8))
            .collect::<Int8Array>(),
    );
    let i16_arr: ArrayRef = Arc::new(
        (0..ROWS)
            .map(|i| (!is_null(i, null_ratio)).then_some((i % 1000) as i16))
            .collect::<Int16Array>(),
    );
    let i32_arr: ArrayRef = Arc::new(
        (0..ROWS)
            .map(|i| (!is_null(i, null_ratio)).then_some(i as i32))
            .collect::<Int32Array>(),
    );
    let i64_arr: ArrayRef = Arc::new(
        (0..ROWS)
            .map(|i| (!is_null(i, null_ratio)).then_some(i as i64))
            .collect::<Int64Array>(),
    );

    vec![
        ("i8", DataType::Int8, i8_arr),
        ("i16", DataType::Int16, i16_arr),
        ("i32", DataType::Int32, i32_arr),
        ("i64", DataType::Int64, i64_arr),
    ]
}

fn make_acc_args<'a>(
    schema: &'a Schema,
    expr_fields: &'a [Arc<Field>],
    return_field: Arc<Field>,
) -> AccumulatorArgs<'a> {
    AccumulatorArgs {
        return_field,
        schema,
        ignore_nulls: false,
        order_bys: &[],
        name: "sum",
        is_distinct: false,
        is_reversed: false,
        exprs: &[],
        expr_fields,
    }
}

fn criterion_benchmark(c: &mut Criterion) {
    let return_field = Arc::new(Field::new("sum", DataType::Int64, true));
    let group_indices: Vec<usize> = (0..ROWS).map(|i| i % NUM_GROUPS).collect();
    let filter = BooleanArray::from((0..ROWS).map(|i| i % 2 == 0).collect::<Vec<_>>());

    let mut row_group = c.benchmark_group("sum_int_row");
    for (null_name, null_ratio) in [("no_nulls", 0.0), ("sparse", 0.1)] {
        for (type_name, data_type, array) in int_inputs(null_ratio) {
            let schema = Schema::new(vec![Field::new("c0", data_type.clone(), true)]);
            let expr_fields = vec![Arc::new(Field::new("c0", data_type.clone(), true))];
            let values = vec![array];

            for (mode_name, eval_mode) in MODES {
                let udf = SumInteger::try_new(data_type.clone(), eval_mode).unwrap();
                row_group.bench_function(format!("{type_name}_{null_name}_{mode_name}"), |b| {
                    b.iter(|| {
                        let args = make_acc_args(&schema, &expr_fields, return_field.clone());
                        let mut acc = udf.accumulator(args).unwrap();
                        for _ in 0..BATCHES {
                            acc.update_batch(&values).unwrap();
                        }
                        black_box(acc.evaluate().unwrap())
                    })
                });
            }
        }
    }
    row_group.finish();

    let mut groups_group = c.benchmark_group("sum_int_groups");
    for (null_name, null_ratio) in [("no_nulls", 0.0), ("sparse", 0.1)] {
        for (type_name, data_type, array) in int_inputs(null_ratio) {
            let schema = Schema::new(vec![Field::new("c0", data_type.clone(), true)]);
            let expr_fields = vec![Arc::new(Field::new("c0", data_type.clone(), true))];
            let values = vec![array];

            for (mode_name, eval_mode) in MODES {
                let udf = SumInteger::try_new(data_type.clone(), eval_mode).unwrap();
                groups_group.bench_function(
                    format!("{type_name}_{null_name}_{mode_name}"),
                    |b| {
                        b.iter(|| {
                            let args = make_acc_args(&schema, &expr_fields, return_field.clone());
                            let mut acc = udf.create_groups_accumulator(args).unwrap();
                            for _ in 0..BATCHES {
                                acc.update_batch(&values, &group_indices, None, NUM_GROUPS)
                                    .unwrap();
                            }
                            black_box(acc.evaluate(EmitTo::All).unwrap())
                        })
                    },
                );
            }
        }
    }

    // Filtered grouped update_batch path on Int64
    let i64_schema = Schema::new(vec![Field::new("c0", DataType::Int64, true)]);
    let i64_expr_fields = vec![Arc::new(Field::new("c0", DataType::Int64, true))];
    let i64_values = vec![int_inputs(0.0).pop().unwrap().2];
    for (mode_name, eval_mode) in MODES {
        let udf = SumInteger::try_new(DataType::Int64, eval_mode).unwrap();
        groups_group.bench_function(format!("i64_filtered_{mode_name}"), |b| {
            b.iter(|| {
                let args = make_acc_args(&i64_schema, &i64_expr_fields, return_field.clone());
                let mut acc = udf.create_groups_accumulator(args).unwrap();
                for _ in 0..BATCHES {
                    acc.update_batch(&i64_values, &group_indices, Some(&filter), NUM_GROUPS)
                        .unwrap();
                }
                black_box(acc.evaluate(EmitTo::All).unwrap())
            })
        });
    }
    groups_group.finish();

    let mut merge_group = c.benchmark_group("sum_int_merge");
    let sum_states: ArrayRef = Arc::new(Int64Array::from_iter_values(0..ROWS as i64));
    let has_all_nulls_states: ArrayRef = Arc::new(BooleanArray::from(vec![false; ROWS]));
    for (mode_name, eval_mode) in MODES {
        let udf = SumInteger::try_new(DataType::Int64, eval_mode).unwrap();
        let states = if eval_mode == EvalMode::Try {
            vec![sum_states.clone(), has_all_nulls_states.clone()]
        } else {
            vec![sum_states.clone()]
        };

        merge_group.bench_function(format!("row_{mode_name}"), |b| {
            b.iter(|| {
                let args = make_acc_args(&i64_schema, &i64_expr_fields, return_field.clone());
                let mut acc = udf.accumulator(args).unwrap();
                for _ in 0..BATCHES {
                    acc.merge_batch(&states).unwrap();
                }
                black_box(acc.evaluate().unwrap())
            })
        });

        merge_group.bench_function(format!("groups_{mode_name}"), |b| {
            b.iter(|| {
                let args = make_acc_args(&i64_schema, &i64_expr_fields, return_field.clone());
                let mut acc = udf.create_groups_accumulator(args).unwrap();
                for _ in 0..BATCHES {
                    acc.merge_batch(&states, &group_indices, NUM_GROUPS)
                        .unwrap();
                }
                black_box(acc.evaluate(EmitTo::All).unwrap())
            })
        });
    }
    merge_group.finish();
}

criterion_group!(benches, criterion_benchmark);
criterion_main!(benches);
