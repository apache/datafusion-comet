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

use arrow::array::builder::{Float64Builder, ListBuilder, StringBuilder};
use arrow::array::ArrayRef;
use arrow::datatypes::Field;
use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion};
use datafusion::common::config::ConfigOptions;
use datafusion::common::ScalarValue;
use datafusion::execution::FunctionRegistry;
use datafusion::logical_expr::{ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl};
use datafusion::prelude::SessionContext;
use datafusion_comet_spark_expr::{register_all_comet_functions, SparkMapFromArrays};
use std::hint::black_box;
use std::sync::Arc;

const BATCH_SIZE: usize = 8192;

/// A `List<Utf8>` column of `BATCH_SIZE` rows, each holding `entries` strings. Values are made
/// distinct per row so the map constructor never hits a duplicate key.
fn string_list(entries: usize, prefix: &str) -> ArrayRef {
    let mut builder = ListBuilder::new(StringBuilder::new());
    for row in 0..BATCH_SIZE {
        for e in 0..entries {
            builder.values().append_value(format!("{prefix}{row}_{e}"));
        }
        builder.append(true);
    }
    Arc::new(builder.finish())
}

fn criterion_benchmark(c: &mut Criterion) {
    let udf = SparkMapFromArrays::default();
    let mut group = c.benchmark_group("map_from_arrays");
    for entries in [2usize, 8, 32] {
        let keys = string_list(entries, "k");
        let values = string_list(entries, "v");
        let return_type = udf
            .return_type(&[keys.data_type().clone(), values.data_type().clone()])
            .unwrap();
        let args = vec![
            ColumnarValue::Array(Arc::clone(&keys)),
            ColumnarValue::Array(Arc::clone(&values)),
        ];
        group.bench_with_input(BenchmarkId::from_parameter(entries), &args, |b, args| {
            b.iter(|| {
                black_box(
                    udf.invoke_with_args(ScalarFunctionArgs {
                        args: args.to_vec(),
                        arg_fields: vec![],
                        number_rows: BATCH_SIZE,
                        return_field: Arc::new(Field::new("result", return_type.clone(), true)),
                        config_options: Arc::new(ConfigOptions::default()),
                    })
                    .unwrap(),
                )
            })
        });
    }
    group.finish();
}

fn benchmark_float_keys(c: &mut Criterion) {
    const ENTRIES: usize = 8;

    let mut keys = ListBuilder::new(Float64Builder::new());
    for row in 0..BATCH_SIZE {
        for entry in 0..ENTRIES {
            keys.values().append_value((row * ENTRIES + entry) as f64);
        }
        keys.append(true);
    }
    let normalize = ScalarValue::Boolean(Some(true));
    let last_win = ScalarValue::Boolean(Some(false));
    let args = vec![
        ColumnarValue::Array(Arc::new(keys.finish())),
        ColumnarValue::Array(string_list(ENTRIES, "v")),
        ColumnarValue::Scalar(normalize.clone()),
        ColumnarValue::Scalar(last_win.clone()),
    ];
    let arg_fields: Vec<_> = args
        .iter()
        .zip(["keys", "values", "normalize", "last_win"])
        .map(|(arg, name)| Arc::new(Field::new(name, arg.data_type(), false)))
        .collect();
    let mut ctx = SessionContext::new();
    register_all_comet_functions(&mut ctx).unwrap();
    let udf = ctx.udf("spark_float_map").unwrap();
    let return_field = udf
        .inner()
        .return_field_from_args(ReturnFieldArgs {
            arg_fields: &arg_fields,
            scalar_arguments: &[None, None, Some(&normalize), Some(&last_win)],
        })
        .unwrap();
    let config_options = Arc::new(ConfigOptions::default());

    c.bench_function("map_from_arrays/float64_keys/8", |b| {
        b.iter(|| {
            black_box(
                udf.invoke_with_args(ScalarFunctionArgs {
                    args: args.clone(),
                    arg_fields: arg_fields.clone(),
                    number_rows: BATCH_SIZE,
                    return_field: Arc::clone(&return_field),
                    config_options: Arc::clone(&config_options),
                })
                .unwrap(),
            )
        });
    });
}

criterion_group!(benches, criterion_benchmark, benchmark_float_keys);
criterion_main!(benches);
