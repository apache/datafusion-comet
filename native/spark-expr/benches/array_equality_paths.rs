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

//! Compare the native functions that `CometArrayRemove` and `CometArrayPosition` choose between,
//! for the element types they send to datafusion-spark: datafusion-spark's `array_remove` against
//! DataFusion's `array_remove_all` (flat elements without floats) or Comet's `spark_array_remove`
//! (nested floats), and datafusion-spark's `array_position` against Comet's
//! `spark_array_position` for nested elements. Lists have a constant length or a random one, and
//! the value is a scalar or one per row.

use arrow::array::{ArrayRef, Float64Array, Int64Array, ListArray, StringArray};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::datatypes::Field;
use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion};
use datafusion::common::config::ConfigOptions;
use datafusion::common::ScalarValue;
use datafusion::functions_nested::remove::array_remove_all_udf;
use datafusion::logical_expr::{ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF};
use datafusion_comet_spark_expr::{SparkArrayPositionFunc, SparkArrayRemove};
use datafusion_spark::function::array::array_position::SparkArrayPosition;
use datafusion_spark::function::array::array_remove::SparkArrayRemove as DataFusionSparkArrayRemove;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use std::hint::black_box;
use std::sync::Arc;
use std::time::Duration;

const ROWS: usize = 8192;

#[derive(Clone, Copy)]
enum Elem {
    I64,
    F64,
    Str,
    List(&'static Elem),
}

impl Elem {
    fn name(self) -> String {
        match self {
            Elem::I64 => "i64".to_string(),
            Elem::F64 => "f64".to_string(),
            Elem::Str => "str".to_string(),
            Elem::List(inner) => format!("list_{}", inner.name()),
        }
    }
}

/// `n` values of type `e`, drawn from 64 distinct values so that the value often matches.
fn values(rng: &mut StdRng, e: Elem, n: usize, nulls: bool) -> ArrayRef {
    let valid: Vec<bool> = (0..n).map(|_| !nulls || rng.random_bool(0.9)).collect();
    match e {
        Elem::I64 => Arc::new(Int64Array::from_iter(
            valid.iter().map(|v| v.then(|| rng.random_range(0..64i64))),
        )),
        Elem::F64 => Arc::new(Float64Array::from_iter(
            valid
                .iter()
                .map(|v| v.then(|| rng.random_range(0..64i64) as f64 * 0.5)),
        )),
        Elem::Str => {
            Arc::new(StringArray::from_iter(valid.iter().map(|v| {
                v.then(|| format!("value_{:03}", rng.random_range(0..64)))
            })))
        }
        Elem::List(inner) => lists(rng, *inner, n, 3, false, nulls),
    }
}

/// `rows` lists of `len` elements, or of 0 to `2 * len` elements if `random_len`.
fn lists(
    rng: &mut StdRng,
    e: Elem,
    rows: usize,
    len: usize,
    random_len: bool,
    nulls: bool,
) -> ArrayRef {
    let lens: Vec<usize> = (0..rows)
        .map(|_| {
            if random_len {
                rng.random_range(0..=2 * len)
            } else {
                len
            }
        })
        .collect();
    let child = values(rng, e, lens.iter().sum(), nulls);
    let row_nulls = nulls.then(|| NullBuffer::from_iter((0..rows).map(|_| rng.random_bool(0.95))));
    Arc::new(ListArray::new(
        Arc::new(Field::new_list_field(child.data_type().clone(), true)),
        OffsetBuffer::from_lengths(lens),
        child,
        row_nulls,
    ))
}

fn args(udf: &ScalarUDF, args: Vec<ColumnarValue>) -> ScalarFunctionArgs {
    let arg_fields: Vec<_> = args
        .iter()
        .map(|a| Arc::new(Field::new("a", a.data_type(), true)))
        .collect();
    let scalars: Vec<Option<&ScalarValue>> = vec![None; args.len()];
    let return_field = udf
        .return_field_from_args(ReturnFieldArgs {
            arg_fields: &arg_fields,
            scalar_arguments: &scalars,
        })
        .unwrap();
    ScalarFunctionArgs {
        arg_fields,
        args,
        number_rows: ROWS,
        return_field,
        config_options: Arc::new(ConfigOptions::default()),
    }
}

fn criterion_benchmark(c: &mut Criterion) {
    let mut group = c.benchmark_group("array_equality_paths");
    group.sample_size(20);
    group.warm_up_time(Duration::from_millis(300));
    group.measurement_time(Duration::from_secs(2));

    let datafusion_remove_all = array_remove_all_udf();
    let comet_remove = ScalarUDF::new_from_impl(SparkArrayRemove::default());
    let comet_position = ScalarUDF::new_from_impl(SparkArrayPositionFunc::default());
    let spark_remove = ScalarUDF::new_from_impl(DataFusionSparkArrayRemove::default());
    let spark_position = ScalarUDF::new_from_impl(SparkArrayPosition::default());

    let mut rng = StdRng::seed_from_u64(1);
    for e in [
        Elem::I64,
        Elem::Str,
        Elem::List(&Elem::I64),
        Elem::List(&Elem::Str),
        Elem::List(&Elem::F64),
    ] {
        for (len, random_len) in [(8, false), (8, true), (50, false), (50, true)] {
            for nulls in [false, true] {
                let list = lists(&mut rng, e, ROWS, len, random_len, nulls);
                let elements = values(&mut rng, e, ROWS, false);
                let needle = ScalarValue::try_from_array(&elements, 0).unwrap();
                let shape = format!(
                    "{}/len={len}{}/nulls={nulls}",
                    e.name(),
                    if random_len { "_random" } else { "" }
                );
                let (remove_before, position) = match e {
                    Elem::List(Elem::F64) => (&comet_remove, true),
                    Elem::List(_) => (datafusion_remove_all.as_ref(), true),
                    _ => (datafusion_remove_all.as_ref(), false),
                };
                let mut cases = vec![("array_remove", remove_before, &spark_remove)];
                if position {
                    cases.push(("array_position", &comet_position, &spark_position));
                }
                for (value, value_arg) in [
                    ("scalar", ColumnarValue::Scalar(needle)),
                    ("column", ColumnarValue::Array(Arc::clone(&elements))),
                ] {
                    let call_args = vec![ColumnarValue::Array(Arc::clone(&list)), value_arg];
                    for (func, before, after) in &cases {
                        for (path, udf) in [("before", *before), ("datafusion_spark", *after)] {
                            let udf_args = args(udf, call_args.clone());
                            group.bench_function(
                                BenchmarkId::new(
                                    format!("{func}_{path}"),
                                    format!("{value}/{shape}"),
                                ),
                                |b| {
                                    b.iter(|| {
                                        black_box(udf.invoke_with_args(udf_args.clone()).unwrap())
                                    })
                                },
                            );
                        }
                    }
                }
            }
        }
    }
    group.finish();
}

criterion_group!(benches, criterion_benchmark);
criterion_main!(benches);
