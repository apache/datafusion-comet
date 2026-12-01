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

use arrow::array::builder::StringBuilder;
use arrow::array::{ArrayRef, Int32Array, StringArray};
use criterion::{criterion_group, criterion_main, Criterion};
use datafusion::common::ScalarValue;
use datafusion::physical_plan::ColumnarValue;
use datafusion_comet_spark_expr::{spark_lpad, spark_rpad};
use rand::{rngs::StdRng, RngExt, SeedableRng};
use std::hint::black_box;
use std::sync::Arc;

fn create_string_array(size: usize) -> ArrayRef {
    let mut builder = StringBuilder::new();
    for i in 0..size {
        if i % 10 == 0 {
            builder.append_null();
        } else {
            builder.append_value(format!("string{}", i % 100));
        }
    }
    Arc::new(builder.finish())
}

fn create_length_array(size: usize) -> ArrayRef {
    Arc::new(Int32Array::from(
        (0..size).map(|i| (i % 24) as i32).collect::<Vec<_>>(),
    ))
}

fn criterion_benchmark(c: &mut Criterion) {
    let size = 8192;
    let string_array = create_string_array(size);
    let length_array = create_length_array(size);

    // lpad with default padding (space)
    c.bench_function("spark_lpad: default padding", |b| {
        let args = vec![
            ColumnarValue::Array(Arc::clone(&string_array)),
            ColumnarValue::Scalar(ScalarValue::Int32(Some(20))),
        ];
        b.iter(|| black_box(spark_lpad(black_box(&args)).unwrap()))
    });

    // lpad with custom padding character
    c.bench_function("spark_lpad: custom padding", |b| {
        let args = vec![
            ColumnarValue::Array(Arc::clone(&string_array)),
            ColumnarValue::Scalar(ScalarValue::Int32(Some(20))),
            ColumnarValue::Scalar(ScalarValue::Utf8(Some("*".to_string()))),
        ];
        b.iter(|| black_box(spark_lpad(black_box(&args)).unwrap()))
    });

    // rpad with default padding (space)
    c.bench_function("spark_rpad: default padding", |b| {
        let args = vec![
            ColumnarValue::Array(Arc::clone(&string_array)),
            ColumnarValue::Scalar(ScalarValue::Int32(Some(20))),
        ];
        b.iter(|| black_box(spark_rpad(black_box(&args)).unwrap()))
    });

    // rpad with custom padding character
    c.bench_function("spark_rpad: custom padding", |b| {
        let args = vec![
            ColumnarValue::Array(Arc::clone(&string_array)),
            ColumnarValue::Scalar(ScalarValue::Int32(Some(20))),
            ColumnarValue::Scalar(ScalarValue::Utf8(Some("*".to_string()))),
        ];
        b.iter(|| black_box(spark_rpad(black_box(&args)).unwrap()))
    });

    // lpad with multi-character padding string
    c.bench_function("spark_lpad: multi-char padding", |b| {
        let args = vec![
            ColumnarValue::Array(Arc::clone(&string_array)),
            ColumnarValue::Scalar(ScalarValue::Int32(Some(20))),
            ColumnarValue::Scalar(ScalarValue::Utf8(Some("abc".to_string()))),
        ];
        b.iter(|| black_box(spark_lpad(black_box(&args)).unwrap()))
    });

    // rpad with multi-character padding string
    c.bench_function("spark_rpad: multi-char padding", |b| {
        let args = vec![
            ColumnarValue::Array(Arc::clone(&string_array)),
            ColumnarValue::Scalar(ScalarValue::Int32(Some(20))),
            ColumnarValue::Scalar(ScalarValue::Utf8(Some("abc".to_string()))),
        ];
        b.iter(|| black_box(spark_rpad(black_box(&args)).unwrap()))
    });

    // lpad with truncation (target length shorter than some strings)
    c.bench_function("spark_lpad: with truncation", |b| {
        let args = vec![
            ColumnarValue::Array(Arc::clone(&string_array)),
            ColumnarValue::Scalar(ScalarValue::Int32(Some(5))),
        ];
        b.iter(|| black_box(spark_lpad(black_box(&args)).unwrap()))
    });

    // rpad with truncation (target length shorter than some strings)
    c.bench_function("spark_rpad: with truncation", |b| {
        let args = vec![
            ColumnarValue::Array(Arc::clone(&string_array)),
            ColumnarValue::Scalar(ScalarValue::Int32(Some(5))),
        ];
        b.iter(|| black_box(spark_rpad(black_box(&args)).unwrap()))
    });

    // lpad with the target length taken from a column
    c.bench_function("spark_lpad: length from column", |b| {
        let args = vec![
            ColumnarValue::Array(Arc::clone(&string_array)),
            ColumnarValue::Array(Arc::clone(&length_array)),
        ];
        b.iter(|| black_box(spark_lpad(black_box(&args)).unwrap()))
    });

    // rpad with the target length taken from a column
    c.bench_function("spark_rpad: length from column", |b| {
        let args = vec![
            ColumnarValue::Array(Arc::clone(&string_array)),
            ColumnarValue::Array(Arc::clone(&length_array)),
        ];
        b.iter(|| black_box(spark_rpad(black_box(&args)).unwrap()))
    });

    // rpad with the target length from a column and a multi-char padding string
    c.bench_function("spark_rpad: length from column, multi-char padding", |b| {
        let args = vec![
            ColumnarValue::Array(Arc::clone(&string_array)),
            ColumnarValue::Array(Arc::clone(&length_array)),
            ColumnarValue::Scalar(ScalarValue::Utf8(Some("abc".to_string()))),
        ];
        b.iter(|| black_box(spark_rpad(black_box(&args)).unwrap()))
    });
}

fn review_shapes(c: &mut Criterion) {
    let mut group = c.benchmark_group("padding_review");
    for (charset, unit, pattern) in [
        ("ascii", "abcdefghij", " "),
        ("utf8", "é中🙂abcé中🙂a", "中ab"),
    ] {
        for (width, repeats) in [("short", 1), ("long", 32)] {
            for (nulls, null_every) in [("no_nulls", 0), ("sparse_nulls", 10), ("dense_nulls", 2)] {
                let mut rng = StdRng::seed_from_u64(42);
                let strings = ColumnarValue::Array(Arc::new(StringArray::from(
                    (0..8192)
                        .map(|i| {
                            if null_every > 0 && i % null_every == 0 {
                                None
                            } else {
                                Some(unit.repeat(repeats))
                            }
                        })
                        .collect::<Vec<_>>(),
                )));
                let input_chars = (10 * repeats) as i32;
                for (shape, scalar) in [
                    ("pad_scalar", true),
                    ("truncate_scalar", true),
                    ("pad_column", false),
                    ("truncate_column", false),
                    ("mixed_random_column", false),
                ] {
                    let target = if shape.starts_with("pad_") {
                        input_chars + 10
                    } else {
                        5
                    };
                    let length = if scalar {
                        ColumnarValue::Scalar(ScalarValue::Int32(Some(target)))
                    } else {
                        ColumnarValue::Array(Arc::new(Int32Array::from(
                            (0..8192)
                                .map(|_| {
                                    if shape == "mixed_random_column" {
                                        rng.random_range(-2..=input_chars + 20)
                                    } else {
                                        target + rng.random_range(0..3)
                                    }
                                })
                                .collect::<Vec<_>>(),
                        )))
                    };
                    let args = [
                        strings.clone(),
                        length,
                        ColumnarValue::Scalar(ScalarValue::Utf8(Some(pattern.to_owned()))),
                    ];
                    group.bench_function(format!("{charset}/{width}/{nulls}/{shape}"), |b| {
                        b.iter(|| black_box(spark_lpad(black_box(&args)).unwrap()))
                    });
                }
            }
        }
    }
    group.finish();
}

criterion_group!(benches, criterion_benchmark, review_shapes);
criterion_main!(benches);
