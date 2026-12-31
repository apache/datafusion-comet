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

//! `xxhash64` is the alternative Spark hash (e.g. `xxhash64()` and bucketing). It covers a
//! representative multi-column key across row counts and null ratios, plus the compatible type
//! families and fallback paths used by `spark_xxhash64`.

use arrow::array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Decimal128Array, DictionaryArray, Int32Array,
    ListArray, MapArray, StringArray, StructArray, Time64NanosecondArray,
};
use arrow::buffer::OffsetBuffer;
use arrow::compute::nullif;
use arrow::datatypes::{DataType, Field, Int32Type};
use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion};
use datafusion::common::ScalarValue;
use datafusion::config::ConfigOptions;
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl};
use datafusion_comet_spark_expr::spark_xxhash64;
use datafusion_spark::function::hash::xxhash64::SparkXxhash64;
use rand::{rngs::StdRng, seq::SliceRandom, SeedableRng};
use std::hint::black_box;
use std::sync::Arc;

#[path = "common/mod.rs"]
mod common;
use common::{f32_array, f64_array, i64_array, string_array, NULL_RATIOS, ROW_COUNTS};

#[path = "common/hash_shapes.rs"]
mod hash_shapes;

const TYPE_FAMILY_ROWS: usize = 8_192;

fn seeded_args(arrays: impl IntoIterator<Item = ArrayRef>, seed: i64) -> Vec<ColumnarValue> {
    arrays
        .into_iter()
        .map(ColumnarValue::Array)
        .chain(std::iter::once(ColumnarValue::Scalar(ScalarValue::Int64(
            Some(seed),
        ))))
        .collect()
}

fn criterion_benchmark(c: &mut Criterion) {
    let mut group = c.benchmark_group("spark_xxhash64");
    for rows in ROW_COUNTS {
        for (null_ratio, tag) in NULL_RATIOS {
            // Trailing Int64 scalar is the seed; preceding columns are the key being hashed.
            let args = seeded_args(
                [
                    i64_array(rows, null_ratio, |i| i as i64),
                    string_array(rows, null_ratio, |i| format!("k{}", i % 1024)),
                    f64_array(rows, null_ratio, |i| i as f64 * 1.5),
                ],
                42,
            );
            group.bench_with_input(
                BenchmarkId::from_parameter(format!("{rows}/{tag}")),
                &args,
                |b, args| b.iter(|| black_box(spark_xxhash64(black_box(args)).unwrap())),
            );
        }
    }
    group.finish();

    let primitive = i64_array(TYPE_FAMILY_ROWS, 0.0, |i| i as i64);
    let strings = string_array(TYPE_FAMILY_ROWS, 0.0, |i| format!("value_{}", i % 1024));
    let binary: ArrayRef = Arc::new(BinaryArray::from_iter_values(
        (0..TYPE_FAMILY_ROWS).map(|i| format!("bytes_{}", i % 1024).into_bytes()),
    ));
    let decimal_narrow: ArrayRef = Arc::new(
        Decimal128Array::from_iter_values((0..TYPE_FAMILY_ROWS).map(|i| i as i128 * 100))
            .with_precision_and_scale(10, 2)
            .unwrap(),
    );
    let decimal_wide: ArrayRef = Arc::new(
        Decimal128Array::from_iter_values(
            (0..TYPE_FAMILY_ROWS).map(|i| 10_000_000_000_000_000_000i128 + i as i128),
        )
        .with_precision_and_scale(38, 10)
        .unwrap(),
    );
    let dictionary_values: ArrayRef = Arc::new(StringArray::from(
        (0..1024)
            .map(|i| format!("dictionary_value_{i}"))
            .collect::<Vec<_>>(),
    ));
    let dictionary_keys =
        Int32Array::from_iter_values((0..TYPE_FAMILY_ROWS).map(|i| (i % 1024) as i32));
    let dictionary: ArrayRef = Arc::new(
        DictionaryArray::<Int32Type>::try_new(dictionary_keys, dictionary_values).unwrap(),
    );

    let type_family_cases = vec![
        (
            "compatible/primitive_i64",
            seeded_args([Arc::clone(&primitive)], 42),
        ),
        (
            "compatible/string_binary",
            seeded_args([strings, binary], 42),
        ),
        (
            "fallback/decimal128_narrow_wide",
            seeded_args([decimal_narrow, decimal_wide], 42),
        ),
        (
            "compatible/dictionary_i32_utf8",
            seeded_args([dictionary], 42),
        ),
        (
            "compatible/list_i32_x10",
            seeded_args([hash_shapes::list_of_primitive(TYPE_FAMILY_ROWS, 10)], 42),
        ),
        (
            "compatible/map_utf8_i32_x10",
            seeded_args([hash_shapes::maps(TYPE_FAMILY_ROWS, 10)], 42),
        ),
        (
            "fallback/struct_i32_utf8",
            seeded_args([hash_shapes::structs(TYPE_FAMILY_ROWS)], 42),
        ),
        ("fallback/custom_seed_i64", seeded_args([primitive], 7)),
    ];

    let mut group = c.benchmark_group("spark_xxhash64_type_families");
    for (name, args) in type_family_cases {
        group.bench_with_input(BenchmarkId::from_parameter(name), &args, |b, args| {
            b.iter(|| black_box(spark_xxhash64(black_box(args)).unwrap()))
        });
    }
    group.finish();
}

fn list(offsets: &OffsetBuffer<i32>, values: ArrayRef) -> ArrayRef {
    Arc::new(ListArray::new(
        Arc::new(Field::new_list_field(values.data_type().clone(), true)),
        offsets.clone(),
        values,
        None,
    ))
}

fn map(offsets: &OffsetBuffer<i32>, keys: ArrayRef, values: ArrayRef) -> ArrayRef {
    let entries = StructArray::from(vec![
        (
            Arc::new(Field::new("key", keys.data_type().clone(), false)),
            keys,
        ),
        (
            Arc::new(Field::new("value", values.data_type().clone(), true)),
            values,
        ),
    ]);
    Arc::new(MapArray::new(
        Arc::new(Field::new("entries", entries.data_type().clone(), false)),
        offsets.clone(),
        entries,
        None,
        false,
    ))
}

fn routing_benchmark(c: &mut Criterion) {
    let rows = TYPE_FAMILY_ROWS;
    let elements = rows * 2;
    let fixed = OffsetBuffer::from_lengths(std::iter::repeat_n(2, rows));
    // Keep the same total number of children as the fixed case, including empty rows.
    let mut rng = StdRng::seed_from_u64(42);
    let mut lengths: Vec<_> = [0, 1, 2, 2, 2, 2, 3, 4]
        .into_iter()
        .cycle()
        .take(rows)
        .collect();
    lengths.shuffle(&mut rng);
    let variable = OffsetBuffer::from_lengths(lengths);
    let keys = Int32Array::from_iter_values((0..elements).map(|i| (i % 16) as i32));
    let dictionary = |keys, values| -> ArrayRef {
        Arc::new(DictionaryArray::<Int32Type>::try_new(keys, values).unwrap())
    };
    let dict = dictionary(keys.clone(), hash_shapes::primitive(16));
    // Null dictionary indices represent null list elements and map values. Map keys stay valid.
    let mut mixed: Vec<_> = (0..elements)
        .map(|i| (i % 9 != 0).then_some((i % 16) as i32))
        .collect();
    mixed.shuffle(&mut rng);
    let mixed_dict = dictionary(Int32Array::from(mixed), hash_shapes::primitive(16));
    let decimals: ArrayRef = Arc::new(
        Decimal128Array::from_iter_values((0..elements).map(|i| 10_i128.pow(28) + i as i128))
            .with_precision_and_scale(38, 10)
            .unwrap(),
    );
    let decimal_dict = dictionary(keys, decimals.slice(0, 16));
    let times: ArrayRef = Arc::new(Time64NanosecondArray::from_iter_values(
        (0..elements).map(|i| i as i64 * 1_000),
    ));
    let mut order: Vec<_> = (0..elements).collect();
    order.shuffle(&mut rng);
    let float64 = |i: usize| match order[i] % 17 {
        0 => f64::from_bits(0x7ff8_0000_0000_0001),
        1 => -0.0,
        _ => order[i] as f64 * 1.5,
    };
    let cases = [
        (
            "float32",
            f32_array(rows, 0.0, |i| match order[i] % 17 {
                0 => f32::from_bits(0x7fc0_0001),
                1 => -0.0,
                _ => order[i] as f32 * 1.5,
            }),
        ),
        ("float64", f64_array(rows, 0.0, float64)),
        ("decimal38", decimals.slice(0, rows)),
        ("time64_ns", times.slice(0, rows)),
        ("struct", hash_shapes::structs(rows)),
        ("list_struct", hash_shapes::list_of_struct(rows, 2)),
        (
            "list_float64",
            list(&fixed, f64_array(elements, 0.0, float64)),
        ),
        ("list_dict", list(&fixed, Arc::clone(&dict))),
        (
            "map_dict",
            map(&fixed, hash_shapes::primitive(elements), Arc::clone(&dict)),
        ),
        (
            "map_dict_key",
            map(&fixed, dict, hash_shapes::primitive(elements)),
        ),
        ("list_dict_mixed", list(&variable, Arc::clone(&mixed_dict))),
        (
            "map_dict_mixed",
            map(&variable, hash_shapes::primitive(elements), mixed_dict),
        ),
        ("dict_decimal38", decimal_dict.slice(0, rows)),
        ("list_dict_decimal38", list(&fixed, decimal_dict)),
        (
            "map_decimal38",
            map(
                &fixed,
                hash_shapes::primitive(elements),
                Arc::clone(&decimals),
            ),
        ),
        ("list_decimal38", list(&fixed, decimals)),
        ("list_time64_ns", list(&fixed, times)),
    ];

    // Shuffle the same mask so branch predictability changes without changing the null count.
    let mut mask: Vec<_> = (0..rows).map(|i| i % 2 == 0).collect();
    let alternating = BooleanArray::from(mask.clone());
    mask.shuffle(&mut rng);
    let random = BooleanArray::from(mask);
    let sparse = BooleanArray::from((0..rows).map(|i| i % 10 == 0).collect::<Vec<_>>());
    let config = Arc::new(ConfigOptions::default());
    let mut group = c.benchmark_group("xxhash64_routing");
    for (name, array) in cases {
        for (pattern, input) in [
            ("valid", Arc::clone(&array)),
            ("sparse", nullif(array.as_ref(), &sparse).unwrap()),
            ("alternating", nullif(array.as_ref(), &alternating).unwrap()),
            ("random", nullif(array.as_ref(), &random).unwrap()),
        ] {
            let id = format!("{name}/{pattern}");
            // Seed 7 forces Comet. Seed 42 exercises the actual routing decision.
            for (kernel, seed) in [("comet", 7), ("default", 42)] {
                let args = seeded_args([Arc::clone(&input)], seed);
                group.bench_function(BenchmarkId::new(&id, kernel), |b| {
                    b.iter(|| spark_xxhash64(black_box(&args)).unwrap())
                });
            }
            // Invoke upstream directly so both kernels are measured even when the
            // default route keeps the batch on Comet.
            group.bench_function(BenchmarkId::new(&id, "spark"), |b| {
                b.iter(|| {
                    let array = black_box(&input);
                    SparkXxhash64::new()
                        .invoke_with_args(ScalarFunctionArgs {
                            args: vec![ColumnarValue::Array(Arc::clone(array))],
                            arg_fields: vec![Arc::new(Field::new(
                                "arg0",
                                array.data_type().clone(),
                                true,
                            ))],
                            number_rows: rows,
                            return_field: Arc::new(Field::new("xxhash64", DataType::Int64, false)),
                            config_options: Arc::clone(&config),
                        })
                        .unwrap()
                })
            });
        }
    }
    group.finish();
}

criterion_group!(benches, criterion_benchmark, routing_benchmark);
criterion_main!(benches);
