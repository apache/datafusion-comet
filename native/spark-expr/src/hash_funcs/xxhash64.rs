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

use arrow::compute::take;
use twox_hash::XxHash64;

use datafusion::{
    arrow::{
        array::*,
        datatypes::{ArrowDictionaryKeyType, ArrowNativeType, DataType, Field},
    },
    common::{internal_err, ScalarValue},
    config::ConfigOptions,
    error::{DataFusionError, Result},
    logical_expr::{ScalarFunctionArgs, ScalarUDFImpl},
};

use crate::create_hashes_internal;
use arrow::array::{Array, ArrayRef, Int64Array};
use datafusion::physical_plan::ColumnarValue;
use datafusion_spark::function::hash::xxhash64::SparkXxhash64;
use std::sync::{Arc, OnceLock};

/// Spark's default `XxHash64` seed. `SparkXxhash64` hardcodes this and does not accept a
/// trailing seed argument, unlike Comet's native UDF (seed is appended by `CometXxHash64`).
const SPARK_DEFAULT_SEED: i64 = 42;

/// Spark compatible xxhash64 in vectorized execution fashion.
///
/// Compatible arguments at the default seed are delegated to `datafusion-spark`'s
/// `SparkXxhash64`. The Comet kernel is kept for:
/// - a non-default seed (`SparkXxhash64` always starts from 42)
/// - `Date64`, which `SparkXxhash64` hashes as days and the Comet kernel as milliseconds
/// - inputs where Comet has a faster path for nulls or lists (see below)
pub fn spark_xxhash64(args: &[ColumnarValue]) -> Result<ColumnarValue, DataFusionError> {
    let length = args.len();
    let seed = &args[length - 1];
    match seed {
        ColumnarValue::Scalar(ScalarValue::Int64(Some(seed))) => {
            // iterate over the arguments to find out the length of the array
            let data_args = &args[..length - 1];
            let num_rows = data_args
                .iter()
                .find_map(|arg| match arg {
                    ColumnarValue::Array(array) => Some(array.len()),
                    ColumnarValue::Scalar(_) => None,
                })
                .unwrap_or(1);
            if *seed == SPARK_DEFAULT_SEED && args_compatible_with_spark_xxhash64(data_args) {
                return invoke_spark_xxhash64(data_args, num_rows);
            }
            let mut hashes: Vec<u64> = vec![0_u64; num_rows];
            hashes.fill(*seed as u64);
            let arrays = data_args
                .iter()
                .map(|arg| match arg {
                    ColumnarValue::Array(array) => Arc::clone(array),
                    ColumnarValue::Scalar(scalar) => {
                        scalar.clone().to_array_of_size(num_rows).unwrap()
                    }
                })
                .collect::<Vec<ArrayRef>>();
            create_xxhash64_hashes(&arrays, &mut hashes)?;
            if num_rows == 1 {
                Ok(ColumnarValue::Scalar(ScalarValue::Int64(Some(
                    hashes[0] as i64,
                ))))
            } else {
                let hashes: Vec<i64> = hashes.into_iter().map(|x| x as i64).collect();
                Ok(ColumnarValue::Array(Arc::new(Int64Array::from(hashes))))
            }
        }
        _ => {
            internal_err!(
                "The seed of function xxhash64 must be an Int64 scalar value, but got: {:?}.",
                seed
            )
        }
    }
}

fn spark_xxhash64_config() -> Arc<ConfigOptions> {
    static CFG: OnceLock<Arc<ConfigOptions>> = OnceLock::new();
    Arc::clone(CFG.get_or_init(|| Arc::new(ConfigOptions::default())))
}

fn invoke_spark_xxhash64(
    args: &[ColumnarValue],
    num_rows: usize,
) -> Result<ColumnarValue, DataFusionError> {
    let arg_fields = args
        .iter()
        .enumerate()
        .map(|(i, a)| Arc::new(Field::new(format!("arg{i}"), a.data_type(), true)))
        .collect();
    SparkXxhash64::new().invoke_with_args(ScalarFunctionArgs {
        args: args.to_vec(),
        arg_fields,
        number_rows: num_rows,
        return_field: Arc::new(Field::new("xxhash64", DataType::Int64, false)),
        config_options: spark_xxhash64_config(),
    })
}

/// `null_free` describes this column, never its children. A list with no nulls can still
/// contain null elements. Keep Comet's fixed-width null handling and struct masking when
/// the column can have nulls (see the `xxhash64_routing` benchmark).
fn type_compatible_with_spark_xxhash64(dt: &DataType, null_free: bool) -> bool {
    use arrow::datatypes::TimeUnit;
    use DataType::*;
    match dt {
        Boolean | Int8 | Int16 | Int32 | Int64 | Decimal128(_, _) => true,
        Utf8 | LargeUtf8 | Binary | LargeBinary | FixedSizeBinary(_) => true,
        Date32 | Timestamp(_, _) => true,
        Float32 | Float64 | Time64(TimeUnit::Nanosecond) => null_free,
        Dictionary(_, value) => type_compatible_with_spark_xxhash64(value, false),
        List(field) | LargeList(field) | FixedSizeList(field, _) => {
            // Comet hashes wide decimals in place. Upstream slices an array per element.
            !matches!(field.data_type(), Decimal128(19.., _))
                && type_compatible_with_spark_xxhash64(field.data_type(), false)
        }
        Struct(fields) if null_free => fields
            .iter()
            .all(|f| type_compatible_with_spark_xxhash64(f.data_type(), false)),
        Map(field, _) => match field.data_type() {
            Struct(fields) if fields.len() == 2 => fields
                .iter()
                .all(|f| type_compatible_with_spark_xxhash64(f.data_type(), false)),
            _ => false,
        },
        _ => false,
    }
}

fn args_compatible_with_spark_xxhash64(args: &[ColumnarValue]) -> bool {
    args.iter().all(|arg| match arg {
        ColumnarValue::Array(array) => {
            type_compatible_with_spark_xxhash64(array.data_type(), array.null_count() == 0)
        }
        ColumnarValue::Scalar(s) => {
            type_compatible_with_spark_xxhash64(&s.data_type(), !s.is_null())
        }
    })
}

#[inline]
fn spark_compatible_xxhash64<T: AsRef<[u8]>>(data: T, seed: u64) -> u64 {
    XxHash64::oneshot(seed, data.as_ref())
}

// Hash the values in a dictionary array using xxhash64
fn create_xxhash64_hashes_dictionary<K: ArrowDictionaryKeyType>(
    array: &ArrayRef,
    hashes_buffer: &mut [u64],
    seeds_are_pristine: bool,
) -> Result<()> {
    let dict_array = array.as_any().downcast_ref::<DictionaryArray<K>>().unwrap();
    if !seeds_are_pristine {
        let unpacked = take(dict_array.values().as_ref(), dict_array.keys(), None)?;
        create_xxhash64_hashes(&[unpacked], hashes_buffer)?;
    } else {
        // Hash each dictionary value once, and then use that computed
        // hash for each key value to avoid a potentially expensive
        // redundant hashing for large dictionary elements (e.g. strings)
        let dict_values = Arc::clone(dict_array.values());
        // Seed from the buffer rather than assuming Spark's 42: `xxhash64(col, seed)` lets the
        // caller choose, and the reuse is only sound if the per-value hashes start from the same
        // seed the rows carry. The caller guarantees the buffer is uniform.
        let seed = hashes_buffer.first().copied().unwrap_or(42u64);
        let mut dict_hashes = vec![seed; dict_values.len()];
        create_xxhash64_hashes(&[dict_values], &mut dict_hashes)?;

        for (hash, key) in hashes_buffer.iter_mut().zip(dict_array.keys().iter()) {
            if let Some(key) = key {
                let idx = key.to_usize().ok_or_else(|| {
                    DataFusionError::Internal(format!(
                        "Can not convert key value {:?} to usize in dictionary of type {:?}",
                        key,
                        dict_array.data_type()
                    ))
                })?;
                *hash = dict_hashes[idx]
            } // no update for Null, consistent with other hashes
        }
    }
    Ok(())
}

/// Creates xxhash64 hash values for every row, based on the values in the
/// columns.
///
/// The number of rows to hash is determined by `hashes_buffer.len()`.
/// `hashes_buffer` should be pre-sized appropriately
pub(crate) fn create_xxhash64_hashes<'a>(
    arrays: &[ArrayRef],
    hashes_buffer: &'a mut [u64],
) -> Result<&'a mut [u64]> {
    create_hashes_internal!(
        arrays,
        hashes_buffer,
        spark_compatible_xxhash64,
        create_xxhash64_hashes_dictionary,
        create_xxhash64_hashes
    );
    Ok(hashes_buffer)
}

#[cfg(test)]
mod tests {
    use arrow::array::{Float32Array, Float64Array};
    use std::sync::Arc;

    use super::create_xxhash64_hashes;
    use crate::test_hashes_with_nulls;
    use datafusion::arrow::array::{ArrayRef, Int32Array, Int64Array, Int8Array, StringArray};

    #[test]
    fn test_xxhash64_routing() {
        use super::type_compatible_with_spark_xxhash64 as compatible;
        use arrow::datatypes::{DataType, DataType::*, Field, TimeUnit};

        let dict = Dictionary(Box::new(Int32), Box::new(Utf8));
        let map = Field::new_map(
            "m",
            "entries",
            Field::new("key", Int32, false),
            Field::new("value", dict.clone(), true),
            false,
            true,
        );
        for dt in [
            Decimal128(19, 2),
            DataType::new_list(dict.clone(), true),
            DataType::new_large_list(dict.clone(), true),
            DataType::new_fixed_size_list(dict, 2, true),
            map.data_type().clone(),
        ] {
            assert!(compatible(&dt, true), "{dt:?}");
            assert!(compatible(&dt, false), "{dt:?}");
        }
        for dt in [
            Float32,
            Float64,
            Time64(TimeUnit::Nanosecond),
            Struct(vec![Field::new("x", Int32, true)].into()),
        ] {
            assert!(compatible(&dt, true), "{dt:?}");
            assert!(!compatible(&dt, false), "{dt:?}");
            assert!(!compatible(&DataType::new_list(dt, true), true));
        }
        let narrow = DataType::new_list(Decimal128(18, 2), true);
        let wide = DataType::new_list(Decimal128(19, 2), true);
        assert!(compatible(&narrow, true));
        assert!(!compatible(&wide, true));
        assert!(!compatible(&DataType::new_list(Date64, true), true));
        assert!(!compatible(&Time64(TimeUnit::Microsecond), true));
    }

    #[test]
    fn test_xxhash64_routing_checks_batch_nulls() {
        use super::{
            args_compatible_with_spark_xxhash64 as compatible, ColumnarValue, ScalarValue,
        };

        let scalar = ColumnarValue::Scalar(ScalarValue::Float32(Some(1.0)));
        let valid = ColumnarValue::Array(Arc::new(Float64Array::from(vec![1.0, 2.0])));
        let nullable = ColumnarValue::Array(Arc::new(Float64Array::from(vec![Some(1.0), None])));
        assert!(compatible(&[scalar.clone(), valid]));
        assert!(!compatible(&[scalar, nullable]));
    }

    fn test_xxhash64_hash<I: Clone, T: arrow::array::Array + From<Vec<Option<I>>> + 'static>(
        values: Vec<Option<I>>,
        expected: Vec<u64>,
    ) {
        test_hashes_with_nulls!(create_xxhash64_hashes, T, values, expected, u64);
    }

    /// The dictionary fast path is shared in shape with murmur3, so it has the same requirement:
    /// a dictionary reached through a nested type must not restart from the seed.
    #[test]
    fn test_dictionary_element_in_list_matches_decoded() {
        use arrow::array::{DictionaryArray, ListArray};
        use arrow::buffer::OffsetBuffer;
        use arrow::datatypes::{Field, Int8Type};

        let values: ArrayRef = Arc::new(Int32Array::from(vec![10, 20]));
        let keys = arrow::array::Int8Array::from(vec![0i8, 1]);
        let dict: ArrayRef = Arc::new(DictionaryArray::<Int8Type>::try_new(keys, values).unwrap());
        let decoded: ArrayRef = Arc::new(Int32Array::from(vec![10, 20]));

        let as_list = |elems: ArrayRef| -> ArrayRef {
            Arc::new(ListArray::new(
                Arc::new(Field::new("item", elems.data_type().clone(), true)),
                OffsetBuffer::new(vec![0i32, 2].into()),
                elems,
                None,
            ))
        };

        let mut from_dict = vec![42u64; 1];
        create_xxhash64_hashes(&[as_list(dict)], &mut from_dict).unwrap();
        let mut from_decoded = vec![42u64; 1];
        create_xxhash64_hashes(&[as_list(decoded)], &mut from_decoded).unwrap();
        assert_eq!(from_dict, from_decoded);
    }

    /// Companion to the murmur3 test: per-row seeds force the unpacking fallback here too.
    #[test]
    fn test_dictionary_with_nonuniform_seeds_matches_decoded() {
        use arrow::array::DictionaryArray;
        use arrow::datatypes::Int8Type;

        let values: ArrayRef = Arc::new(Int32Array::from(vec![Some(10), Some(20), None]));
        let keys = arrow::array::Int8Array::from(vec![Some(0), Some(1), Some(2), None, Some(0)]);
        let dict: ArrayRef = Arc::new(DictionaryArray::<Int8Type>::try_new(keys, values).unwrap());
        let decoded: ArrayRef = Arc::new(Int32Array::from(vec![
            Some(10),
            Some(20),
            None,
            None,
            Some(10),
        ]));

        let seeds: Vec<u64> = vec![7, 38, 69, 100, 131];
        let mut from_dict = seeds.clone();
        create_xxhash64_hashes(&[dict], &mut from_dict).unwrap();
        let mut from_decoded = seeds;
        create_xxhash64_hashes(&[decoded], &mut from_decoded).unwrap();
        assert_eq!(from_dict, from_decoded);
    }

    /// The struct branch is shared with murmur3 through `create_hashes_internal!`, so the parent
    /// null mask has to reach xxhash64's children too. See #4432 for the same problem in
    /// `GetStructField`.
    #[test]
    fn test_null_struct_ignores_hidden_child_values() {
        use arrow::array::StructArray;
        use arrow::buffer::NullBuffer;
        use arrow::datatypes::{DataType, Field, Fields};

        let fields: Fields = vec![Arc::new(Field::new("a", DataType::Int32, true))].into();
        let nulls = NullBuffer::from(vec![true, false]);
        let hidden: ArrayRef = Arc::new(StructArray::new(
            fields.clone(),
            vec![Arc::new(Int32Array::from(vec![Some(1), Some(999)])) as ArrayRef],
            Some(nulls.clone()),
        ));
        let plain: ArrayRef = Arc::new(StructArray::new(
            fields,
            vec![Arc::new(Int32Array::from(vec![Some(1), None])) as ArrayRef],
            Some(nulls),
        ));

        let mut a = vec![42u64; 2];
        create_xxhash64_hashes(&[hidden], &mut a).unwrap();
        let mut b = vec![42u64; 2];
        create_xxhash64_hashes(&[plain], &mut b).unwrap();
        assert_eq!(a, b, "a null struct must hash the same either way");
        assert_eq!(a[1], 42, "a null struct must leave the seed untouched");
    }

    /// Companion to the murmur3 case: the struct branch is shared through the macro, so the
    /// per-element route needs covering here too.
    #[test]
    fn test_null_struct_element_of_list_ignores_hidden_child_values() {
        use arrow::array::{ListArray, StructArray};
        use arrow::buffer::{NullBuffer, OffsetBuffer};
        use arrow::datatypes::{DataType, Field, Fields};

        let fields: Fields = vec![Arc::new(Field::new("a", DataType::Int32, true))].into();
        let element_nulls = NullBuffer::from(vec![true, false, true]);
        let with_hidden: ArrayRef = Arc::new(StructArray::new(
            fields.clone(),
            vec![Arc::new(Int32Array::from(vec![Some(1), Some(999), Some(3)])) as ArrayRef],
            Some(element_nulls.clone()),
        ));
        let without_hidden: ArrayRef = Arc::new(StructArray::new(
            fields,
            vec![Arc::new(Int32Array::from(vec![Some(1), None, Some(3)])) as ArrayRef],
            Some(element_nulls),
        ));
        let as_list = |elements: ArrayRef| -> ArrayRef {
            Arc::new(ListArray::new(
                Arc::new(Field::new("item", elements.data_type().clone(), true)),
                OffsetBuffer::new(vec![0i32, 3].into()),
                elements,
                None,
            ))
        };

        let mut from_hidden = vec![42u64; 1];
        create_xxhash64_hashes(&[as_list(with_hidden)], &mut from_hidden).unwrap();
        let mut from_null = vec![42u64; 1];
        create_xxhash64_hashes(&[as_list(without_hidden)], &mut from_null).unwrap();
        assert_eq!(from_hidden, from_null);
    }

    #[test]
    fn test_i8() {
        test_xxhash64_hash::<i8, Int8Array>(
            vec![Some(1), Some(0), Some(-1), Some(i8::MAX), Some(i8::MIN)],
            vec![
                0xa309b38455455929,
                0x3229fbc4681e48f3,
                0x1bfdda8861c06e45,
                0x77cc15d9f9f2cdc2,
                0x39bc22b9e94d81d0,
            ],
        );
    }

    #[test]
    fn test_i32() {
        test_xxhash64_hash::<i32, Int32Array>(
            vec![Some(1), Some(0), Some(-1), Some(i32::MAX), Some(i32::MIN)],
            vec![
                0xa309b38455455929,
                0x3229fbc4681e48f3,
                0x1bfdda8861c06e45,
                0x14f0ac009c21721c,
                0x1cc7cb8d034769cd,
            ],
        );
    }

    #[test]
    fn test_i64() {
        test_xxhash64_hash::<i64, Int64Array>(
            vec![Some(1), Some(0), Some(-1), Some(i64::MAX), Some(i64::MIN)],
            vec![
                0x9ed50fd59358d232,
                0xb71b47ebda15746c,
                0x358ae035bfb46fd2,
                0xd2f1c616ae7eb306,
                0x88608019c494c1f4,
            ],
        );
    }

    /// Spark hashes `YearMonthIntervalType` as an int and `DayTimeIntervalType` as a long, which
    /// Comet maps to `Interval(YearMonth)` and `Duration(Microsecond)`.
    #[test]
    fn test_ansi_intervals_hash_like_int_and_long() {
        use arrow::array::{DurationMicrosecondArray, IntervalYearMonthArray};

        test_xxhash64_hash::<i32, IntervalYearMonthArray>(
            vec![Some(1), Some(0), Some(-1), Some(i32::MAX), Some(i32::MIN)],
            vec![
                0xa309b38455455929,
                0x3229fbc4681e48f3,
                0x1bfdda8861c06e45,
                0x14f0ac009c21721c,
                0x1cc7cb8d034769cd,
            ],
        );
        test_xxhash64_hash::<i64, DurationMicrosecondArray>(
            vec![Some(1), Some(0), Some(-1), Some(i64::MAX), Some(i64::MIN)],
            vec![
                0x9ed50fd59358d232,
                0xb71b47ebda15746c,
                0x358ae035bfb46fd2,
                0xd2f1c616ae7eb306,
                0x88608019c494c1f4,
            ],
        );
    }

    /// A `NullType` value is always null, so it leaves the hash unchanged, as in Spark, both as a
    /// column of its own and as a struct field, including a field of a null struct.
    #[test]
    fn test_null_type_leaves_hash_unchanged() {
        use arrow::array::{NullArray, StructArray};
        use arrow::buffer::NullBuffer;
        use arrow::datatypes::{DataType, Field};

        let ints: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None, Some(-1)]));
        let nulls: ArrayRef = Arc::new(NullArray::new(3));

        let mut expected = vec![42u64; 3];
        create_xxhash64_hashes(&[Arc::clone(&ints)], &mut expected).unwrap();
        let mut hashes = vec![42u64; 3];
        create_xxhash64_hashes(&[Arc::clone(&ints), Arc::clone(&nulls)], &mut hashes).unwrap();
        assert_eq!(hashes, expected);

        let struct_nulls = Some(NullBuffer::from(vec![true, true, false]));
        let x = Arc::new(Field::new("x", DataType::Int32, true));
        let n = Arc::new(Field::new("n", DataType::Null, true));
        let with_null_field: ArrayRef = Arc::new(StructArray::new(
            vec![Arc::clone(&x), n].into(),
            vec![Arc::clone(&ints), nulls],
            struct_nulls.clone(),
        ));
        let without_null_field: ArrayRef =
            Arc::new(StructArray::new(vec![x].into(), vec![ints], struct_nulls));

        let mut expected = vec![42u64; 3];
        create_xxhash64_hashes(&[without_null_field], &mut expected).unwrap();
        let mut hashes = vec![42u64; 3];
        create_xxhash64_hashes(&[with_null_field], &mut hashes).unwrap();
        assert_eq!(hashes, expected);
        assert_eq!(hashes[2], 42, "a null struct must leave the seed untouched");
    }

    /// Lists whose elements are `NullType` or an ANSI interval type go through the recursive
    /// list path into the `Null`, `Interval(YearMonth)` and `Duration(Microsecond)` arms. A list
    /// of nulls leaves the hash unchanged, and a list of intervals hashes like the same list of
    /// ints or longs.
    #[test]
    fn test_lists_of_null_type_and_intervals() {
        use arrow::array::{
            DurationMicrosecondArray, IntervalYearMonthArray, ListArray, NullArray,
        };
        use arrow::buffer::{NullBuffer, OffsetBuffer};
        use arrow::datatypes::Field;

        // Rows [v0, v1], [], null and [v2].
        let as_list = |values: ArrayRef| -> ArrayRef {
            Arc::new(ListArray::new(
                Arc::new(Field::new("item", values.data_type().clone(), true)),
                OffsetBuffer::from_lengths([2, 0, 0, 1]),
                values,
                Some(NullBuffer::from(vec![true, true, false, true])),
            ))
        };
        let hash = |list: ArrayRef| {
            let mut hashes = vec![42u64; 4];
            create_xxhash64_hashes(&[list], &mut hashes).unwrap();
            hashes
        };

        assert_eq!(hash(as_list(Arc::new(NullArray::new(3)))), vec![42u64; 4]);

        let months = vec![Some(1), None, Some(i32::MIN)];
        assert_eq!(
            hash(as_list(Arc::new(IntervalYearMonthArray::from(
                months.clone()
            )))),
            hash(as_list(Arc::new(Int32Array::from(months))))
        );
        let micros = vec![Some(-1), Some(i64::MAX), None];
        assert_eq!(
            hash(as_list(Arc::new(DurationMicrosecondArray::from(
                micros.clone()
            )))),
            hash(as_list(Arc::new(Int64Array::from(micros))))
        );
    }

    #[test]
    fn test_f32() {
        test_xxhash64_hash::<f32, Float32Array>(
            vec![
                Some(1.0),
                Some(0.0),
                Some(-0.0),
                Some(-1.0),
                Some(99999999999.99999999999),
                Some(-99999999999.99999999999),
                // Every NaN hashes as the canonical NaN, whatever its sign or payload.
                Some(f32::NAN),
                Some(f32::from_bits(0xffc0_0000)),
                Some(f32::from_bits(0x7f80_0001)),
            ],
            vec![
                0x9b92689757fcdbd,
                0x3229fbc4681e48f3,
                0x3229fbc4681e48f3,
                0xa2becc0e61bb3823,
                0x8f20ab82d4f3687f,
                0xdce4982d97f7ac4,
                0x255d1be3831088f8,
                0x255d1be3831088f8,
                0x255d1be3831088f8,
            ],
        )
    }

    #[test]
    fn test_f64() {
        test_xxhash64_hash::<f64, Float64Array>(
            vec![
                Some(1.0),
                Some(0.0),
                Some(-0.0),
                Some(-1.0),
                Some(99999999999.99999999999),
                Some(-99999999999.99999999999),
                // Every NaN hashes as the canonical NaN, whatever its sign or payload.
                Some(f64::NAN),
                Some(f64::from_bits(0xfff8_0000_0000_0000)),
                Some(f64::from_bits(0x7ff0_0000_0000_0001)),
            ],
            vec![
                0xe1fd6e07fee8ad53,
                0xb71b47ebda15746c,
                0xb71b47ebda15746c,
                0x8cdde022746f8f1f,
                0x793c5c88d313eac7,
                0xc5e60e7b75d9b232,
                0xd4974f72d7833f32,
                0xd4974f72d7833f32,
                0xd4974f72d7833f32,
            ],
        )
    }

    #[test]
    fn test_str() {
        let input = [
            "hello", "bar", "", "😁", "天地", "a", "ab", "abc", "abcd", "abcde",
        ]
        .iter()
        .map(|s| Some(s.to_string()))
        .collect::<Vec<Option<String>>>();

        test_xxhash64_hash::<String, StringArray>(
            input,
            vec![
                0xc3629e6318d53932,
                0xe7097b6a54378d8a,
                0x98b1582b0977e704,
                0xa80d9d5a6a523bd5,
                0xfcba5f61ac666c61,
                0x88e4fe59adf7b0cc,
                0x259dd873209a3fe3,
                0x13c1d910702770e6,
                0xa17b5eb5dc364dff,
                0xf241303e4a90f299,
            ],
        )
    }
    /// The nested-element list scheduler is shared between murmur3 and xxhash64 through
    /// `create_hashes_internal!`, but its regressions live in the murmur3 tests. This covers the
    /// combination that the scheduling is most likely to get wrong, on the other algorithm and the
    /// wider hash width: rows whose lists have different lengths (so rows drop out on different
    /// passes and the batch narrows to a single survivor), distinct incoming seeds per row (so a
    /// mis-mapped slot shows up rather than being masked by a uniform seed), and a second column
    /// hashed after the list (so breaking out of the pass loop must not skip it).
    #[test]
    fn xxhash64_list_of_struct_survivor_transition_with_seeds_and_following_column() {
        use arrow::array::builder::{Int32Builder, ListBuilder, StringBuilder, StructBuilder};
        use arrow::datatypes::{DataType, Field, Fields};

        let fields: Fields = vec![
            Arc::new(Field::new("a", DataType::Int32, true)),
            Arc::new(Field::new("b", DataType::Utf8, true)),
        ]
        .into();
        let mut lb = ListBuilder::new(StructBuilder::new(
            fields,
            vec![
                Box::new(Int32Builder::new()),
                Box::new(StringBuilder::new()),
            ],
        ));
        // Descending lengths, so the uniform-length path is not taken and the batch narrows to one
        // surviving row before the longest row is finished.
        for (row, len) in [4usize, 2, 1, 3].iter().enumerate() {
            for i in 0..*len {
                let sb = lb.values();
                sb.field_builder::<Int32Builder>(0)
                    .unwrap()
                    .append_value((row * 10 + i) as i32);
                sb.field_builder::<StringBuilder>(1)
                    .unwrap()
                    .append_value(format!("r{row}e{i}"));
                sb.append(true);
            }
            lb.append(true);
        }
        let list: ArrayRef = Arc::new(lb.finish());
        let following: ArrayRef = Arc::new(Int32Array::from(vec![7, 8, 9, 10]));

        // Distinct seeds: a slot written back to the wrong row changes the result.
        let seeds = [1u64, 2, 3, 4];

        let mut batched = seeds;
        create_xxhash64_hashes(&[Arc::clone(&list), Arc::clone(&following)], &mut batched).unwrap();

        // Reference: hash each row on its own, which cannot batch across rows at all.
        let mut per_row = [0u64; 4];
        for row in 0..4 {
            let mut one = [seeds[row]];
            create_xxhash64_hashes(&[list.slice(row, 1), following.slice(row, 1)], &mut one)
                .unwrap();
            per_row[row] = one[0];
        }

        assert_eq!(
            batched, per_row,
            "batched scheduling must agree with hashing each row alone"
        );
    }
}
