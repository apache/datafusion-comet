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

use std::{hash::Hash, sync::Arc};

use arrow::array::{
    make_array, Array, ArrayRef, AsArray, Int32Array, ListArray, MapArray, MutableArrayData,
    NullBufferBuilder, PrimitiveArray, StructArray,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::compute::take;
use arrow::datatypes::{ArrowPrimitiveType, DataType, Field, FieldRef, Float32Type, Float64Type};
use datafusion::common::cast::{as_list_array, as_struct_array};
use datafusion::common::{exec_err, internal_err, HashMap, Result, ScalarValue};
use datafusion::logical_expr::function::Hint;
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use datafusion_functions::utils::make_scalar_function;
use datafusion_spark::function::map::{
    map_from_arrays::MapFromArrays, map_from_entries::MapFromEntries,
};

use crate::conversion_funcs::{java_float_string, JavaFloatString};
use crate::float_semantics::{canonicalize_nan, normalize_float};
use crate::nested_compaction::compact_nested_take_result;
use crate::SparkError;

/// Spark map construction for a top-level FLOAT or DOUBLE key.
///
/// Both builders index keys by Spark equality within each row. The first occurrence owns the
/// output slot and LAST_WIN changes only its value. Comparison bits can differ from stored bits:
/// map_from_arrays retains distinct input keys, while map_from_entries always rebuilds the map.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkFloatMap {
    signature: Signature,
}

impl Default for SparkFloatMap {
    fn default() -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Any(3), TypeSignature::Any(4)],
                Volatility::Immutable,
            ),
        }
    }
}

impl SparkFloatMap {
    fn build(&self, args: &[ArrayRef], normalize: bool, last_win: bool) -> Result<ArrayRef> {
        let input = match args {
            [keys, values] => {
                let keys = as_list_array(keys)?;
                let values = as_list_array(values)?;
                MapInput {
                    key_rows: keys,
                    value_rows: values,
                    keys: keys.values(),
                    values: values.values(),
                    entry_nulls: None,
                    from_arrays: true,
                }
            }
            [rows] => {
                let rows = as_list_array(rows)?;
                let entries = as_struct_array(rows.values())?;
                let [keys, values] = entries.columns() else {
                    return exec_err!("{}: expected key-value pairs", self.name());
                };
                MapInput {
                    key_rows: rows,
                    value_rows: rows,
                    keys,
                    values,
                    entry_nulls: entries.nulls(),
                    from_arrays: false,
                }
            }
            _ => return exec_err!("{}: expected one or two arguments", self.name()),
        };
        match input.keys.data_type() {
            DataType::Float32 => {
                Self::build_typed::<Float32Type, _>(input, normalize, last_win, f32::to_bits)
            }
            DataType::Float64 => {
                Self::build_typed::<Float64Type, _>(input, normalize, last_win, f64::to_bits)
            }
            dt => exec_err!("{}: expected floating-point keys, got {dt}", self.name()),
        }
    }

    fn build_typed<T, Bits>(
        input: MapInput,
        normalize: bool,
        last_win: bool,
        bits: impl Fn(T::Native) -> Bits,
    ) -> Result<ArrayRef>
    where
        T: ArrowPrimitiveType,
        T::Native: JavaFloatString,
        Bits: Eq + Hash,
    {
        let keys = input.keys.as_primitive::<T>();
        let key_offsets = input.key_rows.value_offsets();
        let value_offsets = input.value_rows.value_offsets();
        let first_key = key_offsets[0] as usize;
        let first_value = value_offsets[0];
        let raw_keys = &keys.values()[first_key..];
        let num_rows = match input.key_rows.len() {
            1 => input.value_rows.len(),
            n => n,
        };

        // Both outputs start as slices of the input. Materialize each independently once
        // a changed key or a non-contiguous value breaks that invariant.
        let mut output_keys = None;
        let mut value_indices = None;
        let mut len = 0;
        let mut offsets = Vec::with_capacity(num_rows + 1);
        let mut nulls = NullBufferBuilder::new(num_rows);
        let mut positions = HashMap::new();
        for row in 0..num_rows {
            let key_row = if input.key_rows.len() == 1 { 0 } else { row };
            let value_row = if input.value_rows.len() == 1 { 0 } else { row };
            let start = len;
            offsets.push(start as i32);
            let key_range = key_offsets[key_row] as usize..key_offsets[key_row + 1] as usize;
            let value_range = value_offsets[value_row]..value_offsets[value_row + 1];
            let count = key_range.len();
            if input.key_rows.is_null(key_row)
                || input.value_rows.is_null(value_row)
                || input
                    .entry_nulls
                    .is_some_and(|nulls| nulls.slice(key_range.start, count).null_count() != 0)
            {
                nulls.append_null();
                continue;
            }
            nulls.append_non_null();
            if count != value_range.len() {
                return Err(SparkError::MapKeyValueDiffSizes.into());
            }

            if count == 0 {
                continue;
            }

            positions.clear();
            // Reuse the table across varied row sizes but bound clear costs after an outlier.
            if positions.capacity() > count.saturating_mul(8) {
                positions.shrink_to(count);
            }
            for (i, value_index) in key_range.zip(value_range) {
                if keys.is_null(i) {
                    return Err(SparkError::NullMapKey.into());
                }
                let key = keys.value(i);
                let compared = if normalize {
                    normalize_float(key)
                } else {
                    canonicalize_nan(key)
                };
                let slot = *positions.entry(bits(compared)).or_insert(len);
                let prefix_len = len;
                if slot == len {
                    let stored = if normalize && !input.from_arrays {
                        compared
                    } else {
                        key
                    };
                    if i != first_key + len || bits(stored) != bits(key) {
                        output_keys.get_or_insert_with(|| raw_keys[..len].to_vec());
                    }
                    if let Some(keys) = &mut output_keys {
                        keys.push(stored);
                    }
                    len += 1;
                } else if !last_win {
                    return Err(SparkError::DuplicatedMapKey {
                        key: java_float_string(key),
                        key_type: T::DATA_TYPE.to_string(),
                    }
                    .into());
                }

                if value_indices.is_some() || (value_index - first_value) as usize != slot {
                    let indices = value_indices.get_or_insert_with(|| {
                        (first_value..first_value + prefix_len as i32).collect::<Vec<_>>()
                    });
                    indices.resize(len, value_index);
                    indices[slot] = value_index;
                }
            }
            // ArrayBasedMapBuilder.from returns the original arrays if all keys are unique.
            // Once LAST_WIN collapses a duplicate, it builds the entire row with normalized keys.
            if input.from_arrays && normalize && len - start < count {
                let out = output_keys.get_or_insert_with(|| raw_keys[..len].to_vec());
                for key in &mut out[start..] {
                    *key = normalize_float(*key);
                }
            }
        }
        offsets.push(len as i32);
        let nulls = nulls.finish();
        if len == 0 {
            // Even a zero-length slice can retain a wide row before an OFFSET. An empty
            // gather gives us fresh typed children without changing which maps are null.
            output_keys = Some(Vec::new());
            value_indices = Some(Vec::new());
        } else if nulls.is_some() {
            // A skipped suffix has no subsequent entry to break slice reuse. Gather only
            // the surviving prefix when the skipped rows consumed input.
            if key_offsets[input.key_rows.len()] as usize - first_key > len {
                output_keys.get_or_insert_with(|| raw_keys[..len].to_vec());
            }
            if (value_offsets[input.value_rows.len()] - first_value) as usize > len {
                value_indices
                    .get_or_insert_with(|| (first_value..first_value + len as i32).collect());
            }
        }
        let keys = match output_keys {
            Some(keys) => PrimitiveArray::<T>::new(keys.into(), None),
            None => keys.slice(first_key, len),
        };
        let values = match value_indices {
            // take_list assumes the child offsets fit i32 and sizes its buffer using even
            // discarded values. For repeated lists, copy only the selected ranges with
            // checked offsets at each nesting level.
            Some(indices)
                if input.value_rows.len() == 1
                    && num_rows > 1
                    && matches!(input.values.data_type(), DataType::List(_)) =>
            {
                let list = input.values.as_list::<i32>();
                let count: usize = indices
                    .iter()
                    .map(|&i| list.value_length(i as usize) as usize)
                    .sum();
                if count > i32::MAX as usize {
                    return Err(arrow::error::ArrowError::OffsetOverflowError(count).into());
                }
                let data = list.to_data();
                let mut out = MutableArrayData::new(vec![&data], false, indices.len());
                for i in indices {
                    let i = i as usize;
                    out.try_extend(0, i, i + 1)?;
                }
                make_array(out.freeze())
            }
            // Arrow sizes nested child buffers from the average input width, including
            // discarded values. Do not retain that reservation in a much smaller map.
            Some(indices) => {
                compact_nested_take_result(take(input.values, &Int32Array::from(indices), None)?)
            }
            None => input.values.slice(first_value as usize, len),
        };
        let fields = vec![
            Field::new("key", keys.data_type().clone(), false),
            Field::new("value", values.data_type().clone(), true),
        ];
        let entries = StructArray::try_new(fields.into(), vec![Arc::new(keys), values], None)?;
        Ok(Arc::new(MapArray::try_new(
            Arc::new(Field::new("entries", entries.data_type().clone(), false)),
            OffsetBuffer::new(offsets.into()),
            entries,
            nulls,
            false,
        )?))
    }
}

struct MapInput<'a> {
    from_arrays: bool,
    key_rows: &'a ListArray,
    value_rows: &'a ListArray,
    keys: &'a ArrayRef,
    values: &'a ArrayRef,
    entry_nulls: Option<&'a NullBuffer>,
}

impl ScalarUDFImpl for SparkFloatMap {
    fn name(&self) -> &str {
        "spark_float_map"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        internal_err!("return_field_from_args should be used instead")
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [fields @ .., _, _] = args.arg_fields else {
            return exec_err!("{}: missing map settings", self.name());
        };
        let args = ReturnFieldArgs {
            arg_fields: fields,
            scalar_arguments: args
                .scalar_arguments
                .get(..fields.len())
                .unwrap_or_default(),
        };
        match fields {
            [_] => MapFromEntries::default().return_field_from_args(args),
            [_, _] => MapFromArrays::default().return_field_from_args(args),
            _ => exec_err!("{}: expected one or two arguments", self.name()),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        use ColumnarValue::Scalar;
        use ScalarValue::Boolean;

        let [inputs @ .., Scalar(Boolean(Some(normalize))), Scalar(Boolean(Some(last_win)))] =
            args.args.as_slice()
        else {
            return exec_err!("{}: expected constant boolean map settings", self.name());
        };
        if inputs.iter().any(
            |arg| matches!(arg, ColumnarValue::Array(array) if array.len() != args.number_rows),
        ) {
            return exec_err!("{}: expected length {}", self.name(), args.number_rows);
        }
        // Reuse the scalar list across rows so LAST_WIN only copies surviving values.
        make_scalar_function(
            |args| self.build(args, *normalize, *last_win),
            vec![Hint::AcceptsSingular; inputs.len()],
        )(inputs)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Float32Array, Float64Array, StringArray};
    use datafusion::common::utils::SingleRowListArrayBuilder;

    fn sliced_rows(values: ArrayRef, lengths: [usize; 4]) -> ArrayRef {
        let rows = ListArray::new(
            Arc::new(Field::new("item", values.data_type().clone(), true)),
            OffsetBuffer::from_lengths(lengths),
            values,
            None,
        );
        Arc::new(rows.slice(1, 3))
    }

    #[test]
    fn scalar_values_are_shared_until_gathering_surviving_entries() {
        let strings = StringArray::from(vec!["first", "last"]);
        let values = SingleRowListArrayBuilder::new(Arc::new(strings.clone())).build_list_scalar();
        let keys = ListArray::from_iter_primitive::<Float32Type, _, _>([
            Some([Some(1.0), Some(2.0)]),
            None,
            Some([Some(3.0), Some(3.0)]),
            Some([Some(4.0), Some(4.0)]),
        ]);
        let invoke = |start| {
            SparkFloatMap::default()
                .invoke_with_args(ScalarFunctionArgs {
                    args: vec![
                        ColumnarValue::Array(Arc::new(keys.slice(start, 2))),
                        ColumnarValue::Scalar(values.clone()),
                        ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))),
                        ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))),
                    ],
                    arg_fields: vec![],
                    number_rows: 2,
                    return_field: Arc::new(Field::new("result", DataType::Null, true)),
                    config_options: Default::default(),
                })
                .unwrap()
                .into_array_of_size(2)
                .unwrap()
        };
        let result = invoke(0);
        let retained = result.as_map().values().as_string::<i32>();
        assert!(retained.values().ptr_eq(strings.values()));
        assert!(result.as_map().is_null(1));

        let result = invoke(2);
        assert_eq!(
            result.as_map().values().as_string::<i32>(),
            &StringArray::from(vec!["last", "last"])
        );
    }

    #[test]
    fn empty_maps_do_not_retain_rows_before_the_slice() -> Result<()> {
        let wide = "x".repeat(4096);
        let keys = sliced_rows(Arc::new(Float64Array::from(vec![1.0])), [1, 0, 0, 0]);
        let values = sliced_rows(
            Arc::new(StringArray::from(vec![wide.as_str()])),
            [1, 0, 0, 0],
        );
        let result = SparkFloatMap::default().build(&[keys, values], true, false)?;
        let map = result.as_map();
        assert_eq!(map.null_count(), 0);
        assert_eq!(map.value_offsets(), &[0, 0, 0, 0]);
        assert!(map.values().get_buffer_memory_size() < wide.len());
        Ok(())
    }

    #[test]
    fn null_maps_do_not_retain_skipped_trailing_strings() -> Result<()> {
        let wide = "x".repeat(4096);
        let strings = StringArray::from(vec!["keep", wide.as_str(), wide.as_str()]);
        let values = sliced_rows(Arc::new(strings), [0, 1, 1, 1]);
        for keep_first in [false, true] {
            let keys = ListArray::from_iter_primitive::<Float64Type, _, _>([
                keep_first.then_some([Some(1.0)]),
                None,
                None,
            ]);
            let result = SparkFloatMap::default().build(
                &[Arc::new(keys), Arc::clone(&values)],
                true,
                false,
            )?;
            let map = result.as_map();
            let kept = map.values().as_string::<i32>();
            assert_eq!(map.null_count(), 3 - usize::from(keep_first));
            assert_eq!(kept.len(), usize::from(keep_first));
            if keep_first {
                assert_eq!(kept.value(0), "keep");
            }
            assert!(kept.get_buffer_memory_size() < wide.len());
        }
        Ok(())
    }

    #[test]
    fn last_win_releases_capacity_for_discarded_nested_values() -> Result<()> {
        use crate::nested_compaction::test_util::{assert_compact, reference_gather};

        let keys =
            ListArray::from_iter_primitive::<Float64Type, _, _>([Some([Some(1.0), Some(1.0)]); 3]);
        let lists = ListArray::from_iter_primitive::<arrow::datatypes::Int32Type, _, _>(
            (0..3).flat_map(|i| [Some(vec![Some(0); 4096]), Some(vec![Some(i)])]),
        );
        let expected = reference_gather(&lists, &[Some(1), Some(3), Some(5)])?;
        let values = sliced_rows(Arc::new(lists), [0, 2, 2, 2]);
        let result = SparkFloatMap::default().build(&[Arc::new(keys), values], true, true)?;
        assert_compact(
            result.as_map().values().as_ref(),
            expected.as_ref(),
            "LAST_WIN",
        );
        Ok(())
    }

    #[test]
    fn repeated_list_values_check_only_surviving_child_offsets() {
        // NullArray represents this length without allocating a values buffer.
        let list = ListArray::new(
            Arc::new(Field::new("item", DataType::Null, true)),
            OffsetBuffer::from_lengths([1 << 30, 1]),
            Arc::new(arrow::array::NullArray::new((1 << 30) + 1)),
            None,
        );
        let values: ArrayRef = Arc::new(ListArray::new(
            Arc::new(Field::new("item", list.data_type().clone(), true)),
            OffsetBuffer::from_lengths([2]),
            Arc::new(list),
            None,
        ));
        let build = |second_key| {
            let keys = ListArray::from_iter_primitive::<Float32Type, _, _>(
                [Some([Some(1.0), Some(second_key)]); 2],
            );
            SparkFloatMap::default().build(&[Arc::new(keys), Arc::clone(&values)], true, true)
        };
        assert!(build(2.0)
            .unwrap_err()
            .to_string()
            .contains("Offset overflow"));
        let result = build(1.0).unwrap();
        assert_eq!(
            result.as_map().values().as_list::<i32>().value_offsets(),
            &[0, 1, 2]
        );
    }

    #[test]
    fn sliced_arrays_normalize_only_rows_collapsed_by_last_win() {
        let nan = f64::from_bits(0xfff8000000000001);
        let keys = Float64Array::from(vec![9.0, -0.0, nan, -0.0, nan, 2.0, f64::NAN, -0.0, nan]);
        let values = StringArray::from(vec![
            Some("a"),
            Some("b"),
            Some("c"),
            Some("drop"),
            Some("d"),
            None,
            Some("e"),
            Some("f"),
        ]);
        let args = [
            sliced_rows(Arc::new(keys), [1, 2, 4, 2]),
            sliced_rows(Arc::new(values), [0, 2, 4, 2]),
        ];
        let err = SparkFloatMap::default()
            .build(&args, true, false)
            .unwrap_err();
        assert!(err.to_string().contains("DUPLICATED_MAP_KEY"));
        for normalize in [true, false] {
            let result = SparkFloatMap::default()
                .build(&args, normalize, true)
                .unwrap();
            let map = result.as_map();
            assert_eq!(map.value_offsets(), &[0, 2, 5, 7]);
            let (zero, stored_nan) = if normalize {
                (0.0, f64::NAN)
            } else {
                (-0.0, nan)
            };
            let keys = map.keys().as_primitive::<Float64Type>();
            let bits: Vec<_> = keys.values().iter().map(|k| k.to_bits()).collect();
            assert_eq!(
                bits,
                [-0.0, nan, zero, stored_nan, 2.0, -0.0, nan].map(f64::to_bits)
            );
            assert_eq!(
                map.values().as_string::<i32>(),
                &StringArray::from(vec![
                    Some("a"),
                    Some("b"),
                    Some("c"),
                    None,
                    Some("d"),
                    Some("e"),
                    Some("f")
                ])
            );
        }
    }

    #[test]
    fn entries_skip_null_struct_rows_and_retain_first_nan_payload_under_boxed_equality() {
        let nan = f32::from_bits(0xffc00001);
        let keys = Float32Array::from(vec![
            None,
            Some(-0.0),
            None,
            Some(1.0),
            Some(nan),
            Some(0.0),
            Some(f32::NAN),
        ]);
        let values = Float32Array::from(vec![1.0, nan, 2.0, 3.0, 4.0, -0.0, nan]);
        let entries = StructArray::new(
            vec![
                Field::new("k", DataType::Float32, true),
                Field::new("v", DataType::Float32, true),
            ]
            .into(),
            vec![Arc::new(keys), Arc::new(values)],
            Some(NullBuffer::from(vec![
                true, true, true, false, true, true, true,
            ])),
        );
        let args = [sliced_rows(Arc::new(entries), [1, 1, 2, 3])];
        let bits = |arr: &ArrayRef| {
            arr.as_primitive::<Float32Type>()
                .values()
                .iter()
                .map(|v| v.to_bits())
                .collect::<Vec<_>>()
        };
        for normalize in [true, false] {
            let result = SparkFloatMap::default()
                .build(&args, normalize, true)
                .unwrap();
            let map = result.as_map();
            assert_eq!(map.value_offsets(), &[0, 1, 1, 3]);
            assert!(map.is_null(1));
            let stored = if normalize {
                [0.0, f32::NAN, 0.0]
            } else {
                [-0.0, nan, 0.0]
            };
            assert_eq!(bits(map.keys()), stored.map(f32::to_bits));
            assert_eq!(bits(map.values()), [nan, nan, -0.0].map(f32::to_bits));
        }
    }
}
