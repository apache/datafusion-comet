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

use crate::utils::checked_output_size;
use arrow::array::builder::GenericStringBuilder;
use arrow::array::cast::as_dictionary_array;
use arrow::array::types::Int32Type;
use arrow::array::{make_array, new_null_array, Array, AsArray, DictionaryArray};
use arrow::array::{ArrayRef, OffsetSizeTrait};
use arrow::datatypes::DataType;
use datafusion::common::{cast::as_generic_string_array, DataFusionError, ScalarValue};
use datafusion::physical_plan::ColumnarValue;
use std::fmt::Write;
use std::sync::Arc;

const SPACE: &str = " ";
/// Similar to DataFusion `rpad`, but not to truncate when the string is already longer than length
pub fn spark_read_side_padding(args: &[ColumnarValue]) -> Result<ColumnarValue, DataFusionError> {
    spark_read_side_padding2(args, false, false)
}

/// Custom `rpad` because DataFusion's `rpad` has differences in unicode handling
pub fn spark_rpad(args: &[ColumnarValue]) -> Result<ColumnarValue, DataFusionError> {
    spark_read_side_padding2(args, true, false)
}

/// Custom `lpad` because DataFusion's `lpad` has differences in unicode handling
pub fn spark_lpad(args: &[ColumnarValue]) -> Result<ColumnarValue, DataFusionError> {
    spark_read_side_padding2(args, true, true)
}

fn spark_read_side_padding2(
    args: &[ColumnarValue],
    truncate: bool,
    is_left_pad: bool,
) -> Result<ColumnarValue, DataFusionError> {
    match args {
        // Spark's StringRPad/StringLPad are null-intolerant, so a NULL length makes every
        // row NULL. A scalar subquery that returns no rows produces such a length.
        [string, ColumnarValue::Scalar(ScalarValue::Int32(None)), ..] => match string {
            ColumnarValue::Array(array) => Ok(ColumnarValue::Array(new_null_array(
                array.data_type(),
                array.len(),
            ))),
            ColumnarValue::Scalar(scalar) => Ok(ColumnarValue::Scalar(ScalarValue::try_from(
                scalar.data_type(),
            )?)),
        },
        [ColumnarValue::Array(array), ColumnarValue::Scalar(ScalarValue::Int32(Some(length)))] => {
            match array.data_type() {
                DataType::Utf8 => spark_read_side_padding_internal::<i32>(
                    array,
                    truncate,
                    ColumnarValue::Scalar(ScalarValue::Int32(Some(*length))),
                    SPACE,
                    is_left_pad,
                ),
                DataType::LargeUtf8 => spark_read_side_padding_internal::<i64>(
                    array,
                    truncate,
                    ColumnarValue::Scalar(ScalarValue::Int32(Some(*length))),
                    SPACE,
                    is_left_pad,
                ),
                // Dictionary support required for SPARK-48498
                DataType::Dictionary(_, value_type) => {
                    let dict = as_dictionary_array::<Int32Type>(array);
                    let col = if value_type.as_ref() == &DataType::Utf8 {
                        spark_read_side_padding_internal::<i32>(
                            dict.values(),
                            truncate,
                            ColumnarValue::Scalar(ScalarValue::Int32(Some(*length))),
                            SPACE,
                            is_left_pad,
                        )?
                    } else {
                        spark_read_side_padding_internal::<i64>(
                            dict.values(),
                            truncate,
                            ColumnarValue::Scalar(ScalarValue::Int32(Some(*length))),
                            SPACE,
                            is_left_pad,
                        )?
                    };
                    // col consists of an array, so arg of to_array() is not used. Can be anything
                    let values = col.to_array(0)?;
                    let result = DictionaryArray::try_new(dict.keys().clone(), values)?;
                    Ok(ColumnarValue::Array(make_array(result.into())))
                }
                other => Err(DataFusionError::Internal(format!(
                    "Unsupported data type {other:?} for function rpad/read_side_padding",
                ))),
            }
        }
        [ColumnarValue::Array(array), ColumnarValue::Scalar(ScalarValue::Int32(Some(length))), ColumnarValue::Scalar(ScalarValue::Utf8(Some(string)))] =>
        {
            match array.data_type() {
                DataType::Utf8 => spark_read_side_padding_internal::<i32>(
                    array,
                    truncate,
                    ColumnarValue::Scalar(ScalarValue::Int32(Some(*length))),
                    string,
                    is_left_pad,
                ),
                DataType::LargeUtf8 => spark_read_side_padding_internal::<i64>(
                    array,
                    truncate,
                    ColumnarValue::Scalar(ScalarValue::Int32(Some(*length))),
                    string,
                    is_left_pad,
                ),
                // Dictionary support required for SPARK-48498
                DataType::Dictionary(_, value_type) => {
                    let dict = as_dictionary_array::<Int32Type>(array);
                    let col = if value_type.as_ref() == &DataType::Utf8 {
                        spark_read_side_padding_internal::<i32>(
                            dict.values(),
                            truncate,
                            ColumnarValue::Scalar(ScalarValue::Int32(Some(*length))),
                            SPACE,
                            is_left_pad,
                        )?
                    } else {
                        spark_read_side_padding_internal::<i64>(
                            dict.values(),
                            truncate,
                            ColumnarValue::Scalar(ScalarValue::Int32(Some(*length))),
                            SPACE,
                            is_left_pad,
                        )?
                    };
                    // col consists of an array, so arg of to_array() is not used. Can be anything
                    let values = col.to_array(0)?;
                    let result = DictionaryArray::try_new(dict.keys().clone(), values)?;
                    Ok(ColumnarValue::Array(make_array(result.into())))
                }
                other => Err(DataFusionError::Internal(format!(
                    "Unsupported data type {other:?} for function rpad/lpad/read_side_padding",
                ))),
            }
        }
        [ColumnarValue::Array(array), ColumnarValue::Array(array_int)] => match array.data_type() {
            DataType::Utf8 => spark_read_side_padding_internal::<i32>(
                array,
                truncate,
                ColumnarValue::Array(Arc::<dyn Array>::clone(array_int)),
                SPACE,
                is_left_pad,
            ),
            DataType::LargeUtf8 => spark_read_side_padding_internal::<i64>(
                array,
                truncate,
                ColumnarValue::Array(Arc::<dyn Array>::clone(array_int)),
                SPACE,
                is_left_pad,
            ),
            other => Err(DataFusionError::Internal(format!(
                "Unsupported data type {other:?} for function rpad/lpad/read_side_padding",
            ))),
        },
        [ColumnarValue::Array(array), ColumnarValue::Array(array_int), ColumnarValue::Scalar(ScalarValue::Utf8(Some(string)))] => {
            match array.data_type() {
                DataType::Utf8 => spark_read_side_padding_internal::<i32>(
                    array,
                    truncate,
                    ColumnarValue::Array(Arc::<dyn Array>::clone(array_int)),
                    string,
                    is_left_pad,
                ),
                DataType::LargeUtf8 => spark_read_side_padding_internal::<i64>(
                    array,
                    truncate,
                    ColumnarValue::Array(Arc::<dyn Array>::clone(array_int)),
                    string,
                    is_left_pad,
                ),
                other => Err(DataFusionError::Internal(format!(
                    "Unsupported data type {other:?} for function rpad/read_side_padding",
                ))),
            }
        }
        // The string argument can be a scalar even when it references columns, e.g.
        // `IF(p, (SELECT max(s) FROM t), s)` when every row takes the subquery branch.
        // Every row reads the one value rather than an expanded copy, which for a wide string
        // could exceed the 32-bit offsets of the input array.
        [ColumnarValue::Scalar(string), length, rest @ ..] => {
            let pad_string = match rest {
                [] => SPACE,
                [ColumnarValue::Scalar(ScalarValue::Utf8(Some(pad)))] => pad.as_str(),
                _ => {
                    return Err(DataFusionError::Internal(format!(
                        "Unsupported arguments {args:?} for function rpad/lpad/read_side_padding",
                    )))
                }
            };
            match string {
                ScalarValue::Utf8(value) => spark_read_side_padding_scalar::<i32>(
                    value.as_deref(),
                    truncate,
                    length,
                    pad_string,
                    is_left_pad,
                ),
                ScalarValue::LargeUtf8(value) => spark_read_side_padding_scalar::<i64>(
                    value.as_deref(),
                    truncate,
                    length,
                    pad_string,
                    is_left_pad,
                ),
                other => Err(DataFusionError::Internal(format!(
                    "Unsupported data type {:?} for function rpad/lpad/read_side_padding",
                    other.data_type()
                ))),
            }
        }
        other => Err(DataFusionError::Internal(format!(
            "Unsupported arguments {other:?} for function rpad/lpad/read_side_padding",
        ))),
    }
}

fn spark_read_side_padding_internal<T: OffsetSizeTrait>(
    array: &ArrayRef,
    truncate: bool,
    pad_type: ColumnarValue,
    pad_string: &str,
    is_left_pad: bool,
) -> Result<ColumnarValue, DataFusionError> {
    let string_array = as_generic_string_array::<T>(array)?;
    Ok(ColumnarValue::Array(pad_strings::<T, _>(
        string_array.iter(),
        string_array.is_ascii(),
        Some(
            (string_array.value_offsets()[string_array.len()] - string_array.value_offsets()[0])
                .as_usize(),
        ),
        truncate,
        pad_type,
        pad_string,
        is_left_pad,
    )?))
}

fn spark_read_side_padding_scalar<T: OffsetSizeTrait>(
    value: Option<&str>,
    truncate: bool,
    pad_type: &ColumnarValue,
    pad_string: &str,
    is_left_pad: bool,
) -> Result<ColumnarValue, DataFusionError> {
    let num_rows = match pad_type {
        ColumnarValue::Array(array) => Some(array.len()),
        ColumnarValue::Scalar(_) => None,
    };
    let result = pad_strings::<T, _>(
        std::iter::repeat_n(value, num_rows.unwrap_or(1)),
        value.is_none_or(str::is_ascii),
        value.map_or(0, str::len).checked_mul(num_rows.unwrap_or(1)),
        truncate,
        pad_type.clone(),
        pad_string,
        is_left_pad,
    )?;
    match num_rows {
        Some(_) => Ok(ColumnarValue::Array(result)),
        // Every argument was a scalar, so the result is one too.
        None => Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            &result, 0,
        )?)),
    }
}

fn pad_strings<'a, T: OffsetSizeTrait, I: ExactSizeIterator<Item = Option<&'a str>> + Clone>(
    strings: I,
    ascii: bool,
    input_bytes: Option<usize>,
    truncate: bool,
    pad_type: ColumnarValue,
    pad_string: &str,
    is_left_pad: bool,
) -> Result<ArrayRef, DataFusionError> {
    let limit = if T::IS_LARGE {
        i64::MAX as usize
    } else {
        i32::MAX as usize
    };
    let padder = Padder {
        pad: PadPattern::new(pad_string),
        ascii,
        truncate,
        is_left_pad,
    };
    pad_strings_with_limit::<T, _>(strings, padder, pad_type, input_bytes, limit)
}

fn pad_strings_with_limit<
    'a,
    T: OffsetSizeTrait,
    I: ExactSizeIterator<Item = Option<&'a str>> + Clone,
>(
    strings: I,
    mut padder: Padder<'_>,
    pad_type: ColumnarValue,
    input_bytes: Option<usize>,
    limit: usize,
) -> Result<ArrayRef, DataFusionError> {
    match pad_type {
        ColumnarValue::Array(array_int) => {
            let lengths = array_int.as_primitive::<Int32Type>();
            let mut total_length = 0usize;
            let mut max_length = 0usize;
            for length in lengths.iter().flatten() {
                let length = length.max(0) as usize;
                total_length = total_length.saturating_add(length);
                max_length = max_length.max(length);
            }
            let capacity = padder.capacity(input_bytes, Some(total_length));
            let rows =
                strings
                    .clone()
                    .zip(lengths)
                    .map(|(string, length)| match (string, length) {
                        (Some(_), Some(length)) if length < 0 => Some(("", 0)),
                        (Some(string), Some(length)) => Some((string, length as usize)),
                        _ => None,
                    });
            let mut builder =
                padding_builder::<T, _>(rows, &mut padder, capacity, max_length, limit)?;
            for (string, length) in strings.zip(lengths) {
                match (string, length) {
                    (Some(string), Some(length)) => {
                        if length >= 0 {
                            padder.append(&mut builder, string, length as usize);
                        } else {
                            builder.append_value("");
                        }
                    }
                    _ => builder.append_null(),
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        ColumnarValue::Scalar(length) => {
            let length = i32::try_from(length)?.max(0) as usize;
            let capacity = padder.capacity(input_bytes, strings.len().checked_mul(length));
            let mut builder = padding_builder::<T, _>(
                strings.clone().map(|s| s.map(|s| (s, length))),
                &mut padder,
                capacity,
                length,
                limit,
            )?;
            for string in strings {
                match string {
                    Some(string) => padder.append(&mut builder, string, length),
                    None => builder.append_null(),
                }
            }
            Ok(Arc::new(builder.finish()))
        }
    }
}

fn padding_builder<
    'a,
    T: OffsetSizeTrait,
    I: ExactSizeIterator<Item = Option<(&'a str, usize)>>,
>(
    rows: I,
    padder: &mut Padder<'_>,
    capacity: Option<usize>,
    mut max_padding: usize,
    limit: usize,
) -> Result<GenericStringBuilder<T>, DataFusionError> {
    let function = if !padder.truncate {
        "read_side_padding"
    } else if padder.is_left_pad {
        "lpad"
    } else {
        "rpad"
    };
    // The common path uses byte offsets and target lengths without decoding any strings.
    // Large bounds also need an exact pass to avoid retaining oversized allocations,
    // especially when null rows or truncation make the bound loose.
    let num_rows = rows.len();
    let capacity = match capacity.filter(|&n| n <= limit && n <= 1024 * 1024) {
        Some(capacity) => capacity,
        None => {
            let mut capacity = 0usize;
            max_padding = 0;
            for (string, length) in rows.flatten() {
                let (string, padding) = padder.parts(string, length);
                let bytes = padder
                    .pad
                    .byte_len(padding)
                    .and_then(|n| n.checked_add(string.len()));
                let bytes = checked_output_size(function, bytes, limit)?;
                capacity = checked_output_size(function, capacity.checked_add(bytes), limit)?;
                max_padding = max_padding.max(padding);
            }
            capacity
        }
    };
    if capacity > 0 {
        padder.pad.prepare(max_padding);
    }
    Ok(GenericStringBuilder::<T>::with_capacity(num_rows, capacity))
}

/// The padding pattern, materialized as a repeating buffer so that padding a row
/// is a single copy of a slice rather than a character-at-a-time loop.
struct PadPattern<'a> {
    /// One repetition of the pattern.
    pattern: &'a str,
    /// Byte offset of the first `i` characters of one repetition, for every `i` in
    /// `0..=pattern.chars().count()`.
    char_offsets: Vec<usize>,
    /// The pattern repeated enough times to supply the longest padding needed.
    buffer: String,
}

impl<'a> PadPattern<'a> {
    fn new(pattern: &'a str) -> Self {
        let char_offsets: Vec<usize> = pattern
            .char_indices()
            .map(|(i, _)| i)
            .chain(std::iter::once(pattern.len()))
            .collect();
        Self {
            pattern,
            char_offsets,
            buffer: String::new(),
        }
    }

    fn byte_len(&self, chars: usize) -> Option<usize> {
        let pattern_chars = self.char_offsets.len() - 1;
        if pattern_chars == 0 {
            return Some(0);
        }
        if self.pattern.len() == pattern_chars {
            return Some(chars);
        }
        (chars / pattern_chars)
            .checked_mul(self.pattern.len())?
            .checked_add(self.char_offsets[chars % pattern_chars])
    }

    fn prepare(&mut self, chars: usize) {
        let pattern_chars = self.char_offsets.len() - 1;
        if let Some(repetitions) = chars.checked_div(pattern_chars) {
            self.buffer = self.pattern.repeat(repetitions);
            let tail = &self.pattern[..self.char_offsets[chars % pattern_chars]];
            self.buffer.reserve_exact(tail.len());
            self.buffer.push_str(tail);
        }
    }

    #[inline]
    fn slice(&self, chars: usize) -> &str {
        &self.buffer[..self.byte_len(chars).unwrap()]
    }
}

/// Pads rows of a single string array, holding the settings that are constant
/// across the array.
struct Padder<'a> {
    pad: PadPattern<'a>,
    /// Whether every value in the array is ASCII, which lets character counts and
    /// truncation points be read off byte offsets directly.
    ascii: bool,
    truncate: bool,
    is_left_pad: bool,
}

impl Padder<'_> {
    fn capacity(&self, input_bytes: Option<usize>, target_chars: Option<usize>) -> Option<usize> {
        let pad_width = self
            .pad
            .char_offsets
            .windows(2)
            .map(|w| w[1] - w[0])
            .max()
            .unwrap_or(0);
        let padded = target_chars
            .and_then(|n| n.checked_mul(pad_width))
            .and_then(|n| input_bytes.and_then(|bytes| bytes.checked_add(n)));
        if self.truncate {
            // A retained input character uses at most four bytes, or one for an ASCII column.
            let width = pad_width.max(if self.ascii { 1 } else { 4 });
            let truncated = target_chars.and_then(|n| n.checked_mul(width));
            match (padded, truncated) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            }
        } else {
            padded
        }
    }

    fn parts<'a>(&self, string: &'a str, length: usize) -> (&'a str, usize) {
        let char_len = if self.ascii {
            string.len()
        } else {
            string.chars().count()
        };
        if length < char_len && self.truncate {
            let end = if self.ascii {
                length
            } else {
                string
                    .char_indices()
                    .nth(length)
                    .map_or(string.len(), |(i, _)| i)
            };
            (&string[..end], 0)
        } else {
            (string, length.saturating_sub(char_len))
        }
    }

    #[inline]
    fn append<T: OffsetSizeTrait>(
        &self,
        builder: &mut GenericStringBuilder<T>,
        string: &str,
        length: usize,
    ) {
        // Spark's UTF8String uses char count, not grapheme count
        // https://stackoverflow.com/a/46290728
        let char_len = if self.ascii {
            string.len()
        } else {
            string.chars().count()
        };

        if length <= char_len {
            if self.truncate {
                let idx = if self.ascii {
                    length
                } else {
                    string
                        .char_indices()
                        .nth(length)
                        .map(|(i, _)| i)
                        .unwrap_or(string.len())
                };
                builder.append_value(&string[..idx]);
            } else {
                builder.append_value(string);
            }
            return;
        }

        let padding = self.pad.slice(length - char_len);
        let (first, second) = if self.is_left_pad {
            (padding, string)
        } else {
            (string, padding)
        };
        // Writing through `fmt::Write` appends to the value in progress, so the two
        // pieces are copied once each rather than staged in a temporary `String`.
        let _ = builder.write_str(first);
        let _ = builder.write_str(second);
        builder.append_value("");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int32Array, StringArray};

    fn pad_with_limit<T: OffsetSizeTrait>(
        input: &arrow::array::GenericStringArray<T>,
        truncate: bool,
        lengths: ColumnarValue,
        pattern: &str,
        is_left_pad: bool,
        limit: usize,
    ) -> Result<ArrayRef, DataFusionError> {
        pad_strings_with_limit::<T, _>(
            input.iter(),
            Padder {
                pad: PadPattern::new(pattern),
                ascii: input.is_ascii(),
                truncate,
                is_left_pad,
            },
            lengths,
            Some((input.value_offsets()[input.len()] - input.value_offsets()[0]).as_usize()),
            limit,
        )
    }

    #[test]
    fn oversized_padding_fails_before_allocating() {
        for pad in [spark_lpad, spark_rpad, spark_read_side_padding] {
            for args in [
                vec![utf8(&[Some("a"), Some("b")]), len_scalar(i32::MAX)],
                vec![
                    utf8_scalar(Some("a")),
                    len_array(&[Some(i32::MAX), Some(i32::MAX)]),
                ],
                vec![utf8(&[Some("")]), len_scalar(i32::MAX), pad_scalar("中")],
                vec![
                    utf8_scalar(Some("")),
                    len_scalar(i32::MAX),
                    pad_scalar("中"),
                ],
                vec![utf8(&vec![Some("a"); 8192]), len_scalar(10_000_000)],
            ] {
                let error = pad(&args).unwrap_err().to_string();
                assert!(error.contains("output size"), "{error}");
                assert!(error.contains("reduce spark.comet.batchSize"), "{error}");
            }
        }
    }

    fn check_padding_byte_limits<T: OffsetSizeTrait>() {
        let input =
            arrow::array::GenericStringArray::<T>::from(vec![Some("é"), None, Some("long")]);
        for (truncate, size, expected) in [
            (true, 7, vec![Some("é中a"), None, Some("l")]),
            (false, 10, vec![Some("é中a"), None, Some("long")]),
        ] {
            let lengths = len_array(&[Some(3), Some(i32::MAX), Some(1)]);
            let error =
                pad_with_limit::<T>(&input, truncate, lengths.clone(), "中ab", false, size - 1)
                    .unwrap_err();
            assert!(error.to_string().contains("output size"));
            let out = pad_with_limit::<T>(&input, truncate, lengths, "中ab", false, size).unwrap();
            assert_eq!(out.as_string::<T>().iter().collect::<Vec<_>>(), expected);
            assert_eq!(out.as_string::<T>().value_data().len(), size);
        }
    }

    #[test]
    fn padding_checks_bytes_and_batch_totals_for_both_offset_widths() {
        check_padding_byte_limits::<i32>();
        check_padding_byte_limits::<i64>();
        let pattern = PadPattern::new("中");
        assert_eq!(pattern.byte_len(usize::MAX), None);
    }

    #[test]
    fn large_padding_bounds_reserve_only_output_bytes() {
        fn check<T: OffsetSizeTrait>() {
            let mut rows = vec![None; 8192];
            rows[0] = Some("x");
            let input = arrow::array::GenericStringArray::<T>::from(rows);
            for lengths in [len_scalar(8192), len_array(&vec![Some(8192); 8192])] {
                for truncate in [true, false] {
                    for left in [true, false] {
                        let out = pad_with_limit::<T>(
                            &input,
                            truncate,
                            lengths.clone(),
                            "🙂",
                            left,
                            i32::MAX as usize,
                        )
                        .unwrap();
                        let strings = out.as_string::<T>();
                        let expected = if left {
                            format!("{}x", "🙂".repeat(8191))
                        } else {
                            format!("x{}", "🙂".repeat(8191))
                        };
                        assert_eq!(strings.value(0), expected);
                        assert_eq!(strings.null_count(), 8191);
                        assert_eq!(strings.values().len(), 32765);
                        assert!(strings.values().capacity() < 32765 + 128);
                    }
                }
            }
        }
        check::<i32>();
        check::<i64>();
    }

    #[test]
    fn padding_scratch_reserves_the_tail_without_doubling() {
        for (pattern, chars) in [("ab", 1_048_577), ("中ab", 7), ("", usize::MAX)] {
            let mut pad = PadPattern::new(pattern);
            pad.prepare(chars);
            let bytes = pad.byte_len(chars).unwrap();
            assert_eq!(pad.buffer.len(), bytes);
            assert_eq!(pad.buffer.capacity(), bytes);
            assert_eq!(
                pad.buffer.chars().count(),
                if pattern.is_empty() { 0 } else { chars }
            );
        }
        assert_eq!(PadPattern::new("ab").byte_len(usize::MAX), Some(usize::MAX));
    }

    #[test]
    fn conservative_padding_bounds_preserve_exact_results() {
        fn check<T: OffsetSizeTrait>() {
            let input = arrow::array::GenericStringArray::<T>::from(vec![
                Some("é中🙂abc"),
                None,
                Some("abc"),
            ]);
            for truncate in [false, true] {
                for left in [false, true] {
                    for pattern in ["", " ", "ab", "中ab", "🙂"] {
                        for lengths in [
                            len_scalar(5),
                            len_array(&[Some(5), Some(i32::MAX), Some(8)]),
                        ] {
                            let expected = pad_with_limit::<T>(
                                &input,
                                truncate,
                                lengths.clone(),
                                pattern,
                                left,
                                1024,
                            )
                            .unwrap();
                            let size = expected.as_string::<T>().value_data().len();
                            let exact = pad_with_limit::<T>(
                                &input,
                                truncate,
                                lengths.clone(),
                                pattern,
                                left,
                                size,
                            )
                            .unwrap();
                            assert_eq!(exact.as_ref(), expected.as_ref());
                            assert!(pad_with_limit::<T>(
                                &input,
                                truncate,
                                lengths,
                                pattern,
                                left,
                                size - 1
                            )
                            .is_err());
                        }
                    }
                }
            }
        }
        check::<i32>();
        check::<i64>();
    }

    #[test]
    fn unused_padding_does_not_allocate_or_count_toward_limit() {
        for pad in [spark_lpad, spark_rpad, spark_read_side_padding] {
            for args in [
                vec![utf8(&[None, None]), len_scalar(i32::MAX)],
                vec![utf8(&[]), len_scalar(i32::MAX)],
                vec![utf8(&[Some("a")]), len_scalar(i32::MAX), pad_scalar("")],
                vec![
                    utf8(&[Some("a")]),
                    len_array(&[Some(i32::MAX)]),
                    pad_scalar(""),
                ],
            ] {
                let out = pad(&args).unwrap().to_array(0).unwrap();
                assert!(out.as_string::<i32>().value_data().len() <= 1);
            }
        }
        let input = arrow::array::StringArray::from(vec![Some("hidden"), Some("abc"), None]);
        let slice = input.slice(1, 2);
        let out =
            pad_with_limit::<i32>(&slice, true, len_scalar(1), "long pattern", false, 1).unwrap();
        assert_eq!(
            out.as_string::<i32>(),
            &StringArray::from(vec![Some("a"), None])
        );
        let out = pad_with_limit::<i32>(
            &slice,
            true,
            len_array(&[Some(-1), Some(i32::MAX)]),
            "中",
            false,
            0,
        )
        .unwrap();
        assert_eq!(
            out.as_string::<i32>(),
            &StringArray::from(vec![Some(""), None])
        );
    }

    #[test]
    fn dictionary_padding_uses_the_same_output_guard() {
        let values = Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef;
        let dictionary =
            DictionaryArray::<Int32Type>::try_new(Int32Array::from(vec![0, 1]), values).unwrap();
        let args = [
            ColumnarValue::Array(Arc::new(dictionary)),
            len_scalar(i32::MAX),
        ];
        assert!(spark_rpad(&args)
            .unwrap_err()
            .to_string()
            .contains("output size"));
    }

    fn utf8(values: &[Option<&str>]) -> ColumnarValue {
        ColumnarValue::Array(Arc::new(StringArray::from(values.to_vec())) as ArrayRef)
    }

    fn result_values(col: ColumnarValue) -> Vec<Option<String>> {
        let array = col.to_array(0).unwrap();
        array
            .as_string::<i32>()
            .iter()
            .map(|v| v.map(|s| s.to_string()))
            .collect()
    }

    fn len_scalar(length: i32) -> ColumnarValue {
        ColumnarValue::Scalar(ScalarValue::Int32(Some(length)))
    }

    fn pad_scalar(pad: &str) -> ColumnarValue {
        ColumnarValue::Scalar(ScalarValue::Utf8(Some(pad.to_string())))
    }

    fn len_array(lengths: &[Option<i32>]) -> ColumnarValue {
        ColumnarValue::Array(Arc::new(Int32Array::from(lengths.to_vec())) as ArrayRef)
    }

    #[test]
    fn rpad_default_padding() {
        let args = vec![
            utf8(&[Some("abc"), None, Some(""), Some("abcdef")]),
            len_scalar(5),
        ];
        assert_eq!(
            result_values(spark_rpad(&args).unwrap()),
            vec![
                Some("abc  ".to_string()),
                None,
                Some("     ".to_string()),
                Some("abcde".to_string()),
            ]
        );
    }

    #[test]
    fn lpad_default_padding() {
        let args = vec![utf8(&[Some("abc"), None, Some("abcdef")]), len_scalar(5)];
        assert_eq!(
            result_values(spark_lpad(&args).unwrap()),
            vec![Some("  abc".to_string()), None, Some("abcde".to_string()),]
        );
    }

    #[test]
    fn read_side_padding_does_not_truncate() {
        let args = vec![utf8(&[Some("abcdef")]), len_scalar(3)];
        assert_eq!(
            result_values(spark_read_side_padding(&args).unwrap()),
            vec![Some("abcdef".to_string())]
        );
    }

    #[test]
    fn multi_char_pattern_cycles() {
        let args = vec![utf8(&[Some("x")]), len_scalar(8), pad_scalar("ab")];
        assert_eq!(
            result_values(spark_rpad(&args).unwrap()),
            vec![Some("xabababa".to_string())]
        );
        let args = vec![utf8(&[Some("x")]), len_scalar(8), pad_scalar("ab")];
        assert_eq!(
            result_values(spark_lpad(&args).unwrap()),
            vec![Some("abababax".to_string())]
        );
    }

    #[test]
    fn padding_counts_chars_not_bytes() {
        // multi-byte characters count as one character each
        let args = vec![utf8(&[Some("úñî")]), len_scalar(5), pad_scalar("ö")];
        assert_eq!(
            result_values(spark_rpad(&args).unwrap()),
            vec![Some("úñîöö".to_string())]
        );
        // truncation is by character, not byte
        let args = vec![utf8(&[Some("úñîçö")]), len_scalar(2)];
        assert_eq!(
            result_values(spark_rpad(&args).unwrap()),
            vec![Some("úñ".to_string())]
        );
    }

    #[test]
    fn empty_pad_string_leaves_value_unchanged() {
        let args = vec![utf8(&[Some("abc")]), len_scalar(6), pad_scalar("")];
        assert_eq!(
            result_values(spark_rpad(&args).unwrap()),
            vec![Some("abc".to_string())]
        );
    }

    #[test]
    fn negative_length_yields_empty_string() {
        let lengths = ColumnarValue::Array(Arc::new(Int32Array::from(vec![-1, 4])) as ArrayRef);
        let args = vec![utf8(&[Some("abc"), Some("abc")]), lengths];
        assert_eq!(
            result_values(spark_rpad(&args).unwrap()),
            vec![Some("".to_string()), Some("abc ".to_string())]
        );
    }

    #[test]
    fn length_from_array() {
        let lengths = ColumnarValue::Array(Arc::new(Int32Array::from(vec![1, 5, 3])) as ArrayRef);
        let args = vec![utf8(&[Some("abc"), Some("abc"), None]), lengths];
        assert_eq!(
            result_values(spark_lpad(&args).unwrap()),
            vec![Some("a".to_string()), Some("  abc".to_string()), None]
        );
    }

    #[test]
    fn rpad_null_length_yields_null_row() {
        // Spark's StringRPad is null-intolerant: a NULL length makes only that
        // row NULL, the other rows are padded or truncated as usual.
        let strings = [Some("abc"), Some("abc"), Some("abcdef"), Some("abc")];
        let lengths = [Some(5), None, Some(2), Some(-1)];
        // 2 args (default pad of ' ')
        let args = vec![utf8(&strings), len_array(&lengths)];
        assert_eq!(
            result_values(spark_rpad(&args).unwrap()),
            vec![
                Some("abc  ".to_string()),
                None,
                Some("ab".to_string()),
                Some("".to_string()),
            ]
        );
        // 3 args
        let args = vec![utf8(&strings), len_array(&lengths), pad_scalar("xy")];
        assert_eq!(
            result_values(spark_rpad(&args).unwrap()),
            vec![
                Some("abcxy".to_string()),
                None,
                Some("ab".to_string()),
                Some("".to_string()),
            ]
        );
        // read-side padding takes the same path, without truncation
        let args = vec![utf8(&strings), len_array(&lengths)];
        assert_eq!(
            result_values(spark_read_side_padding(&args).unwrap()),
            vec![
                Some("abc  ".to_string()),
                None,
                Some("abcdef".to_string()),
                Some("".to_string()),
            ]
        );
    }

    #[test]
    fn lpad_null_length_yields_null_row() {
        let strings = [Some("abc"), Some("abc"), Some("abcdef"), Some("abc")];
        let lengths = [Some(5), None, Some(2), Some(-1)];
        // 2 args (default pad of ' ')
        let args = vec![utf8(&strings), len_array(&lengths)];
        assert_eq!(
            result_values(spark_lpad(&args).unwrap()),
            vec![
                Some("  abc".to_string()),
                None,
                Some("ab".to_string()),
                Some("".to_string()),
            ]
        );
        // 3 args
        let args = vec![utf8(&strings), len_array(&lengths), pad_scalar("xy")];
        assert_eq!(
            result_values(spark_lpad(&args).unwrap()),
            vec![
                Some("xyabc".to_string()),
                None,
                Some("ab".to_string()),
                Some("".to_string()),
            ]
        );
    }

    #[test]
    fn null_string_and_null_length_yields_null_row() {
        let strings = [None, None, Some("abc")];
        let lengths = [None, Some(4), None];
        let args = vec![utf8(&strings), len_array(&lengths)];
        assert_eq!(
            result_values(spark_rpad(&args).unwrap()),
            vec![None, None, None]
        );
        let args = vec![utf8(&strings), len_array(&lengths), pad_scalar("x")];
        assert_eq!(
            result_values(spark_lpad(&args).unwrap()),
            vec![None, None, None]
        );
    }

    fn utf8_scalar(value: Option<&str>) -> ColumnarValue {
        ColumnarValue::Scalar(ScalarValue::Utf8(value.map(str::to_string)))
    }

    fn scalar_result(col: ColumnarValue) -> ScalarValue {
        match col {
            ColumnarValue::Scalar(value) => value,
            ColumnarValue::Array(array) => panic!("expected a scalar, got {array:?}"),
        }
    }

    // A conditional such as `IF(p, (SELECT max(s) FROM t), s)` evaluates to a
    // scalar when every row in the batch takes the subquery branch (#7245).
    #[test]
    fn scalar_string_with_scalar_length() {
        let args = vec![utf8_scalar(Some("cd")), len_scalar(5), pad_scalar("0")];
        assert_eq!(
            scalar_result(spark_lpad(&args).unwrap()),
            ScalarValue::Utf8(Some("000cd".to_string()))
        );
        assert_eq!(
            scalar_result(spark_rpad(&args).unwrap()),
            ScalarValue::Utf8(Some("cd000".to_string()))
        );
        let args = vec![utf8_scalar(Some("abcdef")), len_scalar(3)];
        assert_eq!(
            scalar_result(spark_rpad(&args).unwrap()),
            ScalarValue::Utf8(Some("abc".to_string()))
        );
        assert_eq!(
            scalar_result(spark_read_side_padding(&args).unwrap()),
            ScalarValue::Utf8(Some("abcdef".to_string()))
        );
    }

    #[test]
    fn scalar_string_with_array_length() {
        let lengths = [Some(3), None, Some(1), Some(-1)];
        let args = vec![utf8_scalar(Some("ab")), len_array(&lengths)];
        assert_eq!(
            result_values(spark_rpad(&args).unwrap()),
            vec![
                Some("ab ".to_string()),
                None,
                Some("a".to_string()),
                Some("".to_string()),
            ]
        );
        let args = vec![
            utf8_scalar(Some("ab")),
            len_array(&lengths),
            pad_scalar("x"),
        ];
        assert_eq!(
            result_values(spark_lpad(&args).unwrap()),
            vec![
                Some("xab".to_string()),
                None,
                Some("a".to_string()),
                Some("".to_string()),
            ]
        );
    }

    #[test]
    fn null_scalar_string_yields_null() {
        let args = vec![utf8_scalar(None), len_scalar(5), pad_scalar("0")];
        assert_eq!(
            scalar_result(spark_lpad(&args).unwrap()),
            ScalarValue::Utf8(None)
        );
        let args = vec![utf8_scalar(None), len_array(&[Some(2), None])];
        assert_eq!(result_values(spark_rpad(&args).unwrap()), vec![None, None]);
    }

    #[test]
    fn large_utf8_scalar_string() {
        let args = vec![
            ColumnarValue::Scalar(ScalarValue::LargeUtf8(Some("x".to_string()))),
            len_scalar(3),
            pad_scalar("ab"),
        ];
        assert_eq!(
            scalar_result(spark_lpad(&args).unwrap()),
            ScalarValue::LargeUtf8(Some("abx".to_string()))
        );
    }

    #[test]
    fn all_null_lengths_yield_all_null_rows() {
        let args = vec![utf8(&[Some("abc"), Some("")]), len_array(&[None, None])];
        assert_eq!(result_values(spark_rpad(&args).unwrap()), vec![None, None]);
        let args = vec![utf8(&[Some("abc"), Some("")]), len_array(&[None, None])];
        assert_eq!(result_values(spark_lpad(&args).unwrap()), vec![None, None]);
    }

    // A scalar subquery that returns no rows yields a NULL scalar length (#7452).
    #[test]
    fn null_scalar_length_yields_null() {
        let null_length = ColumnarValue::Scalar(ScalarValue::Int32(None));
        let strings = utf8(&[Some("abc"), None]);
        for args in [
            vec![strings.clone(), null_length.clone()],
            vec![strings, null_length.clone(), pad_scalar("x")],
        ] {
            assert_eq!(result_values(spark_rpad(&args).unwrap()), vec![None, None]);
            assert_eq!(result_values(spark_lpad(&args).unwrap()), vec![None, None]);
            assert_eq!(
                result_values(spark_read_side_padding(&args).unwrap()),
                vec![None, None]
            );
        }
        let args = vec![utf8_scalar(Some("abc")), null_length, pad_scalar("x")];
        assert_eq!(
            scalar_result(spark_lpad(&args).unwrap()),
            ScalarValue::Utf8(None)
        );
    }

    // Expanding a 1 MiB scalar to 4,096 rows would need 4 GiB of input, past the 32-bit
    // offsets of a Utf8 array, for 4 KiB of output.
    #[test]
    fn wide_scalar_string_is_not_expanded() {
        let wide = "x".repeat(1 << 20);
        let rows = 4096;
        let lengths = len_array(&vec![Some(1); rows]);
        let args = vec![utf8_scalar(Some(&wide)), lengths.clone()];
        assert!(spark_read_side_padding(&args)
            .unwrap_err()
            .to_string()
            .contains("output size"));
        for pad in [spark_lpad, spark_rpad] {
            let args = vec![utf8_scalar(Some(&wide)), lengths.clone(), pad_scalar("0")];
            let result = pad(&args).unwrap().to_array(rows).unwrap();
            let result = result.as_string::<i32>();
            assert_eq!(result.len(), rows);
            assert!(result.iter().all(|v| v == Some("x")));
        }
    }

    #[test]
    fn non_ascii_scalar_string_with_array_length() {
        let args = vec![
            utf8_scalar(Some("é")),
            len_array(&[Some(3), Some(1), Some(0), None]),
            pad_scalar("中"),
        ];
        assert_eq!(
            result_values(spark_lpad(&args).unwrap()),
            vec![
                Some("中中é".to_string()),
                Some("é".to_string()),
                Some("".to_string()),
                None
            ]
        );
    }

    // A dictionary scalar is rejected rather than routed to the dictionary arm.
    #[test]
    fn dictionary_scalar_string_is_unsupported() {
        let string = ScalarValue::Dictionary(
            Box::new(DataType::Int32),
            Box::new(ScalarValue::Utf8(Some("ab".to_string()))),
        );
        let args = vec![
            ColumnarValue::Scalar(string),
            len_array(&[Some(4)]),
            pad_scalar("x"),
        ];
        assert!(spark_rpad(&args).is_err());
    }
}
