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

use crate::utils::{capped_string_capacity, INITIAL_STRING_CAPACITY};
use arrow::array::builder::GenericStringBuilder;
use arrow::array::cast::as_dictionary_array;
use arrow::array::types::Int32Type;
use arrow::array::{make_array, new_null_array, Array, AsArray, DictionaryArray};
use arrow::array::{ArrayRef, OffsetSizeTrait};
use arrow::buffer::NullBuffer;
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
        Padder::new(pad_string, string_array.is_ascii(), truncate, is_left_pad),
        string_array.len() - string_array.null_count(),
        string_array.nulls(),
        Some(
            (string_array.value_offsets()[string_array.len()] - string_array.value_offsets()[0])
                .as_usize(),
        ),
        pad_type,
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
        Padder::new(
            pad_string,
            value.is_none_or(str::is_ascii),
            truncate,
            is_left_pad,
        ),
        value.map_or(0, |_| num_rows.unwrap_or(1)),
        None,
        value.map_or(0, str::len).checked_mul(num_rows.unwrap_or(1)),
        pad_type.clone(),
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
    padder: Padder<'_>,
    live_rows: usize,
    string_nulls: Option<&NullBuffer>,
    input_bytes: Option<usize>,
    pad_type: ColumnarValue,
) -> Result<ArrayRef, DataFusionError> {
    match pad_type {
        ColumnarValue::Array(array_int) => {
            let lengths = array_int.as_primitive::<Int32Type>();
            let mut total_length = 0usize;
            let mut max_length = 0usize;
            let mut add_length = |length: i32| {
                let length = length.max(0) as usize;
                total_length = total_length.saturating_add(length);
                max_length = max_length.max(length);
            };
            let lengths_have_nulls = lengths.null_count() != 0;
            if live_rows != 0 {
                if let Some(nulls) = string_nulls.filter(|nulls| nulls.null_count() != 0) {
                    let values = lengths.values();
                    for i in nulls.valid_indices() {
                        let Some(&length) = values.get(i) else {
                            break;
                        };
                        if !lengths_have_nulls || lengths.is_valid(i) {
                            add_length(length);
                        }
                    }
                } else if lengths_have_nulls {
                    lengths
                        .iter()
                        .take(strings.len())
                        .flatten()
                        .for_each(add_length);
                } else {
                    lengths.values()[..lengths.len().min(strings.len())]
                        .iter()
                        .copied()
                        .for_each(add_length);
                }
            }
            let mut bound = padder.capacity(input_bytes, Some(total_length));
            // The input byte span can include bytes from rows that produce null or empty values.
            if bound.is_none_or(|bytes| bytes > INITIAL_STRING_CAPACITY)
                && (live_rows < strings.len() || lengths_have_nulls || !padder.truncate)
            {
                total_length = 0;
                max_length = 0;
                let mut live_bytes = 0usize;
                for (string, length) in strings.clone().zip(lengths) {
                    if let (Some(string), Some(length)) = (string, length.filter(|&n| n >= 0)) {
                        let length = length as usize;
                        total_length = total_length.saturating_add(length);
                        max_length = max_length.max(length);
                        live_bytes = live_bytes.saturating_add(string.len());
                    }
                }
                bound = padder.capacity(Some(live_bytes), Some(total_length));
            }
            let max_length = if live_rows == 0 { 0 } else { max_length };
            padder.finish::<T>(strings.zip(lengths), bound, max_length)
        }
        ColumnarValue::Scalar(length) => {
            let length = i32::try_from(length)?.max(0);
            let bound = padder.capacity(input_bytes, live_rows.checked_mul(length as usize));
            let max_length = if live_rows == 0 { 0 } else { length as usize };
            let rows = strings.map(|string| (string, Some(length)));
            padder.finish::<T>(rows, bound, max_length)
        }
    }
}

const PADDING_CHUNK_BYTES: usize = 32 * 1024;

struct PadPattern<'a> {
    /// One repetition of the pattern.
    pattern: &'a str,
    /// Byte offset of the first `i` characters of one repetition, for every `i` in
    /// `0..=pattern.chars().count()`.
    char_offsets: Vec<usize>,
    chunk_chars: usize,
    /// A bounded sequence of complete repetitions, reused by every row.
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
            chunk_chars: 0,
            buffer: String::new(),
        }
    }

    fn prepare(&mut self, max_chars: usize) {
        let pattern_chars = self.char_offsets.len() - 1;
        if pattern_chars == 0 {
            return;
        }
        let repeats = max_chars
            .div_ceil(pattern_chars)
            .min(PADDING_CHUNK_BYTES / self.pattern.len());
        if repeats > 1 {
            self.buffer = self.pattern.repeat(repeats);
        }
        self.chunk_chars = repeats.max(1) * pattern_chars;
    }

    fn chunk(&self) -> &str {
        if self.buffer.is_empty() {
            self.pattern
        } else {
            &self.buffer
        }
    }

    #[inline]
    fn prefix(&self, chars: usize) -> Option<&str> {
        let pattern_chars = self.char_offsets.len() - 1;
        if pattern_chars == 0 {
            return Some("");
        }
        if chars > self.chunk_chars {
            return None;
        }
        let bytes = if self.pattern.len() == pattern_chars {
            chars
        } else {
            (chars / pattern_chars) * self.pattern.len() + self.char_offsets[chars % pattern_chars]
        };
        Some(&self.chunk()[..bytes])
    }

    fn byte_len(&self, chars: usize) -> Option<usize> {
        let pattern_chars = self.char_offsets.len() - 1;
        if self.pattern.len() == pattern_chars {
            return Some(if pattern_chars == 0 { 0 } else { chars });
        }
        (chars / pattern_chars)
            .checked_mul(self.pattern.len())?
            .checked_add(self.char_offsets[chars % pattern_chars])
    }

    fn write_chunks(&self, out: &mut impl Write, mut chars: usize) {
        // The caller uses this path only for a nonempty pattern and padding longer than a chunk.
        let chunk = self.chunk();
        while chars > self.chunk_chars {
            let _ = out.write_str(chunk);
            chars -= self.chunk_chars;
        }
        let _ = out.write_str(self.prefix(chars).unwrap());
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

impl<'a> Padder<'a> {
    fn new(pattern: &'a str, ascii: bool, truncate: bool, is_left_pad: bool) -> Self {
        Self {
            pad: PadPattern::new(pattern),
            ascii,
            truncate,
            is_left_pad,
        }
    }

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

    fn finish<'b, T: OffsetSizeTrait>(
        mut self,
        rows: impl ExactSizeIterator<Item = (Option<&'b str>, Option<i32>)>,
        bound: Option<usize>,
        max_length: usize,
    ) -> Result<ArrayRef, DataFusionError> {
        let mut builder = GenericStringBuilder::<T>::with_capacity(
            rows.len(),
            capped_string_capacity(bound, INITIAL_STRING_CAPACITY),
        );
        self.pad.prepare(max_length);
        if bound.is_some_and(|bytes| bytes <= T::MAX_OFFSET) {
            if self.ascii && self.truncate {
                self.append_rows::<T, false, true>(&mut builder, rows)?;
            } else {
                self.append_rows::<T, false, false>(&mut builder, rows)?;
            }
        } else {
            self.append_rows::<T, true, false>(&mut builder, rows)?;
        }
        Ok(Arc::new(builder.finish()))
    }

    fn append_rows<
        'b,
        T: OffsetSizeTrait,
        const CHECK_OFFSETS: bool,
        const ASCII_TRUNCATE: bool,
    >(
        &self,
        builder: &mut GenericStringBuilder<T>,
        rows: impl Iterator<Item = (Option<&'b str>, Option<i32>)>,
    ) -> Result<(), DataFusionError> {
        for (string, length) in rows {
            match (string, length) {
                (Some(string), Some(length)) if length >= 0 => {
                    self.append::<T, CHECK_OFFSETS, ASCII_TRUNCATE>(
                        builder,
                        string,
                        length as usize,
                    )?;
                }
                (Some(_), Some(_)) => builder.append_value(""),
                // Padding is null-intolerant in both the string and length.
                _ => builder.append_null(),
            }
        }
        Ok(())
    }

    #[inline]
    fn append<T: OffsetSizeTrait, const CHECK_OFFSETS: bool, const ASCII_TRUNCATE: bool>(
        &self,
        builder: &mut GenericStringBuilder<T>,
        string: &str,
        length: usize,
    ) -> Result<(), DataFusionError> {
        // Spark's UTF8String uses char count, not grapheme count
        // https://stackoverflow.com/a/46290728
        let ascii = ASCII_TRUNCATE || self.ascii;
        let char_len = if ascii {
            string.len()
        } else {
            string.chars().count()
        };
        if length <= char_len {
            let retained = if ASCII_TRUNCATE || self.truncate {
                let idx = if ascii {
                    length
                } else {
                    string
                        .char_indices()
                        .nth(length)
                        .map(|(i, _)| i)
                        .unwrap_or(string.len())
                };
                &string[..idx]
            } else {
                string
            };
            if CHECK_OFFSETS {
                check_padding_offset(
                    Some(retained.len()),
                    builder.values_slice().len(),
                    T::MAX_OFFSET,
                )?;
            }
            builder.append_value(retained);
            return Ok(());
        }

        let padding_chars = length - char_len;
        let padding = self.pad.prefix(padding_chars);
        if CHECK_OFFSETS {
            let padding_bytes = match padding {
                Some(padding) => Some(padding.len()),
                None => self.pad.byte_len(padding_chars),
            };
            let value_bytes = padding_bytes.and_then(|bytes| bytes.checked_add(string.len()));
            check_padding_offset(value_bytes, builder.values_slice().len(), T::MAX_OFFSET)?;
        }
        if let Some(padding) = padding {
            let (first, last) = if self.is_left_pad {
                (padding, string)
            } else {
                (string, padding)
            };
            let _ = builder.write_str(first);
            builder.append_value(last);
        } else if self.is_left_pad {
            self.pad.write_chunks(builder, padding_chars);
            builder.append_value(string);
        } else {
            let _ = builder.write_str(string);
            self.pad.write_chunks(builder, padding_chars);
            builder.append_value("");
        }
        Ok(())
    }
}

fn check_padding_offset(
    value_bytes: Option<usize>,
    written: usize,
    limit: usize,
) -> Result<(), DataFusionError> {
    let Some(value_bytes) = value_bytes.filter(|&bytes| bytes <= limit) else {
        return Err(DataFusionError::Execution(format!(
            "padded string value exceeds {limit} bytes. Reduce the padding length for that value"
        )));
    };
    if value_bytes > limit - written {
        return Err(DataFusionError::Execution(format!(
            "string padding batch output exceeds {limit} bytes. Reduce spark.comet.batchSize"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int32Array, StringArray};

    fn pad<T: OffsetSizeTrait>(
        input: &arrow::array::GenericStringArray<T>,
        truncate: bool,
        lengths: ColumnarValue,
        pattern: &str,
        is_left_pad: bool,
    ) -> Result<ArrayRef, DataFusionError> {
        let array: ArrayRef = Arc::new(input.clone());
        spark_read_side_padding_internal::<T>(&array, truncate, lengths, pattern, is_left_pad)?
            .into_array(input.len())
    }

    #[test]
    fn sparse_padding_retains_only_a_small_values_buffer() {
        fn check<T: OffsetSizeTrait>() {
            let mut rows = vec![None; 8192];
            rows[0] = Some("x");
            let input = arrow::array::GenericStringArray::<T>::from(rows);
            for lengths in [len_scalar(8192), len_array(&vec![Some(8192); 8192])] {
                for truncate in [true, false] {
                    for left in [true, false] {
                        let out = pad::<T>(&input, truncate, lengths.clone(), "🙂", left).unwrap();
                        let strings = out.as_string::<T>();
                        let expected = if left {
                            format!("{}x", "🙂".repeat(8191))
                        } else {
                            format!("x{}", "🙂".repeat(8191))
                        };
                        assert_eq!(strings.value(0), expected);
                        assert_eq!(strings.null_count(), 8191);
                        assert_eq!(strings.values().len(), 32765);
                        assert!(strings.values().capacity() <= 33 * 1024);
                    }
                }
            }
        }
        check::<i32>();
        check::<i64>();
    }

    #[test]
    fn padding_estimate_ignores_large_lengths_on_null_strings() {
        let input = StringArray::from(vec![Some("prefix"), Some("x"), None, Some("y")]);
        for large_length in [1 << 20, 1 << 21, 10_000_000] {
            for truncate in [true, false] {
                for lengths in [
                    vec![Some(1), Some(large_length)],
                    vec![Some(1), Some(large_length), None],
                ] {
                    let input = input.slice(1, lengths.len());
                    let output = pad(&input, truncate, len_array(&lengths), "🙂", false).unwrap();
                    let output = output.as_string::<i32>();
                    assert_eq!(output.value(0), "x");
                    assert_eq!(output.null_count(), lengths.len() - 1);
                    assert_eq!(output.values().len(), 1);
                    assert!(output.values().capacity() <= 64);
                }
            }
        }
    }

    #[test]
    fn padding_rejects_oversized_utf8_output_before_writing_chunks() {
        let input = StringArray::from(vec!["🙂"]);
        let length = 1 << 29;
        for lengths in [len_scalar(length), len_array(&[Some(length)])] {
            for left in [true, false] {
                let error = pad(&input, true, lengths.clone(), "🙂", left).unwrap_err();
                let message = error.to_string();
                assert!(message.contains("padded string value exceeds"));
                assert!(!message.contains("spark.comet.batchSize"));
            }
        }
    }

    #[test]
    fn padding_recommends_a_smaller_batch_when_individual_values_fit() {
        let input = StringArray::from(vec!["123456789", "abc"]);
        let lengths = len_array(&[Some(9), Some(1 << 29)]);
        let error = pad(&input, true, lengths, "🙂", false).unwrap_err();
        let message = error.to_string();
        assert!(message.contains("padding batch output exceeds"));
        assert!(message.contains("spark.comet.batchSize"));
    }

    #[test]
    fn padding_scratch_is_bounded_and_preserves_utf8_tail() {
        for pattern in ["a", "ab", "中ab", ""] {
            let mut pad = PadPattern::new(pattern);
            let chars = 70_001;
            pad.prepare(chars);
            let mut actual = String::new();
            if let Some(prefix) = pad.prefix(chars) {
                actual.push_str(prefix);
            } else {
                pad.write_chunks(&mut actual, chars);
            }
            let expected: String = pattern.chars().cycle().take(chars).collect();
            assert_eq!(actual, expected);
            assert!(pad.buffer.capacity() <= PADDING_CHUNK_BYTES);
        }
    }

    #[test]
    fn unused_padding_produces_no_padding_bytes() {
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
        let out = pad::<i32>(&slice, true, len_scalar(1), "long pattern", false).unwrap();
        assert_eq!(
            out.as_string::<i32>(),
            &StringArray::from(vec![Some("a"), None])
        );
        let out = pad::<i32>(
            &slice,
            true,
            len_array(&[Some(-1), Some(i32::MAX)]),
            "中",
            false,
        )
        .unwrap();
        assert_eq!(
            out.as_string::<i32>(),
            &StringArray::from(vec![Some(""), None])
        );
    }

    #[test]
    fn dictionary_padding_preserves_keys_and_pads_values() {
        let keys = Int32Array::from(vec![Some(0), None, Some(1), Some(0)]);
        let values = Arc::new(StringArray::from(vec!["a", "é"])) as ArrayRef;
        let dictionary = DictionaryArray::try_new(keys.clone(), values).unwrap();
        let args = [ColumnarValue::Array(Arc::new(dictionary)), len_scalar(3)];
        let result = spark_rpad(&args).unwrap().into_array(keys.len()).unwrap();
        let actual = as_dictionary_array::<Int32Type>(&result);
        assert_eq!(actual.keys(), &keys);
        assert_eq!(
            actual.values().as_string::<i32>(),
            &StringArray::from(vec!["a  ", "é  "])
        );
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
