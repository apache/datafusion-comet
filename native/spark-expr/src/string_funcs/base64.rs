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

use std::fmt::{self, Write};
use std::sync::Arc;

use arrow::array::{
    Array, AsArray, GenericBinaryArray, GenericStringBuilder, OffsetSizeTrait, StringArray,
};
use arrow::datatypes::DataType;
use base64::prelude::BASE64_STANDARD;
use base64::{encoded_len as base64_encoded_len, Engine};
use datafusion::common::{exec_err, DataFusionError, ScalarValue};
use datafusion::physical_plan::ColumnarValue;

use crate::utils::{capped_string_capacity, INITIAL_STRING_CAPACITY};

/// Spark `base64(bin)`: encodes a binary value as a padded base64 string.
///
/// The second argument is a boolean `chunk` flag mirroring Spark's
/// `spark.sql.chunkBase64String.enabled`. When `chunk` is true (Spark's default), the output
/// matches `java.util.Base64.getMimeEncoder()`: lines of at most
/// 76 characters joined by a CRLF (`\r\n`), with no trailing separator. When false, the output is a
/// single unwrapped line, matching `java.util.Base64.getMimeEncoder(-1, [])`.
pub fn spark_base64(args: &[ColumnarValue]) -> Result<ColumnarValue, DataFusionError> {
    if args.len() != 2 {
        return exec_err!("base64 expects exactly two arguments, got {}", args.len());
    }
    let chunk = match &args[1] {
        ColumnarValue::Scalar(ScalarValue::Boolean(Some(chunk))) => *chunk,
        other => return exec_err!("base64 expects a boolean chunk flag, got {other:?}"),
    };
    match &args[0] {
        ColumnarValue::Array(array) => match array.data_type() {
            DataType::Binary => Ok(ColumnarValue::Array(Arc::new(encode_array(
                array.as_binary::<i32>(),
                chunk,
                INITIAL_STRING_CAPACITY,
                i32::MAX_OFFSET,
            )?))),
            DataType::LargeBinary => Ok(ColumnarValue::Array(Arc::new(encode_array(
                array.as_binary::<i64>(),
                chunk,
                INITIAL_STRING_CAPACITY,
                i32::MAX_OFFSET,
            )?))),
            other => exec_err!("base64 expects a binary argument, got {other}"),
        },
        ColumnarValue::Scalar(ScalarValue::Binary(value))
        | ColumnarValue::Scalar(ScalarValue::LargeBinary(value)) => {
            let encoded = value
                .as_ref()
                .map(|bytes| encode(bytes, chunk))
                .transpose()?;
            Ok(ColumnarValue::Scalar(ScalarValue::Utf8(encoded)))
        }
        ColumnarValue::Scalar(other) => {
            exec_err!("base64 expects a binary argument, got {other}")
        }
    }
}

const LINE_LEN: usize = 76;

/// Panic message for the `fmt::Write` sinks used here; neither can actually fail.
const INFALLIBLE_SINK: &str = "writing base64 to an in-memory buffer cannot fail";

/// Length after CRLF wrapping if `encoded_len` bytes are chunked at `LINE_LEN` chars per line.
fn chunked_len(encoded_len: usize) -> Option<usize> {
    if encoded_len == 0 {
        Some(0)
    } else {
        encoded_len.checked_add(((encoded_len - 1) / LINE_LEN).checked_mul(2)?)
    }
}

fn encoded_len(n: usize, chunk: bool) -> Option<usize> {
    let len = base64_encoded_len(n, true)?;
    if chunk {
        chunked_len(len)
    } else {
        Some(len)
    }
}

// 57 input bytes make a complete MIME line without padding.
const MIME_BLOCK_BYTES: usize = LINE_LEN / 4 * 3 * 128;

fn encode_into<W: Write>(
    bytes: &[u8],
    chunk: bool,
    scratch: &mut String,
    out: &mut W,
) -> fmt::Result {
    for (block_index, block) in bytes.chunks(MIME_BLOCK_BYTES).enumerate() {
        scratch.clear();
        BASE64_STANDARD.encode_string(block, scratch);
        if chunk && block_index != 0 {
            out.write_str("\r\n")?;
        }
        if !chunk || scratch.len() <= LINE_LEN {
            out.write_str(scratch)?;
            continue;
        }
        for offset in (0..scratch.len()).step_by(LINE_LEN) {
            if offset != 0 {
                out.write_str("\r\n")?;
            }
            out.write_str(&scratch[offset..(offset + LINE_LEN).min(scratch.len())])?;
        }
    }
    Ok(())
}

/// Computes an O(1) upper bound for the encoded output.
///
/// Each row pads independently, so the encoded total is `sum ceil(len_i / 3) * 4`, which cannot be
/// derived from the input's total byte count alone: N rows of one byte each encode to `4N`, not to
/// `base64_encoded_len(N)`. Since `sum ceil(x_i) <= ceil(sum x_i) + (N - 1)`, adding `4 * (N - 1)`
/// to the whole-input encoding turns the estimate into a true upper bound while staying O(1) — no
/// pass over the offsets. Bytes hidden by null slots can make the bound looser.
fn encoded_upper_bound<O: OffsetSizeTrait>(
    array: &GenericBinaryArray<O>,
    chunk: bool,
) -> Option<usize> {
    if array.null_count() == array.len() {
        return Some(0);
    }

    let offsets = array.value_offsets();
    let visible_bytes = (offsets[array.len()] - offsets[0]).as_usize();
    if visible_bytes == 0 {
        return Some(0);
    }
    base64_encoded_len(visible_bytes, true)
        .and_then(|len| len.checked_add(array.len().saturating_sub(1).checked_mul(4)?))
        .and_then(|len| if chunk { chunked_len(len) } else { Some(len) })
}

fn encode_array<O: OffsetSizeTrait>(
    array: &GenericBinaryArray<O>,
    chunk: bool,
    cap: usize,
    offset_limit: usize,
) -> Result<StringArray, DataFusionError> {
    let bound = encoded_upper_bound(array, chunk);
    let needs_offset_checks = bound.is_none_or(|len| len > offset_limit);
    let capacity = capped_string_capacity(bound, cap.min(offset_limit));
    let mut builder = GenericStringBuilder::<i32>::with_capacity(array.len(), capacity);
    // Reused across rows, so a batch pays no per-row allocation.
    let mut scratch = String::new();
    for i in 0..array.len() {
        if array.is_null(i) {
            builder.append_null();
            continue;
        }
        let bytes = array.value(i);
        if needs_offset_checks {
            let remaining = offset_limit - builder.values_slice().len();
            if encoded_len(bytes.len(), chunk).is_none_or(|len| len > remaining) {
                return exec_err!(
                    "base64 batch output exceeds {offset_limit} bytes. Reduce spark.comet.batchSize"
                );
            }
        }
        encode_into(bytes, chunk, &mut scratch, &mut builder).expect(INFALLIBLE_SINK);
        // Finalizes the value written through `fmt::Write` above.
        builder.append_value("");
    }
    Ok(builder.finish())
}

fn encode(bytes: &[u8], chunk: bool) -> Result<String, DataFusionError> {
    let Some(len) = encoded_len(bytes.len(), chunk).filter(|&len| len <= i32::MAX_OFFSET) else {
        return exec_err!("base64 value cannot fit in a Utf8 field");
    };
    let mut scratch = String::new();
    let mut out = String::with_capacity(len.min(INITIAL_STRING_CAPACITY));
    encode_into(bytes, chunk, &mut scratch, &mut out).expect(INFALLIBLE_SINK);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{BinaryArray, LargeBinaryArray};
    use arrow::buffer::{Buffer, NullBuffer, OffsetBuffer, ScalarBuffer};

    fn encode(bytes: &[u8], chunk: bool) -> String {
        super::encode(bytes, chunk).unwrap()
    }

    #[test]
    fn unchunked_is_a_single_line() {
        assert_eq!(encode(b"abc", false), "YWJj");
        assert_eq!(
            encode(&[b'a'; 58], false),
            BASE64_STANDARD.encode([b'a'; 58])
        );
        assert_eq!(encode(b"", false), "");
    }

    #[test]
    fn chunked_matches_java_mime_encoder() {
        // Empty and short inputs are returned without a separator.
        assert_eq!(encode(b"", true), "");
        assert_eq!(encode(b"abc", true), "YWJj");
        // 57 input bytes encode to exactly 76 characters: the line limit, so no separator.
        let exactly_76 = encode(&[b'a'; 57], true);
        assert_eq!(exactly_76.len(), 76);
        assert!(!exactly_76.contains("\r\n"));
        // 58 input bytes encode to 80 characters, wrapping once after 76.
        let wrapped_once = encode(&[b'b'; 58], true);
        assert_eq!(wrapped_once.matches("\r\n").count(), 1);
        assert_eq!(wrapped_once.split("\r\n").next().unwrap().len(), 76);
        // 120 input bytes encode to 160 characters, wrapping twice (76 + 76 + 8).
        let wrapped_twice = encode(&[b'c'; 120], true);
        assert_eq!(wrapped_twice.matches("\r\n").count(), 2);
        let lines: Vec<&str> = wrapped_twice.split("\r\n").collect();
        assert_eq!(
            lines.iter().map(|l| l.len()).collect::<Vec<_>>(),
            vec![76, 76, 8]
        );
    }

    #[test]
    fn chunked_matches_encode_then_split_at_every_length() {
        // The window encoding must be byte-for-byte what encoding the whole input and splitting
        // every LINE_LEN chars produces. Sweep every length across three window boundaries so a
        // padding or off-by-one error in the window size cannot hide.
        for n in 0..=(57 * 3 + 4) {
            let input = vec![b'z'; n];
            let unwrapped = BASE64_STANDARD.encode(&input);
            let expected = unwrapped
                .as_bytes()
                .chunks(LINE_LEN)
                .map(|line| std::str::from_utf8(line).unwrap())
                .collect::<Vec<_>>()
                .join("\r\n");
            assert_eq!(encode(&input, true), expected, "length {n}");
            // Every line is full except the last, and no line exceeds the limit.
            let actual = encode(&input, true);
            let lines: Vec<&str> = actual.split("\r\n").collect();
            for (i, line) in lines.iter().enumerate() {
                if i + 1 < lines.len() {
                    assert_eq!(line.len(), LINE_LEN, "length {n}, line {i}");
                } else {
                    assert!(line.len() <= LINE_LEN, "length {n}, last line");
                }
            }
        }
    }

    #[test]
    fn estimate_is_an_upper_bound() {
        // Regression test for the capacity estimate: rows pad independently, so an estimate
        // derived from the summed input bytes alone under-reserves by ~3x for many tiny rows.
        let shapes: Vec<Vec<usize>> = vec![
            vec![1; 64],                // worst case: every row pads to 4 chars
            vec![2; 64],                //
            vec![3; 64],                // no padding at all
            vec![0; 16],                // all empty
            vec![57; 8],                // exactly one line each
            vec![58; 8],                // wraps once each
            vec![200, 1, 0, 57, 58, 3], // mixed
            vec![4096; 4],              // few large rows
        ];
        for shape in shapes {
            let values: Vec<Option<Vec<u8>>> = shape.iter().map(|&n| Some(vec![b'q'; n])).collect();
            let input = BinaryArray::from_iter(values);
            for chunk in [false, true] {
                let actual: usize = (0..input.len())
                    .map(|i| encode(input.value(i), chunk).len())
                    .sum();
                let estimated = encoded_upper_bound(&input, chunk).unwrap();
                assert!(
                    estimated >= actual,
                    "shape {shape:?}, chunk={chunk}: estimate {estimated} < actual {actual}"
                );
            }
        }
    }

    #[test]
    fn encode_array_many_tiny_rows() {
        // The shape that the old capacity estimate under-reserved for. Verifies output
        // correctness independently of the reservation.
        let values: Vec<Option<&[u8]>> = (0..100).map(|_| Some(&b"a"[..])).collect();
        let input = BinaryArray::from(values);
        for chunk in [false, true] {
            let out =
                encode_array(&input, chunk, INITIAL_STRING_CAPACITY, i32::MAX_OFFSET).unwrap();
            assert_eq!(out.len(), 100);
            for i in 0..out.len() {
                assert_eq!(out.value(i), "YQ==");
            }
        }
    }

    #[test]
    fn encode_array_binary_chunked() {
        // Nulls, empty values, values that wrap, and one on the boundary.
        let a57 = [b'a'; 57];
        let b58 = [b'b'; 58];
        let c120 = [b'c'; 120];
        let input = BinaryArray::from(vec![
            Some(&b""[..]),
            None,
            Some(&a57[..]), // exactly 76 encoded chars: no wrap
            Some(&b58[..]), // wraps once
            None,
            Some(&c120[..]), // wraps twice
        ]);
        let out = encode_array(&input, true, INITIAL_STRING_CAPACITY, i32::MAX_OFFSET).unwrap();
        assert_eq!(out.len(), 6);
        assert_eq!(out.value(0), "");
        assert!(out.is_null(1));
        assert_eq!(out.value(2), encode(&a57, true));
        assert_eq!(out.value(3), encode(&b58, true));
        assert!(out.is_null(4));
        assert_eq!(out.value(5), encode(&c120, true));
    }

    #[test]
    fn encode_array_large_binary_unchunked() {
        // Exercises the LargeBinaryArray (i64 offsets) instantiation of the generic.
        let input = LargeBinaryArray::from(vec![None, Some(&b"abc"[..]), Some(&b"hi!"[..])]);
        let out = encode_array(&input, false, INITIAL_STRING_CAPACITY, i32::MAX_OFFSET).unwrap();
        assert_eq!(out.len(), 3);
        assert!(out.is_null(0));
        assert_eq!(out.value(1), "YWJj");
        assert_eq!(out.value(2), BASE64_STANDARD.encode(b"hi!"));
    }

    #[test]
    fn scalar_binary_and_large_binary_preserve_mime_wrapping_and_nulls() {
        let bytes = vec![b'a'; 58];
        for chunk in [false, true] {
            let flag = ColumnarValue::Scalar(ScalarValue::Boolean(Some(chunk)));
            for value in [
                ScalarValue::Binary(Some(bytes.clone())),
                ScalarValue::LargeBinary(Some(bytes.clone())),
                ScalarValue::Binary(None),
                ScalarValue::LargeBinary(None),
            ] {
                let expected = (!value.is_null()).then(|| encode(&bytes, chunk));
                let args = [ColumnarValue::Scalar(value), flag.clone()];
                assert!(matches!(
                    spark_base64(&args).unwrap(),
                    ColumnarValue::Scalar(ScalarValue::Utf8(actual)) if actual == expected
                ));
            }
        }
    }

    #[test]
    fn overflowing_estimate_uses_the_initial_cap() {
        assert_eq!(capped_string_capacity(encoded_len(usize::MAX, true), 8), 8);
        assert_eq!(chunked_len(usize::MAX), None);
    }

    #[test]
    fn block_boundaries_preserve_wrapping_and_padding() {
        let bytes = vec![b'a'; 2 * MIME_BLOCK_BYTES + 1];
        let unwrapped = BASE64_STANDARD.encode(&bytes);
        let wrapped = (0..unwrapped.len())
            .step_by(LINE_LEN)
            .map(|offset| &unwrapped[offset..(offset + LINE_LEN).min(unwrapped.len())])
            .collect::<Vec<_>>()
            .join("\r\n");
        assert_eq!(encode(&bytes, false), unwrapped);
        assert_eq!(encode(&bytes, true), wrapped);
    }

    fn assert_visible_output_size<O: OffsetSizeTrait>() {
        let offsets = OffsetBuffer::new(ScalarBuffer::from(vec![
            O::usize_as(0),
            O::usize_as(99),
            O::usize_as(102),
            O::usize_as(201),
        ]));
        let input = GenericBinaryArray::<O>::new(
            offsets,
            Buffer::from(vec![b'a'; 201]),
            Some(NullBuffer::from(vec![false, true, false])),
        );
        for chunk in [false, true] {
            let out = encode_array(&input, chunk, 4, i32::MAX_OFFSET).unwrap();
            assert_eq!(out, StringArray::from(vec![None, Some("YWFh"), None]));
            let slice = input.slice(1, 1);
            assert_eq!(
                encode_array(&slice, chunk, 4, i32::MAX_OFFSET).unwrap(),
                StringArray::from(vec!["YWFh"])
            );
            for null_slice in [input.slice(0, 1), input.slice(0, 0)] {
                let out = encode_array(&null_slice, chunk, 0, i32::MAX_OFFSET).unwrap();
                assert_eq!(out.len(), null_slice.len());
                assert_eq!(out.null_count(), null_slice.len());
                assert!(out.value_data().is_empty());
            }
        }
    }

    #[test]
    fn null_spans_and_slices_do_not_count_hidden_bytes() {
        assert_visible_output_size::<i32>();
        assert_visible_output_size::<i64>();
    }

    #[test]
    fn array_grows_past_the_initial_cap() {
        let input = BinaryArray::from(vec![[b'a'; 58].as_slice(); 2]);
        let out = encode_array(&input, true, 8, i32::MAX_OFFSET).unwrap();
        assert_eq!(out, StringArray::from(vec![encode(&[b'a'; 58], true); 2]));
        let bytes = out.value_data().len();
        assert!((bytes..=2 * bytes).contains(&out.values().capacity()));
    }

    #[test]
    fn array_checks_the_remaining_offset_budget_including_mime_wrapping() {
        fn check<O: OffsetSizeTrait>() {
            let value = [b'x'; 58];
            let input = GenericBinaryArray::<O>::from_iter([
                Some(value.as_slice()),
                None,
                Some(value.as_slice()),
            ]);
            for (chunk, row_bytes) in [(false, 80), (true, 82)] {
                let limit = 2 * row_bytes;
                let output = encode_array(&input, chunk, 4, limit).unwrap();
                assert_eq!(output.values().len(), limit);
                assert!(output.is_null(1));
                let error = encode_array(&input, chunk, 4, limit - 1).unwrap_err();
                assert!(error.to_string().contains("base64 batch output exceeds"));
            }
        }
        check::<i32>();
        check::<i64>();
    }
}
