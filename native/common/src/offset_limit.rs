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

//! Keeping batches within the reach of Arrow's 32-bit offsets.
//!
//! A `Utf8`, `Binary`, `List` or `Map` array indexes its values with `i32` offsets, so one array
//! holds at most `i32::MAX` value bytes or child elements. An operator that copies or combines rows
//! can pass that even when each input fits. These helpers measure how much of that reach an array
//! uses and cut batches so their output stays within it. Each takes the limit as an argument so
//! tests can use a few kilobytes in place of [`OFFSET_LIMIT`].

use arrow::array::{Array, AsArray, RecordBatch};
use arrow::compute::concat_batches;
use arrow::datatypes::{DataType, SchemaRef};
use arrow::error::ArrowError;

/// The most value bytes or child elements one array with 32-bit offsets can address.
pub const OFFSET_LIMIT: usize = i32::MAX as usize;

/// How large a batch an operator may emit: at most `max_rows` rows, and no column spanning more
/// than `offset_limit` (see [`max_offset_span`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BatchLimits {
    pub max_rows: usize,
    pub offset_limit: usize,
}

impl BatchLimits {
    /// At most `max_rows` rows, within the reach of 32-bit offsets.
    pub fn new(max_rows: usize) -> Self {
        Self {
            max_rows,
            offset_limit: OFFSET_LIMIT,
        }
    }
}

/// The largest visible span addressed by 32-bit offsets, in bytes for `Utf8` and `Binary` and in
/// child elements for `List` and `Map`, over every level of `array`. Fixed-width buffers do not
/// constrain these offsets; a sliced list still needs its selected child count even when that
/// child has no buffers, as with List<Null>.
///
/// This is what `slice` and `take` copy per row, so it does not count dictionary values, which
/// both leave shared. Concatenation is different, see [`concat_batches_within`].
pub fn max_offset_span(array: &dyn Array) -> usize {
    offset_span(array, false)
}

/// The largest [`max_offset_span`] over the columns of `batch`.
pub fn batch_offset_span(batch: &RecordBatch) -> usize {
    batch
        .columns()
        .iter()
        .map(|column| max_offset_span(column.as_ref()))
        .max()
        .unwrap_or(0)
}

fn offset_span(array: &dyn Array, dictionary_values: bool) -> usize {
    match array.data_type() {
        DataType::Utf8 => {
            let offsets = array.as_string::<i32>().value_offsets();
            (offsets[array.len()] - offsets[0]) as usize
        }
        DataType::Binary => {
            let offsets = array.as_binary::<i32>().value_offsets();
            (offsets[array.len()] - offsets[0]) as usize
        }
        DataType::List(_) => {
            let list = array.as_list::<i32>();
            let offsets = list.value_offsets();
            let start = offsets[0] as usize;
            let length = offsets[list.len()] as usize - start;
            length.max(offset_span(
                list.values().slice(start, length).as_ref(),
                dictionary_values,
            ))
        }
        DataType::Map(_, _) => {
            let map = array.as_map();
            let offsets = map.value_offsets();
            let start = offsets[0] as usize;
            let length = offsets[map.len()] as usize - start;
            length.max(offset_span(
                &map.entries().slice(start, length),
                dictionary_values,
            ))
        }
        DataType::Struct(_) => array
            .as_struct()
            .columns()
            .iter()
            .map(|column| offset_span(column.as_ref(), dictionary_values))
            .max()
            .unwrap_or(0),
        DataType::LargeList(_) => {
            let list = array.as_list::<i64>();
            let offsets = list.value_offsets();
            let start = offsets[0] as usize;
            let length = offsets[list.len()] as usize - start;
            offset_span(
                list.values().slice(start, length).as_ref(),
                dictionary_values,
            )
        }
        DataType::FixedSizeList(_, _) => offset_span(
            array.as_fixed_size_list().values().as_ref(),
            dictionary_values,
        ),
        DataType::Dictionary(_, _) if dictionary_values => {
            offset_span(array.as_any_dictionary().values().as_ref(), true)
        }
        _ => 0,
    }
}

/// Slices `batch`, without copying, into consecutive batches within `limits`. A row that spans
/// more than the offset limit on its own comes out as a batch of one row, since it already fits
/// in the array it came from.
pub fn split_batch(batch: &RecordBatch, limits: BatchLimits) -> Vec<RecordBatch> {
    let max_rows = limits.max_rows.max(1);
    let offset_limit = limits.offset_limit;
    let rows = batch.num_rows();
    if rows <= max_rows && batch_offset_span(batch) <= offset_limit {
        return vec![batch.clone()];
    }
    let fits =
        |start: usize, len: usize| batch_offset_span(&batch.slice(start, len)) <= offset_limit;
    let mut out = Vec::new();
    let mut start = 0;
    while start < rows {
        let mut len = max_rows.min(rows - start);
        if !fits(start, len) {
            // A prefix's span only grows with its length, so search for the longest one that fits.
            let (mut lo, mut hi) = (1, len - 1);
            len = 1;
            while lo <= hi {
                let mid = lo + (hi - lo) / 2;
                if fits(start, mid) {
                    len = mid;
                    lo = mid + 1;
                } else {
                    hi = mid - 1;
                }
            }
        }
        out.push(batch.slice(start, len));
        start += len;
    }
    out
}

/// Concatenates consecutive `batches` into batches within `limits`, keeping their order. A batch
/// that is too large on its own is split with [`split_batch`] rather than concatenated, and empty
/// batches are dropped.
///
/// The limit is checked before concatenating, because `concat` reserves its whole output before
/// it finds that the offsets overflow. Concatenation copies dictionary values unless it can merge
/// them, so here they count toward the limit.
pub fn concat_batches_within(
    schema: &SchemaRef,
    batches: &[RecordBatch],
    limits: BatchLimits,
) -> Result<Vec<RecordBatch>, ArrowError> {
    let BatchLimits {
        max_rows,
        offset_limit,
    } = limits;
    let mut out = Vec::new();
    let mut group: Vec<RecordBatch> = Vec::new();
    let mut group_rows = 0;
    let mut group_spans = vec![0usize; schema.fields().len()];
    let flush = |group: &mut Vec<RecordBatch>, out: &mut Vec<RecordBatch>| {
        match group.len() {
            0 => {}
            1 => out.push(group.pop().unwrap()),
            _ => {
                out.push(concat_batches(schema, group.iter())?);
                group.clear();
            }
        }
        Ok::<(), ArrowError>(())
    };
    for batch in batches.iter().filter(|batch| batch.num_rows() > 0) {
        for piece in split_batch(batch, limits) {
            let spans: Vec<usize> = piece
                .columns()
                .iter()
                .map(|column| offset_span(column.as_ref(), true))
                .collect();
            let fits = group_rows + piece.num_rows() <= max_rows
                && group_spans
                    .iter()
                    .zip(&spans)
                    .all(|(total, span)| total.saturating_add(*span) <= offset_limit);
            if !fits {
                flush(&mut group, &mut out)?;
                group_rows = 0;
                group_spans.fill(0);
            }
            group_rows += piece.num_rows();
            group_spans
                .iter_mut()
                .zip(&spans)
                .for_each(|(total, span)| *total = total.saturating_add(*span));
            group.push(piece);
        }
    }
    flush(&mut group, &mut out)?;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{ArrayRef, DictionaryArray, Int32Array, ListArray, StringArray};
    use arrow::datatypes::{Field, Int32Type, Schema};
    use std::sync::Arc;

    fn limits(max_rows: usize, offset_limit: usize) -> BatchLimits {
        BatchLimits {
            max_rows,
            offset_limit,
        }
    }

    fn strings(values: &[&str]) -> RecordBatch {
        let ids = Int32Array::from_iter_values(0..values.len() as i32);
        RecordBatch::try_from_iter(vec![
            ("id", Arc::new(ids) as ArrayRef),
            (
                "s",
                Arc::new(StringArray::from(values.to_vec())) as ArrayRef,
            ),
        ])
        .unwrap()
    }

    fn ids(batches: &[RecordBatch]) -> Vec<Vec<i32>> {
        batches
            .iter()
            .map(|batch| {
                batch
                    .column(0)
                    .as_primitive::<Int32Type>()
                    .values()
                    .to_vec()
            })
            .collect()
    }

    #[test]
    fn span_counts_bytes_of_the_visible_rows_only() {
        let batch = strings(&["aa", "bbbb", "c"]);
        assert_eq!(batch_offset_span(&batch), 7);
        assert_eq!(batch_offset_span(&batch.slice(1, 2)), 5);
    }

    #[test]
    fn span_takes_the_widest_level_of_a_list() {
        let values = StringArray::from(vec!["abc", "d", "efgh"]);
        let field = Arc::new(Field::new("item", DataType::Utf8, true));
        let list = ListArray::new(
            field,
            arrow::buffer::OffsetBuffer::new(vec![0, 1, 3].into()),
            Arc::new(values),
            None,
        );
        assert_eq!(max_offset_span(&list), 8);
        assert_eq!(max_offset_span(&list.slice(1, 1)), 5);
    }

    #[test]
    fn dictionary_values_count_only_for_concatenation() {
        let dictionary: DictionaryArray<Int32Type> =
            vec!["xxxxxxxxxx", "y", "xxxxxxxxxx"].into_iter().collect();
        assert_eq!(max_offset_span(&dictionary), 0);
        assert_eq!(offset_span(&dictionary, true), 11);
    }

    #[test]
    fn split_returns_a_fitting_batch_unchanged() {
        let batch = strings(&["a", "b", "c"]);
        assert_eq!(
            ids(&split_batch(&batch, limits(8, 100))),
            vec![vec![0, 1, 2]]
        );
    }

    #[test]
    fn split_cuts_by_rows_and_by_bytes() {
        let batch = strings(&["aaaa", "bbbb", "cccc", "d", "e", "f", "g"]);
        assert_eq!(
            ids(&split_batch(&batch, limits(3, 8))),
            vec![vec![0, 1], vec![2, 3, 4], vec![5, 6]]
        );
    }

    #[test]
    fn split_puts_a_row_wider_than_the_limit_on_its_own() {
        let batch = strings(&["a", "bbbbbbbbbb", "c"]);
        assert_eq!(
            ids(&split_batch(&batch, limits(8, 4))),
            vec![vec![0], vec![1], vec![2]]
        );
    }

    #[test]
    fn concat_groups_consecutive_batches_within_both_limits() {
        let schema = strings(&[]).schema();
        let batches = [
            strings(&["aaa", "bbb"]),
            strings(&["c"]),
            strings(&[]),
            strings(&["dddd", "e"]),
            strings(&["f"]),
        ];
        let out = concat_batches_within(&schema, &batches, limits(4, 8)).unwrap();
        assert_eq!(ids(&out), vec![vec![0, 1, 0], vec![0, 1, 0]]);
        let values: Vec<_> = out
            .iter()
            .flat_map(|b| b.column(1).as_string::<i32>().iter().collect::<Vec<_>>())
            .collect();
        assert_eq!(
            values,
            ["aaa", "bbb", "c", "dddd", "e", "f"].map(Some).to_vec()
        );
    }

    #[test]
    fn concat_splits_a_batch_that_is_too_large_alone() {
        let schema = strings(&[]).schema();
        let batches = [strings(&["a"]), strings(&["bbbb", "cccc", "d"])];
        let out = concat_batches_within(&schema, &batches, limits(8, 5)).unwrap();
        // The second batch splits after "bbbb", which still fits beside "a".
        assert_eq!(ids(&out), vec![vec![0, 0], vec![1, 2]]);
    }

    #[test]
    fn concat_counts_dictionary_values() {
        let field = Field::new(
            "d",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        );
        let schema = Arc::new(Schema::new(vec![field]));
        let batch = |value: &str| {
            let dictionary: DictionaryArray<Int32Type> = vec![value].into_iter().collect();
            RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(dictionary)]).unwrap()
        };
        let out =
            concat_batches_within(&schema, &[batch("aaaa"), batch("bbbb")], limits(8, 6)).unwrap();
        assert_eq!(out.len(), 2);
        let out =
            concat_batches_within(&schema, &[batch("aa"), batch("bb")], limits(8, 6)).unwrap();
        assert_eq!(out.len(), 1);
    }

    #[test]
    fn concat_of_nothing_is_empty() {
        let schema = strings(&[]).schema();
        assert!(
            concat_batches_within(&schema, &[strings(&[])], limits(8, 8))
                .unwrap()
                .is_empty()
        );
    }
}
