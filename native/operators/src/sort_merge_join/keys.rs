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

//! Join keys in a form that compares in the order the inputs are sorted in.
//!
//! Integer, float, decimal and temporal keys are mapped to unsigned integers that compare in the
//! same order, and the columns of a key that take at most 128 bits together are packed into one
//! integer, the first column in its highest bits. A single string or binary key is compared in
//! place. Other keys use Arrow's row format, which encodes every column into one comparable byte
//! string: a costlier pass per batch, and a `memcmp` call per comparison.

use std::cmp::Ordering;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, OffsetSizeTrait};
use arrow::buffer::{Buffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow::compute::SortOptions;
use arrow::datatypes::{ArrowNativeType, DataType};
use arrow::row::{RowConverter, Rows, SortField};
use datafusion::common::{internal_err, Result};

/// The order-preserving unsigned form of a primitive value.
trait OrderedBits: ArrowNativeType {
    fn ordered_bits(self) -> u128;
}

macro_rules! signed_bits {
    ($($t:ty => $u:ty),*) => {$(
        impl OrderedBits for $t {
            fn ordered_bits(self) -> u128 {
                ((self as $u) ^ (1 as $u).rotate_right(1)) as u128
            }
        }
    )*};
}
signed_bits!(i8 => u8, i16 => u16, i32 => u32, i64 => u64, i128 => u128);

macro_rules! unsigned_bits {
    ($($t:ty),*) => {$(
        impl OrderedBits for $t {
            fn ordered_bits(self) -> u128 {
                self as u128
            }
        }
    )*};
}
unsigned_bits!(u8, u16, u32, u64);

// The total order Arrow sorts floats in: -NaN < -inf < ... < -0 < +0 < ... < +inf < +NaN.
impl OrderedBits for f32 {
    fn ordered_bits(self) -> u128 {
        let bits = self.to_bits() as i32;
        (bits ^ (((bits >> 31) as u32) >> 1) as i32).ordered_bits()
    }
}

impl OrderedBits for f64 {
    fn ordered_bits(self) -> u128 {
        let bits = self.to_bits() as i64;
        (bits ^ (((bits >> 63) as u64) >> 1) as i64).ordered_bits()
    }
}

/// An integer that the columns of a key are packed into.
trait Packed: Copy + std::ops::Shl<u32, Output = Self> + std::ops::BitOr<Output = Self> {
    fn from_bits(bits: u128) -> Self;
}

impl Packed for u64 {
    #[inline]
    fn from_bits(bits: u128) -> Self {
        bits as u64
    }
}

impl Packed for u128 {
    #[inline]
    fn from_bits(bits: u128) -> Self {
        bits
    }
}

enum Encoding {
    /// Primitives of at most 64 bits together.
    U64,
    /// Primitives of at most 128 bits together.
    U128,
    /// `Utf8` and `Binary`, compared as bytes.
    Binary,
    /// `LargeUtf8` and `LargeBinary`, compared as bytes.
    LargeBinary,
    Rows(RowConverter),
}

/// Builds [`BatchKeys`] for one join's key columns. Both inputs share one encoder, so the keys of
/// any two batches compare with each other.
pub(super) struct KeyEncoder {
    encoding: Encoding,
    /// The bits of each column in a packed key, and whether the column sorts descending.
    packed: Vec<(u32, bool)>,
    options: SortOptions,
}

impl KeyEncoder {
    pub fn try_new(types: Vec<DataType>, options: &[SortOptions]) -> Result<Self> {
        let widths: Option<Vec<u32>> = types.iter().map(packed_bits).collect();
        let packed: Vec<(u32, bool)> = widths
            .iter()
            .flatten()
            .zip(options)
            .map(|(w, o)| (*w, o.descending))
            .collect();
        let bits: Option<u32> = widths.map(|w| w.iter().sum());
        let encoding = match (bits, types.as_slice()) {
            (Some(bits), _) if bits <= 64 => Encoding::U64,
            (Some(bits), _) if bits <= 128 => Encoding::U128,
            (_, [DataType::Utf8 | DataType::Binary]) => Encoding::Binary,
            (_, [DataType::LargeUtf8 | DataType::LargeBinary]) => Encoding::LargeBinary,
            _ => Encoding::Rows(RowConverter::new(
                types
                    .into_iter()
                    .zip(options)
                    .map(|(t, o)| SortField::new_with_options(t, *o))
                    .collect(),
            )?),
        };
        Ok(Self {
            encoding,
            packed,
            options: options[0],
        })
    }

    pub fn encode(&self, columns: &[ArrayRef]) -> Result<BatchKeys> {
        let mut nulls: Option<NullBuffer> = None;
        for c in columns {
            if let Some(n) = c.logical_nulls() {
                nulls = NullBuffer::union(nulls.as_ref(), Some(&n));
            }
        }
        let keys = match &self.encoding {
            Encoding::U64 => Keys::U64(Arc::new(self.pack(columns)?)),
            Encoding::U128 => Keys::U128(Arc::new(self.pack(columns)?)),
            Encoding::Binary => Keys::Binary(ByteKeys::new(&columns[0])),
            Encoding::LargeBinary => Keys::LargeBinary(ByteKeys::new(&columns[0])),
            Encoding::Rows(converter) => Keys::Rows(Arc::new(converter.convert_columns(columns)?)),
        };
        Ok(BatchKeys {
            keys,
            nulls,
            options: self.options,
        })
    }

    /// The key columns as one integer per row that compares as the rows sort: each column in
    /// its sort order, the first column in the highest bits.
    fn pack<T: Packed>(&self, columns: &[ArrayRef]) -> Result<Vec<T>> {
        let mut packed = Vec::with_capacity(columns[0].len());
        for (column, &(bits, descending)) in columns.iter().zip(&self.packed) {
            // A column of another width would shift the columns before it out of place.
            if packed_bits(column.data_type()) != Some(bits) {
                return internal_err!(
                    "Sort-merge join key column is {}, not the {bits}-bit type it was planned as",
                    column.data_type()
                );
            }
            pack_column(&mut packed, column, bits, descending);
        }
        Ok(packed)
    }

    /// A copy of row `i` of `keys` alone, which keeps none of their batch's memory alive.
    pub fn copy_row(&self, keys: &BatchKeys, i: usize) -> BatchKeys {
        let copy = match &keys.keys {
            Keys::U64(v) => Keys::U64(Arc::new(vec![v[i]])),
            Keys::U128(v) => Keys::U128(Arc::new(vec![v[i]])),
            Keys::Binary(a) => Keys::Binary(ByteKeys::from_value(a.value(i))),
            Keys::LargeBinary(a) => Keys::LargeBinary(ByteKeys::from_value(a.value(i))),
            Keys::Rows(rows) => {
                let Encoding::Rows(converter) = &self.encoding else {
                    unreachable!("row keys come from the row encoding");
                };
                let row = rows.row(i);
                let mut copy = converter.empty_rows(1, row.as_ref().len());
                copy.push(row);
                Keys::Rows(Arc::new(copy))
            }
        };
        BatchKeys {
            keys: copy,
            nulls: None,
            options: keys.options,
        }
    }
}

/// The bits a key of this type takes in a packed key, if it maps to an unsigned integer.
fn packed_bits(t: &DataType) -> Option<u32> {
    use DataType::*;
    match t {
        Int8 | UInt8 => Some(8),
        Int16 | UInt16 => Some(16),
        Int32 | UInt32 | Float32 | Date32 | Time32(_) | Decimal32(_, _) => Some(32),
        Int64
        | UInt64
        | Float64
        | Date64
        | Time64(_)
        | Timestamp(_, _)
        | Duration(_)
        | Decimal64(_, _) => Some(64),
        Decimal128(_, _) => Some(128),
        _ => None,
    }
}

/// Appends the values of `array`, a column of `bits` bits, to the packed keys: as the keys
/// themselves if `packed` is empty, else below the bits each key already holds.
fn pack_column<T: Packed>(packed: &mut Vec<T>, array: &ArrayRef, bits: u32, descending: bool) {
    use arrow::datatypes::*;
    fn map<P: ArrowPrimitiveType, T: Packed>(
        packed: &mut Vec<T>,
        array: &ArrayRef,
        bits: u32,
        descending: bool,
    ) where
        P::Native: OrderedBits,
    {
        // Timestamps, dates and decimals share the native type of the integer type they are
        // read as, so read the values buffer rather than downcasting.
        let data = array.to_data();
        let values =
            ScalarBuffer::<P::Native>::new(data.buffers()[0].clone(), data.offset(), data.len());
        // Flipping every bit of the column reverses its order.
        let flip = if descending {
            u128::MAX >> (128 - bits)
        } else {
            0
        };
        let ordered = values.iter().map(|v| T::from_bits(v.ordered_bits() ^ flip));
        if packed.is_empty() {
            packed.extend(ordered);
        } else {
            for (key, column) in packed.iter_mut().zip(ordered) {
                *key = (*key << bits) | column;
            }
        }
    }
    match array.data_type() {
        DataType::Int8 => map::<Int8Type, T>(packed, array, bits, descending),
        DataType::Int16 => map::<Int16Type, T>(packed, array, bits, descending),
        DataType::Int32 | DataType::Date32 | DataType::Time32(_) | DataType::Decimal32(_, _) => {
            map::<Int32Type, T>(packed, array, bits, descending)
        }
        DataType::Int64
        | DataType::Date64
        | DataType::Time64(_)
        | DataType::Timestamp(_, _)
        | DataType::Duration(_)
        | DataType::Decimal64(_, _) => map::<Int64Type, T>(packed, array, bits, descending),
        DataType::UInt8 => map::<UInt8Type, T>(packed, array, bits, descending),
        DataType::UInt16 => map::<UInt16Type, T>(packed, array, bits, descending),
        DataType::UInt32 => map::<UInt32Type, T>(packed, array, bits, descending),
        DataType::UInt64 => map::<UInt64Type, T>(packed, array, bits, descending),
        DataType::Float32 => map::<Float32Type, T>(packed, array, bits, descending),
        DataType::Float64 => map::<Float64Type, T>(packed, array, bits, descending),
        DataType::Decimal128(_, _) => map::<Decimal128Type, T>(packed, array, bits, descending),
        t => unreachable!("not an ordered key type: {t}"),
    }
}

/// The values of a string or binary key column, shared with the column.
#[derive(Clone)]
struct ByteKeys<O: OffsetSizeTrait> {
    offsets: OffsetBuffer<O>,
    values: Buffer,
}

impl<O: OffsetSizeTrait> ByteKeys<O> {
    fn new(array: &ArrayRef) -> Self {
        let (offsets, values) = match array.data_type() {
            DataType::Utf8 | DataType::LargeUtf8 => {
                let a = array.as_string::<O>();
                (a.offsets().clone(), a.values().clone())
            }
            _ => {
                let a = array.as_binary::<O>();
                (a.offsets().clone(), a.values().clone())
            }
        };
        Self { offsets, values }
    }

    fn from_value(value: &[u8]) -> Self {
        Self {
            offsets: OffsetBuffer::from_lengths([value.len()]),
            values: Buffer::from(value),
        }
    }

    #[inline]
    fn value(&self, i: usize) -> &[u8] {
        let offsets = self.offsets.as_ref();
        &self.values.as_slice()[offsets[i].as_usize()..offsets[i + 1].as_usize()]
    }
}

#[derive(Clone)]
enum Keys {
    U64(Arc<Vec<u64>>),
    U128(Arc<Vec<u128>>),
    Binary(ByteKeys<i32>),
    LargeBinary(ByteKeys<i64>),
    Rows(Arc<Rows>),
}

/// The join keys of one batch.
#[derive(Clone)]
pub(super) struct BatchKeys {
    keys: Keys,
    /// Set for rows with a null in any key column. Such rows never match.
    nulls: Option<NullBuffer>,
    options: SortOptions,
}

impl BatchKeys {
    pub fn is_null(&self, i: usize) -> bool {
        self.nulls.as_ref().is_some_and(|n| n.is_null(i))
    }

    /// Compares row `i` with row `j` of `other`, in the inputs' sort order.
    #[inline]
    pub fn cmp(&self, i: usize, other: &BatchKeys, j: usize) -> Ordering {
        if self.nulls.is_some() || other.nulls.is_some() {
            match (self.is_null(i), other.is_null(j)) {
                (false, false) => {}
                (true, true) => return Ordering::Equal,
                (true, false) => return self.null_order(),
                (false, true) => return self.null_order().reverse(),
            }
        }
        self.cmp_values(i, other, j)
    }

    /// Whether row `i` equals the non-null row `j` of `other`.
    #[inline]
    pub fn eq(&self, i: usize, other: &BatchKeys, j: usize) -> bool {
        !self.is_null(i) && self.cmp_values(i, other, j) == Ordering::Equal
    }

    #[inline]
    fn cmp_values(&self, i: usize, other: &BatchKeys, j: usize) -> Ordering {
        let ord = match (&self.keys, &other.keys) {
            (Keys::U64(a), Keys::U64(b)) => return a[i].cmp(&b[j]),
            (Keys::U128(a), Keys::U128(b)) => return a[i].cmp(&b[j]),
            (Keys::Rows(a), Keys::Rows(b)) => return a.row(i).cmp(&b.row(j)),
            (Keys::Binary(a), Keys::Binary(b)) => a.value(i).cmp(b.value(j)),
            (Keys::LargeBinary(a), Keys::LargeBinary(b)) => a.value(i).cmp(b.value(j)),
            _ => unreachable!("keys of one join share an encoding"),
        };
        if self.options.descending {
            ord.reverse()
        } else {
            ord
        }
    }

    fn null_order(&self) -> Ordering {
        if self.options.nulls_first {
            Ordering::Less
        } else {
            Ordering::Greater
        }
    }

    /// The end of the run of rows from `start` equal to the non-null row `j` of `key`.
    // The merge loop calls it twice per key, so it stays inlined there as it was before the
    // integer path made it larger.
    #[inline(always)]
    pub fn run_end(&self, start: usize, len: usize, key: &BatchKeys, j: usize) -> usize {
        match (&self.keys, &key.keys, &self.nulls) {
            (Keys::U64(rows), Keys::U64(keys), None) => {
                let k = keys[j];
                return start + rows[start..len].iter().take_while(|&&r| r == k).count();
            }
            (Keys::U128(rows), Keys::U128(keys), None) => {
                let k = keys[j];
                return start + rows[start..len].iter().take_while(|&&r| r == k).count();
            }
            _ => {}
        }
        let mut end = start;
        while end < len && self.eq(end, key, j) {
            end += 1;
        }
        end
    }

    /// The end of the run of rows from `start` that sort before row `j` of `key`.
    pub fn less_end(&self, start: usize, len: usize, key: &BatchKeys, j: usize) -> usize {
        // Integer keys are encoded in sort order, so without nulls the rows compare as they are.
        match (&self.keys, &key.keys, &self.nulls) {
            (Keys::U64(rows), Keys::U64(keys), None) if !key.is_null(j) => {
                let k = keys[j];
                return start + rows[start..len].iter().take_while(|&&r| r < k).count();
            }
            (Keys::U128(rows), Keys::U128(keys), None) if !key.is_null(j) => {
                let k = keys[j];
                return start + rows[start..len].iter().take_while(|&&r| r < k).count();
            }
            _ => {}
        }
        let mut end = start;
        while end < len && self.cmp(end, key, j) == Ordering::Less {
            end += 1;
        }
        end
    }

    /// Whether the keys refer to the key columns' buffers rather than copying them.
    pub fn shares_columns(&self) -> bool {
        matches!(self.keys, Keys::Binary(_) | Keys::LargeBinary(_))
    }

    /// Memory the keys hold beyond the batch they were made from.
    pub fn size(&self) -> usize {
        match &self.keys {
            Keys::U64(v) => v.capacity() * 8,
            Keys::U128(v) => v.capacity() * 16,
            // Shares the key column's buffers.
            Keys::Binary(_) | Keys::LargeBinary(_) => 0,
            Keys::Rows(rows) => rows.size(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{
        make_comparator, Date32Array, Decimal128Array, Float64Array, Int32Array, Int64Array,
        StringArray, TimestampMicrosecondArray,
    };

    /// Whether every two keys of `array` compare as Arrow orders their values under `options`.
    fn compares_as_arrow(array: &ArrayRef, options: SortOptions) -> bool {
        let encoder = KeyEncoder::try_new(vec![array.data_type().clone()], &[options]).unwrap();
        let keys = encoder.encode(std::slice::from_ref(array)).unwrap();
        let arrow = make_comparator(array, array, options).unwrap();
        let rows = 0..array.len();
        rows.clone()
            .all(|i| rows.clone().all(|j| keys.cmp(i, &keys, j) == arrow(i, j)))
    }

    /// Columns that pack into one integer compare as Arrow's row format orders them, whatever
    /// the direction of each column. Rows with a null are left out: the join never compares them.
    #[test]
    fn packed_columns_follow_arrow_row_order() {
        use arrow::array::{Float32Array, Int16Array, Int8Array, UInt32Array};
        let a: Vec<i32> = vec![i32::MIN, -1, 0, 0, 1, 1, i32::MAX, 7, 7];
        let b: Vec<i64> = vec![5, i64::MAX, i64::MIN, 0, -1, 2, 2, 3, 3];
        let c: Vec<i16> = vec![0, 1, -1, i16::MIN, i16::MAX, 2, 2, 9, -9];
        let cases: Vec<Vec<ArrayRef>> = vec![
            // 64 bits together: one integer of 64 bits.
            vec![
                Arc::new(Int32Array::from(a.clone())),
                Arc::new(UInt32Array::from_iter_values(b.iter().map(|v| *v as u32))),
            ],
            vec![
                Arc::new(Int8Array::from_iter_values(c.iter().map(|v| *v as i8))),
                Arc::new(Int16Array::from(c.clone())),
                Arc::new(Float32Array::from_iter_values(
                    a.iter().map(|v| *v as f32 / 3.0),
                )),
            ],
            // Up to 128 bits together: one integer of 128 bits.
            vec![
                Arc::new(Int64Array::from(b.clone())),
                Arc::new(Int64Array::from_iter_values(a.iter().map(|v| *v as i64))),
            ],
            vec![
                Arc::new(Date32Array::from(a.clone())),
                Arc::new(TimestampMicrosecondArray::from(b.clone()).with_timezone("UTC")),
                Arc::new(Int16Array::from(c.clone())),
            ],
            vec![
                Arc::new(Int16Array::from(c)),
                Arc::new(Float64Array::from_iter_values(
                    b.iter().map(|v| *v as f64 / 7.0),
                )),
                Arc::new(Int32Array::from(a)),
            ],
        ];
        for columns in &cases {
            let types: Vec<DataType> = columns.iter().map(|c| c.data_type().clone()).collect();
            // Every combination of directions.
            for directions in 0..1u32 << columns.len() {
                let options: Vec<SortOptions> = (0..columns.len())
                    .map(|c| SortOptions {
                        descending: directions >> c & 1 == 1,
                        nulls_first: true,
                    })
                    .collect();
                let encoder = KeyEncoder::try_new(types.clone(), &options).unwrap();
                assert!(
                    matches!(encoder.encoding, Encoding::U64 | Encoding::U128),
                    "{types:?} pack"
                );
                let keys = encoder.encode(columns).unwrap();
                let fields = types
                    .iter()
                    .zip(&options)
                    .map(|(t, o)| SortField::new_with_options(t.clone(), *o))
                    .collect();
                let rows = RowConverter::new(fields)
                    .unwrap()
                    .convert_columns(columns)
                    .unwrap();
                for i in 0..rows.num_rows() {
                    for j in 0..rows.num_rows() {
                        assert_eq!(
                            keys.cmp(i, &keys, j),
                            rows.row(i).cmp(&rows.row(j)),
                            "{types:?} {options:?} rows {i} and {j}"
                        );
                    }
                }
            }
        }
    }

    /// Keys wider than 128 bits together, or with a column that is not a fixed-width number,
    /// keep Arrow's row format.
    #[test]
    fn wide_or_variable_keys_use_the_row_format() {
        let options = [SortOptions::default(); 3];
        for types in [
            vec![DataType::Int64, DataType::Int64, DataType::Int8],
            vec![DataType::Decimal128(38, 2), DataType::Int8],
            vec![DataType::Int32, DataType::Utf8],
            vec![DataType::Boolean],
        ] {
            let encoder = KeyEncoder::try_new(types.clone(), &options[..types.len()]).unwrap();
            assert!(matches!(encoder.encoding, Encoding::Rows(_)), "{types:?}");
        }
    }

    /// A key column of another width than planned is an error rather than a wrong key.
    #[test]
    fn rejects_a_packed_column_of_another_width() {
        let types = vec![DataType::Int32, DataType::Int32];
        let encoder = KeyEncoder::try_new(types, &[SortOptions::default(); 2]).unwrap();
        let narrow: ArrayRef = Arc::new(Int32Array::from(vec![1, 2]));
        let wide: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
        assert!(encoder
            .encode(&[Arc::clone(&narrow), Arc::clone(&narrow)])
            .is_ok());
        assert!(encoder.encode(&[narrow, wide]).is_err());
    }

    #[test]
    fn encodings_follow_arrow_sort_order() {
        let arrays: Vec<ArrayRef> = vec![
            Arc::new(Int32Array::from(vec![
                Some(3),
                None,
                Some(i32::MIN),
                Some(-1),
                Some(0),
                Some(i32::MAX),
            ])),
            Arc::new(Float64Array::from(vec![
                Some(1.5),
                Some(f64::NAN),
                Some(-0.0),
                Some(0.0),
                None,
                Some(f64::NEG_INFINITY),
                Some(-2.0),
                Some(f64::INFINITY),
            ])),
            Arc::new(
                TimestampMicrosecondArray::from(vec![Some(5), None, Some(-3), Some(0)])
                    .with_timezone("UTC"),
            ),
            Arc::new(Date32Array::from(vec![
                Some(19000),
                Some(-1),
                None,
                Some(0),
            ])),
            Arc::new(
                Decimal128Array::from(vec![Some(i128::MIN), Some(-7), None, Some(9)])
                    .with_precision_and_scale(38, 2)
                    .unwrap(),
            ),
            Arc::new(Int64Array::from((0..10).rev().map(Some).collect::<Vec<_>>()).slice(3, 5)),
            Arc::new(StringArray::from(vec![
                Some("b"),
                Some(""),
                None,
                Some("ab"),
                Some("é"),
                Some("a"),
            ])),
        ];
        for array in &arrays {
            for descending in [false, true] {
                for nulls_first in [false, true] {
                    let options = SortOptions {
                        descending,
                        nulls_first,
                    };
                    assert!(compares_as_arrow(array, options), "{array:?} {options:?}");
                }
            }
        }
    }
}
