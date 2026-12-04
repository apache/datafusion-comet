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
//! can pass that even when each input fits.

use arrow::array::{Array, AsArray};
use arrow::datatypes::DataType;

/// The most value bytes or child elements one array with 32-bit offsets can address.
pub const OFFSET_LIMIT: usize = i32::MAX as usize;

/// The largest visible span addressed by 32-bit offsets, in bytes for `Utf8` and `Binary` and in
/// child elements for `List` and `Map`, over every level of `array`. Fixed-width buffers do not
/// constrain these offsets; a sliced list still needs its selected child count even when that
/// child has no buffers, as with List<Null>.
pub fn max_offset_span(array: &dyn Array) -> usize {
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
            length.max(max_offset_span(list.values().slice(start, length).as_ref()))
        }
        DataType::Map(_, _) => {
            let map = array.as_map();
            let offsets = map.value_offsets();
            let start = offsets[0] as usize;
            let length = offsets[map.len()] as usize - start;
            length.max(max_offset_span(&map.entries().slice(start, length)))
        }
        DataType::Struct(_) => array
            .as_struct()
            .columns()
            .iter()
            .map(|column| max_offset_span(column.as_ref()))
            .max()
            .unwrap_or(0),
        DataType::LargeList(_) => {
            let list = array.as_list::<i64>();
            let offsets = list.value_offsets();
            let start = offsets[0] as usize;
            let length = offsets[list.len()] as usize - start;
            max_offset_span(list.values().slice(start, length).as_ref())
        }
        DataType::FixedSizeList(_, _) => {
            max_offset_span(array.as_fixed_size_list().values().as_ref())
        }
        _ => 0,
    }
}
