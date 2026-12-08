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

mod calendar;
mod error;
mod ffi_offsets;
/// Test fixtures, reached by tests in other crates only. See the module docs.
#[doc(hidden)]
pub mod nested_nullability_fixture;
mod query_context;
mod schema;
pub mod struct_nulls;
pub mod tracing;
mod utf8;
mod utils;

pub use calendar::{civil_from_days, days_from_civil};
pub use error::{
    decimal_overflow_error, error_chain, unwrap_arrow_external_error, SparkError,
    SparkErrorWithContext, SparkResult,
};
pub use ffi_offsets::zero_offsets;
pub use query_context::{create_query_context_map, QueryContext, QueryContextMap};
pub use schema::{
    cast_and_stamp_schema, describe_timestamp_label_mismatch, widen_nested_nullability,
};
pub use struct_nulls::{child_with_parent_nulls, children_with_parent_nulls};
pub use utf8::decode_string_arrays;
pub use utils::{
    bytes_to_i128, decode_utf8_spark_lossy, decoded_utf8_spark_lossy_len, write_utf8_spark_lossy,
};
