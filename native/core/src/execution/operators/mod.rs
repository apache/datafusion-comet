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

//! Operators

use std::collections::HashMap;
use std::fmt::{self, Debug, Formatter};

pub use crate::errors::ExecutionError;

pub use iceberg_scan::*;
pub use scan::*;

#[cfg(feature = "python-udf")]
mod arrow_python_udf;
#[cfg(feature = "python-udf")]
pub use arrow_python_udf::{ArrowPythonUdfExec, ArrowPythonUdfSpec};
mod dynamic_filter;
pub(crate) use dynamic_filter::{
    DynamicFilterJoinExec, MinMaxReaderFilterExec, TopKReaderFilterExec,
};
pub(crate) mod iceberg_common;
pub use iceberg_common::clear_file_io_cache;
mod iceberg_dictionary;
mod iceberg_narrow_types;
/// Reached by `benches/iceberg_dictionary_chooser.rs` only.
#[doc(hidden)]
pub use iceberg_dictionary::DictionaryChooser;
pub(crate) mod iceberg_location_scoped;
mod iceberg_partition_path;
mod iceberg_partition_value;
mod iceberg_scan;
mod iceberg_write;
pub use iceberg_write::IcebergWriteExec;
mod merge_rows;
pub use merge_rows::{MergeActionContext, MergeInstructionExec, MergeRowsExec};
mod null_padded_input;
pub(crate) use null_padded_input::NullPaddedInputExec;
mod parquet_writer;
pub use parquet_writer::{ParquetCompression, ParquetWriterExec};
mod csv_scan;
pub mod projection;
mod scan;
mod shuffle_scan;
mod sorted_input;
mod text_scan;
pub use csv_scan::init_csv_datasource_exec;
pub use shuffle_scan::ShuffleScanExec;
pub use sorted_input::SortedInputExec;
pub use text_scan::init_text_datasource_exec;

/// Shows a map's keys but not its values, which can hold object store credentials, bearer tokens
/// or OAuth secrets.
pub(crate) struct RedactedValues<'a>(pub(crate) &'a HashMap<String, String>);

impl Debug for RedactedValues<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let mut keys: Vec<_> = self.0.keys().collect();
        keys.sort();
        let mut m = f.debug_map();
        for k in keys {
            m.key(k).value(&"<redacted>");
        }
        m.finish()
    }
}
