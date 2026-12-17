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
//! Spark SQL on [Apache DataFusion Ballista], with the Spark functions of [datafusion-spark].
//! Formats results as Spark's `HiveResult.hiveResultString` does, with the escapes and column
//! type letters of the sqllogictest files `CometSqlFileTestSuite` writes (`SqlFileSlt.scala`).

use chrono::{TimeZone, Timelike};
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::array::{Array, AsArray, RecordBatch};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::*;
use datafusion::arrow::temporal_conversions::{as_date, as_datetime};
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::error::{DataFusionError, Result};

pub struct Formatter {
    session_time_zone: Tz,
}

impl Formatter {
    pub fn new(session_time_zone: &str) -> Result<Self> {
        Ok(Self {
            session_time_zone: session_time_zone.parse()?,
        })
    }

    /// The values of each row. An empty string is `(empty)` and a newline `\n`, because
    /// sqllogictest separates rows by line and values by whitespace.
    pub fn rows(&self, batches: &[RecordBatch]) -> Result<Vec<Vec<String>>> {
        let mut rows = Vec::new();
        for batch in batches {
            for row in 0..batch.num_rows() {
                let values = batch
                    .columns()
                    .iter()
                    .map(|column| {
                        let value = self.value(column.as_ref(), row, false)?;
                        Ok(if value.is_empty() {
                            "(empty)".to_string()
                        } else {
                            value.replace('\n', "\\n")
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                rows.push(values);
            }
        }
        Ok(rows)
    }

    fn value(&self, array: &dyn Array, i: usize, nested: bool) -> Result<String> {
        // Logical nulls, for arrays such as NullArray that have no null buffer.
        if array.logical_nulls().is_some_and(|nulls| nulls.is_null(i)) {
            return Ok(if nested { "null" } else { "NULL" }.to_string());
        }
        Ok(match array.data_type() {
            DataType::Boolean => array.as_boolean().value(i).to_string(),
            DataType::Int8 => array.as_primitive::<Int8Type>().value(i).to_string(),
            DataType::Int16 => array.as_primitive::<Int16Type>().value(i).to_string(),
            DataType::Int32 => array.as_primitive::<Int32Type>().value(i).to_string(),
            DataType::Int64 => array.as_primitive::<Int64Type>().value(i).to_string(),
            DataType::Float32 => java_float(array.as_primitive::<Float32Type>().value(i)),
            DataType::Float64 => java_double(array.as_primitive::<Float64Type>().value(i)),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                let s = string(array, i);
                if nested {
                    format!("\"{s}\"")
                } else {
                    s
                }
            }
            DataType::Binary => String::from_utf8_lossy(array.as_binary::<i32>().value(i)).into(),
            DataType::LargeBinary => {
                String::from_utf8_lossy(array.as_binary::<i64>().value(i)).into()
            }
            DataType::BinaryView => String::from_utf8_lossy(array.as_binary_view().value(i)).into(),
            DataType::Date32 => {
                let days = array.as_primitive::<Date32Type>().value(i);
                as_date::<Date32Type>(days as i64)
                    .ok_or_else(|| out_of_range(array.data_type()))?
                    .format("%Y-%m-%d")
                    .to_string()
            }
            DataType::Timestamp(unit, tz) => self.timestamp(array, i, *unit, tz.is_some())?,
            DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(_, _) => {
                let values = match array.data_type() {
                    DataType::List(_) => array.as_list::<i32>().value(i),
                    DataType::LargeList(_) => array.as_list::<i64>().value(i),
                    _ => array.as_fixed_size_list().value(i),
                };
                let elements = (0..values.len())
                    .map(|j| self.value(values.as_ref(), j, true))
                    .collect::<Result<Vec<_>>>()?;
                format!("[{}]", elements.join(","))
            }
            DataType::Map(_, _) => {
                let entries = array.as_map().value(i);
                let mut items = (0..entries.len())
                    .map(|j| {
                        Ok(format!(
                            "{}:{}",
                            self.value(entries.column(0).as_ref(), j, true)?,
                            self.value(entries.column(1).as_ref(), j, true)?
                        ))
                    })
                    .collect::<Result<Vec<_>>>()?;
                items.sort();
                format!("{{{}}}", items.join(","))
            }
            DataType::Struct(fields) => {
                let struct_array = array.as_struct();
                let items = fields
                    .iter()
                    .zip(struct_array.columns())
                    .map(|(field, column)| {
                        Ok(format!(
                            "\"{}\":{}",
                            field.name(),
                            self.value(column.as_ref(), i, true)?
                        ))
                    })
                    .collect::<Result<Vec<_>>>()?;
                format!("{{{}}}", items.join(","))
            }
            DataType::Dictionary(_, value_type) => {
                let value = cast(&array.slice(i, 1), value_type)?;
                self.value(value.as_ref(), 0, nested)?
            }
            // Decimals print as Java's BigDecimal.toPlainString does. Other types have no Spark
            // equivalent, so how they print only matters for the report.
            _ => ArrayFormatter::try_new(array, &FormatOptions::default())?
                .value(i)
                .to_string(),
        })
    }

    /// `yyyy-MM-dd HH:mm:ss` and the fraction of a second without trailing zeros. A timestamp with
    /// a time zone is Spark's TIMESTAMP, shown in the session time zone. One without is
    /// TIMESTAMP_NTZ.
    fn timestamp(&self, array: &dyn Array, i: usize, unit: TimeUnit, ltz: bool) -> Result<String> {
        let utc = match unit {
            TimeUnit::Second => as_datetime::<TimestampSecondType>(
                array.as_primitive::<TimestampSecondType>().value(i),
            ),
            TimeUnit::Millisecond => as_datetime::<TimestampMillisecondType>(
                array.as_primitive::<TimestampMillisecondType>().value(i),
            ),
            TimeUnit::Microsecond => as_datetime::<TimestampMicrosecondType>(
                array.as_primitive::<TimestampMicrosecondType>().value(i),
            ),
            TimeUnit::Nanosecond => as_datetime::<TimestampNanosecondType>(
                array.as_primitive::<TimestampNanosecondType>().value(i),
            ),
        }
        .ok_or_else(|| out_of_range(array.data_type()))?;
        let local = if ltz {
            self.session_time_zone.from_utc_datetime(&utc).naive_local()
        } else {
            utc
        };
        let mut s = local.format("%Y-%m-%d %H:%M:%S").to_string();
        let nanos = local.nanosecond();
        if nanos > 0 {
            s.push('.');
            s.push_str(format!("{nanos:09}").trim_end_matches('0'));
        }
        Ok(s)
    }
}

fn string(array: &dyn Array, i: usize) -> String {
    match array.data_type() {
        DataType::Utf8 => array.as_string::<i32>().value(i).to_string(),
        DataType::LargeUtf8 => array.as_string::<i64>().value(i).to_string(),
        _ => array.as_string_view().value(i).to_string(),
    }
}

fn out_of_range(data_type: &DataType) -> DataFusionError {
    DataFusionError::Execution(format!("{data_type} value out of range"))
}

/// Java's `Double.toString`, which since JDK 19 prints the shortest digits that round-trip, as
/// Rust does.
pub fn java_double(v: f64) -> String {
    if v.is_nan() {
        return "NaN".into();
    }
    if v.is_infinite() {
        return if v > 0.0 { "Infinity" } else { "-Infinity" }.into();
    }
    java_decimal(&format!("{v:e}"))
}

/// Java's `Float.toString`.
pub fn java_float(v: f32) -> String {
    if v.is_nan() {
        return "NaN".into();
    }
    if v.is_infinite() {
        return if v > 0.0 { "Infinity" } else { "-Infinity" }.into();
    }
    java_decimal(&format!("{v:e}"))
}

/// Rewrites Rust's shortest scientific form (`-1.25e-5`) the way Java prints it: plain for
/// magnitudes in [1e-3, 1e7), otherwise `d.dddE<exponent>`, always with a digit after the point.
fn java_decimal(scientific: &str) -> String {
    let (sign, unsigned) = match scientific.strip_prefix('-') {
        Some(rest) => ("-", rest),
        None => ("", scientific),
    };
    let (mantissa, exponent) = unsigned.split_once('e').unwrap_or((unsigned, "0"));
    let exponent: i32 = exponent.parse().unwrap_or(0);
    let digits = mantissa.replace('.', "");
    if digits.bytes().all(|b| b == b'0') {
        return format!("{sign}0.0");
    }
    if (-3..7).contains(&exponent) {
        if exponent >= 0 {
            let int_len = exponent as usize + 1;
            let padded = format!("{digits:0<int_len$}");
            let (int_part, frac) = padded.split_at(int_len);
            let frac = if frac.is_empty() { "0" } else { frac };
            format!("{sign}{int_part}.{frac}")
        } else {
            let zeros = "0".repeat((-exponent - 1) as usize);
            format!("{sign}0.{zeros}{digits}")
        }
    } else {
        let (first, rest) = digits.split_at(1);
        let rest = if rest.is_empty() { "0" } else { rest };
        format!("{sign}{first}.{rest}E{exponent}")
    }
}

/// The sqllogictest column type letter `SqlFileSlt.typeChar` gives the Spark type of a column
/// of `data_type`.
pub fn type_char(data_type: &DataType) -> char {
    match data_type {
        DataType::Boolean => 'B',
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => 'I',
        DataType::Float32
        | DataType::Float64
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _) => 'R',
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => 'T',
        DataType::Date32 => 'D',
        DataType::Timestamp(_, _) => 'P',
        DataType::Dictionary(_, value_type) => type_char(value_type),
        _ => '?',
    }
}
