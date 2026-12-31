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

use crate::utils::{array_with_timezone, resolve_start_of_day};
use arrow::array::timezone::Tz;
use arrow::array::{Array, AsArray, PrimitiveArray};
use arrow::datatypes::{DataType, Date32Type, Int64Type, TimeUnit::Microsecond};
use arrow::error::ArrowError;
use datafusion::common::{internal_datafusion_err, DataFusionError};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use std::{fmt::Debug, sync::Arc};

const MICROS_PER_SECOND: i64 = 1_000_000;
const SECONDS_PER_DAY: i64 = 86_400;

fn is_utc_timezone(timezone: &str) -> bool {
    matches!(
        timezone,
        "UTC" | "Etc/UTC" | "Etc/GMT" | "GMT" | "Z" | "+00:00" | "-00:00" | "00:00"
    )
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkUnixTimestamp {
    signature: Signature,
    aliases: Vec<String>,
    timezone: String,
}

impl SparkUnixTimestamp {
    pub fn new(timezone: String) -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
            aliases: vec![],
            timezone,
        }
    }
}

impl ScalarUDFImpl for SparkUnixTimestamp {
    fn name(&self) -> &str {
        "unix_timestamp"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> datafusion::common::Result<DataType> {
        Ok(match &arg_types[0] {
            DataType::Dictionary(_, _) => {
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Int64))
            }
            _ => DataType::Int64,
        })
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        let args: [ColumnarValue; 1] = args
            .args
            .try_into()
            .map_err(|_| internal_datafusion_err!("unix_timestamp expects exactly one argument"))?;

        match args {
            [ColumnarValue::Array(array)] => match array.data_type() {
                DataType::Timestamp(Microsecond, None) => {
                    // TimestampNTZ: No timezone conversion needed - simply divide microseconds
                    // by MICROS_PER_SECOND. TimestampNTZ stores local time without timezone.
                    let timestamp_array =
                        array.as_primitive::<arrow::datatypes::TimestampMicrosecondType>();

                    let result: PrimitiveArray<Int64Type> =
                        timestamp_array.unary(|micros| micros / MICROS_PER_SECOND);

                    Ok(ColumnarValue::Array(Arc::new(result)))
                }
                DataType::Timestamp(_, _) => {
                    let array = if is_utc_timezone(&self.timezone)
                        && matches!(array.data_type(), DataType::Timestamp(Microsecond, Some(tz)) if tz.as_ref() == "UTC")
                    {
                        array
                    } else {
                        array_with_timezone(
                            array,
                            self.timezone.clone(),
                            Some(&DataType::Timestamp(Microsecond, Some("UTC".into()))),
                        )?
                    };

                    let timestamp_array =
                        array.as_primitive::<arrow::datatypes::TimestampMicrosecondType>();

                    let result: PrimitiveArray<Int64Type> =
                        timestamp_array.unary(|micros| micros / MICROS_PER_SECOND);

                    Ok(ColumnarValue::Array(Arc::new(result)))
                }
                DataType::Date32 => {
                    let date_array = array.as_primitive::<Date32Type>();
                    let result: PrimitiveArray<Int64Type> = if is_utc_timezone(&self.timezone) {
                        date_array.unary(|days| i64::from(days) * SECONDS_PER_DAY)
                    } else {
                        let tz: Tz = self.timezone.parse()?;
                        date_array.try_unary(|days| {
                            let date = Date32Type::to_naive_date_opt(days).ok_or_else(|| {
                                ArrowError::CastError(format!(
                                    "Cannot convert Date32 {days} to date. Comet only supports dates between Jan 1, 262145 BCE and Dec 31, 262143 CE"
                                ))
                            })?;
                            Ok::<_, ArrowError>(resolve_start_of_day(&tz, date))
                        })?
                    };

                    Ok(ColumnarValue::Array(Arc::new(result)))
                }
                _ => Err(DataFusionError::Execution(format!(
                    "unix_timestamp does not support input type: {:?}",
                    array.data_type()
                ))),
            },
            _ => Err(DataFusionError::Execution(
                "unix_timestamp(scalar) should be fold in Spark JVM side.".to_string(),
            )),
        }
    }

    fn aliases(&self) -> &[String] {
        &self.aliases
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Array, Date32Array, TimestampMicrosecondArray};
    use arrow::datatypes::Field;
    use datafusion::config::ConfigOptions;
    use std::sync::Arc;

    #[test]
    fn test_unix_timestamp_from_timestamp() {
        // Test with known timestamp value
        // 2020-01-01 00:00:00 UTC = 1577836800 seconds = 1577836800000000 microseconds
        let input = TimestampMicrosecondArray::from(vec![Some(1577836800000000)]);
        let udf = SparkUnixTimestamp::new("UTC".to_string());

        let return_field = Arc::new(Field::new("unix_timestamp", DataType::Int64, true));
        let args = ScalarFunctionArgs {
            args: vec![ColumnarValue::Array(Arc::new(input))],
            number_rows: 1,
            return_field,
            config_options: Arc::new(ConfigOptions::default()),
            arg_fields: vec![],
        };

        let result = udf.invoke_with_args(args).unwrap();
        if let ColumnarValue::Array(result_array) = result {
            let int64_array = result_array.as_primitive::<arrow::datatypes::Int64Type>();
            assert_eq!(int64_array.value(0), 1577836800);
        } else {
            panic!("Expected array result");
        }
    }

    #[test]
    fn test_unix_timestamp_truncates_fractional_seconds_toward_zero() {
        for timezone in [None, Some("UTC")] {
            for with_null in [false, true] {
                let mut values = vec![
                    Some(-1_500_000),
                    Some(-1_000_000),
                    Some(-999_999),
                    Some(-1),
                    Some(0),
                    Some(1),
                    Some(999_999),
                    Some(1_000_000),
                    Some(1_500_000),
                ];
                let mut expected = vec![
                    Some(-1),
                    Some(-1),
                    Some(0),
                    Some(0),
                    Some(0),
                    Some(0),
                    Some(0),
                    Some(1),
                    Some(1),
                ];
                if with_null {
                    values.push(None);
                    expected.push(None);
                }
                let input = TimestampMicrosecondArray::from(values).with_timezone_opt(timezone);
                let number_rows = input.len();
                let udf = SparkUnixTimestamp::new("UTC".to_string());
                let result = udf
                    .invoke_with_args(ScalarFunctionArgs {
                        args: vec![ColumnarValue::Array(Arc::new(input))],
                        number_rows,
                        return_field: Arc::new(Field::new("unix_timestamp", DataType::Int64, true)),
                        config_options: Arc::new(ConfigOptions::default()),
                        arg_fields: vec![],
                    })
                    .unwrap();
                let ColumnarValue::Array(result) = result else {
                    panic!("Expected array result");
                };
                let actual = result.as_primitive::<Int64Type>();
                assert_eq!(actual.iter().collect::<Vec<_>>(), expected);
            }
        }
    }

    #[test]
    fn test_unix_timestamp_from_date() {
        // Test with Date32
        // Date32(18262) = 2020-01-01 = 1577836800 seconds
        let input = Date32Array::from(vec![Some(18262)]);
        let udf = SparkUnixTimestamp::new("UTC".to_string());

        let return_field = Arc::new(Field::new("unix_timestamp", DataType::Int64, true));
        let args = ScalarFunctionArgs {
            args: vec![ColumnarValue::Array(Arc::new(input))],
            number_rows: 1,
            return_field,
            config_options: Arc::new(ConfigOptions::default()),
            arg_fields: vec![],
        };

        let result = udf.invoke_with_args(args).unwrap();
        if let ColumnarValue::Array(result_array) = result {
            let int64_array = result_array.as_primitive::<arrow::datatypes::Int64Type>();
            assert_eq!(int64_array.value(0), 1577836800);
        } else {
            panic!("Expected array result");
        }
    }

    #[test]
    fn test_unix_timestamp_from_date_dst_midnight_transitions() {
        use chrono::{DateTime, NaiveDate};

        let day = |s: &str| {
            Date32Type::from_naive_date(NaiveDate::parse_from_str(s, "%Y-%m-%d").unwrap())
        };
        let utc_secs = |s: &str| DateTime::parse_from_rfc3339(s).unwrap().timestamp();

        let cases = [
            ("America/Toronto", "1919-03-31", "1919-03-31T04:30:00Z"),
            ("America/Sao_Paulo", "2018-11-04", "2018-11-04T03:00:00Z"),
            ("Pacific/Apia", "2011-12-30", "2011-12-30T10:00:00Z"),
            ("America/Havana", "2020-11-01", "2020-11-01T04:00:00Z"),
            ("+05:30", "2020-01-01", "2019-12-31T18:30:00Z"),
            ("Etc/UTC", "2020-01-01", "2020-01-01T00:00:00Z"),
        ];

        for (tz, date_str, expected_utc) in cases {
            let input = Date32Array::from(vec![Some(day(date_str)), None]);
            let udf = SparkUnixTimestamp::new(tz.to_string());
            let args = ScalarFunctionArgs {
                args: vec![ColumnarValue::Array(Arc::new(input))],
                number_rows: 2,
                return_field: Arc::new(Field::new("unix_timestamp", DataType::Int64, true)),
                config_options: Arc::new(ConfigOptions::default()),
                arg_fields: vec![],
            };
            let ColumnarValue::Array(result) = udf.invoke_with_args(args).unwrap() else {
                panic!("Expected array result");
            };
            let actual = result.as_primitive::<Int64Type>();
            assert_eq!(
                actual.value(0),
                utc_secs(expected_utc),
                "tz={tz}, date={date_str}"
            );
            assert!(actual.is_null(1), "tz={tz}, null preserved");
        }

        let min_day = Date32Type::from_naive_date(NaiveDate::MIN);
        for (tz, expected_secs) in [
            ("+05:30", -8_334_601_248_600i64),
            ("Asia/Kolkata", -8_334_601_250_008i64),
        ] {
            let input = Date32Array::from(vec![Some(min_day), None]);
            let udf = SparkUnixTimestamp::new(tz.to_string());
            let args = ScalarFunctionArgs {
                args: vec![ColumnarValue::Array(Arc::new(input))],
                number_rows: 2,
                return_field: Arc::new(Field::new("unix_timestamp", DataType::Int64, true)),
                config_options: Arc::new(ConfigOptions::default()),
                arg_fields: vec![],
            };
            let ColumnarValue::Array(result) = udf.invoke_with_args(args).unwrap() else {
                panic!("Expected array result");
            };
            let actual = result.as_primitive::<Int64Type>();
            assert_eq!(actual.value(0), expected_secs, "NaiveDate::MIN, tz={tz}");
            assert!(actual.is_null(1), "NaiveDate::MIN, tz={tz}, null preserved");
        }

        let out_of_range = Date32Array::from(vec![Some(i32::MAX)]);
        let udf = SparkUnixTimestamp::new("America/Toronto".to_string());
        let args = ScalarFunctionArgs {
            args: vec![ColumnarValue::Array(Arc::new(out_of_range))],
            number_rows: 1,
            return_field: Arc::new(Field::new("unix_timestamp", DataType::Int64, true)),
            config_options: Arc::new(ConfigOptions::default()),
            arg_fields: vec![],
        };
        assert!(udf.invoke_with_args(args).is_err());
    }

    #[test]
    fn test_unix_timestamp_with_nulls() {
        let input = TimestampMicrosecondArray::from(vec![Some(1577836800000000), None]);
        let udf = SparkUnixTimestamp::new("UTC".to_string());

        let return_field = Arc::new(Field::new("unix_timestamp", DataType::Int64, true));
        let args = ScalarFunctionArgs {
            args: vec![ColumnarValue::Array(Arc::new(input))],
            number_rows: 2,
            return_field,
            config_options: Arc::new(ConfigOptions::default()),
            arg_fields: vec![],
        };

        let result = udf.invoke_with_args(args).unwrap();
        if let ColumnarValue::Array(result_array) = result {
            let int64_array = result_array.as_primitive::<arrow::datatypes::Int64Type>();
            assert_eq!(int64_array.value(0), 1577836800);
            assert!(int64_array.is_null(1));
        } else {
            panic!("Expected array result");
        }
    }
}
