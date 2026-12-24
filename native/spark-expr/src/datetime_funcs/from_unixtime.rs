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

use crate::timezone::Tz;
use arrow::array::{Array, ArrayRef, AsArray, TimestampSecondArray};
use arrow::datatypes::{DataType, Field, FieldRef, TimeUnit, TimestampSecondType};
use arrow::temporal_conversions::as_datetime;
use chrono::{Offset, TimeZone};
use datafusion::common::{exec_datafusion_err, Result};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
};
use datafusion_functions::datetime::from_unixtime::FromUnixtimeFunc;
use std::sync::Arc;

/// DataFusion's `from_unixtime`, returning the local time in the given timezone as a timestamp
/// without one.
///
/// DataFusion returns an instant labelled with the timezone, and leaves it to the `to_char` around
/// it to find the local time. `to_char` cannot do so past chrono-tz's transition table. See
/// [`crate::timezone`].
#[derive(Debug, Default, PartialEq, Eq, Hash)]
pub struct SparkFromUnixTime {
    inner: FromUnixtimeFunc,
}

impl ScalarUDFImpl for SparkFromUnixTime {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.inner.return_type(arg_types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let field = self.inner.return_field_from_args(args)?;
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Timestamp(TimeUnit::Second, None),
            field.is_nullable(),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let number_rows = args.number_rows;
        let instants = self.inner.invoke_with_args(args)?.to_array(number_rows)?;
        let DataType::Timestamp(_, Some(timezone)) = instants.data_type() else {
            return Ok(ColumnarValue::Array(instants));
        };
        let tz: Tz = timezone.parse()?;
        let local: TimestampSecondArray = instants
            .as_primitive::<TimestampSecondType>()
            .try_unary(|seconds| {
                as_datetime::<TimestampSecondType>(seconds)
                    .and_then(|utc| utc.checked_add_offset(tz.offset_from_utc_datetime(&utc).fix()))
                    .map(|local| local.and_utc().timestamp())
                    .ok_or_else(|| {
                        exec_datafusion_err!("from_unixtime: {seconds} seconds is out of range")
                    })
            })?;
        Ok(ColumnarValue::Array(Arc::new(local) as ArrayRef))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int64Array;
    use datafusion::common::ScalarValue;
    use datafusion::config::ConfigOptions;

    #[test]
    fn returns_the_local_time_in_the_far_future() {
        let udf = SparkFromUnixTime::default();
        let timezone = ScalarValue::Utf8(Some("America/Los_Angeles".to_string()));
        let arg_fields: Vec<FieldRef> = vec![
            Arc::new(Field::new("sec", DataType::Int64, true)),
            Arc::new(Field::new("tz", DataType::Utf8, true)),
        ];
        let return_field = udf
            .return_field_from_args(ReturnFieldArgs {
                arg_fields: &arg_fields,
                scalar_arguments: &[None, Some(&timezone)],
            })
            .unwrap();
        // 2024-07-01T19:00:00Z, 2300-01-01T20:00:00Z and 2300-07-01T19:00:00Z, which are all noon.
        let seconds = Int64Array::from(vec![
            Some(1_719_860_400),
            None,
            Some(10_413_864_000),
            Some(10_429_498_800),
        ]);
        let result = udf
            .invoke_with_args(ScalarFunctionArgs {
                args: vec![
                    ColumnarValue::Array(Arc::new(seconds)),
                    ColumnarValue::Scalar(timezone),
                ],
                arg_fields,
                number_rows: 4,
                return_field: Arc::clone(&return_field),
                config_options: Arc::new(ConfigOptions::default()),
            })
            .unwrap()
            .to_array(4)
            .unwrap();
        assert_eq!(result.data_type(), return_field.data_type());
        let hours: Vec<_> = result
            .as_primitive::<TimestampSecondType>()
            .iter()
            .map(|seconds| seconds.map(|seconds| seconds.rem_euclid(86_400)))
            .collect();
        assert_eq!(hours, [Some(43_200), None, Some(43_200), Some(43_200)]);
    }
}
