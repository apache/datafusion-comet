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

use crate::timezone::{move_timestamps_into_table, move_timestamps_out_of_table};
use arrow::array::{ArrayRef, AsArray, TimestampMicrosecondArray};
use arrow::datatypes::{DataType, FieldRef, TimeUnit};
use datafusion::common::Result;
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
};
use datafusion_spark::function::datetime::from_utc_timestamp::SparkFromUtcTimestamp;
use datafusion_spark::function::datetime::to_utc_timestamp::SparkToUtcTimestamp;
use std::sync::Arc;

/// datafusion-spark's `from_utc_timestamp` or `to_utc_timestamp`, given only timestamps that
/// chrono-tz's transition table covers. See [`crate::timezone`].
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkUtcTimestamp {
    inner: ScalarUDF,
}

impl SparkUtcTimestamp {
    pub fn from_utc() -> Self {
        Self {
            inner: SparkFromUtcTimestamp::new().into(),
        }
    }

    pub fn to_utc() -> Self {
        Self {
            inner: SparkToUtcTimestamp::new().into(),
        }
    }
}

impl ScalarUDFImpl for SparkUtcTimestamp {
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
        self.inner.return_field_from_args(args)
    }

    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let Some((original, moved)) = into_table(&args)? else {
            return self.inner.invoke_with_args(args);
        };
        let number_rows = args.number_rows;
        args.args[0] = ColumnarValue::Array(moved);
        let result = self.inner.invoke_with_args(args)?.to_array(number_rows)?;
        let result = move_timestamps_out_of_table(result.as_primitive(), original.as_primitive())?;
        Ok(ColumnarValue::Array(Arc::new(result)))
    }
}

/// The timestamp argument and a copy moved into the table, or `None` if the table covers it.
fn into_table(args: &ScalarFunctionArgs) -> Result<Option<(ArrayRef, ArrayRef)>> {
    let timestamps = match args.args.first() {
        Some(value)
            if matches!(
                value.data_type(),
                DataType::Timestamp(TimeUnit::Microsecond, _)
            ) =>
        {
            value.to_array(args.number_rows)?
        }
        _ => return Ok(None),
    };
    let moved = move_timestamps_into_table(timestamps.as_primitive());
    Ok(moved.map(|moved: TimestampMicrosecondArray| (timestamps, Arc::new(moved) as ArrayRef)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Array;
    use arrow::datatypes::Field;
    use chrono::DateTime;
    use datafusion::common::ScalarValue;
    use datafusion::config::ConfigOptions;

    fn micros(value: &str) -> i64 {
        DateTime::parse_from_rfc3339(value)
            .unwrap()
            .timestamp_micros()
    }

    fn invoke(udf: SparkUtcTimestamp, timestamps: ColumnarValue, rows: usize) -> ArrayRef {
        let timezone = ScalarValue::Utf8(Some("Australia/Sydney".to_string()));
        let data_type = timestamps.data_type();
        let field = Arc::new(Field::new("ts", data_type.clone(), true));
        let args = ScalarFunctionArgs {
            args: vec![timestamps, ColumnarValue::Scalar(timezone)],
            arg_fields: vec![
                Arc::clone(&field),
                Arc::new(Field::new("tz", DataType::Utf8, true)),
            ],
            number_rows: rows,
            return_field: field,
            config_options: Arc::new(ConfigOptions::default()),
        };
        let result = udf.invoke_with_args(args).unwrap().to_array(rows).unwrap();
        assert_eq!(result.data_type(), &data_type);
        result
    }

    #[test]
    fn far_future_timestamps_keep_daylight_saving_time() {
        let utc = TimestampMicrosecondArray::from(vec![
            Some(micros("2024-07-01T02:00:00Z")),
            Some(micros("2300-07-01T02:00:00Z")),
            None,
            Some(micros("2300-01-01T01:00:00Z")),
        ])
        .with_timezone("UTC");
        let local = TimestampMicrosecondArray::from(vec![
            Some(micros("2024-07-01T12:00:00Z")),
            Some(micros("2300-07-01T12:00:00Z")),
            None,
            Some(micros("2300-01-01T12:00:00Z")),
        ])
        .with_timezone("UTC");
        let array =
            |values: &TimestampMicrosecondArray| ColumnarValue::Array(Arc::new(values.clone()));

        let result = invoke(SparkUtcTimestamp::from_utc(), array(&utc), 4);
        assert_eq!(result.as_primitive(), &local);
        let result = invoke(SparkUtcTimestamp::to_utc(), array(&local), 4);
        assert_eq!(result.as_primitive(), &utc);

        let scalar = ScalarValue::TimestampMicrosecond(Some(utc.value(1)), Some("UTC".into()));
        let result = invoke(SparkUtcTimestamp::from_utc(), scalar.into(), 1);
        assert_eq!(result.as_primitive(), &local.slice(1, 1));
    }
}
