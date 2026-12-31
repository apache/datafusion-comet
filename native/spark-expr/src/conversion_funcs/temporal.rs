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

use crate::conversion_funcs::utils::MICROS_PER_SECOND;
use crate::utils::resolve_start_of_day;
use crate::{EvalMode, SparkCastOptions, SparkResult};
use arrow::array::timezone::Tz;
use arrow::array::{ArrayRef, AsArray, TimestampMicrosecondBuilder};
use arrow::compute::{cast_with_options, CastOptions};
use arrow::datatypes::{DataType, Date32Type, TimeUnit};
use chrono::NaiveDate;
use datafusion::common::format::DEFAULT_CAST_OPTIONS;
use std::str::FromStr;
use std::sync::Arc;

pub(crate) fn is_df_cast_from_date_spark_compatible(to_type: &DataType) -> bool {
    matches!(to_type, DataType::Int32 | DataType::Utf8)
}

pub(crate) fn is_df_cast_from_timestamp_spark_compatible(to_type: &DataType) -> bool {
    matches!(
        to_type,
        DataType::Int64 | DataType::Date32 | DataType::Utf8 | DataType::Timestamp(_, _)
    )
}

pub(crate) fn cast_date_to_timestamp(
    array_ref: &ArrayRef,
    cast_options: &SparkCastOptions,
    target_tz: &Option<Arc<str>>,
) -> SparkResult<ArrayRef> {
    if target_tz.is_none() {
        // TIMESTAMP_NTZ ignores session TZ. Only TRY_CAST turns overflow into null.
        return Ok(cast_with_options(
            array_ref.as_ref(),
            &DataType::Timestamp(TimeUnit::Microsecond, None),
            &CastOptions {
                safe: cast_options.eval_mode == EvalMode::Try,
                ..DEFAULT_CAST_OPTIONS
            },
        )?);
    }

    let date_array = array_ref.as_primitive::<Date32Type>();
    let mut builder = TimestampMicrosecondBuilder::with_capacity(date_array.len());
    // TIMESTAMP: midnight in session TZ → UTC epoch μs
    let tz_str = if cast_options.timezone.is_empty() {
        "UTC"
    } else {
        cast_options.timezone.as_str()
    };
    // safe to unwrap since we are falling back to UTC above
    let tz = Tz::from_str(tz_str)?;
    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
    for date in date_array.iter() {
        match date {
            Some(d) => {
                // safe to unwrap since chrono's range ( 262,143 yrs) is higher than
                // number of years possible with days as i32 (~ 6 mil yrs)
                // convert date in session timezone to timestamp in UTC
                let naive_date = epoch + chrono::Duration::days(d as i64);
                let local_midnight_in_microsec =
                    resolve_start_of_day(&tz, naive_date) * MICROS_PER_SECOND;
                builder.append_value(local_midnight_in_microsec);
            }
            None => {
                builder.append_null();
            }
        }
    }
    Ok(Arc::new(
        builder.finish().with_timezone_opt(target_tz.clone()),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    #[test]
    fn test_cast_date_to_timestamp() {
        use crate::EvalMode;
        use arrow::array::Date32Array;
        use arrow::array::{Array, ArrayRef};
        use arrow::datatypes::TimestampMicrosecondType;

        // verifying epoch , DST change dates (US) and a null value (comprehensive tests on spark side)
        let dates: ArrayRef = Arc::new(Date32Array::from(vec![
            Some(0),
            Some(19723),
            Some(19793),
            None,
        ]));

        let non_dst_date = 1704067200000000i64;
        let dst_date = 1710115200000000i64;
        let seven_hours_ts = 25200000000i64;
        let eight_hours_ts = 28800000000i64;

        // validate UTC
        let target_tz: Option<Arc<str>> = Some("UTC".into());
        let result = cast_date_to_timestamp(
            &dates,
            &SparkCastOptions::new(EvalMode::Legacy, "UTC"),
            &target_tz,
        )
        .unwrap();
        let ts = result.as_primitive::<TimestampMicrosecondType>();
        assert_eq!(ts.value(0), 0);
        assert_eq!(ts.value(1), non_dst_date);
        assert_eq!(ts.value(2), dst_date);
        assert!(ts.is_null(3));

        // validate LA timezone (follows Daylight savings)
        let result = cast_date_to_timestamp(
            &dates,
            &SparkCastOptions::new(EvalMode::Legacy, "America/Los_Angeles"),
            &target_tz,
        )
        .unwrap();
        let ts = result.as_primitive::<TimestampMicrosecondType>();
        assert_eq!(ts.value(0), eight_hours_ts);
        assert_eq!(ts.value(1), non_dst_date + eight_hours_ts);
        // should adjust for DST
        assert_eq!(ts.value(2), dst_date + seven_hours_ts);
        assert!(ts.is_null(3));

        // Phoenix timezone (does not follow Daylight savings)
        let result = cast_date_to_timestamp(
            &dates,
            &SparkCastOptions::new(EvalMode::Legacy, "America/Phoenix"),
            &target_tz,
        )
        .unwrap();
        let ts = result.as_primitive::<TimestampMicrosecondType>();
        assert_eq!(ts.value(0), seven_hours_ts);
        assert_eq!(ts.value(1), non_dst_date + seven_hours_ts);
        assert_eq!(ts.value(2), dst_date + seven_hours_ts);
        assert!(ts.is_null(3));
    }

    #[test]
    fn test_cast_date_to_timestamp_dst_midnight_transitions() {
        use arrow::array::{Array, Date32Array};
        use arrow::datatypes::TimestampMicrosecondType;
        use chrono::DateTime;

        let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
        let day =
            |s: &str| (NaiveDate::parse_from_str(s, "%Y-%m-%d").unwrap() - epoch).num_days() as i32;
        let utc_micros = |s: &str| DateTime::parse_from_rfc3339(s).unwrap().timestamp_micros();

        let cases = [
            ("America/Toronto", "1919-03-31", "1919-03-31T04:30:00Z"),
            ("America/Sao_Paulo", "2018-11-04", "2018-11-04T03:00:00Z"),
            ("Pacific/Apia", "2011-12-30", "2011-12-30T10:00:00Z"),
            ("America/Havana", "2020-11-01", "2020-11-01T04:00:00Z"),
        ];

        let target_tz: Option<Arc<str>> = Some("UTC".into());
        for (tz, date_str, expected_utc) in cases {
            let dates: ArrayRef = Arc::new(Date32Array::from(vec![Some(day(date_str)), None]));
            let result = cast_date_to_timestamp(
                &dates,
                &SparkCastOptions::new(EvalMode::Legacy, tz),
                &target_tz,
            )
            .unwrap();
            let ts = result.as_primitive::<TimestampMicrosecondType>();
            assert_eq!(
                ts.value(0),
                utc_micros(expected_utc),
                "tz={tz}, date={date_str}"
            );
            assert!(ts.is_null(1), "tz={tz}, null preserved");
        }

        let min_day = Date32Type::from_naive_date(NaiveDate::MIN);
        for (tz, expected_secs) in [
            ("+05:30", -8_334_601_248_600i64),
            ("Asia/Kolkata", -8_334_601_250_008i64),
        ] {
            let dates: ArrayRef = Arc::new(Date32Array::from(vec![Some(min_day), None]));
            let result = cast_date_to_timestamp(
                &dates,
                &SparkCastOptions::new(EvalMode::Legacy, tz),
                &target_tz,
            )
            .unwrap();
            let ts = result.as_primitive::<TimestampMicrosecondType>();
            assert_eq!(
                ts.value(0),
                expected_secs * MICROS_PER_SECOND,
                "NaiveDate::MIN, tz={tz}"
            );
            assert!(ts.is_null(1), "NaiveDate::MIN, tz={tz}, null preserved");
        }
    }

    #[test]
    fn test_cast_date_to_timestamp_ntz() {
        use crate::EvalMode;
        use arrow::array::Date32Array;
        use arrow::array::{Array, ArrayRef};
        use arrow::datatypes::TimestampMicrosecondType;

        // For NTZ, result is always days * 86_400_000_000 regardless of session TZ
        let dates: ArrayRef = Arc::new(Date32Array::from(vec![
            Some(0),     // 1970-01-01
            Some(1),     // 1970-01-02
            Some(-1),    // 1969-12-31
            Some(19723), // 2024-01-01
            None,
            Some(106_751_991), // largest day count representable in microseconds
            Some(-106_751_991),
        ]));

        // NTZ target: no timezone annotation
        let ntz_target: Option<Arc<str>> = None;

        // session TZ should be ignored for NTZ
        for tz in &[
            "UTC",
            "America/Los_Angeles",
            "America/New_York",
            "Asia/Kolkata",
        ] {
            let result = cast_date_to_timestamp(
                &dates,
                &SparkCastOptions::new(EvalMode::Legacy, tz),
                &ntz_target,
            )
            .unwrap();
            let ts = result.as_primitive::<TimestampMicrosecondType>();
            // values are pure arithmetic regardless of session TZ
            assert_eq!(ts.value(0), 0, "epoch, tz={tz}");
            assert_eq!(ts.value(1), 86_400_000_000i64, "day+1, tz={tz}");
            assert_eq!(ts.value(2), -86_400_000_000i64, "day-1, tz={tz}");
            assert_eq!(
                ts.value(3),
                19723i64 * 86_400_000_000i64,
                "2024-01-01, tz={tz}"
            );
            assert!(ts.is_null(4), "null, tz={tz}");
            assert_eq!(ts.value(5), 106_751_991i64 * 86_400_000_000);
            assert_eq!(ts.value(6), -106_751_991i64 * 86_400_000_000);
            // output array has no timezone annotation
            assert_eq!(ts.timezone(), None, "no tz annotation, tz={tz}");
        }

        for day in [106_751_992, -106_751_992, i32::MIN, i32::MAX] {
            let dates: ArrayRef = Arc::new(Date32Array::from(vec![None, Some(day)]));
            assert!(
                cast_date_to_timestamp(
                    &dates,
                    &SparkCastOptions::new(EvalMode::Legacy, "UTC"),
                    &ntz_target,
                )
                .is_err(),
                "day={day}"
            );
        }
    }

    #[test]
    fn test_spark_cast_date_to_timestamp_ntz_modes() {
        use crate::spark_cast;
        use arrow::array::{Date32Array, TimestampMicrosecondArray};
        use datafusion::common::ScalarValue;
        use datafusion::logical_expr::ColumnarValue;

        let target = DataType::Timestamp(TimeUnit::Microsecond, None);
        let days = vec![
            Some(0),
            Some(106_751_992),
            None,
            Some(-1),
            Some(-106_751_992),
        ];
        for mode in [EvalMode::Legacy, EvalMode::Ansi, EvalMode::Try] {
            let options = SparkCastOptions::new(mode, "America/Los_Angeles");
            let result = spark_cast(
                ColumnarValue::Array(Arc::new(Date32Array::from(days.clone()))),
                &target,
                &options,
            );
            if mode == EvalMode::Try {
                let ColumnarValue::Array(actual) = result.unwrap() else {
                    panic!("expected array");
                };
                let expected = TimestampMicrosecondArray::from(vec![
                    Some(0),
                    None,
                    None,
                    Some(-86_400_000_000),
                    None,
                ]);
                assert_eq!(actual.as_ref(), &expected);
            } else {
                assert!(result.is_err(), "mode={mode:?}");
            }

            for day in &days {
                let result = spark_cast(
                    ColumnarValue::Scalar(ScalarValue::Date32(*day)),
                    &target,
                    &options,
                );
                let micros = day.and_then(|d| i64::from(d).checked_mul(86_400_000_000));
                if day.is_some() && micros.is_none() && mode != EvalMode::Try {
                    assert!(result.is_err(), "mode={mode:?}, day={day:?}");
                } else {
                    let ColumnarValue::Scalar(actual) = result.unwrap() else {
                        panic!("expected scalar");
                    };
                    assert_eq!(actual, ScalarValue::TimestampMicrosecond(micros, None));
                }
            }
        }
    }
}
