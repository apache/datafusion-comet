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

//! Timezone rules past the end of chrono-tz's transition table.
//!
//! chrono-tz lists every offset transition explicitly and stops in 2099. After that it keeps the
//! last offset forever, while Spark's `java.time` keeps applying the zone's yearly rules.
//!
//! From March 2088 every zone in the table either repeats the same rules each year or never
//! changes again. Each rule is a weekday on or after a fixed date between March and November, so
//! counting years from March 1, the transitions in a year depend only on the weekday it starts on.
//! A later timestamp can therefore be moved back by whole days to a year inside the table that
//! starts on the same weekday, resolved there, and moved forward again by the same amount.

use arrow::array::timezone::Tz as ArrowTz;
use arrow::array::types::ArrowTemporalType;
use arrow::array::{Array, ArrayRef, AsArray, TimestampMicrosecondArray};
use arrow::compute::try_binary;
use arrow::datatypes::{ArrowNativeTypeOp, DataType, TimeUnit};
use arrow::error::ArrowError;
use arrow::temporal_conversions::as_datetime;
use chrono::{
    DateTime, Datelike, Duration, LocalResult, NaiveDate, NaiveDateTime, NaiveTime, TimeZone,
};
use datafusion_comet_common::{civil_from_days, days_from_civil};
use std::str::FromStr;
use std::sync::Arc;

const MICROS_PER_DAY: i64 = 86_400_000_000;

/// The first year the table does not cover.
const FIRST_UNCOVERED_YEAR: i32 = 2100;

/// 2100-01-01T00:00:00Z.
const FIRST_UNCOVERED_MICROS: i64 = 4_102_444_800_000_000;

/// The first March 1 from which every zone follows its final rules. Asia/Gaza and
/// Africa/Casablanca have one-off transitions around Ramadan until 2087.
const FIRST_SETTLED_YEAR: i64 = 2088;

/// Years from `FIRST_SETTLED_YEAR` on, indexed by the number of weekdays between their March 1 and
/// the first settled one.
const SETTLED_YEARS: [i64; 7] = [2088, 2089, 2090, 2091, 2097, 2092, 2093];

/// The number of days to move a date past the table back by, for a date in days since the epoch.
fn days_past_table(epoch_day: i64) -> i64 {
    let (year, month, _) = civil_from_days(epoch_day);
    let march_1 = days_from_civil(if month < 3 { year - 1 } else { year }, 3, 1);
    let weekday = (march_1 - days_from_civil(FIRST_SETTLED_YEAR, 3, 1)).rem_euclid(7);
    march_1 - days_from_civil(SETTLED_YEARS[weekday as usize], 3, 1)
}

/// The number of microseconds to move a timestamp back by, which is zero inside the table.
fn micros_past_table(micros: i64) -> i64 {
    if micros < FIRST_UNCOVERED_MICROS {
        0
    } else {
        days_past_table(micros / MICROS_PER_DAY) * MICROS_PER_DAY
    }
}

fn move_into_table(datetime: &NaiveDateTime) -> NaiveDateTime {
    if datetime.year() < FIRST_UNCOVERED_YEAR {
        return *datetime;
    }
    let epoch_day = datetime.and_utc().timestamp_micros() / MICROS_PER_DAY;
    *datetime - Duration::days(days_past_table(epoch_day))
}

/// Moves timestamps past the table into it, for a kernel that resolves timezones with arrow's
/// [`ArrowTz`]. Time of day and offset are unchanged. Returns `None` if the table already covers
/// every value.
pub(crate) fn move_timestamps_into_table(
    array: &TimestampMicrosecondArray,
) -> Option<TimestampMicrosecondArray> {
    if array.values().iter().all(|v| *v < FIRST_UNCOVERED_MICROS) {
        return None;
    }
    let moved: TimestampMicrosecondArray = array.unary(|micros| micros - micros_past_table(micros));
    Some(moved.with_timezone_opt(array.timezone()))
}

/// [`move_timestamps_into_table`] for a microsecond timestamp array that may be a dictionary. Any
/// other array is returned unchanged.
pub(crate) fn move_array_into_table(array: ArrayRef) -> ArrayRef {
    match array.data_type() {
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            match move_timestamps_into_table(array.as_primitive()) {
                Some(moved) => Arc::new(moved),
                None => array,
            }
        }
        DataType::Dictionary(_, _) => {
            let dictionary = array.as_any_dictionary();
            dictionary.with_values(move_array_into_table(Arc::clone(dictionary.values())))
        }
        _ => array,
    }
}

/// Undoes [`move_timestamps_into_table`]: moves each value of `result` forward by the amount its
/// row in `original` was moved back.
pub(crate) fn move_timestamps_out_of_table(
    result: &TimestampMicrosecondArray,
    original: &TimestampMicrosecondArray,
) -> Result<TimestampMicrosecondArray, ArrowError> {
    let moved: TimestampMicrosecondArray = try_binary(result, original, |value, original| {
        value.add_checked(micros_past_table(original))
    })?;
    Ok(moved.with_timezone_opt(result.timezone()))
}

/// Arrow's timezone, except that daylight saving rules keep applying after the table ends, as
/// they do in `java.time`.
#[derive(Debug, Copy, Clone)]
pub(crate) struct Tz(ArrowTz);

impl FromStr for Tz {
    type Err = ArrowError;

    fn from_str(tz: &str) -> Result<Self, Self::Err> {
        tz.parse().map(Self)
    }
}

impl TimeZone for Tz {
    type Offset = <ArrowTz as TimeZone>::Offset;

    fn from_offset(offset: &Self::Offset) -> Self {
        Self(ArrowTz::from_offset(offset))
    }

    fn offset_from_local_date(&self, local: &NaiveDate) -> LocalResult<Self::Offset> {
        let local = move_into_table(&local.and_time(NaiveTime::MIN));
        #[allow(deprecated)]
        self.0.offset_from_local_date(&local.date())
    }

    fn offset_from_local_datetime(&self, local: &NaiveDateTime) -> LocalResult<Self::Offset> {
        self.0.offset_from_local_datetime(&move_into_table(local))
    }

    fn offset_from_utc_date(&self, utc: &NaiveDate) -> Self::Offset {
        let utc = move_into_table(&utc.and_time(NaiveTime::MIN));
        #[allow(deprecated)]
        self.0.offset_from_utc_date(&utc.date())
    }

    fn offset_from_utc_datetime(&self, utc: &NaiveDateTime) -> Self::Offset {
        self.0.offset_from_utc_datetime(&move_into_table(utc))
    }
}

/// `arrow::temporal_conversions::as_datetime_with_timezone` for [`Tz`].
pub(crate) fn as_datetime_with_timezone<T: ArrowTemporalType>(
    value: i64,
    tz: Tz,
) -> Option<DateTime<Tz>> {
    as_datetime::<T>(value).map(|utc| tz.from_utc_datetime(&utc))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{spark_cast, EvalMode, SparkCastOptions, SparkHour};
    use arrow::array::{Int32Array, StringArray};
    use arrow::datatypes::Field;
    use chrono::Offset;
    use datafusion::config::ConfigOptions;
    use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl};

    /// One zone for each distinct set of rules in the table, and zones with none.
    const ZONES: [&str; 40] = [
        "Africa/Cairo",
        "Africa/Casablanca",
        "America/Adak",
        "America/Anchorage",
        "America/Asuncion",
        "America/Chicago",
        "America/Denver",
        "America/Halifax",
        "America/Havana",
        "America/Los_Angeles",
        "America/Miquelon",
        "America/New_York",
        "America/Nuuk",
        "America/Phoenix",
        "America/Santiago",
        "America/Sao_Paulo",
        "America/St_Johns",
        "Antarctica/Troll",
        "Asia/Beirut",
        "Asia/Gaza",
        "Asia/Jerusalem",
        "Asia/Kolkata",
        "Asia/Tokyo",
        "Atlantic/Azores",
        "Australia/Adelaide",
        "Australia/Lord_Howe",
        "Australia/Sydney",
        "Europe/Berlin",
        "Europe/Chisinau",
        "Europe/Dublin",
        "Europe/Istanbul",
        "Europe/Kyiv",
        "Europe/London",
        "Pacific/Apia",
        "Pacific/Auckland",
        "Pacific/Chatham",
        "Pacific/Easter",
        "Pacific/Norfolk",
        "UTC",
        "+05:30",
    ];

    fn local(value: &str) -> i64 {
        NaiveDateTime::parse_from_str(value, "%Y-%m-%d %H:%M:%S")
            .unwrap()
            .and_utc()
            .timestamp_micros()
    }

    fn instant(value: &str) -> i64 {
        DateTime::parse_from_rfc3339(value)
            .unwrap()
            .timestamp_micros()
    }

    fn utc_timestamps(values: Vec<i64>) -> ArrayRef {
        Arc::new(TimestampMicrosecondArray::from(values).with_timezone("UTC"))
    }

    fn cast(array: &ArrayRef, to: DataType, timezone: &str) -> ArrayRef {
        spark_cast(
            ColumnarValue::Array(Arc::clone(array)),
            &to,
            &SparkCastOptions::new(EvalMode::Legacy, timezone),
        )
        .unwrap()
        .to_array(array.len())
        .unwrap()
    }

    /// The assumption the module rests on, which a new chrono-tz release could break: resolving a
    /// date in the settled part of the table through any other settled year gives the same offset.
    #[test]
    fn settled_years_follow_the_final_rules() {
        let start = days_from_civil(FIRST_SETTLED_YEAR, 3, 1);
        // The table's last transitions are in 2099, so it is still right in February 2100.
        let end = days_from_civil(2100, 3, 1);
        for zone in ZONES {
            let tz: ArrowTz = zone.parse().unwrap();
            let offset = |seconds: i64| {
                let utc = DateTime::from_timestamp(seconds, 0).unwrap().naive_utc();
                tz.offset_from_utc_datetime(&utc).fix().local_minus_utc()
            };
            for day in start..end {
                let moved = day - days_past_table(day);
                assert_eq!((day - moved) % 7, 0);
                let changes = offset(day * 86_400) != offset((day + 1) * 86_400);
                for second in (0..86_400).step_by(if changes { 900 } else { 43_200 }) {
                    assert_eq!(
                        offset(day * 86_400 + second),
                        offset(moved * 86_400 + second),
                        "{zone} day {day} second {second}"
                    );
                }
            }
        }
    }

    #[test]
    fn covered_timestamps_use_the_table_directly() {
        let last = instant("2099-12-31T23:59:59Z");
        for micros in [i64::MIN, -1, 0, last, FIRST_UNCOVERED_MICROS - 1] {
            assert_eq!(micros_past_table(micros), 0);
        }
        let covered = TimestampMicrosecondArray::from(vec![Some(i64::MIN), None, Some(last)]);
        assert!(move_timestamps_into_table(&covered).is_none());

        assert_eq!(
            instant("2100-01-01T00:00:00Z"),
            FIRST_UNCOVERED_MICROS,
            "the constants agree"
        );
        assert_eq!(
            move_into_table(&NaiveDateTime::MAX).time(),
            NaiveDateTime::MAX.time()
        );
        assert_ne!(micros_past_table(i64::MAX), 0);
    }

    #[test]
    fn moving_out_of_the_table_undoes_moving_in() {
        let values = TimestampMicrosecondArray::from(vec![
            Some(0),
            None,
            Some(FIRST_UNCOVERED_MICROS),
            Some(instant("9999-07-01T12:34:56Z")),
            Some(i64::MAX),
        ])
        .with_timezone("UTC");
        let moved = move_timestamps_into_table(&values).unwrap();
        assert!(moved.iter().flatten().all(|v| v < FIRST_UNCOVERED_MICROS));
        assert_eq!(
            move_timestamps_out_of_table(&moved, &values).unwrap(),
            values
        );
    }

    /// Local times and instants from `java.time` with the same IANA database version (2025b).
    #[test]
    fn far_future_conversions_match_java() {
        for (zone, local_time, instant_time) in [
            (
                "America/Los_Angeles",
                "2099-07-01 12:00:00",
                "2099-07-01T19:00:00Z",
            ),
            (
                "America/Los_Angeles",
                "2100-01-01 12:00:00",
                "2100-01-01T20:00:00Z",
            ),
            (
                "America/Los_Angeles",
                "2100-03-14 01:59:59",
                "2100-03-14T09:59:59Z",
            ),
            (
                "America/Los_Angeles",
                "2100-03-14 03:00:00",
                "2100-03-14T10:00:00Z",
            ),
            (
                "America/Los_Angeles",
                "2100-07-01 12:00:00",
                "2100-07-01T19:00:00Z",
            ),
            (
                "America/Los_Angeles",
                "2300-11-04 00:59:59",
                "2300-11-04T07:59:59Z",
            ),
            (
                "America/Los_Angeles",
                "2300-11-04 02:00:00",
                "2300-11-04T10:00:00Z",
            ),
            (
                "America/Los_Angeles",
                "9999-07-01 12:00:00",
                "9999-07-01T19:00:00Z",
            ),
            (
                "Europe/Berlin",
                "2100-03-28 03:00:00",
                "2100-03-28T01:00:00Z",
            ),
            (
                "Europe/Berlin",
                "2300-07-01 12:00:00",
                "2300-07-01T10:00:00Z",
            ),
            (
                "Europe/Berlin",
                "9999-01-01 12:00:00",
                "9999-01-01T11:00:00Z",
            ),
            (
                "Australia/Sydney",
                "2100-01-01 12:00:00",
                "2100-01-01T01:00:00Z",
            ),
            (
                "Australia/Sydney",
                "2100-07-01 12:00:00",
                "2100-07-01T02:00:00Z",
            ),
            (
                "Australia/Sydney",
                "2300-10-07 03:00:00",
                "2300-10-06T16:00:00Z",
            ),
            (
                "Australia/Sydney",
                "9999-07-01 12:00:00",
                "9999-07-01T02:00:00Z",
            ),
            (
                "Australia/Lord_Howe",
                "2300-10-07 02:30:00",
                "2300-10-06T15:30:00Z",
            ),
            (
                "America/Santiago",
                "2300-09-02 01:00:00",
                "2300-09-02T04:00:00Z",
            ),
            // Gaza's Ramadan transitions end in 2087, so earlier years must not be reused.
            ("Asia/Gaza", "2100-07-01 12:00:00", "2100-07-01T09:00:00Z"),
            ("Asia/Gaza", "2300-10-27 02:00:00", "2300-10-27T00:00:00Z"),
            (
                "Africa/Casablanca",
                "2300-07-01 12:00:00",
                "2300-07-01T11:00:00Z",
            ),
            ("Asia/Tokyo", "9999-07-01 12:00:00", "9999-07-01T03:00:00Z"),
        ] {
            let case = format!("{zone} {local_time}");
            let timestamps = utc_timestamps(vec![instant(instant_time)]);
            let locals: ArrayRef =
                Arc::new(TimestampMicrosecondArray::from(vec![local(local_time)]));
            let strings: ArrayRef = Arc::new(StringArray::from(vec![local_time]));
            let utc = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));

            assert_eq!(
                &cast(&timestamps, locals.data_type().clone(), zone),
                &locals,
                "{case}"
            );
            assert_eq!(&cast(&timestamps, DataType::Utf8, zone), &strings, "{case}");
            assert_eq!(&cast(&locals, utc.clone(), zone), &timestamps, "{case}");
            assert_eq!(&cast(&strings, utc, zone), &timestamps, "{case}");
        }
    }

    #[test]
    fn far_future_gaps_and_overlaps_match_java() {
        let tz: Tz = "America/Los_Angeles".parse().unwrap();
        let resolve = |value: &str| {
            let value = NaiveDateTime::parse_from_str(value, "%Y-%m-%d %H:%M:%S").unwrap();
            crate::utils::resolve_local_datetime(&tz, value).timestamp_micros()
        };
        // A gap moves forward by its length, and an overlap takes the earlier offset.
        assert_eq!(
            resolve("2300-03-11 02:30:00"),
            instant("2300-03-11T10:30:00Z")
        );
        assert_eq!(
            resolve("2300-11-04 01:30:00"),
            instant("2300-11-04T08:30:00Z")
        );
    }

    /// Years past chrono's range take a separate path in the string parser.
    #[test]
    fn strings_past_chrono_range_match_java() {
        for (zone, value, seconds) in [
            (
                "America/Los_Angeles",
                "+270000-01-01 12:00:00",
                8_458_209_892_800_i64,
            ),
            (
                "America/Los_Angeles",
                "+270000-07-01 12:00:00",
                8_458_225_614_000,
            ),
            (
                "Australia/Sydney",
                "+270000-01-01 12:00:00",
                8_458_209_824_400,
            ),
            (
                "Australia/Sydney",
                "+270000-07-01 12:00:00",
                8_458_225_552_800,
            ),
        ] {
            let strings: ArrayRef = Arc::new(StringArray::from(vec![value]));
            let utc = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
            let expected = utc_timestamps(vec![seconds * 1_000_000]);
            assert_eq!(&cast(&strings, utc, zone), &expected, "{zone} {value}");
        }
    }

    #[test]
    fn hour_of_far_future_timestamps_matches_java() {
        let hour = |array: ArrayRef| {
            let number_rows = array.len();
            let args = ScalarFunctionArgs {
                arg_fields: vec![Arc::new(Field::new("ts", array.data_type().clone(), true))],
                args: vec![ColumnarValue::Array(array)],
                number_rows,
                return_field: Arc::new(Field::new("hour", DataType::Int32, true)),
                config_options: Arc::new(ConfigOptions::default()),
            };
            SparkHour::new("America/Los_Angeles".to_string())
                .invoke_with_args(args)
                .unwrap()
                .to_array(number_rows)
                .unwrap()
        };
        let timestamps = utc_timestamps(vec![
            instant("2024-07-01T19:00:00Z"),
            instant("2300-01-01T20:00:00Z"),
            instant("2300-07-01T19:00:00Z"),
        ]);
        let expected: ArrayRef = Arc::new(Int32Array::from(vec![12, 12, 12]));
        assert_eq!(&hour(Arc::clone(&timestamps)), &expected);

        let keys = Int32Array::from(vec![2, 0, 1]);
        let dictionary: ArrayRef = Arc::new(arrow::array::DictionaryArray::new(keys, timestamps));
        let hours = hour(dictionary);
        assert_eq!(hours.as_any_dictionary().values(), &expected);
    }
}
