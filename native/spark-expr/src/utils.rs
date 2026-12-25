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

use arrow::datatypes::{
    DataType, TimeUnit, MAX_DECIMAL128_FOR_EACH_PRECISION, MIN_DECIMAL128_FOR_EACH_PRECISION,
};
use arrow::{
    array::{
        cast::as_primitive_array,
        types::{Int32Type, TimestampMicrosecondType},
        BooleanBufferBuilder,
    },
    buffer::BooleanBuffer,
};
use datafusion::logical_expr::EmitTo;
use std::sync::Arc;

use arrow::array::timezone::Tz;
use arrow::array::types::TimestampMillisecondType;
use arrow::error::ArrowError;
use arrow::{
    array::{as_dictionary_array, Array, ArrayRef, PrimitiveArray},
    temporal_conversions::as_datetime,
};
use chrono::{DateTime, Datelike, LocalResult, NaiveDateTime, Offset, TimeZone};

/// Preprocesses input arrays to add timezone information from Spark to Arrow array datatype or
/// to apply timezone offset.
//
//  We consider the following cases:
//
//  | --------------------- | ------------ | ----------------- | -------------------------------- |
//  | Conversion            | Input array  | Timezone          | Output array                     |
//  | --------------------- | ------------ | ----------------- | -------------------------------- |
//  | Timestamp ->          | Array in UTC | Timezone of input | A timestamp with the timezone    |
//  |  Utf8 or Date32       |              |                   | offset applied and timezone      |
//  |                       |              |                   | removed                          |
//  | --------------------- | ------------ | ----------------- | -------------------------------- |
//  | Timestamp ->          | Array in UTC | Timezone of input | Same as input array              |
//  |  Timestamp  w/Timezone|              |                   |                                  |
//  | --------------------- | ------------ | ----------------- | -------------------------------- |
//  | Timestamp_ntz ->      | Array in     | Timezone of input | Same as input array              |
//  |   Utf8 or Date32      | timezone     |                   |                                  |
//  |                       | session local|                   |                                  |
//  |                       | timezone     |                   |                                  |
//  | --------------------- | ------------ | ----------------- | -------------------------------- |
//  | Timestamp_ntz ->      | Array in     | Timezone of input |  Array in UTC and timezone       |
//  |  Timestamp w/Timezone | session local|                   |  specified in input              |
//  |                       | timezone     |                   |                                  |
//  | --------------------- | ------------ | ----------------- | -------------------------------- |
//  | Timestamp(_ntz) ->    |                                                                     |
//  |        Any other type |              Not Supported                                          |
//  | --------------------- | ------------ | ----------------- | -------------------------------- |
//
pub fn array_with_timezone(
    array: ArrayRef,
    timezone: String,
    to_type: Option<&DataType>,
) -> Result<ArrayRef, ArrowError> {
    match array.data_type() {
        DataType::Timestamp(TimeUnit::Millisecond, None) => {
            require_timezone(&timezone)?;
            match to_type {
                Some(DataType::Utf8) | Some(DataType::Date32) => Ok(array),
                Some(DataType::Timestamp(_, Some(target_tz))) => {
                    // Interpret NTZ as local time in session TZ; annotate output with target TZ
                    // so the result has the exact annotation the caller expects.
                    timestamp_ntz_to_timestamp(array, timezone.as_str(), Some(target_tz.as_ref()))
                }
                _ => {
                    // Not supported
                    Err(ArrowError::CastError(format!(
                        "Cannot convert from {:?} to {:?}",
                        array.data_type(),
                        to_type.unwrap()
                    )))
                }
            }
        }
        DataType::Timestamp(TimeUnit::Microsecond, None) => {
            require_timezone(&timezone)?;
            match to_type {
                Some(DataType::Utf8) | Some(DataType::Date32) => Ok(array),
                Some(DataType::Timestamp(_, Some(target_tz))) => {
                    timestamp_ntz_to_timestamp(array, timezone.as_str(), Some(target_tz.as_ref()))
                }
                _ => {
                    // Not supported
                    Err(ArrowError::CastError(format!(
                        "Cannot convert from {:?} to {:?}",
                        array.data_type(),
                        to_type.unwrap()
                    )))
                }
            }
        }
        DataType::Timestamp(_, None) => {
            require_timezone(&timezone)?;
            match to_type {
                Some(DataType::Utf8) | Some(DataType::Date32) => Ok(array),
                Some(DataType::Timestamp(_, Some(target_tz))) => {
                    timestamp_ntz_to_timestamp(array, timezone.as_str(), Some(target_tz.as_ref()))
                }
                _ => {
                    // Not supported
                    Err(ArrowError::CastError(format!(
                        "Cannot convert from {:?} to {:?}",
                        array.data_type(),
                        to_type.unwrap()
                    )))
                }
            }
        }
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => {
            require_timezone(&timezone)?;
            let array = as_primitive_array::<TimestampMicrosecondType>(&array);
            let array_with_timezone = array.clone().with_timezone(timezone.clone());
            let array = Arc::new(array_with_timezone) as ArrayRef;
            match to_type {
                Some(DataType::Utf8) | Some(DataType::Date32) => {
                    pre_timestamp_cast(array, timezone)
                }
                _ => Ok(array),
            }
        }
        DataType::Timestamp(TimeUnit::Millisecond, Some(_)) => {
            require_timezone(&timezone)?;
            let array = as_primitive_array::<TimestampMillisecondType>(&array);
            let array_with_timezone = array.clone().with_timezone(timezone.clone());
            let array = Arc::new(array_with_timezone) as ArrayRef;
            match to_type {
                Some(DataType::Utf8) | Some(DataType::Date32) => {
                    pre_timestamp_cast(array, timezone)
                }
                _ => Ok(array),
            }
        }
        DataType::Dictionary(_, value_type)
            if matches!(value_type.as_ref(), &DataType::Timestamp(_, _)) =>
        {
            let dict = as_dictionary_array::<Int32Type>(&array);
            let array = as_primitive_array::<TimestampMicrosecondType>(dict.values());
            let array_with_timezone =
                array_with_timezone(Arc::new(array.clone()) as ArrayRef, timezone, to_type)?;
            let dict = dict.with_values(array_with_timezone);
            Ok(Arc::new(dict))
        }
        _ => Ok(array),
    }
}

/// Converting a timestamp needs the session timezone. An empty one means the caller built the
/// conversion without it, which is reported as an error rather than a panic.
fn require_timezone(timezone: &str) -> Result<(), ArrowError> {
    if timezone.is_empty() {
        return Err(ArrowError::InvalidArgumentError(
            "Converting a timestamp requires a timezone, but none was given".to_string(),
        ));
    }
    Ok(())
}

fn datetime_cast_err(value: i64) -> ArrowError {
    ArrowError::CastError(format!(
        "Cannot convert TimestampMicrosecondType {value} to datetime. Comet only supports dates between Jan 1, 262145 BCE and Dec 31, 262143 CE",
    ))
}

/// Resolves a local datetime in the given timezone to an absolute DateTime,
/// handling DST ambiguity and spring-forward gaps.
/// Parameters:
///     tz - timezone used to interpret local_datetime
///     local_datetime - a naive local datetime to resolve
pub(crate) fn resolve_local_datetime(tz: &Tz, local_datetime: NaiveDateTime) -> DateTime<Tz> {
    match tz.from_local_datetime(&local_datetime) {
        LocalResult::Single(dt) => dt,
        LocalResult::Ambiguous(dt, _) => dt,
        LocalResult::None => {
            // Determine offset before time-change
            let probe = local_datetime - chrono::Duration::hours(3);
            let pre_offset = match tz.from_local_datetime(&probe) {
                LocalResult::Single(dt) => dt.offset().fix(),
                LocalResult::Ambiguous(dt, _) => dt.offset().fix(),
                LocalResult::None => {
                    // Cannot determine offset; fall back to UTC interpretation
                    return local_datetime.and_utc().with_timezone(tz);
                }
            };
            let offset_secs = pre_offset.local_minus_utc() as i64;

            let utc_naive = local_datetime - chrono::Duration::seconds(offset_secs);
            utc_naive.and_utc().with_timezone(tz)
        }
    }
}

/// Microseconds in one 400-year Gregorian cycle (146097 days). Calendars, weekdays and
/// therefore recurring time-zone rules repeat with this period.
const MICROS_PER_GREGORIAN_CYCLE: i64 = 146_097 * 86_400 * 1_000_000;
const MILLIS_PER_GREGORIAN_CYCLE: i64 = 146_097 * 86_400 * 1_000;

/// How many Gregorian cycles from the epoch a value outside chrono's year range
/// (-262144..=262143) is moved to before its offset is looked up. 600 cycles is 240,000 years,
/// inside chrono's range on both sides of 1970.
const IN_RANGE_CYCLES: u64 = 600;

/// Year used for offset lookups when the wall time is outside chrono's year range.
///
/// `chrono-tz` stops applying DST transitions after about 2099, while Spark/`java.time`
/// keep applying the last zone rules forever. Looking the offset up at year 2000 (inside
/// that window, and a leap year so 29 February stays valid) matches Spark for far-future
/// and far-past seasonal zones. Looking it up at the cycle-shifted year (~±240000) would
/// silently use standard time only and disagree with Spark by an hour on summer dates.
const TZ_RULE_LOOKUP_YEAR: i32 = 2000;

/// Same local month/day/time as `local`, but in [`TZ_RULE_LOOKUP_YEAR`].
fn project_to_tz_rule_year(local: NaiveDateTime) -> NaiveDateTime {
    let date = local.date();
    // 2000 is a leap year, so every month/day chrono can represent (including 29 Feb) maps.
    let projected = date
        .with_year(TZ_RULE_LOOKUP_YEAR)
        .expect("TZ_RULE_LOOKUP_YEAR accepts every chrono month/day");
    projected.and_time(local.time())
}

/// Converts a local (timestamp without time zone) value to UTC.
///
/// Spark (`java.time`) handles the whole `i64` range, while chrono only represents years
/// -262144 to 262143. For a value outside chrono's range, the wall time is moved towards
/// the epoch by whole 400-year cycles until chrono can represent it, then the offset is
/// looked up at the same month/day/time in [`TZ_RULE_LOOKUP_YEAR`] (see that constant)
/// and applied to the original value. The number of cycles comes from the value, so this
/// covers the whole `i64` range for both microseconds and milliseconds.
/// Overflowing `i64` while applying the offset raises `long overflow`, as Spark does.
fn local_to_utc(
    value: i64,
    unit_per_cycle: i64,
    to_local: impl Fn(i64) -> Option<NaiveDateTime>,
    to_utc: impl Fn(NaiveDateTime) -> i64,
    wall_as_epoch: impl Fn(NaiveDateTime) -> i64,
) -> Result<i64, ArrowError> {
    if let Some(local_datetime) = to_local(value) {
        return Ok(to_utc(local_datetime));
    }
    let shifted = shift_towards_epoch(value, unit_per_cycle);
    let local_datetime = to_local(shifted).ok_or_else(|| datetime_cast_err(value))?;
    let lookup = project_to_tz_rule_year(local_datetime);
    let offset = wall_as_epoch(lookup) - to_utc(lookup);
    value
        .checked_sub(offset)
        .ok_or_else(|| ArrowError::ComputeError("long overflow".to_string()))
}

/// Moves `value` towards the epoch by whole Gregorian cycles so that it ends up
/// `IN_RANGE_CYCLES` cycles from the epoch (plus the remainder within a cycle), on the same
/// side. The shift is at most `|value|`, so it cannot overflow.
fn shift_towards_epoch(value: i64, unit_per_cycle: i64) -> i64 {
    let cycles = (value.unsigned_abs() / unit_per_cycle as u64).saturating_sub(IN_RANGE_CYCLES);
    // `cycles * unit_per_cycle <= |value|`, which fits in `u64`, and the subtraction or
    // addition below keeps the result between 0 and `value`.
    let shift = cycles * unit_per_cycle as u64;
    if value > 0 {
        value - shift as i64
    } else {
        (value as i128 + shift as i128) as i64
    }
}

/// Takes in a Timestamp(Microsecond, None) array and a timezone id, and returns
/// a Timestamp(Microsecond, Some<_>) array.
/// The understanding is that the input array has time in the timezone specified in the second
/// argument.
/// Parameters:
///     array - input array of timestamp without timezone
///     tz - timezone of the values in the input array
///     to_timezone - timezone to change the input values to
pub(crate) fn timestamp_ntz_to_timestamp(
    array: ArrayRef,
    tz: &str,
    to_timezone: Option<&str>,
) -> Result<ArrayRef, ArrowError> {
    match array.data_type() {
        DataType::Timestamp(TimeUnit::Microsecond, None) => {
            let array = as_primitive_array::<TimestampMicrosecondType>(&array);
            let tz: Tz = tz.parse()?;
            let array: PrimitiveArray<TimestampMicrosecondType> = array.try_unary(|value| {
                local_to_utc(
                    value,
                    MICROS_PER_GREGORIAN_CYCLE,
                    as_datetime::<TimestampMicrosecondType>,
                    |local_datetime| resolve_local_datetime(&tz, local_datetime).timestamp_micros(),
                    |wall| wall.and_utc().timestamp_micros(),
                )
            })?;
            let array_with_tz = if let Some(to_tz) = to_timezone {
                array.with_timezone(to_tz)
            } else {
                array
            };
            Ok(Arc::new(array_with_tz))
        }
        DataType::Timestamp(TimeUnit::Millisecond, None) => {
            let array = as_primitive_array::<TimestampMillisecondType>(&array);
            let tz: Tz = tz.parse()?;
            let array: PrimitiveArray<TimestampMillisecondType> = array.try_unary(|value| {
                local_to_utc(
                    value,
                    MILLIS_PER_GREGORIAN_CYCLE,
                    as_datetime::<TimestampMillisecondType>,
                    |local_datetime| resolve_local_datetime(&tz, local_datetime).timestamp_millis(),
                    |wall| wall.and_utc().timestamp_millis(),
                )
            })?;
            let array_with_tz = if let Some(to_tz) = to_timezone {
                array.with_timezone(to_tz)
            } else {
                array
            };
            Ok(Arc::new(array_with_tz))
        }
        _ => Ok(array),
    }
}

/// Converts a `Timestamp(Microsecond, Some(_))` array to `Timestamp(Microsecond, None)`
/// (TIMESTAMP_NTZ) by interpreting the UTC epoch value in the given session timezone and
/// storing the resulting local datetime as epoch-relative microseconds without a TZ annotation.
///
/// Matches Spark: `convertTz(ts, ZoneOffset.UTC, zoneId)`
pub(crate) fn cast_timestamp_to_ntz(
    array: ArrayRef,
    timezone: &str,
) -> Result<ArrayRef, ArrowError> {
    let tz: Tz = timezone.parse()?;
    match array.data_type() {
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => {
            let array = as_primitive_array::<TimestampMicrosecondType>(&array);
            let result: PrimitiveArray<TimestampMicrosecondType> = array.try_unary(|value| {
                as_datetime::<TimestampMicrosecondType>(value)
                    .ok_or_else(|| datetime_cast_err(value))
                    .map(|utc_naive| {
                        // Convert UTC naive datetime → local datetime in session TZ
                        let local_dt = tz.from_utc_datetime(&utc_naive);
                        // Re-encode as epoch-relative μs treating local time as UTC anchor.
                        // This produces the NTZ representation (no offset applied).
                        local_dt.naive_local().and_utc().timestamp_micros()
                    })
            })?;
            // No timezone annotation on output = TIMESTAMP_NTZ
            Ok(Arc::new(result))
        }
        _ => Err(ArrowError::CastError(format!(
            "cast_timestamp_to_ntz: unexpected input type {:?}",
            array.data_type()
        ))),
    }
}

/// This takes for special pre-casting cases of Spark. E.g., Timestamp to String.
fn pre_timestamp_cast(array: ArrayRef, timezone: String) -> Result<ArrayRef, ArrowError> {
    match array.data_type() {
        DataType::Timestamp(_, _) => {
            // Spark doesn't output timezone while casting timestamp to string, but arrow's cast
            // kernel does if timezone exists. So we need to apply offset of timezone to array
            // timestamp value and remove timezone from array datatype.
            let array = as_primitive_array::<TimestampMicrosecondType>(&array);

            let tz: Tz = timezone.parse()?;
            let array: PrimitiveArray<TimestampMicrosecondType> = array.try_unary(|value| {
                as_datetime::<TimestampMicrosecondType>(value)
                    .ok_or_else(|| datetime_cast_err(value))
                    .map(|datetime| {
                        let offset = tz.offset_from_utc_datetime(&datetime).fix();
                        let datetime = datetime + offset;
                        datetime.and_utc().timestamp_micros()
                    })
            })?;

            Ok(Arc::new(array))
        }
        _ => Ok(array),
    }
}

/// The values that `Decimal128Type::is_valid_decimal_precision` accepts for one precision, looked
/// up once so that a per-row check is two comparisons, with no precision guard or table lookup.
/// Arrow does not mark that method `#[inline]`, so release builds also call it out of line on
/// every row. See <https://github.com/apache/arrow-rs/issues/12326>.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Decimal128Bounds {
    min: i128,
    max: i128,
}

impl Decimal128Bounds {
    pub(crate) fn new(precision: u8) -> Self {
        match (
            MIN_DECIMAL128_FOR_EACH_PRECISION.get(precision as usize),
            MAX_DECIMAL128_FOR_EACH_PRECISION.get(precision as usize),
        ) {
            (Some(&min), Some(&max)) => Self { min, max },
            // No value fits a precision past Decimal128's maximum.
            _ => Self { min: 1, max: 0 },
        }
    }

    #[inline]
    pub(crate) fn contains(self, value: i128) -> bool {
        self.min <= value && value <= self.max
    }
}

/// Build a boolean buffer from the state and reset the state, based on the emit_to
/// strategy.
pub fn build_bool_state(state: &mut BooleanBufferBuilder, emit_to: &EmitTo) -> BooleanBuffer {
    let bool_state: BooleanBuffer = state.finish();

    match emit_to {
        EmitTo::All => bool_state,
        EmitTo::First(n) => {
            state.append_buffer(&bool_state.slice(*n, bool_state.len() - n));
            bool_state.slice(0, *n)
        }
    }
}

// These are borrowed from hashbrown crate:
//   https://github.com/rust-lang/hashbrown/blob/master/src/raw/mod.rs

// On stable we can use #[cold] to get a equivalent effect: this attributes
// suggests that the function is unlikely to be called
#[inline]
#[cold]
pub fn cold() {}

#[inline]
pub fn likely(b: bool) -> bool {
    if !b {
        cold();
    }
    b
}
#[inline]
pub fn unlikely(b: bool) -> bool {
    if b {
        cold();
    }
    b
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{TimestampMicrosecondArray, TimestampMillisecondArray};

    fn array_containing(local_datetime: &str) -> ArrayRef {
        let dt = NaiveDateTime::parse_from_str(local_datetime, "%Y-%m-%d %H:%M:%S").unwrap();
        let ts = dt.and_utc().timestamp_micros();
        Arc::new(TimestampMicrosecondArray::from(vec![ts]))
    }

    fn micros_for(datetime: &str) -> i64 {
        NaiveDateTime::parse_from_str(datetime, "%Y-%m-%d %H:%M:%S")
            .unwrap()
            .and_utc()
            .timestamp_micros()
    }

    #[test]
    fn test_build_bool_state() {
        let mut builder = BooleanBufferBuilder::new(0);
        builder.append_packed_range(0..16, &[0x42u8, 0x39u8]);

        let mut first_nine = BooleanBufferBuilder::new(0);
        first_nine.append_packed_range(0..9, &[0x42u8, 0x01u8]);
        let first_nine = first_nine.finish();
        let mut last = BooleanBufferBuilder::new(0);
        last.append_packed_range(0..7, &[0x1cu8]);
        let last = last.finish();

        assert_eq!(
            first_nine,
            build_bool_state(&mut builder, &EmitTo::First(9))
        );
        assert_eq!(last, build_bool_state(&mut builder, &EmitTo::All));
    }

    #[test]
    fn test_timestamp_ntz_to_timestamp_handles_non_existent_time() {
        let output = timestamp_ntz_to_timestamp(
            array_containing("2024-03-31 01:30:00"),
            "Europe/London",
            None,
        )
        .unwrap();

        assert_eq!(
            as_primitive_array::<TimestampMicrosecondType>(&output).value(0),
            micros_for("2024-03-31 01:30:00")
        );
    }

    #[test]
    fn test_timestamp_ntz_to_timestamp_handles_ambiguous_time() {
        let output = timestamp_ntz_to_timestamp(
            array_containing("2024-10-27 01:30:00"),
            "Europe/London",
            None,
        )
        .unwrap();

        assert_eq!(
            as_primitive_array::<TimestampMicrosecondType>(&output).value(0),
            micros_for("2024-10-27 00:30:00")
        );
    }

    fn ntz_micros(values: Vec<i64>) -> ArrayRef {
        Arc::new(TimestampMicrosecondArray::from(values))
    }

    #[test]
    fn test_timestamp_ntz_to_timestamp_handles_values_beyond_chrono_range() {
        // Spark converts the whole i64 range; chrono stops at years -262144 and 262143.
        let output =
            timestamp_ntz_to_timestamp(ntz_micros(vec![i64::MAX, i64::MIN, 0]), "UTC", None)
                .unwrap();
        let output = as_primitive_array::<TimestampMicrosecondType>(&output);
        assert_eq!(output.values(), &[i64::MAX, i64::MIN, 0]);

        // A fixed offset is applied unchanged: +02:00 local is two hours earlier in UTC.
        let two_hours = 2 * 3_600 * 1_000_000;
        let output =
            timestamp_ntz_to_timestamp(ntz_micros(vec![i64::MAX]), "+02:00", None).unwrap();
        assert_eq!(
            as_primitive_array::<TimestampMicrosecondType>(&output).value(0),
            i64::MAX - two_hours
        );
    }

    #[test]
    fn test_timestamp_ntz_to_timestamp_far_future_july_uses_dst_offset() {
        // Spark DateTimeUtils.convertTz for TIMESTAMP_NTZ '+280000-07-15 12:00:00' in
        // America/Los_Angeles uses PDT (-07:00). Looking the offset up at the cycle-shifted
        // year (~+242000) would use standard time (-08:00) because chrono-tz has no DST
        // transitions that far out; projecting into TZ_RULE_LOOKUP_YEAR keeps PDT.
        let local = 8_773_796_318_400_000_000i64;
        let spark_utc = 8_773_796_343_600_000_000i64; // local + 7h
        let wrong_std = 8_773_796_347_200_000_000i64; // local + 8h
        let output =
            timestamp_ntz_to_timestamp(ntz_micros(vec![local]), "America/Los_Angeles", None)
                .unwrap();
        let got = as_primitive_array::<TimestampMicrosecondType>(&output).value(0);
        assert_eq!(got, spark_utc);
        assert_ne!(got, wrong_std);
    }

    #[test]
    fn test_timestamp_ntz_to_timestamp_millis_cover_the_whole_i64_range() {
        // i64 milliseconds reach about year 292 million, far beyond any fixed shift.
        let input: ArrayRef =
            Arc::new(TimestampMillisecondArray::from(vec![i64::MAX, i64::MIN, 0]));
        let output = timestamp_ntz_to_timestamp(Arc::clone(&input), "UTC", None).unwrap();
        let output = as_primitive_array::<TimestampMillisecondType>(&output);
        assert_eq!(output.values(), &[i64::MAX, i64::MIN, 0]);

        let two_hours = 2 * 3_600 * 1_000;
        let input: ArrayRef = Arc::new(TimestampMillisecondArray::from(vec![i64::MAX]));
        let output = timestamp_ntz_to_timestamp(input, "+02:00", None).unwrap();
        assert_eq!(
            as_primitive_array::<TimestampMillisecondType>(&output).value(0),
            i64::MAX - two_hours
        );
    }

    #[test]
    fn test_shift_towards_epoch_lands_inside_chrono_range() {
        for (value, unit) in [
            (i64::MAX, MICROS_PER_GREGORIAN_CYCLE),
            (i64::MIN, MICROS_PER_GREGORIAN_CYCLE),
            (i64::MAX, MILLIS_PER_GREGORIAN_CYCLE),
            (i64::MIN, MILLIS_PER_GREGORIAN_CYCLE),
        ] {
            let shifted = shift_towards_epoch(value, unit);
            assert_eq!((value - shifted) % unit, 0);
            assert_eq!(shifted.signum(), value.signum());
            let in_range = if unit == MICROS_PER_GREGORIAN_CYCLE {
                as_datetime::<TimestampMicrosecondType>(shifted)
            } else {
                as_datetime::<TimestampMillisecondType>(shifted)
            };
            assert!(in_range.is_some(), "{value} -> {shifted}");
        }
    }

    #[test]
    fn test_timestamp_ntz_to_timestamp_overflow_is_long_overflow() {
        // Long.MIN local time in a zone east of UTC is before Long.MIN in UTC: Spark raises
        // `long overflow`.
        let err =
            timestamp_ntz_to_timestamp(ntz_micros(vec![i64::MIN]), "+02:00", None).unwrap_err();
        assert!(err.to_string().contains("long overflow"), "{err}");
    }

    // Helper: build a Timestamp(Microsecond, Some(tz)) array from a UTC datetime string
    fn ts_with_tz(utc_datetime: &str, tz: &str) -> ArrayRef {
        let dt = NaiveDateTime::parse_from_str(utc_datetime, "%Y-%m-%d %H:%M:%S").unwrap();
        let ts = dt.and_utc().timestamp_micros();
        Arc::new(TimestampMicrosecondArray::from(vec![ts]).with_timezone(tz.to_string()))
    }

    #[test]
    fn test_array_with_timezone_requires_a_timezone() {
        let ltz = ts_with_tz("2024-01-15 10:30:00", "UTC");
        let err = array_with_timezone(ltz, String::new(), Some(&DataType::Utf8)).unwrap_err();
        assert!(err.to_string().contains("requires a timezone"), "{err}");

        let ntz = array_containing("2024-01-15 10:30:00");
        let utc = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        assert!(array_with_timezone(ntz, String::new(), Some(&utc)).is_err());
    }

    #[test]
    fn test_cast_timestamp_to_ntz_utc() {
        // In UTC, local time == UTC time, so NTZ value == UTC epoch value
        let input = ts_with_tz("2024-01-15 10:30:00", "UTC");
        let result = cast_timestamp_to_ntz(input, "UTC").unwrap();
        let out = as_primitive_array::<TimestampMicrosecondType>(&result);
        // Expected NTZ value: epoch μs for "2024-01-15 10:30:00" as if it were UTC
        let expected = NaiveDateTime::parse_from_str("2024-01-15 10:30:00", "%Y-%m-%d %H:%M:%S")
            .unwrap()
            .and_utc()
            .timestamp_micros();
        assert_eq!(out.value(0), expected);
        assert_eq!(out.timezone(), None); // no TZ annotation = NTZ
    }

    #[test]
    fn test_cast_timestamp_to_ntz_offset_timezone() {
        // UTC epoch for "2024-01-15 15:30:00 UTC" cast to NTZ with session TZ = America/New_York (UTC-5)
        // Local time in NY = 10:30:00 → NTZ should store epoch μs for "2024-01-15 10:30:00"
        let input = ts_with_tz("2024-01-15 15:30:00", "UTC");
        let result = cast_timestamp_to_ntz(input, "America/New_York").unwrap();
        let out = as_primitive_array::<TimestampMicrosecondType>(&result);
        let expected = NaiveDateTime::parse_from_str("2024-01-15 10:30:00", "%Y-%m-%d %H:%M:%S")
            .unwrap()
            .and_utc()
            .timestamp_micros();
        assert_eq!(out.value(0), expected);
        assert_eq!(out.timezone(), None);
    }

    #[test]
    fn test_cast_timestamp_to_ntz_dst() {
        // During DST: UTC epoch for "2024-07-04 16:30:00 UTC", session TZ = America/New_York (UTC-4 in summer)
        // Local time in NY = 12:30:00 → NTZ stores epoch μs for "2024-07-04 12:30:00"
        let input = ts_with_tz("2024-07-04 16:30:00", "UTC");
        let result = cast_timestamp_to_ntz(input, "America/New_York").unwrap();
        let out = as_primitive_array::<TimestampMicrosecondType>(&result);
        let expected = NaiveDateTime::parse_from_str("2024-07-04 12:30:00", "%Y-%m-%d %H:%M:%S")
            .unwrap()
            .and_utc()
            .timestamp_micros();
        assert_eq!(out.value(0), expected);
    }

    #[test]
    fn decimal128_bounds_match_arrow() {
        use arrow::datatypes::{Decimal128Type, DecimalType};
        for precision in [0_u8, 1, 18, 25, 38, 39] {
            let bounds = Decimal128Bounds::new(precision);
            let mut values = vec![0, 1, -1, i128::MAX, i128::MIN];
            // 10^39 does not fit an i128, so precision 39 only has the values above.
            if let Some(edge) = 10_i128.checked_pow(precision as u32) {
                values.extend([edge - 1, edge, -(edge - 1), -edge]);
            }
            for value in values {
                assert_eq!(
                    bounds.contains(value),
                    Decimal128Type::is_valid_decimal_precision(value, precision),
                    "precision {precision}, value {value}"
                );
            }
        }
    }
}
