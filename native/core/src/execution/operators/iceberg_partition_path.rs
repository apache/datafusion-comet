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

//! Data-file location generation for the native Iceberg writer.
//!
//! [`CometLocationGenerator`] implements Iceberg's default and object storage layouts using the
//! JVM-resolved root and context. Both layouts render the partition
//! path itself so the directory names match iceberg-java's `PartitionSpec#partitionToPath` rather
//! than iceberg-rust's `PartitionSpec::partition_to_path`, which diverges from it -- and panics for
//! a pre-1970 `timestamptz` value or a date past `chrono`'s calendar.

use std::sync::Arc;

use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use datafusion_comet_common::civil_from_days;
use datafusion_comet_proto::spark_operator::IcebergObjectStorageLayout;
use datafusion_comet_spark_expr::java_float_string;
use datafusion_comet_spark_expr::murmur3_32;
use iceberg::spec::{
    Literal, PartitionKey, PartitionSpec, PrimitiveLiteral, PrimitiveType, SchemaRef, StructType,
    Transform, Type,
};
use iceberg::writer::file_writer::location_generator::LocationGenerator;
use itertools::Itertools;
use url::form_urlencoded;

const SECONDS_PER_DAY: i64 = 86_400;

/// `LocationGenerator` for Comet's native Iceberg writer.
///
/// `partition_type` is the write's partition spec resolved against its schema, computed once when
/// the writer stack is built. `LocationGenerator::generate_location` cannot fail, so resolving it up
/// front turns a spec that cannot be resolved into an error at task start instead of a panic on
/// every file (iceberg-rust's `PartitionSpec::partition_to_path` unwraps the same call inline).
#[derive(Clone, Debug)]
pub struct CometLocationGenerator {
    data_location: String,
    partition_type: Arc<StructType>,
    layout: LocationLayout,
}

#[derive(Clone, Debug, Default)]
enum LocationLayout {
    #[default]
    Default,
    ObjectStorage {
        include_partition_paths: bool,
        context: Option<String>,
    },
}

impl CometLocationGenerator {
    /// `data_location` is used verbatim as the parent directory, matching
    /// `DefaultLocationGenerator::with_data_location`.
    pub fn try_new(
        data_location: String,
        partition_spec: &PartitionSpec,
        schema: &SchemaRef,
    ) -> Result<Self, iceberg::Error> {
        // An unpartitioned spec never contributes a partition directory (see
        // `generate_location`), so its partition type is never read. Skipping the resolution
        // matters: a V1 spec keeps a dropped partition field as a `void` transform, and that
        // field's source column may since have been dropped from the schema -- which
        // `PartitionSpec::partition_type` rejects even though nothing needs the answer.
        let partition_type = if partition_spec.is_unpartitioned() {
            StructType::new(vec![])
        } else {
            partition_spec.partition_type(schema)?
        };
        Ok(Self {
            data_location,
            partition_type: Arc::new(partition_type),
            layout: LocationLayout::Default,
        })
    }

    pub fn with_object_storage_layout(
        mut self,
        layout: Option<&IcebergObjectStorageLayout>,
    ) -> Result<Self, iceberg::Error> {
        if let Some(layout) = layout {
            let include_partition_paths = layout.include_partition_paths.ok_or_else(|| {
                iceberg::Error::new(
                    iceberg::ErrorKind::DataInvalid,
                    "Object storage layout requires include_partition_paths",
                )
            })?;
            self.layout = LocationLayout::ObjectStorage {
                include_partition_paths,
                context: layout.context.clone(),
            };
        }
        Ok(self)
    }

    fn partition_to_path(&self, key: &PartitionKey) -> String {
        partition_to_path(&self.partition_type, key)
    }
}

/// Mirrors iceberg-java's `PartitionSpec#partitionToPath`: `name=value` pairs joined by `/`, with
/// both halves form-urlencoded. `form_urlencoded` leaves exactly the byte set Java's
/// `URLEncoder.encode(s, UTF_8)` leaves (`A-Za-z0-9`, `*`, `-`, `.`, `_`), maps space to `+`, and
/// percent-encodes the rest with uppercase hex, so the two agree byte for byte.
///
/// `partition_type` is `key`'s spec resolved against its schema. It is passed in rather than
/// resolved here because resolution can fail and every caller already holds one: the location
/// generator resolves it at task start, and `PartitionSplitter` needs it to read partition
/// values.
pub(crate) fn partition_to_path(partition_type: &StructType, key: &PartitionKey) -> String {
    let fields = partition_type.fields();
    key.spec()
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            // Indexed rather than zipped so a spec/partition-type/value length disagreement
            // renders as "null" instead of panicking; the three are built from the same spec,
            // so they always line up in practice.
            let value = key.data().fields().get(index).and_then(Option::as_ref);
            let human = match fields.get(index) {
                Some(nested) => human_string(&field.transform, &nested.field_type, value),
                None => NULL.to_string(),
            };
            form_urlencoded::Serializer::new(String::new())
                .append_pair(&field.name, &human)
                .finish()
        })
        .join("/")
}

impl LocationGenerator for CometLocationGenerator {
    fn generate_location(&self, partition_key: Option<&PartitionKey>, file_name: &str) -> String {
        // `is_effectively_none` is iceberg-rust's own predicate: no key, or a key whose spec is
        // unpartitioned (no fields, or every field a `void` transform). Matching it keeps the
        // layout decision -- partition directory or not -- identical to
        // `DefaultLocationGenerator`.
        let include_partition_paths = match &self.layout {
            LocationLayout::Default => true,
            LocationLayout::ObjectStorage {
                include_partition_paths,
                ..
            } => *include_partition_paths,
        };
        let name = match partition_key {
            Some(key) if include_partition_paths && !key.spec().is_unpartitioned() => {
                format!("{}/{}", self.partition_to_path(key), file_name)
            }
            _ => file_name.to_string(),
        };
        match &self.layout {
            LocationLayout::Default => format!("{}/{}", self.data_location, name),
            LocationLayout::ObjectStorage {
                context,
                include_partition_paths,
            } => {
                let entropy = object_storage_entropy(&name);
                match context {
                    Some(context) => {
                        format!("{}/{}/{}/{}", self.data_location, entropy, context, name)
                    }
                    None if *include_partition_paths => {
                        format!("{}/{}/{}", self.data_location, entropy, name)
                    }
                    None => format!("{}/{}-{}", self.data_location, entropy, name),
                }
            }
        }
    }
}

fn object_storage_entropy(name: &str) -> String {
    let hash = murmur3_32(name.as_bytes()) as u32 & 0x000f_ffff;
    format!(
        "{:04b}/{:04b}/{:04b}/{:08b}",
        hash >> 16,
        (hash >> 12) & 15,
        (hash >> 8) & 15,
        hash & 255
    )
}

const NULL: &str = "null";

/// The value half of one `name=value` partition-path pair, as iceberg-java's
/// `Transform#toHumanString(Type, T)` renders it.
///
/// "as iceberg-java renders it" means iceberg-java 1.8 or later, which is what Comet targets on
/// every profile.
///
/// Delegates to iceberg-rust's `Transform::to_human_string` and overrides only the arms where the
/// two disagree:
///
/// | Iceberg type       | iceberg-java                  | iceberg-rust                     |
/// |--------------------|-------------------------------|----------------------------------|
/// | `date`             | `10000-01-01`, `-001-12-31`   | panics past year 262142; an `identity` value outside years 0-9999 is `+10000-01-01`, `-0001-12-31` |
/// | `timestamp`        | `1969-12-31T23:59:58.5`       | `1969-12-31 23:59:58.500`        |
/// | `timestamptz`      | `1969-12-31T23:59:58.5+00:00` | panics for a negative value with a sub-second part; otherwise `1969-12-31 23:59:58.500 UTC` |
/// | `binary` / `fixed` | base64                        | uppercase hex                    |
/// | `float` / `double` | `1.0`, `1.0E20`               | `1.0`, `1.0E20` since #3358; `Double::MAX` still renders as 309 digits (see below) |
///
/// The nanosecond timestamp types get the same treatment for the same reason. Spark cannot plan a
/// write to them today, and `CometIcebergNativeWrite`'s column-type rule declines them as well; the
/// arms exist so a future write of one does not reintroduce the panic.
///
/// `float` and `double` go through `java_float_string`, which `cast(float as string)` also uses;
/// delegating rendered `Double.MAX_VALUE` as 309 digits and failed the write with `File name too
/// long` (apache/datafusion-comet#5836).
fn human_string(transform: &Transform, field_type: &Type, value: Option<&Literal>) -> String {
    // Java returns "null" for a null partition value regardless of transform or type, which also
    // covers every `void` field: `void` produces no value, so this is the only arm it reaches.
    let Some(primitive) = value.and_then(Literal::as_primitive_literal) else {
        return NULL.to_string();
    };

    // `field_type` is the transform's *result* type (`partition_to_path` passes the partition
    // struct's field type), so a transform reaches an arm below only if it produces that type.
    // `year`/`month`/`hour` and `bucket` produce `int`, which no arm matches, so a bucketed float
    // column never gets here; iceberg-rust already mirrors `TransformUtil` for those ordinals. Of
    // them only `hour` goes through `chrono`, and an `i32` hour count spans about 245,000 years
    // either side of 1970, inside its calendar. `day` produces `date`, so it shares the date arm
    // with `identity`, as it shares `TransformUtil.humanDay` in iceberg-java. `truncate` keeps its
    // source type and accepts `binary`, so it can reach the base64 arm, which is also how
    // iceberg-java's default `toHumanString` spells a truncated binary. It does not accept float
    // or double, so `identity` is the only way into those two arms.
    match (field_type.as_primitive_type(), &primitive) {
        (Some(PrimitiveType::Date), PrimitiveLiteral::Int(days)) => human_day(*days),
        (Some(PrimitiveType::Timestamp), PrimitiveLiteral::Long(micros)) => {
            iso_timestamp(*micros, 6, false)
        }
        (Some(PrimitiveType::Timestamptz), PrimitiveLiteral::Long(micros)) => {
            iso_timestamp(*micros, 6, true)
        }
        (Some(PrimitiveType::TimestampNs), PrimitiveLiteral::Long(nanos)) => {
            iso_timestamp(*nanos, 9, false)
        }
        (Some(PrimitiveType::TimestamptzNs), PrimitiveLiteral::Long(nanos)) => {
            iso_timestamp(*nanos, 9, true)
        }
        (
            Some(PrimitiveType::Binary | PrimitiveType::Fixed(_)),
            PrimitiveLiteral::Binary(bytes),
        ) => BASE64.encode(bytes),
        (Some(PrimitiveType::Float), PrimitiveLiteral::Float(value)) => java_float_string(**value),
        (Some(PrimitiveType::Double), PrimitiveLiteral::Double(value)) => {
            java_float_string(**value)
        }
        _ => transform.to_human_string(field_type, value),
    }
}

/// Renders an epoch day the way iceberg-java's `TransformUtil.humanDay` does, which spells both a
/// `day` partition value and an `identity` one on a `date` column:
/// `String.format("%04d-%02d-%02d", ...)` of the day's year, month, and day of month.
///
/// That is not `ISO_LOCAL_DATE`: `%04d` pads to four characters counting the sign and never writes
/// a `+`, so year 10000 is `10000` and year -1 is `-001` (compare [`iso_year`]). Rust's `{:04}`
/// pads the same way.
fn human_day(days: i32) -> String {
    let (year, month, day) = civil_from_days(i64::from(days));
    format!("{year:04}-{month:02}-{day:02}")
}

/// Renders a sub-second count since the Unix epoch the way iceberg-java's
/// `DateTimeUtil.microsToIsoTimestamp[tz]` / `nanosToIsoTimestamp[tz]` do:
/// `DateTimeFormatter.ISO_LOCAL_DATE_TIME` over the UTC `LocalDateTime`, optionally followed by the
/// fixed `+00:00` offset the timestamptz formatter appends (the offset is always UTC, so
/// `appendOffset("+HH:MM:ss", "+00:00")` always emits its no-offset text verbatim).
///
/// `subsecond_digits` is 6 for the microsecond types and 9 for the nanosecond ones.
///
/// `ISO_LOCAL_DATE_TIME` always prints the seconds field (it is available on a `LocalDateTime`, so
/// its optional section is never dropped) and prints a fraction only when the nanosecond field is
/// non-zero, with trailing zeros stripped -- `appendFraction(NANO_OF_SECOND, 0, 9, true)` output-
/// scales a `stripTrailingZeros`ed `BigDecimal`. Half a second is therefore `.5`, not `.500000`.
fn iso_timestamp(value: i64, subsecond_digits: usize, with_zone: bool) -> String {
    let per_second = 10i64.pow(subsecond_digits as u32);
    let seconds = value.div_euclid(per_second);
    let subsecond = value.rem_euclid(per_second);
    let (year, month, day) = civil_from_days(seconds.div_euclid(SECONDS_PER_DAY));
    let second_of_day = seconds.rem_euclid(SECONDS_PER_DAY);

    let mut out = iso_year(year);
    out.push_str(&format!(
        "-{month:02}-{day:02}T{:02}:{:02}:{:02}",
        second_of_day / 3_600,
        (second_of_day / 60) % 60,
        second_of_day % 60,
    ));
    if subsecond != 0 {
        out.push('.');
        let digits = format!("{subsecond:0subsecond_digits$}");
        out.push_str(digits.trim_end_matches('0'));
    }
    if with_zone {
        out.push_str("+00:00");
    }
    out
}

/// The year as `ISO_LOCAL_DATE` writes it: `appendValue(YEAR, 4, 10, SignStyle.EXCEEDS_PAD)`, so
/// four zero-padded digits inside `0..=9999`, a `+` sign above that, and `-` plus four zero-padded
/// digits below zero.
fn iso_year(year: i64) -> String {
    if (0..=9999).contains(&year) {
        format!("{year:04}")
    } else if year > 9999 {
        format!("+{year}")
    } else {
        format!("-{:04}", year.unsigned_abs())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use iceberg::spec::{
        NestedField, PartitionSpec, Schema as IcebergSchema, Struct as IcebergStruct,
    };

    use super::*;

    #[test]
    fn object_storage_matches_java_provider_fixtures() {
        let schema = Arc::new(
            IcebergSchema::builder()
                .with_fields(vec![NestedField::optional(
                    1,
                    "p /+%日本",
                    Type::Primitive(PrimitiveType::String),
                )
                .into()])
                .build()
                .unwrap(),
        );
        let spec = PartitionSpec::builder(Arc::clone(&schema))
            .add_partition_field("p /+%日本", "p /+%日本", Transform::Identity)
            .unwrap()
            .build()
            .unwrap();
        let fixtures = include_str!(
            "../../../../../spark/src/test/resources/iceberg-object-storage-layout.tsv"
        );
        let mut count = 0;
        for line in fixtures
            .lines()
            .filter(|line| !line.starts_with('#') && !line.is_empty())
        {
            let fields: Vec<_> = line.split('\t').collect();
            assert_eq!(fields.len(), 6, "{line}");
            let layout = IcebergObjectStorageLayout {
                context: (fields[1] != "~").then(|| fields[1].to_string()),
                include_partition_paths: Some(fields[2] == "true"),
            };
            let generator = CometLocationGenerator::try_new(fields[0].to_string(), &spec, &schema)
                .unwrap()
                .with_object_storage_layout(Some(&layout))
                .unwrap();
            let key = PartitionKey::new(
                spec.clone(),
                Arc::clone(&schema),
                IcebergStruct::from_iter([
                    (fields[3] != "NULL").then(|| Literal::string(fields[3]))
                ]),
            );
            let key = (fields[3] != "~").then_some(&key);
            assert_eq!(
                generator.generate_location(key, fields[4]),
                fields[5],
                "{line}"
            );
            count += 1;
        }
        assert_eq!(count, 108);
    }

    #[test]
    fn object_storage_requires_partition_paths_presence() {
        let schema = schema();
        let spec = PartitionSpec::builder(Arc::clone(&schema)).build().unwrap();
        let layout = IcebergObjectStorageLayout::default();
        assert!(generator(&spec, &schema)
            .with_object_storage_layout(Some(&layout))
            .is_err());
        for include in [true, false] {
            let layout = IcebergObjectStorageLayout {
                include_partition_paths: Some(include),
                context: None,
            };
            let generator = generator(&spec, &schema)
                .with_object_storage_layout(Some(&layout))
                .unwrap();
            let void_spec = PartitionSpec::builder(Arc::clone(&schema))
                .add_partition_field("id", "old_id", Transform::Void)
                .unwrap()
                .build()
                .unwrap();
            let void_key = PartitionKey::new(
                void_spec,
                Arc::clone(&schema),
                IcebergStruct::from_iter([None]),
            );
            assert_eq!(
                generator.generate_location(Some(&void_key), "a"),
                generator.generate_location(None, "a")
            );
            let separator = if include { "/" } else { "-" };
            assert_eq!(
                generator.generate_location(None, "a"),
                format!("file:/tmp/t/data/0101/0110/1001/10110010{separator}a")
            );
        }
    }

    const MICROS_PER_DAY: i64 = SECONDS_PER_DAY * 1_000_000;

    fn timestamptz(micros: i64) -> String {
        human_string(
            &Transform::Identity,
            &Type::Primitive(PrimitiveType::Timestamptz),
            Some(&Literal::Primitive(PrimitiveLiteral::Long(micros))),
        )
    }

    fn timestamp(micros: i64) -> String {
        human_string(
            &Transform::Identity,
            &Type::Primitive(PrimitiveType::Timestamp),
            Some(&Literal::Primitive(PrimitiveLiteral::Long(micros))),
        )
    }

    // The whole point of the timestamptz override: `microseconds_to_datetimetz` takes
    // `micros % 1_000_000` -- negative for a pre-epoch value -- casts it to `u32` and multiplies
    // by 1000, then unwraps the `None` that `DateTime::from_timestamp` returns for the resulting
    // out-of-range nanosecond count. Still present in iceberg-rust as of the pinned rev
    // (665c64e); `nanoseconds_to_datetimetz` has the same shape.
    #[test]
    fn renders_pre_epoch_timestamptz_that_upstream_panics_on() {
        assert_eq!(timestamptz(-1), "1969-12-31T23:59:59.999999+00:00");
        assert_eq!(timestamptz(-1_500_000), "1969-12-31T23:59:58.5+00:00");
        assert_eq!(
            timestamptz(-MICROS_PER_DAY - 1),
            "1969-12-30T23:59:59.999999+00:00"
        );
    }

    // Values from Iceberg's own `TestTransformUtil`/`DateTimeUtil` behaviour: seconds are always
    // printed, the fraction only when non-zero and with trailing zeros stripped.
    #[test]
    fn matches_java_iso_timestamp_formatting() {
        assert_eq!(timestamptz(0), "1970-01-01T00:00:00+00:00");
        assert_eq!(
            timestamptz(1_510_871_468_000_000),
            "2017-11-16T22:31:08+00:00"
        );
        assert_eq!(timestamptz(500_000), "1970-01-01T00:00:00.5+00:00");
        assert_eq!(timestamptz(100_000), "1970-01-01T00:00:00.1+00:00");
        assert_eq!(timestamptz(120_000), "1970-01-01T00:00:00.12+00:00");
        assert_eq!(timestamptz(123_456), "1970-01-01T00:00:00.123456+00:00");
        assert_eq!(timestamptz(1), "1970-01-01T00:00:00.000001+00:00");
        assert_eq!(timestamptz(10), "1970-01-01T00:00:00.00001+00:00");
        // Same rendering without the offset for the untagged type.
        assert_eq!(timestamp(0), "1970-01-01T00:00:00");
        assert_eq!(timestamp(-1_500_000), "1969-12-31T23:59:58.5");
        assert_eq!(timestamp(123_456), "1970-01-01T00:00:00.123456");
    }

    #[test]
    fn renders_nanosecond_timestamps() {
        let ntz = human_string(
            &Transform::Identity,
            &Type::Primitive(PrimitiveType::TimestampNs),
            Some(&Literal::Primitive(PrimitiveLiteral::Long(-1))),
        );
        assert_eq!(ntz, "1969-12-31T23:59:59.999999999");
        let tz = human_string(
            &Transform::Identity,
            &Type::Primitive(PrimitiveType::TimestamptzNs),
            Some(&Literal::Primitive(PrimitiveLiteral::Long(1_500_000_000))),
        );
        assert_eq!(tz, "1970-01-01T00:00:01.5+00:00");
    }

    // `appendValue(YEAR, 4, 10, EXCEEDS_PAD)`: zero-padded to four digits, `+` above 9999, `-`
    // plus four zero-padded digits below zero. Not `%04d`, which would render year -1 as "-001".
    #[test]
    fn renders_years_outside_the_four_digit_range() {
        assert_eq!(iso_year(0), "0000");
        assert_eq!(iso_year(1), "0001");
        assert_eq!(iso_year(9999), "9999");
        assert_eq!(iso_year(10_000), "+10000");
        assert_eq!(iso_year(-1), "-0001");
        assert_eq!(iso_year(-10_000), "-10000");
    }

    // `i64` micros reach year 294247, past `chrono`'s year-262142 ceiling; iceberg-java has no
    // such ceiling, so these must still render rather than fail.
    #[test]
    fn renders_timestamps_beyond_chronos_calendar() {
        assert_eq!(timestamptz(i64::MAX), "+294247-01-10T04:00:54.775807+00:00");
        assert_eq!(timestamptz(i64::MIN), "-290308-12-21T19:59:05.224192+00:00");
    }

    // Expectations from iceberg-java 1.11's `Transforms.day()` and `Transforms.identity()` bound
    // to `date`, run on a JDK 17 JVM; `TransformUtil.humanDay` is the same in 1.5. `%04d` rather
    // than ISO: no `+` above year 9999, and the sign counts toward the four characters.
    #[test]
    fn renders_dates_like_java_human_day() {
        let cases = [
            (0, "1970-01-01"),
            (-1, "1969-12-31"),
            (2_932_896, "9999-12-31"),
            (2_932_897, "10000-01-01"),
            (-719_528, "0000-01-01"),
            (-719_529, "-001-12-31"),
            (-719_893, "-001-01-01"),
            // The last day of `chrono`'s calendar and the first one past it, either side.
            (95_026_236, "262142-12-31"),
            (95_026_237, "262143-01-01"),
            (-96_465_292, "-262143-01-01"),
            (-96_465_293, "-262144-12-31"),
            // `date_from_unix_date(100000000)` and both ends of Spark's date domain.
            (100_000_000, "275760-09-13"),
            (-100_000_000, "-271821-04-20"),
            (i32::MAX, "5881580-07-11"),
            (i32::MIN, "-5877641-06-23"),
        ];
        for (days, expected) in cases {
            // `day` produces a `date`, so it renders exactly like an `identity` date.
            for transform in [Transform::Day, Transform::Identity] {
                assert_eq!(
                    human_string(
                        &transform,
                        &Type::Primitive(PrimitiveType::Date),
                        Some(&Literal::Primitive(PrimitiveLiteral::Int(days))),
                    ),
                    expected,
                    "{transform} of day {days}"
                );
            }
        }
    }

    fn double(value: f64) -> String {
        human_string(
            &Transform::Identity,
            &Type::Primitive(PrimitiveType::Double),
            Some(&Literal::Primitive(PrimitiveLiteral::Double(value.into()))),
        )
    }

    fn float(value: f32) -> String {
        human_string(
            &Transform::Identity,
            &Type::Primitive(PrimitiveType::Float),
            Some(&Literal::Primitive(PrimitiveLiteral::Float(value.into()))),
        )
    }

    // Expectations taken from `Double.toString` / `Float.toString` output on the JDK
    // (apache/datafusion-comet#5836).
    #[test]
    fn renders_doubles_like_java_double_to_string() {
        assert_eq!(double(1.0), "1.0");
        assert_eq!(double(-0.5), "-0.5");
        assert_eq!(double(0.0), "0.0");
        assert_eq!(double(-0.0), "-0.0");
        assert_eq!(double(123.456), "123.456");
        // Boundaries of the plain-notation window, which is closed below and open above.
        assert_eq!(double(0.001), "0.001");
        assert_eq!(double(9.99e-4), "9.99E-4");
        assert_eq!(double(9_999_999.0), "9999999.0");
        assert_eq!(double(1.0e7), "1.0E7");
        assert_eq!(double(1.0e20), "1.0E20");
        assert_eq!(double(f64::MAX), "1.7976931348623157E308");
        assert_eq!(double(-f64::MAX), "-1.7976931348623157E308");
        assert_eq!(double(f64::MIN_POSITIVE), "2.2250738585072014E-308");
        assert_eq!(double(f64::from_bits(1)), "4.9E-324");
        assert_eq!(double(f64::NAN), "NaN");
        assert_eq!(double(f64::INFINITY), "Infinity");
        assert_eq!(double(f64::NEG_INFINITY), "-Infinity");
    }

    #[test]
    fn renders_floats_like_java_float_to_string() {
        assert_eq!(float(1.0), "1.0");
        assert_eq!(float(-0.5), "-0.5");
        assert_eq!(float(0.1), "0.1");
        assert_eq!(float(0.001), "0.001");
        assert_eq!(float(9_999_999.0), "9999999.0");
        assert_eq!(float(1.0e7), "1.0E7");
        assert_eq!(float(f32::MAX), "3.4028235E38");
        assert_eq!(float(f32::from_bits(1)), "1.4E-45");
        assert_eq!(float(f32::NAN), "NaN");
        assert_eq!(float(f32::INFINITY), "Infinity");
    }

    // Java base64-encodes binary and fixed partition values; iceberg-rust hex-encodes them.
    #[test]
    fn base64_encodes_binary_partition_values() {
        for field_type in [PrimitiveType::Binary, PrimitiveType::Fixed(3)] {
            let encoded = human_string(
                &Transform::Identity,
                &Type::Primitive(field_type),
                Some(&Literal::Primitive(PrimitiveLiteral::Binary(vec![
                    0x00, 0x01, 0xff,
                ]))),
            );
            assert_eq!(encoded, "AAH/");
        }
    }

    // Everything not overridden stays on iceberg-rust's renderer, which already mirrors
    // `TransformUtil` for these.
    #[test]
    fn delegates_the_types_iceberg_rust_already_matches() {
        let cases: Vec<(PrimitiveType, PrimitiveLiteral, &str)> = vec![
            (
                PrimitiveType::Boolean,
                PrimitiveLiteral::Boolean(true),
                "true",
            ),
            (PrimitiveType::Int, PrimitiveLiteral::Int(-7), "-7"),
            (PrimitiveType::Long, PrimitiveLiteral::Long(-7), "-7"),
            (
                PrimitiveType::String,
                PrimitiveLiteral::String("a b".to_string()),
                "a b",
            ),
            (
                PrimitiveType::Decimal {
                    precision: 9,
                    scale: 2,
                },
                PrimitiveLiteral::Int128(-105),
                "-1.05",
            ),
        ];
        for (field_type, literal, expected) in cases {
            let rendered = human_string(
                &Transform::Identity,
                &Type::Primitive(field_type.clone()),
                Some(&Literal::Primitive(literal)),
            );
            assert_eq!(rendered, expected, "type={field_type:?}");
        }
    }

    // The ordinal transforms stay delegated all the way out: `year` and `month` are arithmetic, and
    // `hour` reaches `chrono` only inside its calendar -- `i32::MAX` and `i32::MIN` are as far as
    // an hour count goes, and the last case is what `hours(timestamp_micros(9000000000000000000))`
    // wraps to. Expectations from iceberg-java 1.11's `toHumanString` for each transform.
    #[test]
    fn renders_ordinals_like_java_at_the_extremes() {
        let cases = [
            (Transform::Year, 0, "1970"),
            (Transform::Year, 8_030, "10000"),
            (Transform::Year, -1_971, "-001"),
            (Transform::Year, 5_879_610, "5881580"),
            (Transform::Year, -5_879_611, "-5877641"),
            (Transform::Month, 96_360, "10000-01"),
            (Transform::Month, -23_641, "-001-12"),
            (Transform::Month, 70_555_326, "5881580-07"),
            (Transform::Month, -70_555_327, "-5877641-06"),
            (Transform::Hour, -1, "1969-12-31-23"),
            (Transform::Hour, i32::MAX, "246953-10-09-07"),
            (Transform::Hour, i32::MIN, "-243014-03-24-16"),
            (Transform::Hour, -1_794_967_296, "-202799-02-07-00"),
        ];
        for (transform, ordinal, expected) in cases {
            assert_eq!(
                human_string(
                    &transform,
                    &Type::Primitive(PrimitiveType::Int),
                    Some(&Literal::Primitive(PrimitiveLiteral::Int(ordinal))),
                ),
                expected,
                "{transform} ordinal {ordinal}"
            );
        }
    }

    #[test]
    fn renders_a_missing_value_as_null() {
        assert_eq!(
            human_string(
                &Transform::Identity,
                &Type::Primitive(PrimitiveType::Timestamptz),
                None
            ),
            "null"
        );
        // A `void` field never carries a value, so it takes the same arm.
        assert_eq!(
            human_string(
                &Transform::Void,
                &Type::Primitive(PrimitiveType::Long),
                None
            ),
            "null"
        );
    }

    fn schema() -> Arc<IcebergSchema> {
        Arc::new(
            IcebergSchema::builder()
                .with_schema_id(1)
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                    NestedField::required(2, "ts", Type::Primitive(PrimitiveType::Timestamptz))
                        .into(),
                    NestedField::optional(3, "name", Type::Primitive(PrimitiveType::String)).into(),
                ])
                .build()
                .unwrap(),
        )
    }

    fn generator(spec: &PartitionSpec, schema: &Arc<IcebergSchema>) -> CometLocationGenerator {
        CometLocationGenerator::try_new("file:/tmp/t/data".to_string(), spec, schema).unwrap()
    }

    #[test]
    fn unpartitioned_location_has_no_partition_directory() {
        let schema = schema();
        let spec = PartitionSpec::builder(Arc::clone(&schema)).build().unwrap();
        let generator = generator(&spec, &schema);
        assert_eq!(
            generator.generate_location(None, "f.parquet"),
            "file:/tmp/t/data/f.parquet"
        );
        // A key whose spec is unpartitioned is treated as no key at all, matching
        // `DefaultLocationGenerator`.
        let key = PartitionKey::new(spec, Arc::clone(&schema), IcebergStruct::empty());
        assert_eq!(
            generator.generate_location(Some(&key), "f.parquet"),
            "file:/tmp/t/data/f.parquet"
        );
    }

    #[test]
    fn partitioned_location_escapes_names_and_values() {
        let schema = schema();
        let spec = PartitionSpec::builder(Arc::clone(&schema))
            .with_spec_id(1)
            .add_partition_field("ts", "ts_id", Transform::Identity)
            .unwrap()
            .add_partition_field("name", "the name", Transform::Identity)
            .unwrap()
            .build()
            .unwrap();
        let generator = generator(&spec, &schema);
        let key = PartitionKey::new(
            spec,
            Arc::clone(&schema),
            IcebergStruct::from_iter([
                Some(Literal::Primitive(PrimitiveLiteral::Long(-1_500_000))),
                Some(Literal::Primitive(PrimitiveLiteral::String(
                    "a/b c".to_string(),
                ))),
            ]),
        );
        assert_eq!(
            generator.generate_location(Some(&key), "f.parquet"),
            "file:/tmp/t/data/ts_id=1969-12-31T23%3A59%3A58.5%2B00%3A00/the+name=a%2Fb+c/f.parquet"
        );
    }

    // A `void` field alongside a real one keeps its slot in the path with the literal value
    // "null", as `Transform#toHumanString` renders it on the Java side.
    #[test]
    fn void_field_renders_as_null_in_the_path() {
        let schema = schema();
        let spec = PartitionSpec::builder(Arc::clone(&schema))
            .with_spec_id(2)
            .add_partition_field("ts", "ts_id", Transform::Void)
            .unwrap()
            .add_partition_field("id", "id_id", Transform::Identity)
            .unwrap()
            .build()
            .unwrap();
        let generator = generator(&spec, &schema);
        let key = PartitionKey::new(
            spec,
            Arc::clone(&schema),
            IcebergStruct::from_iter([None, Some(Literal::Primitive(PrimitiveLiteral::Int(5)))]),
        );
        assert_eq!(
            generator.generate_location(Some(&key), "f.parquet"),
            "file:/tmp/t/data/ts_id=null/id_id=5/f.parquet"
        );
    }
}
