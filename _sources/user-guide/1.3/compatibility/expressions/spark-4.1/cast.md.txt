<!---
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Cast

Cast operations in Comet fall into three levels of support:

- **C (Compatible)**: The results match Apache Spark
- **I (Incompatible)**: Comet's Rust cast may produce different results from Apache Spark for some inputs. By
  default, Comet instead runs Spark's own code-generated cast inside the Comet pipeline, so the results match Spark.
  Setting `spark.comet.expression.Cast.allowIncompatible=true` selects the Rust cast, but this is not recommended
  for production use.
- **U (Unsupported)**: Comet does not provide a native implementation of this cast, so it runs Spark's own
  code-generated cast inside the Comet pipeline.
- **N/A**: Spark does not support this cast.

Incompatible and unsupported casts fall back to Spark only when Comet's codegen dispatcher cannot handle them (for
example, casts involving `VariantType`) or when `spark.comet.exec.scalaUDF.codegen.enabled=false`.

The tables at the end of this page cover casts between primitive types. See [Complex Types](#complex-types) for
casts involving arrays, structs, and maps.

## ANSI Mode Support

Enabling ANSI mode does not by itself make a cast fall back to Spark or require
`spark.comet.expression.Cast.allowIncompatible=true`: with the decimal exception below, every cast that Spark permits in ANSI mode has the same support
level as in legacy mode. See the [ANSI Mode](#ansi-mode) table below for per-pair support, and the
[Comet Supported Expressions Guide](../../../expressions.md) for more information on the `allowIncompatible` setting.

On every Spark version Comet currently supports (before SPARK-60843), ANSI and `TRY_CAST` casts
from `DECIMAL(p, s)` to `TINYINT`, `SMALLINT`, or `INT` with `p >= 17` and scale at least 14
(`TINYINT`), 12 (`SMALLINT`), or 7 (`INT`) are marked **Incompatible** because Spark converts
`BigDecimal`-backed decimals through `DOUBLE` before range-checking and narrowing, whereas Comet's
Rust cast truncates the exact decimal. The generated tables below sample `DECIMAL(10,2)`, so they
do not show this exception. By default, Comet routes these casts through Spark's own code-generated
cast inside the Comet pipeline; when a decimal crosses an operator boundary in Arrow, Comet
reconstructs `p <= 18` decimals as unscaled longs and `p > 18` decimals as `BigDecimal`, which can
still differ from Spark when the decimal comes from another operator, such as `avg` in an aggregate
([#7930](https://github.com/apache/datafusion-comet/issues/7930)). Legacy casts, `BIGINT` casts, and
lower-precision or lower-scale non-negative-scale decimals run in Rust. Comet chooses the behavior
by the Spark version number, switching to the Rust cast on releases that include SPARK-60843.

## Whitespace Trimming in Casts from String

Spark uses two different notions of whitespace when casting from string, and Comet reproduces
both:

| Trim set                               | Cast targets                                                                            |
| -------------------------------------- | --------------------------------------------------------------------------------------- |
| Bytes `0x00`-`0x20` and `0x7F` (`DEL`) | `BOOLEAN`, `TINYINT`, `SMALLINT`, `INT`, `BIGINT`, `DATE`, `TIMESTAMP`, `TIMESTAMP_NTZ` |
| Bytes `0x00`-`0x20` only               | `FLOAT`, `DOUBLE`, `DECIMAL`                                                            |

Neither set includes any non-ASCII whitespace, so padding a value with `U+0085`, `U+00A0`,
`U+1680`, `U+2000`-`U+200A`, `U+2028`, `U+2029`, `U+202F`, `U+205F` or `U+3000` produces `NULL`
(or raises under ANSI mode), even though those codepoints are whitespace to Unicode. Whitespace
inside a value is never trimmed.

## String to Decimal

Comet's native `CAST(string AS DECIMAL)` implementation matches Apache Spark's behavior,
including:

- Leading and trailing bytes `0x00`-`0x20` are trimmed before parsing, matching the
  `java.lang.String.trim` that Spark applies before handing the value to `BigDecimal`.
- Null bytes (`\u0000`) at the start or end of a string are therefore trimmed. Null bytes
  embedded in the middle of a string produce `NULL`.
- Non-ASCII decimal digits that Java's `BigDecimal` accepts, i.e. every Unicode `Nd` digit in
  the Basic Multilingual Plane (fullwidth `１２３.４５`, Arabic-Indic `١٢٣`, Devanagari `१२३`,
  ...), are treated as their ASCII equivalents in both the mantissa and the exponent, so
  `CAST('١٢٣.٤٥' AS DECIMAL(10,2))` returns `123.45`. Digits outside the Basic Multilingual
  Plane, such as U+1D7CE MATHEMATICAL BOLD DIGIT ZERO, are rejected as they are by Spark.
- Scientific notation (e.g. `1.23E+5`) is supported.
- Special values (`inf`, `infinity`, `nan`) produce `NULL`.

A zero with a large exponent, such as `'0e39'`, casts to `0` on Spark 4.0.5, 4.1.4, 4.2.1 and later
(SPARK-60118). Earlier releases return `NULL` for it, or raise `NUMERIC_OUT_OF_SUPPORTED_RANGE`
under ANSI mode. Comet chooses the behavior by the Spark version number. On a vendor build that
reports an older version but includes SPARK-60118, Comet returns `NULL` (or raises) where Spark
returns `0`.

Likewise, a string far below the target scale's unit in the last place casts to `0` on those
releases when the difference to the target scale does not fit in an int (SPARK-60119), for example
`'1e-2147483647'` cast to `DECIMAL(10,-2)`, which needs
`spark.sql.legacy.allowNegativeScaleOfDecimal=true`. Earlier releases raise a raw
`ArithmeticException` in every eval mode, which Comet cannot reproduce: it returns `NULL`, or
raises `CAST_INVALID_INPUT` under ANSI mode. Comet again chooses the behavior by the Spark version
number, so on a vendor build that reports an older version but includes SPARK-60119, Comet returns
`NULL` (or raises) where Spark returns `0`.

A string whose integral part has more than 38 digits, such as `'6E+38'`, is rejected before Spark
checks the value against the target type. Comet does the same: the result is `NULL`, or
`NUMERIC_OUT_OF_SUPPORTED_RANGE` under ANSI mode, whatever the target type. With
`spark.sql.legacy.allowNegativeScaleOfDecimal=true`, Spark does not apply this limit, and neither
does Comet.

Under ANSI mode, a value that parses but is too large for the target type can raise
`CAST_INVALID_INPUT` where Spark raises `NUMERIC_VALUE_OUT_OF_RANGE`, when scaling it to the target
type needs more than 38 digits. Examples are `'1e37'` cast to `DECIMAL(10,2)`, and `'6E+38'` cast to
`DECIMAL(10,2)` with the setting above
([#7576](https://github.com/apache/datafusion-comet/issues/7576)). A string whose digits do not
fit in an `i128`, which is about 38 of them with the fractional digits included, and that the limit
above does not reject, is not parsed at all. Comet returns `NULL`, or raises `CAST_INVALID_INPUT`
under ANSI mode, where Spark returns the value or raises `NUMERIC_VALUE_OUT_OF_RANGE`
([#7581](https://github.com/apache/datafusion-comet/issues/7581)).

## String to Date

Comet's native `CAST(string AS DATE)` implementation matches Apache Spark's behavior for years
between 262143 BC and 262142 AD. This range limitation comes from the underlying chrono library's
`NaiveDate` type. Spark itself supports a wider range. All three eval modes (Legacy, ANSI, Try)
are supported.

Supported input formats match Spark exactly:

- `yyyy`, `yyyy-[m]m`, `yyyy-[m]m-[d]d`
- Optional `T` suffix with arbitrary trailing text (e.g. `2020-01-01T12:34:56`)
- Leading/trailing bytes `0x00`-`0x20` and `0x7F` are trimmed
- Optional sign prefix (`-` for negative years)
- Leading zeros (e.g. `0002020-01-01` is year 2020)

## Date to Timestamp

Comet's native implementation of `CAST(date AS TIMESTAMP)` interprets each date as midnight in the
session timezone and converts it to a UTC epoch value. At an ambiguous midnight, Comet picks the
earlier occurrence, as Spark's `LocalDate.atStartOfDay(zoneId)` does. When a spring-forward gap
starts before midnight and ends after it, Comet can return a later instant than Spark
([#7821](https://github.com/apache/datafusion-comet/issues/7821)). The
UTC offset can differ from Spark's when the timezone databases disagree, including for dates beyond
chrono-tz's last DST transition (see "Date and Time Functions" on the
[datetime page](datetime.md)). Outside chrono's date range, the cast can fail in Rust even when
Spark returns a value ([#7471](https://github.com/apache/datafusion-comet/issues/7471)).

## Date to TimestampNTZ

Comet's native implementation of `CAST(date AS TIMESTAMP_NTZ)` is compatible with Spark. The
cast is timezone-independent: each date is converted to midnight as pure arithmetic
(`days * 86,400,000,000` microseconds) with no session timezone offset applied. The result
is the same regardless of the session timezone setting.

## Date to Numeric Types

In Legacy mode, `CAST(date AS INT)`, `CAST(date AS LONG)`, and casts to all other numeric
types (Boolean, Byte, Short, Float, Double, Decimal) always return `NULL`. Comet handles
this by short-circuiting to a null literal during query planning, so no cast runs at
execution time. In ANSI and Try modes, Spark rejects these casts at analysis time (before
execution reaches Comet). The short-circuit applies only to a top-level cast. See
[Complex Types](#complex-types) for `DATE` values inside structs and maps.

## String to Timestamp

Comet's native `CAST(string AS TIMESTAMP)` implementation supports the timestamp formats accepted
by Apache Spark, including ISO 8601 date-time strings, date-only strings, time-only strings
(`HH:MM:SS`), and the full Spark timestamp year range (-290308 to 294247).

A zone suffix after the seconds is resolved the way Spark's `ZoneId.of(id, ZoneId.SHORT_IDS)`
does. The following forms are supported:

- `Z`, and `UTC`, `GMT` or `UT` on their own or followed by an offset (e.g. `UTC`, `GMT-01:00`,
  `UTC+8`).
- Offsets in the forms `+H`, `+HH`, `+HHMM`, `+HHMMSS`, `+H:M`, `+HH:MM` and `+H:MM:SS`
  (e.g. `+07:30`, `-0800`, `+080000`, `+08:00:00`, `+08:00:30`, `+080030`).
- The Java `ZoneId.SHORT_IDS` aliases `ACT`, `AET`, `AGT`, `ART`, `AST`, `BET`, `BST`, `CAT`,
  `CNT`, `CST`, `CTT`, `EAT`, `ECT`, `IET`, `IST`, `JST`, `MIT`, `NET`, `NST`, `PLT`, `PNT`,
  `PRT`, `PST`, `SST` and `VST`, which map to a region and follow its daylight saving time, and
  `EST`, `MST` and `HST`, which are the fixed offsets `-05:00`, `-07:00` and `-10:00`.
- Time zone database region ids, with or without a `/` and with or without a space before them
  (e.g. `Europe/Moscow`, `America/Los_Angeles`, `CET`, `Zulu`, `Etc/GMT+8`).

Zone ids are case sensitive, as in Spark.

## String to TimestampNTZ

Comet's native `CAST(string AS TIMESTAMP_NTZ)` implementation matches Apache Spark's behavior.
Unlike `CAST(string AS TIMESTAMP)`, this cast is timezone-independent: any timezone offset in
the input string (e.g. `+08:00`, `Z`, `UTC`) is silently discarded, and the local date-time
components are preserved as-is. Time-only strings (e.g. `T12:34:56`, `12:34`) produce `NULL`.
The result is always a wall-clock timestamp with no timezone conversion or DST adjustment.

## TimestampNTZ Casts

Comet supports the following `TIMESTAMP_NTZ` casts in Rust:

| Cast                               | Compatible | Notes                                                             |
| ---------------------------------- | ---------- | ----------------------------------------------------------------- |
| `CAST(timestamp_ntz AS STRING)`    | Yes        | Formats local time as-is, timezone-independent                    |
| `CAST(timestamp_ntz AS DATE)`      | Yes        | Extracts the date component, timezone-independent                 |
| `CAST(timestamp_ntz AS TIMESTAMP)` | Yes        | Interprets NTZ as local time in session TZ, converts to UTC epoch |
| `CAST(date AS TIMESTAMP_NTZ)`      | Yes        | Pure arithmetic, timezone-independent                             |
| `CAST(timestamp AS TIMESTAMP_NTZ)` | Yes        | Shifts UTC epoch to local time in session TZ                      |
| `CAST(string AS TIMESTAMP_NTZ)`    | Yes        | See [String to TimestampNTZ](#string-to-timestampntz) above       |

The NTZ-to-Timestamp and Timestamp-to-NTZ casts are session-timezone-dependent (the session
timezone determines the UTC offset). All other NTZ casts are timezone-independent and produce
the same result regardless of the session timezone.

## Date to String

Comet's native implementation of `CAST(date AS STRING)` matches Spark for dates within chrono's
range. For dates outside it, the cast can fail in Rust even when Spark returns a value
([#7471](https://github.com/apache/datafusion-comet/issues/7471)). Years below 1000 are
zero-padded to four digits (e.g. year 999 renders as `0999-01-01`). Years above 9999 are rendered
without truncation. The cast is timezone-independent.

## Decimal with Negative Scale to String

Casting a `DecimalType` with a negative scale to `StringType` is marked as incompatible when
`spark.sql.legacy.allowNegativeScaleOfDecimal` is `false` (the default). When that config is
disabled, Spark cannot create negative-scale decimals, so by default Comet runs Spark's
code-generated cast instead of the Rust one.

When `spark.sql.legacy.allowNegativeScaleOfDecimal=true`, the cast is compatible. Comet matches
Spark's behavior of using Java `BigDecimal.toString()` semantics, which produces scientific
notation (e.g. a value of 12300 stored as `Decimal(7,-2)` with unscaled value 123 is rendered
as `"1.23E+4"`).

## Decimal with Negative Scale to Integer and Timestamp

Casting a `DecimalType` with a negative scale to `ByteType`, `ShortType`, `IntegerType`,
`LongType` or `TimestampType` has no native implementation, and neither does casting any of the
integer types to a negative-scale `DecimalType`. Comet reports these as unsupported, which
routes them through the JVM codegen dispatcher (Spark's own generated code) inside the Comet
pipeline, so the results match Spark exactly.

These Rust kernels convert the scale to an unsigned exponent when computing a power of ten, so
they cannot handle negative scales. See
[#5013](https://github.com/apache/datafusion-comet/issues/5013).

The following casts involving negative-scale decimals run in Rust: `FloatType` and
`DoubleType`, `StringType` in both directions (subject to the config gate described above),
casts from a negative-scale decimal to `BooleanType`, and casts to another `DecimalType`.
Casts from `BooleanType` to a `DecimalType` route through the dispatcher at any scale, which is
not specific to a negative one.

## Complex Types

Comet casts arrays, structs, and maps by casting each element, field, key, and value with the
rules for primitive types, using the table for the same eval mode. A complex-type cast is
therefore compatible only when every cast it contains is compatible. For example, casting
`ARRAY<INT>` to `ARRAY<BIGINT>` has the same support level as casting `INT` to `BIGINT`, and a
struct cast with one unsupported field cast is unsupported. The rules apply at every level of
nesting, so casting `ARRAY<STRUCT<a: INT>>` to `ARRAY<STRUCT<a: BIGINT>>` also has the same
support level as casting `INT` to `BIGINT`.

| From        | To            | Support level                                                                |
| ----------- | ------------- | ---------------------------------------------------------------------------- |
| `ARRAY<T>`  | `ARRAY<U>`    | Same as `T` to `U`                                                           |
| `ARRAY<T>`  | `STRING`      | Same as `T` to `STRING`                                                      |
| `STRUCT`    | `STRUCT`      | Compatible if every field cast is compatible. Fields are matched by position |
| `STRUCT`    | `STRING`      | Compatible if the cast from every field to `STRING` is compatible            |
| `MAP<K, V>` | `MAP<K2, V2>` | Compatible if `K` to `K2` and `V` to `V2` are both compatible                |
| `MAP<K, V>` | `STRING`      | Unsupported                                                                  |

The following casts are exceptions to these rules:

- `ARRAY<DATE>` can only be cast in Rust to `ARRAY<INT>` or `ARRAY<STRING>`. Casts to other array
  types are unsupported.
- A cast from a `DATE` struct field or map value to a numeric or boolean type is unsupported. In
  Legacy mode these casts always return `NULL` (see [Date to Numeric Types](#date-to-numeric-types)).
- When `spark.sql.legacy.castComplexTypesToString.enabled=true`, casts from arrays, structs, and
  maps to `STRING` are unsupported, because Comet's Rust cast only produces Spark's default
  string format.

In Try mode, a cast between maps fails with an error when a key cannot be cast, where Spark returns
a result ([#5995](https://github.com/apache/datafusion-comet/issues/5995)). This only affects key
casts that Spark accepts under `TRY_CAST`, such as narrowing `BIGINT` to `INT`. Spark rejects a
`STRING` key cast at analysis.

## Decimal with Negative Scale to Integral Types

Casting a `DecimalType` with a negative scale, which Spark only creates when
`spark.sql.legacy.allowNegativeScaleOfDecimal=true`, to `ByteType`, `ShortType`, `IntegerType`
or `LongType` is not supported in Rust in any eval mode. The Rust kernels cannot handle a negative
scale, so Comet runs Spark's own code-generated cast instead.

## Legacy Mode

<!--BEGIN:CAST_LEGACY_TABLE-->
<!-- prettier-ignore-start -->
| | binary | boolean | byte | date | decimal | double | float | integer | long | short | string | timestamp | timestamp_ntz |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| binary | - | N/A | N/A | N/A | N/A | N/A | N/A | N/A | N/A | N/A | C | N/A | N/A |
| boolean | N/A | - | C | N/A | U | C | C | C | C | C | C | C | N/A |
| byte | C | C | - | N/A | C | C | C | C | C | C | C | C | N/A |
| date | N/A | C | C | - | C | C | C | C | C | C | C | C | C |
| decimal | N/A | C | C | N/A | - | C | C | C | C | C | C | C | N/A |
| double | N/A | C | C | N/A | C | - | C | C | C | C | C | C | N/A |
| float | N/A | C | C | N/A | C | C | - | C | C | C | C | C | N/A |
| integer | C | C | C | N/A | C | C | C | - | C | C | C | C | N/A |
| long | C | C | C | N/A | C | C | C | C | - | C | C | C | N/A |
| short | C | C | C | N/A | C | C | C | C | C | - | C | C | N/A |
| string | C | C | C | C | C | C | C | C | C | C | - | C | C |
| timestamp | N/A | U | U | C | U | U | U | U | C | U | C | - | C |
| timestamp_ntz | N/A | N/A | N/A | C | N/A | N/A | N/A | N/A | N/A | N/A | C | C | - |

**Notes:**
- **double -> decimal**: Rounding matches Spark on JDK 19 and later. On older JDKs, Spark's own result may differ for values whose shortest decimal form falls exactly on a rounding tie
- **double -> string**: String formatting can differ for floating-point values near precision limits or when scientific notation is used
- **float -> decimal**: Rounding matches Spark on JDK 19 and later. On older JDKs, Spark's own result may differ for values whose shortest decimal form falls exactly on a rounding tie
- **float -> string**: String formatting can differ for floating-point values near precision limits or when scientific notation is used
- **string -> date**: Only supports years between 262143 BC and 262142 AD
<!-- prettier-ignore-end -->
<!--END:CAST_LEGACY_TABLE-->

## Try Mode

<!--BEGIN:CAST_TRY_TABLE-->
<!-- prettier-ignore-start -->
| | binary | boolean | byte | date | decimal | double | float | integer | long | short | string | timestamp | timestamp_ntz |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| binary | - | N/A | N/A | N/A | N/A | N/A | N/A | N/A | N/A | N/A | C | N/A | N/A |
| boolean | N/A | - | C | N/A | U | C | C | C | C | C | C | U | N/A |
| byte | U | C | - | N/A | C | C | C | C | C | C | C | C | N/A |
| date | N/A | U | U | - | U | U | U | U | U | U | C | C | C |
| decimal | N/A | C | C | N/A | - | C | C | C | C | C | C | C | N/A |
| double | N/A | C | C | N/A | C | - | C | C | C | C | C | C | N/A |
| float | N/A | C | C | N/A | C | C | - | C | C | C | C | C | N/A |
| integer | U | C | C | N/A | C | C | C | - | C | C | C | C | N/A |
| long | U | C | C | N/A | C | C | C | C | - | C | C | C | N/A |
| short | U | C | C | N/A | C | C | C | C | C | - | C | C | N/A |
| string | C | C | C | C | C | C | C | C | C | C | - | C | C |
| timestamp | N/A | U | U | C | U | U | U | U | C | U | C | - | C |
| timestamp_ntz | N/A | N/A | N/A | C | N/A | N/A | N/A | N/A | N/A | N/A | C | C | - |

**Notes:**
- **double -> decimal**: Rounding matches Spark on JDK 19 and later. On older JDKs, Spark's own result may differ for values whose shortest decimal form falls exactly on a rounding tie
- **double -> string**: String formatting can differ for floating-point values near precision limits or when scientific notation is used
- **float -> decimal**: Rounding matches Spark on JDK 19 and later. On older JDKs, Spark's own result may differ for values whose shortest decimal form falls exactly on a rounding tie
- **float -> string**: String formatting can differ for floating-point values near precision limits or when scientific notation is used
- **string -> date**: Only supports years between 262143 BC and 262142 AD
<!-- prettier-ignore-end -->
<!--END:CAST_TRY_TABLE-->

## ANSI Mode

<!--BEGIN:CAST_ANSI_TABLE-->
<!-- prettier-ignore-start -->
| | binary | boolean | byte | date | decimal | double | float | integer | long | short | string | timestamp | timestamp_ntz |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| binary | - | N/A | N/A | N/A | N/A | N/A | N/A | N/A | N/A | N/A | C | N/A | N/A |
| boolean | N/A | - | C | N/A | U | C | C | C | C | C | C | U | N/A |
| byte | U | C | - | N/A | C | C | C | C | C | C | C | C | N/A |
| date | N/A | U | U | - | U | U | U | U | U | U | C | C | C |
| decimal | N/A | C | C | N/A | - | C | C | C | C | C | C | C | N/A |
| double | N/A | C | C | N/A | C | - | C | C | C | C | C | C | N/A |
| float | N/A | C | C | N/A | C | C | - | C | C | C | C | C | N/A |
| integer | U | C | C | N/A | C | C | C | - | C | C | C | C | N/A |
| long | U | C | C | N/A | C | C | C | C | - | C | C | C | N/A |
| short | U | C | C | N/A | C | C | C | C | C | - | C | C | N/A |
| string | C | C | C | C | C | C | C | C | C | C | - | C | C |
| timestamp | N/A | U | U | C | U | U | U | U | C | U | C | - | C |
| timestamp_ntz | N/A | N/A | N/A | C | N/A | N/A | N/A | N/A | N/A | N/A | C | C | - |

**Notes:**
- **double -> decimal**: Rounding matches Spark on JDK 19 and later. On older JDKs, Spark's own result may differ for values whose shortest decimal form falls exactly on a rounding tie
- **double -> string**: String formatting can differ for floating-point values near precision limits or when scientific notation is used
- **float -> decimal**: Rounding matches Spark on JDK 19 and later. On older JDKs, Spark's own result may differ for values whose shortest decimal form falls exactly on a rounding tie
- **float -> string**: String formatting can differ for floating-point values near precision limits or when scientific notation is used
- **string -> date**: Only supports years between 262143 BC and 262142 AD
<!-- prettier-ignore-end -->
<!--END:CAST_ANSI_TABLE-->
