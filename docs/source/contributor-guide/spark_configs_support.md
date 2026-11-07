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

# Supported Spark Configurations

This document tracks Spark SQL configurations that affect Comet's behavior. For each
configuration we record which Comet expressions or operators are influenced, what
verification has been performed, and any known gaps.

## How to Read This Document

The status column uses these values:

- **Supported** -- Comet honors every value of the config within the Comet pipeline and
  produces results matching Spark. The execution path may be Rust-implemented or use the JVM
  codegen dispatcher, as noted for each config.
- **Partial** -- Comet keeps the affected expressions in the Comet pipeline for some values
  of the config but falls back to Spark for others, or keeps them in the Comet pipeline but
  with documented incompatibilities.
- **Falls back** -- Comet does not run the affected expressions in the Comet pipeline under
  this config and always defers to Spark.
- **Unaudited** -- the config's interaction with Comet has not yet been verified.

## Audited Configurations

- `spark.sql.legacy.followThreeValuedLogicInArrayExists`
  - Default: `true`
  - Status: Supported (JVM codegen dispatch)
  - Affected expression: `exists`
  - Spark versions checked: 3.4.3, 3.5.8, 4.0.2, 4.1.2
  - Date: 2026-07-22
- `spark.sql.legacy.timeParserPolicy`
  - Default: `EXCEPTION`
  - Status: Partial (see notes)
  - Affected expressions: `date_format`, `from_unixtime`, `unix_timestamp`, `to_unix_timestamp`, `to_timestamp`, `to_timestamp_ntz`, `to_date`, `try_to_date` (Spark 4.1+), `try_to_timestamp` (Spark 3.4+)
  - Spark versions checked: 3.4.3, 3.5.8, 4.0.1, 4.1.2
  - Date: 2026-07-18
- `spark.sql.parquet.binaryAsString`
  - Default: `false`
  - Status: Partial (see notes)
  - Affected operator: native Parquet scan
  - Spark versions checked: 3.4.3, 3.5.9, 4.0.4, 4.1.3, 4.2.0, 4.3.0
  - Date: 2026-10-21

## Audit Notes

### `spark.sql.legacy.followThreeValuedLogicInArrayExists`

**Source.** Spark captures
`SQLConf.LEGACY_ARRAY_EXISTS_FOLLOWS_THREE_VALUED_LOGIC` in the
`ArrayExists.followThreeValuedLogic` constructor field. If no predicate result is `true` but at
least one result is `null`, `exists` returns `null` when the config is `true` and `false` when it
is `false`. A matching element still returns `true`, while a null input array still returns
`null`, under either value.

**Comet status.** With the setting `true` (the default), `CometArrayExists` runs an eligible lambda in Rust
as DataFusion's `array_any_match`, which has the same three-valued result: NULL when no
element matches but the predicate was NULL for some. With the setting `false`, and for every other lambda,
`CometArrayExists` routes Spark's `ArrayExists` expression through the JVM codegen dispatcher. The dispatcher
evaluates the Spark expression carrying the captured `followThreeValuedLogic` value inside the Comet pipeline, so
both config values preserve Spark's semantics. If the dispatcher is disabled, the affected Comet operator falls
back to Spark rather than executing with different semantics.

**Test coverage.** `spark/src/test/resources/sql-tests/expressions/array/exists.sql` uses a
`ConfigMatrix` to run both values and covers null arrays, empty arrays, matching predicates,
no-match predicates with a null result, and predicates whose every result is null. The default
`query` mode compares with Spark and requires a Comet operator. `CometCodegenHOFSuite` separately
wraps the divergent column-backed case in `assertCodegenRan` and
`checkSparkAnswerAndOperator`, directly verifying dispatcher activity and preventing the test
from passing through silent Spark fallback.

### `spark.sql.legacy.timeParserPolicy`

**Source.** `SQLConf.LEGACY_TIME_PARSER_POLICY` selects the formatter used by
`TimestampFormatter` and `DateFormatter`:

- `LEGACY` -- `java.text.SimpleDateFormat` / `FastDateFormat`. Lenient parsing.
- `CORRECTED` -- `java.time.DateTimeFormatter` via `Iso8601TimestampFormatter`. Strict.
- `EXCEPTION` (default) -- same parser as `CORRECTED`, plus
  `DateTimeFormatterHelper.checkParsedDiff` raises `SparkUpgradeException`
  (`INCONSISTENT_BEHAVIOR_CROSS_VERSION`) when the new parser fails on input that the
  legacy parser would have accepted. Pattern validation also raises
  `SparkUpgradeException` when a pattern is recognized only by the legacy formatter
  (this check applies under both `CORRECTED` and `EXCEPTION`).

**Affected expressions.** Determined by tracing `TimestampFormatterHelper`,
`TimestampFormatter(...)`, and `DateFormatter(...)` usage in
`sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/datetimeExpressions.scala`
across Spark 3.4, 3.5, 4.0, and 4.1. Three expression classes mix in
`TimestampFormatterHelper`:

- `DateFormatClass` -- `date_format`
- `FromUnixTime` -- `from_unixtime`
- `ToTimestamp` (abstract) -- `UnixTimestamp` (`unix_timestamp`),
  `ToUnixTimestamp` (`to_unix_timestamp`), `GetTimestamp` (used by
  `ParseToTimestamp` for `to_timestamp` / `to_timestamp_ntz`, `ParseToDate` for
  `to_date`, and Spark 4's `try_to_timestamp`)

`Cast` between strings and date / timestamp also reads the policy via the default
formatters but is tested separately by `CometNativeCastSuite` and is out of scope here.

**Comet status.** None of the native implementations consult
`legacyTimeParserPolicy` directly. Comet instead uses native implementations only for
policy-independent cases and routes policy-sensitive expressions through Spark's own
expression code via the Arrow-direct codegen dispatcher. In particular,
`to_timestamp`, `to_timestamp_ntz`, `to_date`, `try_to_date`, and
`try_to_timestamp` are rewritten by Spark to `Cast` or `GetTimestamp` before Comet
sees the plan. Supported casts run in Rust, while `GetTimestamp` runs through the
codegen dispatcher and therefore preserves Spark's selected parser policy inside the
Comet pipeline. Other affected expressions use a mixture of Rust-implemented, codegen-dispatch,
and fallback paths:

- `date_format` is `Compatible` only for a small whitelist of formats under UTC; the
  whitelisted formats happen to produce identical output under all three policies.
  Other formats route through the codegen dispatcher.
- `from_unixtime` uses the native implementation for its default format when
  `spark.comet.expression.FromUnixTime.allowIncompatible=true` is set; otherwise
  it routes through the codegen dispatcher.
- `unix_timestamp(<timestamp_or_date>)` does not call the formatter at all; the
  string-input overload routes through the codegen dispatcher and preserves Spark's
  selected parser policy.
- `to_unix_timestamp` routes through the codegen dispatcher.

If a Comet contributor adds Rust string-format parsing or extends the date_format
whitelist, this audit should be revisited and the policy must be honored explicitly.

**Test coverage.** `spark/src/test/resources/sql-tests/expressions/datetime/`:

- One ConfigMatrix file per originally audited expression covering convergent
  inputs under `LEGACY,CORRECTED,EXCEPTION` (`*_time_parser_policy.sql`).
  `try_to_date`, added in Spark 4.1, is tested in
  `try_datetime.sql` but has not yet been added to the parser-policy matrix.
- Per-policy files locking in divergent behavior:
  - `_legacy.sql` -- lenient inputs (single-digit fields, out-of-range values,
    trailing characters) and legacy-only pattern tokens (`'aaaa'`).
  - `_corrected.sql` -- the same inputs return null; legacy-only tokens raise
    `INCONSISTENT_BEHAVIOR_CROSS_VERSION.DATETIME_PATTERN_RECOGNITION` at formatter
    creation.
  - `_exception.sql` -- the same inputs raise
    `INCONSISTENT_BEHAVIOR_CROSS_VERSION.PARSE_DATETIME_BY_NEW_PARSER` at parse time.

**Findings.** All 42 generated test cases pass on Spark 3.4.3, 3.5.8, and 4.0.1. No
Comet bugs were uncovered by the original audit. The `try_to_timestamp` policy tests
use the default `query` mode to enforce both result correctness and execution within
the Comet pipeline. Tests for expressions with known fallback paths continue to use
`query spark_answer_only`.

### `spark.sql.parquet.binaryAsString`

**Source.** When enabled, Spark infers unannotated Parquet `BINARY` columns as
`StringType`. Parquet files written by Spark carry Spark schema metadata, so this
configuration does not change the types inferred for those files. The inference in
`ParquetToSparkSchemaConverter` and the `BINARY` cases of `ParquetFilters` are the same in every
Spark version listed above.

**Comet status.** Comet honors the configuration in the native Parquet scan. When enabled,
its logical read schema uses Arrow `Binary` for top-level strings and a projection decodes those
bytes to valid UTF-8. For unencrypted files, the reader derives a private field marker from each
column's actual Parquet UTF8 annotation. The expression adapter uses that marker to remove the
synthetic binary-to-string round trip for validated string columns. An Arrow `Utf8` type alone is
not enough: JSON and an `ARROW:schema` string hint over unannotated BINARY do not imply validation.
Encrypted scans retain the decode because rebuilding the footer would lose private decryption
state in the pinned Parquet API. The default `false` continues to infer unannotated BINARY as
`BinaryType`.

The reader validates file conversions against Spark's original requested schema, before the
intermediate binary type can admit a conversion Spark rejects. In particular, fixed-length byte
arrays requested as strings fail at the first data-page request. Empty files and files discarded
by format pruning do not trigger a deferred conversion error, while row filtering cannot hide one.

**Filter pushdown.** The scan rewrites `=`, `IN` and `IS [NOT] NULL` on a top-level string column
to raw-byte comparisons where safe, so `value = 'one'` becomes `value = X'6F6E65'`. A malformed
value decodes to a string containing `U+FFFD`, so equality and IN require literals without that
character. The expression adapter restores direct string comparisons for annotated columns.

Other simple predicates, including ranges, `LIKE`, `NOT IN` and literals containing `U+FFFD`,
reach the reader with the same decoding expression used by the output projection. Function calls
remain above the scan to preserve their error behavior. On validated UTF8 columns,
removing that expression exposes the original predicate to statistics pruning. On unannotated
columns the decode remains, so a range cannot incorrectly prune using raw bytes whose ordering
may differ from decoded strings. Row filters can evaluate the decoded predicate. Spark's Filter
above the scan still re-evaluates every data filter. Join and TopK dynamic filters accept only
integer keys; a filter pushed onto the scan's string output is mapped through its decoding
projection in the same way.

Compared with Spark, Comet can prune more on unannotated columns: Spark does not push string
`=` or `IN` literals onto an unannotated BINARY column, though it pushes null checks. Annotated
UTF8 columns in unencrypted files retain equality, range and LIKE pruning with the setting on.

**Test coverage.** `ParquetReadV1Suite` covers inferred schemas, malformed bytes, native execution,
partitioned files, annotated strings, filters, joins and top-k, with row filtering off and on. It
also checks that an explicit string schema over fixed-length binary raises Spark's conversion
error, while an explicit binary schema reads successfully. Native tests check row-group pruning
for equality, ranges, LIKE, IN and NOT IN, decoded comparisons on malformed bytes, and mixed
annotated/unannotated files. They cover fixed-length binary errors with and without row filters,
including a filter that would discard every row, and the empty-file exception. Adapter and reader
tests check that decode removal requires a marker derived from the Parquet annotation, rather
than trusting an Arrow string hint or a marker supplied by the file.

**Known divergences.** Decoding is not byte-preserving, so the differences described in
[Strings with non-UTF-8 bytes](../user-guide/latest/compatibility/index.md) apply to any
malformed value this configuration surfaces: byte-level round trips, `octet_length`,
hashing, and value identity, where two distinct malformed sequences both become `U+FFFD`.
This is the same trade-off taken by `CAST(binary AS string)` (#4763) and by the FFI import
boundary (#5310).
