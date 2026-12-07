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

# Compatibility Guide

Comet aims to provide consistent results with the version of Apache Spark that is being used.

This guide documents areas where Comet's behavior is known to differ from Spark. Topics are grouped by subsystem:

- **Parquet and Iceberg**: limitations, differences from Spark, and known issues for reading and
  writing Parquet files and Iceberg tables. These live with the data source, on the
  [Parquet](../parquet.md) and [Iceberg](../iceberg.md) pages.
- **Floating-point comparison**: NaN and signed-zero handling in comparisons.
- **Regular expressions**: differences between the Rust regexp crate and Java's regex engine.
- **Operators**: operator-level compatibility notes, including window functions and round-robin partitioning.
- **Expressions**: per-expression compatibility notes, including cast.
- **JSON**: choosing between the Rust and Spark-compatible engines for JSON expressions.
- **Spark versions**: version-specific known issues and limitations.

## Compatible by default, opt in to native implementations

Comet runs a Spark-compatible implementation of every supported expression by default. Some
expressions also have a native implementation that can differ from Spark for certain
inputs. These are not used unless you opt in by setting the relevant
`spark.comet.expression.<Name>.allowIncompatible=true` config (a few use a dedicated config, noted
per expression below), after which you accept the documented differences.

You can discover where an opt-in native implementation is available for a specific query in the
verbose extended explain output. A `[COMET-INFO: ...]` segment points at an available native
implementation and does not mean the operator falls back to Spark. This is distinct from
`[COMET: ...]`, which records a reason an operator did fall back.

## Native and codegen-dispatch implementations

Some Spark expressions have two implementations in Comet:

- A **codegen-dispatch** implementation that runs Spark's own generated code for the
  expression inside the Comet pipeline (via the Arrow-direct codegen dispatcher). This
  produces byte-exact Spark results at the cost of one JNI round-trip per batch. It is gated
  globally by `spark.comet.exec.scalaUDF.codegen.enabled` (enabled by default); when the
  dispatcher is disabled, these expressions fall back to Spark.
- A **native** (Rust / DataFusion) implementation that avoids the JNI round-trip but has
  known semantic differences from Spark for some inputs or patterns.

Because the codegen-dispatch path matches Spark exactly, Comet uses it by **default**. The
native implementation is **opt-in per expression** via that expression's
`spark.comet.expression.<ExprClassName>.allowIncompatible=true` flag, which declares that you
accept its differences from Spark. There is no global opt-in. When the native implementation is
enabled but a specific input or pattern has no native implementation, Comet routes that case back
through the codegen dispatcher rather than running something incompatible.

This is the model behind the [regular expression](regex.md) and [JSON](json.md) families,
which document their per-expression configs and the specific differences to expect.

This is distinct from expressions that have **no** codegen-dispatch path: there, the
incompatible cases fall back to Spark by default, and `allowIncompatible=true` runs the native
(incompatible) implementation instead. Aggregate functions such as `mode` are the main example,
because the codegen dispatcher covers only scalar expressions; see the
[expression reference](../expressions.md) for which expressions have incompatible cases.

## Strings with non-UTF-8 bytes

Spark's `StringType` can hold arbitrary bytes, including sequences that are not valid UTF-8 (for
example `CAST(X'FF' AS STRING)`). Arrow's string type requires valid UTF-8, so Comet cannot store
the raw bytes in an Arrow string. When Comet produces a string from arbitrary bytes (such as
`CAST(binary AS string)`, a columnar shuffle, or a nested Parquet BINARY value read as a string),
it decodes them the same way the JVM does
(`new String(bytes, UTF_8)`), replacing each ill-formed sequence with the Unicode replacement
character `U+FFFD`. Spark itself applies the identical replacement whenever such a string is
materialized (collected, printed, or passed to most string functions), so the rendered result
matches Spark.

Decoding is not byte-preserving, so results can differ from Spark for any operation that works on the
underlying bytes rather than on the rendered text:

- **Round-trips.** Spark keeps the original bytes, so `CAST(CAST(X'FF' AS STRING) AS BINARY)` returns
  `X'FF'`, whereas Comet returns the UTF-8 encoding of `U+FFFD` (`X'EFBFBD'`). `octet_length` and
  hashing of such a string differ for the same reason.
- **Value identity.** Decoding maps every ill-formed sequence onto the same `U+FFFD`, so two Spark
  strings that hold different bytes can become equal in Comet. For example, with `b = X'FF'`,
  `CAST(b AS STRING) = CAST(X'EFBFBD' AS STRING)` is `false` in Spark (`UTF8String` compares the raw
  bytes) but `true` in Comet. Equality, joins, grouping, ordering, and byte-based string functions
  such as `contains` can therefore disagree with Spark when non-UTF-8 bytes are involved.

Both differences require string data that is not valid UTF-8. Comet's native Parquet scan never
produces such strings from UTF8-annotated columns (it rejects them, see below), and neither do most
string expressions. They can reach Comet in these ways, which are the ones to check before relying on
a result:

- **Parquet BINARY columns read as strings.** A BINARY column without the UTF8 annotation can hold
  bytes that are not valid UTF-8 when it is read as `string`, through the read schema or
  `spark.sql.parquet.binaryAsString=true`. Comet decodes such a value in a struct field, list element
  or map value, and in a top-level column that reaches its schema adapter as binary. Map keys and
  top-level values that DataFusion reads directly as strings bypass decoding. See
  [Parquet](../parquet.md#reads-that-differ-from-spark).
- **Text files.** Spark's Text reader keeps the bytes of each line as they are, so a Text file in an
  encoding other than UTF-8, such as Latin-1, holds strings that are not valid UTF-8. Comet decodes
  them when it converts a Text scan to Arrow, which it does only when
  `spark.comet.convert.text.enabled=true` (see [Data sources](../datasources.md#text)), or, as a
  deprecated alternative, when `spark.comet.sparkToColumnar.enabled=true` and
  `spark.comet.sparkToColumnar.supportedOperatorList` names the scan. For example, with a Text file
  holding the bytes `1 caf\xE9`, `hex(value)` returns `3120636166EFBFBD` instead of Spark's
  `3120636166E9`, and `length` of `2 na\xEFve` is 7 instead of 5. Spark decodes CSV files as it reads
  them, so they never hold such strings, and its JSON reader treats a line with such bytes as
  malformed, so only the corrupt record column keeps them. Spark's ORC and Avro readers keep stored
  bytes without checking them, but those formats define strings as UTF-8, so only a malformed file is
  affected.
- **Comet columnar shuffle.** When Comet shuffles rows that come from a Spark operator, such as a
  Text scan or a Spark partial aggregate, it converts them to Arrow and decodes their strings in the
  same way. It does this with the default `spark.comet.shuffle.mode=auto`, so, for example,
  repartitioning a Latin-1 Text table can return `U+FFFD` where Spark keeps the original bytes.
  Setting `spark.comet.shuffle.mode=native` keeps such shuffles on Spark.
- **`CAST(binary AS STRING)`.** Comet decodes the bytes where Spark keeps them. Because `min` and `max`
  over strings run in Comet, a cast below them is decoded before the comparison, and the two can swap.
  With `b` holding `X'80'` and `X'C3A9'`, Spark returns `min(CAST(b AS STRING))` = the `0x80` string
  and `max` = `é`, whereas Comet returns `min` = `é` and `max` = `U+FFFD`. This is the ordering
  difference above. If the cast input can hold bytes that are not valid UTF-8, disable Comet for the
  query. When the cast is the direct argument of `min` or `max`, a narrower alternative is to set
  `spark.comet.expression.Min.enabled=false`, `spark.comet.expression.Max.enabled=false` and
  `spark.comet.shuffle.mode=native`. All three are needed: with only the first two, the aggregate
  runs in Spark, but Comet's columnar shuffle still decodes its partial results. These settings are
  not enough when the cast is in a projection below the aggregate, for example
  `SELECT min(s) FROM (SELECT CAST(b AS STRING) AS s FROM t)`, because that projection runs in
  Comet and decodes the bytes before the aggregate sees them.

Consistent handling of invalid UTF-8 across all of Comet's string paths is tracked by
[#4764](https://github.com/apache/datafusion-comet/issues/4764).

Separately, Comet's native Parquet scan currently rejects string columns whose stored bytes are not
valid UTF-8 rather than reading them like Spark
([#4121](https://github.com/apache/datafusion-comet/issues/4121)).

## ANSI errors from rows skipped by LIMIT

Comet operators evaluate batches of rows. With `spark.sql.ansi.enabled=true`, some `LIMIT`
plan shapes can therefore raise an expression error from a row that Spark stops before evaluating.
For example, with a Parquet batch read in the order `(id, value) = (0, '0'), (1, '1')`:

```sql
SELECT value FROM t
WHERE CAST(IF(id = 1, 'bad', value) AS INT) >= 0
LIMIT 1
```

Spark returns `'0'` after the first row matches. Comet can evaluate the filter predicate on the
second row in the same batch and raise `CAST_INVALID_INPUT`. SQL without `ORDER BY` does not
guarantee this input order; the example describes a physical scan order that exposes the difference.

With `spark.comet.exec.localLimit.enabled=true` (the default), Comet caps projection input at the
limit when `CollectLimit`, `LocalLimit`, or `GlobalLimit` directly consumes the projection. This
protects the projection's expressions from evaluating rows beyond the limit, but does not bound
evaluation inside its child operators. Throwing filter predicates and a second projection below
the first remain affected. These limitations and the investigation of already-ordered
`TakeOrderedAndProject` inputs are tracked in
[#7147](https://github.com/apache/datafusion-comet/issues/7147).

An error on a row absent from the final result is not always a mismatch: Spark can also need to
evaluate that row, for example to sort the input or process an `OFFSET` prefix. The projection
input cap includes that prefix. When `GlobalLimit` and the projection share a whole-stage codegen
stage, Spark can skip evaluating the prefix, while Comet still evaluates it. Comet can therefore
raise an error that Spark does not. The input cap does not address this existing difference.

## ANSI errors skipped by filters and projections

With `spark.sql.ansi.enabled=true`, Spark can raise an error on an expression that
Comet skips. The examples below show `DIVIDE_BY_ZERO`. The same difference can occur
with other ANSI errors, such as `CAST_INVALID_INPUT` when casting a malformed string
to an integer.

The examples use Spark's default code generation settings and a Parquet table `t`
with these two rows in the same row group.

| x   | y    | p     | q     |
| --- | ---- | ----- | ----- |
| 1   | 1    | true  | true  |
| 0   | NULL | false | false |

```sql
SELECT x FROM t WHERE y IS NOT NULL AND abs(10 DIV x) > 0
```

`CometFilter` skips the row with `y = NULL` and returns `1`. Spark's whole-stage filter
checks a column for NULL when a predicate first needs it. The comparison needs only
`x`, so Spark divides by zero before checking `y`. With `spark.sql.codegen.wholeStage=false`,
Spark checks `y` first. Lowering `spark.sql.codegen.hugeMethodLimit` disables whole-stage
code generation for the stage only when a compiled method exceeds the limit.

With `spark.comet.parquet.rowFilterPushdown.enabled=true`, the Comet Parquet scan can
evaluate both predicates during decoding and reorder them. If the scan checks
`y IS NOT NULL` first, it skips the row. If it divides first, the scan itself raises
`DIVIDE_BY_ZERO`. See [Parquet filter pushdown](../parquet.md#filter-pushdown--late-materialization).

```sql
SELECT x <> 0 AND abs(10 DIV x) + abs(10 DIV x) > 1 AS b FROM t
```

`CometProject` returns `false` for `x = 0`. With subexpression elimination enabled,
Spark's generated projection computes the repeated `abs(10 DIV x)` before testing
`x <> 0` and raises. This can happen even with whole-stage code generation disabled.

```sql
SELECT x FROM t WHERE (p OR (q AND 10 DIV x > 0)) AND 10 DIV x < 100
```

With subexpression elimination enabled for filters, Spark 4.2's whole-stage filter
computes the shared `10 DIV x` before testing `p` or `q`. Both are false on the
second row, so `CometFilter` rejects it without dividing, while Spark raises.

To run filters in Spark, set `spark.comet.exec.filter.enabled=false`. For Parquet,
also set `spark.comet.parquet.rowFilterPushdown.enabled=false` (the default) so the
scan does not evaluate the predicates first. To run projections in Spark, set
`spark.comet.exec.project.enabled=false`. To run the whole query in Spark, set
`spark.comet.enabled=false`. See
[#7480](https://github.com/apache/datafusion-comet/issues/7480).

## Errors from AssertNotNull

Spark adds `AssertNotNull` when a nullable value is written into a `NOT NULL` column, struct field,
array element or map value of a DataSource V2 table, such as an Iceberg table. This includes `UPDATE`
and `MERGE` assignments. When the check finds a NULL, Comet raises the same error as Spark. The
checks on array elements and map values sit inside a lambda, which runs through the JVM codegen
dispatcher.

Spark rejects `spark.sql.storeAssignmentPolicy=LEGACY` for DataSource V2 writes, so these writes
always carry the check, and it raises the error whether or not ANSI mode is on.

Comet checks a whole batch at a time, where Spark checks one row at a time. So a write whose batch
holds more than one bad value can fail with a different error than Spark's: one that names another
column, or another kind of error, such as a cast overflow from another row.

An `AssertNotNull` that you build yourself with the DataFrame API can also fail on a row that Spark
never evaluates it for:

- as an operand of a null-intolerant operator, such as `a + assertnotnull(b)` on a row where `a` is
  NULL
- in an `IN` list, such as `a IN (assertnotnull(b))` on a row where `a` is NULL
- as the argument of an aggregate that has a `FILTER` clause
- under a `LIMIT` that does not directly consume its projection, in the cases described in
  [ANSI errors from rows skipped by LIMIT](#ansi-errors-from-rows-skipped-by-limit)

Spark's own write plans do not put the check in any of these places. A write such as
`INSERT INTO t SELECT * FROM src LIMIT 5` puts it directly under the limit, where Comet checks only
the rows the limit reads. A write with `GROUP BY` or `DISTINCT` puts it in the aggregate. Under
a `LIMIT`, Spark checks only the groups the limit reads, so Comet leaves that aggregate to Spark. When Spark plans the check's projection below
an `OFFSET` with no shuffle in between, as Spark 4.1 and later do for a write with an `OFFSET`, Spark
checks only the rows the `OFFSET` keeps, so Comet leaves that projection to Spark too. When
`spark.comet.exec.localLimit.enabled` is false, Comet leaves an `AssertNotNull` outside a lambda to
Spark, but the checks on array elements and map values still run in Comet through the codegen
dispatcher, and can fail on a row past a `LIMIT`.

## ANSI-mode error classes and messages

Under `spark.sql.ansi.enabled=true`, several Rust error paths raise the error at the correct
input but with a different exception type, error class, SQLSTATE, or message text than Spark.
Code that catches `SparkException` and only asserts on message substrings is unaffected; code that
inspects the exception class, `getCondition()`, or the parameterised error class will observe
divergence:

- Spark 4.2 introduced additional ANSI arithmetic overflow behavior differences that Comet does
  not yet track ([#4967](https://github.com/apache/datafusion-comet/issues/4967)).

## Known result-value divergences

The following Rust-implemented paths can return different values or raise errors that Spark does
not raise for edge-case inputs.
Most also have entries in the per-category expression pages linked above; they are collected here
so users hunting an unexpected value have a single place to check. Parquet and Iceberg reads and
writes have their own lists, under Known Issues on the
[Parquet](../parquet.md#known-issues) and [Iceberg](../iceberg.md#known-issues) pages:

- Comet's `RANGE` window frames with an explicit `PRECEDING` / `FOLLOWING` offset diverge from
  Spark when the boundary arithmetic overflows for a `DATE` `ORDER BY` column
  ([#5022](https://github.com/apache/datafusion-comet/issues/5022)).
- Grouped ANSI decimal `AVG` can evaluate an overflowing group in a batch even when Spark would
  stop before that group at `LIMIT`. It still runs in Comet with this error-timing difference;
  disabling `spark.comet.exec.aggregate.enabled` restores Spark's aggregate evaluation.
  On final result overflow, Comet's error message prints the average rounded to the result scale;
  Spark 4.0 prints the quotient truncated to 39 fractional digits.
- Ungrouped decimal `SUM` keeps an unbounded intermediate and checks the result precision only
  when a partial is written out or the sum is evaluated, which matches Spark's whole-stage codegen
  path. Without codegen Spark buffers the aggregate in an `UnsafeRow` and latches as soon as a
  running sum leaves the precision. Comet falls back at precision 38 when codegen is disabled by
  `spark.sql.codegen.wholeStage`, by `spark.sql.codegen.factoryMode=NO_CODEGEN` on Spark 3.5+,
  by an imperative sibling aggregate, by an expression Spark cannot compile such as a lambda function,
  or by the `spark.sql.codegen.maxFields` limit on the aggregate's own output and inputs, but not
  when Spark abandons codegen at runtime, after a compile failure under
  `spark.sql.codegen.fallback` or when the generated code exceeds
  `spark.sql.codegen.hugeMethodLimit`, where an intermediate overflow that later cancels out
  returns `NULL` (or raises under ANSI) in Spark but the recovered value in Comet.
