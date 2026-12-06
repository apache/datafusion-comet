<!--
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

# Comet SQL Tests

`CometSqlFileTestSuite` is a test suite that automatically discovers `.sql` test files and
runs each query through both Spark and Comet, comparing results. This provides a lightweight
way to add expression and operator test coverage without writing Comet Scala Tests.

## Running the tests

Run all Comet SQL Tests:

```shell
./mvnw test -Dsuites="org.apache.comet.CometSqlFileTestSuite" -Dtest=none
```

Run a single test file by adding the file name (without `.sql` extension) after the suite name:

```shell
./mvnw test -Dsuites="org.apache.comet.CometSqlFileTestSuite create_named_struct" -Dtest=none
```

This uses ScalaTest's substring matching, so the argument must match part of the test name.
Test names use paths relative to `sql-tests/`, for example
`sql-file: expressions/<category>/<file>.sql [<config>]` or
`sql-file: framework/<file>.sql [<config>]`.

## Test file location

SQL test files live under:

```
spark/src/test/resources/sql-tests/
```

Expression fixtures are organized into category subdirectories:

```
expressions/
  aggregate/     -- avg, sum, count, min_max, ...
  array/         -- array_contains, array_append, get_array_item, ...
  bitwise/
  cast/
  conditional/   -- case_when, coalesce, if_expr, ...
  datetime/      -- date_add, date_diff, unix_timestamp, ...
  decimal/
  hash/
  map/           -- get_map_value, map_keys, map_values, ...
  math/          -- abs, ceil, floor, round, sqrt, ...
  misc/          -- width_bucket, scalar_subquery, ...
  string/        -- concat, like, substring, lower, upper, ...
  struct/        -- create_named_struct, get_struct_field, ...
```

SQL test framework regression fixtures live in `framework/`, such as
`framework/expect_error_class.sql`.

The test suite recursively discovers all `.sql` files under `sql-tests/`. Each file becomes one
or more ScalaTest test cases.

## File format

A test file consists of SQL comments, directives, statements, and queries separated by blank
lines. Here is a minimal example:

```sql
statement
CREATE TABLE test_abs(v double) USING parquet

statement
INSERT INTO test_abs VALUES (1.5), (-2.5), (0.0), (NULL)

query
SELECT abs(v) FROM test_abs
```

### Directives

Directives are SQL comments at the top of the file that configure how the test runs.

#### `Config`

Sets a Spark SQL config for all queries in the file.

```sql
-- Config: spark.sql.ansi.enabled=true
```

The first `=` separates the key from the value. Values containing `=`, such as base64
encryption keys, are preserved. An empty value is allowed; the key must be non-empty.

#### `ConfigMatrix`

Runs the entire file once per combination of values. Multiple `ConfigMatrix` lines produce a
cross product of all combinations.

```sql
-- ConfigMatrix: spark.sql.optimizer.inSetConversionThreshold=100,0
```

This generates two test cases:

```
sql-file: expressions/conditional/in_set.sql [spark.sql.optimizer.inSetConversionThreshold=100]
sql-file: expressions/conditional/in_set.sql [spark.sql.optimizer.inSetConversionThreshold=0]
```

Only add a `ConfigMatrix` directive when there is a real reason to run the test under
multiple configurations. Do not add `ConfigMatrix` directives speculatively.

Values are comma-separated and must be non-empty. As with `Config`, any `=` within a
value is preserved. A matrix value overrides a `Config` value for the same key.

#### `ExcludeRules`

Adds fully qualified optimizer rule names to the exclusion list. Constant folding remains
disabled by default.

```sql
-- ExcludeRules: org.apache.spark.sql.catalyst.optimizer.NullPropagation
-- ExcludeRules: org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation
```

Repeated lines are combined, and duplicate rules are removed. Rules declared through
`Config: spark.sql.optimizer.excludedRules=...` are also retained; a matrix selects the
value of that config before `ExcludeRules` and the default exclusion are added. Unknown
rules and rules Spark does not permit excluding fail the fixture rather than silently
leaving the optimizer unchanged.

Exclude `NullPropagation` when the test needs a NULL argument to reach an expression.
Disabling ConstantFolding alone does not prevent Spark from replacing `abs(NULL)` with a
NULL literal.

#### `ConstantFolding`

Lets Spark fold constants for a fixture that tests folded complex literals.

```sql
-- ConstantFolding: enabled
```

`disabled` is the default. With `enabled`, an all-literal `array(...)`, `map(...)` or
`named_struct(...)` can become a complex `Literal` before Comet sees it. This exercises
Comet's literal handling, rather than its expression constructors. Ordinary all-literal
function queries may instead fold away entirely; use column inputs when those functions
must execute in Comet. Combining `enabled` with an explicit ConstantFolding exclusion
is rejected as contradictory. Repeated `ConstantFolding` directives must agree.

Malformed configuration directives fail that fixture with its file path and source line
instead of being treated as ordinary comments. Other fixtures still run.

#### `MinSparkVersion`

Skips the file when running on a Spark version older than the specified version.

```sql
-- MinSparkVersion: 3.5
```

#### `MaxSparkVersion`

Skips the file when running on a Spark version newer than the specified version (inclusive of
that version). Use it together with `MinSparkVersion` in a paired fixture when a behavior
changed between versions and each range needs its own expected output or error class.

```sql
-- MaxSparkVersion: 3.5
```

### Statements

A `statement` block executes DDL or DML and does not check results. Use this for `CREATE TABLE`
and `INSERT` commands. Table names are automatically extracted for cleanup after the test.

```sql
statement
CREATE TABLE my_table(x int, y double) USING parquet

statement
INSERT INTO my_table VALUES (1, 2.0), (3, 4.0), (NULL, NULL)
```

Use `SET` statements to change SQL configs between queries:

```sql
-- Starts with the fixture default, ANSI disabled.
query
SELECT CAST(v AS INT) FROM my_strings

statement
SET spark.sql.ansi.enabled=true

query expect_error(CAST_INVALID_INPUT)
SELECT CAST(v AS INT) FROM my_strings
```

All SQLConf changes are restored when the fixture finishes, including on failure and
between matrix combinations. Keys changed by `SET` need not also appear in `Config`.
`RESET` is restored too, but it removes the selected setting for the remaining queries;
`RESET` without a key also resets the harness's ANSI and optimizer settings. A mid-file
`SET spark.sql.optimizer.excludedRules=...` replaces the whole exclusion list, including
the default ConstantFolding exclusion.

Enabling the codegen dispatcher through `SET` still requires an operator-checking sentinel
when the file contains `expect_error`, just as enabling it through `Config` does. A plain
`query`, `expect_native`, `expect_dispatch` or `expect_error_class` can serve as the sentinel.
Run it under the same settings as the error query.

This isolation covers SQL configs, not `USE`, temporary views or functions, or SQL
session variables. Manage those separately.

### Queries

A `query` block executes a SELECT and compares results between Spark and Comet. The query
mode controls how results are validated.

#### `query` (default mode)

Checks that the query runs natively on Comet (not falling back to Spark) and that results
match Spark exactly.

```sql
query
SELECT abs(v) FROM test_abs
```

This checks the plan's operators and the results. It does not prove that a named expression
survived optimization, or whether Comet ran it in Rust or through codegen dispatch. See
[Make sure the expression reaches Comet](#make-sure-the-expression-reaches-comet).

#### `query spark_answer_only`

Only checks that Comet results match Spark. Does not assert that the query runs natively.
Use this for expressions that Comet may not fully support yet but should still produce
correct results.

```sql
query spark_answer_only
SELECT some_expression(v) FROM test_table
```

#### `query tolerance=<value>`

Checks results with a numeric tolerance. Useful for floating-point functions where small
differences are acceptable.

The comparison ignores the sign of zero (`+0.0` matches `-0.0`) and the sign of infinity
(`+Infinity` matches `-Infinity`). Keep tolerance for ordinary values and add a plain
`query` for cases whose expected result is signed zero or signed infinity.

```sql
query tolerance=0.0001
SELECT cos(v) FROM test_trig

-- csc(-0.0) == -Infinity; a tolerance check would also accept +Infinity
query
SELECT csc(double('-0.0'))
```

#### `query expect_fallback(<reason>)`

Asserts that the query falls back to Spark and verifies the fallback reason contains the
given string.

```sql
query expect_fallback(unsupported expression)
SELECT unsupported_func(v) FROM test_table
```

#### `query expect_dispatch(<names>)` / `query expect_native(<names>)`

Checks results and coverage like a plain `query`, and additionally asserts how Comet evaluated
the named expressions.

Comet runs an expression either natively (a DataFusion expression) or through the JVM codegen
dispatcher (Spark's own `doGenCode` compiled into an Arrow batch kernel). Both produce
Spark-matching results, so a plain `query` cannot tell them apart. Use these modes on fixtures
where the mechanism is the point of the test, typically an expression whose support depends on
its argument type or on a config.

```sql
-- Config: spark.comet.exec.scalaUDF.codegen.enabled=true
-- Config: spark.comet.caseConversion.enabled=false

-- Without native case conversion, lower must route through the dispatcher
query expect_dispatch(lower)
SELECT lower(s) FROM test_lower

-- StringType bit_length must stay on the native path
query expect_native(bit_length)
SELECT bit_length(s) FROM test_bit_length
```

Names are comma-separated. A name is the expression's `prettyName` lowercased (`bit_length`,
`octet_length`, `rlike`), which is not always the SQL alias used to invoke it. Naming an
expression asserts both that it ran through the expected mechanism and that it did not run
through the other one.

A query carries one mode, so a query mixing a native and a dispatched expression has to be split
into two queries, one per mode.

#### `query ignore(<reason>)`

Skips the query entirely. Use this for queries that hit known bugs. The reason should be a
link to the tracking GitHub issue.

```sql
-- Comet bug: space(-1) causes native crash
query ignore(https://github.com/apache/datafusion-comet/issues/3326)
SELECT space(n) FROM test_space WHERE n < 0
```

#### `query expect_error(<pattern>)`

Asserts that both Spark and Comet throw an exception containing the given pattern. This mode
permits fallback to Spark and does not compare structured error classes or SQLSTATE. Use it
for unstructured exceptions or errors on an intentional fallback path. For structured errors
from Comet execution, prefer `expect_error_class` below.

The literal-only examples below check error messages; they do not establish Comet coverage.

```sql
-- Config: spark.sql.ansi.enabled=true

-- integer overflow should throw in ANSI mode
query expect_error(ARITHMETIC_OVERFLOW)
SELECT 2147483647 + 1

-- division by zero should throw in ANSI mode
query expect_error(DIVIDE_BY_ZERO)
SELECT 1 / 0

-- array out of bounds should throw in ANSI mode
query expect_error(INVALID_ARRAY_INDEX)
SELECT array(1, 2, 3)[10]
```

#### `query expect_error_class(<error_class>)`

Checks the planned Comet operators and requires Spark and Comet to throw the same exception
class, exact error class and SQLSTATE. Neither exception's cause chain may contain a
`CometNativeException`. Spark 4 also calls the error class a "condition".

The argument is a single uppercase error class, including an optional subclass separated by
a dot. It is compared exactly, so `ARITHMETIC_OVERFLOW` does not match
`BINARY_ARITHMETIC_OVERFLOW`.

```sql
-- Config: spark.sql.ansi.enabled=true

statement
CREATE TABLE division_input(n int, d int) USING parquet

statement
INSERT INTO division_input SELECT 1, 0

query expect_error_class(DIVIDE_BY_ZERO)
SELECT n / d FROM division_input
```

Read the expression inputs from Parquet columns so the error occurs during execution.
Errors raised while analyzing or planning the query fail the test. The operator check runs
before execution, using the initial plan when AQE is enabled, like the other coverage modes.
Query-context assertions remain in Scala; this mode uses `checkSparkError`'s exception-class,
error-class and SQLSTATE checks.

Fixtures that enable the codegen dispatcher and use legacy `expect_error` need a sentinel
query that checks Comet operators. A plain `query`, `expect_native`, `expect_dispatch` or
`expect_error_class` satisfies that requirement. The strict error-class mode checks its own
operators and needs no additional successful query.

## Adding a new test

1. Create an expression fixture under the appropriate subdirectory in
   `spark/src/test/resources/sql-tests/expressions/`. Create a new subdirectory if no
   existing category fits. Put SQL test framework regression fixtures in
   `spark/src/test/resources/sql-tests/framework/`.

2. Add the Apache license header as a SQL comment.

3. Add a `ConfigMatrix` directive only if the test needs to run under multiple configurations
   (e.g., testing behavior that varies with a specific Spark config). Do not add `ConfigMatrix`
   directives speculatively.

4. Create tables and insert test data using `statement` blocks. Include edge cases such as
   `NULL`, boundary values, and negative numbers. For a small unpartitioned fixture that needs
   rows together in a file, use `INSERT INTO t SELECT /*+ COALESCE(1) */ * FROM VALUES ... AS v(...)`.
   See [Make sure the expression reaches Comet](#make-sure-the-expression-reaches-comet)
   for a complete example and the limits of this setup.

5. Add `query` blocks for each expression or behavior to test. Use the default `query` mode
   when you expect Comet to run the expression natively. Use `query spark_answer_only` when
   native execution is not yet expected.

   If the expression's serde routes some input types to a native DataFusion expression and
   others through the JVM codegen dispatcher, use `expect_native(...)` and `expect_dispatch(...)`
   for those queries. A plain `query` cannot tell the two mechanisms apart, so the split is
   otherwise untested.

6. Run the tests to verify:

   ```shell
   ./mvnw test -Dsuites="org.apache.comet.CometSqlFileTestSuite" -Dtest=none
   ```

### Tips for writing thorough tests

#### Pin the mechanism where the serde chooses one

Reach for `expect_native(...)` / `expect_dispatch(...)` whenever the fixture's own comments
explain which path an input takes. That comment is a claim about behavior, and these modes are
what turn it into a test. Expressions worth annotating are the ones whose support level depends
on argument type or on a config: `round` (float and double dispatch, decimal and integral stay
native), `lower` / `upper` (dispatch by default), and anything mixing in `CodegenDispatchFallback`.

A query carries a single mode, so a query that mixes both mechanisms has to be split. That split
is usually worth doing on its own: it forces you to say which argument takes which path.

#### Cover all combinations of literal and column arguments

Comet often uses different code paths for literal values versus column references. Tests
should exercise both. For a function with multiple arguments, test every useful combination.

For a single-argument function, test both a column reference and a literal:

```sql
-- column argument (reads from Parquet, goes through columnar evaluation)
query
SELECT ascii(s) FROM test_ascii

-- literal arguments
query
SELECT ascii('A'), ascii('')
```

Cover NULL through a NULL row in the column data. `ascii(NULL)` does not test `ascii`, because
`NullPropagation` replaces it with a NULL literal unless the fixture excludes that rule.

For a multi-argument function like `concat_ws(sep, str1, str2, ...)`, test with the separator
as a column versus a literal, and similarly for the other arguments:

```sql
-- all columns
query
SELECT concat_ws(sep, a, b) FROM test_table

-- literal separator, column values
query
SELECT concat_ws(',', a, b) FROM test_table

-- all literals
query
SELECT concat_ws(',', 'hello', 'world')
```

**Note on constant folding:** Normally Spark constant-folds all-literal expressions during
planning, so Comet would never see them. However, `CometSqlFileTestSuite` automatically
disables constant folding (by excluding `ConstantFolding` from the optimizer rules), so that
rule does not remove all-literal expressions before Comet sees them. Other optimizer rules, such as
`NullPropagation`, and Comet's own plan-time literal handling can still remove them, so an
all-literal query is not guaranteed to exercise the expression in Comet. See
[Make sure the expression reaches Comet](#make-sure-the-expression-reaches-comet).
`ConstantFolding: enabled` opts out of the default exclusion for fixtures that deliberately
test folded literals.

#### Make sure the expression reaches Comet

A passing `query` shows that Comet planned the operators and matched Spark's results. It does
not show that the expression under test was still in the plan. Watch for these traps:

- **NULL literal arguments.** `NullPropagation` replaces a null-intolerant expression that has a
  NULL literal argument, such as `abs(NULL)`, with a NULL literal. Put NULLs in the table data, or
  see [`ExcludeRules`](#excluderules).
- **Literal casts.** When a `CAST` of a literal evaluates successfully, Comet evaluates it on
  the JVM while planning and sends only the result, so Comet's Rust cast never runs. Expression
  coverage still lists the cast as native, so `expect_native` does not catch this. A literal
  cast that fails to evaluate is routed through the codegen dispatcher or falls back to Spark.
  Some column casts are also planned as a NULL literal, such as `DATE` to a numeric type with
  ANSI disabled. Read cast inputs from Parquet columns.
- **Inline `VALUES`.** Spark's `ConvertToLocalRelation` evaluates an eligible `Project` or
  `Filter` over an inline `VALUES` table during optimization, so Comet only sees the result.
  Read inputs from a Parquet table instead.
- **Tiny files.** Tests run on `local[5]`, so a small `INSERT ... VALUES` can write several
  tiny files, often one row each, which can leave the expression with only one-row batches. For a
  small unpartitioned table whose rows should be written to a single file, use
  `INSERT INTO t SELECT /*+ COALESCE(1) */ * FROM VALUES ... AS v(...)`. This does not fix the
  batch size or the row order.
- **Regex escapes.** With the default `spark.sql.parser.escapedStringLiterals=false`, Spark
  processes backslash escapes in SQL string literals, so `'\d'` reaches the regex as `d`.
  Write a raw string, `r'\d'`, or double the backslash, `'\\d'`.
- **Session time zone.** The default time zone comes from the JVM. Pin it with
  `-- Config: spark.sql.session.timeZone=UTC` (or another zone) when results depend on it.

For signed zero, see [Cover edge cases](#cover-edge-cases). For how `SET` and `Config` changes
are scoped, see [Statements](#statements).

This example reads a string column from Parquet, so the Rust-implemented string-to-int cast
runs on valid values, on `'abc'` (NULL, because the suite disables ANSI by default) and on a
NULL:

```sql
statement
CREATE TABLE test_cast_input(s string) USING parquet

statement
INSERT INTO test_cast_input SELECT /*+ COALESCE(1) */ * FROM VALUES
  ('12'), ('-7'), ('abc'), (NULL) AS v(s)

query
SELECT s, CAST(s AS INT) FROM test_cast_input
```

#### Cover edge cases

Include edge-case values in your test data. The exact cases depend on the function, but
common ones include:

- **NULL values** -- every test should include NULLs
- **Empty strings** -- for string functions
- **Zero, negative, and very large numbers** -- for numeric functions
- **Boundary values** -- `INT_MIN`, `INT_MAX`, `NaN`, `Infinity`, `-Infinity` for numeric
  types
- **Signed zero** -- Spark parses a bare `-0.0` as `decimal(1,1)`, which has no signed
  zero, so coercion to `float`/`double` yields `+0.0`. `CAST(-0.0 AS DOUBLE)` and
  `CAST(-0.0 AS FLOAT)` have the same problem because the cast source is still the
  decimal literal. Use the double literal `-0.0D`, `CAST(-0.0D AS FLOAT)` for a float,
  or `double('-0.0')` / `float('-0.0')` (equivalently `CAST('-0.0' AS DOUBLE)`), all of
  which keep the sign. Spark's array comparator also treats `+0.0` and `-0.0` as
  equal, so `sort_array(...)` is not a unique projection when both signs are present
  (the SQL test comparator distinguishes the bits). Prefer a sign-aware form such as
  `sort_array(transform(arr, x -> cast(x AS string)))`. A `query tolerance=...` check
  likewise treats the two zero signs as equal, and `+Infinity` / `-Infinity` as equal,
  so signed-zero and signed-infinity results need a separate plain `query`.
- **Special characters and multibyte UTF-8** -- for string functions (e.g. `'é'`, `'中文'`,
  `'\t'`)
- **Empty arrays/maps** -- for collection functions
- **Single-element and multi-element collections** -- for aggregate and collection functions

#### One file per expression

Keep each `.sql` file focused on a single expression or a small group of closely related
expressions. This makes failures easy to locate and keeps files readable.

#### Use comments to label sections

Add SQL comments before query blocks to describe what aspect of the expression is being
tested. This helps reviewers and future maintainers understand the intent:

```sql
-- literal separator with NULL values
query
SELECT concat_ws(',', NULL, 'b', 'c')

-- empty separator
query
SELECT concat_ws('', a, b, c) FROM test_table
```

### Using agentic coding tools

Writing thorough SQL test files is a task well suited to agentic coding tools such as
Claude Code. You can point the tool at an existing test file as an example, describe the
expression you want to test, and ask it to generate a complete `.sql` file covering all
argument combinations and edge cases. This is significantly faster than writing the
combinatorial test cases by hand and helps ensure nothing is missed.

For example:

```
Read the test file spark/src/test/resources/sql-tests/expressions/string/ascii.sql
and the documentation in docs/source/contributor-guide/sql-file-tests.md.
Then write a similar test file for the `reverse` function, covering column arguments,
literal arguments, NULLs, empty strings, and multibyte characters.
```

## Handling test failures

When a query fails due to a known Comet bug:

1. File a GitHub issue describing the problem.
2. Change the query mode to `ignore(...)` with a link to the issue.
3. Optionally add a SQL comment above the query explaining the problem.

```sql
-- GetArrayItem returns incorrect results with dynamic index
query ignore(https://github.com/apache/datafusion-comet/issues/3332)
SELECT arr[idx] FROM test_get_array_item
```

When the bug is fixed, remove the `ignore(...)` and restore the original query mode.

## Architecture

The test infrastructure consists of two Scala files:

- **`SqlFileTestParser`** (`spark/src/test/scala/org/apache/comet/SqlFileTestParser.scala`) --
  Parses `.sql` files into a `SqlTestFile` data structure containing directives, statements,
  and queries.

- **`CometSqlFileTestSuite`** (`spark/src/test/scala/org/apache/comet/CometSqlFileTestSuite.scala`) --
  Discovers test files at suite initialization time, generates ScalaTest test cases for each
  file and config combination, and executes them using `CometTestBase` assertion methods.

Tables created in test files are automatically cleaned up after each test.
