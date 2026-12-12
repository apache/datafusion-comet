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

# Operator Compatibility

## Observations

`CollectMetricsExec`, used by `DataFrame.observe`, preserves Spark's observation counters while
passing the original Arrow batches between Comet operators. Metric expressions still execute
in Spark over row views of each batch; the data is not copied into a row-based pipeline.
Spark retains ownership of accumulator publication, observation listeners, resets and snapshots.

This path requires input from the Comet pipeline and is enabled by
`spark.comet.exec.collectMetrics.enabled`. Observations retain Spark execution when a consumer can
stop reading mid-batch. This includes limits, joins, `Dataset.mapPartitions`, replacement sampling
at a nonpositive rate, and external actions such as `foreachPartition` or `rdd.take`, which do not
introduce a physical-plan node. The final row iterator is therefore
treated as potentially partial, even when the eventual action reads all rows. A local sort or
aggregate does not remove this restriction: an external consumer may never request its output,
so Spark may leave its input unread while stream setup in Rust fetches a batch.

A materializing shuffle or broadcast exchange allows columnar observations in its producer
subtree, unless another short-circuiting consumer intervenes. This preserves columnar observation
in aggregation and shuffle pipelines while keeping counters aligned with Spark's consumption.
Direct observations and write pipelines without such an exchange retain Spark collection;
writer nodes alone do not enable columnar observations.

## Empty Relations

On Spark 4.0 and later, Comet supports `EmptyRelationExec` as an input to the Comet pipeline. It is
enabled by default and can be disabled with `spark.comet.exec.emptyRelation.enabled=false`. The
operator preserves Spark's output attributes and zero partitions; the eliminated logical subtree
is not executed.

Supported parent joins and aggregates can still run in Comet. Global aggregates
still return one row (`COUNT = 0`, `SUM = NULL`), and grouped aggregates return no rows. Independent
operator restrictions and aggregate buffer compatibility checks still apply.

A native Parquet write over a Comet empty relation stays in the Comet pipeline. Like Spark's writer,
it runs one task for the empty input, so the output still gets a schema-only Parquet file that
readers can infer the schema from.

## In-Memory Cache

Comet can store cached relations (`df.cache()`, `CACHE TABLE`) in Arrow format and scan them
in the Comet pipeline. This is experimental and disabled by default; see
[In-Memory Cache](../in-memory-cache.md) for how to enable it. Comet does not replace a
`spark.sql.cache.serializer` that the application has already set. Relations whose schema Comet's
Arrow writer does not support are cached in Spark's default format, and their scans fall back to
Spark. Reads that feed Spark operators rather than Comet operators can be slower than Spark's cache.

With Kryo and `spark.kryo.registrationRequired=true`, Comet needs its Kryo registrator whether or
not the cache is enabled; see [Kryo serialization](../installation.md#kryo-serialization).

## Sampling

Comet runs `SampleExec` in Rust when sampling is performed without replacement, which covers
`DataFrame.sample`, SQL `TABLESAMPLE`, and `DataFrame.randomSplit`. The Rust implementation
reproduces Spark's per-row `XORShiftRandom` draw sequence, so for a given seed it selects the same
rows as Spark.

Because the sampler consumes one random value per row, sampling directly above a scan, filter, or
projection reproduces Spark's selection. Above an operator where Comet may emit rows in a different
order than Spark, such as a join or an aggregate, the result is still a valid sample of the same
expected size, but not necessarily the same rows.

Sampling with replacement (`df.sample(withReplacement = true, ...)`) falls back to Spark, because
it draws from a Poisson distribution that Comet does not implement in Rust
([#5109](https://github.com/apache/datafusion-comet/issues/5109)).

## Sort

Spark orders a null element of an array sort key, or a null field of a struct sort key, below
every other value, whatever the root key's `NULLS FIRST` or `NULLS LAST`. Comet compares nested
values by Spark's order and applies the requested null placement only to the root key. Sort,
TopK, and ranking window order keys run in Comet under both default and nondefault null orders
([#6476](https://github.com/apache/datafusion-comet/issues/6476)). A `RANGE` window frame that
searches boundaries over a nullable nested key still runs on Spark
([#6477](https://github.com/apache/datafusion-comet/issues/6477)).

Spark's TopK (`TakeOrderedAndProject`, an `ORDER BY` with a `LIMIT`) evaluates a sort key after
the first only for the rows whose earlier keys tie. Comet evaluates every key over the whole batch,
so under `spark.sql.ansi.enabled=true` a later key such as `b + 1` could raise
`ARITHMETIC_OVERFLOW` on a row that Spark never evaluates it for. Under ANSI a TopK therefore runs
on Spark when Comet cannot show that a later sort key never fails
([#7246](https://github.com/apache/datafusion-comet/issues/7246)). With
`spark.sql.ansi.enabled=false`, where most invalid inputs give NULL instead of an error, a TopK
runs on Spark only when a later key uses an expression that Spark can raise for in any mode, such
as `element_at` on an array with an index that may be 0, `slice` with a start that may be 0 or a
length that may be negative, `array_insert` with a position that may be 0, `sequence` with bounds
that are not constants, `rlike` with a pattern that is not a constant, or a user-defined function.
It also runs on Spark when a later key still evaluates in ANSI mode, such as `b + 1` in the
ordering of a view created with ANSI on. In either mode,
`spark.comet.operator.TakeOrderedAndProjectExec.allowIncompatible=true` runs such a TopK in
Comet. With ANSI off, a later key that casts to or from a timestamp runs in Comet, and like any
other expression it can raise for a year beyond what Comet's timestamp casts support
([#7471](https://github.com/apache/datafusion-comet/issues/7471)). A sort without a `LIMIT` that
has no exchange beneath it, such as `SORT BY`, still runs in Comet and can raise such an error
([#7470](https://github.com/apache/datafusion-comet/issues/7470)).

## Hash Aggregation

Ungrouped `AVG` and `TRY_AVG` on `DECIMAL(p, s)` fall back to Spark when the intermediate sum
has reached precision 38 (`p >= 28`). Spark's generated aggregation code can retain a wider
intermediate sum and check precision after dividing by the count. Comet instead records an
overflow while accumulating that sum, which can discard a valid average. A wider scalar AVG
accumulator, following the decimal SUM implementation, is tracked in
[#7116](https://github.com/apache/datafusion-comet/issues/7116).

This fallback applies to the whole aggregate operator: a single wide-decimal `AVG` or `TRY_AVG`
also moves sibling aggregates such as `MIN`, `MAX`, `COUNT`, and `SUM` to Spark. Both partial and
final aggregate operators stay in Spark, including when a shuffle separates them. Narrower
ungrouped decimal averages can still run in Comet.

Grouped decimal `AVG` can still run in Comet with hash aggregation. With Spark's
object aggregation, decimal `AVG` and `TRY_AVG` fall back when their intermediate sum has precision
38, because Spark's object buffer can recover after an intermediate overflow. As with the ungrouped
case, the whole aggregate operator falls back. Comet's finalization can raise an
ANSI overflow for a group that Spark would never consume after `LIMIT`; this error-timing difference
is documented under [known divergences](index.md#known-result-value-divergences).

## Sort Aggregation

Comet runs `SortAggregateExec` in Rust when Comet shuffle is enabled and Comet supports every
aggregate in it. Comet's aggregate keeps the grouping-key output order that Spark relies on.

Decimal `sum` and `avg` over input precision 28 or more keep a running sum at precision 38, which
can overflow even when the final sum fits. Whether Spark's sort aggregation recovers from such an
overflow depends on the other aggregates in the operator and on codegen. Comet does not track
this, so a sort aggregate that contains such a `sum` or `avg` falls back to Spark.

`first` and `last` return the first or last value in the order that rows reach the aggregate,
which Spark does not define within a group. Spark plans a sort aggregate for them when their buffer
cannot use hash aggregation, for example over a string column. The sort below the aggregate orders
rows by the grouping keys only, and Spark and Comet can leave rows with equal keys in different
orders, so a group with more than one candidate value can return a different value than Spark.
Both results are valid under Spark's semantics for these functions.

## Hash Join

Spark plans `NOT IN` as a null-aware anti join, and Comet's hash join builds it on Spark's
streamed side without keeping that side's order. When Spark reports the streamed side as ordered,
for example the output of a window, a sort-merge join, or a cached table sorted within its
partitions, Comet falls back to Spark for the join, so that a sort Spark removed above it on the
strength of that order is not lost.

### Output Order

Spark reports the sort order of a hash join's streamed side as the join's own, and drops a sort
above the join that this order satisfies. Comet's hash joins keep that order where Comet can
show that it holds. That includes a left or right outer join over a streamed side that was sorted
outside the Rust plan, such as a sorted relation read from the [in-memory cache](#in-memory-cache).
A shuffled hash join that can spill does not keep the order, so Comet lets a shuffled hash join
spill only when no operator above it may read its order and Comet does not pass the order on to the
Rust plan, and reports no order for a join that can spill.

Comet passes the order to its Rust join as sort keys, and an outer join needs at least the first
key to be one that Comet can express. Declaring any leading part of the order keeps the
rows in place, so the join does not need the rest. An outer join whose first sort key Comet cannot
express falls back to Spark and records a fallback reason (see
[Understanding Comet Plans](../understanding-comet-plans.md)), because Comet cannot tell whether
an operator above the join relies on the order.

An outer join falls back to Spark when Comet cannot check the order Spark reports and that order
reaches the join through an input from the JVM or through a nested loop join. Spark keeps the rows
in the order they arrive. One such input is a checkpointed RDD whose rows Comet converts to Arrow.
Another is a cache written by an outer hash join whose own probe input was not a scan
([#6922](https://github.com/apache/datafusion-comet/issues/6922)). The output of a nested loop
join can already be out of order when it reaches the join
([#6898](https://github.com/apache/datafusion-comet/issues/6898)).

When the order Comet cannot check comes only from another Comet hash join in the same plan, the
join does not fall back. It runs in Comet and declares no order, since DataFusion keeps the order
it can see there.

## Window Functions

Comet runs `WindowExec` in Rust and it is enabled by default (`spark.comet.exec.window.enabled`). A broad set of
window functions is accelerated, and any shape Comet does not support falls back to Spark rather than producing an
incorrect result. When any single window expression in a `WindowExec` falls back, the entire operator runs on Spark.

**Accelerated in Comet:**

- Ranking functions: `row_number`, `rank`, `dense_rank`, `percent_rank`, `cume_dist`, `ntile`.
- Value functions: `lag`, `lead`, `nth_value`, `first_value` (`first`), `last_value` (`last`). `IGNORE NULLS` is
  supported.
- Aggregate window functions: `count`, `min`, `max`, `sum`, `avg`.
- Frame units `ROWS` and `RANGE`, with `UNBOUNDED PRECEDING` / `UNBOUNDED FOLLOWING`, `CURRENT ROW`, and numeric
  `PRECEDING` / `FOLLOWING` offsets. A `RANGE` frame over a `TIMESTAMP` or `TIMESTAMP_NTZ` `ORDER BY` also takes a
  day-time interval offset, such as `INTERVAL '7' DAY PRECEDING`.

**Falls back to Spark:**

- Aggregate window functions other than the ones listed above, including the statistical aggregates
  (`stddev`, `stddev_pop`, `stddev_samp`, `var_pop`, `var_samp`, `corr`, `covar_pop`, `covar_samp`). These run
  in Comet as plain aggregations but not as window functions
  ([#4766](https://github.com/apache/datafusion-comet/issues/4766)).
- `min` / `max` on timestamp-without-time-zone, interval, or array input types, and `sum` / `avg` on year-month
  or day-time interval input types. Windowed aggregates inherit the same input-type support as the batch
  aggregates, so these fall back in both contexts.
- `min` / `max` on string or binary input types. These run in Comet as plain aggregations but not as window
  functions.
- `min` / `max` on struct input types. A struct whose fields are all supported `min` / `max` types other than
  `float` and `double` runs in Comet as a plain aggregation, but not as a window function. Other structs fall
  back in both contexts.
- `sum` or `avg` on `DECIMAL` with a sliding (non ever-expanding) frame, because the sliding path would wrap on
  overflow instead of returning Spark's `NULL`.
- `avg` or `try_avg` on `DECIMAL(p, s)` with an expanding frame when `p >= 28`, because Spark can preserve
  a wider intermediate sum until division, as described under hash aggregation above. Removing this restriction
  with a wider scalar accumulator is tracked in [#7116](https://github.com/apache/datafusion-comet/issues/7116).
- `RANGE` frame with an explicit offset when the `ORDER BY` column is `DECIMAL`
  ([#4834](https://github.com/apache/datafusion-comet/issues/4834)).
- `RANGE` frame with an offset above 2144550751 days when the `ORDER BY` column is `DATE`. Spark adds the offset
  to the date as an `Int` that wraps on overflow, while Comet's frame treats an overflowing bound as the edge of
  the partition. Smaller offsets cannot wrap for any date between 0001-01-01 and 9999-12-31
  ([#5022](https://github.com/apache/datafusion-comet/issues/5022)).
- `RANGE` frame bounded by `CURRENT ROW` when an `ORDER BY` key is an array of arrays or structs, or a struct
  holding an array, such as `array(named_struct('x', x))`. DataFusion cannot compare those values to find the
  frame's bounds ([apache/datafusion#24937](https://github.com/apache/datafusion/issues/24937)). Ranking functions
  and `ROWS` frames over the same keys run in Comet.
- `RANGE` frame bounded by `CURRENT ROW` when an `ORDER BY` key is an array or struct whose type can hold a null
  element or field, such as `array(x)` over a nullable `x`. DataFusion orders such a null above every other value
  when it looks for the frame's bounds, while the sort puts it first as Spark does, so a frame could run to the end
  of the partition ([#6477](https://github.com/apache/datafusion-comet/issues/6477)). Ranking functions, `ROWS`
  frames, and a key that cannot hold a null element or field, such as `array(coalesce(x, 0))`, run in Comet.
- `first_value` / `last_value` on a `RANGE` frame with a literal offset
  ([#4835](https://github.com/apache/datafusion-comet/issues/4835)).
- A `ROWS` frame whose lower bound lies two or more rows after its upper bound, which Spark accepts when one of
  them is `CURRENT ROW`, such as `ROWS BETWEEN 2 FOLLOWING AND CURRENT ROW` or
  `ROWS BETWEEN CURRENT ROW AND 2 PRECEDING`, and evaluates as empty.
- A `RANGE` frame with a `NaN` or infinite offset.
- `lag` / `lead` with a non-literal default value ([#4268](https://github.com/apache/datafusion-comet/issues/4268)).
- `RANGE` frame over a `TIMESTAMP` `ORDER BY` with a day-time interval offset of a day or more when the session time
  zone (`spark.sql.session.timeZone`) is not a fixed offset from UTC. Spark adds the whole days of the interval as
  calendar days in the session time zone, so a day that spans a daylight saving transition is 23 or 25 hours, while
  the Comet frame adds the interval as an exact duration. An offset shorter than a day, a fixed-offset session time
  zone such as `UTC` or `+05:30`, and a `TIMESTAMP_NTZ` `ORDER BY`, which Spark evaluates in UTC, stay in the
  Comet pipeline. Comet reads the session time zone when it plans the query, while Spark's window reads it when the
  query runs, so a DataFrame planned under a fixed-offset zone keeps the Comet frame if it runs again after the
  session time zone changes.
- `RANGE` frame with a day-time interval offset above 8969969671254775808 microseconds (about 284,000 years) when
  the `ORDER BY` column is `TIMESTAMP` or `TIMESTAMP_NTZ`. Spark raises an error when the bound overflows, while the
  Comet frame treats an overflowing bound as the edge of the partition. Smaller offsets cannot overflow for any
  timestamp between 0001-01-01 and 9999-12-31 in any session time zone.
- `RANGE` frame with a day-time interval offset when the `ORDER BY` column is neither `TIMESTAMP` nor
  `TIMESTAMP_NTZ`. Over `DATE`, Spark 4.0 and later accept an `INTERVAL DAY` offset and add its days to the date,
  and Spark 3.5 rejects the frame during analysis; an integer offset over `DATE` stays in the Comet pipeline. Over a
  day-time interval column, Spark raises an error when the bound overflows.
- A `RANGE` frame with a `FOLLOWING` lower bound or a `PRECEDING` upper bound, such as
  `RANGE BETWEEN INTERVAL '2' DAY PRECEDING AND INTERVAL '1' DAY PRECEDING` or
  `RANGE BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING`.
- A `ROWS` offset that is not an integer or long, or a `RANGE` offset that is neither numeric nor a day-time
  interval, such as a year-month interval or a legacy calendar interval.
- Any `PARTITION BY` or `ORDER BY` expression that Comet cannot serialize.
- Any `PARTITION BY` or `ORDER BY` key whose type carries a non-default `StringType` collation (e.g.
  `UTF8_LCASE`). Comet's window finds partitions and peers by comparing keys byte by byte, which splits values
  that the collation ties.

A `RANGE` frame with an explicit offset on a `DATE` `ORDER BY` runs in Comet, but over a date outside Spark's
supported range of 0001-01-01 to 9999-12-31, such as one produced by `date_add` with a very large day count, the
Comet frame can treat the bound as the edge of the partition where Spark compares against it
([#5022](https://github.com/apache/datafusion-comet/issues/5022)). The same holds for a `TIMESTAMP` or
`TIMESTAMP_NTZ` outside that range, such as `timestamp_micros(9223372036854775807)`: Spark raises an error when the
bound overflows a `Long`, while the Comet frame takes the partition edge.

`WindowGroupLimitExec` (window-based limit pushdown for `ROW_NUMBER`, `RANK`, and `DENSE_RANK`)
runs in Rust; it is controlled by `spark.comet.exec.windowGroupLimit.enabled` (default: true).

**Falls back to Spark:**

- Any `PARTITION BY` or `ORDER BY` key whose type carries a non-default `StringType` collation
  (e.g. `UTF8_LCASE`). Comet's operator detects partitions and order-key peer groups by
  comparing Arrow row-encoded keys for byte equality, which splits peers that Spark ties.

Floating-point `ORDER BY` keys, including floats nested in arrays and structs, are normalized
and match Spark's ranks; see [floating-point ordering](./floating-point.md), which also covers
strict floating-point mode.

## MERGE INTO (MergeRowsExec)

Spark `MergeRowsExec` appears as `CometMergeRows` when it runs in Comet.

Comet can run `MergeRowsExec` (Spark's row-level `MERGE INTO` dispatch operator) in Rust on
Spark 3.5+, but it is disabled by default. Enable it with
`spark.comet.exec.mergeRows.enabled=true`.

On Spark 4.1+, stock V2 writers discover the concrete Spark `MergeRowsExec` to build
`MergeSummary`. When a write remains on Spark's V2 writer, Comet therefore keeps that JVM node
even when Comet's MergeRows is enabled. Comet's split Iceberg write path can run MergeRows in Rust:
its `IcebergCommit` collects the same eight semantic action counters and forwards them through the
summary-aware `BatchWrite.commit` contract. Spark 4.2 uses last-attempt metrics for these counters,
matching Spark's retry-aware summary semantics.

**Cardinality validation memory use can exceed Spark's:** Comet's MERGE cardinality validation
currently stores matched target row IDs in an unspillable hash set. For MERGEs with many matched
rows per task, this can use more memory than Spark's compressed bitmap and may reach the native
memory limit earlier than Spark. See
[#6608](https://github.com/apache/datafusion-comet/issues/6608).

**Undeclared physical output order can differ from Spark:** Comet's version is set-at-a-time. Within
an input batch it emits rows grouped by the MERGE instruction that produced them, and it processes
the MATCHED, NOT MATCHED, then NOT MATCHED BY SOURCE groups. Spark's row-at-a-time implementation
emits rows in input order. This is not a MERGE row-value semantic difference: an unordered table
scan has no row-order guarantee. Downstream V2 write planning still enforces every distribution or
ordering requirement declared by the writer; only a writer that declares no ordering requirement
can persist the same rows in a different physical sequence.

**Failure precedence can differ from Spark on rare inputs:** Spark consumes joined rows one at a
time. For each row it determines the MERGE group, validates cardinality when required, and walks
that row's instruction list until the first clause fires. Comet intentionally vectorizes this work:
it validates cardinality for the input batch, then evaluates each instruction over the remaining
rows of the MATCHED, NOT MATCHED, and NOT MATCHED BY SOURCE groups. Successful deterministic row
results preserve Spark semantics, including first-match-wins within a row, but the two evaluation
orders are not identical when more than one row in the same Arrow batch would fail.

For example, Spark may encounter an ANSI cast failure on an earlier input row before reaching a
later row whose earlier MERGE clause divides by zero, while Comet can evaluate that earlier clause
across the whole group and report `DIVIDE_BY_ZERO` first. The same ordering difference can occur
between different MERGE groups, between the two projections of a `Split`, or between a cardinality
violation and an unrelated clause-evaluation error. In these cases both engines reject the query,
but the surfaced Spark error condition can differ. This limitation only applies to Spark versions
where Comet runs `MergeRowsExec`.

## Round-Robin Partitioning

Comet's native shuffle implementation of round-robin partitioning (`df.repartition(n)`) is not compatible with
Spark's implementation and is disabled by default. It can be enabled by setting
`spark.comet.shuffle.native.partitioning.roundrobin.enabled=true`.

**Why the incompatibility exists:**

Spark's round-robin partitioning sorts rows by their binary `UnsafeRow` representation before assigning them to
partitions. This ensures deterministic output for fault tolerance (task retries produce identical results).
Comet uses Arrow format internally, which has a completely different binary layout than `UnsafeRow`, making it
impossible to match Spark's exact partition assignments.

**Comet's approach:**

Instead of true round-robin assignment, Comet implements round-robin as hash partitioning on ALL columns. This
achieves the same semantic goals:

- **Even distribution**: Rows are distributed evenly across partitions (as long as the hash varies sufficiently -
  in some cases there could be skew)
- **Deterministic**: Same input always produces the same partition assignments (important for fault tolerance)
- **No semantic grouping**: Unlike hash partitioning on specific columns, this doesn't group related rows together

The only difference is that Comet's partition assignments will differ from Spark's. When results are sorted,
they will be identical to Spark. Unsorted results may have different row ordering.
