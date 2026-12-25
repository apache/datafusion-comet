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

# Operator Tuning

## Optimizing Joins

Spark often chooses `SortMergeJoin` over `ShuffledHashJoin` for stability reasons. If the build-side of a
`ShuffledHashJoin` is very large then it could lead to OOM in Spark.

Vectorized query engines tend to perform better with `ShuffledHashJoin`, so for best performance it is often preferable
to configure Comet to convert `SortMergeJoin` to `ShuffledHashJoin`. `SortMergeJoin` may still be faster in some cases,
so it is best to test with both for your specific workloads.

### Spilling Shuffled Hash Joins

With `spark.comet.exec.hashJoin.spill.enabled=true`, a `ShuffledHashJoin` that runs in Comet spills its build side
to disk when it does not fit in memory, instead of failing the task. A join whose build side fits writes nothing to disk. When memory runs out, the join splits
both sides into buckets by a hash of the join keys, keeps as many buckets in memory as fit, writes the rest to disk,
and joins those buckets one at a time afterwards. A bucket that still does not fit is split again, and a bucket that
splitting cannot shrink, because most of its rows share one key or have a null key, is joined in chunks.

The join reserves all of the memory it holds in Comet's memory pool, including memory that a join without spilling
uses without reserving it, so a build side that only just fits without spilling may spill. The `spilled_buckets`,
`split_buckets` and `chunked_buckets` metrics, and the spill metrics, show whether a join spilled.

An inner join whose probe rows match many build rows each, such as the join of `catalog_sales` with `inventory` in
TPC-DS q72, is slower as a hash join than as a sort-merge join, whether or not it spills. Such a join switches to a
sort-merge join for the rest of its input once its probe rows have matched at least 16 build rows each on average, at
20 ns or more a match, and its probe has taken at least 4 times as long as its build. It switches only when the memory
pool can grant what the sorts need, and only for the join key types that Comet's sort-merge join supports. The
`sort_merge_joins` metric counts the sort-merge joins that ran: the rest of each join that switched, and each spilled
bucket joined by one after it. Set
`spark.comet.exec.hashJoin.spill.sortMergeFallback.enabled=false` to keep every join a hash join.

Spilling is off by default. Set `spark.comet.exec.hashJoin.spill.enabled=true` to enable it. It does not apply
to:

- broadcast hash joins, whose build side is bounded by the broadcast threshold;
- joins that report an output order which an operator above them may read, such as a join probing the sorted
  output of a sort-merge join below it with no exchange or aggregate in between, because rows of spilled buckets are
  emitted after the others;
- outer joins that probe their outer side when Spark reports that side as sorted, because Comet passes the order on
  to the Rust plan, where an aggregate above the join can group in sorted mode on it;
- joins that use the runtime filter of `spark.comet.exec.join.dynamicFilter.enabled`.

Those joins still fail if their build side does not fit.

To configure Comet to convert `SortMergeJoin` to `ShuffledHashJoin`, set `spark.comet.exec.forceShuffledHashJoin=true`.
The conversion only happens when the build side is under a size limit, and a join whose build side has no statistics
is left as a `SortMergeJoin`. The size is Spark's planning estimate of the build side, or under AQE the materialized
shuffle size of the build side. By default the limit is Spark's own rule for choosing a `ShuffledHashJoin`:
`spark.sql.autoBroadcastJoinThreshold` times the initial shuffle partition count
(`spark.sql.adaptive.coalescePartitions.initialPartitionNum` when AQE and partition coalescing are both on and it is
set, else `spark.sql.shuffle.partitions`). When broadcasts are disabled with a non-positive threshold, Spark's default
threshold of 10 MB is used instead. Set `spark.comet.exec.forceShuffledHashJoin.maxBuildSize` to a size in bytes to use a fixed
limit, or to a non-positive value to convert every eligible join regardless of size.

A join whose sorted output an operator above it reads is also left as a `SortMergeJoin` when that operator is not
converted to a `ShuffledHashJoin` itself and needs no more order than the join's keys. Examples are a window
partitioned by the join key and a left semi join on the same key that builds its right side. Converting the join
would mean sorting its output, which costs more than sorting its inputs when the join emits more rows than it reads.
A selective join emits fewer rows than it reads, so keeping it as a `SortMergeJoin` sorts more rows than converting
it would. Extended explain output shows `an operator above reads its order` for a join kept this way.
The join is still converted, with a sort above it, when its `SortMergeJoin` would fall back to Spark, for example
on struct keys.

### Left-semi sort-merge joins

A left-semi join returns each left row if any right row matches. For an unfiltered batch join
on a single integer equality key (`=`), set `spark.comet.exec.sortMergeJoin.rightKeyReduction.enabled=true`
to keep one copy of each repeated key per batch before the Comet sort. The option is off by
default. The right sort must read from a Comet shuffle. Its key can be a single shuffled integer column
or a `coalesce` of same-type integer columns and literals, such as `coalesce(r.primary_id, r.backup_id)`. With the
`fair_unified` memory pool, Comet's Rust planner checks at first execution for memory held by another
Spark consumer in the task and skips reduction if it finds any, logging the reason at
debug level. This best-effort check does not cover consumers that allocate memory later.

The reducer skips reduction until it has seen 8,192 rows in a partition and forwards
batches smaller than 1,024 rows. Many small shuffle blocks can therefore bypass reduction even in a large
partition. Batches with too few repeated keys also pass through; after an unprofitable
batch, reduction is only tried again on a larger batch in the same partition.

The right sort's compute time includes evaluating `coalesce`. The join reports rows entering,
leaving, and bypassing reduction. Its reduction time includes all deduplication attempts.
When the JVM shuffle reader supplies multiple columns, the reducer also copies the projected key
for each bypassed batch so the sort can release the other columns. The reduction time includes
these copies.

Left-anti joins and joins with residual conditions keep their ordinary Comet sort.
Extending reduction to those joins or across small batches is separate follow-up work.

### Broadcast Joins

Comet broadcasts the build side of a broadcast join as Arrow IPC batches, which each task that reads the broadcast
decodes before building its hash table. By default, the tasks of an executor that read a broadcast at the same time
share one decoded copy of it. The first of them decodes the broadcast, and the others wait for that decode and read the
same buffers. When the last of these tasks completes, the executor keeps the copy, so that a task that starts later,
such as one of the next wave of tasks of the same stage, reads it instead of decoding the broadcast again. The executor
frees the copy when Spark removes the broadcast from it: when the broadcast is unpersisted or destroyed, or when the
driver cleans it up. The driver cleans up a broadcast only after it garbage-collects it, which can be long after the
query that used it. Each task still builds its own hash table.

The kept copies are JVM-side Arrow memory that neither Spark nor Comet's memory pools account for. The kept copies of
all broadcasts on an executor are capped by `spark.comet.exec.broadcastExchange.shareDecoded.maxIdleSize`, 32 MiB by
default, which is what bounds them in a long-running application. A copy larger than the cap is freed as soon as no
task holds it, and keeping a copy frees the copies that have been kept longest until the rest fit. Each query builds
its own broadcasts, so the copies that save decodes are those of the stage that is running. Raise the cap when the
broadcasts that one stage reads together decode to more than it, if the executor's memory overhead has room for them.
Set the cap to `0` to free the copy as soon as no task holds it. Set
`spark.comet.exec.broadcastExchange.shareDecoded.enabled=false` to have every task decode the whole broadcast for
itself.

#### Broadcast compression

Comet compresses the Arrow IPC batches of a broadcast with Spark's `spark.io.compression.codec`. When
`spark.broadcast.compress` is `true`, which is Spark's default, Spark compresses the broadcast again with the same
codec, and executors decompress it twice. The second pass runs on the driver before the join can start, and it saves few
bytes because the data is already compressed: up to about 10% when the build side has sorted or sequential columns,
such as surrogate keys, and 0 to 6% otherwise. Its cost grows with the size of the broadcast and with the codec level.
In local tests with broadcasts of 270 to 460 MiB, it added about 0.2 seconds of driver time and up to 0.15 seconds on
each executor with `lz4`, and about 0.85 seconds of driver time with `zstd` at level 5.

For queries that broadcast large build sides, consider setting `spark.broadcast.compress=false`. The setting applies to
every broadcast in the application, so broadcasts that Comet does not create, such as the build side of a join that
runs in Spark, are sent uncompressed too.

### Join Runtime Filters

Set `spark.comet.exec.join.dynamicFilter.enabled=true` to try experimental Comet hash join runtime
filtering. It is disabled by default. Eligible joins are inner joins with one direct signed integer
key (`TINYINT`, `SMALLINT`, `INT`, or `BIGINT`) and one DataFusion partition per input within each
task. Both broadcast and shuffled hash joins support either Spark build side. Unsupported joins keep
their existing execution path.

Once the build completes, its key domain filters probe batches before the hash probe. Eligible
native Parquet readers also use the domain to prune row groups. Reader attachment can pass through
direct-column `IS NOT NULL` checks, including conjunctions, and remaps columns when the scan itself
projects the file schema. The original null checks and residual runtime filter remain in place.
The original join still verifies matches, including any hash collisions admitted by the filter.
Standalone projections, other filter expressions, and limits prevent reader attachment.

To preserve schema-conversion and timestamp-overflow errors, runtime reader pruning is disabled for
each file whose projected or statically filtered columns require schema adaptations beyond direct
column mappings or literal values. This conservative check also disables reader pruning for allowed
`INT32` to `BIGINT` promotion and for projecting a subset of a struct's fields, even when those
adaptations cannot fail. Nested column pruning still reads only the requested struct fields. Scans
with supplied file statistics also skip reader attachment. These cases still use runtime filtering
on decoded batches.

Filters stay within the task's Rust plan and do not propagate across Spark exchanges or JVM/Arrow
boundaries. A shuffled hash join can still filter probe batches after shuffle, but it cannot send
its filter back to an earlier scan stage. Compare the [runtime-filter and scan metrics](../metrics.md#hash-joins)
with the setting disabled to distinguish reduced hash-probe work from reader I/O savings.

#### Early filtering in join chains

With `spark.comet.exec.join.dynamicFilter.enabled=true`, an eligible join can also
use its completed build keys to filter decoded rows before an intermediate inner
join. For example, when a final join accepts only customer 42, it can remove other
customers before an earlier join looks up their orders. This reduces intermediate
join work while the final join still checks every match and preserves duplicates.

Placement follows direct probe-side columns through ordinary inner joins already
eligible for runtime filtering (a single signed-integer key),
column-only projections, and direct column null checks above the first intermediate join.
After crossing a join, the early consumer stays above inferred null checks so null
keys do not prevent adaptive bypass. It stops at computed
expressions, other predicates, limits, unsupported joins, and execution boundaries.
These early filters operate on decoded batches; they do not introduce additional
Parquet pruning or skip schema conversions. Each intermediate join retains its
existing reader-filter checks.

Early filtering stops evaluating after two consecutive nonempty evaluated batches
remove no rows, avoiding repeated membership checks on unselective inputs. That
decision is local to one execution. The final join remains responsible for matching
rows, including if later batches become more selective. The `dynamic_filter_early_*`
metrics belong to the join supplying the filter; intermediate joins and projections
retain their own input/output metrics.

#### Join runtime filters through residual predicates

Comet's join runtime filtering is enabled with
`spark.comet.exec.join.dynamicFilter.enabled`. It can reject probe rows whose keys
are absent from the completed build side and use eligible Parquet readers to prune
row groups. By default, an intervening residual filter permits reader propagation
only for direct-column `IS NOT NULL` checks combined with `AND`.

Set `spark.comet.exec.join.dynamicFilter.allowDeterministicFilterPushdown=true` to
let the join filter pass through other deterministic residual predicates, such as
`quantity > 0` or a Spark-generated Bloom check. The original residual and the
exact join remain in place. For example, when the build contains only item IDs
17 and 42, a row for item 99 can be rejected before evaluating its quantity.
Nondeterministic predicates, limits, all standalone projections (including column-only
projections), and execution boundaries continue to stop reader propagation. Spark can
insert a standalone projection to drop residual-only columns, so the example requires
keeping `quantity` in the output alongside `item_id`. Projection within the Parquet
scan itself remains supported. Parquet schema conversion checks remain active.
Reader attachment through column-only projections is tracked in
[#7113](https://github.com/apache/datafusion-comet/issues/7113).

The separate setting lets applications keep the existing runtime-filter behavior
while choosing whether to allow broader reader pruning. Spark can already skip
residual evaluation through other pruning paths, but those paths are not present in
every plan. This setting defaults to false because deterministic expressions can
throw. Earlier pruning can skip division-by-zero or ANSI cast errors on rows that
cannot join. Errors on retained rows still propagate. Enable it only when skipping
such errors on eliminated rows is acceptable. Parquet row filtering during decoding
also requires `spark.comet.parquet.rowFilterPushdown.enabled`; row-group statistics
pruning does not require that setting.

## Adaptive Partial Aggregation

Set `spark.comet.exec.aggregate.skipPartial.enabled=true` to let Comet bypass partial hash
aggregation for high-cardinality grouping when it is not reducing the number of rows enough. This
experimental optimization is disabled by default. It currently applies only to fused native
shuffle-writer plans whose partial aggregates are grouping-only or single-argument `COUNT`.
Low-cardinality inputs continue to aggregate normally. The SQL metric
`rows bypassing partial aggregation` shows whether skipping occurred.

DataFusion makes the decision separately in each task. It starts checking after the first 100,000
input rows, and as soon as the number of groups divided by the number of input rows exceeds `0.8`,
it stops aggregating and sends the rest of the task's rows to the shuffle as they are. It does not
check again, so a task whose keys repeat after a mostly distinct start, such as several snapshot
files of the same keys packed into one split, can shuffle many times more rows than it would with
skipping disabled. Compare the shuffle write metrics with the setting enabled and disabled before
enabling it for a workload.

Eligibility is conservative for the whole fused Rust plan: any unsupported partial accumulator,
Spark `PartialMerge`, or mixed-mode aggregate disables skipping in that plan. Multi-argument
`COUNT` and other accumulators are not admitted. Distribution-required grouping-only stages
still fully deduplicate, and non-native-shuffle plans retain ordinary aggregation.

To experiment with the thresholds, also enable `spark.comet.exec.respectDataFusionConfigs`,
a development and testing option that defaults to `false`. For example, the following
SQL settings pass through the default threshold values, which you can adjust:

```sql
SET spark.comet.exec.aggregate.skipPartial.enabled=true;
SET spark.comet.exec.respectDataFusionConfigs=true;
SET spark.comet.datafusion.execution.skip_partial_aggregation_probe_rows_threshold=100000;
SET spark.comet.datafusion.execution.skip_partial_aggregation_probe_ratio_threshold=0.8;
```

A lower row threshold allows an earlier decision; a lower ratio threshold makes
skipping more likely. These settings only tune eligible plans. They cannot enable skipping
while `spark.comet.exec.aggregate.skipPartial.enabled` is `false`, or for unsupported
accumulators and modes.

## Hierarchical Rollup

Set `spark.comet.exec.aggregate.hierarchicalRollup.enabled=true` to let Comet compute
subtotals from finer groups in a partial decimal `SUM` feeding a Comet native shuffle.
This experimental option is disabled by default.

For example, `GROUP BY ROLLUP(region, store)` normally expands each sale into three rows.
With hierarchical rollup, Comet groups sales by region and store once, merges the store
states into region totals, then merges the region states into a grand total. It keeps the
grouping ID and the flag for an empty sum, so a missing store is distinct from a region
subtotal and an all-null group still returns null. The final aggregate is unchanged.

Comet requires strictly nested grouping sets with distinct grouping IDs and deterministic,
unfiltered, non-distinct decimal sums whose inputs are identical across sets. The driver
must prove that every possible partial sum fits the decimal result type across all tasks.
It can bound a range directly. For Spark and Comet V1 Parquet scans, the driver reads
the row counts from file footers, with up to eight concurrent reads and a limit of 4,096
file entries. A split file counts once, while duplicate entries count separately.
The Delta Lake contrib can also use physical row counts from the prepared snapshot for
either reader, even when `spark.comet.scan.delta.enabled=false`. It checks that the
prepared files match the scan listing and includes deleted rows in the upper bound.
If no complete count is available, the same Parquet footer limit applies. Driver-side
metadata reads can increase planning time. For supported inner broadcast joins, the
driver also inspects completed broadcast keys to bound the number of matches.
An unavailable bound, an oversized broadcast or an unsupported plan keeps ordinary aggregation.

The largest savings come when many rows share each detailed key. A large number of distinct
keys can increase memory pressure. Check the SQL metrics for hierarchical rollup executions,
rows entering the rollup and rollups resuming ordered aggregation. Under pressure, a task can
resume ordinary aggregation from its accumulated states and unread input.

### Ordered Limits on Rollups

Also set `spark.comet.exec.aggregate.hierarchicalRollup.orderedLimit.enabled=true` to
let a task stop building groups that cannot appear in an ordered result. This setting
is disabled by default. It requires a complete rollup with one decimal `SUM`, native
shuffle and a limit of at most 4,096 rows with no offset. The order must start with
the first grouping column, with nulls first. A `RANK` filter can intervene if its
partition is that same column and its cutoff is at least the limit.

For example, consider `ROLLUP(region, store) ORDER BY region NULLS FIRST, store LIMIT 10`.
Once a task has ten different stores with a missing region, the final result can be
filled entirely by rows with a null region. Sales with a known region still count
toward the grand total. Comet accumulates their sum separately and sends one extra
grand-total state to the final aggregate. Other tasks can keep all their groups.

Check the SQL metrics for tasks proving the ordered limit and input rows used only for
the grand total. The latter counts rows skipped during ingestion. It excludes groups
discarded when the task finishes. If no task finds enough groups, the query still pays
for tracking distinct groups and saves no aggregation work.

### Defer string keys from a hash join

When ordered rollup pruning is enabled, set
`spark.comet.exec.aggregate.hierarchicalRollup.deferStrings.enabled=true` to keep eligible
build-side string keys encoded until the rollup groups a row. This experimental option is
disabled by default. It applies to an inner hash join with one direct signed integer key,
no residual condition or dynamic filter, and a direct UTF-8 build column as the leading
rollup key. It does not change the broadcast or shuffle format.

Comet builds an Arrow dictionary for each eligible string column in the task. The join
copies indices for its matches. Once the task can prove that later groups with a non-null
leading key cannot enter the ordered result, it can update the grand total for those rows
without copying their strings. Rows that still need grouping are decoded first, so equal
strings from different dictionaries produce the same group. The ordinary fallback also
receives decoded keys. Encoding costs extra work when few rows can be skipped.

Before decoding, Comet reserves memory for the repeated string values and temporary
buffers. For example, 256 matches for one 64 KiB label would need 16 MiB for that label
alone. If a batch would require more than 8 MiB of decode space or its reservation fails,
the task resumes ordinary aggregation and decodes the remaining input in smaller slices.
A single row can exceed 8 MiB and must fit in the available memory.

## MIN/MAX Reader Filtering

For a Parquet table `events` with a `BIGINT` column `event_id`, enable reader filtering before
planning the query:

```sql
SET spark.comet.exec.aggregate.dynamicFilter.enabled=true;
SELECT MIN(event_id) FROM events;
```

This experimental option is disabled by default. Once a task has observed a non-null minimum,
its native Parquet reader can skip later row groups whose statistics prove that no value is
smaller. `MAX` works the same way with an improving maximum. Each task starts with a fresh bound;
bounds are not shared across Spark partitions or exchanges, or retained for later executions.
The aggregate still computes the result from the rows the reader emits.

Reader filtering applies only to these plans:

| Requirement | Supported scope                                                                                                                                                                                                                                                 |
| ----------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Aggregate   | One unfiltered, non-distinct `MIN` or `MAX`, without grouping. Multiple aggregates, including `MIN` and `MAX` together, are excluded.                                                                                                                           |
| Argument    | A direct `TINYINT`, `SMALLINT`, `INT`, or `BIGINT` column.                                                                                                                                                                                                      |
| Stage       | A partial aggregate consuming input rows. `Final` and `PartialMerge` stages do not produce reader filters.                                                                                                                                                      |
| Input       | A direct native Parquet scan in the same Comet pipeline. Expressions, filters, limits, standalone projections, Spark exchanges, and JVM/Arrow boundaries between the aggregate and scan stop attachment. Column projection within the reader remains supported. |

Unsupported plans retain ordinary aggregation. Scans with supplied file statistics or encryption
also skip attachment. Before reading rows, Comet inspects the task's file footers. If any file has
more than 64 row groups, or retained decoded footer metadata exceeds 8 MiB, the whole task uses
ordinary aggregation. This inspection adds startup work even when filtering saves no data reads.
For each file, schema adaptation disables pruning if it could hide a conversion error. Missing
statistics, including unknown null counts, can prevent pruning.

Ascending data can establish a useful `MIN` bound early; descending data can do the same for `MAX`.
The opposite ordering can keep improving the bound until the end, leaving few or no row groups to
skip. Random data and constant values exercise different pruning opportunities. Compare filtering
enabled and disabled for your layout and partition count, including query elapsed time, emitted
scan rows, bytes read, and row groups pruned. An attached filter alone does not demonstrate a saving.
See [MIN/MAX metrics](../metrics.md#minmax-reader-filtering) for how to interpret these counters.

Existing Parquet page-index and decoder-filter options can also use the bound. This feature adds
no separate filter over decoded scan batches.

## Local TopK Fusion

Set `spark.comet.exec.topK.fusion.enabled=true` to run an eligible local TopK in the same Rust
plan as its Parquet scan. This experimental optimization is disabled by default. It currently
supports a direct native Parquet scan ordered by one signed integer column (`TINYINT`, `SMALLINT`,
`INT`, or `BIGINT`). Both sort directions and null orderings are supported. Other inputs use the
existing TopK execution path.

Each scan partition keeps enough candidates for both `LIMIT` and `OFFSET`. With multiple partitions,
Comet shuffles those candidates and performs the final TopK. With one partition, it reuses the local
ordering without building a second heap. The final stage applies the offset and output projection.

Fusion reduces the work of passing scan batches between separate Rust plans. Fusion alone still
reads all input rows. [TopK reader pruning](#topk-reader-pruning) is enabled separately. Fusion can
also reduce overlap between scan decoding
and TopK processing, so some workloads may run slower. Compare enabled and disabled runs with your
data layout, payload width, limit, and partition count before enabling it. The
`CometTopKBenchmark` microbenchmark covers these cases with ascending, descending, and random layouts.

### TopK Reader Pruning

Set both `spark.comet.exec.topK.fusion.enabled=true` and
`spark.comet.exec.topK.dynamicFilter.enabled=true` to pass the local TopK's improving threshold to
its Parquet reader. Both options are experimental and disabled by default. Eligibility is the same
single signed integer key described above. Each task creates a fresh threshold; it is not shared
across Spark partitions or exchanges, or retained for later executions.

Once the heap contains enough candidates for `LIMIT + OFFSET`, the reader can skip later row groups
whose statistics prove that no row can improve those candidates. Existing Parquet page-index and
decoder-filter options can also use the predicate. This option adds no separate filter over decoded
scan batches. TopK continues to select the final candidates.

Reader attachment is conservative. A scan with a fetch limit, supplied file statistics, or a static
predicate other than direct column `IS NOT NULL` checks keeps the existing execution path. For each
file, schema adaptation disables pruning if it could hide a conversion error in a projected or
filtered column. Missing null counts remain unknown, which can prevent pruning even when min/max
statistics are present. These cases can still execute a fused TopK.

Reader pruning is most useful when small K values and the file order establish a strong threshold
early. Descending or random layouts for an ascending query can prune few or no groups, while still
paying the cost of attaching and checking the predicate. Wider rows can increase the benefit when
groups are skipped. Compare `pruning` with `fused` in `CometTopKBenchmark` to measure the reader effect,
and compare both with `unfused` to include the cost of fusion. Check the scan's emitted rows,
`bytes_scanned`, `row_groups_pruned_dynamic_filter`, and `row_groups_pruned_statistics` alongside elapsed
time; attachment alone does not demonstrate a saving. Pruning when later files open uses the TopK
threshold already available and increments `row_groups_pruned_statistics`. With one row group per
file, the dynamic counter can stay zero despite substantial TopK pruning. The statistics counter also
includes other predicates, so compare with filtering disabled to assess TopK savings.
See [TopK metrics](../metrics.md#local-topk).

## Optimizing Sorting on Floating-Point Values

Comet normalizes NaN payloads and signed zeros in `FLOAT` and `DOUBLE` ordering keys, including floating-point values
nested in arrays and structs, so `ORDER BY`, window ordering and range partitioning on them match Spark and stay in
the Comet pipeline even with `spark.comet.exec.strictFloatingPoint=true`. Only the comparison key is normalized;
returned values keep their original NaN representation and zero sign.

A key that nests values in an array or struct whose type can hold a null element or field stays in the Comet pipeline
under `ASC NULLS LAST` and `DESC NULLS FIRST` too: Comet separates the key's root null placement from its nested
ordering ([#6476](https://github.com/apache/datafusion-comet/issues/6476)). A `RANGE` window frame that has to find a
row's peers over such a key still falls back to Spark
([#6477](https://github.com/apache/datafusion-comet/issues/6477)).

`sort_array` sorts array elements rather than ordering rows. It follows Spark's floating-point ordering as well, so it
also runs in Rust with `spark.comet.exec.strictFloatingPoint=true`.

The default `array_sort` comparator also runs in Rust. It puts null array elements last while comparing nulls
inside nested arrays and structs below non-null values. A custom `array_sort` comparator or an
array with a non-default string collation continues through the JVM codegen dispatcher.
