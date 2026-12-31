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

# Spark Operator Support

This page is the complete reference for how Apache Comet handles each Spark physical operator.
Comet replaces supported operators with Comet operators and can run adjacent Rust-implemented
operators together as one plan. An operator that Comet does not support stays a Spark operator,
with transitions between Spark and Comet around it. With
`spark.comet.exec.transitionRevert.enabled=true`, Comet can instead return a whole stage to Spark
when it would need too many columnar-to-row transitions (see [Transitions](tuning/transitions.md)).
Results are unaffected.

Operators marked ✅ Supported are enabled by default, and most have their own setting:
`spark.comet.exec.sort.enabled=false`, for example, keeps Spark's `SortExec` in Spark.
`spark.comet.exec.enabled=false` turns off most Comet operators; Comet shuffle has its own
settings. See the [Comet Configuration Guide](configs.md) for the full list.

## Status legend

| Status                 | Meaning                                                                                                                           |
| ---------------------- | --------------------------------------------------------------------------------------------------------------------------------- |
| ✅ Supported           | Runs in Comet, enabled by default; works in the common case. Some inputs or forms may fall back to Spark.                         |
| ⚠️ Supported (caveats) | Experimental or disabled by default, or accelerates only a limited subset. See the [Compatibility Guide](compatibility/index.md). |
| 🔜 Planned             | Intended; tracked by an open issue or pull request.                                                                               |

## Wrapper nodes

Some nodes in a Spark plan do no work of their own: `AdaptiveSparkPlan`, the AQE query stages
(`ShuffleQueryStage`, `BroadcastQueryStage`, `TableCacheQueryStage` on Spark 3.5 and later, and
`ResultQueryStage` on Spark 4.0 and later), `AQEShuffleRead`, `InputAdapter`, `WholeStageCodegen`,
and the reuse markers `ReusedExchange` and `ReusedSubquery`. Comet leaves them in place around the
operators it converts, so this page does not list them, and seeing one in a plan does not mean
that part of the query fell back to Spark. The coverage summary described in
[Understanding Comet Plans](understanding-comet-plans.md) does not count them.

## Not currently planned

The following operator families fall back to Spark and are not on the current roadmap. They are
omitted from the tables below and may be reconsidered based on demand:

- **Structured Streaming operators** (`StateStoreSaveExec`, `StateStoreRestoreExec`, `StreamingSymmetricHashJoinExec`, and similar): Comet targets batch execution.
- **Pickled (non-Arrow) Python UDFs** (`BatchEvalPythonExec`): Comet accelerates Arrow-based Python UDFs only ([#4234](https://github.com/apache/datafusion-comet/pull/4234)).
- **Typed Dataset operators** (`DeserializeToObjectExec`, `SerializeFromObjectExec`, `MapElementsExec`, `MapPartitionsExec`, `MapGroupsExec`, `CoGroupExec`, `AppendColumnsExec`, and similar): produced by `map`, `mapPartitions`, `groupByKey`, `cogroup`, and other typed `Dataset` transformations. They exist to run user JVM functions on JVM objects, so they stay in Spark. Set `spark.comet.convert.typedDataset.enabled=true` to let Comet convert eligible typed operation output to Arrow so operators above it can run in Comet. This is disabled by default because it can be slower than Spark when the operators above do little work, such as an aggregate over a few groups, which Spark compiles together with the typed operation into one loop.

## Scans

| Operator                | Status | Notes                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| ----------------------- | ------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `FileSourceScanExec`    | ✅     | Parquet only. Some types and configurations fall back. See [Parquet](parquet.md#reading).                                                                                                                                                                                                                                                                                                                                                |
| `BatchScanExec`         | ✅     | Apache Iceberg Parquet scans run in Rust. Native CSV and Text scans are experimental and disabled by default. DataSource V2 Parquet scans are not accelerated. See [Parquet](parquet.md#reading) and the [Iceberg Guide](iceberg.md).                                                                                                                                                                                                    |
| `LocalTableScanExec`    | ⚠️     | Disabled by default. Converting it rarely speeds up the scan itself, but a native Iceberg write needs it to write the rows of `INSERT ... VALUES` or a local DataFrame; see [Iceberg Writes](iceberg.md#native-parquet-write-eligibility). Enable it with `spark.comet.exec.localTableScan.enabled=true` ([#4393](https://github.com/apache/datafusion-comet/pull/4393)).                                                                |
| `EmptyRelationExec`     | ✅     | Spark 4.0 and later. See [Empty Relations](compatibility/operators.md#empty-relations) for its use as input to the Comet pipeline, including native Parquet writes.                                                                                                                                                                                                                                                                      |
| `RangeExec`             | ⚠️     | Disabled by default. Set `spark.comet.exec.range.enabled=true` to let Comet generate the rows of eligible `spark.range` and SQL `range()` calls in Rust, so the operators above them can run in Comet. It can be slower than Spark when those operators are only cheap expressions, such as a filter, which Spark compiles together with the range into one loop. Ranges whose arithmetic overflows the `Long` range fall back to Spark. |
| `InMemoryTableScanExec` | ⚠️     | Experimental, disabled by default. Set `spark.comet.exec.inMemoryCache.enabled=true` before the application starts so Comet installs its Arrow cache serializer. Relations with unsupported column types stay in Spark's cache format and fall back. See [In-Memory Cache](in-memory-cache.md).                                                                                                                                          |

## Projection and filtering

| Operator             | Status | Notes                                                                                                                                                                 |
| -------------------- | ------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ProjectExec`        | ✅     |                                                                                                                                                                       |
| `FilterExec`         | ✅     |                                                                                                                                                                       |
| `SampleExec`         | ⚠️     | Sampling without replacement only. See [Operator Compatibility](compatibility/operators.md).                                                                          |
| `CollectMetricsExec` | ✅     | Spark evaluates observation counters while Comet forwards Arrow batches to the Comet operators above it. See [Observations](compatibility/operators.md#observations). |

## Sorting and limiting

| Operator                    | Status | Notes |
| --------------------------- | ------ | ----- |
| `SortExec`                  | ✅     |       |
| `GlobalLimitExec`           | ✅     |       |
| `LocalLimitExec`            | ✅     |       |
| `CollectLimitExec`          | ✅     |       |
| `TakeOrderedAndProjectExec` | ✅     |       |

## Aggregation

| Operator                  | Status | Notes                                                                                                                                                                                                                                                                                                                              |
| ------------------------- | ------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `HashAggregateExec`       | ✅     |                                                                                                                                                                                                                                                                                                                                    |
| `ObjectHashAggregateExec` | ✅     | Runs the object-buffer aggregates Comet supports, such as `collect_list`, `collect_set`, `percentile`, `approx_percentile`, `mode`, `bloom_filter_agg`, and (Spark 4.0+) `listagg`. Falls back when Comet shuffle is disabled, which would otherwise split the aggregate across Comet and Spark. See [Shuffle](tuning/shuffle.md). |
| `SortAggregateExec`       | ✅     | Runs when Comet supports every aggregate in it, including the object-buffer aggregates listed for `ObjectHashAggregateExec`. Falls back when Comet shuffle is disabled, which would otherwise split the aggregate across Comet and Spark. See [Shuffle](tuning/shuffle.md).                                                        |

## Joins

| Operator                      | Status | Notes                                                                                                                                                                                                                                                                                                                                     |
| ----------------------------- | ------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `BroadcastHashJoinExec`       | ✅     | Falls back to Spark for a `NOT IN` (null-aware anti join) whose streamed side reports an ordering.                                                                                                                                                                                                                                        |
| `ShuffledHashJoinExec`        | ✅     |                                                                                                                                                                                                                                                                                                                                           |
| `SortMergeJoinExec`           | ✅     | Supports `BINARY` join keys. Nested-type (struct, array, map) and collated-string join keys fall back to Spark.                                                                                                                                                                                                                           |
| `BroadcastNestedLoopJoinExec` | ✅     | Falls back to Spark when the preserved side is broadcast (for example LEFT OUTER with BROADCAST on the left) ([#4429](https://github.com/apache/datafusion-comet/pull/4429)), and when Spark reports an output ordering for the join, which Comet's join does not keep ([#6898](https://github.com/apache/datafusion-comet/issues/6898)). |
| `CartesianProductExec`        | ⚠️     | Opt-in (`spark.comet.exec.cartesianProduct.enabled`). Runs in Comet only without a join condition and when each input reports exactly one partition. Row order can differ from Spark's.                                                                                                                                                   |

`ExistenceJoin` (produced when `EXISTS` / `IN` is combined with another predicate via `OR`) runs
in Comet on `BroadcastHashJoinExec` and `ShuffledHashJoinExec`. Existence sort-merge joins, residual
(non-equi) join conditions, and computed (non-column) join keys fall back to Spark. So does `NOT IN`
combined with `OR`, which Spark plans as an existence `BroadcastNestedLoopJoinExec`.

## Exchanges

| Operator                | Status | Notes |
| ----------------------- | ------ | ----- |
| `ShuffleExchangeExec`   | ✅     |       |
| `BroadcastExchangeExec` | ✅     |       |

## Window

| Operator               | Status | Notes                                                                                                                                                                                            |
| ---------------------- | ------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `WindowExec`           | ⚠️     | Runs in Comet and is enabled by default. A broad set of window functions is accelerated; unsupported shapes fall back to Spark. See [window function compatibility](compatibility/operators.md). |
| `WindowGroupLimitExec` | ✅     | Spark 3.5 and later. Streaming per-partition top-K pushdown for `ROW_NUMBER`, `RANK`, and `DENSE_RANK`.                                                                                          |

## Generators and set operations

| Operator       | Status | Notes                                                                                                                                                                                                                                             |
| -------------- | ------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `GenerateExec` | ✅     | Supports `explode`, `explode_outer`, `posexplode`, `posexplode_outer` over arrays and maps, `inline`, `inline_outer`, and `stack`. `inline` over structs with no fields and `stack` with more than 50 rows fall back. Other generators fall back. |
| `ExpandExec`   | ✅     |                                                                                                                                                                                                                                                   |
| `UnionExec`    | ✅     |                                                                                                                                                                                                                                                   |
| `CoalesceExec` | ✅     |                                                                                                                                                                                                                                                   |

Chained array and map generators run in Rust. They materialize carried columns between generators,
so their latency can exceed Spark's fused generators on a single task with idle cores.

## Writes

| Operator                                                                                                           | Status | Notes                                                                                                                                                                                                                                                                                                                                                                                                                     |
| ------------------------------------------------------------------------------------------------------------------ | ------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `WriteFilesExec`                                                                                                   | ⚠️     | Spark 4.0+. Experimental native Parquet writes, disabled by default (opt-in). Non-partitioned, non-bucketed writes only, and not when `spark.sql.files.maxRecordsPerFile` is set. See [Parquet](parquet.md#writing).                                                                                                                                                                                                      |
| `DataWritingCommandExec`                                                                                           | ⚠️     | Spark 3.5 only. Experimental native Parquet writes, disabled by default (opt-in). Replaced by `WriteFilesExec` on Spark 4.0+ and removed with Spark 3.x support. See [Parquet](parquet.md#writing).                                                                                                                                                                                                                       |
| Iceberg writes: `AppendDataExec`, `OverwriteByExpressionExec`, `OverwritePartitionsDynamicExec`, `ReplaceDataExec` | ⚠️     | Disabled by default (opt-in). `spark.comet.write.iceberg.enabled=true` plans the write as `IcebergWrite` and `IcebergCommit` and writes eligible data files in Rust (`CometIcebergWrite`). Other writes use Iceberg's Java writer. Covers `INSERT INTO`, `INSERT OVERWRITE`, and copy-on-write `DELETE` / `UPDATE` / `MERGE`. Merge-on-read writes (`WriteDeltaExec`) fall back. See [Iceberg Writes](iceberg.md#writes). |
| `MergeRowsExec`                                                                                                    | ⚠️     | Spark 3.5+. Experimental, disabled by default (`spark.comet.exec.mergeRows.enabled`). On Spark 4.1+, stock V2 writers retain Spark MergeRowsExec; Comet's split Iceberg path can run it in Rust while preserving MergeSummary. See [MERGE INTO](compatibility/operators.md#merge-into-mergerowsexec).                                                                                                                     |

## Python and UDF

| Operator                                                       | Status | Notes                                                                                                                                                                                                          |
| -------------------------------------------------------------- | ------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ArrowEvalPythonExec` for scalar `@arrow_udf` (Spark 4.1+)     | ⚠️     | Experimental. Calls the UDF from a Rust-implemented plan through PyO3, requires the `python-udf` feature and `spark.comet.exec.nativeArrowPythonUDF.enabled`. See [PyArrow UDF Acceleration](pyarrow-udfs.md). |
| `MapInArrowExec`, `MapInPandasExec`                            | ⚠️     | Spark 4.0 and later. Experimental, disabled by default (`spark.comet.exec.pyarrowUDF.enabled`). See [PyArrow UDF Acceleration](pyarrow-udfs.md).                                                               |
| Other `ArrowEvalPythonExec` types, `FlatMapGroupsInPandasExec` | 🔜     | Scalar `@pandas_udf` ([#5386](https://github.com/apache/datafusion-comet/issues/5386)) and grouped `applyInPandas` ([#5123](https://github.com/apache/datafusion-comet/issues/5123)) fall back to Spark.       |

## See also

- [Comet Compatibility Guide](compatibility/index.md) - known incompatibilities and edge cases.
- [Supported Spark Expressions](expressions.md) - the equivalent reference for expressions.
