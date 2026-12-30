/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.comet

import java.util.Locale
import java.util.concurrent.TimeUnit

import scala.collection.mutable.ListBuffer

import org.apache.spark.network.util.ByteUnit
import org.apache.spark.network.util.JavaUtils
import org.apache.spark.sql.comet.util.Utils
import org.apache.spark.sql.internal.SQLConf

import org.apache.comet.shims.ShimCometConf

/**
 * Configurations for a Comet application. Mostly inspired by [[SQLConf]] in Spark.
 *
 * To get the value of a Comet config key from a [[SQLConf]], you can do the following:
 *
 * {{{
 *   CometConf.COMET_ENABLED.get
 * }}}
 *
 * which retrieves the config value from the thread-local [[SQLConf]] object. Alternatively, you
 * can also explicitly pass a [[SQLConf]] object to the `get` method.
 */
object CometConf extends ShimCometConf {

  val COMPAT_GUIDE: String = "For more information, refer to the Comet Compatibility " +
    "Guide (https://datafusion.apache.org/comet/user-guide/latest/compatibility/index.html)"

  val TUNING_GUIDE: String = "For more information, refer to the Comet Tuning " +
    "Guide (https://datafusion.apache.org/comet/user-guide/latest/tuning.html)"

  private val TRACING_GUIDE = "For more information, refer to the Comet Tracing " +
    "Guide (https://datafusion.apache.org/comet/contributor-guide/tracing.html)"

  private val DEBUGGING_GUIDE = "For more information, refer to the Comet Debugging " +
    "Guide (https://datafusion.apache.org/comet/contributor-guide/debugging.html)"

  /** List of all configs that is used for generating documentation */
  val allConfs = new ListBuffer[ConfigEntry[_]]

  private val CATEGORY_SCAN = "scan"
  private val CATEGORY_PARQUET = "parquet"
  private val CATEGORY_EXEC = "exec"
  private val CATEGORY_EXEC_EXPLAIN = "exec_explain"
  private val CATEGORY_ENABLE_EXEC = "enable_exec"
  private val CATEGORY_SHUFFLE = "shuffle"
  private val CATEGORY_TUNING = "tuning"
  private val CATEGORY_TESTING = "testing"

  def register(conf: ConfigEntry[_]): Unit = {
    assert(conf.category.nonEmpty, s"${conf.key} does not have a category defined")
    allConfs.append(conf)
  }

  def conf(key: String): ConfigBuilder = ConfigBuilder(key)

  val COMET_PREFIX = "spark.comet";

  val COMET_EXEC_CONFIG_PREFIX: String = s"$COMET_PREFIX.exec"

  val COMET_EXPR_CONFIG_PREFIX: String = s"$COMET_PREFIX.expression"

  val COMET_OPERATOR_CONFIG_PREFIX: String = s"$COMET_PREFIX.operator"

  val COMET_ENABLED: ConfigEntry[Boolean] = conf("spark.comet.enabled")
    .category(CATEGORY_EXEC)
    .doc("Whether to enable Comet extension for Spark.")
    .booleanConf
    .createWithEnvVarOrDefault("ENABLE_COMET", true)

  val COMET_NATIVE_SCAN_ENABLED: ConfigEntry[Boolean] = conf("spark.comet.scan.enabled")
    .category(CATEGORY_TESTING)
    .doc("Whether to enable native scans. Intended for use in Comet's own test suites to " +
      "selectively disable native scans; not intended for production use.")
    .booleanConf
    .createWithDefault(true)

  val COMET_NATIVE_PARQUET_WRITE_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.write.parquet.enabled")
      .category(CATEGORY_TESTING)
      .doc(
        "Whether to enable native Parquet write through Comet. This " +
          "feature is highly experimental and only partially implemented. It should not " +
          "be used in production.")
      .booleanConf
      .createWithEnvVarOrDefault("ENABLE_COMET_WRITE", false)

  val COMET_ICEBERG_NATIVE_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.scan.icebergNative.enabled")
      .category(CATEGORY_SCAN)
      .doc(
        "Whether to enable native Iceberg table scan using iceberg-rust. When enabled, " +
          "Iceberg tables are read directly in Rust, bypassing Spark's " +
          "DataSource V2 API for better performance.")
      .booleanConf
      .createWithDefault(true)

  val COMET_ICEBERG_NATIVE_HDFS_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.scan.icebergNative.hdfs.enabled")
      .category(CATEGORY_SCAN)
      .doc(
        "Whether the native Iceberg scan reads tables on HDFS, through iceberg-rust's " +
          "experimental `hdfs-native` backend. When false, a scan that reads HDFS files falls " +
          "back to Spark's Iceberg reader, and scans of other storage are unaffected.")
      .booleanConf
      .createWithDefault(true)

  val COMET_ICEBERG_WRITE_SPLIT_OPERATOR_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.write.iceberg.splitOperator.enabled")
      .category(CATEGORY_TESTING)
      .doc(
        "Whether to plan Iceberg writes as Comet's file writer and committer even when " +
          "`spark.comet.write.iceberg.enabled` is false, so that Iceberg's own writer writes " +
          "every data file inside Comet's plan. It is also what plans merge-on-read writes on " +
          "Spark 3.5+ that way. Used by tests to compare the two writers under the same plan.")
      .booleanConf
      .createWithDefault(false)

  val COMET_ICEBERG_WRITE_SCAN_IN_PLAN_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.write.iceberg.scanInPlan.enabled")
      .category(CATEGORY_TESTING)
      .doc(
        "Whether a native Iceberg write runs a native Iceberg scan under it, directly or " +
          "through projections that only select or rename its columns, inside its own native " +
          "plan. When false, the write reads the scan's batches over Arrow FFI, as it does for " +
          "any other child. Used by tests and benchmarks to compare the two.")
      .booleanConf
      .createWithDefault(true)

  val COMET_ICEBERG_NATIVE_WRITE_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.write.iceberg.enabled")
      .category(CATEGORY_EXEC)
      .doc("Whether Comet plans Iceberg writes and writes their data files in Rust. When " +
        "enabled, Comet replaces Spark's combined V2 write operator with a file writer " +
        "(inside AQE) under a committer (outside AQE), and writes the data files of each " +
        "eligible write with its native (iceberg-rust) writer. Other writes use Iceberg's own " +
        "writer, and Iceberg commits every write. Merge-on-read writes keep Spark's operator. " +
        "When disabled, Spark plans its own V2 write operator.")
      .booleanConf
      .createWithDefault(false)

  val COMET_ICEBERG_DATA_FILE_CONCURRENCY_LIMIT: ConfigEntry[Int] =
    conf("spark.comet.scan.icebergNative.dataFileConcurrencyLimit")
      .category(CATEGORY_SCAN)
      .doc(
        "The number of Iceberg data files the native Iceberg scan reads concurrently within " +
          "a single task. Reading several files at once overlaps the latency of opening each " +
          "one, which speeds up tables with many small files and high-latency storage such as " +
          "S3, but each file in flight holds its own buffers, so memory use grows with the " +
          "limit. When it is above 1, the scan returns batches from different files in no " +
          "particular order, so rows can come back in a different order than with 1. Set it " +
          "to 1 to read the files one after another, in the order Spark assigned them. The " +
          "Iceberg Spark test jobs pin it to 1 through the environment variable, because " +
          "Iceberg's tests expect file order from queries without an ORDER BY.")
      .intConf
      .checkValue(v => v > 0, "Data file concurrency limit must be positive")
      .createWithEnvVarOrDefault("COMET_ICEBERG_DATA_FILE_CONCURRENCY_LIMIT", 2)

  val COMET_ICEBERG_NARROW_TYPE_CHECK_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.scan.icebergNative.narrowTypeCheck.enabled")
      .category(CATEGORY_SCAN)
      .doc(
        "Whether the native Iceberg scan checks a data file's column types before it pushes a " +
          "range, `IN`, or `!=` filter on an `int`, `long`, or `double` column into the file " +
          "read. A file can store such a column with a narrower type, for example when it was " +
          "written before a type promotion or added by `add_files`. For such a file, the scan " +
          "applies the filter only after reading, because pushing it can drop matching rows. " +
          "The check decodes the file's Parquet footer one extra time, which takes longer for " +
          "files with many columns. Disable it only for tables whose data files all store each " +
          "column with the table's type.")
      .booleanConf
      .createWithDefault(true)

  val COMET_ICEBERG_NESTED_SCHEMA_PRUNING_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.scan.icebergNative.nestedSchemaPruning.enabled")
      .category(CATEGORY_SCAN)
      .doc(
        "Whether the native Iceberg scan reads only the nested fields of a struct, list, or map " +
          "column that Spark's nested schema pruning keeps. When false, it reads every nested " +
          "field of a projected column and drops the unused ones after decoding.")
      .booleanConf
      .createWithDefault(true)

  val COMET_ICEBERG_IO_TIMEOUT: ConfigEntry[Long] =
    conf("spark.comet.iceberg.ioTimeout")
      .category(CATEGORY_SCAN)
      .doc("Timeout for each storage I/O call, such as one read or write, that Comet's native " +
        "Iceberg scan and write make. Passed to iceberg-rust as `opendal.io-timeout-ms`.")
      .timeConf(TimeUnit.MILLISECONDS)
      .checkValue(_ > 0, "The Iceberg I/O timeout must be positive")
      .createWithDefault(TimeUnit.SECONDS.toMillis(30))

  val COMET_CSV_V2_NATIVE_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.scan.csv.v2.enabled")
      .category(CATEGORY_TESTING)
      .doc(
        "Whether to use Comet's native V2 CSV reader for improved performance. " +
          "Default: false (uses standard Spark CSV reader) " +
          "Experimental: Performance benefits are workload-dependent.")
      .booleanConf
      .createWithDefault(false)

  val COMET_TEXT_V2_NATIVE_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.scan.text.v2.enabled")
      .category(CATEGORY_TESTING)
      .doc(
        "Whether to use Comet's native V2 text reader (a single " +
          "'value: string' column). Requires the V2 text source (remove 'text' from " +
          "spark.sql.sources.useV1SourceList). Default: false. " +
          "Experimental: Performance benefits are workload-dependent.")
      .booleanConf
      .createWithDefault(false)

  val COMET_SCAN_TEXT_MAX_FILE_SIZE: ConfigEntry[Long] =
    conf("spark.comet.scan.text.maxFileSize")
      .category(CATEGORY_SCAN)
      .doc("Maximum size of a single text file that the native Text scan will read. The native " +
        "reader loads each file whole and does not reserve the buffer against the memory pool, " +
        "so this bounds its peak memory; files larger than this fall back to Spark. The native " +
        "Text scan targets small lookup tables such as a broadcast join's build side.")
      .bytesConf(ByteUnit.BYTE)
      .createWithDefault(64L * 1024 * 1024)

  val COMET_PARQUET_ROW_FILTER_PUSHDOWN_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.parquet.rowFilterPushdown.enabled")
      .category(CATEGORY_PARQUET)
      .doc(
        "When enabled, the native Parquet reader evaluates pushed filters during decode " +
          "and lazily materializes projected columns for surviving rows (DataFusion's " +
          "pushdown_filters / late-materialization). Format-level pruning (row-group " +
          "statistics, page index, bloom filters) runs whenever Spark's " +
          "spark.sql.parquet.filterPushdown is enabled, except that while this flag is " +
          "enabled, a pushed filter that compares FLOAT or DOUBLE values does not prune, " +
          "because the reader must evaluate it with Spark's NaN and signed-zero semantics. " +
          "Disabling this flag still lets format-level pruning work; the per-row eval falls " +
          "back to the CometFilter operator above the scan.")
      .booleanConf
      .createWithDefault(false)

  val COMET_PARQUET_PREFETCH_NEXT_FILE_METADATA_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.parquet.prefetchNextFileMetadata.enabled")
      .category(CATEGORY_PARQUET)
      .doc(
        "When enabled, a native Parquet scan that reads several files in one task loads the " +
          "next file's footer and page index in the background while it reads the current " +
          "file, so opening the next file doesn't wait for a storage round trip. This helps " +
          "most when tasks read many small files from high-latency storage such as S3. Scans " +
          "of encrypted Parquet files never load ahead.")
      .booleanConf
      .createWithDefault(true)

  val COMET_CONVERT_FROM_PARQUET_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.convert.parquet.enabled")
      .category(CATEGORY_EXEC)
      .doc(
        "Allows Comet to convert the output of eligible Spark V1 and V2 Parquet scans to Arrow.")
      .booleanConf
      .createWithDefault(false)

  val COMET_CONVERT_FROM_JSON_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.convert.json.enabled")
      .category(CATEGORY_EXEC)
      .doc("Allows Comet to convert the output of eligible Spark V1 and V2 JSON scans to Arrow.")
      .booleanConf
      .createWithDefault(false)

  val COMET_CONVERT_FROM_CSV_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.convert.csv.enabled")
      .category(CATEGORY_EXEC)
      .doc("Allows Comet to convert the output of eligible Spark V1 and V2 CSV scans to Arrow.")
      .booleanConf
      .createWithDefault(false)

  val COMET_CONVERT_FROM_TEXT_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.convert.text.enabled")
      .category(CATEGORY_EXEC)
      .doc(
        "Allows Comet to convert the output of eligible Spark V1 and V2 Text scans to Arrow. " +
          "Arrow strings must be valid UTF-8, so Comet replaces bytes that are " +
          "not valid UTF-8, for example in a Latin-1 file, with U+FFFD, and results that " +
          "depend on the original bytes can differ from Spark. Enable this only for Text " +
          "sources that are UTF-8. See the compatibility guide.")
      .booleanConf
      .createWithDefault(false)

  val COMET_CONVERT_FROM_RANGE_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.convert.range.enabled")
      .category(CATEGORY_EXEC)
      .doc("Allows Comet to convert eligible Spark `range` output to Arrow when Comet does not " +
        "generate the range in Rust (see `spark.comet.exec.range.enabled`).")
      .booleanConf
      .createWithDefault(false)

  val COMET_CONVERT_FROM_IN_MEMORY_CACHE_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.convert.inMemoryCache.enabled")
      .category(CATEGORY_EXEC)
      .doc(
        "Allows Comet to convert the output of eligible Spark cache scans to Arrow, including " +
          "scans of tables cached in Spark's default format (see " +
          "`spark.comet.exec.inMemoryCache.enabled`).")
      .booleanConf
      .createWithDefault(false)

  val COMET_CONVERT_FROM_RDD_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.convert.rdd.enabled")
      .category(CATEGORY_EXEC)
      .doc("When enabled, data from a DataFrame created from an RDD of rows, for example with " +
        "`spark.createDataFrame(rdd, schema)`, will be converted to Arrow format.")
      .booleanConf
      .createWithDefault(false)

  val COMET_CONVERT_FROM_ONE_ROW_RELATION_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.convert.oneRowRelation.enabled")
      .category(CATEGORY_EXEC)
      .doc(
        "When enabled, the single row that a query without a FROM clause, such as `SELECT 1`, " +
          "reads will be converted to Arrow format. The row has no columns, so converting it " +
          "costs almost nothing, and it lets the operators above it run in Comet.")
      .booleanConf
      .createWithDefault(true)

  val COMET_CONVERT_FROM_ROW_DATA_SOURCE_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.convert.rowDataSource.enabled")
      .category(CATEGORY_EXEC)
      .doc(
        "When enabled, data from Data Source V1 relations that are not file-based, such as " +
          "JDBC tables, will be converted to Arrow format. Spark scans these relations with " +
          "`RowDataSourceScanExec`.")
      .booleanConf
      .createWithDefault(false)

  val COMET_CONVERT_FROM_TYPED_DATASET_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.convert.typedDataset.enabled")
      .category(CATEGORY_EXEC)
      .doc(
        "Allows Comet to convert the eligible output of typed Dataset operations, such as " +
          "`map`, `flatMap`, `mapPartitions` and `groupByKey(...).mapGroups`, to Arrow so " +
          "that the operators above them can run in Comet. The user function still runs in " +
          "Spark. This pays off when the operators above do enough work, such as an " +
          "aggregation over many groups, and can be slower when they are cheap, such as an " +
          "aggregation over a few groups after a selective filter.")
      .booleanConf
      .createWithDefault(false)

  val COMET_CONVERT_FROM_SHUFFLE_INPUT_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.convert.shuffleInput.enabled")
      .category(CATEGORY_EXEC)
      .doc(
        "When enabled, a shuffle that would use Comet's JVM columnar shuffle because its input " +
          "comes from a Spark operator converts that input to Arrow format and uses Comet " +
          "native shuffle instead. This applies only where native shuffle supports the " +
          "partitioning and Comet can convert all of the input's columns, which rules out " +
          "calendar intervals. A shuffle that hashes a string or a value computed from a string " +
          "stays on the JVM columnar shuffle, so that it partitions rows as Spark does.")
      .booleanConf
      .createWithDefault(false)

  val COMET_EXEC_ENABLED: ConfigEntry[Boolean] = conf(s"$COMET_EXEC_CONFIG_PREFIX.enabled")
    .category(CATEGORY_EXEC)
    .doc("Whether to enable most Comet operators for Spark. Comet shuffle has its own settings.")
    .booleanConf
    .createWithDefault(true)

  val COMET_EXEC_LOCAL_ENABLED: ConfigEntry[Boolean] = conf("spark.comet.exec.local.enabled")
    .category(CATEGORY_EXEC)
    .internal()
    .doc(
      "Experimental. When the Spark application runs with a local master, run a whole query " +
        "that Comet runs in Rust without JVM input as one Rust plan in a single " +
        "Spark task. Other queries use ordinary Comet execution.")
    .booleanConf
    .createWithDefault(false)

  val COMET_EXEC_MAKE_DATE_OPERATOR_FALLBACK_ENABLED: ConfigEntry[Boolean] =
    conf(s"$COMET_EXEC_CONFIG_PREFIX.makeDate.operatorFallback.enabled")
      .category(CATEGORY_EXEC)
      .doc(
        "Keep affected make_date operators in Spark when Comet, which evaluates whole batches, " +
          "can evaluate rows that Spark skips. When false, allow Comet operators even if " +
          "make_date can raise an error on a row Spark would not evaluate. This does not " +
          "disable expression-level evaluation safeguards or change make_date's invalid-date " +
          "handling.")
      .booleanConf
      .createWithDefault(true)

  val COMET_EXEC_PROJECT_ENABLED: ConfigEntry[Boolean] =
    createExecEnabledConfig("project", defaultValue = true)
  val COMET_EXEC_FILTER_ENABLED: ConfigEntry[Boolean] =
    createExecEnabledConfig("filter", defaultValue = true)
  val COMET_EXEC_SORT_ENABLED: ConfigEntry[Boolean] =
    createExecEnabledConfig("sort", defaultValue = true)
  val COMET_EXEC_SORT_COALESCE_INPUT_ENABLED: ConfigEntry[Boolean] =
    conf(s"$COMET_EXEC_CONFIG_PREFIX.sort.coalesceInput.enabled")
      .category(CATEGORY_EXEC)
      .doc(
        "Experimental: whether `CometSort` combines small input batches before sorting them. " +
          "A shuffle with many map tasks and many partitions gives each reduce task many tiny " +
          "Arrow batches. DataFusion's sort then merges one stream per batch, at least when it " +
          "spills or sorts on more than one key, which is slow. Batches pass through " +
          "unchanged until a task's sort input is large enough that the sort would merge " +
          "instead of sorting in place, so small sorts are not affected. After that, batches " +
          "with fewer rows than half of `spark.comet.batchSize`, and fewer than 512, are " +
          "combined into batches of at most `spark.comet.batchSize` rows and half of " +
          "DataFusion's in-place sort threshold in bytes, 512 KiB by default, kept between 64 " +
          "KiB and 4 MiB. The threshold is " +
          "`spark.comet.datafusion.execution.sort_in_place_threshold_bytes`, which takes " +
          "effect with `spark.comet.exec.respectDataFusionConfigs=true`. A sort with a " +
          "limit is not affected. Off by default for two reasons. A combined batch is larger " +
          "than the batches it replaces, so a sort with a very small memory share can fail " +
          "with \"Not enough memory to continue external sort\" where the original batches " +
          "fit. And a sort on one key whose input is combined but that does not spill gets " +
          "slower, about 16% in one measurement. It helps most when a sort spills over many " +
          "small batches.")
      .booleanConf
      .createWithDefault(false)
  val COMET_EXEC_LOCAL_LIMIT_ENABLED: ConfigEntry[Boolean] =
    createExecEnabledConfig("localLimit", defaultValue = true)
  val COMET_EXEC_GLOBAL_LIMIT_ENABLED: ConfigEntry[Boolean] =
    createExecEnabledConfig("globalLimit", defaultValue = true)
  val COMET_EXEC_BROADCAST_HASH_JOIN_ENABLED: ConfigEntry[Boolean] =
    createExecEnabledConfig("broadcastHashJoin", defaultValue = true)
  val COMET_EXEC_BROADCAST_EXCHANGE_ENABLED: ConfigEntry[Boolean] =
    createExecEnabledConfig("broadcastExchange", defaultValue = true)
  val COMET_EXEC_HASH_JOIN_ENABLED: ConfigEntry[Boolean] =
    createExecEnabledConfig("hashJoin", defaultValue = true)
  val COMET_EXEC_BROADCAST_NESTED_LOOP_JOIN_ENABLED: ConfigEntry[Boolean] =
    createExecEnabledConfig("broadcastNestedLoopJoin", defaultValue = true)
  val COMET_EXEC_SORT_MERGE_JOIN_ENABLED: ConfigEntry[Boolean] =
    createExecEnabledConfig("sortMergeJoin", defaultValue = true)
  val COMET_EXEC_CARTESIAN_PRODUCT_ENABLED: ConfigEntry[Boolean] =
    createExecEnabledConfig(
      "cartesianProduct",
      defaultValue = false,
      notes = Some(
        "Opt-in: DataFusion's CrossJoinExec buffers the left input and cannot spill " +
          "(https://github.com/apache/datafusion/issues/26383). Runs in Comet only without a " +
          "join condition and when each input reports exactly one partition"))
  val COMET_EXEC_SORT_MERGE_JOIN_RIGHT_KEY_REDUCTION_ENABLED: ConfigEntry[Boolean] =
    conf(s"$COMET_EXEC_CONFIG_PREFIX.sortMergeJoin.rightKeyReduction.enabled")
      .category(CATEGORY_EXEC)
      .doc("Reduce repeated integer keys before the right sort of an unfiltered left-semi join " +
        s"over a Comet shuffle. Supports a single column or coalesce expression. $TUNING_GUIDE.")
      .booleanConf
      .createWithDefault(false)
  val COMET_EXEC_EXISTENCE_JOIN_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.exec.existenceJoin.enabled")
      .category(CATEGORY_ENABLE_EXEC)
      .doc(
        "Whether to run ExistenceJoin in Comet, produced when EXISTS / NOT EXISTS / IN is " +
          "combined with another predicate via OR. Sort-merge joins, residual (non-equi) join " +
          "conditions, computed (non-column) join keys, and NOT IN combined with OR fall back " +
          "to Spark.")
      .booleanConf
      .createWithDefault(true)
  val COMET_EXEC_AGGREGATE_ENABLED: ConfigEntry[Boolean] =
    createExecEnabledConfig("aggregate", defaultValue = true)
  val COMET_EXEC_COLLECT_LIMIT_ENABLED: ConfigEntry[Boolean] =
    createExecEnabledConfig("collectLimit", defaultValue = true)
  val COMET_EXEC_COLLECT_METRICS_ENABLED: ConfigEntry[Boolean] =
    createExecEnabledConfig("collectMetrics", defaultValue = true)
  val COMET_EXEC_COALESCE_ENABLED: ConfigEntry[Boolean] =
    createExecEnabledConfig("coalesce", defaultValue = true)
  val COMET_EXEC_UNION_ENABLED: ConfigEntry[Boolean] =
    createExecEnabledConfig("union", defaultValue = true)
  val COMET_EXEC_EXPAND_ENABLED: ConfigEntry[Boolean] =
    createExecEnabledConfig("expand", defaultValue = true)
  val COMET_EXEC_EXPLODE_ENABLED: ConfigEntry[Boolean] =
    createExecEnabledConfig("explode", defaultValue = true)
  val COMET_EXEC_WINDOW_ENABLED: ConfigEntry[Boolean] =
    createExecEnabledConfig("window", defaultValue = true)
  val COMET_EXEC_WINDOW_GROUP_LIMIT_ENABLED: ConfigEntry[Boolean] =
    createExecEnabledConfig("windowGroupLimit", defaultValue = true)
  val COMET_EXEC_TAKE_ORDERED_AND_PROJECT_ENABLED: ConfigEntry[Boolean] =
    createExecEnabledConfig("takeOrderedAndProject", defaultValue = true)
  val COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED: ConfigEntry[Boolean] =
    createExecEnabledConfig("localTableScan", defaultValue = false)
  val COMET_EXEC_RANGE_ENABLED: ConfigEntry[Boolean] =
    createExecEnabledConfig(
      "range",
      defaultValue = false,
      notes = Some(
        "When enabled, Comet can generate the rows of eligible `spark.range` and SQL " +
          "`range()` calls in Rust, so the operators above them can run in Comet. It is off " +
          "by default because it can be slower than Spark when those operators are only " +
          "cheap expressions, such as a filter, which Spark compiles together with the range " +
          "into one loop"))
  val COMET_EXEC_EMPTY_RELATION_ENABLED: ConfigEntry[Boolean] =
    createExecEnabledConfig("emptyRelation", defaultValue = true)
  val COMET_EXEC_SAMPLE_ENABLED: ConfigEntry[Boolean] =
    createExecEnabledConfig("sample", defaultValue = true)
  val COMET_EXEC_MERGE_ROWS_ENABLED: ConfigEntry[Boolean] =
    createExecEnabledConfig(
      "mergeRows",
      defaultValue = false,
      notes = Some(
        "On Spark 4.1 and later, stock V2 writers retain Spark MergeRowsExec for MergeSummary; " +
          "Comet's MergeRows is used only where the enclosing Comet write path preserves that " +
          "contract."))

  val COMET_EXEC_IN_MEMORY_CACHE_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.exec.inMemoryCache.enabled")
      .category(CATEGORY_EXEC)
      .doc("Whether to enable Comet scans and fused Spark reads of in-memory cached tables. " +
        "Requires spark.comet.enabled=true. On Spark 4.0 and later, it also decides how an " +
        "adaptive cached plan is built: when the final stage ends in a Spark row operator, " +
        "Comet writes the rows straight into Arrow batches for the cache instead of " +
        "having Spark fill its own column vectors first. At startup, this setting also decides " +
        "whether CometDriverPlugin installs Comet's cache serializer, which stores cached " +
        "data in Arrow format. The plugin installs it only if spark.comet.enabled and " +
        "spark.comet.exec.enabled are also enabled at startup, and only with one of Comet's " +
        "shuffle managers while Comet shuffle is enabled. " +
        "Because spark.sql.cache.serializer is a " +
        "static config, the cached format is fixed for the application, and disabling this " +
        "or spark.comet.enabled at runtime sends cached scans back to Spark's execution path " +
        "without the fused reader. Relations whose schema Comet's Arrow writer does not " +
        "support are always cached in Spark's default " +
        "format. Each cached batch is stored as one Arrow IPC record batch with per-buffer " +
        "compression, and a scan copies out only the buffers of the columns it " +
        "projected, so the unselected ones are never decompressed. Eligible Spark " +
        "whole-stage codegen consumers read cached vectors directly when vectorized cache " +
        "reading is enabled; other Spark row consumers use a reusable row buffer. Decoding " +
        "costs can still make wide numeric reads slower than Spark's default cache. With " +
        "spark.kryo.registrationRequired=true, the plugin installs it only if Kryo has " +
        "registered Comet's cached batch, as " +
        "spark.kryo.registrator=org.apache.comet.CometKryoRegistrator does when set before " +
        "creating the SparkContext, because Kryo would otherwise reject a cached block as " +
        "soon as it is serialized, including the disk half of the default " +
        "MEMORY_AND_DISK storage level.")
      .booleanConf
      .createWithDefault(false)

  val COMET_EXEC_IN_MEMORY_CACHE_COMPRESSION_CODEC: ConfigEntry[String] =
    conf("spark.comet.exec.inMemoryCache.compression.codec")
      .category(CATEGORY_EXEC)
      .doc(
        "The Arrow IPC compression codec used when Comet's cache serializer writes cached " +
          "data: zstd, lz4 or none. Unlike spark.io.compression.codec, this compresses each " +
          "Arrow buffer separately rather than the batch as a whole, which is what lets a " +
          "projected scan decompress only the columns it selected. zstd is the default for " +
          "footprint rather than speed: it stores cached data in a fraction of the memory, but " +
          "makes materializing slower, and a read slower in proportion to how many columns it " +
          "selects. lz4 decompresses several times faster than zstd, which makes wide reads " +
          "much faster, at around three times zstd's footprint. It uses lz4-java, the " +
          "JNI-accelerated library behind spark.io.compression.codec, rather than Arrow's own " +
          "pure-Java lz4. Set to none when a relation fits in memory uncompressed and is read " +
          "at close to full width. " +
          "Only affects newly cached data; the codec a batch was written with is recorded in " +
          "the batch itself and is what the read path uses.")
      .stringConf
      .checkValues(Set("none", "zstd", "lz4"))
      .createWithDefault("zstd")

  val COMET_EXEC_IN_MEMORY_CACHE_COMPRESSION_ZSTD_LEVEL: ConfigEntry[Int] =
    conf("spark.comet.exec.inMemoryCache.compression.zstd.level")
      .category(CATEGORY_EXEC)
      .doc("The compression level to use when Comet's cache serializer compresses cached data " +
        "with zstd. Ignored for other codecs.")
      .intConf
      .createWithDefault(1)

  val COMET_EXEC_IN_MEMORY_CACHE_CHUNK_SIZE: ConfigEntry[Long] =
    conf("spark.comet.exec.inMemoryCache.chunkSize")
      .category(CATEGORY_TESTING)
      .doc(
        "The size of the heap chunks a cached batch payload is written into. Chunking is what " +
          "lets a single cached batch exceed the 2 GiB limit of one JVM array. This is an " +
          "internal config for testing purposes.")
      .internal()
      .bytesConf(ByteUnit.BYTE)
      .checkValue(v => v > 0 && v <= Int.MaxValue, "Must be positive and fit in an Int.")
      .createWithDefault(1024 * 1024)

  val COMET_NATIVE_COLUMNAR_TO_ROW_ENABLED: ConfigEntry[Boolean] =
    conf(s"$COMET_EXEC_CONFIG_PREFIX.columnarToRow.native.enabled")
      .category(CATEGORY_EXEC)
      .doc("Deprecated: this config will be removed in a future major release. It has no " +
        "effect: Comet always converts Arrow batches to Spark rows on the JVM.")
      .booleanConf
      .createWithDefault(false)

  val COMET_DIRECT_COLUMNAR_TO_ROW_ENABLED: ConfigEntry[Boolean] =
    conf(s"$COMET_EXEC_CONFIG_PREFIX.columnarToRow.direct.enabled")
      .category(CATEGORY_EXEC)
      .doc(
        "Experimental: Whether to use the direct columnar to row converter in Comet's " +
          "columnar to row operator's non-codegen paths (including broadcast relation " +
          "builds). The direct converter writes values straight from Arrow buffers into " +
          "UnsafeRow format without per-value object allocation, which is significantly " +
          "faster for decimal-heavy schemas. Schemas with unsupported data types fall back " +
          "to the default conversion.")
      .booleanConf
      .createWithDefault(false)

  val COMET_DIRECT_COLUMNAR_TO_ROW_MIN_BATCH_SIZE: ConfigEntry[Int] =
    conf(s"$COMET_EXEC_CONFIG_PREFIX.columnarToRow.direct.minBatchSize")
      .category(CATEGORY_EXEC)
      .doc(
        "Experimental: Batches with fewer rows than this use the default conversion even " +
          s"when $COMET_EXEC_CONFIG_PREFIX.columnarToRow.direct.enabled is true, since the " +
          "direct converter's per-batch setup does not amortize on very small batches. Only " +
          "applies when the direct columnar to row converter is enabled.")
      .intConf
      .checkValue(_ >= 0, "Must be >= 0.")
      .createWithDefault(128)

  val COMET_EXEC_SORT_MERGE_JOIN_WITH_JOIN_FILTER_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.exec.sortMergeJoinWithJoinFilter.enabled")
      .category(CATEGORY_ENABLE_EXEC)
      .doc("Support for Sort Merge Join with filter. " +
        "Deprecated: this config will be removed in a future major release.")
      .booleanConf
      .createWithDefault(true)

  val COMET_PYARROW_UDF_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.exec.pyarrowUDF.enabled")
      .category(CATEGORY_EXEC)
      .doc(
        "Experimental: whether to enable optimized execution of PyArrow UDFs " +
          "(mapInArrow/mapInPandas). When enabled, Comet passes Arrow columnar data " +
          "directly to Python UDFs without the intermediate Arrow-to-Row-to-Arrow " +
          "conversion that Spark normally performs. Disabled by default while the " +
          "feature stabilizes.")
      .booleanConf
      .createWithDefault(false)

  val COMET_NATIVE_ARROW_PYTHON_UDF_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.exec.nativeArrowPythonUDF.enabled")
      .category(CATEGORY_EXEC)
      .doc(
        "Experimental: execute Spark 4.1+ scalar @arrow_udf functions inside a Rust-implemented " +
          "Comet plan via PyO3. Requires a native library built with the python-udf Cargo " +
          "feature and a compatible Python/PyArrow installation on every executor.")
      .booleanConf
      .createWithDefault(false)

  val COMET_TRACING_ENABLED: ConfigEntry[Boolean] = conf("spark.comet.tracing.enabled")
    .category(CATEGORY_TUNING)
    .doc(s"Enable fine-grained tracing of events and memory usage. $TRACING_GUIDE.")
    .booleanConf
    .createWithDefault(false)

  val COMET_MEMORY_LOG_INTERVAL: ConfigEntry[Long] = conf("spark.comet.memory.logInterval")
    .category(CATEGORY_TUNING)
    .doc(
      "How often each executor logs its native memory usage at INFO level while Comet's " +
        "Rust-implemented plans are running: the bytes the Rust allocator has handed out, " +
        "the bytes reserved in Comet's memory pools, and the Arrow memory Comet holds on the " +
        "JVM side. The " +
        "difference between the first two is native memory that the pools are not accounting " +
        "for. The executor logs one line per interval however many tasks are " +
        "running, and one more after the last plan finishes. It logs a warning when the " +
        "native memory looks larger than the executor's container allows. When " +
        "spark.eventLog.enabled is true and the application runs the Comet plugin, the " +
        "executor also sends its samples to the driver, which writes the one with the most " +
        "untracked memory and the last of every minute to the event log, as " +
        "CometExecutorMemoryUsage events. This is an " +
        "executor setting, read when an executor starts its first Rust-implemented plan, so it " +
        "must be set when the application is submitted. An invalid value disables the log " +
        s"with a warning. Set to 0 to disable. $TUNING_GUIDE.")
    .timeConf(TimeUnit.MILLISECONDS)
    .checkValue(_ >= 0, "The memory usage log interval must not be negative")
    .createWithDefault(TimeUnit.SECONDS.toMillis(10))

  val COMET_SHUFFLE_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.shuffle.enabled")
      .withAlternative(s"$COMET_EXEC_CONFIG_PREFIX.shuffle.enabled")
      .category(CATEGORY_SHUFFLE)
      .doc(
        "Whether to enable Comet shuffle. " +
          "Note that this requires setting `spark.shuffle.manager` to " +
          "`org.apache.spark.sql.comet.execution.shuffle.CometShuffleManager` or " +
          "`org.apache.spark.sql.comet.execution.shuffle.CometCelebornShuffleManager`. " +
          "Celeborn requires explicit `native` mode and compatible application settings. " +
          "`spark.shuffle.manager` must be set before starting the Spark application and " +
          "cannot be changed during the application. On Spark 4.0 and later, " +
          "`org.apache.spark.CometPlugin` sets it to `CometShuffleManager` if it is unset.")
      .booleanConf
      .createWithDefault(true)

  val COMET_SHUFFLE_DIRECT_READ_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.shuffle.directRead.enabled")
      .withAlternative(s"$COMET_EXEC_CONFIG_PREFIX.shuffle.directRead.enabled")
      .category(CATEGORY_SHUFFLE)
      .doc(
        "Allows eligible Rust-implemented operators to read compressed shuffle blocks " +
          "directly, bypassing Arrow FFI. " +
          "Applies to both native shuffle and JVM columnar shuffle. " +
          "Requires spark.comet.shuffle.enabled to be true.")
      .booleanConf
      .createWithDefault(true)

  val COMET_SHUFFLE_MODE: ConfigEntry[String] = conf("spark.comet.shuffle.mode")
    .withAlternative(s"$COMET_EXEC_CONFIG_PREFIX.shuffle.mode")
    .category(CATEGORY_SHUFFLE)
    .doc("Select the Comet shuffle implementation: `jvm` for Columnar Shuffle, " +
      "`native` for Native Shuffle, and `auto` to pick the best supported option " +
      "(`native` has priority). With CometCelebornShuffleManager, only explicit `native` " +
      s"mode enables Comet shuffle; `auto` and `jvm` retain Spark/Celeborn shuffle. $TUNING_GUIDE.")
    .stringConf
    .transform(_.toLowerCase(Locale.ROOT))
    .checkValues(Set("native", "jvm", "auto"))
    .createWithDefault("auto")

  val COMET_EXEC_BROADCAST_FORCE_ENABLED: ConfigEntry[Boolean] =
    conf(s"$COMET_EXEC_CONFIG_PREFIX.broadcast.enabled")
      .category(CATEGORY_EXEC)
      .doc(
        "Whether to force enabling broadcasting for Comet operators. " +
          "Comet broadcast feature will be enabled automatically by " +
          "Comet extension. But for unit tests, we need this feature to force enabling it " +
          "for invalid cases. So this config is only used for unit test.")
      .internal()
      .booleanConf
      .createWithDefault(false)

  val COMET_EXEC_BROADCAST_SHARE_DECODED_ENABLED: ConfigEntry[Boolean] =
    conf(s"$COMET_EXEC_CONFIG_PREFIX.broadcastExchange.shareDecoded.enabled")
      .category(CATEGORY_EXEC)
      .doc(
        "Whether the tasks of an executor that read a Comet broadcast at the same time share " +
          "one decoded copy of it. The first of them decodes the broadcast, and the others " +
          "wait for it instead of decoding it themselves. When the last of them completes, the " +
          "executor keeps the copy for later tasks until Spark removes the broadcast from it, " +
          s"within $COMET_EXEC_CONFIG_PREFIX.broadcastExchange.shareDecoded.maxIdleSize. When " +
          s"disabled, every task decodes the whole broadcast for itself. $TUNING_GUIDE.")
      .booleanConf
      .createWithDefault(true)

  val COMET_EXEC_BROADCAST_SHARE_DECODED_MAX_IDLE_SIZE: ConfigEntry[Long] =
    conf(s"$COMET_EXEC_CONFIG_PREFIX.broadcastExchange.shareDecoded.maxIdleSize")
      .category(CATEGORY_EXEC)
      .doc(
        "The most bytes of shared decoded copies of Comet broadcasts that an executor keeps " +
          "for later tasks once no task holds them, over all broadcasts, when " +
          s"${COMET_EXEC_BROADCAST_SHARE_DECODED_ENABLED.key} is true. A kept copy is freed " +
          "when Spark removes its broadcast from the executor, as when the broadcast is " +
          "unpersisted or destroyed, or when the driver cleans up a broadcast that nothing " +
          "references any more. A copy larger than this is freed as soon as no task holds it, " +
          "and keeping a copy frees the copies kept longest until the rest fit. The kept " +
          "copies are JVM-side Arrow memory that neither Spark nor Comet's memory pools " +
          "account for. Set to 0 to free every copy as soon as no task holds it. " +
          s"$TUNING_GUIDE.")
      .bytesConf(ByteUnit.BYTE)
      .checkValue(_ >= 0, "The idle size of shared broadcast decodes must not be negative")
      .createWithDefault(32L * 1024 * 1024)

  val COMET_BROADCAST_PRODUCER_COALESCE_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.exec.broadcastExchange.producerCoalesce.enabled")
      .category(CATEGORY_EXEC)
      .doc("Experimental batching for direct local native shuffle reads feeding a broadcast " +
        "exchange. Combines small INT, BIGINT, BOOLEAN, STRING and BINARY batches before " +
        "Arrow export and serialization. Large batches pass through without copying. " +
        "Measure the setting on your workload before enabling it, particularly for wide rows. " +
        s"$TUNING_GUIDE.")
      .booleanConf
      .createWithDefault(false)

  val COMET_BROADCAST_PARALLEL_COALESCE_ENABLED: ConfigEntry[Boolean] =
    conf(s"$COMET_EXEC_CONFIG_PREFIX.broadcastExchange.parallelCoalesce.enabled")
      .category(CATEGORY_EXEC)
      .doc(
        "Allow four driver threads to combine Arrow IPC streams for large, fixed-width " +
          "broadcast hash joins. This can shorten the build when many small batches reach " +
          "the driver, but can increase executor memory and join time when the build arrives " +
          "in several batches. At most one exchange per driver uses the threads at a time. " +
          s"$TUNING_GUIDE.")
      .booleanConf
      .createWithDefault(false)

  val COMET_BROADCAST_PARALLEL_COALESCE_MIN_INPUT_BATCHES: ConfigEntry[Int] =
    conf(s"$COMET_EXEC_CONFIG_PREFIX.broadcastExchange.parallelCoalesce.minInputBatches")
      .category(CATEGORY_EXEC)
      .doc("Minimum number of input Arrow batches for parallel broadcast coalescing. " +
        "Each of the four driver threads needs at least one batch.")
      .intConf
      .checkValue(_ >= 4, "Parallel broadcast coalescing requires at least four input batches")
      .createWithDefault(16)

  val COMET_BROADCAST_PARALLEL_COALESCE_MIN_DECODED_SIZE: ConfigEntry[Long] =
    conf(s"$COMET_EXEC_CONFIG_PREFIX.broadcastExchange.parallelCoalesce.minDecodedSize")
      .category(CATEGORY_EXEC)
      .doc(
        "Minimum estimated size of decoded values and null bitmaps for parallel broadcast " +
          "coalescing. Use a byte count or a size such as 32m. Set to zero to skip this " +
          "minimum. Driver and decoded memory checks still apply.")
      .bytesConf(ByteUnit.BYTE)
      .checkValue(_ >= 0, "The minimum decoded broadcast size must not be negative")
      .createWithDefault(64L * 1024 * 1024)

  val COMET_FORCE_SHJ: ConfigEntry[Boolean] =
    conf(s"$COMET_EXEC_CONFIG_PREFIX.forceShuffledHashJoin")
      .withAlternative(s"$COMET_EXEC_CONFIG_PREFIX.replaceSortMergeJoin")
      .category(CATEGORY_EXEC)
      .doc("Experimental feature to force Spark to replace SortMergeJoin with ShuffledHashJoin " +
        s"for improved performance. This feature is not stable yet. $TUNING_GUIDE.")
      .booleanConf
      .createWithDefault(false)

  val COMET_FORCE_SHJ_MAX_BUILD_SIZE: OptionalConfigEntry[Long] =
    conf(s"$COMET_EXEC_CONFIG_PREFIX.forceShuffledHashJoin.maxBuildSize")
      .category(CATEGORY_EXEC)
      .doc(s"The build side size below which `${COMET_FORCE_SHJ.key}` converts a " +
        "SortMergeJoin to ShuffledHashJoin. The size is Spark's planning estimate of the build " +
        "child, or under AQE the materialized shuffle size of the build side. A build side at " +
        "or over this size, or one with no statistics, keeps the SortMergeJoin. When unset, " +
        "Spark's own rule applies: `spark.sql.autoBroadcastJoinThreshold` times the initial " +
        "shuffle partition count (`spark.sql.adaptive.coalescePartitions.initialPartitionNum` " +
        "when AQE and partition coalescing are both on and it is set, else " +
        "`spark.sql.shuffle.partitions`). When broadcasts are disabled with a non-positive " +
        "threshold, Spark's default threshold of 10 MB is used instead. A " +
        s"non-positive value removes the limit. $TUNING_GUIDE.")
      .bytesConf(ByteUnit.BYTE)
      .createOptional

  val COMET_EXEC_AGGREGATE_SKIP_PARTIAL_ENABLED: ConfigEntry[Boolean] =
    conf(s"$COMET_EXEC_CONFIG_PREFIX.aggregate.skipPartial.enabled")
      .category(CATEGORY_EXEC)
      .doc(
        "Experimental opt-in: let a Comet partial aggregate stop aggregating once its input " +
          "looks mostly distinct, and send the rest of the task's rows to the shuffle " +
          "unaggregated. Only applies to partial aggregates that feed Comet native shuffle " +
          "and whose aggregate functions, if any, are all single-argument COUNT. The check " +
          "starts after the first 100,000 input rows of a task, and once aggregation stops " +
          "it does not resume, so a task whose keys repeat after a mostly distinct start can " +
          s"shuffle many times more rows than it would with this disabled. $TUNING_GUIDE.")
      .booleanConf
      .createWithDefault(false)

  val COMET_EXEC_AGGREGATE_DYNAMIC_FILTER_ENABLED: ConfigEntry[Boolean] =
    conf(s"$COMET_EXEC_CONFIG_PREFIX.aggregate.dynamicFilter.enabled")
      .category(CATEGORY_EXEC)
      .doc(
        "Experimental opt-in: use a partial MIN or MAX's improving bound to prune row groups " +
          "in native Parquet scans. Supports one unfiltered, non-distinct aggregate over a " +
          "direct signed integer column, without grouping. Bounds remain local to each task. " +
          "Expressions, filters, limits, Spark exchanges and JVM/Arrow boundaries stop reader " +
          "attachment. Unsupported plans and encrypted scans retain ordinary aggregation. " +
          "Inspects footers before execution and skips pruning when any file has more than " +
          "64 row groups or when retained footer metadata exceeds 8 MiB.")
      .booleanConf
      .createWithDefault(false)

  val COMET_EXEC_JOIN_DYNAMIC_FILTER_ENABLED: ConfigEntry[Boolean] =
    conf(s"$COMET_EXEC_CONFIG_PREFIX.join.dynamicFilter.enabled")
      .category(CATEGORY_EXEC)
      .doc("Experimental opt-in: use a completed Comet hash join build's key domain to prune " +
        "eligible row groups in native Parquet scans and filter probe batches before the hash " +
        "probe. Supports inner joins with one direct signed integer key and one DataFusion " +
        "partition per input, including both Spark build sides. The probe filter remains " +
        "active when reader pruning is unavailable. Unsupported joins retain their existing " +
        "execution path. Filters do not cross Spark exchanges or JVM/Arrow boundaries.")
      .booleanConf
      .createWithDefault(false)

  val COMET_EXEC_JOIN_DYNAMIC_FILTER_ALLOW_DETERMINISTIC_FILTER_PUSHDOWN: ConfigEntry[Boolean] =
    conf(s"$COMET_EXEC_CONFIG_PREFIX.join.dynamicFilter.allowDeterministicFilterPushdown")
      .category(CATEGORY_EXEC)
      .doc(
        "Allow Comet's join runtime filters to reach Parquet readers through deterministic " +
          "residual predicates. Requires spark.comet.exec.join.dynamicFilter.enabled. " +
          "This can skip expression errors on rows eliminated before the residual runs, " +
          "including division-by-zero and ANSI cast errors. Errors on retained rows and " +
          "Parquet schema conversion checks are preserved. Nondeterministic predicates, " +
          "all standalone projections (including column-only projections), and limits remain " +
          "reader propagation boundaries. When false, " +
          "only direct-column IS NOT NULL checks combined with AND can be crossed.")
      .booleanConf
      .createWithDefault(false)

  val COMET_EXEC_HASH_JOIN_SPILL_ENABLED: ConfigEntry[Boolean] =
    conf(s"$COMET_EXEC_CONFIG_PREFIX.hashJoin.spill.enabled")
      .category(CATEGORY_EXEC)
      .doc("Whether a shuffled hash join that runs in Comet spills its build side to disk when " +
        "it does not fit in memory, instead of failing the task. A join whose build side fits " +
        "writes nothing to disk. Applies to joins whose output order nothing relies on, and " +
        "not to joins that use " +
        s"`${COMET_EXEC_JOIN_DYNAMIC_FILTER_ENABLED.key}`. $TUNING_GUIDE.")
      .booleanConf
      .createWithDefault(false)

  val COMET_EXEC_HASH_JOIN_SPILL_MAX_BUILD_BUFFER_BYTES: ConfigEntry[Long] =
    conf(s"$COMET_EXEC_CONFIG_PREFIX.hashJoin.spill.maxBuildBufferBytes")
      .category(CATEGORY_EXEC)
      .doc(
        "Maximum number of bytes of build side that a shuffled hash join that runs in Comet " +
          "holds in memory before it spills, even if the memory pool would grant more. The " +
          "default of 0 disables this limit, in which case the join spills only when the " +
          "memory pool denies an allocation. Mainly for testing: a small value runs every join " +
          "through its " +
          s"spilling path. Has no effect unless `${COMET_EXEC_HASH_JOIN_SPILL_ENABLED.key}` " +
          "is enabled.")
      .bytesConf(ByteUnit.BYTE)
      .checkValue(v => v >= 0, "Must not be negative")
      .createWithDefault(0)

  val COMET_EXEC_HASH_JOIN_SPILL_SORT_MERGE_FALLBACK_ENABLED: ConfigEntry[Boolean] =
    conf(s"$COMET_EXEC_CONFIG_PREFIX.hashJoin.spill.sortMergeFallback.enabled")
      .category(CATEGORY_EXEC)
      .doc(
        "Whether an inner shuffled hash join that can spill switches to a sort-merge join for " +
          "the rest of its input once its probe rows turn out to match many build rows each, " +
          "its build side does not fit in the CPU cache, and its probe has taken several times " +
          "as long as its build, whether or not it has spilled. A hash join is then several " +
          "times slower than a sort-merge join. Applies to the join key types that Comet's " +
          "sort-merge join supports. A join that has switched can fail where its hash join " +
          "would have completed: when a later probe batch is much larger than the one it " +
          "switched at, or under the fair_unified memory pool, when the sort cannot get the " +
          "memory the switch was admitted with. Has no effect unless " +
          s"`${COMET_EXEC_HASH_JOIN_SPILL_ENABLED.key}` is enabled.")
      .booleanConf
      .createWithDefault(true)

  val COMET_EXEC_HASH_JOIN_SPILL_SORT_MERGE_FALLBACK_ALWAYS: ConfigEntry[Boolean] =
    conf(s"$COMET_EXEC_CONFIG_PREFIX.hashJoin.spill.sortMergeFallback.always")
      .category(CATEGORY_TESTING)
      .doc(
        "For testing: switch every spilling inner join to a sort-merge join after its first " +
          "probe batch that matches, whatever its matches cost. Has no effect unless " +
          s"`${COMET_EXEC_HASH_JOIN_SPILL_SORT_MERGE_FALLBACK_ENABLED.key}` is enabled.")
      .internal()
      .booleanConf
      .createWithDefault(false)

  val COMET_EXEC_TOPK_FUSION_ENABLED: ConfigEntry[Boolean] =
    conf(s"$COMET_EXEC_CONFIG_PREFIX.topK.fusion.enabled")
      .category(CATEGORY_EXEC)
      .doc(
        "Experimental opt-in: run an eligible local TopK in the same Rust-implemented plan as " +
          "its Parquet scan. Supports one direct signed integer sort key. This changes the " +
          "local execution pipeline and can reduce scan/TopK overlap, so it may be slower for " +
          "some workloads.")
      .booleanConf
      .createWithDefault(false)

  val COMET_EXEC_TOPK_DYNAMIC_FILTER_ENABLED: ConfigEntry[Boolean] =
    conf(s"$COMET_EXEC_CONFIG_PREFIX.topK.dynamicFilter.enabled")
      .category(CATEGORY_EXEC)
      .doc(
        "Experimental opt-in: use a local TopK heap's improving threshold to prune " +
          "eligible native Parquet scan input. Requires spark.comet.exec.topK.fusion.enabled. " +
          "Supports one direct signed integer sort key. Thresholds are local to each " +
          "Rust-implemented plan and do not cross Spark exchanges or JVM/Arrow boundaries. " +
          "Unsupported readers retain ordinary TopK execution.")
      .booleanConf
      .createWithDefault(false)

  // Used on native side. Check spark_config.rs how the config is used
  val COMET_NATIVE_UDF_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.nativeUdf.enabled")
      .category(CATEGORY_EXEC)
      .doc(
        "Whether UDF shared libraries may be loaded. A UDF library is a shared library that " +
          "runs with the full privileges of the JVM process, so an operator who does not want " +
          "any can turn the feature off. When false, `CometNativeUDF.register` fails on the " +
          "driver, and a plan that names a UDF library fails on the executor rather " +
          "than loading it.")
      .booleanConf
      .createWithDefault(true)

  // Used on native side. Check spark_config.rs how the config is used
  val COMET_NATIVE_UDF_ALLOWED_PATHS: ConfigEntry[Seq[String]] =
    conf("spark.comet.nativeUdf.allowedPaths")
      .category(CATEGORY_EXEC)
      .doc(
        "A comma-separated list of directories that UDF shared libraries may be loaded from. " +
          "When set, a library is loaded only if its path is absolute and, after symlinks and " +
          "`..` are resolved, lies under one of these directories, which are themselves " +
          "resolved the same way. A path outside them fails on the driver at registration and " +
          "again on the executor. When empty, any path is allowed. This limits which files " +
          "Comet will load, not what the code in them does, and it cannot protect against a " +
          "file that is replaced after the check, so the directories should be writable only " +
          "by trusted users. Like any session config, it can be changed by a user who can " +
          "set Spark configs.")
      .stringConf
      .toSequence
      .createWithDefault(Nil)

  val COMET_NATIVE_LAMBDA_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.exec.nativeLambda.enabled")
      .category(CATEGORY_EXEC)
      .doc(
        "Whether to evaluate an eligible lambda of a higher-order function in Rust, where it " +
          "runs vectorized over all the elements of a batch instead of once per element in the " +
          "JVM. Applies to `filter` and `exists`. The Expression Tuning guide lists the " +
          "restrictions. Lambdas that cannot run in Rust use the JVM codegen dispatcher (see " +
          "`spark.comet.exec.scalaUDF.codegen.enabled`), or fall back to Spark when it is " +
          "disabled or rejects the expression.")
      .booleanConf
      .createWithDefault(true)

  val COMET_SCALA_UDF_CODEGEN_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.exec.scalaUDF.codegen.enabled")
      .category(CATEGORY_EXEC)
      .doc("Whether to route Spark `ScalaUDF` expressions through Comet's " +
        "Arrow-direct codegen dispatcher. When enabled, a supported ScalaUDF is compiled into " +
        "a per-batch kernel that reads and writes Arrow vectors directly from inside a " +
        "Rust-implemented plan. When disabled, plans containing a ScalaUDF fall back to " +
        "Spark for the enclosing operator. The same dispatcher backs the regex family (`rlike`, " +
        "`regexp_replace`, `split`, `regexp_extract`, `regexp_extract_all`, `regexp_instr`) so " +
        "those route through it by default as well.")
      .booleanConf
      .createWithDefault(true)

  val COMET_SHUFFLE_NATIVE_HASH_PARTITIONING_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.shuffle.native.partitioning.hash.enabled")
      .withAlternative("spark.comet.native.shuffle.partitioning.hash.enabled")
      .category(CATEGORY_SHUFFLE)
      .doc("Whether to enable hash partitioning for Comet native shuffle.")
      .booleanConf
      .createWithDefault(true)

  val COMET_SHUFFLE_NATIVE_HASH_PARTITIONING_NESTED_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.shuffle.native.partitioning.hash.nested.enabled")
      .category(CATEGORY_SHUFFLE)
      .doc(
        "Whether to allow nested types (struct, array, map) as hash partitioning keys in " +
          "Comet native shuffle. Comet's Rust Murmur3 kernel hashes nested types " +
          "recursively and shares that kernel, and Spark's seed, with the `hash` expression, " +
          "so partition assignment matches Spark. A map key additionally requires the " +
          "`mapsort` normalization that Spark 4.0 and later insert, so maps are rejected on " +
          "earlier versions. Disabled by default until the performance of the nested hashing " +
          "paths has been measured: shapes whose leaves are not primitives, such as " +
          "`array<struct<...>>`, fall back to a per-element code path in the Rust hasher " +
          "rather than a vectorized one.")
      .booleanConf
      .createWithDefault(false)

  val COMET_SHUFFLE_NATIVE_RANGE_PARTITIONING_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.shuffle.native.partitioning.range.enabled")
      .withAlternative("spark.comet.native.shuffle.partitioning.range.enabled")
      .category(CATEGORY_SHUFFLE)
      .doc("Whether to enable range partitioning for Comet native shuffle.")
      .booleanConf
      .createWithDefault(true)

  val COMET_SHUFFLE_NATIVE_ROUND_ROBIN_PARTITIONING_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.shuffle.native.partitioning.roundrobin.enabled")
      .withAlternative("spark.comet.native.shuffle.partitioning.roundrobin.enabled")
      .category(CATEGORY_SHUFFLE)
      .doc(
        "Whether to enable round robin partitioning for Comet native shuffle. " +
          "This is disabled by default because Comet's round-robin produces different " +
          "partition assignments than Spark. Spark sorts rows by their binary UnsafeRow " +
          "representation before assigning partitions, but Comet uses Arrow format which " +
          "has a different binary layout. Instead, Comet implements round-robin as hash " +
          "partitioning on all columns, which achieves the same goals: even distribution, " +
          "deterministic output (for fault tolerance), and no semantic grouping. " +
          "Sorted output will be identical to Spark, but unsorted row ordering may differ.")
      .booleanConf
      .createWithDefault(false)

  val COMET_SHUFFLE_NATIVE_ROUND_ROBIN_PARTITIONING_MAX_HASH_COLUMNS: ConfigEntry[Int] =
    conf("spark.comet.shuffle.native.partitioning.roundrobin.maxHashColumns")
      .withAlternative("spark.comet.native.shuffle.partitioning.roundrobin.maxHashColumns")
      .category(CATEGORY_SHUFFLE)
      .doc(
        "The maximum number of columns to hash for round robin partitioning. " +
          "When set to 0 (the default), all columns are hashed. " +
          "When set to a positive value, only the first N columns are used for hashing, " +
          "which can improve performance for wide tables while still providing " +
          "reasonable distribution.")
      .intConf
      .checkValue(
        v => v >= 0,
        "The maximum number of columns to hash for round robin partitioning must be non-negative.")
      .createWithDefault(0)

  val COMET_SHUFFLE_NATIVE_ROUND_ROBIN_PARTITIONING_POSITIONAL_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.shuffle.native.partitioning.roundrobin.positional.enabled")
      .category(CATEGORY_SHUFFLE)
      .doc(
        "When true, Comet's native round-robin shuffle places rows by position rather than by " +
          "hashing their contents, sending each map task's rows to the output partitions in " +
          "turn, in contiguous groups. This skips a murmur3 pass over every column of every " +
          "row and replaces the per-row gather on flush with a bulk copy per group, which is " +
          "what dominates the shuffle write on wide nested schemas, and it spreads duplicate " +
          "rows evenly where hashing sends them all to one partition. Placement then depends " +
          "on the order a map task reads its rows in, so it is only used where Comet can " +
          "establish from the plan that a retried task reads them in the same order: a native " +
          "scan under nothing but deterministic projections and filters, and not with the " +
          "Celeborn shuffle manager. Any other plan keeps content-hash placement. " +
          s"Has no effect unless ${COMET_SHUFFLE_NATIVE_ROUND_ROBIN_PARTITIONING_ENABLED.key} " +
          "is also true.")
      .booleanConf
      .createWithDefault(false)

  val COMET_SHUFFLE_NATIVE_ROUND_ROBIN_PARTITIONING_POSITIONAL_GROUP_ROWS: ConfigEntry[Int] =
    conf("spark.comet.shuffle.native.partitioning.roundrobin.positional.groupRows")
      .category(CATEGORY_SHUFFLE)
      .doc("Rows per contiguous group under positional round robin. Smaller groups balance " +
        "better and larger ones are cheaper to copy. Within one map task, output partitions " +
        "differ by at most this many rows, but a reducer receives groups from every map task, " +
        "so the stage is only evenly balanced when each task emits many more groups than " +
        "there are output partitions; a group approaching a task's whole input skews the " +
        "stage and can leave reducers empty. When set to 0 (the default) Comet derives it " +
        "from the batch size and the partition count when the query is planned, which keeps " +
        "each task wrapping around the output partitions about once per batch. The derived " +
        "group is at least 64 rows, so with more than a sixty-fourth of the batch size in " +
        "output partitions a task needs several batches to wrap once, and map tasks of only a " +
        "few batches can still leave reducers empty. Only applies when " +
        s"${COMET_SHUFFLE_NATIVE_ROUND_ROBIN_PARTITIONING_POSITIONAL_ENABLED.key} is true.")
      .intConf
      .checkValue(
        v => v >= 0,
        "The group size for positional round robin partitioning must be non-negative.")
      .createWithDefault(0)

  val COMET_SHUFFLE_CONVERT_FROM_SPARK_PLAN_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.shuffle.convertFromSparkPlan.enabled")
      .withAlternative(s"$COMET_EXEC_CONFIG_PREFIX.shuffle.convertFromSparkPlan.enabled")
      .category(CATEGORY_SHUFFLE)
      .doc(
        "When enabled, Comet will convert a Spark `ShuffleExchangeExec` to a Comet columnar " +
          "shuffle even when its child is a non-Comet (Spark) plan. Disable to leave such " +
          "shuffles as Spark's built-in shuffles, restricting Comet shuffle to cases where the " +
          "child is already a Comet plan.")
      .booleanConf
      .createWithDefault(true)

  val COMET_SHUFFLE_REVERT_REDUNDANT_COLUMNAR_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.shuffle.revertRedundantColumnar.enabled")
      .withAlternative(s"$COMET_EXEC_CONFIG_PREFIX.shuffle.revertRedundantColumnar.enabled")
      .category(CATEGORY_SHUFFLE)
      .doc("When enabled, Comet reverts a `CometShuffleExchangeExec` with `CometColumnarShuffle` " +
        "back to Spark's `ShuffleExchangeExec` when both its parent and child are non-Comet " +
        "aggregate operators. The same applies to a native shuffle whose input " +
        s"`${COMET_CONVERT_FROM_SHUFFLE_INPUT_ENABLED.key}` converted. This avoids a redundant " +
        "row -> Arrow -> shuffle -> Arrow -> row conversion when no Comet operator on either " +
        "side can consume columnar output. Disable to keep the Comet shuffle even in " +
        "that case, which preserves Comet's off-heap shuffle memory accounting at the cost of " +
        "the extra conversion.")
      .booleanConf
      .createWithDefault(true)

  val COMET_EXEC_TRANSITION_REVERT_ENABLED: ConfigEntry[Boolean] =
    conf(s"$COMET_EXEC_CONFIG_PREFIX.transitionRevert.enabled")
      .category(CATEGORY_EXEC)
      .doc(
        "When enabled, Comet reverts a query stage to Spark row-based execution if the number " +
          "of columnar-to-row (C2R) transitions in the stage exceeds the configured threshold. " +
          "This avoids the overhead of repeated format conversions in stages where many " +
          "operators fall back to row-based execution.")
      .booleanConf
      .createWithDefault(false)

  val COMET_EXEC_TRANSITION_REVERT_MAX_TRANSITIONS: ConfigEntry[Int] =
    conf(s"$COMET_EXEC_CONFIG_PREFIX.transitionRevert.maxTransitions")
      .category(CATEGORY_EXEC)
      .doc(
        "The maximum number of columnar-to-row (C2R) transitions allowed in a single query " +
          "stage before Comet reverts the entire stage to Spark row-based execution. When " +
          "columnar shuffle is enabled, each such C2R typically implies a corresponding " +
          "row-to-columnar conversion to feed back into the columnar shuffle, so each counted " +
          "C2R is a useful proxy for the conversion overhead in the stage. Set to 0 to revert " +
          "any stage with transitions. " +
          "Only effective when spark.comet.exec.transitionRevert.enabled is true.")
      .intConf
      .checkValue(_ >= 0, "Must be >= 0.")
      .createWithDefault(2)

  val COMET_SHUFFLE_COMPRESSION_CODEC: ConfigEntry[String] =
    conf("spark.comet.shuffle.compression.codec")
      .withAlternative(s"$COMET_EXEC_CONFIG_PREFIX.shuffle.compression.codec")
      .category(CATEGORY_SHUFFLE)
      .doc(
        "The codec of Comet native shuffle used to compress shuffle data. lz4, zstd, and " +
          "snappy are supported. Compression can be disabled by setting " +
          "spark.shuffle.compress=false.")
      .stringConf
      .checkValues(Set("zstd", "lz4", "snappy"))
      .createWithDefault("lz4")

  val COMET_SHUFFLE_COMPRESSION_ZSTD_LEVEL: ConfigEntry[Int] =
    conf("spark.comet.shuffle.compression.zstd.level")
      .withAlternative(s"$COMET_EXEC_CONFIG_PREFIX.shuffle.compression.zstd.level")
      .category(CATEGORY_SHUFFLE)
      .doc("The compression level to use when compressing shuffle files with zstd.")
      .intConf
      .createWithDefault(1)

  val COMET_SHUFFLE_COMPRESSION_OFFSETS_AS_LENGTHS: ConfigEntry[Boolean] =
    conf("spark.comet.shuffle.compression.offsetsAsLengths.enabled")
      .category(CATEGORY_SHUFFLE)
      .doc(
        "Whether Comet shuffle stores the offsets of string, binary, array and map columns as " +
          "lengths before compressing each block. Lengths compress much better than offsets, " +
          "which makes shuffle files with such columns smaller. Only takes effect when " +
          s"${COMET_SHUFFLE_COMPRESSION_CODEC.key} is zstd, and not for Celeborn shuffle or " +
          "for JVM shuffle blocks with dictionary-encoded columns, which keep their offsets.")
      .booleanConf
      .createWithDefault(true)

  val COMET_SHUFFLE_JVM_MAX_WRITERS_PER_EXECUTOR: ConfigEntry[Int] = {
    conf("spark.comet.shuffle.jvm.maxWritersPerExecutor")
      .withAlternative(
        "spark.comet.columnar.shuffle.max.writers.per.executor",
        "spark.comet.columnar.shuffle.async.max.thread.num")
      .category(CATEGORY_SHUFFLE)
      .doc(
        "Maximum number of concurrent hash-based shuffle writers per executor. Comet's " +
          "hash-based (bypass merge sort) columnar shuffle allocates one writer per partition, " +
          "so `executor cores * numPartitions` writers can be active concurrently. When that " +
          "product exceeds this cap, Comet falls back to sort-based shuffle to avoid OOM.")
      .intConf
      .createWithDefault(100)
  }

  val COMET_SHUFFLE_JVM_SPILL_THRESHOLD: ConfigEntry[Int] =
    conf("spark.comet.shuffle.jvm.spillThreshold")
      .withAlternative("spark.comet.columnar.shuffle.spill.threshold")
      .category(CATEGORY_SHUFFLE)
      .doc(
        "Number of rows to be spilled used for Comet JVM (columnar) shuffle. " +
          "For every configured number of rows, a new spill file will be created. " +
          "Higher value means more memory requirement to buffer shuffle data before " +
          "flushing to disk. As Comet uses columnar shuffle which is columnar format, " +
          "higher value usually helps to improve shuffle data compression ratio. This is " +
          "internal config for testing purpose or advanced tuning.")
      .internal()
      .intConf
      .createWithDefault(Int.MaxValue)

  val COMET_BATCH_SIZE: ConfigEntry[Int] = conf("spark.comet.batchSize")
    .category(CATEGORY_TUNING)
    .doc("The columnar batch size, i.e., the maximum number of rows that a batch can contain.")
    .intConf
    .checkValue(v => v > 0, "Batch size must be positive")
    .createWithDefault(8192)

  val COMET_SHUFFLE_JVM_BATCH_SIZE: ConfigEntry[Int] =
    conf("spark.comet.shuffle.jvm.batchSize")
      .withAlternative("spark.comet.columnar.shuffle.batch.size")
      .category(CATEGORY_SHUFFLE)
      .doc(
        "Batch size when writing out sorted spill files on the Rust side. A value larger " +
          "than the batch size (i.e., `spark.comet.batchSize`) is capped at the batch size, so " +
          "that the Comet operators after the shuffle do not receive larger batches than " +
          "expected.")
      .intConf
      .checkValue(v => v > 0, "Batch size must be positive")
      .createWithDefault(8192)

  /**
   * The batch size that the JVM columnar shuffle writes with: `spark.comet.shuffle.jvm.batchSize`
   * capped at `spark.comet.batchSize`. The cap is applied where the values are read rather than
   * in a validator on the entry, because validators also check the default while `CometConf`
   * initializes. On an executor that happens inside a task, under the session's confs.
   */
  def jvmShuffleBatchSize(): Int = jvmShuffleBatchSize(SQLConf.get)

  def jvmShuffleBatchSize(conf: SQLConf): Int =
    math.min(COMET_SHUFFLE_JVM_BATCH_SIZE.get(conf), COMET_BATCH_SIZE.get(conf))

  val COMET_SHUFFLE_NATIVE_WRITE_BUFFER_SIZE: ConfigEntry[Long] =
    conf("spark.comet.shuffle.native.writeBufferSize")
      .withAlternative(s"$COMET_EXEC_CONFIG_PREFIX.shuffle.writeBufferSize")
      .category(CATEGORY_SHUFFLE)
      .doc("Size of the write buffer in bytes used by the native shuffle writer when writing " +
        "shuffle data to disk. Larger values may improve write performance by reducing " +
        "the number of system calls, but will use more memory. " +
        "The default is 1MB which provides a good balance between performance and memory usage.")
      .bytesConf(ByteUnit.BYTE)
      .checkValue(
        v => v > 0 && v <= Int.MaxValue,
        s"Write buffer size must be between 1 and ${Int.MaxValue} bytes")
      .createWithDefault(1024 * 1024)

  val COMET_SHUFFLE_READ_BUFFER_SIZE: ConfigEntry[Long] =
    conf("spark.comet.shuffle.readBufferSize")
      .category(CATEGORY_SHUFFLE)
      .doc(
        "Size in bytes of each read from a shuffle block stream. Comet reads a shuffle block " +
          "through a reusable buffer of this size per task thread before decoding it.")
      .bytesConf(ByteUnit.BYTE)
      .checkValue(
        v => v > 0 && v <= Int.MaxValue,
        s"Read buffer size must be between 1 and ${Int.MaxValue} bytes")
      .createWithDefault(CometShuffleBlockIterator.DEFAULT_READ_BUFFER_SIZE.toLong)

  val COMET_SHUFFLE_JVM_PREFER_DICTIONARY_RATIO: ConfigEntry[Double] = conf(
    "spark.comet.shuffle.jvm.preferDictionary.ratio")
    .withAlternative("spark.comet.shuffle.preferDictionary.ratio")
    .category(CATEGORY_SHUFFLE)
    .doc(
      "The ratio of total values to distinct values in a string or binary column to decide " +
        "whether to prefer dictionary encoding when shuffling the column. If the ratio is " +
        "higher than this config, dictionary encoding will be used when shuffling the column. " +
        "This config is effective if it is higher than 1.0. Note that this config is only " +
        "used when `spark.comet.shuffle.mode` is `jvm`.")
    .doubleConf
    .createWithDefault(10.0)

  val COMET_EXCHANGE_SIZE_MULTIPLIER: ConfigEntry[Double] = conf(
    "spark.comet.shuffle.sizeInBytesMultiplier")
    .category(CATEGORY_SHUFFLE)
    .doc(
      "Comet reports smaller sizes for shuffle due to using Arrow's columnar memory format " +
        "and this can result in Spark choosing a different join strategy due to the estimated " +
        "size of the exchange being smaller. Comet will multiple sizeInBytes by this amount to " +
        "avoid regressions in join strategy.")
    .doubleConf
    .createWithDefault(1.0)

  val COMET_SHUFFLE_NATIVE_MAX_BUFFER_BYTES: ConfigEntry[Long] =
    conf("spark.comet.shuffle.native.maxBufferBytes")
      .category(CATEGORY_SHUFFLE)
      .doc(
        "Maximum number of bytes that the native shuffle writer will buffer in memory " +
          "before spilling to disk. The default of 0 disables this limit, in which case " +
          "spilling is triggered only when the memory pool denies an allocation. Setting a " +
          "limit caps the writer's memory footprint independently of the size of the memory " +
          "pool, at the cost of more frequent spilling.")
      .bytesConf(ByteUnit.BYTE)
      .checkValue(v => v >= 0, "Must not be negative")
      .createWithDefault(0)

  val COMET_SHUFFLE_RSS_MAX_FRAME_BYTES: ConfigEntry[Long] =
    conf("spark.comet.shuffle.rss.maxFrameBytes")
      .category(CATEGORY_SHUFFLE)
      .doc("Maximum encoded size of one complete native shuffle frame sent to a remote " +
        "shuffle service. Frames are never split across remote push requests.")
      .bytesConf(ByteUnit.BYTE)
      .checkValue(
        value => value >= 20 && value <= Int.MaxValue - 16,
        "Remote shuffle frame size must fit a complete Comet frame and a Celeborn request")
      .createWithDefault(64L * 1024 * 1024)

  val COMET_SHUFFLE_RSS_MAX_IN_FLIGHT_BYTES: ConfigEntry[Long] =
    conf("spark.comet.shuffle.rss.maxInFlightBytes")
      .category(CATEGORY_SHUFFLE)
      .doc(
        "Maximum shuffle bytes admitted concurrently by Comet native shuffle map attempts " +
          "sharing an executor-side remote shuffle client. Admission includes Rust-side " +
          "encoding scratch and overlapping Rust, JNI, and remote shuffle frame copies. " +
          "A frame must fit its codec and Arrow workspace as well as its encoded bytes; " +
          "ordinary uncompressed frames need approximately seven times their size plus " +
          "schema and transport overhead. Compressed frames also reserve workspace for " +
          "their uncompressed data. Admission is acquired before encoding. " +
          "Encrypted native shuffle to a remote shuffle service is not supported; " +
          "use ordinary Spark shuffle when spark.io.encryption.enabled is true.")
      .bytesConf(ByteUnit.BYTE)
      .checkValue(
        value => value >= 76 && value <= Int.MaxValue,
        "Remote shuffle in-flight byte limit must fit three complete frame copies and a " +
          "Celeborn request header")
      .createWithDefault(512L * 1024 * 1024)

  val COMET_DEBUG_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.debug.enabled")
      .category(CATEGORY_EXEC)
      .doc("Whether to enable debug mode for Comet. " +
        "When enabled, Comet will do additional checks for debugging purpose. For example, " +
        "validating arrays on the Rust side before exporting them to the JVM. Note that these " +
        "checks may be expensive in performance and should only be enabled for debugging " +
        "purpose.")
      .booleanConf
      .createWithDefault(false)

  // Used on native side. Check spark_config.rs how the config is used
  val COMET_DEBUG_MEMORY_ENABLED: ConfigEntry[Boolean] =
    conf(s"$COMET_PREFIX.debug.memory")
      .category(CATEGORY_TESTING)
      .doc(s"When enabled, log all native memory pool interactions. $DEBUGGING_GUIDE.")
      .booleanConf
      .createWithDefault(false)

  val COMET_EXTENDED_EXPLAIN_FORMAT_VERBOSE = "verbose"
  val COMET_EXTENDED_EXPLAIN_FORMAT_FALLBACK = "fallback"

  val COMET_EXTENDED_EXPLAIN_FORMAT: ConfigEntry[String] =
    conf("spark.comet.explain.format")
      .category(CATEGORY_EXEC_EXPLAIN)
      .doc("Choose extended explain output. The default format of " +
        s"'$COMET_EXTENDED_EXPLAIN_FORMAT_VERBOSE' will provide the full query plan annotated " +
        "with fallback reasons as well as a summary of how much of the plan was accelerated " +
        s"by Comet. The format '$COMET_EXTENDED_EXPLAIN_FORMAT_FALLBACK' provides a list of " +
        "fallback reasons instead.")
      .stringConf
      .checkValues(
        Set(COMET_EXTENDED_EXPLAIN_FORMAT_VERBOSE, COMET_EXTENDED_EXPLAIN_FORMAT_FALLBACK))
      .createWithDefault(COMET_EXTENDED_EXPLAIN_FORMAT_VERBOSE)

  val COMET_EXPLAIN_NATIVE_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.explain.native.enabled")
      .category(CATEGORY_EXEC_EXPLAIN)
      .doc(
        "When this setting is enabled, Comet will provide a tree representation of " +
          "the Rust plan before execution and again after execution, with " +
          "metrics.")
      .booleanConf
      .createWithDefault(false)

  val COMET_EXPLAIN_TRANSFORMATIONS: ConfigEntry[Boolean] =
    conf("spark.comet.explain.rules")
      .category(CATEGORY_EXEC_EXPLAIN)
      .doc("When this setting is enabled, Comet will log all plan transformations performed " +
        "in physical optimizer rules. Default: false")
      .booleanConf
      .createWithDefault(false)

  val COMET_EXPLAIN_FALLBACK_LOG_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.explain.fallback.log.enabled")
      .withAlternative("spark.comet.logFallbackReasons.enabled")
      .category(CATEGORY_EXEC_EXPLAIN)
      .doc("When this setting is enabled, Comet will log warnings for all fallback reasons.")
      .booleanConf
      .createWithEnvVarOrDefault("ENABLE_COMET_LOG_FALLBACK_REASONS", false)

  val COMET_EXPLAIN_FALLBACK_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.explain.fallback.enabled")
      .withAlternative("spark.comet.explainFallback.enabled")
      .category(CATEGORY_EXEC_EXPLAIN)
      .doc(
        "When this setting is enabled, Comet will provide logging explaining the reason(s) " +
          "why a query stage cannot run in Comet. Set this to false to " +
          "reduce the amount of logging.")
      .booleanConf
      .createWithDefault(false)

  val COMET_EXPLAIN_CODEGEN_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.explain.codegen.enabled")
      .withAlternative("spark.comet.explainCodegen.enabled")
      .category(CATEGORY_EXEC_EXPLAIN)
      .doc("When enabled, Comet annotates the surrounding Comet operator with a `[COMET-INFO: " +
        "JVM codegen dispatcher: <names>]` segment listing every expression it routed through " +
        "the JVM codegen dispatcher. Disabled by default.")
      .booleanConf
      .createWithDefault(false)

  val COMET_EXPLAIN_PLAN_ONLY_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.explain.planOnly.enabled")
      .category(CATEGORY_EXEC_EXPLAIN)
      .doc(
        "When enabled, Comet logs the plan it would have executed, with a coverage " +
          "summary, to the driver log and then lets Spark execute the query unchanged. " +
          "Planning failures on the Rust side are not detected, so the coverage can be " +
          "optimistic. Requires `spark.comet.exec.enabled=true`.")
      .booleanConf
      .createWithDefault(false)

  val COMET_STRICT_FALLBACK_REASONS: ConfigEntry[Boolean] =
    conf("spark.comet.explain.fallback.strict.enabled")
      .category(CATEGORY_TESTING)
      .doc(
        "Test-only. When enabled, Comet throws if it declines to convert an operator that it " +
          "could otherwise have converted (all children are `CometNativeExec` instances) without " +
          "recording a fallback reason on the operator or on any of its expressions. Without " +
          "this check, a serde that returns `None` and forgets to state a reason silently " +
          "produces a generic '<operator> is not supported' message instead of a visible " +
          "failure. Enabled for all Comet test suites via `CometTestBase`.")
      .internal()
      .booleanConf
      .createWithDefault(false)

  val COMET_STRICT_TIMESTAMP_LABELS: ConfigEntry[Boolean] =
    conf("spark.comet.testing.strictTimestampLabels.enabled")
      .category(CATEGORY_TESTING)
      .doc(
        "Test-only. When enabled, Comet fails a query whose Rust-implemented plan labels a " +
          "timestamp with a different timezone than Comet's convention, which is `UTC` for " +
          "`TimestampType` and no timezone for `TimestampNTZType`. Every output batch of such " +
          "a plan is checked against the Spark output types, and the casts that scans and the " +
          "native shuffle writer would otherwise apply to repair a label fail instead. " +
          "Relabelling leaves the stored microseconds unchanged, so comparing projected " +
          "timestamp values alone can miss an incorrect label, but inside a " +
          "Rust-implemented plan a wrong label breaks comparisons and type coercion, and a " +
          "missing one makes kernels read the values as wall-clock time. Enabled for all " +
          "Comet test suites via `CometTestBase`.")
      .internal()
      .booleanConf
      .createWithDefault(false)

  val COMET_SCAN_CONTRIB_DETECT_CONFLICTS: ConfigEntry[Boolean] =
    conf("spark.comet.scan.contrib.detectConflicts.enabled")
      .category(CATEGORY_TESTING)
      .doc(
        "Diagnostic. Out-of-tree scan contribs are normally offered a scan one at a time and " +
          "the first to claim it wins, so a contrib that wrongly claims another format's scan " +
          "silently hides it. When this is enabled, every registered contrib is offered the " +
          "scan and a warning is logged if more than one claims it; the first claim is still " +
          "the one used, so behaviour is unchanged. Off by default because it makes every " +
          "contrib do its (potentially expensive) planning work on every scan, even after one " +
          "has already claimed it. Only meaningful when two or more contribs are registered.")
      .internal()
      .booleanConf
      .createWithDefault(false)

  val COMET_ONHEAP_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.exec.onHeap.enabled")
      .category(CATEGORY_TESTING)
      .doc(
        "Whether to allow Comet to run in on-heap mode. Required for running Spark SQL tests. " +
          "Comet performs no memory accounting in on-heap mode, so its allocations are bounded " +
          "by nothing; this must not be used in production.")
      .booleanConf
      .createWithEnvVarOrDefault("ENABLE_COMET_ONHEAP", false)

  val COMET_OFFHEAP_MEMORY_POOL_TYPE: ConfigEntry[String] =
    conf("spark.comet.exec.memoryPool")
      .category(CATEGORY_TUNING)
      .doc(
        "The type of memory pool to be used by Comet's Rust code when running Spark in " +
          "off-heap mode. Available pool types are `greedy_unified` and `fair_unified`. " +
          s"$TUNING_GUIDE.")
      .stringConf
      .transform(_.toLowerCase(Locale.ROOT))
      .checkValues(Set("fair_unified", "greedy_unified"))
      .createWithDefault("fair_unified")

  val COMET_OFFHEAP_MEMORY_POOL_FRACTION: ConfigEntry[Double] =
    conf("spark.comet.exec.memoryPool.fraction")
      .category(CATEGORY_TUNING)
      .doc(
        "Deprecated: this config will be removed in a future major release. It does not " +
          "leave room in spark.memory.offHeap.size for native memory that Comet's memory " +
          "pools do not track, because Spark hands out the whole off-heap pool whatever this " +
          "is set to. Size spark.executor.memoryOverhead for that memory instead. Only applies " +
          "to off-heap mode, where the fair_unified pool limits each task to this fraction " +
          "of the off-heap size, which is tighter than Spark's own limit of an even share of " +
          "the pool per running task only when it is below one over the number of running " +
          s"tasks, and the greedy_unified pool ignores it. $TUNING_GUIDE.")
      .doubleConf
      .createWithDefault(1.0)

  val COMET_NATIVE_LOAD_REQUIRED: ConfigEntry[Boolean] = conf("spark.comet.nativeLoadRequired")
    .category(CATEGORY_EXEC)
    .doc(
      "Whether to require Comet native library to load successfully when Comet is enabled. " +
        "If not, Comet will silently fallback to Spark when it fails to load the native lib. " +
        "Otherwise, an error will be thrown and the Spark job will be aborted.")
    .booleanConf
    .createWithDefault(false)

  val COMET_ENABLE_PARTIAL_HASH_AGGREGATE: ConfigEntry[Boolean] =
    conf("spark.comet.testing.aggregate.partialMode.enabled")
      .internal()
      .category(CATEGORY_TESTING)
      .doc("This setting is used in unit tests")
      .booleanConf
      .createWithDefault(true)

  val COMET_ENABLE_FINAL_HASH_AGGREGATE: ConfigEntry[Boolean] =
    conf("spark.comet.testing.aggregate.finalMode.enabled")
      .internal()
      .category(CATEGORY_TESTING)
      .doc("This setting is used in unit tests")
      .booleanConf
      .createWithDefault(true)

  val COMET_ICEBERG_WRITE_REPORT_DIR: ConfigEntry[String] =
    conf("spark.comet.testing.icebergWriteReport.dir")
      .internal()
      .category(CATEGORY_TESTING)
      .doc("Test-only. When set, the Comet driver plugin registers a query listener that " +
        "records every Iceberg write the application runs, the writer that ran it (Comet's " +
        "native writer, the JVM writer behind Comet's split operator, or Spark's own V2 write) " +
        "and the reasons Comet recorded for not using its native writer, as JSON lines in this " +
        "directory. `dev/ci/summarize-iceberg-writes.py` summarizes them. The Iceberg Spark " +
        "test jobs set it through the environment variable so the Iceberg diffs need no change.")
      .stringConf
      .createWithEnvVarOrDefault("COMET_ICEBERG_WRITE_REPORT_DIR", "")

  val COMET_SPARK_TO_ARROW_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.sparkToColumnar.enabled")
      .category(CATEGORY_EXEC)
      .doc("Whether to convert the output of the leaf operators named in " +
        "`spark.comet.sparkToColumnar.supportedOperatorList` to Arrow format. Ranges, " +
        "in-memory cached tables, RDDs and queries without a FROM clause have " +
        "`spark.comet.convert` configs of their own. When the list is not set, this converts " +
        "those four instead, which is deprecated and will be removed in a future major release.")
      .booleanConf
      .createWithDefault(false)

  val COMET_SPARK_TO_ARROW_SUPPORTED_OPERATOR_LIST: ConfigEntry[Seq[String]] =
    conf("spark.comet.sparkToColumnar.supportedOperatorList")
      .category(CATEGORY_EXEC)
      .doc(
        "A comma-separated list of leaf operators to convert to Arrow format when " +
          s"`${COMET_SPARK_TO_ARROW_ENABLED.key}` is true, each named by its Spark class name " +
          "without the `Exec` suffix. It is for operators that have no `spark.comet.convert` " +
          "config of their own, such as `BatchScan` for a Data Source V2 connector, or " +
          "`FileSourceScan` for file formats other than Parquet, JSON, CSV and Text. Naming " +
          "`Range`, `InMemoryTableScan`, `RDDScan`, `OneRowRelation` or `RowDataSourceScan`, " +
          "or naming `FileSourceScan` or `BatchScan` to convert a Text scan, is deprecated " +
          "and will stop working in a future major release. Use their `spark.comet.convert` " +
          "configs instead.")
      .stringConf
      .toSequence
      .createWithDefault(Nil)

  val COMET_CONVERT_BROADCAST_BUILD_SIDE_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.convert.broadcastBuildSide.enabled")
      .category(CATEGORY_EXEC)
      .doc(
        "When enabled, Comet can convert a file or V2 scan that it has no native scan for " +
          "(for example an ORC source) to Arrow for an eligible broadcast join, when that scan " +
          "feeds the build side and every scan on the probe side is already a native scan. " +
          "The build side is usually small (auto-broadcasts are " +
          "capped by the broadcast threshold), so the row to Arrow copy is usually cheap - " +
          "though an explicit BROADCAST hint or a selective filter above the scan can make it " +
          "larger. With dynamic partition pruning the dimension is also read a second time for " +
          "the pruning subquery. Set this to false to keep such build sides on Spark. This " +
          "setting does not enable conversion of Spark's Parquet, JSON, CSV or Text scans.")
      .booleanConf
      .createWithDefault(true)

  val COMET_CASE_CONVERSION_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.caseConversion.enabled")
      .category(CATEGORY_EXEC)
      .doc("Java uses locale-specific rules when converting strings to upper or lower case and " +
        "Rust does not, so we disable upper and lower by default.")
      .booleanConf
      .createWithDefault(false)

  val COMET_PARQUET_UNSIGNED_SMALL_INT_CHECK: ConfigEntry[Boolean] =
    conf("spark.comet.scan.unsignedSmallIntSafetyCheck")
      .category(CATEGORY_SCAN)
      .doc(
        "Parquet files may contain unsigned 8-bit integers (UINT_8) which Spark maps to " +
          "ShortType. When this config is true (default), Comet falls back to Spark for " +
          "ShortType columns because we cannot distinguish signed INT16 (safe) from unsigned " +
          "UINT_8 (may produce different results). Set to false to allow Comet to read " +
          "ShortType columns if you know your data does not contain unsigned UINT_8 columns " +
          s"from improperly encoded Parquet files. $COMPAT_GUIDE.")
      .booleanConf
      .createWithDefault(true)

  val COMET_SCAN_ALLOW_DISABLED_PARQUET_VECTORIZED_READER: ConfigEntry[Boolean] =
    conf("spark.comet.scan.allowDisabledParquetVectorizedReader")
      .category(CATEGORY_SCAN)
      .doc(
        "Whether to allow Comet's native scan to replace the Parquet scan when Spark's " +
          s"${SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key} is set to false. By default " +
          "(false), Comet falls back to Spark in that case, because Comet's native readers " +
          "mirror Spark's vectorized reader semantics rather than Spark's parquet-mr " +
          "(non-vectorized) semantics, which permit silent overflow / null-on-narrowing " +
          s"that Comet has no equivalent for. $COMPAT_GUIDE.")
      .booleanConf
      .createWithDefault(false)

  val COMET_EXEC_STRICT_FLOATING_POINT: ConfigEntry[Boolean] =
    conf("spark.comet.exec.strictFloatingPoint")
      .category(CATEGORY_EXEC)
      .doc(
        "When enabled, fall back to Spark for floating-point operations that may differ from " +
          "Spark, such as comparing -0.0 and 0.0. `ORDER BY`, window ordering and range " +
          "partitioning keys are unaffected, including floating-point values nested in arrays " +
          "and structs, because Comet normalizes those comparison keys to match Spark. " +
          "`sort_array` is unaffected too, because it follows Spark's ordering. " +
          s"$COMPAT_GUIDE.")
      .booleanConf
      .createWithDefault(false)

  val COMET_METRICS_UPDATE_INTERVAL: ConfigEntry[Long] =
    conf("spark.comet.metrics.updateInterval")
      .category(CATEGORY_EXEC)
      .doc("The interval in milliseconds to update metrics. If interval is negative," +
        " metrics will be updated upon task completion.")
      .longConf
      .createWithDefault(3000L)

  val COMET_METRICS_ENABLED: ConfigEntry[Boolean] =
    conf("spark.comet.metrics.enabled")
      .category(CATEGORY_EXEC)
      .doc(
        "Whether to enable Comet metrics reporting through Spark's external monitoring system. " +
          "When enabled, Comet exposes metrics such as Comet operators, Spark operators, " +
          "queries planned, transitions, and acceleration ratio. These metrics can be " +
          "visualized through tools like Grafana when a metrics sink (e.g., Prometheus) is " +
          "configured. Disabled by default because Spark plan traversal adds overhead and " +
          "metrics require a sink to be useful. " +
          "This config must be set before the SparkSession is created to take effect.")
      .booleanConf
      .createWithDefault(false)

  val COMET_LIBHDFS_SCHEMES_KEY = "fs.comet.libhdfs.schemes"

  // Declared so the value appears in the generated config reference and can be set at startup
  // via `spark.hadoop.*`, but never read through this entry: the scan gates read the Hadoop key
  // above through `NativeConfig.resolveScanLibhdfsSchemes`, so `core-site.xml` is honored too.
  val COMET_LIBHDFS_SCHEMES: OptionalConfigEntry[String] =
    conf(s"spark.hadoop.$COMET_LIBHDFS_SCHEMES_KEY")
      .category(CATEGORY_SCAN)
      .doc(
        "Defines filesystem schemes (e.g., hdfs, webhdfs) that Comet's Rust code accesses " +
          "via libhdfs, separated by commas. Valid only when built with hdfs-opendal feature " +
          "enabled. Read from the Hadoop configuration, so it must be set before the " +
          "SparkSession is created. A native scan does not read a scheme listed only through " +
          "a reader option. libhdfs reads the settings of a listed scheme, such as " +
          "`fs.<scheme>.impl`, from the executor's `core-site.xml`.")
      .stringConf
      .createOptional

  val COMET_S3_COMPLIANT_SCHEMES_KEY = "fs.comet.s3Compliant.schemes"

  // Declared so the value appears in the generated config reference and can be set via
  // `spark.hadoop.*`, but never read through this entry: `NativeConfig.resolveS3CompliantSchemes`
  // reads the Hadoop key below instead, so `core-site.xml` is honored too. Same shape as
  // COMET_LIBHDFS_SCHEMES.
  val COMET_S3_COMPLIANT_SCHEMES: OptionalConfigEntry[String] =
    conf(s"spark.hadoop.$COMET_S3_COMPLIANT_SCHEMES_KEY")
      .category(CATEGORY_SCAN)
      .doc(
        "Defines filesystem schemes (e.g., blob, minio, r2) that Comet treats as S3-compliant, " +
          "separated by commas. Such schemes reuse the `fs.s3a.*` credential surface and accept " +
          "vendor-style `fs.<scheme>.<authority>.*` keys. Empty by default, so no alias scheme " +
          "is claimed unless opted in. Read from the Hadoop configuration, so it must be set " +
          "before the SparkSession is created.")
      .stringConf
      .createOptional

  // Used on native side. Check spark_config.rs how the config is used
  val COMET_MAX_TEMP_DIRECTORY_SIZE: ConfigEntry[Long] =
    conf("spark.comet.maxTempDirectorySize")
      .category(CATEGORY_TUNING)
      .doc(
        "The maximum amount of data (in bytes) stored inside the temporary directories " +
          "used by Rust-implemented operators when spilling. Applied to each Rust-implemented " +
          "plan separately, and a Spark task can run more than one such plan at a time, so an " +
          "executor running N concurrent tasks may use more than N times this value on shared " +
          "local disks. Once the limit is reached, further spills will fail and the query will " +
          "error out.")
      .bytesConf(ByteUnit.BYTE)
      .createWithDefault(100L * 1024 * 1024 * 1024) // 100 GB

  // Used on native side. Check spark_config.rs how the config is used
  val COMET_EXEC_SPILL_COMPRESSION_CODEC: ConfigEntry[String] =
    conf(s"$COMET_EXEC_CONFIG_PREFIX.spill.compression.codec")
      .category(CATEGORY_TUNING)
      .doc(
        "The codec used to compress the files that Rust-implemented sorts, aggregations, and " +
          "joins spill to disk. lz4 and zstd are supported, and none disables compression. " +
          "zstd writes smaller files than lz4 but uses more CPU. Comet's shuffle writers use " +
          s"${COMET_SHUFFLE_COMPRESSION_CODEC.key} instead. $TUNING_GUIDE.")
      .stringConf
      .checkValues(Set("lz4", "zstd", "none"))
      .createWithDefault("lz4")

  val COMET_RESPECT_DATAFUSION_CONFIGS: ConfigEntry[Boolean] =
    conf(s"$COMET_EXEC_CONFIG_PREFIX.respectDataFusionConfigs")
      .category(CATEGORY_TESTING)
      .doc(
        "Development and testing configuration option to allow DataFusion configs set in " +
          "Spark configuration settings starting with `spark.comet.datafusion.` to be passed " +
          "into DataFusion.")
      .booleanConf
      .createWithDefault(false)

  val COMET_STRICT_TESTING: ConfigEntry[Boolean] = conf(s"$COMET_PREFIX.testing.strict")
    .category(CATEGORY_TESTING)
    .doc("Experimental option to enable strict testing, which will fail tests that could be " +
      "more comprehensive, such as checking for a specific fallback reason.")
    .booleanConf
    .createWithEnvVarOrDefault("ENABLE_COMET_STRICT_TESTING", false)

  /**
   * Deprecated alternatives for `spark.comet.operator.<name>.allowIncompatible`, keyed by
   * operator name. `CometExecRule` resolves these configs by operator name rather than through
   * the registered `ConfigEntry`, so `isOperatorAllowIncompat` has to consult the alternatives
   * itself - otherwise an old key would read `true` from the entry while the planner saw `false`.
   */
  private val operatorIncompatAlternatives =
    scala.collection.mutable.Map.empty[String, String]

  /** Spark 3.x only: native writes replace the whole `DataWritingCommandExec` there. */
  val COMET_OPERATOR_DATA_WRITING_COMMAND_ALLOW_INCOMPAT: ConfigEntry[Boolean] =
    createOperatorIncompatConfig("DataWritingCommandExec")

  /**
   * Spark 4.0+ only: native writes replace just the `WriteFilesExec` child, so the opt-in moved
   * with the operator. The old `DataWritingCommandExec` key keeps working for anyone who had
   * already enabled the experimental writer.
   */
  val COMET_OPERATOR_WRITE_FILES_ALLOW_INCOMPAT: ConfigEntry[Boolean] =
    createOperatorIncompatConfig(
      "WriteFilesExec",
      Some(getOperatorAllowIncompatConfigKey("DataWritingCommandExec")))

  /** Create a config to enable a specific operator */
  private def createExecEnabledConfig(
      exec: String,
      defaultValue: Boolean,
      notes: Option[String] = None): ConfigEntry[Boolean] = {
    conf(s"$COMET_EXEC_CONFIG_PREFIX.$exec.enabled")
      .category(CATEGORY_ENABLE_EXEC)
      .doc(
        s"Whether to enable $exec by default." + notes
          .map(s => s" $s.")
          .getOrElse(""))
      .booleanConf
      .createWithDefault(defaultValue)
  }

  /**
   * Converts a config key to a valid environment variable name. Example:
   * "spark.comet.operator.DataWritingCommandExec.allowIncompatible" ->
   * "SPARK_COMET_OPERATOR_DATAWRITINGCOMMANDEXEC_ALLOWINCOMPATIBLE"
   */
  private def configKeyToEnvVar(configKey: String): String =
    configKey.toUpperCase(Locale.ROOT).replace('.', '_')

  private def createOperatorIncompatConfig(
      name: String,
      alternative: Option[String] = None): ConfigEntry[Boolean] = {
    val configKey = getOperatorAllowIncompatConfigKey(name)
    val envVar = configKeyToEnvVar(configKey)
    val builder = conf(configKey)
      .category(CATEGORY_EXEC)
      .doc(s"Whether to allow incompatibility for operator: $name. " +
        s"False by default. Can be overridden with $envVar env variable")
    alternative.foreach { alt =>
      operatorIncompatAlternatives.put(name, alt)
      // ConfigBuilder mutates in place, so the result of withAlternative is `builder` itself.
      builder.withAlternative(alt)
    }
    builder.booleanConf.createWithEnvVarOrDefault(envVar, false)
  }

  def isExprEnabled(name: String, conf: SQLConf = SQLConf.get): Boolean = {
    getBooleanConf(getExprEnabledConfigKey(name), defaultValue = true, conf)
  }

  def getExprEnabledConfigKey(name: String): String = {
    s"${CometConf.COMET_EXPR_CONFIG_PREFIX}.$name.enabled"
  }

  def isExprAllowIncompat(name: String, conf: SQLConf = SQLConf.get): Boolean = {
    getBooleanConf(getExprAllowIncompatConfigKey(name), defaultValue = false, conf)
  }

  def getExprAllowIncompatConfigKey(name: String): String = {
    s"${CometConf.COMET_EXPR_CONFIG_PREFIX}.$name.allowIncompatible"
  }

  def getExprAllowIncompatConfigKey(exprClass: Class[_]): String = {
    s"${CometConf.COMET_EXPR_CONFIG_PREFIX}.${exprClass.getSimpleName}.allowIncompatible"
  }

  def isOperatorAllowIncompat(name: String, conf: SQLConf = SQLConf.get): Boolean = {
    val value = CometConfDeprecations.readWithAlternatives(
      conf,
      getOperatorAllowIncompatConfigKey(name),
      operatorIncompatAlternatives.get(name).toSeq)
    value != null && value.toLowerCase(Locale.ROOT) == "true"
  }

  def getOperatorAllowIncompatConfigKey(name: String): String = {
    s"${CometConf.COMET_OPERATOR_CONFIG_PREFIX}.$name.allowIncompatible"
  }

  def getOperatorAllowIncompatConfigKey(exprClass: Class[_]): String = {
    s"${CometConf.COMET_OPERATOR_CONFIG_PREFIX}.${exprClass.getSimpleName}.allowIncompatible"
  }

  def getBooleanConf(name: String, defaultValue: Boolean, conf: SQLConf): Boolean = {
    conf.getConfString(name, defaultValue.toString).toLowerCase(Locale.ROOT) == "true"
  }
}

object ConfigHelpers {
  def toNumber[T](s: String, converter: String => T, key: String, configType: String): T = {
    try {
      converter(s.trim)
    } catch {
      case _: NumberFormatException =>
        throw new IllegalArgumentException(s"$key should be $configType, but was $s")
    }
  }

  def toBoolean(s: String, key: String): Boolean = {
    try {
      s.trim.toBoolean
    } catch {
      case _: IllegalArgumentException =>
        throw new IllegalArgumentException(s"$key should be boolean, but was $s")
    }
  }

  def stringToSeq[T](str: String, converter: String => T): Seq[T] = {
    Utils.stringToSeq(str).map(converter)
  }

  def seqToString[T](v: Seq[T], stringConverter: T => String): String = {
    v.map(stringConverter).mkString(",")
  }

  def timeFromString(str: String, unit: TimeUnit): Long = JavaUtils.timeStringAs(str, unit)

  def timeToString(v: Long, unit: TimeUnit): String =
    s"${TimeUnit.MILLISECONDS.convert(v, unit)}ms"

  def byteFromString(str: String, unit: ByteUnit): Long = {
    val (input, multiplier) =
      if (str.nonEmpty && str.charAt(0) == '-') {
        (str.substring(1), -1)
      } else {
        (str, 1)
      }
    multiplier * JavaUtils.byteStringAs(input, unit)
  }

  def byteToString(v: Long, unit: ByteUnit): String =
    s"${unit.convertTo(v, ByteUnit.BYTE)}b"
}

private class TypedConfigBuilder[T](
    val parent: ConfigBuilder,
    val converter: String => T,
    val stringConverter: T => String) {

  import ConfigHelpers._

  def this(parent: ConfigBuilder, converter: String => T) = {
    this(parent, converter, Option(_).map(_.toString).orNull)
  }

  /** Apply a transformation to the user-provided values of the config entry. */
  def transform(fn: T => T): TypedConfigBuilder[T] = {
    new TypedConfigBuilder(parent, s => fn(converter(s)), stringConverter)
  }

  /** Checks if the user-provided value for the config matches the validator. */
  def checkValue(validator: T => Boolean, errorMsg: String): TypedConfigBuilder[T] = {
    transform { v =>
      if (!validator(v)) {
        throw new IllegalArgumentException(s"'$v' in ${parent.key} is invalid. $errorMsg")
      }
      v
    }
  }

  /** Check that user-provided values for the config match a pre-defined set. */
  def checkValues(validValues: Set[T]): TypedConfigBuilder[T] = {
    transform { v =>
      if (!validValues.contains(v)) {
        throw new IllegalArgumentException(
          s"The value of ${parent.key} should be one of ${validValues.mkString(", ")}, but was $v")
      }
      v
    }
  }

  /** Turns the config entry into a sequence of values of the underlying type. */
  def toSequence: TypedConfigBuilder[Seq[T]] = {
    new TypedConfigBuilder(parent, stringToSeq(_, converter), seqToString(_, stringConverter))
  }

  /** Creates a [[ConfigEntry]] that does not have a default value. */
  def createOptional: OptionalConfigEntry[T] = {
    val conf = new OptionalConfigEntry[T](
      parent.key,
      converter,
      stringConverter,
      parent._doc,
      parent._category,
      parent._public,
      parent._version,
      parent._alternatives)
    CometConf.register(conf)
    conf
  }

  /** Creates a [[ConfigEntry]] that has a default value. */
  def createWithDefault(default: T): ConfigEntry[T] = {
    val transformedDefault = converter(stringConverter(default))
    val conf = new ConfigEntryWithDefault[T](
      parent.key,
      transformedDefault,
      converter,
      stringConverter,
      parent._doc,
      parent._category,
      parent._public,
      parent._version,
      None,
      parent._alternatives)
    CometConf.register(conf)
    conf
  }

  /**
   * Creates a [[ConfigEntry]] that has a default value, with support for environment variable
   * override.
   *
   * The value is resolved in the following priority order:
   *   1. Spark config value (if set) 2. Environment variable value (if set) 3. Default value
   *
   * @param envVar
   *   The environment variable name to check for override value
   * @param default
   *   The default value to use if neither config nor env var is set
   * @return
   *   A ConfigEntry with environment variable support
   */
  def createWithEnvVarOrDefault(envVar: String, default: T): ConfigEntry[T] = {
    val transformedDefault = converter(sys.env.getOrElse(envVar, stringConverter(default)))
    val conf = new ConfigEntryWithDefault[T](
      parent.key,
      transformedDefault,
      converter,
      stringConverter,
      parent._doc,
      parent._category,
      parent._public,
      parent._version,
      Some(envVar),
      parent._alternatives)
    CometConf.register(conf)
    conf
  }
}

abstract class ConfigEntry[T](
    val key: String,
    val valueConverter: String => T,
    val stringConverter: T => String,
    val doc: String,
    val category: String,
    val isPublic: Boolean,
    val version: String,
    val alternatives: Seq[String] = Nil) {

  /**
   * Retrieves the config value from the given [[SQLConf]].
   */
  def get(conf: SQLConf): T

  /**
   * Retrieves the config value from the current thread-local [[SQLConf]]
   *
   * @return
   */
  def get(): T = get(SQLConf.get)

  def defaultValue: Option[T] = None

  def defaultValueString: String

  /**
   * The environment variable name that can override this config's default value, if applicable.
   */
  def envVar: Option[String] = None

  override def toString: String = {
    s"ConfigEntry(key=$key, defaultValue=$defaultValueString, doc=$doc, " +
      s"public=$isPublic, version=$version)"
  }
}

private[comet] class ConfigEntryWithDefault[T](
    key: String,
    _defaultValue: T,
    valueConverter: String => T,
    stringConverter: T => String,
    doc: String,
    category: String,
    isPublic: Boolean,
    version: String,
    _envVar: Option[String] = None,
    _alternatives: Seq[String] = Nil)
    extends ConfigEntry(
      key,
      valueConverter,
      stringConverter,
      doc,
      category,
      isPublic,
      version,
      _alternatives) {
  override def defaultValue: Option[T] = Some(_defaultValue)

  override def defaultValueString: String = stringConverter(_defaultValue)

  override def envVar: Option[String] = _envVar

  def get(conf: SQLConf): T = {
    val tmp = CometConfDeprecations.readWithAlternatives(conf, key, alternatives)
    if (tmp == null) {
      _defaultValue
    } else {
      valueConverter(tmp)
    }
  }
}

private[comet] class OptionalConfigEntry[T](
    key: String,
    val rawValueConverter: String => T,
    val rawStringConverter: T => String,
    doc: String,
    category: String,
    isPublic: Boolean,
    version: String,
    _alternatives: Seq[String] = Nil)
    extends ConfigEntry[Option[T]](
      key,
      s => Some(rawValueConverter(s)),
      v => v.map(rawStringConverter).orNull,
      doc,
      category,
      isPublic,
      version,
      _alternatives) {

  override def defaultValueString: String = ConfigEntry.UNDEFINED

  override def get(conf: SQLConf): Option[T] = {
    Option(CometConfDeprecations.readWithAlternatives(conf, key, alternatives))
      .map(rawValueConverter)
  }
}

private[comet] case class ConfigBuilder(key: String) {

  import ConfigHelpers._

  var _public = true
  var _doc = ""
  var _version = ""
  var _category = ""
  var _alternatives: Seq[String] = Nil

  def internal(): ConfigBuilder = {
    _public = false
    this
  }

  /**
   * Registers deprecated config keys that Comet will read as fall-backs when the primary `key` is
   * unset. Reading a value from an alternative logs a one-time deprecation warning pointing users
   * at the current `key`. Alternatives are checked in the order provided.
   */
  def withAlternative(alt: String, more: String*): ConfigBuilder = {
    _alternatives = alt +: more
    this
  }

  def doc(s: String): ConfigBuilder = {
    _doc = s
    this
  }

  def category(s: String): ConfigBuilder = {
    _category = s
    this
  }

  def version(v: String): ConfigBuilder = {
    _version = v
    this
  }

  def intConf: TypedConfigBuilder[Int] = {
    new TypedConfigBuilder(this, toNumber(_, _.toInt, key, "int"))
  }

  def longConf: TypedConfigBuilder[Long] = {
    new TypedConfigBuilder(this, toNumber(_, _.toLong, key, "long"))
  }

  def doubleConf: TypedConfigBuilder[Double] = {
    new TypedConfigBuilder(this, toNumber(_, _.toDouble, key, "double"))
  }

  def booleanConf: TypedConfigBuilder[Boolean] = {
    new TypedConfigBuilder(this, toBoolean(_, key))
  }

  def stringConf: TypedConfigBuilder[String] = {
    new TypedConfigBuilder(this, v => v)
  }

  def timeConf(unit: TimeUnit): TypedConfigBuilder[Long] = {
    new TypedConfigBuilder(this, timeFromString(_, unit), timeToString(_, unit))
  }

  def bytesConf(unit: ByteUnit): TypedConfigBuilder[Long] = {
    new TypedConfigBuilder(this, byteFromString(_, unit), byteToString(_, unit))
  }
}

private object ConfigEntry {
  val UNDEFINED = "<undefined>"
}

private object CometConfDeprecations extends org.apache.spark.internal.Logging {

  private val warned = java.util.concurrent.ConcurrentHashMap.newKeySet[String]()

  /**
   * Reads the config value for `key`, falling back to each key in `alternatives` (in order) when
   * the primary key is unset. When the value comes from an alternative, logs a deprecation
   * warning once per JVM per alternative key.
   *
   * @return
   *   the resolved string value, or `null` if neither the primary key nor any alternative is set.
   */
  def readWithAlternatives(conf: SQLConf, key: String, alternatives: Seq[String]): String = {
    val primary = conf.getConfString(key, null)
    if (primary != null) return primary
    if (alternatives.isEmpty) return null
    val it = alternatives.iterator
    while (it.hasNext) {
      val alt = it.next()
      val v = conf.getConfString(alt, null)
      if (v != null) {
        if (warned.add(alt)) {
          logWarning(s"Comet configuration '$alt' is deprecated; use '$key' instead.")
        }
        return v
      }
    }
    null
  }
}
