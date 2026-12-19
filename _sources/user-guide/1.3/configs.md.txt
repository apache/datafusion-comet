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

# Comet Configuration Settings

Comet provides the following configuration settings.

## Scan Configuration Settings

<!--BEGIN:CONFIG_TABLE[scan]-->
<!-- prettier-ignore-start -->
| Config | Description | Default Value |
|--------|-------------|---------------|
| `spark.comet.iceberg.ioTimeout` | Timeout for each storage I/O call, such as one read or write, that Comet's native Iceberg scan and write make. Passed to iceberg-rust as `opendal.io-timeout-ms`. | 30000ms |
| `spark.comet.scan.allowDisabledParquetVectorizedReader` | Whether to allow Comet's native scan to replace the Parquet scan when Spark's spark.sql.parquet.enableVectorizedReader is set to false. By default (false), Comet falls back to Spark in that case, because Comet's native readers mirror Spark's vectorized reader semantics rather than Spark's parquet-mr (non-vectorized) semantics, which permit silent overflow / null-on-narrowing that Comet has no equivalent for. For more information, refer to the [Comet Compatibility Guide](https://datafusion.apache.org/comet/user-guide/latest/compatibility/index.html). | false |
| `spark.comet.scan.icebergNative.dataFileConcurrencyLimit` | The number of Iceberg data files the native Iceberg scan reads concurrently within a single task. Reading several files at once overlaps the latency of opening each one, which speeds up tables with many small files and high-latency storage such as S3, but each file in flight holds its own buffers, so memory use grows with the limit. When it is above 1, the scan returns batches from different files in no particular order, so rows can come back in a different order than with 1. Set it to 1 to read the files one after another, in the order Spark assigned them. The Iceberg Spark test jobs pin it to 1 through the environment variable, because Iceberg's tests expect file order from queries without an ORDER BY. It can be overridden by the environment variable `COMET_ICEBERG_DATA_FILE_CONCURRENCY_LIMIT`. | 2 |
| `spark.comet.scan.icebergNative.enabled` | Whether to enable native Iceberg table scan using iceberg-rust. When enabled, Iceberg tables are read directly in Rust, bypassing Spark's DataSource V2 API for better performance. | true |
| `spark.comet.scan.icebergNative.hdfs.enabled` | Whether the native Iceberg scan reads tables on HDFS, through iceberg-rust's experimental `hdfs-native` backend. When false, a scan that reads HDFS files falls back to Spark's Iceberg reader, and scans of other storage are unaffected. | true |
| `spark.comet.scan.icebergNative.narrowTypeCheck.enabled` | Whether the native Iceberg scan checks a data file's column types before it pushes a range, `IN`, or `!=` filter on an `int`, `long`, or `double` column into the file read. A file can store such a column with a narrower type, for example when it was written before a type promotion or added by `add_files`. For such a file, the scan applies the filter only after reading, because pushing it can drop matching rows. The check decodes the file's Parquet footer one extra time, which takes longer for files with many columns. Disable it only for tables whose data files all store each column with the table's type. | true |
| `spark.comet.scan.icebergNative.nestedSchemaPruning.enabled` | Whether the native Iceberg scan reads only the nested fields of a struct, list, or map column that Spark's nested schema pruning keeps. When false, it reads every nested field of a projected column and drops the unused ones after decoding. | true |
| `spark.comet.scan.text.maxFileSize` | Maximum size of a single text file that the native Text scan will read. The native reader loads each file whole and does not reserve the buffer against the memory pool, so this bounds its peak memory; files larger than this fall back to Spark. The native Text scan targets small lookup tables such as a broadcast join's build side. | 67108864b |
| `spark.comet.scan.unsignedSmallIntSafetyCheck` | Parquet files may contain unsigned 8-bit integers (UINT_8) which Spark maps to ShortType. When this config is true (default), Comet falls back to Spark for ShortType columns because we cannot distinguish signed INT16 (safe) from unsigned UINT_8 (may produce different results). Set to false to allow Comet to read ShortType columns if you know your data does not contain unsigned UINT_8 columns from improperly encoded Parquet files. For more information, refer to the [Comet Compatibility Guide](https://datafusion.apache.org/comet/user-guide/latest/compatibility/index.html). | true |
| `spark.hadoop.fs.comet.libhdfs.schemes` | Defines filesystem schemes (e.g., hdfs, webhdfs) that Comet's Rust code accesses via libhdfs, separated by commas. Valid only when built with hdfs-opendal feature enabled. Read from the Hadoop configuration, so it must be set before the SparkSession is created. A native scan does not read a scheme listed only through a reader option. libhdfs reads the settings of a listed scheme, such as `fs.<scheme>.impl`, from the executor's `core-site.xml`. | |
| `spark.hadoop.fs.comet.s3Compliant.schemes` | Defines filesystem schemes (e.g., blob, minio, r2) that Comet treats as S3-compliant, separated by commas. Such schemes reuse the `fs.s3a.*` credential surface and accept vendor-style `fs.<scheme>.<authority>.*` keys. Empty by default, so no alias scheme is claimed unless opted in. Read from the Hadoop configuration, so it must be set before the SparkSession is created. | |
<!-- prettier-ignore-end -->
<!--END:CONFIG_TABLE-->

## Parquet Reader Configuration Settings

<!--BEGIN:CONFIG_TABLE[parquet]-->
<!-- prettier-ignore-start -->
| Config | Description | Default Value |
|--------|-------------|---------------|
| `spark.comet.parquet.prefetchNextFileMetadata.enabled` | When enabled, a native Parquet scan that reads several files in one task loads the next file's footer and page index in the background while it reads the current file, so opening the next file doesn't wait for a storage round trip. This helps most when tasks read many small files from high-latency storage such as S3. Scans of encrypted Parquet files never load ahead. | true |
| `spark.comet.parquet.rowFilterPushdown.enabled` | When enabled, the native Parquet reader evaluates pushed filters during decode and lazily materializes projected columns for surviving rows (DataFusion's pushdown_filters / late-materialization). Format-level pruning (row-group statistics, page index, bloom filters) runs whenever Spark's spark.sql.parquet.filterPushdown is enabled, except that while this flag is enabled, a pushed filter that compares FLOAT or DOUBLE values does not prune, because the reader must evaluate it with Spark's NaN and signed-zero semantics. Disabling this flag still lets format-level pruning work; the per-row eval falls back to the CometFilter operator above the scan. | false |
<!-- prettier-ignore-end -->
<!--END:CONFIG_TABLE-->

## Query Execution Settings

<!--BEGIN:CONFIG_TABLE[exec]-->
<!-- prettier-ignore-start -->
| Config | Description | Default Value |
|--------|-------------|---------------|
| `spark.comet.caseConversion.enabled` | Java uses locale-specific rules when converting strings to upper or lower case and Rust does not, so we disable upper and lower by default. | false |
| `spark.comet.convert.broadcastBuildSide.enabled` | When enabled, Comet can convert a file or V2 scan that it has no native scan for (for example an ORC source) to Arrow for an eligible broadcast join, when that scan feeds the build side and every scan on the probe side is already a native scan. The build side is usually small (auto-broadcasts are capped by the broadcast threshold), so the row to Arrow copy is usually cheap - though an explicit BROADCAST hint or a selective filter above the scan can make it larger. With dynamic partition pruning the dimension is also read a second time for the pruning subquery. Set this to false to keep such build sides on Spark. This setting does not enable conversion of Spark's Parquet, JSON, CSV or Text scans. | true |
| `spark.comet.convert.csv.enabled` | Allows Comet to convert the output of eligible Spark V1 and V2 CSV scans to Arrow. | false |
| `spark.comet.convert.inMemoryCache.enabled` | Allows Comet to convert the output of eligible Spark cache scans to Arrow, including scans of tables cached in Spark's default format (see `spark.comet.exec.inMemoryCache.enabled`). | false |
| `spark.comet.convert.json.enabled` | Allows Comet to convert the output of eligible Spark V1 and V2 JSON scans to Arrow. | false |
| `spark.comet.convert.oneRowRelation.enabled` | When enabled, the single row that a query without a FROM clause, such as `SELECT 1`, reads will be converted to Arrow format. The row has no columns, so converting it costs almost nothing, and it lets the operators above it run in Comet. | true |
| `spark.comet.convert.parquet.enabled` | Allows Comet to convert the output of eligible Spark V1 and V2 Parquet scans to Arrow. | false |
| `spark.comet.convert.range.enabled` | Allows Comet to convert eligible Spark `range` output to Arrow when Comet does not generate the range in Rust (see `spark.comet.exec.range.enabled`). | false |
| `spark.comet.convert.rdd.enabled` | When enabled, data from a DataFrame created from an RDD of rows, for example with `spark.createDataFrame(rdd, schema)`, will be converted to Arrow format. | false |
| `spark.comet.convert.rowDataSource.enabled` | When enabled, data from Data Source V1 relations that are not file-based, such as JDBC tables, will be converted to Arrow format. Spark scans these relations with `RowDataSourceScanExec`. | false |
| `spark.comet.convert.shuffleInput.enabled` | When enabled, a shuffle that would use Comet's JVM columnar shuffle because its input comes from a Spark operator converts that input to Arrow format and uses Comet native shuffle instead. This applies only where native shuffle supports the partitioning and Comet can convert all of the input's columns, which rules out calendar intervals. A shuffle that hashes a string or a value computed from a string stays on the JVM columnar shuffle, so that it partitions rows as Spark does. | false |
| `spark.comet.convert.text.enabled` | Allows Comet to convert the output of eligible Spark V1 and V2 Text scans to Arrow. Arrow strings must be valid UTF-8, so Comet replaces bytes that are not valid UTF-8, for example in a Latin-1 file, with U+FFFD, and results that depend on the original bytes can differ from Spark. Enable this only for Text sources that are UTF-8. See the compatibility guide. | false |
| `spark.comet.convert.typedDataset.enabled` | Allows Comet to convert the eligible output of typed Dataset operations, such as `map`, `flatMap`, `mapPartitions` and `groupByKey(...).mapGroups`, to Arrow so that the operators above them can run in Comet. The user function still runs in Spark. This pays off when the operators above do enough work, such as an aggregation over many groups, and can be slower when they are cheap, such as an aggregation over a few groups after a selective filter. | false |
| `spark.comet.debug.enabled` | Whether to enable debug mode for Comet. When enabled, Comet will do additional checks for debugging purpose. For example, validating arrays on the Rust side before exporting them to the JVM. Note that these checks may be expensive in performance and should only be enabled for debugging purpose. | false |
| `spark.comet.enabled` | Whether to enable Comet extension for Spark. It can be overridden by the environment variable `ENABLE_COMET`. | true |
| `spark.comet.exec.aggregate.dynamicFilter.enabled` | Experimental opt-in: use a partial MIN or MAX's improving bound to prune row groups in native Parquet scans. Supports one unfiltered, non-distinct aggregate over a direct signed integer column, without grouping. Bounds remain local to each task. Expressions, filters, limits, Spark exchanges and JVM/Arrow boundaries stop reader attachment. Unsupported plans and encrypted scans retain ordinary aggregation. Inspects footers before execution and skips pruning when any file has more than 64 row groups or when retained footer metadata exceeds 8 MiB. | false |
| `spark.comet.exec.aggregate.skipPartial.enabled` | Experimental opt-in: let a Comet partial aggregate stop aggregating once its input looks mostly distinct, and send the rest of the task's rows to the shuffle unaggregated. Only applies to partial aggregates that feed Comet native shuffle and whose aggregate functions, if any, are all single-argument COUNT. The check starts after the first 100,000 input rows of a task, and once aggregation stops it does not resume, so a task whose keys repeat after a mostly distinct start can shuffle many times more rows than it would with this disabled. For more information, refer to the [Comet Tuning Guide](https://datafusion.apache.org/comet/user-guide/latest/tuning.html). | false |
| `spark.comet.exec.broadcastExchange.producerCoalesce.enabled` | Experimental batching for direct local native shuffle reads feeding a broadcast exchange. Combines small INT, BIGINT, BOOLEAN, STRING and BINARY batches before Arrow export and serialization. Large batches pass through without copying. Measure the setting on your workload before enabling it, particularly for wide rows. For more information, refer to the [Comet Tuning Guide](https://datafusion.apache.org/comet/user-guide/latest/tuning.html). | false |
| `spark.comet.exec.broadcastExchange.shareDecoded.enabled` | Whether the tasks of an executor that read a Comet broadcast at the same time share one decoded copy of it. The first of them decodes the broadcast, and the others wait for it instead of decoding it themselves. When the last of them completes, the executor keeps the copy for later tasks until Spark removes the broadcast from it, within spark.comet.exec.broadcastExchange.shareDecoded.maxIdleSize. When disabled, every task decodes the whole broadcast for itself. For more information, refer to the [Comet Tuning Guide](https://datafusion.apache.org/comet/user-guide/latest/tuning.html). | true |
| `spark.comet.exec.broadcastExchange.shareDecoded.maxIdleSize` | The most bytes of shared decoded copies of Comet broadcasts that an executor keeps for later tasks once no task holds them, over all broadcasts, when spark.comet.exec.broadcastExchange.shareDecoded.enabled is true. A kept copy is freed when Spark removes its broadcast from the executor, as when the broadcast is unpersisted or destroyed, or when the driver cleans up a broadcast that nothing references any more. A copy larger than this is freed as soon as no task holds it, and keeping a copy frees the copies kept longest until the rest fit. The kept copies are JVM-side Arrow memory that neither Spark nor Comet's memory pools account for. Set to 0 to free every copy as soon as no task holds it. For more information, refer to the [Comet Tuning Guide](https://datafusion.apache.org/comet/user-guide/latest/tuning.html). | 33554432b |
| `spark.comet.exec.columnarToRow.direct.enabled` | Experimental: Whether to use the direct columnar to row converter in Comet's columnar to row operator's non-codegen paths (including broadcast relation builds). The direct converter writes values straight from Arrow buffers into UnsafeRow format without per-value object allocation, which is significantly faster for decimal-heavy schemas. Schemas with unsupported data types fall back to the default conversion. | false |
| `spark.comet.exec.columnarToRow.direct.minBatchSize` | Experimental: Batches with fewer rows than this use the default conversion even when spark.comet.exec.columnarToRow.direct.enabled is true, since the direct converter's per-batch setup does not amortize on very small batches. Only applies when the direct columnar to row converter is enabled. | 128 |
| `spark.comet.exec.columnarToRow.native.enabled` | Deprecated: this config will be removed in a future major release. It has no effect: Comet always converts Arrow batches to Spark rows on the JVM. | false |
| `spark.comet.exec.enabled` | Whether to enable most Comet operators for Spark. Comet shuffle has its own settings. | true |
| `spark.comet.exec.forceShuffledHashJoin` | Experimental feature to force Spark to replace SortMergeJoin with ShuffledHashJoin for improved performance. This feature is not stable yet. For more information, refer to the [Comet Tuning Guide](https://datafusion.apache.org/comet/user-guide/latest/tuning.html). | false |
| `spark.comet.exec.forceShuffledHashJoin.maxBuildSize` | The build side size below which `spark.comet.exec.forceShuffledHashJoin` converts a SortMergeJoin to ShuffledHashJoin. The size is Spark's planning estimate of the build child, or under AQE the materialized shuffle size of the build side. A build side at or over this size, or one with no statistics, keeps the SortMergeJoin. When unset, Spark's own rule applies: `spark.sql.autoBroadcastJoinThreshold` times the initial shuffle partition count (`spark.sql.adaptive.coalescePartitions.initialPartitionNum` when AQE and partition coalescing are both on and it is set, else `spark.sql.shuffle.partitions`). When broadcasts are disabled with a non-positive threshold, Spark's default threshold of 10 MB is used instead. A non-positive value removes the limit. For more information, refer to the [Comet Tuning Guide](https://datafusion.apache.org/comet/user-guide/latest/tuning.html). | |
| `spark.comet.exec.inMemoryCache.compression.codec` | The Arrow IPC compression codec used when Comet's cache serializer writes cached data: zstd, lz4 or none. Unlike spark.io.compression.codec, this compresses each Arrow buffer separately rather than the batch as a whole, which is what lets a projected scan decompress only the columns it selected. zstd is the default for footprint rather than speed: it stores cached data in a fraction of the memory, but makes materializing slower, and a read slower in proportion to how many columns it selects. lz4 decompresses several times faster than zstd, which makes wide reads much faster, at around three times zstd's footprint. It uses lz4-java, the JNI-accelerated library behind spark.io.compression.codec, rather than Arrow's own pure-Java lz4. Set to none when a relation fits in memory uncompressed and is read at close to full width. Only affects newly cached data; the codec a batch was written with is recorded in the batch itself and is what the read path uses. | zstd |
| `spark.comet.exec.inMemoryCache.compression.zstd.level` | The compression level to use when Comet's cache serializer compresses cached data with zstd. Ignored for other codecs. | 1 |
| `spark.comet.exec.inMemoryCache.enabled` | Whether to enable Comet scans and fused Spark reads of in-memory cached tables. Requires spark.comet.enabled=true. On Spark 4.0 and later, it also decides how an adaptive cached plan is built: when the final stage ends in a Spark row operator, Comet writes the rows straight into Arrow batches for the cache instead of having Spark fill its own column vectors first. At startup, this setting also decides whether CometDriverPlugin installs Comet's cache serializer, which stores cached data in Arrow format. The plugin installs it only if spark.comet.enabled and spark.comet.exec.enabled are also enabled at startup, and only with one of Comet's shuffle managers while Comet shuffle is enabled. Because spark.sql.cache.serializer is a static config, the cached format is fixed for the application, and disabling this or spark.comet.enabled at runtime sends cached scans back to Spark's execution path without the fused reader. Relations whose schema Comet's Arrow writer does not support are always cached in Spark's default format. Each cached batch is stored as one Arrow IPC record batch with per-buffer compression, and a scan copies out only the buffers of the columns it projected, so the unselected ones are never decompressed. Eligible Spark whole-stage codegen consumers read cached vectors directly when vectorized cache reading is enabled; other Spark row consumers use a reusable row buffer. Decoding costs can still make wide numeric reads slower than Spark's default cache. With spark.kryo.registrationRequired=true, the plugin installs it only if Kryo has registered Comet's cached batch, as spark.kryo.registrator=org.apache.comet.CometKryoRegistrator does when set before creating the SparkContext, because Kryo would otherwise reject a cached block as soon as it is serialized, including the disk half of the default MEMORY_AND_DISK storage level. | false |
| `spark.comet.exec.join.dynamicFilter.allowDeterministicFilterPushdown` | Allow Comet's join runtime filters to reach Parquet readers through deterministic residual predicates. Requires spark.comet.exec.join.dynamicFilter.enabled. This can skip expression errors on rows eliminated before the residual runs, including division-by-zero and ANSI cast errors. Errors on retained rows and Parquet schema conversion checks are preserved. Nondeterministic predicates, all standalone projections (including column-only projections), and limits remain reader propagation boundaries. When false, only direct-column IS NOT NULL checks combined with AND can be crossed. | false |
| `spark.comet.exec.join.dynamicFilter.enabled` | Experimental opt-in: use a completed Comet hash join build's key domain to prune eligible row groups in native Parquet scans and filter probe batches before the hash probe. Supports inner joins with one direct signed integer key and one DataFusion partition per input, including both Spark build sides. The probe filter remains active when reader pruning is unavailable. Unsupported joins retain their existing execution path. Filters do not cross Spark exchanges or JVM/Arrow boundaries. | false |
| `spark.comet.exec.makeDate.operatorFallback.enabled` | Keep affected make_date operators in Spark when Comet, which evaluates whole batches, can evaluate rows that Spark skips. When false, allow Comet operators even if make_date can raise an error on a row Spark would not evaluate. This does not disable expression-level evaluation safeguards or change make_date's invalid-date handling. | true |
| `spark.comet.exec.nativeArrowPythonUDF.enabled` | Experimental: execute Spark 4.1+ scalar @arrow_udf functions inside a Rust-implemented Comet plan via PyO3. Requires a native library built with the python-udf Cargo feature and a compatible Python/PyArrow installation on every executor. | false |
| `spark.comet.exec.nativeLambda.enabled` | Whether to evaluate an eligible lambda of a higher-order function in Rust, where it runs vectorized over all the elements of a batch instead of once per element in the JVM. Applies to `filter` and `exists`. The Expression Tuning guide lists the restrictions. Lambdas that cannot run in Rust use the JVM codegen dispatcher (see `spark.comet.exec.scalaUDF.codegen.enabled`), or fall back to Spark when it is disabled or rejects the expression. | true |
| `spark.comet.exec.pyarrowUDF.enabled` | Experimental: whether to enable optimized execution of PyArrow UDFs (mapInArrow/mapInPandas). When enabled, Comet passes Arrow columnar data directly to Python UDFs without the intermediate Arrow-to-Row-to-Arrow conversion that Spark normally performs. Disabled by default while the feature stabilizes. | false |
| `spark.comet.exec.scalaUDF.codegen.enabled` | Whether to route Spark `ScalaUDF` expressions through Comet's Arrow-direct codegen dispatcher. When enabled, a supported ScalaUDF is compiled into a per-batch kernel that reads and writes Arrow vectors directly from inside a Rust-implemented plan. When disabled, plans containing a ScalaUDF fall back to Spark for the enclosing operator. The same dispatcher backs the regex family (`rlike`, `regexp_replace`, `split`, `regexp_extract`, `regexp_extract_all`, `regexp_instr`) so those route through it by default as well. | true |
| `spark.comet.exec.sortMergeJoin.rightKeyReduction.enabled` | Reduce repeated integer keys before the right sort of an unfiltered left-semi join over a Comet shuffle. Supports a single column or coalesce expression. For more information, refer to the [Comet Tuning Guide](https://datafusion.apache.org/comet/user-guide/latest/tuning.html). | false |
| `spark.comet.exec.strictFloatingPoint` | When enabled, fall back to Spark for floating-point operations that may differ from Spark, such as comparing -0.0 and 0.0. `ORDER BY`, window ordering and range partitioning keys are unaffected, including floating-point values nested in arrays and structs, because Comet normalizes those comparison keys to match Spark. `sort_array` is unaffected too, because it follows Spark's ordering. For more information, refer to the [Comet Compatibility Guide](https://datafusion.apache.org/comet/user-guide/latest/compatibility/index.html). | false |
| `spark.comet.exec.topK.dynamicFilter.enabled` | Experimental opt-in: use a local TopK heap's improving threshold to prune eligible native Parquet scan input. Requires spark.comet.exec.topK.fusion.enabled. Supports one direct signed integer sort key. Thresholds are local to each Rust-implemented plan and do not cross Spark exchanges or JVM/Arrow boundaries. Unsupported readers retain ordinary TopK execution. | false |
| `spark.comet.exec.topK.fusion.enabled` | Experimental opt-in: run an eligible local TopK in the same Rust-implemented plan as its Parquet scan. Supports one direct signed integer sort key. This changes the local execution pipeline and can reduce scan/TopK overlap, so it may be slower for some workloads. | false |
| `spark.comet.exec.transitionRevert.enabled` | When enabled, Comet reverts a query stage to Spark row-based execution if the number of columnar-to-row (C2R) transitions in the stage exceeds the configured threshold. This avoids the overhead of repeated format conversions in stages where many operators fall back to row-based execution. | false |
| `spark.comet.exec.transitionRevert.maxTransitions` | The maximum number of columnar-to-row (C2R) transitions allowed in a single query stage before Comet reverts the entire stage to Spark row-based execution. When columnar shuffle is enabled, each such C2R typically implies a corresponding row-to-columnar conversion to feed back into the columnar shuffle, so each counted C2R is a useful proxy for the conversion overhead in the stage. Set to 0 to revert any stage with transitions. Only effective when spark.comet.exec.transitionRevert.enabled is true. | 2 |
| `spark.comet.metrics.enabled` | Whether to enable Comet metrics reporting through Spark's external monitoring system. When enabled, Comet exposes metrics such as Comet operators, Spark operators, queries planned, transitions, and acceleration ratio. These metrics can be visualized through tools like Grafana when a metrics sink (e.g., Prometheus) is configured. Disabled by default because Spark plan traversal adds overhead and metrics require a sink to be useful. This config must be set before the SparkSession is created to take effect. | false |
| `spark.comet.metrics.updateInterval` | The interval in milliseconds to update metrics. If interval is negative, metrics will be updated upon task completion. | 3000 |
| `spark.comet.nativeLoadRequired` | Whether to require Comet native library to load successfully when Comet is enabled. If not, Comet will silently fallback to Spark when it fails to load the native lib. Otherwise, an error will be thrown and the Spark job will be aborted. | false |
| `spark.comet.nativeUdf.allowedPaths` | A comma-separated list of directories that UDF shared libraries may be loaded from. When set, a library is loaded only if its path is absolute and, after symlinks and `..` are resolved, lies under one of these directories, which are themselves resolved the same way. A path outside them fails on the driver at registration and again on the executor. When empty, any path is allowed. This limits which files Comet will load, not what the code in them does, and it cannot protect against a file that is replaced after the check, so the directories should be writable only by trusted users. Like any session config, it can be changed by a user who can set Spark configs. |  |
| `spark.comet.nativeUdf.enabled` | Whether UDF shared libraries may be loaded. A UDF library is a shared library that runs with the full privileges of the JVM process, so an operator who does not want any can turn the feature off. When false, `CometNativeUDF.register` fails on the driver, and a plan that names a UDF library fails on the executor rather than loading it. | true |
| `spark.comet.operator.DataWritingCommandExec.allowIncompatible` | Whether to allow incompatibility for operator: DataWritingCommandExec. False by default. Can be overridden with SPARK_COMET_OPERATOR_DATAWRITINGCOMMANDEXEC_ALLOWINCOMPATIBLE env variable It can be overridden by the environment variable `SPARK_COMET_OPERATOR_DATAWRITINGCOMMANDEXEC_ALLOWINCOMPATIBLE`. | false |
| `spark.comet.operator.WriteFilesExec.allowIncompatible` | Whether to allow incompatibility for operator: WriteFilesExec. False by default. Can be overridden with SPARK_COMET_OPERATOR_WRITEFILESEXEC_ALLOWINCOMPATIBLE env variable It can be overridden by the environment variable `SPARK_COMET_OPERATOR_WRITEFILESEXEC_ALLOWINCOMPATIBLE`. | false |
| `spark.comet.sparkToColumnar.enabled` | Whether to convert the output of the leaf operators named in `spark.comet.sparkToColumnar.supportedOperatorList` to Arrow format. Ranges, in-memory cached tables, RDDs and queries without a FROM clause have `spark.comet.convert` configs of their own. When the list is not set, this converts those four instead, which is deprecated and will be removed in a future major release. | false |
| `spark.comet.sparkToColumnar.supportedOperatorList` | A comma-separated list of leaf operators to convert to Arrow format when `spark.comet.sparkToColumnar.enabled` is true, each named by its Spark class name without the `Exec` suffix. It is for operators that have no `spark.comet.convert` config of their own, such as `BatchScan` for a Data Source V2 connector, or `FileSourceScan` for file formats other than Parquet, JSON, CSV and Text. Naming `Range`, `InMemoryTableScan`, `RDDScan`, `OneRowRelation` or `RowDataSourceScan`, or naming `FileSourceScan` or `BatchScan` to convert a Text scan, is deprecated and will stop working in a future major release. Use their `spark.comet.convert` configs instead. |  |
| `spark.comet.write.iceberg.enabled` | Whether Comet plans Iceberg writes and writes their data files in Rust. When enabled, Comet replaces Spark's combined V2 write operator with a file writer (inside AQE) under a committer (outside AQE), and writes the data files of each eligible write with its native (iceberg-rust) writer. Other writes use Iceberg's own writer, and Iceberg commits every write. Merge-on-read writes keep Spark's operator. When disabled, Spark plans its own V2 write operator. | false |
<!-- prettier-ignore-end -->
<!--END:CONFIG_TABLE-->

## Viewing Explain Plan & Fallback Reasons

These settings can be used to determine which parts of the plan are accelerated by Comet and to see why some parts of the plan could not be supported by Comet.

<!--BEGIN:CONFIG_TABLE[exec_explain]-->
<!-- prettier-ignore-start -->
| Config | Description | Default Value |
|--------|-------------|---------------|
| `spark.comet.explain.codegen.enabled` | When enabled, Comet annotates the surrounding Comet operator with a `[COMET-INFO: JVM codegen dispatcher: <names>]` segment listing every expression it routed through the JVM codegen dispatcher. Disabled by default. | false |
| `spark.comet.explain.fallback.enabled` | When this setting is enabled, Comet will provide logging explaining the reason(s) why a query stage cannot run in Comet. Set this to false to reduce the amount of logging. | false |
| `spark.comet.explain.fallback.log.enabled` | When this setting is enabled, Comet will log warnings for all fallback reasons. It can be overridden by the environment variable `ENABLE_COMET_LOG_FALLBACK_REASONS`. | false |
| `spark.comet.explain.format` | Choose extended explain output. The default format of 'verbose' will provide the full query plan annotated with fallback reasons as well as a summary of how much of the plan was accelerated by Comet. The format 'fallback' provides a list of fallback reasons instead. | verbose |
| `spark.comet.explain.native.enabled` | When this setting is enabled, Comet will provide a tree representation of the Rust plan before execution and again after execution, with metrics. | false |
| `spark.comet.explain.planOnly.enabled` | When enabled, Comet logs the plan it would have executed, with a coverage summary, to the driver log and then lets Spark execute the query unchanged. Planning failures on the Rust side are not detected, so the coverage can be optimistic. Requires `spark.comet.exec.enabled=true`. | false |
| `spark.comet.explain.rules` | When this setting is enabled, Comet will log all plan transformations performed in physical optimizer rules. Default: false | false |
<!-- prettier-ignore-end -->
<!--END:CONFIG_TABLE-->

## Shuffle Configuration Settings

For Celeborn client compatibility and setup, see the [Celeborn guide](celeborn.md).
The [native remote shuffle tuning reference](tuning/celeborn.md) explains how
`spark.comet.shuffle.rss.maxFrameBytes` and `spark.comet.shuffle.rss.maxInFlightBytes`
interact, including encoding workspace and local fallback for oversized rows.

<!--BEGIN:CONFIG_TABLE[shuffle]-->
<!-- prettier-ignore-start -->
| Config | Description | Default Value |
|--------|-------------|---------------|
| `spark.comet.shuffle.compression.codec` | The codec of Comet native shuffle used to compress shuffle data. lz4, zstd, and snappy are supported. Compression can be disabled by setting spark.shuffle.compress=false. | lz4 |
| `spark.comet.shuffle.compression.offsetsAsLengths.enabled` | Whether Comet shuffle stores the offsets of string, binary, array and map columns as lengths before compressing each block. Lengths compress much better than offsets, which makes shuffle files with such columns smaller. Only takes effect when spark.comet.shuffle.compression.codec is zstd, and not for Celeborn shuffle or for JVM shuffle blocks with dictionary-encoded columns, which keep their offsets. | true |
| `spark.comet.shuffle.compression.zstd.level` | The compression level to use when compressing shuffle files with zstd. | 1 |
| `spark.comet.shuffle.convertFromSparkPlan.enabled` | When enabled, Comet will convert a Spark `ShuffleExchangeExec` to a Comet columnar shuffle even when its child is a non-Comet (Spark) plan. Disable to leave such shuffles as Spark's built-in shuffles, restricting Comet shuffle to cases where the child is already a Comet plan. | true |
| `spark.comet.shuffle.directRead.enabled` | Allows eligible Rust-implemented operators to read compressed shuffle blocks directly, bypassing Arrow FFI. Applies to both native shuffle and JVM columnar shuffle. Requires spark.comet.shuffle.enabled to be true. | true |
| `spark.comet.shuffle.enabled` | Whether to enable Comet shuffle. Note that this requires setting `spark.shuffle.manager` to `org.apache.spark.sql.comet.execution.shuffle.CometShuffleManager` or `org.apache.spark.sql.comet.execution.shuffle.CometCelebornShuffleManager`. Celeborn requires explicit `native` mode and compatible application settings. `spark.shuffle.manager` must be set before starting the Spark application and cannot be changed during the application. On Spark 4.0 and later, `org.apache.spark.CometPlugin` sets it to `CometShuffleManager` if it is unset. | true |
| `spark.comet.shuffle.jvm.batchSize` | Batch size when writing out sorted spill files on the Rust side. A value larger than the batch size (i.e., `spark.comet.batchSize`) is capped at the batch size, so that the Comet operators after the shuffle do not receive larger batches than expected. | 8192 |
| `spark.comet.shuffle.jvm.maxWritersPerExecutor` | Maximum number of concurrent hash-based shuffle writers per executor. Comet's hash-based (bypass merge sort) columnar shuffle allocates one writer per partition, so `executor cores * numPartitions` writers can be active concurrently. When that product exceeds this cap, Comet falls back to sort-based shuffle to avoid OOM. | 100 |
| `spark.comet.shuffle.jvm.preferDictionary.ratio` | The ratio of total values to distinct values in a string or binary column to decide whether to prefer dictionary encoding when shuffling the column. If the ratio is higher than this config, dictionary encoding will be used when shuffling the column. This config is effective if it is higher than 1.0. Note that this config is only used when `spark.comet.shuffle.mode` is `jvm`. | 10.0 |
| `spark.comet.shuffle.mode` | Select the Comet shuffle implementation: `jvm` for Columnar Shuffle, `native` for Native Shuffle, and `auto` to pick the best supported option (`native` has priority). With CometCelebornShuffleManager, only explicit `native` mode enables Comet shuffle; `auto` and `jvm` retain Spark/Celeborn shuffle. For more information, refer to the [Comet Tuning Guide](https://datafusion.apache.org/comet/user-guide/latest/tuning.html). | auto |
| `spark.comet.shuffle.native.maxBufferBytes` | Maximum number of bytes that the native shuffle writer will buffer in memory before spilling to disk. The default of 0 disables this limit, in which case spilling is triggered only when the memory pool denies an allocation. Setting a limit caps the writer's memory footprint independently of the size of the memory pool, at the cost of more frequent spilling. | 0b |
| `spark.comet.shuffle.native.partitioning.hash.enabled` | Whether to enable hash partitioning for Comet native shuffle. | true |
| `spark.comet.shuffle.native.partitioning.hash.nested.enabled` | Whether to allow nested types (struct, array, map) as hash partitioning keys in Comet native shuffle. Comet's Rust Murmur3 kernel hashes nested types recursively and shares that kernel, and Spark's seed, with the `hash` expression, so partition assignment matches Spark. A map key additionally requires the `mapsort` normalization that Spark 4.0 and later insert, so maps are rejected on earlier versions. Disabled by default until the performance of the nested hashing paths has been measured: shapes whose leaves are not primitives, such as `array<struct<...>>`, fall back to a per-element code path in the Rust hasher rather than a vectorized one. | false |
| `spark.comet.shuffle.native.partitioning.range.enabled` | Whether to enable range partitioning for Comet native shuffle. | true |
| `spark.comet.shuffle.native.partitioning.roundrobin.enabled` | Whether to enable round robin partitioning for Comet native shuffle. This is disabled by default because Comet's round-robin produces different partition assignments than Spark. Spark sorts rows by their binary UnsafeRow representation before assigning partitions, but Comet uses Arrow format which has a different binary layout. Instead, Comet implements round-robin as hash partitioning on all columns, which achieves the same goals: even distribution, deterministic output (for fault tolerance), and no semantic grouping. Sorted output will be identical to Spark, but unsorted row ordering may differ. | false |
| `spark.comet.shuffle.native.partitioning.roundrobin.maxHashColumns` | The maximum number of columns to hash for round robin partitioning. When set to 0 (the default), all columns are hashed. When set to a positive value, only the first N columns are used for hashing, which can improve performance for wide tables while still providing reasonable distribution. | 0 |
| `spark.comet.shuffle.native.partitioning.roundrobin.positional.enabled` | When true, Comet's native round-robin shuffle places rows by position rather than by hashing their contents, sending each map task's rows to the output partitions in turn, in contiguous groups. This skips a murmur3 pass over every column of every row and replaces the per-row gather on flush with a bulk copy per group, which is what dominates the shuffle write on wide nested schemas, and it spreads duplicate rows evenly where hashing sends them all to one partition. Placement then depends on the order a map task reads its rows in, so it is only used where Comet can establish from the plan that a retried task reads them in the same order: a native scan under nothing but deterministic projections and filters, and not with the Celeborn shuffle manager. Any other plan keeps content-hash placement. Has no effect unless spark.comet.shuffle.native.partitioning.roundrobin.enabled is also true. | false |
| `spark.comet.shuffle.native.partitioning.roundrobin.positional.groupRows` | Rows per contiguous group under positional round robin. Smaller groups balance better and larger ones are cheaper to copy. Within one map task, output partitions differ by at most this many rows, but a reducer receives groups from every map task, so the stage is only evenly balanced when each task emits many more groups than there are output partitions; a group approaching a task's whole input skews the stage and can leave reducers empty. When set to 0 (the default) Comet derives it from the batch size and the partition count when the query is planned, which keeps each task wrapping around the output partitions about once per batch. The derived group is at least 64 rows, so with more than a sixty-fourth of the batch size in output partitions a task needs several batches to wrap once, and map tasks of only a few batches can still leave reducers empty. Only applies when spark.comet.shuffle.native.partitioning.roundrobin.positional.enabled is true. | 0 |
| `spark.comet.shuffle.native.writeBufferSize` | Size of the write buffer in bytes used by the native shuffle writer when writing shuffle data to disk. Larger values may improve write performance by reducing the number of system calls, but will use more memory. The default is 1MB which provides a good balance between performance and memory usage. | 1048576b |
| `spark.comet.shuffle.readBufferSize` | Size in bytes of each read from a shuffle block stream. Comet reads a shuffle block through a reusable buffer of this size per task thread before decoding it. | 65536b |
| `spark.comet.shuffle.revertRedundantColumnar.enabled` | When enabled, Comet reverts a `CometShuffleExchangeExec` with `CometColumnarShuffle` back to Spark's `ShuffleExchangeExec` when both its parent and child are non-Comet aggregate operators. The same applies to a native shuffle whose input `spark.comet.convert.shuffleInput.enabled` converted. This avoids a redundant row -> Arrow -> shuffle -> Arrow -> row conversion when no Comet operator on either side can consume columnar output. Disable to keep the Comet shuffle even in that case, which preserves Comet's off-heap shuffle memory accounting at the cost of the extra conversion. | true |
| `spark.comet.shuffle.rss.maxFrameBytes` | Maximum encoded size of one complete native shuffle frame sent to a remote shuffle service. Frames are never split across remote push requests. | 67108864b |
| `spark.comet.shuffle.rss.maxInFlightBytes` | Maximum shuffle bytes admitted concurrently by Comet native shuffle map attempts sharing an executor-side remote shuffle client. Admission includes Rust-side encoding scratch and overlapping Rust, JNI, and remote shuffle frame copies. A frame must fit its codec and Arrow workspace as well as its encoded bytes; ordinary uncompressed frames need approximately seven times their size plus schema and transport overhead. Compressed frames also reserve workspace for their uncompressed data. Admission is acquired before encoding. Encrypted native shuffle to a remote shuffle service is not supported; use ordinary Spark shuffle when spark.io.encryption.enabled is true. | 536870912b |
| `spark.comet.shuffle.sizeInBytesMultiplier` | Comet reports smaller sizes for shuffle due to using Arrow's columnar memory format and this can result in Spark choosing a different join strategy due to the estimated size of the exchange being smaller. Comet will multiple sizeInBytes by this amount to avoid regressions in join strategy. | 1.0 |
<!-- prettier-ignore-end -->
<!--END:CONFIG_TABLE-->

## Memory & Tuning Configuration Settings

<!--BEGIN:CONFIG_TABLE[tuning]-->
<!-- prettier-ignore-start -->
| Config | Description | Default Value |
|--------|-------------|---------------|
| `spark.comet.batchSize` | The columnar batch size, i.e., the maximum number of rows that a batch can contain. | 8192 |
| `spark.comet.exec.memoryPool` | The type of memory pool to be used by Comet's Rust code when running Spark in off-heap mode. Available pool types are `greedy_unified` and `fair_unified`. For more information, refer to the [Comet Tuning Guide](https://datafusion.apache.org/comet/user-guide/latest/tuning.html). | fair_unified |
| `spark.comet.exec.memoryPool.fraction` | Deprecated: this config will be removed in a future major release. It does not leave room in spark.memory.offHeap.size for native memory that Comet's memory pools do not track, because Spark hands out the whole off-heap pool whatever this is set to. Size spark.executor.memoryOverhead for that memory instead. Only applies to off-heap mode, where the fair_unified pool limits each task to this fraction of the off-heap size, which is tighter than Spark's own limit of an even share of the pool per running task only when it is below one over the number of running tasks, and the greedy_unified pool ignores it. For more information, refer to the [Comet Tuning Guide](https://datafusion.apache.org/comet/user-guide/latest/tuning.html). | 1.0 |
| `spark.comet.exec.spill.compression.codec` | The codec used to compress the files that Rust-implemented sorts, aggregations, and joins spill to disk. lz4 and zstd are supported, and none disables compression. zstd writes smaller files than lz4 but uses more CPU. Comet's shuffle writers use spark.comet.shuffle.compression.codec instead. For more information, refer to the [Comet Tuning Guide](https://datafusion.apache.org/comet/user-guide/latest/tuning.html). | lz4 |
| `spark.comet.maxTempDirectorySize` | The maximum amount of data (in bytes) stored inside the temporary directories used by Rust-implemented operators when spilling. Applied to each Rust-implemented plan separately, and a Spark task can run more than one such plan at a time, so an executor running N concurrent tasks may use more than N times this value on shared local disks. Once the limit is reached, further spills will fail and the query will error out. | 107374182400b |
| `spark.comet.memory.logInterval` | How often each executor logs its native memory usage at INFO level while Comet's Rust-implemented plans are running: the bytes the Rust allocator has handed out, the bytes reserved in Comet's memory pools, and the Arrow memory Comet holds on the JVM side. The difference between the first two is native memory that the pools are not accounting for. The executor logs one line per interval however many tasks are running, and one more after the last plan finishes. It logs a warning when the native memory looks larger than the executor's container allows. When spark.eventLog.enabled is true and the application runs the Comet plugin, the executor also sends its samples to the driver, which writes the one with the most untracked memory and the last of every minute to the event log, as CometExecutorMemoryUsage events. This is an executor setting, read when an executor starts its first Rust-implemented plan, so it must be set when the application is submitted. An invalid value disables the log with a warning. Set to 0 to disable. For more information, refer to the [Comet Tuning Guide](https://datafusion.apache.org/comet/user-guide/latest/tuning.html). | 10000ms |
| `spark.comet.tracing.enabled` | Enable fine-grained tracing of events and memory usage. For more information, refer to the [Comet Tracing Guide](https://datafusion.apache.org/comet/contributor-guide/tracing.html). | false |
<!-- prettier-ignore-end -->
<!--END:CONFIG_TABLE-->

## Development & Testing Settings

These settings exist for Comet's own test suites and for debugging. They are **not covered by the
[versioning policy](../../about/versioning_policy.md#testing-and-internal-configurations-are-exempt)**:
their names, defaults, accepted values, and meanings may change in any release, including a patch
release, and any of them may be removed without a deprecation cycle. Do not set them in
production.

Comet also marks a handful of keys internal and deliberately leaves them off this page entirely.
They are maintainer escape hatches, not settings, and carry no guarantee of any kind. Absence from
this page does not by itself mean that, though: the per-expression
`spark.comet.expression.<Name>.allowIncompatible` opt-ins are documented in the
[compatibility guide](compatibility/index.md) rather than here, and the versioning policy covers
them like any other production setting.

<!--BEGIN:CONFIG_TABLE[testing]-->
<!-- prettier-ignore-start -->
| Config | Description | Default Value |
|--------|-------------|---------------|
| `spark.comet.debug.memory` | When enabled, log all native memory pool interactions. For more information, refer to the Comet Debugging Guide (https://datafusion.apache.org/comet/contributor-guide/debugging.html). | false |
| `spark.comet.exec.onHeap.enabled` | Whether to allow Comet to run in on-heap mode. Required for running Spark SQL tests. Comet performs no memory accounting in on-heap mode, so its allocations are bounded by nothing; this must not be used in production. It can be overridden by the environment variable `ENABLE_COMET_ONHEAP`. | false |
| `spark.comet.exec.respectDataFusionConfigs` | Development and testing configuration option to allow DataFusion configs set in Spark configuration settings starting with `spark.comet.datafusion.` to be passed into DataFusion. | false |
| `spark.comet.scan.csv.v2.enabled` | Whether to use Comet's native V2 CSV reader for improved performance. Default: false (uses standard Spark CSV reader) Experimental: Performance benefits are workload-dependent. | false |
| `spark.comet.scan.enabled` | Whether to enable native scans. Intended for use in Comet's own test suites to selectively disable native scans; not intended for production use. | true |
| `spark.comet.scan.text.v2.enabled` | Whether to use Comet's native V2 text reader (a single 'value: string' column). Requires the V2 text source (remove 'text' from spark.sql.sources.useV1SourceList). Default: false. Experimental: Performance benefits are workload-dependent. | false |
| `spark.comet.testing.strict` | Experimental option to enable strict testing, which will fail tests that could be more comprehensive, such as checking for a specific fallback reason. It can be overridden by the environment variable `ENABLE_COMET_STRICT_TESTING`. | false |
| `spark.comet.write.iceberg.splitOperator.enabled` | Whether to plan Iceberg writes as Comet's file writer and committer even when `spark.comet.write.iceberg.enabled` is false, so that Iceberg's own writer writes every data file inside Comet's plan. It is also what plans merge-on-read writes on Spark 3.5+ that way. Used by tests to compare the two writers under the same plan. | false |
| `spark.comet.write.parquet.enabled` | Whether to enable native Parquet write through Comet. This feature is highly experimental and only partially implemented. It should not be used in production. It can be overridden by the environment variable `ENABLE_COMET_WRITE`. | false |
<!-- prettier-ignore-end -->
<!--END:CONFIG_TABLE-->

## Enabling or Disabling Individual Operators

<!--BEGIN:CONFIG_TABLE[enable_exec]-->
<!-- prettier-ignore-start -->
| Config | Description | Default Value |
|--------|-------------|---------------|
| `spark.comet.exec.aggregate.enabled` | Whether to enable aggregate by default. | true |
| `spark.comet.exec.broadcastExchange.enabled` | Whether to enable broadcastExchange by default. | true |
| `spark.comet.exec.broadcastHashJoin.enabled` | Whether to enable broadcastHashJoin by default. | true |
| `spark.comet.exec.broadcastNestedLoopJoin.enabled` | Whether to enable broadcastNestedLoopJoin by default. | true |
| `spark.comet.exec.cartesianProduct.enabled` | Whether to enable cartesianProduct by default. Opt-in: DataFusion's CrossJoinExec buffers the left input and cannot spill (https://github.com/apache/datafusion/issues/26383). Runs in Comet only without a join condition and when each input reports exactly one partition. | false |
| `spark.comet.exec.coalesce.enabled` | Whether to enable coalesce by default. | true |
| `spark.comet.exec.collectLimit.enabled` | Whether to enable collectLimit by default. | true |
| `spark.comet.exec.collectMetrics.enabled` | Whether to enable collectMetrics by default. | true |
| `spark.comet.exec.emptyRelation.enabled` | Whether to enable emptyRelation by default. | true |
| `spark.comet.exec.existenceJoin.enabled` | Whether to run ExistenceJoin in Comet, produced when EXISTS / NOT EXISTS / IN is combined with another predicate via OR. Sort-merge joins, residual (non-equi) join conditions, computed (non-column) join keys, and NOT IN combined with OR fall back to Spark. | true |
| `spark.comet.exec.expand.enabled` | Whether to enable expand by default. | true |
| `spark.comet.exec.explode.enabled` | Whether to enable explode by default. | true |
| `spark.comet.exec.filter.enabled` | Whether to enable filter by default. | true |
| `spark.comet.exec.globalLimit.enabled` | Whether to enable globalLimit by default. | true |
| `spark.comet.exec.hashJoin.enabled` | Whether to enable hashJoin by default. | true |
| `spark.comet.exec.localLimit.enabled` | Whether to enable localLimit by default. | true |
| `spark.comet.exec.localTableScan.enabled` | Whether to enable localTableScan by default. | false |
| `spark.comet.exec.mergeRows.enabled` | Whether to enable mergeRows by default. On Spark 4.1 and later, stock V2 writers retain Spark MergeRowsExec for MergeSummary; Comet's MergeRows is used only where the enclosing Comet write path preserves that contract.. | false |
| `spark.comet.exec.project.enabled` | Whether to enable project by default. | true |
| `spark.comet.exec.range.enabled` | Whether to enable range by default. When enabled, Comet can generate the rows of eligible `spark.range` and SQL `range()` calls in Rust, so the operators above them can run in Comet. It is off by default because it can be slower than Spark when those operators are only cheap expressions, such as a filter, which Spark compiles together with the range into one loop. | false |
| `spark.comet.exec.sample.enabled` | Whether to enable sample by default. | true |
| `spark.comet.exec.sort.enabled` | Whether to enable sort by default. | true |
| `spark.comet.exec.sortMergeJoin.enabled` | Whether to enable sortMergeJoin by default. | true |
| `spark.comet.exec.sortMergeJoinWithJoinFilter.enabled` | Support for Sort Merge Join with filter. Deprecated: this config will be removed in a future major release. | true |
| `spark.comet.exec.takeOrderedAndProject.enabled` | Whether to enable takeOrderedAndProject by default. | true |
| `spark.comet.exec.union.enabled` | Whether to enable union by default. | true |
| `spark.comet.exec.window.enabled` | Whether to enable window by default. | true |
| `spark.comet.exec.windowGroupLimit.enabled` | Whether to enable windowGroupLimit by default. | true |
<!-- prettier-ignore-end -->
<!--END:CONFIG_TABLE-->

## Enabling or Disabling Individual Scalar Expressions

<!--BEGIN:CONFIG_TABLE[enable_expr]-->
<!-- prettier-ignore-start -->
| Config | Description | Default Value |
|--------|-------------|---------------|
| `spark.comet.expression.Abs.enabled` | Enable Comet acceleration for `Abs` | true |
| `spark.comet.expression.Acos.enabled` | Enable Comet acceleration for `Acos` | true |
| `spark.comet.expression.Acosh.enabled` | Enable Comet acceleration for `Acosh` | true |
| `spark.comet.expression.Add.enabled` | Enable Comet acceleration for `Add` | true |
| `spark.comet.expression.AddMonths.enabled` | Enable Comet acceleration for `AddMonths` | true |
| `spark.comet.expression.Alias.enabled` | Enable Comet acceleration for `Alias` | true |
| `spark.comet.expression.And.enabled` | Enable Comet acceleration for `And` | true |
| `spark.comet.expression.ApplyFunctionExpression.enabled` | Enable Comet acceleration for `ApplyFunctionExpression` | true |
| `spark.comet.expression.ArrayAggregate.enabled` | Enable Comet acceleration for `ArrayAggregate` | true |
| `spark.comet.expression.ArrayAppend.enabled` | Enable Comet acceleration for `ArrayAppend` | true |
| `spark.comet.expression.ArrayContains.enabled` | Enable Comet acceleration for `ArrayContains` | true |
| `spark.comet.expression.ArrayDistinct.enabled` | Enable Comet acceleration for `ArrayDistinct` | true |
| `spark.comet.expression.ArrayExcept.enabled` | Enable Comet acceleration for `ArrayExcept` | true |
| `spark.comet.expression.ArrayExists.enabled` | Enable Comet acceleration for `ArrayExists` | true |
| `spark.comet.expression.ArrayFilter.enabled` | Enable Comet acceleration for `ArrayFilter` | true |
| `spark.comet.expression.ArrayForAll.enabled` | Enable Comet acceleration for `ArrayForAll` | true |
| `spark.comet.expression.ArrayInsert.enabled` | Enable Comet acceleration for `ArrayInsert` | true |
| `spark.comet.expression.ArrayIntersect.enabled` | Enable Comet acceleration for `ArrayIntersect` | true |
| `spark.comet.expression.ArrayJoin.enabled` | Enable Comet acceleration for `ArrayJoin` | true |
| `spark.comet.expression.ArrayMax.enabled` | Enable Comet acceleration for `ArrayMax` | true |
| `spark.comet.expression.ArrayMin.enabled` | Enable Comet acceleration for `ArrayMin` | true |
| `spark.comet.expression.ArrayPosition.enabled` | Enable Comet acceleration for `ArrayPosition` | true |
| `spark.comet.expression.ArrayRemove.enabled` | Enable Comet acceleration for `ArrayRemove` | true |
| `spark.comet.expression.ArrayRepeat.enabled` | Enable Comet acceleration for `ArrayRepeat` | true |
| `spark.comet.expression.ArraySort.enabled` | Enable Comet acceleration for `ArraySort` | true |
| `spark.comet.expression.ArrayTransform.enabled` | Enable Comet acceleration for `ArrayTransform` | true |
| `spark.comet.expression.ArrayUnion.enabled` | Enable Comet acceleration for `ArrayUnion` | true |
| `spark.comet.expression.ArraysOverlap.enabled` | Enable Comet acceleration for `ArraysOverlap` | true |
| `spark.comet.expression.ArraysZip.enabled` | Enable Comet acceleration for `ArraysZip` | true |
| `spark.comet.expression.Ascii.enabled` | Enable Comet acceleration for `Ascii` | true |
| `spark.comet.expression.Asin.enabled` | Enable Comet acceleration for `Asin` | true |
| `spark.comet.expression.Asinh.enabled` | Enable Comet acceleration for `Asinh` | true |
| `spark.comet.expression.AtLeastNNonNulls.enabled` | Enable Comet acceleration for `AtLeastNNonNulls` | true |
| `spark.comet.expression.Atan.enabled` | Enable Comet acceleration for `Atan` | true |
| `spark.comet.expression.Atan2.enabled` | Enable Comet acceleration for `Atan2` | true |
| `spark.comet.expression.Atanh.enabled` | Enable Comet acceleration for `Atanh` | true |
| `spark.comet.expression.AttributeReference.enabled` | Enable Comet acceleration for `AttributeReference` | true |
| `spark.comet.expression.BRound.enabled` | Enable Comet acceleration for `BRound` | true |
| `spark.comet.expression.Bin.enabled` | Enable Comet acceleration for `Bin` | true |
| `spark.comet.expression.BitLength.enabled` | Enable Comet acceleration for `BitLength` | true |
| `spark.comet.expression.BitwiseAnd.enabled` | Enable Comet acceleration for `BitwiseAnd` | true |
| `spark.comet.expression.BitwiseCount.enabled` | Enable Comet acceleration for `BitwiseCount` | true |
| `spark.comet.expression.BitwiseGet.enabled` | Enable Comet acceleration for `BitwiseGet` | true |
| `spark.comet.expression.BitwiseNot.enabled` | Enable Comet acceleration for `BitwiseNot` | true |
| `spark.comet.expression.BitwiseOr.enabled` | Enable Comet acceleration for `BitwiseOr` | true |
| `spark.comet.expression.BitwiseXor.enabled` | Enable Comet acceleration for `BitwiseXor` | true |
| `spark.comet.expression.BloomFilterMightContain.enabled` | Enable Comet acceleration for `BloomFilterMightContain` | true |
| `spark.comet.expression.CaseWhen.enabled` | Enable Comet acceleration for `CaseWhen` | true |
| `spark.comet.expression.Cast.enabled` | Enable Comet acceleration for `Cast` | true |
| `spark.comet.expression.Cbrt.enabled` | Enable Comet acceleration for `Cbrt` | true |
| `spark.comet.expression.Ceil.enabled` | Enable Comet acceleration for `Ceil` | true |
| `spark.comet.expression.CheckOverflow.enabled` | Enable Comet acceleration for `CheckOverflow` | true |
| `spark.comet.expression.Chr.enabled` | Enable Comet acceleration for `Chr` | true |
| `spark.comet.expression.Coalesce.enabled` | Enable Comet acceleration for `Coalesce` | true |
| `spark.comet.expression.Concat.enabled` | Enable Comet acceleration for `Concat` | true |
| `spark.comet.expression.ConcatWs.enabled` | Enable Comet acceleration for `ConcatWs` | true |
| `spark.comet.expression.Contains.enabled` | Enable Comet acceleration for `Contains` | true |
| `spark.comet.expression.Conv.enabled` | Enable Comet acceleration for `Conv` | true |
| `spark.comet.expression.ConvertTimezone.enabled` | Enable Comet acceleration for `ConvertTimezone` | true |
| `spark.comet.expression.Cos.enabled` | Enable Comet acceleration for `Cos` | true |
| `spark.comet.expression.Cosh.enabled` | Enable Comet acceleration for `Cosh` | true |
| `spark.comet.expression.Cot.enabled` | Enable Comet acceleration for `Cot` | true |
| `spark.comet.expression.Crc32.enabled` | Enable Comet acceleration for `Crc32` | true |
| `spark.comet.expression.CreateArray.enabled` | Enable Comet acceleration for `CreateArray` | true |
| `spark.comet.expression.CreateMap.enabled` | Enable Comet acceleration for `CreateMap` | true |
| `spark.comet.expression.CreateNamedStruct.enabled` | Enable Comet acceleration for `CreateNamedStruct` | true |
| `spark.comet.expression.Csc.enabled` | Enable Comet acceleration for `Csc` | true |
| `spark.comet.expression.CsvToStructs.enabled` | Enable Comet acceleration for `CsvToStructs` | true |
| `spark.comet.expression.DateAdd.enabled` | Enable Comet acceleration for `DateAdd` | true |
| `spark.comet.expression.DateDiff.enabled` | Enable Comet acceleration for `DateDiff` | true |
| `spark.comet.expression.DateFormatClass.enabled` | Enable Comet acceleration for `DateFormatClass` | true |
| `spark.comet.expression.DateFromUnixDate.enabled` | Enable Comet acceleration for `DateFromUnixDate` | true |
| `spark.comet.expression.DateSub.enabled` | Enable Comet acceleration for `DateSub` | true |
| `spark.comet.expression.DayOfMonth.enabled` | Enable Comet acceleration for `DayOfMonth` | true |
| `spark.comet.expression.DayOfWeek.enabled` | Enable Comet acceleration for `DayOfWeek` | true |
| `spark.comet.expression.DayOfYear.enabled` | Enable Comet acceleration for `DayOfYear` | true |
| `spark.comet.expression.Days.enabled` | Enable Comet acceleration for `Days` | true |
| `spark.comet.expression.Divide.enabled` | Enable Comet acceleration for `Divide` | true |
| `spark.comet.expression.DivideDTInterval.enabled` | Enable Comet acceleration for `DivideDTInterval` | true |
| `spark.comet.expression.ElementAt.enabled` | Enable Comet acceleration for `ElementAt` | true |
| `spark.comet.expression.Elt.enabled` | Enable Comet acceleration for `Elt` | true |
| `spark.comet.expression.Empty2Null.enabled` | Enable Comet acceleration for `Empty2Null` | true |
| `spark.comet.expression.EndsWith.enabled` | Enable Comet acceleration for `EndsWith` | true |
| `spark.comet.expression.EqualNullSafe.enabled` | Enable Comet acceleration for `EqualNullSafe` | true |
| `spark.comet.expression.EqualTo.enabled` | Enable Comet acceleration for `EqualTo` | true |
| `spark.comet.expression.Exp.enabled` | Enable Comet acceleration for `Exp` | true |
| `spark.comet.expression.Expm1.enabled` | Enable Comet acceleration for `Expm1` | true |
| `spark.comet.expression.Factorial.enabled` | Enable Comet acceleration for `Factorial` | true |
| `spark.comet.expression.FindInSet.enabled` | Enable Comet acceleration for `FindInSet` | true |
| `spark.comet.expression.Flatten.enabled` | Enable Comet acceleration for `Flatten` | true |
| `spark.comet.expression.Floor.enabled` | Enable Comet acceleration for `Floor` | true |
| `spark.comet.expression.FormatNumber.enabled` | Enable Comet acceleration for `FormatNumber` | true |
| `spark.comet.expression.FormatString.enabled` | Enable Comet acceleration for `FormatString` | true |
| `spark.comet.expression.FromUTCTimestamp.enabled` | Enable Comet acceleration for `FromUTCTimestamp` | true |
| `spark.comet.expression.FromUnixTime.enabled` | Enable Comet acceleration for `FromUnixTime` | true |
| `spark.comet.expression.GetArrayItem.enabled` | Enable Comet acceleration for `GetArrayItem` | true |
| `spark.comet.expression.GetArrayStructFields.enabled` | Enable Comet acceleration for `GetArrayStructFields` | true |
| `spark.comet.expression.GetJsonObject.enabled` | Enable Comet acceleration for `GetJsonObject` | true |
| `spark.comet.expression.GetMapValue.enabled` | Enable Comet acceleration for `GetMapValue` | true |
| `spark.comet.expression.GetStructField.enabled` | Enable Comet acceleration for `GetStructField` | true |
| `spark.comet.expression.GetTimestamp.enabled` | Enable Comet acceleration for `GetTimestamp` | true |
| `spark.comet.expression.GreaterThan.enabled` | Enable Comet acceleration for `GreaterThan` | true |
| `spark.comet.expression.GreaterThanOrEqual.enabled` | Enable Comet acceleration for `GreaterThanOrEqual` | true |
| `spark.comet.expression.Greatest.enabled` | Enable Comet acceleration for `Greatest` | true |
| `spark.comet.expression.Hex.enabled` | Enable Comet acceleration for `Hex` | true |
| `spark.comet.expression.HllSketchEstimate.enabled` | Enable Comet acceleration for `HllSketchEstimate` | true |
| `spark.comet.expression.HllUnion.enabled` | Enable Comet acceleration for `HllUnion` | true |
| `spark.comet.expression.Hour.enabled` | Enable Comet acceleration for `Hour` | true |
| `spark.comet.expression.Hours.enabled` | Enable Comet acceleration for `Hours` | true |
| `spark.comet.expression.Hypot.enabled` | Enable Comet acceleration for `Hypot` | true |
| `spark.comet.expression.If.enabled` | Enable Comet acceleration for `If` | true |
| `spark.comet.expression.In.enabled` | Enable Comet acceleration for `In` | true |
| `spark.comet.expression.InSet.enabled` | Enable Comet acceleration for `InSet` | true |
| `spark.comet.expression.InitCap.enabled` | Enable Comet acceleration for `InitCap` | true |
| `spark.comet.expression.IntegralDivide.enabled` | Enable Comet acceleration for `IntegralDivide` | true |
| `spark.comet.expression.Invoke.enabled` | Enable Comet acceleration for `Invoke` | true |
| `spark.comet.expression.IsNaN.enabled` | Enable Comet acceleration for `IsNaN` | true |
| `spark.comet.expression.IsNotNull.enabled` | Enable Comet acceleration for `IsNotNull` | true |
| `spark.comet.expression.IsNull.enabled` | Enable Comet acceleration for `IsNull` | true |
| `spark.comet.expression.JsonObjectKeys.enabled` | Enable Comet acceleration for `JsonObjectKeys` | true |
| `spark.comet.expression.JsonToStructs.enabled` | Enable Comet acceleration for `JsonToStructs` | true |
| `spark.comet.expression.KnownFloatingPointNormalized.enabled` | Enable Comet acceleration for `KnownFloatingPointNormalized` | true |
| `spark.comet.expression.KnownNotNull.enabled` | Enable Comet acceleration for `KnownNotNull` | true |
| `spark.comet.expression.KnownNullable.enabled` | Enable Comet acceleration for `KnownNullable` | true |
| `spark.comet.expression.LastDay.enabled` | Enable Comet acceleration for `LastDay` | true |
| `spark.comet.expression.Least.enabled` | Enable Comet acceleration for `Least` | true |
| `spark.comet.expression.Left.enabled` | Enable Comet acceleration for `Left` | true |
| `spark.comet.expression.Length.enabled` | Enable Comet acceleration for `Length` | true |
| `spark.comet.expression.LengthOfJsonArray.enabled` | Enable Comet acceleration for `LengthOfJsonArray` | true |
| `spark.comet.expression.LessThan.enabled` | Enable Comet acceleration for `LessThan` | true |
| `spark.comet.expression.LessThanOrEqual.enabled` | Enable Comet acceleration for `LessThanOrEqual` | true |
| `spark.comet.expression.Levenshtein.enabled` | Enable Comet acceleration for `Levenshtein` | true |
| `spark.comet.expression.Like.enabled` | Enable Comet acceleration for `Like` | true |
| `spark.comet.expression.Literal.enabled` | Enable Comet acceleration for `Literal` | true |
| `spark.comet.expression.Log.enabled` | Enable Comet acceleration for `Log` | true |
| `spark.comet.expression.Log10.enabled` | Enable Comet acceleration for `Log10` | true |
| `spark.comet.expression.Log1p.enabled` | Enable Comet acceleration for `Log1p` | true |
| `spark.comet.expression.Log2.enabled` | Enable Comet acceleration for `Log2` | true |
| `spark.comet.expression.Logarithm.enabled` | Enable Comet acceleration for `Logarithm` | true |
| `spark.comet.expression.Lower.enabled` | Enable Comet acceleration for `Lower` | true |
| `spark.comet.expression.MakeDTInterval.enabled` | Enable Comet acceleration for `MakeDTInterval` | true |
| `spark.comet.expression.MakeDate.enabled` | Enable Comet acceleration for `MakeDate` | true |
| `spark.comet.expression.MakeDecimal.enabled` | Enable Comet acceleration for `MakeDecimal` | true |
| `spark.comet.expression.MakeInterval.enabled` | Enable Comet acceleration for `MakeInterval` | true |
| `spark.comet.expression.MakeTimestamp.enabled` | Enable Comet acceleration for `MakeTimestamp` | true |
| `spark.comet.expression.MakeYMInterval.enabled` | Enable Comet acceleration for `MakeYMInterval` | true |
| `spark.comet.expression.MapConcat.enabled` | Enable Comet acceleration for `MapConcat` | true |
| `spark.comet.expression.MapEntries.enabled` | Enable Comet acceleration for `MapEntries` | true |
| `spark.comet.expression.MapFilter.enabled` | Enable Comet acceleration for `MapFilter` | true |
| `spark.comet.expression.MapFromArrays.enabled` | Enable Comet acceleration for `MapFromArrays` | true |
| `spark.comet.expression.MapFromEntries.enabled` | Enable Comet acceleration for `MapFromEntries` | true |
| `spark.comet.expression.MapKeys.enabled` | Enable Comet acceleration for `MapKeys` | true |
| `spark.comet.expression.MapSort.enabled` | Enable Comet acceleration for `MapSort` | true |
| `spark.comet.expression.MapValues.enabled` | Enable Comet acceleration for `MapValues` | true |
| `spark.comet.expression.MapZipWith.enabled` | Enable Comet acceleration for `MapZipWith` | true |
| `spark.comet.expression.Mask.enabled` | Enable Comet acceleration for `Mask` | true |
| `spark.comet.expression.Md5.enabled` | Enable Comet acceleration for `Md5` | true |
| `spark.comet.expression.MicrosToTimestamp.enabled` | Enable Comet acceleration for `MicrosToTimestamp` | true |
| `spark.comet.expression.MillisToTimestamp.enabled` | Enable Comet acceleration for `MillisToTimestamp` | true |
| `spark.comet.expression.Minute.enabled` | Enable Comet acceleration for `Minute` | true |
| `spark.comet.expression.MonotonicallyIncreasingID.enabled` | Enable Comet acceleration for `MonotonicallyIncreasingID` | true |
| `spark.comet.expression.Month.enabled` | Enable Comet acceleration for `Month` | true |
| `spark.comet.expression.MonthsBetween.enabled` | Enable Comet acceleration for `MonthsBetween` | true |
| `spark.comet.expression.Multiply.enabled` | Enable Comet acceleration for `Multiply` | true |
| `spark.comet.expression.MultiplyDTInterval.enabled` | Enable Comet acceleration for `MultiplyDTInterval` | true |
| `spark.comet.expression.MultiplyYMInterval.enabled` | Enable Comet acceleration for `MultiplyYMInterval` | true |
| `spark.comet.expression.Murmur3Hash.enabled` | Enable Comet acceleration for `Murmur3Hash` | true |
| `spark.comet.expression.NaNvl.enabled` | Enable Comet acceleration for `NaNvl` | true |
| `spark.comet.expression.NamedLambdaVariable.enabled` | Enable Comet acceleration for `NamedLambdaVariable` | true |
| `spark.comet.expression.NativeUdfCall.enabled` | Enable Comet acceleration for `NativeUdfCall` | true |
| `spark.comet.expression.NextDay.enabled` | Enable Comet acceleration for `NextDay` | true |
| `spark.comet.expression.Not.enabled` | Enable Comet acceleration for `Not` | true |
| `spark.comet.expression.OctetLength.enabled` | Enable Comet acceleration for `OctetLength` | true |
| `spark.comet.expression.Or.enabled` | Enable Comet acceleration for `Or` | true |
| `spark.comet.expression.Overlay.enabled` | Enable Comet acceleration for `Overlay` | true |
| `spark.comet.expression.ParseUrl.enabled` | Enable Comet acceleration for `ParseUrl` | true |
| `spark.comet.expression.Pi.enabled` | Enable Comet acceleration for `Pi` | true |
| `spark.comet.expression.Pmod.enabled` | Enable Comet acceleration for `Pmod` | true |
| `spark.comet.expression.Pow.enabled` | Enable Comet acceleration for `Pow` | true |
| `spark.comet.expression.PreciseTimestampConversion.enabled` | Enable Comet acceleration for `PreciseTimestampConversion` | true |
| `spark.comet.expression.Quarter.enabled` | Enable Comet acceleration for `Quarter` | true |
| `spark.comet.expression.RLike.enabled` | Enable Comet acceleration for `RLike` | true |
| `spark.comet.expression.Rand.enabled` | Enable Comet acceleration for `Rand` | true |
| `spark.comet.expression.RandStr.enabled` | Enable Comet acceleration for `RandStr` | true |
| `spark.comet.expression.Randn.enabled` | Enable Comet acceleration for `Randn` | true |
| `spark.comet.expression.RegExpExtract.enabled` | Enable Comet acceleration for `RegExpExtract` | true |
| `spark.comet.expression.RegExpExtractAll.enabled` | Enable Comet acceleration for `RegExpExtractAll` | true |
| `spark.comet.expression.RegExpInStr.enabled` | Enable Comet acceleration for `RegExpInStr` | true |
| `spark.comet.expression.RegExpReplace.enabled` | Enable Comet acceleration for `RegExpReplace` | true |
| `spark.comet.expression.Remainder.enabled` | Enable Comet acceleration for `Remainder` | true |
| `spark.comet.expression.Reverse.enabled` | Enable Comet acceleration for `Reverse` | true |
| `spark.comet.expression.Right.enabled` | Enable Comet acceleration for `Right` | true |
| `spark.comet.expression.Rint.enabled` | Enable Comet acceleration for `Rint` | true |
| `spark.comet.expression.Round.enabled` | Enable Comet acceleration for `Round` | true |
| `spark.comet.expression.ScalaUDF.enabled` | Enable Comet acceleration for `ScalaUDF` | true |
| `spark.comet.expression.ScalarSubquery.enabled` | Enable Comet acceleration for `ScalarSubquery` | true |
| `spark.comet.expression.SchemaOfCsv.enabled` | Enable Comet acceleration for `SchemaOfCsv` | true |
| `spark.comet.expression.SchemaOfJson.enabled` | Enable Comet acceleration for `SchemaOfJson` | true |
| `spark.comet.expression.Sec.enabled` | Enable Comet acceleration for `Sec` | true |
| `spark.comet.expression.Second.enabled` | Enable Comet acceleration for `Second` | true |
| `spark.comet.expression.SecondsToTimestamp.enabled` | Enable Comet acceleration for `SecondsToTimestamp` | true |
| `spark.comet.expression.Sequence.enabled` | Enable Comet acceleration for `Sequence` | true |
| `spark.comet.expression.Sha1.enabled` | Enable Comet acceleration for `Sha1` | true |
| `spark.comet.expression.Sha2.enabled` | Enable Comet acceleration for `Sha2` | true |
| `spark.comet.expression.ShiftLeft.enabled` | Enable Comet acceleration for `ShiftLeft` | true |
| `spark.comet.expression.ShiftRight.enabled` | Enable Comet acceleration for `ShiftRight` | true |
| `spark.comet.expression.ShiftRightUnsigned.enabled` | Enable Comet acceleration for `ShiftRightUnsigned` | true |
| `spark.comet.expression.Shuffle.enabled` | Enable Comet acceleration for `Shuffle` | true |
| `spark.comet.expression.Signum.enabled` | Enable Comet acceleration for `Signum` | true |
| `spark.comet.expression.Sin.enabled` | Enable Comet acceleration for `Sin` | true |
| `spark.comet.expression.Sinh.enabled` | Enable Comet acceleration for `Sinh` | true |
| `spark.comet.expression.Size.enabled` | Enable Comet acceleration for `Size` | true |
| `spark.comet.expression.Slice.enabled` | Enable Comet acceleration for `Slice` | true |
| `spark.comet.expression.SortArray.enabled` | Enable Comet acceleration for `SortArray` | true |
| `spark.comet.expression.SortOrder.enabled` | Enable Comet acceleration for `SortOrder` | true |
| `spark.comet.expression.SoundEx.enabled` | Enable Comet acceleration for `SoundEx` | true |
| `spark.comet.expression.SparkPartitionID.enabled` | Enable Comet acceleration for `SparkPartitionID` | true |
| `spark.comet.expression.Sqrt.enabled` | Enable Comet acceleration for `Sqrt` | true |
| `spark.comet.expression.StartsWith.enabled` | Enable Comet acceleration for `StartsWith` | true |
| `spark.comet.expression.StaticInvoke.enabled` | Enable Comet acceleration for `StaticInvoke` | true |
| `spark.comet.expression.StringInstr.enabled` | Enable Comet acceleration for `StringInstr` | true |
| `spark.comet.expression.StringLPad.enabled` | Enable Comet acceleration for `StringLPad` | true |
| `spark.comet.expression.StringLocate.enabled` | Enable Comet acceleration for `StringLocate` | true |
| `spark.comet.expression.StringRPad.enabled` | Enable Comet acceleration for `StringRPad` | true |
| `spark.comet.expression.StringRepeat.enabled` | Enable Comet acceleration for `StringRepeat` | true |
| `spark.comet.expression.StringReplace.enabled` | Enable Comet acceleration for `StringReplace` | true |
| `spark.comet.expression.StringSpace.enabled` | Enable Comet acceleration for `StringSpace` | true |
| `spark.comet.expression.StringSplit.enabled` | Enable Comet acceleration for `StringSplit` | true |
| `spark.comet.expression.StringToMap.enabled` | Enable Comet acceleration for `StringToMap` | true |
| `spark.comet.expression.StringTranslate.enabled` | Enable Comet acceleration for `StringTranslate` | true |
| `spark.comet.expression.StringTrim.enabled` | Enable Comet acceleration for `StringTrim` | true |
| `spark.comet.expression.StringTrimLeft.enabled` | Enable Comet acceleration for `StringTrimLeft` | true |
| `spark.comet.expression.StringTrimRight.enabled` | Enable Comet acceleration for `StringTrimRight` | true |
| `spark.comet.expression.StructsToCsv.enabled` | Enable Comet acceleration for `StructsToCsv` | true |
| `spark.comet.expression.StructsToJson.enabled` | Enable Comet acceleration for `StructsToJson` | true |
| `spark.comet.expression.Substring.enabled` | Enable Comet acceleration for `Substring` | true |
| `spark.comet.expression.SubstringIndex.enabled` | Enable Comet acceleration for `SubstringIndex` | true |
| `spark.comet.expression.Subtract.enabled` | Enable Comet acceleration for `Subtract` | true |
| `spark.comet.expression.Tan.enabled` | Enable Comet acceleration for `Tan` | true |
| `spark.comet.expression.Tanh.enabled` | Enable Comet acceleration for `Tanh` | true |
| `spark.comet.expression.TimestampAdd.enabled` | Enable Comet acceleration for `TimestampAdd` | true |
| `spark.comet.expression.TimestampDiff.enabled` | Enable Comet acceleration for `TimestampDiff` | true |
| `spark.comet.expression.ToCharacter.enabled` | Enable Comet acceleration for `ToCharacter` | true |
| `spark.comet.expression.ToDegrees.enabled` | Enable Comet acceleration for `ToDegrees` | true |
| `spark.comet.expression.ToNumber.enabled` | Enable Comet acceleration for `ToNumber` | true |
| `spark.comet.expression.ToPrettyString.enabled` | Enable Comet acceleration for `ToPrettyString` | true |
| `spark.comet.expression.ToRadians.enabled` | Enable Comet acceleration for `ToRadians` | true |
| `spark.comet.expression.ToUTCTimestamp.enabled` | Enable Comet acceleration for `ToUTCTimestamp` | true |
| `spark.comet.expression.ToUnixTimestamp.enabled` | Enable Comet acceleration for `ToUnixTimestamp` | true |
| `spark.comet.expression.TransformKeys.enabled` | Enable Comet acceleration for `TransformKeys` | true |
| `spark.comet.expression.TransformValues.enabled` | Enable Comet acceleration for `TransformValues` | true |
| `spark.comet.expression.TruncDate.enabled` | Enable Comet acceleration for `TruncDate` | true |
| `spark.comet.expression.TruncTimestamp.enabled` | Enable Comet acceleration for `TruncTimestamp` | true |
| `spark.comet.expression.TryEval.enabled` | Enable Comet acceleration for `TryEval` | true |
| `spark.comet.expression.TryToNumber.enabled` | Enable Comet acceleration for `TryToNumber` | true |
| `spark.comet.expression.UnBase64.enabled` | Enable Comet acceleration for `UnBase64` | true |
| `spark.comet.expression.UnaryMinus.enabled` | Enable Comet acceleration for `UnaryMinus` | true |
| `spark.comet.expression.UnaryPositive.enabled` | Enable Comet acceleration for `UnaryPositive` | true |
| `spark.comet.expression.Unhex.enabled` | Enable Comet acceleration for `Unhex` | true |
| `spark.comet.expression.UnixDate.enabled` | Enable Comet acceleration for `UnixDate` | true |
| `spark.comet.expression.UnixMicros.enabled` | Enable Comet acceleration for `UnixMicros` | true |
| `spark.comet.expression.UnixMillis.enabled` | Enable Comet acceleration for `UnixMillis` | true |
| `spark.comet.expression.UnixSeconds.enabled` | Enable Comet acceleration for `UnixSeconds` | true |
| `spark.comet.expression.UnixTimestamp.enabled` | Enable Comet acceleration for `UnixTimestamp` | true |
| `spark.comet.expression.UnscaledValue.enabled` | Enable Comet acceleration for `UnscaledValue` | true |
| `spark.comet.expression.Upper.enabled` | Enable Comet acceleration for `Upper` | true |
| `spark.comet.expression.Uuid.enabled` | Enable Comet acceleration for `Uuid` | true |
| `spark.comet.expression.WeekDay.enabled` | Enable Comet acceleration for `WeekDay` | true |
| `spark.comet.expression.WeekOfYear.enabled` | Enable Comet acceleration for `WeekOfYear` | true |
| `spark.comet.expression.WidthBucket.enabled` | Enable Comet acceleration for `WidthBucket` | true |
| `spark.comet.expression.XPathBoolean.enabled` | Enable Comet acceleration for `XPathBoolean` | true |
| `spark.comet.expression.XPathDouble.enabled` | Enable Comet acceleration for `XPathDouble` | true |
| `spark.comet.expression.XPathFloat.enabled` | Enable Comet acceleration for `XPathFloat` | true |
| `spark.comet.expression.XPathInt.enabled` | Enable Comet acceleration for `XPathInt` | true |
| `spark.comet.expression.XPathList.enabled` | Enable Comet acceleration for `XPathList` | true |
| `spark.comet.expression.XPathLong.enabled` | Enable Comet acceleration for `XPathLong` | true |
| `spark.comet.expression.XPathShort.enabled` | Enable Comet acceleration for `XPathShort` | true |
| `spark.comet.expression.XPathString.enabled` | Enable Comet acceleration for `XPathString` | true |
| `spark.comet.expression.XxHash64.enabled` | Enable Comet acceleration for `XxHash64` | true |
| `spark.comet.expression.Year.enabled` | Enable Comet acceleration for `Year` | true |
| `spark.comet.expression.ZipWith.enabled` | Enable Comet acceleration for `ZipWith` | true |
<!-- prettier-ignore-end -->
<!--END:CONFIG_TABLE-->

## Enabling or Disabling Individual Aggregate Expressions

<!--BEGIN:CONFIG_TABLE[enable_agg_expr]-->
<!-- prettier-ignore-start -->
| Config | Description | Default Value |
|--------|-------------|---------------|
| `spark.comet.expression.ApproximatePercentile.enabled` | Enable Comet acceleration for `ApproximatePercentile` | true |
| `spark.comet.expression.Average.enabled` | Enable Comet acceleration for `Average` | true |
| `spark.comet.expression.BitAndAgg.enabled` | Enable Comet acceleration for `BitAndAgg` | true |
| `spark.comet.expression.BitOrAgg.enabled` | Enable Comet acceleration for `BitOrAgg` | true |
| `spark.comet.expression.BitXorAgg.enabled` | Enable Comet acceleration for `BitXorAgg` | true |
| `spark.comet.expression.BloomFilterAggregate.enabled` | Enable Comet acceleration for `BloomFilterAggregate` | true |
| `spark.comet.expression.CollectList.enabled` | Enable Comet acceleration for `CollectList` | true |
| `spark.comet.expression.CollectSet.enabled` | Enable Comet acceleration for `CollectSet` | true |
| `spark.comet.expression.Corr.enabled` | Enable Comet acceleration for `Corr` | true |
| `spark.comet.expression.Count.enabled` | Enable Comet acceleration for `Count` | true |
| `spark.comet.expression.CovPopulation.enabled` | Enable Comet acceleration for `CovPopulation` | true |
| `spark.comet.expression.CovSample.enabled` | Enable Comet acceleration for `CovSample` | true |
| `spark.comet.expression.First.enabled` | Enable Comet acceleration for `First` | true |
| `spark.comet.expression.HllSketchAgg.enabled` | Enable Comet acceleration for `HllSketchAgg` | true |
| `spark.comet.expression.HllUnionAgg.enabled` | Enable Comet acceleration for `HllUnionAgg` | true |
| `spark.comet.expression.HyperLogLogPlusPlus.enabled` | Enable Comet acceleration for `HyperLogLogPlusPlus` | true |
| `spark.comet.expression.Last.enabled` | Enable Comet acceleration for `Last` | true |
| `spark.comet.expression.ListAgg.enabled` | Enable Comet acceleration for `ListAgg` | true |
| `spark.comet.expression.Max.enabled` | Enable Comet acceleration for `Max` | true |
| `spark.comet.expression.MaxBy.enabled` | Enable Comet acceleration for `MaxBy` | true |
| `spark.comet.expression.Min.enabled` | Enable Comet acceleration for `Min` | true |
| `spark.comet.expression.MinBy.enabled` | Enable Comet acceleration for `MinBy` | true |
| `spark.comet.expression.Mode.enabled` | Enable Comet acceleration for `Mode` | true |
| `spark.comet.expression.Percentile.enabled` | Enable Comet acceleration for `Percentile` | true |
| `spark.comet.expression.PivotFirst.enabled` | Enable Comet acceleration for `PivotFirst` | true |
| `spark.comet.expression.RegrIntercept.enabled` | Enable Comet acceleration for `RegrIntercept` | true |
| `spark.comet.expression.RegrR2.enabled` | Enable Comet acceleration for `RegrR2` | true |
| `spark.comet.expression.RegrReplacement.enabled` | Enable Comet acceleration for `RegrReplacement` | true |
| `spark.comet.expression.RegrSXY.enabled` | Enable Comet acceleration for `RegrSXY` | true |
| `spark.comet.expression.RegrSlope.enabled` | Enable Comet acceleration for `RegrSlope` | true |
| `spark.comet.expression.StddevPop.enabled` | Enable Comet acceleration for `StddevPop` | true |
| `spark.comet.expression.StddevSamp.enabled` | Enable Comet acceleration for `StddevSamp` | true |
| `spark.comet.expression.Sum.enabled` | Enable Comet acceleration for `Sum` | true |
| `spark.comet.expression.VariancePop.enabled` | Enable Comet acceleration for `VariancePop` | true |
| `spark.comet.expression.VarianceSamp.enabled` | Enable Comet acceleration for `VarianceSamp` | true |
<!-- prettier-ignore-end -->
<!--END:CONFIG_TABLE-->
