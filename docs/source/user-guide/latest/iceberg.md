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

# Apache Iceberg

Comet accelerates Iceberg tables whose data files are Parquet, in two ways:

- **[Reading](#native-reader)**: the native Iceberg reader scans the table's data and delete
  files in Rust. It is enabled by default.
- **[Writing](#writes)**: with `spark.comet.write.iceberg.enabled=true`, Comet writes the data
  files of eligible writes in Rust. It is disabled by default.

This page covers both, followed by the [known issues](#known-issues). Behavior that applies to
Parquet files in general is documented on the [Parquet](parquet.md) page.

## Native Reader

Comet's native Iceberg reader relies on reflection to extract `FileScanTask`s from Iceberg, which are
then serialized and passed to Comet's Rust code (see
[PR #2528](https://github.com/apache/datafusion-comet/pull/2528)).

The example below uses Spark's package downloader to retrieve Comet $COMET_VERSION and Iceberg
1.8.1, but Comet has been tested with Iceberg 1.5, 1.8, 1.9, 1.10, and 1.11. The native Iceberg
reader is enabled by default. To disable it, set `spark.comet.scan.icebergNative.enabled=false`.

The example uses the Spark 3.5 / Scala 2.12 build of Comet; substitute the Comet artifact
matching your Spark and Scala versions (Comet also ships Spark 3.5 / Scala 2.13 and Spark
4.0/4.1 / Scala 2.13 jars; see the [installation guide](installation.md) for the full list).

```shell
$SPARK_HOME/bin/spark-shell \
    --packages org.apache.datafusion:comet-spark-spark3.5_2.12:$COMET_VERSION,org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.8.1,org.apache.iceberg:iceberg-core:1.8.1 \
    --repositories https://repo1.maven.org/maven2/ \
    --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
    --conf spark.sql.catalog.spark_catalog=org.apache.iceberg.spark.SparkCatalog \
    --conf spark.sql.catalog.spark_catalog.type=hadoop \
    --conf spark.sql.catalog.spark_catalog.warehouse=/tmp/warehouse \
    --conf spark.plugins=org.apache.spark.CometPlugin \
    --conf spark.shuffle.manager=org.apache.spark.sql.comet.execution.shuffle.CometShuffleManager \
    --conf spark.comet.explain.fallback.enabled=true \
    --conf spark.memory.offHeap.enabled=true \
    --conf spark.memory.offHeap.size=2g \
    --conf spark.executor.memoryOverhead=2g
```

Catalog configuration is standard Iceberg-on-Spark and independent of Comet. The native reader has been tested with Hadoop, Hive, and REST catalogs. The example above uses a Hadoop catalog. For the full catalog configuration reference, see Iceberg's [Spark catalog configuration](https://iceberg.apache.org/docs/latest/spark-configuration/#catalogs).

### Tuning

Comet’s native Iceberg reader fetches multiple data files in parallel to hide I/O latency. The config
`spark.comet.scan.icebergNative.dataFileConcurrencyLimit` sets how many files one task reads at a time.
It defaults to 2, which helps most for tables with many small files or high-latency storage such as S3.
Values between 2 and 8 are reasonable; raise it based on your workload, at the cost of extra memory,
because each file in flight holds its own buffers.

When the limit is above 1, batches from different files are returned in no particular order, so a
query without an `ORDER BY` can return rows in a different order than with a limit of 1. Spark does
not guarantee that order, but some tests and applications depend on it. Set the limit to `1` to read
the files one after another, in the order Spark assigned them.

The Iceberg Spark tests are an example. They expect file order from queries without an `ORDER BY`, so
the Iceberg test jobs set the environment variable `COMET_ICEBERG_DATA_FILE_CONCURRENCY_LIMIT=1`,
which overrides the default. See [Iceberg Spark tests](../../contributor-guide/iceberg-spark-tests.md).

### Supported features

The native Iceberg reader supports the following features:

**Table specifications:**

- Iceberg table spec v1, v2, and v3

**Encryption:**

- Encrypted v3 tables using 128-bit or 256-bit AES-GCM data keys (requires Iceberg 1.11 or newer).
  Iceberg-Java unwraps the key envelope on the driver during planning and stores the plaintext data
  key in each file's `key_metadata`, which the native reader uses directly, so no KMS integration is
  needed on the Rust side. Iceberg-Java also permits 192-bit data keys; those tables fall back to
  Spark (no AES-192-GCM in the underlying crypto).

**Schema and data types:**

- All primitive types including UUID
- Complex types: arrays, maps, and structs
- Schema evolution (adding and dropping columns)

**Time travel and branching:**

- `VERSION AS OF` queries to read historical snapshots
- Branch reads for accessing named branches

**Delete handling (Merge-On-Read tables):**

- Positional deletes
- Equality deletes
- Mixed delete types
- Deletion vectors (v3)

**Filter pushdown:**

- Equality and comparison predicates (`=`, `!=`, `>`, `>=`, `<`, `<=`)
- Logical operators (`AND`, `OR`)
- NULL checks (`IS NULL`, `IS NOT NULL`) on primitive columns
- `IN` list operations (`NOT IN` is applied after the scan)
- `BETWEEN` operations

NULL checks on struct, array, and map columns still use native scans and return correct
results, but are not pushed into iceberg-rust, which binds accessors only for primitive fields.
These residuals provide no row-group pruning in the native scan, nor do conjunctions containing
them; safe partial pruning is tracked in
[#5883](https://github.com/apache/datafusion-comet/issues/5883).

Some predicates are left to the filter above the scan because iceberg-rust would return
different rows than Spark:

- Range comparisons on `FLOAT` and `DOUBLE` columns, and comparisons with `0.0`, `-0.0` or NaN.
- `NOT` over equality on a nullable column, as in `NOT (id <=> 1)`, unless it is ANDed with an
  `IS NOT NULL` check on that column. Spark pushes `id != 1` as `NOT (id = 1)` and by default adds
  that check itself, as it does for `b = false`, so both are still pushed. Inside an `OR` Spark
  adds no such check, so `id != 1 OR id = 2` is left to the filter above the scan.

Iceberg still skips data files by their column bounds for these predicates, but the native scan
does not prune row groups for them or for conjunctions containing them. Restoring range pruning
on `FLOAT` and `DOUBLE` columns is tracked in
[#7588](https://github.com/apache/datafusion-comet/issues/7588).

A data file can store a narrower type than its column: `INT` values in a `BIGINT` column or `FLOAT`
values in a `DOUBLE` column written before a type promotion, or `TINYINT`, `SMALLINT`, or `FLOAT`
values in a file added by `add_files`, `migrate`, `snapshot`, or the Java API. When a pushed filter
compares an `INT` or `BIGINT` column with a range, `IN`, or `!=` predicate, or a `DOUBLE` column
with an `IN` or `!=` predicate, the native scan reads each data file's Parquet footer first.
For a file that stores such a column with a narrower type, it does not push the filter into
iceberg-rust, and the filter above the scan applies it
([#7138](https://github.com/apache/datafusion-comet/issues/7138)). Other files keep their row-group
and page pruning. iceberg-rust reuses the footer bytes the check read, so the check costs one extra
footer decode for each data file that such a filter scans. To turn it off, for a table whose data
files all store each column with the table's type, set
`spark.comet.scan.icebergNative.narrowTypeCheck.enabled` to `false`.

**Partitioning:**

- Standard partitioning with partition pruning
- Date partitioning with `days()` transform
- Bucket partitioning
- Truncate transform
- Hour transform

**Storage:**

- Local filesystem
- S3-compatible storage (AWS S3, MinIO)
- Google Cloud Storage (`gs`) and Alibaba Cloud OSS (`oss`)
- HDFS (`hdfs`), experimental (see [HDFS](#hdfs))

### REST Catalog

Comet's native Iceberg reader also supports REST catalogs. The following example shows how to
configure Spark to use a REST catalog with Comet's native Iceberg scan:

```shell
$SPARK_HOME/bin/spark-shell \
    --packages org.apache.datafusion:comet-spark-spark3.5_2.12:$COMET_VERSION,org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.8.1,org.apache.iceberg:iceberg-core:1.8.1 \
    --repositories https://repo1.maven.org/maven2/ \
    --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
    --conf spark.sql.catalog.rest_cat=org.apache.iceberg.spark.SparkCatalog \
    --conf spark.sql.catalog.rest_cat.catalog-impl=org.apache.iceberg.rest.RESTCatalog \
    --conf spark.sql.catalog.rest_cat.uri=http://localhost:8181 \
    --conf spark.sql.catalog.rest_cat.warehouse=/tmp/warehouse \
    --conf spark.plugins=org.apache.spark.CometPlugin \
    --conf spark.shuffle.manager=org.apache.spark.sql.comet.execution.shuffle.CometShuffleManager \
    --conf spark.comet.explain.fallback.enabled=true \
    --conf spark.memory.offHeap.enabled=true \
    --conf spark.memory.offHeap.size=2g \
    --conf spark.executor.memoryOverhead=2g
```

Note that REST catalogs require explicit namespace creation before creating tables:

```scala
scala> spark.sql("CREATE NAMESPACE rest_cat.db")
scala> spark.sql("CREATE TABLE rest_cat.db.test_table (id INT, name STRING) USING iceberg")
scala> spark.sql("INSERT INTO rest_cat.db.test_table VALUES (1, 'Alice'), (2, 'Bob')")
scala> spark.sql("SELECT * FROM rest_cat.db.test_table").show()
```

### Object store configuration (S3)

The native reader has its own Rust object store client and does not go through Iceberg's JVM FileIO, neither `S3FileIO` nor the older Hadoop S3A filesystem. It configures that client from the catalog's `s3.*` properties (the same keys `S3FileIO` reads), from `spark.hadoop.fs.s3a.*` settings, or, for a scheme opted into `spark.hadoop.fs.comet.s3Compliant.schemes`, from vendor-style `fs.<scheme>.<authority>.*` keys (see [S3-Compliant Filesystem Schemes](datasources.md#s3-compliant-filesystem-schemes)). That third source is translated into the same `fs.s3a.*` shape as the second before it reaches the reader. S3 configuration therefore reaches the native reader through one of these three channels.

Per-bucket `fs.s3a.bucket.<bucket>.*` settings apply to the bucket that holds the table's data and delete files. The native reader uses one object-store configuration per scan, so a scan whose data or delete files span more than one S3 bucket falls back to Spark.

For a custom S3-compatible endpoint, configure the catalog with the endpoint, path-style access, region, and credentials (Hive shown):

```shell
    --conf spark.sql.catalog.s3_cat=org.apache.iceberg.spark.SparkCatalog \
    --conf spark.sql.catalog.s3_cat.type=hive \
    --conf spark.sql.catalog.s3_cat.uri=thrift://metastore:9083 \
    --conf spark.sql.catalog.s3_cat.io-impl=org.apache.iceberg.aws.s3.S3FileIO \
    --conf spark.sql.catalog.s3_cat.s3.endpoint=https://s3.example.com:9000 \
    --conf spark.sql.catalog.s3_cat.s3.path-style-access=true \
    --conf spark.sql.catalog.s3_cat.client.region=us-east-1 \
    --conf spark.sql.catalog.s3_cat.s3.access-key-id=... \
    --conf spark.sql.catalog.s3_cat.s3.secret-access-key=...
```

These `s3.*` storage properties are not specific to the Hive catalog shown here. When `s3.access-key-id` / `s3.secret-access-key` are omitted, credentials come from the standard AWS chain (environment variables, instance profiles, and so on). The region is not auto-detected: when neither the catalog (`client.region` or `s3.region`) nor the executor environment (`AWS_REGION` or `AWS_DEFAULT_REGION`) supplies one, Comet uses `us-east-1`, so set it for AWS buckets in any other region. If your REST catalog vends temporary credentials, the native reader does not consume them automatically, and wiring that requires the credential provider bridge. See Iceberg's [S3 FileIO](https://iceberg.apache.org/docs/latest/aws/#s3-fileio) docs for the full property list, and [S3 Credential Providers](s3-credential-providers.md) for vended or per-request credentials.

### HDFS

The native reader reads HDFS through iceberg-rust's experimental `hdfs-native` backend, a Rust HDFS
client that uses neither libhdfs nor the JVM. The client reads `core-site.xml` and `hdfs-site.xml`
from `$HADOOP_CONF_DIR`, or from `$HADOOP_HOME/etc/hadoop`, on each executor. Of the session's
Hadoop configuration (the driver's XML and `spark.hadoop.*`), Comet forwards the settings the
client reads: `dfs.client.use.datanode.hostname`, `dfs.client.socket-timeout`,
`dfs.client.failover.max.attempts`, `dfs.client.failover.sleep.base.millis` and
`dfs.client.failover.sleep.max.millis` when the session sets them, and the NameNodes of an HA
nameservice. A location such as `hdfs://ns1/warehouse` has no port, and Comet passes the client
the NameNodes that the session's Hadoop configuration declares for `ns1` with
`dfs.ha.namenodes.ns1` and `dfs.namenode.rpc-address.ns1.<id>`. A portless location that the
configuration does not declare is a single NameNode on Hadoop's default port, 8020, as it is to
the JVM client. A catalog property under `hadoop.` sets any client key directly and wins over the
forwarded value. The client does not read the JVM client's other settings, among them short-circuit
and hedged reads, `dfs.client.retry.*`, `ipc.client.*`, `hadoop.rpc.protection` and the
per-nameservice `dfs.client.failover.*.<ns>` keys. Data transfer is encrypted when the NameNode
requires it (`dfs.encrypt.data.transfer`), as for the JVM client.

A scan of HDFS files falls back to Spark when `hadoop.security.authentication` is not `simple`,
because the client cannot authenticate with the delegation tokens that Spark executors use on a
Kerberos cluster. It also falls back when a file location has no port and names a nameservice that
the Hadoop configuration does not declare, or when it has no authority (`hdfs:///path`), and when a
data or delete file lies in an HDFS encryption zone: the client is built without KMS support and
cannot decrypt it. Comet checks that at planning, on clusters whose NameNode advertises a key
provider, with one directory listing per parent of the data directories. A listing is kept per
table for an hour, or for `spark.sql.metadataCacheTTLSeconds` when that is set, so a table
re-created at the same path lists again on its first scan, and a new partition lists its parent
again; a scan that would list more than a million directory entries falls back, and later scans
continue from the listings kept, which hold a million entries at most.

On a cluster without Kerberos, the client connects as `HADOOP_USER_NAME`, or as the executor's
operating system user when that variable is unset, rather than as the Spark user. Comet therefore
claims an HDFS scan only when the executors are known to read as the Spark user: set
`spark.executorEnv.HADOOP_USER_NAME` to the user that submits the job, when the application is
submitted (Comet reads it from the SparkContext's configuration; a value set on a session
afterwards never reaches the executors). In local mode, the JVM's `HADOOP_USER_NAME` or operating
system user must be that user. Otherwise the scan falls back with a reason that names the setting.
To read HDFS tables with Spark's Iceberg reader and keep the native scan for other storage, set
`spark.comet.scan.icebergNative.hdfs.enabled=false`. Writes to HDFS use Iceberg's own writer.

### Plan data per task

The native reader sends each task only the delete files, partition values and residual filters
that its own files need, the way Spark's Iceberg reader does. A delete file or residual filter
that many partitions use, such as an unpartitioned equality delete or a filter on a
non-partition column, is serialized once and shared by those partitions. The driver keeps one
copy of it, and a coalesce without a shuffle (`coalesce(n)`, or a write that coalesces its
input), which combines several input partitions into one task, sends that task one copy.

### Current limitations

The following scenarios will fall back to the JVM Iceberg reader:

- Iceberg table spec v4 or newer
- v3 tables with columns that declare an initial default value
- v3 column types the native reader cannot read (`geometry`, `geography`, `unknown`), and
  `variant` columns the query reads (on Spark 4.0+, a table whose `variant` columns are not
  projected is read by the native reader)
- Encrypted tables with 192-bit data keys (no AES-192-GCM in the underlying crypto)
- Delete files in a format other than Parquet or Puffin (Avro or ORC positional/equality deletes)
- Equality deletes keyed on a field nested in a struct
- Tables backed by Avro or ORC data files (only Parquet is accelerated)
- Queries that use `input_file_name()`, `input_file_block_start()` or `input_file_block_length()`
- Scans whose data or delete files span more than one S3 bucket (the native reader uses one
  object-store configuration per scan)
- HDFS scans on a cluster with Kerberos, or whose executors are not known to read as the Spark
  user; HDFS file locations that name a nameservice without NameNodes or that have no authority;
  and HDFS files in an encryption zone (see [HDFS](#hdfs))
- Scans whose data or delete files are on a different storage backend than the table metadata, for
  example a local or REST-served metadata location with `write.data.path` on S3 or HDFS. The native
  reader opens every file of a scan through one storage, chosen from the metadata location
- Scans where Iceberg reports an output ordering (for example with
  `spark.sql.iceberg.planning.preserve-data-ordering=true`). Spark may then skip the sort above the
  scan, and the native reader does not preserve file order
- Tables partitioned on `BINARY` or `DECIMAL` (with precision >28) columns
- Scans with residual filters using `truncate`, `bucket`, `year`, `month`, `day`, or `hour`
  transform functions (partition pruning still works, but row-level filtering of these
  transforms falls back)
- Scans that read a struct column, or a struct inside an array or map, whose fields were all added
  by schema evolution after some data file was written. For such a file the native reader returns a
  struct of NULLs or NULL, depending on what else the scan reads, where Spark does not. The check
  uses the table's schema history, so the fallback stays after those files are rewritten
- Scans that read a struct, array, or map column from a table with
  `schema.name-mapping.default`, including tables imported with `snapshot`, `migrate`, or
  `add_files` ([#6790](https://github.com/apache/datafusion-comet/issues/6790)). The native reader
  does not apply name mappings to nested fields. Queries that read only non-`TIMESTAMP` primitive
  columns can still run in Comet. The fallback remains while the property is set, even if the data
  files have since been rewritten with field IDs. Iceberg's nullness rules are separate from the
  Parquet legacy setting; [#6934](https://github.com/apache/datafusion-comet/issues/6934) tracks
  the reader update and review of this fallback
- Scans that read a `TIMESTAMP` column from a table with `schema.name-mapping.default`
  ([#7212](https://github.com/apache/datafusion-comet/issues/7212)). The native reader can drop
  INT96 `TIMESTAMP` columns when projecting them alongside other columns through a name mapping,
  returning NULLs instead of the stored values. Because the check runs at planning time, the
  fallback applies whenever `schema.name-mapping.default` is set, regardless of whether the data
  files encode timestamps as INT96 or `TIMESTAMP_MICROS`, and remains even after
  `rewrite_data_files` rewrites the files. Queries that do not read `TIMESTAMP` columns can still
  run in Comet (`TIMESTAMP_NTZ` is not affected)
- Scans where no schema in the table's history gives a partition source or equality-delete key a
  name that the scan's other columns don't use (every task of a native scan must give such a
  column the same name)

The cases in which the native reader returns different results from Spark, or fails where Spark
succeeds, without falling back are listed under [Known Issues](#known-issues).

Writes are not covered by this list. By default Spark plans Iceberg writes with its own V2 write
operator, and iceberg-java writes the data files. With `spark.comet.write.iceberg.enabled=true`,
Comet plans an Iceberg write with its split-operator plan and writes eligible data files in Rust;
see [Writes](#writes) for the plan, the native writer, and when each applies.

### Iceberg UDFs

Iceberg ships several `ScalaUDF`s that surface in user queries and maintenance actions:

- `IcebergSpark.registerBucketUDF` and `registerTruncateUDF` register `bucket(N, col)` and
  `truncate(W, col)` for use in `SELECT` / `JOIN` / `WHERE` predicates that align with hidden
  partitioning.
- `RewriteDataFiles` with `sort-strategy=zorder` builds a tree of per-type ordered-bytes UDFs
  (`INT_ORDERED_BYTES`, `LONG_ORDERED_BYTES`, ..., `INTERLEAVE_BYTES`) over the sort key columns
  during compaction.

[Scala UDF and Java UDF Support](scala_java_udfs.md) is enabled by default
(`spark.comet.exec.scalaUDF.codegen.enabled=true`), so these UDFs run through codegen dispatch and
the project, exchange, and sort operators around them stay on the Comet path end-to-end. Setting
`spark.comet.exec.scalaUDF.codegen.enabled=false` causes the enclosing operator to fall back to
Spark, which forces a columnar-to-row roundtrip and demotes the surrounding shuffle from
`CometExchange` to `CometColumnarExchange`.

### Iceberg system functions

Iceberg's system functions `bucket`, `truncate`, `years`, `months`, `days`, and `hours` (the SQL
form of its partition transforms, for example `SELECT system.bucket(16, id) FROM t`) run in Rust.
Spark binds them as static invocations of Iceberg's per-type implementations under
`org.apache.iceberg.spark.functions`, and Comet recognizes those classes wherever the expression
appears: in a projection, a filter, a sort key, or the hash partitioning of a shuffle. The
exception is a call nested inside an expression that Comet runs through the JVM codegen
dispatcher, such as `map(...)`. That makes the operator fall back to Spark.

The Rust kernels reproduce Iceberg's Java semantics exactly rather than approximately:

- `bucket` hashes the spec's byte encoding of each value (8-byte little-endian for integers, dates,
  and timestamps; UTF-8 for strings; raw bytes for binary; the minimal big-endian two's complement
  of the unscaled value for decimals) with 32-bit Murmur3 and masks the sign bit before taking the
  modulus.
- `truncate` uses Java's wrapping integer arithmetic and counts code points (not bytes) for
  strings. Decimal inputs are the one case that stays with Spark, see below.
- `years`, `months`, `days`, and `hours` are evaluated in UTC regardless of the session timezone
  and go negative before the epoch; `days` returns a date, the other three an int. They cover the
  whole `DATE` and `TIMESTAMP` domain, as Iceberg's `DateTimeUtil` does.

`truncate` on a `decimal` column falls back to Spark. Truncating a negative decimal grows its
magnitude, so the result can need one more digit than the column's precision allows:
`truncate(10, v)` on a `decimal(18,4)` value of `-99999999999999.9999` is
`-100000000000000.0000`, which has 19 digits. Iceberg's `TruncateDecimal` hands that oversized
value back unchanged and Spark turns it into null only when the row is materialized. An Arrow
`Decimal128(precision, scale)` array has no encoding for that intermediate, so a Rust kernel
would have to null it during evaluation, which changes what an enclosing predicate or hash sees.
Every other `truncate` input type, and `bucket` on decimals, runs in Rust.

This matters most for writes. A partitioned table with the default `write.distribution-mode`
(`hash`) is planned with a shuffle and a local sort keyed on the partition transforms, and with
these functions Rust-implemented, the whole sub-plan feeding the [native Iceberg writer](#writes)
stays in Comet. A `numBuckets` or `width` argument that is not a positive integer literal makes
the expression fall back to Spark.

### Task input metrics

The native Iceberg reader populates Spark's task-level `inputMetrics.bytesRead` (visible in the Spark UI Stages tab) using the `bytes_read` counter from iceberg-rust's `ScanMetrics`. This counter includes bytes read from both data files and delete files. The scan's SQL metrics, including Iceberg's planning counters, are listed in the [Metrics Guide](metrics.md#cometicebergnativescan).

Iceberg Java does not explicitly report `bytesRead` to Spark's task input metrics. On the iceberg Java path, any `bytesRead` value comes from Hadoop's filesystem-level I/O counters, not from Iceberg itself. Because Comet's native reader and the Hadoop filesystem use different counting mechanisms, the exact byte counts will differ between the two paths.

## Writes

With `spark.comet.write.iceberg.enabled=true`, Comet plans Iceberg writes with the split-operator
plan described below, and writes the data files of each eligible write with iceberg-rust.
A write that is not eligible falls back to iceberg-java's writer. The native writer's files differ
from iceberg-java's in the ways listed under [Accepted divergences](#accepted-divergences).

The setting is off by default, so Spark plans its own write operator and iceberg-java writes every
data file. Validate the native writer against your own workloads before enabling it, including
the costs described under [Native Parquet write eligibility](#native-parquet-write-eligibility)
and [Failure handling](#failure-handling).

### Overview

Spark writes an Iceberg table through a single physical operator that combines data-file
writing with metadata writing, committing, and catalog validation. Spark's Adaptive Query
Execution (AQE) already re-plans the sub-query feeding that operator — the scans, projects,
sorts, and exchanges producing the rows — but the operator itself sits outside AQE, so the
data-file writing cannot be re-planned in response to how its input ran. And because data-file
writing is bundled with the metadata and commit steps, there is no separate step for Comet to
replace.

When `spark.comet.write.iceberg.enabled=true`, Comet rewrites eligible Iceberg writes into two
operators:

1. **`IcebergWrite`** — writes the data files on the executors, exactly as iceberg-java does
   today, and returns each task's serialized commit message. This operator and the sub-query
   feeding it run inside AQE.
2. **`IcebergCommit`** — collects the commit messages on the driver and performs the normal
   Iceberg commit (including commit-time validation), outside AQE, exactly once.

The split moves data-file writing inside AQE and separates it from the commit, which gives Comet
a step to replace: when the write passes the eligibility check below, the `IcebergWrite`
operator's per-task Parquet write is delegated to
[iceberg-rust](https://github.com/apache/iceberg-rust) via Comet's Rust code
([#5361](https://github.com/apache/datafusion-comet/pull/5361)). A write that does not pass keeps
`IcebergWrite`, and iceberg-java writes its data files; only the plan shape changes.

### How the native write works

The JVM-side planner marshals everything iceberg-rust needs — the write schema and partition
spec as JSON, the data location, the resolved parquet writer settings, the writer mode
(unpartitioned / fanout / clustered, mirroring `SparkWrite`'s own choice), object-store
configuration (the table's `FileIO` properties, e.g. REST-vended credentials, merged over
`fs.s3a.*` settings translated from the effective Hadoop configuration carried by the table's
`FileIO`, including catalog-specific `hadoop.*` overrides, since `HadoopFileIO` carries its S3
configuration in the Hadoop Configuration rather than in `FileIO` properties), and per-task IDs —
into the serialized Rust plan. On each task, iceberg-rust writes the Parquet files and
returns its `DataFile` metadata packed as a single in-memory Iceberg V2 data manifest; the JVM
decodes those bytes with Iceberg's own `ManifestFiles.read`, re-derives each file's manifest
metrics from the written Parquet footer with Iceberg's `MetricsConfig` logic (so metrics modes,
truncation, and bounds decisions are iceberg-java's by construction), and wraps the result in
the same `TaskCommit` message the JVM writer would have produced. Everything iceberg-java does
post-write — snapshot assignment, manifest-list aggregation, commit validation and retries —
is untouched: `IcebergCommit` performs the normal `BatchWrite.commit`.

For `ResolvingFileIO`, Hadoop settings are taken from the delegate opening the data location.
An S3 location handled by `S3FileIO` uses its initialized FileIO properties, so Hadoop options
on the wrapper do not change the native writer's endpoint or encryption settings. If that delegate
cannot be resolved, the write falls back to iceberg-java.

Before a task opens a partition's first file, it holds the partition's initial rows in memory
to choose which columns to dictionary-encode using parquet-mr's size accounting (see the
accepted divergences below). It normally waits for at least `write.parquet.page-row-limit`
rows (at least 100 when the configured limit is lower), or until the partition ends. The
buffering threshold is `write.parquet.row-group-size-bytes`, shared across all partitions in
a fanout write. Reaching it makes each partition still holding rows choose from the rows it
already has, even if they do not fill its first page.

### Configuration

Standard Comet + Iceberg setup (see [Native Reader](#native-reader)) plus the write setting, which is
off by default:

```
# Standard Comet / Iceberg wiring
spark.plugins=org.apache.spark.CometPlugin
spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions
spark.sql.catalog.<name>=org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.<name>.type=hadoop                          # or hive / glue / rest / ...
spark.sql.catalog.<name>.warehouse=...

# Split-operator plan and native Parquet writer
spark.comet.write.iceberg.enabled=true

# Lets writes whose input is a local relation (INSERT ... VALUES, a local DataFrame) use the
# native writer; see "Native Parquet write eligibility" below
spark.comet.exec.localTableScan.enabled=true
```

### Supported operations

The split-operator plan supports the following operations on every Spark version Comet
supports:

- `INSERT INTO` / DataFrame `append` (`AppendData`)
- `INSERT OVERWRITE`, static and dynamic (`OverwriteByExpression`,
  `OverwritePartitionsDynamic`)
- Copy-on-write `DELETE` / `UPDATE` / `MERGE` (`ReplaceData`)
- Iceberg's `rewrite_data_files` procedure, which writes each rewritten file group as an append

For an unpartitioned copy-on-write `MERGE`, the native Iceberg writer is reachable on Spark
3.5+ when `spark.comet.exec.mergeRows.enabled=true`. With the flag disabled, the JVM
`MergeRowsExec` breaks the chain of Comet operators required below `CometIcebergWriteExec`.
On Spark 4.1+, Comet's Rust-implemented MergeRows also preserves the semantic counters required by
the summary-aware writer commit contract.

For copy-on-write row-level DML, the mechanism differs by Spark version: on Spark 4.0+ the
analyzer emits operation-coded rows that Comet's writer dispatches through `ReplaceData`'s
projections, while on Spark 3.5 the rewritten rows are written as a plain row stream. The
supported set of operations is the same either way.

Merge-on-read uses Spark's `WriteDelta`, and Iceberg's JVM `DeltaWriter` writes its rows under
either plan, so it keeps Spark's stock write plan. On Spark 3.5+ the testing setting
`spark.comet.write.iceberg.splitOperator.enabled` plans it as the split plan, with the same driver
commit and reporting path, but `CometIcebergWriteExec` is never used for position-delta rows.

On Spark 4.1+ the split plan matches two further stock-Spark behaviours: MERGE metrics are
forwarded to the writer's commit (Iceberg 1.11+ records them in the snapshot summary), and
cached catalog tables are recached by name after a write so cache entries survive schema
changes.

### When Comet falls back to Spark's write operator

The rewrite is skipped — and the write runs through Spark's stock combined operator — when:

- `spark.comet.write.iceberg.enabled` is `false` (the default) and the testing setting
  `spark.comet.write.iceberg.splitOperator.enabled`, which Comet 1.1.0 documented as a user setting,
  is not on;
- Comet is disabled (`spark.comet.enabled=false`), or its operators are
  (`spark.comet.exec.enabled=false`);
- Comet is in plan-only mode (`spark.comet.explain.planOnly.enabled=true`);
- the write is neither an Iceberg `SparkWrite` nor a supported Iceberg position-delta write;
- the table uses merge-on-read (`WriteDelta`), unless the testing setting
  `spark.comet.write.iceberg.splitOperator.enabled` is on with Spark 3.5+;
- the write is a streaming write (`writeStream` into an Iceberg table);
- the write requires Spark's commit coordinator, which Comet's per-task commit protocol does
  not use;
- Comet cannot reflect the Iceberg internals needed to build the two-operator plan (for
  example an unrecognised write class, or an Iceberg 1.5 `ReplaceIcebergData` plan whose fields
  it cannot read).

In every fallback case the write is planned as if Comet were absent; there is no correctness
trade-off, only no plan change.

### Native Parquet write eligibility

When `spark.comet.write.iceberg.enabled=true`
([#5361](https://github.com/apache/datafusion-comet/pull/5361)), the `IcebergWrite` operator's
per-task Parquet write is delegated to [iceberg-rust](https://github.com/apache/iceberg-rust).
The native writer must produce the same outcome as iceberg-java — the same Parquet features,
statistics, and manifest metadata — so a write is only eligible when every table property it
depends on is one the native writer reproduces exactly, and additionally only when the plan
feeding the write runs entirely in Comet. For a partitioned table that plan includes the hash
distribution and local sort Iceberg requests on its partition transforms; those stay in Comet
because the transforms themselves have native implementations (see
[Iceberg system functions](#iceberg-system-functions)). Ineligible writes run through
iceberg-java unchanged, with the reason reported as a fall-back reason in Comet's extended EXPLAIN
output. A native write shows `CometIcebergWrite` under `IcebergCommit` in the physical
plan; an ineligible write keeps `IcebergWrite`.

The native writer reads its input as Arrow batches from a Comet operator, so the write's input
must itself run in Comet. A write whose input is a local relation, such as `INSERT ... VALUES` or
`df.writeTo(...).append()` on a DataFrame built from local data, is fed by Spark's
`LocalTableScanExec`, which Comet only converts when `spark.comet.exec.localTableScan.enabled=true`
(off by default). Without that setting such writes keep `IcebergWrite` and run through
iceberg-java.

**Most Iceberg write settings are not supported.** Detection is an allowlist: a write is
eligible only when its entire effective configuration matches the table below, and anything
else — any other write-affecting property, any key added by a future Iceberg version, any
value outside the supported set, any reflection failure while inspecting the write — falls
back to iceberg-java with a reason reported in extended EXPLAIN. Checks run on the effective
configuration: table properties overlaid with `SparkWrite.writeProperties`, which is where
iceberg-java resolves per-write options and `spark.sql.iceberg.*` session overrides.

A write is eligible only when ALL of the following hold:

| Setting                                                                                                                                     | Supported values                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| ------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| resolved write format (`write-format` option overlaid on `write.format.default`)                                                            | `parquet`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `format-version`                                                                                                                            | `1`, `2` or `3` (on `3`, writes that carry row lineage fall back; see below)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `write.parquet.bloom-filter-enabled.column.<col>`                                                                                           | `true` or `false`; native eligibility requires identifiable Iceberg 1.5+. Unknown runtimes and unsupported legacy settings use Java. On Iceberg 1.11+, an explicit NDV enables the column even when this value is `false`. Enabled columns use the native writer when `spark.comet.write.iceberg.bloomFilterFolding.enabled=true`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `write.parquet.bloom-filter-fpp.column.<col>` / `write.parquet.bloom-filter-ndv.column.<col>`                                               | Iceberg 1.5 ignores FPP and NDV; 1.6/1.7 ignore NDV and interpret FPP through an independent validation pass, so explicit FPP uses Java; 1.8–1.10 interpret FPP but ignore NDV; 1.11 interprets both. For interpreted properties on a column named by an `enabled` property, FPP is finite and strictly between 0 and 1 (default `0.01`), and NDV is a positive Java long no greater than `Long.MAX_VALUE / 8`.                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `write.parquet.bloom-filter-max-bytes`                                                                                                      | `write.parquet.bloom-filter-enabled.column.*` present (even `false`): unset (1 MiB) or a power of two from 32 bytes through 128 MiB; larger explicit NDV/FPP requests fall back at 32 bytes because Java ignores that cap. With no such key: unset or any positive Java int, including `100`. Malformed, zero, or negative caps use Java and fail its validation.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `write.parquet.compression-codec` / `compression-level` / `row-group-size-bytes` / `page-size-bytes` / `page-row-limit` / `dict-size-bytes` | the codec must be a name iceberg-java accepts (`uncompressed`, `snappy`, `gzip`, `lz4`, `zstd`, `brotli`, matched case-insensitively and without trimming; `none` is ORC's spelling and falls back, as do `lzo` and `lz4_raw`, which iceberg-java accepts but the native writer cannot write); the sizes/limit must be positive Java ints (`Integer.parseInt` semantics — no trimming, no values past `Int.MaxValue` — matching iceberg-java, whose writer fails on anything else); `compression-level` must be a Java int within the native writer's per-codec range (zstd 1–22, gzip 0–9, brotli 0–11; ignored by both writers for snappy/lz4/uncompressed) — iceberg-java never validates the level, so an out-of-range value falls back rather than failing the task in the native writer; `brotli` needs Hadoop's `BrotliCodec` class on the classpath (see below) |
| `write.parquet.row-group-check-min-record-count`                                                                                            | unset or `100` (the default); a value iceberg-java cannot parse as a Java int, such as one with whitespace, falls back                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `write.parquet.row-group-check-max-record-count`                                                                                            | unset or `10000` (the default); a value iceberg-java cannot parse as a Java int, such as one with whitespace, falls back                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `write.parquet.page-version`                                                                                                                | unset or `v1`, spelled exactly; any other value falls back on every Iceberg version (Iceberg 1.11 reads this property and rejects spellings such as `V1`, while earlier versions ignore it and always write v1 pages)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `write.parquet.shred-variants`                                                                                                              | any value (iceberg-java shreds only top-level `variant` columns, and a `variant` column falls back on its type)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `write.parquet.variant-inference-buffer-size`                                                                                               | any value (only meaningful when shredding a `variant` column, which falls back)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `write.metadata.metrics.*`                                                                                                                  | any value (manifest metrics are re-derived on the JVM with Iceberg's own logic)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `write.spark.fanout.enabled`                                                                                                                | any value (the native writer implements both clustered and fanout modes)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `write.target-file-size-bytes`                                                                                                              | any value (the two writers can choose different roll points; see accepted divergences)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| data location URI scheme                                                                                                                    | `file`, `memory`, `s3`, `s3a`, `gs`, matched case-sensitively (`S3://` falls back). `s3`, `s3a` and `gs` need a bucket in the authority (`s3://bucket/...`), so a hostless form such as `s3:/bucket/key` falls back. `gs` only when the `FileIO` opening the data location is a `GCSFileIO`; see below                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| resolved `table.locationProvider()`                                                                                                         | Iceberg's built-in `DefaultLocationProvider`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| Hadoop S3A settings for an `s3` / `s3a` data location                                                                                       | `fs.s3a.access.key`, `secret.key`, `session.token`, `endpoint`, `endpoint.region`, and `path.style.access`, plus the ignored, encryption and credential settings described below, including their `fs.s3a.bucket.<data-bucket>.*` forms; any other effective `fs.s3a.*` setting falls back                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| Iceberg `FileIO` S3 settings for an `s3` / `s3a` data location                                                                              | the S3 endpoint, region, static/session credentials, path-style, SSE (`none`, `s3`, `kms`, or `custom`; not `dsse-kms`), assume-role, anonymous/config-chain settings parsed by the pinned iceberg-rust version, plus Comet's credential-provider class and built-in web-identity properties. When a custom provider is configured, its vendor-owned `s3.*` / `client.*` properties are also forwarded; unsupported Iceberg-defined S3 settings still fall back                                                                                                                                                                                                                                                                                                                                                                                                         |
| partition spec                                                                                                                              | any, except a `void` field whose source column was dropped beside a live field, or one sourced from an `unknown` column (see below)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| column types                                                                                                                                | any except `uuid` (Spark plans it as a string; no Arrow cast reaches `fixed(16)`), the v3 types `variant`, `timestamp_ns`, `geometry` and `geography`, `unknown` inside a nested type, and a table whose columns are all `unknown`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |

Within `write.parquet.*`, everything not listed above must be absent: unvetted keys (e.g.
`stats-enabled.column.*`, keys added by future Iceberg versions) fall
back. iceberg-java builds its Parquet writer's settings from `write.parquet.*` keys. Of the
`parquet.*` keys, only `parquet.columnindex.truncate.length` changes its data files beyond their
compressed bytes, whether it is set as a table or write property or in the Hadoop configuration
that reaches the writer. That key falls back, and so does `parquet.enable.dictionary` as a table
or write property. The zstd level and worker count (`parquet.compression.codec.zstd.level` and
`.workers`) are codec-level side channels, which the accepted divergences below cover. Every other
`parquet.*` key, such as `parquet.block.size` or the reader-only
`parquet.hadoop.vectored.io.enabled`, is ignored, because iceberg-java's writer ignores it too. The
Hadoop configuration checked is the session's and, for a `HadoopFileIO`, the FileIO's own, which
carries the catalog's `hadoop.*` overrides. Also gated explicitly: any `encryption.*` key,
`write.object-storage.enabled=true`, and `write.location-provider.impl`. An `io-impl` table
property is ignored, because iceberg-java reads `io-impl` from catalog properties only.

Three checks look past properties at the table's instantiated state, because they can be
configured at the catalog level (or by a custom `TableOperations`) without any table or write
property changing: `table.locationProvider()` must be Iceberg's `DefaultLocationProvider`;
`table.io()` must be a recognized `FileIO` (the same allowlist the native scan uses, minus the
`EncryptingFileIO` family — the native writer produces plaintext files, so an encrypting `FileIO`
is rejected on the write side); and `table.encryption()` must be Iceberg's
`PlaintextEncryptionManager`. Anything else falls back.

A `gs` data location additionally requires that the `FileIO` actually opening it is a
`GCSFileIO` (for a `ResolvingFileIO`, the delegate it instantiates for that location,
which is a `HadoopFileIO` when the GCS `FileIO` cannot be loaded or initialized). A
`HadoopFileIO` takes its GCS credentials, endpoint and project from `fs.gs.*` in the Hadoop
Configuration, and only `fs.s3a.*` is translated into iceberg-rust's `FileIO`, so the native writer
could resolve a different storage identity or endpoint than the JVM writer would. That
combination falls back; a `GCSFileIO` carries its `gcs.*` settings in `FileIO.properties()`,
which are forwarded.

For an `s3` or `s3a` data location, the gate also inspects both the table FileIO's effective Hadoop
configuration and `table.io().properties()`. These are separate allowlists because Hadoop S3A
keys are translated before they reach iceberg-rust, while Iceberg `FileIO` keys are forwarded
directly. When the FileIO exposes a Hadoop configuration, its initialized values govern both the
gate and the translation, including after session or catalog options change. FileIO
implementations without a Hadoop configuration, such as `S3FileIO`, use only their initialized
properties; session and catalog Hadoop options are neither checked nor forwarded. Hadoop's built-in
`core-default.xml` values are not treated as explicit settings, but
programmatic settings and values from site or custom `*-default.xml` resources are. S3A settings
that cannot change the written object, where it is written or who writes it are ignored, because
the native writer has its own connection pool, timeouts, retries and upload buffering and does not
go through S3A. They are the connection pool, thread, timeout and retry settings (such as
`connection.maximum`, `threads.max`, `connection.timeout`, `attempts.maximum` and `retry.limit`),
upload buffering and multipart sizing (such as `fast.upload.buffer`, `multipart.size`,
`multipart.threshold`, `buffer.dir` and `block.size`), read, listing and delete settings (such as
Spark's session-wide vectored-read settings, `readahead.range`, `experimental.input.fadvise` and
`bulk.delete.page.size`), `downgrade.syncable.exceptions`, the S3A committer settings
(`committer.name`, `committer.magic.enabled`, `committer.threads`), `impl` when it names
`org.apache.hadoop.fs.s3a.S3AFileSystem`, and `fs.s3a.region`, which S3A does not read. Spark 4.1
sets `committer.name` and `committer.magic.enabled` itself when `spark-hadoop-cloud` is on the
classpath. The data bucket's per-bucket `fs.s3a.bucket.<data-bucket>.<name>` forms of these
settings are ignored too. The native writer applies none of these values. It bounds each storage
call, which can upload a whole row group, by `spark.comet.iceberg.ioTimeout` (30 seconds by
default), so on a slow endpoint raise that rather than the S3A timeouts. It never sends
`Expect: 100-continue`, which is what `connection.expect.continue=false` turns off.
`multipart.uploads.enabled` is ignored only when it is `true`. A store without multipart uploads
needs `false`, which makes S3A send each file in one PUT, but the native writer uses a multipart
upload for any file over 5 MiB, so a write with `false` falls back. Settings that can change a
request still fall back: endpoint and region
selection, SSL, proxies, signing, requester pays, ACLs, storage class, checksums, headers and
access points.

S3A server-side encryption is translated into iceberg-rust's `s3.sse.*` settings, with S3A's own
precedence: the data bucket's `fs.s3a.bucket.<data-bucket>.*` setting wins over the global one,
even when it is empty, which is how a bucket turns a global setting off, and
`encryption.algorithm` and `encryption.key` win over the older `server-side-encryption-algorithm`
and `server-side-encryption.key`. SSE-S3 (`AES256`), SSE-KMS (with or without a key) and SSE-C are
supported. The translated settings replace the catalog's own `s3.sse.*` properties, which
`HadoopFileIO` ignores. DSSE-KMS and client-side encryption fall back, and so do encryption
settings when a Hadoop credential store (`hadoop.security.credential.provider.path` or
`fs.s3a.security.credential.provider.path`) is configured, because the store can supply the values
instead of the configuration.

When `aws.credentials.provider` names the S3A credential providers explicitly, iceberg-java's
writer signs with exactly that list, so the native writer takes its credentials from the same list
through `HadoopS3ACredentialProviderAdapter`, which runs S3A's own provider factory on the
executor (see [S3 credential providers](s3-credential-providers.md)). The provider list and the
assumed-role and credential-store settings it reads are then admitted. This applies only when the
catalog names no `s3.comet.credential.provider.class` of its own. A list that names an anonymous
provider, directly or through `aws.credentials.provider.mapping`, and S3A delegation tokens,
still fall back. Without an explicit list, the native writer
uses its own credential chain, as for a read.

On the `FileIO` side, the multipart, staging-directory,
retry, delete-batching and client-preload settings are ignored, and so is `s3.delete-enabled=true`.
`s3.delete-enabled=false` falls back, because a failed native write task deletes the files it
wrote, which `S3FileIO` keeps when deletes are disabled. Unknown explicit
`fs.s3a.*`, `s3.*`, or `client.*` settings therefore fall back at planning time instead of being
silently ignored by the native writer's storage backend. The exception is a vendor-owned `s3.*` /
`client.*` property when
`s3.comet.credential.provider.class` is configured: the provider receives the unfiltered FileIO
bag and can consume that property. Iceberg-defined settings that the native writer cannot
honour still fall back even with a provider. A per-bucket Hadoop setting counts only for the exact
data-bucket name, so configuration for a longer dotted bucket does not by itself disable the
native write. If Iceberg's AWS property classes cannot be loaded, vendor `s3.*` / `client.*` keys
fall back too and planning still completes. The fall-back reason reports only sorted property
names, never their values, so credentials and tokens do not enter EXPLAIN or plan logs.

On a format-version 3 table with Iceberg 1.10 or newer, a write that rewrites existing rows falls
back. Copy-on-write `DELETE`, `UPDATE` and `MERGE` and `rewrite_data_files` write the row lineage
columns `_row_id` and `_last_updated_sequence_number` into the new data files, so that rewritten
rows keep their ids, and the native writer does not write those columns. Appends, overwrites,
`CREATE TABLE ... AS SELECT` and `REPLACE TABLE ... AS SELECT` write the data columns only, and
Iceberg assigns the new rows their ids when it commits, so those use the native writer. Earlier
Iceberg versions write no lineage columns, so the rule never applies to them.

A format-version-1 table keeps a dropped partition field as a `void` field, and its source column
can be dropped afterwards. A spec that mixes such a field with a live one falls back: iceberg-java
cannot write through it either, so the write fails with iceberg-java's own error rather than in
the native writer ([#6141](https://github.com/apache/datafusion-comet/issues/6141)). A spec whose
fields are all `void` writes unpartitioned and stays eligible.

A partition field sourced from an `unknown` column also falls back: the native writer drops that
column.

A write that compresses with `brotli` falls back unless Hadoop's
`org.apache.hadoop.io.compress.BrotliCodec` class can be loaded. parquet-mr compresses and
decompresses brotli pages with that class, and neither Spark nor Iceberg ships it. Without a brotli
codec jar on the classpath, iceberg-java fails the write, and no JVM Parquet reader, Spark's or
Iceberg's, can read a brotli file. parquet-rs compresses brotli without the class, so a native write
would commit files that only a native reader could read. The gate looks the class up on the
driver, through the class loader that Spark adds application jars to
([#6960](https://github.com/apache/datafusion-comet/issues/6960)).

Other `write.*` properties are intentionally not gated because they cannot make the native
writer produce different data files: distribution and ordering settings shape the Spark plan
identically on both paths, WAP / branch / snapshot properties act on the JVM committer,
`write.avro.*` / `write.orc.*` apply only to formats already excluded, and merge-on-read
settings route the write through `WriteDelta`, whose task writer remains iceberg-java rather
than the native writer. Most native write eligibility rules are pinned by
`CometIcebergWriteDetectionSuite`.

Manifest `DataFile` metrics are assembled on the JVM before commit: each written file's
metrics are re-derived from its parquet footer through the version-matched
`ParquetUtil.footerMetrics` and `MetricsConfig.forTable`, with float/double NaN counts and
bounds carried over from the native writer's tracked state. iceberg-java's metadata decisions
— metrics modes, the inferred-column cap
(`write.metadata.metrics.max-inferred-column-defaults`), bound truncation, and list/map bounds
suppression — are therefore applied by iceberg-java's own code regardless of what the native
writer reports.

iceberg-java's writer takes these metrics from the footer it still holds in memory, but with the
native writer each footer is read back from storage: two small reads per written file, one for the
footer's length and one for the footer itself, made one file after another before the task
finishes. On S3 or GCS each read is a GET request, so the task waits two request round trips per
file. That is small next to uploading a large file, but a write that produces many small files,
such as a fanout write over many partitions, pays it for every one of them.

#### Plans for each fallback

Each eligibility rule above is planned to be lifted, waiting on work in another project, or not
planned. A rule is normally lifted once the native writer matches iceberg-java's output for the
setting it guards. The Bloom folding opt-in explicitly accepts the documented differences in
[Bloom filters](#bloom-filters). Its remaining fallbacks are listed below.

Planned to be lifted:

- Bloom filters on FLOAT/DOUBLE columns, once hashing canonicalizes NaN payloads as Java does.

- `write.object-storage.enabled=true`
  ([#6956](https://github.com/apache/datafusion-comet/issues/6956))
- S3 credential providers other than an explicit S3A provider list, among them anonymous
  providers and S3A delegation tokens; S3A server-side encryption settings when a Hadoop
  credential store is configured; and ACL, storage class, requester-pays and `dsse-kms` settings
  ([#6957](https://github.com/apache/datafusion-comet/issues/6957))
- Merge-on-read `DELETE`, `UPDATE` and `MERGE` on a format version 2 table
  ([#6240](https://github.com/apache/datafusion-comet/issues/6240))
- Copy-on-write `DELETE`, `UPDATE` and `MERGE`, and `rewrite_data_files`, on a format version 3
  table with Iceberg 1.10 or newer
  ([#6669](https://github.com/apache/datafusion-comet/issues/6669))
- Azure (`abfs`, `abfss`, `wasb`, `wasbs`) and `oss` data locations, S3-compatible scheme
  aliases, and a `gs` data location opened through `HadoopFileIO`
  ([#6958](https://github.com/apache/datafusion-comet/issues/6958))
- `parquet.enable.dictionary`, `parquet.columnindex.truncate.length`,
  `write.parquet.page-version=v2`, `write.parquet.stats-enabled.column.*`, non-default
  `row-group-check-*` counts, and a zstd level of `0`
  ([#6954](https://github.com/apache/datafusion-comet/issues/6954))
- `uuid` and `unknown` columns
  ([#6959](https://github.com/apache/datafusion-comet/issues/6959))
- `hdfs` data locations on a cluster without Kerberos. iceberg-rust's `hdfs-native` backend
  ([apache/iceberg-rust#3111](https://github.com/apache/iceberg-rust/pull/3111)) already serves
  the native scan ([#5894](https://github.com/apache/datafusion-comet/issues/5894)), so the work is
  on Comet's side ([#7637](https://github.com/apache/datafusion-comet/issues/7637)). On a cluster
  with Kerberos the write waits on the same delegation token support as the native scan.

Waiting on work in another project:

- Merge-on-read on a format version 3 table, which writes deletion vectors, waits on a deletion
  vector writer in iceberg-rust
  ([apache/iceberg-rust#2580](https://github.com/apache/iceberg-rust/issues/2580)).
- Table encryption (`encryption.*` properties, an `EncryptingFileIO`, or Iceberg's standard
  encryption manager) waits on iceberg-rust's table encryption support
  ([apache/iceberg-rust#2034](https://github.com/apache/iceberg-rust/issues/2034)).
- `variant` columns wait on `VariantType` support in the native writer
  ([#5433](https://github.com/apache/datafusion-comet/issues/5433), part of [#5438](https://github.com/apache/datafusion-comet/issues/5438)).
- A negative zstd compression level waits on parquet-rs, which accepts zstd levels 1 to 22
  ([apache/arrow-rs#11545](https://github.com/apache/arrow-rs/issues/11545)).
- Format version 4 waits on a final version 4 table specification.
- `timestamp_ns`, `geometry` and `geography` columns wait on Iceberg's Spark integration, which has
  no Spark type for them, so Spark cannot write such a table today.

Not planned:

- Non-representable Bloom sizing settings and unidentified Iceberg runtimes: Comet cannot
  establish compatible sizing or column naming. Explicit Bloom FPP on Iceberg 1.6/1.7 also
  stays with Java because those runtimes validate FPP independently of column enablement.

- Avro and ORC data files. The native writer writes Parquet only, and iceberg-rust has no Avro or
  ORC data file writer.
- Any other data location scheme, which no iceberg-rust storage backend serves.
- A custom location provider (`write.location-provider.impl`, or one a custom `TableOperations`
  supplies), a `FileIO` outside the recognized classes, or a custom encryption manager. Each is
  user code that runs in the JVM, which the native writer cannot call.
- S3 object tags, access points, transfer acceleration, dual-stack and cross-region endpoints,
  remote signing, and custom S3A signers. The native writer's S3 client has no equivalent for them.
- Any other `write.parquet.*` key, such as one a newer Iceberg version adds. The allowlist fails
  closed so that no key is silently ignored, and Comet vets each new key when it adds support for
  that Iceberg version.
- A size or limit that is not a positive Java int, a format version 1 spec that mixes a live field
  with a `void` field whose source column was dropped, and an `s3`, `s3a` or `gs` location with no
  bucket in its authority. iceberg-java rejects these writes, or resolves the location through
  Hadoop, so falling back keeps its behavior and its error.
- A gzip level outside 0 to 9 or a brotli level outside 0 to 11. parquet-rs rejects them, and
  translating each one is not planned.
- `brotli` compression when Hadoop's `BrotliCodec` class cannot be loaded. iceberg-java fails the
  write and no JVM reader could read the files, so falling back keeps iceberg-java's error
  ([#6960](https://github.com/apache/datafusion-comet/issues/6960)).

### Failure handling

Eligibility is decided entirely at plan time. That includes the reflection surface: every
iceberg-java class, method, and constructor the executor-side commit-message assembly uses is
eagerly resolved by the eligibility gate on the driver, so an Iceberg release that moves any
of them declines the native write with a fall-back reason instead of failing tasks mid-write.
Once planned, the physical plan is fixed — there is no per-task re-decision or runtime switch
back to the JVM writer.

When a native write fails partway through a task (an object-store error, a data-dependent cast
failure), the error propagates as an ordinary Spark task failure and Spark's task retry
re-executes it — through the native writer again. Retries cannot collide: each attempt's task
attempt id is embedded in its data file names.

The native writer's buffers are charged to Comet's memory pool, the off-heap budget Comet's other
Rust operators draw on, where iceberg-java's buffers sit on the JVM heap. A fanout write keeps a
data file open for every partition a task writes to. Each open file holds the row group it is
writing in memory, up to `write.parquet.row-group-size-bytes`, and on S3 or GCS also the last row
group it flushed, which is uploaded once the next one is complete or the file closes. Each open
file also reserves the sum of its configured Bloom filter targets: 1 MiB per enabled column by
default, up to 128 MiB per column with supported settings. This fixed allowance remains until the
file closes, including between row groups; it covers one row group's live filters because Rust
writes and releases them after that row group. Each partition also holds the rows that have not
reached its file yet. So a task writing to many partitions needs memory in proportion to them.
When the pool cannot grant it, the task writes out and closes the partitions holding the most
memory until what is left fits, and a closed
partition's next rows open a new file. The write then finishes with more, smaller files than
iceberg-java's would. When every partition keeps getting rows, a task given an eighth of the memory
its partitions need writes four to five files per partition instead of one, however many partitions
it writes to. The `files closed early to free memory` metric of its `CometIcebergWrite` operator
counts the files it closed early. Disabling the fanout writer (`write.spark.fanout.enabled=false`)
avoids the extra files: Spark then sorts each task's rows by partition, and the task keeps one file
open at a time. A larger `spark.memory.offHeap.size` also helps, and Iceberg's `rewrite_data_files`
procedure compacts small files once they are written.

A write that keeps one file open, unpartitioned or clustered, has no partition to close. When that
file outgrows the pool, the task fails with a `CometNativeException` reading
`Additional allocation failed for IcebergWriteExec` instead of exceeding the executor's memory, and
Spark retries it like any other task failure. A smaller `write.parquet.row-group-size-bytes` or a
larger `spark.memory.offHeap.size` lets such a write fit.

Partial results are never committed. The commit set is exactly the commit messages returned by
successful tasks — a failed task contributes none — and if the job fails, the driver-side
commit operator aborts without committing anything. A failed task attempt also deletes the
data files it created, as iceberg-java's writer abort does. The native writer records every
location it hands to a file writer, and cleanup has no ownership gap. The native writer keeps its
cleanup guard armed after yielding the output batch. The JVM reads those locations into a task
failure listener first, then polls the native writer's output to EOF; that EOF is the
acknowledgement that lets the native writer disarm. A failure in this narrow handoff window can
therefore trigger best-effort deletion on both sides, which is harmless. The native writer's guard
still covers a failed write, a task torn down before the write completed — for example because the
operator feeding it threw — and a failure encoding the manifest or building the output batch. The
handoff does not depend on decoding the manifest: the locations are read before the manifest is
decoded, so a failure in that decode still cleans up. Cleanup never masks the original failure;
anything it misses is invisible to every reader, since readers resolve files through committed
manifests only, and is reclaimed by Iceberg's normal `remove_orphan_files` maintenance.

When one task fails, the tasks that had already completed leave committed-nothing data files
too. The committer collects each task's commit message as that task finishes, so on a job
failure it aborts with the completed messages and deletes their data files through the table
`FileIO`. (Iceberg's own `SparkWrite.abort` skips cleanup unless a commit failed with a
cleanable error, so on the stock path those files are left for `remove_orphan_files`.) A
failure during the driver-side commit itself behaves exactly as on the stock path: the commit
messages carry genuine `SparkWrite$TaskCommit` objects, so Iceberg's own `SparkWrite.abort`
cleanup (which deletes the files listed in the commit messages for cleanable failures) applies
unchanged.

### Accepted divergences

Enabling `spark.comet.write.iceberg.enabled` accepts the physical file-layout and manifest-metadata
differences described below. Bloom-filter differences require the additional
`spark.comet.write.iceberg.bloomFilterFolding.enabled` opt-in, because they can affect pruning.

#### Bloom filters

Comet's native Iceberg writer supports tables with column Bloom filters. However, byte-identical
behavior to classic Spark cannot be guaranteed for all settings: parquet-rs enables folding by
default, while Spark's non-adaptive parquet-java writer does not.

Folding automatically shrinks a filter when its initial allocation from NDV or `max-bytes` is
larger than the actual values need at the requested false-positive probability (FPP). It saves
serialized space by shrinking toward the target FPP; Java retains the larger filter. Folding
retains the original buffer capacity, so this does not imply lower peak writer memory.

In addition to the [general native-write eligibility conditions](#native-parquet-write-eligibility),
native writes with enabled Bloom filters require all of the following:

- `spark.comet.write.iceberg.enabled=true`.
- `spark.comet.write.iceberg.bloomFilterFolding.enabled=true`.
- The Iceberg runtime reports an identifiable, supported version of 1.5 or later. Unknown
  runtimes use Java for per-column Bloom settings.
- On Iceberg 1.6/1.7, no explicit per-column FPP properties are configured. Those versions
  validate FPP in an independent pass, so explicit FPP settings use Java, including settings
  without an enabled-column property.
- Each physical leaf has at most one enabled-column property name, including entries set to
  `false`. Multiple legacy aliases resolving to the same leaf use Java to preserve setter ordering.
- The effective `write.parquet.bloom-filter-max-bytes` (default 1 MiB) is a power of two from
  32 bytes through 128 MiB.
- An interpreted NDV is absent or a positive Java long no greater than `Long.MAX_VALUE / 8`.
- Each interpreted FPP is finite, strictly between 0 and 1, and representable at the required
  native filter sizes.
- With a 32-byte cap and interpreted explicit NDV, the NDV/FPP request fits in 32 bytes, because
  Java ignores that boundary as a maximum for larger requests.
- Bloom-filter columns use physical Parquet paths supported by the native writer.
- Bloom-filter columns are not FLOAT or DOUBLE, including nested leaves. Floating-point columns
  without Bloom filters remain eligible for native writes.

The default Spark profiles have the following Bloom-write eligibility. The loaded Iceberg
version determines eligibility; Spark's version alone does not enable this feature.

| Spark profile | Pinned Iceberg | Bloom opt-in behavior                                                      |
| ------------- | -------------- | -------------------------------------------------------------------------- |
| 3.5           | 1.8.1          | Native eligible; field names and aliases; FPP interpreted, NDV ignored     |
| 4.0           | 1.10.0         | Native eligible; FPP interpreted, NDV ignored                              |
| 4.1           | 1.11.0         | Native eligible; FPP and NDV interpreted                                   |
| 4.2, 4.3      | Not available  | No published runtime; builds reuse the 4.0 runtime and Iceberg suites skip |

Before Iceberg 1.8, Bloom names are raw Parquet paths; trailing empty components such as `id.`
are normalized as Java does. Iceberg 1.8/1.9 resolves field names and collection aliases by field
ID, while 1.10+ uses canonical names. Empty names on 1.8/1.9 select Java, preserving its validation
error rather than silently omitting the filter.

The cap range applies whenever a `write.parquet.bloom-filter-enabled.column.*` property is
present, even if set to `false`. With no such properties, the cap is unused: unset or any
positive Java int, such as `100`, keeps an otherwise eligible write native. Malformed, zero,
or negative caps select Java, which rejects them through its normal validation.

Setting only `write.parquet.bloom-filter-enabled.column.<col>=false` keeps an otherwise
eligible write on the native writer, whether the folding option is enabled or disabled.
No filter is requested in that case.

The Bloom option defaults to `false`, selecting Java's writer for Bloom-enabled tables. Enabling
it accepts byte differences and the pruning tradeoff below; it cannot turn folding off inside
the pinned parquet-rs writer.
Enabling it is generally safe when the requested FPP meets your pruning needs: folding preserves
inserted-value membership and introduces no false negatives. Unsupported settings select Java's
writer, where normal property validation applies. FLOAT/DOUBLE Bloom writes use Java until native
writes handle NaN equality consistently with Spark. The fallback is decided from the schema and
effective write properties before execution, and its reason identifies the affected columns.

Pruning can regress when existing Java-written filters are oversized for their actual values
and therefore have a much lower FPP than requested. For example, with no explicit NDV, a 64-MiB
maximum and only 256 distinct values, Java can retain a 64-MiB filter with extra pruning accuracy.
Rust can shrink that filter toward the target FPP and produce more false positives. Leave the
option off if your workload relies on that extra accuracy. This can happen with an overestimated
NDV, skew, or a partly filled row group. With explicit NDV, `max-bytes` is a ceiling; a large cap
alone does not enlarge the allocation.

Byte parity also requires matching inserted values, physical encodings, and initial sizes.
The Bloom opt-in also accepts boolean-filter differences: parquet-java writes an all-zero
filter because it does not insert boolean values, while parquet-rs writes a populated filter.
Dictionary-only chunks can have a native filter where Java omits it. Comet follows the loaded
runtime's properties: Iceberg 1.10 ignores NDV, while 1.11 interprets it.

#### Physical file layout only (cosmetic)

No Iceberg reader bases a planning or correctness decision on these; they change the bytes of
a data file but not what any reader computes from it:

- Footer key-value metadata differs: files from the native writer carry an `ARROW:schema` entry
  and no `iceberg.schema` entry; iceberg-java files are the opposite.
- The Parquet root schema element is named `arrow_schema` (iceberg-java: `table`).
- The native writer places each row group's Bloom filters immediately after that row group;
  iceberg-java places all filters after the final row group. Readers locate filters through each
  column chunk's `bloom_filter_offset`, so placement does not change membership checks or pruning.
- `created_by` reads `Apache Iceberg <version> (Comet)`, where iceberg-java's files carry
  parquet-mr's version string.
- No page CRC checksums: iceberg-java writes one in every page header, and parquet-rs writes none.
  Neither writer puts statistics in page headers; page pruning uses the column index, which both
  writers produce.
- Dictionary-encoded pages are labeled `RLE_DICTIONARY` (parquet-mr v1 files: `PLAIN_DICTIONARY`).
- The native writer uses parquet-mr's size accounting to choose dictionary encoding: a column
  whose sampled rows show the dictionary saving no space is written plain, with no dictionary page,
  instead of carrying a dictionary page that every selective read of it would have to fetch
  ([#6114](https://github.com/apache/datafusion-comet/issues/6114)). The native writer decides
  once per partition, normally from that partition's first page of rows in the task, and keeps the
  decision for every file and row group it writes for the partition; parquet-mr decides again
  for every row group. If buffered rows reach `write.parquet.row-group-size-bytes`, the choice
  uses the rows collected so far. In a fanout write, all partitions share this threshold, so
  each partition still buffering can make its choice before it has a full first page. Later
  rows could have changed parquet-mr's decision, so this difference is not limited to columns
  close to the size cut-off. Where the page size rather than `write.parquet.page-row-limit` ends a
  column's first page, the native writer's page ends at the first row past parquet-mr's size
  threshold, while parquet-mr only ends it at its next periodic size check, so a column close to the
  cut-off can be decided the other way. Close to the cut-off both encodings take about the same
  space. A column that keeps its dictionary and later fills it falls back to plain on both
  writers, but parquet-rs's dictionary page then holds every entry, where parquet-mr's holds
  only the entries earlier pages used.
- Row-group boundaries: both writers close a row group by size, but parquet-mr checks its buffered
  size only at record-count checkpoints, while parquet-rs checks its own estimate as it writes each
  batch, so the boundaries land on different rows.
- File names: both writers name files `<partition>-<task attempt>-<operation>-<count>`, counting
  per task. The native writer zero-pads the task attempt id and counts from `00000`; iceberg-java
  leaves the id unpadded and counts from `00001`.
- Partition directory names match iceberg-java 1.8+'s `PartitionSpec.partitionToPath` for every
  partition type the native writer accepts. Earlier iceberg-java releases spelled `timestamp` and
  `timestamptz` directories with `LocalDateTime.toString()` / `OffsetDateTime.toString()`
  (`ts=1969-12-31T23:59:58.500Z`) and left the partition field name unescaped; Comet uses the
  1.8+ spelling on every profile. Distinct partition values still get distinct directories in all
  cases, and no reader parses these names: files are resolved through committed manifests.
- File rolling lands on the same row grid as iceberg-java but not necessarily on the same row.
  Both writers re-check the current file's size against `write.target-file-size-bytes` once
  every 1000 rows of that file (iceberg-java's `RollingFileWriter.ROWS_DIVISOR`; Comet hands the
  iceberg-rust writer rows in 1000-row units, per partition file, to get the same grid), so each
  writer rolls only on a 1000-row boundary of its own file.
  The shared grid is all that is shared. What each writer compares against the target differs —
  flushed bytes plus parquet-rs's estimate of the open row group, versus parquet-mr's file
  position plus its buffered size — and the two use different threshold comparisons. These are
  independent size estimates, so nothing bounds how far apart the two writers' roll points are:
  they may cross the target several grid steps apart, and the resulting files can differ in row
  count by an arbitrary number of 1000-row blocks. Do not rely on file-layout parity between the
  two writers; rely only on each file rolling on its own 1000-row boundary.
- A fanout write that the memory pool cannot hold closes partitions before the task ends (see
  [Failure handling](#failure-handling)), where iceberg-java's fanout writer keeps every file open
  until then. So a partition can have more, smaller files than iceberg-java writes, and a file
  closed early ends off the 1000-row grid, as the last file of a task does. A partition closed
  before its rows filled a first page makes its dictionary choice from the rows it has.
- A fanout write lists a task's data files in file-path order, where iceberg-java lists them in
  its own `StructLikeMap` iteration order. Both are stable across runs, and neither is a
  documented ordering, but the manifest entry order becomes the scan-task order and so the row
  order of an unordered `SELECT *`. On a format-version 3 table it also decides which row ids the
  commit gives each file's rows, so the same rows can get different `_row_id` values from the two
  writers. The ids are unique either way, and across tasks iceberg-java's own assignment already
  depends on the order in which the tasks finish. Only the sorted order is reproducible with the
  native writer: the order the native writer closes its files in depends on the order rows arrive in
  and on which partitions it closes early to free memory. Clustered and unpartitioned writes append
  in creation order on both paths and are unaffected.
- Compressed page bytes are implementation-defined: the codec and any explicit level are
  translated, and a `zstd` table with no level is written at parquet-mr's default level of 3, but
  parquet-rs and parquet-mr embed different encoder implementations (LZ4 framing, for one), and
  their pages and row groups end at different rows, so byte-identical output is not achievable even
  for a default `zstd` table. The decompressed data is identical. For the same reason,
  codec-level side channels (`zlib.compress.level`, `compression.brotli.quality`,
  `parquet.compression.codec.zstd.level`, `parquet.compression.codec.zstd.workers` and
  `io.compression.codec.zstd.level` — the last is present in every Hadoop configuration by
  default) are not gated: the native writer does not read them, and they can only shift
  compressed bytes, which are already accepted as divergent. A numeric gzip level is the one
  exception, because it changes whether iceberg-java can write at all. Hadoop reads
  `zlib.compress.level` as the name of a `ZlibCompressor.CompressionLevel` constant, such as
  `BEST_SPEED`, so iceberg-java fails a gzip write whose level is a number, set either as
  `write.parquet.compression-level` or as `zlib.compress.level` in the Hadoop configuration. It
  fails on Hadoop 3.4, and on Hadoop 3.3 when Hadoop's native zlib library is loaded. The native
  writer writes such a table at its `write.parquet.compression-level`, or at gzip's default level,
  and any reader can decompress the pages, whatever the level
  ([#6960](https://github.com/apache/datafusion-comet/issues/6960)).

#### Manifest metadata visible to later readers

Manifest metrics drive partition- and file-level pruning for every future reader of the table,
so a divergence here would outlive the write. This class is deliberately kept almost empty:
`DataFile` metrics are not taken from the native writer's manifest but re-derived on the JVM
from each written file's parquet footer through iceberg-java's own `ParquetUtil.footerMetrics`
and `MetricsConfig.forTable` (see above). Metrics modes, lower/upper bound truncation, the
null-count conventions, and list/map bounds suppression are therefore iceberg-java's code
making iceberg-java's decisions. The parity tests write the same rows through both writers and
compare the committed `readable_metrics` (value, null and NaN counts, and lower and upper bounds)
for the column types they cover. Two footer-derived values can still differ from what
iceberg-java's _writer-tracked_ state would have recorded, and both are analyzed safe:

- Float/double bounds involving zero may differ in sign: parquet-rs normalises footer
  statistics to min `-0.0` / max `+0.0` (the parquet-format recommendation), while
  iceberg-java's writer-tracked bounds preserve the exact sign it saw. The footer-derived
  manifest bounds inherit the normalised values — a strictly conservative widening that cannot
  change pruning decisions.
- On Iceberg 1.9+, manifest `value_counts` / `null_value_counts` for float/double columns
  nested under a nullable struct count rows whose parent struct is null (they come from the
  parquet footer), while iceberg-java's writer-tracked counts do not. The footer counts are the
  correct ones. iceberg-java's counts leave out rows whose struct is null. When every non-null
  struct in a file holds a value, iceberg-java records a null count of 0, and `IS NULL` prunes a
  file that contains matching rows
  ([apache/iceberg#17561](https://github.com/apache/iceberg/issues/17561)). The footer counts
  never prune such a file. `IS NOT NULL` pruning is the same for both.

All content not listed above — the logical data, statistics values, and manifest metadata —
must match iceberg-java exactly, or the write falls back. The open bugs in which a native write
still differs are listed in
[Known Issues](#writes-that-differ-from-spark).

## Known Issues

This section lists open issues in which Comet's Iceberg reads and writes give a different result
from Spark or iceberg-java, or fail where they succeed, without falling back. Each entry links to
its tracking issue. The cases where Comet falls back to Spark are listed under
[Current limitations](#current-limitations) and [When Comet falls back to Spark's write
operator](#when-comet-falls-back-to-sparks-write-operator). Storage-specific issues are listed under
the [S3](datasources.md#s3-limitations) and [Azure](datasources.md#azure-limitations) limitations.

Which entries apply depends on which of these features are enabled:

| Feature              | Setting                                       | Default |
| -------------------- | --------------------------------------------- | ------- |
| Iceberg scan         | `spark.comet.scan.icebergNative.enabled`      | `true`  |
| Iceberg scan of HDFS | `spark.comet.scan.icebergNative.hdfs.enabled` | `true`  |
| Iceberg writer       | `spark.comet.write.iceberg.enabled`           | `false` |

### Reads that differ from Spark

- **Data files with neither field ids nor a name mapping.** Neither reader can match such a
  file's nested fields to the table's, so a struct's fields read as NULL in both. The containers
  differ: Spark's reader returns NULL for an optional struct itself, where the native scan
  returns a struct of NULL fields, and an empty list for a list of structs, where the native scan
  returns the list with each element's fields NULL
  ([#6794](https://github.com/apache/datafusion-comet/issues/6794)).
- **`VERSION AS OF` reads of a column renamed after the snapshot.** The renamed column reads as
  NULL, and two columns that swapped names return each other's values
  ([#6822](https://github.com/apache/datafusion-comet/issues/6822)).
- **Reflection failures while the scan is planned.** If Comet fails to read the table's schema or
  metadata through reflection, it continues with an empty or partial result instead of falling
  back, which can resolve a column to a different field id
  ([#5257](https://github.com/apache/datafusion-comet/issues/5257)).
- **INT96 `TIMESTAMP` columns in data files with embedded field ids and no name mapping.** When
  the `TIMESTAMP` column in such a file is projected alongside another surviving column, the native
  scan drops the `TIMESTAMP` column during field-id projection and can return NULL for an optional
  column (or fail if the column is required and has no default). Comet does not detect this case
  when planning the scan, so these scans do not fall back. The iceberg-rust revision Comet uses
  lacks the [upstream fix](https://github.com/apache/iceberg-rust/pull/3632) for both this case and
  the [name-mapping case](#current-limitations), and
  [#7212](https://github.com/apache/datafusion-comet/issues/7212) tracks the iceberg-rust upgrade
  for both.

### Writes that differ from Spark

The native Iceberg writer is disabled by default. With `spark.comet.write.iceberg.enabled=true`,
no known native write differs from Spark.

The physical differences that every data file from the native writer has, and why they are safe,
are listed in [Accepted divergences](#accepted-divergences).

### Reads that fail where Spark succeeds

- **`VERSION AS OF` reads of a column whose type was promoted after the snapshot**
  ([#6993](https://github.com/apache/datafusion-comet/issues/6993)).
- **Iceberg tables whose metadata location has no host.** The native Iceberg scan skips the
  credential provider configured with `s3.comet.credential.provider.class`
  ([#6536](https://github.com/apache/datafusion-comet/issues/6536)).

### Writes that fail where Spark succeeds

With `spark.comet.write.iceberg.enabled=true`:

- **A write that keeps one file open and outgrows the off-heap pool.** An unpartitioned or
  clustered write fails its task when its open file outgrows the pool, where iceberg-java writes
  it on the JVM heap. [Failure handling](#failure-handling) describes the
  error and the settings that let such a write fit.

### Differences that are not Comet bugs

- **iceberg-java 1.9 and later: `IS NULL` on a float or double field under a NULL struct.**
  iceberg-java leaves the rows where the struct is NULL out of the field's null count, so a filter
  such as `WHERE s.x IS NULL` can skip data files that hold matching rows, with or without Comet
  ([apache/iceberg#17561](https://github.com/apache/iceberg/issues/17561)). Files written by Comet's
  native Iceberg writer are not affected.
- **iceberg-java before 1.12: a NULL struct whose first field is an identity partition source.**
  iceberg-java reads the struct as a struct of NULLs, and Comet returns NULL, as iceberg-java 1.12
  does. [apache/iceberg#17320](https://github.com/apache/iceberg/pull/17320) is titled for nested
  initial defaults, but it fixes this case too: it keeps one file column in the read, so the
  struct's definition level survives when every projected field is a constant, and an identity
  partition value is such a constant.
