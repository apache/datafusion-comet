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

# Iceberg Writes

This document describes how Comet writes Iceberg tables. It covers the split-operator plan that
replaces Spark's single write operator, how a write is admitted to the native writer, what crosses
the JVM/native boundary in each direction, who owns cleanup when a task fails, and how to test a
change to any of it.

For the user-facing view (configuration, the eligibility table, and the accepted differences from
iceberg-java's output), see [Iceberg Writes](../user-guide/latest/iceberg.md#writes). This page
does not repeat those lists; it explains the code that implements them.

## Overview

Two layers, the second built on the first, both switched by `spark.comet.write.iceberg.enabled`:

| Layer                   | What it changes                                                                                                                                 |
| ----------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------- |
| The split-operator plan | The plan shape. Spark's single V2 write operator becomes `IcebergCommit` over `IcebergWrite`, and iceberg-java writes the data files inside it. |
| The native writer       | Who writes the data files. An eligible `IcebergWrite` becomes `CometIcebergWrite`, which writes Parquet with iceberg-rust.                      |

The flag defaults to `false`, which plans Spark's own write operator. With it on, a change to the
split plan reaches every append, overwrite and copy-on-write Iceberg write, and a change to the
native writer reaches every eligible one.
The testing-only `spark.comet.write.iceberg.splitOperator.enabled` plans the split operator with the
native writer off, which the suites use to compare the two writers under the same plan. The
criteria for turning the flag on by default are tracked in
[#5644](https://github.com/apache/datafusion-comet/issues/5644) under the epic
[#5649](https://github.com/apache/datafusion-comet/issues/5649).

One rule runs through the whole native writer: **the native writer must produce the outcome
iceberg-java would have produced, or decline.** iceberg-java is the reference for every data file,
manifest entry, partition value and failure behaviour. Where Comet cannot show that it reproduces
iceberg-java for some table or setting, the write falls back to iceberg-java at plan time. The
consequences of getting this wrong are asymmetric. A decline costs performance on one write. A
native write that differs from iceberg-java writes a table that every later reader, Comet or not,
has to live with.

A second rule follows from the first: **decide at plan time, never mid-write.** Once the plan
contains a `CometIcebergWrite`, there is no runtime switch back to the JVM writer. Anything the
native side could reject at execution time (a storage scheme, a type, a partition spec, a
reflective accessor the executor needs) has to be rejected by the planning gate first, or the user
gets a failed query instead of a fallback.

## The Split-Operator Plan

Spark plans an Iceberg write as one physical operator (`AppendDataExec`, `ReplaceDataExec` and so
on) that writes the files and commits. It is a `V2CommandExec`, so Spark's
`InsertAdaptiveSparkPlan` wraps its input query in AQE but leaves the operator itself outside. The
split plan replaces it with two operators so that data-file writing moves inside AQE, apart from
the commit.

```text
IcebergCommit                 driver: collect task commit messages, BatchWrite.commit; outside AQE
+- IcebergWrite               executors: write data files, emit one commit message per task; inside AQE
   +- <input query>           scans, projects, exchanges, sorts; inside AQE with or without the split
```

| Component                                                                                                                            | Location                                           | Role                                                                                                                                                                 |
| ------------------------------------------------------------------------------------------------------------------------------------ | -------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `IcebergWriteStrategy`                                                                                                               | `spark/src/main/scala/org/apache/comet/iceberg/`   | Planner strategy. Matches `AppendData`, `OverwriteByExpression`, `OverwritePartitionsDynamic`, `ReplaceData` plus Iceberg `WriteDelta` under the testing split flag. |
| `IcebergWriteLogical`                                                                                                                | same                                               | Logical anchor for the writer, so AQE re-plans re-emit only the writer and not a second committer.                                                                   |
| `IcebergWriteExec`                                                                                                                   | `spark/src/main/scala/org/apache/spark/sql/comet/` | JVM writer. Runs iceberg-java's `DataWriter` or, for `WriteDelta`, `DeltaWriter` per task and returns the serialized `WriterCommitMessage` as one binary row.        |
| `IcebergCommitExec`                                                                                                                  | same                                               | Driver committer. A `V2CommandExec`, so `run()` is memoized and the commit happens once.                                                                             |
| `IcebergReplaceDataShim`, `IcebergDeltaLogicalShim`, `IcebergDeltaWriterShim`, `IcebergRefreshCacheShim`, `IcebergDriverMetricsShim` | `spark/src/main/spark-*/org/apache/comet/iceberg/` | Version differences: operation-coded `ReplaceData` / `WriteDelta` rows, cache refresh by name on 4.1+, driver metric reporting.                                      |

Things to know before changing this layer:

- **One `BatchWrite` is shared.** `buildTwoOp` calls `write.toBatch` once and hands the same
  instance to both operators. Iceberg's commit-time validation must see the instance the writer
  wrote through, and `toBatch()` returns a new one per call.
- **The commit message column is the contract between the two operators.** Both `IcebergWriteExec`
  and `CometIcebergWriteExec` emit a single non-null `BINARY` column named
  `iceberg_commit_message`, holding a Java-serialized `WriterCommitMessage`. `IcebergCommitExec`
  does not know which writer produced it.
- **Messages are collected per task as tasks finish** (`sparkContext.runJob` with a result
  handler), not with `executeCollect`. That is how a failed job still knows which tasks completed,
  so it can delete their files.
- **Commit-coordinator writes are not intercepted.** Iceberg's current `SparkWrite` and
  position-delta write do not ask for one; the checks in `buildTwoOp` and `buildDeltaTwoOp`
  are defensive.
- **WriteDelta stays JVM-backed.** Spark 3.5 and later merge-on-read commands are intercepted by the split
  plan only when the testing flag `spark.comet.write.iceberg.splitOperator.enabled` is on, and then
  `IcebergWriteExec` delegates their rows to Iceberg's JVM `DeltaWriter`; the native Iceberg writer
  is explicitly declined. Since the split plan gives such a write nothing over Spark's operator,
  `spark.comet.write.iceberg.enabled` alone leaves it on Spark's plan.
- **What is not intercepted:** streaming writes. Those keep Spark's plan.

On Spark 4.1+, `IcebergWriteSummaryShim` finds either Spark's `MergeRowsExec` or
`CometMergeRowsExec` in the executed query and forwards its eight action counters to
`BatchWrite.commit(messages, summary)`. Serialized `MergeInstruction`s carry the context of each
`Keep`; `Discard` counts a deletion and `Split` counts one update. Spark 4.2 uses last-attempt
accumulators, read through `IcebergSemanticMetricsShim`, so summary values come from the tasks that
produced the committed output. Stock V2 writers still require the concrete Spark node, so
`IcebergWriteStrategy` tags a copy of its logical MERGE query before planning and AQE. The
serializer requires that tag on Spark 4.1+, leaving stock writers on Spark throughout replanning.

## From `IcebergWrite` to `CometIcebergWrite`

`CometExecRule` converts an `IcebergWriteExec` with the `CometIcebergNativeWrite` operator serde
when `spark.comet.write.iceberg.enabled` is on. A single arm in `CometExecRule` handles the
conversion by calling `convertToComet`. The converted node keeps the `IcebergWriteExec` as its
`originalPlan`, so AQE re-plans the write from that node.

`CometIcebergNativeWrite.requiresNativeChildren` is `true`. The native writer consumes Arrow
batches from its child over FFI, so the conversion is declined unless the child is already a
`CometNativeExec`. This is why a write fed by a `LocalTableScanExec` (`INSERT ... VALUES`, a local
DataFrame) stays on the JVM writer unless `spark.comet.exec.localTableScan.enabled` is also set.

A Comet shuffle directly under the write is one exception to the FFI path. When the child is a
sink that reads the shuffle directly (see
[Direct Read](native_shuffle.md#direct-read-shufflescan)), `buildInputScan` takes the sink's
`ShuffleScan` as the leaf of the write's native plan, so the shuffle blocks are decoded inside that
plan instead of in the JVM. Under AQE this covers a write over a shuffle stage or a coalesced read
of one. That is the plan for a repartitioned insert, and for a hash-distributed write that needs no
sort, such as one to a partitioned table without a sort order.

A native Iceberg scan under a plain write is the other exception, either directly or through
projections that only select or rename its columns, such as the one Spark adds for
`INSERT INTO ... SELECT *` (`CometIcebergWriteExec.scanReadByWrite`). `buildInputScan` then takes
the child's native plan, down to its `IcebergScan`, as the input of the write's native plan, and
`CometIcebergWriteExec` runs that plan with `CometIcebergScanWriteRDD`. Each task injects its
partition's file tasks into the plan, as `CometExecRDD` does for a scan inside any other native
plan, so the scan's batches reach the writer without an FFI export and import, and the child's own
plan does not run. This covers a copy from one Iceberg table into another that needs no
distribution, and the bin-pack file group rewrites of `rewrite_data_files`. A sort or z-order
rewrite puts an exchange and a sort before the write, and a `ReplaceData` write, or any other
operator between the scan and the write, also keeps the FFI path. The testing setting
`spark.comet.write.iceberg.scanInPlan.enabled=false` keeps it for every write, to compare the two.

On the native side, `IcebergWriteBuilder` marks such an input as reading nothing from the JVM.
`IcebergWriteExec` then runs it on a Tokio task of its own behind a channel of two batches
(DataFusion's `spawn_buffered`), and `execute_plan` keeps the write on the Spark task thread instead
of handing it to a `BatchProducer`. The scan decodes ahead on a Tokio worker while the writer
encodes, as it did when the scan was a plan of its own.

`CometIcebergWriteExec` is row-based (it emits the commit message row) over a columnar child, so
Spark inserts a columnar-to-row transition beneath it. `EliminateRedundantTransitions` removes that
transition in a dedicated pass that runs before its main `transformUp`, and the scaladoc on
`stripIcebergWriteInputTransition` explains why the order matters. Do not try to suppress the
transition by making the write a `ColumnarToRowTransition`: Spark then skips the whole subtree
below it and never inserts the transitions the rest of the plan needs
([#5689](https://github.com/apache/datafusion-comet/issues/5689), visible only with AQE off).

`CometIcebergWriteExec` carries its own serialized plan (`serializedPlanOpt` serializes `nativeOp`
on demand), so `CometExecRule` resets `firstNativeOp` at the write and lets its child start a
separate native plan.

## The Eligibility Gate

`CometIcebergNativeWrite.getSupportLevel` evaluates an ordered list of `TriggerRule`s against a
`TriggerContext` and reports the first reason it finds as `Unsupported`. A rule is a function from
the context to `Option[String]`: `None` means the rule has no objection.

The gate has these properties, and a new rule has to keep them:

- **It is an allow list.** It accepts only configurations shown to produce iceberg-java's output.
  Unknown `write.parquet.*` keys are declined, including keys a future Iceberg version adds. When you
  support a new setting, add it to the vetted set and translate it; do not widen a prefix. The one
  exception is `parquet.*`: iceberg-java's writer builds its Parquet settings from `write.parquet.*`
  keys, so `UnsupportedParquetMrKeys` lists the few `parquet.*` keys it reads, from table
  properties or its Hadoop configuration, that change more than compressed bytes, and every other
  `parquet.*` key is ignored. A test in `CometIcebergWriteActionSuite` classifies every key that
  `ParquetOutputFormat` and `ZstandardCodec` declare in the parquet-mr iceberg-java runs
  (iceberg-spark-runtime relocates its own copy), fails on a key it has not classified, and checks
  that iceberg-java writes the same bytes with the inert ones set. So a bump that adds a key to
  those classes, or makes iceberg-java read an inert one, fails it. A key declared elsewhere, or
  read only by Iceberg's own code, is not covered.
- **It reads the effective configuration.** `TriggerContext.properties` is the table's properties
  overlaid with `SparkWrite.writeProperties`, which is where iceberg-java resolves per-write options
  and `spark.sql.iceberg.*` session overrides. Reading table properties alone misses those.
- **It checks instantiated state as well as properties.** A catalog or a custom `TableOperations`
  can install a `LocationProvider`, `FileIO`, or `EncryptionManager` without any property changing,
  so `requireSupportedLocationProvider`, `requireRecognizedTableFileIO`, and
  `requirePlaintextEncryptionManager` inspect `table.locationProvider()`, `table.io()`, and
  `table.encryption()` themselves.
- **It fails closed.** A reflection lookup that cannot answer returns a reason, not `None`, and
  `getSupportLevel` turns any non-fatal exception into `Unsupported`. `convert` does the same for
  failures while building the proto.
- **It covers what the executor will need.** `requireExecutorReflectionResolvable` resolves every
  iceberg-java class, method and constructor that the executor-side commit-message assembly calls
  reflectively. An Iceberg release that moves one of them becomes a plan-time fallback rather than
  a task failure after the data is written.
- **It agrees with the native side.** When the gate and the native code both interpret the same
  input (a location's scheme, a partition spec, a column type), they must interpret it the same
  way. A gate that is more permissive than the native code turns a fallback into a failed query
  ([#6140](https://github.com/apache/datafusion-comet/issues/6140) is an example: the gate and
  `scheme_of` split a location's scheme differently). Prefer sharing one implementation, or pin the
  pair with a test that feeds both the same inputs.

Most rules are pinned by `CometIcebergWriteDetectionSuite`, and the row lineage rule by
`CometIcebergWriteActionSuite`. Add a case to the detection suite for any new rule, for
both the accepted and the declined side. Update the eligibility table in the user guide in the same
change, and the user guide's "Plans for each fallback" lists, which record whether each rule is
planned to be lifted, waiting on another project, or not planned.

### Write location layout

`IcebergReflection.resolveWriteLocationLayout` accepts only Iceberg's exact built-in provider
classes. It reads their resolved private fields on the driver: `dataLocation` for default layout;
`storageLocation`, nullable `context`, and `includePartitionPaths` for object storage. Unknown
providers and inaccessible or invalid fields raise an exception whose message becomes the planning
fallback reason. All write storage, FileIO and credential checks use this resolved root.
`getFileIOHadoopConf` resolves its FileIO delegate from that root too.

Iceberg releases before 1.7 use a Base64 object storage layout and fall back to iceberg-java.
For the binary layout, the driver compares the live provider's partitioned and unpartitioned
`newDataLocation` results against expected Java paths for fixed filenames and a partition value. Before Iceberg 1.11,
`SerializableTable` rebuilds its provider from the table location and properties. Comet checks
that `LocationProviders.locationsFor` reproduces the live provider's layout. Planning falls back
when either check fails. File roots must be absolute. Planning also falls back when OpenDAL
would trim leading path whitespace or when an unqualified file root has a non-local
`fs.defaultFS` in the table's FileIO configuration. The object storage layout accepts resolved
`file`, `memory`, `s3` and `s3a` roots. On GCS, the writer accepts the default layout with
`GCSFileIO` and falls back for the object storage layout. Resolved S3 roots and contexts must avoid
empty key components and raw `?` or `#` characters so the Rust writer and Java FileIO agree on
the object key.

The provider owns property precedence, trailing slashes and its string-prefix context decision;
Rust neither re-resolves properties nor normalizes the root, context or partition strings. A
per-write option does not change layouts when the table's provider did not adopt it. Custom
providers, storage schemes, encryption and other writer eligibility checks still apply.

Iceberg 1.8.1 accepts legacy `write.object-storage.path` and `write.folder-storage.path` when selected.
Iceberg 1.10.0 and 1.11.0 reject them when selected. `write.data.path` takes precedence in all three.

With Docker running, run the MinIO write suite from the repository root after building the native library.

```sh
./mvnw -Pspark-4.1 test -Dtest=none -Dsuites=org.apache.comet.CometIcebergWriteToS3Suite
```

The suite uses an `s3a://` warehouse and Iceberg's `S3FileIO`. It checks the executed write plan,
compares the exact paths in `.files` with the live Java location provider and MinIO object keys,
and reads and deletes the committed Parquet files through `S3FileIO`. It runs both values of
`write.object-storage.partitioned-paths` with an identity partition containing UTF-8 values.

Spark 4.2 runtime compatibility and end-to-end verification are deferred to
[#7493](https://github.com/apache/datafusion-comet/issues/7493). The current 4.2 profile temporarily
uses the Iceberg Spark 4.0 runtime (1.10.0), whose `SparkView` implements `connector.catalog.View`,
which became a class in Spark 4.2. The 4.2 attempt compiles and passes 63 tests, with 235 cases
canceled by the existing `CometIcebergTestBase.icebergAvailable` guard. These results do not
establish Spark 4.2 native-write support. After the relevant #7493 fixes land in `main` and a
compatible runtime is available, rerun the four related suites. Address any layout-specific
failures in a follow-up PR; otherwise update the support matrix and validation record.

## What Crosses the Boundary

### JVM to Rust: the `IcebergWrite` proto

`buildIcebergWriteProto` builds an `IcebergWrite` message (`native/proto/src/proto/operator.proto`)
on the driver. Almost all of it is the per-write `IcebergWriteCommon`:

- the write schema and partition spec as Iceberg JSON (`SchemaParser` / `PartitionSpecParser`),
  taken from the `SparkWrite` rather than the table, so a concurrent schema change cannot alter
  what this write produces
- the data location, the operation id (the `SparkWrite` query id, used in file names), the target
  file size, and the writer mode (unpartitioned, fanout or clustered, resolved the way `SparkWrite`
  chooses its own writer)
- optional `IcebergObjectStorageLayout` (common field 12): presence selects object storage;
  absence selects the default layout. Its optional `include_partition_paths` must be present
  (including when false), and optional `context` preserves Java's null versus string value.
  `data_location` is the provider's resolved `storageLocation`, without entropy or context.
- `IcebergParquetWriteSettings`, translated from the effective properties by
  `IcebergWriteProtoTranslation`
- the sort order id, which the native side ignores and the JVM stamps onto the files afterwards
- `catalog_properties` for the native `FileIO`: the table's `FileIO.properties()` merged over the
  `fs.s3a.*` settings translated from the effective Hadoop configuration carried by the table's
  `FileIO`, including SparkCatalog's catalog-specific `hadoop.*` overrides at initialization.
  Later session or catalog changes do not replace values in that FileIO snapshot. Hadoop's
  built-in default-source metadata is recovered separately for the S3 eligibility gate.
  FileIO implementations without a Hadoop configuration, such as `S3FileIO`, use only their
  initialized properties; session and catalog Hadoop options are neither checked nor forwarded.
  For `ResolvingFileIO`, this decision uses the instantiated delegate for the data location,
  including its `HadoopFileIO` fallback, rather than the wrapper's Hadoop configuration.
  Failure to resolve that delegate causes a plan-time fallback.

The per-task `partition_id` and `task_attempt_id` are stamped onto a copy of the proto in
`CometIcebergWriteRDD.compute`, the RDD that `CometIcebergWriteExec.doExecuteColumnar` returns. The
native side refuses to run without them, since defaulting them would make every task write the same
file names.

`catalog_properties` can carry credentials. `CometIcebergWriteExec.stringArgs` deliberately prints
only the data location and writer mode, because the default `argString` would put the protobuf's
text dump, secrets included, into `explain()`, the SQL UI and the event log. Keep it that way when
adding fields.

On Spark 4.x, copy-on-write `DELETE`/`UPDATE`/`MERGE` rows arrive with an operation code and file
metadata columns around the data columns. `dropNonDataColumns` inserts a native `Projection` that
keeps only the write schema's columns. This is only equivalent to the JVM writer while the write
schema has no row lineage columns. On a format-version 3 table, iceberg-java 1.10+ adds `_row_id`
and `_last_updated_sequence_number` to the write schema of copy-on-write DML and
`rewrite_data_files`, and fills them from those metadata columns. The gate's
`requireNoMetadataColumns` declines any write schema with a field id in the range the spec
reserves for metadata columns, so those writes stay on iceberg-java.

### Execution in Rust

The planner builds `IcebergWriteExec` (`native/core/src/execution/operators/iceberg_write.rs`) over
the scan of the child: the FFI scan of its batches, the `ShuffleScan` of a shuffle it reads
directly, or the `IcebergScan` of a native Iceberg scan it reads itself. `run_write_task` builds
iceberg-rust's partitioning writer once per task, and
`PartitionWriterBuilder` builds the rest of the stack once per partition, with that partition's
Parquet writer properties:

```text
UnpartitionedWriter | FanoutPartitions | ClusteredWriter
  -> PartitionWriterBuilder, per partition:
       ParquetWriterBuilder -> RollingFileWriterBuilder -> DataFileWriterBuilder
```

Points where Comet adapts iceberg-rust to match iceberg-java:

- **Location generation.** `CometLocationGenerator` (`iceberg_partition_path.rs`) replaces
  iceberg-rust's `DefaultLocationGenerator` and renders partition directories the way iceberg-java's
  `PartitionSpec.partitionToPath` does. iceberg-rust's own rendering differs for several types, and
  panics for dates past `chrono`'s calendar. Float and double values use Comet's Java
  `Double.toString` renderer (`java_float_string`), shared with `cast(float as string)`. The
  partition type is resolved once when the generator is built, because
  `LocationGenerator::generate_location` cannot return an error. Object storage uses the same
  renderer before hashing the final UTF-8 `partition/filename` (or just the filename for an
  unpartitioned write, including an all-void spec, or disabled partition paths). The shared
  Iceberg bucket Murmur3 x86 32-bit helper supplies the low 20 bits, split into `4/4/4/8` binary
  characters with leading zeros. A non-null context follows the entropy directories. With no
  context and partition paths disabled, the last eight bits prefix the filename with `-`.
  Every mode uses `TrackingLocationGenerator`, so cleanup tracks the final hashed paths.
- **Partition values.** `PartitionValueCalculator` (`iceberg_partition_value.rs`) replaces
  iceberg-rust's calculator of the same name, and `PartitionSplitter` replaces its
  `RecordBatchPartitionSplitter`. `year`, `month`, `day` and `hour` of a date or timestamp go
  through Comet's `iceberg_years` / `iceberg_months` / `iceberg_days` / `iceberg_hours` kernels, the
  ones the sort in front of a clustered write runs (`day` of a date is the date itself and stays on
  iceberg-rust). iceberg-rust computes `year` and `month` with Arrow's `date_part`, which returns
  NULL past `chrono`'s calendar ([#6145](https://github.com/apache/datafusion-comet/issues/6145)).
  All four of its transforms floor a pre-1970 timestamp that lies exactly 999999 microseconds into a
  unit, which iceberg-java puts in the unit before
  ([#6426](https://github.com/apache/datafusion-comet/issues/6426)). Every other transform stays on
  iceberg-rust.
- **File names.** `file_name_prefix` embeds the partition id, the task attempt id and the operation
  id, so a retried or speculative attempt never reuses another attempt's file names.
- **Row pacing.** iceberg-java's rolling writer checks the target file size every 1000 rows of the
  current file. iceberg-rust checks once per `write` call. `RowPacer` hands the writer rows in
  `ROWS_DIVISOR` (1000) row units per file, so both writers roll on the same grid.
- **Dictionary choice.** parquet-mr writes a column chunk plain, with no dictionary page, when its
  first data page shows the dictionary saving no space. parquet-rs has no such check, and fixes a
  column's encoding when the file opens
  ([#6114](https://github.com/apache/datafusion-comet/issues/6114)). So each partition's
  `PartitionFeed` holds back the partition's first page of rows (`write.parquet.page-row-limit`,
  at least 100, capped by `write.parquet.row-group-size-bytes`, which the fanout feeds share) before
  any of them reaches the writer, unless no column has a dictionary choice to make.
  `DictionaryChooser` (`iceberg_dictionary.rs`) replays parquet-mr's accounting over those rows and
  turns dictionary encoding off for the columns parquet-mr would write plain.
  It reads only the columns there is a choice for, one at a time, and walks each lazily only as far
  as its first page, so beyond the held rows it keeps no more than one column's dictionary. The
  accounting follows `FallbackValuesWriter`, `DictionaryValuesWriter` and
  `RunLengthBitPackingHybridEncoder`, and its tests pin answers recorded from parquet-mr itself. The
  held rows then go through `RowPacer`, so the roll grid does not move.
- **Field ids and casting.** `decorate_batch_with_field_ids` casts each batch to the
  field-id-annotated Arrow schema derived from the Iceberg schema, with `safe: false`, so a type
  mismatch fails the task instead of writing NULLs. It first drops top-level `unknown` columns,
  whose fields `parse_iceberg_schema` prunes. The gate declines a partition field sourced from an
  `unknown` column: the partition calculator resolves sources by field id in the pruned schema and
  would fail with `Field not found`.
- **Deterministic output order.** `FanoutPartitions`, Comet's version of iceberg-rust's
  `FanoutWriter`, closes its files in an order that depends on how the rows arrived and on which
  partitions it closed early, so the fanout path sorts its `DataFile`s by path before returning them
  ([#5776](https://github.com/apache/datafusion-comet/issues/5776)). Manifest order becomes the row
  order of an unordered read, so any map iteration that reaches the output needs the same care.

iceberg-rust keeps each open file writer private inside its rolling and partitioning writers, so
Comet wraps `ParquetWriterBuilder` in `MeteredParquetWriterBuilder`, whose files report what they
hold in memory. It hands `ParquetWriter` each file's `OutputFile` behind a `CountedOutput`, whose
writer counts the bytes that leave memory on their way to storage, and a file reports what it has
written less those. When they leave depends on the storage (`StorageWrites`). After every batch
`run_write_task` resizes the task's reservation to what the open files report plus the rows each
`PartitionFeed` holds, for the dictionary choice or for pacing (`InnerWriter::reserve`). When the
pool refuses a fanout write, `reserve` writes out and closes the partitions holding the most, in
their open file and their feed, until the resize succeeds, and `run_write_task` counts them in the
`files_closed_early` metric. Taking the largest first frees the most memory per file closed, so
each refusal closes as few files as it can. Each partition's files report to a child of the task's
`OpenFileMemory`, which is how `reserve` finds them. That is why the fanout path uses
`FanoutPartitions` rather than iceberg-rust's `FanoutWriter`, which cannot close one partition's
writer. A closed partition's next rows open a new file with the properties its first file used,
which the partition keeps. A refusal from the pool cannot fail a fanout write: everything the write
reserves belongs to one of its partitions, so once all of them are closed it reserves nothing, and a
resize down always succeeds. Only a refusal (`ResourcesExhausted`) makes `reserve` close
partitions. Any other error from a resize fails the task, such as an exception Spark threw because
a spill failed or because the task was killed while it waited for memory. An unpartitioned or
clustered write has no file it can close early, so a resize the pool refuses fails its task. What
the reserved figure covers, and what it misses, is described under
[Native writers](memory_management.md#native-writers).

`FileIO` comes from `load_file_io` in `iceberg_common.rs`, shared with the native scan. It picks
the storage backend from the data location's scheme and wires in Comet's S3 credential bridge when
one is configured. For writes the bridge fails closed: if a configured provider cannot initialize,
the task fails rather than writing with the default credential chain. A storage scheme newly
supported for writes also needs its entry in `StorageWrites::for_location`, which treats an unknown
scheme as one that uploads in parts.

The JVM eligibility gate fails closed before building that `FileIO` for an `s3` or `s3a` data
location. It checks effective `fs.s3a.*` Hadoop settings against the six keys translated by
`NativeConfig`, and separately checks `table.io().properties()` for `s3.*` / `client.*` keys
against the properties consumed by the pinned iceberg-rust S3 parser and Comet credential bridge.
That bridge set includes the explicit provider class and the built-in web-identity tuning
properties documented in the S3 credential-provider guide. The `s3.sse.type` value is also
checked: iceberg-rust supports `none`, `s3`, `kms`, and `custom`, but not Iceberg's `dsse-kms`.
When a Comet credential provider is configured, vendor-owned `s3.*` / `client.*` keys that are not
part of Iceberg's own S3 property vocabulary are preserved because the provider receives and may
consume the unfiltered FileIO bag. Iceberg-defined properties remain subject to the storage
allow-list, so configuring a provider does not make unsupported ACL, tag, storage-class, or other
write settings eligible. That vocabulary is read from `S3FileIOProperties`,
`AwsClientProperties`, and `AwsProperties`. Those classes link the AWS SDK, which HadoopFileIO does
not always provide.
If loading them fails with a linkage or class-not-found error, every non-allow-listed `s3.*` /
`client.*` key falls back and planning continues; an empty vocabulary would admit `s3.acl`.
Per-bucket `fs.s3a.bucket.<bucket>.*` keys are split into a complete bucket name and property
suffix. `fs.s3a.bucket.target.other.endpoint` belongs to bucket `target.other`, so it does not
make a write to `target` ineligible.
The Hadoop check excludes keys whose only source is Hadoop's built-in `core-default.xml`, while
retaining programmatic, site-XML, and custom `*-default.xml` settings. It also ignores the suffixes
in `IgnoredHadoopS3Suffixes`, in both their global and their data-bucket forms: the connection pool,
thread, timeout, retry, upload-buffering, read, listing, delete and committer settings that
deployments set cluster-wide (Spark seeds the vectored-read and `downgrade.syncable.exceptions`
settings into every session, and Spark 4.1 sets two of the committer keys itself), plus
`fs.s3a.region`, which no hadoop-aws release reads. `fs.s3a.impl` is ignored only when it names
`S3AFileSystem`, and `multipart.uploads.enabled` only when it is `true`. With `false`, S3A sends each
file in one PUT, which a store without multipart uploads needs and the native writer cannot do. A
suffix belongs on that list only if it cannot change the written object, where it is written or who
writes it, and the native writer either does not need it or has its own setting for it, such as
`spark.comet.iceberg.ioTimeout` for the timeouts. Settings that can change the object, such as
ACLs, storage class and signing, must keep falling back. Encryption and the credential settings
are admitted only where the write proto reproduces them. `hadoopS3EncryptionProperties`
translates S3A's server-side encryption into
`s3.sse.*` with S3A's precedence, where the first key that is set wins even when it is empty, and
returns `None`, which keeps the encryption keys unsupported, for anything iceberg-rust cannot
apply. `buildIcebergWriteProto` lets that translation replace the FileIO's own `s3.sse.*`
properties, which `HadoopFileIO` ignores. `usesS3ACredentialAdapter` decides when the proto names
`HadoopS3ACredentialProviderAdapter` as `s3.comet.credential.provider.class`: when the FileIO's
Hadoop configuration sets `fs.s3a.aws.credentials.provider` explicitly and the FileIO properties
name no provider class of their own. The adapter then runs that same S3A list on the executor, and
`s3aCredentialAdapterProperties` forwards the explicit `fs.s3a.*` settings and the
`hadoop.security.credential.*` and `hadoop.security.credstore.*` settings its providers read. The gate and
`buildIcebergWriteProto` call the same functions on the same configuration, so they cannot
disagree. On the FileIO side, `IgnoredS3FileIOProperties` ignores
`S3FileIO`'s multipart, staging-directory, retry, delete-batching and client-preload settings.
`s3.delete-enabled` is admitted only when it is `true`, because a failed native write task deletes
its files, which `S3FileIO` keeps when deletes are disabled. Keep those
allowlists aligned when adding storage support. Reaching
`FileIOBuilder.with_prop` is not proof of support: the builder accepts unknown properties and the
backend ignores them. A fallback reason must contain property names only, never values.

### Rust to JVM: the task payload

Each task emits exactly one batch with one row and two `BINARY` columns (`build_output_schema`):

1. The task's `DataFile`s encoded as an Iceberg v2 data manifest, written by iceberg-rust's
   `ManifestWriter` into an in-process `memory:` `FileIO`. A task that wrote no files sends a
   manifest with no entries.
2. Every location the task's writers were handed (`encode_locations`: a big-endian count, then a
   length-prefixed UTF-8 string per location).

`CometIcebergWriteExec.doExecute` then, per task:

1. takes cleanup ownership of the locations from column 2 (see below)
2. decodes the manifest with Iceberg's own `ManifestFiles.read` (`decodeManifestToDataFiles`).
   The transport manifest has no `first_row_id`, so the decoded files carry none, and on a
   format-version 3 table the commit assigns their row ids as it does for iceberg-java's files.
3. rebuilds each `DataFile`'s metrics with iceberg-java's `ParquetUtil.footerMetrics` and
   `MetricsConfig.forTable`, reading each written file's footer (`rebuildDataFilesWithJavaMetrics`).
   Only float/double NaN counts and bounds are carried over from the native writer, because the
   footer does not have them.
4. stamps the write's sort order id, which iceberg-rust does not set
5. builds a genuine `SparkWrite$TaskCommit` reflectively, reports Spark output metrics the way
   iceberg-java's `TaskCommit` does, and serializes it as the commit message

Rebuilding metrics on the JVM is the main reason manifest parity holds: metrics modes, truncation,
the inferred-column cap and list/map bounds suppression are decided by iceberg-java's code. When
touching the native writer, do not try to make iceberg-rust's own metrics authoritative; the JVM
discards them. The price is reading each written file's footer back from storage, two small reads
per file.

## Failure Handling and Cleanup Ownership

A failed attempt must leave no data files behind, as iceberg-java's `DataWriter.abort()` does, and a
failed job must not commit anything. Cleanup must never have an ownership gap. During the handoff,
the native guard intentionally stays armed after the JVM takes the locations and is disarmed only
when the JVM polls the output stream to EOF:

| Phase                                                               | Owner                        | Mechanism                                                                                                                                       |
| ------------------------------------------------------------------- | ---------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------- |
| Writing, closing writers, encoding the manifest, building the batch | Rust                         | `TrackingLocationGenerator` records every location. `AbortOnDrop` deletes on error or plan drop and stays armed after yielding the batch.       |
| JVM has recorded locations, before its final EOF poll               | Rust + JVM task              | `WrittenFileCleanup` owns the decoded locations while `AbortOnDrop` is still armed. A failure may make both sides attempt best-effort deletion. |
| After the JVM's EOF poll, until the task succeeds                   | JVM task                     | The EOF poll disarms `AbortOnDrop`; `WrittenFileCleanup` remains registered for the rest of the task.                                           |
| Job failure after some tasks completed                              | Driver (`IcebergCommitExec`) | Calls `BatchWrite.abort` with the completed messages, then deletes their files through the table's `FileIO`.                                    |
| Commit failure                                                      | Iceberg                      | `SparkWrite.abort` on the genuine `TaskCommit` messages, the same as the stock path.                                                            |

The handoff between the first two rows intentionally overlaps: `WrittenFileCleanup` takes the
locations before the final EOF poll, and that poll is the acknowledgement that lets `AbortOnDrop`
disarm. Deleting the same file from both sides during a failure in that narrow window is harmless
because cleanup is best effort. The payload carries the locations separately from the manifest so a
failure decoding the manifest cannot lose the list of files to delete. Cleanup is logged and must
never replace the original exception; anything it misses is unreferenced and reclaimed by Iceberg's
`remove_orphan_files`.

The same planning-time rule applies to failures: a failure that happens because the native side
rejected something the gate admitted is a bug in the gate, even if cleanup works.

## Matching iceberg-java

Changes to the native writer are measured against iceberg-java's output in three tiers, which are
the same tiers the user guide's "accepted divergences" section uses:

1. **Logical content and manifest metadata must match.** Row data, partition values, record
   counts, metrics, spec ids and sort order ids. A difference here outlives the write, because later
   readers prune on it. There are two documented exceptions, both analyzed as unable to change a
   pruning decision.
2. **Physical file layout may differ** where no reader bases a decision on it: footer key-value
   metadata, `created_by`, encodings, compressed bytes, row-group and file roll points, file names
   and fanout file order. Which column chunks carry statistics may differ too: it changes which row
   groups a reader skips, never a query result.
3. **Anything else is a fallback.** If the native writer cannot match tier 1 for some table or
   setting, add a gate rule rather than documenting a new divergence.

A new accepted divergence belongs in the user guide's list with the reasoning for why no reader can
observe it, not only in a code comment.

Useful places to look when checking parity:

- `CometIcebergWriteActionSuite` writes the same data through both writers into sibling tables and
  compares rows, partition paths and the manifest metrics of each data file
  (`manifestMetricsMismatches`).
- iceberg-rust's own code, at the pinned revision. iceberg-rust makes different choices from
  iceberg-java in places that matter to the table's contents. For example, until
  [apache/iceberg-rust#3327](https://github.com/apache/iceberg-rust/pull/3327) it grouped
  partition keys with `OrderedFloat`, which treats `-0.0` and `0.0` as equal
  ([#6138](https://github.com/apache/datafusion-comet/issues/6138)). Check how iceberg-rust
  compares, hashes and renders values, not only what it writes.

### The iceberg-rust pin

`native/Cargo.toml` pins `iceberg` and `iceberg-storage-opendal` to a git revision, not a release.
Some Comet code depends on iceberg-rust behaviour that is not a stable API. For example,
`clustered_write_err` recognizes the clustered writer's unsorted-input error by its message text and
restates it as iceberg-java's error, which applications match on. A pin bump can change file bytes, manifests or partition layout, so treat it as a change to
the writer: run the write suites and the Iceberg Spark tests. The pin policy is tracked in
[#5645](https://github.com/apache/datafusion-comet/issues/5645).

## Testing

| Suite                                                                | What it covers                                                                                                                                                                                                                 |
| -------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `CometIcebergWriteActionSuite`                                       | End-to-end writes through the split plan and the native writer: parity with iceberg-java, row-level DML, partition evolution, file order, cleanup on task and job failure, writes outgrowing the memory pool, AQE re-planning. |
| [`CometIcebergSchedulerFailureSuite`](iceberg-scheduler-failures.md) | Manual multi-host speculation and executor-loss recovery, with scheduler evidence and a manifest-to-storage audit.                                                                                                             |
| `CometIcebergWriteDetectionSuite`                                    | Most eligibility rules, each accepted and declined.                                                                                                                                                                            |
| `CometIcebergSystemFunctionSuite`                                    | Rust-implemented `bucket`, `truncate`, `years`/`months`/`days`/`hours`, which keep a partitioned write's hash distribution and sort in Comet end to end.                                                                       |
| `CometIcebergRewriteActionSuite`                                     | Iceberg's `rewrite_data_files` with the split plan and the native writer.                                                                                                                                                      |
| `IcebergWriteProtoTranslationSuite`                                  | Translation of properties into `IcebergParquetWriteSettings` and the writer mode.                                                                                                                                              |
| Rust tests in `iceberg_write.rs` and in `iceberg_partition_*.rs`     | File rolling on the 1000-row grid, fanout order, clustered input checks, cleanup guard, manifest round trip, memory reservation, partition path rendering, partition values past `chrono`'s calendar.                          |
| Rust tests in `iceberg_dictionary.rs`                                | The per-column dictionary choice against answers recorded from parquet-mr, including columns either side of its cut-off.                                                                                                       |
| `iceberg_dictionary_chooser` benchmark in `native/core/benches`      | The time one partition's dictionary choice takes, over primitive, struct, array, map and nested columns.                                                                                                                       |
| `CometIcebergWriteBenchmark`                                         | The native writer versus iceberg-java for unpartitioned, clustered, fanout and copy-on-write delete writes. It checks each arm's plan before timing it.                                                                        |
| `CometIcebergEndToEndBenchmark`                                      | An Iceberg read, hash repartition and Iceberg write against stock Spark, over primitive, struct, array, map and nested columns. It checks each arm's plan and the rows it wrote before timing it.                              |
| `CometIcebergCompactionBenchmark`                                    | Iceberg's `rewrite_data_files` over three tables of small files under stock Spark and with the native writer reading the native scan over FFI or in its own plan. It checks each arm's plan, read path, rows and files.        |

The Comet suites run against the Iceberg version each Spark profile pins in `spark/pom.xml`: 1.8.1
for Spark 3.5, 1.10.0 for 4.0, and 1.11.0 for 4.1. No Iceberg runtime is published
for Spark 4.2 or 4.3, so both profiles build against the 4.0 runtime (1.10.0).
`icebergAvailable` is false on both, so the Iceberg-backed integration cases cancel there; Spark
4.3 is also compile-only in Stage 1. On Spark 4.2, standalone reflection and protobuf tests still
run. Runtime compatibility and end-to-end verification are tracked in
[#7493](https://github.com/apache/datafusion-comet/issues/7493); a successful Maven run with those
cases canceled is not a Spark 4.2 write integration verdict.
Only the default profile runs on every pull request.
Behaviour that differs between Iceberg versions, such as reflection targets, metrics conventions
and partition path spelling, needs a test that runs on each. When you bump one of these pins, also
re-read how Iceberg's `ParquetWriter` and `Parquet.WriteBuilder` read their Hadoop `Configuration`,
which the `parquet.*` classification test does not cover.

When writing a native-write test:

- **Assert that the native writer ran.** Every fallback is silent to the query, so a passing
  comparison can mean both sides used iceberg-java. Use `assertNativeWriteEngages`, or
  `assertSingleNativeCommit` when the test checks the rows another way. Enable the writer with
  `withNativeEnabled`, which also turns on `localTableScan` so `INSERT ... VALUES` input runs in
  Comet.
- **Compare against iceberg-java, not against expected literals.** Write the same rows through the
  JVM writer into a sibling table and compare.
- **Run plan-shape and transition changes with AQE off as well as on.** The suites run with AQE on
  by default, and several write-path bugs only appeared with it off. Iceberg's own extension tests
  pick AQE on or off at random per session, so a bug that depends on AQE shows up there as
  intermittent.
- **Use enough partitions to catch ordering bugs.** With two partitions, a random order is right
  half the time. The fanout order test uses eight.
- **Check storage state for failure tests**, not only the table: list the files under the data
  location and compare them with what the manifests reference.

The upstream Iceberg Spark tests also run with the native writer and `localTableScan` enabled (see
[Running Iceberg Spark Tests](iceberg-spark-tests.md)). They are a broad regression net, but they do
not assert which writer ran, so a green run is not evidence that the native writer handled a given
test. Each job's summary page counts the writes each writer ran and lists the most common reasons
Comet declined the rest (see
[Which writer ran each Iceberg write](iceberg-spark-tests.md#which-writer-ran-each-iceberg-write)).

## Pitfalls

Each of these has caused a bug on this path:

- **A permissive gate is a failed query.** Anything the native side rejects at execution has to be
  rejected at plan time, using the same interpretation of the input.
- **Dropped settings are silent.** A table, `FileIO` or Hadoop setting the native writer does not
  read produces a successful write that ignores it. Fail closed on unknown settings in every
  namespace that reaches the writer, as the `gs://` path does
  ([#5637](https://github.com/apache/datafusion-comet/issues/5637),
  [#6139](https://github.com/apache/datafusion-comet/issues/6139)).
- **Map iteration order leaks.** It reaches file names, manifest order and read order.
- **Values that compare equal in Rust may not in Java.** Signed zeros and NaN under `OrderedFloat`,
  and string or float rendering in partition paths.
- **iceberg-rust counts NaNs that Parquet never writes.** Its NaN counter reads each struct, list
  and map child whole, with only the child's own validity. So it counts a NaN under a NULL struct,
  under a NULL list or map entry that still points at elements, or outside a sliced list's window.
  `nullif` and `RecordBatch::slice` produce all of these, so `drop_unwritten_values` removes them
  before a batch reaches the writer
  ([#6146](https://github.com/apache/datafusion-comet/issues/6146),
  [#6562](https://github.com/apache/datafusion-comet/issues/6562)).
- **`chrono` stops at year 262142.** A Spark date reaches year 5881580 and a timestamp year 294247,
  and iceberg-java handles all of them. Code that goes through `chrono`, including Arrow's
  `date_part`, panics or returns NULL past that
  ([#6145](https://github.com/apache/datafusion-comet/issues/6145)).
- **Partition evolution leaves `void` fields behind.** A v1 spec keeps a dropped partition field as
  a `void` transform, whose source column may later be dropped from the schema. Resolving the spec
  against the schema then fails. An all-`void` spec is written unpartitioned, and a spec that mixes
  such a field with a live one is declined by the gate, since iceberg-java cannot write it either
  ([#5691](https://github.com/apache/datafusion-comet/issues/5691),
  [#5693](https://github.com/apache/datafusion-comet/issues/5693),
  [#6141](https://github.com/apache/datafusion-comet/issues/6141)).
- **Plan rewrites must keep the write node.** `CometIcebergWriteExec.originalPlan` is the
  `IcebergWriteExec` it replaced. Restoring Spark execution goes through
  [`CometExec.sparkFallback`](adding_a_new_operator.md#restoring-the-spark-operator-sparkfallback),
  which rebuilds that node around the reverted children. Pointing `originalPlan` at the child
  drops the write, and AQE then treats the write as part of that child's stage
  ([#5719](https://github.com/apache/datafusion-comet/issues/5719)).
- **The kill switch must still work.** Code that runs for Iceberg writes has to respect
  `spark.comet.enabled`, so that disabling Comet restores Spark's own plan
  ([#6142](https://github.com/apache/datafusion-comet/issues/6142)).
