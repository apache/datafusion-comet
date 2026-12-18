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

# Comet Roadmap

Comet is an open-source project and contributors are welcome to work on any issues at any time, but we find it
helpful to have a roadmap for some of the major items that require coordination between contributors.

## Window Expressions

Comet runs window operators by default (`spark.comet.exec.window.enabled`). The ranking functions (`rank`, `dense_rank`,
`row_number`, `percent_rank`, `cume_dist`, `ntile`), value functions (`lag`, `lead`, `nth_value`, `first_value`,
`last_value`), and the `count`, `min`, `max`, `sum`, and `avg` aggregates are accelerated. Remaining work is to close
the gaps that still fall back to Spark: statistical aggregates (`stddev`, `variance`, `corr`, `covar`) as window
functions, `RANGE` frames with explicit decimal offsets ([#4834]), `first_value` / `last_value` on `RANGE` frames with a
literal offset ([#4835]), and non-literal `lag` / `lead` default values ([#4268]). See the
[window function compatibility guide](../user-guide/latest/compatibility/operators.md) for the complete list of
supported functions, frames, and fallback cases.

[#4268]: https://github.com/apache/datafusion-comet/issues/4268
[#4834]: https://github.com/apache/datafusion-comet/issues/4834
[#4835]: https://github.com/apache/datafusion-comet/issues/4835

## Rust Lambda Evaluation

Spark supports higher-order functions on arrays and maps that take a lambda, including `transform`, `exists`,
`forall`, `aggregate`, `zip_with`, `map_filter`, and `map_zip_with`. Comet evaluates most of these through a JVM
codegen-dispatch bridge (`CometScalaUDF`, `CometBatchKernelCodegen`) instead of falling back to Spark, but the
lambda body is still interpreted row-at-a-time on the JVM rather than in DataFusion. Comet already uses
DataFusion's `array_filter` and `array_any_match` for eligible one-parameter `filter` and `exists` lambdas
(see [Expression Tuning](../user-guide/latest/tuning/expressions.md#lambdas-and-higher-order-functions)).
The remaining work is to extend Rust evaluation to more lambda bodies and to the other higher-order
functions, such as `transform` through DataFusion's `array_transform`, where their semantics are
Spark-compatible.

## Native Coverage for Codegen-Dispatched Expressions

Beyond lambda bodies, a number of built-in Spark scalar expressions (some regular expression, JSON, and datetime
functions, for example) route through the same JVM codegen-dispatch bridge by default, either because their native
DataFusion or `datafusion-spark` implementation has known semantic differences from Spark, or because no native
implementation exists yet. The [expression reference] records which expressions are codegen-dispatched today. The bridge
covers only scalar expressions, so an aggregate function with no Spark-compatible native implementation falls back to
Spark instead. The goal is for as many Spark built-in expressions as possible to run in Rust by default, with results
identical to Spark, which removes JVM round-trips beyond those the lambda work above addresses. The priority order and
progress are tracked in [#7300].

[expression reference]: ../user-guide/latest/expressions.md
[#7300]: https://github.com/apache/datafusion-comet/issues/7300

## Iceberg Table Format V3 Support

Comet's native Iceberg scans read V3 tables, including encrypted tables ([#4991]) and tables with deletion vectors
([#5853]). We want to add the remaining V3 features so that these scans don't fall back to Spark: column default values
and the new V3 types (`variant`, `geometry`, `geography`, and `unknown`). Native Iceberg writes also fall back for
writes that carry row lineage columns. The work is tracked in [#3376], and upstream `iceberg-rust` support in
[iceberg-rust #2411]. Native Iceberg scans read HDFS-backed tables through iceberg-rust's experimental `hdfs-native`
backend, but fall back to Spark on clusters with Kerberos, because that backend cannot authenticate with delegation
tokens yet.

[#3376]: https://github.com/apache/datafusion-comet/issues/3376
[#4991]: https://github.com/apache/datafusion-comet/pull/4991
[#5853]: https://github.com/apache/datafusion-comet/pull/5853
[iceberg-rust #2411]: https://github.com/apache/iceberg-rust/issues/2411

## TPC-H and TPC-DS Performance

We publish per-query [TPC-DS] results with each release. In the 1.2.0 results, Comet ran all 103 queries 2.0x faster
than Spark. Increasing the speedup further and closing the remaining per-query gaps is an ongoing focus, tracked under
[#2004] (TPC-H) and [#2551] (TPC-DS). At larger scale, [#7864] tracks closing the gap with the fastest Spark
accelerators on 10 TB TPC-DS runs, covering plans, joins, memory, and scan tasks.

[TPC-DS]: benchmark-results/tpc-ds.md
[#2004]: https://github.com/apache/datafusion-comet/issues/2004
[#2551]: https://github.com/apache/datafusion-comet/issues/2551
[#7864]: https://github.com/apache/datafusion-comet/issues/7864

## Native Scan I/O on Object Stores

Native Parquet, Delta, and Iceberg scans can spend much of their time waiting on storage such as S3. [#7859] tracks
measuring that wait and then reducing it, for example by reading the next row group ahead while the current one is
decoded. Each change is measured on its own against TPC-DS in S3, so that its effect can be attributed.

[#7859]: https://github.com/apache/datafusion-comet/issues/7859

## Upstream Work in DataFusion

A growing number of Spark-compatible expressions live in the `datafusion-spark` crate in the core DataFusion repository.
Comet is migrating its expression implementations to that crate so that they can be shared by other DataFusion-based
projects, and has wired up the functions that crate provides ([#4150]). Improvements to core DataFusion operators
(joins, aggregates, window) made in support of Comet also benefit the wider ecosystem.

[#4150]: https://github.com/apache/datafusion-comet/issues/4150

## Spillable Hash Join

With `spark.comet.exec.hashJoin.spill.enabled`, Comet's shuffled hash join spills its build side to disk when it does
not fit in memory ([#2545]), as described in [Spilling Shuffled Hash Join](spilling-hash-join-design.md). The next step
is to measure
`spark.comet.exec.forceShuffledHashJoin` at realistic memory sizes, to decide whether Comet can replace sort-merge
joins with hash joins by default. A design for spilling in DataFusion's `HashJoinExec` is proposed upstream in
[datafusion #24768].

[#2545]: https://github.com/apache/datafusion-comet/issues/2545
[datafusion #24768]: https://github.com/apache/datafusion/issues/24768

## UDF Support

Comet dispatches scalar `ScalaUDF` expressions, from Scala or Java, through a JVM codegen bridge (`CometScalaUDF`)
instead of falling back to Spark. Comet also has experimental support, disabled by default, for three other kinds of
UDF: the `mapInArrow` and `mapInPandas` Python APIs ([#4234]), Spark 4.1+ scalar `@arrow_udf` Python functions run in
Rust through PyO3 ([#6130]), and scalar UDFs written in Rust and loaded from a shared library ([#4459]). Aggregate UDFs,
table UDFs and generators, Hive `GenericUDF` and `SimpleUDF`, and Python `@udf` and `@pandas_udf` functions still fall
back to Spark. Covering these remaining categories will reduce fallbacks further and allow more queries to run end to
end in Comet.

[#4234]: https://github.com/apache/datafusion-comet/pull/4234
[#4459]: https://github.com/apache/datafusion-comet/pull/4459
[#6130]: https://github.com/apache/datafusion-comet/pull/6130

## Memory Management Improvements

Comet coordinates memory between the JVM and native Rust execution through a custom memory pool. Improving
memory accounting, reservation strategies, and spill integration will reduce out-of-memory errors and allow
Comet to make better use of available resources, especially in multi-query and multi-task environments.

## Native Parquet Writes

Comet has experimental support for native Parquet writes via `InsertIntoHadoopFsRelationCommand`, currently
disabled by default. The goal is to reach correctness and performance parity with Spark's writer so it can be
enabled by default ([#1625]).

[#1625]: https://github.com/apache/datafusion-comet/issues/1625

## Iceberg Table Writes

Comet can write Iceberg tables in Rust, controlled by one setting, `spark.comet.write.iceberg.enabled`, which is off by
default. Comet splits Spark's Iceberg V2 write operator into separate writer and committer operators, so the query
feeding the write becomes visible to AQE and to Comet's columnar rules ([#4658]), and delegates each task's Parquet
write to `iceberg-rust` when the write passes an eligibility check ([#5361]); writes that don't pass keep Iceberg Java's
writer. Merge-on-read writes keep Spark's write operator until the native writer can write them ([#6240]). The remaining
work toward the original goal of [#4322], an ETL job that runs end to end in native code, is tracked in [#5649]:
correctness fixes, failure handling that matches Iceberg Java, broader coverage, and enabling the setting by default
([#5644], planned for 1.3.0 in [#7293]). See [Iceberg Writes](iceberg-writes.md) for how the write path works.

[#4322]: https://github.com/apache/datafusion-comet/issues/4322
[#4658]: https://github.com/apache/datafusion-comet/pull/4658
[#5361]: https://github.com/apache/datafusion-comet/pull/5361
[#5644]: https://github.com/apache/datafusion-comet/issues/5644
[#5649]: https://github.com/apache/datafusion-comet/issues/5649
[#6240]: https://github.com/apache/datafusion-comet/issues/6240
[#7293]: https://github.com/apache/datafusion-comet/issues/7293

## Delta Lake Support

Comet can run DSv1 Delta Lake scans through its native Parquet reader, applying deletion vectors inside the scan
([#5365]). delta-spark plans the scan, and the support ships as an opt-in contrib module that no release publishes yet.
See [Delta Lake](../user-guide/latest/delta.md). It builds on the plugin boundary for out-of-tree scan modules ([#4700],
[#4952]). A full native Delta scan built on `delta-kernel-rs` ([#4366]) was closed without being merged. Generalizing
Comet's scan-side APIs so that Delta and other data sources can plug in more easily is tracked as a Table Provider API
abstraction ([#4706]).

[#4366]: https://github.com/apache/datafusion-comet/pull/4366
[#4700]: https://github.com/apache/datafusion-comet/pull/4700
[#4706]: https://github.com/apache/datafusion-comet/issues/4706
[#4952]: https://github.com/apache/datafusion-comet/pull/4952
[#5365]: https://github.com/apache/datafusion-comet/pull/5365

## Lance and Vortex Scans

Lance and Vortex scans run through their own Spark readers today. Native Lance reads ([#4632]) and native Vortex reads
([#6070]) are proposed as contrib modules, following the same pattern as Delta: the format's Spark connector plans the
scan, and a Rust reader in the contrib module produces Arrow batches for the Comet operators above it. A Lance build
gate has landed ([#5728]).

[#4632]: https://github.com/apache/datafusion-comet/issues/4632
[#5728]: https://github.com/apache/datafusion-comet/pull/5728
[#6070]: https://github.com/apache/datafusion-comet/issues/6070

## Variant Support

Comet's native Parquet scan can read top-level `variant` columns as whole values. [#5438] tracks extending `variant`
support across scans, expressions, and the transfer of `variant` values between the JVM and Rust, including faster
whole-value reads and Rust implementations of the `variant` expressions.

[#5438]: https://github.com/apache/datafusion-comet/issues/5438

## Spark 4.3 Support

Spark 4.3.0 has been released. [#7519] tracks adding support for it in stages: the build profile and shims, Comet's own
test suites, Spark's SQL tests, and finally promotion from experimental to supported.

[#7519]: https://github.com/apache/datafusion-comet/issues/7519
