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

# Comet Benchmarking Guide

To track progress on performance, we regularly run benchmarks derived from TPC-H and TPC-DS.

The benchmarking scripts are contained [here](https://github.com/apache/datafusion-comet/tree/main/benchmarks/tpc).

Data generation scripts are available in the [DataFusion Benchmarks](https://github.com/apache/datafusion-benchmarks) GitHub repository.

## Current Benchmark Results

- [Benchmarks derived from TPC-DS](benchmark-results/tpc-ds): Comet 1.1.0 and 1.2.0 vs. Spark 4.2.0 and 4.1.3 on Parquet tables at SF 1000

## Benchmarking Guides

Available benchmarking guides:

- [Benchmarking on macOS](benchmarking_macos.md)
- [Benchmarking on AWS EC2](benchmarking_aws_ec2)
- [Micro Benchmarking on AWS EC2](benchmarking_micro_ec2.md)
- [TPC-DS Benchmarking with spark-sql-perf](benchmarking_spark_sql_perf.md)

We also have many micro benchmarks that can be run from an IDE located [here](https://github.com/apache/datafusion-comet/tree/main/spark/src/test/scala/org/apache/spark/sql/benchmark).
These can also be run as a suite on a dedicated machine, see
[Micro Benchmarking on AWS EC2](benchmarking_micro_ec2.md). Published results are in
[benchmarks/results/micro](https://github.com/apache/datafusion-comet/tree/main/benchmarks/results/micro).

## MIN/MAX Reader Filtering

`CometMinMaxBenchmark` compares one `MIN(k)` or `MAX(k)` over an `INT` Parquet column with
`spark.comet.exec.aggregate.dynamicFilter.enabled` disabled (`off`) and enabled (`on`). Run it
with a release build; the make target builds and packages the native library:

```shell
make benchmark-org.apache.spark.sql.benchmark.CometMinMaxBenchmark -- \
  1048576 1,4 ascending,descending,random,constant 5 off,on
```

The arguments are total rows, scan partition counts, layouts, minimum measured iterations, and
mode order. The example uses one million rows, one or four files/tasks, and at least five measured iterations per
case. Use `16384 1,4 ascending,descending,random,constant 3 off,on` for a smoke run. The Spark master
is `local[1]` by default; set `COMET_BENCHMARK_MASTER` to change task concurrency and record it
alongside results.

Files use uncompressed Parquet v1 pages with dictionary encoding disabled, so even constant
values reach the row-group size target. Each file has multiple row groups. Ascending input favors
`MIN` and descending input favors `MAX`; the opposite combinations measure overhead when the bound keeps improving. Random input
uses deterministic hashed keys, while constant input measures repeated values. Page-index pruning
and decoder row filtering are disabled to isolate row-group pruning. Only the key is scanned.

Before timing, the suite checks results against Spark, verifies the direct scan/partial aggregate
plan and task count, and requires attachment in every enabled task. It prints scan output rows,
requested data bytes, reader data and metadata bytes, pruned row groups, and attachment counters
from this untimed execution. The timed cases include query planning and result collection, but
exclude data generation and validation.

Repeat with `on,off` to check case-order effects, including JVM warmup and metadata-cache warmth.
Compare elapsed time as well as scan metrics: fewer rows or data bytes do not guarantee a faster
query, especially for small files or when footer inspection and scheduling dominate. Record the
Comet revision, build flags, Spark/JDK versions, machine, master, arguments, and both mode orders
with any reported results. See [MIN/MAX reader filtering](../user-guide/latest/tuning/operators.md#minmax-reader-filtering)
for supported plans and fallback limits.

## Nested Take Compaction

The Rust benchmark evaluates Comet's map or array extraction in a DataFusion projection.
A full sort by `id DESC` retains the projected nested payload. It uses one partition,
8,192 rows per batch, a 16 MiB spill-merge reservation, and uncompressed Arrow IPC spill files.
Batches use distinct IDs and reuse the nested input buffers.

On Unix, run the diagnostic from `native/` before collecting timings:

```shell
cargo bench --locked -p datafusion-comet-spark-expr --bench nested_compaction_query -- --case map-75 128 10 12 --check
cargo bench --locked -p datafusion-comet-spark-expr --bench nested_compaction_query -- --case map-75 128 10 12
```

Cargo includes this runner in the default benchmark selection and in matching wildcard
selections. In benchmark mode, a bare filter matching a fixture runs that fixture, and no filter
runs `map-75`. The runner skips unrelated filters and bare filters accompanied by options for
other harnesses, such as `--exact` or `--save-baseline`. Use the named benchmark target with
`--case` or `--check` to request this runner explicitly. Both forms reject unknown fixtures and
unsupported options. The legacy positional form with a budget still works.

`--list` exits without querying. A Cargo test invocation with no arguments or a single filter
also exits without querying. To time a fixture by invoking the executable directly, pass
`--case`. `--test` runs the diagnostic for the selected fixture. Workspace-wide runs can also
launch libtest harnesses, which reject Criterion options such as `--save-baseline`.

The values after `--case` are the fixture, DataFusion memory budget in MiB, measured samples, and batches.
`map-75` looks up key 1 in non-null maps with two 128-element array values and about 75% missing
keys. Use `map-0`, `map-25`, or another percentage to vary the hit rate. The array fixtures are
`list-short`, `list-empty`, `list-deep`, `list-string`, `list-boolean`, `list-uniform`, and
`list-flat`. Additional fixed-seed (`7145`) cases cover randomized keys (`map-random-75`),
randomized selected lengths around the 4× boundary (`map-random-boundary`), randomized short
lengths (`list-random-length`), parent nulls (`map-parent-null`, `list-parent-null`), child nulls
(`list-child-null`), and struct/list payloads (`list-struct`). Each policy receives the same
input for a given case. Set `COMET_BENCH_SPILL_DIR` to an existing directory on the filesystem
you want to measure, or use the system temporary directory.

The diagnostic compares the projection to an independent selection of fixture positions with
Arrow take and checks every sorted row. `raw_take_payload_capacity_bytes` measures the raw payload
for one batch. `projection_payload_capacity_bytes` measures retained payload across
`projected_batches` and counts shared buffers once. Both exclude the ID column. Use a batch count
of `1` to compare raw and retained capacity for the same number of rows.

For timing, each sample creates a new sort and pool, drains the output, and shuts down the query's
runtime.
The first three runs warm up the process. CSV output includes wall time, whole-process CPU time,
pool reservation peak, spill files, and serialized IPC bytes written.

To measure peak live bytes requested through Rust's allocator, rebuild and rerun with
`COMET_BENCH_TRACK_ALLOCATIONS=1`. The allocation baseline includes the open fixture. Compute
the query's incremental peak as the peak minus that baseline. Keep these instrumented runs
separate from timing runs. Allocation accounting excludes RSS, direct C allocations, allocator
rounding, and any transient copies internal to a system realloc. The disabled build uses
zeros in the allocation columns and marks `allocation_tracking=false`.

First find a budget with no spills and one with spills that still completes. Include the
transition between them when comparing threshold builds. Hold each case's size and budgets
fixed across builds, use alternating process order, and record every sample. Build each policy
locally and save its executable. If the checkouts share a Cargo target directory, rebuild
`datafusion-comet-spark-expr` when switching checkouts so the cached runner matches the source.
For example, compare 2×, 4×, and 8× plus 64 bytes with `--case map-50 80 10 12`.
Run the same case with `--check` for each build before collecting timings. Build with
`COMET_BENCH_TRACK_ALLOCATIONS` unset for the timing comparison, and record the spill filesystem
along with the build and machine details.

For Spark SQL measurements, run one off-heap budget per process:

```shell
COMET_BENCHMARK_OFFHEAP=128m make benchmark-org.apache.spark.sql.benchmark.CometNestedCompactionBenchmark -- map-75 12 10
```

The Spark runner also supports `map-0`, `list-short`, and `list-empty`. It compares ordered
results with Spark and checks that Comet evaluates extraction in Rust below a full sort in one
partition without a shuffle.

The Spark query sorts by `payload NULLS FIRST, id` to keep extraction below the sort, so it
compares the extracted arrays. The Rust benchmark sorts by `id DESC` and carries the payload
without comparing it. These workloads differ, so do not directly compare their CPU or spill
results. The Spark timings include the Parquet scan, query execution and the noop write sink.
Spark and DataFusion enforce different memory budgets, so calibrate Spark's budgets from its
own spill counters.

```{toctree}
:hidden:

benchmark-results/tpc-ds
benchmarking_macos
benchmarking_aws_ec2
benchmarking_micro_ec2
benchmarking_spark_sql_perf
```
