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

## Map lookup dispatch

`CometCodegenDispatchBenchmark --map-lookups` compares the JVM codegen dispatcher, a Spark
projection over a Comet scan, and pure Spark. It checks results and the executing lookup route
for `m[k]` and `element_at(m, k)` over persisted DOUBLE and STRUCT keys, 4- and 64-entry
maps, and lookup-only and mixed projections.

Use a supported `JAVA_HOME` for the selected Spark profile. For an answer and route check through
the Make entry point, run:

```shell
make benchmark-org.apache.spark.sql.benchmark.CometCodegenDispatchBenchmark PROFILES=-Pspark-4.1 -- --map-lookups --check-only
```

Use bare benchmark flags after `--` with Make. GNU Make treats selectors such as `--case=…` and
`--first-use=…` as variable assignments. To select a case or measure first use, run this block
from the repository root. It reuses one release build and launches a separate JVM for each
invocation:

```shell
make release PROFILES=-Pspark-4.1
comet_bench_opts=$(make -s print-benchmark-args BENCH_HEAP=4g PROFILES=-Pspark-4.1 | sed -n 's/^MAVEN_OPTS=//p')
export COMET_CONF_DIR="$PWD/conf"

run_map_lookup_benchmark() (
  cd spark &&
    ../mvnw exec:exec -Pspark-4.1 -Dexec.classpathScope=test \
      -Dexec.executable="$JAVA_HOME/bin/java" \
      -Dexec.args="$comet_bench_opts -classpath %classpath org.apache.spark.sql.benchmark.CometCodegenDispatchBenchmark --map-lookups $*"
)

run_map_lookup_benchmark --case=get_map_value-double-4-lookup --check-only
for arm in dispatch fallback spark; do
  run_map_lookup_benchmark --case=get_map_value-double-4-lookup "--first-use=$arm"
done
```

The check-only run prints `PASS map answers/routes` for the selected case at 1,024 and 65,536 rows,
once per arm and row count. Each first-use JVM prints two `FIRST_USE` lines with the selected
`case` and `arm` and `run=1` and `run=2` for the first and second executions. It then validates all
three arms at 1,024 rows. Check-only and first-use runs produce no warmed timing tables.

Case IDs combine
`get_map_value` or `element_at`, `double` or `struct`, `4` or `64`, and `lookup` or `mixed`.
For first use, the harness warms common machinery on an unrelated regex and verifies that the
regex dispatched before timing the two lookup executions.
Discard measurements from failed runs. Spark's source cache is shared within each JVM.
Wall time, JVM-wide Spark compilation metrics, and task kernel initializations measure different
costs. The timing difference between the two executions also includes effects from I/O,
class loading, JIT compilation, and scheduling.

For warmed timing, call `run_map_lookup_benchmark` with no additional flags for the full matrix
or with only `--case=get_map_value-double-4-lookup` to time that case. Warmed tables use 1,024 and
65,536 rows, two seconds of untimed warmup and at least two seconds of timing per arm, with a
repeated dispatcher-off baseline to show drift. The harness reports individual samples and
creates new tasks for each query. Map generation runs outside the timed queries, which include
planning, the Parquet scan, projection, and the noop sink.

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

```{toctree}
:hidden:

benchmark-results/tpc-ds
benchmarking_macos
benchmarking_aws_ec2
benchmarking_micro_ec2
benchmarking_spark_sql_perf
```
