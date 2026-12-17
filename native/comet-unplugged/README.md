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

# comet-unplugged

comet-unplugged runs Spark SQL on [Apache DataFusion Ballista], without Spark or a JVM. It is Ballista's
scheduler and executor with a Spark SQL session: the Spark SQL dialect, the Spark functions of
[datafusion-spark] in place of DataFusion's functions of the same names, and Spark 4's defaults for
null ordering and ANSI mode.

It is experimental, and it is Comet unplugged from Spark: not the Comet Spark plugin. The plugin runs inside Spark and keeps Spark's
results. comet-unplugged only approximates Spark's semantics, as far as datafusion-spark and DataFusion
implement them, and gives no compatibility guarantee. In exchange, an executor is one process with
one memory pool, where an executor running Spark with Comet needs JVM heap, off-heap memory for
Comet and Spark's memory overhead. Choose the plugin when results must match Spark, and
comet-unplugged when faster and cheaper execution matters more.

[Apache DataFusion Ballista]: https://datafusion.apache.org/ballista/
[datafusion-spark]: https://github.com/apache/datafusion-spark

## Building

comet-unplugged is a Cargo workspace of its own, and depends on no other Comet crate:

```shell
cd native/comet-unplugged
cargo build --release
```

## Running

Start a scheduler and one or more executors. They take the same options as Ballista's
`ballista-scheduler` and `ballista-executor` (see `--help`):

```shell
target/release/comet-scheduler
target/release/comet-executor --scheduler-host localhost
```

Run SQL with `comet-sql`, from `--command`, `--file` or stdin:

```shell
target/release/comet-sql --scheduler df://localhost:50050 \
  -c "CREATE EXTERNAL TABLE t STORED AS PARQUET LOCATION '/data/t'" \
  -c "SELECT concat(a, b), count(*) FROM t GROUP BY 1"
```

Without `--scheduler`, `comet-sql` starts a scheduler and an executor in its own process.

A Rust application gets the same session from `comet_unplugged::remote` or `comet_unplugged::standalone`.

## Testing against Spark's answers

The `sqllogictests` test runs Comet's SQL file tests (`spark/src/test/resources/sql-tests`) with Spark's answers,
which `CometSqlFileTestSuite` records as sqllogictest files in `tests/slt` (see the
[SQL file tests guide](../../docs/source/contributor-guide/sql-file-tests.md)). CI records them on every run and
reports how many records pass in the job summary. The files are not in the repository: record them first to run the
test locally.

```shell
cargo test --test sqllogictests                              # every file, with each file's passing records
cargo test --test sqllogictests -- string/                   # files whose path contains string/, with each failure
COMET_UNPLUGGED_SLT_VERBOSE=1 cargo test --test sqllogictests # the first line of every failure
```

The test fails only when a file can't be parsed or run, not when a record gives other results than Spark. The runner
applies the Spark settings it has an equivalent for (ANSI mode, the session time zone and
`spark.sql.mapKeyDedupPolicy`) and ignores the others, and runs `CREATE TABLE ... USING <format>` as a memory table.

## Differences from Spark

- Tables are registered with DataFusion's `CREATE EXTERNAL TABLE`. Spark's `CREATE TABLE ... USING` is
  not supported, and there is no Hive metastore or other catalog.
- Type coercion and casts are DataFusion's where datafusion-spark does not yet implement Spark's.
- Functions that datafusion-spark does not implement are DataFusion's, when DataFusion has a function
  of that name.
- Settings are DataFusion's and Ballista's (`SET datafusion.execution.enable_ansi_mode = false`), plus
  the `spark.*` options of datafusion-spark. Spark's own settings, such as `spark.sql.ansi.enabled`, are
  not recognized.
