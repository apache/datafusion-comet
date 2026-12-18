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

## Spark Connect

`comet-connect` serves the [Spark Connect] protocol of Spark 4.1, so PySpark and other Spark Connect
clients can run queries on a `comet-scheduler`:

```shell
target/release/comet-connect --scheduler df://localhost:50050
```

Without `--scheduler`, queries run on DataFusion in the `comet-connect` process, without Ballista.
Clients connect to port 15002, Spark's default:

```python
from pyspark.sql import SparkSession
spark = SparkSession.builder.remote("sc://localhost:15002").getOrCreate()
spark.read.parquet("/data/t").groupBy("a").count().show()
```

The pure client package, `pyspark-client`, is enough: it needs no JVM. `tests/pyspark/smoke.py`
runs a set of DataFrame and SQL operations against a server, and `tests/pyspark/parity.sh` runs
PySpark's own Spark Connect test suites against one. The suites of PySpark 4.1 need pandas 2: some
of their helpers do not import with pandas 3.

It is a proof of concept. It supports `spark.sql`, reading Parquet, CSV and JSON files and tables,
`createDataFrame`, schemas given as DDL strings, temporary views, and the common DataFrame
operations: `select`, `filter`, `withColumn`, `groupBy` with `agg`, `rollup` and `cube`, `join`,
`lateralJoin`, `union`, `intersect`, `subtract`, `distinct`, `dropDuplicates`, `orderBy`, `limit`,
`show`, `printSchema`, `explain` and `spark.conf`. It supports window functions, scalar, `EXISTS`
and `IN` subqueries of DataFrames, and the generators `explode`, `posexplode`, `inline`, their
`_outer` forms and `stack`, in `select`, `spark.tvf` and SQL. It supports `sample`, `unpivot`,
`to`, and `df.stat`'s `corr`, `cov`, `crosstab` and `approxQuantile`.

`df.write` writes Parquet, CSV and JSON files, partitioned or not, with Spark's save modes.
`saveAsTable` and `writeTo` create managed tables, whose files are under `spark.sql.warehouse.dir`
(`spark-warehouse` in the server's working directory), and `insertInto` appends to or overwrites a
table. Tables are registered with the session that created them: they are not kept in a metastore.
Reading a directory finds its `key=value` partition directories, as Spark does, and a schema given
to the reader replaces the inferred one.

`spark.catalog` lists and looks up databases, tables, columns and functions, drops temporary views,
and creates a table from a path. Its caching calls do nothing. It does not support:

- Python UDFs, pandas UDFs, `mapInPandas` and `applyInPandas`.
- `pivot`, `observe`, streaming, ML and artifacts, and writing ORC, text or JDBC.
- Generators in a `LATERAL` join in SQL (`FROM t, LATERAL explode(t.a)`). They work in
  `DataFrame.lateralJoin`.
- `avg` over a sliding window frame, which datafusion-spark's `avg` does not support yet.
- Two output columns with the same name, such as `select(rand(1), rand(1))`, which DataFusion
  does not allow.
- Reattaching to an operation after the connection breaks.

Results are computed by DataFusion. SQL is parsed with Spark's rules for literal types and column
names, so `SELECT 1` is an `int` named `1`, but functions are resolved by name, with the Spark
functions of datafusion-spark first, and types are coerced by DataFusion's rules, not Spark's.
`rand` and `randn` with a seed repeat their values on every run, but not Spark's values, and
`sample` keeps a different set of rows than Spark does for the same seed.

[Spark Connect]: https://spark.apache.org/docs/latest/spark-connect-overview.html

## Differences from Spark

- Tables are registered with DataFusion's `CREATE EXTERNAL TABLE`. Spark's `CREATE TABLE ... USING` is
  not supported, and there is no Hive metastore or other catalog.
- Type coercion and casts are DataFusion's where datafusion-spark does not yet implement Spark's.
- Functions that datafusion-spark does not implement are DataFusion's, when DataFusion has a function
  of that name.
- DataFusion's other names for a function that datafusion-spark implements are not available, such as
  `array_has` and `list_has` for `array_contains`, or `datetrunc` for `date_trunc`.
- Settings are DataFusion's and Ballista's (`SET datafusion.execution.enable_ansi_mode = false`), plus
  the `spark.*` options of datafusion-spark. Spark's own settings, such as `spark.sql.ansi.enabled`, are
  not recognized.
