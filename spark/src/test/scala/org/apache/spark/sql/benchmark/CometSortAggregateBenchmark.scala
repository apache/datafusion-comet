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

package org.apache.spark.sql.benchmark

import org.apache.spark.benchmark.Benchmark

import org.apache.comet.CometConf

/**
 * Benchmark of native sort aggregates with and without the sort on their grouping keys that Spark
 * puts below them (`spark.comet.exec.sortAggregate.dropInputSort.enabled`). A string `min` or
 * `max` makes Spark plan a sort aggregate.
 *
 * To run this benchmark:
 * {{{
 *   SPARK_GENERATE_BENCHMARK_FILES=1 make \
 *     benchmark-org.apache.spark.sql.benchmark.CometSortAggregateBenchmark
 * }}}
 * Results will be written to "spark/benchmarks/CometSortAggregateBenchmark-**results.txt".
 */
object CometSortAggregateBenchmark extends CometBenchmarkBase {

  private def runQuery(name: String, rows: Long, query: String): Unit = {
    val benchmark = new Benchmark(name, rows, output = output)
    val comet = Seq(
      CometConf.COMET_ENABLED.key -> "true",
      CometConf.COMET_EXEC_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_ENABLED.key -> "true")

    benchmark.addCase("Spark") { _ =>
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        spark.sql(query).noop()
      }
    }
    Seq("false" -> "Comet, input sort", "true" -> "Comet, no input sort").foreach {
      case (drop, label) =>
        benchmark.addCase(label) { _ =>
          withSQLConf(
            comet :+ (CometConf.COMET_EXEC_SORT_AGGREGATE_DROP_INPUT_SORT_ENABLED.key -> drop): _*) {
            spark.sql(query).noop()
          }
        }
    }
    benchmark.run()
  }

  override def runCometBenchmark(mainArgs: Array[String]): Unit = {
    val values = 8 * 1024 * 1024
    runBenchmarkWithTable("Sort aggregate input sort", values) { v =>
      withTempPath { dir =>
        withTempTable("parquetV1Table") {
          prepareTable(
            dir,
            spark.sql(s"""
              SELECT
                CAST(abs(value) % 1000 AS INT) AS keys_1k,
                CAST(abs(value) % 10000 AS INT) AS keys_10k,
                CAST(abs(value) % 100000 AS INT) AS keys_100k,
                CAST(abs(value) % 1000000 AS INT) AS keys_1m,
                CONCAT('key-', CAST(abs(value) % 10000 AS STRING)) AS str_keys_10k,
                CAST(abs(value) % 10 AS INT) AS mk_a,
                CONCAT('b-', CAST(CAST(abs(value) / 10 AS BIGINT) % 30 AS STRING)) AS mk_b,
                CAST(CAST(abs(value) / 300 AS BIGINT) % 37 AS INT) AS mk_c,
                CONCAT('payload-', CAST((value * 7919) % 100003 AS STRING), '-', REPEAT('x', 16))
                  AS s
              FROM $tbl
            """))
          // About 8,400, 840, 84 and 8 rows per group.
          Seq("keys_1k", "keys_10k", "keys_100k", "keys_1m").foreach { key =>
            runQuery(
              s"string min/max, GROUP BY $key",
              v.toLong,
              s"SELECT $key, min(s), max(s) FROM parquetV1Table GROUP BY $key")
          }
          // A string key, which costs more to sort, and three keys, as in apache/datafusion-comet#7146.
          runQuery(
            "string min/max, GROUP BY a string key (10,000 groups)",
            v.toLong,
            "SELECT str_keys_10k, min(s), max(s) FROM parquetV1Table GROUP BY str_keys_10k")
          runQuery(
            "string min/max, GROUP BY three keys (11,100 groups)",
            v.toLong,
            "SELECT mk_a, mk_b, mk_c, min(s), max(s) FROM parquetV1Table GROUP BY mk_a, mk_b, mk_c")
        }
      }
    }
  }
}
