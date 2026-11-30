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
import org.apache.spark.sql.comet.CometHashAggregateExec
import org.apache.spark.sql.comet.execution.shuffle.CometShuffleExchangeExec
import org.apache.spark.sql.internal.SQLConf

import org.apache.comet.CometConf

/**
 * Compare a high-cardinality `GROUP BY` with a decimal `AVG` with adaptive partial aggregation
 * disabled and enabled. Use a native release build:
 *
 * {{{
 * make benchmark-org.apache.spark.sql.benchmark.CometSkipPartialAvgBenchmark -- 8388608 5
 * }}}
 *
 * Arguments are rows and iterations. The input is one file, read by one task, with two key
 * layouts: `distinct`, where every key is distinct, and `repeating`, where the first eighth of
 * the rows are distinct and then repeat seven more times, so skipping starts after the first
 * 100,000 rows and shuffles every later row (#6466). Shuffle records and bytes come from an
 * untimed execution.
 */
object CometSkipPartialAvgBenchmark extends CometBenchmarkBase {

  private val query =
    "SELECT sum(a), count(a) FROM (SELECT k, avg(d) a FROM parquetV1Table GROUP BY k)"

  private def cometConf(skip: Boolean): Seq[(String, String)] = Seq(
    CometConf.COMET_ENABLED.key -> "true",
    CometConf.COMET_EXEC_ENABLED.key -> "true",
    CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
    CometConf.COMET_SHUFFLE_MODE.key -> "native",
    CometConf.COMET_EXEC_AGGREGATE_SKIP_PARTIAL_ENABLED.key -> skip.toString)

  private def report(benchmark: Benchmark, layout: String, skip: Boolean): Unit = {
    withSQLConf(cometConf(skip): _*) {
      val plans = capturePlans(spark.sql(query).collect())
      val shuffles = collectAcross(plans) { case e: CometShuffleExchangeExec => e }
      val aggregates = collectAcross(plans) { case a: CometHashAggregateExec => a }
      require(shuffles.nonEmpty && aggregates.nonEmpty, s"Expected a native plan:\n$plans")
      val records = shuffles.map(_.metrics("shuffleRecordsWritten").value).sum
      val bytes = shuffles.map(_.metrics("dataSize").value).sum
      val skipped = aggregates.flatMap(_.metrics.get("skipped_aggregation_rows")).map(_.value).sum
      require(skip || skipped == 0L)
      benchmark.out.println(
        s"layout=$layout, skip=$skip, shuffle records=$records, shuffle bytes=$bytes, " +
          s"rows bypassing partial aggregation=$skipped")
    }
  }

  override def runCometBenchmark(mainArgs: Array[String]): Unit = {
    val rows = mainArgs.headOption.map(_.toLong).getOrElse(1L << 23)
    val iterations = mainArgs.lift(1).map(_.toInt).getOrElse(5)
    require(rows / 8 >= 100000, "rows must be at least 800,000")

    for ((layout, key) <- Seq("distinct" -> "id", "repeating" -> s"id % ${rows / 8}")) {
      withTempPath { dir =>
        withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
          prepareTable(
            dir,
            spark
              .range(0, rows, 1, 1)
              .selectExpr(
                s"$key AS k",
                "CAST(pmod(xxhash64(id), 100000000) / 100 AS DECIMAL(20, 2)) AS d"))
        }
        val expected = withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
          spark.sql(query).collect().toSeq
        }
        val benchmark =
          new Benchmark(s"Decimal AVG, $layout keys", rows, iterations, output = output)
        for (skip <- Seq(false, true)) {
          withSQLConf(cometConf(skip): _*) {
            require(spark.sql(query).collect().toSeq == expected, s"Wrong answer, skip=$skip")
          }
          report(benchmark, layout, skip)
        }
        benchmark.addCase("Spark") { _ =>
          spark.sql(query).noop()
        }
        for (skip <- Seq(false, true)) {
          benchmark.addCase(s"Comet, skip partial ${if (skip) "on" else "off"}") { _ =>
            withSQLConf(cometConf(skip): _*) {
              spark.sql(query).noop()
            }
          }
        }
        benchmark.run()
      }
    }
  }
}
