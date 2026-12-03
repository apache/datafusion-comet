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

import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets

import org.apache.spark.benchmark.Benchmark
import org.apache.spark.sql.{CometTestBase, SparkSession}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, AQEShuffleReadExec, ShuffleQueryStageExec}
import org.apache.spark.sql.internal.SQLConf

import org.apache.comet.CometConf

class CometBenchmarkBaseSuite extends CometTestBase {

  test("checkCometPlan executes df's own plan and inspects the finalized AQE plan") {
    withSQLConf(
      CometConf.COMET_ENABLED.key -> "false",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.SHUFFLE_PARTITIONS.key -> "4") {
      withTempView("aqe_bench_t") {
        spark
          .range(4096)
          .selectExpr("id % 10 AS k", "id AS v")
          .createOrReplaceTempView("aqe_bench_t")

        val query = "SELECT k, sum(v) FROM aqe_bench_t GROUP BY k"

        val testSpark: SparkSession = spark
        val runner = new CometBenchmarkBase {
          override def getSparkSession: SparkSession = testSpark
          override def runCometBenchmark(args: Array[String]): Unit = {}
        }
        import runner.DatasetToBenchmark

        // Confirm df.noop() leaves df's own AdaptiveSparkPlanExec unfinalized.
        val noopDf = spark.sql(query)
        noopDf.noop()
        val noopPlan = noopDf.queryExecution.executedPlan.asInstanceOf[AdaptiveSparkPlanExec]
        assert(!noopPlan.isFinalPlan)

        val out = new ByteArrayOutputStream()
        val benchmark = new Benchmark("aqe-plan-check", 4096L, output = Some(out))
        val executedPlan =
          runner.checkCometPlan(benchmark, query, Seq(CometConf.COMET_ENABLED.key -> "false"))

        val adaptive = executedPlan.asInstanceOf[AdaptiveSparkPlanExec]
        assert(adaptive.isFinalPlan)
        assert(collect(adaptive) { case s: ShuffleQueryStageExec => s }.nonEmpty)
        assert(collect(adaptive) { case r: AQEShuffleReadExec => r }.nonEmpty)

        benchmark.out.flush()
        val warning = out.toString(StandardCharsets.UTF_8.name())
        assert(warning.contains("WARNING: the Comet plan is NOT fully Comet native"))
        assert(warning.contains("ShuffleQueryStage"))
        assert(warning.contains("AQEShuffleRead"))
      }
    }
  }
}
