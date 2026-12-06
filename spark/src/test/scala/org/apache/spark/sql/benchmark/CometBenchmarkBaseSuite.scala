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

import scala.util.Try

import org.apache.spark.benchmark.Benchmark
import org.apache.spark.sql.{CometTestBase, SparkSession}
import org.apache.spark.sql.comet.CometCollectLimitExec
import org.apache.spark.sql.execution.{CollectLimitExec, GlobalLimitExec, SQLExecution}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, AQEShuffleReadExec, ShuffleQueryStageExec}
import org.apache.spark.sql.internal.SQLConf

import org.apache.comet.{CometConf, NativeBase}

class CometBenchmarkBaseSuite extends CometTestBase {

  private def newBenchmarkRunner(): CometBenchmarkBase = {
    val testSpark: SparkSession = spark
    new CometBenchmarkBase {
      override def getSparkSession: SparkSession = testSpark
      override def runCometBenchmark(args: Array[String]): Unit = {}
    }
  }

  test("checkCometPlan inspects the finalized AQE query subtree of noop()") {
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
        val runner = newBenchmarkRunner()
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

  test("checkCometPlan inspects noop() GlobalLimit rather than SELECT CollectLimit") {
    withSQLConf(
      CometConf.COMET_ENABLED.key -> "false",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
      withTempView("limit_bench_t") {
        spark.range(0, 100, 1, 2).createOrReplaceTempView("limit_bench_t")
        assert(spark.table("limit_bench_t").rdd.getNumPartitions == 2)

        val query = "SELECT id + 1 FROM limit_bench_t LIMIT 10"

        // Executing the SELECT directly plans CollectLimit rather than GlobalLimit.
        val selectPlan = spark.sql(query).queryExecution.executedPlan
        assert(collect(selectPlan) { case c: CollectLimitExec => c }.nonEmpty)
        assert(collect(selectPlan) { case g: GlobalLimitExec => g }.isEmpty)

        val runner = newBenchmarkRunner()
        val out = new ByteArrayOutputStream()
        val benchmark = new Benchmark("limit-noop-check", 100L, output = Some(out))
        val executedPlan =
          runner.checkCometPlan(benchmark, query, Seq(CometConf.COMET_ENABLED.key -> "false"))

        assert(collect(executedPlan) { case g: GlobalLimitExec => g }.nonEmpty)
        assert(collect(executedPlan) { case c: CollectLimitExec => c }.isEmpty)

        benchmark.out.flush()
        val warning = out.toString(StandardCharsets.UTF_8.name())
        assert(warning.contains("WARNING: the Comet plan is NOT fully Comet native"))
        assert(warning.contains("First non-Comet operator: GlobalLimit"))
      }
    }
  }

  test("checkCometPlan warns on GlobalLimit fallback in noop() write") {
    assume(Try(NativeBase.isLoaded).getOrElse(false), "Comet native library not loaded")
    withTempPath { dir =>
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        spark.range(0, 100, 1, 2).write.parquet(dir.getCanonicalPath)
      }
      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.ANSI_ENABLED.key -> "false",
        SQLConf.FILES_OPEN_COST_IN_BYTES.key -> (128 * 1024 * 1024).toString) {
        withTempView("limit_comet_bench_t") {
          spark.read.parquet(dir.getCanonicalPath).createOrReplaceTempView("limit_comet_bench_t")
          assert(spark.table("limit_comet_bench_t").rdd.getNumPartitions == 2)

          val query = "SELECT id + 1 FROM limit_comet_bench_t LIMIT 10"
          val cometConfigs = Seq(
            CometConf.COMET_ENABLED.key -> "true",
            CometConf.COMET_EXEC_ENABLED.key -> "true",
            CometConf.COMET_EXEC_GLOBAL_LIMIT_ENABLED.key -> "false")

          // Direct execution uses CometCollectLimit and appears fully native.
          withSQLConf(cometConfigs: _*) {
            val df = spark.sql(query)
            SQLExecution.withNewExecutionId(df.queryExecution) {
              df.queryExecution.executedPlan.execute().foreach(_ => ())
            }
            val selectPlan = stripAQEPlan(df.queryExecution.executedPlan)
            assert(collect(selectPlan) { case c: CometCollectLimitExec => c }.nonEmpty)
            assert(findFirstNonCometOperator(selectPlan).isEmpty)
          }

          // The timed noop() write plans Spark's GlobalLimit, so checkCometPlan must warn.
          val runner = newBenchmarkRunner()
          val out = new ByteArrayOutputStream()
          val benchmark = new Benchmark("limit-comet-noop-check", 100L, output = Some(out))
          val executedPlan = runner.checkCometPlan(benchmark, query, cometConfigs)

          assert(collect(executedPlan) { case g: GlobalLimitExec => g }.nonEmpty)

          benchmark.out.flush()
          val warning = out.toString(StandardCharsets.UTF_8.name())
          assert(warning.contains("WARNING: the Comet plan is NOT fully Comet native"))
          assert(warning.contains("First non-Comet operator: GlobalLimit"))
        }
      }
    }
  }
}
