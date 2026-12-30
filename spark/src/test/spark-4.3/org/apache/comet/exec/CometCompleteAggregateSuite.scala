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

package org.apache.comet.exec

import org.apache.spark.SparkConf
import org.apache.spark.sql.{CometTestBase, DataFrame}
import org.apache.spark.sql.catalyst.expressions.aggregate.{Complete, Final, Partial, PartialMerge}
import org.apache.spark.sql.catalyst.optimizer.EliminateSorts
import org.apache.spark.sql.comet.{CometBaseAggregateExec, CometHashAggregateExec, CometSortAggregateExec, CometSortMergeJoinExec}
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.aggregate.BaseAggregateExec
import org.apache.spark.sql.functions.{col, expr}
import org.apache.spark.sql.internal.SQLConf

import org.apache.comet.CometConf

/**
 * Spark 4.3 (SPARK-58210) merges a Partial and a Final with no exchange between them into one
 * Complete aggregate.
 */
class CometCompleteAggregateSuite extends CometTestBase {

  override protected def sparkConf: SparkConf =
    super.sparkConf
      .set("spark.sql.execution.combineAdjacentAggregation", "true")
      .set("spark.sql.execution.replaceHashWithSortAgg", "true")

  private def nativeAggregates(plan: SparkPlan): Seq[CometBaseAggregateExec] =
    collect(plan) { case agg: CometBaseAggregateExec => agg }

  private def assertNativeComplete(plan: SparkPlan): Unit = {
    assert(nativeAggregates(plan).exists(_.modes == Seq(Complete)), plan)
    assert(collect(plan) { case agg: BaseAggregateExec => agg }.isEmpty, plan)
  }

  private def checkComplete(query: String): SparkPlan = {
    val (_, plan) = checkSparkAnswerAndOperator(sql(query))
    assertNativeComplete(plan)
    plan
  }

  /** Both engines must fail alike, and Comet must have planned a native Complete aggregate. */
  private def checkCompleteThrows(query: String, message: String): Unit = {
    assertNativeComplete(sql(query).queryExecution.executedPlan)
    val (sparkError, cometError) = checkSparkAnswerMaybeThrows(sql(query))
    assert(sparkError.exists(_.getMessage.contains(message)), sparkError)
    assert(cometError.exists(_.getMessage.contains(message)), cometError)
  }

  /** Registers `df` as `name`, read back from one Parquet file. */
  private def withFileView(name: String, df: DataFrame)(f: => Unit): Unit =
    withTempPath { path =>
      df.coalesce(1).write.parquet(path.getCanonicalPath)
      withTempView(name) {
        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView(name)
        f
      }
    }

  /** `t`, whose rows arrive hashed on `g`, and `one`, whose rows arrive in one partition. */
  private def withInput(f: => Unit): Unit =
    withFileView(
      "src",
      spark
        .range(5000)
        .selectExpr(
          "if(id % 97 = 0, null, id % 41) AS g",
          "if(id % 7 = 0, null, id) AS v",
          "cast(id % 13 AS int) AS i",
          "if(id % 41 = 5, null, concat('s', id % 29)) AS s",
          "cast(id / 7 AS double) AS d",
          "cast(id * 1.25 AS decimal(12, 2)) AS dec")) {
      withTempView("t", "one") {
        sql("SELECT /*+ REPARTITION(4, g) */ * FROM src").createOrReplaceTempView("t")
        sql("SELECT /*+ REPARTITION(1) */ * FROM src").createOrReplaceTempView("one")
        f
      }
    }

  test("grouped aggregates with result expressions, nulls and FILTER") {
    withInput {
      Seq("true", "false").foreach { aqe =>
        withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe) {
          checkComplete(
            """SELECT g + 1, count(*) * 2, count(v), sum(v) + count(i), min(v), max(d),
              |  avg(v), sum(dec), avg(dec), bit_xor(v), sum(try_divide(v, i))
              |FROM t GROUP BY g""".stripMargin)
          checkComplete(
            """SELECT g, count(*) FILTER (WHERE i > 6), sum(v) FILTER (WHERE s = 's3'),
              |  max(v) FILTER (WHERE false), count(v) FILTER (WHERE cast(null AS boolean))
              |FROM t GROUP BY g""".stripMargin)
          checkComplete("SELECT g FROM t GROUP BY g HAVING sum(v) > 60000")
          checkComplete("SELECT g, i, count(*) FROM t GROUP BY g, i")
        }
      }
    }
  }

  test("global aggregates") {
    withInput {
      checkComplete("""SELECT count(*), sum(v), avg(dec) + 1, min(d), max(i),
          |  sum(v) FILTER (WHERE i = 3) FROM one""".stripMargin)
      checkComplete(
        "SELECT count(v), sum(v), avg(v), max(dec), count(*) + 1 FROM one WHERE v < 0")
    }
  }

  test("empty input") {
    // With AQE on, Spark drops an aggregate whose input turns out to be empty.
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false")(withInput {
      checkComplete("SELECT g, count(*), sum(v) FROM t WHERE v < 0 GROUP BY g")
      checkComplete("""SELECT count(*), sum(v), avg(dec), max(s), size(collect_list(v)),
          |  stddev(d), percentile_approx(d, 0.5) FROM one WHERE v < 0""".stripMargin)
    })
  }

  test("DISTINCT aggregates") {
    withInput {
      // The de-duplicating aggregate leaves only the distinct functions, which Spark merges.
      checkComplete("SELECT g, count(DISTINCT i) FROM t GROUP BY g")
      checkComplete("SELECT g, sum(DISTINCT i), avg(DISTINCT i) FROM t GROUP BY g")
      checkComplete("SELECT g, count(DISTINCT i, s) FROM t GROUP BY g")
      // Beside another function the stage below the Final mixes modes, which Spark leaves alone.
      val (_, plan) = checkSparkAnswerAndOperator(
        sql("SELECT g, count(DISTINCT i), sum(v), max(d) FROM t GROUP BY g"))
      val modes = nativeAggregates(plan).map(_.modes.toSet)
      assert(modes.contains(Set(Partial, PartialMerge)), plan)
      assert(modes.contains(Set(Final)), plan)
    }
  }

  test("sort aggregates") {
    withInput {
      val plan = checkComplete("SELECT g, max(s), min(s), count(v) + 1 FROM t GROUP BY g")
      assert(nativeAggregates(plan).exists(_.isInstanceOf[CometSortAggregateExec]), plan)
    }
  }

  test("object hash aggregates") {
    withInput {
      checkComplete("""SELECT g, sort_array(collect_list(v)), sort_array(collect_set(i)),
          |  sort_array(collect_set(s) FILTER (WHERE i < 4)) FROM t GROUP BY g""".stripMargin)
      checkComplete("""SELECT g, percentile_approx(v, 0.7, 20),
          |  percentile_approx(d, array(0.1, 0.9), 50) FROM t GROUP BY g""".stripMargin)
      checkComplete(
        "SELECT g, approx_count_distinct(v), approx_count_distinct(s) FROM t GROUP BY g")
    }
  }

  test("floating-point statistics") {
    withInput {
      checkComplete(
        """SELECT g, stddev(d), var_pop(d), covar_samp(d, v), regr_slope(d, i), first(i),
          |  last(i) FROM (SELECT /*+ REPARTITION(1) */ * FROM src) GROUP BY g""".stripMargin)
    }
  }

  test("aggregate over input sorted on some of its keys") {
    withInput {
      withSQLConf(
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        CometConf.COMET_EXEC_SORT_MERGE_JOIN_ENABLED.key -> "true") {
        val join = "src JOIN (SELECT g AS k, max(v) AS m FROM src GROUP BY g) ON g = k"
        val hash = checkComplete(s"""SELECT g, i, count(*), sum(v) + 1, avg(dec), first(m),
             |  sum(v) FILTER (WHERE i > 3) FROM $join GROUP BY g, i""".stripMargin)
        assert(collect(hash) { case j: CometSortMergeJoinExec => j }.nonEmpty, hash)
        assert(
          nativeAggregates(hash).exists(a =>
            a.isInstanceOf[CometHashAggregateExec] && a.modes == Seq(Complete)),
          hash)
        checkComplete(s"""SELECT g, i, percentile_approx(v, 0.5, 10),
             |  sort_array(collect_list(v)) FROM $join GROUP BY g, i""".stripMargin)
      }
    }
  }

  test("spills over unsorted input and over input sorted on some of its keys") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      spark
        .range(0, 100000, 1, 1)
        .selectExpr("id % 3 AS g", "lpad(cast(id % 40000 AS STRING), 64, 'k') AS k", "id AS v")
        .write
        .parquet(path)
      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> EliminateSorts.ruleName,
        CometConf.COMET_BATCH_SIZE.key -> "1024",
        CometConf.COMET_RESPECT_DATAFUSION_CONFIGS.key -> "true",
        "spark.comet.datafusion.execution.sort_spill_reservation_bytes" -> "65536",
        CometConf.COMET_OFFHEAP_MEMORY_POOL_FRACTION.key -> (2.0 / 2048).toString) {
        val hashed = spark.read.parquet(path).repartition(1, col("g"))
        Seq(hashed, hashed.sortWithinPartitions("g")).foreach { input =>
          val df = input
            .groupBy("g", "k")
            .agg(
              expr("sum(v) FILTER (WHERE v % 2 = 0)"),
              expr("avg(v)"),
              expr("count(*) + 1"),
              expr("sort_array(collect_list(v))"))
          val (_, plan) = checkSparkAnswerAndOperator(df)
          assertNativeComplete(plan)
          assert(nativeAggregates(plan).forall(_.metrics("spill_count").value > 0), plan)
        }
      }
    }
  }

  test("timestamps in the session time zone") {
    withInput {
      Seq("UTC", "America/Los_Angeles", "Asia/Kathmandu").foreach { zone =>
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> zone) {
          val events = "(SELECT g, timestamp_seconds(1741480000 + v * 60) AS ts FROM t)"
          checkComplete(s"""SELECT g, date_trunc('DAY', ts), count(*), min(ts), max(ts),
               |  max(hour(ts)), cast(max(ts) AS date) FROM $events
               |GROUP BY g, date_trunc('DAY', ts)""".stripMargin)
        }
      }
    }
  }

  test("decimal overflow") {
    val nines = "9" * 38
    withFileView(
      "w",
      spark
        .sql(s"""SELECT * FROM VALUES
             |  (1, ${nines}BD, 9.99BD), (1, 1BD, 9.99BD), (1, -5BD, 1.00BD),
             |  (2, 7BD, 1.25BD), (2, null, null), (3, null, null),
             |  (4, ${nines}BD, 1.00BD), (4, ${nines}BD, 1.00BD) AS w(g, x, y)""".stripMargin)) {
      val grouped = "(SELECT /*+ REPARTITION(2, g) */ * FROM w)"
      val one = "(SELECT /*+ REPARTITION(1) */ * FROM w)"
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
        checkComplete(s"SELECT g, sum(x), sum(y), count(x) FROM $grouped GROUP BY g")
        checkComplete(s"SELECT sum(x), count(*) FROM $one WHERE g IN (2, 4)")
      }
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
        checkComplete(s"SELECT g, sum(x), try_sum(x) FROM $grouped WHERE g IN (2, 3) GROUP BY g")
        checkComplete(s"SELECT g, try_sum(x) FROM $grouped GROUP BY g")
        checkCompleteThrows(s"SELECT g, sum(x) FROM $grouped GROUP BY g", "ARITHMETIC_OVERFLOW")
        checkCompleteThrows(s"SELECT sum(x) FROM $one WHERE g = 4", "NUMERIC_VALUE_OUT_OF_RANGE")
      }
      // The overflow is only in the running sum, where Spark's codegen buffer keeps the value.
      Seq("true", "false").foreach { ansi =>
        withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
          checkSparkAnswerMaybeThrows(
            sql(s"SELECT sum(x), count(*) FROM $one WHERE g = 1")) match {
            case (sparkError, cometError) =>
              assert(sparkError.isDefined == cometError.isDefined, (sparkError, cometError))
          }
        }
      }
    }
  }

  test("integer overflow and division by zero under ANSI") {
    withFileView(
      "o",
      spark.sql(s"SELECT * FROM VALUES (1, ${Long.MaxValue}L), (1, 1L), (2, 0L) AS o(g, v)")) {
      val grouped = "(SELECT /*+ REPARTITION(2, g) */ * FROM o)"
      val one = "(SELECT /*+ REPARTITION(1) */ * FROM o)"
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
        checkComplete(s"SELECT g, sum(v) FROM $grouped GROUP BY g")
        checkComplete(s"SELECT sum(v) FROM $one")
      }
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
        checkComplete(s"SELECT g, try_sum(v) FROM $grouped GROUP BY g")
        checkCompleteThrows(s"SELECT g, sum(v) FROM $grouped GROUP BY g", "ARITHMETIC_OVERFLOW")
        checkCompleteThrows(s"SELECT sum(v) FROM $one", "ARITHMETIC_OVERFLOW")
        checkCompleteThrows(
          s"SELECT g, 10 / sum(v) FROM $grouped WHERE g = 2 GROUP BY g",
          "DIVIDE_BY_ZERO")
      }
    }
  }

  test("functions whose Spark 4.3 results are not matched natively stay in Spark") {
    withInput {
      Seq("percentile", "corr").zip(Seq("percentile(v, 0.3)", "corr(i, 1)")).foreach {
        case (name, function) =>
          checkSparkAnswerAndFallbackReason(
            s"SELECT g, $function FROM t GROUP BY g",
            s"Native results can differ from Spark 4.3 for: $name")
      }
    }
  }

  test("a Complete aggregate that Comet cannot convert stays in Spark") {
    withInput {
      val (_, unsupported) = checkSparkAnswer(sql("SELECT g, kurtosis(d) FROM t GROUP BY g"))
      assert(
        collect(unsupported) { case agg: BaseAggregateExec => agg }
          .exists(_.aggregateExpressions.forall(_.mode == Complete)),
        unsupported)
      Seq(
        CometConf.COMET_ENABLE_PARTIAL_HASH_AGGREGATE,
        CometConf.COMET_ENABLE_FINAL_HASH_AGGREGATE).foreach { conf =>
        withSQLConf(conf.key -> "false") {
          val (_, plan) = checkSparkAnswer(sql("SELECT g, sum(v) FROM t GROUP BY g"))
          assert(nativeAggregates(plan).isEmpty, plan)
        }
      }
    }
  }
}
