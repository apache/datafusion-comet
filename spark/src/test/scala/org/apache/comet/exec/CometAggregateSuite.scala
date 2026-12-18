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

import java.util.concurrent.atomic.AtomicLong

import scala.util.Random

import org.apache.hadoop.fs.Path
import org.apache.spark.{CometListenerBusUtils, SparkConf, SparkThrowable}
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.sql.{Column, CometTestBase, DataFrame, QueryTest, Row}
import org.apache.spark.sql.catalyst.expressions.{Cast, Literal}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateMode, CollectSet, Corr, Final, Partial, PartialMerge, RegrR2}
import org.apache.spark.sql.catalyst.optimizer.EliminateSorts
import org.apache.spark.sql.catalyst.plans.physical.{HashPartitioning, RangePartitioning}
import org.apache.spark.sql.comet.{CometBaseAggregateExec, CometFilterExec, CometHashAggregateExec, CometNativeExec, CometNativeScanExec, CometProjectExec, CometSortAggregateExec, CometSortExec, CometSortMergeJoinExec}
import org.apache.spark.sql.comet.execution.shuffle.{CometColumnarShuffle, CometNativeShuffle, CometShuffleExchangeExec}
import org.apache.spark.sql.execution.{LocalTableScanExec, SortExec, SparkPlan}
import org.apache.spark.sql.execution.SQLExecution
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, AdaptiveSparkPlanHelper, ShuffleQueryStageExec}
import org.apache.spark.sql.execution.aggregate.{BaseAggregateExec, HashAggregateExec, ObjectHashAggregateExec, SortAggregateExec}
import org.apache.spark.sql.execution.exchange.{ReusedExchangeExec, ShuffleExchangeExec}
import org.apache.spark.sql.functions.{avg, col, collect_list, collect_set, count_distinct, expr, sort_array, sum}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, DataTypes, StructField, StructType}

import org.apache.comet.CometConf
import org.apache.comet.CometConf.COMET_EXEC_STRICT_FLOATING_POINT
import org.apache.comet.CometSparkSessionExtensions.{isSpark40Plus, isSpark41Plus, isSpark42Plus}
import org.apache.comet.rules.CometExecRule
import org.apache.comet.serde.{CometCorr, CometRegrR2, ExprOuterClass, SparkFixes}
import org.apache.comet.testing.{DataGenOptions, FuzzDataGenerator, ParquetGenerator, SchemaGenOptions}

/**
 * Test suite dedicated to Comet native aggregate operator
 */
class CometAggregateSuite extends CometTestBase with AdaptiveSparkPlanHelper {
  import testImplicits._

  // Several aggregate tests exercise overflow behavior expected to wrap around silently;
  // ANSI-mode variants opt in to ANSI explicitly via withSQLConf.
  override protected def sparkConf: SparkConf =
    super.sparkConf.set(SQLConf.ANSI_ENABLED.key, "false")

  // TODO: To be addressed after DF 55 migration
  ignore("grouped aggregate metrics are forwarded without fabricating global metrics") {
    val aggregateMetricNames =
      Set("spill_count", "spilled_bytes", "spilled_rows", "peak_mem_used")

    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.SHUFFLE_PARTITIONS.key -> "2") {
      withParquetTable((0 until 1024).map(i => (i % 64, i)), "tbl", false) {
        val grouped = sql("SELECT _1, SUM(_2) FROM tbl GROUP BY _1")
        assert(grouped.collect().length == 64)

        val groupedAggregates = stripAQEPlan(grouped.queryExecution.executedPlan).collect {
          case aggregate: CometHashAggregateExec => aggregate
        }
        assert(groupedAggregates.exists(_.modes.contains(Partial)))
        assert(groupedAggregates.exists(_.modes.contains(Final)))
        groupedAggregates.foreach { aggregate =>
          assert(aggregateMetricNames.subsetOf(aggregate.metrics.keySet))
          assert(aggregate.metrics("spill_count").metricType == "sum")
          assert(aggregate.metrics("spilled_bytes").metricType == "size")
          assert(aggregate.metrics("spilled_rows").metricType == "sum")
          assert(aggregate.metrics("peak_mem_used").metricType == "size")
          assert(
            aggregate.metrics("peak_mem_used").value > 0L,
            s"Expected peak aggregate memory for modes ${aggregate.modes}")
        }

        val global = sql("SELECT SUM(_2) FROM tbl")
        assert(global.collect().length == 1)

        val globalAggregates = stripAQEPlan(global.queryExecution.executedPlan).collect {
          case aggregate: CometHashAggregateExec => aggregate
        }
        assert(globalAggregates.nonEmpty)
        globalAggregates.foreach { aggregate =>
          assert(aggregateMetricNames.intersect(aggregate.metrics.keySet).isEmpty)
        }
      }
    }
  }

  // TODO: To be addressed after DF 55 migration
  ignore("range sampling does not report grouped aggregate metrics") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.SHUFFLE_PARTITIONS.key -> "2",
      CometConf.COMET_SHUFFLE_MODE.key -> "native") {
      withParquetTable((0 until 1024).map(i => (i % 64, i)), "tbl", false) {
        val ranged =
          sql("SELECT _1, SUM(_2) AS total FROM tbl GROUP BY _1").repartitionByRange(2, col("_1"))
        val plan = stripAQEPlan(ranged.queryExecution.executedPlan)
        val exchange = plan
          .collectFirst {
            case exchange: CometShuffleExchangeExec
                if exchange.outputPartitioning.isInstanceOf[RangePartitioning] =>
              exchange
          }
          .getOrElse(fail("Expected a native range shuffle"))
        val aggregate = exchange.child
          .collectFirst {
            case aggregate: CometHashAggregateExec if aggregate.modes.contains(Final) => aggregate
          }
          .getOrElse(fail("Expected a final native aggregate under the range shuffle"))

        val samplingInputBytes = new AtomicLong()
        val samplingInputRecords = new AtomicLong()
        val listener = new SparkListener {
          override def onTaskEnd(taskEnd: SparkListenerTaskEnd): Unit = {
            samplingInputBytes.addAndGet(taskEnd.taskMetrics.inputMetrics.bytesRead)
            samplingInputRecords.addAndGet(taskEnd.taskMetrics.inputMetrics.recordsRead)
          }
        }

        plan.resetMetrics()
        CometListenerBusUtils.waitUntilEmpty(spark.sparkContext)
        spark.sparkContext.addSparkListener(listener)
        try {
          SQLExecution.withNewExecutionId(ranged.queryExecution, Some("range sampling")) {
            exchange.shuffleDependency
          }
          CometListenerBusUtils.waitUntilEmpty(spark.sparkContext)
        } finally {
          spark.sparkContext.removeSparkListener(listener)
        }
        assert(aggregate.metrics("peak_mem_used").value == 0L)
        assert(samplingInputBytes.get() > 0L)
        assert(samplingInputRecords.get() > 0L)

        assert(ranged.collect().length == 64)
        assert(aggregate.metrics("peak_mem_used").value > 0L)
      }
    }
  }

  /**
   * Returns the native aggregates in the plan that `df` last ran whose aggregate functions all
   * run in `mode`, after checking that there is one and that each spilled.
   */
  private def spilledAggregates(
      df: DataFrame,
      mode: AggregateMode): Seq[CometHashAggregateExec] = {
    val plan = df.queryExecution.executedPlan
    val aggregates = collect(plan) {
      case aggregate: CometHashAggregateExec if aggregate.modes == Seq(mode) => aggregate
    }
    assert(aggregates.nonEmpty, s"Expected a native $mode aggregate:\n$plan")
    assert(
      aggregates.forall(_.metrics("spill_count").value > 0),
      s"The $mode aggregate did not spill")
    aggregates
  }

  test("final aggregate that has spilled reads its spill files back (issue #6254)") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      spark
        .range(0, 125000, 1, 1)
        .selectExpr("lpad(cast(id % 62500 AS STRING), 128, 'k') AS k", "id AS v")
        .write
        .parquet(path)
      // A 3 MiB pool (3/2048 of the suite's 2g off-heap) makes the final aggregate spill several
      // runs of its 62,500 groups. Merging the runs then takes nearly all of its share, and
      // reading them back must not fail the task.
      withSQLConf(
        SQLConf.SHUFFLE_PARTITIONS.key -> "1",
        CometConf.COMET_BATCH_SIZE.key -> "1024",
        CometConf.COMET_OFFHEAP_MEMORY_POOL_FRACTION.key -> (3.0 / 2048).toString) {
        val df = spark.read.parquet(path).groupBy("k").agg(expr("count(1)"), expr("max(v)"))
        val expected = (0 until 62500).map { i =>
          val key = i.toString
          Row("k" * (128 - key.length) + key, 2L, i + 62500L)
        }
        // checkCometAnswer runs the query once, so the plan read below is the one that ran.
        checkCometAnswer(df, expected)
        spilledAggregates(df, Final)
      }
    }
  }

  test("ordered final aggregate that has spilled reads its spill files back (issue #6254)") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      spark
        .range(0, 125000, 1, 1)
        .selectExpr("0L AS g", "lpad(cast(id % 62500 AS STRING), 128, 'k') AS k", "id AS v")
        .write
        .parquet(path)
      // Sorting on g, the first grouping key, makes DataFusion run the final aggregate as an
      // ClusteredFinalAggregateStream, which spills and reads its spill files back the same way.
      // Spark drops a sort under an aggregate unless EliminateSorts is excluded. With a 2.5 MiB
      // pool, merging the runs takes nearly all of the aggregate's share. The sort's merge
      // reservation is lowered so that the sort fits in the pool too.
      withSQLConf(
        SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> EliminateSorts.ruleName,
        CometConf.COMET_BATCH_SIZE.key -> "1024",
        CometConf.COMET_RESPECT_DATAFUSION_CONFIGS.key -> "true",
        "spark.comet.datafusion.execution.sort_spill_reservation_bytes" -> "65536",
        CometConf.COMET_OFFHEAP_MEMORY_POOL_FRACTION.key -> (2.5 / 2048).toString) {
        val df = spark.read
          .parquet(path)
          .repartition(1, col("g"))
          .sortWithinPartitions("g")
          .groupBy("g", "k")
          .agg(expr("count(1)"), expr("max(v)"))
        val expected = (0 until 62500).map { i =>
          val key = i.toString
          Row(0L, "k" * (128 - key.length) + key, 2L, i + 62500L)
        }
        // checkCometAnswer would compare the rows in order, because the plan has a sort.
        // Collecting runs the query once, so the plan read below is the one that ran.
        QueryTest.sameRows(expected, df.collect().toSeq).foreach(fail(_))

        // Only a sort in the same native plan keeps the final aggregate's input sorted.
        assert(
          spilledAggregates(df, Final).exists(_.child match {
            case partial: CometHashAggregateExec => partial.child.isInstanceOf[CometSortExec]
            case _ => false
          }),
          "Expected a native final aggregate over a partial aggregate over a sort:\n" +
            df.queryExecution.executedPlan)
      }
    }
  }

  /**
   * Runs `f` with a native memory pool small enough to make the PartialMerge stage of a distinct
   * aggregate run short of memory: about 4 MiB, 0.002 of the suite's 2g off-heap.
   */
  private def withDistinctMergeMemoryPressure(f: => Unit): Unit = {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.SHUFFLE_PARTITIONS.key -> "1",
      CometConf.COMET_BATCH_SIZE.key -> "1024",
      CometConf.COMET_OFFHEAP_MEMORY_POOL_FRACTION.key -> "0.002")(f)
  }

  test("PartialMerge that runs short of memory keeps one row per key (issue #6857)") {
    // Spark plans count(DISTINCT d) next to sum(v) with a PartialMerge keyed by (g, d), and the
    // stage above it counts the PartialMerge's rows, so the PartialMerge has to spill rather than
    // emit a key twice.
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      spark
        .range(0, 400000, 1, 1)
        .selectExpr("id % 100 AS g", "id % 200000 AS d", "id AS v")
        .write
        .parquet(path)
      withDistinctMergeMemoryPressure {
        val df = spark.read.parquet(path).groupBy("g").agg(sum("v"), count_distinct(col("d")))
        // Each g holds the 4000 ids g + 100 * i, whose d values pair up into 2000 distinct ones.
        val expected = (0 until 100).map(g => Row(g.toLong, 4000L * g + 799800000L, 2000L))
        checkCometAnswer(df, expected)
        spilledAggregates(df, PartialMerge)
      }
    }
  }

  test("PartialMerge that has spilled reads its spill files back (issue #6857)") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      spark
        .range(0, 125000, 1, 1)
        .selectExpr("0L AS g", "lpad(cast(id % 62500 AS STRING), 128, 'k') AS k", "id AS v")
        .write
        .parquet(path)
      // A 2 MiB pool, shared with the aggregate above it, makes the PartialMerge keyed by (g, k)
      // spill several runs of its 62,500 groups. As in the #6254 tests, merging the runs then
      // takes nearly all of its share, and reading them back must not fail the task.
      withSQLConf(
        SQLConf.SHUFFLE_PARTITIONS.key -> "1",
        CometConf.COMET_BATCH_SIZE.key -> "1024",
        CometConf.COMET_OFFHEAP_MEMORY_POOL_FRACTION.key -> (2.0 / 2048).toString) {
        val df =
          spark.read.parquet(path).groupBy("g").agg(expr("max(v)"), count_distinct(col("k")))
        checkCometAnswer(df, Seq(Row(0L, 124999L, 62500L)))
        spilledAggregates(df, PartialMerge)
      }
    }
  }

  // Writes 125,000 rows over four values of g, with 62,500 distinct k that each fall in one g,
  // then runs `f` in each of the pools. The PartialMerge keyed by (g, k) has to spill several runs
  // of its 62,500 groups, and its input is sorted on g, a prefix of its keys, so DataFusion runs
  // it as an ordered final aggregate (issue #6880). Each g has 15,625 distinct k and the largest v
  // with id % 4 = g, so a key emitted twice across a change of g shows up in the answer.
  private def withPartialMergeOverSortedPrefix(poolsMiB: Seq[Int])(f: String => Unit): Unit = {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      spark
        .range(0, 125000, 1, 1)
        .selectExpr("id % 4 AS g", "lpad(cast(id % 62500 AS STRING), 128, 'k') AS k", "id AS v")
        .write
        .parquet(path + "/data")
      spark.range(0, 4).selectExpr("id AS g").write.parquet(path + "/keys")
      for (poolMiB <- poolsMiB) {
        withSQLConf(
          SQLConf.SHUFFLE_PARTITIONS.key -> "1",
          CometConf.COMET_BATCH_SIZE.key -> "1024",
          CometConf.COMET_RESPECT_DATAFUSION_CONFIGS.key -> "true",
          "spark.comet.datafusion.execution.sort_spill_reservation_bytes" -> "65536",
          CometConf.COMET_OFFHEAP_MEMORY_POOL_FRACTION.key -> (poolMiB / 2048.0).toString) {
          withClue(s"With a $poolMiB MiB pool: ") {
            f(path)
          }
        }
      }
    }
  }

  private val partialMergeOverSortedPrefixAnswer =
    (0 until 4).map(g => Row(g.toLong, 124996L + g, 15625L))

  test("PartialMerge over input sorted on a prefix of its keys spills (issue #6880)") {
    withPartialMergeOverSortedPrefix(Seq(2, 8)) { path =>
      // The repartition on g satisfies the PartialMerge keyed by (g, k), so the sort, the partial
      // aggregate and the PartialMerge run in one native plan with no exchange between them. The
      // optimizer drops the sort under the aggregate unless EliminateSorts is excluded.
      withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> EliminateSorts.ruleName) {
        val df = spark.read
          .parquet(path + "/data")
          .repartition(1, col("g"))
          .sortWithinPartitions("g")
          .groupBy("g")
          .agg(expr("max(v)"), count_distinct(col("k")))
          .orderBy("g")
        checkCometAnswer(df, partialMergeOverSortedPrefixAnswer)

        assert(
          spilledAggregates(df, PartialMerge).exists(_.child match {
            case partial: CometHashAggregateExec => partial.child.isInstanceOf[CometSortExec]
            case _ => false
          }),
          "Expected a native PartialMerge over a partial aggregate over a sort:\n" +
            df.queryExecution.executedPlan)
      }
    }
  }

  test("PartialMerge over a sort-merge join on a prefix of its keys spills (issue #6880)") {
    withPartialMergeOverSortedPrefix(Seq(2, 8)) { path =>
      // With the default rules, the join's hash partitioning on g satisfies the PartialMerge keyed
      // by (g, k), so the join, the partial aggregate and the PartialMerge run in one native plan,
      // and the PartialMerge sees its input sorted on g. The suite lets AQE broadcast up to 1g at
      // runtime, which would turn the join into a broadcast hash join, because the keys are tiny.
      withSQLConf(
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.ADAPTIVE_AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
        val df = spark.read
          .parquet(path + "/data")
          .join(spark.read.parquet(path + "/keys"), "g")
          .groupBy("g")
          .agg(expr("max(v)"), count_distinct(col("k")))
          .orderBy("g")
        checkCometAnswer(df, partialMergeOverSortedPrefixAnswer)

        // An exchange between the join and the partial aggregate would leave the PartialMerge
        // over unsorted input, where it would still spill.
        def reachesJoinWithoutExchange(plan: SparkPlan): Boolean = plan match {
          case _: CometSortMergeJoinExec => true
          case _: CometShuffleExchangeExec => false
          case other => other.children.exists(reachesJoinWithoutExchange)
        }
        assert(
          spilledAggregates(df, PartialMerge).exists(_.child match {
            case partial: CometHashAggregateExec => reachesJoinWithoutExchange(partial.child)
            case _ => false
          }),
          "Expected a native PartialMerge over a partial aggregate over a sort-merge join:\n" +
            df.queryExecution.executedPlan)
      }
    }
  }

  test("collect_list PartialMerge short of memory keeps one row per key (issue #6857)") {
    // The collect_list states fill the PartialMerge's memory too. Over a Spark partial, the
    // PartialMerge decodes Spark's buffers as it merges them, but reads back the native states
    // it spilled.
    def padded(i: Int): String = "x" * (128 - i.toString.length) + i
    val rows = (0 until 32768).map(i => (i % 4096, i % 8192, padded(i)))
    // Each k holds the ids k + 4096 * j, whose d values are k and k + 4096.
    val expected = (0 until 4096).map { k =>
      Row(k, 2L, (0 until 8).map(j => padded(k + 4096 * j)).sorted)
    }
    val localRows = rows.toDF("k", "d", "s")
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      localRows.write.parquet(path)
      for (sparkPartial <- Seq(false, true)) {
        withDistinctMergeMemoryPressure {
          val source = if (sparkPartial) localRows else spark.read.parquet(path)
          val df =
            source.groupBy("k").agg(count_distinct(col("d")), sort_array(collect_list("s")))
          checkCometAnswer(df, expected)
          spilledAggregates(df, PartialMerge)
          val sparkPartials = collect(df.queryExecution.executedPlan) {
            case agg: ObjectHashAggregateExec
                if agg.aggregateExpressions.forall(_.mode == Partial) =>
              agg
          }
          assert(
            sparkPartials.nonEmpty == sparkPartial,
            "Expected a Spark partial aggregate only over the local rows:\n" +
              df.queryExecution.executedPlan)
        }
      }
    }
  }

  test("any_value of an array of strings reserves only what it keeps (issue #7541)") {
    // ANY_VALUE becomes first, whose merge counted the input's whole backing buffers once for each
    // group. Here that was about 80 MB for 650 KB of strings, more than a 16 MiB pool.
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      spark
        .range(0, 256, 1, 4)
        .selectExpr(
          "CAST(id AS STRING) AS user_id",
          "transform(sequence(0, 199), x -> concat(lpad(CAST(id AS STRING), 8, '0'), ':', " +
            "lpad(CAST(x AS STRING), 4, '0'))) AS values")
        .write
        .parquet(path)
      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "2",
        CometConf.COMET_OFFHEAP_MEMORY_POOL_FRACTION.key -> (16.0 / 2048).toString) {
        val df = spark.read
          .parquet(path)
          .groupBy("user_id")
          .agg(expr("any_value(values)"))
        val expected = (0 until 256).map { i =>
          Row(i.toString, (0 until 200).map(j => f"$i%08d:$j%04d"))
        }
        checkCometAnswer(df, expected)
        assert(
          collect(df.queryExecution.executedPlan) {
            case agg: CometBaseAggregateExec if agg.modes == Seq(Final) => agg
          }.nonEmpty,
          s"Expected a native final aggregate:\n${df.queryExecution.executedPlan}")
      }
    }
  }

  test("collect_list over struct with non-nullable fields") {
    // Building a struct from non-nullable columns yields non-nullable struct fields. Native
    // collect_list derives its declared output element type from the argument's declared type,
    // but emits arrays of whatever type the accumulator actually received, so the argument is
    // normalized to its all-nullable variant first. Without that the two disagree on nested
    // field nullability and the grouped native aggregate fails with "column types must match
    // schema types".
    // One row per (a, b) group keeps each collected list deterministic for the answer comparison.
    // repartition inserts a Comet exchange so the aggregate runs natively over a Comet child; the
    // in-memory source stays a (non-Comet) LocalTableScan, which we allow via excludedClasses.
    val df = Seq(("1", "2", 1), ("2", "3", 3))
      .toDF("a", "b", "c")
      .repartition(col("a"))
      .withColumn("d", expr("named_struct('a', a, 'b', b, 'c', c)"))
    val include = Seq(classOf[CometHashAggregateExec])

    checkSparkAnswerAndOperator(
      df.groupBy("a", "b").agg(collect_list("d")),
      include,
      classOf[LocalTableScanExec])
    checkSparkAnswerAndOperator(
      df.groupBy("a", "b")
        .agg(collect_list("d").as("e"))
        .withColumn("f", expr("named_struct('b', b, 'e', e)"))
        .groupBy("a")
        .agg(collect_list("f")),
      include,
      classOf[LocalTableScanExec])
  }

  test("grouped collect_list and collect_set over non-nullable nested fields") {
    withTempPath { path =>
      spark
        .createDataFrame((0 until 32768).map { i =>
          (i % 4096, i % 8192, s"${i % 8192}-" + "x" * 256)
        })
        .coalesce(1)
        .write
        .parquet(path.getAbsolutePath)
      withParquetTable(path.getAbsolutePath, "tbl") {
        // The literal and coalesce create required fields after the Parquet scan, which
        // otherwise widens field nullability. Sorting removes collect order differences.
        val struct = "named_struct('flag', true, 'id', coalesce(_2, 0), 'value', _3)"
        // This reuses the helper for its AQE-off and single-shuffle-partition settings, which are
        // what make the query reproduce the mismatch: Spark's defaults insert a shuffle-boundary
        // cast that hides it. The helper's memory settings are not here to force spilling —
        // neither stage spills on this fixture at any pool size tried (4 MiB, 2 MiB, 400 KiB), and
        // shrinking the pool past the Final state's first allocation fails the task with
        // "Additional allocation failed for FinalHashAggregateStream[0]" instead of spilling. The
        // assertion is therefore native execution plus the answer. The ungrouped Accumulator path
        // is covered by collect_list.sql and collect_set.sql.
        withDistinctMergeMemoryPressure {
          Seq(struct, s"array($struct)").foreach { value =>
            val df = sql(s"""
              SELECT _1, sort_array(collect_list(s)), sort_array(collect_set(s))
              FROM (
                SELECT _1, $value AS s
                FROM tbl
              ) GROUP BY _1""")
            checkSparkAnswerAndOperator(df, Seq(classOf[CometHashAggregateExec]))
          }
        }
      }
    }
  }

  test("grouped collect_list/collect_set over nulls, duplicates and several batches") {
    // Grouped collect_list/collect_set are served by a native GroupsAccumulator rather than one
    // boxed accumulator per group, so the group's identity travels with each row instead of being
    // implied by which accumulator was called. This covers the cases where that bookkeeping shows:
    // a group whose every input is NULL (Spark returns an empty array, not NULL), repeated values
    // (collect_list keeps every copy, collect_set one), and enough rows that a group is fed by
    // several batches and, after the exchange, by several partial states.
    withSQLConf(CometConf.COMET_BATCH_SIZE.key -> "128") {
      val data = (0 until 2000).map { i =>
        val group = i % 37
        (group, if (group == 5) None else Some(i % 11))
      }
      withParquetTable(data, "tbl") {
        checkSparkAnswerAndOperator(sql("""
          SELECT _1,
                 sort_array(collect_list(_2)),
                 sort_array(collect_set(_2)),
                 size(collect_list(_2))
          FROM tbl GROUP BY _1"""))
      }
    }
  }

  for (grouped <- Seq(false, true)) {
    test(s"collect_list/collect_set over typed nested NULL (grouped=$grouped)") {
      // A folded typed NULL reaches native collection normalization as a scalar. Both scalar
      // and grouped accumulators must ignore the NULL and return empty collections with the
      // declared nested element type. Require executed native Partial/Final aggregates so that
      // constant folding or Spark fallback cannot hide the normalization path.
      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "2") {
        withParquetTable(Seq((0, 1), (0, 2), (1, 3)), "tbl") {
          val typedNull = "CAST(NULL AS ARRAY<STRUCT<a: INT, b: STRUCT<x: INT>>>)"
          val projection = if (grouped) "_1, " else ""
          val grouping = if (grouped) " GROUP BY _1" else ""
          val (_, cometPlan) = checkSparkAnswerAndOperator(
            sql(s"SELECT ${projection}collect_list($typedNull), collect_set($typedNull) " +
              s"FROM tbl$grouping"))
          val aggregates = collect(cometPlan) { case aggregate: CometHashAggregateExec =>
            aggregate
          }
          assert(aggregates.exists(_.modes.contains(Partial)))
          assert(aggregates.exists(_.modes.contains(Final)))
        }
      }
    }
  }

  test("collect_list/collect_set combined with distinct aggregate runs fully native") {
    // SPARK-17616: combining a distinct aggregate with collect_list/collect_set creates a
    // multi-stage aggregate plan with a PartialMerge collect stage. These collect functions declare
    // BinaryType JVM buffers in Spark but produce ArrayType native state in Comet; the intermediate
    // Comet aggregate outputs must advertise the native ArrayType so that the state can round-trip
    // through shuffle and downstream native PartialMerge/Final stages. See issue #4724.
    withParquetTable(
      Seq((1, 3, "a"), (1, 2, "b"), (3, 4, "c"), (3, 4, "c"), (3, 5, "d")),
      "t_collect_distinct",
      withDictionary = false) {
      for (fn <- Seq("collect_list", "collect_set")) {
        val query =
          s"SELECT _1, count(DISTINCT _2), sort_array($fn(_3)) " +
            "FROM t_collect_distinct GROUP BY _1"
        val (_, cometPlan) =
          checkSparkAnswerAndOperator(sql(query), Seq(classOf[CometHashAggregateExec]))
        assert(
          cometPlan.toString.contains(s"merge_$fn"),
          s"Expected $fn PartialMerge stage to run as CometHashAggregateExec; plan:\n$cometPlan")
      }
    }
  }

  test("collect_list/collect_set with distinct aggregate decodes Spark PartialMerge state") {
    // This mirrors Spark's DataFrameAggregateSuite SPARK-17616 test. With LocalTableScan disabled,
    // the lower collect partial aggregate stays on Spark and produces a BinaryType JVM buffer.
    // Native PartialMerge decodes that UnsafeRow/UnsafeArray buffer into DataFusion's list-typed
    // state before merging. Run the same hash-map configurations used by the inherited Spark
    // aggregate suites that failed in CI.
    for ((twoLevelAggMap, vectorizedHashMap) <- Seq(
        (false, false),
        (true, false),
        (true, true))) {
      withSQLConf(
        CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "false",
        SQLConf.CODEGEN_FALLBACK.key -> "false",
        SQLConf.ENABLE_TWOLEVEL_AGG_MAP.key -> twoLevelAggMap.toString,
        SQLConf.ENABLE_VECTORIZED_HASH_MAP.key -> vectorizedHashMap.toString) {
        val df = Seq((1, 3, "a"), (1, 2, "b"), (3, 4, "c"), (3, 4, "c"), (3, 5, "d"))
          .toDF("x", "y", "z")
        for ((name, collect) <- Seq[(String, Column => Column)](
            "collect_list" -> (col => collect_list(col)),
            "collect_set" -> (col => collect_set(col)))) {
          val (_, cometPlan) = checkSparkAnswerAndOperator(
            df.groupBy($"x").agg(count_distinct($"y"), sort_array(collect($"z"))),
            Seq(classOf[CometHashAggregateExec]),
            classOf[ObjectHashAggregateExec],
            classOf[LocalTableScanExec])
          assert(
            cometPlan.toString.contains(s"merge_$name"),
            s"Expected $name PartialMerge stage to run natively; plan:\n$cometPlan")
        }
      }
    }
  }

  test("float collect_set merges Spark partials natively on Spark 4.2 (issue #7203)") {
    assume(isSpark42Plus, "Spark 4.2 normalizes floating-point collect_set buffers")
    // SQL fixtures cover the answers and fallback matrix. This mixed plan needs operator exclusions
    // and assertions on the consumed plan, which a plain SQL query directive cannot express.
    for {
      adaptive <- Seq(false, true)
      objectHash <- Seq(false, true)
    } {
      withSQLConf(
        COMET_EXEC_STRICT_FLOATING_POINT.key -> "false",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString,
        SQLConf.USE_OBJECT_HASH_AGG.key -> objectHash.toString,
        SQLConf.SHUFFLE_PARTITIONS.key -> "2",
        CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "false") {
        val data = Seq(
          (1, 1, Some(Double.NaN)),
          (1, 2, Some(Double.NaN)),
          (1, 3, Some(-0.0d)),
          (1, 4, Some(0.0d)),
          (1, 5, Some(1.0d)),
          (1, 6, None),
          (2, 1, None))
        val df = data
          .toDF()
          .groupBy("_1")
          .agg(
            count_distinct(col("_2")),
            sort_array(collect_set(col("_3").cast("FLOAT"))),
            sort_array(collect_set(col("_3"))))
        val (_, plan) = checkSparkAnswerAndOperator(
          df,
          Seq(classOf[CometBaseAggregateExec]),
          classOf[ObjectHashAggregateExec],
          classOf[SortAggregateExec],
          classOf[SortExec],
          classOf[LocalTableScanExec])
        assert(collect(plan) { case s: LocalTableScanExec => s }.nonEmpty, plan)
        val nativeAggregates = collect(plan) { case a: CometBaseAggregateExec => a }
        val sparkAggregates = collect(plan) { case a: BaseAggregateExec => a }
        assert(nativeAggregates.exists(_.modes.contains(PartialMerge)), plan)
        assert(nativeAggregates.exists(_.modes.contains(Final)), plan)
        assert(!nativeAggregates.exists(_.modes == Seq(Partial)), plan)
        assert(sparkAggregates.nonEmpty, plan)
        assert(sparkAggregates.forall(_.aggregateExpressions.forall(_.mode == Partial)), plan)
      }
    }
  }

  test("nested float collect_set preserves DISTINCT paths (issue #7203)") {
    // SQL fixtures check native input. Also consume Spark's serialized complex partial buffers,
    // and ensure the existing strict-mode fallback is not bypassed by the scalar-only guard.
    val data = Seq(
      (1, 1, Some(Double.NaN)),
      (1, 2, Some(Double.NaN)),
      (1, 3, Some(-0.0d)),
      (1, 4, Some(0.0d)),
      (1, 5, Some(1.0d)),
      (1, 6, None),
      (2, 1, None))
    val local = data.toDF("grp", "id", "d")
    withTempPath { path =>
      local.write.parquet(path.getCanonicalPath)
      for {
        adaptive <- Seq(false, true)
        strict <- Seq(false, true)
        sparkPartial <- Seq(false, true)
      } {
        withSQLConf(
          COMET_EXEC_STRICT_FLOATING_POINT.key -> strict.toString,
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString,
          SQLConf.SHUFFLE_PARTITIONS.key -> "2",
          CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "false") {
          val input = if (sparkPartial) local else spark.read.parquet(path.getCanonicalPath)
          val query = input
            .groupBy("grp")
            .agg(
              count_distinct(col("id")),
              expr("sort_array(transform(collect_set(array(d)), x -> CAST(x AS STRING)))"),
              expr("sort_array(transform(collect_set(named_struct('v', d)), " +
                "x -> CAST(x AS STRING)))"))
          val (_, plan) = if (strict && !isSpark42Plus) {
            checkSparkAnswerAndFallbackReason(query, "not fully compatible with Spark")
          } else {
            checkSparkAnswerAndOperator(
              query,
              Seq(classOf[CometBaseAggregateExec]),
              classOf[ObjectHashAggregateExec],
              classOf[SortAggregateExec],
              classOf[LocalTableScanExec])
          }
          val nativeCollect = collect(plan) {
            case a: CometBaseAggregateExec
                if a.aggregateExpressions.exists(_.aggregateFunction.isInstanceOf[CollectSet]) =>
              a
          }
          val sparkCollect = collect(plan) {
            case a: BaseAggregateExec
                if a.aggregateExpressions.exists(_.aggregateFunction.isInstanceOf[CollectSet]) =>
              a
          }
          if (strict && !isSpark42Plus) {
            assert(nativeCollect.isEmpty, plan)
            assert(
              sparkCollect.exists(_.aggregateExpressions.exists(_.mode == PartialMerge)),
              plan)
          } else {
            val modes = nativeCollect.flatMap(_.aggregateExpressions.collect {
              case a if a.aggregateFunction.isInstanceOf[CollectSet] => a.mode
            })
            assert(modes.contains(PartialMerge), plan)
            assert(modes.contains(Final), plan)
            assert(modes.contains(Partial) == !sparkPartial, plan)
            assert(sparkCollect.nonEmpty == sparkPartial, plan)
            assert(sparkCollect.forall(_.aggregateExpressions.forall(_.mode == Partial)), plan)
          }
        }
      }
    }
  }

  test("collect_set of binary decodes Spark's byte-array buffer elements in PartialMerge") {
    // Spark's CollectSet stores each binary value in its serialized buffer as an UnsafeArrayData
    // of bytes (bufferElementType ArrayType(ByteType)) and unwraps it in eval, while CollectList
    // stores plain binary. A native PartialMerge over a Spark partial must unwrap it as well,
    // rather than return the wrapper's header and padding as the value.
    withSQLConf(CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "false") {
      for (query <- Seq(
          "SELECT x, count(DISTINCT y), collect_set(b) " +
            "FROM VALUES (1, 1, X'ABCD'), (1, 2, X'ABCD') AS t(x, y, b) GROUP BY x",
          "SELECT x, count(DISTINCT y), sort_array(collect_set(b)), " +
            "sort_array(collect_list(b)) FROM VALUES (1, 1, X'ABCD'), (1, 2, X''), " +
            "(1, 3, NULL), (1, 4, X'ABCD'), (2, 1, X'00FF'), (2, 2, unhex(repeat('5A', 70))), " +
            "(2, 3, X'00FF') AS t(x, y, b) GROUP BY x")) {
        val (_, cometPlan) = checkSparkAnswerAndOperator(
          sql(query),
          Seq(classOf[CometHashAggregateExec]),
          classOf[ObjectHashAggregateExec],
          classOf[LocalTableScanExec])
        val sparkPartials = collect(cometPlan) {
          case agg: ObjectHashAggregateExec
              if agg.aggregateExpressions.forall(_.mode == Partial) =>
            agg
        }
        assert(sparkPartials.nonEmpty, s"Expected a Spark partial aggregate; plan:\n$cometPlan")
        assert(
          cometPlan.toString.contains("merge_collect_set"),
          s"Expected the collect_set PartialMerge stage to run natively; plan:\n$cometPlan")
      }
    }
  }

  test("collect_list/collect_set of ANSI intervals decode Spark's buffer in PartialMerge") {
    // Spark stores a year-month interval as an int of months and a day-time interval as a long
    // of microseconds. The inline VALUES relation keeps the partial in Spark, which serializes
    // them in its collect buffer for the native PartialMerge to decode.
    withSQLConf(CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "false") {
      for {
        (first, second) <- Seq(
          ("INTERVAL '1-2' YEAR TO MONTH", "INTERVAL '-3-4' YEAR TO MONTH"),
          ("INTERVAL '3 04:05:06' DAY TO SECOND", "INTERVAL '-5 06:07:08' DAY TO SECOND"))
        fn <- Seq("collect_list", "collect_set")
        query <- Seq(
          s"SELECT x, count(DISTINCT y), size($fn(v)) " +
            s"FROM VALUES (1, 1, $first), (1, 2, $first) AS t(x, y, v) GROUP BY x",
          // Each group collects a single distinct value, so its result does not depend on order.
          s"SELECT x, count(DISTINCT y), $fn(v) " +
            s"FROM VALUES (1, 1, $first), (1, 2, $first), (2, 1, $second) AS t(x, y, v) " +
            "GROUP BY x")
      } {
        val (_, cometPlan) = checkSparkAnswerAndOperator(
          sql(query),
          Seq(classOf[CometHashAggregateExec]),
          classOf[ObjectHashAggregateExec],
          classOf[LocalTableScanExec])
        assert(
          cometPlan.toString.contains(s"merge_$fn"),
          s"Expected the $fn PartialMerge stage to run natively; plan:\n$cometPlan")
      }
    }
  }

  test("collect_list/collect_set state the native PartialMerge cannot decode stays in Spark") {
    // The native PartialMerge decodes ANSI intervals only as top-level elements, and calendar
    // intervals not at all, so a Spark partial's buffer holding them keeps a Spark PartialMerge.
    withSQLConf(CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "false") {
      for {
        value <- Seq(
          "make_interval(0, 1, 0, 2)",
          "named_struct('v', INTERVAL '1-2' YEAR TO MONTH)",
          "array(INTERVAL '3 04:05:06' DAY TO SECOND)")
        fn <- Seq("collect_list", "collect_set")
      } {
        checkSparkAnswerAndFallbackReason(
          s"SELECT x, count(DISTINCT y), size($fn(v)) " +
            s"FROM VALUES (1, 1, $value), (1, 2, $value) AS t(x, y, v) GROUP BY x",
          "Spark PartialMerge aggregate without Comet Partial requires compatible " +
            "intermediate buffer formats")
      }
    }
  }

  test("native collect_list merge stages over a Spark partial are restored for a Spark final") {
    // The JVM shuffle cannot carry the native interval list state, so the exchange above the
    // native merge stages, and the final behind it, stay in Spark. The merges read the buffer of
    // a partial that is already in Spark, so the repair must restore the merges instead.
    for (adaptive <- Seq(false, true)) {
      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString,
        CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "false",
        CometConf.COMET_SHUFFLE_MODE.key -> "jvm") {
        val (_, cometPlan) = checkSparkAnswer(
          "SELECT x, count(DISTINCT y), size(collect_list(v)) FROM VALUES " +
            "(1, 1, INTERVAL '1-2' YEAR TO MONTH), (1, 2, INTERVAL '-3-4' YEAR TO MONTH) " +
            "AS t(x, y, v) GROUP BY x")
        assert(
          collect(cometPlan) { case agg: CometHashAggregateExec => agg }.isEmpty,
          s"Expected every aggregate stage to stay in Spark; plan:\n$cometPlan")
      }
    }
  }

  test("collect_list merge stages stay in Spark when a distinct SUM keeps the upper stages") {
    // A grouped SUM at maximum decimal precision keeps the upper two stages of the distinct
    // rewrite in Spark. The collect_list PartialMerge below them must stay in Spark as well:
    // a native one would hand native list state to a Spark consumer that reads Spark's
    // serialized buffer.
    val df = Seq((1, "1.50", "a"), (1, "2.25", "b"), (1, "1.50", "c"), (2, "3.00", "d"))
      .toDF("k", "d", "v")
      .selectExpr("k", "CAST(d AS DECIMAL(30, 2)) AS d", "v")
    withParquetTable(df, "t_sum_distinct_collect") {
      val (_, cometPlan) = checkSparkAnswerAndFallbackReason(
        "SELECT k, sum(DISTINCT d), sort_array(collect_list(v)) " +
          "FROM t_sum_distinct_collect GROUP BY k",
        "Partial-merge aggregate disabled")
      assert(
        collect(cometPlan) { case agg: CometHashAggregateExec => agg }.isEmpty,
        s"Expected every aggregate stage to stay in Spark; plan:\n$cometPlan")
    }
  }

  test("min/max floating point with negative zero") {
    val r = new Random(42)
    val schema = StructType(
      Seq(
        StructField("float_col", DataTypes.FloatType, nullable = true),
        StructField("double_col", DataTypes.DoubleType, nullable = true)))
    val df = FuzzDataGenerator.generateDataFrame(
      r,
      spark,
      schema,
      1000,
      DataGenOptions(generateNegativeZero = true))
    withTempDir { dir =>
      // Spark returns the first of equal values, so both engines have to read the rows in the
      // same order: write a single file, which each of them reads in one task.
      val path = new Path(dir.toString, "tbl").toString
      df.repartition(1).write.parquet(path)
      spark.read.parquet(path).createOrReplaceTempView("tbl")

      for (col <- Seq("float_col", "double_col")) {
        // assert that data contains positive and negative zero
        assert(spark.sql(s"select * from tbl where cast($col as string) = '0.0'").count() > 0)
        assert(spark.sql(s"select * from tbl where cast($col as string) = '-0.0'").count() > 0)
        for (agg <- Seq("min", "max")) {
          // min and max follow Spark's float ordering natively, so strict mode keeps them native.
          withSQLConf(COMET_EXEC_STRICT_FLOATING_POINT.key -> "true") {
            checkSparkAnswerAndOperator(
              s"select $agg($col) from tbl where cast($col as string) in ('0.0', '-0.0')")
          }
          checkSparkAnswer(
            s"select $col, count(*) from tbl " +
              s"where cast($col as string) in ('0.0', '-0.0') group by $col")
        }
      }
    }
  }

  test("avg decimal") {
    withTempDir { dir =>
      val path = new Path(dir.toURI.toString, "test.parquet")
      val filename = path.toString
      val random = new Random(42)
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        ParquetGenerator.makeParquetFile(
          random,
          spark,
          filename,
          10000,
          SchemaGenOptions(),
          DataGenOptions())
      }
      val tableName = "avg_decimal"
      withTable(tableName) {
        val table = spark.read.parquet(filename).coalesce(1)
        table.createOrReplaceTempView(tableName)
        checkSparkAnswerAndNumOfAggregates(
          s"SELECT c1, avg(c7) FROM $tableName GROUP BY c1 ORDER BY c1",
          2)
      }
    }
  }

  // Regression test for the approx_percentile distinct-aggregate crash: an aggregate with an
  // incompatible intermediate buffer (percentile_approx) combined with a distinct aggregate is
  // rewritten by Spark into a multi-stage plan. If part of that chain runs in Comet and part in
  // Spark, the incompatible buffer crosses the boundary and crashes. Here we force the split with
  // the partial/final debug configs and assert results still match Spark (the whole chain must
  // fall back to Spark). See https://github.com/apache/datafusion-comet/issues/4813.
  test("approx_percentile with distinct aggregate does not split across Comet and Spark") {
    val data = (0 until 500).map(i => (i % 10, i % 100, i % 37))
    withParquetTable(data, "tbl", false) {
      for (disablePartial <- Seq(false, true);
        disableFinal <- Seq(false, true);
        groupBy <- Seq("", " GROUP BY _1")) {
        withSQLConf(
          CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
          CometConf.COMET_SHUFFLE_MODE.key -> "native",
          SQLConf.USE_OBJECT_HASH_AGG.key -> "true",
          CometConf.COMET_ENABLE_PARTIAL_HASH_AGGREGATE.key -> (!disablePartial).toString,
          CometConf.COMET_ENABLE_FINAL_HASH_AGGREGATE.key -> (!disableFinal).toString) {
          checkSparkAnswer(
            s"SELECT percentile_approx(_2, 0.5), count(DISTINCT _3) FROM tbl$groupBy")
        }
      }
    }
  }

  test("disabled FIRST/LAST preserves percentile buffers with local Comet shuffle") {
    for {
      adaptive <- Seq(false, true)
      percentile <- Seq("percentile", "percentile_approx")
      mergeFunction <- Seq("first", "last")
    } {
      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString,
        SQLConf.SHUFFLE_PARTITIONS.key -> "4",
        s"spark.comet.expression.${mergeFunction.capitalize}.enabled" -> "false",
        CometConf.COMET_SHUFFLE_MODE.key -> "native") {
        val query = spark
          .range(0, 18, 1, 4)
          .selectExpr("id % 3 AS grouping_key", "id % 5 AS value")
          .groupBy("grouping_key")
          .agg(
            expr("count(DISTINCT value)").as("distinct_values"),
            expr(s"$percentile(value, 0.5)").as("percentile_value"),
            // The grouping key is constant within each group, so FIRST/LAST are deterministic.
            expr(s"$mergeFunction(grouping_key)").as("group_value"))
        val (_, executedPlan) = checkSparkAnswer(query)
        assert(collect(executedPlan) { case aggregate: CometHashAggregateExec =>
          aggregate
        }.isEmpty)
      }
    }
  }

  for (adaptive <- Seq(false, true)) {
    test(s"decimal AVG falls back across a Spark shuffle (AQE=$adaptive)") {
      withTempDir { dir =>
        val path = s"${dir.getAbsolutePath}/data"
        withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
          spark
            .range(0L, 8L, 1L, 4)
            .selectExpr("id", "CAST(200 AS DECIMAL(20, 2)) AS v")
            .write
            .parquet(path)
        }

        withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString,
          SQLConf.FILES_MAX_PARTITION_BYTES.key -> "1048576",
          SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> "false",
          CometConf.COMET_NATIVE_SCAN_ENABLED.key -> "false",
          CometConf.COMET_CONVERT_FROM_PARQUET_ENABLED.key -> "true",
          CometConf.COMET_SHUFFLE_ENABLED.key -> "false") {
          withParquetTable(path, "decimal_avg_fallback") {
            // The filter leaves three input partitions empty. Decimal AVG remains unsafe to
            // mix between engines because overflow nulls its count differently from Spark.
            val df = sql("SELECT AVG(v) FROM decimal_avg_fallback WHERE id = 1")
            val initialPlan = stripAQEPlan(df.queryExecution.executedPlan)
            checkAnswer(df, Seq(Row(new java.math.BigDecimal("200.000000"))))
            for (plan <- Seq(initialPlan, df.queryExecution.executedPlan)) {
              assert(collect(plan) { case agg: CometHashAggregateExec => agg }.isEmpty)
              val partials = collect(plan) {
                case agg: BaseAggregateExec
                    if agg.aggregateExpressions.forall(_.mode == Partial) =>
                  agg
              }
              assert(partials.size == 1)
              assert(partials.forall(_.getTagValue(CometExecRule.COMET_UNSAFE_PARTIAL).isDefined))
              // Falling back the aggregate must not discard the native filter/scan conversion.
              assert(collect(plan) { case filter: CometFilterExec => filter }.nonEmpty)
            }
            if (adaptive) {
              val stages = collect(df.queryExecution.executedPlan) {
                case stage: ShuffleQueryStageExec => stage
              }
              assert(stages.nonEmpty && stages.forall(_.isMaterialized))
            }

            // Compatible buffers may still use a native Partial and a Spark Final.
            val safe = sql("SELECT MIN(v), MAX(v) FROM decimal_avg_fallback WHERE id = 1")
            checkAnswer(
              safe,
              Seq(Row(new java.math.BigDecimal("200.00"), new java.math.BigDecimal("200.00"))))
            assert(collect(safe.queryExecution.executedPlan) { case agg: CometHashAggregateExec =>
              agg
            }.size == 1)

            // The same unsafe buffer is valid when both aggregate stages execute in Comet.
            withSQLConf(CometConf.COMET_SHUFFLE_ENABLED.key -> "true") {
              val native = sql("SELECT AVG(v) FROM decimal_avg_fallback WHERE id = 1")
              checkAnswer(native, Seq(Row(new java.math.BigDecimal("200.000000"))))
              assert(collect(native.queryExecution.executedPlan) {
                case agg: CometHashAggregateExec => agg
              }.size == 2)
            }
          }
        }
      }
    }
  }

  for (adaptive <- Seq(false, true)) {
    test(
      s"COUNT and repaired AVG preserve native partials across a Spark shuffle (AQE=$adaptive)") {
      withTempDir { dir =>
        val path = s"${dir.getAbsolutePath}/data"
        withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
          spark
            .range(0L, 8L, 1L, 4)
            .selectExpr("id", "CAST(1 AS BIGINT) AS v")
            .write
            .parquet(path)
        }

        withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString,
          SQLConf.FILES_MAX_PARTITION_BYTES.key -> "1048576",
          SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> "false",
          CometConf.COMET_NATIVE_SCAN_ENABLED.key -> "false",
          CometConf.COMET_CONVERT_FROM_PARQUET_ENABLED.key -> "true",
          CometConf.COMET_SHUFFLE_ENABLED.key -> "false",
          CometConf.COMET_ENABLE_FINAL_HASH_AGGREGATE.key -> "true") {
          withParquetTable(path, "count_avg_fallback") {
            assert(sql("SELECT * FROM count_avg_fallback").rdd.getNumPartitions == 4)
            // Three partitions have no surviving rows, so AVG has no update_batch call.
            // Its repaired (0.0, 0) state and COUNT's zero buffer are both safe for Spark Final.
            // Keep Final enabled so the Spark shuffle determines the execution boundary.
            val df = sql("SELECT COUNT(*), AVG(v) FROM count_avg_fallback WHERE id = 1")
            val initialPlan = stripAQEPlan(df.queryExecution.executedPlan)
            checkAnswer(df, Seq(Row(1L, 1.0)))
            for (plan <- Seq(initialPlan, df.queryExecution.executedPlan)) {
              val partials = collect(plan) {
                case agg: CometHashAggregateExec if agg.modes == Seq(Partial) => agg
              }
              assert(partials.size == 1)
              val finals = collect(plan) {
                case agg: BaseAggregateExec
                    if agg.aggregateExpressions.map(_.mode).distinct == Seq(Final) =>
                  agg
              }
              assert(finals.size == 1)
              assert(collect(plan) { case filter: CometFilterExec => filter }.nonEmpty)
            }
            withSQLConf(
              CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
              CometConf.COMET_SHUFFLE_MODE.key -> "native") {
              // The fully native aggregate path remains enabled as well.
              val native =
                sql("SELECT COUNT(*), AVG(v) FROM count_avg_fallback WHERE id = 1")
              val initialNativePlan = stripAQEPlan(native.queryExecution.executedPlan)
              checkAnswer(native, Seq(Row(1L, 1.0)))
              for (plan <- Seq(initialNativePlan, native.queryExecution.executedPlan)) {
                assert(collect(plan) { case agg: CometHashAggregateExec => agg }.size == 2)
              }
            }
          }
        }
      }
    }

    test(s"COUNT preserves safe native partials across a Spark shuffle (AQE=$adaptive)") {
      val data = Seq((0, None), (0, None), (1, Some(3)), (1, None), (1, Some(4)))
      withParquetTable(data, "count_fallback", false) {
        withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString,
          SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> "false",
          CometConf.COMET_SHUFFLE_ENABLED.key -> "false",
          CometConf.COMET_ENABLE_FINAL_HASH_AGGREGATE.key -> "true") {
          for (query <- Seq(
              "SELECT _1, COUNT(_2), COUNT(*) FROM count_fallback GROUP BY _1",
              "SELECT COUNT(_2), COUNT(*) FROM count_fallback WHERE _1 < 0")) {
            val df = sql(query)
            val initialPlan = stripAQEPlan(df.queryExecution.executedPlan)
            assert(collect(initialPlan) {
              case agg: CometHashAggregateExec if agg.modes == Seq(Partial) => agg
            }.size == 1)
            assert(collect(initialPlan) {
              case agg: BaseAggregateExec
                  if agg.aggregateExpressions.map(_.mode).distinct == Seq(Final) =>
                agg
            }.size == 1)
            checkSparkAnswer(df)
          }
        }
      }
    }

    for (fn <- Seq("collect_list", "collect_set")) {
      test(s"$fn falls back when enabled native shuffle is ineligible (AQE=$adaptive)") {
        val data = (0 until 30).map(i => (i % 3, if (i % 7 == 0) None else Some(i % 5)))
        withParquetTable(data, "collect_fallback", false) {
          withSQLConf(
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString,
            SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> "false",
            SQLConf.USE_OBJECT_HASH_AGG.key -> "true",
            CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
            CometConf.COMET_SHUFFLE_MODE.key -> "native",
            CometConf.COMET_SHUFFLE_NATIVE_HASH_PARTITIONING_ENABLED.key -> "false") {
            // Integer keys isolate this from the separate wide-decimal shuffle fix in #6005.
            // The native Partial emits an Array buffer, but Spark's Final expects Binary.
            val query = s"SELECT _1, sort_array($fn(_2)), COUNT(*) " +
              "FROM collect_fallback WHERE _1 >= 0 GROUP BY _1"
            val df = sql(query)
            val initialPlan = stripAQEPlan(df.queryExecution.executedPlan)
            checkSparkAnswer(df)
            for (plan <- Seq(initialPlan, df.queryExecution.executedPlan)) {
              assert(collect(plan) { case agg: CometHashAggregateExec => agg }.isEmpty)
              val partials = collect(plan) {
                case agg: BaseAggregateExec
                    if agg.aggregateExpressions.map(_.mode).distinct == Seq(Partial) =>
                  agg
              }
              assert(partials.size == 1)
              assert(partials.head.getTagValue(CometExecRule.COMET_UNSAFE_PARTIAL).isDefined)
              assert(collect(plan) { case filter: CometFilterExec => filter }.nonEmpty)
            }
            // A fully native producer/consumer pair can still use its native buffer format.
            withSQLConf(CometConf.COMET_SHUFFLE_NATIVE_HASH_PARTITIONING_ENABLED.key -> "true") {
              val native = sql(query)
              checkSparkAnswer(native)
              assert(getNumCometHashAggregate(native) == 2)
            }
          }
        }
      }
    }

    for (fn <- Seq("percentile", "collect_list", "sum")) {
      test(
        s"$fn preserves aggregate buffers with an unsupported array hash key (AQE=$adaptive)") {
        withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString,
          SQLConf.SHUFFLE_PARTITIONS.key -> "4",
          CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
          CometConf.COMET_SHUFFLE_MODE.key -> "native",
          CometConf.COMET_SHUFFLE_NATIVE_HASH_PARTITIONING_ENABLED.key -> "true") {
          withTempView("array_key_aggregate") {
            // The array key itself makes native shuffle ineligible; no feature is disabled.
            // https://github.com/apache/datafusion-comet/issues/5419#issuecomment-5464233245
            spark
              .range(0, 18, 1, 4)
              .selectExpr("id % 3 AS k", "id % 5 AS v")
              .createOrReplaceTempView("array_key_aggregate")
            val aggregate = if (fn == "percentile") "percentile(v, 0.5)" else s"$fn(v)"
            val query = s"SELECT array(k) AS ak, $aggregate " +
              "FROM array_key_aggregate GROUP BY array(k)"

            def normalizedRows(df: DataFrame): Seq[Row] = {
              df.collect()
                .toSeq
                .map { row =>
                  // Keep the reported collect_list SQL unchanged, normalizing its order only
                  // after execution so another expression cannot cause an earlier fallback.
                  if (fn == "collect_list") {
                    Row(row.getSeq[Long](0), row.getSeq[Long](1).sorted)
                  } else {
                    row
                  }
                }
                .sortBy(_.getSeq[Long](0).head)
            }

            // Spark 3's withSQLConf returns Unit, so capture the baseline inside its body.
            var expected: Seq[Row] = Seq.empty
            withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
              expected = normalizedRows(sql(query))
            }
            val df = sql(query)
            val initialPlan = stripAQEPlan(df.queryExecution.executedPlan)
            // Execute this same DataFrame before inspecting its materialized AQE plan.
            assert(normalizedRows(df) == expected)
            for (plan <- Seq(initialPlan, df.queryExecution.executedPlan)) {
              val exchanges = collect(plan) { case exchange: ShuffleExchangeExec => exchange }
              assert(exchanges.size == 1, s"$plan")
              assert(exchanges.head.outputPartitioning match {
                case HashPartitioning(Seq(key), 4) => key.dataType.isInstanceOf[ArrayType]
                case _ => false
              })
              assert(collect(plan) { case exchange: CometShuffleExchangeExec =>
                exchange
              }.isEmpty)
              val partials = collect(plan) {
                case agg: BaseAggregateExec
                    if agg.aggregateExpressions.map(_.mode).distinct == Seq(Partial) =>
                  agg
              }
              val finals = collect(plan) {
                case agg: BaseAggregateExec
                    if agg.aggregateExpressions.map(_.mode).distinct == Seq(Final) =>
                  agg
              }
              assert(finals.size == 1, s"$plan")
              val nativeAggregates = collect(plan) { case agg: CometHashAggregateExec => agg }
              if (fn == "sum") {
                // SUM's Long buffer is safe for Spark's final, so retain its native partial.
                assert(nativeAggregates.size == 1, s"$plan")
                assert(nativeAggregates.head.modes == Seq(Partial))
                assert(partials.isEmpty, s"$plan")
              } else {
                assert(nativeAggregates.isEmpty, s"$plan")
                assert(partials.size == 1, s"$plan")
                assert(partials.head.getTagValue(CometExecRule.COMET_UNSAFE_PARTIAL).isDefined)
                assert(collect(partials.head.child) { case project: CometProjectExec =>
                  project
                }.nonEmpty)
              }
            }
            if (adaptive) {
              val stages = collect(df.queryExecution.executedPlan) {
                case stage: ShuffleQueryStageExec => stage
              }
              assert(stages.nonEmpty && stages.forall(_.isMaterialized))
            }
          }
        }
      }
    }
  }

  test("stddev_pop should return NaN for some cases") {
    withSQLConf(CometConf.COMET_SHUFFLE_ENABLED.key -> "true") {
      Seq(true, false).foreach { nullOnDivideByZero =>
        withSQLConf("spark.sql.legacy.statisticalAggregate" -> nullOnDivideByZero.toString) {

          val data: Seq[(Float, Int)] = Seq((Float.PositiveInfinity, 1))
          withParquetTable(data, "tbl", false) {
            val df = sql("SELECT stddev_pop(_1), stddev_pop(_2) FROM tbl")
            checkSparkAnswerAndOperator(df)
          }
        }
      }
    }
  }

  test("count with aggregation filter") {
    withSQLConf(
      CometConf.COMET_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_MODE.key -> "jvm") {
      val df1 = sql("SELECT count(DISTINCT 2), count(DISTINCT 2,3)")
      checkSparkAnswer(df1)

      val df2 = sql("SELECT count(DISTINCT 2), count(DISTINCT 3,2)")
      checkSparkAnswer(df2)
    }
  }

  test("multiple column distinct count") {
    withSQLConf(
      CometConf.COMET_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_MODE.key -> "jvm") {
      val df1 = Seq(
        ("a", "b", "c"),
        ("a", "b", "c"),
        ("a", "b", "d"),
        ("x", "y", "z"),
        ("x", "q", null.asInstanceOf[String]))
        .toDF("key1", "key2", "key3")

      checkSparkAnswer(df1.agg(count_distinct($"key1", $"key2")))
      checkSparkAnswer(df1.agg(count_distinct($"key1", $"key2", $"key3")))
      checkSparkAnswer(df1.groupBy($"key1").agg(count_distinct($"key2", $"key3")))
    }
  }

  test("Only trigger Comet Final aggregation on Comet partial aggregation") {
    withTempView("lowerCaseData") {
      lowerCaseData.createOrReplaceTempView("lowerCaseData")
      withSQLConf(
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
        CometConf.COMET_SHUFFLE_MODE.key -> "jvm") {
        val df = sql("SELECT LAST(n) FROM lowerCaseData")
        checkSparkAnswer(df)
      }
    }
  }

  test(
    "Average expression in Comet Final should handle " +
      "all null inputs from partial Spark aggregation") {
    withTempView("allNulls") {
      allNulls.createOrReplaceTempView("allNulls")
      withSQLConf(
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
        CometConf.COMET_SHUFFLE_MODE.key -> "jvm") {
        val df = sql("select sum(a), avg(a) from allNulls")
        checkSparkAnswer(df)
      }
    }
  }

  test("decimal SUM partial stays in Spark when a later input cancels precision overflow") {
    // Keep all three values in one ordered input partition. Generated scalar Spark SUM can
    // retain the temporary 1.2 and return 0.6 after cancellation; native decimal SUM instead
    // makes that precision overflow sticky, or throws immediately in ANSI mode. A matching
    // (sum, isEmpty) buffer schema therefore does not establish forward interoperability.
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
      "spark.sql.files.minPartitionNum" -> "1",
      CometConf.COMET_ENABLE_FINAL_HASH_AGGREGATE.key -> "false",
      CometConf.COMET_SHUFFLE_ENABLED.key -> "false") {
      withTempPath { path =>
        spark
          .range(0, 3, 1, 1)
          .selectExpr("CAST(CASE WHEN id < 2 THEN '0.6' ELSE '-0.6' END AS DECIMAL(38,38)) AS v")
          .write
          .parquet(path.getCanonicalPath)
        withParquetTable(path.getCanonicalPath, "decimal_sum_cancellation") {
          for (ansi <- Seq(false, true)) {
            withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi.toString) {
              val df = sql("SELECT SUM(v) FROM decimal_sum_cancellation")
              val plan = df.queryExecution.executedPlan
              assert(collect(plan) { case agg: CometHashAggregateExec => agg }.isEmpty)
              val partials = collect(plan) {
                case agg: BaseAggregateExec
                    if agg.aggregateExpressions.map(_.mode).distinct == Seq(Partial) =>
                  agg
              }
              assert(partials.size == 1)
              assert(partials.head.getTagValue(CometExecRule.COMET_UNSAFE_PARTIAL).isDefined)
              assert(collect(plan) { case native: CometNativeExec => native }.nonEmpty)
              checkSparkAnswer(df)
              checkAnswer(df, Seq(Row(new java.math.BigDecimal("0.6"))))
            }
          }
        }
      }
    }
  }

  test("mixed engine sum/avg: Comet partial + Spark final matches Spark") {
    val data = (0 until 100).map(i => (i, i.toLong, i.toDouble, i % 7))
    withParquetTable(data, "tbl") {
      withSQLConf(
        CometConf.COMET_ENABLE_FINAL_HASH_AGGREGATE.key -> "false",
        CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
        CometConf.COMET_SHUFFLE_MODE.key -> "jvm") {
        checkSparkAnswer(
          "SELECT _4, SUM(_1), SUM(_2), SUM(_3), AVG(_1), AVG(_2), AVG(_3) FROM tbl GROUP BY _4")
      }
    }
  }

  test("mixed engine sum/avg: Spark partial + Comet final matches Spark") {
    val data = (0 until 100).map(i => (i, i.toLong, i.toDouble, i % 7))
    withParquetTable(data, "tbl") {
      withSQLConf(
        CometConf.COMET_ENABLE_PARTIAL_HASH_AGGREGATE.key -> "false",
        CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
        CometConf.COMET_SHUFFLE_MODE.key -> "jvm") {
        checkSparkAnswer(
          "SELECT _4, SUM(_1), SUM(_2), SUM(_3), AVG(_1), AVG(_2), AVG(_3) FROM tbl GROUP BY _4")
      }
    }
  }

  // collect_list has no Spark-compatible intermediate buffer: Spark declares BinaryType while the
  // native accumulator produces a list. Disabling either half of the aggregate must therefore
  // cascade so that neither half runs in Comet - a Spark final cannot read a Comet-produced list,
  // and adjustOutputForNativeState would misinterpret Spark's Binary buffer as a list if a Comet
  // final ran above a Spark partial. count(*) is included so the aggregate also carries a
  // buffer-compatible function, which is the shape most likely to be split by mistake. Disabling
  // ObjectHashAggregate plans the same aggregate as SortAggregateExec, which puts a sort between
  // each half and its exchange.
  for {
    (name, disabledHalf) <- Seq(
      ("Comet partial + Spark final", CometConf.COMET_ENABLE_FINAL_HASH_AGGREGATE),
      ("Spark partial + Comet final", CometConf.COMET_ENABLE_PARTIAL_HASH_AGGREGATE))
    objectHash <- Seq(true, false)
  } {
    val suffix = if (objectHash) "" else " with sort aggregates"
    test(s"mixed engine collect_list: $name matches Spark$suffix") {
      val data = (0 until 100).map(i => (if (i % 11 == 0) None else Some(i), i % 7))
      withParquetTable(data, "tbl") {
        withSQLConf(
          disabledHalf.key -> "false",
          SQLConf.USE_OBJECT_HASH_AGG.key -> objectHash.toString,
          CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
          CometConf.COMET_SHUFFLE_MODE.key -> "jvm") {
          val df = sql("SELECT _2, sort_array(collect_list(_1)), count(*) FROM tbl GROUP BY _2")
          checkSparkAnswer(df)
          val plan = stripAQEPlan(df.queryExecution.executedPlan)
          assert(plan.find(_.isInstanceOf[SortAggregateExec]).isDefined != objectHash, plan)
          // Without the cascade the surviving half would still convert, so pinning this at zero
          // is what keeps the test from passing on a regression.
          assert(plan.collect { case agg: CometBaseAggregateExec => agg }.isEmpty, plan)
        }
      }
    }
  }

  test("Aggregation without aggregate expressions should use correct result expressions") {
    withSQLConf(
      CometConf.COMET_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_MODE.key -> "jvm") {
      withTempDir { dir =>
        val path = new Path(dir.toURI.toString, "test")
        makeParquetFile(path, 10000, 10, false)
        withParquetTable(path.toUri.toString, "tbl") {
          val df = sql("SELECT _g5 FROM tbl GROUP BY _g1, _g2, _g3, _g4, _g5")
          checkSparkAnswerAndOperator(df)
        }
      }
    }
  }

  test("Final aggregation should not bind to the input of partial aggregation") {
    withSQLConf(
      CometConf.COMET_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_MODE.key -> "jvm") {
      Seq(true, false).foreach { dictionaryEnabled =>
        withTempDir { dir =>
          val path = new Path(dir.toURI.toString, "test")
          makeParquetFile(path, 10000, 10, dictionaryEnabled)
          withParquetTable(path.toUri.toString, "tbl") {
            val df = sql("SELECT * FROM tbl").groupBy("_g1").agg(sum($"_3" + $"_g3"))
            checkSparkAnswerAndOperator(df)
          }
        }
      }
    }
  }

  test("Ensure traversed operators during finding first partial aggregation are all native") {
    withTable("lineitem", "part") {
      withSQLConf(
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
        CometConf.COMET_SHUFFLE_MODE.key -> "jvm") {

        sql(
          "CREATE TABLE lineitem(l_extendedprice DOUBLE, l_quantity DOUBLE, l_partkey STRING) USING PARQUET")
        sql("INSERT INTO TABLE lineitem VALUES (1.0, 1.0, '1')")

        sql(
          "CREATE TABLE part(p_partkey STRING, p_brand STRING, p_container STRING) USING PARQUET")
        sql("INSERT INTO TABLE part VALUES ('1', 'Brand#23', 'MED BOX')")

        val df = sql("""select
            sum(l_extendedprice) / 7.0 as avg_yearly
            from
            lineitem,
            part
              where
              p_partkey = l_partkey
              and p_brand = 'Brand#23'
          and p_container = 'MED BOX'
          and l_quantity < (
            select
          0.2 * avg(l_quantity)
          from
          lineitem
          where
          l_partkey = p_partkey
          )""")
        checkAnswer(df, Row(null))
      }
    }
  }

  test("SUM decimal supports emit.first") {
    withSQLConf(
      SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> EliminateSorts.ruleName,
      CometConf.COMET_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_MODE.key -> "jvm") {
      Seq(true, false).foreach { dictionaryEnabled =>
        withTempDir { dir =>
          val path = new Path(dir.toURI.toString, "test")
          makeParquetFile(path, 10000, 10, dictionaryEnabled)
          withParquetTable(path.toUri.toString, "tbl") {
            checkSparkAnswerAndOperator(
              sql("SELECT * FROM tbl").sort("_g1").groupBy("_g1").agg(sum("_8")))
          }
        }
      }
    }
  }

  test("AVG decimal supports emit.first") {
    withSQLConf(
      SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> EliminateSorts.ruleName,
      CometConf.COMET_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_MODE.key -> "jvm") {
      Seq(true, false).foreach { dictionaryEnabled =>
        withTempDir { dir =>
          val path = new Path(dir.toURI.toString, "test")
          makeParquetFile(path, 10000, 10, dictionaryEnabled)
          withParquetTable(path.toUri.toString, "tbl") {
            checkSparkAnswerAndOperator(
              sql("SELECT * FROM tbl").sort("_g1").groupBy("_g1").agg(avg("_8")))
          }
        }
      }
    }
  }

  test("Fix NPE in partial decimal sum") {
    val table = "tbl"
    withTable(table) {
      withSQLConf(
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_SHUFFLE_ENABLED.key -> "false",
        CometConf.COMET_SHUFFLE_MODE.key -> "native") {
        withTable(table) {
          sql(s"CREATE TABLE $table(col DECIMAL(5, 2)) USING PARQUET")
          sql(s"INSERT INTO TABLE $table VALUES (CAST(12345.01 AS DECIMAL(5, 2)))")
          val df = sql(s"SELECT SUM(col + 100000.01) FROM $table")
          checkAnswer(df, Row(null))
        }
      }
    }
  }

  test("fix: Decimal Average should not enable native final aggregation") {
    withSQLConf(CometConf.COMET_SHUFFLE_ENABLED.key -> "true") {
      Seq(true, false).foreach { dictionaryEnabled =>
        withTempDir { dir =>
          val path = new Path(dir.toURI.toString, "test")
          makeParquetFile(path, 1000, 10, dictionaryEnabled)
          withParquetTable(path.toUri.toString, "tbl") {
            checkSparkAnswer("SELECT _g1, AVG(_7) FROM tbl GROUP BY _g1")
            checkSparkAnswer("SELECT _g1, AVG(_8) FROM tbl GROUP BY _g1")
            checkSparkAnswer("SELECT _g1, AVG(_9) FROM tbl GROUP BY _g1")
          }
        }
      }
    }
  }

  test("trivial case") {
    Seq(true, false).foreach { dictionaryEnabled =>
      withParquetTable((0 until 5).map(i => (i, i)), "tbl", dictionaryEnabled) {
        val df1 = sql("SELECT _2, SUM(_1) FROM tbl GROUP BY _2")
        checkAnswer(df1, Row(0, 0) :: Row(1, 1) :: Row(2, 2) :: Row(3, 3) :: Row(4, 4) :: Nil)

        val df2 = sql("SELECT _2, COUNT(_1) FROM tbl GROUP BY _2")
        checkAnswer(df2, Row(0, 1) :: Row(1, 1) :: Row(2, 1) :: Row(3, 1) :: Row(4, 1) :: Nil)

        val df3 = sql("SELECT COUNT(_1), COUNT(_2) FROM tbl")
        checkAnswer(df3, Row(5, 5) :: Nil)

        checkSparkAnswerAndOperator("SELECT _2, MIN(_1), MAX(_1) FROM tbl GROUP BY _2")
      }
    }
  }

  test("avg") {
    Seq(true, false).foreach { dictionaryEnabled =>
      withParquetTable(
        (0 until 10).map(i => ((i + 1) * (i + 1), (i + 1) / 2)),
        "tbl",
        dictionaryEnabled) {

        checkSparkAnswerAndOperator("SELECT _2, AVG(_1) FROM tbl GROUP BY _2")
        checkSparkAnswerAndOperator("SELECT AVG(_2) FROM tbl")
      }
    }
  }

  test("avg empty partial buffers cross engines in both directions") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.FILES_MAX_PARTITION_BYTES.key -> "1048576",
      SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> "false",
      CometConf.COMET_NATIVE_SCAN_ENABLED.key -> "false",
      CometConf.COMET_CONVERT_FROM_PARQUET_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_MODE.key -> "jvm") {
      withTempPath { path =>
        spark
          .range(0L, 8L, 1L, 4)
          .selectExpr("id", "cast(id + 10 as decimal(7, 2)) as price")
          .write
          .parquet(path.getCanonicalPath)
        withParquetTable(path.getCanonicalPath, "avg_empty_partials") {
          assert(sql("SELECT * FROM avg_empty_partials").rdd.getNumPartitions == 4)
          // One surviving partition and no surviving rows exercise empty buffers independently.
          // Spark rewrites the narrow decimal AVG to AVG(UnscaledValue(price)).
          for {
            (disabled, nativeMode) <- Seq(
              CometConf.COMET_ENABLE_FINAL_HASH_AGGREGATE -> Partial,
              CometConf.COMET_ENABLE_PARTIAL_HASH_AGGREGATE -> Final)
            predicate <- Seq("id = 1", "id < 0")
          } {
            withSQLConf(disabled.key -> "false") {
              val df = sql(s"SELECT AVG(id), AVG(price) FROM avg_empty_partials WHERE $predicate")
              checkSparkAnswer(df)
              assert(collect(df.queryExecution.executedPlan) { case a: CometHashAggregateExec =>
                a.modes
              }.flatten == Seq(nativeMode))
              assert(collect(df.queryExecution.executedPlan) { case a: HashAggregateExec =>
                a.aggregateExpressions.map(_.mode).distinct
              }.flatten == Seq(if (nativeMode == Partial) Final else Partial))
            }
          }
        }
      }
    }
  }

  test("struct min/max buffers cross engines in both directions") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
      // JVM columnar shuffle can carry Spark's partial rows to a native final.
      CometConf.COMET_SHUFFLE_MODE.key -> "jvm") {
      withTable("struct_min_max") {
        sql("CREATE TABLE struct_min_max(g int, ts bigint, s string) USING parquet")
        // Group 1 has a null deciding field, which sorts first on both engines.
        sql(
          "INSERT INTO struct_min_max VALUES (1, 5, 'b'), (1, 9, NULL), (1, NULL, 'z'), " +
            "(2, 1, '日本語'), (2, 1, 'a'), (3, NULL, NULL)")
        for {
          (disabled, nativeMode) <- Seq(
            CometConf.COMET_ENABLE_FINAL_HASH_AGGREGATE -> Partial,
            CometConf.COMET_ENABLE_PARTIAL_HASH_AGGREGATE -> Final)
        } {
          withSQLConf(disabled.key -> "false") {
            val df = sql(
              "SELECT g, min(struct(ts, s)), max(struct(ts, s)) FROM struct_min_max GROUP BY g")
            checkSparkAnswer(df)
            val plan = df.queryExecution.executedPlan
            assert(
              collect(plan) { case a: CometBaseAggregateExec => a.modes }.flatten ==
                Seq(nativeMode),
              plan)
            assert(
              collect(plan) { case a: SortAggregateExec =>
                a.aggregateExpressions.map(_.mode).distinct
              }.flatten == Seq(if (nativeMode == Partial) Final else Partial),
              plan)
          }
        }
      }
    }
  }

  test("count, avg with null") {
    Seq(false, true).foreach { dictionary =>
      withSQLConf("parquet.enable.dictionary" -> dictionary.toString) {
        val table = "test"
        withTable(table) {
          sql(s"create table $table(col1 int, col2 int) using parquet")
          sql(s"insert into $table values(1, 1), (2, 1), (3, 2), (null, 2), (null, 1)")
          checkSparkAnswerAndOperator(s"SELECT COUNT(col1) FROM $table")
          checkSparkAnswerAndOperator(s"SELECT col2, COUNT(col1) FROM $table GROUP BY col2")
          checkSparkAnswerAndOperator(s"SELECT avg(col1) FROM $table")
          checkSparkAnswerAndOperator(s"SELECT col2, avg(col1) FROM $table GROUP BY col2")
        }
      }
    }
  }

  test("SUM/AVG non-decimal overflow") {
    Seq(true, false).foreach { dictionaryEnabled =>
      withParquetTable(Seq((0, 100.toLong), (0, Long.MaxValue)), "tbl", dictionaryEnabled) {
        checkSparkAnswerAndOperator("SELECT SUM(_2) FROM tbl GROUP BY _1")
        checkSparkAnswerAndOperator("SELECT AVG(_2) FROM tbl GROUP BY _1")
      }
    }
  }

  test("simple SUM, COUNT, MIN, MAX, AVG with non-distinct group keys") {
    Seq(true, false).foreach { dictionaryEnabled =>
      withParquetTable((0 until 5).map(i => (i, i % 2)), "tbl", dictionaryEnabled) {
        val df1 = sql("SELECT _2, SUM(_1) FROM tbl GROUP BY _2")
        checkAnswer(df1, Row(0, 6) :: Row(1, 4) :: Nil)
        val df2 = sql("SELECT _2, COUNT(_1) FROM tbl GROUP BY _2")
        checkAnswer(df2, Row(0, 3) :: Row(1, 2) :: Nil)
        checkSparkAnswerAndOperator("SELECT _2, MIN(_1), MAX(_1) FROM tbl GROUP BY _2")
        checkSparkAnswerAndOperator("SELECT _2, AVG(_1) FROM tbl GROUP BY _2")
      }
    }
  }

  test("group-by on variable length types") {
    Seq(true, false).foreach { nativeShuffleEnabled =>
      Seq(true, false).foreach { dictionaryEnabled =>
        withSQLConf(
          CometConf.COMET_SHUFFLE_ENABLED.key -> nativeShuffleEnabled.toString,
          CometConf.COMET_SHUFFLE_MODE.key -> "native") {
          withParquetTable(
            (0 until 100).map(i => (i, (i % 10).toString)),
            "tbl",
            dictionaryEnabled) {
            val n = if (nativeShuffleEnabled) 2 else 1
            checkSparkAnswerAndNumOfAggregates("SELECT _2, SUM(_1) FROM tbl GROUP BY _2", n)
            checkSparkAnswerAndNumOfAggregates("SELECT _2, COUNT(_1) FROM tbl GROUP BY _2", n)
            checkSparkAnswerAndNumOfAggregates("SELECT _2, MIN(_1) FROM tbl GROUP BY _2", n)
            checkSparkAnswerAndNumOfAggregates("SELECT _2, MAX(_1) FROM tbl GROUP BY _2", n)
            checkSparkAnswerAndNumOfAggregates("SELECT _2, AVG(_1) FROM tbl GROUP BY _2", n)
          }
        }
      }
    }
  }

  test("grouping on struct containing map should fallback to Spark") {
    assume(isSpark41Plus, "Spark 4.1+ supports grouping on map-containing types")
    withSQLConf(
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_ENABLED.key -> "true") {
      val query =
        """SELECT col1.data['key']
          |FROM VALUES
          |  (NAMED_STRUCT('data', MAP('key', 'value', 'num', '42'))),
          |  (NAMED_STRUCT('data', MAP('key', 'other', 'num', '7')))
          |t (col1)
          |GROUP BY col1
          |HAVING col1.data['num'] IS NOT NULL
          |ORDER BY col1.data['key']
          |""".stripMargin

      val (_, cometPlan) =
        checkSparkAnswerAndFallbackReason(
          query,
          "Grouping on map-containing types is not supported")

      assert(
        stripAQEPlan(cometPlan).collect { case s: CometHashAggregateExec => s }.isEmpty,
        "Expected aggregate to fall back to Spark for grouping on Struct(Map(...))")
    }
  }

  test("simple SUM, COUNT, MIN, MAX, AVG with non-distinct + null group keys") {
    Seq(true, false).foreach { dictionaryEnabled =>
      withParquetTable(
        (0 until 10).map { i =>
          (i, if (i % 3 == 0) null.asInstanceOf[Int] else i % 3)
        },
        "tbl",
        dictionaryEnabled) {
        val df1 = sql("SELECT _2, SUM(_1) FROM tbl GROUP BY _2")
        checkAnswer(df1, Row(null.asInstanceOf[Int], 18) :: Row(1, 12) :: Row(2, 15) :: Nil)

        val df2 = sql("SELECT _2, COUNT(_1) FROM tbl GROUP BY _2")
        checkAnswer(df2, Row(null.asInstanceOf[Int], 4) :: Row(1, 3) :: Row(2, 3) :: Nil)

        val df3 = sql("SELECT _2, MIN(_1), MAX(_1) FROM tbl GROUP BY _2")
        checkAnswer(df3, Row(null.asInstanceOf[Int], 0, 9) :: Row(1, 1, 7) :: Row(2, 2, 8) :: Nil)
        checkSparkAnswerAndOperator(sql("SELECT _2, AVG(_1) FROM tbl GROUP BY _2"))
      }
    }
  }

  test("simple SUM, COUNT, MIN, MAX, AVG with null aggregates") {
    Seq(true, false).foreach { dictionaryEnabled =>
      withParquetTable(
        (0 until 10).map { i =>
          (
            if (i % 2 == 0) null.asInstanceOf[Int] else i,
            if (i % 3 == 0) null.asInstanceOf[Int] else i % 3)
        },
        "tbl",
        dictionaryEnabled) {
        val df1 = sql("SELECT _2, SUM(_1) FROM tbl GROUP BY _2")
        checkAnswer(df1, Row(null.asInstanceOf[Int], 12) :: Row(1, 8) :: Row(2, 5) :: Nil)

        val df2 = sql("SELECT _2, COUNT(_1) FROM tbl GROUP BY _2")
        checkAnswer(df2, Row(null.asInstanceOf[Int], 4) :: Row(1, 3) :: Row(2, 3) :: Nil)

        val df3 = sql("SELECT _2, MIN(_1), MAX(_1) FROM tbl GROUP BY _2")
        checkAnswer(df3, Row(null.asInstanceOf[Int], 0, 9) :: Row(1, 0, 7) :: Row(2, 0, 5) :: Nil)

        checkSparkAnswerAndOperator(sql("SELECT _2, AVG(_1) FROM tbl GROUP BY _2"))
      }
    }
  }

  test("simple SUM, MIN, MAX, AVG with all nulls") {
    Seq(true, false).foreach { dictionaryEnabled =>
      withParquetTable(
        (0 until 10).map { i =>
          (null.asInstanceOf[Int], if (i % 3 == 0) null.asInstanceOf[Int] else i % 3)
        },
        "tbl",
        dictionaryEnabled) {
        val df = sql("SELECT _2, SUM(_1) FROM tbl GROUP BY _2")
        checkAnswer(
          df,
          Seq(
            Row(null.asInstanceOf[Int], null.asInstanceOf[Int]),
            Row(1, null.asInstanceOf[Int]),
            Row(2, null.asInstanceOf[Int])))

        val df2 = sql("SELECT _2, MIN(_1), MAX(_1) FROM tbl GROUP BY _2")
        checkAnswer(
          df2,
          Seq(
            Row(null.asInstanceOf[Int], null.asInstanceOf[Int], null.asInstanceOf[Int]),
            Row(1, null.asInstanceOf[Int], null.asInstanceOf[Int]),
            Row(2, null.asInstanceOf[Int], null.asInstanceOf[Int])))
        checkSparkAnswerAndOperator(sql("SELECT _2, SUM(_1) FROM tbl GROUP BY _2"))
      }
    }
  }

  test("SUM, COUNT, MIN, MAX, AVG on float & double") {
    Seq(true, false).foreach { dictionaryEnabled =>
      withTempDir { dir =>
        val path = new Path(dir.toURI.toString, "test")
        makeParquetFile(path, 1000, 10, dictionaryEnabled)
        withParquetTable(path.toUri.toString, "tbl") {
          checkSparkAnswerAndOperator(
            "SELECT _g5, SUM(_5), COUNT(_5), MIN(_5), MAX(_5), AVG(_5) FROM tbl GROUP BY _g5")
          checkSparkAnswerAndOperator(
            "SELECT _g6, SUM(_6), COUNT(_6), MIN(_6), MAX(_6), AVG(_6) FROM tbl GROUP BY _g6")
        }
      }
    }
  }

  test("SUM, MIN, MAX, AVG for NaN, -0.0 and 0.0") {
    // NaN should be grouped together, and -0.0 and 0.0 should also be grouped together
    Seq(true, false).foreach { dictionaryEnabled =>
      val data: Seq[(Float, Int)] = Seq(
        (Float.NaN, 1),
        (-0.0.asInstanceOf[Float], 2),
        (0.0.asInstanceOf[Float], 3),
        (Float.NaN, 4))
      withSQLConf(CometConf.COMET_SHUFFLE_ENABLED.key -> "false") {
        withParquetTable(data, "tbl", dictionaryEnabled) {
          checkSparkAnswer("SELECT SUM(_2), MIN(_2), MAX(_2), _1 FROM tbl GROUP BY _1")
          checkSparkAnswer("SELECT MIN(_1), MAX(_1), MIN(_2), MAX(_2) FROM tbl")
          checkSparkAnswer("SELECT AVG(_2), _1 FROM tbl GROUP BY _1")
          checkSparkAnswer("SELECT AVG(_1), AVG(_2) FROM tbl")
        }
      }
    }
  }

  test("SUM/MIN/MAX/AVG on decimal") {
    Seq(true, false).foreach { dictionaryEnabled =>
      withTempDir { dir =>
        val path = new Path(dir.toURI.toString, "test")
        makeParquetFile(path, 1000, 10, dictionaryEnabled)
        withParquetTable(path.toUri.toString, "tbl") {
          checkSparkAnswer("SELECT _g1, SUM(_7), MIN(_7), MAX(_7), AVG(_7) FROM tbl GROUP BY _g1")
          checkSparkAnswer("SELECT _g1, SUM(_8), MIN(_8), MAX(_8), AVG(_8) FROM tbl GROUP BY _g1")
          checkSparkAnswer("SELECT _g1, SUM(_9), MIN(_9), MAX(_9), AVG(_9) FROM tbl GROUP BY _g1")
        }
      }
    }
  }

  test("multiple SUM/MIN/MAX/AVG on decimal and non-decimal") {
    Seq(true, false).foreach { dictionaryEnabled =>
      withTempDir { dir =>
        val path = new Path(dir.toURI.toString, "test")
        makeParquetFile(path, 1000, 10, dictionaryEnabled)
        withParquetTable(path.toUri.toString, "tbl") {
          checkSparkAnswer(
            "SELECT _g1, COUNT(_6), COUNT(_7), SUM(_6), SUM(_7), MIN(_6), MIN(_7), MAX(_6), MAX(_7), AVG(_6), AVG(_7) FROM tbl GROUP BY _g1")
          checkSparkAnswer(
            "SELECT _g1, COUNT(_7), COUNT(_8), SUM(_7), SUM(_8), MIN(_7), MIN(_8), MAX(_7), MAX(_8), AVG(_7), AVG(_8) FROM tbl GROUP BY _g1")
          checkSparkAnswer(
            "SELECT _g1, COUNT(_8), COUNT(_9), SUM(_8), SUM(_9), MIN(_8), MIN(_9), MAX(_8), MAX(_9), AVG(_8), AVG(_9) FROM tbl GROUP BY _g1")
          checkSparkAnswer(
            "SELECT _g1, COUNT(_9), COUNT(_1), SUM(_9), SUM(_1), MIN(_9), MIN(_1), MAX(_9), MAX(_1), AVG(_9), AVG(_1) FROM tbl GROUP BY _g1")
        }
      }
    }
  }

  test("SUM/AVG on decimal with different precisions") {
    Seq(true, false).foreach { dictionaryEnabled =>
      withTempDir { dir =>
        val path = new Path(dir.toURI.toString, "test")
        makeParquetFile(path, 1000, 10, dictionaryEnabled)
        withParquetTable(path.toUri.toString, "tbl") {
          Seq("SUM", "AVG").foreach { FN =>
            checkSparkAnswerAndOperator(
              s"SELECT _g1, $FN(_8 + CAST(1 AS DECIMAL(20, 10))) FROM tbl GROUP BY _g1")
            checkSparkAnswerAndOperator(
              s"SELECT _g1, $FN(_8 - CAST(-1 AS DECIMAL(10, 3))) FROM tbl GROUP BY _g1")
            checkSparkAnswerAndOperator(
              s"SELECT _g1, $FN(_9 * CAST(3.14 AS DECIMAL(4, 3))) FROM tbl GROUP BY _g1")
            checkSparkAnswerAndOperator(
              s"SELECT _g1, $FN(_9 / CAST(1.2345 AS DECIMAL(35, 10))) FROM tbl GROUP BY _g1")
          }
        }
      }
    }
  }

  test("SUM decimal with DF") {
    Seq(true, false).foreach { dictionaryEnabled =>
      Seq(true, false).foreach { nativeShuffleEnabled =>
        withSQLConf(
          CometConf.COMET_SHUFFLE_ENABLED.key -> nativeShuffleEnabled.toString,
          CometConf.COMET_SHUFFLE_MODE.key -> "native") {
          withTempDir { dir =>
            val path = new Path(dir.toURI.toString, "test")
            makeParquetFile(path, 1000, 20, dictionaryEnabled)
            withParquetTable(path.toUri.toString, "tbl") {
              // Spark rewrites _7's small decimal SUM to Long; _8 and _9 remain decimal and
              // cannot use a native Partial when the Final runs in Spark.
              val expectedNumOfCometAggregates = if (nativeShuffleEnabled) 2 else 1
              val expectedNumOfDecimalAggregates = if (nativeShuffleEnabled) 2 else 0

              checkSparkAnswerAndNumOfAggregates(
                "SELECT _g2, SUM(_7) FROM tbl GROUP BY _g2",
                expectedNumOfCometAggregates)
              checkSparkAnswerAndNumOfAggregates(
                "SELECT _g3, SUM(_8) FROM tbl GROUP BY _g3",
                expectedNumOfDecimalAggregates)
              checkSparkAnswerAndNumOfAggregates(
                "SELECT _g4, SUM(_9) FROM tbl GROUP BY _g4",
                expectedNumOfDecimalAggregates)
              checkSparkAnswerAndNumOfAggregates(
                "SELECT SUM(_7) FROM tbl",
                expectedNumOfCometAggregates)
              checkSparkAnswerAndNumOfAggregates(
                "SELECT SUM(_8) FROM tbl",
                expectedNumOfDecimalAggregates)
              checkSparkAnswerAndNumOfAggregates(
                "SELECT SUM(_9) FROM tbl",
                expectedNumOfDecimalAggregates)
            }
          }
        }
      }
    }
  }

  test("COUNT/MIN/MAX on date, timestamp") {
    Seq(true, false).foreach { dictionaryEnabled =>
      withTempDir { dir =>
        val path = new Path(dir.toURI.toString, "test")
        makeParquetFile(path, 1000, 10, dictionaryEnabled)
        withParquetTable(path.toUri.toString, "tbl") {
          checkSparkAnswerAndOperator(
            "SELECT _g1, COUNT(_10), MIN(_10), MAX(_10) FROM tbl GROUP BY _g1")
          checkSparkAnswerAndOperator(
            "SELECT _g1, COUNT(_11), MIN(_11), MAX(_11) FROM tbl GROUP BY _g1")
          checkSparkAnswerAndOperator(
            "SELECT _g1, COUNT(_12), MIN(_12), MAX(_12) FROM tbl GROUP BY _g1")
        }
      }
    }
  }

  test("single group-by column + aggregate column, multiple batches, no null") {
    val numValues = 10000

    Seq(1, 100, 10000).foreach { numGroups =>
      Seq(128, 1024, numValues + 1).foreach { batchSize =>
        Seq(true, false).foreach { dictionaryEnabled =>
          withSQLConf(
            SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "true",
            CometConf.COMET_BATCH_SIZE.key -> batchSize.toString) {
            withParquetTable(
              (0 until numValues).map(i => (i, Random.nextInt() % numGroups)),
              "tbl",
              dictionaryEnabled) {
              withView("v") {
                sql("CREATE TEMP VIEW v AS SELECT _1, _2 FROM tbl ORDER BY _1")
                checkSparkAnswerAndOperator(
                  "SELECT _2, SUM(_1), SUM(DISTINCT _1), MIN(_1), MAX(_1), COUNT(_1)," +
                    " COUNT(DISTINCT _1), AVG(_1)" +
                    " FROM v GROUP BY _2 ORDER BY _2")
              }
            }
          }
        }
      }
    }
  }

  test("partialMerge - cnt distinct + sum") {
    withTempDir(dir => {
      withSQLConf("spark.comet.enabled" -> "false") {
        withView("t") {
          sql("""
              CREATE OR REPLACE TEMP VIEW t (v, v1, i) AS
              VALUES
                ('c',  'a',  1),
                ('c1', 'a1', 1),
                ('c2', 'a2', 2),
                ('c3', 'a3', 2),
                ('c4', 'a4', 2),
                ('c',  'a',  1),
                ('c1', 'a1', 1),
                ('c2', 'a2', 2),
                ('c3', 'a3', 2),
                ('c4', 'a4', 2),
                ('c',  'a',  1),
                ('c1', 'a1', 1),
                ('c2', 'a2', 2),
                ('c3', 'a3', 2),
                ('c4', 'a4', 2)
              """)
          sql("select * from t")
            .repartition(3)
            .write
            .mode("overwrite")
            .parquet(dir.getAbsolutePath)
        }
      }

      withSQLConf(
        CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
        "spark.comet.exec.shuffle.fallbackToColumnar" -> "false",
        "spark.comet.enabled" -> "true") {
        spark.read.parquet(dir.getAbsolutePath).createOrReplaceTempView("t2")
        checkSparkAnswerAndOperator("SELECT i, sum(v1), count(distinct v) FROM t2 group by i")
      }
    })
  }

  test("partialMerge - distinct + non-distinct aggregates (Expand pattern)") {
    withParquetTable((1 to 100).map(i => (i, i.toString)), "tbl", false) {
      checkSparkAnswerAndOperator("SELECT avg(_1), sum(_1), count(distinct _1) FROM tbl")

      checkSparkAnswerAndOperator(
        "SELECT max(_1), count(distinct _1), sum(distinct _1), sum(1) FROM tbl")

      // Exercises the Expand plan for a non-COUNT distinct (AVG(DISTINCT)) mixed with a
      // non-distinct aggregate, so the PartialMerge stage has to survive for a float-producing
      // distinct aggregate.
      checkSparkAnswerAndOperator("SELECT avg(distinct _1), sum(_1) FROM tbl")
    }
  }

  test("multiple group-by columns + single aggregate column (first/last), with nulls") {
    val numValues = 10000

    Seq(1, 100, numValues).foreach { numGroups =>
      Seq(128, numValues + 100).foreach { batchSize =>
        Seq(true, false).foreach { dictionaryEnabled =>
          withSQLConf(
            SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "true",
            CometConf.COMET_BATCH_SIZE.key -> batchSize.toString) {
            withTempPath { dir =>
              val path = new Path(dir.toURI.toString, "test.parquet")
              makeParquetFile(path, numValues, numGroups, dictionaryEnabled)
              withParquetTable(path.toUri.toString, "tbl") {
                withView("v") {
                  sql("CREATE TEMP VIEW v AS SELECT _g1, _g2, _3 FROM tbl ORDER BY _3")
                  checkSparkAnswerAndOperator(
                    "SELECT _g1, _g2, FIRST(_3) FROM v GROUP BY _g1, _g2 ORDER BY _g1, _g2")
                  checkSparkAnswerAndOperator(
                    "SELECT _g1, _g2, LAST(_3) FROM v GROUP BY _g1, _g2 ORDER BY _g1, _g2")
                  checkSparkAnswerAndOperator(
                    "SELECT _g1, _g2, FIRST(_3) IGNORE NULLS FROM v GROUP BY _g1, _g2 ORDER BY _g1, _g2")
                  checkSparkAnswerAndOperator(
                    "SELECT _g1, _g2, LAST(_3) IGNORE NULLS FROM v GROUP BY _g1, _g2 ORDER BY _g1, _g2")
                }
              }
            }
          }
        }
      }
    }
  }

  test("multiple group-by columns + single aggregate column, with nulls") {
    val numValues = 10000

    Seq(1, 100, numValues).foreach { numGroups =>
      Seq(128, numValues + 100).foreach { batchSize =>
        Seq(true, false).foreach { dictionaryEnabled =>
          withSQLConf(
            SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "true",
            CometConf.COMET_BATCH_SIZE.key -> batchSize.toString) {
            withTempPath { dir =>
              val path = new Path(dir.toURI.toString, "test.parquet")
              makeParquetFile(path, numValues, numGroups, dictionaryEnabled)
              withParquetTable(path.toUri.toString, "tbl") {
                checkSparkAnswer(
                  "SELECT _g1, _g2, SUM(_3) FROM tbl GROUP BY _g1, _g2 ORDER BY _g1, _g2")
                checkSparkAnswer(
                  "SELECT _g1, _g2, COUNT(_3) FROM tbl GROUP BY _g1, _g2 ORDER BY _g1, _g2")
                checkSparkAnswer(
                  "SELECT _g1, _g2, SUM(DISTINCT _3) FROM tbl GROUP BY _g1, _g2 ORDER BY _g1, _g2")
                checkSparkAnswer(
                  "SELECT _g1, _g2, COUNT(DISTINCT _3) FROM tbl GROUP BY _g1, _g2 ORDER BY _g1, _g2")
                checkSparkAnswer(
                  "SELECT _g1, _g2, MIN(_3), MAX(_3) FROM tbl GROUP BY _g1, _g2 ORDER BY _g1, _g2")
                checkSparkAnswer(
                  "SELECT _g1, _g2, AVG(_3) FROM tbl GROUP BY _g1, _g2 ORDER BY _g1, _g2")
              }
            }
          }
        }
      }
    }
  }

  test("string should be supported") {
    withTable("t") {
      sql("CREATE TABLE t(v VARCHAR(3), i INT) USING PARQUET")
      sql("INSERT INTO t VALUES ('c', 1)")
      withSQLConf(CometConf.COMET_SHUFFLE_ENABLED.key -> "false") {
        checkSparkAnswerAndNumOfAggregates("SELECT v, sum(i) FROM t GROUP BY v ORDER BY v", 1)
      }
    }
  }

  test("multiple group-by columns + multiple aggregate column (first/last), with nulls") {
    val numValues = 10000

    Seq(1, 100, numValues).foreach { numGroups =>
      Seq(128, numValues + 100).foreach { batchSize =>
        Seq(true, false).foreach { dictionaryEnabled =>
          withSQLConf(
            SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "true",
            CometConf.COMET_BATCH_SIZE.key -> batchSize.toString) {
            withTempPath { dir =>
              val path = new Path(dir.toURI.toString, "test.parquet")
              makeParquetFile(path, numValues, numGroups, dictionaryEnabled)
              withParquetTable(path.toUri.toString, "tbl") {
                withView("v") {
                  sql("CREATE TEMP VIEW v AS SELECT _g3, _g4, _3, _4 FROM tbl ORDER BY _3, _4")
                  checkSparkAnswerAndOperator(
                    "SELECT _g3, _g4, FIRST(_3), FIRST(_4) FROM v GROUP BY _g3, _g4 ORDER BY _g3, _g4")
                  checkSparkAnswerAndOperator(
                    "SELECT _g3, _g4, LAST(_3), LAST(_4) FROM v GROUP BY _g3, _g4 ORDER BY _g3, _g4")
                }
              }
            }
          }
        }
      }
    }

  }

  test("multiple group-by columns + multiple aggregate column, with nulls") {
    val numValues = 10000

    Seq(1, 100, numValues).foreach { numGroups =>
      Seq(128, numValues + 100).foreach { batchSize =>
        Seq(true, false).foreach { dictionaryEnabled =>
          withSQLConf(
            SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "true",
            CometConf.COMET_BATCH_SIZE.key -> batchSize.toString) {
            withTempPath { dir =>
              val path = new Path(dir.toURI.toString, "test.parquet")
              makeParquetFile(path, numValues, numGroups, dictionaryEnabled)
              withParquetTable(path.toUri.toString, "tbl") {
                checkSparkAnswer(
                  "SELECT _g3, _g4, SUM(_3), SUM(_4) FROM tbl GROUP BY _g3, _g4 ORDER BY _g3, _g4")
                checkSparkAnswer(
                  "SELECT _g3, _g4, SUM(DISTINCT _3), SUM(DISTINCT _4) FROM tbl GROUP BY _g3, _g4 ORDER BY _g3, _g4")
                checkSparkAnswer(
                  "SELECT _g3, _g4, COUNT(_3), COUNT(_4) FROM tbl GROUP BY _g3, _g4 ORDER BY _g3, _g4")
                checkSparkAnswer(
                  "SELECT _g3, _g4, COUNT(DISTINCT _3), COUNT(DISTINCT _4) FROM tbl GROUP BY _g3, _g4 ORDER BY _g3, _g4")
                checkSparkAnswer(
                  "SELECT _g3, _g4, MIN(_3), MAX(_3), MIN(_4), MAX(_4) FROM tbl GROUP BY _g3, _g4 ORDER BY _g3, _g4")
                checkSparkAnswer(
                  "SELECT _g3, _g4, AVG(_3), AVG(_4) FROM tbl GROUP BY _g3, _g4 ORDER BY _g3, _g4")
              }
            }
          }
        }
      }
    }
  }

  test("all types first/last, with nulls") {
    val numValues = 2048

    Seq(1, 100, numValues).foreach { numGroups =>
      Seq(true, false).foreach { dictionaryEnabled =>
        withTempPath { dir =>
          val path = new Path(dir.toURI.toString, "test.parquet")
          makeParquetFile(path, numValues, numGroups, dictionaryEnabled)
          withParquetTable(path.toUri.toString, "tbl") {
            Seq(128, numValues + 100).foreach { batchSize =>
              withSQLConf(
                CometConf.COMET_BATCH_SIZE.key -> batchSize.toString,
                CometConf.COMET_SHUFFLE_ENABLED.key -> "true") {

                // Test all combinations of different aggregation & group-by types
                (1 to 14).foreach { gCol =>
                  withView("v") {
                    sql(s"CREATE TEMP VIEW v AS SELECT _g$gCol, _1, _2, _3, _4 " +
                      "FROM tbl ORDER BY _1, _2, _3, _4")
                    checkSparkAnswerAndOperator(
                      s"SELECT _g$gCol, FIRST(_1), FIRST(_2), FIRST(_3), " +
                        s"FIRST(_4), LAST(_1), LAST(_2), LAST(_3), LAST(_4) FROM v GROUP BY _g$gCol ORDER BY _g$gCol")
                  }
                }
              }
            }
          }
        }
      }
    }
  }

  test("first/last with ignore null") {
    val data = Range(0, 8192).flatMap(n => Seq((n, 1), (n, 2))).toDF("a", "b")
    withTempDir { dir =>
      val filename = s"${dir.getAbsolutePath}/first_last_ignore_null.parquet"
      data.write.parquet(filename)
      withSQLConf(CometConf.COMET_BATCH_SIZE.key -> "100") {
        spark.read.parquet(filename).createOrReplaceTempView("t1")
        for (expr <- Seq("first", "last")) {
          // deterministic query that should return one non-null value per group
          val df = spark.sql(
            s"SELECT a, $expr(IF(b==1,null,b)) IGNORE NULLS FROM t1 GROUP BY a ORDER BY a")
          checkSparkAnswerAndOperator(df)
        }
      }
    }
  }

  test("all types, with nulls") {
    val numValues = 2048

    Seq(1, 100, numValues).foreach { numGroups =>
      Seq(true, false).foreach { dictionaryEnabled =>
        withTempPath { dir =>
          val path = new Path(dir.toURI.toString, "test.parquet")
          makeParquetFile(path, numValues, numGroups, dictionaryEnabled)
          withParquetTable(path.toUri.toString, "tbl") {
            Seq(128, numValues + 100).foreach { batchSize =>
              withSQLConf(
                CometConf.COMET_BATCH_SIZE.key -> batchSize.toString,
                CometConf.COMET_SHUFFLE_ENABLED.key -> "false") {

                // Test all combinations of different aggregation & group-by types
                (1 to 14).foreach { gCol =>
                  checkSparkAnswer(s"SELECT _g$gCol, SUM(_1), SUM(_2), COUNT(_3), COUNT(_4), " +
                    s"MIN(_1), MAX(_4), AVG(_2), AVG(_4) FROM tbl GROUP BY _g$gCol ORDER BY _g$gCol")
                  checkSparkAnswer(
                    s"SELECT _g$gCol, SUM(DISTINCT _3) FROM tbl GROUP BY _g$gCol ORDER BY _g$gCol")
                  checkSparkAnswer(
                    s"SELECT _g$gCol, COUNT(DISTINCT _1) FROM tbl GROUP BY _g$gCol ORDER BY _g$gCol")
                }
              }
            }
          }
        }
      }
    }
  }

  test("test final count") {
    withSQLConf(
      CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_MODE.key -> "native") {
      Seq(false, true).foreach { dictionaryEnabled =>
        withParquetTable((0 until 5).map(i => (i, i % 2)), "tbl", dictionaryEnabled) {
          checkSparkAnswerAndNumOfAggregates("SELECT _2, COUNT(_1) FROM tbl GROUP BY _2", 2)
          checkSparkAnswerAndNumOfAggregates("select count(_1) from tbl", 2)
          checkSparkAnswerAndNumOfAggregates(
            "SELECT _2, COUNT(_1), SUM(_1) FROM tbl GROUP BY _2",
            2)
          checkSparkAnswerAndNumOfAggregates("SELECT COUNT(_1), COUNT(_2) FROM tbl", 2)
        }
      }
    }
  }

  test("test final min/max") {
    withSQLConf(
      CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_MODE.key -> "native") {
      Seq(true, false).foreach { dictionaryEnabled =>
        withParquetTable((0 until 5).map(i => (i, i % 2)), "tbl", dictionaryEnabled) {
          checkSparkAnswerAndNumOfAggregates(
            "SELECT _2, MIN(_1), MAX(_1), COUNT(_1) FROM tbl GROUP BY _2",
            2)
          checkSparkAnswerAndNumOfAggregates("SELECT MIN(_1), MAX(_1), COUNT(_1) FROM tbl", 2)
          checkSparkAnswerAndNumOfAggregates(
            "SELECT _2, MIN(_1), MAX(_1), COUNT(_1), SUM(_1) FROM tbl GROUP BY _2",
            2)
          checkSparkAnswerAndNumOfAggregates(
            "SELECT MIN(_1), MIN(_2), MAX(_1), MAX(_2), COUNT(_1), COUNT(_2) FROM tbl",
            2)
        }
      }
    }
  }

  test("test final min/max/count with result expressions") {
    withSQLConf(
      CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_MODE.key -> "native") {
      Seq(true, false).foreach { dictionaryEnabled =>
        withParquetTable((0 until 5).map(i => (i, i % 2)), "tbl", dictionaryEnabled) {
          checkSparkAnswerAndNumOfAggregates(
            "SELECT _2, MIN(_1) + 2, COUNT(_1) FROM tbl GROUP BY _2",
            2)
          checkSparkAnswerAndNumOfAggregates("SELECT _2, COUNT(_1) + 2 FROM tbl GROUP BY _2", 2)
          checkSparkAnswerAndNumOfAggregates("SELECT _2 + 2, COUNT(_1) FROM tbl GROUP BY _2", 2)
          checkSparkAnswerAndNumOfAggregates(
            "SELECT _2, MIN(_1) + MAX(_1) FROM tbl GROUP BY _2",
            2)
          checkSparkAnswerAndNumOfAggregates("SELECT _2, MIN(_1) + _2 FROM tbl GROUP BY _2", 2)
          checkSparkAnswerAndNumOfAggregates(
            "SELECT _2 + 2, MIN(_1), MAX(_1), COUNT(_1) FROM tbl GROUP BY _2",
            2)
          checkSparkAnswerAndNumOfAggregates(
            "SELECT _2, MIN(_1), MAX(_1) + 2, COUNT(_1) FROM tbl GROUP BY _2",
            2)
          checkSparkAnswerAndNumOfAggregates("SELECT _2, SUM(_1) + 2 FROM tbl GROUP BY _2", 2)
          checkSparkAnswerAndNumOfAggregates("SELECT _2 + 2, SUM(_1) FROM tbl GROUP BY _2", 2)
          checkSparkAnswerAndNumOfAggregates("SELECT _2, SUM(_1 + 1) FROM tbl GROUP BY _2", 2)

          // result expression is unsupported by Comet, so only partial aggregation should be used
          val df = sql(
            "SELECT _2, MIN(_1) + java_method('java.lang.Math', 'random') " +
              "FROM tbl GROUP BY _2")
          assert(getNumCometHashAggregate(df) == 1)
        }
      }
    }
  }

  Seq(
    ("COUNT(*)", 2L, false),
    ("COUNT(DISTINCT _2)", 2L, false),
    ("COUNT(DISTINCT _2) + SUM(_2)", 7L, false),
    ("CAST(SIZE(COLLECT_SET(_2)) AS BIGINT)", 2L, false),
    ("COUNT(*)", 2L, true)).foreach { case (function, expected, adaptive) =>
    test(
      "aggregate canonicalization preserves result expressions and equivalent reuse: " +
        s"$function, AQE=$adaptive") {
      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString,
        SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true",
        SQLConf.SHUFFLE_PARTITIONS.key -> "2",
        CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
        CometConf.COMET_SHUFFLE_MODE.key -> "native") {
        withParquetTable(Seq((0, 2), (0, 3)), "tbl") {
          // Build independent branches with an exchange above Final and the requested output alias.
          def aggregate(result: String, alias: String = "c"): DataFrame =
            sql(s"SELECT $result AS $alias, _1 FROM tbl GROUP BY _1")
              .repartition(2, col(alias), col("_1"))

          // Traverse adaptive/query-stage wrappers and fail if the native Final fell back to Spark.
          def finalAggregate(df: DataFrame): CometHashAggregateExec =
            collectFirst(df.queryExecution.executedPlan) {
              case agg: CometHashAggregateExec if agg.modes.contains(Final) => agg
            }.getOrElse(fail("Expected a native final aggregate"))

          val plus = aggregate(s"($function) + 1")
          val minus = aggregate(s"($function) - 1")
          // The shuffles above the final aggregates must not reuse each other: doing so
          // would return the first projection twice, even without an existence join.
          checkSparkAnswerAndOperator(plus.unionAll(minus), classOf[ReusedExchangeExec])
          checkAnswer(plus.unionAll(minus), Seq(Row(expected + 1L, 0), Row(expected - 1L, 0)))
          assert(!finalAggregate(plus).sameResult(finalAggregate(minus)))

          // Comparing result expressions must still normalize aggregate-result attributes.
          // Fresh expression IDs and a different output alias do not change the computation.
          val same = aggregate(s"($function) + 1", "renamed")
          assert(finalAggregate(plus).sameResult(finalAggregate(same)))
          assert(finalAggregate(plus).semanticHash() == finalAggregate(same).semanticHash())
          val (_, reusedPlan) =
            checkSparkAnswerAndOperator(plus.unionAll(same), classOf[ReusedExchangeExec])
          if (adaptive) {
            assert(reusedPlan.isInstanceOf[AdaptiveSparkPlanExec])
          }
          // Adaptive-aware traversal must find reuse above Final, not just a shared Partial stage.
          assertExchangeReuseOver(reusedPlan, "Expected equivalent aggregate reuse") {
            case agg: CometHashAggregateExec if agg.modes.contains(Final) => agg
          }
        }
      }
    }
  }

  test("test final sum") {
    withSQLConf(
      CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_MODE.key -> "native") {
      Seq(false, true).foreach { dictionaryEnabled =>
        withParquetTable((0L until 5L).map(i => (i, i % 2)), "tbl", dictionaryEnabled) {
          checkSparkAnswerAndNumOfAggregates(
            "SELECT _2, SUM(_1), MIN(_1) FROM tbl GROUP BY _2",
            2)
          checkSparkAnswerAndNumOfAggregates("SELECT SUM(_1) FROM tbl", 2)
          checkSparkAnswerAndNumOfAggregates(
            "SELECT _2, MIN(_1), MAX(_1), COUNT(_1), SUM(_1), AVG(_1) FROM tbl GROUP BY _2",
            2)
          checkSparkAnswerAndNumOfAggregates(
            "SELECT MIN(_1), MIN(_2), MAX(_1), MAX(_2), COUNT(_1), COUNT(_2), SUM(_1), SUM(_2) FROM tbl",
            2)
        }
      }
    }
  }

  test("avg/sum overflow on decimal(38, _)") {
    val table = "overflow_decimal_38"
    withTable(table) {
      sql(s"create table $table(a decimal(38, 2), b INT) using parquet")
      sql(s"insert into $table values(42.00, 1), (999999999999999999999999999999999999.99, 1)")
      checkSparkAnswerAndNumOfAggregates(s"select sum(a) from $table", 2)
      sql(s"insert into $table values(42.00, 2), (99999999999999999999999999999999.99, 2)")
      sql(s"insert into $table values(999999999999999999999999999999999999.99, 3)")
      sql(s"insert into $table values(99999999999999999999999999999999.99, 4)")
      checkSparkAnswerAndNumOfAggregates(
        s"select avg(a), sum(a) from $table group by b order by b",
        2)
    }
  }

  /**
   * Writes one row per `(k, v)` pair, with `v` cast to `decimalType`, to a single parquet file,
   * keeping the given order so a test controls which running sums are formed, and exposes it as
   * `tableName`.
   */
  private def withDecimalTable(
      values: Seq[(Int, String)],
      decimalType: String,
      tableName: String)(f: => Unit): Unit = {
    withTempPath { dir =>
      values
        .toDF("k", "raw_v")
        .selectExpr("k", s"CAST(raw_v AS $decimalType) AS v")
        .coalesce(1)
        .write
        .parquet(dir.toString)
      withParquetTable(dir.toString, tableName)(f)
    }
  }

  /** [[withDecimalTable]] for DECIMAL(38,38), whose sums are at the maximum precision. */
  private def withMaxPrecisionDecimalTable(values: Seq[(Int, String)], tableName: String)(
      f: => Unit): Unit =
    withDecimalTable(values, "DECIMAL(38,38)", tableName)(f)

  // Running sums 0.6, 1.2, 0.6: the intermediate leaves DECIMAL(38,38) but the final fits.
  private val intermediateOverflowRows = Seq((1, "0.6"), (1, "0.6"), (1, "-0.6"))
  // The same running sums with nulls between the values, which the sum must skip.
  private val intermediateOverflowRowsWithNulls: Seq[(Int, String)] =
    Seq((1, null), (1, "0.6"), (1, null), (1, "0.6"), (1, "-0.6"), (1, null))
  private val recoveredSum = BigDecimal("0.6")

  // The error Spark raises when a decimal sum exists but does not fit the result precision.
  private val decimalOutOfRangeErrorClass =
    if (isSpark40Plus) "NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION"
    else "NUMERIC_VALUE_OUT_OF_RANGE"

  test("decimal sum recovers from an intermediate overflow without group by") {
    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf(
        SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString,
        CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
        CometConf.COMET_SHUFFLE_MODE.key -> "native") {
        Seq(intermediateOverflowRows, intermediateOverflowRowsWithNulls).foreach { rows =>
          withMaxPrecisionDecimalTable(rows, "dec_recover") {
            Seq("SUM", "try_sum").foreach { function =>
              val df = sql(s"SELECT $function(v) FROM dec_recover")
              checkSparkAnswerAndOperator(df)
              val answer = df.collect().toSeq
              assert(
                answer == Seq(Row(recoveredSum.bigDecimal.setScale(38))),
                s"$function over $rows with ansi=$ansiEnabled returned $answer, " +
                  s"expected $recoveredSum")
            }
          }
        }
      }
    }
  }

  test("decimal sum intermediate overflow with group by nulls like Spark") {
    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf(
        SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString,
        CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
        CometConf.COMET_SHUFFLE_MODE.key -> "native") {
        withMaxPrecisionDecimalTable(intermediateOverflowRows, "dec_grouped") {
          val df = sql("SELECT k, SUM(v) FROM dec_grouped GROUP BY k")
          if (ansiEnabled) {
            checkSparkError(df, "ARITHMETIC_OVERFLOW")
          } else {
            checkSparkAnswerAndOperator(df)
            val answer = df.collect().toSeq
            assert(
              answer == Seq(Row(1, null)),
              s"grouped sum with ansi=$ansiEnabled returned $answer, expected a null sum")
          }
        }
      }
    }
  }

  test("decimal sum partial overflow across partitions") {
    // A union of two single-file scans yields one input partition per file, so the first
    // partial sums 1.2 and cannot emit it while the second partial holds -0.6.
    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf(
        SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString,
        CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
        CometConf.COMET_SHUFFLE_MODE.key -> "native") {
        withMaxPrecisionDecimalTable(Seq((1, "0.6"), (1, "0.6")), "dec_part_a") {
          withMaxPrecisionDecimalTable(Seq((1, "-0.6")), "dec_part_b") {
            val df = sql(
              "SELECT SUM(v) FROM (SELECT v FROM dec_part_a UNION ALL SELECT v FROM dec_part_b)")
            if (ansiEnabled) {
              checkSparkError(df, "ARITHMETIC_OVERFLOW")
            } else {
              checkSparkAnswerAndOperator(df)
              val answer = df.collect().toSeq
              assert(
                answer == Seq(Row(null)),
                s"sum across partials with ansi=$ansiEnabled returned $answer, expected null")
            }
          }
        }
      }
    }
  }

  test("decimal sum merged final overflow raises the out-of-range error") {
    // Each partial fits on its own, so the final merges 0.6 and 0.6 into an unbounded 1.2 and
    // Spark fails in toPrecision rather than on a latched null, a different error class.
    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf(
        SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString,
        CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
        CometConf.COMET_SHUFFLE_MODE.key -> "native") {
        withMaxPrecisionDecimalTable(Seq((1, "0.6")), "dec_merge_a") {
          withMaxPrecisionDecimalTable(Seq((1, "0.6")), "dec_merge_b") {
            val df = sql(
              "SELECT SUM(v) FROM (SELECT v FROM dec_merge_a UNION ALL SELECT v FROM dec_merge_b)")
            if (ansiEnabled) {
              checkSparkError(df, decimalOutOfRangeErrorClass)
            } else {
              checkSparkAnswerAndOperator(df)
              val answer = df.collect().toSeq
              assert(answer == Seq(Row(null)), s"merged sum returned $answer, expected null")
            }
          }
        }
      }
    }
  }

  test("decimal sum without codegen falls back at maximum precision") {
    // Without codegen Spark buffers the ungrouped sum in an UnsafeRow and latches once it
    // leaves the precision; an imperative sibling such as approx_count_distinct, the whole-stage
    // switch, the NO_CODEGEN factory mode, or a field-count limit below the partial's two buffer
    // columns turns codegen off, and falling back keeps Spark's answer.
    val reason = "Ungrouped decimal SUM at maximum precision without codegen cannot match " +
      "Spark's latching UnsafeRow buffer"
    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf(
        SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString,
        CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
        CometConf.COMET_SHUFFLE_MODE.key -> "native") {
        withMaxPrecisionDecimalTable(intermediateOverflowRows, "dec_no_codegen") {
          assertDecimalSumFallsBackLikeSpark(
            sql("SELECT SUM(v), approx_count_distinct(k) FROM dec_no_codegen"),
            reason,
            ansiEnabled,
            Row(null, 1L))
          withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false") {
            assertDecimalSumFallsBackLikeSpark(
              sql("SELECT SUM(v) FROM dec_no_codegen"),
              reason,
              ansiEnabled,
              Row(null))
          }
          withSQLConf(SQLConf.WHOLESTAGE_MAX_NUM_FIELDS.key -> "1") {
            assertDecimalSumFallsBackLikeSpark(
              sql("SELECT SUM(v) FROM dec_no_codegen"),
              reason,
              ansiEnabled,
              Row(null))
          }
          withSQLConf(SQLConf.CODEGEN_FACTORY_MODE.key -> "NO_CODEGEN") {
            val df = sql("SELECT SUM(v) FROM dec_no_codegen")
            assertDecimalSumFallsBackLikeSpark(df, reason, ansiEnabled, Row(null))
          }
        }
      }
    }
    // With headroom above the input precision the imperative sibling keeps the aggregate native.
    withTempPath { dir =>
      intermediateOverflowRows
        .toDF("k", "raw_v")
        .selectExpr("k", "CAST(raw_v AS DECIMAL(10,2)) AS v")
        .coalesce(1)
        .write
        .parquet(dir.toString)
      withParquetTable(dir.toString, "dec_no_codegen_small") {
        checkSparkAnswerAndOperator(
          "SELECT SUM(v), approx_count_distinct(k) FROM dec_no_codegen_small")
      }
    }
  }

  test("decimal sum with a codegen fallback expression falls back at maximum precision") {
    // A non-leaf CodegenFallback expression such as a lambda function anywhere in a stage's
    // expressions turns codegen off for that stage, and Comet runs the expression natively, so
    // only the guard keeps Spark's latched answer: in the final stage the merge of the 0.6, 0.6
    // and -0.6 partials latches, in the partial stage the running sum does.
    val reason = "Ungrouped decimal SUM at maximum precision without codegen cannot match " +
      "Spark's latching UnsafeRow buffer"
    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf(
        SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString,
        CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
        CometConf.COMET_SHUFFLE_MODE.key -> "native") {
        withMaxPrecisionDecimalTable(Seq((1, "0.6")), "dec_lambda_a") {
          withMaxPrecisionDecimalTable(Seq((1, "0.6")), "dec_lambda_b") {
            withMaxPrecisionDecimalTable(Seq((1, "-0.6")), "dec_lambda_c") {
              // Each partial fits on its own; the lambda in the result expressions turns
              // codegen off for the final, whose merge latches.
              assertDecimalSumFallsBackLikeSpark(
                sql(
                  "SELECT SUM(v), filter(array(MAX(k)), x -> x IS NOT NULL) FROM " +
                    "(SELECT k, v FROM dec_lambda_a UNION ALL SELECT k, v FROM dec_lambda_b " +
                    "UNION ALL SELECT k, v FROM dec_lambda_c)"),
                reason,
                ansiEnabled,
                Row(null, Seq(1)))
            }
          }
        }
        withMaxPrecisionDecimalTable(intermediateOverflowRows, "dec_lambda") {
          // The lambda in the FILTER clause turns codegen off for the partial, whose running
          // sum latches.
          assertDecimalSumFallsBackLikeSpark(
            sql(
              "SELECT SUM(v) FILTER (WHERE size(filter(array(k), x -> x IS NOT NULL)) = 1) " +
                "FROM dec_lambda"),
            reason,
            ansiEnabled,
            Row(null))
        }
      }
    }
  }

  /**
   * Asserts that `df` runs the aggregate in Spark with `reason` recorded and gives Spark's
   * latched result: `expected` in legacy mode, and the same failure as Spark under ANSI.
   */
  private def assertDecimalSumFallsBackLikeSpark(
      df: DataFrame,
      reason: String,
      ansiEnabled: Boolean,
      expected: Row): Unit = {
    if (ansiEnabled) {
      val (sparkError, cometError) = checkSparkAnswerMaybeThrows(df)
      assert(
        sparkError.isDefined && cometError.isDefined,
        s"expected both engines to fail, got Spark $sparkError and Comet $cometError")
    } else {
      checkSparkAnswerAndFallbackReason(df, reason)
      val answer = df.collect().toSeq
      assert(answer == Seq(expected), s"without codegen returned $answer, expected $expected")
    }
    val nativeAggregates = stripAQEPlan(df.queryExecution.executedPlan).collect {
      case agg: CometHashAggregateExec => agg
    }
    assert(
      nativeAggregates.isEmpty,
      s"expected the aggregate to run in Spark, got $nativeAggregates")
  }

  test("decimal sum with object hash aggregate falls back at maximum precision") {
    withSQLConf(
      SQLConf.USE_OBJECT_HASH_AGG.key -> "true",
      CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_MODE.key -> "native") {
      // collect_list makes Spark plan ObjectHashAggregateExec, whose unbounded buffer lets
      // Spark recover 0.6 where Comet's grouped accumulator would latch to null.
      withMaxPrecisionDecimalTable(intermediateOverflowRows, "dec_object") {
        val df = sql("SELECT k, SUM(v), collect_list(k) FROM dec_object GROUP BY k")
        checkSparkAnswerAndFallbackReason(
          df,
          "Grouped decimal SUM at maximum precision cannot match Spark's unbounded object " +
            "aggregation buffer")
        val answer = df.collect().toSeq
        assert(
          answer == Seq(Row(1, recoveredSum.bigDecimal.setScale(38), Seq(1, 1, 1))),
          s"object hash aggregate returned $answer, expected the recovered sum $recoveredSum")
      }
      // With headroom above the input precision the same query stays native.
      withTempPath { dir =>
        intermediateOverflowRows
          .toDF("k", "raw_v")
          .selectExpr("k", "CAST(raw_v AS DECIMAL(10,2)) AS v")
          .coalesce(1)
          .write
          .parquet(dir.toString)
        withParquetTable(dir.toString, "dec_object_small") {
          checkSparkAnswerAndOperator(
            "SELECT k, SUM(v), collect_list(k) FROM dec_object_small GROUP BY k")
        }
      }
    }
  }

  test("decimal sum with ungrouped object hash aggregate recovers like Spark") {
    // Spark's object aggregation keeps the ungrouped buffer in a SpecificInternalRow, which
    // holds the intermediate 1.2 unbounded like the native accumulator, so both recover 0.6.
    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf(
        SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString,
        SQLConf.USE_OBJECT_HASH_AGG.key -> "true",
        CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
        CometConf.COMET_SHUFFLE_MODE.key -> "native") {
        withMaxPrecisionDecimalTable(intermediateOverflowRows, "dec_object_ungrouped") {
          val df = sql("SELECT SUM(v), collect_list(k) FROM dec_object_ungrouped")
          assert(
            df.queryExecution.sparkPlan.exists(_.isInstanceOf[ObjectHashAggregateExec]),
            s"expected Spark to plan an object hash aggregate: ${df.queryExecution.sparkPlan}")
          checkSparkAnswerAndOperator(df)
          val answer = df.collect().toSeq
          assert(
            answer == Seq(Row(recoveredSum.bigDecimal.setScale(38), Seq(1, 1, 1))),
            s"ungrouped object hash aggregate with ansi=$ansiEnabled returned $answer, " +
              s"expected the recovered sum $recoveredSum")
        }
      }
    }
  }

  test("decimal sum distinct recovers without group by and latches with group by") {
    // Spark's distinct rewrite sums the distinct values in its own stage. Ungrouped, that stage
    // keeps the running sum unbounded in both engines; grouped, both latch once the running sum
    // 1.1 leaves the precision. A single shuffle partition keeps the distinct values in scan
    // order so the same running sums are formed.
    val distinctSum = BigDecimal("0.5")
    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf(
        SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString,
        SQLConf.SHUFFLE_PARTITIONS.key -> "1",
        CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
        CometConf.COMET_SHUFFLE_MODE.key -> "native") {
        withMaxPrecisionDecimalTable(Seq((1, "0.6"), (1, "0.5"), (1, "-0.6")), "dec_distinct") {
          val ungrouped = sql("SELECT SUM(DISTINCT v) FROM dec_distinct")
          checkSparkAnswerAndOperator(ungrouped)
          val answer = ungrouped.collect().toSeq
          assert(
            answer == Seq(Row(distinctSum.bigDecimal.setScale(38))),
            s"ungrouped distinct sum with ansi=$ansiEnabled returned $answer, " +
              s"expected $distinctSum")
          val grouped = sql("SELECT k, SUM(DISTINCT v) FROM dec_distinct GROUP BY k")
          if (ansiEnabled) {
            checkSparkError(grouped, "ARITHMETIC_OVERFLOW")
          } else {
            checkSparkAnswerAndOperator(grouped)
            val groupedAnswer = grouped.collect().toSeq
            assert(
              groupedAnswer == Seq(Row(1, null)),
              s"grouped distinct sum with ansi=$ansiEnabled returned $groupedAnswer, " +
                "expected a null sum")
          }
        }
      }
    }
  }

  /**
   * Asserts that `df` runs its aggregates in Spark with `reason` recorded and gives Spark's
   * answer, `expected`.
   */
  private def assertDecimalAvgFallsBack(df: DataFrame, reason: String, expected: Row): Unit = {
    checkSparkAnswerAndFallbackReason(df, reason)
    checkAnswer(df, expected)
    val nativeAggregates = stripAQEPlan(df.queryExecution.executedPlan).collect {
      case agg: CometHashAggregateExec => agg
    }
    assert(
      nativeAggregates.isEmpty,
      s"expected the aggregate to run in Spark, got $nativeAggregates")
  }

  private val ungroupedMaxPrecisionAvgReason =
    "Ungrouped decimal AVG with a maximum-precision sum cannot match Spark's aggregation buffer"

  test("ungrouped decimal AVG at maximum precision falls back") {
    // Spark keeps an ungrouped running sum unbounded under codegen, so DECIMAL(38,38) inputs
    // 0.6, 0.6, -0.6 average to 0.2. The native AVG skipped the row that takes its sum out of the
    // precision and returned 0. Its merge latched partials of 0.6 and 0.6 to NULL, or raised
    // under ANSI, where Spark returns 0.6.
    // https://github.com/apache/datafusion-comet/issues/5418
    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf(
        SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString,
        CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
        CometConf.COMET_SHUFFLE_MODE.key -> "native") {
        Seq(intermediateOverflowRows, intermediateOverflowRowsWithNulls).foreach { rows =>
          withMaxPrecisionDecimalTable(rows, "dec_avg_ungrouped") {
            Seq("AVG", "try_avg").foreach { function =>
              assertDecimalAvgFallsBack(
                sql(s"SELECT $function(v) FROM dec_avg_ungrouped"),
                ungroupedMaxPrecisionAvgReason,
                Row(new java.math.BigDecimal("0.2").setScale(38)))
            }
          }
        }
        withMaxPrecisionDecimalTable(Seq((1, "0.6")), "dec_avg_merge_a") {
          withMaxPrecisionDecimalTable(Seq((1, "0.6")), "dec_avg_merge_b") {
            assertDecimalAvgFallsBack(
              sql("SELECT AVG(v) FROM " +
                "(SELECT v FROM dec_avg_merge_a UNION ALL SELECT v FROM dec_avg_merge_b)"),
              ungroupedMaxPrecisionAvgReason,
              Row(new java.math.BigDecimal("0.6").setScale(38)))
          }
        }
        // Grouped, both engines latch once the running sum leaves the precision, so the
        // aggregate stays native.
        withMaxPrecisionDecimalTable(intermediateOverflowRows, "dec_avg_grouped") {
          val df = sql("SELECT k, AVG(v) FROM dec_avg_grouped GROUP BY k")
          if (ansiEnabled) {
            checkSparkError(df, "ARITHMETIC_OVERFLOW")
          } else {
            checkSparkAnswerAndOperator(df)
            checkAnswer(df, Row(1, null))
          }
        }
      }
    }
  }

  test("decimal AVG with object hash aggregate falls back at maximum precision") {
    // collect_list makes Spark plan ObjectHashAggregateExec, whose buffer keeps the running sum
    // unbounded, so Spark averages DECIMAL(38,38) inputs 0.6, 0.6, -0.6 to 0.2. The native
    // grouped AVG latched to NULL, or raised under ANSI, and the ungrouped one returned 0.
    // https://github.com/apache/datafusion-comet/issues/5509
    val reason = "Decimal AVG with a maximum-precision sum cannot match Spark's unbounded " +
      "object aggregation buffer"
    val average = new java.math.BigDecimal("0.2").setScale(38)
    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf(
        SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString,
        SQLConf.USE_OBJECT_HASH_AGG.key -> "true",
        CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
        CometConf.COMET_SHUFFLE_MODE.key -> "native") {
        withMaxPrecisionDecimalTable(intermediateOverflowRows, "dec_avg_object") {
          Seq(
            "SELECT k, AVG(v), collect_list(k) FROM dec_avg_object GROUP BY k" ->
              Row(1, average, Seq(1, 1, 1)),
            "SELECT AVG(v), collect_list(k) FROM dec_avg_object" ->
              Row(average, Seq(1, 1, 1))).foreach { case (query, expected) =>
            val df = sql(query)
            assert(
              df.queryExecution.sparkPlan.exists(_.isInstanceOf[ObjectHashAggregateExec]),
              s"expected Spark to plan an object hash aggregate: ${df.queryExecution.sparkPlan}")
            assertDecimalAvgFallsBack(df, reason, expected)
          }
        }
      }
    }
    // With headroom above the input precision the same queries stay native.
    withSQLConf(
      SQLConf.USE_OBJECT_HASH_AGG.key -> "true",
      CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_MODE.key -> "native") {
      withDecimalTable(intermediateOverflowRows, "DECIMAL(10,2)", "dec_avg_object_small") {
        checkSparkAnswerAndOperator(
          "SELECT k, AVG(v), collect_list(k) FROM dec_avg_object_small GROUP BY k")
        checkSparkAnswerAndOperator("SELECT AVG(v), collect_list(k) FROM dec_avg_object_small")
      }
    }
  }

  test("avg decimal with nothing to average") {
    // There is no sum to overflow when the input is empty or entirely null, so avg must
    // return null rather than raising ARITHMETIC_OVERFLOW in ANSI mode.
    // https://github.com/apache/datafusion-comet/issues/5148
    for (ansiEnabled <- Seq(true, false)) {
      withSQLConf(
        SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString,
        CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
        CometConf.COMET_SHUFFLE_MODE.key -> "native") {
        val table = s"avg_decimal_empty_ansi_$ansiEnabled"
        withTable(table) {
          sql(s"create table $table(a decimal(27, 2), b INT) using parquet")
          // no rows at all
          checkSparkAnswerAndNumOfAggregates(s"select avg(a) from $table", 2)
          checkSparkAnswer(s"select b, avg(a) from $table group by b")
          // rows, but every value to average is null
          sql(s"insert into $table values(null, 1), (null, 2)")
          checkSparkAnswerAndNumOfAggregates(s"select avg(a) from $table", 2)
          checkSparkAnswer(s"select b, avg(a) from $table group by b")
        }
      }
    }
  }

  test("test final avg") {
    withSQLConf(
      CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_MODE.key -> "native") {
      Seq(true, false).foreach { dictionaryEnabled =>
        withParquetTable(
          (0 until 5).map(i => (i.toDouble, i.toDouble % 2)),
          "tbl",
          dictionaryEnabled) {
          checkSparkAnswerAndNumOfAggregates("SELECT _2 , AVG(_1) FROM tbl GROUP BY _2", 2)
          checkSparkAnswerAndNumOfAggregates("SELECT AVG(_1) FROM tbl", 2)
          checkSparkAnswerAndNumOfAggregates(
            "SELECT _2, MIN(_1), MAX(_1), COUNT(_1), SUM(_1), AVG(_1) FROM tbl GROUP BY _2",
            2)
          checkSparkAnswerAndNumOfAggregates(
            "SELECT MIN(_1), MIN(_2), MAX(_1), MAX(_2), COUNT(_1), COUNT(_2), SUM(_1), SUM(_2), AVG(_1), AVG(_2) FROM tbl",
            2)
        }
      }
    }
  }

  test("high-precision global decimal AVG and TRY_AVG fall back to Spark") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_MODE.key -> "native") {
      withTempDir { dir =>
        Seq((1, "0.6"), (2, "0.6"))
          .toDF("ord", "raw_v")
          .selectExpr(
            "ord",
            "CAST(raw_v AS DECIMAL(27,27)) AS v27",
            "CAST(raw_v AS DECIMAL(28,28)) AS v28",
            "CAST(raw_v AS DECIMAL(38,38)) AS v38")
          .write
          .mode("overwrite")
          .parquet(dir.toString)
        withParquetTable(spark.read.parquet(dir.toString).coalesce(1), "global_avg") {
          val expectedAverage = new java.math.BigDecimal("0.6").setScale(38)
          // Precision 27 stays native; 28 starts fallback. At 38, the intermediate 1.2
          // overflows in Comet although Spark can divide it and return 0.6.
          for ((ansi, aggregates, nativeCount, expected) <- Seq(
              (false, "AVG(v27)", 2, Row(expectedAverage.setScale(31))),
              (false, "AVG(v28)", 0, Row(expectedAverage.setScale(32))),
              (true, "AVG(v38)", 0, Row(expectedAverage)),
              (true, "TRY_AVG(v38)", 0, Row(expectedAverage)),
              (false, "AVG(v38), COUNT(DISTINCT ord)", 0, Row(expectedAverage, 2L)),
              // Object aggregation overflows when materializing its partial buffer.
              (false, "AVG(v38), sort_array(collect_list(ord))", 0, Row(null, Seq(1, 2))))) {
            withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi.toString) {
              val df = sql(s"SELECT $aggregates FROM global_avg")
              checkAnswer(df, Seq(expected))
              assert(getNumCometHashAggregate(df) == nativeCount)
            }
          }
          // Merging individually valid partials can overflow too; keep the shuffled final safe.
          spark.read
            .parquet(dir.toString)
            .repartition(2, col("ord"))
            .createOrReplaceTempView("global_avg")
          val shuffled = sql("SELECT AVG(v38), TRY_AVG(v38) FROM global_avg")
          checkAnswer(shuffled, Seq(Row(expectedAverage, expectedAverage)))
          assert(getNumCometHashAggregate(shuffled) == 0)
        }
      }
    }
  }

  test("high-precision DISTINCT decimal AVG preserves Spark shuffle semantics") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.SHUFFLE_PARTITIONS.key -> "2",
      SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
      CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
      // Native wide-decimal hash routing is tracked separately in #6005.
      CometConf.COMET_SHUFFLE_MODE.key -> "jvm") {
      withTempDir { dir =>
        Seq((1, "0.6"), (2, "0.6"), (3, "0.2"), (4, "0.3"))
          .toDF("ord", "raw_v")
          .selectExpr("ord", "CAST(raw_v AS DECIMAL(38,38)) AS v")
          .write
          .mode("overwrite")
          .parquet(dir.toString)
        withParquetTable(
          spark.read.parquet(dir.toString).repartition(2, col("ord")),
          "distinct_avg") {
          // Spark hashes all three distinct values to one partition. Materializing its
          // partial sum overflows, unlike the adjacent scalar stages exercised above.
          val df = sql("SELECT AVG(DISTINCT v) FROM distinct_avg")
          checkSparkAnswer(df)
          checkAnswer(df, Seq(Row(null)))
        }
      }
    }
  }

  test("grouped decimal AVG preserves overflow across JVM and native shuffle") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.SHUFFLE_PARTITIONS.key -> "2",
      CometConf.COMET_SHUFFLE_ENABLED.key -> "true") {
      withTempDir { dir =>
        Seq(
          (1, 0, "0.6"),
          (1, 0, "0.6"),
          (1, 0, "-0.6"),
          (2, 2, "0.1"),
          (2, 2, "0.2"),
          (3, 4, null))
          .toDF("k", "part", "raw_v")
          .selectExpr("k", "part", "CAST(raw_v AS DECIMAL(38,38)) AS v")
          .coalesce(1)
          .write
          .mode("overwrite")
          .parquet(dir.toString)
        withParquetTable(
          spark.read.parquet(dir.toString).repartition(2, col("part")),
          "grouped_avg") {
          val expected =
            Seq(Row(1, null), Row(2, new java.math.BigDecimal("0.15").setScale(38)), Row(3, null))
          for {
            (shuffleMode, shuffleType) <- Seq(
              ("jvm", CometColumnarShuffle),
              ("native", CometNativeShuffle))
            (aggregate, ansi) <- Seq(("AVG", false), ("TRY_AVG", true), ("AVG", true))
          } {
            withSQLConf(
              CometConf.COMET_SHUFFLE_MODE.key -> shuffleMode,
              SQLConf.ANSI_ENABLED.key -> ansi.toString) {
              val df = sql(s"SELECT k, $aggregate(v) FROM grouped_avg GROUP BY k")
              // The overflowing partial exports a null count whose payload may become zero
              // across shuffle. It must remain distinct from the all-null group.
              if (aggregate == "AVG" && ansi) {
                val (sparkError, cometError) = checkSparkAnswerMaybeThrows(df)
                assert(sparkError.exists(_.getMessage.contains("ARITHMETIC_OVERFLOW")))
                assert(cometError.exists(_.getMessage.contains("ARITHMETIC_OVERFLOW")))
                checkSparkAnswerAndNumOfAggregates(
                  "SELECT k, AVG(v) FROM grouped_avg WHERE k > 1 GROUP BY k",
                  2)
              } else {
                checkSparkAnswer(df)
                checkAnswer(df, expected)
              }
              val plan = df.queryExecution.executedPlan
              assert(collect(plan) { case agg: CometHashAggregateExec => agg }.size == 2)
              val bufferShuffles = collect(plan) {
                case exchange: CometShuffleExchangeExec if (exchange.child match {
                      case agg: CometHashAggregateExec => agg.modes == Seq(Partial)
                      case _ => false
                    }) =>
                  exchange.shuffleType
              }
              assert(bufferShuffles == Seq(shuffleType))
            }
          }
        }
      }
    }
  }

  test("final decimal avg") {
    // Ungrouped, the sum at maximum precision stays in Spark (#5418).
    withSQLConf(
      CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_MODE.key -> "native") {
      Seq(true, false).foreach { dictionaryEnabled =>
        withSQLConf("parquet.enable.dictionary" -> dictionaryEnabled.toString) {
          val table = s"final_decimal_avg_$dictionaryEnabled"
          withTable(table) {
            sql(s"create table $table(a decimal(38, 37), b INT) using parquet")
            sql(s"insert into $table values(-0.0000000000000000000000000000000000002, 1)")
            sql(s"insert into $table values(-0.0000000000000000000000000000000000002, 1)")
            sql(s"insert into $table values(-0.0000000000000000000000000000000000004, 2)")
            sql(s"insert into $table values(-0.0000000000000000000000000000000000004, 2)")
            sql(s"insert into $table values(-0.00000000000000000000000000000000000002, 3)")
            sql(s"insert into $table values(-0.00000000000000000000000000000000000002, 3)")
            sql(s"insert into $table values(-0.00000000000000000000000000000000000004, 4)")
            sql(s"insert into $table values(-0.00000000000000000000000000000000000004, 4)")
            sql(s"insert into $table values(0.13344406545919155429936259114971302408, 5)")
            sql(s"insert into $table values(0.13344406545919155429936259114971302408, 5)")

            checkSparkAnswerAndNumOfAggregates(s"SELECT b , AVG(a) FROM $table GROUP BY b", 2)
            checkSparkAnswerAndNumOfAggregates(s"SELECT AVG(a) FROM $table", 0)
            checkSparkAnswerAndNumOfAggregates(
              s"SELECT b, MIN(a), MAX(a), COUNT(a), SUM(a), AVG(a) FROM $table GROUP BY b",
              2)
            checkSparkAnswerAndNumOfAggregates(
              s"SELECT MIN(a), MAX(a), COUNT(a), SUM(a), AVG(a) FROM $table",
              0)
          }
        }
      }
    }
  }

  test("test partial avg") {
    Seq(true, false).foreach { dictionaryEnabled =>
      withParquetTable(
        (0 until 5).map(i => (i.toDouble, i.toDouble % 2)),
        "tbl",
        dictionaryEnabled) {
        withSQLConf(CometConf.COMET_SHUFFLE_ENABLED.key -> "false") {
          checkSparkAnswerAndNumOfAggregates("SELECT _2 , AVG(_1) FROM tbl GROUP BY _2", 1)
        }
      }
    }
  }

  test("avg null handling") {
    withSQLConf(
      CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_MODE.key -> "native") {
      val table = "avg_null_handling"
      withTable(table) {
        sql(s"create table $table(a double, b double) using parquet")
        sql(s"insert into $table values(1, 1.0)")
        sql(s"insert into $table values(null, null)")
        sql(s"insert into $table values(1, 2.0)")
        sql(s"insert into $table values(null, null)")
        sql(s"insert into $table values(2, null)")
        sql(s"insert into $table values(2, null)")

        val query = sql(s"select a, AVG(b) from $table GROUP BY a")
        checkSparkAnswerAndOperator(query)
      }
    }
  }

  test("Decimal Avg with DF") {
    Seq(true, false).foreach { dictionaryEnabled =>
      Seq(true, false).foreach { nativeShuffleEnabled =>
        withSQLConf(
          CometConf.COMET_SHUFFLE_ENABLED.key -> nativeShuffleEnabled.toString,
          CometConf.COMET_SHUFFLE_MODE.key -> "native",
          CometConf.getExprAllowIncompatConfigKey(classOf[Cast]) -> "true") {
          withTempDir { dir =>
            val path = new Path(dir.toURI.toString, "test")
            makeParquetFile(path, 1000, 20, dictionaryEnabled)
            withParquetTable(path.toUri.toString, "tbl") {
              // Only _7 is rewritten to a mixed-safe Long AVG by Spark's decimal optimizer.
              val expectedNumOfCometAggregates = if (nativeShuffleEnabled) 2 else 1
              val expectedNumOfDecimalAggregates = if (nativeShuffleEnabled) 2 else 0

              checkSparkAnswerAndNumOfAggregates(
                "SELECT _g2, AVG(_7) FROM tbl GROUP BY _g2",
                expectedNumOfCometAggregates)

              checkSparkAnswerWithTolerance("SELECT _g3, AVG(_8) FROM tbl GROUP BY _g3")
              assert(getNumCometHashAggregate(
                sql(
                  "SELECT _g3, AVG(_8) FROM tbl GROUP BY _g3")) == expectedNumOfDecimalAggregates)

              checkSparkAnswerAndNumOfAggregates(
                "SELECT _g4, AVG(_9) FROM tbl GROUP BY _g4",
                expectedNumOfDecimalAggregates)

              checkSparkAnswerAndNumOfAggregates(
                "SELECT AVG(_7) FROM tbl",
                expectedNumOfCometAggregates)

              checkSparkAnswerWithTolerance("SELECT AVG(_8) FROM tbl")
              assert(getNumCometHashAggregate(
                sql("SELECT AVG(_8) FROM tbl")) == expectedNumOfDecimalAggregates)

              // Ungrouped, the sum of _9 at the maximum precision stays in Spark (#5418).
              checkSparkAnswerAndNumOfAggregates("SELECT AVG(_9) FROM tbl", 0)
            }
          }
        }
      }
    }
  }

  test("distinct") {
    withSQLConf(CometConf.COMET_SHUFFLE_ENABLED.key -> "true") {
      Seq("native", "jvm").foreach { cometShuffleMode =>
        withSQLConf(CometConf.COMET_SHUFFLE_MODE.key -> cometShuffleMode) {
          Seq(true, false).foreach { dictionary =>
            withSQLConf("parquet.enable.dictionary" -> dictionary.toString) {
              val table = "test"
              withTable(table) {
                sql(s"create table $table(col1 int, col2 int, col3 int) using parquet")
                sql(
                  s"insert into $table values(1, 1, 1), (1, 1, 1), (1, 3, 1), (1, 4, 2), (5, 3, 2)")

                checkSparkAnswerAndOperator(s"SELECT DISTINCT(col2) FROM $table")

                // Keep one explicit aggregate-count assertion so a silent regression in the
                // middle PartialMerge stage (which used to fall back before this PR) is caught:
                // all four Spark aggregate stages for COUNT(DISTINCT ...) must remain native.
                checkSparkAnswerAndNumOfAggregates(s"SELECT COUNT(distinct col2) FROM $table", 4)

                checkSparkAnswerAndOperator(
                  s"SELECT COUNT(distinct col2), col1 FROM $table group by col1")

                checkSparkAnswerAndOperator(s"SELECT SUM(distinct col2) FROM $table")

                checkSparkAnswerAndOperator(
                  s"SELECT SUM(distinct col2), col1 FROM $table group by col1")

                checkSparkAnswerAndOperator(
                  "SELECT COUNT(distinct col2), SUM(distinct col2), col1, COUNT(distinct col2)," +
                    s" SUM(distinct col2) FROM $table group by col1")

                checkSparkAnswerAndOperator(
                  "SELECT COUNT(col2), MIN(col2), COUNT(DISTINCT col2), SUM(col2)," +
                    s" SUM(DISTINCT col2), COUNT(DISTINCT col2), col1 FROM $table group by col1")
              }
            }
          }
        }
      }
    }
  }

  test("hierarchical rollup counts Parquet files in both Spark and Comet scans") {
    withTempPath { dir =>
      spark
        .range(0, 4096, 1, 4)
        .selectExpr("id % 4 AS region", "id % 7 AS store", "cast(id as decimal(18,2)) AS v")
        .write
        .parquet(dir.getAbsolutePath)
      val query = s"""SELECT region, store, grouping_id(), sum(v)
                     |FROM parquet.`${dir.getAbsolutePath}` GROUP BY ROLLUP(region, store)""".stripMargin
      for (native <- Seq(false, true); enabled <- Seq(false, true)) {
        withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          CometConf.COMET_NATIVE_SCAN_ENABLED.key -> native.toString,
          CometConf.COMET_CONVERT_FROM_PARQUET_ENABLED.key -> "true",
          CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
          CometConf.COMET_SHUFFLE_MODE.key -> "native",
          CometConf.COMET_EXEC_AGGREGATE_HIERARCHICAL_ROLLUP_ENABLED.key -> enabled.toString) {
          val (_, plan) = checkSparkAnswer(query)
          assert(collect(plan) { case _: CometNativeScanExec => true }.nonEmpty == native, plan)
          val aggregates = collect(plan) { case a: CometHashAggregateExec => a }
          val measured = aggregates.flatMap(_.metrics.get("rollup_input_rows"))
          assert(aggregates.nonEmpty, plan)
          if (enabled) {
            assert(measured.size == 1 && measured.head.value == 4096L, plan)
          } else {
            assert(measured.isEmpty, plan)
          }
        }
      }
    }
  }

  test("hierarchical rollup preserves real nulls, decimal sums and duplicate groups") {
    val query =
      """SELECT a, b, grouping_id(), sum(v), sum(coalesce(v, cast(0 as decimal(18,2))))
        |FROM (SELECT if(id % 3 = 0, null, id % 4) a, id % 7 b,
        |             cast(if(id % 5 = 0, null, id - 500) as decimal(18,2)) v
        |      FROM range(0, 1024, 1, 4)) t
        |GROUP BY ROLLUP(a, b)""".stripMargin
    for (adaptive <- Seq(false, true)) {
      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString,
        CometConf.COMET_EXEC_RANGE_ENABLED.key -> "true",
        CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
        CometConf.COMET_SHUFFLE_MODE.key -> "native",
        CometConf.COMET_EXEC_AGGREGATE_HIERARCHICAL_ROLLUP_ENABLED.key -> "true") {
        val (_, plan) = checkSparkAnswer(query)
        val rows = collect(plan) { case a: CometHashAggregateExec =>
          a.metrics.get("rollup_input_rows").map(_.value).getOrElse(0L)
        }.sum
        assert(rows == 1024L, plan)
      }
    }
  }

  test("hierarchical rollup requires a decimal bound for the whole shuffle") {
    // A range partition has one decimal and a safe subtotal. Across partitions the
    // absolute sum is too large, so regrouping could change the point of overflow.
    val query =
      """SELECT k, grouping_id(), sum(v)
        |FROM (SELECT id % 2 AS k,
        |             if(id = 0, 60000000000000000000000000000000000000BD,
        |                        -60000000000000000000000000000000000000BD) v
        |      FROM range(0, 2, 1, 2)) t
        |GROUP BY ROLLUP(k)""".stripMargin
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      CometConf.COMET_EXEC_RANGE_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_MODE.key -> "native",
      CometConf.COMET_EXEC_AGGREGATE_HIERARCHICAL_ROLLUP_ENABLED.key -> "true") {
      val (_, plan) = checkSparkAnswer(query)
      val tasks = collect(plan) { case a: CometHashAggregateExec =>
        a.metrics.get("rollup_tasks").map(_.value).getOrElse(0L)
      }
      assert(tasks.nonEmpty && tasks.sum == 0L, plan)
    }
  }

  test("hierarchical rollup keeps a limited subquery's shuffle private from a full rollup") {
    // The subquery needs only the first null-leading detail (m = 1). The outer
    // query needs every group, including contributions the subquery can discard.
    val grouped =
      """SELECT a, b, sum(v) AS m
        |FROM (SELECT if(id < 8, null, id % 9) a, id % 11 b,
        |             cast(id + 1 as decimal(18,2)) v
        |      FROM range(0, 1024, 1, 4)) t
        |GROUP BY ROLLUP(a, b)""".stripMargin
    val query =
      s"""SELECT a, b, m FROM ($grouped) all_groups
         |WHERE m >= (SELECT m FROM ($grouped) peer
         |            ORDER BY a NULLS FIRST, b NULLS LAST, m LIMIT 1)""".stripMargin
    val flag = CometConf.COMET_EXEC_AGGREGATE_HIERARCHICAL_ROLLUP_ORDERED_LIMIT_ENABLED.key
    for (adaptive <- Seq(false, true)) {
      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString,
        SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true",
        SQLConf.SHUFFLE_PARTITIONS.key -> "4",
        CometConf.COMET_EXEC_RANGE_ENABLED.key -> "true",
        CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
        CometConf.COMET_SHUFFLE_MODE.key -> "native",
        CometConf.COMET_EXEC_AGGREGATE_HIERARCHICAL_ROLLUP_ENABLED.key -> "true") {
        withSQLConf(flag -> "false") {
          val (_, plan) = checkSparkAnswer(query)
          val reused = collectWithSubqueries(plan) {
            case r: ReusedExchangeExec if r.child.isInstanceOf[CometShuffleExchangeExec] => r
          }
          assert(reused.nonEmpty, plan)
        }
        withSQLConf(flag -> "true") {
          val (_, plan) = checkSparkAnswer(query)
          val limits = collectWithSubqueries(plan) { case e: CometShuffleExchangeExec =>
            e.orderedRollupLimit
          }
          assert(limits.toSet == Set(0, 1), plan)
          val proofs = collectWithSubqueries(plan) { case a: CometHashAggregateExec =>
            a.metrics.get("rollup_proofs").map(_.value).getOrElse(0L)
          }
          assert(proofs.exists(_ > 0L), plan)
        }
      }
    }
  }

  test("hierarchical rollup prunes only after a task proves a NULLS FIRST limit") {
    // Only the first range partition has enough distinct null-leading groups.
    val grouped =
      """SELECT a, b, sum(v) AS m
        |FROM (SELECT if(id < 8, null, id % 9) a, id % 11 b,
        |             cast(id + 1 as decimal(18,2)) v
        |      FROM range(0, 1024, 1, 4)) t
        |GROUP BY ROLLUP(a, b)""".stripMargin
    val limit = " ORDER BY a NULLS FIRST, b, m LIMIT 4"
    val ranked = "SELECT * FROM (SELECT *, rank() OVER (PARTITION BY a ORDER BY m DESC) " +
      s"AS pos FROM ($grouped) g) w WHERE pos <= "
    val flag = CometConf.COMET_EXEC_AGGREGATE_HIERARCHICAL_ROLLUP_ORDERED_LIMIT_ENABLED.key
    for (adaptive <- Seq(false, true)) {
      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString,
        SQLConf.SHUFFLE_PARTITIONS.key -> "4",
        SQLConf.ANSI_ENABLED.key -> "true",
        CometConf.COMET_EXEC_RANGE_ENABLED.key -> "true",
        CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
        CometConf.COMET_SHUFFLE_MODE.key -> "native",
        CometConf.COMET_EXEC_AGGREGATE_HIERARCHICAL_ROLLUP_ENABLED.key -> "true",
        flag -> "true") {
        for (query <- Seq(grouped + limit, ranked + "4" + limit)) {
          val (_, plan) = checkSparkAnswer(query)
          val proofs = collect(plan) { case a: CometHashAggregateExec =>
            a.metrics.get("rollup_proofs").map(_.value).getOrElse(0L)
          }.sum
          assert(proofs == 1, plan)
          if (!adaptive) {
            val exchanges = collect(plan) { case e: CometShuffleExchangeExec => e }
            assert(exchanges.size == (if (query.startsWith(ranked)) 2 else 1), plan)
            exchanges.foreach { e =>
              assert(e.orderedRollupLimit == 4)
              assert(e.canonicalized != e.copy(orderedRollupLimit = 0).canonicalized)
              assert(e.canonicalized != e.copy(orderedRollupLimit = 5).canonicalized)
            }
          }
        }

        if (!adaptive) {
          val guarded = Seq(
            grouped + limit.replace("FIRST", "LAST"),
            grouped + limit.replace("LIMIT 4", "LIMIT 4097"),
            grouped + limit + " OFFSET 1",
            grouped + " HAVING sum(v) > 1" + limit,
            ranked + "3" + limit)
          guarded.foreach { query =>
            val plan = sql(query).queryExecution.executedPlan
            assert(
              plan.collect {
                case e: CometShuffleExchangeExec if e.orderedRollupLimit > 0 => e
              }.isEmpty,
              plan)
          }
        }
      }
    }
  }

  test("hierarchical rollup defers build strings without losing duplicate matches") {
    // One id has both a NULL and a non-NULL match. Both amounts belong to the
    // grand total, even when only the first contributes a surviving detail row.
    val query =
      """SELECT /*+ BROADCAST(d) */ d.region, d.shop, sum(f.amount) total
        |FROM (SELECT id % 8 k, cast(id % 13 as decimal(12,2)) amount
        |      FROM range(0, 65536, 1, 4)) f
        |JOIN (SELECT id % 8 k, if(id < 8, null, 'west') region,
        |             concat('shop-', cast(id % 8 as string)) shop
        |      FROM range(0, 16, 1, 2)) d ON f.k = d.k
        |GROUP BY ROLLUP(d.region, d.shop)
        |ORDER BY region NULLS FIRST, shop NULLS FIRST, total LIMIT 4""".stripMargin
    withSQLConf(
      SQLConf.SHUFFLE_PARTITIONS.key -> "4",
      SQLConf.ANSI_ENABLED.key -> "true",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      CometConf.COMET_EXEC_RANGE_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_MODE.key -> "native",
      CometConf.COMET_EXEC_TRANSITION_REVERT_ENABLED.key -> "false",
      CometConf.COMET_EXEC_JOIN_DYNAMIC_FILTER_ENABLED.key -> "false",
      CometConf.COMET_EXEC_AGGREGATE_HIERARCHICAL_ROLLUP_ENABLED.key -> "true",
      CometConf.COMET_EXEC_AGGREGATE_HIERARCHICAL_ROLLUP_ORDERED_LIMIT_ENABLED.key -> "true") {
      for (enabled <- Seq(false, true)) {
        withSQLConf(CometConf.COMET_EXEC_AGGREGATE_ROLLUP_DEFER_STRINGS.key -> enabled.toString) {
          val (_, plan) = checkSparkAnswer(query)
          def rows(key: String): Long = collect(plan) { case a: CometHashAggregateExec =>
            a.metrics.get(key).map(_.value).getOrElse(0L)
          }.sum
          assert(rows("rollup_deferred_rows") == (if (enabled) 131072L else 0L), plan)
          if (enabled) {
            assert(rows("rollup_decoded_rows") + rows("rollup_pruned_rows") == 131072L)
          }
        }
      }
    }
  }

  test("skip partial aggregation preserves post-shuffle distinct") {
    val writers = 8
    val rowsPerWriter = 300L
    val overlap = 60L
    val rows = writers * rowsPerWriter

    withTempDir { dir =>
      val path = new Path(dir.toURI.toString, "input")
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        spark
          .range(0L, rows, 1L, writers)
          .selectExpr(s"id - spark_partition_id() * $overlap AS k")
          .write
          .parquet(path.toUri.toString)
      }

      withParquetTable(path.toUri.toString, "skip_partial_distinct") {
        withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.SHUFFLE_PARTITIONS.key -> writers.toString,
          CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
          CometConf.COMET_SHUFFLE_MODE.key -> "native",
          CometConf.COMET_EXEC_AGGREGATE_SKIP_PARTIAL_ENABLED.key -> "true",
          CometConf.COMET_RESPECT_DATAFUSION_CONFIGS.key -> "true",
          "spark.comet.datafusion.execution.skip_partial_aggregation_probe_rows_threshold" -> "100",
          "spark.comet.datafusion.execution.skip_partial_aggregation_probe_ratio_threshold" -> "0.8") {
          checkSparkAnswerAndOperator(
            "SELECT count(*) FROM (SELECT DISTINCT k FROM skip_partial_distinct)")
          checkSparkAnswerAndOperator("SELECT count(DISTINCT k) FROM skip_partial_distinct")
        }
      }
    }
  }

  test("skip partial aggregation is disabled by default") {
    // https://github.com/apache/datafusion-comet/issues/6466. DataFusion stops aggregating for
    // the rest of a task once its first 100,000 rows look mostly distinct, so a task whose keys
    // repeat after a distinct start shuffled every later row.
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        // One file, read by one task. Keys 0 to 199999 cycle 10 times, so the first 100,000
        // rows are all distinct, but every key repeats 10 times within the task.
        spark.range(0, 2000000, 1, 1).selectExpr("id % 200000 AS k").write.parquet(path)
      }
      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.FILES_MAX_PARTITION_BYTES.key -> (1L << 30).toString,
        SQLConf.SHUFFLE_PARTITIONS.key -> "4",
        CometConf.COMET_SHUFFLE_MODE.key -> "native") {
        val df = spark.read.parquet(path).groupBy("k").count()
        df.collect()
        val written = collect(df.queryExecution.executedPlan) {
          case e: CometShuffleExchangeExec =>
            e.metrics("shuffleRecordsWritten").value
        }.sum
        assert(written == 200000, s"the partial aggregate shuffled $written rows")
      }
    }
  }

  test("skip partial aggregation admits only supported native shuffle plans") {
    withTempDir { dir =>
      val path = new Path(dir.toURI.toString, "input").toUri.toString
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        spark
          .range(0L, 16384L, 1L, 8)
          .selectExpr(
            "id AS k",
            "CASE WHEN id % 5 = 0 THEN NULL ELSE id % 17 END AS v",
            "CASE WHEN id % 7 = 0 THEN NULL ELSE id % 11 END AS w")
          .write
          .parquet(path)
      }
      withParquetTable(path, "skip_partial_eligibility") {
        withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.SHUFFLE_PARTITIONS.key -> "8",
          CometConf.COMET_BATCH_SIZE.key -> "128",
          CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
          CometConf.COMET_SHUFFLE_MODE.key -> "native",
          CometConf.COMET_EXEC_AGGREGATE_SKIP_PARTIAL_ENABLED.key -> "true",
          CometConf.COMET_RESPECT_DATAFUSION_CONFIGS.key -> "true",
          "spark.comet.datafusion.execution.skip_partial_aggregation_probe_rows_threshold" -> "100") {
          def aggregates(query: String): Seq[CometHashAggregateExec] = {
            val (_, plan) = checkSparkAnswerAndOperator(query)
            val result = stripAQEPlan(plan).collect { case aggregate: CometHashAggregateExec =>
              aggregate
            }
            assert(result.nonEmpty)
            result
          }
          def skipped(aggregate: CometHashAggregateExec): Long =
            aggregate.metrics.get("skipped_aggregation_rows").map(_.value).getOrElse(0L)

          val countQuery = "SELECT sum(n) FROM " +
            "(SELECT k, count(*) n FROM skip_partial_eligibility GROUP BY k)"
          // No ratio override: the eligible plan uses DataFusion's adaptive default.
          assert(aggregates(countQuery).map(skipped).sum > 0L)
          // The Comet config gates skipping, whatever the DataFusion thresholds say.
          withSQLConf(
            CometConf.COMET_EXEC_AGGREGATE_SKIP_PARTIAL_ENABLED.key -> "false",
            "spark.comet.datafusion.execution.skip_partial_aggregation_probe_ratio_threshold" -> "0.8") {
            assert(aggregates(countQuery).map(skipped).sum == 0L)
          }
          assert(
            aggregates("SELECT sum(n) FROM " +
              "(SELECT k % 2, count(*) n FROM skip_partial_eligibility GROUP BY k % 2)")
              .map(skipped)
              .sum == 0L)

          withSQLConf(
            "spark.comet.datafusion.execution.skip_partial_aggregation_probe_ratio_threshold" -> "1.1") {
            assert(aggregates(countQuery).map(skipped).sum == 0L)
          }
          withSQLConf(
            "spark.comet.datafusion.execution.skip_partial_aggregation_probe_ratio_threshold" -> "0.8") {
            for (expression <- Seq("sum(v)", "count(v, w)", "count(*) + sum(v)")) {
              val result = aggregates(
                "SELECT sum(n) FROM " +
                  s"(SELECT k, $expression n FROM skip_partial_eligibility GROUP BY k)")
              assert(result.map(skipped).sum == 0L, s"Unexpected skipping for $expression")
            }
            val mixed =
              aggregates("SELECT count(DISTINCT k), count(*) FROM skip_partial_eligibility")
                .filter(_.modes.contains(PartialMerge))
            assert(mixed.nonEmpty, "Expected a PartialMerge stage in the DISTINCT plan")
            assert(mixed.map(skipped).sum == 0L)
            withSQLConf(CometConf.COMET_SHUFFLE_MODE.key -> "jvm") {
              assert(aggregates(countQuery).map(skipped).sum == 0L)
            }
          }
        }
      }
    }
  }

  test("first/last") {
    withSQLConf(
      SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_MODE.key -> "jvm") {
      Seq(true, false).foreach { dictionary =>
        withSQLConf("parquet.enable.dictionary" -> dictionary.toString) {
          val table = "test"
          withTable(table) {
            sql(s"create table $table(col1 int, col2 int, col3 int) using parquet")
            sql(
              s"insert into $table values(4, 1, 1), (4, 1, 1), (3, 3, 1)," +
                " (2, 4, 2), (1, 3, 2), (null, 1, 1)")
            withView("t") {
              sql("CREATE VIEW t AS SELECT col1, col3 FROM test ORDER BY col1")

              checkSparkAnswerAndOperator("SELECT FIRST(col1), LAST(col1) FROM t")

              checkSparkAnswerAndOperator(
                "SELECT FIRST(col1), LAST(col1), MIN(col1), COUNT(col1) FROM t")

              checkSparkAnswerAndOperator(
                "SELECT FIRST(col1), LAST(col1), col3 FROM t GROUP BY col3")

              checkSparkAnswerAndOperator(
                "SELECT FIRST(col1), LAST(col1), MIN(col1), COUNT(col1), col3 FROM t GROUP BY col3")

              checkSparkAnswerAndOperator("SELECT FIRST(col1, true), LAST(col1) FROM t")

              checkSparkAnswerAndOperator(
                "SELECT FIRST(col1), LAST(col1, true), col3 FROM t GROUP BY col3")
            }
          }
        }
      }
    }
  }

  test("test bool_and/bool_or") {
    withSQLConf(CometConf.COMET_SHUFFLE_ENABLED.key -> "true") {
      Seq("native", "jvm").foreach { cometShuffleMode =>
        withSQLConf(CometConf.COMET_SHUFFLE_MODE.key -> cometShuffleMode) {
          Seq(true, false).foreach { dictionary =>
            withSQLConf("parquet.enable.dictionary" -> dictionary.toString) {
              val table = "test"
              withTable(table) {
                sql(s"create table $table(a boolean, b int) using parquet")
                sql(s"insert into $table values(true, 1)")
                sql(s"insert into $table values(false, 2)")
                sql(s"insert into $table values(true, 3)")
                sql(s"insert into $table values(true, 3)")
                // Spark maps BOOL_AND to MIN and BOOL_OR to MAX
                checkSparkAnswerAndNumOfAggregates(
                  s"SELECT MIN(a), MAX(a), BOOL_AND(a), BOOL_OR(a) FROM $table",
                  2)
              }
            }
          }
        }
      }
    }
  }

  test("bitwise aggregate") {
    withSQLConf(
      CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_MODE.key -> "jvm") {
      Seq(true, false).foreach { dictionary =>
        withSQLConf("parquet.enable.dictionary" -> dictionary.toString) {
          val table = "test"
          withTable(table) {
            sql(s"create table $table(col1 long, col2 int, col3 short, col4 byte) using parquet")
            sql(
              s"insert into $table values(4, 1, 1, 3), (4, 1, 1, 3), (3, 3, 1, 4)," +
                " (2, 4, 2, 5), (1, 3, 2, 6), (null, 1, 1, 7)")
            val expectedNumOfCometAggregates = 2
            checkSparkAnswerAndNumOfAggregates(
              "SELECT BIT_AND(col1), BIT_OR(col1), BIT_XOR(col1)," +
                " BIT_AND(col2), BIT_OR(col2), BIT_XOR(col2)," +
                " BIT_AND(col3), BIT_OR(col3), BIT_XOR(col3)," +
                " BIT_AND(col4), BIT_OR(col4), BIT_XOR(col4) FROM test",
              expectedNumOfCometAggregates)

            // Make sure the combination of BITWISE aggregates and other aggregates work OK
            checkSparkAnswerAndNumOfAggregates(
              "SELECT BIT_AND(col1), BIT_OR(col1), BIT_XOR(col1)," +
                " BIT_AND(col2), BIT_OR(col2), BIT_XOR(col2)," +
                " BIT_AND(col3), BIT_OR(col3), BIT_XOR(col3)," +
                " BIT_AND(col4), BIT_OR(col4), BIT_XOR(col4), MIN(col1), COUNT(col1) FROM test",
              expectedNumOfCometAggregates)

            checkSparkAnswerAndNumOfAggregates(
              "SELECT BIT_AND(col1), BIT_OR(col1), BIT_XOR(col1)," +
                " BIT_AND(col2), BIT_OR(col2), BIT_XOR(col2)," +
                " BIT_AND(col3), BIT_OR(col3), BIT_XOR(col3)," +
                " BIT_AND(col4), BIT_OR(col4), BIT_XOR(col4), col3 FROM test GROUP BY col3",
              expectedNumOfCometAggregates)

            // Make sure the combination of BITWISE aggregates and other aggregates work OK
            // with group by
            checkSparkAnswerAndNumOfAggregates(
              "SELECT BIT_AND(col1), BIT_OR(col1), BIT_XOR(col1)," +
                " BIT_AND(col2), BIT_OR(col2), BIT_XOR(col2)," +
                " BIT_AND(col3), BIT_OR(col3), BIT_XOR(col3)," +
                " BIT_AND(col4), BIT_OR(col4), BIT_XOR(col4)," +
                " MIN(col1), COUNT(col1), col3 FROM test GROUP BY col3",
              expectedNumOfCometAggregates)
          }
        }
      }
    }
  }

  def setupAndTestAggregates(
      table: String,
      data: Seq[(Any, Any, Any)],
      dataTypes: (String, String, String),
      aggregates: String): Unit = {
    val (type1, type2, type3) = dataTypes
    withTable(table) {
      sql(s"create table $table(col1 $type1, col2 $type2, col3 $type3) using parquet")
      val values = data
        .map { case (c1, c2, c3) =>
          s"($c1, $c2, $c3)"
        }
        .mkString(", ")
      sql(s"insert into $table values $values")

      val expectedNumOfCometAggregates = 2

      checkSparkAnswerWithTolAndNumOfAggregates(
        s"SELECT $aggregates FROM $table",
        expectedNumOfCometAggregates)

      checkSparkAnswerWithTolAndNumOfAggregates(
        s"SELECT $aggregates FROM $table GROUP BY col3",
        expectedNumOfCometAggregates)
    }
  }

  test("covariance & correlation") {
    withSQLConf(CometConf.COMET_SHUFFLE_ENABLED.key -> "true") {
      Seq("jvm", "native").foreach { cometShuffleMode =>
        withSQLConf(CometConf.COMET_SHUFFLE_MODE.key -> cometShuffleMode) {
          Seq(true, false).foreach { dictionary =>
            withSQLConf("parquet.enable.dictionary" -> dictionary.toString) {
              Seq(true, false).foreach { nullOnDivideByZero =>
                withSQLConf(
                  "spark.sql.legacy.statisticalAggregate" -> nullOnDivideByZero.toString) {
                  val table = "test"
                  val aggregates =
                    "covar_samp(col1, col2), covar_pop(col1, col2), corr(col1, col2)"
                  setupAndTestAggregates(
                    table,
                    Seq((1, 4, 1), (2, 5, 1), (3, 6, 2)),
                    ("double", "double", "double"),
                    aggregates)
                  setupAndTestAggregates(
                    table,
                    Seq((1, 4, 3), (2, -5, 3), (3, 6, 1)),
                    ("double", "double", "double"),
                    aggregates)
                  setupAndTestAggregates(
                    table,
                    Seq((1.1, 4.1, 2.3), (2, 5, 1.5), (3, 6, 2.3)),
                    ("double", "double", "double"),
                    aggregates)
                  setupAndTestAggregates(
                    table,
                    Seq(
                      (1, 4, 1),
                      (2, 5, 2),
                      (3, 6, 3),
                      (1.1, 4.4, 1),
                      (2.2, 5.5, 2),
                      (3.3, 6.6, 3)),
                    ("double", "double", "double"),
                    aggregates)
                  setupAndTestAggregates(
                    table,
                    Seq((1, 4, 1), (2, 5, 2), (3, 6, 3)),
                    ("int", "int", "int"),
                    aggregates)
                  setupAndTestAggregates(
                    table,
                    Seq((1, 4, 2), (null, null, 2), (3, 6, 1), (3, 3, 1)),
                    ("int", "int", "int"),
                    aggregates)
                  setupAndTestAggregates(
                    table,
                    Seq((1, 4, 1), (null, 5, 1), (2, 5, 2), (9, null, 2), (3, 6, 2)),
                    ("int", "int", "int"),
                    aggregates)
                  setupAndTestAggregates(
                    table,
                    Seq((null, null, 1), (1, 2, 1), (null, null, 2)),
                    ("int", "int", "int"),
                    aggregates)
                  setupAndTestAggregates(
                    table,
                    Seq((null, null, 1), (null, null, 1), (null, null, 2)),
                    ("int", "int", "int"),
                    aggregates)
                }
              }
            }
          }
        }
      }
    }
  }

  test("corr - nan/null") {
    Seq(true, false).foreach { nullOnDivideByZero =>
      withSQLConf("spark.sql.legacy.statisticalAggregate" -> nullOnDivideByZero.toString) {
        withTable("t") {
          sql("""create table t using parquet as
              select cast(null as float) f1, CAST('NaN' AS float) f2, cast(null as double) d1, CAST('NaN' AS double) d2
              from range(1)
            """)

          checkSparkAnswerAndOperator("""
              |select
              | corr(f1, f2) c1,
              | corr(f1, f1) c2,
              | corr(f2, f1) c3,
              | corr(f2, f2) c4,
              | corr(d1, d2) c5,
              | corr(d1, d1) c6,
              | corr(d2, d1) c7,
              | corr(d2, d2) c8
              | FROM t""".stripMargin)
        }
      }
    }
  }

  test("statistical aggregates with large nearby values") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.SHUFFLE_PARTITIONS.key -> "1",
      "spark.sql.files.minPartitionNum" -> "1",
      CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_MODE.key -> "native") {
      val cases = Seq(
        (Seq(1e16, 1e16 + 2), Some(1.0)),
        (Seq(1e16 + 2, 1e16), None),
        (Seq(-1e16, -1e16 - 2), Some(1.0)))
      for ((values, expectedCorr) <- cases) {
        // One ordered file keeps both values in the same partial accumulator. Splitting
        // them across files would only exercise merging two single-row states.
        withTempPath { path =>
          (Seq(Some(values.head), None, Some(values.last)))
            .map(v => (0, v))
            .toDF("g", "v")
            .coalesce(1)
            .write
            .parquet(path.getCanonicalPath)
          withParquetTable(path.getCanonicalPath, "large_moments") {
            for (groupBy <- Seq("", " GROUP BY g")) {
              val query = "SELECT var_pop(v), var_samp(v), stddev_pop(v), stddev_samp(v) " +
                "FROM large_moments" + groupBy
              val (_, cometPlan) = checkSparkAnswerAndOperator(query)
              val aggregates = cometPlan.collect { case a: CometHashAggregateExec => a }
              assert(aggregates.exists(_.modes.contains(Partial)))
              assert(aggregates.exists(_.modes.contains(Final)))
              checkAnswer(sql(query), Seq(Row(1.0, 2.0, 1.0, math.sqrt(2.0))))

              // CORR and REGR_R2 use PearsonCorrelation's update, while REGR_SXX/SYY
              // and the variance used by slope/intercept follow CentralMomentAgg.
              val corrQuery = "SELECT corr(v, v) FROM large_moments" + groupBy
              checkSparkAnswerAndNumOfAggregates(corrQuery, 2)
              // Reversing the positive pair rounds the Pearson mean to the second
              // value, leaving zero M2 and a NULL correlation.
              checkAnswer(sql(corrQuery), Seq(Row(expectedCorr.map(Double.box).orNull)))
              checkSparkAnswerAndNumOfAggregates(
                "SELECT regr_r2(v, v), regr_sxx(v, v), regr_syy(v, v), " +
                  "regr_slope(v, v), regr_intercept(v, v) FROM large_moments" + groupBy,
                2)
            }
          }
        }
      }
    }
  }

  test("statistical aggregates use raw moments at extreme magnitudes") {
    withSQLConf(
      SQLConf.ANSI_ENABLED.key -> "false",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.SHUFFLE_PARTITIONS.key -> "1",
      "spark.sql.files.minPartitionNum" -> "1",
      CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_MODE.key -> "native") {
      val cases = Seq(
        (Seq(1e100, 2e100), Some(0.0), None),
        (Seq(1e-100, 2e-100), None, None),
        (Seq(1e200, -1e200), Some(Double.NaN), Some(Double.NaN)))
      for ((values, expectedCorr, expectedConstantCorr) <- cases) {
        withTempPath { path =>
          Seq(Some(values.head), None, Some(values.last))
            .map(v => (0, v, 0.1))
            .toDF("g", "v", "x")
            .coalesce(1)
            .write
            .parquet(path.getCanonicalPath)
          withParquetTable(path.getCanonicalPath, "correlation_extremes") {
            assert(spark.table("correlation_extremes").rdd.getNumPartitions == 1)
            for (groupBy <- Seq("", " GROUP BY g")) {
              val query = "SELECT corr(v, v), corr(v, -v), corr(v, x), " +
                "regr_r2(v, v), regr_r2(v, -v) " +
                "FROM correlation_extremes" + groupBy
              checkSparkAnswerAndNumOfAggregates(query, 2)
              // The raw-moment product can overflow, underflow, or become NaN (0 * Inf).
              // ANSI-off division by a zero denominator returns NULL.
              checkCometAnswer(
                sql(query),
                Seq(
                  Row(
                    expectedCorr.map(Double.box).orNull,
                    expectedCorr.map(v => Double.box(-v)).orNull,
                    expectedConstantCorr.map(Double.box).orNull,
                    expectedCorr.map(v => Double.box(v * v)).orNull,
                    expectedCorr.map(v => Double.box(v * v)).orNull)))
            }
          }
        }
      }
    }
  }

  test("statistical aggregates regr_r2 preserves its captured evaluation mode") {
    for (ansi <- Seq(false, true)) {
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi.toString) {
        val expr = RegrR2(Literal(1.0), Literal(2.0))
        withSQLConf(SQLConf.ANSI_ENABLED.key -> (!ansi).toString) {
          val serialized = CometRegrR2.convert(
            expr.toAggregateExpression(),
            expr,
            Seq.empty,
            binding = false,
            conf = SQLConf.get)
          assert(serialized.isDefined)
          val expected =
            if (ansi) ExprOuterClass.EvalMode.ANSI else ExprOuterClass.EvalMode.LEGACY
          assert(serialized.get.getRegr.getEvalMode == expected)
        }
      }
    }
  }

  test("statistical aggregates regr_r2 underflow respects ANSI mode") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.SHUFFLE_PARTITIONS.key -> "1",
      SQLConf.FILES_MAX_PARTITION_BYTES.key -> "1048576",
      SQLConf.FILES_OPEN_COST_IN_BYTES.key -> "1048576",
      "spark.sql.files.minPartitionNum" -> "1",
      CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_MODE.key -> "native") {
      for (numPartitions <- Seq(1, 2)) {
        withTempPath { path =>
          // One file exercises updating a partial with both values. Two files also
          // exercise merging independent single-row partials in the final aggregate.
          val files = if (numPartitions == 1) {
            Seq(Seq(Some(1e-100), None, Some(2e-100)))
          } else {
            Seq(Seq(Some(1e-100), None), Seq(Some(2e-100)))
          }
          files.foreach { values =>
            values
              .map(v => (0, v))
              .toDF("g", "v")
              .coalesce(1)
              .write
              .mode("append")
              .parquet(path.getCanonicalPath)
          }
          withParquetTable(path.getCanonicalPath, "r2_underflow") {
            assert(spark.table("r2_underflow").rdd.getNumPartitions == numPartitions)
            for {
              ansi <- Seq(false, true)
              groupBy <- Seq("", " GROUP BY g")
              x <- Seq("v", "-v")
            } {
              withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi.toString) {
                val query = s"SELECT regr_r2(v, $x) FROM r2_underflow" + groupBy
                val df = sql(query)
                val aggregates = stripAQEPlan(df.queryExecution.executedPlan).collect {
                  case a: CometHashAggregateExec => a
                }
                assert(aggregates.size == 2)
                assert(aggregates.exists(_.modes.contains(Partial)))
                assert(aggregates.exists(_.modes.contains(Final)))
                if (ansi) {
                  val error = checkSparkError(df, "DIVIDE_BY_ZERO")
                  assert(error.getSqlState == "22012")
                  checkQueryContextMatchesSpark(error, query)
                } else {
                  checkSparkAnswer(df)
                  checkCometAnswer(df, Seq(Row(null)))
                }
              }
            }
          }
        }
      }
    }
  }

  /** Checks that Comet's error points at the same fragment of `query` as Spark's. */
  private def checkQueryContextMatchesSpark(error: SparkThrowable, query: String): Unit = {
    // withSQLConf returns Unit on Spark 3.x, so compare inside the block.
    withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
      val failure = intercept[Throwable](sql(query).collect())
      val expected = causeChain(failure).collect { case e: SparkThrowable => e }.last
      assert(
        error.getQueryContext.map(_.fragment()).toSeq ==
          expected.getQueryContext.map(_.fragment()).toSeq)
    }
  }

  test("statistical aggregates merge large nearby values across partitions") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.SHUFFLE_PARTITIONS.key -> "1",
      SQLConf.FILES_MAX_PARTITION_BYTES.key -> "1048576",
      SQLConf.FILES_OPEN_COST_IN_BYTES.key -> "1048576",
      CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_MODE.key -> "native") {
      withTempPath { path =>
        // Two constant-valued files produce separate partials with zero M2. The
        // old merge returns 576 instead of 1024, regardless of which partial arrives first.
        for (value <- Seq(1e17 - 96, 1e17 - 32)) {
          (Seq.fill(3)((0, Option(value))) ++ Seq((0, None), (1, None)))
            .toDF("g", "v")
            .coalesce(1)
            .write
            .mode("append")
            .parquet(path.getCanonicalPath)
        }
        withParquetTable(path.getCanonicalPath, "merged_moments") {
          assert(spark.table("merged_moments").rdd.getNumPartitions == 2)
          for (groupBy <- Seq("", " GROUP BY g")) {
            val query = "SELECT var_pop(v), var_samp(v), stddev_pop(v), stddev_samp(v) " +
              "FROM merged_moments" + groupBy
            val (_, cometPlan) = checkSparkAnswerAndOperator(query)
            val aggregates = cometPlan.collect { case a: CometHashAggregateExec => a }
            assert(aggregates.exists(_.modes.contains(Partial)))
            assert(aggregates.exists(_.modes.contains(Final)))
            val expected = Seq(Row(1024.0, 1228.8, 32.0, math.sqrt(1228.8))) ++
              (if (groupBy.isEmpty) Seq.empty else Seq(Row(null, null, null, null)))
            checkAnswer(sql(query), expected)
            checkSparkAnswerWithTolAndNumOfAggregates(
              "SELECT covar_pop(v, -v), covar_samp(v, -v), corr(v, -v), regr_r2(v, -v), " +
                "regr_sxx(v, -v), regr_syy(v, -v), regr_sxy(v, -v), " +
                "regr_slope(v, -v), regr_intercept(v, -v) FROM merged_moments" + groupBy,
              2)
          }
        }
      }
    }
  }

  test("statistical aggregates merge fractional constants across partitions") {
    // https://github.com/apache/datafusion-comet/issues/6423
    // https://github.com/apache/datafusion-comet/issues/6481
    withSQLConf(
      SQLConf.ANSI_ENABLED.key -> "false",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.SHUFFLE_PARTITIONS.key -> "1",
      SQLConf.FILES_MAX_PARTITION_BYTES.key -> "1048576",
      SQLConf.FILES_OPEN_COST_IN_BYTES.key -> "1048576",
      CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_MODE.key -> "native") {
      val swapped = SparkFixes.r2DegenerateCasesSwapped(spark.version)
      val constantX: java.lang.Double = if (swapped) null else 1.0
      val constantY: java.lang.Double = if (swapped) 1.0 else null
      for (reverse <- Seq(false, true)) {
        withTempPath { path =>
          val starts = if (reverse) Seq(3, 0) else Seq(0, 3)
          for (start <- starts) {
            (start until start + 3)
              .map(y => (0, y.toDouble, 0.1))
              .toDF("g", "y", "x")
              .coalesce(1)
              .write
              .mode("append")
              .parquet(path.getCanonicalPath)
          }
          withParquetTable(path.getCanonicalPath, "fractional_constants") {
            assert(spark.table("fractional_constants").rdd.getNumPartitions == 2)
            for (groupBy <- Seq("", " GROUP BY g")) {
              val query = "SELECT regr_slope(y, x), regr_intercept(y, x), regr_r2(y, x), " +
                "regr_sxx(y, x), regr_sxy(y, x), regr_r2(x, y), regr_syy(x, y) " +
                "FROM fractional_constants" + groupBy
              val (_, cometPlan) = checkSparkAnswerAndOperator(query)
              val aggregates = cometPlan.collect { case a: CometHashAggregateExec => a }
              assert(aggregates.exists(_.modes.contains(Partial)))
              assert(aggregates.exists(_.modes.contains(Final)))
              // Keep the degenerate-case results exact. A tolerance can hide nonzero M2.
              checkAnswer(sql(query), Seq(Row(null, null, constantX, 0.0, 0.0, constantY, 0.0)))

              val statsQuery = "SELECT corr(y, x), covar_pop(y, x), covar_samp(y, x), " +
                "var_pop(x), var_samp(x), stddev_pop(x), stddev_samp(x) " +
                "FROM fractional_constants" + groupBy
              val (_, statsPlan) = checkSparkAnswerAndOperator(statsQuery)
              val statsAggregates = statsPlan.collect { case a: CometHashAggregateExec => a }
              assert(statsAggregates.exists(_.modes.contains(Partial)))
              assert(statsAggregates.exists(_.modes.contains(Final)))
              checkAnswer(sql(statsQuery), Seq(Row(null, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0)))
            }
          }
        }
      }
    }
  }

  test("statistical aggregates corr preserves its captured evaluation mode") {
    for (ansi <- Seq(false, true)) {
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi.toString) {
        val expr = Corr(Literal(1.0), Literal(2.0))
        withSQLConf(SQLConf.ANSI_ENABLED.key -> (!ansi).toString) {
          val serialized = CometCorr.convert(
            expr.toAggregateExpression(),
            expr,
            Seq.empty,
            binding = false,
            conf = SQLConf.get)
          assert(serialized.isDefined)
          val expected =
            if (ansi) ExprOuterClass.EvalMode.ANSI else ExprOuterClass.EvalMode.LEGACY
          assert(serialized.get.getCorrelation.getEvalMode == expected)
        }
      }
    }
  }

  test("statistical aggregates corr zero denominator respects ANSI mode") {
    // https://github.com/apache/datafusion-comet/issues/6481
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.SHUFFLE_PARTITIONS.key -> "1",
      SQLConf.FILES_MAX_PARTITION_BYTES.key -> "1048576",
      SQLConf.FILES_OPEN_COST_IN_BYTES.key -> "1048576",
      "spark.sql.files.minPartitionNum" -> "1",
      CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_MODE.key -> "native") {
      for (numPartitions <- Seq(1, 2)) {
        withTempPath { path =>
          // x is constant at 0.1, which binary floating point cannot represent exactly.
          // Two files also exercise merging the partials in the final aggregate.
          val files = if (numPartitions == 1) Seq(0 until 6) else Seq(0 until 3, 3 until 6)
          files.foreach { ys =>
            ys.map(y => (0, y.toDouble, 0.1))
              .toDF("g", "y", "x")
              .coalesce(1)
              .write
              .mode("append")
              .parquet(path.getCanonicalPath)
          }
          withParquetTable(path.getCanonicalPath, "corr_constant") {
            assert(spark.table("corr_constant").rdd.getNumPartitions == numPartitions)
            // The LEGACY results on this data are covered by "statistical aggregates merge
            // fractional constants across partitions".
            for {
              groupBy <- Seq("", " GROUP BY g")
              args <- Seq("y, x", "x, y", "x, x")
            } {
              withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
                val query = s"SELECT corr($args) FROM corr_constant" + groupBy
                val df = sql(query)
                val aggregates = stripAQEPlan(df.queryExecution.executedPlan).collect {
                  case a: CometHashAggregateExec => a
                }
                assert(aggregates.size == 2)
                assert(aggregates.exists(_.modes.contains(Partial)))
                assert(aggregates.exists(_.modes.contains(Final)))
                // Spark divides ck by sqrt(xMk * yMk) = 0.
                val error = checkSparkError(df, "DIVIDE_BY_ZERO")
                assert(error.getSqlState == "22012")
                checkQueryContextMatchesSpark(error, query)
              }
            }
          }
        }
      }
    }
  }

  test("var_pop and var_samp") {
    withSQLConf(CometConf.COMET_SHUFFLE_ENABLED.key -> "true") {
      Seq("native", "jvm").foreach { cometShuffleMode =>
        withSQLConf(CometConf.COMET_SHUFFLE_MODE.key -> cometShuffleMode) {
          Seq(true, false).foreach { dictionary =>
            withSQLConf("parquet.enable.dictionary" -> dictionary.toString) {
              Seq(true, false).foreach { nullOnDivideByZero =>
                withSQLConf(
                  "spark.sql.legacy.statisticalAggregate" -> nullOnDivideByZero.toString) {
                  val table = "test"
                  withTable(table) {
                    sql(s"create table $table(col1 int, col2 int, col3 int, col4 float, col5 double, col6 int) using parquet")
                    sql(s"insert into $table values(1, null, null, 1.1, 2.2, 1)," +
                      " (2, null, null, 3.4, 5.6, 1), (3, null, 4, 7.9, 2.4, 2)")
                    val expectedNumOfCometAggregates = 2
                    checkSparkAnswerWithTolAndNumOfAggregates(
                      "SELECT var_samp(col1), var_samp(col2), var_samp(col3), var_samp(col4), var_samp(col5) FROM test",
                      expectedNumOfCometAggregates)
                    checkSparkAnswerWithTolAndNumOfAggregates(
                      "SELECT var_pop(col1), var_pop(col2), var_pop(col3), var_pop(col4), var_samp(col5) FROM test",
                      expectedNumOfCometAggregates)
                    checkSparkAnswerAndNumOfAggregates(
                      "SELECT var_samp(col1), var_samp(col2), var_samp(col3), var_samp(col4), var_samp(col5)" +
                        " FROM test GROUP BY col6",
                      expectedNumOfCometAggregates)
                    checkSparkAnswerAndNumOfAggregates(
                      "SELECT var_pop(col1), var_pop(col2), var_pop(col3), var_pop(col4), var_samp(col5)" +
                        " FROM test GROUP BY col6",
                      expectedNumOfCometAggregates)
                  }
                }
              }
            }
          }
        }
      }
    }
  }

  test("stddev_pop and stddev_samp") {
    withSQLConf(CometConf.COMET_SHUFFLE_ENABLED.key -> "true") {
      Seq("native", "jvm").foreach { cometShuffleMode =>
        withSQLConf(CometConf.COMET_SHUFFLE_MODE.key -> cometShuffleMode) {
          Seq(true, false).foreach { dictionary =>
            withSQLConf("parquet.enable.dictionary" -> dictionary.toString) {
              Seq(true, false).foreach { nullOnDivideByZero =>
                withSQLConf(
                  "spark.sql.legacy.statisticalAggregate" -> nullOnDivideByZero.toString) {
                  val table = "test"
                  withTable(table) {
                    sql(s"create table $table(col1 int, col2 int, col3 int, col4 float, " +
                      "col5 double, col6 int) using parquet")
                    sql(s"insert into $table values(1, null, null, 1.1, 2.2, 1), " +
                      "(2, null, null, 3.4, 5.6, 1), (3, null, 4, 7.9, 2.4, 2)")
                    val expectedNumOfCometAggregates = 2
                    checkSparkAnswerWithTolAndNumOfAggregates(
                      "SELECT stddev_samp(col1), stddev_samp(col2), stddev_samp(col3), " +
                        "stddev_samp(col4), stddev_samp(col5) FROM test",
                      expectedNumOfCometAggregates)
                    checkSparkAnswerWithTolAndNumOfAggregates(
                      "SELECT stddev_pop(col1), stddev_pop(col2), stddev_pop(col3), " +
                        "stddev_pop(col4), stddev_pop(col5) FROM test",
                      expectedNumOfCometAggregates)
                    checkSparkAnswerAndNumOfAggregates(
                      "SELECT stddev_samp(col1), stddev_samp(col2), stddev_samp(col3), " +
                        "stddev_samp(col4), stddev_samp(col5) FROM test GROUP BY col6",
                      expectedNumOfCometAggregates)
                    checkSparkAnswerWithTolAndNumOfAggregates(
                      "SELECT stddev_pop(col1), stddev_pop(col2), stddev_pop(col3), " +
                        "stddev_pop(col4), stddev_pop(col5) FROM test GROUP BY col6",
                      expectedNumOfCometAggregates)
                  }
                }
              }
            }
          }
        }
      }
    }
  }

  test("AVG and try_avg - basic functionality") {
    withParquetTable(
      Seq(
        (10L, 1),
        (20L, 1),
        (null.asInstanceOf[Long], 1),
        (100L, 2),
        (200L, 2),
        (null.asInstanceOf[Long], 3)),
      "tbl") {

      Seq(true, false).foreach({ ansiMode =>
        // without GROUP BY
        withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiMode.toString) {
          val res = sql("SELECT avg(_1) FROM tbl")
          checkSparkAnswerAndOperator(res)
        }

        // with GROUP BY
        withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiMode.toString) {
          val res = sql("SELECT _2, avg(_1) FROM tbl GROUP BY _2")
          checkSparkAnswerAndOperator(res)
        }
      })

      // try_avg without GROUP BY
      val resTry = sql("SELECT try_avg(_1) FROM tbl")
      checkSparkAnswerAndOperator(resTry)

      // try_avg with GROUP BY
      val resTryGroup = sql("SELECT _2, try_avg(_1) FROM tbl GROUP BY _2")
      checkSparkAnswerAndOperator(resTryGroup)

    }
  }

  test("AVG and try_avg - special numbers") {

    val negativeNumbers: Seq[(Long, Int)] = Seq(
      (-1L, 1),
      (-123L, 1),
      (-456L, 1),
      (Long.MinValue, 1),
      (Long.MinValue, 1),
      (Long.MinValue, 2),
      (Long.MinValue, 2),
      (null.asInstanceOf[Long], 3))

    val zeroSeq: Seq[(Long, Int)] =
      Seq((0L, 1), (-0L, 1), (+0L, 2), (+0L, 2), (null.asInstanceOf[Long], 3))

    val highValNumbers: Seq[(Long, Int)] = Seq(
      (Long.MaxValue, 1),
      (Long.MaxValue, 1),
      (Long.MaxValue, 2),
      (Long.MaxValue, 2),
      (null.asInstanceOf[Long], 3))

    val inputs = Seq(negativeNumbers, highValNumbers, zeroSeq)
    inputs.foreach(inputSeq => {
      withParquetTable(inputSeq, "tbl") {
        Seq(true, false).foreach({ ansiMode =>
          // without GROUP BY
          withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiMode.toString) {
            checkSparkAnswerAndOperator("SELECT avg(_1) FROM tbl")
          }

          // with GROUP BY
          withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiMode.toString) {
            checkSparkAnswerAndOperator("SELECT _2, avg(_1) FROM tbl GROUP BY _2")
          }
        })

        // try_avg without GROUP BY
        checkSparkAnswerAndOperator("SELECT try_avg(_1) FROM tbl")

        // try_avg with GROUP BY
        checkSparkAnswerAndOperator("SELECT _2, try_avg(_1) FROM tbl GROUP BY _2")

      }
    })
  }

  test("ANSI support for sum - null test") {
    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString) {
        withParquetTable(
          Seq((null.asInstanceOf[java.lang.Long], "a"), (null.asInstanceOf[java.lang.Long], "b")),
          "null_tbl") {
          val res = sql("SELECT sum(_1) FROM null_tbl")
          checkSparkAnswerAndOperator(res)
        }
      }
    }
  }

  test("ANSI support for decimal sum - null test") {
    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString) {
        withParquetTable(
          Seq(
            (null.asInstanceOf[java.math.BigDecimal], "a"),
            (null.asInstanceOf[java.math.BigDecimal], "b")),
          "null_tbl") {
          val res = sql("SELECT sum(_1) FROM null_tbl")
          checkSparkAnswerAndOperator(res)
          assert(res.collect() === Array(Row(null)))
        }
      }
    }
  }

  test("ANSI support for try_sum - null test") {
    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString) {
        withParquetTable(
          Seq((null.asInstanceOf[java.lang.Long], "a"), (null.asInstanceOf[java.lang.Long], "b")),
          "null_tbl") {
          val res = sql("SELECT try_sum(_1) FROM null_tbl")
          checkSparkAnswerAndOperator(res)
        }
      }
    }
  }

  test("ANSI support for try_sum decimal - null test") {
    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString) {
        withParquetTable(
          Seq(
            (null.asInstanceOf[java.math.BigDecimal], "a"),
            (null.asInstanceOf[java.math.BigDecimal], "b")),
          "null_tbl") {
          val res = sql("SELECT try_sum(_1) FROM null_tbl")
          checkSparkAnswerAndOperator(res)
          assert(res.collect() === Array(Row(null)))
        }
      }
    }
  }

  test("ANSI support for sum - null test (group by)") {
    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString) {
        withParquetTable(
          Seq(
            (null.asInstanceOf[java.lang.Long], "a"),
            (null.asInstanceOf[java.lang.Long], "a"),
            (null.asInstanceOf[java.lang.Long], "b"),
            (null.asInstanceOf[java.lang.Long], "b"),
            (null.asInstanceOf[java.lang.Long], "b")),
          "tbl") {
          val res = sql("SELECT _2, sum(_1) FROM tbl group by 1")
          checkSparkAnswerAndOperator(res)
          assert(res.orderBy(col("_2")).collect() === Array(Row("a", null), Row("b", null)))
        }
      }
    }
  }

  test("ANSI support for decimal sum - null test (group by)") {
    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString) {
        withParquetTable(
          Seq(
            (null.asInstanceOf[java.math.BigDecimal], "a"),
            (null.asInstanceOf[java.math.BigDecimal], "a"),
            (null.asInstanceOf[java.math.BigDecimal], "b"),
            (null.asInstanceOf[java.math.BigDecimal], "b"),
            (null.asInstanceOf[java.math.BigDecimal], "b")),
          "tbl") {
          val res = sql("SELECT _2, sum(_1) FROM tbl group by 1")
          checkSparkAnswerAndOperator(res)
          assert(res.orderBy(col("_2")).collect() === Array(Row("a", null), Row("b", null)))
        }
      }
    }
  }

  test("ANSI support for try_sum - null test (group by)") {
    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString) {
        withParquetTable(
          Seq(
            (null.asInstanceOf[java.lang.Long], "a"),
            (null.asInstanceOf[java.lang.Long], "a"),
            (null.asInstanceOf[java.lang.Long], "b"),
            (null.asInstanceOf[java.lang.Long], "b"),
            (null.asInstanceOf[java.lang.Long], "b")),
          "tbl") {
          val res = sql("SELECT _2, try_sum(_1) FROM tbl group by 1")
          checkSparkAnswerAndOperator(res)
        }
      }
    }
  }

  test("ANSI support for try_sum decimal - null test (group by)") {
    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString) {
        withParquetTable(
          Seq(
            (null.asInstanceOf[java.math.BigDecimal], "a"),
            (null.asInstanceOf[java.math.BigDecimal], "a"),
            (null.asInstanceOf[java.math.BigDecimal], "b"),
            (null.asInstanceOf[java.math.BigDecimal], "b"),
            (null.asInstanceOf[java.math.BigDecimal], "b")),
          "tbl") {
          val res = sql("SELECT _2, try_sum(_1) FROM tbl group by 1")
          checkSparkAnswerAndOperator(res)
        }
      }
    }
  }

  protected def generateOverflowDecimalInputs: Seq[(java.math.BigDecimal, Int)] = {
    val maxDec38_0 = new java.math.BigDecimal("99999999999999999999")
    (1 to 50).flatMap(_ => Seq((maxDec38_0, 1)))
  }

  /**
   * Spark's integral SUM adds through `Add`, so an ANSI overflow carries the `try_add`
   * suggestion. Compare the structured error, not just its error class. The overflow wording is
   * left to the message parameters: Spark 4.2 normalizes `long overflow` to `overflow`.
   */
  private def assertAnsiSumOverflowMatchesSpark(df: DataFrame): Unit = {
    // Without this, a SUM that fell back to Spark would compare Spark's error with itself.
    checkCometOperators(stripAQEPlan(df.queryExecution.executedPlan))
    val (sparkError, cometError) = checkSparkAnswerMaybeThrows(df)
    def structured(error: Option[Throwable]): SparkThrowable with Throwable = {
      val failure = error.getOrElse(fail("Expected SUM overflow in ANSI mode"))
      causeChain(failure)
        .collect { case e: SparkThrowable with Throwable => e }
        .lastOption
        .getOrElse(fail(s"Expected SparkThrowable: $failure"))
    }
    val expected = structured(sparkError)
    val actual = structured(cometError)
    assert(expected.getErrorClass == "ARITHMETIC_OVERFLOW")
    assert(actual.getClass == expected.getClass)
    assert(actual.getErrorClass == expected.getErrorClass)
    assert(actual.getSqlState == expected.getSqlState)
    assert(actual.getMessageParameters == expected.getMessageParameters)
    assert(actual.getMessage.contains("try_add"))
  }

  test("ANSI support - SUM function") {
    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString) {
        // Test long overflow
        withParquetTable(Seq((Long.MaxValue, 1L), (100L, 1L)), "tbl") {
          val res = sql("SELECT SUM(_1) FROM tbl")
          if (ansiEnabled) {
            assertAnsiSumOverflowMatchesSpark(res)
          } else {
            checkSparkAnswerAndOperator(res)
          }
        }
        // Test long underflow
        withParquetTable(Seq((Long.MinValue, 1L), (-100L, 1L)), "tbl") {
          val res = sql("SELECT SUM(_1) FROM tbl")
          if (ansiEnabled) {
            assertAnsiSumOverflowMatchesSpark(res)
          } else {
            checkSparkAnswerAndOperator(res)
          }
        }
        // Overflow only when the partial sums of two scan partitions are merged, ungrouped and
        // grouped. A large open cost keeps the two files in separate scan partitions.
        withSQLConf(SQLConf.FILES_OPEN_COST_IN_BYTES.key -> (128L * 1024 * 1024).toString) {
          withTempView("tbl") {
            withTempPath { dir =>
              Seq((Long.MaxValue, 1), (1L, 1)).foreach { row =>
                spark
                  .createDataFrame(Seq(row))
                  .write
                  .mode("append")
                  .parquet(dir.getCanonicalPath)
              }
              spark.read.parquet(dir.getCanonicalPath).createOrReplaceTempView("tbl")
              // One row per scan partition, so no partial update can overflow: the error
              // below can only come from merging the two partial sums.
              val rowsPerPartition =
                spark.table("tbl").rdd.mapPartitions(rows => Iterator(rows.size)).collect()
              assert(rowsPerPartition.toSeq == Seq(1, 1), rowsPerPartition.mkString(","))
              for (query <- Seq(
                  "SELECT SUM(_1) FROM tbl",
                  "SELECT _2, SUM(_1) FROM tbl GROUP BY _2")) {
                val res = sql(query)
                if (ansiEnabled) {
                  assertAnsiSumOverflowMatchesSpark(res)
                } else {
                  checkSparkAnswerAndOperator(res)
                }
              }
            }
          }
        }
        // Test Int SUM (should not overflow)
        withParquetTable(Seq((Int.MaxValue, 1), (Int.MaxValue, 1), (100, 1)), "tbl") {
          val res = sql("SELECT SUM(_1) FROM tbl")
          checkSparkAnswerAndOperator(res)
        }
        // Test Short SUM (should not overflow)
        withParquetTable(
          Seq((Short.MaxValue, 1.toShort), (Short.MaxValue, 1.toShort), (100.toShort, 1.toShort)),
          "tbl") {
          val res = sql("SELECT SUM(_1) FROM tbl")
          checkSparkAnswerAndOperator(res)
        }
        // Test Byte SUM (should not overflow)
        withParquetTable(
          Seq((Byte.MaxValue, 1.toByte), (Byte.MaxValue, 1.toByte), (10.toByte, 1.toByte)),
          "tbl") {
          val res = sql("SELECT SUM(_1) FROM tbl")
          checkSparkAnswerAndOperator(res)
        }
      }
    }
  }

  test("ANSI support for decimal SUM function") {
    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString) {
        withParquetTable(generateOverflowDecimalInputs, "tbl") {
          val res = sql("SELECT SUM(_1) FROM tbl")
          if (ansiEnabled) {
            checkSparkAnswerMaybeThrows(res) match {
              case (Some(sparkExc), Some(cometExc)) =>
                assert(sparkExc.getMessage.contains("ARITHMETIC_OVERFLOW"))
                assert(cometExc.getMessage.contains("ARITHMETIC_OVERFLOW"))
              case _ =>
                fail("Exception should be thrown for decimal overflow in ANSI mode")
            }
          } else {
            checkSparkAnswerAndOperator(res)
          }
        }
      }
    }
  }

  test("ANSI support for SUM - GROUP BY") {
    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString) {
        withParquetTable(
          Seq((Long.MaxValue, 1), (100L, 1), (Long.MaxValue, 2), (200L, 2)),
          "tbl") {
          val res = sql("SELECT _2, SUM(_1) FROM tbl GROUP BY _2").repartition(2)
          if (ansiEnabled) {
            assertAnsiSumOverflowMatchesSpark(res)
          } else {
            checkSparkAnswerAndOperator(res)
          }
        }

        withParquetTable(
          Seq((Long.MinValue, 1), (-100L, 1), (Long.MinValue, 2), (-200L, 2)),
          "tbl") {
          val res = sql("SELECT _2, SUM(_1) FROM tbl GROUP BY _2")
          if (ansiEnabled) {
            assertAnsiSumOverflowMatchesSpark(res)
          } else {
            checkSparkAnswerAndOperator(res)
          }
        }
        // Test Int with GROUP BY
        withParquetTable(Seq((Int.MaxValue, 1), (Int.MaxValue, 1), (100, 2), (200, 2)), "tbl") {
          val res = sql("SELECT _2, SUM(_1) FROM tbl GROUP BY _2")
          checkSparkAnswerAndOperator(res)
        }
        // Test Short with GROUP BY
        withParquetTable(
          Seq((Short.MaxValue, 1), (Short.MaxValue, 1), (100.toShort, 2), (200.toShort, 2)),
          "tbl") {
          val res = sql("SELECT _2, SUM(_1) FROM tbl GROUP BY _2")
          checkSparkAnswerAndOperator(res)
        }
        // Test Byte with GROUP BY
        withParquetTable(
          Seq((Byte.MaxValue, 1), (Byte.MaxValue, 1), (10.toByte, 2), (20.toByte, 2)),
          "tbl") {
          val res = sql("SELECT _2, SUM(_1) FROM tbl GROUP BY _2")
          checkSparkAnswerAndOperator(res)
        }
      }
    }
  }

  test("ANSI support for decimal SUM - GROUP BY") {
    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString) {
        withParquetTable(generateOverflowDecimalInputs, "tbl") {
          val res =
            sql("SELECT _2, SUM(_1) FROM tbl GROUP BY _2").repartition(2)
          if (ansiEnabled) {
            checkSparkAnswerMaybeThrows(res) match {
              case (Some(sparkExc), Some(cometExc)) =>
                assert(sparkExc.getMessage.contains("ARITHMETIC_OVERFLOW"))
                assert(cometExc.getMessage.contains("ARITHMETIC_OVERFLOW"))
              case _ =>
                fail("Exception should be thrown for decimal overflow with GROUP BY in ANSI mode")
            }
          } else {
            checkSparkAnswerAndOperator(res)
          }
        }
      }
    }
  }

  test("try_sum overflow - with GROUP BY") {
    // Test Long overflow with GROUP BY - some groups overflow while some don't
    withParquetTable(Seq((Long.MaxValue, 1), (100L, 1), (200L, 2), (300L, 2)), "tbl") {
      // repartition to trigger merge batch and state checks
      val res = sql("SELECT _2, try_sum(_1) FROM tbl GROUP BY _2").repartition(2, col("_2"))
      // first group should return NULL (overflow) and group 2 should return 500
      checkSparkAnswerAndOperator(res)
    }

    // Test Long underflow with GROUP BY
    withParquetTable(Seq((Long.MinValue, 1), (-100L, 1), (-200L, 2), (-300L, 2)), "tbl") {
      val res = sql("SELECT _2, try_sum(_1) FROM tbl GROUP BY _2").repartition(2, col("_2"))
      // first group should return NULL (underflow), second group should return neg 500
      checkSparkAnswerAndOperator(res)
    }

    // Test all groups overflow
    withParquetTable(Seq((Long.MaxValue, 1), (100L, 1), (Long.MaxValue, 2), (100L, 2)), "tbl") {
      val res = sql("SELECT _2, try_sum(_1) FROM tbl GROUP BY _2").repartition(2, col("_2"))
      // Both groups should return NULL
      checkSparkAnswerAndOperator(res)
    }

    // Test Short with GROUP BY (should NOT overflow)
    withParquetTable(
      Seq((Short.MaxValue, 1), (Short.MaxValue, 1), (100.toShort, 2), (200.toShort, 2)),
      "tbl") {
      val res = sql("SELECT _2, try_sum(_1) FROM tbl GROUP BY _2").repartition(2, col("_2"))
      checkSparkAnswerAndOperator(res)
    }

    // Test Byte with GROUP BY (no overflow)
    withParquetTable(
      Seq((Byte.MaxValue, 1), (Byte.MaxValue, 1), (10.toByte, 2), (20.toByte, 2)),
      "tbl") {
      val res = sql("SELECT _2, try_sum(_1) FROM tbl GROUP BY _2").repartition(2, col("_2"))
      checkSparkAnswerAndOperator(res)
    }
  }

  test("try_sum decimal overflow") {
    withParquetTable(generateOverflowDecimalInputs, "tbl") {
      val res = sql("SELECT try_sum(_1) FROM tbl")
      checkSparkAnswerAndOperator(res)
    }
  }

  test("try_sum decimal overflow - with GROUP BY") {
    withParquetTable(generateOverflowDecimalInputs, "tbl") {
      val res = sql("SELECT _2, try_sum(_1) FROM tbl GROUP BY _2").repartition(2, col("_2"))
      checkSparkAnswerAndOperator(res)
    }
  }

  test("try_sum decimal partial overflow - with GROUP BY") {
    // Group 1 overflows, Group 2 succeeds
    val data: Seq[(java.math.BigDecimal, Int)] = generateOverflowDecimalInputs ++ Seq(
      (new java.math.BigDecimal(300), 2),
      (new java.math.BigDecimal(200), 2))
    withParquetTable(data, "tbl") {
      val res = sql("SELECT _2, try_sum(_1) FROM tbl GROUP BY _2")
      // Group 1 should be NULL, Group 2 should be 500
      checkSparkAnswerAndOperator(res)
    }
  }

  test("SumDecimal and AvgDecimal nullable should always be true") {
    // SumDecimal and AvgDecimal currently hardcode nullable=true.
    // This matches Spark's Sum.nullable and Average.nullable which always return true,
    // regardless of ANSI mode or input nullability.
    val nonNullableData: Seq[(java.math.BigDecimal, Int)] = Seq(
      (new java.math.BigDecimal("10.00"), 1),
      (new java.math.BigDecimal("20.00"), 1),
      (new java.math.BigDecimal("30.00"), 2))

    val nullableData: Seq[(java.math.BigDecimal, Int)] = Seq(
      (new java.math.BigDecimal("10.00"), 1),
      (null.asInstanceOf[java.math.BigDecimal], 1),
      (new java.math.BigDecimal("30.00"), 2))

    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString) {
        withParquetTable(nonNullableData, "tbl") {
          val sumRes = sql("SELECT _2, sum(_1) FROM tbl GROUP BY _2")
          checkSparkAnswerAndOperator(sumRes)
          assert(sumRes.schema.fields(1).nullable == true)

          val avgRes = sql("SELECT _2, avg(_1) FROM tbl GROUP BY _2")
          checkSparkAnswerAndOperator(avgRes)
          assert(avgRes.schema.fields(1).nullable == true)
        }

        withParquetTable(nullableData, "tbl") {
          val sumRes = sql("SELECT _2, sum(_1) FROM tbl GROUP BY _2")
          checkSparkAnswerAndOperator(sumRes)
          assert(sumRes.schema.fields(1).nullable == true)

          val avgRes = sql("SELECT _2, avg(_1) FROM tbl GROUP BY _2")
          checkSparkAnswerAndOperator(avgRes)
          assert(avgRes.schema.fields(1).nullable == true)
        }
      }
    }
  }

  protected def checkSparkAnswerAndNumOfAggregates(query: String, numAggregates: Int): Unit = {
    val df = sql(query)
    checkSparkAnswer(df)
    val actualNumAggregates = getNumCometHashAggregate(df)
    assert(
      actualNumAggregates == numAggregates,
      s"Expected $numAggregates Comet aggregate operators, but found $actualNumAggregates")
  }

  protected def checkSparkAnswerWithTolAndNumOfAggregates(
      query: String,
      numAggregates: Int,
      absTol: Double = 1e-6): Unit = {
    val df = sql(query)
    checkSparkAnswerWithTolerance(df, absTol)
    val actualNumAggregates = getNumCometHashAggregate(df)
    assert(
      actualNumAggregates == numAggregates,
      s"Expected $numAggregates Comet aggregate operators, but found $actualNumAggregates")
  }

  def getNumCometHashAggregate(df: DataFrame): Int = {
    val sparkPlan = stripAQEPlan(df.queryExecution.executedPlan)
    sparkPlan.collect { case s: CometHashAggregateExec => s }.size
  }

  test("group by array of map falls back to Spark (issue #4123)") {
    assume(isSpark41Plus, "Spark 4.1+ supports grouping on map-containing types")
    withSQLConf(CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true") {
      checkSparkAnswerAndFallbackReason(
        """SELECT a, COUNT(*)
          |FROM VALUES
          |  (ARRAY(MAP('x', 10))),
          |  (ARRAY(MAP('y', 20))),
          |  (ARRAY(MAP('x', 10)))
          |t (a)
          |GROUP BY a
          |""".stripMargin,
        "Grouping on map-containing types is not supported")
    }
  }

  // useObjectHashAggregateExec=false forces Spark to plan SortAggregateExec for
  // TypedImperativeAggregate functions like collect_set. Comet converts those just like
  // ObjectHashAggregateExec via the shared CometBaseAggregate path. Broader data-type and
  // edge-case coverage lives in the SQL file tests collect_set.sql (whose ConfigMatrix runs it
  // through SortAggregateExec) and sort_aggregate.sql; this test additionally asserts that Spark
  // actually planned a SortAggregateExec, which the SQL framework cannot check.
  private def assertSortAggregateRunsNatively(query: String): Unit = {
    withSQLConf(
      SQLConf.USE_OBJECT_HASH_AGG.key -> "false",
      CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true") {
      withTempView("tbl") {
        Seq((1, "a"), (2, "a"), (1, "a"), (3, "b"), (4, "b"), (4, "b"))
          .toDF("v", "g")
          .createOrReplaceTempView("tbl")
        // Spark must actually plan a SortAggregateExec for this query; otherwise the test
        // would pass without exercising the new code path.
        withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
          val plan = stripAQEPlan(sql(query).queryExecution.executedPlan)
          assert(
            plan.find(_.isInstanceOf[SortAggregateExec]).isDefined,
            s"Expected SortAggregateExec in Spark-only plan but got:\n$plan")
        }
        checkSparkAnswerAndOperator(sql(query))
      }
    }
  }

  test("SortAggregate with collect_set is converted to native") {
    Seq(
      "SELECT g, sort_array(collect_set(v)) FROM tbl GROUP BY g ORDER BY g",
      // Empty grouping is a distinct plan shape: no pre-aggregate sort, empty output ordering,
      // and adjustOutputForNativeState with zero grouping columns.
      "SELECT sort_array(collect_set(v)) FROM tbl").foreach(assertSortAggregateRunsNatively)
  }

  // Spark puts a SortExec between each sort aggregate and the exchange below it, so the passes
  // that pair a buffer-consuming aggregate with its Partial must walk through it. If they stop
  // there, a native collect_list Partial stays native under a Spark consumer.
  private def assertSortAggregateStaysInSpark(query: String, confs: (String, String)*): Unit = {
    Seq("false", "true").foreach { aqe =>
      withSQLConf(
        Seq(
          SQLConf.USE_OBJECT_HASH_AGG.key -> "false",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe,
          CometConf.COMET_SHUFFLE_ENABLED.key -> "true") ++ confs: _*) {
        withParquetTable((0 until 8).map(i => (i % 2, i)), "tbl") {
          val df = sql(query)
          checkSparkAnswer(df)
          val plan = df.queryExecution.executedPlan
          assert(collect(plan) { case agg: SortAggregateExec => agg }.nonEmpty, plan)
          assert(collect(plan) { case agg: CometSortAggregateExec => agg }.isEmpty, plan)
        }
      }
    }
  }

  test("SortAggregate keeps a collect_list partial in Spark when its final cannot convert") {
    assertSortAggregateStaysInSpark(
      "SELECT _1, sort_array(collect_list(_2)) FROM tbl GROUP BY _1",
      CometConf.COMET_ENABLE_FINAL_HASH_AGGREGATE.key -> "false")
  }

  test("SortAggregate runs a distinct collect_list chain natively") {
    // Each stage of the distinct rewrite runs as a native sort aggregate, including the
    // collect_list PartialMerge that carries the native list state between the shuffles.
    val query = "SELECT _1, sort_array(collect_list(_2)), count(DISTINCT _2) FROM tbl GROUP BY _1"
    Seq("false", "true").foreach { aqe =>
      withSQLConf(
        SQLConf.USE_OBJECT_HASH_AGG.key -> "false",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe,
        CometConf.COMET_SHUFFLE_ENABLED.key -> "true") {
        withParquetTable((0 until 8).map(i => (i % 2, i)), "tbl") {
          val (_, cometPlan) = checkSparkAnswerAndOperator(sql(query))
          assert(collect(cometPlan) { case a: CometSortAggregateExec => a }.nonEmpty, cometPlan)
          assert(cometPlan.toString.contains("merge_collect_list"), cometPlan)
        }
      }
    }
  }

  test("SortAggregate keeps a distinct collect_list chain in Spark under a Spark final") {
    // Every buffer producer between the final and the bottom Partial, the PartialMerge stages of
    // the distinct rewrite included, must stay in Spark, through the sort below each of them.
    assertSortAggregateStaysInSpark(
      "SELECT _1, sort_array(collect_list(_2)), count(DISTINCT _2) FROM tbl GROUP BY _1",
      CometConf.COMET_ENABLE_FINAL_HASH_AGGREGATE.key -> "false")
  }

  test("SortAggregate keeps a decimal AVG with a maximum-precision sum in Spark") {
    // A string FIRST cannot use a hash aggregation buffer, so Spark plans sort aggregates and
    // keeps the AVG sum in a generic row, where it is unbounded: 0.6 + 0.6 leaves DECIMAL(38,38)
    // and -0.4 brings it back. The native AVG records that overflow and would return NULL, or
    // raise under ANSI. Sorting on ord fixes the order in which the partial adds the values.
    withTempPath { dir =>
      Seq((1, 1, "0.6"), (1, 2, "0.6"), (1, 3, "-0.4"))
        .toDF("g", "ord", "raw")
        .selectExpr("g", "ord", "CAST(raw AS DECIMAL(38,38)) AS v", "'x' AS label")
        .coalesce(1)
        .write
        .parquet(dir.toString)
      withParquetTable(dir.toString, "dec_avg") {
        Seq("false", "true").foreach { ansi =>
          withSQLConf(
            SQLConf.ANSI_ENABLED.key -> ansi,
            CometConf.COMET_SHUFFLE_ENABLED.key -> "true") {
            val df = sql(
              "SELECT g, avg(v), first(label) FROM (SELECT * FROM dec_avg SORT BY g, ord) " +
                "GROUP BY g")
            val (sparkPlan, cometPlan) = checkSparkAnswerAndFallbackReason(
              df,
              "Decimal AVG with a maximum-precision sum cannot match Spark's " +
                "sort aggregation buffer")
            assert(collect(sparkPlan) { case agg: SortAggregateExec => agg }.nonEmpty, sparkPlan)
            assert(
              collect(cometPlan) { case agg: CometSortAggregateExec => agg }.isEmpty,
              cometPlan)
            checkAnswer(
              df,
              Row(1, new java.math.BigDecimal("0.26666666666666666666666666666666666667"), "x"))
          }
        }
      }
    }
  }

  // Regression: Catalyst prunes `HashAggregateExec.resultExpressions` to
  // empty for EXISTS / row-existence-only subqueries. The native HashAggregate's natural
  // output (the grouping keys) then disagrees with the pruned JVM `output`, leaking through
  // any boundary that derived its schema from `output`. The fix wraps the aggregate in an
  // explicit Projection op when natural != declared.
  //
  // Surfaced upstream in `subquery/exists-subquery/exists-orderby-limit.sql` (query #19,
  // an EXISTS over `max(...) GROUP BY state LIMIT 1 OFFSET 2`). The exact `EXISTS-in-WHERE`
  // shape doesn't reproduce under CometTestBase's optimizer state, but `count(*)` over the
  // same derived aggregate triggers the equivalent ColumnPruning path locally - we assert
  // the inner HashAgg's resultExpressions actually got pruned, so a future Spark version
  // that breaks the trigger fails the test loudly rather than passing silently.
  test("HashAggregate with catalyst-pruned resultExpressions returns 0-col output") {
    withTempDir { dir =>
      val deptPath = new Path(dir.toURI.toString, "dept")
      spark
        .sql("""SELECT * FROM VALUES
               |  (10, 'CA'), (20, 'NY'), (30, 'TX'),
               |  (40, 'OR'), (50, 'NJ'), (70, 'FL')
               |AS t(dept_id, state)""".stripMargin)
        .write
        .parquet(deptPath.toUri.toString)
      withParquetTable(deptPath.toUri.toString, "dept") {
        val sql =
          """SELECT count(*) FROM (
            |  SELECT max(dept_id) AS m FROM dept GROUP BY state LIMIT 1 OFFSET 2) sub""".stripMargin
        val plan = spark.sql(sql).queryExecution.executedPlan
        val pruned = collectWithSubqueries(plan) {
          case a: org.apache.spark.sql.execution.aggregate.HashAggregateExec
              if a.resultExpressions.isEmpty =>
            a
          case a: CometHashAggregateExec if a.resultExpressions.isEmpty => a
        }
        assert(
          pruned.nonEmpty,
          s"Expected a HashAggregateExec with empty resultExpressions in:\n$plan")
        checkSparkAnswerAndOperator(sql)
      }
    }
  }

  // global_empty_aggregate.sql covers the SQL shapes. A SQL query always projects a column, so
  // only a DataFrame hands the zero-column row of `Aggregate(Nil, Nil, child)` to the JVM, where
  // losing its row count would return no rows.
  test("global aggregate with no keys and no functions returns one empty row") {
    withParquetTable((0 until 10).map(Tuple1(_)), "tbl") {
      Seq(spark.table("tbl"), spark.table("tbl").where($"_1" > 100)).foreach { input =>
        checkSparkAnswerAndOperator(input.agg(sum($"_1")).select())
      }
    }
  }

  // Local table scans run in Spark by default, so the partial aggregate stays in Spark and the
  // native final aggregate reads its rows through a JVM columnar shuffle.
  test("global aggregate with no keys and no functions over a Spark partial aggregate") {
    withSQLConf(CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "false") {
      val (_, cometPlan) = checkSparkAnswerAndOperator(
        sql("SELECT * FROM VALUES (1), (2) AS v(a)").agg(sum($"a")).select(),
        Seq(classOf[CometHashAggregateExec]),
        classOf[HashAggregateExec],
        classOf[LocalTableScanExec])
      assert(
        collect(cometPlan) { case agg: HashAggregateExec => agg }.nonEmpty,
        s"Expected a Spark partial aggregate; plan:\n$cometPlan")
    }
  }

}
