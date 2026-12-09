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

package org.apache.spark.sql.comet.execution.shuffle

import org.apache.spark.{MapOutputTrackerMaster, ShuffleDependency, SparkEnv}
import org.apache.spark.sql.{CometTestBase, DataFrame}
import org.apache.spark.sql.execution.SQLExecution
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.functions.{col, udf}
import org.apache.spark.sql.internal.SQLConf

import org.apache.comet.CometConf

/**
 * Spark 4.1+ can send an order-independent checksum of each map task's output to the driver
 * (SPARK-51756). The driver compares it across attempts of the same task to find a recomputed
 * output that changed. These tests check which shuffle paths report it. See
 * https://github.com/apache/datafusion-comet/issues/6414.
 */
class CometShuffleRowChecksumSuite extends CometTestBase with AdaptiveSparkPlanHelper {

  // Compute and compare checksums, but do not roll back stages on a mismatch, so that a test
  // can recompute a map stage and read what the driver recorded.
  private val checksumConf = Seq(
    SQLConf.SHUFFLE_ORDER_INDEPENDENT_CHECKSUM_ENABLED.key -> "true",
    SQLConf.SHUFFLE_CHECKSUM_MISMATCH_FULL_RETRY_ENABLED.key -> "false",
    SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false")

  /** A shuffle implementation, and the handle that picks its writer if it is JVM shuffle. */
  private case class ShufflePath(
      name: String,
      conf: Seq[(String, String)],
      kind: String,
      handle: Option[String] = None)

  private val sparkShuffle =
    ShufflePath("Spark shuffle", Seq(CometConf.COMET_SHUFFLE_ENABLED.key -> "false"), "Spark")
  private val jvmShuffle = ShufflePath(
    "Comet JVM columnar shuffle",
    Seq(CometConf.COMET_SHUFFLE_MODE.key -> "jvm"),
    CometColumnarShuffle.toString,
    Some("CometBypassMergeSortShuffleHandle"))
  private val jvmSortShuffle = ShufflePath(
    "Comet JVM columnar shuffle, sort-based writer",
    Seq(
      CometConf.COMET_SHUFFLE_MODE.key -> "jvm",
      CometConf.COMET_SHUFFLE_JVM_MAX_WRITERS_PER_EXECUTOR.key -> "0"),
    CometColumnarShuffle.toString,
    Some("CometSerializedShuffleHandle"))
  private val nativeShuffle = ShufflePath(
    "Comet native shuffle",
    Seq(CometConf.COMET_SHUFFLE_MODE.key -> "native"),
    CometNativeShuffle.toString)

  /** The paths that compute checksums. */
  private val checksumPaths = Seq(sparkShuffle, jvmShuffle, jvmSortShuffle)

  /** A way to repartition the rows: the partitionings JVM shuffle supports. */
  private case class Repartition(name: String, of: DataFrame => DataFrame)

  private val byHash = Repartition("hash", _.repartition(10, col("_1")))
  private val byRoundRobin = Repartition("round-robin", _.repartition(10))
  private val byRange = Repartition("range", _.repartitionByRange(10, col("_1")))

  private val rows = (0 until 1000).map(i => (i, s"row $i"))

  private def tracker: MapOutputTrackerMaster =
    SparkEnv.get.mapOutputTracker.asInstanceOf[MapOutputTrackerMaster]

  /**
   * Runs the query's own RDD, as CometNativePositionalRoundRobinSuite does, so that every run
   * goes through the same exchange and shuffle id.
   */
  private def run(df: DataFrame): Unit =
    SQLExecution.withSQLConfPropagated(spark)(df.queryExecution.toRdd.count())

  /** The dependency of the plan's only shuffle, after checking that `path` runs it. */
  private def shuffleOf(df: DataFrame, path: ShufflePath): ShuffleDependency[_, _, _] = {
    val plan = df.queryExecution.executedPlan
    val shuffles = collect[(String, ShuffleDependency[_, _, _])](plan) {
      case e: CometShuffleExchangeExec => (e.shuffleType.toString, e.shuffleDependency)
      case e: ShuffleExchangeExec => ("Spark", e.shuffleDependency)
    }
    assert(shuffles.size == 1, s"Expected one shuffle in:\n$plan")
    val (kind, dep) = shuffles.head
    assert(kind == path.kind)
    path.handle.foreach(handle => assert(dep.shuffleHandle.getClass.getSimpleName == handle))
    dep
  }

  private def checksums(shuffleId: Int): Seq[Long] =
    tracker.shuffleStatuses(shuffleId).mapStatuses.map(_.checksumValue).toSeq

  /** Runs the shuffle of `df` on `path` and returns the checksum of each map task. */
  private def checksumsOn(path: ShufflePath)(df: => DataFrame): Seq[Long] = {
    var values = Seq.empty[Long]
    withSQLConf(checksumConf ++ path.conf: _*) {
      val shuffled = df
      run(shuffled)
      values = checksums(shuffleOf(shuffled, path).shuffleId)
    }
    values
  }

  // The dependency gets what Spark's exchange takes from the session conf: a checksum per
  // reduce partition if either setting is on, and the full retry flag. Native shuffle writers
  // compute no checksums, so their dependency must not set the flag: the scheduler would then
  // stop retrying the consumers of a stage that is known to be indeterminate, and rely on
  // checksums that never come.
  for {
    orderIndependent <- Seq(false, true)
    fullRetry <- Seq(false, true)
  } {
    test(
      s"checksum settings with orderIndependentChecksum.enabled=$orderIndependent, " +
        s"enableFullRetryOnMismatch=$fullRetry") {
      val conf = Seq(
        SQLConf.SHUFFLE_ORDER_INDEPENDENT_CHECKSUM_ENABLED.key -> orderIndependent.toString,
        SQLConf.SHUFFLE_CHECKSUM_MISMATCH_FULL_RETRY_ENABLED.key -> fullRetry.toString,
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false")
      withParquetTable(rows, "t") {
        val numChecksums = if (orderIndependent || fullRetry) 10 else 0
        checksumPaths.foreach { path =>
          withSQLConf(conf ++ path.conf: _*) {
            val dep = shuffleOf(byHash.of(spark.table("t")), path)
            assert(dep.rowBasedChecksums.length == numChecksums, path.name)
            assert(dep.checksumMismatchFullRetryEnabled == fullRetry, path.name)
          }
        }
        withSQLConf(conf ++ nativeShuffle.conf: _*) {
          val dep = shuffleOf(byHash.of(spark.table("t")), nativeShuffle)
          assert(dep.rowBasedChecksums.isEmpty)
          assert(!dep.checksumMismatchFullRetryEnabled)
        }
      }
    }
  }

  checksumPaths.foreach { path =>
    test(s"${path.name}: every map status carries a checksum") {
      withSQLConf(checksumConf ++ path.conf: _*) {
        withParquetTable(rows, "t") {
          val df = byHash.of(spark.table("t"))
          run(df)
          val values = checksums(shuffleOf(df, path).shuffleId)
          assert(values.nonEmpty && values.forall(_ != 0), s"${path.name} checksums: $values")
        }
      }
    }
  }

  // JVM shuffle hashes the same rows with Spark's own checksum class, so on the same input each
  // map task reports what it would with Spark shuffle. Range partitioning is left out: its bounds
  // come from a sample, which need not be the same in the two plans.
  for {
    path <- Seq(jvmShuffle, jvmSortShuffle)
    repartition <- Seq(byHash, byRoundRobin)
  } {
    test(s"${path.name}, ${repartition.name} partitioning: the same checksums as Spark shuffle") {
      withParquetTable(rows, "t") {
        val expected = checksumsOn(sparkShuffle)(repartition.of(spark.table("t")))
        assert(
          expected.nonEmpty && expected.forall(_ != 0),
          s"Spark shuffle checksums: $expected")
        assert(checksumsOn(path)(repartition.of(spark.table("t"))) == expected)
      }
    }
  }

  // A map task with no rows reports 0, as it does with Spark shuffle.
  Seq(jvmShuffle, jvmSortShuffle).foreach { path =>
    test(s"${path.name}: the same checksums as Spark shuffle when some map tasks have no rows") {
      // Five map tasks; the filter leaves rows only in the first.
      def df: DataFrame =
        spark.range(0, 1000, 1, 5).toDF().where(col("id") < 100).repartition(10, col("id"))
      val expected = checksumsOn(sparkShuffle)(df)
      assert(expected.count(_ == 0) == 4, s"Spark shuffle checksums: $expected")
      assert(checksumsOn(path)(df) == expected)
    }
  }

  // A nondeterministic UDF keeps its projection in Spark, so this cannot run on native shuffle,
  // which needs a native child.
  checksumPaths.foreach { path =>
    test(s"${path.name}: a recomputed map output that changed is detected") {
      val random = udf(() => scala.util.Random.nextLong()).asNondeterministic()
      withSQLConf(checksumConf ++ path.conf: _*) {
        withParquetTable(rows, "t") {
          // Partitioned by the random value, so a recomputed row can land in another partition:
          // the case where a partial retry loses rows or reads them twice.
          val df = spark.table("t").select(col("_1"), random().as("r")).repartition(10, col("r"))
          run(df)
          val dep = shuffleOf(df, path)
          val first = checksums(dep.shuffleId)
          // What losing an executor does: drop the map outputs, so the next run recomputes them.
          tracker.unregisterAllMapAndMergeOutput(dep.shuffleId)
          run(df)
          val mismatched = tracker.shuffleStatuses(dep.shuffleId).checksumMismatchIndices
          assert(
            mismatched.nonEmpty,
            s"${path.name}: no mismatch recorded. Checksums: $first, then " +
              s"${checksums(dep.shuffleId)}. " +
              s"Static determinacy of the map stage: ${dep.rdd.outputDeterministicLevel}")
        }
      }
    }
  }

  // The same rows on both attempts must give the same checksums. A false mismatch would roll
  // back the consumers for nothing, or abort a job whose result stage already wrote output.
  // Round-robin partitioning sorts each map task's rows first
  // (spark.sql.execution.sortBeforeRepartition), so a recomputed task sends each row to the same
  // partition again; range partitioning keeps the bounds it computed for the first attempt.
  for {
    path <- checksumPaths
    repartition <- Seq(byHash, byRoundRobin, byRange)
  } {
    test(
      s"${path.name}, ${repartition.name} partitioning: " +
        "an unchanged recomputed map output is not flagged") {
      withSQLConf(checksumConf ++ path.conf: _*) {
        withParquetTable(rows, "t") {
          val df = repartition.of(spark.table("t"))
          run(df)
          val dep = shuffleOf(df, path)
          val first = checksums(dep.shuffleId)
          tracker.unregisterAllMapAndMergeOutput(dep.shuffleId)
          run(df)
          assert(checksums(dep.shuffleId) == first)
          assert(tracker.shuffleStatuses(dep.shuffleId).checksumMismatchIndices.isEmpty)
        }
      }
    }
  }
}
