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

package org.apache.spark.sql.comet

import org.apache.spark.sql.CometTestBase
import org.apache.spark.sql.catalyst.expressions.{GreaterThan, Literal}
import org.apache.spark.sql.catalyst.plans.physical.{HashPartitioning, IdentityBroadcastMode}
import org.apache.spark.sql.comet.execution.shuffle.{CometNativeShuffle, CometShuffleExchangeExec}
import org.apache.spark.sql.execution.{CoalescedPartitionSpec, FilterExec, LocalTableScanExec, SparkPlan}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, AQEShuffleReadExec, BroadcastQueryStageExec, QueryStageExec, ShuffleQueryStageExec}
import org.apache.spark.sql.execution.exchange.{BroadcastExchangeExec, ReusedExchangeExec, ShuffleExchangeExec}
import org.apache.spark.sql.internal.SQLConf

import org.apache.comet.CometConf
import org.apache.comet.serde.OperatorOuterClass

class CometPlanCheckerSuite extends CometTestBase {

  private val dummyNativeOp = OperatorOuterClass.Operator.getDefaultInstance

  private def sparkLeafPlan: SparkPlan = {
    var leaf: SparkPlan = null
    withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
      leaf = spark
        .sql("SELECT * FROM VALUES (1), (2) AS t(id)")
        .queryExecution
        .sparkPlan
        .collectFirst { case scan: LocalTableScanExec => scan }
        .get
    }
    leaf
  }

  private def cometScanOver(plan: SparkPlan): SparkPlan =
    CometScanWrapper(dummyNativeOp, plan)

  private def cometShuffleOver(child: SparkPlan): CometShuffleExchangeExec = {
    val partitioning = HashPartitioning(child.output, 2)
    val original = ShuffleExchangeExec(partitioning, child)
    CometShuffleExchangeExec(partitioning, child, original, shuffleType = CometNativeShuffle)
  }

  private def cometBroadcastOver(child: SparkPlan): CometBroadcastExchangeExec = {
    val original = BroadcastExchangeExec(IdentityBroadcastMode, child)
    CometBroadcastExchangeExec(original, child.output, IdentityBroadcastMode, child)
  }

  test("findFirstNonCometOperator allows AQE wrappers over fully Comet stages") {
    val leaf = sparkLeafPlan
    val cometScan = cometScanOver(leaf)
    val cometShuffle = cometShuffleOver(cometScan)
    val shuffleStage = ShuffleQueryStageExec(0, cometShuffle, cometShuffle.canonicalized)
    val aqeRead = AQEShuffleReadExec(shuffleStage, Seq(CoalescedPartitionSpec(0, 2)))
    val top = CometColumnarToRowExec(aqeRead)

    assert(findFirstNonCometOperator(top).isEmpty)

    val cometBroadcast = cometBroadcastOver(cometScan)
    val broadcastStage = BroadcastQueryStageExec(1, cometBroadcast, cometBroadcast.canonicalized)
    assert(findFirstNonCometOperator(broadcastStage).isEmpty)
  }

  test("findFirstNonCometOperator descends into QueryStageExec and finds non-Comet operators") {
    val leaf = sparkLeafPlan
    val cometScan = cometScanOver(leaf)

    val sparkFilter = FilterExec(GreaterThan(leaf.output.head, Literal(0)), cometScan)
    val cometShuffleWithSparkChild = cometShuffleOver(sparkFilter)
    val shuffleStage = ShuffleQueryStageExec(
      0,
      cometShuffleWithSparkChild,
      cometShuffleWithSparkChild.canonicalized)
    val aqeRead = AQEShuffleReadExec(shuffleStage, Seq(CoalescedPartitionSpec(0, 2)))
    val top = CometColumnarToRowExec(aqeRead)

    assert(findFirstNonCometOperator(top).contains(sparkFilter))
    assert(findFirstNonCometOperator(top, classOf[FilterExec]).isEmpty)

    val sparkShuffle = ShuffleExchangeExec(HashPartitioning(leaf.output, 2), cometScan)
    val sparkShuffleStage = ShuffleQueryStageExec(1, sparkShuffle, sparkShuffle.canonicalized)
    val readOverSparkShuffle =
      AQEShuffleReadExec(sparkShuffleStage, Seq(CoalescedPartitionSpec(0, 2)))
    assert(findFirstNonCometOperator(readOverSparkShuffle).contains(sparkShuffle))

    val sparkBroadcast = BroadcastExchangeExec(IdentityBroadcastMode, cometScan)
    val broadcastStage = BroadcastQueryStageExec(2, sparkBroadcast, sparkBroadcast.canonicalized)
    assert(findFirstNonCometOperator(broadcastStage).contains(sparkBroadcast))
  }

  test("findFirstNonCometOperator stops descending at CometSparkToColumnarExec inside stages") {
    val leaf = sparkLeafPlan
    val bridged = CometSparkToColumnarExec(leaf)
    val cometShuffle = cometShuffleOver(bridged)
    val shuffleStage = ShuffleQueryStageExec(0, cometShuffle, cometShuffle.canonicalized)
    val aqeRead = AQEShuffleReadExec(shuffleStage, Seq(CoalescedPartitionSpec(0, 2)))

    assert(findFirstNonCometOperator(aqeRead).isEmpty)
  }

  test("findFirstNonCometOperator follows ReusedExchangeExec to Comet and Spark exchanges") {
    val leaf = sparkLeafPlan
    val cometScan = cometScanOver(leaf)

    val cometShuffle = cometShuffleOver(cometScan)
    val reusedCometShuffle = ReusedExchangeExec(cometShuffle.output, cometShuffle)
    val reusedCometStage =
      ShuffleQueryStageExec(0, reusedCometShuffle, reusedCometShuffle.canonicalized)
    val reusedCometRead =
      AQEShuffleReadExec(reusedCometStage, Seq(CoalescedPartitionSpec(0, 2)))
    assert(findFirstNonCometOperator(CometColumnarToRowExec(reusedCometRead)).isEmpty)

    val cometBroadcast = cometBroadcastOver(cometScan)
    val reusedCometBroadcast = ReusedExchangeExec(cometBroadcast.output, cometBroadcast)
    val reusedBroadcastStage =
      BroadcastQueryStageExec(1, reusedCometBroadcast, reusedCometBroadcast.canonicalized)
    assert(findFirstNonCometOperator(reusedBroadcastStage).isEmpty)

    val sparkFilter = FilterExec(GreaterThan(leaf.output.head, Literal(0)), cometScan)
    val cometShuffleOverSpark = cometShuffleOver(sparkFilter)
    val reusedCometOverSpark =
      ReusedExchangeExec(cometShuffleOverSpark.output, cometShuffleOverSpark)
    val reusedMixedStage =
      ShuffleQueryStageExec(2, reusedCometOverSpark, reusedCometOverSpark.canonicalized)
    assert(findFirstNonCometOperator(reusedMixedStage).contains(sparkFilter))
    assert(findFirstNonCometOperator(reusedMixedStage, classOf[ReusedExchangeExec]).isEmpty)

    val sparkShuffle = ShuffleExchangeExec(HashPartitioning(leaf.output, 2), cometScan)
    val reusedSparkShuffle = ReusedExchangeExec(sparkShuffle.output, sparkShuffle)
    val reusedSparkStage =
      ShuffleQueryStageExec(3, reusedSparkShuffle, reusedSparkShuffle.canonicalized)
    val reusedSparkRead =
      AQEShuffleReadExec(reusedSparkStage, Seq(CoalescedPartitionSpec(0, 2)))
    assert(findFirstNonCometOperator(reusedSparkRead).contains(sparkShuffle))
    assert(findFirstNonCometOperator(reusedSparkRead, classOf[ReusedExchangeExec]).isEmpty)

    val sparkBroadcast = BroadcastExchangeExec(IdentityBroadcastMode, cometScan)
    val reusedSparkBroadcast = ReusedExchangeExec(sparkBroadcast.output, sparkBroadcast)
    val reusedSparkBroadcastStage =
      BroadcastQueryStageExec(4, reusedSparkBroadcast, reusedSparkBroadcast.canonicalized)
    assert(findFirstNonCometOperator(reusedSparkBroadcastStage).contains(sparkBroadcast))
    assert(
      findFirstNonCometOperator(reusedSparkBroadcastStage, classOf[ReusedExchangeExec]).isEmpty)
  }

  test("findFirstNonCometOperator descends through AdaptiveSparkPlanExec on finalized plans") {
    withSQLConf(
      CometConf.COMET_ENABLED.key -> "false",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
      val df = spark.range(100).selectExpr("id % 5 AS k", "id AS v").groupBy("k").sum("v")
      df.collect()
      val executed = df.queryExecution.executedPlan
      assert(executed.isInstanceOf[AdaptiveSparkPlanExec])
      assert(executed.asInstanceOf[AdaptiveSparkPlanExec].isFinalPlan)

      val firstNonComet = findFirstNonCometOperator(executed)
      assert(firstNonComet.isDefined)
      assert(!firstNonComet.get.isInstanceOf[AdaptiveSparkPlanExec])
      assert(!firstNonComet.get.isInstanceOf[QueryStageExec])
      assert(!firstNonComet.get.isInstanceOf[AQEShuffleReadExec])
    }
  }
}
