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

import org.apache.spark.SparkEnv
import org.apache.spark.sql.CometTestBase
import org.apache.spark.sql.catalyst.expressions.AttributeReference
import org.apache.spark.sql.catalyst.plans.physical.HashPartitioning
import org.apache.spark.sql.comet.{CometNativeScanExec, CometRangeExec}
import org.apache.spark.sql.comet.execution.shuffle.{CometShuffleExchangeExec, CometShuffleManager}
import org.apache.spark.sql.comet.shims.ShimBlockingShuffleManager
import org.apache.spark.sql.connector.read.{InputPartition, PartitionReaderFactory, Scan}
import org.apache.spark.sql.connector.read.streaming.{MicroBatchStream, Offset, PartitionOffset, SupportsRealTimeMode}
import org.apache.spark.sql.execution.RangeExec
import org.apache.spark.sql.execution.datasources.v2.RealTimeStreamScanExec
import org.apache.spark.sql.execution.exchange.{ENSURE_REQUIREMENTS, ShuffleExchangeExec}
import org.apache.spark.sql.types.{LongType, StructType}

import org.apache.comet.{CometConf, CometSparkSessionExtensions, ExtendedExplainInfo}
import org.apache.comet.rules.CometExecRule
import org.apache.comet.shims.ShimCometStreaming

/** Spark 4.3 blocking vs pipelined shuffle manager and Real-Time Mode streaming guards. */
class CometPipelinedShuffle4_3Suite extends CometTestBase {

  private class StubRealTimeStream extends MicroBatchStream with SupportsRealTimeMode {
    override def latestOffset(): Offset = null
    override def planInputPartitions(start: Offset, end: Offset): Array[InputPartition] =
      Array.empty
    override def planInputPartitions(start: Offset): Array[InputPartition] = Array.empty
    override def mergeOffsets(offsets: Array[PartitionOffset]): Offset = null
    override def createReaderFactory(): PartitionReaderFactory = null
    override def initialOffset(): Offset = null
    override def deserializeOffset(json: String): Offset = null
    override def commit(end: Offset): Unit = ()
    override def stop(): Unit = ()
  }

  private class StubScan extends Scan {
    override def readSchema(): StructType = new StructType().add("id", LongType)
  }

  test("ShimBlockingShuffleManager returns active CometShuffleManager on Spark 4.3") {
    val manager = ShimBlockingShuffleManager.blockingShuffleManager(SparkEnv.get)
    assert(manager.isInstanceOf[CometShuffleManager])
    assert(CometSparkSessionExtensions.isCometShuffleManagerEnabled)
  }

  test("RealTimeStreamScanExec plan bypasses Comet before Spark marks pipelined shuffles") {
    val output = Seq(AttributeReference("id", LongType)())
    val rtmScan = RealTimeStreamScanExec(
      output = output,
      scan = new StubScan,
      stream = new StubRealTimeStream,
      start = null,
      batchDurationMs = 1000L)
    val unmarkedExchange = ShuffleExchangeExec(
      HashPartitioning(output, 4),
      rtmScan,
      ENSURE_REQUIREMENTS,
      advisoryPartitionSize = None,
      pipelined = false)

    assert(ShimCometStreaming.isStreamingPlan(unmarkedExchange))

    withSQLConf(
      CometConf.COMET_ENABLED.key -> "true",
      CometConf.COMET_EXEC_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_MODE.key -> "auto",
      CometConf.COMET_CONVERT_FROM_SHUFFLE_INPUT_ENABLED.key -> "true") {
      val rewritten = CometExecRule(spark)(unmarkedExchange)
      assert(
        rewritten.isInstanceOf[ShuffleExchangeExec],
        s"RTM exchange must remain a Spark ShuffleExchangeExec so Spark can mark it pipelined:\n$rewritten")
      assert(!rewritten.exists(_.isInstanceOf[CometShuffleExchangeExec]), rewritten.treeString)
    }
  }

  test("pre-marked pipelined ShuffleExchangeExec falls back for both native and row children") {
    withParquetTable(Seq((1L, "a"), (2L, "b")), "pipelined_tbl") {
      withSQLConf(
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
        CometConf.COMET_SHUFFLE_MODE.key -> "auto",
        CometConf.COMET_CONVERT_FROM_SHUFFLE_INPUT_ENABLED.key -> "true") {
        val nativeScan =
          stripAQEPlan(sql("SELECT * FROM pipelined_tbl").queryExecution.executedPlan)
            .collectFirst { case s: CometNativeScanExec => s }
            .getOrElse(fail("Expected a CometNativeScanExec"))
        val rowChild = RangeExec(org.apache.spark.sql.catalyst.plans.logical.Range(0, 10, 1, 2))

        for (child <- Seq(nativeScan, rowChild)) {
          val pipelined = ShuffleExchangeExec(
            HashPartitioning(Seq(child.output.head), 2),
            child,
            ENSURE_REQUIREMENTS,
            advisoryPartitionSize = None,
            pipelined = true)
          assert(ShimBlockingShuffleManager.isPipelinedShuffle(pipelined))
          assert(CometShuffleExchangeExec.shuffleSupported(pipelined).isEmpty)
          assert(!CometShuffleExchangeExec.convertsInputForNativeShuffle(pipelined))

          val rewritten = CometExecRule(spark)(
            ShuffleExchangeExec(
              HashPartitioning(Seq(child.output.head), 2),
              child,
              ENSURE_REQUIREMENTS,
              advisoryPartitionSize = None,
              pipelined = true))
          rewritten match {
            case ex: ShuffleExchangeExec =>
              assert(ex.pipelined, s"pipelined flag was lost:\n$ex")
              val reasons = new ExtendedExplainInfo().getFallbackReasons(ex)
              assert(
                reasons.exists(_.contains("Pipelined shuffle is not supported")),
                s"Unexpected fallback reasons: $reasons")
            case other =>
              fail(s"Expected Spark ShuffleExchangeExec for pipelined exchange, got:\n$other")
          }

          // Control: an unmarked copy of the same exchange converts to CometShuffleExchangeExec.
          val blocking = ShuffleExchangeExec(
            HashPartitioning(Seq(child.output.head), 2),
            child,
            ENSURE_REQUIREMENTS,
            advisoryPartitionSize = None,
            pipelined = false)
          assert(!ShimBlockingShuffleManager.isPipelinedShuffle(blocking))
          assert(CometShuffleExchangeExec.shuffleSupported(blocking).isDefined)
        }
      }

      // Shuffle-only mode (COMET_EXEC_ENABLED=false, COMET_SHUFFLE_ENABLED=true) must also reject.
      withSQLConf(
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "false",
        CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
        CometConf.COMET_SHUFFLE_MODE.key -> "jvm",
        CometConf.COMET_EXEC_RANGE_ENABLED.key -> "false") {
        val rowChild = RangeExec(org.apache.spark.sql.catalyst.plans.logical.Range(0, 10, 1, 2))
        val pipelined = ShuffleExchangeExec(
          HashPartitioning(Seq(rowChild.output.head), 2),
          rowChild,
          ENSURE_REQUIREMENTS,
          advisoryPartitionSize = None,
          pipelined = true)
        val rewritten = CometExecRule(spark)(pipelined)
        assert(rewritten.isInstanceOf[ShuffleExchangeExec], rewritten.treeString)
        assert(!rewritten.exists(_.isInstanceOf[CometRangeExec]), rewritten.treeString)
      }
    }
  }
}
