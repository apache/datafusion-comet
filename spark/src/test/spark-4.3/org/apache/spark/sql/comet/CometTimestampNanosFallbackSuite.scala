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

import java.util.concurrent.atomic.AtomicReference

import scala.collection.mutable.ListBuffer

import org.apache.spark.{CometListenerBusUtils, SparkConf}
import org.apache.spark.api.python.{PythonAccumulatorV2, PythonBroadcast, PythonEvalType, PythonFunction}
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.CometTestBase
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, Cast, ExprId, Literal, PythonUDF}
import org.apache.spark.sql.comet.execution.arrow.ArrowCachedBatchSerializer
import org.apache.spark.sql.comet.execution.shuffle.CometShuffleExchangeExec
import org.apache.spark.sql.execution.{ColumnarToRowExec, LeafExecNode, QueryExecution, SparkPlan}
import org.apache.spark.sql.execution.columnar.CometInMemoryRelationHelper
import org.apache.spark.sql.execution.python.MapInArrowExec
import org.apache.spark.sql.functions.{broadcast, col}
import org.apache.spark.sql.types.{ArrayType, DataType, LongType, MapType, NullType, StringType, StructField, StructType, TimestampLTZNanosType, TimestampNTZNanosType, TimestampNTZType}
import org.apache.spark.sql.util.QueryExecutionListener
import org.apache.spark.sql.vectorized.ColumnarBatch

import org.apache.comet.{CometConf, ExtendedExplainInfo}
import org.apache.comet.expressions.CometCast
import org.apache.comet.rules.EliminateRedundantTransitions
import org.apache.comet.serde.Unsupported
import org.apache.comet.serde.operator.NativeWriteUtils

private case class StubCometNanosLeaf(override val output: Seq[Attribute])
    extends LeafExecNode
    with CometPlan {
  override def supportsColumnar: Boolean = true
  override protected def doExecute(): RDD[InternalRow] =
    throw new UnsupportedOperationException
  override protected def doExecuteColumnar(): RDD[ColumnarBatch] =
    throw new UnsupportedOperationException
}

/** Verifies clean Spark fallback for Spark 4.3 nanosecond timestamp types across Comet paths. */
class CometTimestampNanosFallbackSuite extends CometTestBase {

  private val nanosConf = "spark.sql.timestampNanosTypes.enabled"

  override protected def beforeAll(): Unit = {
    CometInMemoryRelationHelper.clearSerializer()
    super.beforeAll()
  }

  override protected def afterAll(): Unit = {
    try {
      super.afterAll()
    } finally {
      CometInMemoryRelationHelper.clearSerializer()
    }
  }

  override protected def sparkConf: SparkConf = super.sparkConf
    .set("spark.sql.cache.serializer", classOf[ArrowCachedBatchSerializer].getName)

  private def stubPythonUDF(
      input: Seq[AttributeReference],
      output: Seq[AttributeReference]): PythonUDF = {
    val pyFunc = new PythonFunction {
      override val command: Seq[Byte] = Seq.empty[Byte]
      override val envVars: java.util.Map[String, String] =
        new java.util.HashMap[String, String]()
      override val pythonIncludes: java.util.List[String] =
        java.util.Collections.emptyList[String]()
      override val pythonExec: String = "python3"
      override val pythonVer: String = "3"
      override val broadcastVars: java.util.List[Broadcast[PythonBroadcast]] =
        java.util.Collections.emptyList[Broadcast[PythonBroadcast]]()
      override val accumulator: PythonAccumulatorV2 = null
    }
    PythonUDF(
      name = "test_nanos_udf",
      func = pyFunc,
      dataType = StructType(output.map(attr => StructField(attr.name, attr.dataType))),
      children = input,
      evalType = PythonEvalType.SQL_MAP_ARROW_ITER_UDF,
      udfDeterministic = true)
  }

  private def captureWritePlan(writeOp: => Unit): SparkPlan = {
    val captured = new AtomicReference[QueryExecution]()
    val listener = new QueryExecutionListener {
      override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit = {
        if (funcName == "save" || funcName.contains("command")) {
          captured.set(qe)
        }
      }
      override def onFailure(
          funcName: String,
          qe: QueryExecution,
          exception: Exception): Unit = {}
    }
    CometListenerBusUtils.waitUntilEmpty(spark.sparkContext)
    spark.listenerManager.register(listener)
    try {
      writeOp
      CometListenerBusUtils.waitUntilEmpty(spark.sparkContext)
      Option(captured.get())
        .map(qe => stripAQEPlan(qe.executedPlan))
        .getOrElse(fail("Expected QueryExecutionListener to capture the write plan"))
    } finally {
      spark.listenerManager.unregister(listener)
    }
  }

  test(
    "Parquet scan, write, local scan, broadcast, shuffle, and casts with nanos fall back cleanly") {
    withSQLConf(
      nanosConf -> "true",
      CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
      CometConf.COMET_SHUFFLE_MODE.key -> "auto",
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_NATIVE_PARQUET_WRITE_ENABLED.key -> "true",
      CometConf.COMET_OPERATOR_WRITE_FILES_ALLOW_INCOMPAT.key -> "true") {
      withTempPath { path =>
        val writeDf = sql("""
            |SELECT
            |  1 AS id,
            |  CAST('2024-01-01 00:00:00.123456001' AS TIMESTAMP_NTZ(9)) AS ntz9,
            |  CAST('2024-01-01 00:00:00.123456001Z' AS TIMESTAMP_LTZ(9)) AS ltz9,
            |  CAST('2024-01-01 00:00:00.1234561' AS TIMESTAMP_NTZ(7)) AS ntz7,
            |  struct(CAST('2024-01-01 00:00:00.123456001' AS TIMESTAMP_NTZ(9)) AS nested) AS st,
            |  array(CAST('2024-01-01 00:00:00.123456001Z' AS TIMESTAMP_LTZ(9))) AS arr
            |UNION ALL
            |SELECT
            |  2 AS id,
            |  CAST('2024-01-01 00:00:00.123456999' AS TIMESTAMP_NTZ(9)) AS ntz9,
            |  CAST('2024-01-01 00:00:00.123456999Z' AS TIMESTAMP_LTZ(9)) AS ltz9,
            |  NULL AS ntz7,
            |  NULL AS st,
            |  NULL AS arr
          """.stripMargin)
        // Native Parquet write (with allowIncompatible enabled) must fall back due to nanos types
        // rather than operator enablement or throwing at execution time.
        val writePlan = captureWritePlan(writeDf.write.parquet(path.getCanonicalPath))
        assert(
          collect(writePlan) {
            case w: CometWriteFilesExec => w
            case w: CometNativeWriteExec => w
          }.isEmpty,
          writePlan)
        val writeReasons = new ExtendedExplainInfo().getFallbackReasons(writePlan)
        assert(
          writeReasons.exists(_.contains("TimestampNTZNanosType")),
          s"expected TimestampNTZNanosType fallback reason on write, got: $writeReasons")
        assert(
          !writeReasons.exists(_.contains("allowIncompatible")),
          s"write fell back due to allowIncompatible rather than nanos: $writeReasons")
        // Also verify NativeWriteUtils.buildFfiScan rejects nanos directly even on a native child.
        assert(
          NativeWriteUtils
            .buildFfiScan(
              StubCometNanosLeaf(
                Seq(AttributeReference("ts", TimestampNTZNanosType(9))(ExprId(1L)))),
              0)
            .isEmpty)

        withParquetTable(path.getCanonicalPath, "nanos_tbl") {
          // Scan + filter + projection must match sub-microsecond values and record fallback.
          val scanDf =
            sql("SELECT id, ntz9, ltz9, ntz7, st, arr FROM nanos_tbl WHERE id > 0 ORDER BY id")
          val (_, scanPlan) = checkSparkAnswerAndFallbackReason(scanDf, "TimestampNTZNanosType")
          assert(collect(scanPlan) { case p: CometPlan => p }.isEmpty, scanPlan)

          // Repartition (shuffle) must fall back cleanly with an unsupported-type reason.
          val shuffleDf = sql("SELECT id, ntz9, ltz9 FROM nanos_tbl").repartition(2, col("id"))
          val (_, shufflePlan) =
            checkSparkAnswerAndFallbackReason(shuffleDf, "TimestampNTZNanosType")
          assert(
            collect(shufflePlan) { case s: CometShuffleExchangeExec => s }.isEmpty,
            shufflePlan)

          // Broadcast exchange over a nanos column must fall back cleanly.
          val broadcastDf = sql("SELECT id, ntz9 FROM nanos_tbl")
            .as("l")
            .join(
              broadcast(sql("SELECT id, ltz9 FROM nanos_tbl")).as("r"),
              col("l.id") === col("r.id"))
          val (_, broadcastPlan) =
            checkSparkAnswerAndFallbackReason(broadcastDf, "TimestampLTZNanosType")
          assert(
            collect(broadcastPlan) { case b: CometBroadcastExchangeExec =>
              b
            }.isEmpty,
            broadcastPlan)

          // Casts to/from nanosecond timestamps (column and literal) must match Spark.
          val colCastDf = sql(
            "SELECT CAST(ntz9 AS STRING), CAST(ltz9 AS TIMESTAMP), CAST(id AS INT) " +
              "FROM nanos_tbl ORDER BY id")
          checkSparkAnswerAndFallbackReason(colCastDf, "TimestampNTZNanosType")

          val litCastDf = sql(
            "SELECT CAST('2024-01-01 00:00:00.123456789' AS TIMESTAMP_NTZ(9)), " +
              "CAST('2024-01-01 00:00:00.123456789Z' AS TIMESTAMP_LTZ(9))")
          checkSparkAnswerAndFallbackReason(litCastDf, "TimestampNTZNanosType")
        }
      }

      // LocalTableScanExec with a nanosecond timestamp must fall back cleanly.
      val localScanDf = sql(
        "SELECT * FROM VALUES " +
          "(1, CAST('2024-01-01 00:00:00.123456789' AS TIMESTAMP_NTZ(9))) AS t(id, ts)")
      val (_, localScanPlan) =
        checkSparkAnswerAndFallbackReason(localScanDf, "TimestampNTZNanosType")
      assert(
        collect(localScanPlan) { case l: CometLocalTableScanExec => l }.isEmpty,
        localScanPlan)

      // CometCast.getSupportLevel must report Unsupported for top-level and nested nanos literal
      // casts.
      val literalCast = Cast(Literal("2024-01-01 00:00:00.123456789"), TimestampNTZNanosType(9))
      assert(CometCast.getSupportLevel(literalCast).isInstanceOf[Unsupported])
      val nestedLiteralCast = Cast(
        Literal.create(Seq("2024-01-01 00:00:00.123456789"), ArrayType(StringType)),
        ArrayType(TimestampNTZNanosType(9)))
      assert(CometCast.getSupportLevel(nestedLiteralCast).isInstanceOf[Unsupported])

      // CometSparkToColumnarExec must reject top-level and nested nanos schemas.
      for (dt <- Seq(
          TimestampNTZNanosType(9),
          TimestampLTZNanosType(9),
          TimestampNTZNanosType(7),
          StructType(Seq(StructField("f", TimestampNTZNanosType(9)))),
          ArrayType(TimestampLTZNanosType(9)),
          MapType(StringType, TimestampNTZNanosType(9)))) {
        assert(
          !CometSparkToColumnarExec
            .isSchemaSupported(StructType(Seq(StructField("c", dt))), new ListBuffer[String]()))
      }
    }
  }

  test("identity and null casts cannot bypass nanosecond timestamp checks") {
    val nanos = TimestampNTZNanosType(9)
    for ((from, to) <- Seq(
        nanos -> nanos,
        NullType -> nanos,
        ArrayType(NullType) -> ArrayType(TimestampLTZNanosType(9)))) {
      val cast = Cast(AttributeReference("ts", from)(), to, Some("UTC"))
      assert(CometCast.getSupportLevel(cast).isInstanceOf[Unsupported], cast)
    }
  }

  test("columnar-to-row conversion falls back for top-level and nested nanos timestamps") {
    def rewrite(dt: DataType): SparkPlan = {
      val child = StubCometNanosLeaf(Seq(AttributeReference("ts", dt)()))
      EliminateRedundantTransitions(spark).apply(ColumnarToRowExec(child))
    }
    for (dt <- Seq(TimestampNTZNanosType(9), ArrayType(TimestampLTZNanosType(9)))) {
      val plan = rewrite(dt)
      assert(plan.isInstanceOf[ColumnarToRowExec], plan)
      val reasons = new ExtendedExplainInfo().getFallbackReasons(plan)
      assert(
        reasons.exists(
          _.contains("columnar-to-row conversion does not support nanosecond timestamp types")),
        reasons)
    }
    assert(rewrite(TimestampNTZType).isInstanceOf[CometColumnarToRowExec])
  }

  test("ArrowCachedBatchSerializer delegates tables containing nanosecond timestamps cleanly") {
    withSQLConf(nanosConf -> "true", CometConf.COMET_EXEC_IN_MEMORY_CACHE_ENABLED.key -> "true") {
      val df = sql("""
          |SELECT
          |  1 AS id,
          |  CAST('2024-01-01 00:00:00.123456789' AS TIMESTAMP_NTZ(9)) AS ntz9
        """.stripMargin).cache()
      try {
        checkSparkAnswer(df)
        checkSparkAnswer(df.select("id"))
      } finally {
        df.unpersist(blocking = true)
      }
    }
  }

  test("EliminateRedundantTransitions rejects MapInArrowExec with nanosecond timestamp schemas") {
    val plain = Seq(AttributeReference("id", LongType)(ExprId(1L)))
    val ntzMicro = Seq(AttributeReference("ts", TimestampNTZType)(ExprId(2L)))
    val ntzNanos = Seq(AttributeReference("ts", TimestampNTZNanosType(9))(ExprId(3L)))
    val nestedLtzNanos =
      Seq(AttributeReference("arr", ArrayType(TimestampLTZNanosType(9)))(ExprId(4L)))

    withSQLConf(CometConf.COMET_PYARROW_UDF_ENABLED.key -> "true") {
      for ((input, output) <- Seq(
          plain -> ntzNanos,
          plain -> nestedLtzNanos,
          ntzNanos -> plain)) {
        val plan = MapInArrowExec(
          stubPythonUDF(input, output),
          output,
          ColumnarToRowExec(StubCometNanosLeaf(input)),
          isBarrier = false,
          profile = None)
        val rewritten = EliminateRedundantTransitions(spark).apply(plan)
        assert(
          !rewritten.exists(_.isInstanceOf[CometMapInBatchExec]),
          s"unexpected CometMapInBatchExec for nanos schema:\n$rewritten")
        val reasons = new ExtendedExplainInfo().getFallbackReasons(rewritten)
        assert(
          reasons.exists(_.contains("nanosecond timestamp")),
          s"expected nanosecond timestamp fallback reason, got: $reasons")
      }

      // Control: ordinary microsecond TimestampNTZType still converts to CometMapInBatchExec.
      val control = MapInArrowExec(
        stubPythonUDF(plain, ntzMicro),
        ntzMicro,
        ColumnarToRowExec(StubCometNanosLeaf(plain)),
        isBarrier = false,
        profile = None)
      val rewrittenControl = EliminateRedundantTransitions(spark).apply(control)
      assert(
        rewrittenControl.exists(_.isInstanceOf[CometMapInBatchExec]),
        s"expected CometMapInBatchExec for microsecond TimestampNTZType:\n$rewrittenControl")
    }
  }
}
