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

import java.io.ByteArrayInputStream
import java.util.{Arrays, ServiceLoader}

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.{BigIntVector, IntVector, SmallIntVector, TinyIntVector}
import org.apache.arrow.vector.ipc.ArrowStreamReader
import org.apache.spark.SparkEnv
import org.apache.spark.internal.Logging
import org.apache.spark.io.CompressionCodec
import org.apache.spark.sql.catalyst.expressions.{Attribute, Coalesce, Expression, Literal, Multiply}
import org.apache.spark.sql.catalyst.expressions.aggregate.{Partial, Sum}
import org.apache.spark.sql.catalyst.optimizer.{BuildLeft, BuildRight}
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.execution.{FileSourceScanExec, RangeExec, SparkPlan}
import org.apache.spark.sql.execution.adaptive.BroadcastQueryStageExec
import org.apache.spark.sql.types.{ByteType, Decimal, DecimalType, IntegerType, LongType, ShortType}

import org.apache.comet.CometConf
import org.apache.comet.serde.OperatorOuterClass.Operator
import org.apache.comet.util.ClassLoaders

/**
 * Decide once on the driver for the entire partial aggregation. Changing map flush boundaries can
 * change overflow even when every individual map is safe. For each SUM, bound the sum of the
 * absolute unscaled inputs before allowing any regrouping. The native matcher also requires a
 * distinct grouping ID per level, so one source row contributes at most once to a given group.
 */
private[comet] object RollupSafety extends Logging {
  def certify(child: CometNativeExec, orderedLimit: Int): Operator = {
    val op = child.nativeOp
    if (!op.hasHashAgg ||
      !CometConf.COMET_EXEC_AGGREGATE_HIERARCHICAL_ROLLUP_ENABLED.get(child.conf)) {
      return op
    }
    try {
      val bound = child match {
        case agg: CometHashAggregateExec if agg.child.isInstanceOf[CometExpandExec] =>
          val input = agg.child.asInstanceOf[CometExpandExec].child
          val limit = agg.aggregateExpressions.map { a =>
            if (a.mode != Partial || a.filter.isDefined || a.isDistinct || !a.deterministic) {
              None
            } else {
              a.aggregateFunction match {
                case s: Sum =>
                  (s.child.dataType, s.dataType) match {
                    case (arg: DecimalType, result: DecimalType) if arg.scale == result.scale =>
                      Some((maxValue(result) / magnitude(s.child, arg).max(1)))
                    case _ => None
                  }
                case _ => None
              }
            }
          }
          if (limit.isEmpty || limit.exists(_.isEmpty)) None
          else rows(input).map(n => (n, limit.flatten.min))
        case _ => None
      }
      val safe = bound.exists { case (n, limit) => n >= 0 && n <= limit }
      if (safe) {
        op.toBuilder
          .setHashAgg(
            op.getHashAgg.toBuilder
              .setRollupSumSafe(true)
              .setRollupPruneLimit(orderedLimit)
              .setRollupDeferStrings(
                orderedLimit > 0 && CometConf.COMET_EXEC_AGGREGATE_ROLLUP_DEFER_STRINGS
                  .get(child.conf)))
          .build()
      } else op
    } catch {
      // Missing optional dependencies, discovery errors and failed proofs disable the rewrite.
      case e @ (_: LinkageError | NonFatal(_)) =>
        logWarning(s"RollupSafety unavailable: ${e.toString.take(240)}")
        op
    }
  }

  private def maxValue(t: DecimalType): BigInt = BigInt(10).pow(t.precision) - 1

  // Spark reserves a carry digit for multiplication. When there is no rounding, the
  // two operand precisions provide a tighter upper bound than the output precision.
  private def magnitude(e: Expression, t: DecimalType): BigInt = e match {
    case _ if e.dataType != t => maxValue(t)
    case c: Coalesce if c.children.nonEmpty => c.children.map(magnitude(_, t)).max
    case l: Literal if l.value == null => BigInt(0)
    case l: Literal if l.value.isInstanceOf[Decimal] =>
      BigInt(l.value.asInstanceOf[Decimal].toJavaBigDecimal.unscaledValue).abs
    case m: Multiply =>
      (m.left.dataType, m.right.dataType) match {
        case (a: DecimalType, b: DecimalType) if a.scale + b.scale == t.scale =>
          maxValue(a) * maxValue(b)
        case _ => maxValue(t)
      }
    case _ => maxValue(t)
  }

  private def rows(p: SparkPlan): Option[BigInt] = p match {
    case r: CometRangeExec => Some(r.originalPlan.numElements)
    case r: RangeExec => Some(r.numElements)
    case c: CometSparkToColumnarExec => rows(c.child)
    case f: CometFilterExec => rows(f.child)
    case p: CometProjectExec => rows(p.child)
    case f: FileSourceScanExec => scanRows(f)
    case j: CometBroadcastHashJoinExec
        if j.joinType == Inner && !j.isNullAwareAntiJoin &&
          j.leftKeys.size == 1 && j.rightKeys.size == 1 &&
          j.leftKeys.head.dataType == j.rightKeys.head.dataType =>
      val (input, build, key) = j.buildSide match {
        case BuildLeft => (j.right, j.left, j.leftKeys.head)
        case BuildRight => (j.left, j.right, j.rightKeys.head)
      }
      for {
        count <- rows(input)
        factor <- multiplicity(build, key)
      } yield count * factor
    case _ => None
  }

  // Resolve providers through the driver context loader, including --jars. Exhaust discovery
  // inside certify's error handler so a broken provider cannot leave a partial decision.
  private def scanRows(scan: FileSourceScanExec): Option[BigInt] = {
    val loader = ClassLoaders.contextOrDefault(getClass.getClassLoader)
    ServiceLoader
      .load(classOf[ScanRowUpperBound], loader)
      .iterator()
      .asScala
      .flatMap(_.upperBound(scan))
      .take(2)
      .toList match {
      case List(n) if n >= 0 => Some(n)
      case _ => None
    }
  }

  // Only completed native broadcasts with a directly bound integral key qualify.
  // Count all occurrences, including duplicates spanning Arrow batches or streams.
  private def multiplicity(build: SparkPlan, key: Expression): Option[Int] = {
    val stage = build match {
      case b: BroadcastQueryStageExec if b.isMaterialized => b
      case _ => return None
    }
    val exchange = stage.broadcast match {
      case c: CometBroadcastExchangeExec => c
      case _ => return None
    }
    val ordinal = key match {
      case a: Attribute if stage.output.count(_.exprId == a.exprId) == 1 =>
        stage.output.indexWhere(_.exprId == a.exprId)
      case _ => return None
    }
    if (stage.output(ordinal).dataType != key.dataType ||
      exchange.output(ordinal).dataType != key.dataType) {
      return None
    }
    val count = exchange.metrics("numOutputRows").value
    val bytes = exchange.metrics("dataSize").value
    if (count <= 0 || count > 1000000 || bytes <= 0 || bytes > 64L * 1024 * 1024) return None
    val completed = exchange.completionFuture.value.flatMap(_.toOption)
    if (completed.isEmpty) return None
    val chunks = completed.get.value.asInstanceOf[CometBroadcastValue].chunks
    if (chunks.length > 8192 || chunks.iterator.map(_.size).sum != bytes) return None
    val keys = new Array[Long](count.toInt)
    val codec = CompressionCodec.createCodec(SparkEnv.get.conf)
    var remaining = 128 * 1024 * 1024
    val allocator = new RootAllocator(remaining.toLong)
    var seen = 0
    var used = 0
    try {
      var i = 0
      while (i < chunks.length) {
        val stream = codec.compressedInputStream(chunks(i).toInputStream())
        val data =
          try stream.readNBytes(remaining + 1)
          finally stream.close()
        if (data.length > remaining) return None
        remaining -= data.length
        val reader = new ArrowStreamReader(new ByteArrayInputStream(data), allocator)
        try {
          val root = reader.getVectorSchemaRoot
          val vector = root.getVector(ordinal)
          if (!reader.getDictionaryVectors.isEmpty || vector.getField.getDictionary != null) {
            return None
          }
          (key.dataType, vector) match {
            case (ByteType, _: TinyIntVector) | (ShortType, _: SmallIntVector) |
                (IntegerType, _: IntVector) | (LongType, _: BigIntVector) =>
            case _ => return None
          }
          while (reader.loadNextBatch()) {
            val n = root.getRowCount
            if (n < 0 || n > count - seen || vector.getValueCount != n) return None
            seen += n
            var r = 0
            while (r < n) {
              if (!vector.isNull(r)) {
                keys(used) = vector.getObject(r).asInstanceOf[Number].longValue()
                used += 1
              }
              r += 1
            }
          }
        } finally reader.close()
        i += 1
      }
    } finally allocator.close()
    if (seen != count) return None
    Arrays.sort(keys, 0, used)
    var max = 1
    var n = 1
    var i = 1
    while (i < used) {
      n = if (keys(i) == keys(i - 1)) n + 1 else 1
      max = math.max(n, max)
      i += 1
    }
    Some(max)
  }
}
