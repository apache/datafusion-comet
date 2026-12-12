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

import scala.jdk.CollectionConverters._

import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, AttributeSet, Cast, CumeDist, CurrentRow, DenseRank, Divide, Expression, FrameType, Lag, Lead, Literal, MakeDecimal, NamedExpression, NthValue, NTile, PercentRank, RangeFrame, Rank, RowFrame, RowNumber, SortOrder, SpecialFrameBoundary, SpecifiedWindowFrame, UnboundedFollowing, UnboundedPreceding, UnscaledValue, WindowExpression}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Average, Complete, Count, First, Last, Max, Min, Sum}
import org.apache.spark.sql.catalyst.plans.physical.Partitioning
import org.apache.spark.sql.catalyst.util.DateTimeConstants.MICROS_PER_DAY
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.execution.window.WindowExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, DataType, DateType, DayTimeIntervalType, Decimal, DecimalType, DoubleType, LongType, MapType, NumericType, StructType, TimestampNTZType, TimestampType}

import com.google.common.base.Objects

import org.apache.comet.{CometConf, ConfigEntry}
import org.apache.comet.CometSparkSessionExtensions.withFallbackReason
import org.apache.comet.serde.{AggSerde, CometOperatorSerde, CometSortOrder, LiteralOuterClass, OperatorOuterClass}
import org.apache.comet.serde.OperatorOuterClass.Operator
import org.apache.comet.serde.QueryPlanSerde.{aggExprToProto, exprToProto, hasNonDefaultStringCollation, liftFallbackReasons, scalarFunctionExprToProto, serializeDataType}

object CometWindowExec extends CometOperatorSerde[WindowExec] {

  override def enabledConfig: Option[ConfigEntry[Boolean]] = Some(
    CometConf.COMET_EXEC_WINDOW_ENABLED)

  override def convert(
      op: WindowExec,
      builder: Operator.Builder,
      childOp: OperatorOuterClass.Operator*): Option[OperatorOuterClass.Operator] = {
    val output = op.child.output

    val winExprs: Seq[WindowExpressionInfo] = op.windowExpression.map { expr =>
      extractWindowExpression(expr).getOrElse {
        withFallbackReason(op, s"Unsupported window expression: $expr")
        return None
      }
    }

    if (winExprs.length != op.windowExpression.length) {
      withFallbackReason(op, "Unsupported window expression(s)")
      return None
    }

    val windowExprProto = winExprs.map(windowExprToProto(_, output, op.conf))

    // `extractWindowExpression` rebuilds the tree for the decimal SUM / AVG shapes that Spark's
    // `DecimalAggregates` rule wraps, so for those the node `windowExprToProto` tags is a copy the
    // operator does not hold. Lift the reasons onto the operator's own expression, otherwise
    // `CometExecRule.rollUpFallbackReasons` - which walks `op.expressions` - never sees them and
    // strict mode reports the fallback as unexplained.
    op.windowExpression.zip(winExprs).zip(windowExprProto).foreach {
      case ((original, info), proto) =>
        if (proto.isEmpty && !original.exists(_ eq info.windowExpression)) {
          liftFallbackReasons(info.windowExpression, original)
        }
    }

    // Spark plans no sort below the window when its input already reports the order the window
    // needs. The native window relies on that order only when mayReportFalseOrder trusts it. A
    // window that runs in Spark over a doubted order gets its input sorted again by
    // CometExecRule, since Spark's window would trust that order too.
    val requiredOrdering = op.requiredChildOrdering.head
    val trustsInputOrder =
      SortOrder.orderingSatisfies(op.child.outputOrdering, requiredOrdering) &&
        !CometHashJoinExec.mayReportFalseInputOrder(op.child)

    // The native window finds partitions and peers by comparing keys byte by byte, so it would
    // tell apart collated strings that Spark treats as equal, as CometWindowGroupLimitExec notes.
    val collated = (op.partitionSpec ++ op.orderSpec.map(_.child))
      .filter(key => hasNonDefaultStringCollation(key.dataType))
    if (collated.nonEmpty) {
      withFallbackReason(
        op,
        collated
          .map(_.sql)
          .mkString("Window: non-default string collation on key(s): ", ", ", ""))
      return None
    }

    // Without partition keys the native window checks no order at all, so over a doubted order it
    // would compute over rows that may be out of order. With partition keys it rejects an input
    // whose order it cannot see.
    if (op.partitionSpec.isEmpty && op.orderSpec.nonEmpty && !trustsInputOrder) {
      withFallbackReason(
        op,
        "the order of the window's input, which Spark relies on, may be false")
      return None
    }

    val partitionExprs = op.partitionSpec.map(exprToProto(_, op.child.output))

    val sortOrders = op.orderSpec.map(exprToProto(_, op.child.output))

    if (windowExprProto.forall(_.isDefined) && partitionExprs.forall(_.isDefined)
      && sortOrders.forall(_.isDefined)) {
      // Rows from the JVM arrive through a ScanExec that declares no order. Send the partition
      // keys' order, the only one the native window checks, for the planner to declare (see
      // SortedInputExec).
      val inputSortOrders =
        if (op.partitionSpec.nonEmpty && trustsInputOrder) {
          val partitionKeys = requiredOrdering.take(op.partitionSpec.length)
          val orders = partitionKeys.flatMap(exprToProto(_, op.child.output))
          if (orders.length < partitionKeys.length) {
            withFallbackReason(
              op,
              "the order of the window's input, which Spark relies on, cannot be expressed " +
                "natively")
            return None
          }
          orders
        } else {
          Nil
        }

      val windowBuilder = OperatorOuterClass.Window.newBuilder()
      windowBuilder.addAllWindowExpr(windowExprProto.map(_.get).asJava)
      windowBuilder.addAllPartitionByList(partitionExprs.map(_.get).asJava)
      windowBuilder.addAllOrderByList(sortOrders.map(_.get).asJava)
      windowBuilder.addAllInputSortOrders(inputSortOrders.asJava)
      Some(builder.setWindow(windowBuilder).build())
    } else {
      // Whichever of the window / partition / order expressions failed has already recorded its
      // own reason; `CometExecRule.rollUpFallbackReasons` lifts it onto this operator.
      None
    }
  }

  private case class WindowExpressionInfo(
      windowExpression: WindowExpression,
      resultDataType: DataType)

  private def extractWindowExpression(expr: Expression): Option[WindowExpressionInfo] = {
    expr match {
      case Alias(child, _) =>
        extractWindowExpression(child)
      case w: WindowExpression =>
        Some(WindowExpressionInfo(w, w.dataType))
      case m @ MakeDecimal(child, _, _, _) =>
        for {
          info <- extractWindowExpression(child)
          rewritten <- restoreDecimalAggregateInput(info.windowExpression)
        } yield {
          info.copy(windowExpression = rewritten, resultDataType = m.dataType)
        }
      case c @ Cast(Divide(child, divisor, _), _: DecimalType, _, _) =>
        for {
          info <- extractWindowExpression(child)
          rewritten <- restoreDecimalAverageInput(info.windowExpression, divisor)
        } yield {
          info.copy(windowExpression = rewritten, resultDataType = c.dataType)
        }
      case _ =>
        None
    }
  }

  // Spark's DecimalAggregates rule wraps decimal SUM / AVG window aggregates
  // around UnscaledValue plus rescaling arithmetic. Comet's native decimal
  // aggregates expect the original decimal child, so restore that child only
  // for the exact wrapper shapes emitted by DecimalAggregates.
  private def restoreDecimalAggregateInput(
      windowExpr: WindowExpression): Option[WindowExpression] = {
    restoreDecimalSumInput(windowExpr).orElse(restoreDecimalAverageInput(windowExpr).map(_._1))
  }

  private def restoreDecimalAverageInput(
      windowExpr: WindowExpression,
      divisor: Expression): Option[WindowExpression] = {
    restoreDecimalAverageInput(windowExpr)
      .filter { case (_, scale) =>
        isExpectedDecimalAverageDivisor(divisor, scale)
      }
      .map(_._1)
  }

  private def restoreDecimalAverageInput(
      windowExpr: WindowExpression): Option[(WindowExpression, Int)] = {
    var scale: Option[Int] = None
    val rewritten = windowExpr
      .transform { case agg @ AggregateExpression(avg: Average, _, _, _, _) =>
        avg.child match {
          case UnscaledValue(child) =>
            child.dataType match {
              case dt: DecimalType =>
                scale = Some(dt.scale)
                agg.copy(aggregateFunction = avg.copy(child = child))
              case _ =>
                agg
            }
          case _ =>
            agg
        }
      }
      .asInstanceOf[WindowExpression]
    scale.map(rewritten -> _)
  }

  private def restoreDecimalSumInput(windowExpr: WindowExpression): Option[WindowExpression] = {
    var restored = false
    val rewritten = windowExpr
      .transform { case agg @ AggregateExpression(sum: Sum, _, _, _, _) =>
        sum.child match {
          case UnscaledValue(child) if child.dataType.isInstanceOf[DecimalType] =>
            restored = true
            agg.copy(aggregateFunction = sum.copy(child = child))
          case _ =>
            agg
        }
      }
      .asInstanceOf[WindowExpression]
    if (restored) {
      Some(rewritten)
    } else {
      None
    }
  }

  private def isExpectedDecimalAverageDivisor(divisor: Expression, scale: Int): Boolean = {
    val expected = BigDecimal(10).pow(scale)
    divisor match {
      case Literal(value: java.lang.Double, DoubleType) =>
        BigDecimal(value.toString) == expected
      case _ =>
        false
    }
  }

  /**
   * Whether a decimal AVG keeps its running sum at DecimalType.MAX_PRECISION, which Spark does
   * for input precision 28 and up. Spark's window buffer keeps that sum unbounded, while the
   * native AVG latches once the sum leaves the precision. DECIMAL(38,38) inputs 0.6, 0.6,
   * -0.6 therefore return NULL, or raise under ANSI, where Spark returns 0.2 over the whole
   * partition and for the last running frame.
   * https://github.com/apache/datafusion-comet/issues/5418
   */
  private def hasMaxPrecisionDecimalSum(avg: Average): Boolean = avg.sumDataType match {
    case decimal: DecimalType => decimal.precision == DecimalType.MAX_PRECISION
    case _ => false
  }

  private def windowExprToProto(
      windowExprInfo: WindowExpressionInfo,
      output: Seq[Attribute],
      conf: SQLConf): Option[OperatorOuterClass.WindowExpr] = {
    val windowExpr = windowExprInfo.windowExpression

    val aggregateExpressions: Array[AggregateExpression] = windowExpr.flatMap { expr =>
      expr match {
        // Spark 4.2 allows FILTER (WHERE ...) on a window aggregate. DataFusion window
        // expressions have no filter, and the aggregate proto's filter field is only honored by
        // the native aggregate operator, so serializing this window expression would silently
        // evaluate the aggregate over every row of the frame and produce wrong results.
        case agg: AggregateExpression if agg.filter.isDefined =>
          withFallbackReason(
            windowExpr,
            "window aggregate with a FILTER (WHERE ...) clause is not supported")
          None
        case agg: AggregateExpression =>
          agg.aggregateFunction match {
            case _: Count =>
              Some(agg)
            case min: Min =>
              if (AggSerde.minMaxDataTypeSupported(min.dataType)) {
                Some(agg)
              } else {
                withFallbackReason(windowExpr, s"datatype ${min.dataType} is not supported")
                None
              }
            case max: Max =>
              if (AggSerde.minMaxDataTypeSupported(max.dataType)) {
                Some(agg)
              } else {
                withFallbackReason(windowExpr, s"datatype ${max.dataType} is not supported")
                None
              }
            case s: Sum =>
              if (AggSerde.sumDataTypeSupported(s.dataType)) {
                Some(agg)
              } else {
                withFallbackReason(windowExpr, s"datatype ${s.dataType} is not supported")
                None
              }
            case a: Average =>
              if (!AggSerde.avgDataTypeSupported(a.dataType)) {
                withFallbackReason(windowExpr, s"datatype ${a.dataType} is not supported")
                None
              } else if (hasMaxPrecisionDecimalSum(a)) {
                withFallbackReason(
                  windowExpr,
                  "AVG on DECIMAL with precision 28 or more is not supported")
                None
              } else {
                Some(agg)
              }
            case _: First =>
              Some(agg)
            case _: Last =>
              Some(agg)
            case _ =>
              withFallbackReason(
                windowExpr,
                s"aggregate ${agg.aggregateFunction}" +
                  " is not supported for window function")
              None
          }
        case _ =>
          None
      }
    }.toArray

    // If the window function is itself an (unsupported) AggregateExpression the
    // filter above already recorded a specific reason on `windowExpr`. Short-circuit
    // here to avoid the fallthrough `exprToProto` path tagging an additional generic
    // "aggregateexpression is not supported" message.
    if (aggregateExpressions.isEmpty &&
      windowExpr.windowFunction.isInstanceOf[AggregateExpression]) {
      return None
    }

    val (aggExpr, builtinFunc, ignoreNulls) = if (aggregateExpressions.nonEmpty) {
      val modes = aggregateExpressions.map(_.mode).distinct
      assert(modes.size == 1 && modes.head == Complete)
      val agg = aggregateExpressions.head
      val ignoreNulls = agg.aggregateFunction match {
        case f: First => f.ignoreNulls
        case l: Last => l.ignoreNulls
        case _ => false
      }
      (aggExprToProto(agg, output, true, conf), None, ignoreNulls)
    } else {
      windowExpr.windowFunction match {
        case lag: Lag if !lag.default.isInstanceOf[Literal] =>
          // https://github.com/apache/datafusion-comet/issues/4268
          withFallbackReason(windowExpr, "Lag default value must be a literal")
          (None, None, false)
        case lag: Lag =>
          val inputExpr = exprToProto(lag.input, output)
          val offsetExpr = exprToProto(lag.inputOffset, output)
          val defaultExpr = exprToProto(lag.default, output)
          val func = scalarFunctionExprToProto("lag", inputExpr, offsetExpr, defaultExpr)
          (None, func, lag.ignoreNulls)
        case lead: Lead if !lead.default.isInstanceOf[Literal] =>
          // https://github.com/apache/datafusion-comet/issues/4268
          withFallbackReason(windowExpr, "Lead default value must be a literal")
          (None, None, false)
        case lead: Lead =>
          val inputExpr = exprToProto(lead.input, output)
          val offsetExpr = exprToProto(lead.offset, output)
          val defaultExpr = exprToProto(lead.default, output)
          val func = scalarFunctionExprToProto("lead", inputExpr, offsetExpr, defaultExpr)
          (None, func, lead.ignoreNulls)
        case _: RowNumber =>
          (None, scalarFunctionExprToProto("row_number"), false)
        case _: Rank =>
          (None, scalarFunctionExprToProto("rank"), false)
        case _: DenseRank =>
          (None, scalarFunctionExprToProto("dense_rank"), false)
        case _: PercentRank =>
          (None, scalarFunctionExprToProto("percent_rank"), false)
        case _: CumeDist =>
          (None, scalarFunctionExprToProto("cume_dist"), false)
        case nt: NTile =>
          val func = scalarFunctionExprToProto("ntile", exprToProto(nt.buckets, output))
          (None, func, false)
        case nv: NthValue =>
          val inputExpr = exprToProto(nv.input, output)

          val offsetExpr = nv.offset.eval() match {
            case n: Number =>
              exprToProto(Literal(n.longValue(), LongType), output)
            case _ =>
              withFallbackReason(
                windowExpr,
                s"Unsupported NTH_VALUE offset: ${nv.offset} (${nv.offset.dataType})")
              None
          }
          val func = scalarFunctionExprToProto("nth_value", inputExpr, offsetExpr)
          (None, func, nv.ignoreNulls)

        case other =>
          withFallbackReason(
            windowExpr,
            s"window function ${other.getClass.getSimpleName} is not supported")
          (None, None, false)
      }
    }

    if (aggExpr.isEmpty && builtinFunc.isEmpty) {
      return None
    }

    val f = windowExpr.windowSpec.frameSpecification

    // SUM / AVG over a DECIMAL with a sliding frame (lower bound other than
    // UNBOUNDED PRECEDING) routes to DataFusion's built-in sum / avg, whose
    // accumulators wrap on overflow instead of returning Spark's NULL. Only
    // the ever-expanding path uses Comet's overflow-aware SumDecimal /
    // AvgDecimal UDAFs, so on overflow the sliding case produces a wrapped,
    // out-of-range value rather than NULL. Whether the running value overflows
    // can't be known at plan time, so fall back to Spark for the whole sliding
    // decimal case, mirroring the RANGE-frame fallbacks below.
    // https://github.com/apache/datafusion-comet/issues/4729
    val isEverExpanding = f match {
      case SpecifiedWindowFrame(_, UnboundedPreceding, _) => true
      case _: SpecifiedWindowFrame => false
      case _ => true
    }
    if (!isEverExpanding) {
      windowExpr.windowFunction match {
        case agg: AggregateExpression =>
          agg.aggregateFunction match {
            case s: Sum if s.dataType.isInstanceOf[DecimalType] =>
              withFallbackReason(
                windowExpr,
                "SUM on DECIMAL with a sliding window frame is not supported")
              return None
            case a: Average if a.dataType.isInstanceOf[DecimalType] =>
              withFallbackReason(
                windowExpr,
                "AVG on DECIMAL with a sliding window frame is not supported")
              return None
            case _ =>
          }
        case _ =>
      }
    }

    // Comet's native window planner ships RANGE frame offsets as
    // ScalarValue::Int64, which the DECIMAL comparator can't handle: Spark
    // decimal arithmetic widens precision on +/-, so the computed boundary
    // (e.g. Decimal(11,0)) doesn't match the current value's precision
    // (e.g. Decimal(10,0)) and the comparator fails with "Uncomparable
    // values". Fall back for DECIMAL until the native side normalizes
    // precision. DATE is now handled natively by wrapping the offset as
    // IntervalDayTime in the planner. UNBOUNDED / CURRENT ROW bounds don't
    // evaluate the offending arithmetic and stay native regardless.
    //
    // For DATE, Spark computes the bound with DateAdd, an Int addition that
    // wraps silently on overflow, while DataFusion treats an overflowing bound
    // as the partition edge. Over dates in Spark's supported range the two only
    // disagree when the offset is large enough to wrap, so fall back for those
    // offsets. https://github.com/apache/datafusion-comet/issues/5022
    //
    // A TIMESTAMP or TIMESTAMP_NTZ ORDER BY takes a day-time interval offset, which the
    // native frame adds as an exact duration; `timestampRangeOffsetFallback` has the cases
    // where Spark's bound differs from that. Any other ORDER BY with a day-time interval
    // offset falls back: over DATE Spark adds the days of the interval, and over a day-time
    // interval key Spark raises an error when the bound overflows where the native frame
    // takes the partition edge.
    f match {
      case SpecifiedWindowFrame(RangeFrame, lb, ub)
          if !lb.isInstanceOf[SpecialFrameBoundary] ||
            !ub.isInstanceOf[SpecialFrameBoundary] =>
        windowExpr.windowSpec.orderSpec.headOption.map(_.dataType) match {
          case Some(_: DecimalType) =>
            withFallbackReason(
              windowExpr,
              "RANGE frame with explicit offset on DECIMAL ORDER BY is not supported")
            return None
          case Some(orderType)
              if orderType != TimestampType && orderType != TimestampNTZType &&
                Seq(lb, ub).exists(_.dataType.isInstanceOf[DayTimeIntervalType]) =>
            withFallbackReason(
              windowExpr,
              s"RANGE frame on ${orderType.sql} ORDER BY with a day-time interval offset is " +
                "not supported")
            return None
          case Some(DateType) if !Seq(lb, ub).forall(isDateRangeOffsetSafe) =>
            withFallbackReason(
              windowExpr,
              "RANGE frame on DATE ORDER BY with an offset above " +
                s"$MaxSafeDateRangeOffset days is not supported")
            return None
          case Some(orderType @ (TimestampType | TimestampNTZType)) =>
            Seq(lb, ub).flatMap(timestampRangeOffsetFallback(_, orderType)).headOption match {
              case Some(reason) =>
                withFallbackReason(windowExpr, reason)
                return None
              case None =>
            }
          case _ =>
        }

        // FIRST_VALUE / LAST_VALUE on RANGE with a literal PRECEDING / FOLLOWING
        // offset diverges from Spark when the boundary computation
        // `current +/- offset` overflows under non-ANSI semantics. Spark's
        // SlidingWindowFunctionFrame advances its internal lowerBound index
        // monotonically, so rows excluded by an earlier wrapped bound stay
        // excluded even after the bound becomes valid again - a property
        // tied to the iterator's mutable state that Comet's native RANGE
        // frame can't reproduce stateless. Fall back to Spark for these
        // cases until the native side carries the same iterator semantics.
        windowExpr.windowFunction match {
          case agg: AggregateExpression =>
            agg.aggregateFunction match {
              case _: First =>
                withFallbackReason(
                  windowExpr,
                  "FIRST_VALUE with RANGE frame and literal offset is not supported")
                return None
              case _: Last =>
                withFallbackReason(
                  windowExpr,
                  "LAST_VALUE with RANGE frame and literal offset is not supported")
                return None
              case _ =>
            }
          case _ =>
        }
      case _ =>
    }

    // DataFusion finds a RANGE frame bound other than UNBOUNDED by comparing ORDER BY values,
    // and its comparison cannot order an array of arrays or structs, or a struct holding an
    // array, so execution fails with "Uncomparable values". Ranking functions and ROWS frames
    // never compare values that way and stay native over the same keys. That includes CUME_DIST,
    // whose RANGE frame DataFusion never reads.
    // https://github.com/apache/datafusion/issues/24937
    //
    // The same comparison orders a null element or field above every other value, while the sort
    // placed it below, as Spark does. Once the bound search passes a row whose key holds one, the
    // frame of every later row runs to the end of the partition. So an ORDER BY key whose type
    // can hold a null element or field falls back for these frames too, with the same exemptions.
    // https://github.com/apache/datafusion-comet/issues/6477
    f match {
      case SpecifiedWindowFrame(RangeFrame, lb, ub)
          if (lb != UnboundedPreceding || ub != UnboundedFollowing) &&
            !windowExpr.windowFunction.isInstanceOf[CumeDist] =>
        val orderTypes = windowExpr.windowSpec.orderSpec.map(_.dataType)
        orderTypes.find(!isRangeComparable(_)) match {
          case Some(dt) =>
            withFallbackReason(
              windowExpr,
              s"RANGE frame on ${dt.catalogString} ORDER BY is not supported")
            return None
          case None =>
        }
        orderTypes.find(CometSortOrder.canHoldNestedNull) match {
          case Some(dt) =>
            withFallbackReason(
              windowExpr,
              s"RANGE frame on ${dt.catalogString} ORDER BY is not supported when the key " +
                "can hold a null element or field")
            return None
          case None =>
        }
      case _ =>
    }

    val (frameType, lowerBound, upperBound) = f match {
      case SpecifiedWindowFrame(frameType, lBound, uBound) =>
        val frameProto = frameType match {
          case RowFrame => OperatorOuterClass.WindowFrameType.Rows
          case RangeFrame => OperatorOuterClass.WindowFrameType.Range
        }

        val lBoundProto = lBound match {
          case UnboundedPreceding =>
            OperatorOuterClass.LowerWindowFrameBound
              .newBuilder()
              .setUnboundedPreceding(OperatorOuterClass.UnboundedPreceding.newBuilder().build())
              .build()
          case CurrentRow =>
            OperatorOuterClass.LowerWindowFrameBound
              .newBuilder()
              .setCurrentRow(OperatorOuterClass.CurrentRow.newBuilder().build())
              .build()
          case e =>
            val preceding = boundOffset(e, frameType, isLower = true, output) match {
              // Spark accepts a ROWS frame whose lower bound lies after its upper bound when the
              // other bound is CURRENT ROW, such as `2 FOLLOWING AND CURRENT ROW`, and evaluates
              // every frame as empty. For an offset of 2 or more DataFusion computes a range whose
              // start is past its end, and its sliding accumulator fails on that range; an offset
              // of 1 gives an empty range, as in Spark. RANGE frames in this order are rejected by
              // rangeBoundLiteral.
              case Right(RowOffset(offset)) if uBound == CurrentRow && offset >= 2 =>
                withFallbackReason(
                  windowExpr,
                  reversedRowsFrame(s"$offset FOLLOWING", "CURRENT ROW"))
                return None
              case Right(RowOffset(offset)) =>
                OperatorOuterClass.Preceding
                  .newBuilder()
                  .setOffset(offset)
                  .build()
              case Right(RangeOffset(lit)) =>
                OperatorOuterClass.Preceding
                  .newBuilder()
                  .setRangeOffset(lit)
                  .build()
              case Left(reason) =>
                withFallbackReason(windowExpr, reason)
                return None
            }
            OperatorOuterClass.LowerWindowFrameBound
              .newBuilder()
              .setPreceding(preceding)
              .build()
        }

        val uBoundProto = uBound match {
          case UnboundedFollowing =>
            OperatorOuterClass.UpperWindowFrameBound
              .newBuilder()
              .setUnboundedFollowing(OperatorOuterClass.UnboundedFollowing.newBuilder().build())
              .build()
          case CurrentRow =>
            OperatorOuterClass.UpperWindowFrameBound
              .newBuilder()
              .setCurrentRow(OperatorOuterClass.CurrentRow.newBuilder().build())
              .build()
          case e =>
            val following = boundOffset(e, frameType, isLower = false, output) match {
              case Right(RowOffset(offset)) if lBound == CurrentRow && offset <= -2 =>
                withFallbackReason(
                  windowExpr,
                  reversedRowsFrame("CURRENT ROW", s"${-offset} PRECEDING"))
                return None
              case Right(RowOffset(offset)) =>
                OperatorOuterClass.Following
                  .newBuilder()
                  .setOffset(offset)
                  .build()
              case Right(RangeOffset(lit)) =>
                OperatorOuterClass.Following
                  .newBuilder()
                  .setRangeOffset(lit)
                  .build()
              case Left(reason) =>
                withFallbackReason(windowExpr, reason)
                return None
            }
            OperatorOuterClass.UpperWindowFrameBound
              .newBuilder()
              .setFollowing(following)
              .build()
        }

        (frameProto, lBoundProto, uBoundProto)
      case _ =>
        (
          OperatorOuterClass.WindowFrameType.Rows,
          OperatorOuterClass.LowerWindowFrameBound
            .newBuilder()
            .setUnboundedPreceding(OperatorOuterClass.UnboundedPreceding.newBuilder().build())
            .build(),
          OperatorOuterClass.UpperWindowFrameBound
            .newBuilder()
            .setUnboundedFollowing(OperatorOuterClass.UnboundedFollowing.newBuilder().build())
            .build())
    }

    val frame = OperatorOuterClass.WindowFrame
      .newBuilder()
      .setFrameType(frameType)
      .setLowerBound(lowerBound)
      .setUpperBound(upperBound)
      .build()

    val spec =
      OperatorOuterClass.WindowSpecDefinition.newBuilder().setFrameSpecification(frame).build()

    val resultTypeProto = serializeDataType(windowExprInfo.resultDataType)

    if (builtinFunc.isDefined) {
      val b = OperatorOuterClass.WindowExpr
        .newBuilder()
        .setBuiltInWindowFunction(builtinFunc.get)
        .setSpec(spec)
        .setIgnoreNulls(ignoreNulls)
      resultTypeProto.foreach(b.setResultType)
      Some(b.build())
    } else if (aggExpr.isDefined) {
      val b = OperatorOuterClass.WindowExpr
        .newBuilder()
        .setAggFunc(aggExpr.get)
        .setSpec(spec)
        .setIgnoreNulls(ignoreNulls)
      resultTypeProto.foreach(b.setResultType)
      Some(b.build())
    } else {
      None
    }
  }

  override def createExec(nativeOp: Operator, op: WindowExec): CometNativeExec = {
    CometWindowExec(
      nativeOp,
      op,
      op.output,
      op.windowExpression,
      op.partitionSpec,
      op.orderSpec,
      op.child,
      SerializedPlan(None))
  }

  // Whether DataFusion can compare two ORDER BY values of `dataType` to find a RANGE frame
  // bound. `ScalarValue::partial_cmp` compares an array's elements, and a struct's fields with
  // nested structs flattened, using Arrow comparison kernels that reject nested values.
  private def isRangeComparable(dataType: DataType): Boolean = dataType match {
    case ArrayType(_: ArrayType | _: StructType | _: MapType, _) => false
    case StructType(fields) =>
      fields.forall { field =>
        field.dataType match {
          case _: ArrayType | _: MapType => false
          case dt => isRangeComparable(dt)
        }
      }
    case _ => true
  }

  // The largest absolute day number of a date in Spark's supported range,
  // 0001-01-01 to 9999-12-31. 9999-12-31 is further from the epoch.
  private val MaxSupportedDateDays: Long = java.time.LocalDate.of(9999, 12, 31).toEpochDay

  // The largest DATE RANGE offset for which `current +/- offset` cannot wrap
  // an Int for any date in Spark's supported range.
  private val MaxSafeDateRangeOffset: Long = Int.MaxValue.toLong - MaxSupportedDateDays

  private def isDateRangeOffsetSafe(bound: Expression): Boolean = bound match {
    case _: SpecialFrameBoundary => true
    case e =>
      try {
        e.eval() match {
          case i: java.lang.Integer => Math.abs(i.longValue()) <= MaxSafeDateRangeOffset
          case l: java.lang.Long =>
            l.longValue() != Long.MinValue && Math.abs(l.longValue()) <= MaxSafeDateRangeOffset
          // Other offsets are rejected when the bound is serialized.
          case _ => true
        }
      } catch {
        case _: Exception => true
      }
  }

  // The largest absolute microsecond value of a timestamp in Spark's supported range,
  // 0001-01-01 to 9999-12-31, in any session time zone. The range is in local time, so the
  // latest instant is 9999-12-31 23:59:59.999999 at the westernmost offset Java allows,
  // UTC-18:00 (`ZoneOffset.MIN`), 18 hours after the same wall time in UTC. 0001-01-01 is
  // closer to the epoch.
  private val MaxSupportedTimestampMicros: Long = {
    val latest = java.time.LocalDateTime
      .of(9999, 12, 31, 23, 59, 59, 999999000)
      .toInstant(java.time.ZoneOffset.MIN)
    latest.getEpochSecond * 1000000L + latest.getNano / 1000
  }

  // The largest day-time interval RANGE offset, in microseconds, for which `current +/- offset`
  // cannot overflow a Long for any timestamp in Spark's supported range: 8969969671254775808,
  // about 284,000 years.
  private val MaxSafeTimestampRangeOffset: Long = Long.MaxValue - MaxSupportedTimestampMicros

  // Spark adds a day-time interval offset to a TIMESTAMP in the session time zone, as
  // `TimestampAddInterval` does: the whole days of the interval are calendar days, so a day that
  // spans a daylight saving transition is 23 or 25 hours, and only the remainder is an exact
  // number of microseconds. For TIMESTAMP_NTZ it uses UTC. The native frame adds the offset as an
  // exact duration, which agrees with Spark when the session time zone is a fixed offset from
  // UTC, when the interval is shorter than a day, and for TIMESTAMP_NTZ.
  //
  // Spark raises an error when the bound overflows a Long, while the native frame treats an
  // overflowing bound as the partition edge, so offsets that can overflow for a timestamp in
  // Spark's supported range fall back, as DATE offsets that can wrap do.
  private def timestampRangeOffsetFallback(
      bound: Expression,
      orderType: DataType): Option[String] = bound match {
    case e if e.dataType.isInstanceOf[DayTimeIntervalType] =>
      val value =
        try {
          e.eval()
        } catch {
          // The bound is rejected when it is serialized.
          case _: Exception => return None
        }
      value match {
        case l: java.lang.Long =>
          val micros = l.longValue()
          val sessionTimeZone = SQLConf.get.sessionLocalTimeZone
          if (micros == Long.MinValue || Math.abs(micros) > MaxSafeTimestampRangeOffset) {
            Some(
              s"RANGE frame on ${orderType.sql} ORDER BY with an offset above " +
                s"$MaxSafeTimestampRangeOffset microseconds is not supported")
          } else if (orderType == TimestampType && micros / MICROS_PER_DAY != 0 &&
            !DateTimeUtils.getZoneId(sessionTimeZone).getRules.isFixedOffset) {
            Some(
              "RANGE frame on TIMESTAMP ORDER BY with a day-time interval offset of a day or " +
                s"more is not supported when the session time zone, $sessionTimeZone, is not a " +
                "fixed offset from UTC")
          } else {
            None
          }
        case _ => None
      }
    case _ => None
  }

  // Spark gives a numeric ORDER BY a numeric offset, and a TIMESTAMP or TIMESTAMP_NTZ ORDER BY a
  // day-time interval offset.
  private def isRangeOffsetType(dataType: DataType): Boolean = dataType match {
    case _: NumericType | _: DayTimeIntervalType => true
    case _ => false
  }

  private def reversedRowsFrame(lower: String, upper: String): String =
    s"ROWS frame with lower bound $lower after upper bound $upper is not supported"

  private sealed trait BoundOffset
  private case class RowOffset(offset: Long) extends BoundOffset
  private case class RangeOffset(literal: LiteralOuterClass.Literal) extends BoundOffset

  // Resolves the offset of a PRECEDING/FOLLOWING frame bound, shared by the
  // lower and upper bound so both apply the same checks. Returns the fallback
  // reason on Left when the offset cannot be serialized.
  private def boundOffset(
      bound: Expression,
      frameType: FrameType,
      isLower: Boolean,
      output: Seq[Attribute]): Either[String, BoundOffset] = {
    val side = if (isLower) "lower" else "upper"
    bound match {
      case e if frameType == RowFrame =>
        e.eval() match {
          case i: Integer => Right(RowOffset(i.toLong))
          case l: Long => Right(RowOffset(l))
          case _ => Left(s"Unsupported ROWS frame $side offset: $e (${e.dataType})")
        }
      case e if frameType == RangeFrame && isRangeOffsetType(e.dataType) =>
        rangeBoundLiteral(e, isLower, output)
          .map(RangeOffset)
          .toRight(s"Unsupported RANGE frame $side offset: $e")
      case e =>
        Left(s"RANGE frame with an offset of type ${e.dataType.sql} is not supported")
    }
  }

  // Folds a RANGE frame bound expression to a constant and serializes its
  // magnitude as a typed Literal proto. Spark encodes PRECEDING/FOLLOWING via
  // the sign of the literal (negative => PRECEDING, positive => FOLLOWING),
  // but the proto only carries magnitude with direction implied by Lower vs
  // Upper position. So we reject lower=positive (FOLLOWING) and upper=negative
  // (PRECEDING) by returning None.
  private def rangeBoundLiteral(
      bound: Expression,
      isLower: Boolean,
      output: Seq[Attribute]): Option[LiteralOuterClass.Literal] = {
    val rawValue =
      try {
        bound.eval()
      } catch {
        case _: Exception => return None
      }
    if (rawValue == null) {
      return None
    }
    // Taking the absolute value of the narrow signed MIN_VALUE constants
    // overflows silently (Math.abs(Byte.MinValue).toByte == Byte.MinValue),
    // which would flip the sign and produce an incorrect frame bound. Reject
    // those pathological inputs up front.
    val (signum, absValue): (Int, Any) = rawValue match {
      case b: java.lang.Byte =>
        if (b.byteValue() == Byte.MinValue) return None
        (Integer.signum(b.intValue()), java.lang.Byte.valueOf(Math.abs(b.intValue()).toByte))
      case s: java.lang.Short =>
        if (s.shortValue() == Short.MinValue) return None
        (Integer.signum(s.intValue()), java.lang.Short.valueOf(Math.abs(s.intValue()).toShort))
      case i: java.lang.Integer =>
        if (i.intValue() == Int.MinValue) return None
        (Integer.signum(i.intValue()), java.lang.Integer.valueOf(Math.abs(i.intValue())))
      case l: java.lang.Long =>
        if (l.longValue() == Long.MinValue) return None
        (java.lang.Long.signum(l.longValue()), java.lang.Long.valueOf(Math.abs(l.longValue())))
      // A NaN offset, or an infinite one applied to an infinite key, gives a NaN bound that
      // DataFusion's range search does not compare the way Spark does, in either sort direction.
      case f: java.lang.Float =>
        if (f.isNaN || f.isInfinite) return None
        (Math.signum(f.doubleValue()).toInt, java.lang.Float.valueOf(Math.abs(f.floatValue())))
      case d: java.lang.Double =>
        if (d.isNaN || d.isInfinite) return None
        (Math.signum(d.doubleValue()).toInt, java.lang.Double.valueOf(Math.abs(d.doubleValue())))
      case d: Decimal =>
        (d.toBigDecimal.signum, d.abs)
      case _ => return None
    }
    if (isLower && signum > 0) return None
    if (!isLower && signum < 0) return None

    exprToProto(Literal(absValue, bound.dataType), output).flatMap { exprProto =>
      if (exprProto.hasLiteral) Some(exprProto.getLiteral) else None
    }
  }

}

/**
 * Comet physical plan node for Spark `WindowsExec`.
 *
 * It is used to execute a `WindowsExec` physical operator by using Comet native engine. It is not
 * like other physical plan nodes which are wrapped by `CometExec`, because it contains two native
 * executions separated by a Comet shuffle exchange.
 */
case class CometWindowExec(
    override val nativeOp: Operator,
    override val originalPlan: SparkPlan,
    override val output: Seq[Attribute],
    windowExpression: Seq[NamedExpression],
    partitionSpec: Seq[Expression],
    orderSpec: Seq[SortOrder],
    child: SparkPlan,
    override val serializedPlanOpt: SerializedPlan)
    extends CometUnaryExec
    with CometDelegatesRequiredChildDistribution {

  override def nodeName: String = "CometWindowExec"
  override def producedAttributes: AttributeSet = outputSet ++ AttributeSet(windowExpression)

  override lazy val metrics: Map[String, SQLMetric] =
    CometMetricNode.baselineMetrics(sparkContext)

  override def outputOrdering: Seq[SortOrder] = child.outputOrdering

  override def outputPartitioning: Partitioning = child.outputPartitioning

  protected def withNewChildInternal(newChild: SparkPlan): SparkPlan =
    this.copy(child = newChild)

  override def stringArgs: Iterator[Any] =
    Iterator(output, windowExpression, partitionSpec, orderSpec, child)

  override def equals(obj: Any): Boolean = {
    obj match {
      case other: CometWindowExec =>
        this.output == other.output &&
        this.windowExpression == other.windowExpression && this.child == other.child &&
        this.partitionSpec == other.partitionSpec && this.orderSpec == other.orderSpec &&
        this.serializedPlanOpt == other.serializedPlanOpt
      case _ =>
        false
    }
  }

  override def hashCode(): Int =
    Objects.hashCode(output, windowExpression, partitionSpec, orderSpec, child)
}
