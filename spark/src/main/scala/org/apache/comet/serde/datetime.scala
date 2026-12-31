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

package org.apache.comet.serde

import java.util.Locale

import org.apache.spark.sql.catalyst.expressions.{Add, AddMonths, Attribute, BinaryComparison, CaseWhen, Cast, Coalesce, ConvertTimezone, CreateArray, CreateNamedStruct, DateAdd, DateDiff, DateFormatClass, DateFromUnixDate, DateSub, DayOfMonth, DayOfWeek, DayOfYear, Days, DivideDTInterval, EqualNullSafe, Expression, ExtractANSIIntervalDays, ExtractANSIIntervalHours, ExtractANSIIntervalMinutes, ExtractANSIIntervalMonths, ExtractANSIIntervalSeconds, ExtractANSIIntervalYears, ExtractIntervalDays, ExtractIntervalHours, ExtractIntervalMinutes, ExtractIntervalMonths, ExtractIntervalPart, ExtractIntervalSeconds, ExtractIntervalYears, FromUTCTimestamp, GetDateField, GetTimestamp, Greatest, HashExpression, Hour, Hours, If, In, InSet, LastDay, LeafExpression, Least, Literal, MakeDate, MakeDTInterval, MakeInterval, MakeTimestamp, MakeYMInterval, MicrosToTimestamp, MillisToTimestamp, Minute, Month, MonthsBetween, Multiply, MultiplyDTInterval, MultiplyYMInterval, NextDay, PreciseTimestampConversion, Quarter, Second, SecondsToTimestamp, SortOrder, Subtract, TimestampAdd, TimestampDiff, ToUnixTimestamp, ToUTCTimestamp, TruncDate, TruncTimestamp, UnixDate, UnixMicros, UnixMillis, UnixSeconds, UnixTimestamp, WeekDay, WeekOfYear, Year}
import org.apache.spark.sql.comet.util.Utils.equalsIgnoreCompatibleNullability
import org.apache.spark.sql.types.{CalendarIntervalType, DataType, DateType, DoubleType, FloatType, IntegerType, LongType, StringType, TimestampNTZType, TimestampType}
import org.apache.spark.unsafe.types.UTF8String

import org.apache.comet.CometConf
import org.apache.comet.CometSparkSessionExtensions.isSpark42Plus
import org.apache.comet.expressions.{CometCast, CometEvalMode}
import org.apache.comet.serde.CometGetDateField.CometGetDateField
import org.apache.comet.serde.ExprOuterClass.Expr
import org.apache.comet.serde.QueryPlanSerde._
import org.apache.comet.shims.CometTypeShim

private object CometGetDateField extends Enumeration {
  type CometGetDateField = Value

  // See: https://datafusion.apache.org/user-guide/sql/scalar_functions.html#date-part
  val Year: Value = Value("year")
  val Month: Value = Value("month")
  val DayOfMonth: Value = Value("day")
  val DayOfYear: Value = Value("doy")
  val WeekOfYear: Value = Value("week")
  val Quarter: Value = Value("quarter")
}

/**
 * Convert spark [[org.apache.spark.sql.catalyst.expressions.GetDateField]] expressions to
 * Datafusion
 * [[https://datafusion.apache.org/user-guide/sql/scalar_functions.html#date-part datepart]]
 * function.
 */
trait CometExprGetDateField[T <: GetDateField] {
  def getDateField(
      expr: T,
      field: CometGetDateField,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val periodType = exprToProtoInternal(Literal(field.toString), inputs, binding)
    val childExpr = exprToProtoInternal(expr.child, inputs, binding)
    val optExpr = scalarFunctionExprToProto("datepart", Seq(periodType, childExpr): _*)
      .map(e => {
        Expr
          .newBuilder()
          .setCast(
            ExprOuterClass.Cast
              .newBuilder()
              .setChild(e)
              .setDatatype(serializeDataType(IntegerType).get)
              .setEvalMode(ExprOuterClass.EvalMode.LEGACY)
              .build())
          .build()
      })
    optExpr
  }
}

object CometYear extends CometExpressionSerde[Year] with CometExprGetDateField[Year] {
  override def convert(
      expr: Year,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    getDateField(expr, CometGetDateField.Year, inputs, binding)
  }
}

object CometMonth extends CometExpressionSerde[Month] with CometExprGetDateField[Month] {
  override def convert(
      expr: Month,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    getDateField(expr, CometGetDateField.Month, inputs, binding)
  }
}

object CometDayOfMonth
    extends CometExpressionSerde[DayOfMonth]
    with CometExprGetDateField[DayOfMonth] {
  override def convert(
      expr: DayOfMonth,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    getDateField(expr, CometGetDateField.DayOfMonth, inputs, binding)
  }
}

/**
 * Spark `dayofweek` numbers Sunday = 1 through Saturday = 7. The native `spark_dayofweek` kernel
 * derives that from the epoch day with a single modulo, replacing a `datepart('dow', ..)` call
 * (which builds a calendar datetime per row) plus a separate `+ 1` arithmetic node.
 */
object CometDayOfWeek extends CometExpressionSerde[DayOfWeek] {
  override def convert(
      expr: DayOfWeek,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val childExpr = exprToProtoInternal(expr.child, inputs, binding)
    scalarFunctionExprToProto("spark_dayofweek", childExpr)
  }
}

/**
 * Spark `weekday` numbers Monday = 0 through Sunday = 6, a different convention from
 * [[CometDayOfWeek]]. The native `spark_weekday` kernel derives it from the epoch day directly,
 * replacing `datepart('isodow', ..)` plus a `- 1` arithmetic node.
 */
object CometWeekDay extends CometExpressionSerde[WeekDay] {
  override def convert(
      expr: WeekDay,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val childExpr = exprToProtoInternal(expr.child, inputs, binding)
    scalarFunctionExprToProto("spark_weekday", childExpr)
  }
}

object CometDayOfYear
    extends CometExpressionSerde[DayOfYear]
    with CometExprGetDateField[DayOfYear] {
  override def convert(
      expr: DayOfYear,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    getDateField(expr, CometGetDateField.DayOfYear, inputs, binding)
  }
}

object CometWeekOfYear
    extends CometExpressionSerde[WeekOfYear]
    with CometExprGetDateField[WeekOfYear] {
  override def convert(
      expr: WeekOfYear,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    getDateField(expr, CometGetDateField.WeekOfYear, inputs, binding)
  }
}

object CometQuarter extends CometExpressionSerde[Quarter] with CometExprGetDateField[Quarter] {
  override def convert(
      expr: Quarter,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    getDateField(expr, CometGetDateField.Quarter, inputs, binding)
  }
}

object CometHour extends CometExpressionSerde[Hour] {

  override def getSupportLevel(expr: Hour): SupportLevel =
    CometTimeZone.supportLevel(expr.timeZoneId)

  override def convert(
      expr: Hour,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val childExpr = exprToProtoInternal(expr.child, inputs, binding)
    val timeZone = CometTimeZone.nativeId(expr.timeZoneId)

    if (childExpr.isDefined && timeZone.isDefined) {
      val builder = ExprOuterClass.Hour.newBuilder()
      builder.setChild(childExpr.get)
      builder.setTimezone(timeZone.get)

      Some(
        ExprOuterClass.Expr
          .newBuilder()
          .setHour(builder)
          .build())
    } else {
      None
    }
  }
}

object CometMinute extends CometExpressionSerde[Minute] {

  override def getSupportLevel(expr: Minute): SupportLevel =
    CometTimeZone.supportLevel(expr.timeZoneId)

  override def convert(
      expr: Minute,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val childExpr = exprToProtoInternal(expr.child, inputs, binding)
    val timeZone = CometTimeZone.nativeId(expr.timeZoneId)

    if (childExpr.isDefined && timeZone.isDefined) {
      val builder = ExprOuterClass.Minute.newBuilder()
      builder.setChild(childExpr.get)
      builder.setTimezone(timeZone.get)

      Some(
        ExprOuterClass.Expr
          .newBuilder()
          .setMinute(builder)
          .build())
    } else {
      None
    }
  }
}

object CometSecond extends CometExpressionSerde[Second] {

  override def getSupportLevel(expr: Second): SupportLevel =
    CometTimeZone.supportLevel(expr.timeZoneId)

  override def convert(
      expr: Second,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val childExpr = exprToProtoInternal(expr.child, inputs, binding)
    val timeZone = CometTimeZone.nativeId(expr.timeZoneId)

    if (childExpr.isDefined && timeZone.isDefined) {
      val builder = ExprOuterClass.Second.newBuilder()
      builder.setChild(childExpr.get)
      builder.setTimezone(timeZone.get)

      Some(
        ExprOuterClass.Expr
          .newBuilder()
          .setSecond(builder)
          .build())
    } else {
      None
    }
  }
}

private[serde] object DatetimeCollation extends CometTypeShim {
  def reason(functionName: String): String =
    s"$functionName does not support non-UTF8_BINARY collations " +
      "(https://github.com/apache/datafusion-comet/issues/4646)"

  def incompatibleReasons(functionName: String): Seq[String] =
    if (hasCollationSupport) Seq(reason(functionName)) else Seq.empty

  def hasNonDefaultCollation(expr: Expression): Boolean =
    expr.children.exists(c => hasNonDefaultStringCollation(c.dataType))
}

object CometUnixTimestamp
    extends CometExpressionSerde[UnixTimestamp]
    with CodegenDispatchFallback {

  override def getUnsupportedReasons(): Seq[String] = Seq(
    "String inputs, including collated strings, have no native implementation.")

  private def isSupportedInputType(expr: UnixTimestamp): Boolean = {
    expr.children.head.dataType match {
      case TimestampType | DateType => true
      case TimestampNTZType => true
      case _ => false
    }
  }

  override def getSupportLevel(expr: UnixTimestamp): SupportLevel = {
    // Strings have no native path, even when incompatible expressions are allowed.
    if (!isSupportedInputType(expr)) {
      val inputType = expr.children.head.dataType
      Unsupported(Some(s"unix_timestamp does not support input type: $inputType"))
    } else {
      CometTimeZone.supportLevel(expr.timeZoneId)
    }
  }

  override def convert(
      expr: UnixTimestamp,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    // getSupportLevel reports an unsupported input type before reaching here, so no re-check.
    val childExpr = exprToProtoInternal(expr.children.head, inputs, binding)
    val timeZone = CometTimeZone.nativeId(expr.timeZoneId)

    if (childExpr.isDefined && timeZone.isDefined) {
      val builder = ExprOuterClass.UnixTimestamp.newBuilder()
      builder.setChild(childExpr.get)
      builder.setTimezone(timeZone.get)

      Some(
        ExprOuterClass.Expr
          .newBuilder()
          .setUnixTimestamp(builder)
          .build())
    } else {
      None
    }
  }
}

object CometDateAdd extends CometScalarFunction[DateAdd]("date_add") {
  override def convert(expr: DateAdd, inputs: Seq[Attribute], binding: Boolean): Option[Expr] = {
    withNullShortCircuit(expr, super.convert(expr, inputs, binding))
  }
}

object CometDateSub extends CometScalarFunction[DateSub]("date_sub") {
  override def convert(expr: DateSub, inputs: Seq[Attribute], binding: Boolean): Option[Expr] = {
    withNullShortCircuit(expr, super.convert(expr, inputs, binding))
  }
}

private object UTCTimestampSerde {
  val tzParseIncompatReason: String =
    "Comet's native timezone parser only accepts IANA zone IDs (e.g." +
      " `America/Los_Angeles`) and fixed offsets in `+HH:MM` form. Spark also" +
      " accepts forms such as `GMT+1`, `UTC+1`, or three-letter abbreviations like" +
      " `PST`; queries using those forms will throw a native parse error at" +
      " execution time. See https://github.com/apache/datafusion-comet/issues/2013."
}

object CometFromUTCTimestamp
    extends CometExpressionSerde[FromUTCTimestamp]
    with CodegenDispatchFallback {

  override def getSupportLevel(expr: FromUTCTimestamp): SupportLevel =
    Incompatible(Some(UTCTimestampSerde.tzParseIncompatReason))

  override def getIncompatibleReasons(): Seq[String] =
    Seq(UTCTimestampSerde.tzParseIncompatReason)

  override def convert(
      expr: FromUTCTimestamp,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val childExprs = expr.children.map(exprToProtoInternal(_, inputs, binding))
    val optExpr = scalarFunctionExprToProto("from_utc_timestamp", childExprs: _*)
    optExpr
  }
}

object CometToUTCTimestamp
    extends CometExpressionSerde[ToUTCTimestamp]
    with CodegenDispatchFallback {

  override def getSupportLevel(expr: ToUTCTimestamp): SupportLevel =
    Incompatible(Some(UTCTimestampSerde.tzParseIncompatReason))

  override def getIncompatibleReasons(): Seq[String] =
    Seq(UTCTimestampSerde.tzParseIncompatReason)

  override def convert(
      expr: ToUTCTimestamp,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val childExprs = expr.children.map(exprToProtoInternal(_, inputs, binding))
    val optExpr = scalarFunctionExprToProto("to_utc_timestamp", childExprs: _*)
    optExpr
  }
}

object CometConvertTimezone
    extends CometExpressionSerde[ConvertTimezone]
    with CodegenDispatchFallback {

  private val collationReason = DatetimeCollation.reason("convert_timezone")

  override def getSupportLevel(expr: ConvertTimezone): SupportLevel = {
    if (DatetimeCollation.hasNonDefaultCollation(expr)) {
      Incompatible(Some(collationReason))
    } else {
      Incompatible(Some(UTCTimestampSerde.tzParseIncompatReason))
    }
  }

  override def getIncompatibleReasons(): Seq[String] =
    Seq(UTCTimestampSerde.tzParseIncompatReason) ++
      DatetimeCollation.incompatibleReasons("convert_timezone")

  override def convert(
      expr: ConvertTimezone,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val srcTz = exprToProtoInternal(expr.sourceTz, inputs, binding)
    val tgtTz = exprToProtoInternal(expr.targetTz, inputs, binding)
    val ts = exprToProtoInternal(expr.sourceTs, inputs, binding)
    val toUtc = scalarFunctionExprToProto("to_utc_timestamp", ts, srcTz)
    val fromUtc = scalarFunctionExprToProto("from_utc_timestamp", toUtc, tgtTz)
    fromUtc
  }
}

/**
 * The native `next_day` kernel reads its `dayOfWeek` argument as raw bytes, so a non-UTF8_BINARY
 * collation is reported as `Incompatible` and `CodegenDispatchFallback` routes it through the JVM
 * codegen dispatcher instead of failing the projection back to Spark. Dispatching is not only the
 * compatible answer here, it is also the faster one: over 1M rows a collated `next_day` measured
 * 70ms dispatched against 89ms for Spark. See
 * https://github.com/apache/datafusion-comet/issues/5591.
 */
object CometNextDay extends CometExpressionSerde[NextDay] with CodegenDispatchFallback {

  private val collationReason = DatetimeCollation.reason("next_day")

  override def getIncompatibleReasons(): Seq[String] =
    DatetimeCollation.incompatibleReasons("next_day")

  override def getSupportLevel(expr: NextDay): SupportLevel = {
    if (DatetimeCollation.hasNonDefaultCollation(expr)) {
      Incompatible(Some(collationReason))
    } else {
      Compatible()
    }
  }

  /**
   * `failOnError` mirrors `spark.sql.ansi.enabled`: under ANSI, Spark throws on a malformed
   * `dayOfWeek` rather than returning NULL. The resolved flag is passed to native via the
   * `ScalarFunc.fail_on_error` field.
   */
  override def convert(expr: NextDay, inputs: Seq[Attribute], binding: Boolean): Option[Expr] = {
    val childExpr = expr.children.map(exprToProtoInternal(_, inputs, binding))
    val optExpr = scalarFunctionExprToProtoWithReturnType(
      "next_day",
      DateType,
      expr.failOnError,
      childExpr: _*)
    optExpr
  }
}

object CometMakeDate extends CometExpressionSerde[MakeDate] {

  private val sharedArgumentReason =
    "make_date requires Spark evaluation when a computed argument after a nullable " +
      "argument cannot preserve Spark's shared-subexpression evaluation."

  override def getUnsupportedReasons(): Seq[String] = Seq(sharedArgumentReason)

  override def getSupportLevel(expr: MakeDate): SupportLevel = {
    val firstNullable = expr.children.indexWhere(_.nullable)
    val hasComputedMaskedArgument = firstNullable >= 0 &&
      expr.children.drop(firstNullable + 1).exists(!_.isInstanceOf[LeafExpression])
    if (hasComputedMaskedArgument && !canShortCircuitNulls(expr)) {
      Unsupported(Some(sharedArgumentReason))
    } else {
      Compatible()
    }
  }

  // Native parents can evaluate operands for the whole batch. These expressions are safe
  // on rows where Spark skips them after a NULL operand or an IN match.
  private[comet] def canEvaluateEagerly(expr: Expression): Boolean = expr match {
    case _: Literal | _: Attribute => true
    case _: CreateArray | _: CreateNamedStruct =>
      expr.children.forall(canEvaluateEagerly)
    // IN coercion can widen nested nullability without converting any candidate values.
    case cast: Cast if equalsIgnoreCompatibleNullability(cast.child.dataType, cast.dataType) =>
      canEvaluateEagerly(cast.child)
    case _ => false
  }

  /** Whether evaluating `expr`, if it is an interval extractor, can raise an error. */
  private def extractCanFail(expr: Expression): Boolean = expr match {
    // IntervalUtils.getDays adds the days in the microseconds with Math.addExact
    case _: ExtractIntervalDays => true
    case e: ExtractIntervalPart[_] => !cannotFail(e.child)
    case _ => false
  }

  /**
   * A native parent must preserve Spark's evaluation of a date and its sibling expressions, and
   * must not evaluate an interval extractor that can fail on rows Spark skips.
   */
  private[serde] def unsupportedParentReason(expr: Expression): Option[String] = {
    var pending: List[(Expression, Option[String])] = (expr, None) :: Nil
    while (pending.nonEmpty) {
      val (current, parent) = pending.head
      pending = pending.tail
      if (current.isInstanceOf[MakeDate] && parent.isDefined) {
        return Some(s"make_date requires Spark evaluation under ${parent.get}")
      }
      if (parent.isDefined && extractCanFail(current) && !isSharedRaisingSubexpression(current)) {
        return Some(s"${current.prettyName} requires Spark evaluation under ${parent.get}")
      }
      def pushChildren(mask: Option[String]): Unit = {
        current.children.reverseIterator.foreach(child => pending = (child, mask) :: pending)
      }
      if (parent.isDefined) {
        pushChildren(parent)
      } else {
        current match {
          // These native expressions already select the rows passed to their children.
          case _: If | _: CaseWhen | _: MakeDate => pushChildren(None)
          // COALESCE lowers to CASE and evaluates an earlier child again in its result branch.
          case coalesce: Coalesce if coalesce.deterministic => pushChildren(None)
          // These parents evaluate every child in Spark, including NULL values.
          case _: EqualNullSafe | _: CreateArray | _: CreateNamedStruct | _: Greatest | _: Least |
              _: HashExpression[_] =>
            pushChildren(None)
          // Arithmetic always requires left, but a NULL left can hide a throwing right operand.
          // Admit the date only if native evaluation cannot expose that skipped sibling.
          case _: Add | _: Subtract | _: Multiply =>
            val left = current.children.head
            val right = current.children(1)
            val rightMask = if (left.nullable) Some(current.nodeName) else None
            val leftMask = if (left.nullable && !canEvaluateEagerly(right)) rightMask else None
            pending = (left, leftMask) :: (right, rightMask) :: pending
          // The NULL guard evaluates the right operand only where the left is not NULL, as Spark
          // does.
          case _: DateAdd | _: DateSub if canShortCircuitNulls(current) => pushChildren(None)
          // These parents evaluate left first and skip right only when left is NULL.
          case _: BinaryComparison | _: DateAdd | _: DateSub | _: DateDiff | _: DateFormatClass =>
            val left = current.children.head
            val right = current.children(1)
            val rightMask = if (left.nullable) Some(current.nodeName) else None
            pending = (left, None) :: (right, rightMask) :: pending
          case _: SortOrder => pushChildren(Some(current.nodeName))
          // Empty membership can skip its sole operand in Spark.
          case in: In if in.list.isEmpty => pushChildren(Some(current.nodeName))
          case inSet: InSet if inSet.hset.isEmpty => pushChildren(Some(current.nodeName))
          // Nonempty IN always evaluates its probe, but may skip candidates on individual rows.
          case in: In =>
            in.list.reverseIterator.foreach { child =>
              pending = (child, Some(in.nodeName)) :: pending
            }
            val probeParent = if (in.list.forall(canEvaluateEagerly)) {
              None
            } else {
              Some("In with computed candidates")
            }
            pending = (in.value, probeParent) :: pending
          case _ if current.children.size <= 1 => pushChildren(None)
          // Other native multi-child expressions may evaluate operands that Spark skips.
          case _ => pushChildren(Some(current.nodeName))
        }
      }
    }
    None
  }

  /**
   * `failOnError` mirrors `spark.sql.ansi.enabled`: under ANSI, Spark throws on an invalid
   * `(year, month, day)` triple rather than returning NULL. The resolved flag is passed to native
   * via the `ScalarFunc.fail_on_error` field.
   */

  override def convert(expr: MakeDate, inputs: Seq[Attribute], binding: Boolean): Option[Expr] = {
    val childExpr = expr.children.map(exprToProtoInternal(_, inputs, binding))
    val optExpr = scalarFunctionExprToProtoWithReturnType(
      "make_date",
      DateType,
      expr.failOnError,
      childExpr: _*)
    withNullShortCircuit(expr, optExpr)
  }
}

/**
 * `timestamp_seconds` lowers to the native `seconds_to_timestamp` kernel for integer, long, float
 * and double inputs. Decimal, byte and short inputs have no native implementation, so
 * `CodegenDispatchFallback` keeps them in the Comet pipeline by running Spark's own
 * `SecondsToTimestamp.doGenCode` in the JVM codegen dispatcher, which matches Spark exactly.
 *
 * Decimal input is not a plain multiply: Spark computes `longValueExact()` on the scaled value,
 * which raises rather than rounds when a nonzero digit remains past microsecond precision, and
 * raises when the result overflows a long.
 */
object CometSecondsToTimestamp
    extends CometScalarFunction[SecondsToTimestamp]("seconds_to_timestamp")
    with CodegenDispatchFallback {

  override def getUnsupportedReasons(): Seq[String] = Seq(
    "`DecimalType`, `ByteType`, and `ShortType` inputs")

  override def getSupportLevel(expr: SecondsToTimestamp): SupportLevel =
    expr.child.dataType match {
      case IntegerType | LongType | FloatType | DoubleType => Compatible()
      case dt => Unsupported(Some(s"timestamp_seconds does not support input type $dt"))
    }
}

object CometLastDay extends CometScalarFunction[LastDay]("last_day")

object CometDateFromUnixDate extends CometScalarFunction[DateFromUnixDate]("date_from_unix_date")

object CometDateDiff extends CometScalarFunction[DateDiff]("date_diff")

/**
 * Converts a date to the number of days since Unix epoch (1970-01-01). Since dates are internally
 * stored as days since epoch, this is a simple cast to integer.
 */
object CometUnixDate extends CometExpressionSerde[UnixDate] {
  override def convert(
      expr: UnixDate,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val childExpr = exprToProtoInternal(expr.child, inputs, binding)
    val optExpr = childExpr.map { child =>
      Expr
        .newBuilder()
        .setCast(
          ExprOuterClass.Cast
            .newBuilder()
            .setChild(child)
            .setDatatype(serializeDataType(IntegerType).get)
            .setEvalMode(ExprOuterClass.EvalMode.LEGACY)
            .build())
        .build()
    }
    optExpr
  }
}

object CometTruncDate extends CometExpressionSerde[TruncDate] with CodegenDispatchFallback {

  val supportedFormats: Seq[String] =
    Seq("year", "yyyy", "yy", "quarter", "mon", "month", "mm", "week")

  private val collationReason = DatetimeCollation.reason("trunc")

  private val nonLiteralFormatIncompatReason: String =
    "Non-literal format strings will throw an exception instead of returning NULL"

  private def unsupportedFormatReason(fmt: Any): String =
    s"Format $fmt is not supported. Only the following formats are supported: " +
      supportedFormats.mkString(", ")

  override def getIncompatibleReasons(): Seq[String] =
    Seq(nonLiteralFormatIncompatReason) ++ DatetimeCollation.incompatibleReasons("trunc")

  override def getUnsupportedReasons(): Seq[String] = Seq(
    "Only the following formats are supported: " + supportedFormats.mkString(", "))

  override def getSupportLevel(expr: TruncDate): SupportLevel = {
    if (DatetimeCollation.hasNonDefaultCollation(expr)) {
      Incompatible(Some(collationReason))
    } else {
      expr.format match {
        case Literal(fmt: UTF8String, _) =>
          if (supportedFormats.contains(fmt.toString.toLowerCase(Locale.ROOT))) {
            Compatible()
          } else {
            Unsupported(Some(unsupportedFormatReason(fmt)))
          }
        case _ =>
          Incompatible(Some(nonLiteralFormatIncompatReason))
      }
    }
  }

  override def convert(
      expr: TruncDate,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val childExpr = exprToProtoInternal(expr.date, inputs, binding)
    val formatExpr = exprToProtoInternal(expr.format, inputs, binding)
    val optExpr =
      scalarFunctionExprToProtoWithReturnType(
        "date_trunc",
        DateType,
        false,
        childExpr,
        formatExpr)
    optExpr
  }
}

object CometTruncTimestamp
    extends CometExpressionSerde[TruncTimestamp]
    with CodegenDispatchFallback {

  val supportedFormats: Seq[String] =
    Seq(
      "year",
      "yyyy",
      "yy",
      "quarter",
      "mon",
      "month",
      "mm",
      "week",
      "day",
      "dd",
      "hour",
      "minute",
      "second",
      "millisecond",
      "microsecond")

  private val collationReason = DatetimeCollation.reason("date_trunc")

  private val nonUtcIncompatReason: String =
    "Produces incorrect results when used with non-UTC timezones. Compatible when timezone is" +
      " UTC. (https://github.com/apache/datafusion-comet/issues/2649)"

  private val nonLiteralFormatIncompatReason: String =
    "Non-literal format strings will throw an exception instead of returning NULL"

  private def unsupportedFormatReason(fmt: Any): String =
    s"Format $fmt is not supported. Only the following formats are supported: " +
      supportedFormats.mkString(", ")

  override def getIncompatibleReasons(): Seq[String] =
    Seq(nonUtcIncompatReason, nonLiteralFormatIncompatReason) ++
      DatetimeCollation.incompatibleReasons("date_trunc")

  override def getUnsupportedReasons(): Seq[String] = Seq(
    "Only the following formats are supported: " + supportedFormats.mkString(", "))

  override def getSupportLevel(expr: TruncTimestamp): SupportLevel = {
    if (DatetimeCollation.hasNonDefaultCollation(expr)) {
      Incompatible(Some(collationReason))
    } else if (CometTimeZone.nativeId(expr.timeZoneId).isEmpty) {
      CometTimeZone.supportLevel(expr.timeZoneId)
    } else {
      val isUtc = CometTimeZone.isUtc(expr.timeZoneId)
      expr.format match {
        case Literal(fmt: UTF8String, _) =>
          if (supportedFormats.contains(fmt.toString.toLowerCase(Locale.ROOT))) {
            if (isUtc) {
              Compatible()
            } else {
              Incompatible(Some(nonUtcIncompatReason))
            }
          } else {
            Unsupported(Some(unsupportedFormatReason(fmt)))
          }
        case _ =>
          Incompatible(Some(nonLiteralFormatIncompatReason))
      }
    }
  }

  override def convert(
      expr: TruncTimestamp,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val childExpr = exprToProtoInternal(expr.timestamp, inputs, binding)
    val formatExpr = exprToProtoInternal(expr.format, inputs, binding)
    val timeZone = CometTimeZone.nativeId(expr.timeZoneId)

    if (childExpr.isDefined && formatExpr.isDefined && timeZone.isDefined) {
      val builder = ExprOuterClass.TruncTimestamp.newBuilder()
      builder.setChild(childExpr.get)
      builder.setFormat(formatExpr.get)
      builder.setTimezone(timeZone.get)
      // Spark 4.2.0 and later (SPARK-56663) raise `long overflow` when SECOND or MILLISECOND
      // truncation falls below the smallest timestamp; earlier versions wrap the Long
      // subtraction. The native side has to match whichever Spark we are running against.
      builder.setWrapSecondMillisecondOverflow(!isSpark42Plus)

      Some(
        ExprOuterClass.Expr
          .newBuilder()
          .setTruncTimestamp(builder)
          .build())
    } else {
      None
    }
  }
}

/**
 * Converts Spark `DateFormatClass` to DataFusion's `to_char` when format and timezone are
 * mappable, otherwise routes the expression through the Arrow-direct codegen dispatcher so that
 * Spark's own `DateFormatClass.doGenCode` runs inside the Comet pipeline.
 *
 * Routing:
 *   - format is a literal in `supportedFormats` AND timezone is UTC -> native `to_char`
 *   - format is a literal in `supportedFormats` AND timezone is non-UTC, with the per-expression
 *     `allowIncompatible` flag set -> native `to_char` (results may differ from Spark)
 *   - all other cases -> JVM codegen dispatcher ([[CometScalaUDF.emitJvmCodegenDispatch]]), gated
 *     by [[CometConf.COMET_SCALA_UDF_CODEGEN_ENABLED]]. When that flag is disabled the operator
 *     falls back to Spark.
 */
object CometDateFormat
    extends CometExpressionSerde[DateFormatClass]
    with CodegenDispatchFallback {

  /**
   * Mapping from Spark SimpleDateFormat patterns to strftime patterns. Only formats in this map
   * are supported by the native path.
   */
  val supportedFormats: Map[String, String] = Map(
    // Full date formats
    "yyyy-MM-dd" -> "%Y-%m-%d",
    "yyyy/MM/dd" -> "%Y/%m/%d",
    "yyyy-MM-dd HH:mm:ss" -> "%Y-%m-%d %H:%M:%S",
    "yyyy/MM/dd HH:mm:ss" -> "%Y/%m/%d %H:%M:%S",
    // Date components
    "yyyy" -> "%Y",
    "yy" -> "%y",
    "MM" -> "%m",
    "dd" -> "%d",
    // Time formats
    "HH:mm:ss" -> "%H:%M:%S",
    "HH:mm" -> "%H:%M",
    "HH" -> "%H",
    "mm" -> "%M",
    "ss" -> "%S",
    // Combined formats
    "yyyyMMdd" -> "%Y%m%d",
    "yyyyMM" -> "%Y%m",
    // Month and day names
    "EEEE" -> "%A",
    "EEE" -> "%a",
    "MMMM" -> "%B",
    "MMM" -> "%b",
    // 12-hour time
    "hh:mm:ss a" -> "%I:%M:%S %p",
    "hh:mm a" -> "%I:%M %p",
    "h:mm a" -> "%-I:%M %p",
    // ISO formats
    "yyyy-MM-dd'T'HH:mm:ss" -> "%Y-%m-%dT%H:%M:%S")

  private val collationReason = DatetimeCollation.reason("date_format")

  override def getIncompatibleReasons(): Seq[String] =
    Seq("Non-UTC timezones may produce different results than Spark") ++
      DatetimeCollation.incompatibleReasons("date_format")

  // Returns true when the format literal is in the native-format whitelist.
  private def nativeApplicable(expr: DateFormatClass): Boolean = expr.right match {
    case Literal(fmt: UTF8String, _) => supportedFormats.contains(fmt.toString)
    case _ => false
  }

  private def isUtc(expr: DateFormatClass): Boolean = CometTimeZone.isUtc(expr.timeZoneId)

  override def getSupportLevel(expr: DateFormatClass): SupportLevel = {
    if (DatetimeCollation.hasNonDefaultCollation(expr)) {
      Incompatible(Some(collationReason))
    } else {
      // Show the opt-in hint only when: native is applicable, the config is OFF, and native is not
      // already running due to UTC timezone. When isUtc is true, native already runs regardless of
      // the config, so the hint would be misleading.
      val isExprAllowIncompat = CometConf.isExprAllowIncompat(getExprConfigName(expr))
      if (nativeApplicable(expr) && !isUtc(expr) && !isExprAllowIncompat) {
        Compatible(nativeOptIn =
          Some(NativeOptIn(CometConf.getExprAllowIncompatConfigKey(getExprConfigName(expr)))))
      } else {
        Compatible()
      }
    }
  }

  override def getCompatibleNotes(): Seq[String] = Seq(
    "Format strings in a curated allow-list run natively via DataFusion's `to_char` for UTC " +
      "sessions. Other format strings (including non-literal formats), as well as non-UTC " +
      "sessions, route through Spark's own `DateFormatClass.doGenCode` via the Arrow-direct " +
      "codegen dispatcher when `spark.comet.exec.scalaUDF.codegen.enabled=true` (the default). " +
      "When the codegen dispatcher is disabled the operator falls back to Spark in those cases.")

  override def convert(
      expr: DateFormatClass,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val isUtcVal = isUtc(expr)

    val nativeFormat: Option[String] = expr.right match {
      case Literal(fmt: UTF8String, _) => supportedFormats.get(fmt.toString)
      case _ => None
    }

    val canUseNative = nativeApplicable(expr) && {
      isUtcVal || CometConf.isExprAllowIncompat(getExprConfigName(expr))
    }

    if (canUseNative) {
      val childExpr = exprToProtoInternal(expr.left, inputs, binding)
      val formatExpr = exprToProtoInternal(Literal(nativeFormat.get), inputs, binding)
      val optExpr = scalarFunctionExprToProtoWithReturnType(
        "to_char",
        StringType,
        false,
        childExpr,
        formatExpr)
      optExpr
    } else {
      // Hand the full `DateFormatClass` (with `timeZoneId` already stamped by `ResolveTimeZone`)
      // to the codegen dispatcher. It closure-serializes the bound tree, so non-UTC timezones
      // and non-whitelisted / non-literal format strings produce Spark-identical results.
      CometScalaUDF.emitJvmCodegenDispatch(expr, inputs, binding)
    }
  }
}

/**
 * Converts a timestamp to the number of hours since Unix epoch (1970-01-01 00:00:00 UTC). This is
 * a V2 partition transform expression.
 *
 * Both TimestampType and TimestampNTZType use direct division of the raw microsecond value
 * without applying any session timezone offset.
 */
object CometHours extends CometExpressionSerde[Hours] {

  override def getUnsupportedReasons(): Seq[String] = Seq(
    "Only `TimestampType` and `TimestampNTZType` inputs are supported.")

  override def getSupportLevel(expr: Hours): SupportLevel = expr.child.dataType match {
    case TimestampType | TimestampNTZType => Compatible()
    case other => Unsupported(Some(s"Hours does not support input type: $other"))
  }

  override def convert(
      expr: Hours,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val optExpr = exprToProtoInternal(expr.child, inputs, binding).map { childExpr =>
      val builder = ExprOuterClass.HoursTransform.newBuilder()
      builder.setChild(childExpr)

      ExprOuterClass.Expr
        .newBuilder()
        .setHoursTransform(builder)
        .build()
    }
    optExpr
  }
}

/**
 * Converts a timestamp or date to the number of days since Unix epoch (1970-01-01). This is a V2
 * partition transform expression.
 *
 * For DateType: dates are internally stored as days since epoch, so this is a simple cast to
 * integer (same as CometUnixDate).
 *
 * For TimestampType: uses Cast(Timestamp to Date) in UTC followed by Cast(Date to Int). Spark
 * cannot evaluate `days` itself, so this counts days in UTC like [[CometHours]] and Iceberg's
 * `days` transform, rather than in the session timezone.
 *
 * The cast is a true floor, as [[CometHours]] is. Iceberg's `DateTimeUtil.microsToDays` differs
 * in one case: it puts a pre-1970 timestamp exactly 999999 microseconds past midnight, such as
 * `1969-01-01 00:00:00.999999`, in the previous day. Comet's native kernel for Iceberg's own
 * `days` function matches Iceberg there, and this cast does not.
 */
object CometDays extends CometExpressionSerde[Days] {

  override def getUnsupportedReasons(): Seq[String] = Seq(
    "Only `DateType` and `TimestampType` inputs are supported." +
      " `TimestampNTZType` is not supported.")

  override def getSupportLevel(expr: Days): SupportLevel = expr.child.dataType match {
    case DateType | TimestampType => Compatible()
    case other => Unsupported(Some(s"Days does not support input type: $other"))
  }

  override def convert(
      expr: Days,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val childExpr = exprToProtoInternal(expr.child, inputs, binding)

    // Normalize input to DateType (Timestamp converts to Date first)
    val dateExprOpt = expr.child.dataType match {
      case DateType => childExpr
      case TimestampType =>
        childExpr.flatMap { child =>
          CometCast.castToProto(expr, Some("UTC"), DateType, child, CometEvalMode.LEGACY)
        }
      case _ => None
    }

    // Convert DateType to IntegerType (days since epoch)
    val optExpr = dateExprOpt.map { dateExpr =>
      Expr
        .newBuilder()
        .setCast(
          ExprOuterClass.Cast
            .newBuilder()
            .setChild(dateExpr)
            .setDatatype(serializeDataType(IntegerType).get)
            .setEvalMode(ExprOuterClass.EvalMode.LEGACY)
            .build())
        .build()
    }

    optExpr
  }
}

object CometAddMonths extends CometCodegenDispatch[AddMonths]

object CometMonthsBetween extends CometCodegenDispatch[MonthsBetween]

object CometMakeTimestamp extends CometCodegenDispatch[MakeTimestamp]

object CometMicrosToTimestamp extends CometCodegenDispatch[MicrosToTimestamp]

object CometMillisToTimestamp extends CometCodegenDispatch[MillisToTimestamp]

object CometUnixSeconds extends CometCodegenDispatch[UnixSeconds]

object CometUnixMillis extends CometCodegenDispatch[UnixMillis]

object CometUnixMicros extends CometCodegenDispatch[UnixMicros]

object CometToUnixTimestamp extends CometCodegenDispatch[ToUnixTimestamp]

object CometGetTimestamp extends CometCodegenDispatch[GetTimestamp]

object CometMakeYMInterval extends CometCodegenDispatch[MakeYMInterval]

object CometMultiplyYMInterval extends CometCodegenDispatch[MultiplyYMInterval]

object CometMakeDTInterval extends CometCodegenDispatch[MakeDTInterval]

object CometExtractANSIIntervalDays extends CometGatedCodegenDispatch[ExtractANSIIntervalDays]

object CometExtractANSIIntervalHours extends CometGatedCodegenDispatch[ExtractANSIIntervalHours]

object CometExtractANSIIntervalMinutes
    extends CometGatedCodegenDispatch[ExtractANSIIntervalMinutes]

object CometExtractANSIIntervalMonths extends CometGatedCodegenDispatch[ExtractANSIIntervalMonths]

object CometExtractANSIIntervalSeconds
    extends CometGatedCodegenDispatch[ExtractANSIIntervalSeconds]

object CometExtractANSIIntervalYears extends CometGatedCodegenDispatch[ExtractANSIIntervalYears]

object CometExtractIntervalDays extends CometGatedCodegenDispatch[ExtractIntervalDays]

object CometExtractIntervalHours extends CometGatedCodegenDispatch[ExtractIntervalHours]

object CometExtractIntervalMinutes extends CometGatedCodegenDispatch[ExtractIntervalMinutes]

object CometExtractIntervalMonths extends CometGatedCodegenDispatch[ExtractIntervalMonths]

object CometExtractIntervalSeconds extends CometGatedCodegenDispatch[ExtractIntervalSeconds]

object CometExtractIntervalYears extends CometGatedCodegenDispatch[ExtractIntervalYears]

object CometDivideDTInterval extends CometCodegenDispatch[DivideDTInterval]

object CometMakeInterval extends CometExpressionSerde[MakeInterval] with CodegenDispatchFallback {
  private val incompatReason =
    "The native implementation converts seconds to `Float64`, which can lose microsecond" +
      " precision, and stores time in nanoseconds, which overflows for large time components" +
      " (hours, minutes, seconds) that Spark can represent."

  override def getCompatibleNotes(): Seq[String] = Seq(
    "Both the default JVM codegen-dispatch path and the native path currently limit the" +
      " elapsed-time component to about 292 years in either direction. This only affects" +
      " extreme intervals and is tracked in" +
      " [#5279](https://github.com/apache/datafusion-comet/issues/5279).")

  override def getIncompatibleReasons(): Seq[String] = Seq(incompatReason)

  override def getSupportLevel(expr: MakeInterval): SupportLevel =
    Incompatible(Some(incompatReason))

  override def convert(
      expr: MakeInterval,
      inputs: Seq[Attribute],
      binding: Boolean): Option[Expr] = {
    // The explicit return type skips DataFusion's registry coercion, but its kernel needs Float64.
    val children = expr.children.updated(6, Cast(expr.secs, DoubleType))
    val childExprs = children.map(exprToProtoInternal(_, inputs, binding))
    val optExpr = scalarFunctionExprToProtoWithReturnType(
      "make_interval",
      CalendarIntervalType,
      expr.failOnError,
      childExprs: _*)
    optExpr
  }
}

object CometMultiplyDTInterval extends CometCodegenDispatch[MultiplyDTInterval]

object CometTimestampAdd extends CometCodegenDispatch[TimestampAdd]

object CometTimestampDiff extends CometCodegenDispatch[TimestampDiff]

/**
 * Spark's internal `PreciseTimestampConversion` reinterprets a value between the timestamp types
 * (`TimestampType` / `TimestampNTZType`) and `LongType` without losing microsecond precision. It
 * is generated by the analyzer when resolving time-window grouping (`window`, `session_window`).
 * The conversion is a pure reinterpret of the underlying microsecond value, so on the native side
 * it maps to an Arrow cast between microsecond `Timestamp` and `Int64`, which is a zero-cost
 * reinterpret. Only that timestamp/long reinterpret is supported; any other type combination
 * falls back to Spark.
 */
object CometPreciseTimestampConversion extends CometExpressionSerde[PreciseTimestampConversion] {

  private def isTimestamp(dt: DataType): Boolean = dt match {
    case _: TimestampType | _: TimestampNTZType => true
    case _ => false
  }

  private def isSupported(expr: PreciseTimestampConversion): Boolean =
    (isTimestamp(expr.fromType) && expr.toType.isInstanceOf[LongType]) ||
      (expr.fromType.isInstanceOf[LongType] && isTimestamp(expr.toType))

  override def getUnsupportedReasons(): Seq[String] = Seq(
    "Only reinterprets between TimestampType/TimestampNTZType and LongType are supported.")

  override def getSupportLevel(expr: PreciseTimestampConversion): SupportLevel = {
    if (isSupported(expr)) {
      Compatible()
    } else {
      Unsupported(
        Some(
          s"PreciseTimestampConversion from ${expr.fromType} to ${expr.toType} is not supported"))
    }
  }

  override def convert(
      expr: PreciseTimestampConversion,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val optExpr = for {
      child <- exprToProtoInternal(expr.child, inputs, binding)
      dataType <- serializeDataType(expr.dataType)
    } yield {
      val builder = ExprOuterClass.PreciseTimestampConversion
        .newBuilder()
        .setChild(child)
        .setDatatype(dataType)
      ExprOuterClass.Expr.newBuilder().setPreciseTimestampConversion(builder).build()
    }
    optExpr
  }
}
