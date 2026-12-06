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

import java.util.concurrent.atomic.AtomicLong

import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters._
import scala.util.DynamicVariable
import scala.util.control.NonFatal

import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate._
import org.apache.spark.sql.catalyst.expressions.objects.{Invoke, StaticInvoke}
import org.apache.spark.sql.catalyst.expressions.xml.{XPathBoolean, XPathDouble, XPathFloat, XPathInt, XPathList, XPathLong, XPathShort, XPathString}
import org.apache.spark.sql.catalyst.optimizer.NormalizeNaNAndZero
import org.apache.spark.sql.comet.DecimalPrecision
import org.apache.spark.sql.execution.{ScalarSubquery, SparkPlan}
import org.apache.spark.sql.execution.datasources.parquet.ParquetUtils
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

import org.apache.comet.CometConf
import org.apache.comet.CometExplainInfo
import org.apache.comet.CometSparkSessionExtensions.{appendTagValues, withFallbackReason, withFallbackReasons, withInfo, withNativeExpr}
import org.apache.comet.DataTypeSupport
import org.apache.comet.expressions._
import org.apache.comet.parquet.CometParquetUtils
import org.apache.comet.serde.ExprOuterClass.{AggExpr, Expr, ScalarFunc}
import org.apache.comet.serde.Types.{DataType => ProtoDataType}
import org.apache.comet.serde.Types.DataType._
import org.apache.comet.serde.literals.CometLiteral
import org.apache.comet.shims.{CometExprShim, CometTypeShim}
import org.apache.comet.udf.NativeUdfCall

/**
 * An utility object for query plan and expression serialization.
 */
object QueryPlanSerde extends Logging with CometExprShim with CometTypeShim {

  private[comet] val arrayExpressions: Map[Class[_ <: Expression], CometExpressionSerde[_]] = Map(
    // ArrayAppend is a concrete expression only on Spark 3.x. Spark 4.0+ marks it
    // RuntimeReplaceable and rewrites it to ArrayInsert before serde, so this entry is
    // unreachable there and is kept solely for Spark 3.5.
    classOf[ArrayAppend] -> CometArrayAppend,
    // ArrayCompact is RuntimeReplaceable in all supported Spark versions (rewritten to
    // ArrayFilter(arr, IsNotNull(...))), so it never reaches serde directly; dispatch flows
    // through CometArrayFilter -> CometArrayCompact -> DataFusion's array_compact. On Spark
    // 4.0+ the rewrite is wrapped in KnownNotContainsNull, stripped by Spark4xCometExprShim.
    classOf[ArrayContains] -> CometArrayContains,
    classOf[ArrayDistinct] -> CometArrayDistinct,
    classOf[ArrayExcept] -> CometArrayExcept,
    classOf[ArrayFilter] -> CometArrayFilter,
    classOf[ArrayInsert] -> CometArrayInsert,
    classOf[ArrayIntersect] -> CometArrayIntersect,
    classOf[ArrayJoin] -> CometArrayJoin,
    classOf[ArrayMax] -> CometArrayMax,
    classOf[ArrayMin] -> CometArrayMin,
    classOf[ArrayPosition] -> CometArrayPosition,
    classOf[ArrayRemove] -> CometArrayRemove,
    classOf[ArrayRepeat] -> CometScalarFunction("array_repeat"),
    classOf[Slice] -> CometSlice,
    classOf[SortArray] -> CometSortArray,
    classOf[ArraysOverlap] -> CometArraysOverlap,
    classOf[ArrayUnion] -> CometArrayUnion,
    classOf[CreateArray] -> CometCreateArray,
    classOf[ElementAt] -> CometElementAt,
    classOf[Flatten] -> CometFlatten,
    classOf[GetArrayItem] -> CometGetArrayItem,
    classOf[Size] -> CometSize,
    classOf[ArraysZip] -> CometArraysZip,
    classOf[ArrayTransform] -> CometArrayTransform,
    classOf[NamedLambdaVariable] -> CometNamedLambdaVariable,
    classOf[ArrayExists] -> CometArrayExists,
    classOf[ArrayForAll] -> CometArrayForAll,
    classOf[ArrayAggregate] -> CometArrayAggregate,
    classOf[ArraySort] -> CometArraySort,
    classOf[ZipWith] -> CometZipWith,
    classOf[Sequence] -> CometSequence,
    classOf[Shuffle] -> CometShuffle)

  private val conditionalExpressions: Map[Class[_ <: Expression], CometExpressionSerde[_]] =
    Map(classOf[CaseWhen] -> CometCaseWhen, classOf[If] -> CometIf)

  private val predicateExpressions: Map[Class[_ <: Expression], CometExpressionSerde[_]] = Map(
    classOf[And] -> CometAnd,
    classOf[AtLeastNNonNulls] -> CometAtLeastNNonNulls,
    classOf[EqualTo] -> CometEqualTo,
    classOf[EqualNullSafe] -> CometEqualNullSafe,
    classOf[GreaterThan] -> CometGreaterThan,
    classOf[GreaterThanOrEqual] -> CometGreaterThanOrEqual,
    classOf[LessThan] -> CometLessThan,
    classOf[LessThanOrEqual] -> CometLessThanOrEqual,
    classOf[In] -> CometIn,
    classOf[IsNotNull] -> CometIsNotNull,
    classOf[IsNull] -> CometIsNull,
    classOf[InSet] -> CometInSet,
    classOf[Not] -> CometNot,
    classOf[Or] -> CometOr)

  // The shared maps keep an explicit type: Scala 2.13 cannot infer the existential key type
  // when `++` is applied to a `Map(...)` literal, and the version shims are merged over them.
  private[comet] val baseMathExpressions: Map[Class[_ <: Expression], CometExpressionSerde[_]] =
    Map(
      classOf[Acos] -> CometScalarFunction("acos"),
      classOf[Acosh] -> CometScalarFunction("acosh"),
      classOf[Add] -> CometAdd,
      classOf[Asin] -> CometScalarFunction("asin"),
      classOf[Asinh] -> CometScalarFunction("asinh"),
      classOf[Atan] -> CometScalarFunction("atan"),
      classOf[Atanh] -> CometScalarFunction("atanh"),
      classOf[Atan2] -> CometAtan2,
      classOf[Cbrt] -> CometScalarFunction("cbrt"),
      classOf[Ceil] -> CometCeil,
      classOf[Cos] -> CometScalarFunction("cos"),
      classOf[Cosh] -> CometScalarFunction("cosh"),
      classOf[Csc] -> CometScalarFunction("csc"),
      classOf[Divide] -> CometDivide,
      classOf[Exp] -> CometScalarFunction("exp"),
      classOf[Expm1] -> CometScalarFunction("expm1"),
      classOf[Factorial] -> CometScalarFunction("factorial"),
      classOf[Floor] -> CometFloor,
      classOf[Greatest] -> CometGreatest,
      classOf[Hex] -> CometHex,
      classOf[IntegralDivide] -> CometIntegralDivide,
      classOf[IsNaN] -> CometIsNaN,
      classOf[Least] -> CometLeast,
      classOf[Log] -> CometLog,
      classOf[Log2] -> CometLog2,
      classOf[Log10] -> CometLog10,
      classOf[Logarithm] -> CometLogarithm,
      classOf[Multiply] -> CometMultiply,
      classOf[Pi] -> CometScalarFunction("pi"),
      classOf[Pow] -> CometPow,
      classOf[Rand] -> CometRand,
      classOf[Randn] -> CometRandn,
      classOf[Remainder] -> CometRemainder,
      classOf[Rint] -> CometScalarFunction("rint"),
      classOf[Round] -> CometRound,
      classOf[Sec] -> CometScalarFunction("sec"),
      classOf[Signum] -> CometSignum,
      classOf[Sin] -> CometScalarFunction("sin"),
      classOf[Sinh] -> CometScalarFunction("sinh"),
      classOf[Sqrt] -> CometSqrt,
      classOf[Subtract] -> CometSubtract,
      classOf[Tan] -> CometScalarFunction("tan"),
      classOf[Tanh] -> CometScalarFunction("tanh"),
      classOf[ToDegrees] -> CometScalarFunction("degrees"),
      classOf[ToRadians] -> CometScalarFunction("radians"),
      classOf[Cot] -> CometScalarFunction("cot"),
      classOf[UnaryMinus] -> CometUnaryMinus,
      classOf[Unhex] -> CometUnhex,
      classOf[Abs] -> CometAbs,
      classOf[Bin] -> CometScalarFunction("bin"),
      classOf[Hypot] -> CometHypot,
      classOf[NaNvl] -> CometNaNvl,
      classOf[BRound] -> CometBRound,
      classOf[Conv] -> CometConv,
      classOf[Log1p] -> CometLog1p,
      classOf[Pmod] -> CometPmod,
      classOf[WidthBucket] -> CometWidthBucket,
      classOf[UnaryPositive] -> CometUnaryPositive)
  private[comet] val mathExpressions: Map[Class[_ <: Expression], CometExpressionSerde[_]] =
    baseMathExpressions ++ sparkVersionSpecificMathExpressions

  private[comet] val baseMapExpressions: Map[Class[_ <: Expression], CometExpressionSerde[_]] =
    Map(
      classOf[GetMapValue] -> CometMapExtract,
      classOf[MapKeys] -> CometMapKeys,
      classOf[MapEntries] -> CometMapEntries,
      classOf[MapValues] -> CometMapValues,
      classOf[MapFromArrays] -> CometMapFromArrays,
      classOf[MapFromEntries] -> CometMapFromEntries,
      classOf[MapConcat] -> CometMapConcat,
      classOf[StringToMap] -> CometStrToMap,
      classOf[MapFilter] -> CometMapFilter,
      classOf[TransformKeys] -> CometTransformKeys,
      classOf[TransformValues] -> CometTransformValues,
      classOf[MapZipWith] -> CometMapZipWith,
      classOf[CreateMap] -> CometCreateMap)
  private[comet] val mapExpressions: Map[Class[_ <: Expression], CometExpressionSerde[_]] =
    baseMapExpressions ++ sparkVersionSpecificMapExpressions

  private[comet] val structExpressions: Map[Class[_ <: Expression], CometExpressionSerde[_]] =
    Map(
      classOf[CreateNamedStruct] -> CometCreateNamedStruct,
      classOf[GetArrayStructFields] -> CometGetArrayStructFields,
      classOf[GetStructField] -> CometGetStructField,
      classOf[JsonToStructs] -> CometJsonToStructs,
      classOf[StructsToJson] -> CometStructsToJson,
      classOf[StructsToCsv] -> CometStructsToCsv)

  private val hashExpressions: Map[Class[_ <: Expression], CometExpressionSerde[_]] = Map(
    classOf[Crc32] -> CometScalarFunction("crc32"),
    classOf[Md5] -> CometScalarFunction("md5"),
    classOf[Murmur3Hash] -> CometMurmur3Hash,
    classOf[Sha2] -> CometSha2,
    classOf[XxHash64] -> CometXxHash64,
    classOf[Sha1] -> CometSha1)

  private[comet] val baseStringExpressions: Map[Class[_ <: Expression], CometExpressionSerde[_]] =
    Map(
      classOf[Ascii] -> CometScalarFunction("ascii"),
      classOf[BitLength] -> CometBitLength,
      classOf[Chr] -> CometScalarFunction("char"),
      classOf[ConcatWs] -> CometConcatWs,
      classOf[Concat] -> CometConcat,
      classOf[Contains] -> CometContains,
      classOf[EndsWith] -> CometEndsWith,
      classOf[GetJsonObject] -> CometGetJsonObject,
      classOf[InitCap] -> CometInitCap,
      classOf[Length] -> CometLength,
      classOf[Levenshtein] -> CometLevenshtein,
      classOf[Like] -> CometLike,
      classOf[Lower] -> CometLower,
      classOf[OctetLength] -> CometOctetLength,
      classOf[RegExpExtract] -> CometRegExpExtract,
      classOf[RegExpExtractAll] -> CometRegExpExtractAll,
      classOf[RegExpInStr] -> CometRegExpInStr,
      classOf[RegExpReplace] -> CometRegExpReplace,
      classOf[Reverse] -> CometReverse,
      classOf[RLike] -> CometRLike,
      classOf[StartsWith] -> CometStartsWith,
      classOf[StringInstr] -> CometStringInstr,
      classOf[StringRepeat] -> CometStringRepeat,
      classOf[StringReplace] -> CometStringReplace,
      classOf[StringRPad] -> CometStringRPad,
      classOf[StringLPad] -> CometStringLPad,
      classOf[StringSpace] -> CometScalarFunction("space"),
      classOf[StringSplit] -> CometStringSplit,
      classOf[StringTranslate] -> CometStringTranslate,
      classOf[StringTrim] -> CometStringTrim,
      classOf[StringTrimLeft] -> CometStringTrimLeft,
      classOf[StringTrimRight] -> CometStringTrimRight,
      classOf[Left] -> CometLeft,
      classOf[Right] -> CometRight,
      classOf[Substring] -> CometSubstring,
      classOf[SubstringIndex] -> CometSubstringIndex,
      classOf[Upper] -> CometUpper,
      classOf[Elt] -> CometElt,
      classOf[FindInSet] -> CometFindInSet,
      classOf[FormatNumber] -> CometFormatNumber,
      classOf[FormatString] -> CometFormatString,
      classOf[Overlay] -> CometOverlay,
      classOf[SoundEx] -> CometSoundEx,
      classOf[StringLocate] -> CometStringLocate,
      classOf[UnBase64] -> CometUnBase64,
      classOf[ToCharacter] -> CometToCharacter,
      classOf[ToNumber] -> CometToNumber,
      classOf[TryToNumber] -> CometTryToNumber,
      classOf[Mask] -> CometMask,
      classOf[Empty2Null] -> CometEmpty2Null)
  private[comet] val stringExpressions: Map[Class[_ <: Expression], CometExpressionSerde[_]] =
    baseStringExpressions ++ sparkVersionSpecificStringExpressions

  private val bitwiseExpressions: Map[Class[_ <: Expression], CometExpressionSerde[_]] = Map(
    classOf[BitwiseAnd] -> CometBitwiseAnd,
    classOf[BitwiseCount] -> CometBitwiseCount,
    classOf[BitwiseGet] -> CometBitwiseGet,
    classOf[BitwiseOr] -> CometBitwiseOr,
    classOf[BitwiseNot] -> CometBitwiseNot,
    classOf[BitwiseXor] -> CometBitwiseXor,
    classOf[ShiftLeft] -> CometShiftLeft,
    classOf[ShiftRight] -> CometShiftRight,
    classOf[ShiftRightUnsigned] -> CometScalarFunction("shiftrightunsigned"))

  private[comet] val temporalExpressions: Map[Class[_ <: Expression], CometExpressionSerde[_]] =
    Map(
      classOf[AddMonths] -> CometAddMonths,
      classOf[ConvertTimezone] -> CometConvertTimezone,
      classOf[DateAdd] -> CometDateAdd,
      classOf[DateDiff] -> CometDateDiff,
      classOf[DateFormatClass] -> CometDateFormat,
      classOf[DateFromUnixDate] -> CometDateFromUnixDate,
      classOf[Days] -> CometDays,
      classOf[DivideDTInterval] -> CometDivideDTInterval,
      classOf[Hours] -> CometHours,
      classOf[DateSub] -> CometDateSub,
      classOf[UnixDate] -> CometUnixDate,
      classOf[FromUnixTime] -> CometFromUnixTime,
      classOf[FromUTCTimestamp] -> CometFromUTCTimestamp,
      classOf[ToUTCTimestamp] -> CometToUTCTimestamp,
      classOf[GetTimestamp] -> CometGetTimestamp,
      classOf[LastDay] -> CometLastDay,
      classOf[Hour] -> CometHour,
      classOf[MakeDate] -> CometMakeDate,
      classOf[MakeTimestamp] -> CometMakeTimestamp,
      classOf[MakeYMInterval] -> CometMakeYMInterval,
      classOf[MakeDTInterval] -> CometMakeDTInterval,
      classOf[MakeInterval] -> CometMakeInterval,
      classOf[MultiplyDTInterval] -> CometMultiplyDTInterval,
      classOf[MultiplyYMInterval] -> CometMultiplyYMInterval,
      classOf[TimestampAdd] -> CometTimestampAdd,
      classOf[TimestampDiff] -> CometTimestampDiff,
      classOf[MicrosToTimestamp] -> CometMicrosToTimestamp,
      classOf[MillisToTimestamp] -> CometMillisToTimestamp,
      classOf[MonthsBetween] -> CometMonthsBetween,
      classOf[Minute] -> CometMinute,
      classOf[NextDay] -> CometNextDay,
      classOf[PreciseTimestampConversion] -> CometPreciseTimestampConversion,
      classOf[Second] -> CometSecond,
      classOf[SecondsToTimestamp] -> CometSecondsToTimestamp,
      classOf[TruncDate] -> CometTruncDate,
      classOf[TruncTimestamp] -> CometTruncTimestamp,
      classOf[ToUnixTimestamp] -> CometToUnixTimestamp,
      classOf[UnixMicros] -> CometUnixMicros,
      classOf[UnixMillis] -> CometUnixMillis,
      classOf[UnixSeconds] -> CometUnixSeconds,
      classOf[UnixTimestamp] -> CometUnixTimestamp,
      classOf[Year] -> CometYear,
      classOf[Month] -> CometMonth,
      classOf[DayOfMonth] -> CometDayOfMonth,
      classOf[DayOfWeek] -> CometDayOfWeek,
      classOf[WeekDay] -> CometWeekDay,
      classOf[DayOfYear] -> CometDayOfYear,
      classOf[WeekOfYear] -> CometWeekOfYear,
      classOf[Quarter] -> CometQuarter)

  private[comet] val urlExpressions: Map[Class[_ <: Expression], CometExpressionSerde[_]] = Map(
    classOf[ParseUrl] -> CometParseUrl)

  private val conversionExpressions: Map[Class[_ <: Expression], CometExpressionSerde[_]] = Map(
    classOf[Cast] -> CometCast)

  private val jsonExpressions: Map[Class[_ <: Expression], CometExpressionSerde[_]] = Map(
    classOf[LengthOfJsonArray] -> CometLengthOfJsonArray,
    classOf[SchemaOfJson] -> CometSchemaOfJson,
    classOf[JsonObjectKeys] -> CometJsonObjectKeys)

  private val csvExpressions: Map[Class[_ <: Expression], CometExpressionSerde[_]] =
    Map(classOf[CsvToStructs] -> CometCsvToStructs, classOf[SchemaOfCsv] -> CometSchemaOfCsv)

  private val xpathExpressions: Map[Class[_ <: Expression], CometExpressionSerde[_]] = Map(
    classOf[XPathBoolean] -> CometXPathBoolean,
    classOf[XPathShort] -> CometXPathShort,
    classOf[XPathInt] -> CometXPathInt,
    classOf[XPathLong] -> CometXPathLong,
    classOf[XPathFloat] -> CometXPathFloat,
    classOf[XPathDouble] -> CometXPathDouble,
    classOf[XPathString] -> CometXPathString,
    classOf[XPathList] -> CometXPathList)

  // TODO PromotePrecision
  private[comet] val baseMiscExpressions: Map[Class[_ <: Expression], CometExpressionSerde[_]] =
    Map(
      classOf[Alias] -> CometAlias,
      classOf[ApplyFunctionExpression] -> CometApplyFunctionExpression,
      classOf[AttributeReference] -> CometAttributeReference,
      classOf[BloomFilterMightContain] -> CometBloomFilterMightContain,
      classOf[CheckOverflow] -> CometCheckOverflow,
      classOf[Coalesce] -> CometCoalesce,
      classOf[Invoke] -> CometInvoke,
      classOf[KnownFloatingPointNormalized] -> CometKnownFloatingPointNormalized,
      classOf[KnownNotNull] -> CometKnownNotNull,
      classOf[KnownNullable] -> CometKnownNullable,
      classOf[Literal] -> CometLiteral,
      classOf[MakeDecimal] -> CometMakeDecimal,
      classOf[MonotonicallyIncreasingID] -> CometMonotonicallyIncreasingId,
      classOf[NativeUdfCall] -> CometNativeUdfCall,
      classOf[ScalarSubquery] -> CometScalarSubquery,
      classOf[ScalaUDF] -> CometScalaUDF,
      classOf[SparkPartitionID] -> CometSparkPartitionId,
      classOf[SortOrder] -> CometSortOrder,
      classOf[StaticInvoke] -> CometStaticInvoke,
      classOf[TryEval] -> CometTryEval,
      classOf[UnscaledValue] -> CometUnscaledValue,
      classOf[Uuid] -> CometUuid)
  private[comet] val miscExpressions: Map[Class[_ <: Expression], CometExpressionSerde[_]] =
    baseMiscExpressions ++ sparkVersionSpecificMiscExpressions

  /**
   * Mapping of Spark expression class to Comet expression handler.
   */
  // Every serde group, in merge order. A class must appear in one group only, which the
  // registration suite checks, so the order never decides which serde wins.
  private[comet] val serdeGroups
      : Seq[(String, Map[Class[_ <: Expression], CometExpressionSerde[_]])] =
    Seq(
      "math" -> mathExpressions,
      "hash" -> hashExpressions,
      "string" -> stringExpressions,
      "conditional" -> conditionalExpressions,
      "map" -> mapExpressions,
      "predicate" -> predicateExpressions,
      "struct" -> structExpressions,
      "bitwise" -> bitwiseExpressions,
      "misc" -> miscExpressions,
      "array" -> arrayExpressions,
      "temporal" -> temporalExpressions,
      "conversion" -> conversionExpressions,
      "url" -> urlExpressions,
      "json" -> jsonExpressions,
      "csv" -> csvExpressions,
      "xpath" -> xpathExpressions)

  val exprSerdeMap: Map[Class[_ <: Expression], CometExpressionSerde[_]] =
    serdeGroups.map(_._2).reduce(_ ++ _)

  /**
   * Mapping of Spark aggregate expression class to Comet expression handler.
   */
  val aggrSerdeMap: Map[Class[_], CometAggregateExpressionSerde[_]] = {
    val base: Map[Class[_], CometAggregateExpressionSerde[_]] = Map(
      classOf[ApproximatePercentile] -> CometApproxPercentile,
      classOf[HyperLogLogPlusPlus] -> CometApproxCountDistinct,
      classOf[Average] -> CometAverage,
      classOf[BitAndAgg] -> CometBitAndAgg,
      classOf[BitOrAgg] -> CometBitOrAgg,
      classOf[BitXorAgg] -> CometBitXOrAgg,
      classOf[BloomFilterAggregate] -> CometBloomFilterAggregate,
      classOf[CollectList] -> CometCollectList,
      classOf[CollectSet] -> CometCollectSet,
      classOf[Corr] -> CometCorr,
      classOf[Count] -> CometCount,
      classOf[CovPopulation] -> CometCovPopulation,
      classOf[CovSample] -> CometCovSample,
      classOf[First] -> CometFirst,
      classOf[Last] -> CometLast,
      classOf[Max] -> CometMax,
      classOf[MaxBy] -> CometMaxBy,
      classOf[Min] -> CometMin,
      classOf[MinBy] -> CometMinBy,
      classOf[Mode] -> CometMode,
      classOf[Percentile] -> CometPercentile,
      classOf[PivotFirst] -> CometPivotFirst,
      classOf[RegrIntercept] -> CometRegrIntercept,
      classOf[RegrR2] -> CometRegrR2,
      classOf[RegrReplacement] -> CometRegrReplacement,
      classOf[RegrSlope] -> CometRegrSlope,
      classOf[RegrSXY] -> CometRegrSXY,
      classOf[StddevPop] -> CometStddevPop,
      classOf[StddevSamp] -> CometStddevSamp,
      classOf[Sum] -> CometSum,
      classOf[VariancePop] -> CometVariancePop,
      classOf[VarianceSamp] -> CometVarianceSamp)
    base ++ sparkVersionSpecificAggregates
  }

  /**
   * Returns true if Spark can consume all the intermediate buffers produced by Comet. Used when a
   * Spark Final would otherwise consume a native Partial, including after shuffle fallback.
   */
  def allAggsSupportNativePartialToSparkFinal(aggExprs: Seq[AggregateExpression]): Boolean = {
    aggExprs.forall { aggExpr =>
      val fn = aggExpr.aggregateFunction
      aggrSerdeMap.get(fn.getClass).exists { handler =>
        handler
          .asInstanceOf[CometAggregateExpressionSerde[AggregateFunction]]
          .supportsNativePartialToSparkFinal(fn)
      }
    }
  }

  /**
   * Returns functions whose Spark intermediate buffers cannot safely be consumed by a Comet Final
   * or PartialMerge. This is independent of native Partial to Spark Final compatibility.
   */
  def aggsNotSupportingSparkPartialToNativeFinal(
      aggExprs: Seq[AggregateExpression]): Seq[AggregateFunction] = {
    aggExprs.map(_.aggregateFunction).filterNot(supportsSparkPartialToNativeFinal)
  }

  private def supportsSparkPartialToNativeFinal(fn: AggregateFunction): Boolean = {
    aggrSerdeMap.get(fn.getClass) match {
      case Some(handler) =>
        handler
          .asInstanceOf[CometAggregateExpressionSerde[AggregateFunction]]
          .supportsSparkPartialToNativeFinal(fn)
      case None => false
    }
  }

  //  A unique id for each expression. ~used to look up QueryContext during error creation.
  private val exprIdCounter = new AtomicLong(0)

  private def nextExprId(): Long = exprIdCounter.incrementAndGet()

  /**
   * Extract SQL context information (query text, line/position, object name) from the
   * expression's origin.
   *
   * @param expr
   *   The Spark expression to extract context from
   * @return
   *   Some(QueryContext) if origin is present, None otherwise
   */
  private def extractQueryContext(expr: Expression): Option[ExprOuterClass.QueryContext] = {
    val contexts = expr.origin.getQueryContext
    if (contexts != null && contexts.length > 0) {
      try {
        val ctx = contexts(0)
        // Check if this is a SQLQueryContext with additional fields
        ctx match {
          case sqlCtx: org.apache.spark.sql.catalyst.trees.SQLQueryContext =>
            val builder = ExprOuterClass.QueryContext
              .newBuilder()
              .setSqlText(sqlCtx.sqlText.getOrElse(""))
              .setStartIndex(sqlCtx.originStartIndex.getOrElse(ctx.startIndex))
              .setStopIndex(sqlCtx.originStopIndex.getOrElse(ctx.stopIndex))
              .setLine(sqlCtx.line.getOrElse(0))
              .setStartPosition(sqlCtx.startPosition.getOrElse(0))

            // Add optional fields if present
            sqlCtx.originObjectType.foreach(builder.setObjectType)
            sqlCtx.originObjectName.foreach(builder.setObjectName)

            Some(builder.build())
          case _ =>
            // Fallback: use only QueryContext interface methods
            val builder = ExprOuterClass.QueryContext
              .newBuilder()
              .setSqlText(ctx.fragment())
              .setStartIndex(ctx.startIndex())
              .setStopIndex(ctx.stopIndex())
              .setLine(0)
              .setStartPosition(0)

            if (ctx.objectType() != null && !ctx.objectType().isEmpty) {
              builder.setObjectType(ctx.objectType())
            }
            if (ctx.objectName() != null && !ctx.objectName().isEmpty) {
              builder.setObjectName(ctx.objectName())
            }

            Some(builder.build())
        }
      } catch {
        case _: Exception => None
      }
    } else {
      None
    }
  }

  /**
   * Attach a fresh `expr_id` and, when the expression's origin carries one, its `QueryContext` to
   * `protoExpr`. Native ANSI errors resolve their context by the `expr_id` of the `Expr` that
   * throws (see `register_query_context` and `ListExtract` in the native planner), so the
   * metadata has to sit on that `Expr`. The generic serde path applies this to the top-level
   * `Expr` it returns; a serde that nests a throwing expression inside a wrapper (e.g.
   * `CometElementAt`'s CASE-WHEN NULL guard) must also call it on the inner `Expr`, or that
   * expression's error renders without Spark's `== SQL ... ==` query context.
   */
  private[serde] def attachExprIdAndContext(expr: Expression, protoExpr: Expr): Expr = {
    val builder = protoExpr.toBuilder
    builder.setExprId(nextExprId())
    extractQueryContext(expr).foreach(builder.setQueryContext)
    builder.build()
  }

  /**
   * Returns whether `dt` is supported at a caller's data-type boundary.
   *
   * The defaults preserve expression-serde behavior: primitive types, `CalendarIntervalType`,
   * `TimeType`, and all `StringType` variants are accepted, while complex and ANSI interval types
   * are rejected. Sinks and native shuffle enable complex and ANSI interval types because their
   * Arrow IPC paths support them. Local scans additionally reject non-default strings, while JVM
   * columnar shuffle rejects ANSI intervals, calendar intervals, and duplicate struct field names
   * because its unsafe-row-to-Arrow path cannot handle them.
   *
   * Note that the option polarity is mixed: `allowComplex` and `allowIntervals` are restrictive
   * by default; the other four options are permissive by default.
   *
   * @param dt
   *   data type to check
   * @param allowComplex
   *   recursively allow non-empty structs, arrays, and maps
   * @param allowIntervals
   *   allow year-month and day-time interval types
   * @param allowCalendarInterval
   *   allow calendar interval types
   * @param allowTimeType
   *   allow Spark `TimeType`
   * @param allowAnyStringType
   *   allow non-default `StringType` variants such as collated strings; when false, only the
   *   default `StringType` is accepted
   * @param allowDuplicateStructFieldNames
   *   allow duplicate field names in nested structs
   */
  def supportedDataType(
      dt: DataType,
      allowComplex: Boolean = false,
      allowIntervals: Boolean = false,
      allowCalendarInterval: Boolean = true,
      allowTimeType: Boolean = true,
      allowAnyStringType: Boolean = true,
      allowDuplicateStructFieldNames: Boolean = true): Boolean = {
    def supported(dt: DataType): Boolean = dt match {
      case _: ByteType | _: ShortType | _: IntegerType | _: LongType | _: FloatType |
          _: DoubleType | _: BinaryType | _: TimestampType | _: TimestampNTZType |
          _: DecimalType | _: DateType | _: BooleanType | _: NullType =>
        true
      case CalendarIntervalType if allowCalendarInterval =>
        true
      case st: StringType if allowAnyStringType || st == StringType =>
        true
      case _: YearMonthIntervalType | _: DayTimeIntervalType if allowIntervals =>
        true
      case dt if allowTimeType && isTimeType(dt) =>
        true
      case s: StructType if allowComplex =>
        s.fields.nonEmpty &&
        (allowDuplicateStructFieldNames || !DataTypeSupport.hasDuplicateFieldNames(s.fields)) &&
        s.fields.forall(f => supported(f.dataType))
      case a: ArrayType if allowComplex =>
        supported(a.elementType)
      case m: MapType if allowComplex =>
        supported(m.keyType) && supported(m.valueType)
      case _ =>
        false
    }

    supported(dt)
  }

  /**
   * Serializes a Spark datatype to protobuf. Successful serialization preserves schema identity;
   * it does not imply native execution support. Callers must still apply the support gate for
   * their path, such as `supportedDataType` or `containsVariantType` for native operators.
   */
  def serializeDataType(dt: org.apache.spark.sql.types.DataType): Option[Types.DataType] =
    serializeDataType(dt, None, Seq.empty, includeFieldIds = true)

  /**
   * Preserves collection field IDs stored on the nearest Catalyst StructField when serializing a
   * Parquet write schema. Delta stores synthetic list and map IDs under paths relative to that
   * field, and resets the path whenever a nested struct introduces a new StructField.
   */
  private[comet] def serializeDataType(
      dt: org.apache.spark.sql.types.DataType,
      parentField: Option[StructField],
      fieldPath: Seq[String],
      includeFieldIds: Boolean): Option[Types.DataType] = {
    val typeId = dt match {
      case _: BooleanType => 0
      case _: ByteType => 1
      case _: ShortType => 2
      case _: IntegerType => 3
      case _: LongType => 4
      case _: FloatType => 5
      case _: DoubleType => 6
      case _: StringType => 7
      case _: BinaryType => 8
      case _: TimestampType => 9
      case _: DecimalType => 10
      case _: TimestampNTZType => 11
      case _: DateType => 12
      case _: NullType => 13
      case _: ArrayType => 14
      case _: MapType => 15
      case _: StructType => 16
      case dt if isTimeType(dt) => 17
      case _: YearMonthIntervalType => 18
      case _: DayTimeIntervalType => 19
      case CalendarIntervalType => 20
      case dt if isVariantType(dt) => 21
      case dt =>
        logWarning(s"Cannot serialize Spark data type: $dt")
        return None
    }

    val builder = ProtoDataType.newBuilder()
    builder.setTypeIdValue(typeId)

    // Decimal
    val dataType = dt match {
      case t: DecimalType =>
        val info = DataTypeInfo.newBuilder()
        val decimal = DecimalInfo.newBuilder()
        decimal.setPrecision(t.precision)
        decimal.setScale(t.scale)
        info.setDecimal(decimal)
        builder.setTypeInfo(info.build()).build()

      case a: ArrayType =>
        val elementPath = fieldPath :+ "element"
        val elementType =
          serializeDataType(a.elementType, parentField, elementPath, includeFieldIds)

        if (elementType.isEmpty) {
          return None
        }

        val info = DataTypeInfo.newBuilder()
        val list = ListInfo.newBuilder()
        list.setElementType(elementType.get)
        list.setContainsNull(a.containsNull)
        nestedParquetFieldId(parentField, elementPath, includeFieldIds)
          .foreach(list.setElementFieldId)

        info.setList(list)
        builder.setTypeInfo(info.build()).build()

      case m: MapType =>
        val keyPath = fieldPath :+ "key"
        val keyType = serializeDataType(m.keyType, parentField, keyPath, includeFieldIds)
        if (keyType.isEmpty) {
          return None
        }

        val valuePath = fieldPath :+ "value"
        val valueType = serializeDataType(m.valueType, parentField, valuePath, includeFieldIds)
        if (valueType.isEmpty) {
          return None
        }

        val info = DataTypeInfo.newBuilder()
        val map = MapInfo.newBuilder()
        map.setKeyType(keyType.get)
        map.setValueType(valueType.get)
        map.setValueContainsNull(m.valueContainsNull)
        nestedParquetFieldId(parentField, keyPath, includeFieldIds).foreach(map.setKeyFieldId)
        nestedParquetFieldId(parentField, valuePath, includeFieldIds).foreach(map.setValueFieldId)

        info.setMap(map)
        builder.setTypeInfo(info.build()).build()

      case s: StructType =>
        val info = DataTypeInfo.newBuilder()
        val struct = StructInfo.newBuilder()

        val fieldNames = s.map(_.name).asJava
        val fieldDatatypes = s.map { field =>
          val nestedParentField = parentField.map(_ => field)
          val nestedFieldPath = if (nestedParentField.isDefined) Seq(field.name) else Seq.empty
          serializeDataType(field.dataType, nestedParentField, nestedFieldPath, includeFieldIds)
        }
        val fieldNullable = s.map(f => Boolean.box(f.nullable)).asJava

        if (fieldDatatypes.exists(_.isEmpty)) {
          return None
        }

        struct.addAllFieldNames(fieldNames)
        struct.addAllFieldDatatypes(fieldDatatypes.map(_.get).asJava)
        struct.addAllFieldNullable(fieldNullable)

        val fieldIds = s.fields.map { f =>
          if (includeFieldIds && ParquetUtils.hasFieldId(f)) Some(ParquetUtils.getFieldId(f))
          else None
        }
        if (fieldIds.exists(_.isDefined)) {
          // Emit one FieldMetadata entry per nested field, parallel to field_names. Entries
          // for fields without an ID are empty so the slot index stays aligned.
          fieldIds.foreach { idOpt =>
            val metaBuilder = Types.DataType.FieldMetadata.newBuilder()
            idOpt.foreach { id =>
              metaBuilder.putMetadata(CometParquetUtils.PARQUET_FIELD_ID_META_KEY, id.toString)
            }
            struct.addFieldMetadata(metaBuilder.build())
          }
        }

        info.setStruct(struct)
        builder.setTypeInfo(info.build()).build()
      case _ => builder.build()
    }

    Some(dataType)
  }

  private def nestedParquetFieldId(
      parentField: Option[StructField],
      fieldPath: Seq[String],
      includeFieldIds: Boolean): Option[Int] = {
    val nestedIdsMetadataKey = "parquet.field.nested.ids"
    if (!includeFieldIds) {
      None
    } else {
      parentField.flatMap { field =>
        if (field.metadata.contains(nestedIdsMetadataKey)) {
          val nestedIds = field.metadata.getMetadata(nestedIdsMetadataKey)
          val nestedPath = fieldPath.mkString(".")
          if (nestedIds.contains(nestedPath)) {
            Some(Math.toIntExact(nestedIds.getLong(nestedPath)))
          } else {
            None
          }
        } else {
          None
        }
      }
    }
  }

  /**
   * This method does not promote the aggregate tree. Its arguments and filters are independent
   * roots and must be serialized through [[exprToProto]] to receive decimal promotion.
   */
  def aggExprToProto(
      aggExpr: AggregateExpression,
      inputs: Seq[Attribute],
      binding: Boolean,
      conf: SQLConf): Option[AggExpr] = {

    // Distinct aggregates with a single column are supported (e.g., COUNT(DISTINCT x),
    // SUM(DISTINCT x), AVG(DISTINCT x)). The multi-stage plan generated by Spark
    // guarantees distinct semantics through grouping — the native side does not need
    // to handle deduplication.
    // Multi-column distinct is only supported for COUNT (e.g., COUNT(DISTINCT x, y)).
    if (aggExpr.isDistinct
      && aggExpr.aggregateFunction.children.length > 1
      && aggExpr.aggregateFunction.prettyName != "count") {
      withFallbackReason(aggExpr, s"Multi-column distinct aggregate not supported for: $aggExpr")
      return None
    }

    val fn = aggExpr.aggregateFunction
    val cometExpr = aggrSerdeMap.get(fn.getClass)
    val protoAggExprOpt = cometExpr match {
      case Some(handler) =>
        val aggHandler = handler.asInstanceOf[CometAggregateExpressionSerde[AggregateFunction]]
        val exprConfName = aggHandler.getExprConfigName(fn)
        if (!CometConf.isExprEnabled(exprConfName)) {
          withFallbackReason(
            aggExpr,
            "Expression support is disabled. Set " +
              s"${CometConf.getExprEnabledConfigKey(exprConfName)}=true to enable it.")
          return None
        }
        aggHandler.getSupportLevel(fn) match {
          case Unsupported(notes) =>
            withFallbackReason(fn, notes.getOrElse(""))
            None
          case Incompatible(notes) =>
            val exprAllowIncompat = CometConf.isExprAllowIncompat(exprConfName)
            if (exprAllowIncompat) {
              if (notes.isDefined) {
                logWarning(
                  s"Comet supports $fn when " +
                    s"${CometConf.getExprAllowIncompatConfigKey(exprConfName)}=true " +
                    s"but has notes: ${notes.get}")
              }
              aggHandler.convert(aggExpr, fn, inputs, binding, conf)
            } else {
              val optionalNotes = notes.map(str => s" ($str)").getOrElse("")
              withFallbackReason(
                fn,
                s"$fn is not fully compatible with Spark$optionalNotes. To enable it anyway, " +
                  s"set ${CometConf.getExprAllowIncompatConfigKey(exprConfName)}=true. " +
                  s"${CometConf.COMPAT_GUIDE}.")
              None
            }
          case Compatible(notes, _) =>
            if (notes.isDefined) {
              logWarning(s"Comet supports $fn but has notes: ${notes.get}")
            }
            aggHandler.convert(aggExpr, fn, inputs, binding, conf)
        }
      case _ =>
        withFallbackReason(aggExpr, s"unsupported Spark aggregate function: ${fn.prettyName}")
        None
    }

    // Attach QueryContext and expr_id to the aggregate expression
    protoAggExprOpt.flatMap { protoAggExpr =>
      // Aggregate functions never route through the JVM codegen dispatcher, so reaching here
      // always means a native lowering. Recorded for the coverage stats in extended explain.
      withNativeExpr(fn, CometExplainInfo.exprDisplayName(fn))
      val builder = protoAggExpr.toBuilder
      builder.setExprId(nextExprId())

      // Serialize FILTER (WHERE ...) clause if present.
      // Spark only attaches the filter to Partial mode aggregates in an aggregate operator;
      // Final/PartialMerge never set it. Only the native aggregate operator honors the filter, so
      // decline any other mode carrying one rather than silently evaluating the aggregate over
      // the unfiltered input (window aggregates, which are Complete mode, are declined earlier in
      // CometWindowExec).
      if (aggExpr.filter.isDefined) {
        if (aggExpr.mode != Partial) {
          withFallbackReason(
            aggExpr,
            s"FILTER (WHERE ...) is not supported for aggregate mode ${aggExpr.mode}")
          return None
        }
        val filterProto = exprToProto(aggExpr.filter.get, inputs, binding)
        if (filterProto.isEmpty) {
          return None
        }
        builder.setFilter(filterProto.get)
      }

      extractQueryContext(fn).foreach { ctx =>
        builder.setQueryContext(ctx)
      }
      Some(builder.build())
    }
  }

  def evalModeToProto(evalMode: CometEvalMode.Value): ExprOuterClass.EvalMode = {
    evalMode match {
      case CometEvalMode.LEGACY => ExprOuterClass.EvalMode.LEGACY
      case CometEvalMode.TRY => ExprOuterClass.EvalMode.TRY
      case CometEvalMode.ANSI => ExprOuterClass.EvalMode.ANSI
      case _ => throw new IllegalStateException(s"Invalid evalMode $evalMode")
    }
  }

  /**
   * Convert a Spark expression to a protocol-buffer representation of a native Comet/DataFusion
   * expression.
   *
   * This method performs a transformation on the plan to handle decimal promotion and then calls
   * into the recursive method [[exprToProtoInternal]]. Use this entry point for independent roots
   * (including aggregate arguments and filters) and synthesized trees needing decimal promotion.
   * Serdes must use [[exprToProtoInternal]] for children of the already-promoted tree.
   *
   * @param expr
   *   The input expression
   * @param inputs
   *   The input attributes
   * @param binding
   *   Whether to bind the expression to the input attributes
   * @return
   *   The protobuf representation of the expression, or None if the expression is not supported.
   *   In the case where None is returned, the expression will be tagged with the reason(s) why it
   *   is not supported.
   */
  def exprToProto(
      expr: Expression,
      inputs: Seq[Attribute],
      binding: Boolean = true): Option[Expr] =
    CometExplainInfo.withExpressionFallbackReasonScope {
      CometMakeDate.unsupportedParentReason(expr) match {
        case Some(reason) =>
          withFallbackReason(expr, reason)
          None
        case None =>
          val newExpr = DecimalPrecision.promote(expr)
          val result = exprToProtoInternal(newExpr, inputs, binding)
          if (!(newExpr eq expr)) {
            // `promote` rebuilt the tree, so the tags landed on copies that the operator does
            // not hold. Lift them onto `expr` so the roll-ups in `CometExecRule`, which walk
            // the operator's own expressions, still see them. Skipped in the common case where
            // `promote` returned the same tree and there is nothing to lift.
            liftCoverageTags(newExpr, expr)
            if (result.isEmpty) {
              liftFallbackReasons(newExpr, expr)
            }
          }
          result
      }
    }

  /**
   * Convert an independent expression and return its current failure reasons before the scope
   * closes. Used by planning probes outside operator conversion, such as native range shuffle.
   * Ignore mutable tags and keep the probe's journal separate from any enclosing conversion.
   */
  def exprToProtoWithFallbackReasons(
      expr: Expression,
      inputs: Seq[Attribute],
      binding: Boolean = true): (Option[Expr], Set[String]) =
    CometExplainInfo.withFallbackReasonScope {
      val result = exprToProto(expr, inputs, binding)
      val reasons = if (result.isEmpty) {
        expr
          .collect { case e: Expression => e }
          .flatMap(CometExplainInfo.currentFallbackReasons)
          .toSet
      } else {
        Set.empty[String]
      }
      (result, reasons)
    }

  private def liftCoverageTags(from: Expression, to: Expression): Unit = {
    val exprs = from.collect { case e: Expression => e }
    Seq(CometExplainInfo.NATIVE_EXPRS, CometExplainInfo.CODEGEN_DISPATCH_EXPRS).foreach { tag =>
      appendTagValues(to, tag, CometExplainInfo.collectExprTagValues(exprs, tag))
    }
  }

  /**
   * Lift fallback reasons recorded during the current conversion in the rewritten tree onto the
   * original node, so that `CometExecRule.rollUpFallbackReasons` and extended explain can see
   * them. Without this the reason is attached to a copy that is not in the plan and is lost
   * entirely - see https://github.com/apache/datafusion-comet/issues/5230. Same copy-back that
   * the `Invoke` / `StaticInvoke` rewrites in `Spark4xCometExprShim` do.
   *
   * Callers are the serde paths that rebuild an expression tree before converting it, so the
   * reasons land on copies the operator does not hold: `DecimalPrecision.promote` here, and
   * `CometWindowExec`'s `DecimalAggregates` unwrapping.
   *
   * Reads the conversion journal, not tags: a shared literal may carry a tag copied from an
   * unrelated expression or an earlier query. Callers must run inside a fallback reason scope.
   *
   * Only called when conversion failed: a fallback reason states why an expression could not be
   * converted, so lifting one off a tree that converted fine would attribute a stale reason to an
   * operator that has no problem.
   */
  def liftFallbackReasons(from: Expression, to: Expression): Unit = {
    val reasons = mutable.Set.empty[String]
    from.foreach { e =>
      reasons ++= CometExplainInfo.currentFallbackReasons(e)
    }
    if (reasons.nonEmpty) {
      val _ = withFallbackReasons(to, reasons.toSet)
    }
  }

  /**
   * Convert a Spark expression to a protocol-buffer representation of a native Comet/DataFusion
   * expression.
   *
   * The caller owns decimal promotion: this method serializes children of an already-promoted
   * root without traversing them again. Literals and wrappers that introduce no decimal
   * arithmetic can also use this path. Newly synthesized arithmetic must enter through
   * [[exprToProto]]. Callers must run inside a fallback reason scope owned by the outer
   * [[exprToProto]] call or the enclosing operator conversion.
   *
   * @param expr
   *   The input expression
   * @param inputs
   *   The input attributes
   * @param binding
   *   Whether to bind the expression to the input attributes
   * @return
   *   The protobuf representation of the expression, or None if the expression is not supported.
   *   In the case where None is returned, the expression will be tagged with the reason(s) why it
   *   is not supported.
   */
  def exprToProtoInternal(
      expr: Expression,
      inputs: Seq[Attribute],
      binding: Boolean): Option[Expr] = {
    def convert[T <: Expression](expr: T, handler: CometExpressionSerde[T]): Option[Expr] = {
      val exprConfName = handler.getExprConfigName(expr)
      if (!CometConf.isExprEnabled(exprConfName)) {
        withFallbackReason(
          expr,
          "Expression support is disabled. Set " +
            s"${CometConf.getExprEnabledConfigKey(exprConfName)}=true to enable it.")
        return None
      }
      handler.getSupportLevel(expr) match {
        case Unsupported(notes) =>
          // `CodegenDispatchFallback` serdes have no native path for these cases either, but the
          // dispatcher can still run Spark's own `doGenCode` inside the Comet pipeline. Try that
          // before falling the projection back to Spark. No `[COMET-INFO]` hint here: unlike
          // `Incompatible`, there is no native opt-in for the user to flip, so log at debug level
          // to give anyone tracing why a projection stayed native something to go on.
          dispatchIfFallback(handler, expr, inputs, binding)
            .map { case (_, proto) =>
              logDebug(
                s"$expr has no native path (${notes.getOrElse("unsupported")}) but is routed " +
                  "through the JVM codegen dispatcher to stay in the Comet pipeline.")
              proto
            }
            .orElse {
              withFallbackReason(expr, notes.getOrElse(""))
              None
            }
        case Incompatible(notes) =>
          val exprAllowIncompat = CometConf.isExprAllowIncompat(exprConfName)
          if (exprAllowIncompat) {
            if (notes.isDefined) {
              logWarning(
                s"Comet supports $expr when " +
                  s"${CometConf.getExprAllowIncompatConfigKey(exprConfName)}=true " +
                  s"but has notes: ${notes.get}")
            }
            handler.convert(expr, inputs, binding)
          } else {
            // Expressions that opt in via `CodegenDispatchFallback` route their `Incompatible`
            // result through the JVM codegen dispatcher (Spark's own `doGenCode` inside the Comet
            // pipeline) so the projection stays native while still matching Spark. Everything
            // else falls back to Spark, as does a dispatcher that cannot handle the expression.
            val dispatched = dispatchIfFallback(handler, expr, inputs, binding).map {
              case (h, proto) =>
                val key = h.nativeOptInConfigKeyOverride
                  .getOrElse(CometConf.getExprAllowIncompatConfigKey(exprConfName))
                withInfo(expr, NativeOptIn.message(exprConfName, key))
                proto
            }
            dispatched.orElse {
              val optionalNotes = notes.map(str => s" ($str)").getOrElse("")
              withFallbackReason(
                expr,
                s"$expr is not fully compatible with Spark$optionalNotes. To enable it anyway, " +
                  s"set ${CometConf.getExprAllowIncompatConfigKey(exprConfName)}=true. " +
                  s"${CometConf.COMPAT_GUIDE}.")
              None
            }
          }
        case Compatible(notes, nativeOptIn) =>
          if (notes.isDefined) {
            logWarning(s"Comet supports $expr but has notes: ${notes.get}")
          }
          nativeOptIn.foreach { optIn =>
            withInfo(expr, NativeOptIn.message(exprConfName, optIn.configKey))
          }
          handler.convert(expr, inputs, binding)
      }
    }

    sparkVersionSpecificExprToProtoInternal(expr, inputs, binding)
      .orElse(expr match {

        case UnaryExpression(child) if expr.prettyName == "promote_precision" =>
          // `UnaryExpression` includes `PromotePrecision` for Spark 3.3
          // `PromotePrecision` is just a wrapper, don't need to serialize it.
          exprToProtoInternal(child, inputs, binding)

        case expr =>
          QueryPlanSerde.exprSerdeMap.get(expr.getClass) match {
            case Some(handler) =>
              convert(expr, handler.asInstanceOf[CometExpressionSerde[Expression]])
            case _ =>
              withFallbackReason(expr, s"${expr.prettyName} is not supported")
              None
          }
      })
      .map { protoExpr =>
        // Record that this expression stayed in the native pipeline, for the expression coverage
        // stats in extended explain. `CometScalaUDF.emitJvmCodegenDispatch` marks the expressions
        // it converted, so anything reaching here without that marker was lowered to a native
        // DataFusion expression.
        if (!isStructuralExpr(expr) &&
          expr.getTagValue(CometExplainInfo.DISPATCHED_SELF).isEmpty) {
          withNativeExpr(expr, CometExplainInfo.exprDisplayName(expr))
        }
        // Passthrough serdes such as Alias return an already-identified child expression.
        // Preserve that child's context instead of replacing it with the wrapper's origin.
        if (protoExpr.hasExprId) protoExpr else attachExprIdAndContext(expr, protoExpr)
      }
  }

  /**
   * Nodes that carry no computation of their own. They are excluded from the expression coverage
   * stats in extended explain because they appear in nearly every expression tree and would swamp
   * the names a user actually cares about.
   *
   * `CometExplainInfo.isNeverTagged` must be this set minus `Alias`: the read-side filter retains
   * aliases because [[liftCoverageTags]] uses them to hold names from rewritten children. Keep
   * both sets in sync. This coverage invariant does not exclude structural nodes from carrying
   * `FALLBACK_REASONS`.
   */
  private def isStructuralExpr(expr: Expression): Boolean = expr match {
    case _: Attribute | _: BoundReference | _: Literal | _: Alias => true
    case _ => false
  }

  /**
   * Creates a UnaryExpr by calling exprToProtoInternal for the provided child expression and then
   * invokes the supplied function to wrap this UnaryExpr in a top-level Expr.
   *
   * @param child
   *   Spark expression
   * @param inputs
   *   Inputs to the expression
   * @param f
   *   Function that accepts an Expr.Builder and a UnaryExpr and builds the specific top-level
   *   Expr
   * @return
   *   Some(Expr) or None if not supported
   */
  def createUnaryExpr(
      child: Expression,
      inputs: Seq[Attribute],
      binding: Boolean,
      f: (ExprOuterClass.Expr.Builder, ExprOuterClass.UnaryExpr) => ExprOuterClass.Expr.Builder)
      : Option[ExprOuterClass.Expr] = {
    val childExpr = exprToProtoInternal(child, inputs, binding)
    if (childExpr.isDefined) {
      // create the generic UnaryExpr message
      val inner = ExprOuterClass.UnaryExpr
        .newBuilder()
        .setChild(childExpr.get)
        .build()
      // call the user-supplied function to wrap UnaryExpr in a top-level Expr
      // such as Expr.IsNull or Expr.IsNotNull
      Some(
        f(
          ExprOuterClass.Expr
            .newBuilder(),
          inner).build())
    } else {
      None
    }
  }

  def createBinaryExpr(
      left: Expression,
      right: Expression,
      inputs: Seq[Attribute],
      binding: Boolean,
      f: (ExprOuterClass.Expr.Builder, ExprOuterClass.BinaryExpr) => ExprOuterClass.Expr.Builder)
      : Option[ExprOuterClass.Expr] = {
    val leftExpr = exprToProtoInternal(left, inputs, binding)
    val rightExpr = exprToProtoInternal(right, inputs, binding)
    if (leftExpr.isDefined && rightExpr.isDefined) {
      // create the generic BinaryExpr message
      val inner = ExprOuterClass.BinaryExpr
        .newBuilder()
        .setLeft(leftExpr.get)
        .setRight(rightExpr.get)
        .build()
      // call the user-supplied function to wrap BinaryExpr in a top-level Expr
      // such as Expr.And or Expr.Or
      Some(
        f(
          ExprOuterClass.Expr
            .newBuilder(),
          inner).build())
    } else {
      None
    }
  }

  /**
   * Serialize an associative boolean chain (`And` / `Or`) as a BALANCED `BinaryExpr` tree of
   * depth `O(log n)` instead of the natural left-deep `O(n)`. A query with many ANDed/ORed
   * predicates otherwise builds a proto nested deeper than protobuf's default recursion limit
   * (100), which overflows when the serialized plan is re-parsed -- on the JVM
   * (`OperatorOuterClass.Operator.parseFrom`, e.g. `findShuffleScanIndices` / explain) and in the
   * Rust prost decoder. Comet evaluates `And`/`Or` vectorially (both sides always evaluated, no
   * row-level short-circuit), so rebalancing the associative chain is semantically identical --
   * it only changes the proto's shape.
   *
   * `operands` are the flattened leaves of the chain (see [[flattenAssociative]]); `wrap` tags
   * each combined `BinaryExpr` as `And` or `Or`.
   */
  def createBalancedBinaryExpr(
      operands: Seq[Expression],
      inputs: Seq[Attribute],
      binding: Boolean,
      wrap: (
          ExprOuterClass.Expr.Builder,
          ExprOuterClass.BinaryExpr) => ExprOuterClass.Expr.Builder)
      : Option[ExprOuterClass.Expr] = {
    val protos = operands.map(exprToProtoInternal(_, inputs, binding))
    if (protos.exists(_.isEmpty)) {
      None
    } else {
      val leaves = protos.map(_.get).toIndexedSeq
      def build(slice: IndexedSeq[ExprOuterClass.Expr]): ExprOuterClass.Expr = {
        if (slice.length == 1) slice.head
        else {
          val mid = slice.length / 2
          val inner = ExprOuterClass.BinaryExpr
            .newBuilder()
            .setLeft(build(slice.slice(0, mid)))
            .setRight(build(slice.slice(mid, slice.length)))
            .build()
          wrap(ExprOuterClass.Expr.newBuilder(), inner).build()
        }
      }
      Some(build(leaves))
    }
  }

  /**
   * Flatten an associative binary chain into its leaf operands, in left-to-right order. `matches`
   * identifies the same operator (e.g. `case _: And => true`) and `children` extracts its two
   * operands. Used to rebalance deep `And`/`Or` chains before serialization (see
   * [[createBalancedBinaryExpr]]).
   *
   * Implemented with an explicit work stack and an accumulating buffer rather than recursion: the
   * chains that trigger this are left-deep and `O(n)` deep, so a recursive walk could itself
   * overflow the JVM stack, and `++`-accumulating the results would be `O(n^2)`.
   */
  def flattenAssociative(
      expr: Expression,
      matches: Expression => Boolean,
      children: Expression => (Expression, Expression)): Seq[Expression] = {
    val operands = ArrayBuffer.empty[Expression]
    var stack: List[Expression] = expr :: Nil
    while (stack.nonEmpty) {
      val current = stack.head
      stack = stack.tail
      if (matches(current)) {
        val (l, r) = children(current)
        // Push right before left so the left subtree is popped (and emitted) first, preserving
        // the original left-to-right operand order.
        stack = l :: r :: stack
      } else {
        operands += current
      }
    }
    operands.toSeq
  }

  def scalarFunctionExprToProtoWithReturnType(
      funcName: String,
      returnType: DataType,
      failOnError: Boolean,
      args: Option[Expr]*): Option[Expr] = {
    val builder = ExprOuterClass.ScalarFunc.newBuilder()
    builder.setFunc(funcName)
    builder.setFailOnError(failOnError)
    serializeDataType(returnType).flatMap { t =>
      builder.setReturnType(t)
      scalarFunctionExprToProto0(builder, args: _*)
    }
  }

  def scalarFunctionExprToProto(funcName: String, args: Option[Expr]*): Option[Expr] = {
    val builder = ExprOuterClass.ScalarFunc.newBuilder()
    builder.setFunc(funcName)
    builder.setFailOnError(false)
    scalarFunctionExprToProto0(builder, args: _*)
  }

  private def scalarFunctionExprToProto0(
      builder: ScalarFunc.Builder,
      args: Option[Expr]*): Option[Expr] = {
    args.foreach {
      case Some(a) => builder.addArgs(a)
      case _ =>
        return None
    }
    Some(ExprOuterClass.Expr.newBuilder().setScalarFunc(builder).build())
  }

  /**
   * The subexpressions that occur more than once in the expressions of the operator being
   * serialized, as Spark's subexpression elimination finds them. Where Spark eliminates them, it
   * evaluates each for every row, before the expressions that use them: in the generated code of
   * an aggregation always, and in a projection, such as a project, a shuffle's partitioning keys
   * or the prefix Spark computes for a sort's first key, only when
   * `spark.sql.subexpressionElimination.enabled` is on. A sort compares its later keys one by one
   * and never shares among them. In a filter's or a join's condition, a join's keys or an
   * aggregation's results, whether Spark shares depends on how it runs the operator (see
   * `certain`), so a function that would skip a shared subexpression that can raise falls back
   * there rather than guess. A dispatched expression falls back where it and Spark could evaluate
   * one of them, or one it repeats itself, on different rows, see `skipsSharedSubexpression`.
   * They are found on the first `canShortCircuitNulls` call for the operator (or
   * `canEvaluateSkippedEagerly` or `skipsSharedSubexpression`), so an operator without an
   * argument to skip never runs `EquivalentExpressions`. `None` outside
   * `withSharedSubexpressions`, where they are unknown. `canSkipEvaluation` counts only those
   * that can raise, see `cannotRaise`.
   */
  private val sharedSubexpressions = new DynamicVariable[Option[SharedSubexpressions]](None)

  private final class SharedSubexpressions(
      expressions: Seq[Expression],
      alwaysShared: Boolean,
      val certain: Boolean) {
    // Find shared nodes in Spark's original trees, then compare them after decimal promotion.
    lazy val common: Seq[Expression] =
      if (alwaysShared || SQLConf.get.subexpressionEliminationEnabled) {
        commonSubexpressions(expressions)
      } else {
        Nil
      }

    lazy val raising: Seq[Expression] = common.filterNot(cannotRaise)
  }

  /**
   * The subexpressions that occur more than once in `expressions`, decimal-promoted so they
   * compare equal to the promoted trees the serde converts.
   */
  private def commonSubexpressions(expressions: Seq[Expression]): Seq[Expression] = {
    val equivalence = new EquivalentExpressions
    expressions.foreach(equivalence.addExprTree(_))
    equivalence.getCommonSubexpressions.map(DecimalPrecision.promote)
  }

  /**
   * Whether evaluating `expr` on a row cannot raise, whatever the row holds. This fails closed:
   * an expression is assumed to raise unless it is listed. Casts between the types
   * `plainCastType` lists and numeric addition, subtraction, multiplication and division raise
   * only in the ANSI eval mode they carry. Integral division, remainder and `pmod` are kept to
   * the LEGACY eval mode and to operands that are not decimals: on a zero divisor they raise in
   * the TRY eval mode too, except a remainder on Spark 4, and a decimal quotient past 39 integral
   * digits raises in every mode. A decimal overflow check raises where it does not return NULL. A
   * cast Spark calls an up-cast raises only into a target `safeUpCastTarget` does not list, and a
   * cast of a literal only if evaluating it does. Some expressions raise in any mode, such as
   * `element_at` with the index 0, arithmetic that returns an interval, a date cast to a
   * timestamp and a string `concat` past the size limit, so those stay out.
   */
  private def cannotRaise(expr: Expression): Boolean =
    !expr.exists(!nodeCannotRaise(_))

  private def nodeCannotRaise(node: Expression): Boolean = {
    def plainArithmetic(a: BinaryExpression, mode: EvalMode.Value): Boolean =
      mode != EvalMode.ANSI && a.dataType.isInstanceOf[NumericType]
    def legacyArithmetic(a: BinaryExpression, mode: EvalMode.Value): Boolean =
      mode == EvalMode.LEGACY && a.dataType.isInstanceOf[NumericType] &&
        !a.children.exists(_.dataType.isInstanceOf[DecimalType])
    node match {
      case _: Literal | _: AttributeReference | _: BoundReference | _: GetStructField => true
      case _: CreateArray | _: CreateNamedStruct | _: Murmur3Hash | _: XxHash64 => true
      case _: BinaryComparison | _: IsNull | _: IsNotNull | _: Not | _: And | _: Or | _: In |
          _: InSet | _: IsNaN | _: Coalesce | _: If | _: CaseWhen =>
        true
      case _: Length | _: Upper | _: Lower | _: Substring | _: StartsWith | _: EndsWith |
          _: Contains | _: StringTrim | _: StringTrimLeft | _: StringTrimRight =>
        true
      case _: Year | _: Month | _: DayOfMonth => true
      case c: Cast if c.child.isInstanceOf[Literal] => evaluates(c)
      // An up-cast raises in no eval mode, except into a target outside the allow-list
      case c: Cast
          if Cast.canUpCast(c.child.dataType, c.dataType) && safeUpCastTarget(c.dataType) =>
        true
      case c: Cast =>
        evalMode(c) != CometEvalMode.ANSI && plainCastType(c.child.dataType) &&
        plainCastType(c.dataType)
      case c: CheckOverflow => c.nullOnOverflow
      case a: Add => plainArithmetic(a, a.evalMode)
      case a: Subtract => plainArithmetic(a, a.evalMode)
      case a: Multiply => plainArithmetic(a, a.evalMode)
      case a: Divide => plainArithmetic(a, a.evalMode)
      case a: IntegralDivide => legacyArithmetic(a, a.evalMode)
      case a: Remainder => legacyArithmetic(a, a.evalMode)
      case a: Pmod => legacyArithmetic(a, a.evalMode)
      case u: UnaryMinus => !u.failOnError && u.dataType.isInstanceOf[NumericType]
      case a: Abs => !a.failOnError && a.dataType.isInstanceOf[NumericType]
      case _ => false
    }
  }

  /**
   * Whether a cast to or from `dataType` outside the ANSI eval mode cannot raise. This fails
   * closed by listing the types that are known to be safe. Casts to or from dates, timestamps and
   * intervals are left out: some raise in every eval mode, such as a date cast to a timestamp,
   * which overflows `Math.multiplyExact` for a date past about the year 294247. Maps are left out
   * too, since a cast key can become NULL, and so are a CHAR or VARCHAR, whose length a cast
   * checks.
   */
  private def plainCastType(dataType: DataType): Boolean = dataType match {
    case _: CharType | _: VarcharType => false
    case _: NumericType | _: StringType | BooleanType | BinaryType | NullType => true
    case ArrayType(elementType, _) => plainCastType(elementType)
    case StructType(fields) => fields.forall(f => plainCastType(f.dataType))
    case _ => false
  }

  /**
   * Whether an up-cast to `dataType` cannot raise in any eval mode. This fails closed by listing
   * the target types known to be safe. A timestamp is left out: widening a date to one overflows
   * `Math.multiplyExact` for a date past about the year 294247. So are a CHAR or VARCHAR, whose
   * length a cast checks.
   */
  private def safeUpCastTarget(dataType: DataType): Boolean = dataType match {
    case _: CharType | _: VarcharType => false
    case _: NumericType | _: StringType | BooleanType | BinaryType | NullType | DateType |
        _: DayTimeIntervalType | _: YearMonthIntervalType =>
      true
    case ArrayType(elementType, _) => safeUpCastTarget(elementType)
    case MapType(keyType, valueType, _) =>
      safeUpCastTarget(keyType) && safeUpCastTarget(valueType)
    case StructType(fields) => fields.forall(f => safeUpCastTarget(f.dataType))
    case _ => false
  }

  /** Whether evaluating `expr`, which has no input, succeeds. */
  private def evaluates(expr: Expression): Boolean =
    try {
      expr.eval()
      true
    } catch {
      // Failing here, even for want of a time zone, counts as able to fail
      case NonFatal(_) => false
    }

  /**
   * Runs `f`, which serializes an operator whose expressions are `expressions`. Code that
   * serializes expressions outside an operator's conversion, such as when the plan runs, calls it
   * with the expressions Spark evaluates together, or no argument is skipped. `alwaysShared` is
   * for an aggregation, whose shared subexpressions Spark's generated code evaluates for every
   * row whatever `spark.sql.subexpressionElimination.enabled` says. An aggregation that Spark
   * runs without generated code shares none when it is off, and stays eager in Comet. `certain`
   * says whether Spark shares among `expressions` however it runs the operator. It does for a
   * projection in generated code (its interpreted fallback evaluates them lazily, as before), an
   * aggregation's function inputs, a shuffle's keys, a TakeOrderedAndProject's list and a sort's
   * first key, whose prefix is one projection that shares within that key as a project does. A
   * sort's later keys and a top-k ordering's keys are compared one by one and never share. A
   * filter's or a join's condition, a join's keys and an aggregation's results are uncertain:
   * their sharing depends on the Spark version, whole-stage codegen or the join side. Other
   * operators, such as an expand, a generate or a window, are uncertain as a conservative
   * default. Nothing is certain in the NO_CODEGEN factory mode, whose interpreted projections
   * evaluate a shared subexpression only when an expression asks for it.
   */
  def withSharedSubexpressions[T](
      expressions: Seq[Expression],
      alwaysShared: Boolean = false,
      certain: Boolean)(f: => T): T = {
    val interpreted = SQLConf.get
      .getConfString(SQLConf.CODEGEN_FACTORY_MODE.key)
      .equalsIgnoreCase(CodegenObjectFactoryMode.NO_CODEGEN.toString)
    sharedSubexpressions.withValue(
      Some(new SharedSubexpressions(expressions, alwaysShared, certain && !interpreted)))(f)
  }

  /**
   * Why an expression falls back where it would skip an argument holding a shared subexpression
   * that can raise in an operator whose sharing is uncertain (see `shortCircuitFallbackReason`).
   */
  val uncertainSharedSubexpressionReason: String =
    "An argument this expression skips after a NULL argument holds a subexpression that the " +
      "operator's other expressions share, and whether Spark evaluates it for every row " +
      "depends on how Spark runs this operator"

  /** Why an expression falls back where it can neither skip nor evaluate an argument eagerly. */
  val failingSharedSubexpressionReason: String =
    "An argument this expression skips after a NULL argument holds a subexpression that the " +
      "operator's other expressions share and that can fail, which Spark evaluates for every " +
      "row, and native execution can neither skip the argument nor evaluate all of it for " +
      "every row"

  /** The reasons a function that skips an argument after a NULL one may fall back. */
  val sharedSubexpressionReasons: Seq[String] =
    Seq(uncertainSharedSubexpressionReason, failingSharedSubexpressionReason)

  /**
   * Why the expression being converted falls back where neither `canShortCircuitNulls` nor
   * `canEvaluateSkippedEagerly` holds.
   */
  def shortCircuitFallbackReason: String =
    if (sharedSubexpressions.value.exists(!_.certain)) uncertainSharedSubexpressionReason
    else failingSharedSubexpressionReason

  /**
   * The arguments of `expr` that Spark's evaluation of a null-intolerant `BinaryExpression` or
   * `TernaryExpression` skips on a row where an earlier one is NULL: those after the first
   * nullable argument other than the last.
   */
  private def skippableArguments(expr: Expression): Seq[Expression] = {
    val firstNullable = expr.children.init.indexWhere(_.nullable)
    if (firstNullable < 0) Nil else expr.children.drop(firstNullable + 1)
  }

  /**
   * Whether native execution may skip the arguments of `expr` that Spark skips after a NULL one.
   * Not if one of them holds a subexpression that can raise and that the operator's expressions
   * share and Spark eliminates: Spark evaluates that for every row, and raises if it fails on a
   * row whose array is NULL. Nor, unless they cannot fail, outside `withSharedSubexpressions`,
   * where what they share is unknown. See `canEvaluateSkippedEagerly` for the other choice.
   */
  def canShortCircuitNulls(expr: Expression): Boolean =
    canSkipEvaluation(skippableArguments(expr))

  /**
   * Whether native execution may instead evaluate those arguments for every row, as Spark does
   * where everything in them that can fail lies inside a subexpression the operator's expressions
   * share: what else they hold cannot be observed. Only where Spark's sharing is certain (see
   * `withSharedSubexpressions`). True outside `withSharedSubexpressions`, where native execution
   * evaluates them for every row. Where neither this nor `canShortCircuitNulls` holds, `expr`
   * falls back to Spark.
   */
  def canEvaluateSkippedEagerly(expr: Expression): Boolean =
    sharedSubexpressions.value.forall { s =>
      s.certain &&
      skippableArguments(expr).forall(arg => failsOnlyShared(DecimalPrecision.promote(arg), s))
    }

  /** Whether an operator's conversion has set what its expressions share. */
  def inSharedSubexpressionScope: Boolean = sharedSubexpressions.value.isDefined

  private def failsOnlyShared(expr: Expression, shared: SharedSubexpressions): Boolean =
    shared.common.exists(_.semanticEquals(expr)) ||
      (nodeCannotRaise(expr) && expr.children.forall(failsOnlyShared(_, shared)))

  /**
   * Whether native execution may leave `skippable`, expressions that Spark evaluates only for
   * some rows, unevaluated on the rows Spark skips. Not if one of them holds a subexpression that
   * can raise and that the operator's expressions share and Spark eliminates, nor outside
   * `withSharedSubexpressions` unless none of them can fail; see `canShortCircuitNulls`.
   * Normalize both sides with decimal promotion so callers may pass either original or
   * already-promoted trees.
   */
  def canSkipEvaluation(skippable: Seq[Expression]): Boolean = {
    // Skipping what cannot fail is unobservable, and subexpression elimination never shares a
    // leaf, such as a column or a literal
    skippable.forall(e => e.isInstanceOf[LeafExpression] || cannotRaise(e)) ||
    sharedSubexpressions.value.exists { s =>
      !holdsSharedSubexpression(skippable, s.raising)
    }
  }

  /**
   * Whether a node of `expr` can skip a child holding a subexpression that Spark and the
   * dispatcher may evaluate on different rows. Spark evaluates one the operator's expressions
   * share for every row, but the dispatcher, compiling `expr` alone, can skip it and so miss an
   * ANSI error. While subexpression elimination is on, the dispatcher evaluates one `expr` itself
   * repeats for every row, and so can raise where Spark skips it. Where Spark is `certain` to
   * eliminate what the operator shares, a subexpression counts when it is only one of the two,
   * such as a repeat in a conditional branch, which Spark does not hoist. Elsewhere both count.
   * Only one that can raise counts: evaluating one that cannot on rows the other skips is
   * unobservable. False outside `withSharedSubexpressions`.
   */
  def skipsSharedSubexpression(expr: Expression): Boolean =
    sharedSubexpressions.value.exists { s =>
      lazy val repeated =
        if (SQLConf.get.subexpressionEliminationEnabled) commonSubexpressions(Seq(expr))
        else Nil
      def counts(e: Expression): Boolean =
        !cannotRaise(e) && (!s.certain ||
          s.common.exists(_.semanticEquals(e)) != repeated.exists(_.semanticEquals(e)))
      expr.exists { node =>
        val skippable = node match {
          // the divisor is evaluated first, so only the dividend (`left`) can be skipped
          case _: DivModLike | _: Pmod => node.children.take(1)
          // `StringLocate` evaluates `start`, its last child, first and skips the others on NULL
          case _: StringLocate => node.children.init
          // `ArrayJoin` evaluates a nullable replacement first and skips the rest when it is NULL
          case j: ArrayJoin if j.nullReplacement.exists(_.nullable) => node.children.init
          // Spark 3.x codegen evaluates both children first; 4.0 rewrites it to `ArrayInsert`
          case _: ArrayAppend => Nil
          // Spark's codegen evaluates children in order and skips the rest after a NULL one
          case _ => node.children.drop(1)
        }
        !skippable.forall(_.isInstanceOf[LeafExpression]) &&
        holdsSharedSubexpression(skippable, s.common ++ repeated, counts)
      }
    }

  private def holdsSharedSubexpression(
      exprs: Seq[Expression],
      shared: Seq[Expression],
      counts: Expression => Boolean = _ => true): Boolean =
    // Avoid decimal promotion when Spark shares nothing.
    shared.nonEmpty && exprs.exists { expr =>
      DecimalPrecision
        .promote(expr)
        .exists(e => shared.exists(_.semanticEquals(e)) && counts(e))
    }

  /**
   * Whether `expr` cannot raise an error for any row, so Comet may evaluate it for rows that
   * Spark skips. It answers from Spark's semantics, independently of the Rust function
   * `cannot_fail` in `case_when.rs`, which judges the physical expressions it is given. It is
   * conservative: an allowed expression whose children also cannot fail. Anything not listed is
   * treated as able to fail.
   */
  def cannotFail(expr: Expression): Boolean = {
    def numeric: Boolean = expr.dataType.isInstanceOf[NumericType]
    def nonAnsiNumeric(evalMode: EvalMode.Value): Boolean = evalMode != EvalMode.ANSI && numeric
    // Floating-point arithmetic never overflows into an error, even in ANSI mode
    def floating: Boolean = expr.dataType == FloatType || expr.dataType == DoubleType
    val nodeCannotFail = expr match {
      case _: Attribute | _: BoundReference | _: Literal => true
      case _: GetStructField => true
      case _: BinaryComparison | _: And | _: Or | _: Not | _: IsNull | _: IsNotNull => true
      case _: In | _: InSet | _: Greatest | _: Least => true
      case _: If | _: CaseWhen | _: Coalesce | _: IsNaN | _: NaNvl => true
      case _: KnownFloatingPointNormalized | _: NormalizeNaNAndZero => true
      case _: Substring | _: Upper | _: Lower | _: Length | _: OctetLength | _: BitLength => true
      case _: StringTrim | _: StringTrimLeft | _: StringTrimRight => true
      case _: StringReplace | _: InitCap => true
      // These fail only when the result would exceed 2GB, more than a row can hold
      case _: ConcatWs => true
      case c: Concat => c.children.nonEmpty && c.dataType == StringType
      case _: Reverse => expr.dataType == StringType
      case _: Year | _: Quarter | _: Month | _: DayOfMonth | _: DayOfWeek | _: WeekDay |
          _: DayOfYear | _: Hour | _: Minute | _: Second =>
        true
      case _: Murmur3Hash | _: XxHash64 | _: Md5 | _: Sha1 | _: Sha2 | _: Crc32 => true
      // Invalid input gives NaN or NULL, and a floating-point floor or ceil saturates to a long
      case _: Floor | _: Ceil | _: Sqrt | _: Exp | _: Log | _: Signum => true
      // Rounding an integer fails on overflow in ANSI mode; a decimal is never treated as safe
      case r: Round => roundCannotFail(r.dataType, r.ansiEnabled)
      case r: BRound => roundCannotFail(r.dataType, r.ansiEnabled)
      case c: Cast => CometCast.cannotFail(c)
      case _: UnaryPositive => true
      case u: UnaryMinus => floating || (!u.failOnError && numeric)
      case a: Abs => floating || (!a.failOnError && numeric)
      case a: Add => floating || nonAnsiNumeric(a.evalMode)
      case s: Subtract => floating || nonAnsiNumeric(s.evalMode)
      case m: Multiply => floating || nonAnsiNumeric(m.evalMode)
      case d: Divide => nonAnsiNumeric(d.evalMode)
      case d: IntegralDivide => nonAnsiNumeric(d.evalMode)
      case r: Remainder => nonAnsiNumeric(r.evalMode)
      case p: Pmod => nonAnsiNumeric(p.evalMode)
      case _ => false
    }
    nodeCannotFail && expr.children.forall(cannotFail)
  }

  private def roundCannotFail(dataType: DataType, ansiEnabled: Boolean): Boolean =
    dataType match {
      case FloatType | DoubleType => true
      case ByteType | ShortType | IntegerType | LongType => !ansiEnabled
      case _ => false
    }

  /**
   * The first sort key after the first that can fail. Spark's ordering evaluates a sort key only
   * for the rows whose earlier keys tie, but Comet evaluates every key over the whole batch, so
   * such a key may raise on a row that Spark skips
   * (https://github.com/apache/datafusion-comet/issues/7246). Under ANSI any key that
   * `cannotFail` does not accept counts. Otherwise a key counts when `raisesInAnyMode` flags it,
   * or when it holds a node still in ANSI mode that `cannotFail` does not accept, such as `b + 1`
   * in the ordering of a view created with ANSI on.
   */
  def laterSortKeyThatCanFail(sortOrder: Seq[SortOrder]): Option[SortOrder] = {
    val canFail: Expression => Boolean =
      if (SQLConf.get.ansiEnabled) e => !cannotFail(e)
      else e => raisesInAnyMode(e) || e.exists(n => hasAnsiEvalMode(n) && !cannotFail(n))
    sortOrder.drop(1).find(s => canFail(s.child))
  }

  /**
   * Whether `expr` was resolved in ANSI mode, whatever the session's setting is now. A view keeps
   * the configs it was created with, so its expressions keep their ANSI eval mode when it is
   * queried with ANSI off. Like `raisesInAnyMode`, it is best-effort: it covers arithmetic, casts
   * and the expressions listed here (https://github.com/apache/datafusion-comet/issues/7585).
   */
  private def hasAnsiEvalMode(expr: Expression): Boolean = expr match {
    case u: UnaryMinus => u.failOnError
    case a: Abs => a.failOnError
    case r: Round => r.ansiEnabled
    case r: BRound => r.ansiEnabled
    case e: ElementAt => e.failOnError
    case g: GetArrayItem => g.failOnError
    case e: Elt => e.failOnError
    // Spark 4.1 keeps the arithmetic eval mode inside a `NumericEvalContext`, so read it by name
    case a: Add => a.evalMode == EvalMode.ANSI
    case s: Subtract => s.evalMode == EvalMode.ANSI
    case m: Multiply => m.evalMode == EvalMode.ANSI
    case d: Divide => d.evalMode == EvalMode.ANSI
    case d: IntegralDivide => d.evalMode == EvalMode.ANSI
    case r: Remainder => r.evalMode == EvalMode.ANSI
    case p: Pmod => p.evalMode == EvalMode.ANSI
    case c: Cast => c.evalMode == EvalMode.ANSI
    case _ => expr.productIterator.contains(EvalMode.ANSI)
  }

  /**
   * With ANSI off, whether `expr` can still raise on a row that Spark's ordering skips, because
   * Spark raises for it in every mode. Comet 1.2 ran every TopK in Comet, so this only adds
   * safety over that release even though the list is best-effort
   * (https://github.com/apache/datafusion-comet/issues/7585). A Rust kernel that raises where
   * Spark does not, such as a timestamp cast of a year beyond chrono's range, raises in a
   * projection too and is left to its own issue
   * (https://github.com/apache/datafusion-comet/issues/7471).
   */
  private def raisesInAnyMode(expr: Expression): Boolean = {
    def constantWhere(e: Expression)(ok: Int => Boolean): Boolean =
      e.foldable && (e.eval() match {
        case null => true
        case v: Int => ok(v)
        case _ => false
      })
    expr.find {
      // assert_true is replaced by If(_, null, RaiseError) before planning
      case _: RaiseError | _: UserDefinedExpression => true
      // element_at(array, 0) raises INVALID_INDEX_OF_ZERO in every mode
      case e: ElementAt =>
        e.left.dataType.isInstanceOf[ArrayType] && !(e.right.foldable && e.right.eval() != 0)
      // an invalid pattern raises in every mode
      case r: RLike => !r.right.foldable
      // slice raises for a start of 0 or a negative length in every mode
      case s: Slice => !(constantWhere(s.start)(_ != 0) && constantWhere(s.length)(_ >= 0))
      // array_insert raises INVALID_INDEX_OF_ZERO in every mode
      case a: ArrayInsert => !constantWhere(a.posExpr)(_ != 0)
      // sequence raises for bounds that do not match the step in every mode
      case s: Sequence => !s.children.forall(_.foldable)
      case _ => false
    }.isDefined
  }

  /**
   * Has native execution evaluate the arguments of `scalarFunc`, the serialized `expr`, the way
   * Spark evaluates those of a null-intolerant `BinaryExpression` or `TernaryExpression`: each
   * argument after the first only for the rows where no earlier argument is NULL, unless
   * `canShortCircuitNulls` rules it out. Evaluating one that can fail, such as an ANSI cast of a
   * malformed string, over the whole batch would fail on a row that Spark returns NULL for
   * without evaluating it (#6613). Where the skip is ruled out, every argument is evaluated over
   * the whole batch if `canEvaluateSkippedEagerly` allows it, and otherwise `expr` falls back to
   * Spark. The arguments must be in the order Spark evaluates them, and the function must return
   * NULL wherever an argument other than the last is NULL. The native planner drops the guard
   * when every later argument can be evaluated for any row, such as a column or a literal.
   */
  def withNullShortCircuit(expr: Expression, scalarFunc: Option[Expr]): Option[Expr] =
    scalarFunc.flatMap { proto =>
      require(proto.hasScalarFunc, s"not a scalar function: $proto")
      val shortCircuit = canShortCircuitNulls(expr)
      if (shortCircuit) {
        Some(
          proto.toBuilder
            .setScalarFunc(proto.getScalarFunc.toBuilder.setNullShortCircuit(true))
            .build())
      } else if (canEvaluateSkippedEagerly(expr)) {
        Some(proto)
      } else {
        withFallbackReason(expr, shortCircuitFallbackReason)
        None
      }
    }

  /**
   * If `handler` is a `CodegenDispatchFallback`, run `expr` through the JVM codegen dispatcher
   * and return `Some((handler, proto))` on success; otherwise return `None`. Shared by the
   * `Unsupported` and (non-opt-in) `Incompatible` arms of `exprToProtoInternal` so they don't
   * each inline the same pattern match. Returning the matched handler lets the `Incompatible` arm
   * reach `nativeOptInConfigKeyOverride` without re-pattern-matching the same value.
   */
  private def dispatchIfFallback(
      handler: CometExpressionSerde[_],
      expr: Expression,
      inputs: Seq[Attribute],
      binding: Boolean): Option[(CodegenDispatchFallback, Expr)] = handler match {
    case h: CodegenDispatchFallback =>
      h.dispatchDeclineReason(expr) match {
        case Some(reason) =>
          withFallbackReason(
            expr,
            s"${CometExplainInfo.exprDisplayName(expr)}: codegen dispatch: $reason")
          None
        case None =>
          CometScalaUDF.emitJvmCodegenDispatch(expr, inputs, binding).map(h -> _)
      }
    case _ => None
  }

  // scalastyle:off
  /**
   * Align w/ Arrow's
   * [[https://github.com/apache/arrow-rs/blob/55.2.0/arrow-ord/src/rank.rs#L30-L40 can_rank]] and
   * [[https://github.com/apache/arrow-rs/blob/55.2.0/arrow-ord/src/sort.rs#L193-L215 can_sort_to_indices]]
   *
   * TODO: Include SparkSQL's [[YearMonthIntervalType]] and [[DayTimeIntervalType]]
   */
  // scalastyle:on
  def supportedScalarSortElementType(dt: DataType): Boolean = {
    dt match {
      // Collated strings require collation-aware ordering; Comet only compares raw bytes.
      case st: StringType if isStringCollationType(st) => false
      case _: ByteType | _: ShortType | _: IntegerType | _: LongType | _: FloatType |
          _: DoubleType | _: DecimalType | _: DateType | _: TimestampType | _: TimestampNTZType |
          _: BooleanType | _: BinaryType | _: StringType =>
        true
      case _ =>
        false
    }
  }

  def supportedSortType(op: SparkPlan, sortOrder: Seq[SortOrder]): Boolean = {
    // Both single- and multi-column sorts compare strings by raw bytes. Check nested types
    // before the single-column kernel restrictions, since multi-column keys bypass those.
    if (sortOrder.exists(order => hasNonDefaultStringCollation(order.dataType))) {
      withFallbackReason(op, "Sort does not support non-default string collation")
      false
    } else if (sortOrder.length == 1) {
      val canSort = sortOrder.head.dataType match {
        case ArrayType(elementType, _) => supportedScalarSortElementType(elementType)
        case MapType(_, valueType, _) => supportedScalarSortElementType(valueType)
        case _ => supportedScalarSortElementType(sortOrder.head.dataType)
      }
      if (!canSort) {
        withFallbackReason(
          op,
          s"Sort on single column of type ${sortOrder.head.dataType} is not supported")
        false
      } else {
        true
      }
    } else {
      true
    }
  }

}
