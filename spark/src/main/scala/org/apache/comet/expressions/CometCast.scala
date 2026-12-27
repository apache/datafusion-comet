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

package org.apache.comet.expressions

import scala.util.Try

import org.apache.spark.SPARK_VERSION
import org.apache.spark.sql.catalyst.expressions.{Attribute, Cast, Expression, Literal}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, DataType, DataTypes, DateType, DecimalType, MapType, NullType, NumericType, StringType, StructType, TimestampNTZType, TimestampType}

import org.apache.comet.CometSparkSessionExtensions.{isSpark40Plus, withFallbackReason}
import org.apache.comet.DataTypeSupport.{containsDuplicateFieldNames, isComplexType}
import org.apache.comet.serde.{CodegenDispatchFallback, CometExpressionSerde, CometTimeZone, Compatible, ExprOuterClass, Incompatible, SparkFixes, SupportLevel, Unsupported}
import org.apache.comet.serde.ExprOuterClass.Expr
import org.apache.comet.serde.QueryPlanSerde.{evalModeToProto, exprToProtoInternal, serializeDataType}
import org.apache.comet.shims.{CometExprShim, CometTypeShim}

object CometCast
    extends CometExpressionSerde[Cast]
    with CometExprShim
    with CometTypeShim
    with CodegenDispatchFallback {

  private[comet] val duplicateStructFieldNamesReason: String =
    "Cast target contains a struct with duplicate field names"

  // Shared with CometNativeCastSuite so the asserted reason cannot drift from production.
  private[comet] val negativeScaleDecimalToStringReason: String =
    "Negative-scale decimal requires spark.sql.legacy.allowNegativeScaleOfDecimal=true"

  // The native decimal to integral kernels divide by 10^scale, which overflows for a negative
  // scale. A debug build panics on any batch with a value and a release build wraps the divisor,
  // so the cast is left to Spark. Shared with CometNativeCastSuite like the reason above.
  private[comet] val negativeScaleDecimalToIntegralReason: String =
    "Cast from a negative-scale decimal to an integral type is not supported"

  // Before SPARK-60843 (Spark 4.5+), Spark's Decimal.roundToNumeric converts expanded decimals
  // through DOUBLE for ANSI and TRY casts to TINYINT, SMALLINT, and INT, which can round up to
  // a neighboring integer or overflow. Arrow Decimal128 does not carry Spark's compact-vs-expanded
  // distinction, so route potentially affected types through the JVM codegen dispatcher by default.
  private[comet] val decimalToIntegralDoubleRoundingReason: String =
    "ANSI and TRY casts from high-precision/high-scale DECIMAL to TINYINT, SMALLINT, or INT " +
      "can round through DOUBLE in Spark prior to 4.5 (SPARK-60843), whereas the Rust cast " +
      "truncates the exact decimal (https://github.com/apache/datafusion-comet/issues/7866)"

  // `cast_decimal_to_timestamp` scale-aligns through 10^|scale| and overflows the same way.
  private[comet] val negativeScaleDecimalToTimestampReason: String =
    "Cast from a negative-scale decimal to TimestampType is not supported"

  // The integer to decimal kernels multiply by 10^|scale|, which overflows for a negative scale.
  private[comet] val negativeScaleDecimalFromIntegralReason: String =
    "Cast from an integral type to a negative-scale decimal is not supported"

  // When `spark.sql.legacy.castComplexTypesToString.enabled` is true, Spark wraps maps and
  // structs with `[]` (instead of `{}`) when casting to string, and omits NULL elements of
  // structs/maps/arrays (instead of rendering them as the literal "null"). Comet's native
  // cast only implements the default formatting, so with the flag enabled we route
  // array/map/struct to-string casts through the JVM codegen dispatcher via
  // `CodegenDispatchFallback`. The flag is internal in Spark 4.0 and defaults to false.
  private[comet] val legacyCastComplexTypesToStringReason: String =
    "spark.sql.legacy.castComplexTypesToString.enabled=true is not supported"

  // The generic `Cast from $fromType to $toType is not supported` template is unhelpful for a
  // collation rejection. An identity cast prints both sides identically, so it reads like a
  // nonsensical refusal of a string-to-string cast unless the reader already knows collation is
  // the cause. Named here, and shared with `CometCastCollatedStringSuite`, so the asserted reason
  // cannot drift from production. Follows the phrasing the other collation reasons use, e.g.
  // `CometReverse` in `collectionOperations.scala` and `ComparisonUtils` in `predicates.scala`.
  private[comet] val nonDefaultCollationReason: String =
    "Cast involving a non-default string collation is not supported " +
      "(https://github.com/apache/datafusion-comet/issues/4489)"

  private def legacyCastComplexTypesToString: Boolean =
    SQLConf.get
      .getConfString("spark.sql.legacy.castComplexTypesToString.enabled", "false")
      .toBoolean

  private def allowNegativeScaleOfDecimal: Boolean =
    SQLConf.get
      .getConfString("spark.sql.legacy.allowNegativeScaleOfDecimal", "false")
      .toBoolean

  // Spark rounds the shortest decimal string form of the value (`Double.toString`) rather
  // than its binary expansion, and Comet's native cast reproduces that. `Double.toString`
  // only emits the shortest round-trip form on JDK 19 and later (JDK-4511638); older JDKs
  // can emit an extra digit, so a value whose shortest form lands exactly on a rounding
  // tie at the target scale can round differently there.
  private val floatToDecimalJdkNote: String =
    "Rounding matches Spark on JDK 19 and later. On older JDKs, Spark's own result may " +
      "differ for values whose shortest decimal form falls exactly on a rounding tie"

  def supportedTypes: Seq[DataType] =
    Seq(
      DataTypes.BooleanType,
      DataTypes.ByteType,
      DataTypes.ShortType,
      DataTypes.IntegerType,
      DataTypes.LongType,
      DataTypes.FloatType,
      DataTypes.DoubleType,
      DataTypes.createDecimalType(10, 2),
      DataTypes.StringType,
      DataTypes.BinaryType,
      DataTypes.DateType,
      DataTypes.TimestampType,
      DataTypes.TimestampNTZType)

  // Note: `getIncompatibleReasons` / `getUnsupportedReasons` are intentionally not
  // overridden here. The per-pair `isSupported` matrix is the canonical source of cast
  // reasons: `cast.md` is generated directly from it (see `GenerateDocs.writeCastMatrixForMode`)
  // and EXPLAIN surfaces the per-pair reason via `getSupportLevel`. A single static sentence
  // would only duplicate the matrix and risk drifting from it.

  override def getSupportLevel(cast: Cast): SupportLevel = {
    if (cast.child.isInstanceOf[Literal]) {
      // A cast whose child is a literal is folded by Spark at planning time via `cast.eval()`
      // (see `convert`), so the cast never executes natively and the result matches Spark by
      // definition. `CometLiteral` then validates the resulting literal's data type, except
      // for `VariantType` which must be rejected here: the fold produces a `Literal[VariantType]`
      // that no downstream Comet serde can serialize.
      if (isVariantType(cast.child.dataType) || isVariantType(cast.dataType)) {
        return unsupported(cast.child.dataType, cast.dataType)
      }
      if (Try(cast.eval()).isFailure) {
        // The cast fails for this literal, and Spark's `ConstantFolding` kept it because it sits
        // in a conditional branch that may never run. Spark's own `Cast` must raise the error
        // only when a row reaches it, so route it through the JVM codegen dispatcher (or fall
        // back to Spark) rather than a native cast whose parsing could accept the literal.
        return Unsupported(Some(failedLiteralCastReason))
      }
      Compatible()
    } else if (CometTimeZone.nativeId(cast.timeZoneId).isEmpty) {
      CometTimeZone.supportLevel(cast.timeZoneId)
    } else if (canProduceNullMapKey(cast)) {
      // A failing key cast under TRY leaves a null key, which an Arrow map cannot hold. Checked
      // here at every depth, so a sibling's support level in `isSupported` cannot hide it.
      Unsupported(Some(tryCastNullMapKeyReason))
    } else {
      isSupported(cast.child.dataType, cast.dataType, cast.timeZoneId, evalMode(cast))
    }
  }

  override def convert(
      cast: Cast,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val cometEvalMode = evalMode(cast)
    cast.child match {
      case _: Literal =>
        exprToProtoInternal(Literal.create(cast.eval(), cast.dataType), inputs, binding)
      case _ =>
        if (isAlwaysCastToNull(cast.child.dataType, cast.dataType, cometEvalMode)) {
          exprToProtoInternal(Literal.create(null, cast.dataType), inputs, binding)
        } else {
          val childExpr = exprToProtoInternal(cast.child, inputs, binding)
          if (childExpr.isDefined) {
            castToProto(cast, cast.timeZoneId, cast.dataType, childExpr.get, cometEvalMode)
          } else {
            None
          }
        }
    }
  }

  private val failedLiteralCastReason: String =
    "Cast of a literal that fails to evaluate runs Spark's Cast so it fails only if reached"

//  Some casts like date -> int/byte / long are always null. Terminate early in planning
  private def isAlwaysCastToNull(
      fromType: DataType,
      toType: DataType,
      evalMode: CometEvalMode.Value): Boolean = {
    (fromType, toType) match {
      case (
            DataTypes.DateType,
            DataTypes.BooleanType | DataTypes.ByteType | DataTypes.ShortType |
            DataTypes.IntegerType | DataTypes.LongType | DataTypes.FloatType |
            DataTypes.DoubleType | _: DecimalType) if evalMode == CometEvalMode.LEGACY =>
        true
      case _ => false
    }
  }

  /**
   * Wrap an already serialized expression in a cast.
   */
  def castToProto(
      expr: Expression,
      timeZoneId: Option[String],
      dt: DataType,
      childExpr: Expr,
      evalMode: CometEvalMode.Value): Option[Expr] = {
    (serializeDataType(dt), CometTimeZone.nativeId(timeZoneId)) match {
      case (Some(dataType), Some(timeZone)) =>
        val castBuilder = ExprOuterClass.Cast.newBuilder()
        castBuilder.setChild(childExpr)
        castBuilder.setDatatype(dataType)
        castBuilder.setEvalMode(evalModeToProto(evalMode))
        castBuilder.setTimezone(timeZone)
        castBuilder.setIsSpark4Plus(isSpark40Plus)
        castBuilder.setDecimalZeroAnyExponent(
          SparkFixes.castsZeroWithAnyExponentToDecimal(SPARK_VERSION))
        castBuilder.setDecimalTinyToZero(SparkFixes.castsTinyStringToDecimalZero(SPARK_VERSION))
        // Spark does not apply the 38 integral-digit limit to a string cast to decimal with
        // spark.sql.legacy.allowNegativeScaleOfDecimal.
        castBuilder.setDecimalSkipIntegralDigitLimit(allowNegativeScaleOfDecimal)
        Some(
          ExprOuterClass.Expr
            .newBuilder()
            .setCast(castBuilder)
            .build())
      case (None, _) =>
        withFallbackReason(expr, s"Unsupported datatype in castToProto: $dt")
        None
      case (_, None) =>
        withFallbackReason(expr, CometTimeZone.unsupportedReason(timeZoneId))
        None
    }
  }

  def isSupported(
      fromType: DataType,
      toType: DataType,
      timeZoneId: Option[String],
      evalMode: CometEvalMode.Value): SupportLevel = {

    // Spark 4's `VariantType` (SPARK-45827) has no native counterpart in Comet, and the codegen
    // dispatcher also cannot serialize `VariantType` in the data args or return type. The
    // version-shimmed `isVariantType` returns false on Spark 3.x. Reporting `Unsupported` lets the
    // `CodegenDispatchFallback` mixin try the dispatcher and then fall back to Spark cleanly.
    if (isVariantType(fromType) || isVariantType(toType)) {
      return unsupported(fromType, toType)
    }

    // Check the entire target before the NullType and identity shortcuts below. Arrow Java can
    // collapse duplicate struct children even when the source reaches the target through a null,
    // array, map, or nested struct path.
    if (containsDuplicateFieldNames(toType)) {
      return Unsupported(Some(duplicateStructFieldNamesReason))
    }

    // Spark 4.0's collation metadata rides on `StringType`, but `serializeDataType` maps every
    // `StringType` to the same proto id, so a non-default collation is dropped on the way into
    // the native plan with no warning. Reject the cast outright rather than relying on the
    // pattern matching below, which only misses collated types because `DataTypes.StringType` is
    // the default-collation singleton and Scala pattern equality happens not to match. This runs
    // above the `fromType == toType` shortcut so that an identity cast on a collated type is
    // checked too, and `hasNonDefaultStringCollation` walks nested element, key, value, and field
    // types. The version-shimmed helper returns false on Spark 3.x, where collation does not
    // exist. See https://github.com/apache/datafusion-comet/issues/4489.
    //
    // `Unsupported` here means there is no native path, not that the plan falls back to Spark.
    // `CodegenDispatchFallback` offers the cast to the JVM codegen dispatcher first, and that
    // route is result-correct: see the note on `isSupportedDataType` in
    // `CometBatchKernelCodegen` for why a collated string is safe to admit there.
    if (hasNonDefaultStringCollation(fromType) || hasNonDefaultStringCollation(toType)) {
      return Unsupported(Some(nonDefaultCollationReason))
    }

    if (fromType == toType) {
      return Compatible()
    }

    if (toType == DataTypes.StringType && isComplexType(fromType) &&
      legacyCastComplexTypesToString) {
      return Unsupported(Some(legacyCastComplexTypesToStringReason))
    }

    (fromType, toType) match {
      case (_, d: DecimalType) if !d.scale.isValidByte =>
        Unsupported(Some(s"Decimal scale ${d.scale} does not fit in a signed byte"))
      case (NullType, _) => Compatible()
      case (dt: ArrayType, _: ArrayType) if dt.elementType == NullType => Compatible()
      case (ArrayType(DataTypes.DateType, _), ArrayType(toElementType, _))
          if toElementType != DataTypes.IntegerType && toElementType != DataTypes.StringType =>
        unsupported(fromType, toType)
      case (dt: ArrayType, DataTypes.StringType) =>
        isSupported(dt.elementType, DataTypes.StringType, timeZoneId, evalMode)
      case (dt: ArrayType, dt1: ArrayType) =>
        isSupported(dt.elementType, dt1.elementType, timeZoneId, evalMode)
      case (dt: DataType, _) if dt.typeName == "timestamp_ntz" =>
        toType match {
          case DataTypes.StringType => Compatible()
          case DataTypes.DateType => Compatible()
          case DataTypes.TimestampType => Compatible()
          case _ => unsupported(fromType, toType)
        }
      case (_: DecimalType, _: DecimalType) =>
        Compatible()
      case (DataTypes.StringType, _) =>
        canCastFromString(toType)
      case (_, DataTypes.StringType) =>
        canCastToString(fromType, timeZoneId, evalMode)
      case (DataTypes.TimestampType, _) =>
        canCastFromTimestamp(toType)
      case (d: DecimalType, _) =>
        canCastFromDecimal(d, toType, evalMode)
      case (DataTypes.BooleanType, _) =>
        canCastFromBoolean(toType, evalMode)
      case (DataTypes.ByteType, _) =>
        canCastFromByte(toType, evalMode)
      case (DataTypes.ShortType, _) =>
        canCastFromShort(toType, evalMode)
      case (DataTypes.IntegerType, _) =>
        canCastFromInt(toType, evalMode)
      case (DataTypes.LongType, _) =>
        canCastFromLong(toType, evalMode)
      case (DataTypes.FloatType, _) =>
        canCastFromFloat(toType)
      case (DataTypes.DoubleType, _) =>
        canCastFromDouble(toType)
      case (from_struct: StructType, to_struct: StructType) =>
        // `convert` replaces a top-level cast that is always null (DATE to a numeric or boolean
        // type in LEGACY mode) with a null literal, so the native cast never sees one. A struct
        // field or map entry does reach it, and there DATE to INT reinterprets the day count
        // (the kernel `unix_date` relies on) while the other targets raise an error. Arrays of
        // dates have their own rule above.
        combineSupportLevels(from_struct.fields.zip(to_struct.fields).map { case (a, b) =>
          if (isAlwaysCastToNull(a.dataType, b.dataType, evalMode)) {
            unsupported(fromType, toType)
          } else {
            isSupported(a.dataType, b.dataType, timeZoneId, evalMode)
          }
        })
      case (from_map: MapType, to_map: MapType) =>
        // Native cast_map_to_map recursively casts keys and values, so support is
        // determined by whether both inner casts are individually supported. As with struct
        // fields, a key or value cast that is always null has no Spark-compatible native kernel.
        if (isAlwaysCastToNull(from_map.keyType, to_map.keyType, evalMode) ||
          isAlwaysCastToNull(from_map.valueType, to_map.valueType, evalMode)) {
          unsupported(fromType, toType)
        } else {
          combineSupportLevels(
            Seq(
              isSupported(from_map.keyType, to_map.keyType, timeZoneId, evalMode),
              isSupported(from_map.valueType, to_map.valueType, timeZoneId, evalMode)))
        }
      case (DataTypes.DateType, toType) => canCastFromDate(toType, evalMode)
      case _ => unsupported(fromType, toType)
    }
  }

  private def canCastFromString(toType: DataType): SupportLevel = {
    toType match {
      case DataTypes.BooleanType =>
        Compatible()
      case DataTypes.ByteType | DataTypes.ShortType | DataTypes.IntegerType |
          DataTypes.LongType =>
        Compatible()
      case DataTypes.BinaryType =>
        Compatible()
      case DataTypes.FloatType | DataTypes.DoubleType =>
        Compatible()
      case _: DecimalType =>
        Compatible()
      case DataTypes.DateType =>
        // https://github.com/apache/datafusion-comet/issues/327
        Compatible(Some("Only supports years between 262143 BC and 262142 AD"))
      case DataTypes.TimestampType =>
        Compatible()
      case _: TimestampNTZType =>
        Compatible()
      case _ =>
        unsupported(DataTypes.StringType, toType)
    }
  }

  private def canCastToString(
      fromType: DataType,
      timeZoneId: Option[String],
      evalMode: CometEvalMode.Value): SupportLevel = {
    fromType match {
      case DataTypes.BooleanType => Compatible()
      case DataTypes.ByteType | DataTypes.ShortType | DataTypes.IntegerType |
          DataTypes.LongType =>
        Compatible()
      case DataTypes.DateType => Compatible()
      case DataTypes.TimestampType => Compatible()
      case DataTypes.FloatType | DataTypes.DoubleType =>
        Compatible(
          Some(
            "String formatting can differ for floating-point values near precision limits " +
              "or when scientific notation is used"))
      case d: DecimalType if d.scale < 0 =>
        // Negative-scale decimals require spark.sql.legacy.allowNegativeScaleOfDecimal=true.
        // When that config is enabled, Spark formats them using Java BigDecimal.toString()
        // which produces scientific notation (e.g. "1.23E+4"). Comet matches this behavior.
        // When the config is disabled, negative-scale decimals cannot be created in Spark,
        // so we mark this as incompatible to avoid native execution on unexpected inputs.
        val allowNegativeScale = allowNegativeScaleOfDecimal
        if (allowNegativeScale) Compatible()
        else Incompatible(Some(negativeScaleDecimalToStringReason))
      case _: DecimalType =>
        // Compatible across all eval modes: LEGACY uses cast_decimal128_to_utf8 which
        // replicates Java BigDecimal.toString() (scientific notation when adj_exp < -6);
        // TRY and ANSI fall through to DataFusion's plain-notation cast, which matches Spark.
        Compatible()
      case DataTypes.BinaryType =>
        Compatible()
      case StructType(fields) =>
        combineSupportLevels(fields.map { field =>
          isSupported(field.dataType, DataTypes.StringType, timeZoneId, evalMode)
        })
      case _ => unsupported(fromType, DataTypes.StringType)
    }
  }

  private def canCastFromTimestamp(toType: DataType): SupportLevel = {
    toType match {
      case DataTypes.BooleanType | DataTypes.ByteType | DataTypes.ShortType |
          DataTypes.IntegerType =>
        // https://github.com/apache/datafusion-comet/issues/352
        // this seems like an edge case that isn't important for us to support
        unsupported(DataTypes.TimestampType, toType)
      case DataTypes.LongType =>
        // https://github.com/apache/datafusion-comet/issues/352
        Compatible()
      case DataTypes.StringType => Compatible()
      case DataTypes.DateType => Compatible()
      case _: TimestampNTZType => Compatible()
      case _ => unsupported(DataTypes.TimestampType, toType)
    }
  }

  private def canCastFromBoolean(toType: DataType, evalMode: CometEvalMode.Value): SupportLevel =
    toType match {
      case DataTypes.ByteType | DataTypes.ShortType | DataTypes.IntegerType | DataTypes.LongType |
          DataTypes.FloatType | DataTypes.DoubleType =>
        Compatible()
      case _: TimestampType if evalMode == CometEvalMode.LEGACY =>
        Compatible()
      // Boolean -> Decimal has no native path. It is a rare cast and getting the
      // precision/scale/overflow behavior right in native code is not worth the complexity, so
      // the `CodegenDispatchFallback` mixin routes it through Spark's own generated code inside
      // the Comet pipeline instead.
      case _ => unsupported(DataTypes.BooleanType, toType)
    }

  private def canCastFromByte(toType: DataType, evalMode: CometEvalMode.Value): SupportLevel =
    toType match {
      case DataTypes.BooleanType =>
        Compatible()
      case DataTypes.ShortType | DataTypes.IntegerType | DataTypes.LongType =>
        Compatible()
      case d: DecimalType if d.scale < 0 =>
        Unsupported(Some(negativeScaleDecimalFromIntegralReason))
      case DataTypes.FloatType | DataTypes.DoubleType | _: DecimalType =>
        Compatible()
      case DataTypes.BinaryType if (evalMode == CometEvalMode.LEGACY) =>
        Compatible()
      case DataTypes.TimestampType =>
        Compatible()
      case _ =>
        unsupported(DataTypes.ByteType, toType)
    }

  private def canCastFromShort(toType: DataType, evalMode: CometEvalMode.Value): SupportLevel =
    toType match {
      case DataTypes.BooleanType =>
        Compatible()
      case DataTypes.ByteType | DataTypes.IntegerType | DataTypes.LongType =>
        Compatible()
      case d: DecimalType if d.scale < 0 =>
        Unsupported(Some(negativeScaleDecimalFromIntegralReason))
      case DataTypes.FloatType | DataTypes.DoubleType | _: DecimalType =>
        Compatible()
      case DataTypes.BinaryType if (evalMode == CometEvalMode.LEGACY) =>
        Compatible()
      case DataTypes.TimestampType =>
        Compatible()
      case _ =>
        unsupported(DataTypes.ShortType, toType)
    }

  private def canCastFromInt(toType: DataType, evalMode: CometEvalMode.Value): SupportLevel =
    toType match {
      case DataTypes.BooleanType =>
        Compatible()
      case DataTypes.ByteType | DataTypes.ShortType | DataTypes.LongType =>
        Compatible()
      case DataTypes.FloatType | DataTypes.DoubleType =>
        Compatible()
      case d: DecimalType if d.scale < 0 =>
        Unsupported(Some(negativeScaleDecimalFromIntegralReason))
      case _: DecimalType =>
        Compatible()
      case DataTypes.BinaryType if (evalMode == CometEvalMode.LEGACY) => Compatible()
      case DataTypes.TimestampType =>
        Compatible()
      case _ =>
        unsupported(DataTypes.IntegerType, toType)
    }

  private def canCastFromLong(toType: DataType, evalMode: CometEvalMode.Value): SupportLevel =
    toType match {
      case DataTypes.BooleanType =>
        Compatible()
      case DataTypes.ByteType | DataTypes.ShortType | DataTypes.IntegerType =>
        Compatible()
      case DataTypes.FloatType | DataTypes.DoubleType =>
        Compatible()
      case d: DecimalType if d.scale < 0 =>
        Unsupported(Some(negativeScaleDecimalFromIntegralReason))
      case _: DecimalType =>
        Compatible()
      case DataTypes.BinaryType if (evalMode == CometEvalMode.LEGACY) => Compatible()
      case DataTypes.TimestampType =>
        Compatible()
      case _ =>
        unsupported(DataTypes.LongType, toType)
    }

  private def canCastFromFloat(toType: DataType): SupportLevel = toType match {
    case DataTypes.BooleanType | DataTypes.DoubleType | DataTypes.ByteType | DataTypes.ShortType |
        DataTypes.IntegerType | DataTypes.LongType | DataTypes.TimestampType =>
      Compatible()
    case _: DecimalType =>
      Compatible(Some(floatToDecimalJdkNote))
    case _ =>
      unsupported(DataTypes.FloatType, toType)
  }

  private def canCastFromDouble(toType: DataType): SupportLevel = toType match {
    case DataTypes.BooleanType | DataTypes.FloatType | DataTypes.ByteType | DataTypes.ShortType |
        DataTypes.IntegerType | DataTypes.LongType | DataTypes.TimestampType =>
      Compatible()
    case _: DecimalType =>
      Compatible(Some(floatToDecimalJdkNote))
    case _ => unsupported(DataTypes.DoubleType, toType)
  }

  /**
   * Whether converting an expanded `DECIMAL(p, s)` (with `s >= 0`) to `DOUBLE` can round a
   * fractional value to a neighboring integer when casting to `TINYINT`, `SMALLINT`, or `INT`.
   * This holds iff `p >= 17` and `s` meets the target type's minimum scale: half a `DOUBLE` ulp
   * below `|minValue| + 1` is `2^-46` (TINYINT, scale >= 14), `2^-38` (SMALLINT, scale >= 12),
   * and `2^-22` (INT, scale >= 7). For `p <= 16`, every representable value is separated from
   * every integer by more than half a `DOUBLE` ulp.
   */
  private def decimalToIntegralMayRoundThroughDouble(
      fromType: DecimalType,
      toType: DataType): Boolean = {
    val minScale = toType match {
      case DataTypes.ByteType => 14
      case DataTypes.ShortType => 12
      case DataTypes.IntegerType => 7
      case _ => Int.MaxValue
    }
    fromType.precision >= 17 && fromType.scale >= minScale
  }

  private[comet] def canCastFromDecimal(
      fromType: DecimalType,
      toType: DataType,
      evalMode: CometEvalMode.Value,
      sparkVersion: String = SPARK_VERSION): SupportLevel =
    toType match {
      // The integral and timestamp kernels scale-align through a power of ten that overflows for
      // a negative scale. Matching each target group once keeps the scale check next to the list
      // it applies to. See issue #5013.
      case DataTypes.ByteType | DataTypes.ShortType | DataTypes.IntegerType |
          DataTypes.LongType =>
        if (fromType.scale < 0) {
          Unsupported(Some(negativeScaleDecimalToIntegralReason))
        } else if (evalMode != CometEvalMode.LEGACY &&
          !SparkFixes.truncatesDecimalToIntegralExactly(sparkVersion) &&
          decimalToIntegralMayRoundThroughDouble(fromType, toType)) {
          Incompatible(Some(decimalToIntegralDoubleRoundingReason))
        } else {
          Compatible()
        }
      case DataTypes.TimestampType =>
        if (fromType.scale < 0) {
          Unsupported(Some(negativeScaleDecimalToTimestampReason))
        } else {
          Compatible()
        }
      // Float and double are not gated on scale: `decimal128_to_f64` / `decimal128_to_f32`
      // round the exact decimal value once and handle a negative scale deliberately (#5684).
      case DataTypes.FloatType | DataTypes.DoubleType | DataTypes.BooleanType =>
        Compatible()
      case _ => Unsupported(Some(s"Cast from DecimalType to $toType is not supported"))
    }

  private def canCastFromDate(toType: DataType, evalMode: CometEvalMode.Value): SupportLevel =
    toType match {
      case DataTypes.TimestampType =>
        Compatible()
      case _: TimestampNTZType =>
        Compatible()
      case DataTypes.BooleanType | DataTypes.ByteType | DataTypes.ShortType |
          DataTypes.IntegerType | DataTypes.LongType | DataTypes.FloatType |
          DataTypes.DoubleType | _: DecimalType if evalMode == CometEvalMode.LEGACY =>
        Compatible()
      case _ => Unsupported(Some(s"Cast from DateType to $toType is not supported"))
    }

  private[comet] val tryCastNullMapKeyReason: String =
    "TRY_CAST of a map key that can fail produces a null key, which Arrow's map format " +
      "cannot hold (https://github.com/apache/datafusion-comet/issues/5995)"

  /**
   * Whether evaluating `cast` can produce a map with a null key. Under TRY a key cast that throws
   * becomes a null key, and Spark's `Cast.castMap` builds the result without rejecting it, so any
   * TRY cast that changes a map's key type at any depth can, unless the key cast cannot fail.
   * Arrow's map format requires a non-nullable key field, so no Comet path can hold that value.
   */
  private[comet] def canProduceNullMapKey(cast: Cast): Boolean =
    evalMode(cast) == CometEvalMode.TRY && mayNullMapKey(cast.child.dataType, cast.dataType)

  /**
   * Whether `cast` cannot raise an error for any value. A TRY cast returns NULL for a value it
   * cannot convert, and so does a LEGACY cast between the atomic types listed here. An ANSI cast
   * cannot fail only where the conversion is always exact, such as a widening one or a string to
   * its bytes. A cast to or from a timestamp is excluded in every mode: the Rust kernels go
   * through chrono, which rejects years Spark accepts, and raise even for TRY. So is a cast from
   * a date to a string, whose Rust formatting raises in every mode for such a year. Both are
   * checked at any depth, since a nested cast applies the same kernels to each element, field,
   * key and value (https://github.com/apache/datafusion-comet/issues/7471).
   */
  private[comet] def cannotFail(cast: Cast): Boolean = {
    val from = cast.child.dataType
    val to = cast.dataType
    !failsInAnyMode(cast) && (evalMode(cast) match {
      case CometEvalMode.TRY => true
      case CometEvalMode.LEGACY if isAtomicCastType(from) && isAtomicCastType(to) => true
      case _ if from.isInstanceOf[StringType] && to == DataTypes.BinaryType => true
      case _ => keyCastCannotFail(from, to)
    })
  }

  /**
   * Whether `cast` can raise whatever its eval mode: a cast to or from a timestamp, or from a
   * date to a string, at any depth, as `cannotFail` describes.
   */
  private def failsInAnyMode(cast: Cast): Boolean = {
    val from = cast.child.dataType
    val to = cast.dataType
    val hasTimestamp = Seq(from, to).exists(
      SupportLevel.containsType(_, classOf[TimestampType], classOf[TimestampNTZType]))
    val dateToString = SupportLevel.containsType(from, classOf[DateType]) &&
      SupportLevel.containsType(to, classOf[StringType])
    hasTimestamp || dateToString
  }

  // Timestamps are left out because `cannotFail` rejects them before reaching this check.
  private def isAtomicCastType(dataType: DataType): Boolean = dataType match {
    case _: NumericType | _: StringType | DataTypes.BooleanType | DataTypes.BinaryType |
        DataTypes.DateType =>
      true
    case _ => false
  }

  private def mayNullMapKey(fromType: DataType, toType: DataType): Boolean =
    (fromType, toType) match {
      case (MapType(fromKey, fromValue, _), MapType(toKey, toValue, _)) =>
        // An array or struct key cannot itself become null, but a map inside it still can.
        !mapKeyCastCannotFail(fromKey, toKey) || mayNullMapKey(fromKey, toKey) ||
        mayNullMapKey(fromValue, toValue)
      case (ArrayType(fromElement, _), ArrayType(toElement, _)) =>
        mayNullMapKey(fromElement, toElement)
      case (StructType(fromFields), StructType(toFields)) =>
        fromFields.zip(toFields).exists { case (from, to) =>
          mayNullMapKey(from.dataType, to.dataType)
        }
      case _ => false
    }

  private val numericWidening =
    Seq(
      DataTypes.ByteType,
      DataTypes.ShortType,
      DataTypes.IntegerType,
      DataTypes.LongType,
      DataTypes.FloatType,
      DataTypes.DoubleType)

  private def integralDigits(dataType: DataType): Option[Int] = dataType match {
    case DataTypes.ByteType => Some(3)
    case DataTypes.ShortType => Some(5)
    case DataTypes.IntegerType => Some(10)
    case DataTypes.LongType => Some(20)
    case _ => None
  }

  /**
   * Key casts that cannot throw, so cannot become a null key under TRY. Deliberately narrower
   * than Spark's `Cast.canUpCast`, which also admits date and timestamp conversions that overflow
   * `Math.multiplyExact` for extreme values. Anything not listed is treated as able to fail.
   */
  private def keyCastCannotFail(fromType: DataType, toType: DataType): Boolean =
    (fromType, toType) match {
      case _ if fromType == toType => true
      case (from, to) if numericWidening.contains(from) && numericWidening.contains(to) =>
        numericWidening.indexOf(from) < numericWidening.indexOf(to)
      case (from, to: DecimalType) if integralDigits(from).isDefined =>
        to.precision - to.scale >= integralDigits(from).get
      case (from: DecimalType, to: DecimalType) =>
        to.scale >= from.scale && to.precision - to.scale >= from.precision - from.scale
      case (
            _: NumericType | DataTypes.BooleanType | DataTypes.DateType | DataTypes.TimestampType,
            DataTypes.StringType) =>
        true
      case _ => false
    }

  /**
   * Key casts that cannot produce a null key under TRY, including casts whose element or field
   * failure leaves the key itself non-null. Wider than `keyCastCannotFail`, which `cannotFail`
   * uses for ANSI and must keep its stricter answer.
   */
  private def mapKeyCastCannotFail(fromType: DataType, toType: DataType): Boolean =
    keyCastCannotFail(fromType, toType) || ((fromType, toType) match {
      // TRY casts each element on its own, so a failing element becomes a null element and the
      // array or struct key itself is never null.
      case (_: ArrayType, _: ArrayType) | (_: StructType, _: StructType) => true
      case (DataTypes.BooleanType, to: DecimalType) => to.precision - to.scale >= 1
      case (DataTypes.BooleanType, _: NumericType) => true
      case (_: NumericType, DataTypes.BooleanType) => true
      case (DataTypes.DoubleType, DataTypes.FloatType) => true
      case (_: DecimalType, DataTypes.FloatType | DataTypes.DoubleType) => true
      case (
            DataTypes.TimestampType,
            DataTypes.LongType | DataTypes.BooleanType | DataTypes.DateType) =>
        true
      case (
            DataTypes.StringType | DataTypes.ByteType | DataTypes.ShortType |
            DataTypes.IntegerType | DataTypes.LongType,
            DataTypes.BinaryType) =>
        true
      case _ => false
    })

  private def unsupported(fromType: DataType, toType: DataType): Unsupported = {
    Unsupported(Some(s"Cast from $fromType to $toType is not supported"))
  }

  /**
   * Nested casts report the most restrictive child support level. `Unsupported` wins over
   * `Incompatible`, which wins over `Compatible`. Child order must not change the result.
   */
  private def combineSupportLevels(levels: Iterable[SupportLevel]): SupportLevel = {
    levels
      .collectFirst { case u: Unsupported => u }
      .orElse(levels.collectFirst { case i: Incompatible => i })
      .getOrElse(Compatible())
  }
}
