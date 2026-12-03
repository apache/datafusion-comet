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

package org.apache.comet

import org.scalatest.funsuite.AnyFunSuite

import org.apache.spark.sql.catalyst.expressions.{AttributeReference, Cast, Literal}
import org.apache.spark.sql.types.{ArrayType, ByteType, DataType, DataTypes, DateType, DecimalType, DoubleType, FloatType, IntegerType, LongType, MapType, NullType, ShortType, StringType, StructField, StructType, TimestampNTZType, TimestampType, TimeType}

import org.apache.comet.expressions.{CometCast, CometEvalMode}
import org.apache.comet.serde.{Compatible, Unsupported}

/**
 * Pins `CometCast`'s explicit `TimeType` rejection (Spark 4.1+,
 * https://github.com/apache/datafusion-comet/issues/4490).
 *
 * `CometCast` has no native kernels for `TimeType`, and `serializeDataType` maps every
 * `TimeType(precision)` to a single proto type id. `CometCast.isSupported` rejects casts
 * involving `TimeType` (including identity, null-source, precision-changing, and nested cases)
 * ahead of its shortcuts with `Unsupported(Some(CometCast.timeTypeCastReason))`. At runtime,
 * `CodegenDispatchFallback` routes non-literal casts through the JVM codegen dispatcher when
 * enabled, while literal casts continue to fold at planning time via `CometCast.getSupportLevel`.
 */
class CometCastTimeTypeSuite extends AnyFunSuite {

  private val time0 = TimeType(0)
  private val time6 = TimeType(6)
  private val evalModes = Seq(CometEvalMode.LEGACY, CometEvalMode.TRY, CometEvalMode.ANSI)

  private def structWith(dt: DataType): StructType = StructType(Seq(StructField("t", dt)))

  private def assertUnsupportedTimeCast(fromType: DataType, toType: DataType): Unit = {
    evalModes.foreach { evalMode =>
      assert(
        CometCast.isSupported(fromType, toType, None, evalMode) ==
          Unsupported(Some(CometCast.timeTypeCastReason)),
        s"expected Unsupported(timeTypeCastReason) for $fromType -> $toType under $evalMode")
    }
  }

  private def assertCompatible(fromType: DataType, toType: DataType): Unit = {
    evalModes.foreach { evalMode =>
      CometCast.isSupported(fromType, toType, None, evalMode) match {
        case _: Compatible =>
        case other =>
          fail(s"expected Compatible for $fromType -> $toType under $evalMode, got $other")
      }
    }
  }

  test("CometTypeShim detects scalar and nested TimeType") {
    assert(CometCast.timeType.contains(TimeType()))
    assert(CometCast.isTimeType(time0))
    assert(CometCast.isTimeType(time6))
    assert(!CometCast.isTimeType(TimestampType))
    assert(!CometCast.isTimeType(TimestampNTZType))
    assert(CometCast.containsTimeType(time6))
    assert(CometCast.containsTimeType(ArrayType(time6)))
    assert(CometCast.containsTimeType(structWith(time0)))
    assert(CometCast.containsTimeType(MapType(time6, IntegerType)))
    assert(CometCast.containsTimeType(MapType(IntegerType, time0)))
    assert(!CometCast.containsTimeType(ArrayType(TimestampType)))
    assert(!CometCast.containsTimeType(structWith(DateType)))
  }

  test("scalar casts to and from TimeType report explicit Unsupported reason") {
    assertUnsupportedTimeCast(StringType, time6)
    assertUnsupportedTimeCast(StringType, time0)
    assertUnsupportedTimeCast(time6, StringType)
    assertUnsupportedTimeCast(time0, StringType)
    Seq(ByteType, ShortType, IntegerType, LongType, FloatType, DoubleType, DecimalType(18, 6))
      .foreach { target =>
        assertUnsupportedTimeCast(time6, target)
      }
  }

  test("TimeType precision-changing and identity casts report explicit Unsupported reason") {
    assertUnsupportedTimeCast(time6, time0)
    assertUnsupportedTimeCast(time0, time6)
    assertUnsupportedTimeCast(time6, time6)
    assertUnsupportedTimeCast(time0, time0)
  }

  test("null-source casts to TimeType report explicit Unsupported reason") {
    assertUnsupportedTimeCast(NullType, time6)
    assertUnsupportedTimeCast(ArrayType(NullType), ArrayType(time6))
  }

  test("nested casts containing TimeType report explicit Unsupported reason") {
    assertUnsupportedTimeCast(ArrayType(time6), ArrayType(time0))
    assertUnsupportedTimeCast(ArrayType(time6), ArrayType(time6))
    assertUnsupportedTimeCast(ArrayType(time6), DataTypes.StringType)
    assertUnsupportedTimeCast(structWith(time6), structWith(time0))
    assertUnsupportedTimeCast(structWith(time6), structWith(time6))
    assertUnsupportedTimeCast(structWith(time6), DataTypes.StringType)

    val structFrom = StructType(Seq(StructField("a", IntegerType), StructField("t", time6)))
    val structTo =
      StructType(Seq(StructField("a", DataTypes.StringType), StructField("t", time6)))
    assertUnsupportedTimeCast(structFrom, structTo)

    assertUnsupportedTimeCast(MapType(time6, IntegerType), MapType(time6, LongType))
    assertUnsupportedTimeCast(MapType(IntegerType, time6), MapType(LongType, time6))
  }

  test("getSupportLevel rejects non-literal TimeType casts but preserves literal folding") {
    val timeAttr = AttributeReference("t", time6)()
    val strAttr = AttributeReference("s", StringType)()

    assert(
      CometCast.getSupportLevel(Cast(timeAttr, StringType, Some("UTC"))) ==
        Unsupported(Some(CometCast.timeTypeCastReason)))
    assert(
      CometCast.getSupportLevel(Cast(strAttr, time6, Some("UTC"))) ==
        Unsupported(Some(CometCast.timeTypeCastReason)))
    assert(
      CometCast.getSupportLevel(Cast(timeAttr, time0, Some("UTC"))) ==
        Unsupported(Some(CometCast.timeTypeCastReason)))

    assert(
      CometCast
        .getSupportLevel(Cast(Literal("12:34:56"), time6, Some("UTC")))
        .isInstanceOf[Compatible])
    assert(
      CometCast
        .getSupportLevel(Cast(Literal.create(45296000000000L, time6), StringType, Some("UTC")))
        .isInstanceOf[Compatible])
    assert(
      CometCast
        .getSupportLevel(Cast(Literal.create(null, NullType), time6, Some("UTC")))
        .isInstanceOf[Compatible])
  }

  test("non-TimeType casts are untouched by the TimeType guard") {
    assertCompatible(StringType, IntegerType)
    assertCompatible(TimestampType, StringType)
    assertCompatible(DateType, TimestampNTZType)
    assertCompatible(ArrayType(IntegerType), ArrayType(LongType))
    assertCompatible(structWith(IntegerType), structWith(LongType))
    assertCompatible(MapType(StringType, IntegerType), MapType(StringType, LongType))
  }
}
