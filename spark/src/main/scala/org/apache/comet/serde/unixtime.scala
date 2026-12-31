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

import org.apache.spark.sql.catalyst.expressions.{Attribute, Cast, FromUnixTime, Literal, SecondsToTimestamp}
import org.apache.spark.sql.catalyst.util.TimestampFormatter
import org.apache.spark.sql.types.TimestampNTZType

import org.apache.comet.serde.QueryPlanSerde.{exprToProtoInternal, scalarFunctionExprToProto}

// TODO: Spark formats every `sec`, Comet does not. `seconds_to_timestamp` raises `long overflow`
// past about +/-9.2e12, where Spark wraps around, and the cast to TIMESTAMP_NTZ fails when the
// instant or its local time is outside chrono's years -262143 to 262142.
object CometFromUnixTime extends CometExpressionSerde[FromUnixTime] with CodegenDispatchFallback {

  // Applies even to the default format, which Comet executes natively.
  private val timestampRangeReason =
    "Comet raises an error for some values that Spark formats: timestamps whose UTC or " +
      "session-local year is outside -262143 to 262142, and seconds beyond about +/-9.2e12, " +
      "which overflow 64-bit microseconds and wrap around in Spark"

  // The native (DataFusion) path covers only the default pattern; documented as an unsupported
  // limitation of that path rather than an incompatibility (see #4575).
  private val formatReason =
    "Only the default datetime format pattern `yyyy-MM-dd HH:mm:ss` is supported"

  override def getIncompatibleReasons(): Seq[String] =
    Seq(timestampRangeReason)

  override def getUnsupportedReasons(): Seq[String] =
    Seq(formatReason)

  // A non-default format has no native (DataFusion) path, so it is `Unsupported`. Because
  // `CodegenDispatchFallback` is mixed in, an `Unsupported` result still stays in the Comet
  // pipeline via JVM codegen dispatch (Spark's own `doGenCode`) rather than falling back to Spark.
  //
  // Unlike the other datetime expressions, from_unixtime needs no collation guard: a collation can
  // only appear on the format argument, and any collated format is a non-default format, which is
  // already `Unsupported` here.
  override def getSupportLevel(expr: FromUnixTime): SupportLevel = {
    if (expr.format != Literal(TimestampFormatter.defaultPattern())) {
      Unsupported(Some(formatReason))
    } else if (CometTimeZone.nativeId(expr.timeZoneId).isEmpty) {
      CometTimeZone.supportLevel(expr.timeZoneId)
    } else {
      Incompatible(Some(timestampRangeReason))
    }
  }

  override def convert(
      expr: FromUnixTime,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    // getSupportLevel reports a non-default format as `Unsupported`, so it is routed to the
    // codegen dispatcher (or falls back) before reaching here; only the default pattern arrives.
    // `to_char` cannot find the local time of an instant past chrono-tz's transition table, so
    // give it a local time that Comet's cast has already resolved.
    val localTime = Cast(SecondsToTimestamp(expr.sec), TimestampNTZType, expr.timeZoneId)
    val localTimeExpr = exprToProtoInternal(localTime, inputs, binding)
    // TODO: DataFusion toChar does not support Spark datetime pattern format
    // https://github.com/apache/datafusion/issues/16577
    // https://github.com/apache/datafusion/issues/14536
    // After fixing these issues, use provided `format` instead of the manual replacement below
    val formatExpr = exprToProtoInternal(Literal("%Y-%m-%d %H:%M:%S"), inputs, binding)
    scalarFunctionExprToProto("to_char", localTimeExpr, formatExpr)
  }
}
