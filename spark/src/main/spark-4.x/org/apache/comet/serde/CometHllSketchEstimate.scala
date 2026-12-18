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

import org.apache.spark.sql.catalyst.expressions.{Attribute, HllSketchEstimate}
import org.apache.spark.sql.types.LongType

import org.apache.comet.serde.QueryPlanSerde.{exprToProtoInternal, scalarFunctionExprToProtoWithReturnType}

object CometHllSketchEstimate extends CometExpressionSerde[HllSketchEstimate] {
  private val incompatReason =
    "Comet uses a Rust DataSketches port; HLL estimates may differ slightly from Spark."

  private val errorReason =
    "Errors surface as plain Comet execution errors rather than Spark's SparkRuntimeException " +
      "with condition HLL_INVALID_INPUT_SKETCH_BUFFER (sqlState 22000), so the message and " +
      "error class differ when both engines fail. Comet may also reject a malformed sketch " +
      "that Spark reads, such as an HLL_8 image with a register above 63 or a nonzero " +
      "auxiliary count."

  override def getIncompatibleReasons(): Seq[String] =
    Seq(incompatReason, errorReason)

  override def getSupportLevel(expr: HllSketchEstimate): SupportLevel =
    Incompatible(Some(incompatReason))

  override def convert(
      expr: HllSketchEstimate,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val childExpr = exprToProtoInternal(expr.child, inputs, binding)
    val estimateExpr = scalarFunctionExprToProtoWithReturnType(
      "hll_sketch_estimate",
      LongType,
      failOnError = false,
      childExpr)
    estimateExpr
  }
}
