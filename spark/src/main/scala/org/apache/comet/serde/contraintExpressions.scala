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

import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression, KnownFloatingPointNormalized, KnownNotNull, KnownNullable, TaggingExpression}
import org.apache.spark.sql.catalyst.expressions.objects.AssertNotNull
import org.apache.spark.sql.catalyst.optimizer.NormalizeNaNAndZero
import org.apache.spark.sql.catalyst.trees.TreeNodeTag

import org.apache.comet.CometConf
import org.apache.comet.serde.QueryPlanSerde.{exprToProtoInternal, serializeDataType}

object CometKnownFloatingPointNormalized
    extends CometExpressionSerde[KnownFloatingPointNormalized] {

  override def getSupportLevel(expr: KnownFloatingPointNormalized): SupportLevel = {
    expr.child match {
      case normalized: NormalizeNaNAndZero =>
        val wrapped = normalized.child
        if (serializeDataType(wrapped.dataType).isDefined) {
          Compatible()
        } else {
          Unsupported(Some(s"Unsupported datatype ${wrapped.dataType}"))
        }
      case _ =>
        // Nested normalization (array / struct / map). KnownFloatingPointNormalized is a runtime
        // no-op tag, so defer to the child's serde: convert serializes the child directly and
        // falls back gracefully if it is unsupported.
        Compatible()
    }
  }

  override def convert(
      expr: KnownFloatingPointNormalized,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {

    expr.child match {
      case normalize: NormalizeNaNAndZero =>
        // Scalar float/double normalization: unwrap and emit the native NormalizeNaNAndZero node.
        // getSupportLevel has already verified the datatype is serializable.
        val wrapped = normalize.child
        val dataType = serializeDataType(wrapped.dataType).get
        val ex = exprToProtoInternal(wrapped, inputs, binding)
        val optExpr = ex.map { child =>
          val builder = ExprOuterClass.NormalizeNaNAndZero
            .newBuilder()
            .setChild(child)
            .setDatatype(dataType)
          ExprOuterClass.Expr.newBuilder().setNormalizeNanAndZero(builder).build()
        }
        optExpr

      case child =>
        // Nested normalization (array / struct / map). Spark 4.2 normalizes the inputs to
        // array_distinct and the array set operations by wrapping them as, e.g.,
        // `KnownFloatingPointNormalized(ArrayTransform(arr, x -> NormalizeNaNAndZero(x)))`.
        // `KnownFloatingPointNormalized` is a runtime no-op tag, so serialize the child directly
        // and let its serde (e.g. the ArrayTransform codegen dispatcher) carry the normalization.
        val optExpr = exprToProtoInternal(child, inputs, binding)
        optExpr
    }
  }
}

/**
 * `KnownNullable` and `KnownNotNull` (below) are Spark `TaggingExpression`s that only annotate a
 * child's nullability; both are runtime no-ops whose `eval` returns the child's value unchanged.
 * We serialize the child directly and drop the tag.
 */
private object CometTaggingExpression {
  def convert(
      expr: TaggingExpression,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val optExpr = exprToProtoInternal(expr.child, inputs, binding)
    optExpr
  }
}

/**
 * Spark's time-window resolution wraps window bounds in `KnownNullable`, so supporting it lets
 * those grouping queries run natively.
 */
object CometKnownNullable extends CometExpressionSerde[KnownNullable] {
  override def convert(
      expr: KnownNullable,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] =
    CometTaggingExpression.convert(expr, inputs, binding)
}

/**
 * Spark's `FileSourceStrategy` wraps the `_metadata` struct in `KnownNotNull` so the schema
 * advertises it as non-nullable without relying on `CreateStruct`'s own nullability inference.
 */
object CometKnownNotNull extends CometExpressionSerde[KnownNotNull] {
  override def convert(
      expr: KnownNotNull,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] =
    CometTaggingExpression.convert(expr, inputs, binding)
}

/**
 * Spark adds `AssertNotNull` when writing a nullable value into a `NOT NULL` column or struct
 * field of a V2 table, including UPDATE and MERGE assignments. The native check fails with the
 * same error as Spark.
 */
object CometAssertNotNull extends CometExpressionSerde[AssertNotNull] {

  /** Whether any of `exprs` holds an `AssertNotNull`. */
  def containsCheck(exprs: Seq[Expression]): Boolean =
    exprs.exists(_.exists(_.isInstanceOf[AssertNotNull]))

  /**
   * Tag set on an aggregate whose result expressions hold `AssertNotNull` and whose output a
   * limit in the same stage reads only part of. Spark evaluates the check only for the groups the
   * limit reads, so the aggregate stays in Spark.
   */
  val LimitedAggregateCheck: TreeNodeTag[Unit] = TreeNodeTag[Unit]("comet.limitedAggregateCheck")
  private val localLimitsOff =
    s"Comet runs this check only when ${CometConf.COMET_EXEC_LOCAL_LIMIT_ENABLED.key}=true, " +
      "so that it reads only the rows a LIMIT reads"

  // Spark puts a write's check directly under a LIMIT, and only a native local limit stops a
  // native projection from checking rows past it.
  override def getSupportLevel(expr: AssertNotNull): SupportLevel =
    if (CometConf.COMET_EXEC_LOCAL_LIMIT_ENABLED.get()) Compatible()
    else Unsupported(Some(localLimitsOff))

  override def getUnsupportedReasons(): Seq[String] = Seq(localLimitsOff)

  override def getCompatibleNotes(): Seq[String] = Seq(
    "Checks a whole batch at a time, so when a batch holds more than one bad value the error " +
      "can differ from Spark's. See \"Errors from AssertNotNull\" in the compatibility guide.")

  override def convert(
      expr: AssertNotNull,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    exprToProtoInternal(expr.child, inputs, binding).map { child =>
      ExprOuterClass.Expr
        .newBuilder()
        .setAssertNotNull(
          ExprOuterClass.AssertNotNull
            .newBuilder()
            .setChild(child)
            .setWalkedTypePath(expr.walkedTypePath.mkString("\n", "\n", "\n")))
        .build()
    }
  }
}
