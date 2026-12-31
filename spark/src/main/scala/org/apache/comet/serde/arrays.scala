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

import scala.annotation.tailrec
import scala.jdk.CollectionConverters._

import org.apache.spark.SPARK_VERSION
import org.apache.spark.sql.catalyst.expressions.{Add, And, ArrayAggregate, ArrayAppend, ArrayContains, ArrayDistinct, ArrayExcept, ArrayExists, ArrayFilter, ArrayForAll, ArrayInsert, ArrayIntersect, ArrayJoin, ArrayMax, ArrayMin, ArrayPosition, ArrayRemove, ArraySort, ArraysOverlap, ArraysZip, ArrayTransform, ArrayUnion, Attribute, AttributeReference, BinaryComparison, BinaryExpression, BoundReference, CaseWhen, Cast, Coalesce, Contains, CreateArray, Divide, ElementAt, EmptyRow, EndsWith, EqualTo, EvalMode, Expression, Flatten, GetArrayItem, GetStructField, GreaterThan, HigherOrderFunction, If, In, InSet, IntegralDivide, IsNaN, IsNotNull, IsNull, LambdaFunction, Length, LessThan, Literal, Lower, Multiply, NamedLambdaVariable, Not, Or, Remainder, Reverse, Sequence, Size, Slice, SortArray, StartsWith, Substring, Subtract, Upper, ZipWith}
import org.apache.spark.sql.catalyst.util.GenericArrayData
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

import org.apache.comet.CometConf
import org.apache.comet.CometSparkSessionExtensions.withFallbackReason
import org.apache.comet.DataTypeSupport.{deepNullable, isComplexType}
import org.apache.comet.expressions.{CometCast, CometEvalMode}
import org.apache.comet.serde.QueryPlanSerde._
import org.apache.comet.shims.{CometExprShim, CometTypeShim}

object CometArrayRemove
    extends CometExpressionSerde[ArrayRemove]
    with CometExprShim
    with ArraysBase {

  override def getSupportLevel(expr: ArrayRemove): SupportLevel = childTypesSupportLevel(expr)

  override def convert(
      expr: ArrayRemove,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val arrayExprProto = exprToProtoInternal(expr.left, inputs, binding)
    val keyExprProto = exprToProtoInternal(expr.right, inputs, binding)
    // DataFusion's array_remove_all compares floats by their bits. spark_array_remove compares
    // them as Spark does, with -0.0 equal to 0.0 and all NaNs equal.
    val elementType = expr.left.dataType.asInstanceOf[ArrayType].elementType
    val function =
      if (SupportLevel.containsType(elementType, classOf[FloatType], classOf[DoubleType])) {
        "spark_array_remove"
      } else {
        "array_remove_all"
      }
    withNullShortCircuit(expr, scalarFunctionExprToProto(function, arrayExprProto, keyExprProto))
  }
}

/**
 * The native NULL guard serializes a child twice, so a nondeterministic child is declined,
 * nullable or not: a non-nullable one stays in step only through a DataFusion shortcut.
 */
private[serde] object NullGuardSupport {

  val nondeterministicReason: String =
    "Comet has no native path for a nondeterministic operand such as `rand()` or " +
      "`monotonically_increasing_id()`, because the native `NULL` guard would evaluate it twice."

  def nondeterministicChild(children: Seq[Expression]): Option[SupportLevel] =
    children
      .find(child => !child.deterministic)
      .map(_ => Unsupported(Some(nondeterministicReason)))
}

/**
 * Whether evaluating `expr` out of Spark's order, or not at all, is unobservable. A literal or
 * column read cannot throw, carry state or have a side effect. `foldable` is not enough:
 * ConstantFolding leaves a throwing foldable expression in a conditional branch.
 */
private[serde] object EvaluationOrder {

  def isUnobservable(expr: Expression): Boolean = expr match {
    case _: Literal | _: Attribute | _: BoundReference => true
    case _ => false
  }
}

object CometArrayAppend
    extends CometExpressionSerde[ArrayAppend]
    with ArraysBase
    with GatedCodegenDispatchFallback {

  /**
   * Spark's generated code for `ArrayAppend` evaluates the item for every row and guards only the
   * assignment of the result, so an item that raises under ANSI raises on a row whose array is
   * NULL too (#6086). With a nullable array, `convert` reproduces that by also evaluating the
   * item in the `ELSE` branch of its `CASE WHEN <array> IS NOT NULL` guard. The guard serializes
   * the array twice and the `ELSE` serializes the item a second time, and a stateful operand
   * cannot survive that: each copy sees only a subset of the rows, so the copies advance its
   * state independently and silently move values and NULLs. Either operand is declined when it is
   * nondeterministic. A non-nullable array needs no guard, so `convert` emits no `CASE` for it
   * and evaluates each operand once over the whole batch, in order, whatever the operands are.
   */
  private val nondeterministicReason: String =
    "With a nullable array, Comet has no native path for a nondeterministic operand such as " +
      "`rand()` or `monotonically_increasing_id()`, because the native `NULL` guard would " +
      "evaluate it twice."

  override def getUnsupportedReasons(): Seq[String] = Seq(nondeterministicReason)

  override def getSupportLevel(expr: ArrayAppend): SupportLevel = {
    if (expr.left.nullable && expr.children.exists(!_.deterministic)) {
      Unsupported(Some(nondeterministicReason))
    } else {
      Compatible()
    }
  }

  override def convert(
      expr: ArrayAppend,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val (srcChild, itemChild) = widenElementInLockstep(expr.children.head, expr.children(1))
    val elementType = srcChild.dataType.asInstanceOf[ArrayType].elementType

    val arrayExprProto = exprToProtoInternal(srcChild, inputs, binding)
    val keyExprProto = exprToProtoInternal(itemChild, inputs, binding)

    // DataFusion's array_append always returns a list with nullable elements,
    // so we must promise ArrayType(elementType, containsNull = true) here even if
    // Spark's expr.dataType has containsNull = false (e.g. for array(1,2,3)).
    val arrayAppendScalarExpr =
      scalarFunctionExprToProtoWithReturnType(
        "array_append",
        ArrayType(elementType, containsNull = true),
        false,
        arrayExprProto,
        keyExprProto)

    // A non-nullable array never takes the NULL branch, so the guard is dead weight. Without it
    // each operand is evaluated once over the whole batch, which also keeps a nondeterministic
    // operand in step.
    if (!expr.children.head.nullable) {
      return arrayAppendScalarExpr
    }

    // IS NOT NULL does not care about element nullability, so use the un-widened source and skip
    // serializing a redundant cast.
    val isNotNullExpr = createUnaryExpr(
      expr.children.head,
      inputs,
      binding,
      (builder, unaryExpr) => builder.setIsNotNull(unaryExpr))

    // The NULL a row with a NULL array returns. It has to be typed as the list that THEN returns,
    // not as an element: typed as an element, the inner CASE below returns elements, and the outer
    // CASE cannot merge those with the lists of its other branch.
    val nullLiteralProto =
      exprToProtoInternal(
        Literal(null, ArrayType(elementType, containsNull = true)),
        Seq.empty,
        binding = true)

    // DataFusion's CaseExpr evaluates the THEN branch only on the rows the guard selects, but
    // Spark evaluates the item on every row. Evaluate it on the remaining rows in the ELSE
    // branch, so that it raises there as well, and still once per row. See
    // `nondeterministicReason` for why this is restricted to deterministic operands.
    val elseExprProto =
      if (EvaluationOrder.isUnobservable(expr.children(1))) {
        nullLiteralProto
      } else {
        for {
          itemProto <- keyExprProto
          nullLit <- nullLiteralProto
        } yield {
          val itemIsNotNull = ExprOuterClass.Expr
            .newBuilder()
            .setIsNotNull(ExprOuterClass.UnaryExpr.newBuilder().setChild(itemProto))
            .build()
          val evaluateItem = ExprOuterClass.CaseWhen
            .newBuilder()
            .addWhen(itemIsNotNull)
            .addThen(nullLit)
            .setElseExpr(nullLit)
            .build()
          ExprOuterClass.Expr.newBuilder().setCaseWhen(evaluateItem).build()
        }
      }

    if (arrayAppendScalarExpr.isDefined && isNotNullExpr.isDefined && elseExprProto.isDefined) {
      val caseWhenExpr = ExprOuterClass.CaseWhen
        .newBuilder()
        .addWhen(isNotNullExpr.get)
        .addThen(arrayAppendScalarExpr.get)
        .setElseExpr(elseExprProto.get)
        .build()
      Some(
        ExprOuterClass.Expr
          .newBuilder()
          .setCaseWhen(caseWhenExpr)
          .build())
    } else {
      None
    }
  }
}

object CometArrayContains
    extends CometExpressionSerde[ArrayContains]
    with CometTypeShim
    with CodegenDispatchFallback {

  override def hasConditionalNativeDefault: Boolean = true

  private val nestedFloatReason: String =
    "Spark compares array elements with ordering.equiv, so -0.0 matches +0.0 and all NaNs match " +
      "each other; Comet's native array_contains applies that only to flat FLOAT and DOUBLE " +
      "elements, and nested float elements stay on Spark's comparison"

  private val eagerEvalReason: String =
    "array_contains evaluates its value eagerly, while Spark skips it when the array is null"

  private val collationReason: String =
    ArrayElementEqualitySupport.collationReason("array_contains")

  override def getIncompatibleReasons(): Seq[String] =
    Seq(nestedFloatReason, eagerEvalReason, collationReason)

  private def isFlatFloat(elementType: DataType): Boolean = elementType match {
    case FloatType | DoubleType => true
    case _ => false
  }

  override def getSupportLevel(expr: ArrayContains): SupportLevel = {
    val elementType = expr.left.dataType.asInstanceOf[ArrayType].elementType
    if (hasNonDefaultStringCollation(elementType)) {
      // See ArrayElementEqualitySupport: bytewise string comparison ignores the collation.
      Incompatible(Some(collationReason))
    } else if (isFlatFloat(elementType)) {
      // Spark skips the value when the array is null, so a value that can throw (an ANSI cast,
      // say) must not run for a null array. The native kernel evaluates both arguments first.
      if (expr.left.nullable && !EvaluationOrder.isUnobservable(expr.right)) {
        Incompatible(Some(eagerEvalReason))
      } else {
        Compatible()
      }
    } else if (SupportLevel.containsType(elementType, classOf[FloatType], classOf[DoubleType])) {
      // Float leaves inside arrays or structs stay on the codegen dispatcher: the per-element
      // comparator is slower than Spark's generated code there, and it compares any string field
      // bytewise, ignoring its collation.
      Incompatible(Some(nestedFloatReason))
    } else {
      Compatible()
    }
  }

  override def convert(
      expr: ArrayContains,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val arrayExprProto = exprToProtoInternal(expr.children.head, inputs, binding)
    val keyExprProto = exprToProtoInternal(expr.children(1), inputs, binding)
    // datafusion-spark's array_contains compares floats by their bits. spark_array_contains
    // compares them as Spark does, with -0.0 equal to 0.0 and all NaNs equal, at any depth, so
    // it also serves nested float elements under allowIncompatible.
    val elementType = expr.left.dataType.asInstanceOf[ArrayType].elementType
    val function =
      if (SupportLevel.containsType(elementType, classOf[FloatType], classOf[DoubleType])) {
        "spark_array_contains"
      } else {
        "array_contains"
      }
    withNullShortCircuit(expr, scalarFunctionExprToProto(function, arrayExprProto, keyExprProto))
  }
}

object CometSortArray extends CometExpressionSerde[SortArray] with CodegenDispatchFallback {

  private def supportedSortArrayElementType(dt: DataType): Boolean = {
    dt match {
      case _: NullType =>
        true
      case ArrayType(elementType, _) =>
        supportedSortArrayElementType(elementType)
      case StructType(fields) =>
        fields.forall(f => supportedSortArrayElementType(f.dataType))
      case _ =>
        supportedScalarSortElementType(dt)
    }
  }

  override def getSupportLevel(expr: SortArray): SupportLevel = {
    val elementType = expr.base.dataType.asInstanceOf[ArrayType].elementType

    if (!supportedSortArrayElementType(elementType)) {
      Unsupported(Some(s"Sort on array element type $elementType is not supported"))
    } else {
      expr.ascendingOrder match {
        // Spark 3.5 requires a boolean Literal; Spark 4.0+ widens ascendingOrder to any
        // foldable boolean. Accept both; convert evaluates the foldable expression.
        case ao if ao.foldable && ao.dataType == BooleanType => Compatible()
        case other =>
          Unsupported(Some(s"ascendingOrder must be a foldable boolean: $other"))
      }
    }
  }

  override def convert(
      expr: SortArray,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val arrayExprProto = exprToProtoInternal(expr.base, inputs, binding)
    // ascendingOrder is a foldable boolean (gated in getSupportLevel). Evaluate it; a null result
    // unboxes to false, matching Spark's `right.eval().asInstanceOf[Boolean]`.
    val ascending = expr.ascendingOrder.eval(EmptyRow).asInstanceOf[Boolean]
    val arrayType = expr.base.dataType.asInstanceOf[ArrayType]
    if (SupportLevel.containsType(
        arrayType.elementType,
        classOf[FloatType],
        classOf[DoubleType])) {
      // DataFusion's array_sort orders floats by IEEE 754 total order. spark_sort_array follows
      // Spark's ordering, except that -0.0 sorts before 0.0 where Spark's generated code sorts
      // with java.util.Arrays.sort: ascending, over FLOAT or DOUBLE elements that cannot be null.
      val negativeZeroFirst = ascending && !arrayType.containsNull &&
        (arrayType.elementType == FloatType || arrayType.elementType == DoubleType)
      scalarFunctionExprToProto(
        "spark_sort_array",
        arrayExprProto,
        exprToProtoInternal(Literal(ascending), inputs, binding),
        exprToProtoInternal(Literal(negativeZeroFirst), inputs, binding))
    } else {
      val direction = if (ascending) "ASC" else "DESC"
      val nullOrdering = if (ascending) "NULLS FIRST" else "NULLS LAST"
      scalarFunctionExprToProto(
        "array_sort",
        arrayExprProto,
        exprToProtoInternal(Literal(direction), inputs, binding),
        exprToProtoInternal(Literal(nullOrdering), inputs, binding))
    }
  }
}

object CometArrayIntersect
    extends CometExpressionSerde[ArrayIntersect]
    with CometTypeShim
    with CodegenDispatchFallback {

  private val incompatReason: String =
    "Result array element order may differ from Spark when the right array is longer " +
      "than the left (DataFusion probes the longer side)."

  private val collationReason: String =
    "array_intersect does not propagate non-UTF8_BINARY collations to the output array elements " +
      "(https://github.com/apache/datafusion-comet/issues/2190)"

  override def getIncompatibleReasons(): Seq[String] = Seq(incompatReason, collationReason)

  override def getSupportLevel(expr: ArrayIntersect): SupportLevel = {
    // The native array_intersect dedups by raw bytes, which is wrong under non-default collations,
    // so report Incompatible rather than Unsupported: the JVM codegen dispatcher (Spark's own
    // doGenCode) performs collation-aware set membership and keeps execution native, matching
    // Spark. Only the output elements' collation metadata is dropped, consistent with CometReverse
    // and CometArrayJoin.
    if (hasNonDefaultStringCollation(expr.dataType)) {
      Incompatible(Some(collationReason))
    } else {
      Incompatible(Some(incompatReason))
    }
  }

  override def convert(
      expr: ArrayIntersect,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val leftArrayExprProto = exprToProtoInternal(expr.children.head, inputs, binding)
    val rightArrayExprProto = exprToProtoInternal(expr.children(1), inputs, binding)

    val arraysIntersectScalarExpr =
      scalarFunctionExprToProto("array_intersect", leftArrayExprProto, rightArrayExprProto)
    arraysIntersectScalarExpr
  }
}

private object ArrayExtremaSupport extends CometTypeShim {
  val incompatReason: String =
    "Array extrema use binary string ordering for non-UTF8_BINARY collations " +
      "(https://github.com/apache/datafusion-comet/issues/4496)."

  def getSupportLevel(elementType: DataType): SupportLevel = {
    if (hasNonDefaultStringCollation(elementType)) {
      // The dispatcher runs Spark's own comparison with the original collation IDs, including
      // strings nested in arrays or structs. Keep the native bytewise comparison opt-in only.
      Incompatible(Some(incompatReason))
    } else {
      Compatible()
    }
  }
}

object CometArrayMax extends CometExpressionSerde[ArrayMax] with CodegenDispatchFallback {
  override def hasConditionalNativeDefault: Boolean = true

  override def getIncompatibleReasons(): Seq[String] = Seq(ArrayExtremaSupport.incompatReason)

  override def getSupportLevel(expr: ArrayMax): SupportLevel =
    ArrayExtremaSupport.getSupportLevel(expr.dataType)

  override def convert(
      expr: ArrayMax,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val arrayExprProto = exprToProtoInternal(expr.children.head, inputs, binding)

    val arrayMaxScalarExpr =
      scalarFunctionExprToProto("array_max", arrayExprProto)
    arrayMaxScalarExpr
  }
}

object CometArrayMin extends CometExpressionSerde[ArrayMin] with CodegenDispatchFallback {
  override def hasConditionalNativeDefault: Boolean = true

  override def getIncompatibleReasons(): Seq[String] = Seq(ArrayExtremaSupport.incompatReason)

  override def getSupportLevel(expr: ArrayMin): SupportLevel =
    ArrayExtremaSupport.getSupportLevel(expr.dataType)

  override def convert(
      expr: ArrayMin,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val arrayExprProto = exprToProtoInternal(expr.children.head, inputs, binding)

    val arrayMinScalarExpr = scalarFunctionExprToProto("array_min", arrayExprProto)
    arrayMinScalarExpr
  }
}

object CometArraysOverlap
    extends CometExpressionSerde[ArraysOverlap]
    with CodegenDispatchFallback {

  override def hasConditionalNativeDefault: Boolean = true

  override def getIncompatibleReasons(): Seq[String] =
    Seq(ArrayElementEqualitySupport.collationReason("arrays_overlap"))

  // Both inputs share one element type, so checking the left side is enough.
  override def getSupportLevel(expr: ArraysOverlap): SupportLevel =
    ArrayElementEqualitySupport.getSupportLevel("arrays_overlap", expr.left.dataType)

  /**
   * The native variant for a Spark version. Where SparkFixes.arraySetFunctionsNormalizeFloats
   * holds, Spark normalizes flat FLOAT and DOUBLE elements, so -0.0 and 0.0 are one value, and
   * the `_normalized` variant matches them that way. Earlier releases keep the zeros apart. Both
   * variants treat every NaN as one value and compare nested elements in Spark's SQL ordering.
   */
  def nativeFunction(version: String): String =
    if (SparkFixes.arraySetFunctionsNormalizeFloats(version)) "spark_arrays_overlap_normalized"
    else "spark_arrays_overlap"

  override def convert(
      expr: ArraysOverlap,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val leftArrayExprProto = exprToProtoInternal(expr.left, inputs, binding)
    val rightArrayExprProto = exprToProtoInternal(expr.right, inputs, binding)

    val arraysOverlapScalarExpr = scalarFunctionExprToProtoWithReturnType(
      nativeFunction(SPARK_VERSION),
      BooleanType,
      false,
      leftArrayExprProto,
      rightArrayExprProto)
    withNullShortCircuit(expr, arraysOverlapScalarExpr)
  }
}

object CometArrayCompact extends CometExpressionSerde[Expression] {

  override def convert(
      expr: Expression,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val child = expr.children.head
    val arrayExprProto = exprToProtoInternal(child, inputs, binding)

    val arrayCompactScalarExpr = scalarFunctionExprToProto("array_compact", arrayExprProto)
    arrayCompactScalarExpr
  }
}

object CometArrayExcept
    extends CometExpressionSerde[ArrayExcept]
    with CometExprShim
    with CodegenDispatchFallback {

  private val incompatReason = "Null handling and ordering may differ from Spark"

  // Helper function to recursively make an array type fully nullable
  // This ensures nested arrays are also made nullable at all levels
  private def makeRecursivelyNullable(dt: DataType): DataType = dt match {
    case ArrayType(elementType, _) =>
      ArrayType(makeRecursivelyNullable(elementType), containsNull = true)
    case other => other
  }

  override def getIncompatibleReasons(): Seq[String] = Seq(incompatReason)

  override def getSupportLevel(expr: ArrayExcept): SupportLevel = {
    // Surface the native element-type restriction in EXPLAIN. We report Incompatible (not
    // Unsupported) for these types so the JVM codegen dispatcher still evaluates them natively
    // under the default config; the convert-time guard below is only reached under
    // allowIncompatible=true, where the native array_except cannot handle them.
    val reason = expr.children.map(_.dataType).find(dt => !isTypeSupported(dt)) match {
      case Some(dt) => s"native array_except does not support element type $dt: $incompatReason"
      case None => incompatReason
    }
    Incompatible(Some(reason))
  }

  @tailrec
  def isTypeSupported(dt: DataType): Boolean = {
    import DataTypes._
    dt match {
      case BooleanType | ByteType | ShortType | IntegerType | LongType | FloatType | DoubleType |
          _: DecimalType | DateType | TimestampType | TimestampNTZType | StringType =>
        true
      case BinaryType => false
      case ArrayType(elementType, _) => isTypeSupported(elementType)
      case _: StructType =>
        false
      case _ => false
    }
  }

  override def convert(
      expr: ArrayExcept,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    // Defensive: only reached under allowIncompatible=true (the default-config Incompatible path
    // routes through the codegen dispatcher before convert). Native array_except cannot handle
    // these element types, so decline and let Spark evaluate.
    expr.children.map(_.dataType).find(dt => !isTypeSupported(dt)) match {
      case Some(dt) =>
        withFallbackReason(expr, s"data type not supported: $dt")
        return None
      case None =>
    }

    // Fix for issue #3646: Normalize element type nullability recursively to avoid DataFusion
    // type mismatch. DataFusion's array_except requires both arrays to have the same element
    // nullability at all levels (including nested arrays).
    // 
    // We recursively make both types fully nullable to match the existing widen-nullability
    // behavior of CometCreateArray. This ensures compatibility with DataFusion's type system
    // while preserving the ability to handle nested arrays.
    val leftType = expr.left.dataType
    val rightType = expr.right.dataType
    
    val normalizedLeftType = makeRecursivelyNullable(leftType)
    val normalizedRightType = makeRecursivelyNullable(rightType)

    val normalizedLeft = if (leftType != normalizedLeftType) {
      org.apache.spark.sql.catalyst.expressions.Cast(expr.left, normalizedLeftType)
    } else {
      expr.left
    }

    val normalizedRight = if (rightType != normalizedRightType) {
      org.apache.spark.sql.catalyst.expressions.Cast(expr.right, normalizedRightType)
    } else {
      expr.right
    }

    val leftArrayExprProto = exprToProtoInternal(normalizedLeft, inputs, binding)
    val rightArrayExprProto = exprToProtoInternal(normalizedRight, inputs, binding)

    val arrayExceptScalarExpr =
      scalarFunctionExprToProto("array_except", leftArrayExprProto, rightArrayExprProto)
    arrayExceptScalarExpr
  }
}
object CometArrayJoin
    extends CometExpressionSerde[ArrayJoin]
    with CometTypeShim
    with CodegenDispatchFallback {

  private val collationReason =
    "array_join does not propagate non-UTF8_BINARY collations to the output string " +
      "(https://github.com/apache/datafusion-comet/issues/2190)"

  private val eagerEvalReason =
    "array_join evaluates its delimiter and null replacement eagerly, while Spark short-circuits " +
      "past them (https://github.com/apache/datafusion-comet/issues/3178)"

  override def getIncompatibleReasons(): Seq[String] = Seq(collationReason, eagerEvalReason)

  override def getSupportLevel(expr: ArrayJoin): SupportLevel = {
    val laterArgs = expr.delimiter +: expr.nullReplacement.toSeq
    // Spark 4.0 widens ArrayJoin's input to StringTypeWithCollation. Concatenation itself is
    // collation-independent, so the joined value is always correct; only the output string's
    // collation metadata is dropped (Comet columns are UTF8_BINARY). Report Incompatible rather
    // than Unsupported so the JVM codegen dispatcher (Spark's own doGenCode) keeps collated
    // array_join native and matching Spark, consistent with CometReverse's #2190 handling.
    if (hasNonDefaultStringCollation(expr.array.dataType)) {
      Incompatible(Some(collationReason))
    } else if (!laterArgs.forall(EvaluationOrder.isUnobservable)) {
      Incompatible(Some(eagerEvalReason))
    } else {
      Compatible()
    }
  }

  override def convert(
      expr: ArrayJoin,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val arrayExprProto = exprToProtoInternal(expr.array, inputs, binding)
    val delimiterExprProto = exprToProtoInternal(expr.delimiter, inputs, binding)

    val joined = expr.nullReplacement match {
      case Some(nullReplacementExpr) =>
        scalarFunctionExprToProto(
          "array_to_string",
          arrayExprProto,
          delimiterExprProto,
          exprToProtoInternal(nullReplacementExpr, inputs, binding))
      case None =>
        scalarFunctionExprToProto("array_to_string", arrayExprProto, delimiterExprProto)
    }

    // Spark returns null as soon as nullReplacement is null, whatever the array holds, while
    // array_to_string reads a null null_string as "omit nulls" (#3178).
    expr.nullReplacement.filter(_.nullable) match {
      case Some(nullReplacementExpr) =>
        for {
          innerProto <- joined
          replacementIsNull <- exprToProtoInternal(IsNull(nullReplacementExpr), inputs, binding)
          nullLiteral <- exprToProtoInternal(Literal(null, expr.dataType), inputs, binding)
        } yield ExprOuterClass.Expr
          .newBuilder()
          .setIf(
            ExprOuterClass.IfExpr
              .newBuilder()
              .setIfExpr(replacementIsNull)
              .setTrueExpr(nullLiteral)
              .setFalseExpr(innerProto))
          .build()
      case None => joined
    }
  }
}

object CometArrayInsert extends CometExpressionSerde[ArrayInsert] with ArraysBase {

  override def getSupportLevel(expr: ArrayInsert): SupportLevel = Compatible()

  override def convert(
      expr: ArrayInsert,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val (srcChild, itemChild) = widenElementInLockstep(expr.children.head, expr.children(2))

    val srcExprProto = exprToProtoInternal(srcChild, inputs, binding)
    val posExprProto = exprToProtoInternal(expr.children(1), inputs, binding)
    val itemExprProto = exprToProtoInternal(itemChild, inputs, binding)
    val legacyNegativeIndex =
      SQLConf.get.getConfString("spark.sql.legacy.negativeIndexInArrayInsert").toBoolean
    if (srcExprProto.isDefined && posExprProto.isDefined && itemExprProto.isDefined) {
      val arrayInsertBuilder = ExprOuterClass.ArrayInsert
        .newBuilder()
        .setSrcArrayExpr(srcExprProto.get)
        .setPosExpr(posExprProto.get)
        .setItemExpr(itemExprProto.get)
        .setLegacyNegativeIndex(legacyNegativeIndex)

      Some(
        ExprOuterClass.Expr
          .newBuilder()
          .setArrayInsert(arrayInsertBuilder)
          .build())
    } else {
      withFallbackReason(expr, "unsupported arguments for ArrayInsert")
      None
    }
  }
}

object CometSlice extends CometExpressionSerde[Slice] {
  override def convert(
      expr: Slice,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val arrayExprProto = exprToProtoInternal(expr.x, inputs, binding)
    val startExprProto = exprToProtoInternal(Cast(expr.start, LongType), inputs, binding)
    val lengthExprProto = exprToProtoInternal(Cast(expr.length, LongType), inputs, binding)
    // No serialized return type: native `spark_array_slice` reuses its input's list field for the
    // output, so only `return_field_from_args` is guaranteed to match. Spark's `expr.dataType` is
    // not: `CometCreateArray` may have widened the input to a deeply-nullable element type, and
    // DataFusion list elements are nullable where Spark's `containsNull` says otherwise.
    withNullShortCircuit(
      expr,
      scalarFunctionExprToProto(
        "spark_array_slice",
        arrayExprProto,
        startExprProto,
        lengthExprProto))
  }
}

/**
 * Support level for native array kernels that compare elements for equality (membership, overlap,
 * dedup). They compare strings by raw bytes, so a non-UTF8_BINARY collation (for example
 * UTF8_LCASE, where 'a' equals 'A') gives wrong answers, and these cases report Incompatible.
 * Serdes with a boolean result mix in CodegenDispatchFallback, so the JVM codegen dispatcher runs
 * Spark's collation-aware comparison. Array-valued serdes fall back instead (see
 * ArraySetSupport).
 */
private[comet] object ArrayElementEqualitySupport extends CometTypeShim {
  def collationReason(name: String): String =
    "Spark compares non-UTF8_BINARY collated string elements under their collation, while " +
      s"Comet's native $name compares raw bytes"

  def collationSupportLevel(name: String, arrayType: DataType): Option[SupportLevel] =
    if (hasNonDefaultStringCollation(arrayType)) {
      Some(Incompatible(Some(collationReason(name))))
    } else {
      None
    }

  def getSupportLevel(name: String, arrayType: DataType): SupportLevel =
    collationSupportLevel(name, arrayType).getOrElse(Compatible())
}

private[comet] object ArraySetSupport {
  val floatingPointReason: String =
    "Floating-point elements match Spark's signed-zero semantics natively only on Spark " +
      "4.0.5+, 4.1.4+ and 4.2+, which treat -0.0 and 0.0 as one value in these functions " +
      "(SPARK-54918, SPARK-59602)"

  def supportLevel(dataType: DataType): SupportLevel = {
    if (hasFloats(dataType) && !SparkFixes.arraySetFunctionsNormalizeFloats(SPARK_VERSION)) {
      Incompatible(Some(floatingPointReason))
    } else {
      Compatible()
    }
  }

  /**
   * Collated string elements are also Incompatible; see ArrayElementEqualitySupport. That check
   * runs first, so an element with both a float and a collated string falls back on every
   * version: the spark_ variants normalize the floats but compare strings by their bytes.
   */
  def supportLevel(name: String, dataType: DataType): SupportLevel =
    ArrayElementEqualitySupport
      .collationSupportLevel(name, dataType)
      .getOrElse(supportLevel(dataType))

  def incompatibleReasons(name: String): Seq[String] =
    Seq(floatingPointReason, ArrayElementEqualitySupport.collationReason(name))

  // DataFusion folds -0.0 into 0.0 only in a flat float array and compares NaNs by their bits.
  // The spark_ variants normalize floats at any depth first, as Spark does.
  def function(name: String, dataType: DataType): String =
    if (hasFloats(dataType)) s"spark_$name" else name

  private def hasFloats(dataType: DataType): Boolean =
    SupportLevel.containsType(dataType, classOf[FloatType], classOf[DoubleType])
}

// Use projection fallback to avoid codegen dispatch overhead for array-valued results.
// The native implementation remains available through opt-in.
object CometArrayDistinct extends CometExpressionSerde[ArrayDistinct] {
  override def getIncompatibleReasons(): Seq[String] =
    ArraySetSupport.incompatibleReasons("array_distinct")

  override def getSupportLevel(expr: ArrayDistinct): SupportLevel =
    ArraySetSupport.supportLevel("array_distinct", expr.dataType)

  override def convert(
      expr: ArrayDistinct,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val childProto = exprToProtoInternal(expr.child, inputs, binding)
    scalarFunctionExprToProto(
      ArraySetSupport.function("array_distinct", expr.dataType),
      childProto)
  }
}

object CometArrayUnion extends CometExpressionSerde[ArrayUnion] {
  override def getIncompatibleReasons(): Seq[String] =
    ArraySetSupport.incompatibleReasons("array_union")

  override def getSupportLevel(expr: ArrayUnion): SupportLevel =
    ArraySetSupport.supportLevel("array_union", expr.dataType)

  override def convert(
      expr: ArrayUnion,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val leftArrayExprProto = exprToProtoInternal(expr.children.head, inputs, binding)
    val rightArrayExprProto = exprToProtoInternal(expr.children(1), inputs, binding)

    val arraysUnionScalarExpr =
      scalarFunctionExprToProto(
        ArraySetSupport.function("array_union", expr.dataType),
        leftArrayExprProto,
        rightArrayExprProto)
    withNullShortCircuit(expr, arraysUnionScalarExpr)
  }
}

object CometCreateArray extends CometExpressionSerde[CreateArray] with ArraysBase {
  override def convert(
      expr: CreateArray,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val children = expr.children

    // Handle empty array: return literal directly to avoid DataFusion coerce_types bug
    // when make_array is called with 0 arguments (issue #3338)
    if (children.isEmpty) {
      val emptyArrayLiteral =
        Literal.create(new GenericArrayData(Array.empty[Any]), expr.dataType)
      return exprToProtoInternal(emptyArrayLiteral, inputs, binding)
    }

    // DataFusion's `make_array` asserts strict element-type equality in
    // `MutableArrayData::with_capacities` and panics on a mismatch. Spark's CreateArray is more
    // permissive: its coercion compares element types with `sameType` (nullability ignored), so
    // children that share a surface type but differ in nullability reach here as distinct types.
    // Comet's native runtime types are also frequently MORE nullable than Spark's Catalyst types
    // (`map_entries` forces the entry `value` field nullable, list elements are nullable, ...), so
    // casting to Spark's declared element type does not reliably unify them. Cast every child to a
    // deeply-nullable element type instead (every array/map/struct field nullable at all nesting
    // levels; the cast only widens metadata and never changes values), so `make_array` always sees
    // identical Arrow types. A child whose cast is unsupported declines below.
    val elementType = deepNullable(expr.dataType.asInstanceOf[ArrayType].elementType)
    val childExprs = children.map { c =>
      val unified = if (c.dataType == elementType) c else Cast(c, elementType)
      exprToProtoInternal(unified, inputs, binding)
    }

    if (childExprs.forall(_.isDefined)) {
      scalarFunctionExprToProto("make_array", childExprs: _*)
    } else {
      withFallbackReason(expr, "unsupported arguments for CreateArray")
      None
    }
  }
}

object CometGetArrayItem extends CometExpressionSerde[GetArrayItem] {

  override def convert(
      expr: GetArrayItem,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val childExpr = exprToProtoInternal(expr.child, inputs, binding)
    // Spark narrows any integral ordinal to an int; ListExtract reads an Int32 ordinal.
    val ordinalExpr = exprToProtoInternal(expr.ordinal, inputs, binding).flatMap { ordinal =>
      if (expr.ordinal.dataType == IntegerType) {
        Some(ordinal)
      } else {
        CometCast.castToProto(expr, None, IntegerType, ordinal, CometEvalMode.LEGACY)
      }
    }

    if (childExpr.isDefined && ordinalExpr.isDefined) {
      val listExtractBuilder = ExprOuterClass.ListExtract
        .newBuilder()
        .setChild(childExpr.get)
        .setOrdinal(ordinalExpr.get)
        .setOneBased(false)
        .setFailOnError(expr.failOnError)
        // Spark evaluates the ordinal only where the array is not NULL, see withNullShortCircuit
        .setNullShortCircuit(canShortCircuitNulls(expr))

      Some(
        ExprOuterClass.Expr
          .newBuilder()
          .setListExtract(listExtractBuilder)
          .build())
    } else {
      withFallbackReason(expr, "unsupported arguments for GetArrayItem")
      None
    }
  }
}

object CometArrayReverse extends CometExpressionSerde[Reverse] with ArraysBase {
  val unsupportedReason =
    "native reverse does not support arrays whose element type contains binary, struct, or map"

  override def getIncompatibleReasons(): Seq[String] = Seq(unsupportedReason)

  override def getSupportLevel(expr: Reverse): SupportLevel = {
    // Mirror the native impl's element-type support. Report Incompatible (not Unsupported) for
    // element types the native array_reverse cannot handle so the expression routes through the
    // JVM codegen dispatcher (via CometReverse, which mixes in CodegenDispatchFallback) instead
    // of silently falling back to Spark. Previously StructType reported Compatible here while
    // convert rejected it, so such arrays silently fell back.
    if (isTypeSupported(expr.child.dataType)) {
      Compatible(None)
    } else {
      Incompatible(Some(unsupportedReason))
    }
  }

  override def convert(
      expr: Reverse,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    // Defensive: only reached under allowIncompatible=true (the default-config Incompatible path
    // routes through the codegen dispatcher before convert). Native array_reverse cannot handle
    // these element types, so decline and let Spark evaluate.
    if (!isTypeSupported(expr.child.dataType)) {
      withFallbackReason(expr, s"child data type not supported: ${expr.child.dataType}")
      return None
    }
    val reverseExprProto = exprToProtoInternal(expr.child, inputs, binding)
    val reverseScalarExpr = scalarFunctionExprToProto("array_reverse", reverseExprProto)
    reverseScalarExpr
  }

}

object CometElementAt extends CometExpressionSerde[ElementAt] with GatedCodegenDispatchFallback {

  /**
   * Under ANSI, neither native shape reproduces Spark for a nullable nondeterministic operand.
   * Spark's `ElementAt` is a `BinaryExpression`: for a NULL map/array it returns NULL without
   * evaluating the key/index child at all. A native lookup evaluates every argument over the
   * whole batch first, so a throwing index fires on rows whose operand is NULL. `convert`
   * reproduces the short-circuit with a `CASE WHEN <operand> IS NOT NULL` guard, but that guard
   * serializes the operand twice, which a stateful operand cannot survive: the two copies advance
   * its state independently and silently move values and NULLs. Declining routes the lookup
   * through the JVM codegen dispatcher, where Spark's own `doGenCode` evaluates the operand once.
   * Lifting this needs a native lookup that evaluates the operand once and masks the index
   * evaluation with the result, at which point the guard becomes unnecessary for every operand.
   */
  private val eagerIndexReason: String =
    "ANSI mode with a nullable nondeterministic array or map operand: a native lookup evaluates " +
      "the index over the whole batch, where Spark skips it on the rows whose operand is NULL"

  /** True when `convert` has to wrap the lookup to reproduce Spark's NULL short-circuit. */
  private def needsNullGuard(expr: ElementAt): Boolean =
    expr.failOnError && expr.left.nullable

  override def getUnsupportedReasons(): Seq[String] = eagerIndexReason +: MapKeySupport.reasons

  override def getSupportLevel(expr: ElementAt): SupportLevel = {
    if (needsNullGuard(expr) && !expr.left.deterministic) {
      Unsupported(Some(eagerIndexReason))
    } else {
      expr.left.dataType match {
        case _: ArrayType => Compatible()
        case MapType(keyType, _, _) => MapKeySupport.keySupport(keyType)
        case _ => Unsupported(Some("Input must be an array or map"))
      }
    }
  }

  override def convert(
      expr: ElementAt,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val childExpr = exprToProtoInternal(expr.left, inputs, binding)
    val ordinalExpr = exprToProtoInternal(expr.right, inputs, binding)

    val baseExpr = expr.left.dataType match {
      case _: MapType =>
        scalarFunctionExprToProto("map_extract", childExpr, ordinalExpr)
      case _ =>
        val defaultExpr =
          expr.defaultValueOutOfBound.flatMap(exprToProtoInternal(_, inputs, binding))

        if (childExpr.isDefined && ordinalExpr.isDefined &&
          defaultExpr.isDefined == expr.defaultValueOutOfBound.isDefined) {
          val arrayExtractBuilder = ExprOuterClass.ListExtract
            .newBuilder()
            .setChild(childExpr.get)
            .setOrdinal(ordinalExpr.get)
            .setOneBased(true)
            .setFailOnError(expr.failOnError)

          defaultExpr.foreach(arrayExtractBuilder.setDefaultValue)

          Some(
            ExprOuterClass.Expr
              .newBuilder()
              .setListExtract(arrayExtractBuilder)
              .build())
        } else {
          withFallbackReason(expr, "unsupported arguments for ElementAt")
          None
        }
    }

    // Evaluate the key only on the rows the guard selects (DataFusion's CaseExpr filters the batch
    // before the THEN branch), reproducing Spark's short-circuit. See `eagerIndexReason` for why
    // this shape is restricted to deterministic operands. Mirrors the CASE-WHEN idiom in
    // CometArrayAppend / CometSize; the ELSE null literal carries the result type, as in
    // CometArraysZip.
    if (needsNullGuard(expr)) {
      val isNotNullExpr = createUnaryExpr(
        expr.left,
        inputs,
        binding,
        (builder, unaryExpr) => builder.setIsNotNull(unaryExpr))
      val nullLiteralProto =
        exprToProtoInternal(Literal(null, expr.dataType), Seq.empty, binding = true)
      for {
        base <- baseExpr
        notNull <- isNotNullExpr
        nullLit <- nullLiteralProto
      } yield {
        // The generic serde path attaches this ElementAt's expr_id and QueryContext to the CASE we
        // return here, but the lookup that actually throws under ANSI (ListExtract, for the array
        // case) is nested inside the THEN branch. Attach them to that inner Expr too, so a native
        // INVALID_ARRAY_INDEX_IN_ELEMENT_AT / INVALID_INDEX_OF_ZERO error still renders Spark's
        // `== SQL ... ==` query context. (map_extract ignores expr_id, so the map case is
        // unaffected and never throws an index error anyway.)
        val guardedBase = QueryPlanSerde.attachExprIdAndContext(expr, base)
        val caseWhenExpr = ExprOuterClass.CaseWhen
          .newBuilder()
          .addWhen(notNull)
          .addThen(guardedBase)
          .setElseExpr(nullLit)
          .build()
        ExprOuterClass.Expr
          .newBuilder()
          .setCaseWhen(caseWhenExpr)
          .build()
      }
    } else {
      baseExpr
    }
  }
}

object CometFlatten extends CometExpressionSerde[Flatten] with ArraysBase {

  override def getSupportLevel(expr: Flatten): SupportLevel = childTypesSupportLevel(expr)

  override def convert(
      expr: Flatten,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val flattenExprProto = exprToProtoInternal(expr.child, inputs, binding)
    val flattenScalarExpr = scalarFunctionExprToProto("flatten", flattenExprProto)
    flattenScalarExpr
  }
}

/**
 * What a serde needs to run the lambda of a higher-order function natively, under a DataFusion
 * higher-order function: the gate on the lambda and its body, and the serialization.
 */
trait NativeLambdaSerde extends CometTypeShim with CometExprShim {

  // The native lambda has the same semantics as Spark's `filter` for a one-parameter lambda whose
  // body is deterministic, contains no nested lambda, and whose parameter is a type the native
  // side can type-check against the list's element field. `exists` adds a condition of its own,
  // since Spark stops at the first match. It needs bound references: the native side re-indexes
  // the columns the body captures, which it cannot do for unbound ones.
  protected def nativeLambdaSupported(argument: Expression, body: Expression): Boolean =
    CometConf.COMET_NATIVE_LAMBDA_ENABLED.get() &&
      body.deterministic &&
      !body.exists(_.isInstanceOf[HigherOrderFunction]) &&
      capturesOnlyFixedWidthColumns(body) &&
      shortCircuitSafe(body) &&
      !canProduceNullMapKey(argument) &&
      !canProduceNullMapKey(body) &&
      !appliesFunctionToDateTime(body) &&
      (argument.dataType match {
        case ArrayType(elementType, _) => isLambdaElementType(elementType)
        case _ => false
      })

  /**
   * Whether `e` has a TRY cast whose map key cast can fail, which makes a null key that Arrow
   * cannot hold (#6172). The native side would have to build that map, so an argument or a body
   * with one stays on the dispatcher, which runs it in Spark's own code, where the map never
   * reaches Arrow.
   */
  private def canProduceNullMapKey(e: Expression): Boolean =
    e.exists {
      case c: Cast => CometCast.canProduceNullMapKey(c)
      case _ => false
    }

  /**
   * Whether `body` applies a function to a date or timestamp, other than comparing it, testing it
   * for NULL, choosing it with `IF`, `CASE WHEN` or `COALESCE`, or casting it to a number. Native
   * date and timestamp functions go through chrono, whose range ends at about the year 262,143,
   * while Spark's goes to 294,247. Outside it, `year` and the other fields return NULL natively
   * and `last_day` fails (#6843), and a cast between a date or timestamp and a string, date or
   * timestamp fails (#7471). Such a body stays on the dispatcher.
   */
  private def appliesFunctionToDateTime(body: Expression): Boolean = {
    def isDateTime(dt: DataType): Boolean = dt match {
      case DateType | TimestampType | TimestampNTZType => true
      case _ => false
    }
    def isTextOrDateTime(dt: DataType): Boolean = dt.isInstanceOf[StringType] || isDateTime(dt)
    body.exists {
      case _: BinaryComparison | _: IsNull | _: IsNotNull | _: In | _: InSet | _: If |
          _: CaseWhen | _: Coalesce =>
        false
      case c: Cast if c.child.dataType == c.dataType => false
      case c: Cast if isDateTime(c.child.dataType) => isTextOrDateTime(c.dataType)
      case e => e.children.exists(c => isDateTime(c.dataType))
    }
  }

  /**
   * DataFusion copies each column the body captures once per element of its row's array before it
   * evaluates the body, so a captured string, binary or nested value is copied as many times as
   * the array has elements, and those copies are not reserved with the memory pool.
   */
  private def capturesOnlyFixedWidthColumns(body: Expression): Boolean =
    body
      .collect {
        case a: AttributeReference => a.dataType
        case b: BoundReference => b.dataType
      }
      .forall(isFixedWidth)

  /**
   * Spark evaluates `x IN (a, b)` lazily: it stops at the first candidate that matches, and
   * evaluates no candidate when `x` is NULL. The native `IN` evaluates every candidate when one
   * can fail, so the same lambda raises on a candidate Spark skips. A body with `IN` stays on the
   * dispatcher unless none of its expressions can raise. `AND`, `OR`, `CASE WHEN`, `IF` and
   * `COALESCE` are lazy natively too (`LazyLogical` and `CaseWhenExpr`), so they need no check.
   */
  private def shortCircuitSafe(body: Expression): Boolean =
    !body.exists {
      case _: In | _: InSet => true
      case _ => false
    } || !body.exists(mayRaise)

  /**
   * Whether `e` can raise on an input value. This fails closed: an expression is assumed to raise
   * unless it is listed here. Numeric arithmetic and casts between the types `plainCastType`
   * lists raise only in the ANSI eval mode they carry, but some expressions raise in any mode,
   * such as `element_at` with the index 0, the arithmetic of intervals and a date cast to a
   * timestamp, so those count as raising. `infallible` in `case_when.rs` is the native
   * counterpart. #7529 keeps the same list for shared subexpressions, and the two are to become
   * one classifier.
   */
  protected def mayRaise(e: Expression): Boolean = {
    def plainArithmetic(a: BinaryExpression, mode: EvalMode.Value): Boolean =
      mode != EvalMode.ANSI && a.dataType.isInstanceOf[NumericType]
    !(e match {
      case _: Literal | _: NamedLambdaVariable | _: AttributeReference | _: BoundReference |
          _: GetStructField =>
        true
      case _: BinaryComparison | _: IsNull | _: IsNotNull | _: Not | _: And | _: Or | _: In |
          _: InSet | _: IsNaN | _: Coalesce | _: If | _: CaseWhen =>
        true
      case _: Length | _: Upper | _: Lower | _: Substring | _: StartsWith | _: EndsWith |
          _: Contains =>
        true
      case c: Cast =>
        evalMode(c) != CometEvalMode.ANSI && plainCastType(c.child.dataType) &&
        plainCastType(c.dataType)
      case a: Add => plainArithmetic(a, a.evalMode)
      case a: Subtract => plainArithmetic(a, a.evalMode)
      case a: Multiply => plainArithmetic(a, a.evalMode)
      case a: Divide => plainArithmetic(a, a.evalMode)
      case a: IntegralDivide => plainArithmetic(a, a.evalMode)
      case a: Remainder => plainArithmetic(a, a.evalMode)
      case _ => false
    })
  }

  /**
   * Whether a cast to or from `dataType` outside the ANSI eval mode cannot raise. This fails
   * closed by listing the types that are known to be safe. Casts to or from dates, timestamps and
   * intervals are left out: some raise in every eval mode, such as a date cast to a timestamp,
   * which overflows `Math.multiplyExact` for a date past about the year 294247. Maps are left out
   * too, since a cast key can become NULL.
   */
  private def plainCastType(dataType: DataType): Boolean = dataType match {
    case _: NumericType | _: StringType | BooleanType | BinaryType | NullType => true
    case ArrayType(elementType, _) => plainCastType(elementType)
    case StructType(fields) => fields.forall(f => plainCastType(f.dataType))
    case _ => false
  }

  protected def isFixedWidth(dt: DataType): Boolean = dt match {
    case BooleanType | ByteType | ShortType | IntegerType | LongType | FloatType | DoubleType |
        DateType | TimestampType | TimestampNTZType | _: DecimalType =>
      true
    case _ => false
  }

  private def isLambdaElementType(dt: DataType): Boolean = dt match {
    case BinaryType => true
    case _: StringType => !hasNonDefaultStringCollation(dt)
    case _ => isFixedWidth(dt)
  }

  /** `func` is the DataFusion higher-order function the lambda runs under. */
  protected def convertLambda(
      func: String,
      argument: Expression,
      lambdaVar: NamedLambdaVariable,
      body: Expression,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    for {
      arrayProto <- exprToProtoInternal(argument, inputs, binding)
      // A subexpression that needs the JVM codegen dispatcher cannot be part of the lambda: the
      // dispatcher declines a tree that reads the lambda parameter, so the body fails to convert.
      bodyProto <- exprToProtoInternal(body, inputs, binding)
    } yield {
      val hof = ExprOuterClass.HigherOrderFunc
        .newBuilder()
        .setFunc(func)
        .setArray(arrayProto)
        .setParamName(CometNamedLambdaVariable.uniqueName(lambdaVar))
        .setBody(bodyProto)
      ExprOuterClass.Expr.newBuilder().setHigherOrderFunc(hof).build()
    }
  }
}

object CometArrayFilter extends CometExpressionSerde[ArrayFilter] with NativeLambdaSerde {

  override def getSupportLevel(expr: ArrayFilter): SupportLevel = Compatible()

  override def convert(
      expr: ArrayFilter,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    expr.function match {
      case LambdaFunction(IsNotNull(v: NamedLambdaVariable), Seq(lambdaVar), _)
          if v.exprId == lambdaVar.exprId =>
        // Fast path: Catalyst desugars `array_compact` to `filter(arr, x -> x IS NOT NULL)`, so
        // restore the native serde here (avoids per-batch JNI). Guard requires the IsNotNull
        // operand to be the lambda variable itself, not a captured column (#4830).
        CometArrayCompact.convert(expr, inputs, binding)
      case LambdaFunction(body, Seq(lambdaVar: NamedLambdaVariable), _)
          if isNotNullInDisguise(body, lambdaVar) =>
        // `nvl(x, '') != ''` on a numeric array: same native serde, and no cast of every element
        // to a string.
        CometArrayCompact.convert(expr, inputs, binding)
      case LambdaFunction(body, Seq(lambdaVar: NamedLambdaVariable), _)
          if binding && nativeLambdaSupported(expr.argument, body) =>
        // The body is made of expressions Comet evaluates natively, so run the lambda over the
        // flattened elements of the whole batch instead of once per element in the JVM.
        convertLambda("array_filter", expr.argument, lambdaVar, body, inputs, binding).orElse(
          dispatch(expr, inputs, binding))
      case _ => dispatch(expr, inputs, binding)
    }
  }

  /**
   * Whether `body` is `x IS NOT NULL` written the way a rule on a numeric array writes it,
   * `nvl(x, '') != ''`. Spark plans that on an int, double, decimal, date or timestamp element as
   * `NOT (coalesce(CAST(x AS STRING), '') = '')`, in either operand order. Such a cast is empty
   * for no value, so the predicate holds exactly when `x` is not NULL. Evaluating it as written
   * casts every element to a string. A string element has no cast and is left to the lambda.
   */
  private def isNotNullInDisguise(body: Expression, lambdaVar: NamedLambdaVariable): Boolean = {
    def isEmptyString(e: Expression): Boolean = e match {
      case Literal(s: UTF8String, _: StringType) => s.numBytes() == 0
      case _ => false
    }
    def isCoalescedCast(e: Expression): Boolean = e match {
      case Coalesce(Seq(c: Cast, empty)) if isEmptyString(empty) =>
        c.child match {
          case v: NamedLambdaVariable => v.exprId == lambdaVar.exprId
          case _ => false
        }
      case _ => false
    }
    isFixedWidth(lambdaVar.dataType) && (body match {
      case Not(EqualTo(l, r)) =>
        (isCoalescedCast(l) && isEmptyString(r)) ||
        (isEmptyString(l) && isCoalescedCast(r))
      case _ => false
    })
  }

  /**
   * General lambda: run Spark's own evaluation through the codegen dispatcher so the result
   * matches Spark exactly, like the other higher-order functions (`transform`, `exists`). Falls
   * back to Spark when the dispatcher is disabled.
   */
  private def dispatch(
      expr: ArrayFilter,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] =
    CometScalaUDF.emitJvmCodegenDispatch(expr, inputs, binding)
}

/**
 * A lambda parameter inside the body of a higher-order function that Comet runs natively. It is
 * only reachable from such a body: the enclosing serde decides whether to serialize the body.
 */
object CometNamedLambdaVariable extends CometExpressionSerde[NamedLambdaVariable] {

  /**
   * The native side resolves a lambda variable by name, so the name must be unique per lambda.
   */
  def uniqueName(v: NamedLambdaVariable): String = s"${v.name}#${v.exprId.id}"

  override def convert(
      expr: NamedLambdaVariable,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val variable = ExprOuterClass.LambdaVariable.newBuilder().setName(uniqueName(expr))
    Some(ExprOuterClass.Expr.newBuilder().setLambdaVariable(variable).build())
  }
}

object CometSize extends CometExpressionSerde[Size] with GatedCodegenDispatchFallback {

  override def getUnsupportedReasons(): Seq[String] =
    Seq(NullGuardSupport.nondeterministicReason)

  override def getSupportLevel(expr: Size): SupportLevel = {
    NullGuardSupport.nondeterministicChild(Seq(expr.child)).getOrElse {
      expr.child.dataType match {
        case _: ArrayType => Compatible()
        case _: MapType => Compatible()
        case other =>
          Unsupported(Some(s"Unsupported child data type: $other"))
      }
    }
  }

  override def convert(
      expr: Size,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val arrayExprProto = exprToProtoInternal(expr.child, inputs, binding)

    // Native size gives -1 for NULL, the legacy answer, so the NULL guard is needed only when
    // a NULL child must give NULL. The guard serializes the child twice, which would run an
    // expensive child such as a Scala UDF twice per row.
    if (expr.legacySizeOfNull || !expr.child.nullable) {
      return scalarFunctionExprToProto("size", arrayExprProto)
    }

    for {
      isNotNullExprProto <- createIsNotNullExprProto(expr, inputs, binding)
      sizeScalarExprProto <- scalarFunctionExprToProto("size", arrayExprProto)
      nullLiteralExprProto <- exprToProtoInternal(Literal(null, IntegerType), inputs, binding)
    } yield {
      val caseWhenExpr = ExprOuterClass.CaseWhen
        .newBuilder()
        .addWhen(isNotNullExprProto)
        .addThen(sizeScalarExprProto)
        .setElseExpr(nullLiteralExprProto)
        .build()
      ExprOuterClass.Expr
        .newBuilder()
        .setCaseWhen(caseWhenExpr)
        .build()
    }
  }

  private def createIsNotNullExprProto(
      expr: Size,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    createUnaryExpr(
      expr.child,
      inputs,
      binding,
      (builder, unaryExpr) => builder.setIsNotNull(unaryExpr))
  }

}

object CometArrayPosition extends CometExpressionSerde[ArrayPosition] with ArraysBase {

  override def getSupportLevel(expr: ArrayPosition): SupportLevel = {
    if (expr.children.forall(_.foldable)) {
      // Fall back to Spark for all-literal args so ConstantFolding can handle it.
      Unsupported(Some("all arguments are literals, falling back to Spark"))
    } else {
      childTypesSupportLevel(expr)
    }
  }

  override def convert(
      expr: ArrayPosition,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val arrayExprProto = exprToProtoInternal(expr.left, inputs, binding)
    val elementExprProto = exprToProtoInternal(expr.right, inputs, binding)

    // Use spark_array_position which returns Int64 and 0 when not found
    // (matching Spark's behavior)
    val optExpr =
      scalarFunctionExprToProto("spark_array_position", arrayExprProto, elementExprProto)
    withNullShortCircuit(expr, optExpr)
  }
}

object CometArraysZip extends CometExpressionSerde[ArraysZip] with GatedCodegenDispatchFallback {

  override def getUnsupportedReasons(): Seq[String] = Seq(
    "An array whose element type is a map, a day-time or year-month interval, a variant, a " +
      "`TIME` value or a user-defined type has no native `arrays_zip` kernel, and neither does " +
      "a struct or inner array that holds one of those.",
    NullGuardSupport.nondeterministicReason)

  private def isTypeSupported(dt: DataType): Boolean = {
    import DataTypes._
    dt match {
      case BooleanType | ByteType | ShortType | IntegerType | LongType | FloatType | DoubleType |
          _: DecimalType | DateType | TimestampType | TimestampNTZType | StringType | NullType |
          BinaryType =>
        true
      case ArrayType(elementType, _) => isTypeSupported(elementType)
      case StructType(fields) => fields.forall(f => isTypeSupported(f.dataType))
      case _ => false
    }
  }

  override def getSupportLevel(expr: ArraysZip): SupportLevel = {
    NullGuardSupport.nondeterministicChild(expr.children).getOrElse {
      expr.children
        .map(_.dataType)
        .collectFirst { case dt if !isTypeSupported(dt) => dt }
        .map(dt => Unsupported(Some(s"Unsupported child data type: $dt")))
        .getOrElse(Compatible())
    }
  }

  override def convert(
      expr: ArraysZip,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {

    val exprChildren: Seq[Option[ExprOuterClass.Expr]] =
      expr.children.map(exprToProtoInternal(_, inputs, binding))
    val names: Seq[Any] = expr.names.map(_.eval(EmptyRow))

    // mimic Spark's ArraysZip behavior: returns NULL if any argument is NULL
    val combinedNullCheck = expr.children.map(child => IsNotNull(child)).reduce(And)
    val isNotNullExpr = exprToProtoInternal(combinedNullCheck, inputs, binding)
    val nullLiteralProto =
      exprToProtoInternal(Literal(null, expr.dataType), Seq.empty, binding = true)

    if (exprChildren.forall(
        _.isDefined) && isNotNullExpr.isDefined && nullLiteralProto.isDefined) {
      val arraysZip: ExprOuterClass.ArraysZip = ExprOuterClass.ArraysZip
        .newBuilder()
        .addAllValues(exprChildren.map(_.get).asJava)
        .addAllNames(names.map(_.toString).asJava)
        .build()

      val caseWhenExpr = ExprOuterClass.CaseWhen
        .newBuilder()
        .addWhen(isNotNullExpr.get)
        .addThen(ExprOuterClass.Expr.newBuilder().setArraysZip(arraysZip).build())
        .setElseExpr(nullLiteralProto.get)
        .build()
      Some(
        ExprOuterClass.Expr
          .newBuilder()
          .setCaseWhen(caseWhenExpr)
          .build())

    } else {
      withFallbackReason(expr, "unsupported arguments for ArraysZip")
      None
    }
  }
}

trait ArraysBase {

  def isTypeSupported(dt: DataType): Boolean = {
    import DataTypes._
    dt match {
      case BooleanType | ByteType | ShortType | IntegerType | LongType | FloatType | DoubleType |
          _: DecimalType | DateType | TimestampType | TimestampNTZType | StringType =>
        true
      case BinaryType => false
      case ArrayType(elementType, _) => isTypeSupported(elementType)
      case _: StructType =>
        // https://github.com/apache/datafusion-comet/issues/1307
        false
      case _ => false
    }
  }

  /**
   * Support level based on whether every input data type is supported. Returns `Unsupported` for
   * the first unsupported input type, otherwise `Compatible`.
   */
  def childTypesSupportLevel(expr: Expression): SupportLevel =
    expr.children
      .map(_.dataType)
      .collectFirst { case dt if !isTypeSupported(dt) => dt }
      .map(dt => Unsupported(Some(s"data type not supported: $dt")))
      .getOrElse(Compatible())

  /**
   * Cast `srcArray` and `item` to one deeply-nullable element type, for the native kernels that
   * require the two Arrow types to be equal (`array_append`, `array_insert`). A `CreateArray`
   * source is already deeply-nullable (see `CometCreateArray`) while a standalone item keeps
   * Spark's Catalyst nullability, so for a complex element type the two disagree. Casting only
   * widens metadata, and lands on both expressions' declared `asNullable` output element type.
   * Primitive element types already agree, so the gate leaves them untouched.
   */
  def widenElementInLockstep(srcArray: Expression, item: Expression): (Expression, Expression) = {
    val srcType = srcArray.dataType.asInstanceOf[ArrayType]
    if (isComplexType(srcType.elementType)) {
      val elementType = deepNullable(srcType.elementType)
      val arrayType = ArrayType(elementType, containsNull = true)
      val widenedSrc = if (srcType == arrayType) srcArray else Cast(srcArray, arrayType)
      val widenedItem = if (item.dataType == elementType) item else Cast(item, elementType)
      (widenedSrc, widenedItem)
    } else {
      (srcArray, item)
    }
  }
}

object CometArrayTransform extends CometCodegenDispatch[ArrayTransform]

/**
 * `exists(arr, x -> body)`. When the body is made of natively supported expressions it runs under
 * DataFusion's `array_any_match`, which returns what Spark returns with three-valued logic: true
 * for a match, NULL when none matches but the predicate was NULL for some element, false
 * otherwise. Spark returns false instead of NULL in that last case when
 * `spark.sql.legacy.followThreeValuedLogicInArrayExists` is false, so `exists` stays on the
 * dispatcher with that setting.
 *
 * Spark also stops at the first element that matches, so it never evaluates the body on the
 * elements after it, while `array_any_match` evaluates the body on every element of the batch. A
 * body in which any expression can raise would raise on an element Spark never reaches, so it
 * stays on the dispatcher whatever operators it uses.
 */
object CometArrayExists extends CometExpressionSerde[ArrayExists] with NativeLambdaSerde {

  override def getSupportLevel(expr: ArrayExists): SupportLevel = Compatible()

  override def convert(
      expr: ArrayExists,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    expr.function match {
      case LambdaFunction(body, Seq(lambdaVar: NamedLambdaVariable), _)
          if binding && expr.followThreeValuedLogic &&
            nativeLambdaSupported(expr.argument, body) && !body.exists(mayRaise) =>
        convertLambda("array_any_match", expr.argument, lambdaVar, body, inputs, binding)
          .orElse(dispatch(expr, inputs, binding))
      case _ => dispatch(expr, inputs, binding)
    }
  }

  /** Spark's own evaluation through the codegen dispatcher, as for `transform` and `forall`. */
  private def dispatch(
      expr: ArrayExists,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] =
    CometScalaUDF.emitJvmCodegenDispatch(expr, inputs, binding)
}

object CometArrayForAll extends CometCodegenDispatch[ArrayForAll]

object CometArrayAggregate extends CometCodegenDispatch[ArrayAggregate]

object CometArraySort extends CometExpressionSerde[ArraySort] with CometTypeShim {
  private def usesDefaultComparator(expr: ArraySort): Boolean = expr.function match {
    case lambda: LambdaFunction if lambda.arguments.length == 2 =>
      val left = lambda.arguments.head
      val right = lambda.arguments(1)
      val noNulls = If(
        LessThan(left, right),
        Literal(-1),
        If(GreaterThan(left, right), Literal(1), Literal(0)))
      val withNulls = If(
        And(IsNull(left), IsNull(right)),
        Literal(0),
        If(IsNull(left), Literal(1), If(IsNull(right), Literal(-1), noNulls)))
      lambda.function == withNulls ||
      (!expr.argument.dataType.asInstanceOf[ArrayType].containsNull &&
        lambda.function == noNulls)
    case _ => false
  }

  override def convert(
      expr: ArraySort,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val elementType = expr.argument.dataType.asInstanceOf[ArrayType].elementType
    if (usesDefaultComparator(expr) && !hasNonDefaultStringCollation(elementType)) {
      scalarFunctionExprToProto(
        "spark_array_sort",
        exprToProtoInternal(expr.argument, inputs, binding))
    } else {
      CometScalaUDF.emitJvmCodegenDispatch(expr, inputs, binding)
    }
  }
}

object CometZipWith extends CometCodegenDispatch[ZipWith]

object CometSequence extends CometExpressionSerde[Sequence] with CodegenDispatchFallback {

  private val temporalUnsupportedReason =
    "date and timestamp element types run through the JVM codegen dispatcher"

  private val unsafeArgUnsupportedReason =
    "sequence arguments must be literals or column references; other shapes run through the " +
      "JVM codegen dispatcher to preserve Spark's per-row null short-circuit"

  override def getSupportLevel(expr: Sequence): SupportLevel = expr.start.dataType match {
    case ByteType | ShortType | IntegerType | LongType =>
      // Spark's codegen for `Sequence` short-circuits per row: any null argument returns null
      // without evaluating the rest. DataFusion evaluates each scalar-UDF argument over the
      // whole batch before calling the outer kernel, so a sub-expression with side effects
      // (a nested call, a `CASE WHEN`, even a zero-arg UDF like `boom()`) could fire on rows
      // Spark's null check would have discarded. A tree-shape "no children" test is not
      // enough — a zero-arg UDF has empty children but still executes. Only literals and
      // column references are safe to lower natively; anything else falls back to the
      // codegen dispatcher, which keeps the whole tree inside Spark's guarded evaluation.
      if (argsAreLiteralsOrRefs(expr)) Compatible()
      else Unsupported(Some(unsafeArgUnsupportedReason))
    case DateType | TimestampType | TimestampNTZType =>
      // Temporal sequences step through timezone/DST/legacy-calendar arithmetic
      // (https://github.com/apache/datafusion-comet/issues/5349), so they stay on the JVM
      // codegen dispatcher.
      Unsupported(Some(temporalUnsupportedReason))
    case other =>
      Unsupported(Some(s"sequence with element type $other is not supported natively"))
  }

  private def argsAreLiteralsOrRefs(expr: Sequence): Boolean = {
    val args = Seq(expr.start, expr.stop) ++ expr.stepOpt
    args.forall {
      case _: Literal | _: Attribute | _: BoundReference => true
      case _ => false
    }
  }

  override def getUnsupportedReasons(): Seq[String] =
    Seq(temporalUnsupportedReason, unsafeArgUnsupportedReason)

  override def getCompatibleNotes(): Seq[String] = Seq(
    "When `stop - start` overflows a long but the sequence is short, Spark 4.0.5, 4.1.4, 4.2.1 " +
      "and later return its elements (SPARK-58821), and earlier releases raise " +
      "`INTERNAL_ERROR`. Comet chooses the behavior by the Spark version number. On a vendor " +
      "build that reports an older version but includes SPARK-58821, Comet raises the error " +
      "where Spark returns the elements.")

  /**
   * The native variant for a Spark version. Where SparkFixes.sequenceRecomputesOverflowedLength
   * holds (SPARK-58821), Spark returns the exact length when `stop - start` overflows a long but
   * the length is small, and `spark_sequence_recomputed` does the same. Earlier releases raise
   * INTERNAL_ERROR("Unreachable code reached.") there, as `spark_sequence` does.
   */
  def nativeFunction(version: String): String =
    if (SparkFixes.sequenceRecomputesOverflowedLength(version)) "spark_sequence_recomputed"
    else "spark_sequence"

  override def convert(
      expr: Sequence,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val startExprProto = exprToProtoInternal(expr.start, inputs, binding)
    val stopExprProto = exprToProtoInternal(expr.stop, inputs, binding)
    // With no step argument the native kernel computes Spark's per-row default,
    // `start <= stop ? 1 : -1`, which cannot be expressed as a plan-time literal.
    val argProtos = Seq(startExprProto, stopExprProto) ++
      expr.stepOpt.map(exprToProtoInternal(_, inputs, binding))
    scalarFunctionExprToProtoWithReturnType(
      nativeFunction(SPARK_VERSION),
      expr.dataType,
      failOnError = false,
      argProtos: _*)
  }
}
