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

package org.apache.comet.rules

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Average, Count, Partial, PartialMerge}
import org.apache.spark.sql.comet.{CometFilterExec, CometInMemoryTableScanExec, CometProjectExec, CometScanWrapper}
import org.apache.spark.sql.execution.{FilterExec, ProjectExec, SparkPlan}
import org.apache.spark.sql.execution.aggregate.HashAggregateExec
import org.apache.spark.sql.execution.columnar.InMemoryTableScanExec
import org.apache.spark.sql.types._

import org.apache.comet.CometConf
import org.apache.comet.serde.CometAverage

/**
 * Replace repeated global FILTER updates with one grouped update per row. Expand only the
 * per-range states, then merge locally so even an empty partition emits the original one row.
 */
private[rules] object DisjointRangeAggregate {
  private case class Band(key: AttributeReference, lower: Int, upper: Int) {
    def bounds: (Int, Int) = (lower, upper)
  }

  private def band(e: Expression): Option[Band] = e match {
    case EqualNullSafe(test, Literal(true, BooleanType)) => band(test)
    case And(IsNotNull(key), test) => band(test).filter(_.key.semanticEquals(key))
    case And(test, IsNotNull(key)) => band(test).filter(_.key.semanticEquals(key))
    case And(
          GreaterThanOrEqual(k: AttributeReference, Literal(lo: Int, IntegerType)),
          LessThanOrEqual(other, Literal(hi: Int, IntegerType)))
        if lo <= hi && k.dataType == IntegerType && k.semanticEquals(other) =>
      Some(Band(k, lo, hi))
    case _ => None
  }

  private def scanBands(e: Expression, key: AttributeReference): Seq[Option[(Int, Int)]] =
    e match {
      case Or(left, right) => scanBands(left, key) ++ scanBands(right, key)
      // Spark can factor the null check out of an OR. Every matching band already
      // requires a non-null key. Keep other predicates in the domain comparison.
      case And(IsNotNull(k: AttributeReference), rest) if k.semanticEquals(key) =>
        scanBands(rest, key)
      case And(rest, IsNotNull(k: AttributeReference)) if k.semanticEquals(key) =>
        scanBands(rest, key)
      // The filter can refine the nullability of the same attribute in the project.
      case _ => Seq(band(e).filter(_.key.semanticEquals(key)).map(_.bounds))
    }

  private def supported(a: AggregateExpression): Boolean = {
    if (a.mode != Partial || a.isDistinct || !a.filter.exists(
        _.isInstanceOf[AttributeReference])) {
      return false
    }
    a.aggregateFunction match {
      case c: Count =>
        c.children.forall {
          case _: AttributeReference | _: Literal => true
          case _ => false
        }
      case avg: Average =>
        avg.child match {
          case input: AttributeReference =>
            Set[DataType](ByteType, ShortType, IntegerType).contains(input.dataType)
          case UnscaledValue(input: AttributeReference) =>
            input.dataType match {
              case d: DecimalType => d.precision <= 9
              case _ => false
            }
          case _ => false
        }
      case _ => false
    }
  }

  def rewrite(
      agg: HashAggregateExec,
      queryStagePrep: Boolean,
      convert: SparkPlan => Option[SparkPlan]): Option[SparkPlan] = {
    val expressions = agg.aggregateExpressions
    if (agg.groupingExpressions.nonEmpty || expressions.isEmpty || !expressions.forall(
        supported)) {
      return None
    }
    val project = agg.child match {
      case p: CometProjectExec => p
      case _ => return None
    }
    val input = project.child match {
      case f: CometFilterExec => f
      case _ => return None
    }

    // Only replace projected guards and pass-through columns. Never discard an expression
    // that could throw, or an additional predicate on the scan.
    val columns = project.projectList.collect { case a: AttributeReference => a }
    val available = AttributeSet(columns)
    val ranges = project.projectList
      .collect { case a: Alias =>
        band(a.child).map(b => a.exprId -> b)
      }
      .flatten
      .sortBy(_._2.lower)
    def guard(a: AggregateExpression): ExprId =
      a.filter.get.asInstanceOf[AttributeReference].exprId
    val byGuard = expressions.groupBy(guard)
    if (ranges.size < 2 || ranges.size + columns.size != project.projectList.size ||
      ranges.map(_._1).toSet != byGuard.keySet ||
      !expressions.forall(_.aggregateFunction.references.subsetOf(available))) {
      return None
    }

    val bands = ranges.map(_._2)
    val pairs = bands.zip(bands.tail)
    val key = bands.head.key
    val domain = scanBands(input.condition, key)
    if (!bands.forall(_.key.semanticEquals(key)) ||
      pairs.exists { case (a, b) => a.upper >= b.lower } ||
      domain.toSet != bands.map(b => Some(b.bounds)).toSet) {
      return None
    }

    val shared = byGuard(ranges.head._1).map(_.copy(filter = None))
    val averages = shared.filter(_.aggregateFunction.isInstanceOf[Average])
    // All supported inputs have magnitude <= 2^31. A subtotal of at most 2^22
    // values is exact in Double, regardless of the order within the batch.
    if (averages.nonEmpty && CometConf.COMET_BATCH_SIZE.get(agg.conf) > (1 << 22)) {
      return None
    }
    averages.foreach(_.setTagValue(CometAverage.BatchSubtotals, true))
    def function(a: AggregateExpression): Expression = a.aggregateFunction.canonicalized
    val states = shared.map(_.aggregateFunction.inputAggBufferAttributes)
    val byFunction = shared.map(function).zip(states).toMap
    val outputStates = expressions.flatMap(_.aggregateFunction.inputAggBufferAttributes)
    // Bound the expanded states to 1 MiB of numeric values per partition.
    if (byFunction.size != shared.size ||
      !byGuard.values.forall(group =>
        group.size == shared.size &&
          group.map(function).toSet == byFunction.keySet) ||
      outputStates.map(_.exprId) != agg.output.map(_.exprId) ||
      outputStates.size.toLong * bands.size > (1 << 17)) {
      return None
    }

    // A cache scan can inherit the guard projection's logical link. Until AQE turns the
    // scan into a query stage, it may reuse that projection under an unrevised aggregate
    // that still needs the guards. A materialized stage is a leaf and remains eligible.
    def pendingCache(plan: SparkPlan): Boolean = plan.exists {
      case _: InMemoryTableScanExec | _: CometInMemoryTableScanExec => true
      // Spark-to-Arrow hides its input from tree traversal until conversion is complete.
      case scan: CometScanWrapper => pendingCache(scan.originalPlan)
      case _ => false
    }
    if (queryStagePrep && pendingCache(input)) {
      return None
    }

    // AQE finds the logical stage boundary from the first tagged operator below an exchange.
    // Keep the original partial's link on the local merge that now produces its buffers.
    def replace(original: SparkPlan, plan: SparkPlan): Option[SparkPlan] = {
      CometExecRule.copyLogicalLinks(original, plan, clearMissing = false)
      convert(plan)
    }

    val contiguous = pairs.forall { case (a, b) => a.upper.toLong + 1 == b.lower }
    val filtered = if (contiguous) {
      val condition = And(
        GreaterThanOrEqual(key, Literal(bands.head.lower)),
        LessThanOrEqual(key, Literal(bands.last.upper)))
      replace(input.originalPlan, FilterExec(condition, input.child))
    } else {
      Some(input)
    }

    val bucket = Alias(classifier(bands, contiguous), "rangeBucket")()
    val group = bucket.toAttribute
    val ids = ranges.map(_._1).zipWithIndex.toMap
    // Each row now holds one range's partial buffers. Fill the other ranges with the
    // identity for merging counts and sums. The existing final aggregate sees the same layout.
    val expanded = expressions.flatMap { a =>
      val belongs = EqualTo(group, Literal(ids(guard(a))))
      val buffers = byFunction(function(a))
      buffers.zip(a.aggregateFunction.inputAggBufferAttributes).map { case (state, dest) =>
        Alias(If(belongs, state, Literal.default(state.dataType)), dest.name)(exprId =
          dest.exprId)
      }
    }

    for {
      rows <- filtered
      classified <- replace(project.originalPlan, ProjectExec(columns :+ bucket, rows))
      grouped <- convert(
        agg.copy(
          groupingExpressions = Seq(group),
          aggregateExpressions = shared,
          aggregateAttributes = shared.flatMap(_.aggregateFunction.aggBufferAttributes),
          resultExpressions = Seq(group) ++ states.flatten,
          child = classified))
      wide <- convert(ProjectExec(expanded, grouped))
      merged <- replace(
        agg,
        agg.copy(
          aggregateExpressions = expressions.map(_.copy(mode = PartialMerge, filter = None)),
          child = wide))
    } yield merged
  }

  private def classifier(bands: Seq[Band], contiguous: Boolean): Expression = {
    val key = bands.head.key
    val lo = bands.head.lower.toLong
    val span = bands.last.upper.toLong - lo
    val width = bands.head.upper - lo + 1
    if (contiguous && span <= Int.MaxValue &&
      bands.forall(b => b.upper.toLong - b.lower + 1 == width)) {
      // Replace division by a positive constant with a fixed point reciprocal. The function
      // is monotone. Verifying both endpoints of *every* band proves it on the filtered domain.
      var shift = 0
      while (shift < 31) {
        val factor = ((1L << shift) + width - 1) / width
        def index(n: Int): Long = ((n - lo) * factor) >> shift
        if (span * factor <= Int.MaxValue && bands.indices.forall { i =>
            index(bands(i).lower) == i && index(bands(i).upper) == i
          }) {
          val offset = Subtract(key, Literal(lo.toInt))
          return ShiftRight(Multiply(offset, Literal(factor.toInt)), Literal(shift))
        }
        shift += 1
      }
    }

    // The exact union below the projection has already excluded nulls and gaps.
    def split(first: Int, last: Int): Expression = {
      if (first == last) return Literal(first)
      val mid = (first + last) / 2
      If(LessThanOrEqual(key, Literal(bands(mid).upper)), split(first, mid), split(mid + 1, last))
    }
    split(0, bands.size - 1)
  }
}
