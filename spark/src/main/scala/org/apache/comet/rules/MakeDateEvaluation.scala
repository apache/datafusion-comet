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

import java.time.LocalDate

import org.apache.spark.sql.catalyst.expressions.{Add, Alias, And, Attribute, AttributeSet, BinaryComparison, Cast, ConditionalExpression, CreateArray, CreateNamedStruct, DateAdd, DateDiff, DateFormatClass, DateSub, EqualNullSafe, Expression, GetDateField, Greatest, HashExpression, IsNotNull, IsNull, Least, Literal, MakeDate, Multiply, Not, Or, SortOrder, Subtract, UnixDate}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Count}
import org.apache.spark.sql.catalyst.optimizer.BuildLeft
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.comet._
import org.apache.spark.sql.comet.execution.shuffle.CometShuffleExchangeExec
import org.apache.spark.sql.execution._
import org.apache.spark.sql.execution.adaptive.{BroadcastQueryStageExec, QueryStageExec}
import org.apache.spark.sql.execution.aggregate.{BaseAggregateExec, HashAggregateExec, ObjectHashAggregateExec}
import org.apache.spark.sql.execution.exchange.{Exchange, ReusedExchangeExec}
import org.apache.spark.sql.execution.joins.{BaseJoinExec, BroadcastHashJoinExec, BroadcastNestedLoopJoinExec}
import org.apache.spark.sql.types.{ByteType, IntegerType, ShortType}

import org.apache.comet.{CometConf, CometExplainInfo}
import org.apache.comet.serde.CometMakeDate
import org.apache.comet.shims.ShimCometWindowGroupLimit

/** Keeps make_date on Spark's row path where native batching can change whether it throws. */
private[rules] object MakeDateEvaluation {
  private val sparkEvaluation = TreeNodeTag[String]("comet.makeDateSparkEvaluation")
  private val collectProjectionLimit = TreeNodeTag[Int]("comet.makeDateCollectProjectionLimit")
  private val collectLimitReason = "make_date requires Spark evaluation below LIMIT"

  // A prepared plan can serve both collect() and QueryExecution.toRdd, including javaToPython.
  // Only the latter can stop inside the final batch, even inside an explicit collect limit.
  def guardRowIterator(plan: SparkPlan): SparkPlan = {
    def needsRows(node: SparkPlan): Boolean = node match {
      case limit: CometCollectLimitExec => limit.limit != 1 && needsRows(limit.child)
      case limit: CollectLimitExec => limit.limit != 1 && needsRows(limit.child)
      case project: CometProjectExec =>
        (containsMakeDate(project.projectList) &&
          !project.projectList.forall(canEvaluateProjectionEagerly)) || needsRows(project.child)
      case project: ProjectExec =>
        // A Spark projection can get its year from an eager Comet cast below it.
        (containsMakeDate(project.projectList) &&
          project.child.exists(_.isInstanceOf[CometProjectExec])) || needsRows(project.child)
      case op @ (_: CometFilterExec | _: CometExplodeExec | _: CometExpandExec) =>
        containsMakeDate(op.expressions) || op.children.exists(needsRows)
      case _: ColumnarToRowTransition | _: FilterExec | _: GenerateExec | _: ExpandExec |
          _: CometCoalesceExec | _: CoalesceExec | _: UnionExec | _: CometUnionExec =>
        node.children.exists(needsRows)
      case _ => false
    }

    if (enabled(plan) && needsRows(plan)) CometRowIteratorExec(plan) else plan
  }

  // Return a copy: failed cap conversion must leave the original guarded pipeline untouched.
  def collectLimitProjection(project: ProjectExec, limit: Int): Option[ProjectExec] =
    if (enabled(project) && project.getTagValue(collectProjectionLimit).contains(limit)) {
      val candidate = project.copy()
      candidate.copyTagsFrom(project)
      clearCollectLimitReason(candidate)
      Some(candidate)
    } else None

  def withCappedProjection(limit: CollectLimitExec, project: SparkPlan): CollectLimitExec = {
    val capped = limit.copy(child = project)
    capped.copyTagsFrom(limit)
    clearCollectLimitReason(capped)
    capped
  }

  private def clearCollectLimitReason(plan: SparkPlan): Unit = {
    if (plan.getTagValue(sparkEvaluation).contains(collectLimitReason)) {
      plan.unsetTagValue(sparkEvaluation)
    }
    plan.unsetTagValue(collectProjectionLimit)
    plan.getTagValue(CometExplainInfo.FALLBACK_REASONS).foreach { reasons =>
      val remaining = reasons - collectLimitReason
      if (remaining.isEmpty) plan.unsetTagValue(CometExplainInfo.FALLBACK_REASONS)
      else plan.setTagValue(CometExplainInfo.FALLBACK_REASONS, remaining)
    }
  }

  private def enabled(plan: SparkPlan): Boolean =
    CometConf.COMET_EXEC_MAKE_DATE_OPERATOR_FALLBACK_ENABLED.get(plan.conf)

  def reason(plan: SparkPlan): Option[String] =
    if (enabled(plan)) plan.getTagValue(sparkEvaluation) else None

  private def containsMakeDate(expressions: Seq[Expression]): Boolean =
    expressions.exists(_.exists(_.isInstanceOf[MakeDate]))

  // Spark's epoch-day conversion can overflow even with ANSI disabled. Exclude the two
  // partially representable boundary years, so every valid month/day fits in Date32.
  private val firstCompleteYear = LocalDate.ofEpochDay(Int.MinValue.toLong).getYear + 1
  private val lastCompleteYear = LocalDate.ofEpochDay(Int.MaxValue.toLong).getYear - 1

  private def isSmallIntegerWidening(cast: Cast): Boolean =
    cast.dataType == IntegerType &&
      (cast.child.dataType == ByteType || cast.child.dataType == ShortType)

  // This only describes computations over their input values. An attribute may still name a
  // deferred producer, so argument lineage and sibling provenance must be tracked separately.
  private def canEvaluateProjectionEagerly(expression: Expression): Boolean = expression match {
    case Alias(child, _) => canEvaluateProjectionEagerly(child)
    case date: MakeDate if !date.failOnError =>
      val boundedYear = date.year match {
        case Literal(year: Int, IntegerType) =>
          year >= firstCompleteYear && year <= lastCompleteYear
        case cast: Cast if isSmallIntegerWidening(cast) => true
        case _ => false
      }
      boundedYear && date.children.forall {
        case cast: Cast if isSmallIntegerWidening(cast) =>
          CometMakeDate.canEvaluateEagerly(cast.child)
        case child => CometMakeDate.canEvaluateEagerly(child)
      }
    case _ => CometMakeDate.canEvaluateEagerly(expression)
  }

  private def containsDeferredAggregateDate(expression: Expression): Boolean = expression match {
    // COUNT checks its sole nullable argument on every input row. Filters, other nullable
    // arguments, and a non-nullable argument can let Spark skip evaluating the date.
    case AggregateExpression(Count(Seq(child)), _, _, None, _) if child.nullable => false
    case _: MakeDate => true
    case _ => expression.children.exists(containsDeferredAggregateDate)
  }

  private case class ProjectionDemand(
      boundary: String,
      deferred: AttributeSet,
      // Deferred inputs whose producers need guarding even when they contain no make_date.
      guardedInputs: AttributeSet,
      // Date argument lineage retained until a streamed join can skip its input rows.
      dateInputs: AttributeSet)

  // Attributes may stand for deferred expressions in a lower projection, not materialized values.
  private def harmlessValue(expression: Expression): Boolean =
    expression.references.isEmpty && CometMakeDate.canEvaluateEagerly(expression)

  /** References that a consumer requires without exposing a potentially skipped sibling. */
  private def eagerReferences(expression: Expression): AttributeSet = expression match {
    case attribute: Attribute => AttributeSet(Seq(attribute))
    case _ =>
      val children = expression match {
        case date: MakeDate =>
          val firstNullable = date.children.indexWhere(_.nullable)
          date.children.take(if (firstNullable < 0) date.children.size else firstNullable + 1)
        case conditional: ConditionalExpression =>
          val required = conditional.alwaysEvaluatedInputs
          if (conditional.children.filterNot(required.contains).forall(harmlessValue)) required
          else Nil
        case _: Alias | _: Cast | _: IsNull | _: IsNotNull | _: Not | _: UnixDate |
            _: GetDateField =>
          expression.children
        case _: EqualNullSafe | _: CreateArray | _: CreateNamedStruct | _: Greatest | _: Least |
            _: HashExpression[_] =>
          expression.children
        case _: And | _: Or =>
          if (harmlessValue(expression.children(1))) expression.children.take(1) else Nil
        case _: Add | _: Subtract | _: Multiply | _: BinaryComparison | _: DateAdd | _: DateSub |
            _: DateDiff | _: DateFormatClass =>
          val left = expression.children.head
          val right = expression.children(1)
          if (!left.nullable) expression.children
          // A right-hand attribute can inline a throwing expression from an earlier projection.
          // Only self-contained harmless values are safe without tracing that attribute's source.
          else if (harmlessValue(right)) Seq(left)
          else Nil
        // Unknown expressions may skip inputs or catch errors raised by their children.
        case _ => Nil
      }
      AttributeSet(children.flatMap(eagerReferences))
  }

  private def nativeBroadcastInput(plan: SparkPlan): Option[SparkPlan] = plan match {
    case _: CometBroadcastExchangeExec => Some(plan)
    case stage: BroadcastQueryStageExec => nativeBroadcastInput(stage.plan).map(_ => stage)
    case reuse: ReusedExchangeExec => nativeBroadcastInput(reuse.child).map(_ => reuse)
    case sink: CometSinkPlaceHolder => nativeBroadcastInput(sink.child)
    case wrapper: CometScanWrapper => nativeBroadcastInput(wrapper.originalPlan)
    case _ => None
  }

  private def restoreBroadcast(plan: SparkPlan, reason: String): SparkPlan =
    nativeBroadcastInput(plan)
      .map { input =>
        // Spark joins need a HashedRelation (or rows for a nested-loop join), not Arrow buffers.
        // The existing transition decodes the cached broadcast and applies its Spark broadcast
        // mode, including through AQE/reuse wrappers, without re-executing the build input.
        val restored = CometColumnarToRowExec(input)
        restored.setTagValue(sparkEvaluation, reason)
        CometExecRule.copyLogicalLinks(plan, restored, clearMissing = false)
        restored
      }
      .getOrElse(plan)

  /**
   * Before conversion, tag operators that must stay in Spark. For a prepared row iterator,
   * restore those operators directly without changing the plan shared with collect(). Reasons
   * propagate back to the consumer so no eager Arrow batch separates a throwing projection from
   * its lazy consumer. Exchanges materialize their input independently. Local sorts and
   * aggregates do so only after their consumer requests input.
   */
  def preserve(plan: SparkPlan, forIterator: Boolean = false): SparkPlan = {
    if (!forIterator && !enabled(plan)) return plan

    def visit(
        node: SparkPlan,
        rowDemand: Option[String],
        projectionDemand: Option[ProjectionDemand],
        directCollectLimit: Option[Int] = None): (SparkPlan, Option[String], AttributeSet) = {
      // Candidate tags describe this walk's parent context, not a previous AQE plan.
      if (!forIterator) node.unsetTagValue(collectProjectionLimit)
      node match {
        // Materialized stages are independent producers. Their plans have already been guarded.
        case _: QueryStageExec | _: ReusedExchangeExec => return (node, None, AttributeSet.empty)
        // A copy would update a different accumulator from the one registered with Spark.
        case _: CollectMetricsExec if forIterator => return (node, None, AttributeSet.empty)
        // These wrappers do not have the child shape of their original Spark operator.
        case wrapper: CometScanWrapper =>
          val (child, childReason, dateOutputs) =
            visit(wrapper.originalPlan, rowDemand, projectionDemand, directCollectLimit)
          return if (childReason.isDefined) (child, childReason, dateOutputs)
          else (wrapper.copy(originalPlan = child), None, dateOutputs)
        case sink: CometSinkPlaceHolder =>
          val (child, childReason, dateOutputs) =
            visit(sink.child, rowDemand, projectionDemand, directCollectLimit)
          return if (childReason.isDefined) (child, childReason, dateOutputs)
          else (sink.withNewChildren(Seq(child)), None, dateOutputs)
        case _ =>
      }

      val original = node match {
        case scan: CometScanExec =>
          CometScanUtils.copyScanWithFilters(
            scan.wrapped,
            scan.partitionFilters,
            scan.dataFilters)
        case scan: CometNativeScanExec => scan.sparkFallback(Nil)
        case native: CometExec => native.originalPlan
        case shuffle: CometShuffleExchangeExec => shuffle.originalPlan
        case broadcast: CometBroadcastExchangeExec => broadcast.originalPlan
        case _ => node
      }
      val evaluatesDate = containsMakeDate(original.expressions)
      val exchange = original.isInstanceOf[Exchange]
      val join = original.isInstanceOf[BaseJoinExec]
      // Broadcast joins can inline streamed expressions into their consumer. Their build side
      // materializes rows; shuffled hash and sort-merge joins also isolate the streamed input.
      val streamedChildIndex = original match {
        case hash: BroadcastHashJoinExec if hash.supportCodegen =>
          Some(if (hash.buildSide == BuildLeft) 1 else 0)
        case nestedLoop: BroadcastNestedLoopJoinExec if nestedLoop.supportCodegen =>
          Some(if (nestedLoop.buildSide == BuildLeft) 1 else 0)
        case _ => None
      }
      val localMaterialization = original match {
        case _: SortExec | _: HashAggregateExec | _: ObjectHashAggregateExec => true
        case _: TakeOrderedAndProjectExec => true
        case _ => false
      }
      // Keep already prepared inputs intact, including their AQE stages and codegen.
      // An Arrow map reads batches directly, so row demand stops at its output.
      if (forIterator &&
        (exchange || localMaterialization || node.isInstanceOf[CometMapInBatchExec])) {
        return (node, None, AttributeSet.empty)
      }
      val startsLimit = original match {
        case _: CollectLimitExec | _: LocalLimitExec | _: GlobalLimitExec => true
        case topK: TakeOrderedAndProjectExec =>
          SortOrder.orderingSatisfies(topK.child.outputOrdering, topK.sortOrder)
        case _
            if ShimCometWindowGroupLimit.windowGroupLimitClass.exists(_.isInstance(original)) =>
          true
        case _ => false
      }
      // A row observation uses child.execute() even for collect. Plan its input once so
      // iterators can reuse the observer and its accumulator without rebuilding either.
      val rowObservation = original.isInstanceOf[CollectMetricsExec] &&
        original.getTagValue(CometCollectMetricsExec.REQUIRES_ROW_CONSUMPTION).contains(true)
      val childDemand = original match {
        case _ if exchange => None
        // A join can leave a local sort or aggregate completely unpolled.
        case _ if join || rowDemand.contains("JOIN") => Some("JOIN")
        case _ if startsLimit => Some("LIMIT")
        case _: SampleExec => Some("SAMPLE")
        case _: MapPartitionsExec => Some("a mapPartitions function")
        case _ if rowObservation => Some("a row observation")
        case _ if localMaterialization => None
        case _ => rowDemand
      }
      val childProjectionDemand = original match {
        case _ if rowObservation =>
          // A date above the observer can skip a computed argument below it on unread rows.
          projectionDemand.map { demand =>
            demand.copy(guardedInputs = demand.guardedInputs ++ demand.dateInputs)
          }
        // Generated filters can defer deterministic projection outputs until a row is accepted.
        case filter: FilterExec =>
          Some(
            ProjectionDemand(
              "FILTER",
              filter.child.outputSet,
              projectionDemand.map(_.guardedInputs).getOrElse(AttributeSet.empty),
              projectionDemand.map(_.dateInputs).getOrElse(AttributeSet.empty)))
        case project: ProjectExec =>
          val deferred = projectionDemand.map(_.deferred).getOrElse(AttributeSet.empty)
          val eager = project.projectList
            .filter(output => !output.deterministic || !deferred.contains(output.toAttribute))
            .flatMap(eagerReferences)
          // ProjectExec forces repeated inputs and nondeterministic outputs. Other inputs can
          // remain inlined in a consumer's conditional, even across intervening aliases.
          val skipped = project.child.outputSet -- project.usedInputs -- AttributeSet(eager)
          val inheritedInputs =
            projectionDemand.map(_.guardedInputs).getOrElse(AttributeSet.empty)
          // A consumer can require the date but still skip another output of this projection.
          val guardedOutputs = inheritedInputs ++
            (if (evaluatesDate) deferred else AttributeSet.empty)
          val directDateInputs = AttributeSet(project.projectList.flatMap { output =>
            output.collect { case date: MakeDate => date }.flatMap(_.references)
          })
          val inputsToGuard =
            directDateInputs ++ AttributeSet(project.projectList.flatMap { output =>
              if ((output.deterministic || rowDemand.isDefined) &&
                guardedOutputs.contains(output.toAttribute)) {
                output.references.toSeq
              } else {
                Nil
              }
            })
          // Keep argument lineage through eager aliases too. A join below this projection can
          // discard an input row before this projection ever requires the argument's value.
          val dateInputs =
            directDateInputs ++ AttributeSet(project.projectList.flatMap { output =>
              if (projectionDemand.exists(_.dateInputs.contains(output.toAttribute))) {
                output.references.toSeq
              } else {
                Nil
              }
            })
          // A lazy row consumer can skip even the date's required arguments on unread rows.
          val guardedChildInputs =
            inputsToGuard.intersect(if (rowDemand.isDefined) project.child.outputSet else skipped)
          if (skipped.isEmpty && guardedChildInputs.isEmpty && dateInputs.isEmpty) {
            None
          } else {
            Some(
              ProjectionDemand(
                projectionDemand.map(_.boundary).getOrElse("PROJECT"),
                skipped,
                guardedChildInputs,
                dateInputs))
          }
        case _ if exchange || localMaterialization => None
        case _ => projectionDemand
      }
      val childCollectLimit = original match {
        case limit: CollectLimitExec
            if limit.limit >= 0 && rowDemand.isEmpty && projectionDemand.isEmpty =>
          Some(limit.limit)
        case _ => None
      }
      val visited = node.children.zipWithIndex.map { case (child, index) =>
        val demand = if (!join) {
          childProjectionDemand
        } else if (streamedChildIndex.contains(index)) {
          childProjectionDemand.map { demand =>
            // Keys and conditions force their inputs on each visited row. An outer row consumer
            // can still skip that row altogether, so retain its guarded inputs in that case.
            val required = if (rowDemand.isDefined) AttributeSet.empty else original.references
            val streamedOutputs = original.children(index).outputSet
            val forwarded = streamedOutputs -- required
            demand.copy(
              deferred = demand.deferred.intersect(forwarded),
              guardedInputs = (demand.guardedInputs ++ demand.dateInputs).intersect(forwarded),
              // A key is required only on this join's input rows. An earlier join can still
              // discard rows before producing that key, so retain its argument lineage.
              dateInputs = demand.dateInputs.intersect(streamedOutputs))
          }
        } else {
          None
        }
        visit(child, childDemand, demand, childCollectLimit)
      }
      val childReason = visited.flatMap(_._2).headOption
      val childDateOutputs = AttributeSet(visited.zipWithIndex.flatMap {
        case ((_, _, outputs), index) if !join || streamedChildIndex.contains(index) => outputs
        case _ => AttributeSet.empty
      })
      // Date provenance flows up through aliases while deferred evaluation flows down. This
      // also finds a skipped sibling computed in a projection above the date's producer.
      val dateDerivedOutputs = if (exchange || localMaterialization) {
        AttributeSet.empty
      } else {
        original match {
          case project: ProjectExec =>
            AttributeSet(
              project.projectList
                .filter { output =>
                  containsMakeDate(Seq(output)) || output.references
                    .intersect(childDateOutputs)
                    .nonEmpty
                }
                .map(_.toAttribute))
          case _ => childDateOutputs.intersect(original.outputSet)
        }
      }
      // An exchange evaluates its partition keys for every input before a consumer reads rows.
      val safeProjection = original match {
        case project: ProjectExec => project.projectList.forall(canEvaluateProjectionEagerly)
        case _ => false
      }
      val rowReason = if (evaluatesDate && !exchange && !safeProjection) {
        rowDemand.map(boundary => s"make_date requires Spark evaluation below $boundary")
      } else None
      // A safe date producer can remain native, but its NULL output can still hide a throwing
      // arithmetic operand in the consumer. The expression serde only sees an attribute here.
      val maskedDateSibling = childDateOutputs.nonEmpty && original.expressions.exists(_.exists {
        case arithmetic @ (_: Add | _: Subtract | _: Multiply) =>
          val left = arithmetic.children.head
          val right = arithmetic.children(1)
          left.nullable && left.references.intersect(childDateOutputs).nonEmpty &&
          !CometMakeDate.canEvaluateEagerly(right)
        case _ => false
      })
      val operatorReason = original match {
        case _ if maskedDateSibling =>
          Some(s"make_date requires Spark evaluation in ${original.nodeName}")
        case project: ProjectExec =>
          projectionDemand
            .filter(demand =>
              project.projectList.exists { output =>
                val computation = output match {
                  case alias: Alias => alias.child
                  case other => other
                }
                val deferredDate = output.deterministic &&
                  demand.deferred.contains(output.toAttribute) && containsMakeDate(Seq(output)) &&
                  !canEvaluateProjectionEagerly(output)
                val deferredComputation = (output.deterministic || rowDemand.isDefined) &&
                  (demand.guardedInputs.contains(output.toAttribute) ||
                    (dateDerivedOutputs.nonEmpty && demand.deferred.contains(
                      output.toAttribute))) &&
                  !canEvaluateProjectionEagerly(computation)
                deferredDate || deferredComputation
              })
            .map(demand => s"make_date requires Spark evaluation below ${demand.boundary}")
        case aggregate: BaseAggregateExec
            if aggregate.expressions.exists(containsDeferredAggregateDate) =>
          Some(s"make_date requires Spark evaluation in ${original.nodeName}")
        // Join keys/conditions and top-k outputs can be skipped inside the operator.
        case _: BaseJoinExec | _: TakeOrderedAndProjectExec if evaluatesDate =>
          Some(s"make_date requires Spark evaluation in ${original.nodeName}")
        case _ => None
      }
      // An existing Spark guard alone does not require rebuilding its codegen stage.
      val ownReason =
        if (forIterator && !node.isInstanceOf[CometExec]) None
        else reason(node).orElse(rowReason).orElse(operatorReason)
      val fallbackReason = ownReason.orElse(if (exchange) None else childReason)
      if (forIterator && fallbackReason.isEmpty) return (node, None, dateDerivedOutputs)
      val children = visited.map { case (child, _, _) =>
        val input =
          if (join && fallbackReason.isDefined) restoreBroadcast(child, fallbackReason.get)
          else child
        // Splitting a fused projection from its input makes that input a new block root.
        if (forIterator && input.supportsColumnar) {
          input match {
            case block: CometNativeExec => ColumnarToRowExec(block.convertBlock())
            case other => ColumnarToRowExec(other)
          }
        } else input
      }
      val rebuilt = node match {
        case _: WholeStageCodegenExec | _: InputAdapter if forIterator => children.head
        case _: RowToColumnarExec | _: CometSparkToColumnarExec if childReason.isDefined =>
          children.head
        case _: ColumnarToRowExec | _: CometColumnarToRowExec
            if childReason.isDefined && !children.head.supportsColumnar =>
          children.head
        case native: CometExec if fallbackReason.isDefined || children != node.children =>
          native.sparkFallback(children)
        case _ if (original ne node) && (fallbackReason.isDefined || children != node.children) =>
          original.withNewChildren(children)
        case _ => node.withNewChildren(children)
      }
      // The iterator must leave the cached plan and its planning tags intact for later actions.
      if (forIterator) return (rebuilt, fallbackReason, dateDerivedOutputs)
      CometExecRule.copyLogicalLinks(node, rebuilt, clearMissing = false)
      rebuilt.unsetTagValue(collectProjectionLimit)
      if (original.isInstanceOf[ProjectExec] && rowReason.contains(collectLimitReason) &&
        operatorReason.isEmpty && childReason.isEmpty &&
        reason(node).forall(_ == collectLimitReason)) {
        directCollectLimit.foreach(rebuilt.setTagValue(collectProjectionLimit, _))
      }
      fallbackReason.foreach(rebuilt.setTagValue(sparkEvaluation, _))
      (rebuilt, fallbackReason, dateDerivedOutputs)
    }

    // Dataset.rdd adds an object-producing root, and its caller may read only a few objects.
    // EliminateSerialization can leave a typed operator, filter, or project at that root.
    def producesObjects(op: SparkPlan): Boolean = op match {
      case _: ObjectProducerExec => true
      case _: FilterExec | _: ProjectExec => producesObjects(op.children.head)
      case _ => false
    }
    val rootDemand =
      if (forIterator) Some("a row iterator")
      else if (producesObjects(plan)) Some("code reading Dataset.rdd")
      else None
    visit(plan, rootDemand, None)._1
  }
}
