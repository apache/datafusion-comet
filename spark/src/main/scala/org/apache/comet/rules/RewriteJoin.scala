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

import org.apache.spark.sql.catalyst.expressions.SortOrder
import org.apache.spark.sql.catalyst.optimizer.{BuildLeft, BuildRight, BuildSide, JoinSelectionHelper}
import org.apache.spark.sql.catalyst.plans.{ExistenceJoin, LeftSemi}
import org.apache.spark.sql.catalyst.plans.logical.Join
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.comet.CometSortMergeJoinExec
import org.apache.spark.sql.execution.{SortExec, SparkPlan, UnaryExecNode}
import org.apache.spark.sql.execution.exchange.{Exchange, ShuffleExchangeLike}
import org.apache.spark.sql.execution.joins.{BroadcastHashJoinExec, BroadcastNestedLoopJoinExec, HashJoin, ShuffledHashJoinExec, SortMergeJoinExec}
import org.apache.spark.sql.internal.SQLConf

import org.apache.comet.CometConf
import org.apache.comet.CometSparkSessionExtensions.{withFallbackReason, withInfo}

/**
 * Adapted from equivalent rule in Apache Gluten.
 *
 * This rule replaces [[SortMergeJoinExec]] with [[ShuffledHashJoinExec]].
 */
object RewriteJoin extends JoinSelectionHelper {

  /** Marks a hash join that `rewrite` made from a sort-merge join. */
  private val REWRITTEN_TAG = TreeNodeTag[Unit]("comet.rewrittenFromSortMergeJoin")

  private def getSmjBuildSide(join: SortMergeJoinExec): Option[BuildSide] = {
    val leftBuildable = canBuildShuffledHashJoinLeft(join.joinType)
    val rightBuildable = canBuildShuffledHashJoinRight(join.joinType)
    if (!leftBuildable && !rightBuildable) {
      return None
    }
    if (!leftBuildable) {
      return Some(BuildRight)
    }
    if (!rightBuildable) {
      return Some(BuildLeft)
    }
    val side = join.logicalLink
      .flatMap {
        case join: Join => Some(getOptimalBuildSide(join))
        case _ => None
      }
      .getOrElse {
        // If smj has no logical link, or its logical link is not a join,
        // then we always choose left as build side.
        BuildLeft
      }
    Some(side)
  }

  private def removeSort(plan: SparkPlan) = plan match {
    case _: SortExec => plan.children.head
    case _ => plan
  }

  /**
   * Restores the ordering of any operator whose child no longer has the ordering the operator
   * requires, using the same check as EnsureRequirements. EnsureRequirements puts no sort above a
   * sort-merge join whose output ordering already satisfies its parent, so when rewrite turns
   * that join into a hash join and removes its sorts, a kept parent such as another sort-merge
   * join on the same key would read unsorted input. The rewrite is undone for the joins whose
   * order the parent reads, since sorting a join's output costs more than sorting its inputs
   * whenever the join emits more rows than it reads. A selective join emits fewer, so there the
   * revert sorts more rows than a sort above the hash join would. Neither shape can be told from
   * Spark's estimates, which without CBO put an inner join's size at the product of its inputs'.
   * Where the revert does not restore the ordering, a local sort is added under the parent. Plans
   * that already satisfy their required orderings are returned unchanged.
   */
  def restoreRequiredOrdering(plan: SparkPlan): SparkPlan = plan.transformUp { case p =>
    withOrderedChildren(p)
  }

  private def withOrderedChildren(plan: SparkPlan): SparkPlan =
    plan.withNewChildren(plan.children.zip(plan.requiredChildOrdering).map {
      case (child, required) if !satisfies(child, required) =>
        Some(revertOrderedJoins(child))
          .filter(satisfies(_, required))
          .getOrElse(SortExec(required, global = false, child = child))
      case (child, _) => child
    })

  private def satisfies(plan: SparkPlan, required: Seq[SortOrder]): Boolean =
    SortOrder.orderingSatisfies(plan.outputOrdering, required)

  /**
   * Turns the rewritten hash joins that a plan's output ordering would come from back into
   * sort-merge joins. The ordering passes through operators with one child, other than a sort or
   * an exchange, and through a hash join's streamed side. A sort-merge join needs its own inputs
   * ordered too, so a chain of rewritten joins on the same key is undone down to its first join.
   *
   * A join stays a hash join, with a sort above it, where the revert would leave Comet running
   * less of the plan in Comet or reading an order that is not kept. Comet runs the sort-merge
   * join in Spark for keys such as structs. It runs a null-aware anti join in Spark when its
   * streamed side is ordered, so the walk does not go below one. A broadcast nested loop join
   * reports an order its native form does not keep (#6898), so no join is reverted to read it.
   */
  private def revertOrderedJoins(plan: SparkPlan): SparkPlan = plan match {
    case j: ShuffledHashJoinExec if j.getTagValue(REWRITTEN_TAG).isDefined =>
      val smj = SortMergeJoinExec(
        j.leftKeys,
        j.rightKeys,
        j.joinType,
        j.condition,
        j.left,
        j.right,
        j.isSkewJoin)
      if (!CometSortMergeJoinExec.supportsKeysAndCondition(smj) ||
        smj.children.zip(smj.requiredChildOrdering).exists { case (child, required) =>
          satisfies(child, required) && readsNestedLoopJoin(child)
        }) {
        plan
      } else {
        val sorted = withOrderedChildren(smj)
        // Takes the logical link and the other tags the hash join took from the sort-merge join.
        sorted.copyTagsFrom(j)
        sorted.unsetTagValue(REWRITTEN_TAG)
        withInfo(
          sorted,
          "Cannot rewrite SortMergeJoin to HashJoin: an operator above reads its order")
      }
    case j: BroadcastHashJoinExec if j.isNullAwareAntiJoin => plan
    case j: HashJoin =>
      j.buildSide match {
        case BuildLeft => j.withNewChildren(Seq(j.left, revertOrderedJoins(j.right)))
        case BuildRight => j.withNewChildren(Seq(revertOrderedJoins(j.left), j.right))
      }
    case _: SortExec | _: ShuffleExchangeLike => plan
    case u: UnaryExecNode => u.withNewChildren(Seq(revertOrderedJoins(u.child)))
    case _ => plan
  }

  // Drop once #6898 is fixed.
  private def readsNestedLoopJoin(plan: SparkPlan): Boolean = plan match {
    case _: BroadcastNestedLoopJoinExec => true
    case _: SortExec | _: Exchange => false
    case p => p.children.exists(readsNestedLoopJoin)
  }

  /**
   * The largest build side the rewrite converts, or None when the limit is switched off. Unset
   * means Spark's own rule for choosing a shuffled hash join by size: the broadcast threshold
   * times the initial shuffle partition count. A non-positive threshold only disables broadcast
   * joins and says nothing about the hash table an executor can hold, so Spark's default
   * threshold stands in for it.
   */
  private def maxBuildSize(conf: SQLConf): Option[BigInt] =
    CometConf.COMET_FORCE_SHJ_MAX_BUILD_SIZE.get(conf) match {
      case Some(limit) if limit <= 0 => None
      case Some(limit) => Some(BigInt(limit))
      case None =>
        val threshold = conf.autoBroadcastJoinThreshold
        val perPartition =
          if (threshold > 0) threshold else SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.defaultValue.get
        Some(BigInt(perPartition) * conf.numShufflePartitions)
    }

  /**
   * Why the build side is too large to rewrite, or None when it fits. Like Spark's
   * canBuildLocalHashMapBySize, the size must be strictly under the limit. The hash join cannot
   * spill, so a build side without statistics is refused as well. Spark reports an unknown size
   * as Long.MaxValue, which fails the comparison on its own.
   */
  private def buildSideOverLimit(
      smj: SortMergeJoinExec,
      buildSide: BuildSide,
      conf: SQLConf): Option[String] =
    maxBuildSize(conf).flatMap { limit =>
      smj.logicalLink match {
        case Some(join: Join) =>
          val buildSize = buildSide match {
            case BuildLeft => join.left.stats.sizeInBytes
            case BuildRight => join.right.stats.sizeInBytes
          }
          if (buildSize >= limit) {
            Some(
              s"build side size estimate of $buildSize bytes is not under the limit of " +
                s"$limit bytes")
          } else {
            None
          }
        case _ => Some("no statistics are available for the build side")
      }
    }

  def rewrite(plan: SparkPlan, conf: SQLConf): SparkPlan = plan match {
    case smj: SortMergeJoinExec =>
      getSmjBuildSide(smj) match {
        case Some(BuildRight)
            if smj.joinType == LeftSemi || smj.joinType.isInstanceOf[ExistenceJoin] =>
          // LeftSemi https://github.com/apache/datafusion-comet/issues/2667
          // ExistenceJoin https://github.com/apache/datafusion-comet/issues/2697
          withFallbackReason(
            smj,
            "Cannot rewrite SortMergeJoin to HashJoin: " +
              s"BuildRight with ${smj.joinType} is not supported")
          plan
        case Some(buildSide) =>
          buildSideOverLimit(smj, buildSide, conf) match {
            case Some(reason) =>
              // The sort-merge join still runs natively, so this is information for extended
              // explain rather than a fallback reason.
              withInfo(smj, s"Cannot rewrite SortMergeJoin to HashJoin: $reason")
              plan
            case None =>
              val shj = ShuffledHashJoinExec(
                smj.leftKeys,
                smj.rightKeys,
                smj.joinType,
                buildSide,
                smj.condition,
                removeSort(smj.left),
                removeSort(smj.right),
                smj.isSkewJoin)
              // transformUp copies the sort-merge join's tags, such as its logical link, only
              // to a node that has none, so copy them before adding this one.
              shj.copyTagsFrom(smj)
              shj.setTagValue(REWRITTEN_TAG, ())
              shj
          }
        case _ => plan
      }
    case _ => plan
  }

  def getOptimalBuildSide(join: Join): BuildSide = {
    val leftSize = join.left.stats.sizeInBytes
    val rightSize = join.right.stats.sizeInBytes
    val leftRowCount = join.left.stats.rowCount
    val rightRowCount = join.right.stats.rowCount
    if (leftSize == rightSize && rightRowCount.isDefined && leftRowCount.isDefined) {
      if (rightRowCount.get <= leftRowCount.get) {
        return BuildRight
      }
      return BuildLeft
    }
    if (rightSize <= leftSize) {
      return BuildRight
    }
    BuildLeft
  }
}
