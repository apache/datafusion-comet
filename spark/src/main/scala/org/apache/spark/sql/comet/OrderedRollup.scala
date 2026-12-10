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

package org.apache.spark.sql.comet

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{Final, Partial, Sum}
import org.apache.spark.sql.catalyst.plans.physical.HashPartitioning
import org.apache.spark.sql.comet.execution.shuffle.{CometNativeShuffle, CometShuffleExchangeExec}
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.types._

import org.apache.comet.CometConf
import org.apache.comet.serde.OperatorOuterClass.RankLikeFunction

/**
 * For a NULLS FIRST limit, L distinct groups in the NULL partition suffice even when other tasks
 * change every aggregate value. Only mark a private consumer path. The exchanges retain the limit
 * in their canonical identity so a different consumer cannot read pruned output.
 */
object OrderedRollup {
  def apply(plan: SparkPlan): SparkPlan = plan match {
    case top: CometTakeOrderedAndProjectExec
        if CometConf.COMET_EXEC_AGGREGATE_HIERARCHICAL_ROLLUP_ORDERED_LIMIT_ENABLED
          .get(plan.conf) &&
          CometConf.COMET_EXEC_AGGREGATE_HIERARCHICAL_ROLLUP_ENABLED.get(plan.conf) &&
          top.offset == 0 &&
          top.limit > 0 && top.limit <= 4096 && top.sortOrder.headOption.exists(
            _.nullOrdering == NullsFirst) &&
          top.sortOrder.forall(_.child.isInstanceOf[Attribute]) && top.projectList.forall(
            direct) &&
          !CometConf.COMET_EXEC_TRANSITION_REVERT_ENABLED.get(plan.conf) =>
      val first = top.sortOrder.head.child
      val path = for {
        (last, outer) <- consumer(top, first)
        exchange <- nativeExchange(last.child).filter { e =>
          e.child match {
            case partial: CometHashAggregateExec => eligible(last, partial, first)
            case _ => false
          }
        }
      } yield (exchange, outer)
      path match {
        case Some((inner, outer)) =>
          plan.transformDown {
            case e: CometShuffleExchangeExec if (e eq inner) || outer.exists(_ eq e) =>
              val marked = e.copy(orderedRollupLimit = top.limit)
              marked.copyTagsFrom(e)
              marked
          }
        case None => plan
      }
    case _ => plan
  }

  private def direct(e: Expression): Boolean = e match {
    case _: Attribute => true
    case a: Alias => a.child.isInstanceOf[Attribute]
    case _ => false
  }

  private def nativeExchange(p: SparkPlan): Option[CometShuffleExchangeExec] = p match {
    case e: CometShuffleExchangeExec if e.shuffleType == CometNativeShuffle =>
      e.outputPartitioning match {
        case h: HashPartitioning if h.expressions.forall(_.isInstanceOf[Attribute]) => Some(e)
        case _ => None
      }
    case _ => None
  }

  // The first L positions in the NULL partition have rank at most L, including ties.
  private def consumer(
      top: CometTakeOrderedAndProjectExec,
      first: Expression): Option[(CometHashAggregateExec, Option[CometShuffleExchangeExec])] =
    top.child match {
      case a: CometHashAggregateExec => Some((a, None))
      case filter: CometFilterExec =>
        (filter.child, filter.condition) match {
          case (w: CometWindowExec, LessThanOrEqual(attr: Attribute, Literal(k: Int, _)))
              if k >= top.limit && w.partitionSpec.size == 1 &&
                w.partitionSpec.head.semanticEquals(first) && w.orderSpec.forall(
                  _.child.isInstanceOf[Attribute]) =>
            def below(p: SparkPlan, mode: String): Option[SparkPlan] = p match {
              case g: CometWindowGroupLimitExec
                  if g.mode == mode && g.limit == k &&
                    g.rankLikeFunction == RankLikeFunction.Rank &&
                    g.partitionSpec == w.partitionSpec && g.orderSpec == w.orderSpec =>
                g.child match {
                  case s: CometSortExec if s.sortOrder.forall(_.child.isInstanceOf[Attribute]) =>
                    Some(s.child)
                  case _ => None
                }
              case _ => None
            }
            w.windowExpression match {
              case Seq(a @ Alias(WindowExpression(_: Rank, _), _))
                  if a.toAttribute.semanticEquals(attr) =>
                for {
                  input <- below(w.child, "Final")
                  exchange <- nativeExchange(input)
                  agg <- below(exchange.child, "Partial").collect {
                    case a: CometHashAggregateExec => a
                  }
                } yield (agg, Some(exchange))
              case _ => None
            }
          case _ => None
        }
      case _ => None
    }

  // RollupSafety must still prove that no group can overflow before serializing the
  // limit. Rust checks the exact prefix chain and the position of the grouping ID.
  private def eligible(
      last: CometHashAggregateExec,
      partial: CometHashAggregateExec,
      first: Expression): Boolean = {
    val keys = partial.groupingExpressions
    def decimalSum(agg: CometHashAggregateExec): Boolean =
      agg.aggregateExpressions.size == 1 && agg.aggregateExpressions.forall { a =>
        !a.isDistinct && a.filter.isEmpty && a.deterministic &&
        a.aggregateFunction.isInstanceOf[Sum] &&
        a.aggregateFunction.dataType.isInstanceOf[DecimalType]
      }

    keys.size >= 3 && keys.head.nullable && keys.head.semanticEquals(first) &&
    keys.forall {
      case a: Attribute =>
        a.dataType match {
          case ByteType | ShortType | IntegerType | LongType | DateType | StringType |
              _: DecimalType =>
            true
          case _ => false
        }
      case _ => false
    } && last.groupingExpressions.size == keys.size &&
    last.groupingExpressions.zip(keys).forall { case (a, b) => a.semanticEquals(b) } &&
    last.resultExpressions.forall(direct) &&
    partial.nativeOp.hasHashAgg && partial.nativeOp.getHashAgg.getGroupingExprsCount == keys.size &&
    decimalSum(partial) && partial.aggregateExpressions.head.mode == Partial &&
    decimalSum(last) && last.aggregateExpressions.head.mode == Final &&
    (partial.child match {
      case expand: CometExpandExec => expand.projections.size == keys.size
      case _ => false
    })
  }
}
