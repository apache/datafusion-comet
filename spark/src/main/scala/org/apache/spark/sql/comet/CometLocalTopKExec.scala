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

import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression, SortOrder}
import org.apache.spark.sql.catalyst.optimizer.BuildRight
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.physical.Partitioning
import org.apache.spark.sql.execution.{SparkPlan, TakeOrderedAndProjectExec}
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.types.{ByteType, IntegerType, LongType, ShortType, StringType}

import com.google.common.base.Objects

import org.apache.comet.CometConf
import org.apache.comet.serde.OperatorOuterClass.{Operator, Sort}
import org.apache.comet.serde.QueryPlanSerde.exprToProto

object CometLocalTopKExec {

  private def integralKey(expr: Expression): Boolean =
    expr.isInstanceOf[Attribute] && (expr.dataType match {
      case ByteType | ShortType | IntegerType | LongType => true
      case _ => false
    })

  private def eligible(child: CometNativeExec, limit: Int): Boolean = child match {
    case _: CometNativeScanExec => true
    case join: CometBroadcastHashJoinExec =>
      // Each retained batch can pin the broadcast string buffers. Keep the heap small
      // enough for DataFusion to compact the candidates as full join batches arrive.
      limit <= CometConf.COMET_BATCH_SIZE.get(join.conf) / 4 &&
      join.joinType == Inner && join.buildSide == BuildRight && join.condition.isEmpty &&
      !join.nativeOp.getHashJoin.getDynamicFilterEnabled &&
      join.leftKeys.size == 1 && join.rightKeys.size == 1 &&
      integralKey(join.leftKeys.head) && integralKey(join.rightKeys.head) &&
      join.right.output.exists(_.dataType == StringType)
    case _ => false
  }

  /** Insert the local selection before serializing the input pipeline. */
  def create(op: TakeOrderedAndProjectExec): Option[CometLocalTopKExec] = {
    if (!CometConf.COMET_EXEC_TOPK_FUSION_ENABLED.get(op.conf) || op.limit <= 0 ||
      SortOrder.orderingSatisfies(op.child.outputOrdering, op.sortOrder)) {
      return None
    }

    (op.child, op.sortOrder) match {
      case (input: CometNativeExec, Seq(order))
          if eligible(input, op.limit) && integralKey(order.child) =>
        exprToProto(order, input.output).map { sortOrder =>
          // Spark's physical limit already includes the offset. Each partition retains that
          // many candidates; only the final TopK applies the offset after the shuffle.
          val dynamicFilterEnabled = input.isInstanceOf[CometNativeScanExec] &&
            CometConf.COMET_EXEC_TOPK_DYNAMIC_FILTER_ENABLED.get(op.conf)
          val sort = Sort
            .newBuilder()
            .addSortOrders(sortOrder)
            .setFetch(op.limit)
            .setSkip(0)
            .setDynamicFilterEnabled(dynamicFilterEnabled)
          val nativeOp = Operator
            .newBuilder()
            .setPlanId(op.id)
            .setSort(sort)
            .addChildren(input.nativeOp)
            .build()
          CometLocalTopKExec(
            nativeOp,
            op,
            input.output,
            op.limit,
            op.sortOrder,
            dynamicFilterEnabled,
            input,
            SerializedPlan(None))
        }
      case _ => None
    }
  }
}

/** Selects candidates within one Spark partition in the same native execution as its input. */
case class CometLocalTopKExec(
    override val nativeOp: Operator,
    override val originalPlan: SparkPlan,
    override val output: Seq[Attribute],
    limit: Int,
    sortOrder: Seq[SortOrder],
    dynamicFilterEnabled: Boolean,
    child: SparkPlan,
    override val serializedPlanOpt: SerializedPlan)
    extends CometUnaryExec {

  override def sparkFallback(newChildren: Seq[SparkPlan]): SparkPlan = newChildren match {
    // Local candidate selection was inserted by Comet. Only the outer TopK owns
    // the original Spark operator's offset and projection.
    case Seq(restoredChild) => restoredChild
    case _ =>
      throw new CometExec.InvalidSparkFallbackException(
        s"CometLocalTopKExec expected one restored child but received ${newChildren.size}")
  }

  override def outputPartitioning: Partitioning = child.outputPartitioning

  override def outputOrdering: Seq[SortOrder] = sortOrder

  override protected def withNewChildInternal(newChild: SparkPlan): SparkPlan =
    copy(child = newChild)

  override def stringArgs: Iterator[Any] =
    Iterator(limit, sortOrder, dynamicFilterEnabled, output, child)

  override def equals(obj: Any): Boolean = obj match {
    case other: CometLocalTopKExec =>
      output == other.output && limit == other.limit && sortOrder == other.sortOrder &&
      dynamicFilterEnabled == other.dynamicFilterEnabled && child == other.child &&
      serializedPlanOpt == other.serializedPlanOpt
    case _ => false
  }

  override def hashCode(): Int =
    Objects.hashCode(output, Int.box(limit), sortOrder, Boolean.box(dynamicFilterEnabled), child)

  override lazy val metrics: Map[String, SQLMetric] =
    CometMetricNode.baselineMetrics(sparkContext) ++ Map(
      "dynamic_filter_topk_filters_attached" ->
        SQLMetrics.createMetric(sparkContext, "TopK reader filters attached"),
      "dynamic_filter_topk_filters_skipped" ->
        SQLMetrics.createMetric(sparkContext, "TopK reader filters skipped"))
}
