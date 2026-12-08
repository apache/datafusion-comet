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

import org.apache.spark.TaskContext
import org.apache.spark.rdd.{ParallelCollectionRDD, RDD}
import org.apache.spark.serializer.Serializer
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeSet, NamedExpression, SortOrder}
import org.apache.spark.sql.catalyst.util.truncatedString
import org.apache.spark.sql.comet.execution.arrow.CometArrowStream
import org.apache.spark.sql.comet.execution.shuffle.{CometShuffledBatchRDD, CometShuffleExchangeExec}
import org.apache.spark.sql.comet.util.{Utils => CometUtils}
import org.apache.spark.sql.execution.{SparkPlan, TakeOrderedAndProjectExec, UnaryExecNode, UnsafeRowSerializer}
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics, SQLShuffleReadMetricsReporter, SQLShuffleWriteMetricsReporter}
import org.apache.spark.sql.vectorized.ColumnarBatch

import org.apache.comet.{CometConf, ConfigEntry}
import org.apache.comet.CometSparkSessionExtensions.isCometShuffleEnabled
import org.apache.comet.serde.{Compatible, Incompatible, OperatorOuterClass, SupportLevel, Unsupported}
import org.apache.comet.serde.QueryPlanSerde.{exprToProto, laterSortKeyThatCanFail, supportedSortType, withSharedSubexpressions}
import org.apache.comet.serde.operator.CometSink

object CometTakeOrderedAndProjectExec extends CometSink[TakeOrderedAndProjectExec] {

  override def enabledConfig: Option[ConfigEntry[Boolean]] = Some(
    CometConf.COMET_EXEC_TAKE_ORDERED_AND_PROJECT_ENABLED)

  override def getSupportLevel(op: TakeOrderedAndProjectExec): SupportLevel = {
    if (!isCometShuffleEnabled(op.conf)) {
      return Unsupported(Some("TakeOrderedAndProject requires shuffle to be enabled"))
    }
    // The same scope as `finalNativePlan`, which serializes the projection at execution
    val unsupportedProjection = withSharedSubexpressions(op.projectList, certain = true) {
      op.projectList.find(p => exprToProto(p, op.child.output).isEmpty)
    }
    if (unsupportedProjection.isDefined) {
      return Unsupported(Some(s"unsupported projection: ${unsupportedProjection.get}"))
    }
    val laterKeyReason = laterSortKeyThatCanFail(op.sortOrder).map(s =>
      s"sort key ${s.child.sql} can fail on rows that Spark's ordering skips")
    // The same scope as `topKNativePlan`
    val unsupportedSortOrder = withSharedSubexpressions(Seq.empty, certain = false) {
      op.sortOrder.find(s => exprToProto(s, op.child.output).isEmpty)
    }
    if (unsupportedSortOrder.isDefined) {
      // An Extract* under SortOrder also fails serialization, which would hide the TopK reason.
      // Unsupported, not Incompatible, so allowIncompatible cannot run an unserializable key.
      return Unsupported(
        laterKeyReason.orElse(Some(s"unsupported sort order: ${unsupportedSortOrder.get}")))
    }
    if (!supportedSortType(op, op.sortOrder)) {
      return Unsupported(Some("unsupported data type in sort order"))
    }
    laterKeyReason.map(r => Incompatible(Some(r))).getOrElse(Compatible())
  }

  override def createExec(
      nativeOp: OperatorOuterClass.Operator,
      op: TakeOrderedAndProjectExec): CometNativeExec = {
    CometSinkPlaceHolder(
      nativeOp,
      op,
      CometTakeOrderedAndProjectExec(
        op,
        op.output,
        op.limit,
        op.offset,
        op.sortOrder,
        op.projectList,
        CometLocalTopKExec.create(op).getOrElse(op.child)))
  }
}

/**
 * Comet physical plan node for Spark `TakeOrderedAndProjectExec`.
 *
 * It is used to execute a `TakeOrderedAndProjectExec` physical operator by using Comet native
 * engine. It is not like other physical plan nodes which are wrapped by `CometExec`, because it
 * contains two native executions separated by a Comet shuffle exchange.
 */
case class CometTakeOrderedAndProjectExec(
    override val originalPlan: SparkPlan,
    override val output: Seq[Attribute],
    limit: Int,
    offset: Int,
    sortOrder: Seq[SortOrder],
    projectList: Seq[NamedExpression],
    child: SparkPlan)
    extends CometExec
    with UnaryExecNode {

  override def producedAttributes: AttributeSet = outputSet ++ AttributeSet(projectList)

  private lazy val writeMetrics =
    SQLShuffleWriteMetricsReporter.createShuffleWriteMetrics(sparkContext)

  private lazy val readMetrics =
    SQLShuffleReadMetricsReporter.createShuffleReadMetrics(sparkContext)

  override lazy val metrics: Map[String, SQLMetric] = Map(
    "dataSize" -> SQLMetrics.createSizeMetric(sparkContext, "data size"),
    "numPartitions" -> SQLMetrics.createMetric(
      sparkContext,
      "number of partitions")) ++ readMetrics ++ writeMetrics ++ CometMetricNode.shuffleMetrics(
    sparkContext)

  private lazy val serializer: Serializer =
    new UnsafeRowSerializer(child.output.size, longMetric("dataSize"))

  // Exposed for testing.
  lazy val orderingSatisfies: Boolean =
    SortOrder.orderingSatisfies(child.outputOrdering, sortOrder)

  // Also exposed to tests so they can inspect the plan actually used for final execution.
  def finalNativePlan(inputPartitions: Int): Option[OperatorOuterClass.Operator] = {
    val selectedLocally = child match {
      case local: CometLocalTopKExec =>
        inputPartitions == 1 && local.limit == limit && local.sortOrder == sortOrder
      case _ => false
    }
    val selection = if (selectedLocally) {
      // The local TopK has already ordered and bounded the only input partition. Spark's
      // physical limit includes the offset; the native limit applies that offset once.
      CometExecUtils.getLimitNativePlan(child.output, limit, offset)
    } else {
      topKNativePlan(offset)
    }
    // Spark's projection runs on its own over the rows the sort keeps, so only its list can share
    // a subexpression (see QueryPlanSerde.canShortCircuitNulls)
    withSharedSubexpressions(projectList, certain = true) {
      selection.flatMap(CometExecUtils.getProjectionNativePlan(projectList, child.output, _))
    }
  }

  // Spark's ordering evaluates each sort key on its own, without subexpression elimination
  private def topKNativePlan(offset: Int): Option[OperatorOuterClass.Operator] =
    withSharedSubexpressions(Seq.empty, certain = false) {
      CometExecUtils.getTopKNativePlan(child.output, sortOrder, child, limit, offset)
    }

  protected override def doExecuteColumnar(): RDD[ColumnarBatch] = {
    val childRDD = child.executeColumnar()
    if (childRDD.getNumPartitions == 0 || limit == 0) {
      new ParallelCollectionRDD(sparkContext, Seq.empty[ColumnarBatch], 1, Map.empty)
    } else {
      val sqlConf = CapturedSQLConf.capture()
      val singlePartitionRDD = if (childRDD.getNumPartitions == 1) {
        childRDD
      } else {
        val localTopK = if (child.isInstanceOf[CometLocalTopKExec]) {
          // A fused child is already ordered and bounded. Check it before orderingSatisfies,
          // which is also true for that child, to avoid adding a redundant native limit.
          childRDD
        } else if (orderingSatisfies) {
          CometExecUtils.getNativeLimitRDD(childRDD, child.output, limit)
        } else {
          val numParts = childRDD.getNumPartitions
          // Serialize the plan once before mapping to avoid repeated serialization per partition
          val topK = topKNativePlan(offset = 0).get
          val serializedTopK = CometExec.serializeNativePlan(topK)
          val numOutputCols = child.output.length
          val inputSchema = CometUtils.fromAttributes(child.output)
          childRDD.mapPartitionsWithIndexInternal { case (idx, iter) =>
            CometExec.getCometIterator(
              CometArrowStream.inputObjects(iter, inputSchema, "CometTakeOrderedAndProject-topK"),
              numOutputCols,
              serializedTopK,
              numParts,
              idx,
              sqlConf,
              child.output.map(_.dataType))
          }
        }

        // Shuffle to Single Partition using Comet native shuffle
        val dep = CometShuffleExchangeExec.prepareShuffleDependency(
          localTopK,
          child.output,
          outputPartitioning,
          serializer,
          metrics)
        metrics("numPartitions").set(dep.partitioner.numPartitions.toLong)

        new CometShuffledBatchRDD(dep, readMetrics)
      }

      // Serialize the plan once before mapping to avoid repeated serialization per partition
      val serializedFinalPlan =
        CometExec.serializeNativePlan(finalNativePlan(childRDD.getNumPartitions).get)
      val finalOutputTypes = output.map(_.dataType)
      val finalInputSchema = CometUtils.fromAttributes(child.output)
      singlePartitionRDD.mapPartitionsInternal { iter =>
        val it = CometExec.getCometIterator(
          CometArrowStream
            .inputObjects(iter, finalInputSchema, "CometTakeOrderedAndProject-final"),
          finalOutputTypes.length,
          serializedFinalPlan,
          1,
          0,
          sqlConf,
          finalOutputTypes)
        setSubqueries(it.id, this)

        Option(TaskContext.get()).foreach { context =>
          context.addTaskCompletionListener[Unit] { _ =>
            cleanSubqueries(it.id, this)
          }
        }

        it
      }
    }
  }

  override def simpleString(maxFields: Int): String = {
    val orderByString = truncatedString(sortOrder, "[", ",", "]", maxFields)
    val outputString = truncatedString(output, "[", ",", "]", maxFields)

    s"CometTakeOrderedAndProjectExec(limit=$limit, offset=$offset, " +
      s"orderBy=$orderByString, output=$outputString)"
  }

  override protected def withNewChildInternal(newChild: SparkPlan): SparkPlan =
    this.copy(child = newChild)
}
