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

import java.util.Objects

import scala.jdk.CollectionConverters._

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.expressions.{Attribute, SortOrder}
import org.apache.spark.sql.catalyst.plans.QueryPlan
import org.apache.spark.sql.catalyst.plans.physical.{Partitioning, UnknownPartitioning}
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.vectorized.ColumnarBatch

import org.apache.comet.serde.OperatorOuterClass.Operator
import org.apache.comet.serde.operator.CometLanceNativeScan
import org.apache.comet.serde.operator.CometLanceNativeScan.LancePlan

case class CometLanceNativeScanExec(
    override val nativeOp: Operator,
    override val output: Seq[Attribute],
    @transient originalPlan: BatchScanExec,
    override val serializedPlanOpt: SerializedPlan,
    lanceDescriptor: LancePlan)
    extends CometLeafExec
    with CometScanWithPlanData {

  override val supportsColumnar: Boolean = true

  override val nodeName: String = "CometLanceNativeScan"

  override def sourceKey: String =
    PlanDataInjector.withPlanId(lanceDescriptor.common.getScanId, nativeOp.getPlanId)

  override def commonData: Array[Byte] = lanceDescriptor.common.toByteArray

  @transient override lazy val perPartitionData: Array[Array[Byte]] =
    CometLanceNativeScan.serializePartitions(lanceDescriptor)

  override lazy val outputPartitioning: Partitioning =
    UnknownPartitioning(lanceDescriptor.fragments.length)

  override lazy val outputOrdering: Seq[SortOrder] = Nil

  override def doExecuteColumnar(): RDD[ColumnarBatch] = {
    val nativeMetrics = CometMetricNode.fromCometPlan(this)
    val serializedPlan = CometExec.serializeNativePlan(nativeOp)
    new CometExecRDD(
      sparkContext,
      inputRDDs = Seq.empty,
      commonByKey = Map(sourceKey -> commonData),
      perPartitionByKey = Map(sourceKey -> PartitionPlanData.wrap(perPartitionData)),
      serializedPlan = serializedPlan,
      planFingerprint = PlanDataInjector.planFingerprint(serializedPlan),
      defaultNumPartitions = perPartitionData.length,
      numOutputCols = output.length,
      nativeMetrics = nativeMetrics,
      subqueries = Seq.empty,
      outputTypes = output.map(_.dataType),
      reportScanInputMetrics = true)
  }

  override def convertBlock(): CometLanceNativeScanExec = {
    val newSerializedPlan = if (serializedPlanOpt.isEmpty) {
      SerializedPlan(Some(CometExec.serializeNativePlan(nativeOp)))
    } else {
      serializedPlanOpt
    }

    CometLanceNativeScanExec(nativeOp, output, originalPlan, newSerializedPlan, lanceDescriptor)
  }

  override protected def doCanonicalize(): CometLanceNativeScanExec = {
    CometLanceNativeScanExec(
      nativeOp,
      output.map(QueryPlan.normalizeExpressions(_, output)),
      null,
      SerializedPlan(None),
      lanceDescriptor)
  }

  override def stringArgs: Iterator[Any] =
    Iterator(output, sourceKey)

  override def equals(obj: Any): Boolean = obj match {
    case other: CometLanceNativeScanExec =>
      this.sourceKey == other.sourceKey &&
      this.output == other.output &&
      this.serializedPlanOpt == other.serializedPlanOpt
    case _ => false
  }

  override def hashCode(): Int =
    Objects.hash(sourceKey, output.asJava, serializedPlanOpt)
}
