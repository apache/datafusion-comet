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

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, SortOrder}
import org.apache.spark.sql.catalyst.plans.physical.Partitioning
import org.apache.spark.sql.comet.{CometExecUtils, CometPlan}
import org.apache.spark.sql.execution.{ColumnarToRowTransition, SparkPlan, UnaryExecNode, WholeStageCodegenExec}
import org.apache.spark.sql.vectorized.ColumnarBatch

/**
 * Keeps the prepared Comet plan for collection and columnar consumers. Row iterators restore lazy
 * evaluation using the child after AQE and codegen. CometPlan tells CometExecRule to leave this
 * wrapper alone when AQE revisits it.
 */
private[apache] case class CometRowIteratorExec(child: SparkPlan)
    extends UnaryExecNode
    with CometPlan {
  override def output: Seq[Attribute] = child.output
  override def outputPartitioning: Partitioning = child.outputPartitioning
  override def outputOrdering: Seq[SortOrder] = child.outputOrdering

  // Expose the same batches Spark's cache builder would find by stripping the row transition.
  private def columnarInput: SparkPlan = child match {
    case transition: ColumnarToRowTransition => transition.child
    case WholeStageCodegenExec(transition: ColumnarToRowTransition) => transition.child
    case other => other
  }

  override def supportsRowBased: Boolean = true
  override def supportsColumnar: Boolean = columnarInput.supportsColumnar

  override protected def doExecuteColumnar(): RDD[ColumnarBatch] =
    columnarInput.executeColumnar()

  override def executeCollect(): Array[InternalRow] = child.executeCollect()

  override protected def doExecute(): RDD[InternalRow] =
    CometExecUtils.withActiveSession(session) {
      MakeDateEvaluation.preserve(child, forIterator = true).execute()
    }

  override protected def withNewChildInternal(newChild: SparkPlan): CometRowIteratorExec =
    copy(child = newChild)
}
