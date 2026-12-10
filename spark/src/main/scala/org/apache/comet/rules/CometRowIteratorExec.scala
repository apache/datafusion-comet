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
import org.apache.spark.sql.execution.{SparkPlan, UnaryExecNode}

/**
 * Keeps the prepared Comet plan for collection. When Spark exposes an RDD, restore the part that
 * must evaluate expressions one row at a time, using the child after AQE and codegen.
 */
private[apache] case class CometRowIteratorExec(child: SparkPlan)
    extends UnaryExecNode
    with CometPlan {
  override def output: Seq[Attribute] = child.output
  override def outputPartitioning: Partitioning = child.outputPartitioning
  override def outputOrdering: Seq[SortOrder] = child.outputOrdering

  override def executeCollect(): Array[InternalRow] = child.executeCollect()

  override protected def doExecute(): RDD[InternalRow] =
    CometExecUtils.withActiveSession(session) {
      MakeDateEvaluation.preserve(child, forIterator = true).execute()
    }

  override protected def withNewChildInternal(newChild: SparkPlan): CometRowIteratorExec =
    copy(child = newChild)
}
