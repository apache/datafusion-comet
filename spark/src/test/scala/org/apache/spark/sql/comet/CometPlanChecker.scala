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

import java.util.IdentityHashMap

import org.apache.spark.sql.comet.execution.shuffle.CometShuffleExchangeExec
import org.apache.spark.sql.execution.{ColumnarToRowExec, InputAdapter, SparkPlan, WholeStageCodegenExec}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, AdaptiveSparkPlanHelper, AQEShuffleReadExec, QueryStageExec}
import org.apache.spark.sql.execution.exchange.ReusedExchangeExec

/**
 * Trait providing utilities to check if a Spark plan is fully running on Comet native operators.
 * Used by both CometTestBase and CometBenchmarkBase.
 */
trait CometPlanChecker extends AdaptiveSparkPlanHelper {

  /**
   * Finds the first non-Comet operator in the plan, if any. Descends into materialized AQE query
   * stages, follows [[ReusedExchangeExec]] to its underlying exchange, and allows AQE wrapper
   * nodes.
   *
   * @param plan
   *   The SparkPlan to check
   * @param excludedClasses
   *   Classes to exclude from the check (these are allowed to be non-Comet)
   * @return
   *   Some(operator) if a non-Comet operator is found, None otherwise
   */
  protected def findFirstNonCometOperator(
      plan: SparkPlan,
      excludedClasses: Class[_]*): Option[SparkPlan] = {
    val visited = new IdentityHashMap[SparkPlan, java.lang.Boolean]()
    def find(node: SparkPlan): Option[SparkPlan] = {
      if (visited.put(node, java.lang.Boolean.TRUE) != null) {
        None
      } else {
        node match {
          // Stop at CometSparkToColumnarExec (and CometScanWrapper) so Spark scans bridged into
          // Comet columnar execution are not checked.
          case _: CometSparkToColumnarExec | _: CometScanWrapper =>
            None
          case r: ReusedExchangeExec =>
            find(r.child)
          case _ =>
            val isAllowed = node match {
              case _: CometNativeScanExec | _: CometScanExec | _: CometBatchScanExec |
                  _: CometIcebergNativeScanExec =>
                true
              case _: CometSinkPlaceHolder =>
                true
              case _: CometColumnarToRowExec =>
                true
              case _: CometExec | _: CometShuffleExchangeExec =>
                true
              case _: CometBroadcastExchangeExec =>
                true
              case _: WholeStageCodegenExec | _: ColumnarToRowExec | _: InputAdapter =>
                true
              case _: AdaptiveSparkPlanExec | _: QueryStageExec | _: AQEShuffleReadExec =>
                true
              case op =>
                excludedClasses.exists(c => c.isAssignableFrom(op.getClass))
            }
            if (!isAllowed) {
              Some(node)
            } else {
              var result: Option[SparkPlan] = None
              val children = allChildren(node).iterator
              while (children.hasNext && result.isEmpty) {
                result = find(children.next())
              }
              result
            }
        }
      }
    }
    find(plan)
  }
}
