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

import org.apache.comet.serde.OperatorOuterClass
import org.apache.comet.serde.OperatorOuterClass.Operator
import org.apache.comet.serde.operator.CometLanceNativeScan

class LancePlanDataInjector extends PlanDataInjector {

  override type Prepared = OperatorOuterClass.LanceScanCommon

  override val opStructCase: Operator.OpStructCase = Operator.OpStructCase.CONTRIB_SCAN

  override def canInject(op: Operator): Boolean = {
    if (op.getContribScan.getTypeUrl != CometLanceNativeScan.LanceScanTypeUrl) {
      return false
    }
    val scan = lanceScan(op)
    scan.hasCommon && !scan.hasPartition
  }

  override def getKey(op: Operator): Option[String] =
    Some(PlanDataInjector.withPlanId(lanceScan(op).getCommon.getScanId, op.getPlanId))

  override def prepareCommon(commonBytes: Array[Byte]): Prepared =
    OperatorOuterClass.LanceScanCommon.parseFrom(commonBytes)

  override def inject(op: Operator, common: Prepared, partitionBytes: Array[Byte]): Operator = {
    val partitionOnly = OperatorOuterClass.LanceScan.parseFrom(partitionBytes)

    val scanBuilder = OperatorOuterClass.LanceScan.newBuilder()
    scanBuilder.setCommon(common)
    scanBuilder.setPartition(partitionOnly.getPartition)

    val contribBuilder = op.getContribScan.toBuilder
    contribBuilder.setValue(scanBuilder.build().toByteString)
    op.toBuilder.setContribScan(contribBuilder).build()
  }

  private def lanceScan(op: Operator): OperatorOuterClass.LanceScan =
    OperatorOuterClass.LanceScan.parseFrom(op.getContribScan.getValue)
}
