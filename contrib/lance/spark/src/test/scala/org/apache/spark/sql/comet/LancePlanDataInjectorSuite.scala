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

import org.scalatest.funsuite.AnyFunSuite

import org.apache.spark.sql.connector.read.Scan
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.types.{LongType, StructType}

import org.apache.comet.serde.OperatorOuterClass.{ContribScan, LanceScan, LanceScanCommon, LanceScanPartition, Operator}
import org.apache.comet.serde.operator.CometLanceNativeScan

class LancePlanDataInjectorSuite extends AnyFunSuite {
  test("inject the assigned fragments into the pinned scan") {
    val injector = new LancePlanDataInjector
    val common = LanceScanCommon.newBuilder().setScanId("scan").setResolvedVersion(7).build()
    val scan = LanceScan.newBuilder().setCommon(common).build()
    val envelope = ContribScan
      .newBuilder()
      .setTypeUrl(CometLanceNativeScan.LanceScanTypeUrl)
      .setValue(scan.toByteString)
    val op = Operator.newBuilder().setPlanId(3).setContribScan(envelope).build()
    val partition = LanceScanPartition.newBuilder().setPartitionIndex(1).addFragmentIds(9).build()
    val bytes = LanceScan.newBuilder().setPartition(partition).build().toByteArray

    assert(injector.canInject(op))
    assert(injector.getKey(op).contains(PlanDataInjector.withPlanId("scan", 3)))
    val injected = injector.inject(op, injector.prepareCommon(common.toByteArray), bytes)
    val result = LanceScan.parseFrom(injected.getContribScan.getValue)
    assert(result.getCommon == common)
    assert(result.getPartition == partition)
    assert(!injector.canInject(injected))
    assert(!injector.canInject(op.toBuilder.setContribScan(envelope.setTypeUrl("other")).build()))
  }

  test("decline a projection containing a Lance metadata column") {
    val scan = new Scan {
      override def readSchema(): StructType = new StructType().add("_fragid", LongType)
    }
    val exec = BatchScanExec(Nil, scan, Nil, table = null)
    assert(CometLanceNativeScan.readPlan(exec) == Left("unsupported Lance projection"))
  }
}
