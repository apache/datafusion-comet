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

import java.nio.file.{Files, Paths}
import java.util.Collections

import scala.jdk.CollectionConverters._

import org.lance.spark.LanceSparkReadOptions
import org.lance.spark.read.{LanceScan => ConnectorScan}
import org.lance.spark.utils.Optional
import org.scalatest.funsuite.AnyFunSuite

import org.apache.spark.sql.connector.read.Scan
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{LongType, StructType}

import org.apache.comet.{CometConf, CometExplainInfo}
import org.apache.comet.lance.{LanceConfigProvider, LanceScanConf, LanceScanRuleExtension}
import org.apache.comet.serde.OperatorOuterClass.{ContribScan, LanceScan, LanceScanCommon, LanceScanPartition, Operator}
import org.apache.comet.serde.operator.CometLanceNativeScan

class LanceScanSuite extends AnyFunSuite {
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

  test("exchange reuse ignores execution IDs but distinguishes Lance filters") {
    def scan(id: Int, filter: String): CometLanceNativeScanExec = {
      val common =
        LanceScanCommon.newBuilder().setScanId(id.toString).setFilterSql(filter).build()
      CometLanceNativeScanExec(
        Operator.newBuilder().setPlanId(id).build(),
        Nil,
        null,
        SerializedPlan(None),
        CometLanceNativeScan.LancePlan(common, Seq.empty))
    }
    val first = scan(1, "id > 0")
    assert(first.sameResult(scan(2, "id > 0")))
    assert(!first.sameResult(scan(3, "id > 1")))
  }

  test("decline a projection containing a Lance metadata column") {
    val scan = new Scan {
      override def readSchema(): StructType = new StructType().add("_fragid", LongType)
    }
    val exec = BatchScanExec(Nil, scan, Nil, table = null)
    assert(CometLanceNativeScan.readPlan(exec) == Left("unsupported Lance projection"))
  }

  test("keep the Lance batch scan when libcomet lacks the lance-reader capability") {
    // Maven points java.io.tmpdir at a module directory that JNI needs for library extraction.
    Files.createDirectories(Paths.get(System.getProperty("java.io.tmpdir")))
    val scan = new ConnectorScan(
      new StructType().add("id", LongType),
      LanceSparkReadOptions.builder().datasetUri("file:///unused.lance").build(),
      Optional.empty(),
      Optional.empty(),
      Optional.empty(),
      Optional.empty(),
      Optional.empty(),
      Array.empty,
      null,
      null,
      Collections.emptyList(),
      Collections.emptyMap(),
      null,
      Collections.emptyMap(),
      Collections.emptyMap(),
      null,
      Collections.emptyMap())
    val conf = new SQLConf
    conf.setConfString(LanceScanConf.enabled.key, "true")
    conf.setConfString(CometConf.COMET_EXEC_ENABLED.key, "true")
    SQLConf.withExistingConf(conf) {
      val exec = BatchScanExec(Nil, scan, Nil, table = null)
      val result = new LanceScanRuleExtension().tryTransformV2(exec)
      assert(result.exists(_ eq exec))
      val reasons = exec.getTagValue(CometExplainInfo.FALLBACK_REASONS).getOrElse(Set.empty)
      assert(reasons.contains("The loaded libcomet does not provide the native Lance reader"))
    }
  }

  test("the Lance guide lists the public settings with their descriptions and defaults") {
    val provider = new LanceConfigProvider
    val guide = Paths.get("docs/source/user-guide/latest", provider.docPage)
    val file = Iterator
      .iterate(Paths.get("").toAbsolutePath)(_.getParent)
      .takeWhile(_ != null)
      .map(_.resolve(guide))
      .find(Files.isRegularFile(_))
      .getOrElse(fail(s"Could not find $guide"))
    val rows = Files.readAllLines(file).asScala.filter(_.startsWith("| `"))
    val expected = provider.configs.filter(_.isPublic).map { entry =>
      s"| `${entry.key}` | ${entry.doc.trim} | ${entry.defaultValueString} |"
    }
    assert(rows.sorted == expected.sorted)
  }
}
