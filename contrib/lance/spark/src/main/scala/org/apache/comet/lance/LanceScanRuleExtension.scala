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

package org.apache.comet.lance

import org.apache.spark.internal.Logging
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec

import org.apache.comet.{CometConf, NativeBase}
import org.apache.comet.CometSparkSessionExtensions.withFallbackReason
import org.apache.comet.rules.CometScanContrib
import org.apache.comet.serde.operator.CometLanceNativeScan

/**
 * `CometScanContrib` implementation for Lance V2 scans.
 *
 * The class is loaded through `ServiceLoader` from the optional lance Maven profile. The
 * connector is provided by the Spark application.
 */
class LanceScanRuleExtension extends CometScanContrib with Logging {

  private val LanceScanClassName = "org.lance.spark.read.LanceScan"

  override def tryTransformV2(scanExec: BatchScanExec): Option[SparkPlan] = {
    if (scanExec.scan.getClass.getName != LanceScanClassName) {
      return None
    }

    Some(tryCreateNativeScan(scanExec).getOrElse(scanExec))
  }

  private def tryCreateNativeScan(scanExec: BatchScanExec): Option[SparkPlan] = {
    if (!LanceScanConf.enabled.get(scanExec.conf)) {
      withFallbackReason(
        scanExec,
        s"Native Lance scan disabled because ${LanceScanConf.enabled.key} " +
          "is not enabled")
      return None
    }

    if (!CometConf.COMET_EXEC_ENABLED.get(scanExec.conf)) {
      withFallbackReason(
        scanExec,
        s"Native Lance scan disabled because ${CometConf.COMET_EXEC_ENABLED.key} is not enabled")
      return None
    }

    if (!NativeBase.isFeatureEnabled("lance-reader")) {
      withFallbackReason(scanExec, "The loaded libcomet does not provide the native Lance reader")
      return None
    }

    if (scanExec.runtimeFilters.nonEmpty) {
      withFallbackReason(scanExec, "Native Lance scan does not support Spark runtime filters")
      return None
    }

    if (scanExec.keyGroupedPartitioning.nonEmpty || scanExec.outputOrdering.nonEmpty) {
      withFallbackReason(scanExec, "Native Lance scan cannot preserve grouped or ordered output")
      return None
    }

    CometLanceNativeScan.readPlan(scanExec) match {
      case Right(plan) =>
        val marker = LanceScanExec(scanExec, plan)
        scanExec.logicalLink.foreach(marker.setLogicalLink)
        Some(marker)
      case Left(reason) =>
        withFallbackReason(scanExec, reason)
        None
    }
  }
}
