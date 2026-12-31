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

import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec

import org.apache.comet.CometSparkSessionExtensions.withFallbackReason
import org.apache.comet.ConfigEntry
import org.apache.comet.rules.CometNativeScanContrib
import org.apache.comet.serde.operator.CometLanceNativeScan

/**
 * `CometNativeScanContrib` implementation for Lance V2 scans.
 *
 * The class is loaded through `ServiceLoader` from the optional lance Maven profile. The
 * connector is provided by the Spark application.
 */
class LanceScanRuleExtension extends CometNativeScanContrib {

  override protected def enabledConfig: ConfigEntry[Boolean] = LanceScanConf.enabled

  override protected def scanTypeUrl(scan: BatchScanExec): Option[String] =
    if (scan.scan.getClass.getName == "org.lance.spark.read.LanceScan") {
      Some(CometLanceNativeScan.LanceScanTypeUrl)
    } else {
      None
    }

  override protected def transform(scanExec: BatchScanExec): SparkPlan = {
    if (scanExec.runtimeFilters.nonEmpty) {
      return withFallbackReason(
        scanExec,
        "Native Lance scan does not support Spark runtime filters")
    }

    if (scanExec.keyGroupedPartitioning.nonEmpty || scanExec.outputOrdering.nonEmpty) {
      return withFallbackReason(
        scanExec,
        "Native Lance scan cannot preserve grouped or ordered output")
    }

    CometLanceNativeScan.readPlan(scanExec) match {
      case Right(plan) =>
        val marker = LanceScanExec(scanExec, plan)
        scanExec.logicalLink.foreach(marker.setLogicalLink)
        marker
      case Left(reason) => withFallbackReason(scanExec, reason)
    }
  }
}
