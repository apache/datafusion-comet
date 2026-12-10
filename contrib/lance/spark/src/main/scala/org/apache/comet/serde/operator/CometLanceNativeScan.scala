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

package org.apache.comet.serde.operator

import scala.jdk.CollectionConverters._

import org.lance.spark.LanceRuntime
import org.lance.spark.read.LanceInputPartition
import org.lance.spark.utils.BlobUtils

import org.apache.spark.sql.comet.{CometLanceNativeScanExec, CometNativeExec, SerializedPlan}
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.types.{BinaryType, BooleanType, ByteType, DoubleType, FloatType, IntegerType, LongType, ShortType, StringType, StructField}

import org.apache.comet.ConfigEntry
import org.apache.comet.lance.{LanceScanConf, LanceScanExec}
import org.apache.comet.serde.{CometOperatorSerde, Compatible, OperatorOuterClass, SupportLevel}
import org.apache.comet.serde.OperatorOuterClass.Operator

object CometLanceNativeScan extends CometOperatorSerde[LanceScanExec] {

  val LanceScanTypeUrl = "type.googleapis.com/comet.contrib.lance.LanceScan"

  case class LancePlan(common: OperatorOuterClass.LanceScanCommon, fragments: Seq[Seq[Int]])

  private val virtualColumns = Set(
    "_fragid",
    "_rowid",
    "_rowaddr",
    "_score",
    "_row_created_at_version",
    "_row_last_updated_at_version")

  private def supportedColumn(field: StructField): Boolean = {
    if (virtualColumns(field.name) || field.name.contains(".") ||
      field.name.endsWith("__blob_pos") || field.name.endsWith("__blob_size") ||
      BlobUtils.isBlobReadColumn(field)) {
      return false
    }
    field.dataType match {
      case BooleanType | ByteType | ShortType | IntegerType | LongType | FloatType | DoubleType |
          StringType | BinaryType =>
        true
      case _ => false
    }
  }

  def readPlan(scan: BatchScanExec): Either[String, LancePlan] = {
    val schema = scan.scan.readSchema()
    if (schema.isEmpty || !schema.fields.forall(supportedColumn)) {
      return Left("unsupported Lance projection")
    }

    val inputs = scan.inputPartitions
    if (inputs.isEmpty || !inputs.forall(_.isInstanceOf[LanceInputPartition])) {
      return Left("expected ordinary Lance input partitions")
    }
    val partitions = inputs.map(_.asInstanceOf[LanceInputPartition])
    // LanceScan creates every partition from the same pinned options and pushdowns.
    val first = partitions.head
    val opts = first.getReadOptions
    val ref = opts.getRef
    if (ref == null || !ref.isMain || ref.getVersionNumber.isEmpty) {
      return Left("Lance scan requires a pinned main-branch snapshot")
    }
    if (first.getPushedAggregation.isPresent || first.getTopNSortOrders.isPresent ||
      opts.getFullTextQuery != null || !opts.isUseScalarIndex) {
      return Left("unsupported Lance scan options")
    }
    if (first.getNamespaceImpl != null && opts.isExecutorCredentialRefresh &&
      LanceRuntime.useNamespaceOnWorkers(first.getNamespaceImpl)) {
      return Left("Lance scan requires executor credential refresh")
    }

    val common = OperatorOuterClass.LanceScanCommon
      .newBuilder()
      .setScanId(first.getScanId)
      .setDatasetUri(opts.getDatasetUri)
      .setResolvedVersion(ref.getVersionNumber.get)
      .setBatchSize(opts.getBatchSize)
      .putAllStorageOptions(
        LanceRuntime.mergeStorageOptions(opts.getStorageOptions, first.getInitialStorageOptions))
      .addAllProjectedSchema(schema2Proto(schema.fields.toIndexedSeq).asJava)
    first.getWhereCondition.ifPresent(sql => common.setFilterSql(sql))
    first.getLimit.ifPresent(n => common.setLimit(n.longValue()))
    first.getOffset.ifPresent(n => common.setOffset(n.longValue()))
    Right(
      LancePlan(
        common.build(),
        partitions.map(_.getLanceSplit.getFragments.asScala.iterator.map(_.intValue()).toVector)))
  }

  override def enabledConfig: Option[ConfigEntry[Boolean]] =
    Some(LanceScanConf.enabled)

  override def getSupportLevel(operator: LanceScanExec): SupportLevel = Compatible()

  override def convert(
      scanExec: LanceScanExec,
      builder: Operator.Builder,
      childOp: Operator*): Option[Operator] = {
    val descriptor = scanExec.lancePlan
    val lanceScan = OperatorOuterClass.LanceScan
      .newBuilder()
      .setCommon(descriptor.common)
      .build()
    val contribScan = OperatorOuterClass.ContribScan
      .newBuilder()
      .setTypeUrl(LanceScanTypeUrl)
      .setValue(lanceScan.toByteString)

    builder.clearChildren()
    Some(builder.setContribScan(contribScan).build())
  }

  override def createExec(nativeOp: Operator, op: LanceScanExec): CometNativeExec = {
    val descriptor = op.lancePlan
    val scan = op.originalPlan
    val exec =
      CometLanceNativeScanExec(nativeOp, scan.output, scan, SerializedPlan(None), descriptor)
    scan.logicalLink.foreach(exec.setLogicalLink)
    exec
  }

  def serializePartitions(plan: LancePlan): Array[Array[Byte]] =
    plan.fragments.iterator.zipWithIndex.map { case (ids, index) =>
      val partition = OperatorOuterClass.LanceScanPartition
        .newBuilder()
        .setPartitionIndex(index)
        .addAllFragmentIds(ids.map(Int.box).asJava)
      OperatorOuterClass.LanceScan.newBuilder().setPartition(partition).build().toByteArray
    }.toArray
}
