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

package org.apache.spark.sql.comet.shims

import scala.reflect.ClassTag

import org.apache.spark.{Aggregator, Partitioner, ShuffleDependency}
import org.apache.spark.rdd.RDD
import org.apache.spark.scheduler.MapStatus
import org.apache.spark.serializer.Serializer
import org.apache.spark.shuffle.ShuffleWriteProcessor
import org.apache.spark.shuffle.checksum.RowBasedChecksum
import org.apache.spark.sql.catalyst.expressions.UnsafeRowChecksum
import org.apache.spark.sql.comet.execution.shuffle.RowChecksumSettings
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.storage.BlockManagerId

/**
 * Passes the order-independent shuffle checksums (SPARK-51756) to Spark's ShuffleDependency, as
 * Spark's `ShuffleExchangeExec` does, and lets the JVM shuffle writers fill them in as Spark's
 * `BypassMergeSortShuffleWriter` and `UnsafeShuffleWriter` do.
 */
abstract class ShimCometShuffleDependency[K: ClassTag, V: ClassTag, C: ClassTag](
    rdd: RDD[_ <: Product2[K, V]],
    partitioner: Partitioner,
    serializer: Serializer,
    keyOrdering: Option[Ordering[K]],
    aggregator: Option[Aggregator[K, V, C]],
    mapSideCombine: Boolean,
    shuffleWriterProcessor: ShuffleWriteProcessor,
    rowChecksums: RowChecksumSettings)
    extends ShuffleDependency[K, V, C](
      rdd,
      partitioner,
      serializer,
      keyOrdering,
      aggregator,
      mapSideCombine,
      shuffleWriterProcessor,
      UnsafeRowChecksum.createUnsafeRowChecksums(rowChecksums.numChecksums),
      rowChecksums.fullRetryOnMismatch,
      rowChecksums.queryLevelRollbackOnMismatch) {

  /** Called by the JVM shuffle writers for every row they write. */
  def updateRowChecksum(partitionId: Int, key: Any, row: Any): Unit = {
    if (rowBasedChecksums.nonEmpty) {
      rowBasedChecksums(partitionId).update(key, row)
    }
  }

  /** The status a JVM shuffle map task reports to the driver, with its row checksum. */
  def createMapStatus(
      loc: BlockManagerId,
      partitionLengths: Array[Long],
      mapTaskId: Long): MapStatus =
    MapStatus(
      loc,
      partitionLengths,
      mapTaskId,
      RowBasedChecksum.getAggregatedChecksumValue(rowBasedChecksums))
}

object ShimCometShuffleDependency {

  /**
   * The row checksum settings for a JVM shuffle with `numPartitions` reduce partitions, taken
   * from the session conf as Spark's `ShuffleExchangeExec.prepareShuffleDependency` takes them.
   */
  def rowChecksumSettings(numPartitions: Int): RowChecksumSettings = {
    val conf = SQLConf.get
    val enabled =
      conf.shuffleOrderIndependentChecksumEnabled || conf.shuffleChecksumMismatchFullRetryEnabled
    RowChecksumSettings(
      numChecksums = if (enabled) numPartitions else 0,
      fullRetryOnMismatch = conf.shuffleChecksumMismatchFullRetryEnabled,
      queryLevelRollbackOnMismatch = conf.shuffleChecksumMismatchQueryLevelRollbackEnabled)
  }
}
