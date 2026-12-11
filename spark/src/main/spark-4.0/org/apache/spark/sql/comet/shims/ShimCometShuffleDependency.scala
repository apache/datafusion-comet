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
import org.apache.spark.sql.comet.execution.shuffle.RowChecksumSettings
import org.apache.spark.storage.BlockManagerId

/**
 * Order-independent shuffle checksums arrived in Spark 4.1 (SPARK-51756). Before that, map tasks
 * report none and `rowChecksums` is ignored.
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
      shuffleWriterProcessor) {

  /** Called by the JVM shuffle writers for every row they write. */
  def updateRowChecksum(partitionId: Int, key: Any, row: Any): Unit = {}

  /** The status a JVM shuffle map task reports to the driver. */
  def createMapStatus(
      loc: BlockManagerId,
      partitionLengths: Array[Long],
      mapTaskId: Long): MapStatus =
    MapStatus(loc, partitionLengths, mapTaskId)
}

object ShimCometShuffleDependency {

  /** The row checksum settings for a JVM shuffle with `numPartitions` reduce partitions. */
  def rowChecksumSettings(numPartitions: Int): RowChecksumSettings = RowChecksumSettings.Disabled
}
