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

package org.apache.spark.sql.comet.execution.shuffle

import org.apache.spark._
import org.apache.spark.rdd.RDD
import org.apache.spark.shuffle.sort.SortShuffleManager
import org.apache.spark.sql.comet.CapturedSQLConf
import org.apache.spark.sql.comet.shims.ShimBlockingShuffleManager
import org.apache.spark.sql.execution._
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLShuffleReadMetricsReporter}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.vectorized.ColumnarBatch

import org.apache.comet.{CometConf, CometShuffleBlockIterator}

/**
 * Different from [[org.apache.spark.sql.execution.ShuffledRowRDD]], this RDD is specialized for
 * reading shuffled data through [[CometShuffleReader]]. The shuffled data is read in an iterator
 * of [[Product2[Int, ColumnarBatch]]] instead of [[Product2[Int, InternalRow]]].
 */
class CometShuffledBatchRDD(
    var dependency: ShuffleDependency[Int, _, _],
    val metrics: Map[String, SQLMetric],
    partitionSpecs: Array[ShufflePartitionSpec],
    private[comet] val nativeBatchCoalescing: Option[Int] = None)
    extends RDD[ColumnarBatch](dependency.rdd.context, Nil) {

  def this(dependency: ShuffleDependency[Int, _, _], metrics: Map[String, SQLMetric]) = {
    this(
      dependency,
      metrics,
      Array.tabulate(dependency.partitioner.numPartitions)(i => CoalescedPartitionSpec(i, i + 1)))
  }

  private val sqlConf = CapturedSQLConf.capture()

  dependency.rdd.context.setLocalProperty(
    SortShuffleManager.FETCH_SHUFFLE_BLOCKS_IN_BATCH_ENABLED_KEY,
    SQLConf.get.fetchShuffleBlocksInBatch.toString)

  /** Only the local native shuffle decoder supports producer batching. */
  private[comet] def supportsNativeBatchCoalescing: Boolean = dependency match {
    case native: CometShuffleDependency[_, _, _] if native.shuffleType == CometNativeShuffle =>
      native.shuffleHandle.isInstanceOf[CometNativeShuffleHandle[_, _]]
    case _ => false
  }

  private[comet] def withNativeBatchCoalescing(maxRows: Int): CometShuffledBatchRDD =
    new CometShuffledBatchRDD(dependency, metrics, partitionSpecs.clone(), Some(maxRows))

  // Start without waiting so constructing a join or union can start every independent input.
  // Spark resolves dependencies on the submitting thread before queueing a downstream job;
  // freeze the selected destination there, before Spark caches this RDD's dependency graph.
  // Cache fixed partition metadata first: parents such as UnionRDD read it while discovering
  // dependencies, and must not wait for the RDD lock held by a concurrent getDependencies call.
  partitions
  CometCelebornShuffleMaterialization.forDependency(dependency)

  override def getDependencies: Seq[Dependency[_]] = {
    dependency = CometCelebornShuffleMaterialization.selectForRead(dependency)
    List(dependency)
  }

  override val partitioner: Option[Partitioner] =
    if (partitionSpecs.forall(_.isInstanceOf[CoalescedPartitionSpec])) {
      val indices = partitionSpecs.map(_.asInstanceOf[CoalescedPartitionSpec].startReducerIndex)
      // TODO this check is based on assumptions of callers' behavior but is sufficient for now.
      if (indices.toSet.size == partitionSpecs.length) {
        Some(new CoalescedPartitioner(dependency.partitioner, indices))
      } else {
        None
      }
    } else {
      None
    }

  override def getPartitions: Array[Partition] = {
    Array.tabulate[Partition](partitionSpecs.length) { i =>
      ShuffledRowRDDPartition(i, partitionSpecs(i))
    }
  }

  override def getPreferredLocations(partition: Partition): Seq[String] = {
    val tracker = SparkEnv.get.mapOutputTracker.asInstanceOf[MapOutputTrackerMaster]
    partition.asInstanceOf[ShuffledRowRDDPartition].spec match {
      case CoalescedPartitionSpec(startReducerIndex, endReducerIndex, _) =>
        // TODO order by partition size.
        startReducerIndex.until(endReducerIndex).flatMap { reducerIndex =>
          tracker.getPreferredLocationsForShuffle(dependency, reducerIndex)
        }

      case PartialReducerPartitionSpec(_, startMapIndex, endMapIndex, _) =>
        tracker.getMapLocation(dependency, startMapIndex, endMapIndex)

      case PartialMapperPartitionSpec(mapIndex, _, _) =>
        tracker.getMapLocation(dependency, mapIndex, mapIndex + 1)

      case CoalescedMapperPartitionSpec(startMapIndex, endMapIndex, _) =>
        tracker.getMapLocation(dependency, startMapIndex, endMapIndex)
    }
  }

  private def createReader(
      split: Partition,
      context: TaskContext): (CometShuffleReader[_, _], SQLShuffleReadMetricsReporter) = {
    val tempMetrics = context.taskMetrics().createTempShuffleReadMetrics()
    // `SQLShuffleReadMetricsReporter` will update its own metrics for SQL exchange operator,
    // as well as the `tempMetrics` for basic shuffle metrics.
    val sqlMetricsReporter = new SQLShuffleReadMetricsReporter(tempMetrics, metrics)
    val shuffleManager = ShimBlockingShuffleManager.shuffleManagerFor(SparkEnv.get, dependency)
    val reader = split.asInstanceOf[ShuffledRowRDDPartition].spec match {
      case CoalescedPartitionSpec(startReducerIndex, endReducerIndex, _) =>
        shuffleManager
          .getReader(
            dependency.shuffleHandle,
            startReducerIndex,
            endReducerIndex,
            context,
            sqlMetricsReporter)
          .asInstanceOf[CometShuffleReader[_, _]]

      case PartialReducerPartitionSpec(reducerIndex, startMapIndex, endMapIndex, _) =>
        shuffleManager
          .getReader(
            dependency.shuffleHandle,
            startMapIndex,
            endMapIndex,
            reducerIndex,
            reducerIndex + 1,
            context,
            sqlMetricsReporter)
          .asInstanceOf[CometShuffleReader[_, _]]

      case PartialMapperPartitionSpec(mapIndex, startReducerIndex, endReducerIndex) =>
        shuffleManager
          .getReader(
            dependency.shuffleHandle,
            mapIndex,
            mapIndex + 1,
            startReducerIndex,
            endReducerIndex,
            context,
            sqlMetricsReporter)
          .asInstanceOf[CometShuffleReader[_, _]]

      case CoalescedMapperPartitionSpec(startMapIndex, endMapIndex, numReducers) =>
        shuffleManager
          .getReader(
            dependency.shuffleHandle,
            startMapIndex,
            endMapIndex,
            0,
            numReducers,
            context,
            sqlMetricsReporter)
          .asInstanceOf[CometShuffleReader[_, _]]
    }
    (reader, sqlMetricsReporter)
  }

  /**
   * Creates a CometShuffleBlockIterator that provides raw compressed shuffle blocks for direct
   * consumption by native code, bypassing Arrow FFI.
   */
  def computeAsShuffleBlockIterator(
      split: Partition,
      context: TaskContext): CometShuffleBlockIterator = sqlConf.withConf {
    val readerAndMetrics: (CometShuffleReader[_, _], SQLShuffleReadMetricsReporter) =
      createReader(split, context)
    // Register before CometExecIterator so Spark's LIFO completion order closes the native stream
    // before merging. Task completion also preserves partial metrics for failed attempts.
    context.addTaskCompletionListener[Unit] { _ =>
      context.taskMetrics().mergeShuffleReadMetrics()
    }
    new CometShuffleBlockIterator(
      readerAndMetrics._1.readAsRawStream(),
      readerAndMetrics._2.incRecordsRead,
      CometConf.COMET_SHUFFLE_READ_BUFFER_SIZE.get().toInt)
  }

  override def compute(split: Partition, context: TaskContext): Iterator[ColumnarBatch] =
    sqlConf.withConf {
      val reader: CometShuffleReader[_, _] = createReader(split, context)._1
      val batches = (reader, nativeBatchCoalescing) match {
        case (local: CometBlockStoreShuffleReader[_, _], Some(maxRows)) =>
          local.readWithCoalescing(maxRows)
        case _ => reader.read()
      }
      batches.asInstanceOf[Iterator[Product2[Int, ColumnarBatch]]].map(_._2)
    }

  override def clearDependencies(): Unit = {
    super.clearDependencies()
    dependency = null
  }
}

/**
 * The [[Partition]] used by [[CometShuffledRowRDD]].
 */
final case class ShuffledRowRDDPartition(index: Int, spec: ShufflePartitionSpec) extends Partition
