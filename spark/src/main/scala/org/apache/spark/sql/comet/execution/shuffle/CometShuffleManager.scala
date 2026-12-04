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

import scala.annotation.nowarn
import scala.jdk.CollectionConverters._

import org.apache.spark.ShuffleDependency
import org.apache.spark.SparkConf
import org.apache.spark.SparkEnv
import org.apache.spark.TaskContext
import org.apache.spark.internal.{config, Logging}
import org.apache.spark.shuffle._
import org.apache.spark.shuffle.api.ShuffleExecutorComponents
import org.apache.spark.shuffle.sort.{SortShuffleManager, SortShuffleWriter}
import org.apache.spark.sql.comet.{CapturedSQLConf, PlanDataInjector}
import org.apache.spark.sql.comet.shims.ShimBlockingShuffleManager
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.collection.OpenHashSet

import org.apache.comet.CometConf

/**
 * A [[ShuffleManager]] that uses Arrow format to shuffle data.
 *
 * It is a [[SortShuffleManager]] so that a shuffle Comet does not replace is registered, written,
 * read and removed by Spark's own code, and so that Spark's exchanges recognise the manager and
 * do not copy every row before such a shuffle. Comet's shuffles use the same block resolver.
 */
class CometShuffleManager(conf: SparkConf)
    extends SortShuffleManager(conf)
    with ShimBlockingShuffleManager {

  import CometShuffleManager._
  import SortShuffleManager._

  // Lazy initialization to avoid accessing SparkEnv.get during ShuffleManager construction,
  // which can cause hangs when SparkEnv is not fully initialized (e.g., during Hive metastore ops)
  // This is only initialized when getWriter/getReader is called (during task execution),
  // at which point SparkEnv should be fully available
  @volatile private var _shuffleExecutorComponents: ShuffleExecutorComponents = _

  private def shuffleExecutorComponents: ShuffleExecutorComponents = {
    if (_shuffleExecutorComponents == null) {
      synchronized {
        if (_shuffleExecutorComponents == null) {
          val executorComponents = ShuffleDataIOUtils.loadShuffleDataIO(conf).executor()
          val extraConfigs =
            conf.getAllWithPrefix(ShuffleDataIOUtils.SHUFFLE_SPARK_CONF_PREFIX).toMap
          // SparkEnv.get should be available when getWriter/getReader is called
          // (during task execution), but check for null to avoid hangs
          val env = SparkEnv.get
          if (env == null) {
            throw new IllegalStateException(
              "SparkEnv.get is null during shuffleExecutorComponents initialization. " +
                "This may indicate a timing issue with SparkEnv initialization.")
          }
          executorComponents.initializeExecutor(
            conf.getAppId,
            env.executorId,
            extraConfigs.asJava)
          _shuffleExecutorComponents = executorComponents
        }
      }
    }
    _shuffleExecutorComponents
  }

  /**
   * (override) Obtains a [[ShuffleHandle]] to pass to tasks.
   */
  override def registerShuffle[K, V, C](
      shuffleId: Int,
      dependency: ShuffleDependency[K, V, C]): ShuffleHandle = {
    dependency match {
      case cometShuffleDependency: CometShuffleDependency[_, _, _] =>
        // Comet shuffle dependency, which comes from `CometShuffleExchangeExec`.
        cometShuffleDependency.shuffleType match {
          case CometColumnarShuffle =>
            // Comet columnar shuffle, which uses Arrow format to shuffle data.
            if (shouldBypassMergeSort(conf, dependency) ||
              !SortShuffleManager.canUseSerializedShuffle(dependency)) {
              new CometBypassMergeSortShuffleHandle(
                shuffleId,
                dependency.asInstanceOf[ShuffleDependency[K, V, V]])
            } else {
              new CometSerializedShuffleHandle(
                shuffleId,
                dependency.asInstanceOf[ShuffleDependency[K, V, V]])
            }
          case CometNativeShuffle =>
            new CometNativeShuffleHandle(
              shuffleId,
              dependency.asInstanceOf[ShuffleDependency[K, V, V]])
          case _ =>
            // Unsupported shuffle type.
            throw new UnsupportedOperationException(
              s"Unsupported shuffle type: ${cometShuffleDependency.shuffleType}")
        }
      case _ =>
        // It is a Spark shuffle dependency, so we use Spark Sort Shuffle Manager.
        super.registerShuffle(shuffleId, dependency)
    }
  }

  @nowarn("msg=references private")
  override def getReader[K, C](
      handle: ShuffleHandle,
      startMapIndex: Int,
      endMapIndex: Int,
      startPartition: Int,
      endPartition: Int,
      context: TaskContext,
      metrics: ShuffleReadMetricsReporter): ShuffleReader[K, C] = {
    if (handle.isInstanceOf[CometBypassMergeSortShuffleHandle[_, _]] ||
      handle.isInstanceOf[CometSerializedShuffleHandle[_, _]] ||
      handle.isInstanceOf[CometNativeShuffleHandle[_, _]]) {
      val baseShuffleHandle = handle.asInstanceOf[BaseShuffleHandle[K, _, C]]
      val (blocksByAddress, canEnableBatchFetch) =
        if (baseShuffleHandle.dependency.shuffleMergeEnabled) {
          val res = SparkEnv.get.mapOutputTracker.getPushBasedShuffleMapSizesByExecutorId(
            handle.shuffleId,
            startMapIndex,
            endMapIndex,
            startPartition,
            endPartition)
          (res.iter, res.enableBatchFetch)
        } else {
          val address = SparkEnv.get.mapOutputTracker.getMapSizesByExecutorId(
            handle.shuffleId,
            startMapIndex,
            endMapIndex,
            startPartition,
            endPartition)
          (address, true)
        }
      new CometBlockStoreShuffleReader(
        baseShuffleHandle,
        blocksByAddress,
        context,
        metrics,
        shouldBatchFetch =
          canEnableBatchFetch && canUseBatchFetch(startPartition, endPartition, context))
    } else {
      // It is a Spark shuffle dependency, so we use Spark Sort Shuffle Reader.
      super.getReader(
        handle,
        startMapIndex,
        endMapIndex,
        startPartition,
        endPartition,
        context,
        metrics)
    }
  }

  /** Apply the driver capture to writer construction and each executor-side operation. */
  private def withWriterConf[K, V](sqlConf: CapturedSQLConf)(
      create: => ShuffleWriter[K, V]): ShuffleWriter[K, V] = {
    val writer = sqlConf.withConf(create)
    new ShuffleWriter[K, V] {
      override def write(records: Iterator[Product2[K, V]]): Unit =
        sqlConf.withConf(writer.write(records))

      override def stop(success: Boolean): Option[org.apache.spark.scheduler.MapStatus] =
        sqlConf.withConf(writer.stop(success))

      override def getPartitionLengths(): Array[Long] = writer.getPartitionLengths()
    }
  }

  /** Get a writer for a given partition. Called on executors by map tasks. */
  @nowarn("msg=references private")
  override def getWriter[K, V](
      handle: ShuffleHandle,
      mapId: Long,
      context: TaskContext,
      metrics: ShuffleWriteMetricsReporter): ShuffleWriter[K, V] = {
    // Use the ID in the output filename. With the legacy fetch protocol it is the partition ID.
    def recordMapOutput(): Unit = {
      val mapIds = shuffleBlockResolver.taskIdMapsForShuffle.computeIfAbsent(
        handle.shuffleId,
        _ => new OpenHashSet[Long](16))
      mapIds.synchronized { mapIds.add(mapId) }
    }
    val env = SparkEnv.get
    handle match {
      case cometShuffleHandle: CometNativeShuffleHandle[K @unchecked, V @unchecked] =>
        recordMapOutput()
        val dep = cometShuffleHandle.dependency.asInstanceOf[CometShuffleDependency[_, _, _]]
        new CometNativeShuffleWriter(
          dep.nativeShuffleSpec.get,
          dep.outputPartitioning.get,
          dep.outputAttributes,
          dep.shuffleWriteMetrics,
          dep.numParts,
          dep.shuffleId,
          mapId,
          context,
          metrics,
          dep.rangePartitionBounds)
      case bypassMergeSortHandle: CometBypassMergeSortShuffleHandle[K @unchecked, V @unchecked] =>
        recordMapOutput()
        val bypassDep =
          bypassMergeSortHandle.dependency.asInstanceOf[CometShuffleDependency[_, _, _]]
        val bypassEncodeMetric = bypassDep.shuffleWriteMetrics.get("encode_time").orNull
        withWriterConf(bypassDep.writerSQLConf) {
          new CometBypassMergeSortShuffleWriter(
            env.blockManager,
            context.taskMemoryManager(),
            context,
            bypassMergeSortHandle,
            mapId,
            env.conf,
            metrics,
            shuffleExecutorComponents,
            bypassEncodeMetric)
        }
      case unsafeShuffleHandle: CometSerializedShuffleHandle[K @unchecked, V @unchecked] =>
        recordMapOutput()
        val unsafeDep =
          unsafeShuffleHandle.dependency.asInstanceOf[CometShuffleDependency[_, _, _]]
        val unsafeEncodeMetric = unsafeDep.shuffleWriteMetrics.get("encode_time").orNull
        withWriterConf(unsafeDep.writerSQLConf) {
          new CometUnsafeShuffleWriter(
            env.blockManager,
            context.taskMemoryManager(),
            unsafeShuffleHandle,
            mapId,
            context,
            env.conf,
            metrics,
            shuffleExecutorComponents,
            unsafeEncodeMetric)
        }
      case _ =>
        // It is a Spark shuffle dependency, so we use Spark Sort Shuffle Writer.
        super.getWriter(handle, mapId, context, metrics)
    }
  }

  /** Remove a shuffle's metadata from the ShuffleManager. */
  override def unregisterShuffle(shuffleId: Int): Boolean = {
    try super.unregisterShuffle(shuffleId)
    finally PlanDataInjector.releasePreparedShuffle(shuffleId)
  }

  /** Shut down this ShuffleManager. */
  override def stop(): Unit = {
    try super.stop()
    finally PlanDataInjector.releaseAll()
  }
}

object CometShuffleManager extends Logging {

  def shouldBypassMergeSort(conf: SparkConf, dep: ShuffleDependency[_, _, _]): Boolean = {
    // We cannot bypass sorting if we need to do map-side aggregation.
    if (dep.mapSideCombine) {
      false
    } else {
      // Condition from Spark:
      // Bypass merge sort if we have fewer than `spark.shuffle.sort.bypassMergeThreshold`
      val partitionCond = SortShuffleWriter.shouldBypassMergeSort(conf, dep)

      // Bypass merge sort if we have partition * cores fewer than
      // `spark.comet.shuffle.jvm.maxWritersPerExecutor`
      val executorCores = conf.get(config.EXECUTOR_CORES)
      val maxThreads =
        CometConf.COMET_SHUFFLE_JVM_MAX_WRITERS_PER_EXECUTOR.get(SQLConf.get)
      val threadCond = dep.partitioner.numPartitions * executorCores <= maxThreads

      // Comet columnar shuffle buffers rows in memory. If too many cores are used with
      // relatively high number of partitions, it may cause OOM when initializing the
      // hash-based shuffle writers at beginning of the task. For example, 10 cores
      // with 100 partitions will allocates 1000 writers. Sort-based shuffle doesn't have
      // this issue because it only allocates one writer per task.
      partitionCond && threadCond
    }
  }
}

/**
 * Subclass of [[BaseShuffleHandle]], used to identify when we've chosen to use the bypass merge
 * sort shuffle path.
 */
private[spark] class CometBypassMergeSortShuffleHandle[K, V](
    shuffleId: Int,
    dependency: ShuffleDependency[K, V, V])
    extends BaseShuffleHandle(shuffleId, dependency) {}

/**
 * Subclass of [[BaseShuffleHandle]], used to identify when we've chosen to use the serialized
 * shuffle.
 */
private[spark] class CometSerializedShuffleHandle[K, V](
    shuffleId: Int,
    dependency: ShuffleDependency[K, V, V])
    extends BaseShuffleHandle(shuffleId, dependency) {}

/**
 * Subclass of [[BaseShuffleHandle]], used to identify when we've chosen to use the native shuffle
 * writer.
 */
private[spark] class CometNativeShuffleHandle[K, V](
    shuffleId: Int,
    dependency: ShuffleDependency[K, V, V])
    extends BaseShuffleHandle(shuffleId, dependency) {}
