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

import scala.reflect.ClassTag

import org.apache.spark.{Aggregator, Partitioner, SparkEnv}
import org.apache.spark.rdd.RDD
import org.apache.spark.serializer.Serializer
import org.apache.spark.shuffle.ShuffleWriteProcessor
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.plans.physical.Partitioning
import org.apache.spark.sql.comet.{CapturedSQLConf, CometMetricNode, NativeExecContext}
import org.apache.spark.sql.comet.shims.ShimCometShuffleDependency
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.types.StructType

import org.apache.comet.serde.OperatorOuterClass

/**
 * Bundle of context the native shuffle write path needs at task time. Co-populated for native
 * shuffles only; consolidated into a single field on [[CometShuffleDependency]] so it cannot be
 * partially set.
 */
case class NativeShuffleSpec(
    childNativeOp: OperatorOuterClass.Operator,
    childMetricNode: CometMetricNode,
    execContext: NativeExecContext,
    /** The session's Comet configs, captured on the driver; see [[CapturedSQLConf]]. */
    sqlConf: CapturedSQLConf,
    /**
     * Set when round-robin placement is positional rather than content-hashed. Both the decision
     * and the group size are resolved once on the driver: the decision because it depends on the
     * shape of the plan fused into `childNativeOp`, which the executor never sees, and the group
     * size so that a re-executed map task places rows exactly as the attempt it replaces. See
     * `CometShuffleExchangeExec.positionalRoundRobinSpec`.
     */
    positionalRoundRobin: Option[PositionalRoundRobin] = None)

/**
 * Parameters for positional round-robin placement, resolved on the driver.
 *
 * @param groupRows
 *   rows per contiguous group, always positive. A configured `0` is resolved here rather than on
 *   the executor, whose batch size need not match the one the stage was first run with.
 */
case class PositionalRoundRobin(groupRows: Int)

/**
 * The order-independent shuffle checksum settings of one shuffle (SPARK-51756, Spark 4.1+),
 * resolved on the driver as Spark's `ShuffleExchangeExec` resolves them. Map tasks then send a
 * checksum of their output rows to the driver, which compares it across attempts of the same
 * task.
 *
 * @param numChecksums
 *   one per reduce partition, or 0 to compute none
 * @param fullRetryOnMismatch
 *   lets the scheduler roll back the consumers of a map stage when a recomputed output changes,
 *   instead of rolling them back whenever the stage is statically indeterminate. Must not be set
 *   without checksums: nothing would detect the change.
 * @param queryLevelRollbackOnMismatch
 *   Spark 4.2+: on a mismatch, roll back every consumer stage of the query
 */
case class RowChecksumSettings(
    numChecksums: Int,
    fullRetryOnMismatch: Boolean,
    queryLevelRollbackOnMismatch: Boolean)

object RowChecksumSettings {

  /** For shuffles whose map tasks do not compute row checksums, such as native shuffle. */
  val Disabled: RowChecksumSettings = RowChecksumSettings(0, false, false)
}

/**
 * A [[org.apache.spark.ShuffleDependency]] that allows us to identify the shuffle dependency as a
 * Comet shuffle.
 *
 * On the native-shuffle path, also carries a [[NativeShuffleSpec]] so
 * [[CometNativeShuffleWriter]] can drive the unified `ShuffleWriter(child = childNativeOp)` plan
 * in a single [[org.apache.comet.CometExecIterator]] per partition. `nativeShuffleSpec` is
 * populated only when `shuffleType == CometNativeShuffle`.
 */
class CometShuffleDependency[K: ClassTag, V: ClassTag, C: ClassTag](
    @transient private val _rdd: RDD[_ <: Product2[K, V]],
    override val partitioner: Partitioner,
    override val serializer: Serializer = SparkEnv.get.serializer,
    override val keyOrdering: Option[Ordering[K]] = None,
    override val aggregator: Option[Aggregator[K, V, C]] = None,
    override val mapSideCombine: Boolean = false,
    override val shuffleWriterProcessor: ShuffleWriteProcessor = new ShuffleWriteProcessor,
    val shuffleType: ShuffleType = CometNativeShuffle,
    val schema: Option[StructType] = None,
    val decodeTime: SQLMetric,
    val outputPartitioning: Option[Partitioning] = None,
    val outputAttributes: Seq[Attribute] = Seq.empty,
    val shuffleWriteMetrics: Map[String, SQLMetric] = Map.empty,
    val numParts: Int = 0,
    val rangePartitionBounds: Option[Seq[InternalRow]] = None,
    val nativeShuffleSpec: Option[NativeShuffleSpec] = None,
    val useLocalShuffle: Boolean = false,
    private[shuffle] val outputMetrics: Option[CometShuffleOutputMetrics] = None,
    rowChecksums: RowChecksumSettings = RowChecksumSettings.Disabled)
    extends ShimCometShuffleDependency[K, V, C](
      _rdd,
      partitioner,
      serializer,
      keyOrdering,
      aggregator,
      mapSideCombine,
      shuffleWriterProcessor,
      rowChecksums) {

  /** The Comet settings used by JVM shuffle writers on executor task threads. */
  private[shuffle] val writerSQLConf: CapturedSQLConf =
    nativeShuffleSpec.map(_.sqlConf).getOrElse(CapturedSQLConf.capture())

  @transient @volatile private var materializationInstance
      : CometCelebornShuffleMaterialization[K, V, C] = _

  // One driver-owned materialization selects storage before any reader depends on this shuffle.
  // Local Comet shuffle and ordinary Spark shuffle retain their existing lazy scheduling.
  @transient private[shuffle] lazy val materialization
      : Option[CometCelebornShuffleMaterialization[K, V, C]] = {
    if (shuffleType == CometNativeShuffle && !useLocalShuffle && rdd.getNumPartitions > 0) {
      rdd.context.env.shuffleManager match {
        case manager: CometCelebornShuffleManager =>
          val instance = new CometCelebornShuffleMaterialization(this, manager)
          materializationInstance = instance
          Some(instance)
        case _ => None
      }
    } else {
      None
    }
  }

  private[shuffle] def currentShuffleDependency: CometShuffleDependency[K, V, C] =
    Option(materializationInstance).flatMap(_.completedDependency).getOrElse(this)

  private[shuffle] def createLocalShuffleDependency(): CometShuffleDependency[K, V, C] = {
    // Spark aborts dependent jobs by input RDD identity, not just shuffle or stage identity.
    // Use a sibling scheduling RDD so a failure in the abandoned remote stage cannot abort
    // the replacement. The upstream inputs remain shared.
    val localRDD = rdd
      .asInstanceOf[CometNativeShuffleInputRDD]
      .copyForLocalShuffle()
      .asInstanceOf[RDD[_ <: Product2[K, V]]]
    val localOutputMetrics = outputMetrics.map(_.newDestination(rdd.context))
    val localWriteMetrics = shuffleWriteMetrics ++ localOutputMetrics.toSeq.flatMap(_.metrics)
    new CometShuffleDependency[K, V, C](
      localRDD,
      partitioner,
      serializer,
      keyOrdering,
      aggregator,
      mapSideCombine,
      if (localOutputMetrics.nonEmpty) {
        ShuffleExchangeExec.createShuffleWriteProcessor(localWriteMetrics)
      } else {
        shuffleWriterProcessor
      },
      shuffleType,
      schema,
      decodeTime,
      outputPartitioning,
      outputAttributes,
      localWriteMetrics,
      numParts,
      rangePartitionBounds,
      nativeShuffleSpec,
      useLocalShuffle = true,
      outputMetrics = localOutputMetrics)
  }
}

/** Indicates shuffle type */
sealed trait ShuffleType

/** Indicates that the shuffle is performed by Comet native library */
case object CometNativeShuffle extends ShuffleType

/** Indicates that the shuffle is performed by Comet JVM class */
case object CometColumnarShuffle extends ShuffleType
