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

import java.util.UUID
import java.util.concurrent.{CancellationException, Future, TimeoutException, TimeUnit}

import scala.concurrent.{ExecutionContext, Promise}
import scala.concurrent.duration.NANOSECONDS
import scala.util.control.NonFatal

import org.apache.spark.{broadcast, Partition, SparkContext, SparkException, TaskContext}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.plans.logical.Statistics
import org.apache.spark.sql.catalyst.plans.physical.{BroadcastMode, BroadcastPartitioning, Partitioning}
import org.apache.spark.sql.comet.execution.shuffle.CometShuffledBatchRDD
import org.apache.spark.sql.comet.util.Utils
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.execution.{ColumnarToRowExec, SparkPlan, SQLExecution}
import org.apache.spark.sql.execution.exchange.{BroadcastExchangeExec, BroadcastExchangeLike}
import org.apache.spark.sql.execution.joins.HashedRelationBroadcastMode
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.internal.{SQLConf, StaticSQLConf}
import org.apache.spark.sql.types.{BinaryType, BooleanType, IntegerType, LongType, StringType}
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.util.{SparkFatalException, ThreadUtils}
import org.apache.spark.util.io.ChunkedByteBuffer

import com.google.common.base.Objects

import org.apache.comet.{CometConf, ConfigEntry}
import org.apache.comet.serde.OperatorOuterClass
import org.apache.comet.serde.operator.CometSink
import org.apache.comet.shims.ShimCometBroadcastExchangeExec

/**
 * A [[CometBroadcastExchangeExec]] collects, transforms and finally broadcasts the result of a
 * transformed SparkPlan. This is a copy of the [[BroadcastExchangeExec]] class with the necessary
 * changes to support the Comet operator.
 *
 * [[CometBroadcastExchangeExec]] will be used in broadcast join operator.
 *
 * Note that this class cannot extend `CometExec` as usual similar to other Comet operators. As
 * the trait `BroadcastExchangeLike` in Spark extends abstract class `Exchange`, it limits the
 * flexibility to extend `CometExec` and `Exchange` at the same time.
 */
case class CometBroadcastExchangeExec(
    originalPlan: SparkPlan,
    override val output: Seq[Attribute],
    mode: BroadcastMode,
    override val child: SparkPlan)
    extends BroadcastExchangeLike
    with ShimCometBroadcastExchangeExec
    with CometPlan {

  override val runId: UUID = UUID.randomUUID

  override lazy val metrics: Map[String, SQLMetric] = Map(
    "dataSize" -> SQLMetrics.createSizeMetric(sparkContext, "data size"),
    "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"),
    "collectTime" -> SQLMetrics.createTimingMetric(sparkContext, "time to collect"),
    "buildTime" -> SQLMetrics.createTimingMetric(sparkContext, "time to build"),
    "broadcastTime" -> SQLMetrics.createTimingMetric(sparkContext, "time to broadcast"),
    "numParallelCoalesceGroups" -> SQLMetrics.createMetric(
      sparkContext,
      "number of parallel coalescing groups published"),
    "numCoalescedBatches" -> SQLMetrics.createMetric(
      sparkContext,
      "number of coalesced batches for broadcast"),
    "numCoalescedRows" -> SQLMetrics.createMetric(
      sparkContext,
      "number of coalesced rows for broadcast"))

  override def doCanonicalize(): SparkPlan = {
    CometBroadcastExchangeExec(null, null, mode, child.canonicalized)
  }

  override def runtimeStatistics: Statistics = {
    val dataSize = metrics("dataSize").value
    val rowCount = metrics("numOutputRows").value
    Statistics(dataSize, Some(rowCount))
  }

  override def outputPartitioning: Partitioning = BroadcastPartitioning(mode)

  @transient
  private lazy val promise = Promise[broadcast.Broadcast[Any]]()

  @transient
  override lazy val completionFuture: scala.concurrent.Future[broadcast.Broadcast[Any]] =
    promise.future

  @transient
  private val timeout: Long = conf.broadcastTimeout

  @transient
  private lazy val maxBroadcastRows = 512000000L

  private def getByteArrayRdd(plan: SparkPlan): RDD[(Long, ChunkedByteBuffer)] = {
    // Capture the read mode on the driver. A new RDD keeps it local to this broadcast consumer,
    // including when AQE or exchange reuse shares the original shuffle with another operator.
    val input = plan.executeColumnar()
    // Skip known unsupported schemas without paying for coalescer JNI calls. Native checks
    // still handle physical representations such as dictionary-encoded strings.
    def supported: Boolean = plan.output.nonEmpty && plan.output.forall { attribute =>
      attribute.dataType match {
        case IntegerType | LongType | BooleanType | StringType | BinaryType => true
        case _ => false
      }
    }
    val readInput = input match {
      case shuffle: CometShuffledBatchRDD
          if CometConf.COMET_BROADCAST_PRODUCER_COALESCE_ENABLED.get(conf) &&
            supported && shuffle.supportsNativeBatchCoalescing =>
        shuffle.withNativeBatchCoalescing(CometConf.COMET_BATCH_SIZE.get(conf))
      case _ => input
    }
    readInput.mapPartitionsInternal(iter => Utils.serializeBatches(iter))
  }

  def getNumPartitions(): Int = {
    child.executeColumnar().getNumPartitions
  }

  @transient
  override lazy val relationFuture: Future[broadcast.Broadcast[Any]] = {
    SQLExecution.withThreadLocalCaptured[broadcast.Broadcast[Any]](
      session,
      CometBroadcastExchangeExec.executionContext) {
      try {
        setJobGroupOrTag(sparkContext, this)
        val beforeCollect = System.nanoTime()

        val countsAndBytes = getByteArrayRdd(child).collect()

        val numRows = countsAndBytes.map(_._1).sum

        longMetric("numOutputRows") += numRows
        if (numRows >= maxBroadcastRows) {
          throw QueryExecutionErrors.cannotBroadcastTableOverMaxTableRowsError(
            maxBroadcastRows,
            numRows)
        }

        val beforeBuild = System.nanoTime()
        longMetric("collectTime") += NANOSECONDS.toMillis(beforeBuild - beforeCollect)

        // Coalesce the many small per-shuffle-block buffers, usually into a single buffer.
        // Without this, each consumer task deserializes one Arrow IPC stream per
        // shuffle block (one per writer task per partition), which is very expensive
        // when there are hundreds of writer tasks and partitions. See the scaladoc
        // on coalesceBroadcastBatches for details.
        val maxBytes = maxBroadcastTableBytes(conf)
        val parallel =
          if (CometConf.COMET_BROADCAST_PARALLEL_COALESCE_ENABLED.get(conf) &&
            mode.isInstanceOf[HashedRelationBroadcastMode]) {
            ParallelBroadcastCoalescer.coalesce(
              countsAndBytes,
              schema,
              maxBytes,
              () => relationFuture.isCancelled)
          } else {
            None
          }
        val (batches, coalescedBatches, coalescedRows) = parallel match {
          case Some(result) =>
            longMetric("numParallelCoalesceGroups") += result._1.length.toLong
            result
          case None =>
            Utils.coalesceBroadcastBatches(countsAndBytes.iterator.map(_._2))
        }
        longMetric("numCoalescedBatches") += coalescedBatches
        longMetric("numCoalescedRows") += coalescedRows

        val dataSize = batches.map(_.size).sum

        longMetric("dataSize") += dataSize
        if (dataSize >= maxBytes) {
          throw QueryExecutionErrors.cannotBroadcastTableOverMaxTableBytesError(
            maxBytes,
            dataSize)
        }

        val beforeBroadcast = System.nanoTime()
        longMetric("buildTime") += NANOSECONDS.toMillis(beforeBroadcast - beforeBuild)

        // SPARK-39983 - Broadcast the relation without caching the unserialized object.
        if (parallel.isDefined && relationFuture.isCancelled) {
          throw new CancellationException("Broadcast exchange cancelled")
        }
        val broadcasted = sparkContext
          .broadcastInternal(new CometBroadcastValue(batches), true)
          .asInstanceOf[broadcast.Broadcast[Any]]
        longMetric("broadcastTime") += NANOSECONDS.toMillis(System.nanoTime() - beforeBroadcast)
        val executionId = sparkContext.getLocalProperty(SQLExecution.EXECUTION_ID_KEY)
        SQLMetrics.postDriverMetricUpdates(sparkContext, executionId, metrics.values.toSeq)
        promise.trySuccess(broadcasted)
        broadcasted
      } catch {
        // SPARK-24294: To bypass scala bug: https://github.com/scala/bug/issues/9554, we throw
        // SparkFatalException, which is a subclass of Exception. ThreadUtils.awaitResult
        // will catch this exception and re-throw the wrapped fatal throwable.
        case oe: OutOfMemoryError =>
          val ex = new SparkFatalException(oe)
          promise.tryFailure(ex)
          throw ex
        case e if !NonFatal(e) =>
          val ex = new SparkFatalException(e)
          promise.tryFailure(ex)
          throw ex
        case e: Throwable =>
          promise.tryFailure(e)
          throw e
      }
    }
  }

  override protected def doPrepare(): Unit = {
    // Materialize the future.
    val _ = relationFuture
  }

  override protected def doExecute(): RDD[InternalRow] = {
    throw QueryExecutionErrors.executeCodePathUnsupportedError("CometBroadcastExchangeExec")
  }

  override def supportsColumnar: Boolean = true

  // This is basically for unit test only.
  override def executeCollect(): Array[InternalRow] =
    ColumnarToRowExec(this).executeCollect()

  // This is basically for unit test only, called by `executeCollect` indirectly.
  override protected def doExecuteColumnar(): RDD[ColumnarBatch] = {
    val broadcasted = executeBroadcast[CometBroadcastValue]()

    new CometBatchRDD(sparkContext, getNumPartitions(), broadcasted, shareDecoded)
  }

  // After https://issues.apache.org/jira/browse/SPARK-48195, Spark plan will cache created RDD.
  // Since we may change the number of partitions in CometBatchRDD,
  // we need a method that always creates a new CometBatchRDD.
  def executeColumnar(numPartitions: Int): RDD[ColumnarBatch] = {
    if (isCanonicalizedPlan) {
      throw SparkException.internalError("A canonicalized plan is not supposed to be executed.")
    }

    val broadcasted = executeBroadcast[CometBroadcastValue]()
    new CometBatchRDD(sparkContext, numPartitions, broadcasted, shareDecoded)
  }

  private def shareDecoded: Option[SharedDecode.Retention] =
    if (CometConf.COMET_EXEC_BROADCAST_SHARE_DECODED_ENABLED.get(conf)) {
      Some(
        SharedDecode.Retention(
          CometConf.COMET_EXEC_BROADCAST_SHARE_DECODED_MAX_IDLE_SIZE.get(conf)))
    } else {
      None
    }

  override protected[sql] def doExecuteBroadcast[T](): broadcast.Broadcast[T] = {
    try {
      relationFuture.get(timeout, TimeUnit.SECONDS).asInstanceOf[broadcast.Broadcast[T]]
    } catch {
      case ex: TimeoutException =>
        logError(s"Could not execute broadcast in $timeout secs.", ex)
        if (!relationFuture.isDone) {
          cancelJobGroup(sparkContext, this)
          relationFuture.cancel(true)
        }
        throw QueryExecutionErrors.executeBroadcastTimeoutError(timeout, Some(ex))
    }
  }

  override def equals(obj: Any): Boolean = {
    obj match {
      case other: CometBroadcastExchangeExec =>
        this.originalPlan == other.originalPlan &&
        this.child == other.child
      case _ =>
        false
    }
  }

  override def hashCode(): Int = Objects.hashCode(child)

  override def stringArgs: Iterator[Any] = Iterator(output, child)

  override protected def withNewChildInternal(newChild: SparkPlan): CometBroadcastExchangeExec =
    copy(child = newChild)
}

object CometBroadcastExchangeExec extends CometSink[BroadcastExchangeExec] {

  override def enabledConfig: Option[ConfigEntry[Boolean]] = Some(
    CometConf.COMET_EXEC_BROADCAST_EXCHANGE_ENABLED)

  override def createExec(
      nativeOp: OperatorOuterClass.Operator,
      b: BroadcastExchangeExec): CometNativeExec = {
    CometSinkPlaceHolder(nativeOp, b, CometBroadcastExchangeExec(b, b.output, b.mode, b.child))
  }

  private[comet] val executionContext = ExecutionContext.fromExecutorService(
    ThreadUtils.newDaemonCachedThreadPool(
      "comet-broadcast-exchange",
      SQLConf.get.getConf(StaticSQLConf.BROADCAST_EXCHANGE_MAX_THREAD_THRESHOLD)))
}

/**
 * [[CometBatchRDD]] is a [[RDD]] of [[ColumnarBatch]]s that are broadcasted to the executors. It
 * is only used by [[CometBroadcastExchangeExec]] to broadcast the result of a Comet operator.
 *
 * @param sc
 *   SparkContext
 * @param numPartitions
 *   number of partitions
 * @param value
 *   the broadcasted batches which are serialized into an array of [[ChunkedByteBuffer]]s
 * @param shareDecoded
 *   whether the tasks of an executor that read the broadcast share one decoded copy of it,
 *   through [[CometBroadcastValue]], and if so how the executor keeps the copy once the last of
 *   them completes. `None` makes every task decode the broadcast for itself.
 */
class CometBatchRDD(
    sc: SparkContext,
    val numPartitions: Int,
    value: broadcast.Broadcast[CometBroadcastValue],
    shareDecoded: Option[SharedDecode.Retention])
    extends RDD[ColumnarBatch](sc, Nil) {

  override def getPartitions: Array[Partition] = (0 until numPartitions).toArray.map { i =>
    new CometBatchPartition(i, value)
  }

  override def compute(split: Partition, context: TaskContext): Iterator[ColumnarBatch] = {
    val partition = split.asInstanceOf[CometBatchPartition]
    val source = this.getClass.getSimpleName
    shareDecoded match {
      case Some(retention) if context != null =>
        partition.value.value.batches(context, source, retention)
      case _ =>
        partition.value.value.chunks.iterator.flatMap(Utils.decodeBatches(_, source))
    }
  }
}

class CometBatchPartition(
    override val index: Int,
    val value: broadcast.Broadcast[CometBroadcastValue])
    extends Partition {}
