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

import java.util.concurrent.CancellationException
import java.util.concurrent.atomic.AtomicBoolean

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import org.apache.arrow.memory.OutOfMemoryException
import org.apache.arrow.vector.DecimalVector
import org.apache.arrow.vector.types.pojo.Schema
import org.apache.arrow.vector.util.DataSizeRoundingUtil.roundUpTo8Multiple
import org.apache.spark.{SparkConf, SparkEnv}
import org.apache.spark.internal.config.{DRIVER_MEMORY, DRIVER_MEMORY_OVERHEAD, DRIVER_MEMORY_OVERHEAD_FACTOR}
import org.apache.spark.sql.comet.execution.arrow.CometArrowStream
import org.apache.spark.sql.comet.util.Utils
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.util.io.ChunkedByteBuffer

import org.apache.comet.{CometArrowAllocator, CometConf, CometSparkSessionExtensions}

/**
 * Each worker owns a contiguous range of inputs and produces one independent Arrow IPC stream.
 */
private[comet] object ParallelBroadcastCoalescer {
  private val MiB = 1024L * 1024
  private val Workers = 4
  private val busy = new AtomicBoolean(false)

  type Input = (Long, ChunkedByteBuffer)
  type Result = (Array[ChunkedByteBuffer], Long, Long)

  private def checkCancelled(cancelled: () => Boolean): Unit = {
    if (cancelled() || Thread.currentThread().isInterrupted) {
      throw new CancellationException("Broadcast exchange cancelled")
    }
  }

  /** Returns the broadcast and the number of parallel groups used, or zero for serial. */
  def coalesce(
      inputs: Array[Input],
      schema: StructType,
      wireLimit: Long,
      conf: SQLConf,
      cancelled: () => Boolean): (Result, Int) = {
    tryParallel(inputs, schema, wireLimit, conf, cancelled) match {
      case Some(result) => (result, result._1.length)
      case None =>
        val serial = Utils.coalesceGroup(
          inputs.iterator.map(_._2),
          None,
          checkCancelled = () => checkCancelled(cancelled))
        (serial, 0)
    }
  }

  // Arrow stores even low-precision decimals in 128 bits. Spark estimates only 8 bytes for them.
  private def valueWidth(dataType: DataType): Int = dataType match {
    case _: DecimalType => DecimalVector.TYPE_WIDTH.toInt
    case _ => dataType.defaultSize
  }

  private[comet] def fitsDecodedBudget(schema: StructType, rows: Array[Long]): Boolean = {
    // IPC pads each buffer to 8 bytes. The reader allocates the whole body at once,
    // so apply Arrow's rounding policy only after adding the validity and value buffers.
    def capacity(n: Long): Long = {
      val bitmap = roundUpTo8Multiple((n + 7) / 8)
      val body = schema.iterator.map { field =>
        val values = field.dataType match {
          case BooleanType => bitmap
          case dataType => roundUpTo8Multiple(n * valueWidth(dataType))
        }
        bitmap + values
      }.sum
      CometArrowAllocator.getRoundingPolicy.getRoundedSize(body)
    }
    rows.iterator.map(capacity).sum <= capacity(rows.sum) + MiB
  }

  private[comet] def driverOverheadMiB(conf: SparkConf): Long = {
    conf.get(DRIVER_MEMORY_OVERHEAD).getOrElse {
      val master = conf.get("spark.master", "")
      val kubernetes = master.startsWith("k8s://")
      val cluster = conf.get("spark.submit.deployMode", "client") == "cluster"
      // The Kubernetes driver entry point runs spark-submit in client mode inside the pod.
      val managedDriver = (master == "yarn" && cluster) ||
        (kubernetes && (cluster || conf.getBoolean("spark.kubernetes.submitInDriver", false)))
      if (managedDriver) {
        val minimum = if (CometSparkSessionExtensions.isSpark40Plus) {
          conf.getSizeAsMb("spark.driver.minMemoryOverhead", "384m")
        } else {
          384L
        }
        val factor = if (kubernetes && !conf.contains(DRIVER_MEMORY_OVERHEAD_FACTOR.key)) {
          conf.getDouble("spark.kubernetes.memoryOverheadFactor", 0.1)
        } else {
          conf.get(DRIVER_MEMORY_OVERHEAD_FACTOR)
        }
        math.max(minimum, (conf.get(DRIVER_MEMORY) * factor).toLong)
      } else {
        // Spark does not size a driver container in local or client mode.
        384L
      }
    }
  }

  private def tryParallel(
      inputs: Array[Input],
      schema: StructType,
      wireLimit: Long,
      conf: SQLConf,
      cancelled: () => Boolean): Option[Result] = {
    val minBatches = CometConf.COMET_BROADCAST_PARALLEL_COALESCE_MIN_INPUT_BATCHES.get(conf)
    if (inputs.length < minBatches || schema.isEmpty || schema.length > 64) return None
    val supported = schema.forall { field =>
      field.dataType match {
        case BooleanType | ByteType | ShortType | IntegerType | LongType | FloatType |
            DoubleType | _: DecimalType | DateType | TimestampType | TimestampNTZType =>
          true
        case _ => false
      }
    }
    if (!supported) return None

    val groups = Array.tabulate(Workers) { i =>
      inputs.slice(
        (inputs.length.toLong * i / Workers).toInt,
        (inputs.length.toLong * (i + 1) / Workers).toInt)
    }
    val rows = groups.map(_.iterator.map(_._1).sum)
    if (rows.exists(n => n <= 0 || n > Int.MaxValue)) return None

    val bitmaps = schema.length + schema.count(_.dataType == BooleanType)
    val width = schema.filterNot(_.dataType == BooleanType).map(f => valueWidth(f.dataType)).sum
    def bytes(n: Long): Long = width * n + bitmaps * ((n + 7) / 8)
    val total = bytes(rows.sum)
    val minSize = CometConf.COMET_BROADCAST_PARALLEL_COALESCE_MIN_DECODED_SIZE.get(conf)
    if (total < minSize || !fitsDecodedBudget(schema, rows)) return None

    // Preallocate the destination vectors. Allow for Arrow rounding, the largest input
    // being decoded alongside them and small vector buffers. The child allocator enforces
    // its own limit. Heap and overhead checks are estimates shared with other Spark work.
    val limits = groups.indices.map { i =>
      2 * bytes(rows(i)) + 2 * bytes(groups(i).iterator.map(_._1).max) + 8 * MiB
    }
    val runtime = Runtime.getRuntime
    val free = runtime.maxMemory() - (runtime.totalMemory() - runtime.freeMemory())
    val overhead = driverOverheadMiB(SparkEnv.get.conf) * MiB
    if (total > free / 3 || limits.sum > overhead / 2 - CometArrowAllocator.getAllocatedMemory ||
      !busy.compareAndSet(false, true)) {
      return None
    }

    try {
      coalesceGroups(groups, schema, limits.toArray, wireLimit, cancelled)
    } finally {
      busy.set(false)
    }
  }

  private[comet] def coalesceGroups(
      groups: Array[Array[Input]],
      schema: StructType,
      limits: Array[Long],
      wireLimit: Long,
      cancelled: () => Boolean): Option[Result] = {
    val types = schema.fields.iterator
      .map(f => Utils.toArrowType(f.dataType, CometArrowStream.NATIVE_TIMEZONE))
      .toList
    val schemas = new Array[Schema](groups.length)
    val results = new Array[Result](groups.length)
    val errors = new Array[Throwable](groups.length)
    val threads = groups.indices.map { i =>
      val thread = new Thread(
        new Runnable {
          override def run(): Unit = {
            try {
              val rows = groups(i).iterator.map(_._1).sum.toInt
              val target = Utils.CoalesceTarget(
                rows,
                limits(i),
                s => {
                  schemas(i) = s
                  s.getFields.asScala.iterator.map(_.getType).toList == types
                })
              results(i) = Utils.coalesceGroup(
                groups(i).iterator.map(_._2),
                Some(target),
                checkCancelled = () => checkCancelled(cancelled))
            } catch {
              case t: Throwable => errors(i) = t
            }
          }
        },
        s"comet-broadcast-coalesce-$i")
      thread.setDaemon(true)
      thread
    }

    // Spark can cancel the exchange while a worker still owns Arrow buffers. Join even
    // on interruption or partial startup before another exchange can acquire the slot.
    try {
      threads.foreach(_.start())
    } finally {
      var interrupted = false
      threads.foreach { t =>
        while (t.isAlive) {
          try t.join()
          catch {
            case _: InterruptedException =>
              interrupted = true
              threads.foreach(_.interrupt())
          }
        }
      }
      if (interrupted) Thread.currentThread().interrupt()
    }

    // A refused allocation can retry with the serial allocator. Never let that hide an
    // unrelated failure in another worker. The input buffers are still intact for retry.
    val failures = errors.filter(_ != null)
    failures.find(t => !NonFatal(t)).foreach(t => throw t)
    failures.find(t => !t.isInstanceOf[OutOfMemoryException]).foreach(t => throw t)
    checkCancelled(cancelled)
    if (failures.nonEmpty || results.exists(_._2 == 0) || schemas.distinct.length != 1) {
      return None
    }

    val buffers = results.flatMap(_._1)
    if (buffers.iterator.map(_.size).sum >= wireLimit) None
    else Some((buffers, results.iterator.map(_._2).sum, results.iterator.map(_._3).sum))
  }
}
