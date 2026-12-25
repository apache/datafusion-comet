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

package org.apache.comet

import java.nio.ByteBuffer

import org.apache.spark.{CometTaskMemoryManager, TaskContext}
import org.apache.spark.sql.comet.CometMetricNode

import org.apache.comet.parquet.{CometFileKeyUnwrapper, HadoopFileOutput}
import org.apache.comet.shuffle.ShufflePartitionPusher

class Native extends NativeBase {

  def createPlan(
      id: Long,
      iterators: Array[Object],
      plan: Array[Byte],
      configMapProto: Array[Byte],
      partitionCount: Int,
      metrics: CometMetricNode,
      metricsUpdateInterval: Long,
      taskMemoryManager: CometTaskMemoryManager,
      localDirs: Array[String],
      batchSize: Int,
      offHeapMode: Boolean,
      memoryPoolType: String,
      memoryLimit: Long,
      offHeapSize: Long,
      taskAttemptId: Long,
      taskCPUs: Long,
      keyUnwrapper: CometFileKeyUnwrapper,
      taskContext: TaskContext,
      classLoader: ClassLoader): Long =
    FfmDowncalls.invoke[Long](
      classOf[Native],
      "createPlan",
      id,
      iterators,
      plan,
      configMapProto,
      partitionCount,
      metrics,
      metricsUpdateInterval,
      taskMemoryManager,
      localDirs,
      batchSize,
      offHeapMode,
      memoryPoolType,
      memoryLimit,
      offHeapSize,
      taskAttemptId,
      taskCPUs,
      keyUnwrapper,
      taskContext,
      classLoader)

  def setShufflePartitionPusher(plan: Long, pusher: ShufflePartitionPusher): Unit =
    FfmDowncalls.invoke[Unit](classOf[Native], "setShufflePartitionPusher", plan, pusher)

  def setOutputStream(plan: Long, output: HadoopFileOutput): Unit =
    FfmDowncalls.invoke[Unit](classOf[Native], "setOutputStream", plan, output)

  def getShufflePartitionOffsets(plan: Long): Array[Long] =
    FfmDowncalls.invoke[Array[Long]](classOf[Native], "getShufflePartitionOffsets", plan)

  def releasePlan(plan: Long): Unit =
    FfmDowncalls.invoke[Unit](classOf[Native], "releasePlan", plan)

  def writeSortedFileNative(
      addresses: Array[Long],
      rowSizes: Array[Int],
      datatypes: Array[Array[Byte]],
      file: String,
      preferDictionaryRatio: Double,
      batchSize: Int,
      checksumEnabled: Boolean,
      checksumAlgo: Int,
      currentChecksum: Long,
      compressionCodec: String,
      compressionLevel: Int,
      offsetsAsLengths: Boolean,
      tracingEnabled: Boolean): Array[Long] =
    FfmDowncalls.invoke[Array[Long]](
      classOf[Native],
      "writeSortedFileNative",
      addresses,
      rowSizes,
      datatypes,
      file,
      preferDictionaryRatio,
      batchSize,
      checksumEnabled,
      checksumAlgo,
      currentChecksum,
      compressionCodec,
      compressionLevel,
      offsetsAsLengths,
      tracingEnabled)

  def writeSortedPartitionsNative(
      recordPointersAddr: Long,
      numRecords: Int,
      pageAddresses: Array[Long],
      uaoSize: Int,
      datatypes: Array[Array[Byte]],
      file: String,
      preferDictionaryRatio: Double,
      batchSize: Int,
      checksumAlgo: Int,
      partitionChecksums: Array[Long],
      partitionLengths: Array[Long],
      compressionCodec: String,
      compressionLevel: Int,
      offsetsAsLengths: Boolean,
      tracingEnabled: Boolean): Long =
    FfmDowncalls.invoke[Long](
      classOf[Native],
      "writeSortedPartitionsNative",
      recordPointersAddr,
      numRecords,
      pageAddresses,
      uaoSize,
      datatypes,
      file,
      preferDictionaryRatio,
      batchSize,
      checksumAlgo,
      partitionChecksums,
      partitionLengths,
      compressionCodec,
      compressionLevel,
      offsetsAsLengths,
      tracingEnabled)

  def sortRowPartitionsNative(
      addr: Long,
      size: Long,
      capacity: Long,
      tracingEnabled: Boolean): Unit =
    FfmDowncalls.invoke[Unit](
      classOf[Native],
      "sortRowPartitionsNative",
      addr,
      size,
      capacity,
      tracingEnabled)

  def decodeShuffleBlock(
      shuffleBlock: ByteBuffer,
      length: Int,
      arrayAddrs: Array[Long],
      schemaAddrs: Array[Long],
      tracingEnabled: Boolean): Long =
    FfmDowncalls.invoke[Long](
      classOf[Native],
      "decodeShuffleBlock",
      shuffleBlock,
      length,
      arrayAddrs,
      schemaAddrs,
      tracingEnabled)

  def createShuffleBatchCoalescer(maxRows: Int): Long =
    FfmDowncalls.invoke[Long](classOf[Native], "createShuffleBatchCoalescer", maxRows)

  def appendShuffleBatch(
      handle: Long,
      shuffleBlock: ByteBuffer,
      length: Int,
      numColumns: Int,
      tracingEnabled: Boolean): Int =
    FfmDowncalls.invoke[Int](
      classOf[Native],
      "appendShuffleBatch",
      handle,
      shuffleBlock,
      length,
      numColumns,
      tracingEnabled)

  def peekShuffleBatch(handle: Long, endOfInput: Boolean, tracingEnabled: Boolean): Int =
    FfmDowncalls
      .invoke[Int](classOf[Native], "peekShuffleBatch", handle, endOfInput, tracingEnabled)

  def takeShuffleBatch(
      handle: Long,
      arrayAddrs: Array[Long],
      schemaAddrs: Array[Long],
      tracingEnabled: Boolean): Long =
    FfmDowncalls.invoke[Long](
      classOf[Native],
      "takeShuffleBatch",
      handle,
      arrayAddrs,
      schemaAddrs,
      tracingEnabled)

  def closeShuffleBatchCoalescer(handle: Long): Unit =
    FfmDowncalls.invoke[Unit](classOf[Native], "closeShuffleBatchCoalescer", handle)

  def createRemoteShuffleDecoder(expectedSchema: Array[Byte]): Long =
    FfmDowncalls.invoke[Long](classOf[Native], "createRemoteShuffleDecoder", expectedSchema)

  def releaseRemoteShuffleDecoder(decoderHandle: Long): Unit =
    FfmDowncalls.invoke[Unit](classOf[Native], "releaseRemoteShuffleDecoder", decoderHandle)

  def decodeShuffleBlockWithValidation(
      shuffleBlock: ByteBuffer,
      length: Int,
      arrayAddrs: Array[Long],
      schemaAddrs: Array[Long],
      tracingEnabled: Boolean,
      decoderHandle: Long): Long =
    FfmDowncalls.invoke[Long](
      classOf[Native],
      "decodeShuffleBlockWithValidation",
      shuffleBlock,
      length,
      arrayAddrs,
      schemaAddrs,
      tracingEnabled,
      decoderHandle)

  def traceBegin(name: String): Unit =
    FfmDowncalls.invoke[Unit](classOf[Native], "traceBegin", name)

  def traceEnd(name: String): Unit =
    FfmDowncalls.invoke[Unit](classOf[Native], "traceEnd", name)

  def logMemoryUsage(name: String, memoryUsageBytes: Long): Unit =
    FfmDowncalls.invoke[Unit](classOf[Native], "logMemoryUsage", name, memoryUsageBytes)

  def getRustThreadId(): Long =
    FfmDowncalls.invoke[Long](classOf[Native], "getRustThreadId")

  def getMemoryUsage(): Array[Long] =
    FfmDowncalls.invoke[Array[Long]](classOf[Native], "getMemoryUsage")
}
