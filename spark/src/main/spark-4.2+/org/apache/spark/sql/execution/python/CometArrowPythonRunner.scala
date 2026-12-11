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

package org.apache.spark.sql.execution.python

import java.io.DataOutputStream

import org.apache.spark.SparkException
import org.apache.spark.api.python.{BasePythonRunner, ChainedPythonFunctions}
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.types.{DataType, StructType}
import org.apache.spark.sql.vectorized.ColumnarBatch

/**
 * Comet's Arrow Python runner for Spark 4.2 and later. The Arrow IPC exchange lives in
 * [[CometArrowPythonRunnerBase]]; this subclass only supplies the Spark 4.2+ constructor shape
 * and UDF command serialization (`PythonUDFRunner.writeUDFs` drops the `profiler` argument).
 */
class CometArrowPythonRunner(
    funcs: Seq[(ChainedPythonFunctions, Long)],
    evalType: Int,
    argOffsets: Array[Array[Int]],
    override val schema: StructType,
    override val outputSchema: DataType,
    pythonRunnerConf: Map[String, String],
    override val pythonMetrics: Map[String, SQLMetric],
    jobArtifactUUID: Option[String],
    sessionUUID: Option[String],
    override val arrowMaxRecordsPerBatch: Int,
    override val arrowMaxBytesPerBatch: Long)
    extends BasePythonRunner[Iterator[ColumnarBatch], ColumnarBatch](
      funcs.map(_._1),
      evalType,
      argOffsets,
      jobArtifactUUID,
      pythonMetrics)
    with CometArrowPythonRunnerBase {

  override protected def workerConf: Map[String, String] = pythonRunnerConf

  // Spark 4.2 and later write runnerConf and evalConf before writeCommand. Pass Comet's settings
  // through the native slot and do not emit the legacy map inside the command, which the worker
  // would interpret as the number of UDFs.
  override protected def runnerConf: Map[String, String] = super.runnerConf ++ workerConf

  override protected def writeWorkerConf(dataOut: DataOutputStream): Unit = ()

  override protected def writeUDF(dataOut: DataOutputStream): Unit =
    PythonUDFRunner.writeUDFs(dataOut, funcs, argOffsets)

  override protected def outputSchemaMismatchError(
      operation: String,
      expected: String,
      actual: String): Throwable =
    new SparkException(
      errorClass = "ARROW_TYPE_MISMATCH",
      messageParameters =
        Map("operation" -> operation, "outputTypes" -> expected, "actualDataTypes" -> actual),
      cause = null)
}
