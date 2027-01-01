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

import java.util.concurrent.atomic.AtomicReference

import org.apache.spark.{Partition, SparkContext, TaskContext}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, NamedExpression}
import org.apache.spark.sql.catalyst.expressions.AttributeSet
import org.apache.spark.sql.catalyst.expressions.UnsafeProjection
import org.apache.spark.sql.comet.execution.arrow.{CometArrowStream, CometNativeArrowSource}
import org.apache.spark.sql.comet.util.{Utils => CometUtils}
import org.apache.spark.sql.connector.write.{BatchWrite, WriterCommitMessage}
import org.apache.spark.sql.execution.{SparkPlan, UnaryExecNode}
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.util.TaskFailureListener

import com.google.protobuf.CodedOutputStream

import org.apache.comet.{CometExecIterator, CometShuffleBlockIterator}
import org.apache.comet.iceberg.IcebergReflection
import org.apache.comet.objectstore.NativeConfig
import org.apache.comet.serde.OperatorOuterClass.Operator

/**
 * Native variant of [[IcebergWriteExec]]. Drives the iceberg-rust writer stack via Comet's native
 * execution pipeline; the JVM side decodes the per-task Avro-encoded `DataFile` blob the native
 * operator emits and packages it as a [[WriterCommitMessage]] so the outer [[IcebergCommitExec]]
 * consumes it unchanged.
 *
 * Selected by [[org.apache.comet.serde.operator.CometIcebergNativeWrite]] when the table's
 * properties allow it (parquet, V2, no encryption, ...) and the child plan is fully Comet-native;
 * otherwise the JVM path's [[IcebergWriteExec]] runs instead.
 *
 * @param nativeOp
 *   Template operator carrying the `IcebergWrite` proto. Per-task `partition_id` /
 *   `task_attempt_id` get stamped on a copy at execution time.
 * @param originalPlan
 *   The JVM Iceberg write operator restored when Comet reverts a transition-heavy stage.
 * @param child
 *   Comet native child. The native plan imports its Arrow batches over FFI, or, when the child is
 *   a Comet shuffle that the plan reads with a `ShuffleScan`, decodes its shuffle blocks. When
 *   the child is a native Iceberg scan, or projections over one that only select its columns, the
 *   plan runs the child's native plan itself (see `scanReadByWrite`).
 * @param output
 *   Commit-message output attributes copied from the JVM Iceberg write plan.
 * @param batchWrite
 *   Shared with the outer [[IcebergCommitExec]] -- the same instance the strategy materialised
 *   via `write.toBatch`. Used here only to provide the `dataLocation` / partition spec needed by
 *   the native side; never invoked for commit.
 * @param partitionSpecId
 *   Output partition spec id (from `SparkWrite.outputSpecId`). Decoded `DataFile`s are stamped
 *   with this spec id; required because iceberg-rust's `DataFile` is spec-agnostic at the wire.
 */
case class CometIcebergWriteExec(
    nativeOp: Operator,
    @transient override val originalPlan: IcebergWriteExec,
    child: SparkPlan,
    override val output: Seq[Attribute],
    @transient batchWrite: BatchWrite,
    @transient table: AnyRef,
    partitionSpecId: Int)
    extends CometNativeExec
    with UnaryExecNode {

  // Native exec emits a single Binary column; the surrounding command framework expects rows, so
  // the outer commit exec calls executeCollect on us. supportsColumnar = false keeps Spark from
  // inserting a ColumnarToRow that would clash with our (Nil-output-like) row contract.
  //
  // We do consume Arrow batches from `child` over FFI, so Spark's
  // `ApplyColumnarRulesAndInsertTransitions` inserts a columnar-to-row transition *below* us
  // (our child is columnar-only, we are row-based). `EliminateRedundantTransitions` strips that
  // transition back off so `doExecuteColumnar` sees the Comet-native child directly.
  //
  // Tagging this node as a `ColumnarToRowTransition` would also stop Spark inserting it, but at
  // the cost of correctness: `ensureOutputsRowBased` returns such a node untouched, so nothing
  // below the write is visited and the transitions the rest of that subtree needs are never
  // inserted. See https://github.com/apache/datafusion-comet/issues/5689.
  override def supportsColumnar: Boolean = false

  override def executeCollect(): Array[InternalRow] = {
    val rdd = doExecute()
    // SparkPlan.executeCollect defaults to byteArrayRdd which goes through UnsafeRow encoding;
    // doExecute already projects each row through UnsafeProjection (see the per-task closure
    // below) so a plain `collect()` is safe.
    rdd.collect()
  }

  override def serializedPlanOpt: SerializedPlan = {
    val size = nativeOp.getSerializedSize
    val bytes = new Array[Byte](size)
    val codedOutput = CodedOutputStream.newInstance(bytes)
    nativeOp.writeTo(codedOutput)
    codedOutput.checkNoSpaceLeft()
    SerializedPlan(Some(bytes))
  }

  override def withNewChildInternal(newChild: SparkPlan): SparkPlan = copy(child = newChild)

  override def nodeName: String = "CometIcebergWrite"

  // As in IcebergWriteExec: `output` is the commit-message attribute this node creates, so it is
  // produced here rather than missing from the child.
  override def producedAttributes: AttributeSet = outputSet

  // Never let TreeNode.argString fall through to the protobuf's toString: the TextFormat dump
  // carries catalog_properties -- including fs.s3a.* credentials translated from the Hadoop
  // configuration -- and Spark's argString redaction only applies to Scala Maps, so the secrets
  // would land verbatim in explain(), the SQL UI node description, and the event log. Mirror
  // CometIcebergNativeScanExec: emit output plus a short human-readable descriptor instead.
  override def stringArgs: Iterator[Any] = {
    val common = nativeOp.getIcebergWrite.getCommon
    Iterator(
      output,
      s"${NativeConfig.displayLocation(common.getDataLocation)}, ${common.getWriterMode}")
  }

  // Names mirror Spark's stock `BatchWriteHelper` metrics (`numFiles` / `numOutputRows` /
  // `numOutputBytes`) so the Spark SQL UI shows the same row as it would for a non-Comet
  // Iceberg write. `write_time` and `files_closed_early` are pushed from the native operator by
  // name (see `iceberg_write.rs`).
  override lazy val metrics: Map[String, SQLMetric] = Map(
    "numFiles" -> SQLMetrics.createMetric(sparkContext, "number of files written"),
    "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"),
    "numOutputBytes" -> SQLMetrics.createSizeMetric(sparkContext, "written output"),
    "write_time" -> SQLMetrics.createNanoTimingMetric(
      sparkContext,
      "time in native Iceberg writer"),
    "files_closed_early" -> SQLMetrics.createMetric(
      sparkContext,
      "files closed early to free memory"))

  override def doExecute(): RDD[InternalRow] = {
    val columnarRdd = doExecuteColumnar()
    val specId = partitionSpecId
    val sortOrderId = nativeOp.getIcebergWrite.getCommon.getSortOrderId
    val schemaTypes = output.map(_.dataType).toArray
    val filesMetric = longMetric("numFiles")
    val rowsMetric = longMetric("numOutputRows")
    val bytesMetric = longMetric("numOutputBytes")
    // Resolved on the driver (they need the non-serializable `Table`) and shipped to the task
    // closure: Iceberg requires `FileIO`, `MetricsConfig`, `PartitionSpec`, and `Schema` to be
    // Serializable. They feed the executor-side manifest-metrics rebuild below.
    val tableIO = IcebergReflection
      .getTableIO(table)
      .getOrElse(throw new IllegalStateException("Native Iceberg write: Table.io() unavailable"))
    val metricsConfig = IcebergReflection
      .metricsConfigForTable(table)
      .getOrElse(
        throw new IllegalStateException("Native Iceberg write: MetricsConfig.forTable failed"))
    val outputSpec = IcebergReflection
      .getPartitionSpecById(table, specId)
      .getOrElse(
        throw new IllegalStateException(s"Native Iceberg write: no partition spec id=$specId"))
      .asInstanceOf[AnyRef]
    // Prefer the schema the write was planned against over the table's current schema, so a
    // schema change between planning and execution cannot misclassify float/double columns.
    val writeSchema = IcebergReflection
      .getOuterSparkWrite(batchWrite)
      .flatMap(IcebergReflection.getWriteSchemaFromSparkWrite)
      .orElse(IcebergReflection.getSchema(table))
      .getOrElse(throw new IllegalStateException("Native Iceberg write: no write schema"))
      .asInstanceOf[AnyRef]
    val sortOrder = IcebergReflection
      .getSortOrderById(table, sortOrderId)
      .getOrElse(
        throw new IllegalStateException(s"Native Iceberg write: no sort order id=$sortOrderId"))
    val schedulerProbe = IcebergSchedulerTestProbe.current
    // Capturing this writer would serialize the child plan and its raw native operators per task.
    columnarRdd.mapPartitionsInternal { batches =>
      // Per-task: drain the native output (one row carrying one V2 data manifest and the locations
      // the task wrote), decode the manifest via Iceberg's `ManifestFiles.read` to recover
      // `DataFile`s, rebuild each file's metrics into the ones iceberg-java's own writer would
      // have committed (re-derived from the written parquet footer through the version-matched
      // `ParquetUtil.footerMetrics` + `MetricsConfig`, with float/double NaN counts and bounds
      // carried over from the rust writer) while re-applying the write's `SortOrder` (which
      // iceberg-rust doesn't stamp), wrap them in `SparkWrite$TaskCommit` via reflection
      // (the constructor is package-private), and Java-serialize the message so the outer
      // `IcebergCommitExec` consumes it identically to the JVM-path output. Empty manifests
      // (zero data files written) are still committed; the surrounding
      // `BatchWrite.commit(messages)` handles the no-op case correctly.
      //
      // Cleanup ownership crosses the native boundary here. The listener is registered before the
      // native payload is pulled and starts with nothing to delete; `drainNativePayload` hands it
      // the written-file locations off the payload's locations column, which the native side fills
      // in for exactly this purpose, before anything expensive runs. From that point a failure in
      // the manifest decode, the metrics rebuild, `TaskCommit` construction, or serialization
      // deletes the files the way iceberg-java's `DataWriter.abort()` would; failures inside the
      // native writer, or before its output reaches us, are cleaned up on the native side.
      val cleanup = new CometIcebergWriteExec.WrittenFileCleanup(tableIO)
      Option(TaskContext.get()).foreach(_.addTaskFailureListener(cleanup))
      val manifestBytes =
        CometIcebergWriteExec.drainNativePayload(batches, cleanup, schedulerProbe)
      val proj = UnsafeProjection.create(schemaTypes)
      val decoded =
        if (manifestBytes.isEmpty) new java.util.ArrayList[AnyRef]()
        else IcebergReflection.decodeManifestToDataFiles(manifestBytes, specId)
      val dataFiles = IcebergReflection.rebuildDataFilesWithJavaMetrics(
        decoded,
        tableIO,
        metricsConfig,
        outputSpec,
        writeSchema,
        sortOrder)
      val (rowSum, byteSum) = IcebergReflection.sumDataFileMetrics(dataFiles)
      filesMetric.add(dataFiles.size().toLong)
      rowsMetric.add(rowSum)
      bytesMetric.add(byteSum)
      // Mirror iceberg-java's `SparkWrite$TaskCommit.reportOutputMetrics()`: surface the same
      // bytes/records counters via Spark's per-task `OutputMetrics` so the Spark UI "Output"
      // column and `SparkListenerTaskEnd` payloads match the JVM-path writer.
      Option(TaskContext.get()).foreach { tc =>
        val outputMetrics = tc.taskMetrics().outputMetrics
        outputMetrics.setBytesWritten(byteSum)
        outputMetrics.setRecordsWritten(rowSum)
      }
      val taskCommit = IcebergReflection.buildTaskCommit(dataFiles)
      val serialized =
        IcebergWriteExec.serializeMessage(taskCommit.asInstanceOf[WriterCommitMessage])
      Iterator.single(proj(InternalRow(serialized)).copy())
    }
  }

  override def doExecuteColumnar(): RDD[ColumnarBatch] = {
    val schedulerProbe = IcebergSchedulerTestProbe.current
    // The write's native plan runs the child's native plan itself, down to the scan's
    // `IcebergScan` leaf (see `buildInputScan` in `CometIcebergNativeWrite`), so the child's own
    // native block never runs.
    if (CometExec.nativeLeaves(nativeOp).exists(_.hasIcebergScan)) {
      val scan = CometIcebergWriteExec
        .scanReadByWrite(child)
        .getOrElse(
          throw new IllegalStateException(
            s"Native Iceberg write reads an IcebergScan, but its child is not one: $child"))
      val (commonByKey, perPartitionByKey) = PlanDataInjector.findAllPlanData(child)
      // The write's native tree is `IcebergWrite` over the child's, so the child's nodes line up
      // with the child operators' own SQLMetrics, which nothing else updates now.
      return new CometIcebergScanWriteRDD(
        sparkContext,
        nativeOp,
        CometMetricNode(metrics, Seq(CometMetricNode.fromCometPlan(child))),
        commonByKey,
        perPartitionByKey,
        scan.numPartitions,
        schedulerProbe)
    }
    if (!child.supportsColumnar) {
      throw new UnsupportedOperationException(
        "CometIcebergWriteExec requires a columnar (Comet native) child; got " +
          child.getClass.getName)
    }
    val dataLocation = nativeOp.getIcebergWrite.getCommon.getDataLocation
    val operationId = nativeOp.getIcebergWrite.getCommon.getOperationId

    // The native plan has one leaf, which reads `child` (see `buildInputScan` in
    // `CometIcebergNativeWrite`). A `ShuffleScan` leaf takes the child's shuffle RDD and decodes
    // its blocks natively; a `Scan` leaf imports one Arrow stream per partition. For an input
    // the native plan reads itself, the scheduler probe's `beforeInput` runs in
    // `CometIcebergWriteRDD.compute`, ahead of the shuffle fetch or the stream export that
    // `resolveInputObjects` starts; the probe's RDD would hide the shuffle RDD that
    // `resolveInputObjects` needs, so only a wrapped child gets it.
    val shuffleScanIndices = CometExec.findShuffleScanIndices(nativeOp)
    val inputAndProbe: (RDD[_], Option[IcebergSchedulerTestProbe]) =
      if (shuffleScanIndices.nonEmpty) {
        (child.executeColumnar(), schedulerProbe)
      } else {
        child match {
          case source: CometNativeArrowSource =>
            // Native reads the source's own Arrow stream, as a native operator and native
            // shuffle (#6689) do, instead of a stream wrapped around the source's
            // `executeColumnar` batches. That wrap closes each batch once native has it, and the
            // source reuses its vectors for the next batch: before #7325, closing a struct vector
            // dropped its children and the next batch lost them, which the release branches
            // still do (#7239). On `main` the wrap only costs a copy of every batch into a fresh
            // `VectorSchemaRoot` in `readerBatchIter` and an unload and load back in
            // `ColumnarBatchArrowReader`. The probe observes the batches native pulls from the
            // reader behind the stream.
            val stream = source.doExecuteAsArrowStream((allocator, reader) =>
              schedulerProbe.fold(reader)(probe =>
                new IcebergSchedulerProbeReader(
                  allocator,
                  reader,
                  probe,
                  dataLocation,
                  operationId)))
            (stream, schedulerProbe)
          case _ =>
            val inputRDD = child.executeColumnar()
            val probed = schedulerProbe
              .map(probe =>
                new IcebergSchedulerProbeRDD(inputRDD, probe, dataLocation, operationId))
              .getOrElse(inputRDD)
            val stream = CometArrowStream.wrapColumnarBatchRDD(
              probed,
              CometUtils.fromAttributes(child.output),
              CometArrowStream.NATIVE_TIMEZONE,
              "CometIcebergWriteExec")
            (stream, None)
        }
      }
    // Read through the tuple: Scala 2.12 cannot express the type a pattern would infer here.
    val input = inputAndProbe._1
    val inputProbe = inputAndProbe._2

    // No child metric nodes: the write's native tree (IcebergWrite -> Projection -> Scan or
    // ShuffleScan) does not line up with the JVM child operators, which own their own native
    // blocks; zipping them by index would overwrite the child operators' SQLMetrics with the
    // write block's. The root node still receives the native operator's own metrics by name
    // (`write_time`); the file/row/byte SQL metrics and the task OutputMetrics are populated in
    // doExecute from the decoded manifest instead.
    new CometIcebergWriteRDD(
      input,
      shuffleScanIndices,
      nativeOp,
      CometMetricNode(metrics, Nil),
      inputProbe)
  }
}

object CometIcebergWriteExec {

  /**
   * Drain a partition's columnar output. `iceberg_write.rs` always emits exactly one batch with
   * one row: a `BINARY` per-task V2 data manifest (possibly empty bytes when no data files were
   * written) and a `BINARY` framing of the locations the task's writers were handed. The asserts
   * guard against a future native-side change.
   *
   * `cleanup` takes ownership of those locations before the manifest bytes are copied out of the
   * off-heap batch, so neither that copy nor anything after it can orphan the written files.
   */
  private def drainNativePayload(
      batches: Iterator[ColumnarBatch],
      cleanup: WrittenFileCleanup,
      schedulerProbe: Option[IcebergSchedulerTestProbe]): Array[Byte] = {
    require(batches.hasNext, "iceberg_write produced no output batch for this task")
    val batch = batches.next()
    val payload =
      try {
        require(
          batch.numRows() == 1,
          s"iceberg_write expected exactly 1 row per task, got ${batch.numRows()}")
        require(
          batch.numCols() == 2,
          s"iceberg_write expected 2 output columns per task, got ${batch.numCols()}")
        beforeNativeHandoff()
        val locations = decodeLocations(batch.column(1).getBinary(0))
        cleanup.own(locations)
        schedulerProbe.foreach(_.afterHandoff(locations))
        afterNativeHandoff(locations)
        batch.column(0).getBinary(0)
      } finally {
        batch.close()
      }
    require(!batches.hasNext, "iceberg_write produced more than one batch for this task")
    payload
  }

  /**
   * The native Iceberg scan that a write over `plan` reads in its own native plan, when `plan` is
   * the scan or projections over it that only select or rename its columns, such as the one Spark
   * adds for `INSERT INTO ... SELECT *`. Such a plan needs nothing from the JVM while it runs but
   * the scan's file tasks, which [[CometIcebergScanWriteRDD]] injects.
   */
  private[apache] def scanReadByWrite(plan: SparkPlan): Option[CometIcebergNativeScanExec] =
    plan match {
      case scan: CometIcebergNativeScanExec => Some(scan)
      case project: CometProjectExec if project.projectList.forall(selectsColumn) =>
        scanReadByWrite(project.child)
      case _ => None
    }

  private def selectsColumn(expr: NamedExpression): Boolean = expr match {
    case _: Attribute => true
    case Alias(_: Attribute, _) => true
    case _ => false
  }

  // Local-executor test hook after the native output batch arrives but before the JVM decodes and
  // takes cleanup ownership of its locations. The callback is absent outside a scoped test.
  private val preHandoffFailpoint = new AtomicReference[() => Unit]()

  private[apache] def withPreNativeHandoffFailpoint[T](callback: () => Unit)(body: => T): T = {
    val previous = preHandoffFailpoint.getAndSet(callback)
    try body
    finally preHandoffFailpoint.set(previous)
  }

  private[comet] def beforeNativeHandoff(): Unit = {
    val callback = preHandoffFailpoint.get()
    if (callback != null) callback()
  }

  // Local-executor test hook for the boundary between owning the native payload's paths and
  // decoding its manifest. The callback is absent outside a scoped test invocation.
  private val handoffFailpoint = new AtomicReference[Seq[String] => Unit]()

  private[apache] def withPostNativeHandoffFailpoint[T](callback: Seq[String] => Unit)(
      body: => T): T = {
    val previous = handoffFailpoint.getAndSet(callback)
    try body
    finally handoffFailpoint.set(previous)
  }

  private[comet] def afterNativeHandoff(locations: Seq[String]): Unit = {
    val callback = handoffFailpoint.get()
    if (callback != null) callback(locations)
  }

  /**
   * Decode the `written_file_locations` column written by `encode_locations` in
   * `iceberg_write.rs`: a big-endian `int` count, then a big-endian `int` byte length and the
   * UTF-8 bytes for each location. Kept free of Iceberg and of the Avro decoder so cleanup
   * ownership never depends on decoding the manifest that the task may have failed to decode.
   *
   * Strict about consuming the whole column: every native write decodes it, so a framing
   * divergence between the two sides fails loudly here rather than silently handing cleanup a
   * truncated list of the files to delete.
   */
  def decodeLocations(encoded: Array[Byte]): Seq[String] = {
    if (encoded.isEmpty) return Nil
    val buffer = java.nio.ByteBuffer.wrap(encoded)
    val count = buffer.getInt
    val locations = new Array[String](count)
    var i = 0
    while (i < count) {
      val bytes = new Array[Byte](buffer.getInt)
      buffer.get(bytes)
      locations(i) = new String(bytes, java.nio.charset.StandardCharsets.UTF_8)
      i += 1
    }
    require(
      !buffer.hasRemaining,
      s"iceberg_write locations column has ${buffer.remaining()} trailing byte(s) after " +
        s"$count location(s)")
    locations.toSeq
  }

  /**
   * Deletes the data files a failed native Iceberg write task had already written, the
   * counterpart of iceberg-java's `DataWriter.abort()` / `SparkCleanupUtil.deleteTaskFiles`.
   *
   * Registered before the task consumes the native output and left registered for the rest of the
   * task: a task that fails at any point after the write never contributes a commit message, so
   * every file it created is an orphan. It starts owning nothing and takes ownership of the
   * locations the native writer reported as soon as they are read off the payload, which is why a
   * failure in the manifest decode -- the step the locations would otherwise have to be recovered
   * from -- is covered. Deletion is best-effort and never throws, so the failure Spark reports
   * stays the real one.
   *
   * @param io
   *   the table's `FileIO`, resolved on the driver and shipped in the task closure.
   */
  class WrittenFileCleanup(io: AnyRef) extends TaskFailureListener {
    // Captured at construction (executor-side, inside the task) rather than read from the
    // listener argument, so the log line is identical however the cleanup is triggered.
    private val describeTask = Option(TaskContext.get())
      .map(tc => s"failed Iceberg write task ${tc.partitionId()} (attempt ${tc.attemptNumber()})")
      .getOrElse("failed Iceberg write task")

    @volatile private var locations: Seq[String] = Nil

    /** Take ownership of the locations the native writer reported. */
    def own(written: Seq[String]): Unit = locations = written

    override def onTaskFailure(context: TaskContext, error: Throwable): Unit = {
      val _ = IcebergReflection.deleteFilesQuietly(io, locations, describeTask)
    }
  }
}

/**
 * Runs one native Iceberg write task per partition of `input`, the RDD that feeds the write
 * plan's one leaf. Like `mapPartitions`, it has `input`'s partitions and a one-to-one dependency
 * on it, but `compute` does not iterate `input`. It hands the partition to
 * [[CometExecRDD.resolveInputObjects]], as every native block does, which gives a `ShuffleScan`
 * leaf the raw shuffle blocks and a `Scan` leaf an Arrow stream. Iterating a shuffle input would
 * fetch and decode its blocks in the JVM instead.
 *
 * Each task runs a copy of `nativeOp` stamped with the task's `partition_id` and
 * `task_attempt_id`, which the native writer needs to name its files.
 */
private class CometIcebergWriteRDD(
    var input: RDD[_],
    shuffleScanIndices: Set[Int],
    nativeOp: Operator,
    nativeMetrics: CometMetricNode,
    inputProbe: Option[IcebergSchedulerTestProbe])
    extends RDD[ColumnarBatch](input) {

  // Read here on the driver, where the input's partitions are known.
  private val numPartitions = input.getNumPartitions

  override protected def getPartitions: Array[Partition] = firstParent[Any].partitions

  override def compute(split: Partition, context: TaskContext): Iterator[ColumnarBatch] = {
    // Before the shuffle fetch or the stream export that `resolveInputObjects` starts, as the
    // probe's RDD does for a wrapped child. The probe is test-only, and only the
    // scheduler-ordering tests need this hook. A shuffle input does not report `afterInput`: the
    // JVM never sees the rows of a shuffle that the native plan decodes. A stream input reports
    // it from the reader behind the stream.
    inputProbe.foreach(_.beforeInput())
    val (inputObjects, shuffleBlockIterators) =
      CometExecRDD.resolveInputObjects(Seq(input), Array(split), shuffleScanIndices, context)
    CometIcebergWriteRDD.writeTask(
      nativeOp,
      inputObjects,
      shuffleBlockIterators,
      nativeMetrics,
      numPartitions,
      context)
  }

  override def clearDependencies(): Unit = {
    super.clearDependencies()
    input = null
  }
}

private object CometIcebergWriteRDD {

  /**
   * Runs `plan` as one write task, on a copy stamped with the task's `partition_id` and
   * `task_attempt_id`, which the native writer needs to name its files.
   */
  def writeTask(
      plan: Operator,
      inputObjects: Array[Object],
      shuffleBlockIterators: Map[Int, CometShuffleBlockIterator],
      nativeMetrics: CometMetricNode,
      numPartitions: Int,
      context: TaskContext): Iterator[ColumnarBatch] = {
    val partitionId = context.partitionId()
    val icebergWrite = plan.getIcebergWrite.toBuilder
      .setPartitionId(partitionId)
      .setTaskAttemptId(context.taskAttemptId())
      .build()
    val planBytes =
      CometExec.serializeNativePlan(plan.toBuilder.setIcebergWrite(icebergWrite).build())
    // Native side emits the per-task Avro `DataFile` blob and the locations it wrote, one Binary
    // column each (see `build_output_schema` in `iceberg_write.rs`).
    val numOutputCols = 2
    new CometExecIterator(
      CometExec.newIterId,
      inputObjects,
      numOutputCols,
      planBytes,
      nativeMetrics,
      numPartitions,
      partitionId,
      shuffleBlockIterators = shuffleBlockIterators)
  }
}

/**
 * Runs one native Iceberg write task per partition of the native Iceberg scan whose `IcebergScan`
 * is the write plan's leaf, so the scan's batches reach the writer without leaving the plan. The
 * scan's own native block does not run. Each task injects its partition's file tasks into the
 * plan, as [[CometExecRDD]] does for a scan fused into any other native block.
 */
private class CometIcebergScanWriteRDD(
    sc: SparkContext,
    nativeOp: Operator,
    nativeMetrics: CometMetricNode,
    commonByKey: Map[String, Array[Byte]],
    @transient perPartitionByKey: Map[String, Array[PartitionPlanData]],
    numPartitions: Int,
    probe: Option[IcebergSchedulerTestProbe])
    extends RDD[ColumnarBatch](sc, Nil) {

  require(
    perPartitionByKey.values.forall(_.length == numPartitions),
    s"The scan's file tasks must cover its $numPartitions partitions, got " +
      perPartitionByKey
        .map { case (key, data) => s"${PlanDataInjector.displayKey(key)} -> ${data.length}" }
        .mkString(", "))

  // The plan is the same for every task, so tasks share its parsed form (see `parseBasePlan`).
  private val basePlan = CometExec.serializeNativePlan(nativeOp)
  private val basePlanFingerprint = PlanDataInjector.planFingerprint(basePlan)
  private val sqlConf = CapturedSQLConf.capture()

  override protected def getPartitions: Array[Partition] =
    Array.tabulate[Partition](numPartitions) { idx =>
      new CometExecPartition(
        idx,
        Array.empty,
        perPartitionByKey.map { case (key, data) => key -> data(idx) })
    }

  override def compute(split: Partition, context: TaskContext): Iterator[ColumnarBatch] =
    sqlConf.withConf {
      // The probe is test-only. As for a shuffle the plan reads itself, there is no `afterInput`,
      // because the JVM never sees the rows.
      probe.foreach(_.beforeInput())
      // Before the iterator, so this listener runs after its close has published the final scan
      // metrics, which feed the task's input metrics as they would for the scan's own block.
      Option(context).foreach(nativeMetrics.reportScanInputMetrics)
      val partitionBytes = split.asInstanceOf[CometExecPartition].planDataByKey.map {
        case (key, data) => key -> data.bytes
      }
      val plan = PlanDataInjector.injectPlanData(
        PlanDataInjector.parseBasePlan(basePlan, basePlanFingerprint),
        commonByKey,
        partitionBytes)
      CometIcebergWriteRDD.writeTask(
        plan,
        Array.empty,
        Map.empty,
        nativeMetrics,
        numPartitions,
        context)
    }
}
