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

import org.apache.spark.{Partition, TaskContext}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst._
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.QueryPlan
import org.apache.spark.sql.catalyst.plans.physical.{Partitioning, UnknownPartitioning}
import org.apache.spark.sql.comet.shims.ShimStreamSourceAwareSparkPlan
import org.apache.spark.sql.execution.{ScalarSubquery => ExecScalarSubquery, _}
import org.apache.spark.sql.execution.datasources._
import org.apache.spark.sql.execution.datasources.parquet.ParquetUtils
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.types._
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.util.SerializableConfiguration
import org.apache.spark.util.collection._

import com.google.common.base.Objects

import org.apache.comet.CometSparkSessionExtensions.isSpark40Plus
import org.apache.comet.parquet.CometParquetUtils
import org.apache.comet.serde.OperatorOuterClass.Operator
import org.apache.comet.serde.QueryPlanSerde.exprToProto
import org.apache.comet.shims.ShimFileFormat

/**
 * Native scan operator for DataSource V1 Parquet files using DataFusion's ParquetExec.
 *
 * Replaces Spark's FileSourceScanExec to enable native execution. File planning runs in Spark to
 * produce FilePartitions (handling bucketing, partition pruning, etc.), which are serialized to
 * protobuf for DataFusion to execute using its ParquetExec. This provides better performance than
 * reading through Spark's FileFormat abstraction.
 *
 * Uses split-mode serialization introduced in PR #3349: common scan metadata (schemas, filters,
 * projections) is serialized once at planning time, while per-partition file lists are lazily
 * serialized at execution time. This reduces memory when scanning tables with many partitions, as
 * each executor task receives only its partition's file list rather than all files.
 */
case class CometNativeScanExec(
    override val nativeOp: Operator,
    @transient relation: HadoopFsRelation,
    override val output: Seq[Attribute],
    requiredSchema: StructType,
    partitionFilters: Seq[Expression],
    optionalBucketSet: Option[BitSet],
    optionalNumCoalescedBuckets: Option[Int],
    dataFilters: Seq[Expression],
    tableIdentifier: Option[TableIdentifier],
    disableBucketedScan: Boolean = false,
    originalPlan: FileSourceScanExec,
    override val serializedPlanOpt: SerializedPlan,
    @transient scan: CometScanExec, // Lazy access to file partitions without serializing with plan
    sourceKey: String) // Key for PlanDataInjector to match common+partition data at runtime
    extends CometLeafExec
    with DataSourceScanExec
    with ShimStreamSourceAwareSparkPlan
    with CometScanWithPlanData {

  private[comet] def canCheckFilteredTimestampOverflow: Boolean = {
    val common = nativeOp.getNativeScan.getCommon
    // Spark builds the Parquet reader with the relation's session, which can differ from
    // the one planning the scan (for example, through a global temporary view).
    lazy val readerConf = relation.sparkSession.sessionState.conf
    // Spark 3.5 can cache a translated nested filter when displaying metadata, before the
    // reader is constructed. Its nested pushdown setting may have changed since then.
    lazy val nested = !isSpark40Plus || DataSourceUtils.supportNestedPredicatePushdown(relation)
    lazy val hasSubquery = dataFilters.exists(_.exists(_.isInstanceOf[ExecScalarSubquery]))
    lazy val mayPushFilter = hasSubquery ||
      dataFilters.exists(f => DataSourceStrategy.translateFilter(f, nested).isDefined)
    // With field IDs, Spark can select a physical column by ID but decode it by name.
    // Check only when both readers match columns by name with the same case sensitivity.
    (common.getHasDataFilters || hasSubquery) &&
    requiredSchema.existsRecursively(dt => dt == TimestampType || dt == TimestampNTZType) &&
    !ParquetUtils.hasFieldIds(requiredSchema) &&
    common.getCaseSensitive == readerConf.caseSensitiveAnalysis &&
    !new FileSourceOptions(relation.options).ignoreCorruptFiles &&
    (!readerConf.parquetFilterPushDown || !mayPushFilter)
  }

  override def sparkFallback(newChildren: Seq[SparkPlan]): SparkPlan = {
    // AQE rewrites DPP placeholders in the live scan before transition reversion.
    // The frozen originalPlan can still contain unexecutable SubqueryAdaptiveBroadcastExecs.
    val restoredScan =
      CometScanUtils.copyScanWithFilters(originalPlan, partitionFilters, dataFilters)
    originalPlan.logicalLink.foreach(restoredScan.setLogicalLink)
    restoredScan
  }

  override lazy val metadata: Map[String, String] =
    if (originalPlan != null) originalPlan.metadata else Map.empty

  override val nodeName: String =
    s"CometNativeScan $relation ${tableIdentifier.map(_.unquotedString).getOrElse("")}"

  override def verboseStringWithOperatorId(): String = {
    val metadataStr = metadata.toSeq.sorted
      .filterNot {
        case (_, value) if (value.isEmpty || value.equals("[]")) => true
        case (key, _) if (key.equals("DataFilters") || key.equals("Format")) => true
        case (_, _) => false
      }
      .map {
        case (key, _) if (key.equals("Location")) =>
          val location = relation.location
          val numPaths = location.rootPaths.length
          val abbreviatedLocation = if (numPaths <= 1) {
            location.rootPaths.mkString("[", ", ", "]")
          } else {
            "[" + location.rootPaths.head + s", ... ${numPaths - 1} entries]"
          }
          s"$key: ${location.getClass.getSimpleName} ${redact(abbreviatedLocation)}"
        case (key, value) => s"$key: ${redact(value)}"
      }

    s"""
       |$formattedNodeName
       |${ExplainUtils.generateFieldString("Output", output)}
       |${metadataStr.mkString("\n")}
       |""".stripMargin
  }

  // exposed for testing
  lazy val bucketedScan: Boolean = originalPlan.bucketedScan && !disableBucketedScan

  // Like FileSourceScanExec, only a bucketed scan knows its partitioning while planning. The
  // file-split count of any other scan depends on dynamic partition pruning, whose subqueries
  // resolve at execution. AQE reads outputPartitioning while it optimizes a stage
  // (ValidateRequirements after CoalesceShufflePartitions), which is before
  // CometPlanAdaptiveDynamicPruningFilters converts the DPP placeholders, so computing the file
  // partitions here would run a placeholder subquery. At execution, CometNativeExec sizes the
  // native RDD from perPartitionData instead.
  override lazy val outputPartitioning: Partitioning =
    if (bucketedScan) originalPlan.outputPartitioning else UnknownPartitioning(0)

  override lazy val outputOrdering: Seq[SortOrder] = originalPlan.outputOrdering

  /**
   * Lazy partition serialization - deferred until execution time to reduce driver memory.
   *
   * Split-mode serialization pattern:
   * {{{
   * Planning time:
   *   - CometNativeScan.convert() serializes common data (schemas, filters, projections)
   *   - commonData embedded in nativeOp protobuf
   *   - File partitions NOT serialized yet
   *
   * Execution time:
   *   - doExecuteColumnar() accesses commonData and perPartitionData
   *   - Forces serializedPartitionData evaluation (here)
   *   - Each partition's file list serialized separately
   *   - CometExecRDD receives per-partition data and injects at runtime
   * }}}
   *
   * This pattern reduces memory usage for tables with many partitions - instead of serializing
   * all files for all partitions in the driver, we serialize only common metadata (once) and each
   * partition's files (lazily, as tasks are scheduled).
   */
  @transient private lazy val serializedPartitionData
      : (Array[Byte], Array[Array[Byte]], Array[Seq[String]]) = {
    // Outer partitionFilters (wrapper) DPP is resolved by Spark's standard
    // prepare -> waitForSubqueries lifecycle, triggered explicitly via
    // CometLeafExec.ensureSubqueriesResolved called from
    // PlanDataInjector.findAllPlanData before commonData is read.
    //
    // Inner scan.partitionFilters holds a SEPARATE InSubqueryExec instance that
    // Spark's expressions walk does not see (scan is @transient and not a sibling
    // expression). It still needs explicit resolution because
    // CometScanExec.dynamicallySelectedPartitions evaluates its own partitionFilters.
    // updateResult is a no-op if already resolved.
    if (scan != null) {
      scan.partitionFilters.foreach {
        case DynamicPruningExpression(e: InSubqueryExec) if e.values().isEmpty =>
          logDebug(
            "Resolving CometScanExec DPP subquery: " +
              s"plan=${e.plan.getClass.getSimpleName}")
          e.updateResult()
        case _ =>
      }
    }
    // Resolve scalar subqueries in dataFilters and push to the native Parquet reader.
    // supportedDataFilters excludes PlanExpression at planning time (unresolved), so these
    // aren't in the serialized native plan yet. We resolve them here and append to the
    // NativeScanCommon protobuf. Same approach as FileSourceScanLike.pushedDownFilters
    // (DataSourceScanExec.scala), which resolves ScalarSubquery -> Literal at execution time.
    val commonBytes = {
      val base = nativeOp.getNativeScan.getCommon
      val scalarSubqueryFilters = dataFilters
        .filter(_.exists(_.isInstanceOf[ExecScalarSubquery]))
      scalarSubqueryFilters.foreach { f =>
        f.foreach {
          case s: ExecScalarSubquery =>
            s.updateResult()
          case _ =>
        }
      }
      val resolvedFilters = scalarSubqueryFilters
        .map(_.transform { case s: ExecScalarSubquery =>
          Literal.create(s.eval(null), s.dataType)
        })
      // Like Spark's cached reader, retain the filter translation from RDD construction.
      // The task injector restricts the check to actions that collect the full result.
      val checkOverflow = canCheckFilteredTimestampOverflow
      if (resolvedFilters.nonEmpty || checkOverflow) {
        val commonBuilder = base.toBuilder
        commonBuilder.setHasDataFilters(true)
        commonBuilder.setCheckFilteredTimestampOverflow(checkOverflow)
        for (filter <- resolvedFilters) {
          exprToProto(filter, output) match {
            case Some(proto) => commonBuilder.addDataFilters(proto)
            case _ =>
              logWarning(s"Could not serialize resolved scalar subquery filter: $filter")
          }
        }
        commonBuilder.build().toByteArray
      } else {
        base.toByteArray
      }
    }

    // Get file partitions from CometScanExec (handles bucketing, etc.)
    val filePartitions = scan.getFilePartitions()

    // Serialize each partition's files
    import org.apache.comet.serde.operator.partition2Proto
    val perPartitionBytes = filePartitions.map { filePartition =>
      val partitionProto = partition2Proto(
        filePartition,
        relation.partitionSchema,
        originalPlan.fileConstantMetadataColumns,
        ShimFileFormat.fileConstantMetadataExtractors(relation.fileFormat))
      val partitionNativeScan = org.apache.comet.serde.OperatorOuterClass.NativeScan
        .newBuilder()
        .setFilePartition(partitionProto)
        .build()

      partitionNativeScan.toByteArray
    }.toArray

    // File paths per partition -- threaded through CometExecRDD to CometExecIterator so a native
    // CannotReadFile error that lacks a path (corrupt/truncated parquet) can be surfaced as
    // FAILED_READ_FILE naming the actual file (see SparkErrorConverter.convertToSparkException).
    val perPartitionPaths = filePartitions.map(_.files.map(_.filePath.toString).toSeq).toArray

    (commonBytes, perPartitionBytes, perPartitionPaths)
  }

  def commonData: Array[Byte] = serializedPartitionData._1

  def perPartitionData: Array[Array[Byte]] = serializedPartitionData._2

  def perPartitionFilePaths: Array[Seq[String]] = serializedPartitionData._3

  override def doExecuteColumnar(): RDD[ColumnarBatch] = {
    val nativeMetrics = CometMetricNode.fromCometPlan(this)
    val serializedPlan = CometExec.serializeNativePlan(nativeOp)

    // Encryption config must be passed to each executor task
    val hadoopConf = relation.sparkSession.sessionState
      .newHadoopConfWithOptions(relation.options)
    val encryptionEnabled = CometParquetUtils.encryptionEnabled(hadoopConf)
    val (broadcastedHadoopConfForEncryption, encryptedFilePaths) = if (encryptionEnabled) {
      val broadcastedConf = relation.sparkSession.sparkContext
        .broadcast(new SerializableConfiguration(hadoopConf))
      (Some(broadcastedConf), relation.inputFiles.toSeq)
    } else {
      (None, Seq.empty)
    }

    new CometExecRDD(
      sparkContext,
      Seq.empty,
      Map(sourceKey -> commonData),
      Map(sourceKey -> PartitionPlanData.wrap(perPartitionData)),
      serializedPlan,
      PlanDataInjector.planFingerprint(serializedPlan),
      perPartitionData.length,
      output.length,
      nativeMetrics,
      Seq.empty,
      broadcastedHadoopConfForEncryption,
      encryptedFilePaths,
      perPartitionFilePaths = perPartitionFilePaths,
      outputTypes = output.map(_.dataType)) {
      override def compute(split: Partition, context: TaskContext): Iterator[ColumnarBatch] = {
        // Register before super.compute creates the CometExecIterator, so this listener runs
        // after the iterator's close has published the final scan metrics.
        Option(context).foreach(nativeMetrics.reportScanInputMetrics)
        super.compute(split, context)
      }
    }
  }

  override def doCanonicalize(): CometNativeScanExec = {
    CometNativeScanExec(
      nativeOp,
      relation,
      output.map(QueryPlan.normalizeExpressions(_, output)),
      requiredSchema,
      QueryPlan.normalizePredicates(
        CometScanUtils.filterUnusedDynamicPruningExpressions(partitionFilters),
        output),
      optionalBucketSet,
      optionalNumCoalescedBuckets,
      QueryPlan.normalizePredicates(dataFilters, output),
      None,
      disableBucketedScan,
      CometScanUtils.canonicalizeOriginalPlan(originalPlan),
      SerializedPlan(None),
      null, // Transient scan not needed for canonicalization
      ""
    ) // sourceKey not needed for canonicalization
  }

  override def stringArgs: Iterator[Any] = Iterator(output)

  override def equals(obj: Any): Boolean = {
    obj match {
      case other: CometNativeScanExec =>
        this.originalPlan == other.originalPlan &&
        this.serializedPlanOpt == other.serializedPlanOpt &&
        this.partitionFilters == other.partitionFilters &&
        this.dataFilters == other.dataFilters
      case _ =>
        false
    }
  }

  override def hashCode(): Int =
    Objects.hashCode(originalPlan, serializedPlanOpt, partitionFilters, dataFilters)

  private val driverMetricKeys =
    Set(
      "numFiles",
      "filesSize",
      "numPartitions",
      "metadataTime",
      "staticFilesNum",
      "staticFilesSize",
      "pruningTime")

  override lazy val metrics: Map[String, SQLMetric] = {
    CometMetricNode.nativeScanMetrics(session.sparkContext) ++
      scan.metrics.filter { case (k, _) => driverMetricKeys.contains(k) }
  }

  /**
   * See [[org.apache.spark.sql.execution.DataSourceScanExec.inputRDDs]]. Only used for tests.
   */
  override def inputRDDs(): Seq[RDD[InternalRow]] = originalPlan.inputRDDs()
}

object CometNativeScanExec {
  def apply(
      nativeOp: Operator,
      scanExec: FileSourceScanExec,
      session: SparkSession,
      scan: CometScanExec): CometNativeScanExec = {
    // Generate unique key for this scan so PlanDataInjector can match common+partition data.
    // Multiple scans of same table with different projections/filters get different keys, and
    // the op's plan_id separates scans that match on those but read different files (see
    // PlanDataInjector.withPlanId). It must be the same key NativeScanPlanDataInjector.getKey
    // rebuilds from nativeOp.
    // The hash is computed once here and embedded in the NativeScan proto, so executors
    // (including the native shuffle writer) rebuild the key instead of hashing per task.
    val common = nativeOp.getNativeScan.getCommon
    val sourceKeyHash = NativeScanPlanDataInjector.sourceKeyHash(common)
    val sourceKey = PlanDataInjector.withPlanId(
      NativeScanPlanDataInjector.sourceKey(common.getSource, sourceKeyHash),
      nativeOp.getPlanId)
    val opWithKey = nativeOp.toBuilder
      .setNativeScan(nativeOp.getNativeScan.toBuilder.setSourceKeyHash(sourceKeyHash))
      .build()

    val batchScanExec = CometNativeScanExec(
      opWithKey,
      scanExec.relation,
      scanExec.output,
      scanExec.requiredSchema,
      scanExec.partitionFilters,
      scanExec.optionalBucketSet,
      scanExec.optionalNumCoalescedBuckets,
      scanExec.dataFilters,
      scanExec.tableIdentifier,
      scanExec.disableBucketedScan,
      scanExec,
      SerializedPlan(None),
      scan,
      sourceKey)
    scanExec.logicalLink.foreach(batchScanExec.setLogicalLink)
    batchScanExec
  }
}

/**
 * Spark can expose the same plan to collect and to an RDD consumer that stops after one row. A
 * larger native batch may decode timestamps past that row. Scope the extra overflow check to the
 * collecting action's tasks, even when the actions share a cached execution RDD.
 */
case class CometParquetResultExec(child: SparkPlan) extends UnaryExecNode with CometPlan {
  override def output: Seq[Attribute] = child.output
  override def outputPartitioning: Partitioning = child.outputPartitioning
  override def outputOrdering: Seq[SortOrder] = child.outputOrdering

  // Spark compares the separately prepared pruning subquery with the join's broadcast.
  // Neither collects the result, so the wrapper must leave the exchange reuse key unchanged.
  override protected def doCanonicalize(): SparkPlan = child.canonicalized

  // Spark's cache normally strips a top-level row transition to consume the batches directly.
  private def columnarInput: Option[SparkPlan] = CometColumnarToRowExec.columnarInput(child)
  override def supportsRowBased: Boolean = true
  override def supportsColumnar: Boolean = columnarInput.isDefined
  override protected def doExecuteColumnar(): RDD[ColumnarBatch] =
    columnarInput.map(_.executeColumnar()).getOrElse(super.doExecuteColumnar())

  override protected def doExecute(): RDD[InternalRow] = child.execute()

  override def executeCollect(): Array[InternalRow] =
    CometParquetResultExec.candidate(child) match {
      case Some(scan) =>
        val key = CometParquetResultExec.collectingScanId
        val previous = sparkContext.getLocalProperty(key)
        sparkContext.setLocalProperty(key, scan.nativeOp.getPlanId.toString)
        try child.executeCollect()
        finally sparkContext.setLocalProperty(key, previous)
      case None => child.executeCollect()
    }

  override protected def withNewChildInternal(newChild: SparkPlan): CometParquetResultExec =
    copy(child = newChild)
}

object CometParquetResultExec {
  private val collectingScanId = "comet.parquet.collectingScanId"

  private[comet] def isCollecting(planId: Int): Boolean = {
    val task = TaskContext.get()
    task != null && planId.toString == task.getLocalProperty(collectingScanId)
  }

  @scala.annotation.tailrec
  private def candidate(plan: SparkPlan): Option[CometNativeScanExec] = plan match {
    case scan: CometNativeScanExec => Some(scan)
    case _: CometColumnarToRowExec | _: CometProjectExec | _: CometFilterExec | _: ProjectExec |
        _: FilterExec | _: WholeStageCodegenExec | _: InputAdapter =>
      candidate(plan.children.head)
    case _ => None
  }

  def wrap(plan: SparkPlan): SparkPlan =
    if (!plan.supportsColumnar && candidate(plan).exists(_.canCheckFilteredTimestampOverflow)) {
      CometParquetResultExec(plan)
    } else {
      plan
    }
}
