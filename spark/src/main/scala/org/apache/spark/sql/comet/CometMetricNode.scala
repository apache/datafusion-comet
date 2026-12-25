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

import java.util.IdentityHashMap
import java.util.concurrent.ConcurrentHashMap

import scala.collection.mutable
import scala.jdk.CollectionConverters._

import org.apache.spark.{SparkContext, TaskContext}
import org.apache.spark.internal.Logging
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}

import org.apache.comet.serde.Metric

/**
 * A node carrying SQL metrics from SparkPlan, and metrics of its children. Native code will call
 * [[getChildNode]] and [[set]] to update the metrics.
 *
 * @param metrics
 *   the mapping between metric name of native operator to `SQLMetric` of Spark operator. For
 *   example, `numOutputRows` -> `SQLMetrics("numOutputRows")` means the native operator will
 *   update `numOutputRows` metric with the value of `SQLMetrics("numOutputRows")` in Spark
 *   operator.
 */
case class CometMetricNode(metrics: Map[String, SQLMetric], children: Seq[CometMetricNode])
    extends Logging {

  // The highest value each metric has reported through this node (see [[set]]). A body field
  // rather than a constructor parameter, so it takes no part in equality.
  private val lastReported = mutable.HashMap.empty[String, Long]

  /**
   * Returns the leaf node (deepest single-child descendant). For a native scan plan like
   * FilterExec -> DataSourceExec, this returns the DataSourceExec node which has the
   * bytes_scanned and output_rows metrics from the Parquet reader.
   */
  def leafNode: CometMetricNode = {
    if (children.isEmpty) this
    else children.head.leafNode
  }

  /**
   * Returns all leaf nodes (nodes with no children) in the metric tree. Unlike [[leafNode]] which
   * only follows the first child, this finds all leaves, which is needed for plans with multiple
   * scans (e.g., joins, unions).
   */
  def leafNodes: Seq[CometMetricNode] = {
    if (children.isEmpty) Seq(this)
    else children.flatMap(_.leafNodes)
  }

  /**
   * Sums `metricName` across this metric tree. A shared accumulator reachable through multiple
   * paths in the tree contributes only once, and unset size metrics (initialized to -1) count as
   * zero.
   */
  private[comet] def sumMetricValues(metricName: String): Long =
    sumMetricValues(metricName, new IdentityHashMap[SQLMetric, java.lang.Long]())

  private def sumMetricValues(
      metricName: String,
      seenMetrics: IdentityHashMap[SQLMetric, java.lang.Long]): Long = {
    def sumFromNode(metricNode: CometMetricNode): Long = {
      val nodeValue = metricNode.metrics.get(metricName).fold(0L) { metric =>
        CometMetricNode.claimMetricValue(metric, seenMetrics)
      }
      nodeValue + metricNode.children.iterator.map(sumFromNode).sum
    }

    sumFromNode(this)
  }

  /**
   * Range sampling executes aggregate inputs again for the actual shuffle, so exclude aggregate
   * metrics during sampling to avoid counting their spills and memory usage twice.
   */
  private[comet] def withoutAggregateMetrics(plan: SparkPlan): CometMetricNode =
    CometMetricNode(
      if (plan.isInstanceOf[CometBaseAggregateExec]) {
        metrics -- CometMetricNode.aggregateMetricNames
      } else {
        metrics
      },
      children.zip(plan.children).map { case (child, childPlan) =>
        child.withoutAggregateMetrics(childPlan)
      })

  /**
   * Reports the scan leaves' bytes and rows (summed across joins and unions) to Spark's task
   * input metrics, which drive the Input column on the UI's Stages and Executors tabs.
   *
   * Must be registered on the task thread before [[org.apache.comet.CometExecIterator]] so its
   * completion listener publishes final SQL metrics before this listener runs. A block with a JVM
   * input only publishes on the metrics update interval, and a consumer that stops early, such as
   * a limit, leaves the final publish to that close.
   *
   * Adds to the task's counters instead of replacing them, so bytes that a fallback Spark scan
   * accumulated in the same task survive. That holds only when the fallback scan registers its
   * completion listener after this one, which a `CometSparkToColumnarExec` input always does and
   * a coalesced Spark-scan partition computed first does not: `FileScanRDD`'s close then runs
   * last and sets bytesRead from the value it snapshotted at construction. Trees registered on
   * one task may share accumulators (see [[reportSpillMetrics]]), so each accumulator is counted
   * once per task.
   */
  def reportScanInputMetrics(ctx: TaskContext): Unit =
    registerScanInputReport(ctx, whileRunning = false)

  /**
   * [[reportScanInputMetrics]], which also reports each time native code publishes the plan's
   * metrics, so the UI shows the input of a running task. Only for a plan that reads all of its
   * task's input: a JVM scan in the same task sets its counters from a value it snapshotted when
   * it started, which would drop what this added in the meantime.
   */
  def reportScanInputMetricsWhileRunning(ctx: TaskContext): Unit =
    registerScanInputReport(ctx, whileRunning = true)

  private def registerScanInputReport(ctx: TaskContext, whileRunning: Boolean): Unit = {
    val seenMetrics = CometMetricNode.taskSeenMetrics(ctx)
    val scanLeaves = leafNodes.filter(_.metrics.contains("bytes_scanned"))
    def claimed(leaf: CometMetricNode, metricName: String): Long =
      leaf.metrics.get(metricName).fold(0L) { metric =>
        CometMetricNode.claimMetricValue(metric, seenMetrics.scanInput)
      }
    def report(): Unit = {
      var totalBytes = 0L
      var totalRows = 0L
      scanLeaves.foreach { leaf =>
        totalBytes += claimed(leaf, "bytes_scanned")
        totalRows += claimed(leaf, "output_rows") + claimed(leaf, "pushdown_rows_pruned")
      }
      if (totalBytes > 0L) {
        ctx.taskMetrics().inputMetrics.incBytesRead(totalBytes)
      }
      if (totalRows > 0L) {
        ctx.taskMetrics().inputMetrics.incRecordsRead(totalRows)
      }
    }
    if (whileRunning) {
      seenMetrics.onPublish ::= (() => report())
    }
    val _ = ctx.addTaskCompletionListener[Unit](_ => report())
  }

  /**
   * Reports native Parquet writer SQL metrics to Spark's task-level
   * [[org.apache.spark.executor.OutputMetrics]] so the Spark UI Stages tab Output column shows
   * bytes and records written.
   *
   * Must be registered on the task thread before [[org.apache.comet.CometExecIterator]] so
   * Spark's completion listener stack invokes the iterator `close` (final SQL metric update)
   * before this listener runs.
   *
   * The native writer is the root of its task's plan and runs once per task, so its values
   * replace the task's output counters without the per-task registry that the scan input and
   * spill reports share.
   */
  def reportNativeWriteOutputMetrics(ctx: TaskContext): Unit = {
    val _ = ctx.addTaskCompletionListener[Unit] { _ =>
      metrics.get("bytes_written").foreach { m =>
        ctx.taskMetrics().outputMetrics.setBytesWritten(m.value)
      }
      metrics.get("rows_written").foreach { m =>
        ctx.taskMetrics().outputMetrics.setRecordsWritten(m.value)
      }
    }
  }

  /**
   * Reports this node's and its descendants' native spill metrics to Spark's task metrics,
   * preserving the distinction between on-disk bytes and uncompressed in-memory bytes.
   *
   * Must be registered on the task thread before [[org.apache.comet.CometExecIterator]] so its
   * completion listener publishes final SQL metrics before this listener runs, including when the
   * attempt fails.
   *
   * A task may register several trees that share accumulators: an outer tree spans nested native
   * blocks behind union/coalesce input boundaries, and a coalesced partition registers the same
   * tree once per parent partition. All of a task's listeners claim accumulators from a shared
   * per-task registry, so each accumulator is counted once while disjoint trees still all report.
   */
  def reportSpillMetrics(ctx: TaskContext): Unit = {
    val seenMetrics = CometMetricNode.taskSeenMetrics(ctx)
    val _ = ctx.addTaskCompletionListener[Unit] { _ =>
      val diskBytesSpilled = sumMetricValues("spilled_bytes", seenMetrics.disk)
      if (diskBytesSpilled > 0L) {
        ctx.taskMetrics().incDiskBytesSpilled(diskBytesSpilled)
      }

      val memoryBytesSpilled = sumMetricValues("memory_spilled_bytes", seenMetrics.memory)
      if (memoryBytesSpilled > 0L) {
        ctx.taskMetrics().incMemoryBytesSpilled(memoryBytesSpilled)
      }
    }
  }

  /**
   * Gets a child node. Called from native.
   */
  def getChildNode(i: Int): CometMetricNode = {
    if (i < 0 || i >= children.length) {
      // TODO: throw an exception, e.g. IllegalArgumentException, instead?
      return null
    }
    children(i)
  }

  /**
   * Returns a copy of this tree for one native plan. The copy updates the same `SQLMetric`s but
   * tracks its own last reported values, so [[set]] can add what this plan reports to what
   * earlier plans in the same task reported.
   */
  def newInstance(): CometMetricNode = CometMetricNode(metrics, children.map(_.newInstance()))

  /**
   * Folds a value reported by native code into a metric. Called from native, typically many times
   * for the same metric while the plan runs.
   *
   * Native code reports the absolute value for its own plan, while the `SQLMetric` is shared by
   * every native plan that a task runs over this tree, such as one plan per parent partition
   * under a coalesce. Each plan works on its own copy of the tree (see [[newInstance]]), and the
   * metric grows by the increase since that copy's last report, so plans that run one after
   * another in a task add up. A value below an earlier report adds nothing and the last reported
   * value keeps the higher one; recording the lower value would count the recovery a second time.
   * Gauges such as peak memory keep the maximum across the task's plans instead.
   *
   * @param metricName
   *   the name of the metric at native operator.
   * @param v
   *   the absolute value native code reports for this plan.
   */
  def set(metricName: String, v: Long): Unit = {
    metrics.get(metricName) match {
      case Some(metric) if CometMetricNode.gaugeMetricNames.contains(metricName) =>
        metric.set(math.max(metric.value, v))
      case Some(metric) =>
        val last = lastReported.getOrElse(metricName, 0L)
        metric.add(math.max(0L, v - last))
        lastReported.update(metricName, math.max(last, v))
      case None =>
        // no-op
        logDebug(s"Non-existing metric: $metricName. Ignored")
    }
  }

  private def set_all(metricNode: Metric.NativeMetricNode): Unit = {
    metricNode.getMetricsMap.forEach((name, value) => {
      set(name, value)
    })
    metricNode.getChildrenList.asScala.zip(children).foreach { case (child, childNode) =>
      childNode.set_all(child)
    }
  }

  // Called via JNI from `comet_metric_node.rs`
  def set_all_from_bytes(bytes: Array[Byte]): Unit = {
    val metricNode = Metric.NativeMetricNode.parseFrom(bytes)
    set_all(metricNode)
    CometMetricNode.reportOnPublish()
  }
}

object CometMetricNode {

  private val aggregateMetricNames =
    Set("spill_count", "spilled_bytes", "spilled_rows", "peak_mem_used")

  // High-water marks that native code reports, which [[CometMetricNode.set]] keeps the maximum
  // of rather than adding up. A gauge missing here would be summed across the native plans that
  // one task runs.
  private val gaugeMetricNames = Set("peak_mem_used", "build_mem_used")

  // The value each accumulator had when a reporting listener last claimed it for the task.
  private type ClaimedValues = IdentityHashMap[SQLMetric, java.lang.Long]

  private case class SeenMetrics(
      disk: ClaimedValues,
      memory: ClaimedValues,
      scanInput: ClaimedValues) {
    // Reports to run each time native code publishes metrics on the task thread. A body field,
    // so it takes no part in equality.
    var onPublish: List[() => Unit] = Nil
  }

  // Per running task attempt: the accumulators already claimed by a reporting listener, one
  // identity map per reported task metric (see reportSpillMetrics and reportScanInputMetrics).
  // The first registration installs a cleanup listener ahead of every reporting listener, so it
  // runs last (reverse registration order) and removes the entry.
  private val seenMetricsByTask = new ConcurrentHashMap[Long, SeenMetrics]()

  private def taskSeenMetrics(ctx: TaskContext): SeenMetrics = {
    val attemptId = ctx.taskAttemptId()
    val existing = seenMetricsByTask.get(attemptId)
    if (existing != null) {
      existing
    } else {
      // The task thread is the only registrant for its attempt id, so there is no put race.
      val created =
        SeenMetrics(new IdentityHashMap(), new IdentityHashMap(), new IdentityHashMap())
      seenMetricsByTask.put(attemptId, created)
      ctx.addTaskCompletionListener[Unit](_ => {
        val _ = seenMetricsByTask.remove(attemptId)
      })
      created
    }
  }

  /** Runs the running task's publish reports. Native code publishes on the task thread. */
  private def reportOnPublish(): Unit = {
    val ctx = TaskContext.get()
    val reports = if (ctx == null) null else seenMetricsByTask.get(ctx.taskAttemptId())
    if (reports != null) {
      reports.onPublish.foreach(report => report())
    }
  }

  /**
   * What the metric has gained since it was last claimed for a task, all of it the first time, so
   * a report that runs while the task runs and again when it completes counts it once.
   */
  private def claimMetricValue(metric: SQLMetric, claimedValues: ClaimedValues): Long = {
    val value = math.max(metric.value, 0L)
    val previous = claimedValues.get(metric)
    val claimed = if (previous == null) 0L else previous.longValue
    if (value > claimed) {
      claimedValues.put(metric, value)
      value - claimed
    } else {
      0L
    }
  }

  /**
   * The baseline SQL metrics for DataFusion `BaselineMetrics`.
   */
  def baselineMetrics(sc: SparkContext): Map[String, SQLMetric] = {
    Map(
      "output_rows" -> SQLMetrics.createMetric(sc, "number of output rows"),
      "elapsed_compute" -> SQLMetrics.createNanoTimingMetric(
        sc,
        "total time (in ms) spent in this operator"))
  }

  def rollupMetrics(sc: SparkContext): Map[String, SQLMetric] = {
    Map(
      "rollup_tasks" -> SQLMetrics.createMetric(sc, "hierarchical rollup executions"),
      "rollup_deferred_columns" -> SQLMetrics.createMetric(
        sc,
        "deferred string keys across tasks"),
      "rollup_deferred_rows" -> SQLMetrics.createMetric(sc, "matches carrying encoded strings"),
      "rollup_decoded_rows" -> SQLMetrics.createMetric(sc, "matches decoding string keys"),
      "rollup_pruned_rows" -> SQLMetrics.createMetric(
        sc,
        "input rows used only for the grand total"),
      "rollup_proofs" -> SQLMetrics.createMetric(sc, "tasks proving the ordered limit"),
      "rollup_witness_rows" -> SQLMetrics.createMetric(sc, "rows checked for distinct groups"),
      "rollup_side_states" -> SQLMetrics.createMetric(sc, "additional grand totals"),
      "rollup_input_rows" -> SQLMetrics.createMetric(sc, "rows entering the rollup"),
      "rollup_merge_rows" -> SQLMetrics.createMetric(sc, "child states merged into subtotals"),
      "rollup_flushes" -> SQLMetrics.createMetric(sc, "rollup flushes before end of input"),
      "rollup_compact_ns" -> SQLMetrics.createNanoTimingMetric(sc, "time copying rollup output"),
      "rollup_compact_rows" -> SQLMetrics.createMetric(sc, "rollup rows copied"),
      "rollup_compact_bytes" -> SQLMetrics.createMetric(sc, "rollup payload bytes copied"),
      "rollup_slice_rows" -> SQLMetrics.createMetric(sc, "rollup rows sliced"),
      "rollup_fallbacks" -> SQLMetrics.createMetric(sc, "rollups resuming ordered aggregation"))
  }

  def aggregateMetrics(sc: SparkContext): Map[String, SQLMetric] = {
    Map(
      "skipped_aggregation_rows" -> SQLMetrics.createMetric(
        sc,
        "rows bypassing partial aggregation"),
      "spill_count" -> SQLMetrics.createMetric(sc, "number of spills"),
      "spilled_bytes" -> SQLMetrics.createSizeMetric(sc, "total spilled bytes"),
      "spilled_rows" -> SQLMetrics.createMetric(sc, "number of spilled rows"),
      "peak_mem_used" -> SQLMetrics.createSizeMetric(sc, "peak native aggregate memory"))
  }

  /**
   * Base SQL Metrics for ScanExec and BatchScanExec These are needed for various Spark systems to
   * function properly, and are calculated on the general iterator created by the scan operator,
   * regardless of which scan implementation is used.
   */
  def baseScanMetrics(sc: SparkContext): Map[String, SQLMetric] = {
    Map(
      "numOutputRows" -> SQLMetrics.createMetric(sc, "number of output rows"),
      "scanTime" -> SQLMetrics.createNanoTimingMetric(sc, "scan time"))
  }

  /**
   * Metrics specific to Parquet format in scan operators. This provides some statistics about the
   * read files, as well as some meta filtering occuring. These metrics are independent of the
   * native reader metrics.
   */
  def parquetScanMetrics(sc: SparkContext): Map[String, SQLMetric] = {
    Map(
      "ParquetRowGroups" -> SQLMetrics.createMetric(sc, "num of Parquet row groups read"),
      "ParquetNativeDecodeTime" -> SQLMetrics.createNanoTimingMetric(
        sc,
        "time spent in Parquet native decoding"),
      "ParquetNativeLoadTime" -> SQLMetrics.createNanoTimingMetric(
        sc,
        "time spent in loading Parquet native vectors"),
      "ParquetLoadRowGroupTime" -> SQLMetrics.createNanoTimingMetric(
        sc,
        "time spent in loading Parquet row groups"),
      "ParquetInputFileReadTime" -> SQLMetrics.createNanoTimingMetric(
        sc,
        "time spent in reading Parquet file from storage"),
      "ParquetInputFileReadSize" -> SQLMetrics.createSizeMetric(
        sc,
        "read size when reading Parquet file from storage (MB)"),
      "ParquetInputFileReadThroughput" -> SQLMetrics.createAverageMetric(
        sc,
        "read throughput when reading Parquet file from storage (MB/sec)"))
  }

  /**
   * SQL Metrics from the native Datafusion reader.
   */
  def nativeScanMetrics(sc: SparkContext): Map[String, SQLMetric] = {
    Map(
      "output_rows" -> SQLMetrics.createMetric(sc, "number of output rows"),
      "time_elapsed_opening" ->
        SQLMetrics.createNanoTimingMetric(sc, "Wall clock time elapsed for file opening"),
      "time_elapsed_scanning_until_data" ->
        SQLMetrics.createNanoTimingMetric(
          sc,
          "Wall clock time elapsed for file scanning + " +
            "first record batch of decompression + decoding"),
      "time_elapsed_scanning_total" ->
        SQLMetrics.createNanoTimingMetric(
          sc,
          "Total elapsed wall clock time for scanning " +
            "+ record batch decompression / decoding"),
      "time_elapsed_processing" ->
        SQLMetrics.createNanoTimingMetric(
          sc,
          "Wall clock time elapsed for data decompression + decoding"),
      "file_open_errors" ->
        SQLMetrics.createMetric(sc, "Count of errors opening file"),
      "file_scan_errors" ->
        SQLMetrics.createMetric(sc, "Count of errors scanning file"),
      "predicate_evaluation_errors" ->
        SQLMetrics.createMetric(sc, "Number of times the predicate could not be evaluated"),
      "num_predicate_creation_errors" ->
        SQLMetrics.createMetric(sc, "Number of errors building file-level predicate"),
      "files_ranges_pruned_statistics" ->
        SQLMetrics.createMetric(
          sc,
          "Number of file ranges pruned by partition or file level statistics"),
      "files_ranges_matched_statistics" ->
        SQLMetrics.createMetric(
          sc,
          "Number of file ranges matched by partition or file level statistics (not pruned)"),
      "row_groups_matched_bloom_filter" ->
        SQLMetrics.createMetric(
          sc,
          "Number of row groups whose bloom filters were checked and matched (not pruned)"),
      "row_groups_pruned_bloom_filter" ->
        SQLMetrics.createMetric(sc, "Number of row groups pruned by bloom filters"),
      "row_groups_matched_statistics" ->
        SQLMetrics.createMetric(
          sc,
          "Number of row groups whose statistics were checked and matched (not pruned)"),
      "row_groups_pruned_statistics" ->
        SQLMetrics.createMetric(sc, "Number of row groups pruned by statistics"),
      "row_groups_pruned_dynamic_filter" ->
        SQLMetrics.createMetric(sc, "Number of row groups pruned by live runtime filters"),
      "limit_pruned_row_groups" ->
        SQLMetrics.createMetric(sc, "Number of row groups pruned due to limit pruning"),
      "limit_matched_row_groups" ->
        SQLMetrics.createMetric(sc, "Number of row groups matched by limit pruning (not pruned)"),
      "bytes_scanned" ->
        SQLMetrics.createSizeMetric(sc, "Number of bytes scanned"),
      "scan_io_data_bytes" ->
        SQLMetrics.createSizeMetric(
          sc,
          "Projected Parquet data-page bytes returned to the reader"),
      "scan_io_metadata_bytes" ->
        SQLMetrics.createSizeMetric(
          sc,
          "Footer-prefetch, page-index, and Bloom-filter bytes returned to the reader"),
      "scan_io_footer_reads" ->
        SQLMetrics.createMetric(sc, "Number of Parquet footer payloads read from storage"),
      "scan_io_footer_bytes" ->
        SQLMetrics.createSizeMetric(sc, "Serialized Parquet footer payload bytes read"),
      "scan_io_object_store_get_calls" ->
        SQLMetrics.createMetric(sc, "ObjectStore GET operations after range coalescing"),
      "scan_io_http_observed_gets" ->
        SQLMetrics.createMetric(sc, "S3 GETs observed by the HTTP connector"),
      "scan_io_http_retries" ->
        SQLMetrics.createMetric(sc, "S3 GET HTTP attempts after the first attempt"),
      "scan_io_object_store_get_requested_bytes" ->
        SQLMetrics.createSizeMetric(sc, "ObjectStore GET range bytes after range coalescing"),
      "scan_io_object_store_response_bytes_read" ->
        SQLMetrics.createSizeMetric(
          sc,
          "ObjectStore response bytes consumed after range coalescing"),
      "scan_io_metadata_cache_hits" ->
        SQLMetrics.createMetric(sc, "Metadata loads served without storage I/O"),
      "scan_io_metadata_cache_misses" ->
        SQLMetrics.createMetric(sc, "Metadata loads requiring storage I/O"),
      "scan_io_metadata_prefetches" ->
        SQLMetrics.createMetric(
          sc,
          "Metadata loads read from storage ahead of the file's open and used by it"),
      "pushdown_rows_pruned" ->
        SQLMetrics.createMetric(sc, "Rows filtered out by predicates pushed into parquet scan"),
      "pushdown_rows_matched" ->
        SQLMetrics.createMetric(sc, "Rows passed predicates pushed into parquet scan"),
      "row_pushdown_eval_time" ->
        SQLMetrics.createNanoTimingMetric(sc, "Time spent evaluating row-level pushdown filters"),
      "statistics_eval_time" ->
        SQLMetrics.createNanoTimingMetric(
          sc,
          "Time spent evaluating row group-level statistics filters"),
      "bloom_filter_eval_time" ->
        SQLMetrics.createNanoTimingMetric(sc, "Time spent evaluating row group Bloom Filters"),
      "page_index_rows_pruned" ->
        SQLMetrics.createMetric(sc, "Rows filtered out by parquet page index"),
      "page_index_rows_matched" ->
        SQLMetrics.createMetric(sc, "Rows passed through the parquet page index"),
      "page_index_pages_pruned" ->
        SQLMetrics.createMetric(sc, "Pages filtered out by parquet page index"),
      "page_index_pages_matched" ->
        SQLMetrics.createMetric(sc, "Pages passed through the parquet page index"),
      "page_index_eval_time" ->
        SQLMetrics.createNanoTimingMetric(sc, "Time spent evaluating parquet page index filters"),
      "metadata_load_time" ->
        SQLMetrics.createNanoTimingMetric(
          sc,
          "Total time spent reading and parsing metadata from the footer"),
      "predicate_cache_inner_records" ->
        SQLMetrics.createMetric(
          sc,
          "Predicate cache: rows physically read and decoded from the Parquet file " +
            "(cache misses)"),
      "predicate_cache_records" ->
        SQLMetrics.createMetric(
          sc,
          "Predicate cache: records read from the cache (reused after predicate evaluation)"),
      "scan_efficiency_ratio_total" ->
        SQLMetrics.createSizeMetric(
          sc,
          "Total file size, denominator of scan_efficiency_ratio = bytes_scanned " +
            "/ total_file_size"))
  }

  /**
   * SQL Metrics for DataFusion joins that use the BuildProbeJoinMetrics shape (HashJoinExec and
   * NestedLoopJoinExec).
   */
  def joinMetrics(sc: SparkContext): Map[String, SQLMetric] = {
    Map(
      "build_time" ->
        SQLMetrics.createNanoTimingMetric(sc, "Total time for collecting build-side of join"),
      "build_input_batches" ->
        SQLMetrics.createMetric(sc, "Number of batches consumed by build-side"),
      "build_input_rows" ->
        SQLMetrics.createMetric(sc, "Number of rows consumed by build-side"),
      "build_mem_used" ->
        SQLMetrics.createSizeMetric(sc, "Memory used by build-side"),
      "input_batches" ->
        SQLMetrics.createMetric(sc, "Number of batches consumed by probe-side"),
      "input_rows" ->
        SQLMetrics.createMetric(sc, "Number of rows consumed by probe-side"),
      "output_batches" -> SQLMetrics.createMetric(sc, "Number of batches produced"),
      "output_rows" -> SQLMetrics.createMetric(sc, "Number of rows produced"),
      "join_time" -> SQLMetrics.createNanoTimingMetric(sc, "Total time for joining"))
  }

  /** SQL metrics of a shuffled hash join that spills its build side when it does not fit. */
  def hashJoinSpillMetrics(sc: SparkContext): Map[String, SQLMetric] = {
    Map(
      "spill_count" -> SQLMetrics.createMetric(sc, "Count of spill files"),
      "spilled_bytes" -> SQLMetrics.createSizeMetric(sc, "Total spilled bytes"),
      "spilled_rows" -> SQLMetrics.createMetric(sc, "Total spilled rows"),
      "spilled_buckets" ->
        SQLMetrics.createMetric(sc, "Number of build-side buckets spilled to disk"),
      "split_buckets" ->
        SQLMetrics.createMetric(sc, "Number of spilled buckets split again to fit"),
      "chunked_buckets" ->
        SQLMetrics.createMetric(sc, "Number of spilled buckets joined in chunks"),
      "chunk_replays" ->
        SQLMetrics.createMetric(sc, "Number of reads of a chunked bucket's probe rows"),
      "chunk_replay_bytes" ->
        SQLMetrics.createSizeMetric(sc, "Probe bytes read again for chunked buckets"),
      "bloom_filtered_rows" ->
        SQLMetrics.createMetric(sc, "Number of probe rows of spilled buckets kept off disk"),
      "sort_merge_joins" ->
        SQLMetrics.createMetric(sc, "Number of joins run as sort-merge joins instead"),
      "budget_overflow_bytes" ->
        SQLMetrics.createSizeMetric(sc, "Memory reserved beyond the join's own estimate"))
  }

  /** Join runtime filtering and reader attachment. These never replace join or scan metrics. */
  def joinDynamicFilterMetrics(sc: SparkContext): Map[String, SQLMetric] = {
    Map(
      "dynamic_filter_join_rows_evaluated" ->
        SQLMetrics.createMetric(sc, "Probe rows evaluated by the join runtime filter"),
      "dynamic_filter_join_rows_pruned" ->
        SQLMetrics.createMetric(sc, "Probe rows rejected before the hash probe"),
      "dynamic_filter_join_rows_bypassed" ->
        SQLMetrics.createMetric(sc, "Probe rows bypassing an inactive join runtime filter"),
      "dynamic_filter_join_eval_time" ->
        SQLMetrics.createNanoTimingMetric(sc, "Time evaluating the join runtime filter"),
      "dynamic_filter_join_filters_attached" ->
        SQLMetrics.createMetric(sc, "Join runtime filters attached to native readers"),
      "dynamic_filter_join_filters_skipped" ->
        SQLMetrics.createMetric(sc, "Join runtime filters not eligible for native readers"),
      "dynamic_filter_early_rows_evaluated" ->
        SQLMetrics.createMetric(sc, "Rows evaluated before an intermediate join"),
      "dynamic_filter_early_rows_pruned" ->
        SQLMetrics.createMetric(sc, "Rows rejected before an intermediate join"),
      "dynamic_filter_early_rows_bypassed" ->
        SQLMetrics.createMetric(sc, "Rows bypassing inactive or unselective early filtering"),
      "dynamic_filter_early_eval_time" ->
        SQLMetrics.createNanoTimingMetric(sc, "Time evaluating the early join runtime filter"))
  }

  /**
   * SQL Metrics for DataFusion SortMergeJoin
   */
  def sortMergeJoinMetrics(sc: SparkContext): Map[String, SQLMetric] = {
    Map(
      "peak_mem_used" ->
        SQLMetrics.createSizeMetric(sc, "Memory used by build-side"),
      "input_batches" ->
        SQLMetrics.createMetric(sc, "Number of batches consumed by probe-side"),
      "input_rows" ->
        SQLMetrics.createMetric(sc, "Number of rows consumed by probe-side"),
      "output_batches" -> SQLMetrics.createMetric(sc, "Number of batches produced"),
      "output_rows" -> SQLMetrics.createMetric(sc, "Number of rows produced"),
      "join_time" -> SQLMetrics.createNanoTimingMetric(sc, "Total time for joining"),
      "spill_count" -> SQLMetrics.createMetric(sc, "Count of spills"),
      "spilled_bytes" -> SQLMetrics.createSizeMetric(sc, "Total spilled bytes"),
      "spilled_rows" -> SQLMetrics.createMetric(sc, "Total spilled rows"))
  }

  def rightKeyReductionMetrics(sc: SparkContext): Map[String, SQLMetric] = {
    Map(
      "right_key_reduction_input_rows" ->
        SQLMetrics.createMetric(sc, "Rows entering right-side key reduction"),
      "right_key_reduction_output_rows" ->
        SQLMetrics.createMetric(sc, "Rows leaving right-side key reduction"),
      "right_key_reduction_bypass_rows" ->
        SQLMetrics.createMetric(sc, "Rows bypassing right-side key reduction"),
      "right_key_reduction_time" ->
        SQLMetrics.createNanoTimingMetric(sc, "Time reducing right-side keys"))
  }

  def shuffleMetrics(sc: SparkContext): Map[String, SQLMetric] = {
    Map(
      "elapsed_compute" -> SQLMetrics.createNanoTimingMetric(sc, "native shuffle writer time"),
      "repart_time" -> SQLMetrics.createNanoTimingMetric(sc, "repartition time"),
      "interleave_time" -> SQLMetrics.createNanoTimingMetric(sc, "partition interleaving time"),
      "encode_time" -> SQLMetrics.createNanoTimingMetric(sc, "encoding and compression time"),
      "decode_time" -> SQLMetrics.createNanoTimingMetric(sc, "decoding and decompression time"),
      "spill_count" -> SQLMetrics.createMetric(sc, "number of spills"),
      "spilled_bytes" -> SQLMetrics.createSizeMetric(sc, "disk spilled bytes"),
      "memory_spilled_bytes" -> SQLMetrics.createSizeMetric(sc, "memory spilled bytes"),
      "input_batches" -> SQLMetrics.createMetric(sc, "number of input batches"))
  }

  /**
   * Creates a [[CometMetricNode]] from a [[CometPlan]].
   *
   * The `metrics` access on foreign (non-Comet) nodes is guarded against the one way it can fail:
   * forcing an unmaterialised `metrics` lazy val on a node whose `@transient session` is `null`
   * NPEs inside `SQLMetrics.createMetric(sparkContext, ...)`. That happens for a JVM-side exec
   * constructed off the planning thread (e.g. `AQEShuffleReadExec` built by AQE's
   * stage-finalisation rules when `SparkSession.getActiveSession` was `None`). It must NOT be
   * pre-checked via `session`: this method also runs inside task closures on executors, where
   * `session` is always `null` after deserialisation but `metrics` was materialised on the driver
   * and shipped with the plan. Comet operators are exempt from the guard -- they reach here on
   * the driver with a live session or on executors with `metrics` already materialised, so a
   * genuine NPE inside a Comet operator's metric construction still fails loudly instead of
   * silently reporting nothing. A foreign node whose metrics are unreachable contributes an empty
   * map, but its subtree is still walked so every other operator keeps reporting.
   */
  def fromCometPlan(cometPlan: SparkPlan): CometMetricNode = {
    val nodeMetrics = cometPlan match {
      case _: CometPlan => cometPlan.metrics
      case _ =>
        try cometPlan.metrics
        catch { case _: NullPointerException => Map.empty[String, SQLMetric] }
    }
    CometMetricNode(nodeMetrics, cometPlan.children.map(fromCometPlan))
  }

  /**
   * Creates a [[CometMetricNode]] from a map of [[SQLMetric]].
   */
  def apply(metrics: Map[String, SQLMetric]): CometMetricNode = {
    CometMetricNode(metrics, Nil)
  }
}
