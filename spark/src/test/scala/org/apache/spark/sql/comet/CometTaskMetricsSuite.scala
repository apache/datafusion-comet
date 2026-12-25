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

import java.io.File

import scala.collection.mutable

import org.apache.spark.{SparkConf, SparkContext, SparkEnv, Success, TaskContext}
import org.apache.spark.memory.{TaskMemoryManager, TestMemoryManager}
import org.apache.spark.scheduler.SparkListener
import org.apache.spark.scheduler.SparkListenerJobStart
import org.apache.spark.scheduler.SparkListenerTaskEnd
import org.apache.spark.shuffle.comet.CometShuffleMemoryAllocator
import org.apache.spark.shuffle.sort.CometShuffleExternalSorter
import org.apache.spark.sql.CometTestBase
import org.apache.spark.sql.catalyst.expressions.UnsafeRow
import org.apache.spark.sql.comet.execution.shuffle.CometBypassMergeSortShuffleHandle
import org.apache.spark.sql.comet.execution.shuffle.CometColumnarShuffle
import org.apache.spark.sql.comet.execution.shuffle.CometNativeShuffle
import org.apache.spark.sql.comet.execution.shuffle.CometShuffleExchangeExec
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.exchange.ShuffleExchangeLike
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{IntegerType, StructType}
import org.apache.spark.unsafe.Platform

import org.apache.comet.CometConf
import org.apache.comet.CometSparkSessionExtensions.{isSpark40Plus, isSpark41Plus}
import org.apache.comet.serde.{Metric, OperatorOuterClass}

class CometTaskMetricsSuite extends CometTestBase with AdaptiveSparkPlanHelper {

  override protected def sparkConf: SparkConf = {
    super.sparkConf.set("spark.ui.enabled", "true")
  }

  import testImplicits._

  test("spill metric tree counts nested shared accumulators once") {
    def metric(name: String, value: Long): SQLMetric = {
      val sqlMetric = new SQLMetric(name)
      sqlMetric.set(value)
      sqlMetric
    }

    val writerDisk = metric("writerDisk", 5L)
    val writerMemory = metric("writerMemory", 3L)
    val childDisk = metric("childDisk", 7L)
    val nestedDisk = metric("nestedDisk", 11L)
    val sharedDisk = metric("sharedDisk", 13L)
    val sharedMemory = metric("sharedMemory", 17L)
    val metricTree = CometMetricNode(
      Map("spilled_bytes" -> writerDisk, "memory_spilled_bytes" -> writerMemory),
      Seq(
        CometMetricNode(
          Map("spilled_bytes" -> childDisk),
          Seq(
            CometMetricNode(
              Map("spilled_bytes" -> nestedDisk, "memory_spilled_bytes" -> sharedMemory)))),
        CometMetricNode(
          Map("spilled_bytes" -> sharedDisk, "memory_spilled_bytes" -> sharedMemory),
          Seq(CometMetricNode(Map("spilled_bytes" -> sharedDisk))))))

    assert(metricTree.sumMetricValues("spilled_bytes") == 36L)
    assert(metricTree.sumMetricValues("memory_spilled_bytes") == 20L)
  }

  test("overlapping spill trees registered on one task count each accumulator once") {
    val nestedDisk = new SQLMetric("nestedDisk")
    val nestedMemory = new SQLMetric("nestedMemory")
    val outerDisk = new SQLMetric("outerDisk")
    val siblingDisk = new SQLMetric("siblingDisk")
    // An unset size metric keeps its -1 initial value and must count as zero.
    val unsetDisk = new SQLMetric("unsetDisk", -1L)
    val nestedTree =
      CometMetricNode(Map("spilled_bytes" -> nestedDisk, "memory_spilled_bytes" -> nestedMemory))
    // fromCometPlan produces this shape when an outer native block consumes a nested block
    // through a union/coalesce input boundary: the outer tree contains the nested tree.
    val outerTree = CometMetricNode(
      Map("spilled_bytes" -> outerDisk),
      Seq(nestedTree, CometMetricNode(Map("spilled_bytes" -> unsetDisk))))
    val siblingTree = CometMetricNode(Map("spilled_bytes" -> siblingDisk))

    // Reusing the same trees across both attempts verifies the shared per-task seen-set is
    // discarded once a task completes; the failure attempt verifies failed tasks still report.
    Seq(None, Some(new IllegalStateException("failed native stage"))).foreach { failure =>
      val ctx = TaskContext.empty()
      // Matches execution order: the outer block registers before resolving its inputs, which
      // then register their own trees. The nested tree registers twice, like a coalesced
      // partition computed once per parent partition.
      outerTree.reportSpillMetrics(ctx)
      nestedTree.reportSpillMetrics(ctx)
      nestedTree.reportSpillMetrics(ctx)
      siblingTree.reportSpillMetrics(ctx)
      // Registered last so it runs first, like native iterators publishing final metric values
      // as they close at task completion.
      ctx.addTaskCompletionListener[Unit] { _ =>
        outerDisk.set(5L)
        nestedDisk.set(7L)
        nestedMemory.set(11L)
        siblingDisk.set(13L)
      }
      ctx.markTaskCompleted(failure)

      // nestedDisk is claimed once even though three registered trees contain it, while the
      // disjoint sibling tree still reports.
      assert(ctx.taskMetrics.diskBytesSpilled == 25L)
      assert(ctx.taskMetrics.memoryBytesSpilled == 11L)
    }
  }

  test("native metric updates from plan instances run in one task add up") {
    val bytes = new SQLMetric("size", -1L)
    val rows = new SQLMetric("sum")
    val peakMemory = new SQLMetric("size", -1L)
    val childRows = new SQLMetric("sum")
    // Every instance of the tree updates these accumulators, like the parent partitions a
    // coalesce computes one after another in a single task.
    val tree = CometMetricNode(
      Map("bytes_scanned" -> bytes, "output_rows" -> rows, "peak_mem_used" -> peakMemory),
      Seq(CometMetricNode(Map("output_rows" -> childRows))))

    // Native code reports absolute values for its own plan, several times while it runs.
    def report(instance: CometMetricNode, b: Long, r: Long, peak: Long, child: Long): Unit =
      instance.set_all_from_bytes(
        nativeMetricUpdate(
          Map("bytes_scanned" -> b, "output_rows" -> r, "peak_mem_used" -> peak),
          nativeMetricUpdate(Map("output_rows" -> child))).toByteArray)
    def values: (Long, Long, Long, Long) =
      (bytes.value, rows.value, peakMemory.value, childRows.value)

    val first = tree.newInstance()
    report(first, 100L, 10L, 5L, 7L)
    report(first, 250L, 20L, 8L, 9L)
    assert(values == ((250L, 20L, 8L, 9L)))

    // Counters add to what the first instance reported, and peak memory keeps the maximum.
    val second = tree.newInstance()
    report(second, 100L, 10L, 3L, 4L)
    report(second, 300L, 40L, 3L, 6L)
    assert(values == ((550L, 60L, 8L, 15L)))
  }

  test("native metric updates keep a first zero and count a dip and recovery once") {
    val bytes = new SQLMetric("size", -1L)
    val rows = new SQLMetric("sum")
    val instance =
      CometMetricNode(Map("bytes_scanned" -> bytes, "output_rows" -> rows)).newInstance()
    def report(b: Long, r: Long): Unit =
      instance.set_all_from_bytes(
        nativeMetricUpdate(Map("bytes_scanned" -> b, "output_rows" -> r)).toByteArray)

    // A size metric starts at -1 (unset); a reported zero marks it as set.
    report(0L, 0L)
    assert(bytes.value == 0L && !bytes.isZero)

    report(100L, 50L)
    report(80L, 40L)
    report(120L, 60L)
    assert(bytes.value == 120L)
    assert(rows.value == 60L)
  }

  // The unit tests below build their contexts with TaskContext.empty(), which always carries
  // task attempt id 0, so they share one per-task registry entry. Each test must reach
  // markTaskCompleted so the cleanup listener discards that entry before the next test claims.
  test("scan input metrics add to the task once per accumulator and keep existing values") {
    val nestedBytes = new SQLMetric("nestedBytes", -1L)
    val nestedRows = new SQLMetric("nestedRows")
    val nestedPruned = new SQLMetric("nestedPruned")
    val siblingBytes = new SQLMetric("siblingBytes", -1L)
    val siblingRows = new SQLMetric("siblingRows")
    val nestedScan = CometMetricNode(
      Map(
        "bytes_scanned" -> nestedBytes,
        "output_rows" -> nestedRows,
        "pushdown_rows_pruned" -> nestedPruned))
    // An operator above the scans contributes output_rows of its own, which is not input.
    val outerRows = new SQLMetric("outerRows")
    outerRows.set(99L)
    val outerTree = CometMetricNode(
      Map("output_rows" -> outerRows),
      Seq(
        nestedScan,
        CometMetricNode(Map("bytes_scanned" -> siblingBytes, "output_rows" -> siblingRows))))

    Seq(None, Some(new IllegalStateException("failed native stage"))).foreach { failure =>
      val ctx = TaskContext.empty()
      // A fallback Spark scan in the same task accumulated its own input before Comet reports.
      ctx.taskMetrics.inputMetrics.incBytesRead(1000L)
      ctx.taskMetrics.inputMetrics.incRecordsRead(3L)
      // The outer block registers before its inputs, and the nested scan registers twice like
      // a coalesced partition computed once per parent partition.
      outerTree.reportScanInputMetrics(ctx)
      nestedScan.reportScanInputMetrics(ctx)
      nestedScan.reportScanInputMetrics(ctx)
      // Registered last so it runs first, like native iterators publishing final metric values
      // as they close at task completion.
      ctx.addTaskCompletionListener[Unit] { _ =>
        nestedBytes.set(100L)
        nestedRows.set(10L)
        nestedPruned.set(5L)
        siblingBytes.set(50L)
        siblingRows.set(7L)
      }
      ctx.markTaskCompleted(failure)

      assert(ctx.taskMetrics.inputMetrics.bytesRead == 1150L)
      assert(ctx.taskMetrics.inputMetrics.recordsRead == 25L)
    }
  }

  test("scan input metrics registered before the iterator see its final values") {
    val bytes = new SQLMetric("bytes", -1L)
    val rows = new SQLMetric("rows")
    val scan = CometMetricNode(Map("bytes_scanned" -> bytes, "output_rows" -> rows))

    val ctx = TaskContext.empty()
    scan.reportScanInputMetrics(ctx)
    // The iterator's close publishes the final values at task completion, after a polling
    // block with a JVM input has left them stale, and runs before the report registered ahead.
    ctx.addTaskCompletionListener[Unit] { _ =>
      bytes.set(64L)
      rows.set(8L)
    }
    ctx.markTaskCompleted(None)

    assert(ctx.taskMetrics.inputMetrics.bytesRead == 64L)
    assert(ctx.taskMetrics.inputMetrics.recordsRead == 8L)
  }

  test("scan input metrics report nothing for scans that never ran") {
    val scan = CometMetricNode(
      Map("bytes_scanned" -> new SQLMetric("bytes", -1L), "output_rows" -> new SQLMetric("rows")))
    val ctx = TaskContext.empty()
    ctx.taskMetrics.inputMetrics.incBytesRead(42L)
    scan.reportScanInputMetrics(ctx)
    ctx.markTaskCompleted(None)

    // An unset size metric keeps its -1 initial value and must not subtract from the task.
    assert(ctx.taskMetrics.inputMetrics.bytesRead == 42L)
    assert(ctx.taskMetrics.inputMetrics.recordsRead == 0L)
  }

  test("scan input metrics reported while the task runs are not counted again at completion") {
    val bytes = new SQLMetric("bytes", -1L)
    val rows = new SQLMetric("rows")
    val scan = CometMetricNode(Map("bytes_scanned" -> bytes, "output_rows" -> rows))
    // Native code publishes to the iterator's own instance of the tree, on the task thread.
    val instance = scan.newInstance()
    def publish(b: Long, r: Long): Unit =
      instance.set_all_from_bytes(
        nativeMetricUpdate(Map("bytes_scanned" -> b, "output_rows" -> r)).toByteArray)

    val ctx = TaskContext.empty()
    TaskContext.setTaskContext(ctx)
    val whileRunning =
      try {
        scan.reportScanInputMetricsWhileRunning(ctx)
        publish(64L, 8L)
        // The iterator's close publishes the final values at task completion, before the report.
        ctx.addTaskCompletionListener[Unit](_ => publish(100L, 10L))
        (ctx.taskMetrics.inputMetrics.bytesRead, ctx.taskMetrics.inputMetrics.recordsRead)
      } finally {
        ctx.markTaskCompleted(None)
        TaskContext.unset()
      }

    assert(whileRunning == ((64L, 8L)))
    assert(ctx.taskMetrics.inputMetrics.bytesRead == 100L)
    assert(ctx.taskMetrics.inputMetrics.recordsRead == 10L)
  }

  test("native sort in a non-shuffle stage reports task-level disk spill metrics") {
    val expectedRecords = 20000L
    val compressibleValue = "non-shuffle-sort-spill-metrics-" * 8
    withTempPath { path =>
      // A single input partition keeps all rows in one task so its sort outgrows the tiny
      // memory pool below and must spill.
      spark
        .createDataFrame((0 until expectedRecords.toInt).map(index => (index, compressibleValue)))
        .coalesce(1)
        .write
        .parquet(path.getAbsolutePath)

      withParquetTable(path.getAbsolutePath, "tbl") {
        withSQLConf(
          CometConf.COMET_BATCH_SIZE.key -> "1024",
          CometConf.COMET_OFFHEAP_MEMORY_POOL_FRACTION.key -> "0.002",
          CometConf.COMET_RESPECT_DATAFUSION_CONFIGS.key -> "true",
          "spark.comet.datafusion.execution.spill_compression" -> "zstd",
          "spark.comet.datafusion.execution.sort_spill_reservation_bytes" -> "65536") {
          val sorted = sql("SELECT * FROM tbl").sortWithinPartitions($"_1".desc)
          val store = spark.sparkContext.statusStore
          spark.sparkContext.listenerBus.waitUntilEmpty()
          val stagesBefore = store.stageList(null).map(_.stageId).toSet

          assert(sorted.collect().length == expectedRecords)
          spark.sparkContext.listenerBus.waitUntilEmpty()

          val plan = sorted.queryExecution.executedPlan
          assert(
            collect(plan) { case exchange: ShuffleExchangeLike => exchange }.isEmpty,
            s"Expected a shuffle-free plan so the spill happens in a result stage:\n$plan")
          val sorts = collect(plan) { case sort: CometSortExec => sort }
          assert(sorts.nonEmpty, s"Expected a native sort:\n$plan")
          val sortDiskSpilled = sorts.map(_.metrics("spilled_bytes").value).sum
          assert(sortDiskSpilled > 0L, "Native sort did not spill")
          assert(sorts.forall(!_.metrics.contains("memory_spilled_bytes")))

          val newStages = store
            .stageList(null)
            .filterNot(stage => stagesBefore.contains(stage.stageId))
          assert(newStages.nonEmpty, "No stage was recorded for the non-shuffle sort")
          assert(newStages.map(_.diskBytesSpilled).sum == sortDiskSpilled)
          // The native sort exposes no memory-spill counter, and no memory value may be
          // inferred from its disk bytes.
          assert(newStages.map(_.memoryBytesSpilled).sum == 0L)
        }
      }
    }
  }

  test("native sort combines small shuffle blocks before it spills") {
    val value = "sort-coalesce-input-" * 8
    withTempPath { path =>
      // 80 files, read as 80 scan partitions below, so the shuffle has 80 map tasks. A
      // repartition in the query would not do: Spark collapses it into the one above it.
      spark
        .createDataFrame((0 until 40000).map(index => (index, value)))
        .repartition(80)
        .write
        .parquet(path.getAbsolutePath)

      withParquetTable(path.getAbsolutePath, "tbl") {
        Seq(true, false).foreach { enabled =>
          withSQLConf(
            SQLConf.FILES_MAX_PARTITION_BYTES.key -> "1024",
            SQLConf.FILES_OPEN_COST_IN_BYTES.key -> "1",
            SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
            CometConf.COMET_BATCH_SIZE.key -> "1024",
            CometConf.COMET_OFFHEAP_MEMORY_POOL_FRACTION.key -> "0.002",
            CometConf.COMET_RESPECT_DATAFUSION_CONFIGS.key -> "true",
            "spark.comet.datafusion.execution.sort_spill_reservation_bytes" -> "65536",
            CometConf.COMET_EXEC_SORT_COALESCE_INPUT_ENABLED.key -> enabled.toString) {
            // 80 map tasks write to 2 partitions, so each sort task reads 80 blocks of about
            // 250 rows, more than the input that passes through before combining starts.
            val sorted = sql("SELECT * FROM tbl")
              .repartition(2, $"_1")
              .sortWithinPartitions($"_1".desc)
            val (_, plan) = checkSparkAnswerAndOperator(sorted)
            val sorts = collect(plan) { case sort: CometSortExec => sort }
            assert(sorts.nonEmpty, s"Expected a native sort:\n$plan")
            val spilled = sorts.map(_.metrics("spill_count").value).sum
            assert(spilled > 0L, s"The sort did not spill (enabled=$enabled):\n$plan")
            if (enabled) {
              val combined = sorts.map(_.metrics("coalesced_input_batches").value).sum
              assert(combined > 0L, s"The sort did not combine any input batches:\n$plan")
            } else {
              assert(
                sorts.forall(!_.metrics.contains("coalesced_input_batches")),
                s"The sort declared combining metrics while disabled:\n$plan")
            }
          }
        }
      }
    }
  }

  test("failed non-shuffle native stage attempts preserve disk spill metrics") {
    val failureRow = 8192
    val compressibleValue = "non-shuffle-failed-spill-metrics-" * 8

    withTempPath { path =>
      spark
        .createDataFrame((0 until failureRow + 1024).map { i =>
          (i, if (i == failureRow) 0 else 1, compressibleValue)
        })
        .coalesce(1)
        .write
        .parquet(path.getAbsolutePath)

      withParquetTable(path.getAbsolutePath, "failed_sort_tbl") {
        val failedTaskMetrics = mutable.ArrayBuffer.empty[(Long, Long)]
        val targetStageIds = mutable.HashSet.empty[Int]
        val jobGroupId =
          s"failed-native-sort-spill-metrics-${java.util.UUID.randomUUID().toString}"

        val listener = new SparkListener {
          override def onJobStart(jobStart: SparkListenerJobStart): Unit = {
            val isTargetJob = Option(jobStart.properties)
              .flatMap(props => Option(props.getProperty(SparkContext.SPARK_JOB_GROUP_ID)))
              .contains(jobGroupId)
            if (isTargetJob) {
              targetStageIds.synchronized {
                targetStageIds ++= jobStart.stageInfos.map(_.stageId)
              }
            }
          }

          override def onTaskEnd(taskEnd: SparkListenerTaskEnd): Unit = {
            val isTargetStage = targetStageIds.synchronized {
              targetStageIds.contains(taskEnd.stageId)
            }
            if (isTargetStage && taskEnd.reason != Success) {
              val taskMetrics = taskEnd.taskMetrics
              failedTaskMetrics.synchronized {
                failedTaskMetrics += ((
                  taskMetrics.memoryBytesSpilled,
                  taskMetrics.diskBytesSpilled))
              }
            }
          }
        }
        spark.sparkContext.addSparkListener(listener)

        try {
          spark.sparkContext.listenerBus.waitUntilEmpty()

          withSQLConf(
            CometConf.COMET_BATCH_SIZE.key -> "1024",
            CometConf.COMET_OFFHEAP_MEMORY_POOL_FRACTION.key -> "0.002",
            CometConf.COMET_RESPECT_DATAFUSION_CONFIGS.key -> "true",
            "spark.comet.datafusion.execution.spill_compression" -> "zstd",
            "spark.comet.datafusion.execution.sort_spill_reservation_bytes" -> "65536",
            SQLConf.ANSI_ENABLED.key -> "true") {
            // The sort consumes (and spills) its whole input before the projection above it
            // reaches the failing division, so the failed attempt has real spills to report.
            val failing = sql("SELECT * FROM failed_sort_tbl")
              .sortWithinPartitions($"_1".desc)
              .selectExpr("_1", "_1 / _2 AS quotient", "_3")
            val plan = failing.queryExecution.executedPlan
            assert(
              collect(plan) { case exchange: ShuffleExchangeLike => exchange }.isEmpty,
              s"Expected a shuffle-free plan so the failure happens in a result stage:\n$plan")
            assert(
              collect(plan) { case sort: CometSortExec => sort }.nonEmpty,
              s"Expected a native sort below the failing projection:\n$plan")
            assert(
              collect(plan) { case project: CometProjectExec => project }.nonEmpty,
              s"Expected the failing division to execute in a native project:\n$plan")

            spark.sparkContext.setJobGroup(jobGroupId, "failed native result stage spill metrics")
            try {
              val failure = intercept[Exception] {
                failing.collect()
              }
              val messages = causeChain(failure).flatMap(error => Option(error.getMessage))
              assert(
                messages.exists(message =>
                  message.contains("DIVIDE_BY_ZERO") || message.contains("Division by zero")),
                s"Expected the late-row division failure, got:\n${messages.mkString("\n")}")
            } finally {
              spark.sparkContext.clearJobGroup()
            }
          }

          spark.sparkContext.listenerBus.waitUntilEmpty()

          val metrics = failedTaskMetrics.synchronized {
            failedTaskMetrics.toSeq
          }
          assert(metrics.nonEmpty, "No failed native result task was recorded")
          assert(
            metrics.exists { case (_, diskBytesSpilled) => diskBytesSpilled > 0L },
            s"Failed result-stage attempts must preserve disk spill metrics: $metrics")
        } finally {
          spark.sparkContext.removeSparkListener(listener)
        }
      }
    }
  }

  test("JVM shuffle peak memory includes a larger earlier spill") {
    withSQLConf(CometConf.COMET_SHUFFLE_JVM_SPILL_THRESHOLD.key -> Int.MaxValue.toString) {
      val pageSize = 256L
      val initialSize = 128
      val conf = new SparkConf(false)
        .set("spark.memory.offHeap.enabled", "true")
        .set("spark.memory.offHeap.size", "10m")
      val memoryManager = new TestMemoryManager(conf)
      memoryManager.limit(10 * 1024 * 1024)
      val taskMemoryManager = new TaskMemoryManager(memoryManager, 0)
      val allocator =
        CometShuffleMemoryAllocator.getInstance(taskMemoryManager, pageSize)
      val taskContext = TaskContext.empty()
      val writeMetrics = taskContext.taskMetrics.shuffleWriteMetrics
      val sorter = new CometShuffleExternalSorter(
        allocator,
        SparkEnv.get.blockManager,
        taskContext,
        initialSize,
        2,
        conf,
        writeMetrics,
        new StructType().add("id", IntegerType))

      def insert(value: Int): Unit = {
        val bytes = new Array[Byte](4 + 16)
        Platform.putInt(bytes, Platform.BYTE_ARRAY_OFFSET.toLong, value)
        val row = new UnsafeRow(1)
        row.pointTo(bytes, (Platform.BYTE_ARRAY_OFFSET + 4).toLong, 16)
        row.setInt(0, value)
        sorter.insertRecord(bytes, Platform.BYTE_ARRAY_OFFSET.toLong, bytes.length, value % 2)
      }

      try {
        val initialMemory = allocator.getUsed
        assert(initialMemory == initialSize * 8L)

        (0 until 21).foreach(insert)
        val firstHighWater = allocator.getUsed
        sorter.spill()
        val firstSpillBytes = taskContext.taskMetrics.memoryBytesSpilled

        (21 until 26).foreach(insert)
        val secondHighWater = allocator.getUsed
        sorter.spill()
        val secondSpillBytes = taskContext.taskMetrics.memoryBytesSpilled - firstSpillBytes
        val spills = sorter.closeAndGetSpills()

        assert(firstHighWater == initialMemory + firstSpillBytes)
        assert(secondHighWater == initialMemory + secondSpillBytes)
        assert(firstHighWater > secondHighWater)
        assert(spills.length == 2)
        assert(writeMetrics.recordsWritten == 26L)
        assert(spills.map(_.file.length()).sum == taskContext.taskMetrics.diskBytesSpilled)
        assert(spills.map(_.partitionLengths.sum).sum == taskContext.taskMetrics.diskBytesSpilled)
        assert(sorter.getPeakMemoryUsedBytes() == firstHighWater)
      } finally {
        sorter.cleanupResources()
        assert(taskMemoryManager.cleanUpAllAllocatedMemory() == 0L)
      }
    }
  }

  test("native shuffle read reports SQL and task metrics") {
    val expectedRecords = 10000L
    withParquetTable((0 until expectedRecords.toInt).map(i => (i, (i + 1).toLong)), "tbl") {
      def collectShuffleReadMetrics(cometEnabled: Boolean): (Long, Long, SparkPlan) = {
        val store = spark.sparkContext.statusStore
        spark.sparkContext.listenerBus.waitUntilEmpty()
        val stagesBefore = store.stageList(null).map(_.stageId).toSet

        var plan: SparkPlan = null
        withSQLConf(CometConf.COMET_ENABLED.key -> cometEnabled.toString) {
          // Keep a native operator below the exchange so AQE uses ShuffleScan direct read.
          val shuffled =
            sql("SELECT * FROM tbl").repartition(1, $"_1").sortWithinPartitions($"_1".desc)
          assert(shuffled.collect().length == expectedRecords)
          plan = shuffled.queryExecution.executedPlan
        }

        spark.sparkContext.listenerBus.waitUntilEmpty()
        val newStages =
          store.stageList(null).filterNot(stage => stagesBefore.contains(stage.stageId))
        val shuffleWriteStages = newStages.filter(_.shuffleWriteBytes > 0L)
        assert(shuffleWriteStages.nonEmpty, "No shuffle write stage was recorded")
        assert(shuffleWriteStages.map(_.shuffleWriteRecords).sum == expectedRecords)

        val shuffleReadStages = newStages.filter(_.shuffleReadBytes > 0L)
        assert(shuffleReadStages.nonEmpty, "No shuffle read stage was recorded")
        (
          shuffleReadStages.map(_.shuffleReadBytes).sum,
          shuffleReadStages.map(_.shuffleReadRecords).sum,
          plan)
      }

      val (sparkBytes, sparkRecords, sparkPlan) =
        collectShuffleReadMetrics(cometEnabled = false)
      val (cometBytes, cometRecords, cometPlan) =
        collectShuffleReadMetrics(cometEnabled = true)

      assert(
        find(sparkPlan)(_.isInstanceOf[CometShuffleExchangeExec]).isEmpty,
        s"Expected a Spark shuffle exchange in the baseline plan:\n${sparkPlan.treeString}")

      val exchange = collectFirst(cometPlan) {
        case native: CometShuffleExchangeExec if native.shuffleType == CometNativeShuffle =>
          native
      }.getOrElse(fail("Expected a native shuffle exchange"))

      val shuffleScan = find(cometPlan) {
        case native: CometNativeExec =>
          native.serializedPlanOpt.plan.exists { bytes =>
            OperatorOuterClass.Operator.parseFrom(bytes).toString.contains("shuffle_scan")
          }
        case _ => false
      }
      assert(shuffleScan.isDefined, "native ShuffleScan direct read not found in the final plan")

      assert(exchange.metrics("recordsRead").value == expectedRecords)
      assert(
        exchange.metrics("localBytesRead").value + exchange.metrics("remoteBytesRead").value > 0L)

      assert(
        sparkRecords == expectedRecords,
        s"Spark recordsRead mismatch: metrics=$sparkRecords, expected=$expectedRecords")
      assert(
        cometRecords == sparkRecords,
        s"recordsRead mismatch: comet=$cometRecords, spark=$sparkRecords")
      assert(sparkBytes > 0L, s"Spark bytesRead should be > 0, got $sparkBytes")
      assert(cometBytes > 0L, s"Comet bytesRead should be > 0, got $cometBytes")

      // Spark and Comet use different shuffle encodings, so compare physical bytes by magnitude.
      val bytesRatio = cometBytes.toDouble / sparkBytes.toDouble
      assert(
        bytesRatio >= 0.5 && bytesRatio <= 2.0,
        s"shuffle bytesRead ratio out of range: comet=$cometBytes, " +
          s"spark=$sparkBytes, ratio=$bytesRatio")
    }
  }

  test("failed native shuffle read attempts preserve task metrics") {
    val expectedRecords = 10000L
    val failedShuffleReadMetrics = mutable.ArrayBuffer.empty[(Long, Long)]
    val targetStageIds = mutable.HashSet.empty[Int]
    val jobGroupId = s"failed-native-shuffle-read-metrics-${java.util.UUID.randomUUID().toString}"
    val listener = new SparkListener {
      override def onJobStart(jobStart: SparkListenerJobStart): Unit = {
        val isTargetJob = Option(jobStart.properties)
          .flatMap(props => Option(props.getProperty(SparkContext.SPARK_JOB_GROUP_ID)))
          .contains(jobGroupId)
        if (isTargetJob) {
          targetStageIds.synchronized {
            targetStageIds ++= jobStart.stageInfos.map(_.stageId)
          }
        }
      }

      override def onTaskEnd(taskEnd: SparkListenerTaskEnd): Unit = {
        val isTargetStage = targetStageIds.synchronized {
          targetStageIds.contains(taskEnd.stageId)
        }
        if (isTargetStage && !taskEnd.taskType.contains("ShuffleMapTask") &&
          taskEnd.reason != Success) {
          val shuffleReadMetrics = taskEnd.taskMetrics.shuffleReadMetrics
          failedShuffleReadMetrics.synchronized {
            failedShuffleReadMetrics += ((
              shuffleReadMetrics.recordsRead,
              shuffleReadMetrics.totalBytesRead))
          }
        }
      }
    }

    withParquetTable(
      (0 until expectedRecords.toInt).map(i => (i, (i + 1).toLong)),
      "failed_shuffle_read_tbl") {
      spark.sparkContext.addSparkListener(listener)
      try {
        spark.sparkContext.listenerBus.waitUntilEmpty()
        withSQLConf(
          CometConf.COMET_SHUFFLE_MODE.key -> "native",
          SQLConf.ANSI_ENABLED.key -> "true",
          SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
          val failing = sql("SELECT * FROM failed_shuffle_read_tbl")
            .repartition(1, $"_1")
            .sortWithinPartitions($"_1")
            .selectExpr("_1", "_1 / CASE WHEN _1 = 8192 THEN 0 ELSE 1 END AS quotient")

          spark.sparkContext.setJobGroup(jobGroupId, "failed native shuffle read metrics")
          try {
            val failure = intercept[Exception] {
              failing.collect()
            }
            val messages = causeChain(failure).flatMap(error => Option(error.getMessage))
            assert(
              messages.exists(message =>
                message.contains("DIVIDE_BY_ZERO") || message.contains("Division by zero")),
              s"Expected the late-row division failure, got:\n${messages.mkString("\n")}")
          } finally {
            spark.sparkContext.clearJobGroup()
          }

          val shuffleScan = find(failing.queryExecution.executedPlan) {
            case native: CometNativeExec =>
              native.serializedPlanOpt.plan.exists { bytes =>
                OperatorOuterClass.Operator.parseFrom(bytes).toString.contains("shuffle_scan")
              }
            case _ => false
          }
          assert(
            shuffleScan.isDefined,
            "native ShuffleScan direct read not found in the failed plan")
        }

        spark.sparkContext.listenerBus.waitUntilEmpty()
        val metrics = failedShuffleReadMetrics.synchronized {
          failedShuffleReadMetrics.toSeq
        }
        assert(metrics.nonEmpty, "No failed native shuffle read task was recorded")
        assert(
          metrics.exists { case (recordsRead, bytesRead) =>
            recordsRead == expectedRecords && bytesRead > 0L
          },
          s"Failed attempts must preserve native shuffle read metrics: $metrics")
      } finally {
        spark.sparkContext.removeSparkListener(listener)
      }
    }
  }

  test("native shuffle write reports separate memory and disk spill metrics") {
    val expectedRecords = 20000L
    val compressibleValue = "native-shuffle-spill-metrics-" * 8
    withParquetTable((0 until expectedRecords.toInt).map(i => (i, compressibleValue)), "tbl") {
      withSQLConf(
        CometConf.COMET_SHUFFLE_MODE.key -> "native",
        CometConf.COMET_SHUFFLE_COMPRESSION_CODEC.key -> "zstd",
        CometConf.COMET_SHUFFLE_NATIVE_MAX_BUFFER_BYTES.key -> "32k",
        SQLConf.SHUFFLE_PARTITIONS.key -> "4") {
        val shuffled = sql("SELECT * FROM tbl").repartition(4, $"_1")
        val store = spark.sparkContext.statusStore
        spark.sparkContext.listenerBus.waitUntilEmpty()
        val stagesBefore = store.stageList(null).map(_.stageId).toSet

        assert(shuffled.collect().length == expectedRecords)
        spark.sparkContext.listenerBus.waitUntilEmpty()

        val exchange = collectFirst(shuffled.queryExecution.executedPlan) {
          case native: CometShuffleExchangeExec if native.shuffleType == CometNativeShuffle =>
            native
        }.getOrElse(fail("Expected a native shuffle exchange"))
        val metrics = exchange.metrics
        assert(metrics("spilled_bytes").name.contains("disk spilled bytes"))
        assert(metrics("memory_spilled_bytes").name.contains("memory spilled bytes"))
        val sqlMemorySpilled = metrics("memory_spilled_bytes").value
        val sqlDiskSpilled = metrics("spilled_bytes").value

        assert(metrics("shuffleRecordsWritten").value == expectedRecords)
        assert(metrics("shuffleBytesWritten").value > 0L)
        assert(metrics("shuffleWriteTime").value > 0L)
        assert(metrics("interleave_time").value > 0L)
        assert(metrics("spill_count").value > 0L)
        assert(sqlDiskSpilled > 0L, "Compressed native shuffle spill bytes were not reported")
        assert(
          sqlMemorySpilled > sqlDiskSpilled,
          s"Expected in-memory spill bytes ($sqlMemorySpilled) to exceed compressed " +
            s"disk spill bytes ($sqlDiskSpilled)")

        val shuffleWriteStages = store
          .stageList(null)
          .filterNot(stage => stagesBefore.contains(stage.stageId))
          .filter(_.shuffleWriteRecords > 0L)

        assert(shuffleWriteStages.nonEmpty, "No native shuffle write stage was recorded")
        assert(shuffleWriteStages.map(_.shuffleWriteRecords).sum == expectedRecords)
        assert(
          shuffleWriteStages.map(_.shuffleWriteBytes).sum == metrics("shuffleBytesWritten").value)
        assert(shuffleWriteStages.map(_.shuffleWriteTime).sum > 0L)
        assert(shuffleWriteStages.map(_.memoryBytesSpilled).sum == sqlMemorySpilled)
        assert(shuffleWriteStages.map(_.diskBytesSpilled).sum == sqlDiskSpilled)
      }
    }
  }

  test("JVM hash shuffle counts batch-size writes as shuffle bytes written, not spill") {
    val expectedRecords = 20000L
    withParquetTable((0 until expectedRecords.toInt).map(i => (i, s"row-$i")), "tbl") {
      // A small batch size makes each partition writer flush several batches to its partition
      // file before the final one.
      withSQLConf(
        CometConf.COMET_SHUFFLE_MODE.key -> "jvm",
        CometConf.COMET_SHUFFLE_JVM_BATCH_SIZE.key -> "100") {
        val shuffled = sql("SELECT * FROM tbl").repartition(4, $"_1")
        val store = spark.sparkContext.statusStore
        spark.sparkContext.listenerBus.waitUntilEmpty()
        val stagesBefore = store.stageList(null).map(_.stageId).toSet

        assert(shuffled.collect().length == expectedRecords)
        spark.sparkContext.listenerBus.waitUntilEmpty()

        val exchange = collectFirst(shuffled.queryExecution.executedPlan) {
          case jvm: CometShuffleExchangeExec if jvm.shuffleType == CometColumnarShuffle => jvm
        }.getOrElse(fail("Expected a JVM columnar shuffle exchange"))
        // Four partitions is under spark.shuffle.sort.bypassMergeThreshold, so the hash-based
        // writer ran.
        assert(
          exchange.shuffleDependency.shuffleHandle
            .isInstanceOf[CometBypassMergeSortShuffleHandle[_, _]])

        // The map output is every batch written to the partition files, concatenated.
        val shuffleId = exchange.shuffleDependency.shuffleId
        val dataFiles = SparkEnv.get.blockManager.diskBlockManager
          .getAllFiles()
          .filter { file =>
            file.getName.startsWith(s"shuffle_${shuffleId}_") && file.getName.endsWith(".data")
          }
        assert(dataFiles.nonEmpty, s"No map output files found for shuffle $shuffleId")
        val mapOutputBytes = dataFiles.map(_.length()).sum

        val metrics = exchange.metrics
        assert(metrics("shuffleRecordsWritten").value == expectedRecords)
        assert(metrics("shuffleBytesWritten").value == mapOutputBytes)
        assert(metrics("shuffleWriteTime").value > 0L)

        val shuffleWriteStages = store
          .stageList(null)
          .filterNot(stage => stagesBefore.contains(stage.stageId))
          .filter(_.shuffleWriteRecords > 0L)

        assert(shuffleWriteStages.nonEmpty, "No JVM shuffle write stage was recorded")
        assert(shuffleWriteStages.map(_.shuffleWriteRecords).sum == expectedRecords)
        assert(shuffleWriteStages.map(_.shuffleWriteBytes).sum == mapOutputBytes)
        // Without memory pressure, no batch was spilled.
        assert(shuffleWriteStages.map(_.memoryBytesSpilled).sum == 0L)
        assert(shuffleWriteStages.map(_.diskBytesSpilled).sum == 0L)
      }
    }
  }

  test("native shuffle task metrics include existing child sort spill metrics once") {
    val expectedRecords = 20000L
    val compressibleValue = "native-child-sort-spill-metrics-" * 8
    withParquetTable(
      (0 until expectedRecords.toInt).map(index => (index, compressibleValue)),
      "tbl") {
      withSQLConf(
        CometConf.COMET_SHUFFLE_MODE.key -> "native",
        CometConf.COMET_SHUFFLE_COMPRESSION_CODEC.key -> "zstd",
        CometConf.COMET_SHUFFLE_NATIVE_MAX_BUFFER_BYTES.key -> "32k",
        CometConf.COMET_BATCH_SIZE.key -> "1024",
        // Spark 4.3 removes local sorts below unordered exchanges (SPARK-58099).
        // Keep the child operator this test needs to exercise spill accounting.
        SQLConf.REMOVE_REDUNDANT_SORTS_ENABLED.key -> "false",
        // About 1 MB per task, which a scan task's 4,000 rows overflow even though the idle
        // shuffle writer above the sort takes no share.
        CometConf.COMET_OFFHEAP_MEMORY_POOL_FRACTION.key -> "0.0005",
        CometConf.COMET_RESPECT_DATAFUSION_CONFIGS.key -> "true",
        "spark.comet.datafusion.execution.spill_compression" -> "zstd",
        "spark.comet.datafusion.execution.sort_spill_reservation_bytes" -> "65536",
        SQLConf.SHUFFLE_PARTITIONS.key -> "4") {
        val shuffled = sql("SELECT * FROM tbl")
          .sortWithinPartitions($"_1".desc)
          .repartition(4, $"_1")
        val store = spark.sparkContext.statusStore
        spark.sparkContext.listenerBus.waitUntilEmpty()
        val stagesBefore = store.stageList(null).map(_.stageId).toSet

        assert(shuffled.collect().length == expectedRecords)
        spark.sparkContext.listenerBus.waitUntilEmpty()

        val exchange = collectFirst(shuffled.queryExecution.executedPlan) {
          case native: CometShuffleExchangeExec if native.shuffleType == CometNativeShuffle =>
            native
        }.getOrElse(fail("Expected a native shuffle exchange"))
        val childSorts = collect(exchange.child) { case sort: CometSortExec => sort }
        assert(childSorts.nonEmpty, s"Expected a native child sort:\n${exchange.treeString}")

        val writerDiskSpilled = exchange.metrics("spilled_bytes").value
        val writerMemorySpilled = exchange.metrics("memory_spilled_bytes").value
        val childDiskSpilled = childSorts.map(_.metrics("spilled_bytes").value).sum
        assert(childDiskSpilled > 0L, "Native child sort did not spill")
        assert(childSorts.forall(!_.metrics.contains("memory_spilled_bytes")))

        val shuffleWriteStages = store
          .stageList(null)
          .filter(stage =>
            !stagesBefore.contains(stage.stageId) && stage.shuffleWriteRecords > 0L)

        assert(shuffleWriteStages.nonEmpty, "No native shuffle write stage was recorded")
        assert(
          shuffleWriteStages.map(_.diskBytesSpilled).sum ==
            writerDiskSpilled + childDiskSpilled)
        assert(shuffleWriteStages.map(_.memoryBytesSpilled).sum == writerMemorySpilled)
      }
    }
  }

  test("failed native shuffle attempts preserve memory and disk spill metrics") {
    val failureRow = 8192
    val compressibleValue = "native-shuffle-failed-spill-metrics-" * 8

    withTempPath { path =>
      spark
        .createDataFrame((0 until failureRow + 1024).map { i =>
          (i, if (i == failureRow) 0 else 1, compressibleValue)
        })
        .coalesce(1)
        .write
        .parquet(path.getAbsolutePath)

      withParquetTable(path.getAbsolutePath, "failed_shuffle_tbl") {
        val failedShuffleMetrics = mutable.ArrayBuffer.empty[(Long, Long)]
        val targetStageIds = mutable.HashSet.empty[Int]
        val jobGroupId = s"failed-native-shuffle-metrics-${java.util.UUID.randomUUID().toString}"

        val listener = new SparkListener {
          override def onJobStart(jobStart: SparkListenerJobStart): Unit = {
            val isTargetJob = Option(jobStart.properties)
              .flatMap(props => Option(props.getProperty(SparkContext.SPARK_JOB_GROUP_ID)))
              .contains(jobGroupId)
            if (isTargetJob) {
              targetStageIds.synchronized {
                targetStageIds ++= jobStart.stageInfos.map(_.stageId)
              }
            }
          }

          override def onTaskEnd(taskEnd: SparkListenerTaskEnd): Unit = {
            val isTargetStage = targetStageIds.synchronized {
              targetStageIds.contains(taskEnd.stageId)
            }
            if (isTargetStage && taskEnd.taskType.contains("ShuffleMapTask") &&
              taskEnd.reason != Success) {
              val taskMetrics = taskEnd.taskMetrics
              failedShuffleMetrics.synchronized {
                failedShuffleMetrics += ((
                  taskMetrics.memoryBytesSpilled,
                  taskMetrics.diskBytesSpilled))
              }
            }
          }
        }
        spark.sparkContext.addSparkListener(listener)

        try {
          spark.sparkContext.listenerBus.waitUntilEmpty()

          withSQLConf(
            CometConf.COMET_SHUFFLE_MODE.key -> "native",
            CometConf.COMET_SHUFFLE_COMPRESSION_CODEC.key -> "zstd",
            CometConf.COMET_SHUFFLE_NATIVE_MAX_BUFFER_BYTES.key -> "32k",
            CometConf.COMET_BATCH_SIZE.key -> "1024",
            SQLConf.ANSI_ENABLED.key -> "true",
            SQLConf.SHUFFLE_PARTITIONS.key -> "4") {
            val shuffled = sql("SELECT _1, _1 / _2 AS quotient, _3 FROM failed_shuffle_tbl")
              .repartition(4, $"_1")
            val exchange = collectFirst(shuffled.queryExecution.executedPlan) {
              case native: CometShuffleExchangeExec if native.shuffleType == CometNativeShuffle =>
                native
            }.getOrElse(fail("Expected a native shuffle exchange"))
            assert(
              collect(exchange.child) { case project: CometProjectExec => project }.nonEmpty,
              s"Expected the failing division to execute in a native project:\n${exchange.treeString}")

            spark.sparkContext.setJobGroup(jobGroupId, "failed native shuffle spill metrics")
            try {
              val failure = intercept[Exception] {
                shuffled.collect()
              }
              val messages = causeChain(failure).flatMap(error => Option(error.getMessage))
              assert(
                messages.exists(message =>
                  message.contains("DIVIDE_BY_ZERO") || message.contains("Division by zero")),
                s"Expected the late-row division failure, got:\n${messages.mkString("\n")}")
            } finally {
              spark.sparkContext.clearJobGroup()
            }
          }

          spark.sparkContext.listenerBus.waitUntilEmpty()

          val metrics = failedShuffleMetrics.synchronized {
            failedShuffleMetrics.toSeq
          }
          assert(metrics.nonEmpty, "No failed native shuffle map attempt was recorded")
          assert(
            metrics.exists { case (memoryBytesSpilled, diskBytesSpilled) =>
              memoryBytesSpilled > 0L && diskBytesSpilled > 0L
            },
            s"Failed shuffle attempts must preserve both memory and disk spill metrics: $metrics")
        } finally {
          spark.sparkContext.removeSparkListener(listener)
        }
      }
    }
  }

  test("native shuffle reports task input metrics for its scan child") {
    // A native shuffle whose child subtree includes a CometNativeScanExec runs that scan inside
    // the writer's single plan, so the usual CometExecRDD.compute() input-metric bridge never
    // runs. CometNativeShuffleWriter must report the scan's bytes/rows itself; otherwise the
    // ShuffleMapTask reports zero input metrics.
    withParquetTable((0 until 10000).map(i => (i, (i + 1).toLong)), "tbl") {
      val shuffled = sql("SELECT * FROM tbl").repartition(4, $"_1")

      val cometShuffle = find(shuffled.queryExecution.executedPlan) {
        case _: CometShuffleExchangeExec => true
        case _ => false
      }
      assert(cometShuffle.isDefined, "CometShuffleExchangeExec not found in the plan")
      assert(
        cometShuffle.get.asInstanceOf[CometShuffleExchangeExec].shuffleType == CometNativeShuffle)
      assert(
        find(shuffled.queryExecution.executedPlan) {
          case _: CometNativeScanExec => true
          case _ => false
        }.isDefined,
        "expected a CometNativeScanExec child so the scan is embedded in the writer plan")

      val mapInputBytes = mutable.ArrayBuffer.empty[Long]
      val mapInputRecords = mutable.ArrayBuffer.empty[Long]
      spark.sparkContext.addSparkListener(new SparkListener {
        override def onTaskEnd(taskEnd: SparkListenerTaskEnd): Unit = {
          if (taskEnd.taskType.contains("ShuffleMapTask")) {
            val im = taskEnd.taskMetrics.inputMetrics
            mapInputBytes.synchronized { mapInputBytes += im.bytesRead }
            mapInputRecords.synchronized { mapInputRecords += im.recordsRead }
          }
        }
      })

      // Avoid receiving earlier taskEnd events
      spark.sparkContext.listenerBus.waitUntilEmpty()

      shuffled.collect()

      spark.sparkContext.listenerBus.waitUntilEmpty()

      assert(mapInputRecords.nonEmpty, "no ShuffleMapTask metrics captured")
      assert(
        mapInputRecords.sum == 10000,
        s"recordsRead across map tasks (${mapInputRecords.sum}) should equal the scanned row count")
      assert(
        mapInputBytes.sum > 0,
        s"bytesRead across map tasks (${mapInputBytes.sum}) should be > 0")
    }
  }

  test("native parquet write reports task-level output metrics") {
    withParquetTable((0 until 5000).map(i => (i, (i + 1).toLong)), "tbl") {
      withTempPath { dir =>
        val outPath = new File(dir, "written").getAbsolutePath
        val expectedRows = 5000L
        val outputBytes = mutable.ArrayBuffer.empty[Long]
        val outputRecords = mutable.ArrayBuffer.empty[Long]
        val targetStageIds = mutable.HashSet.empty[Int]
        val jobGroupId = s"native-write-metrics-${java.util.UUID.randomUUID().toString}"

        val listener = new SparkListener {
          override def onJobStart(jobStart: SparkListenerJobStart): Unit = {
            val isTargetJob = Option(jobStart.properties)
              .flatMap(props => Option(props.getProperty(SparkContext.SPARK_JOB_GROUP_ID)))
              .contains(jobGroupId)
            if (isTargetJob) {
              targetStageIds.synchronized {
                targetStageIds ++= jobStart.stageInfos.map(_.stageId)
              }
            }
          }

          override def onTaskEnd(taskEnd: SparkListenerTaskEnd): Unit = {
            val isTargetStage = targetStageIds.synchronized {
              targetStageIds.contains(taskEnd.stageId)
            }
            if (isTargetStage) {
              val om = taskEnd.taskMetrics.outputMetrics
              if (om.bytesWritten > 0) {
                outputBytes.synchronized {
                  outputBytes += om.bytesWritten
                  outputRecords += om.recordsWritten
                }
              }
            }
          }
        }
        spark.sparkContext.addSparkListener(listener)

        try {
          spark.sparkContext.listenerBus.waitUntilEmpty()

          withSQLConf(
            CometConf.COMET_NATIVE_PARQUET_WRITE_ENABLED.key -> "true",
            CometConf.COMET_EXEC_ENABLED.key -> "true",
            // The native write opt-in moved from DataWritingCommandExec to WriteFilesExec on
            // Spark 4.0+, where Comet replaces only the per-task write. See CometWriteFiles.
            (if (isSpark40Plus) {
               CometConf.COMET_OPERATOR_WRITE_FILES_ALLOW_INCOMPAT.key
             } else {
               CometConf.COMET_OPERATOR_DATA_WRITING_COMMAND_ALLOW_INCOMPAT.key
             }) -> "true",
            SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Halifax") {
            spark.sparkContext.setJobGroup(jobGroupId, "native parquet write output metrics")
            try {
              sql("SELECT * FROM tbl").write.parquet(outPath)
            } finally {
              spark.sparkContext.clearJobGroup()
            }
          }

          spark.sparkContext.listenerBus.waitUntilEmpty()

          assert(outputBytes.nonEmpty, "No task reported outputMetrics.bytesWritten")
          val totalOutputBytes = outputBytes.sum
          val totalOutputRecords = outputRecords.sum

          assert(
            totalOutputRecords == expectedRows,
            s"recordsWritten mismatch: metrics=$totalOutputRecords, expected=$expectedRows")

          val outputDir = new File(outPath)
          val fileBytes = Option(outputDir.listFiles())
            .getOrElse(Array.empty)
            .filter(f => f.isFile && f.getName.startsWith("part-"))
            .map(_.length())
            .sum

          assert(fileBytes > 0L, s"Expected written parquet bytes should be > 0, got $fileBytes")
          val ratio = totalOutputBytes.toDouble / fileBytes.toDouble
          assert(
            ratio >= 0.7 && ratio <= 1.3,
            s"bytesWritten ratio out of range: metrics=$totalOutputBytes, files=$fileBytes, ratio=$ratio")
        } finally {
          spark.sparkContext.removeSparkListener(listener)
        }
      }
    }
  }

  test("native scan reports task-level input metrics matching Spark") {
    val totalRows = 10000
    withTempPath { dir =>
      spark
        .createDataFrame((0 until totalRows).map(i => (i, s"elem_$i")))
        .repartition(5)
        .write
        .parquet(dir.getAbsolutePath)
      spark.read.parquet(dir.getAbsolutePath).createOrReplaceTempView("tbl")
      // Collect baseline input metrics from vanilla Spark (Comet disabled)
      val (sparkBytes, sparkRecords, _) =
        collectInputMetrics(
          "SELECT * FROM tbl where _1 > 2000",
          CometConf.COMET_ENABLED.key -> "false")

      // Collect input metrics from Comet native scan.
      val (cometBytes, cometRecords, cometPlan) = collectInputMetrics(
        "SELECT * FROM tbl where _1 > 2000",
        CometConf.COMET_ENABLED.key -> "true")

      // Verify the plan actually used CometNativeScanExec
      assert(
        find(cometPlan)(_.isInstanceOf[CometNativeScanExec]).isDefined,
        s"Expected CometNativeScanExec in plan:\n${cometPlan.treeString}")

      assert(sparkRecords > 0, s"Spark outputRecords should be > 0, got $sparkRecords")
      assert(cometRecords > 0, s"Comet outputRecords should be > 0, got $cometRecords")

      assert(
        cometRecords == sparkRecords,
        s"recordsRead mismatch: comet=$cometRecords, sparkRecords=$sparkRecords")

      // Bytes should be in the same ballpark -- both read the same Parquet file(s),
      // but the exact byte count can differ due to reader implementation details
      // (e.g. footer reads, page headers, buffering granularity).
      assert(sparkBytes > 0, s"Spark bytesRead should be > 0, got $sparkBytes")
      assert(cometBytes > 0, s"Comet bytesRead should be > 0, got $cometBytes")
      assertCometBytesReadInRange(cometBytes, sparkBytes)
    }
  }

  test("input metrics aggregate across multiple native scans in a join") {
    withTempPath { dir1 =>
      withTempPath { dir2 =>
        // Create two separate parquet tables
        spark
          .createDataFrame((0 until 5000).map(i => (i, s"left_$i")))
          .repartition(3)
          .write
          .parquet(dir1.getAbsolutePath)
        spark
          .createDataFrame((0 until 5000).map(i => (i, s"right_$i")))
          .repartition(3)
          .write
          .parquet(dir2.getAbsolutePath)

        spark.read.parquet(dir1.getAbsolutePath).createOrReplaceTempView("left_tbl")
        spark.read.parquet(dir2.getAbsolutePath).createOrReplaceTempView("right_tbl")

        val joinQuery = "SELECT * FROM left_tbl JOIN right_tbl ON left_tbl._1 = right_tbl._1"

        // Collect baseline from vanilla Spark
        val (sparkBytes, sparkRecords, _) =
          collectInputMetrics(joinQuery, CometConf.COMET_ENABLED.key -> "false")

        // Collect from Comet native scan
        val (cometBytes, cometRecords, cometPlan) =
          collectInputMetrics(joinQuery, CometConf.COMET_ENABLED.key -> "true")

        // Verify the plan has multiple CometNativeScanExec nodes
        val scanCount = collect(cometPlan) { case s: CometNativeScanExec =>
          s
        }.size
        assert(
          scanCount >= 2,
          s"Expected at least 2 CometNativeScanExec in plan, found $scanCount:\n" +
            cometPlan.treeString)

        assert(sparkBytes > 0, s"Spark bytesRead should be > 0, got $sparkBytes")
        assert(cometBytes > 0, s"Comet bytesRead should be > 0, got $cometBytes")
        assert(sparkRecords > 0, s"Spark recordsRead should be > 0, got $sparkRecords")
        assert(cometRecords > 0, s"Comet recordsRead should be > 0, got $cometRecords")

        // Both sides should contribute to the total bytes
        assertCometBytesReadInRange(cometBytes, sparkBytes)
      }
    }
  }

  /**
   * Compare Comet's `bytesRead` against Spark's baseline. On Spark <= 4.0 the two readers report
   * the same Hadoop-FS thread-local byte count, so we keep a tight 0.7-1.3 band. Spark 4.1
   * pre-opens the parquet `SeekableInputStream` outside the FileScanRDD `compute()` thread, so
   * its `getFSBytesReadOnThreadCallback` no longer captures most of the parquet IO and
   * `inputMetrics.bytesRead` is now a small fraction of the actual file IO. Comet (via
   * DataFusion's `bytes_scanned`) still reports actual bytes, so the only safe cross-version
   * invariant on 4.1+ is that Comet >= Spark and both are positive.
   */
  private def assertCometBytesReadInRange(cometBytes: Long, sparkBytes: Long): Unit = {
    if (isSpark41Plus) {
      assert(
        cometBytes >= sparkBytes,
        s"Comet bytesRead should be >= Spark bytesRead on 4.1+: comet=$cometBytes, spark=$sparkBytes")
    } else {
      val ratio = cometBytes.toDouble / sparkBytes.toDouble
      assert(
        ratio >= 0.7 && ratio <= 1.3,
        s"bytesRead ratio out of range: comet=$cometBytes, spark=$sparkBytes, ratio=$ratio")
    }
  }

  test("input metrics aggregate across multiple native scans in a union") {
    withTempPath { dir1 =>
      withTempPath { dir2 =>
        spark
          .createDataFrame((0 until 5000).map(i => (i, s"left_$i")))
          .repartition(3)
          .write
          .parquet(dir1.getAbsolutePath)
        spark
          .createDataFrame((5000 until 10000).map(i => (i, s"right_$i")))
          .repartition(3)
          .write
          .parquet(dir2.getAbsolutePath)

        spark.read.parquet(dir1.getAbsolutePath).createOrReplaceTempView("union_left")
        spark.read.parquet(dir2.getAbsolutePath).createOrReplaceTempView("union_right")

        val unionQuery = "SELECT * FROM union_left UNION ALL SELECT * FROM union_right"

        // Collect baseline from vanilla Spark
        val (sparkBytes, sparkRecords, _) =
          collectInputMetrics(unionQuery, CometConf.COMET_ENABLED.key -> "false")

        // Collect from Comet native scan
        val (cometBytes, cometRecords, cometPlan) =
          collectInputMetrics(unionQuery, CometConf.COMET_ENABLED.key -> "true")

        // Verify the plan has multiple CometNativeScanExec nodes
        val scanCount = collect(cometPlan) { case s: CometNativeScanExec =>
          s
        }.size
        assert(
          scanCount >= 2,
          s"Expected at least 2 CometNativeScanExec in plan, found $scanCount:\n" +
            cometPlan.treeString)

        assert(sparkBytes > 0, s"Spark bytesRead should be > 0, got $sparkBytes")
        assert(cometBytes > 0, s"Comet bytesRead should be > 0, got $cometBytes")
        assert(sparkRecords > 0, s"Spark recordsRead should be > 0, got $sparkRecords")
        assert(cometRecords > 0, s"Comet recordsRead should be > 0, got $cometRecords")

        assertCometBytesReadInRange(cometBytes, sparkBytes)
      }
    }
  }

  test("native block without a JVM input publishes SQL metrics on the update interval") {
    withTempPath { dir =>
      spark.range(0, 10000, 1, 1).write.parquet(dir.getAbsolutePath)
      // Ten output batches from one task. Passes `check` the output_rows the task sees right after
      // the first batch, and again after the last. The task creates the native plan, which starts
      // the interval's clock, when it builds the iterator, so the sleep before the first batch runs
      // after that.
      def checkOutputRows(interval: String)(check: (Long, Long) => Unit): Unit =
        withSQLConf(
          CometConf.COMET_BATCH_SIZE.key -> "1000",
          CometConf.COMET_METRICS_UPDATE_INTERVAL.key -> interval) {
          val plan = spark.read.parquet(dir.getAbsolutePath).queryExecution.executedPlan
          val scan = find(plan)(_.isInstanceOf[CometNativeScanExec])
            .getOrElse(fail(s"Expected CometNativeScanExec in plan:\n${plan.treeString}"))
            .asInstanceOf[CometNativeScanExec]
          // The task deserializes this metric together with the scan's metric node, so both
          // refer to the task-side copy that native execution publishes into.
          val outputRows = scan.metrics("output_rows")
          val (midStream, atEnd) = scan
            .executeColumnar()
            .mapPartitions { batches =>
              Thread.sleep(100)
              batches.next()
              val mid = outputRows.value
              batches.foreach(_ => ())
              Iterator((mid, outputRows.value))
            }
            .collect()
            .head
          check(midStream, atEnd)
        }

      // With the interval disabled, the only publish is the one in releasePlan, which a
      // per-batch publish would break after the first batch.
      checkOutputRows("-1") { (midStream, atEnd) =>
        assert(midStream == 0, s"output_rows was published mid-stream: $midStream")
        assert(atEnd == 10000, s"releasePlan should publish the final output_rows, got $atEnd")
      }

      // A 1 ms interval has passed by the time the first batch arrives, so that batch publishes.
      checkOutputRows("1") { (midStream, atEnd) =>
        assert(midStream > 0, "output_rows was not published mid-stream once the interval passed")
        assert(atEnd == 10000, s"releasePlan should publish the final output_rows, got $atEnd")
      }
    }
  }

  test("native scan left unconsumed by a limit still reports task input metrics") {
    withTempPath { dir =>
      spark
        .createDataFrame((0 until 20000).map(i => (i, s"big_$i")))
        .repartition(4)
        .write
        .parquet(dir.getAbsolutePath)
      spark.read.parquet(dir.getAbsolutePath).createOrReplaceTempView("limit_big")
      spark
        .createDataFrame((0 until 100).map(i => (i * 7, s"local_$i")))
        .createOrReplaceTempView("limit_local")

      // The broadcast side is a JVM input to the join block, so native execution polls and only
      // publishes scan metrics on the update interval. The limit stops pulling before the scan
      // is exhausted, leaving the final publish to the iterator's completion-time close.
      val query = "SELECT /*+ BROADCAST(limit_local) */ * FROM limit_big JOIN limit_local " +
        "ON limit_big._1 = limit_local._1 LIMIT 3"
      val localBroadcast = Seq(
        CometConf.COMET_SPARK_TO_ARROW_ENABLED.key -> "true",
        CometConf.COMET_SPARK_TO_ARROW_SUPPORTED_OPERATOR_LIST.key -> "LocalTableScan")

      Seq("-1", CometConf.COMET_METRICS_UPDATE_INTERVAL.defaultValueString).foreach { interval =>
        val confs = localBroadcast :+ (CometConf.COMET_METRICS_UPDATE_INTERVAL.key -> interval)
        val (cometBytes, cometRecords, cometPlan) =
          collectInputMetrics(query, (CometConf.COMET_ENABLED.key -> "true") +: confs: _*)

        val join = find(cometPlan)(_.isInstanceOf[CometBroadcastHashJoinExec])
        assert(
          join.isDefined,
          s"Expected CometBroadcastHashJoinExec in plan:\n${cometPlan.treeString}")
        val streamedNativeScan = join.get.children.exists { child =>
          find(child)(_.isInstanceOf[CometBroadcastExchangeExec]).isEmpty &&
          find(child)(_.isInstanceOf[CometNativeScanExec]).isDefined
        }
        assert(
          streamedNativeScan,
          s"Expected a native scan on the streamed side of the join:\n${cometPlan.treeString}")

        assert(cometBytes > 0, s"bytesRead should be > 0 at interval $interval, got $cometBytes")
        assert(
          cometRecords >= 3 && cometRecords <= 20000,
          s"recordsRead should cover at least the limit at interval $interval, got $cometRecords")
      }
    }
  }

  test("task input metrics keep bytes read by a fallback Spark scan in the same task") {
    withTempPath { parquetDir =>
      withTempPath { jsonDir =>
        spark
          .createDataFrame((0 until 5000).map(i => (i, s"parquet_$i")))
          .repartition(1)
          .write
          .parquet(parquetDir.getAbsolutePath)
        spark
          .createDataFrame((5000 until 10000).map(i => (i, s"json_$i")))
          .repartition(1)
          .write
          .json(jsonDir.getAbsolutePath)
        spark.read.parquet(parquetDir.getAbsolutePath).createOrReplaceTempView("mixed_parquet")
        spark.read.json(jsonDir.getAbsolutePath).createOrReplaceTempView("mixed_json")
        val convertJson = CometConf.COMET_CONVERT_FROM_JSON_ENABLED.key -> "true"

        val nativeArm = "SELECT _1 FROM mixed_parquet"
        val fallbackArm = "SELECT CAST(_1 AS INT) FROM mixed_json"
        val nativeBytes = cometBytesRead(nativeArm, convertJson)
        val fallbackBytes = cometBytesRead(fallbackArm, convertJson)
        assert(nativeBytes > 0 && fallbackBytes > 0, s"sides: $nativeBytes, $fallbackBytes")

        // Coalescing the union to one partition computes the native scan and the fallback JSON
        // scan inside the same task, so Spark's own input metrics and Comet's must add up.
        def coalescedUnion(first: String, second: String): String =
          s"SELECT /*+ COALESCE(1) */ * FROM ($first UNION ALL $second)"

        val nativeFirst = coalescedUnion(nativeArm, fallbackArm)
        val (sparkBytes, sparkRecords, _) =
          collectInputMetrics(nativeFirst, CometConf.COMET_ENABLED.key -> "false", convertJson)
        val (cometBytes, cometRecords, cometPlan) =
          collectInputMetrics(nativeFirst, CometConf.COMET_ENABLED.key -> "true", convertJson)
        assert(
          find(cometPlan)(_.isInstanceOf[CometNativeScanExec]).isDefined,
          s"Expected CometNativeScanExec in plan:\n${cometPlan.treeString}")
        assert(
          find(cometPlan)(_.isInstanceOf[CometSparkToColumnarExec]).isDefined,
          s"Expected CometSparkToColumnarExec in plan:\n${cometPlan.treeString}")
        assert(sparkRecords > 0, s"Spark recordsRead should be > 0, got $sparkRecords")
        assert(
          cometRecords == sparkRecords,
          s"recordsRead mismatch: comet=$cometRecords, spark=$sparkRecords")
        assert(sparkBytes > 0, s"Spark bytesRead should be > 0, got $sparkBytes")
        assert(
          cometBytes >= nativeBytes + fallbackBytes,
          s"bytesRead should cover both sides: comet=$cometBytes, " +
            s"native=$nativeBytes, fallback=$fallbackBytes")

        // With the fallback partition first, FileScanRDD registers its close listener before
        // Comet's report, so it runs last and sets bytesRead to the bytes it snapshotted at
        // construction plus its own reads, dropping the native side. Records still add up,
        // since FileScanRDD increments those. This pins the current behaviour.
        val fallbackFirst = coalescedUnion(fallbackArm, nativeArm)
        val (_, sparkRecordsReversed, _) =
          collectInputMetrics(fallbackFirst, CometConf.COMET_ENABLED.key -> "false", convertJson)
        val (cometBytesReversed, cometRecordsReversed, _) =
          collectInputMetrics(fallbackFirst, CometConf.COMET_ENABLED.key -> "true", convertJson)
        assert(
          cometRecordsReversed == sparkRecordsReversed,
          s"recordsRead mismatch: comet=$cometRecordsReversed, spark=$sparkRecordsReversed")
        assert(
          cometBytesReversed >= fallbackBytes && cometBytesReversed < nativeBytes + fallbackBytes,
          "bytesRead with the fallback side first keeps only its own bytes today: " +
            s"comet=$cometBytesReversed, native=$nativeBytes, fallback=$fallbackBytes")
      }
    }
  }

  test("native scan block left unconsumed by a limit still reports task input metrics") {
    withTempPath { dir =>
      spark
        .createDataFrame((0 until 20000).map(i => (i, s"elem_$i")))
        .repartition(4)
        .write
        .parquet(dir.getAbsolutePath)
      spark.read.parquet(dir.getAbsolutePath).createOrReplaceTempView("scan_limit_tbl")

      // The scan is its own native block here, so CometNativeScanExec registers the report.
      val query = "SELECT * FROM scan_limit_tbl LIMIT 3"
      Seq("-1", CometConf.COMET_METRICS_UPDATE_INTERVAL.defaultValueString).foreach { interval =>
        val (cometBytes, cometRecords, cometPlan) = collectInputMetrics(
          query,
          CometConf.COMET_ENABLED.key -> "true",
          CometConf.COMET_METRICS_UPDATE_INTERVAL.key -> interval)
        assert(
          find(cometPlan)(_.isInstanceOf[CometNativeScanExec]).isDefined,
          s"Expected CometNativeScanExec in plan:\n${cometPlan.treeString}")
        assert(cometBytes > 0, s"bytesRead should be > 0 at interval $interval, got $cometBytes")
        assert(
          cometRecords >= 3 && cometRecords <= 20000,
          s"recordsRead should cover at least the limit at interval $interval, got $cometRecords")
      }
    }
  }

  test("coalesced union of two native scans reports task input metrics for both") {
    withTempPath { dir1 =>
      withTempPath { dir2 =>
        spark
          .createDataFrame((0 until 5000).map(i => (i, s"left_$i")))
          .repartition(1)
          .write
          .parquet(dir1.getAbsolutePath)
        spark
          .createDataFrame((5000 until 10000).map(i => (i, s"right_$i")))
          .repartition(1)
          .write
          .parquet(dir2.getAbsolutePath)
        spark.read.parquet(dir1.getAbsolutePath).createOrReplaceTempView("co_union_left")
        spark.read.parquet(dir2.getAbsolutePath).createOrReplaceTempView("co_union_right")

        // Both scan blocks run inside one task and register their own report, so each block's
        // bytes and rows must add up rather than the last report replacing the first.
        val query = "SELECT /*+ COALESCE(1) */ * FROM (SELECT * FROM co_union_left " +
          "UNION ALL SELECT * FROM co_union_right)"
        val leftBytes = cometBytesRead("SELECT * FROM co_union_left")
        val rightBytes = cometBytesRead("SELECT * FROM co_union_right")

        val (sparkBytes, sparkRecords, _) =
          collectInputMetrics(query, CometConf.COMET_ENABLED.key -> "false")
        val (cometBytes, cometRecords, cometPlan) =
          collectInputMetrics(query, CometConf.COMET_ENABLED.key -> "true")

        val scanCount = collect(cometPlan) { case s: CometNativeScanExec => s }.size
        assert(
          scanCount == 2,
          s"Expected 2 CometNativeScanExec in plan:\n${cometPlan.treeString}")
        assert(
          find(cometPlan)(_.isInstanceOf[CometCoalesceExec]).isDefined,
          s"Expected CometCoalesceExec in plan:\n${cometPlan.treeString}")
        assert(
          cometRecords == sparkRecords,
          s"recordsRead mismatch: comet=$cometRecords, spark=$sparkRecords")
        assert(sparkBytes > 0, s"Spark bytesRead should be > 0, got $sparkBytes")
        assertCometBytesReadInRange(cometBytes, sparkBytes)
        assert(
          cometBytes >= leftBytes + rightBytes,
          s"bytesRead should cover both blocks: comet=$cometBytes, " +
            s"left=$leftBytes, right=$rightBytes")
      }
    }
  }

  test("coalesced native scan reports rows and bytes from every partition it reads") {
    val totalRows = 10000
    withTempPath { dir =>
      spark
        .createDataFrame((0 until totalRows).map(i => (i, s"elem_$i")))
        .repartition(4)
        .write
        .parquet(dir.getAbsolutePath)
      spark.read.parquet(dir.getAbsolutePath).createOrReplaceTempView("coalesce_scan_tbl")

      // One scan partition per file: the plain query runs four native scan plans in four
      // tasks, and the coalesced query runs the same four plans one after another in one task.
      val fileSize = dir.listFiles().filter(_.getName.endsWith(".parquet")).map(_.length()).max
      val onePartitionPerFile = Seq(
        SQLConf.FILES_MAX_PARTITION_BYTES.key -> fileSize.toString,
        SQLConf.FILES_OPEN_COST_IN_BYTES.key -> "0",
        SQLConf.FILES_MIN_PARTITION_NUM.key -> "1")
      val plainQuery = "SELECT * FROM coalesce_scan_tbl"
      val coalescedQuery = "SELECT /*+ COALESCE(1) */ * FROM coalesce_scan_tbl"

      // Returns the task input bytes and records, the number of tasks, the scan's SQL
      // output_rows and bytes_scanned, and the executed plan.
      def run(query: String, confs: Seq[(String, String)]) = {
        val store = spark.sparkContext.statusStore
        val stagesBefore = store.stageList(null).map(_.stageId).toSet
        val (bytesRead, recordsRead, plan) =
          collectInputMetrics(query, (CometConf.COMET_ENABLED.key -> "true") +: confs: _*)
        val numTasks =
          store.stageList(null).filterNot(s => stagesBefore.contains(s.stageId)).map(_.numTasks)
        val scan = collectFirst(plan) { case s: CometNativeScanExec => s }
        assert(scan.isDefined, s"Expected CometNativeScanExec in plan:\n${plan.treeString}")
        val scanRows = scan.get.metrics("output_rows").value
        val scanBytes = scan.get.metrics("bytes_scanned").value
        (bytesRead, recordsRead, numTasks.sum, scanRows, scanBytes, plan)
      }

      Seq("-1", CometConf.COMET_METRICS_UPDATE_INTERVAL.defaultValueString).foreach { interval =>
        val confs =
          onePartitionPerFile :+ (CometConf.COMET_METRICS_UPDATE_INTERVAL.key -> interval)

        val (plainBytesRead, plainRecordsRead, plainTasks, plainRows, plainScanBytes, plainPlan) =
          run(plainQuery, confs)
        val plainScan = collectFirst(plainPlan) { case s: CometNativeScanExec => s }.get
        assert(
          plainScan.perPartitionData.length == 4,
          s"Expected one scan partition per file:\n${plainPlan.treeString}")
        assert(plainTasks == 4, s"Expected 4 tasks at interval $interval, got $plainTasks")
        assert(plainRows == totalRows, s"output_rows at interval $interval: $plainRows")
        assert(plainScanBytes > 0, s"bytes_scanned at interval $interval: $plainScanBytes")
        assert(plainRecordsRead == totalRows, s"recordsRead at interval $interval")

        val (bytesRead, recordsRead, tasks, rows, scanBytes, plan) = run(coalescedQuery, confs)
        assert(
          find(plan)(_.isInstanceOf[CometCoalesceExec]).isDefined,
          s"Expected CometCoalesceExec in plan:\n${plan.treeString}")
        assert(tasks == 1, s"Expected 1 task at interval $interval, got $tasks")
        assert(rows == totalRows, s"output_rows at interval $interval: $rows")
        assert(
          scanBytes == plainScanBytes,
          s"bytes_scanned at interval $interval: coalesced=$scanBytes, plain=$plainScanBytes")
        assert(recordsRead == totalRows, s"recordsRead at interval $interval: $recordsRead")
        assert(
          bytesRead == plainBytesRead,
          s"bytesRead at interval $interval: coalesced=$bytesRead, plain=$plainBytesRead")
      }

      val (_, sparkRecords, _) = collectInputMetrics(
        coalescedQuery,
        (CometConf.COMET_ENABLED.key -> "false") +: onePartitionPerFile: _*)
      assert(sparkRecords == totalRows, s"Spark recordsRead: $sparkRecords")
    }
  }

  test("native blocks that feed each other through a JVM input count each operator's rows once") {
    val totalRows = 10000
    withTempPath { dir =>
      spark
        .createDataFrame((0 until totalRows).map(i => (i, s"elem_$i")))
        .repartition(1)
        .write
        .parquet(dir.getAbsolutePath)
      spark.read.parquet(dir.getAbsolutePath).createOrReplaceTempView("nested_blocks_tbl")
      val evenRows = totalRows / 2

      def outputRows(plans: Seq[SparkPlan]): Seq[Long] = plans.map(_.metrics("output_rows").value)
      // Rows the scan read, whether it returned them or pruned them with a pushed-down filter.
      def scanRows(plan: SparkPlan): Seq[Long] = collect(plan) { case s: CometNativeScanExec =>
        s.metrics("output_rows").value + s.metrics.get("pushdown_rows_pruned").fold(0L)(_.value)
      }
      def filters(plan: SparkPlan): Seq[SparkPlan] =
        collect(plan) { case f: CometFilterExec => f }
      def aggregates(plan: SparkPlan): Seq[SparkPlan] =
        collect(plan) { case a: CometHashAggregateExec => a }

      // A native project above a coalesce reads the scan and filter block through a JVM input.
      val coalesced = spark
        .table("nested_blocks_tbl")
        .filter($"_1" % 2 === 0)
        .coalesce(1)
        .selectExpr("_1 + 1 AS x")
      assert(coalesced.collect().length == evenRows)
      val coalescedPlan = stripAQEPlan(coalesced.queryExecution.executedPlan)
      val project = collectFirst(coalescedPlan) {
        case p: CometProjectExec if p.child.isInstanceOf[CometCoalesceExec] => p
      }
      assert(
        project.isDefined,
        s"Expected a project over a coalesce:\n${coalescedPlan.treeString}")
      assert(scanRows(coalescedPlan) == Seq(totalRows.toLong), coalescedPlan.treeString)
      assert(outputRows(filters(coalescedPlan)) == Seq(evenRows.toLong), coalescedPlan.treeString)
      assert(outputRows(project.toSeq) == Seq(evenRows.toLong), coalescedPlan.treeString)

      // A partial aggregate above a union reads two scan and filter blocks through a JVM input,
      // one per task.
      val unioned = sql(
        "SELECT count(*), sum(_1) FROM (" +
          "SELECT _1 FROM nested_blocks_tbl WHERE _1 % 2 = 0 UNION ALL " +
          "SELECT _1 FROM nested_blocks_tbl WHERE _1 % 2 = 1)")
      assert(unioned.collect().head.getLong(0) == totalRows)
      val unionedPlan = stripAQEPlan(unioned.queryExecution.executedPlan)
      assert(
        find(unionedPlan)(_.isInstanceOf[CometUnionExec]).isDefined,
        s"Expected CometUnionExec in plan:\n${unionedPlan.treeString}")
      assert(scanRows(unionedPlan) == Seq(totalRows.toLong, totalRows.toLong))
      assert(outputRows(filters(unionedPlan)) == Seq(evenRows.toLong, evenRows.toLong))
      // One partial row from each of the union's two partitions, then the final row.
      assert(outputRows(aggregates(unionedPlan)).sorted == Seq(1L, 2L), unionedPlan.treeString)

      // The final aggregate reads the partial aggregate's output through a shuffle.
      val grouped = sql(
        "SELECT _1 % 10 AS k, count(*) FROM nested_blocks_tbl WHERE _1 % 2 = 0 GROUP BY _1 % 10")
      assert(grouped.collect().length == 5)
      val groupedPlan = stripAQEPlan(grouped.queryExecution.executedPlan)
      assert(
        find(groupedPlan)(_.isInstanceOf[CometShuffleExchangeExec]).isDefined,
        s"Expected CometShuffleExchangeExec in plan:\n${groupedPlan.treeString}")
      assert(scanRows(groupedPlan) == Seq(totalRows.toLong), groupedPlan.treeString)
      assert(outputRows(filters(groupedPlan)) == Seq(evenRows.toLong), groupedPlan.treeString)
      // A single map task, so the partial and final aggregates both produce the five groups.
      assert(outputRows(aggregates(groupedPlan)) == Seq(5L, 5L), groupedPlan.treeString)
    }
  }

  test("task input metrics keep rows read from a cached JVM input in the same task") {
    withTempPath { dir =>
      spark
        .createDataFrame((0 until 5000).map(i => (i, s"parquet_$i")))
        .repartition(1)
        .write
        .parquet(dir.getAbsolutePath)
      spark.read.parquet(dir.getAbsolutePath).createOrReplaceTempView("cache_union_parquet")
      val cached = spark.createDataFrame((5000 until 10000).map(i => (i, s"cached_$i"))).cache()
      try {
        cached.count()
        cached.createOrReplaceTempView("cache_union_cached")

        // Reading a cached block increments the task's input metrics on the JVM side, in the
        // same task as the native scan once the union is coalesced.
        val query = "SELECT /*+ COALESCE(1) */ * FROM (SELECT * FROM cache_union_parquet " +
          "UNION ALL SELECT * FROM cache_union_cached)"
        val parquetBytes = cometBytesRead("SELECT * FROM cache_union_parquet")
        val cachedBytes = cometBytesRead("SELECT * FROM cache_union_cached")
        assert(parquetBytes > 0 && cachedBytes > 0, s"sides: $parquetBytes, $cachedBytes")

        val (_, sparkRecords, _) =
          collectInputMetrics(query, CometConf.COMET_ENABLED.key -> "false")
        val (cometBytes, cometRecords, cometPlan) =
          collectInputMetrics(query, CometConf.COMET_ENABLED.key -> "true")

        assert(
          find(cometPlan)(_.isInstanceOf[CometNativeScanExec]).isDefined,
          s"Expected CometNativeScanExec in plan:\n${cometPlan.treeString}")
        // Spark counts a cached block as one record, so the baseline is the parquet rows plus
        // the cached blocks rather than a row count.
        assert(
          sparkRecords > 5000,
          s"Spark recordsRead should exceed the parquet rows, got $sparkRecords")
        assert(
          cometRecords == sparkRecords,
          s"recordsRead mismatch: comet=$cometRecords, spark=$sparkRecords")
        assert(
          cometBytes >= parquetBytes + cachedBytes,
          s"bytesRead should cover both sides: comet=$cometBytes, " +
            s"parquet=$parquetBytes, cached=$cachedBytes")
      } finally {
        cached.unpersist()
      }
    }
  }

  test("failed native stage attempts still report task input metrics") {
    val failureRow = 8192
    withTempPath { path =>
      spark
        .createDataFrame((0 until failureRow + 1024).map(i => (i, if (i == failureRow) 0 else 1)))
        .coalesce(1)
        .write
        .parquet(path.getAbsolutePath)

      withParquetTable(path.getAbsolutePath, "failed_scan_tbl") {
        val failedTaskMetrics = mutable.ArrayBuffer.empty[(Long, Long)]
        val targetStageIds = mutable.HashSet.empty[Int]
        val jobGroupId = s"failed-native-scan-input-metrics-${java.util.UUID.randomUUID()}"

        val listener = new SparkListener {
          override def onJobStart(jobStart: SparkListenerJobStart): Unit = {
            val isTargetJob = Option(jobStart.properties)
              .flatMap(props => Option(props.getProperty(SparkContext.SPARK_JOB_GROUP_ID)))
              .contains(jobGroupId)
            if (isTargetJob) {
              targetStageIds.synchronized {
                targetStageIds ++= jobStart.stageInfos.map(_.stageId)
              }
            }
          }

          override def onTaskEnd(taskEnd: SparkListenerTaskEnd): Unit = {
            val isTargetStage = targetStageIds.synchronized {
              targetStageIds.contains(taskEnd.stageId)
            }
            if (isTargetStage && taskEnd.reason != Success) {
              val inputMetrics = taskEnd.taskMetrics.inputMetrics
              failedTaskMetrics.synchronized {
                failedTaskMetrics += ((inputMetrics.bytesRead, inputMetrics.recordsRead))
              }
            }
          }
        }
        spark.sparkContext.addSparkListener(listener)

        try {
          spark.sparkContext.listenerBus.waitUntilEmpty()
          withSQLConf(
            CometConf.COMET_BATCH_SIZE.key -> "1024",
            SQLConf.ANSI_ENABLED.key -> "true") {
            // The scan reads several batches before the projection reaches the failing row.
            val failing = sql("SELECT _1 / _2 AS quotient FROM failed_scan_tbl")
            val plan = failing.queryExecution.executedPlan
            assert(
              collect(plan) { case scan: CometNativeScanExec => scan }.nonEmpty,
              s"Expected a native scan below the failing projection:\n$plan")

            spark.sparkContext.setJobGroup(jobGroupId, "failed native scan input metrics")
            try {
              val failure = intercept[Exception] {
                failing.collect()
              }
              val messages = causeChain(failure).flatMap(error => Option(error.getMessage))
              assert(
                messages.exists(message =>
                  message.contains("DIVIDE_BY_ZERO") || message.contains("Division by zero")),
                s"Expected the late-row division failure, got:\n${messages.mkString("\n")}")
            } finally {
              spark.sparkContext.clearJobGroup()
            }
          }
          spark.sparkContext.listenerBus.waitUntilEmpty()

          val metrics = failedTaskMetrics.synchronized(failedTaskMetrics.toSeq)
          assert(metrics.nonEmpty, "No failed task attempt was observed")
          assert(
            metrics.forall { case (bytesRead, recordsRead) =>
              bytesRead > 0L && recordsRead > 0L
            },
            s"Failed attempts should report the bytes and rows scanned before failing: $metrics")
        } finally {
          spark.sparkContext.removeSparkListener(listener)
        }
      }
    }
  }

  /** Builds one metrics update in the form native code sends through JNI. */
  private def nativeMetricUpdate(
      metrics: Map[String, Long],
      children: Metric.NativeMetricNode*): Metric.NativeMetricNode = {
    val builder = Metric.NativeMetricNode.newBuilder()
    metrics.foreach { case (name, value) => builder.putMetrics(name, value) }
    children.foreach(child => builder.addChildren(child))
    builder.build()
  }

  /** The task input bytes a query reports on its own with Comet enabled. */
  private def cometBytesRead(query: String, confs: (String, String)*): Long =
    collectInputMetrics(query, (CometConf.COMET_ENABLED.key -> "true") +: confs: _*)._1

  /**
   * Runs the given query with the given SQL config overrides and returns the aggregated
   * (bytesRead, recordsRead) across all tasks, along with the executed plan.
   *
   * Uses AppStatusStore (same source as Spark UI) to read task-level input metrics.
   * AppStatusStore stores immutable snapshots of metric values, unlike SparkListener's
   * InputMetrics which are backed by mutable accumulators that can be reset.
   */
  private def collectInputMetrics(
      query: String,
      confs: (String, String)*): (Long, Long, SparkPlan) = {
    val store = spark.sparkContext.statusStore

    // Record existing stage IDs so we only look at stages from our query
    val stagesBefore = store.stageList(null).map(_.stageId).toSet

    var plan: SparkPlan = null
    withSQLConf(confs: _*) {
      val df = sql(query)
      df.collect()
      plan = stripAQEPlan(df.queryExecution.executedPlan)
    }

    // Wait for listener bus to flush all events into the status store
    spark.sparkContext.listenerBus.waitUntilEmpty()

    // Sum input metrics from stages created by our query
    val newStages = store.stageList(null).filterNot(s => stagesBefore.contains(s.stageId))
    assert(newStages.nonEmpty, s"No new stages found for confs=$confs")

    val totalBytes = newStages.map(_.inputBytes).sum
    val totalRecords = newStages.map(_.inputRecords).sum

    (totalBytes, totalRecords, plan)
  }
}
