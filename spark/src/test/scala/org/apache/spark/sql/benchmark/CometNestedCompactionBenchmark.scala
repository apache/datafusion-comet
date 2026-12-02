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

package org.apache.spark.sql.benchmark

import java.lang.management.ManagementFactory

import scala.jdk.CollectionConverters._

import org.apache.spark.{CometListenerBusUtils, SparkConf}
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.comet.{CometNativeScanExec, CometSortExec}
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.exchange.ShuffleExchangeLike

import com.sun.management.OperatingSystemMXBean

import org.apache.comet.{CometConf, CometSparkSessionExtensions}
import org.apache.comet.serde.OperatorOuterClass.Operator

/**
 * Run each memory budget in a separate Spark process so the off-heap budget is fixed before
 * SparkContext starts. The native benchmark isolates the extraction and sort. This runner also
 * measures the scan, Spark execution, and the noop sink.
 */
object CometNestedCompactionBenchmark extends CometBenchmarkBase {
  private def batchSize = 8192
  private def mergeReservation = 16 * 1024 * 1024

  override def getSparkSession: SparkSession = {
    val memory = sys.env.getOrElse("COMET_BENCHMARK_OFFHEAP", "128m")
    val conf = new SparkConf()
      .setAppName("CometNestedCompactionBenchmark")
      .setMaster("local[1]")
      .set(
        "spark.shuffle.manager",
        "org.apache.spark.sql.comet.execution.shuffle.CometShuffleManager")
      .set("spark.ui.enabled", "false")
      .set("spark.memory.offHeap.enabled", "true")
      .set("spark.memory.offHeap.size", memory)
      .set(CometConf.COMET_ONHEAP_ENABLED.key, "false")
      .set(CometConf.COMET_OFFHEAP_MEMORY_POOL_TYPE.key, "greedy_unified")
      .set("spark.sql.adaptive.enabled", "false")
      .set("spark.sql.ansi.enabled", "false")
      .set("spark.sql.files.minPartitionNum", "1")
      .set("spark.sql.files.maxPartitionBytes", (512L * 1024 * 1024).toString)
      .set(CometConf.COMET_BATCH_SIZE.key, batchSize.toString)
      .set(CometConf.COMET_RESPECT_DATAFUSION_CONFIGS.key, "true")
      .set(
        "spark.comet.datafusion.execution.sort_spill_reservation_bytes",
        mergeReservation.toString)
      .set("spark.comet.datafusion.execution.spill_compression", "uncompressed")
    SparkSession
      .builder()
      .config(conf)
      .withExtensions(new CometSparkSessionExtensions)
      .getOrCreate()
  }

  private case class Workload(input: String, lookups: Seq[String], isMap: Boolean)

  private val wide = "sequence(0, 127)"
  private val repeated = "array_repeat(CAST(id % 251 AS INT), 128)"
  private def map(misses: Int): Workload = {
    val missing = s"id % ${batchSize} % 100 < $misses"
    Workload(
      s"map(IF($missing, 2, 1), $repeated, IF($missing, 3, 2), $wide)",
      Seq("nested[1]", "element_at(nested, 1)"),
      isMap = true)
  }

  private def list(selected: String): Workload =
    Workload(s"array($selected, $wide)", Seq("nested[0]", "element_at(nested, 1)"), isMap = false)

  private def verifySort(
      plan: SparkPlan,
      isMap: Boolean,
      printPlan: Boolean = false): CometSortExec = {
    val sorts = plan.collect { case sort: CometSortExec => sort }
    require(sorts.size == 1, s"Expected exactly one native sort:\n$plan")
    require(
      plan.collect { case s: ShuffleExchangeLike => s }.isEmpty,
      s"Unexpected shuffle:\n$plan")
    require(
      plan.collect { case s: CometNativeScanExec => s }.size == 1,
      s"Expected native scan:\n$plan")
    val sort = sorts.head
    require(sort.executeColumnar().getNumPartitions == 1, s"Unexpected partitioning:\n$plan")
    val block = Operator.parseFrom(sort.serializedPlanOpt.plan.get)
    require(
      block.hasSort && !block.getSort.hasFetch && block.getChildrenCount == 1,
      block.toString)
    val projection = block.getChildren(0)
    require(
      projection.hasProjection && projection.getProjection.getProjectListList.asScala.exists {
        e =>
          if (isMap) e.hasScalarFunc && e.getScalarFunc.getFunc == "map_extract"
          else e.hasListExtract
      },
      s"Expected native extraction immediately below the sort:\n$block")
    if (printPlan) {
      System.err.println(s"Executed noop plan:\n$plan\nSerialized native sort plan:\n$block")
    }
    sort
  }

  override def runCometBenchmark(args: Array[String]): Unit = {
    require(args.length <= 3, "Usage: [case] [batches] [samples]")
    val name = args.headOption.getOrElse("map-75")
    val workload = name match {
      case "map-75" => map(75)
      case "map-0" => map(0)
      case "list-short" => list("array(CAST(id % 251 AS INT))")
      case "list-empty" => list("CAST(array() AS ARRAY<INT>)")
      case _ => throw new IllegalArgumentException(s"Unknown case $name")
    }
    val batches = args.lift(1).map(_.toInt).getOrElse(12)
    val samples = args.lift(2).map(_.toInt).getOrElse(10)
    require(batches > 1 && samples > 0)
    val diagnostics = sys.env.get("COMET_BENCHMARK_DIAGNOSTICS").contains("1")
    val rows = batchSize.toLong * batches
    val cpu = ManagementFactory.getPlatformMXBean(classOf[OperatingSystemMXBean])
    require(cpu != null && cpu.getProcessCpuTime >= 0, "Process CPU time unavailable")
    val memory = spark.sparkContext.getConf.get("spark.memory.offHeap.size")
    val sparkOnly = CometConf.COMET_ENABLED.key -> "false"
    val comet = Seq(
      CometConf.COMET_ENABLED.key -> "true",
      CometConf.COMET_EXEC_ENABLED.key -> "true",
      CometConf.COMET_NATIVE_SCAN_ENABLED.key -> "true")

    val out = output.fold(System.out)(new java.io.PrintStream(_))
    withTempPath { dir =>
      withTempTable("parquetV1Table") {
        withSQLConf(sparkOnly) {
          prepareTable(
            dir,
            spark.range(0, rows, 1, 1).selectExpr("id", s"${workload.input} AS nested"))
        }
        out.println("case,lookup,offheap,sample,wall_ns,process_cpu_ns,spill_count,spilled_bytes")
        for (lookup <- workload.lookups) {
          def reportPhase(phase: String): Unit =
            if (diagnostics) System.err.println(s"$name / $lookup / $memory: $phase")

          // Sorting on the extracted array forces the optimizer to evaluate extraction first.
          def query =
            spark.sql(
              s"SELECT id, $lookup AS payload FROM parquetV1Table " +
                "SORT BY payload NULLS FIRST, id")
          reportPhase("Spark baseline collect")
          var expected = Seq.empty[Row]
          withSQLConf(sparkOnly) {
            expected = query.collect().toSeq
          }
          require(expected.size == rows)
          withSQLConf(comet: _*) {
            reportPhase("Comet parity collect")
            val df = query
            require(df.collect().toSeq == expected, s"Spark parity failed for $lookup")
            verifySort(df.queryExecution.executedPlan, workload.isMap)
            reportPhase("Warmup")
            CometListenerBusUtils.waitUntilEmpty(spark.sparkContext)
            for (_ <- 0 until 3) query.noop()
            CometListenerBusUtils.waitUntilEmpty(spark.sparkContext)

            for (iteration <- 0 until samples) {
              reportPhase(s"Noop sample $iteration")
              val sample = query
              var wallTime = 0L
              var cpuTime = 0L
              val plans = capturePlans {
                val cpuStart = cpu.getProcessCpuTime
                val start = System.nanoTime()
                sample.noop()
                wallTime = System.nanoTime() - start
                cpuTime = cpu.getProcessCpuTime - cpuStart
              }
              reportPhase(s"Metrics for sample $iteration")
              require(plans.size == 1, s"Expected one executed plan for $lookup")
              val metrics =
                verifySort(plans.head, workload.isMap, diagnostics && iteration == 0).metrics
              out.println(
                s"""$name,"$lookup",$memory,$iteration,$wallTime,$cpuTime,""" +
                  s"${metrics("spill_count").value},${metrics("spilled_bytes").value}")
            }
          }
        }
      }
    }
  }
}
