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

import java.io.File
import java.nio.charset.StandardCharsets
import java.util.Base64

import scala.collection.mutable
import scala.jdk.CollectionConverters._

import org.apache.hadoop.fs.Path
import org.apache.parquet.crypto.DecryptionPropertiesFactory
import org.apache.parquet.crypto.keytools.{KeyToolkit, PropertiesDrivenCryptoFactory}
import org.apache.parquet.crypto.keytools.mocks.InMemoryKMS
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.spark.CometListenerBusUtils
import org.apache.spark.SparkConf
import org.apache.spark.benchmark.Benchmark
import org.apache.spark.sql.{DataFrame, DataFrameWriter, Row, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{Alias, AttributeReference, Expression, Literal}
import org.apache.spark.sql.catalyst.optimizer.ConstantFolding
import org.apache.spark.sql.comet.CometPlanChecker
import org.apache.spark.sql.comet.util.Utils
import org.apache.spark.sql.execution.{ColumnarToRowExec, CommandResultExec, InputAdapter, LeafExecNode, ProjectExec, QueryExecution, SparkPlan, WholeStageCodegenExec}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.benchmark.SqlBasedBenchmark
import org.apache.spark.sql.execution.command.DataWritingCommandExec
import org.apache.spark.sql.execution.datasources.v2.V2TableWriteExec
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.DecimalType
import org.apache.spark.sql.util.QueryExecutionListener

import org.apache.comet.CometConf
import org.apache.comet.CometSparkSessionExtensions
import org.apache.comet.iceberg.IcebergReflection

trait CometBenchmarkBase
    extends SqlBasedBenchmark
    with AdaptiveSparkPlanHelper
    with CometPlanChecker {
  override def getSparkSession: SparkSession = {
    val conf = new SparkConf()
      .setAppName("CometReadBenchmark")
      // Since `spark.master` always exists, overrides this value
      .set("spark.master", sys.env.getOrElse("COMET_BENCHMARK_MASTER", "local[1]"))
      .setIfMissing("spark.driver.memory", "3g")
      .setIfMissing("spark.executor.memory", "3g")
      // Use Comet's shuffle manager so operators that require Comet shuffle can
      // run natively, notably aggregates planned as ObjectHashAggregate such as
      // percentile and approx_percentile. `spark.shuffle.manager` is static and
      // must be set before the context starts. CometShuffleManager falls back to
      // Spark's shuffle when Comet is disabled, so the Spark baseline cases are
      // unaffected.
      .set(
        "spark.shuffle.manager",
        "org.apache.spark.sql.comet.execution.shuffle.CometShuffleManager")
      // Off-heap memory is disabled, so Comet runs in on-heap mode, which must be enabled
      // explicitly or Comet stays disabled.
      .set("spark.comet.exec.onHeap.enabled", "true")

    val sparkSession = SparkSession
      .builder()
      .config(conf)
      .withExtensions(new CometSparkSessionExtensions)
      .getOrCreate()

    // Set default configs. Individual cases will change them if necessary.
    sparkSession.conf.set(SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key, "true")
    sparkSession.conf.set(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key, "true")
    sparkSession.conf.set(CometConf.COMET_ENABLED.key, "false")
    sparkSession.conf.set(CometConf.COMET_EXEC_ENABLED.key, "false")
    // Benchmarks use invalid input values that should produce NULL, not exceptions
    sparkSession.conf.set(SQLConf.ANSI_ENABLED.key, "false")
    // Comet falls back to Spark for any Parquet scan of a ShortType column unless this check is
    // disabled, because the column may hold an unsigned UINT_8. Benchmark tables are written by
    // Spark, where ShortType is always a signed INT16, so the check only turns Comet cases that
    // read a ShortType column into Spark measurements.
    sparkSession.conf.set(CometConf.COMET_PARQUET_UNSIGNED_SMALL_INT_CHECK.key, "false")

    sparkSession
  }

  def runCometBenchmark(args: Array[String]): Unit

  override def runBenchmarkSuite(mainArgs: Array[String]): Unit = {
    runCometBenchmark(mainArgs)
  }

  protected val tbl = "comet_table"

  protected def withTempTable(tableNames: String*)(f: => Unit): Unit = {
    try f
    finally tableNames.foreach(spark.catalog.dropTempView)
  }

  protected def runBenchmarkWithTable(
      benchmarkName: String,
      values: Int,
      useDictionary: Boolean = false)(f: Int => Any): Unit = {
    withTempTable(tbl) {
      import spark.implicits._
      // Derive the values from the row id with a pure function rather than a random number
      // generator, so that results are comparable across runs. Seeding a driver-side `Random`
      // would not work here: the closure runs per row on the executor.
      spark
        .range(values.toLong)
        .map(i =>
          if (useDictionary) CometBenchmarkBase.mix64(i) % 5 else CometBenchmarkBase.mix64(i))
        .createOrReplaceTempView(tbl)
      runBenchmark(benchmarkName)(f(values))
    }
  }

  /**
   * Runs an expression benchmark with standard cases: Spark, Comet. This provides a consistent
   * benchmark structure for expression evaluation.
   *
   * @param name
   *   Benchmark name
   * @param cardinality
   *   Number of rows being processed
   * @param query
   *   SQL query to benchmark
   * @param extraCometConfigs
   *   Additional configurations to apply for the Comet case (optional)
   */
  final def runExpressionBenchmark(
      name: String,
      cardinality: Long,
      query: String,
      extraCometConfigs: Map[String, String] = Map.empty): Unit = {
    val benchmark = new Benchmark(name, cardinality, output = output)

    // Constant folding is excluded so that expressions over literal arguments are still evaluated
    // per row. It must be excluded for both arms: if only Comet excludes it, Spark folds the
    // expression away and does no per-row work, and the comparison is meaningless.
    val noConstantFolding =
      SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> excludedRulesWith(ConstantFolding.ruleName)

    val sparkConfigs = Seq(noConstantFolding, CometConf.COMET_ENABLED.key -> "false")

    val cometConfigs = Seq(
      noConstantFolding,
      CometConf.COMET_ENABLED.key -> "true",
      CometConf.COMET_EXEC_ENABLED.key -> "true") ++ extraCometConfigs

    // Check that the benchmarked expression survives optimization into the Spark baseline plan.
    // The query is not executed: before execution `stripAQEPlan` yields the initial physical
    // plan, which already carries the projections this check inspects.
    withSQLConf(sparkConfigs: _*) {
      val plan = stripAQEPlan(spark.sql(query).queryExecution.executedPlan)
      if (isTrivialPlan(plan)) {
        warn(
          benchmark,
          """WARNING: the Spark baseline plan does no work beyond scanning and projecting
            |columns, so this case is not measuring an expression. The expression was most
            |likely removed by the optimizer.
            |Spark plan:""".stripMargin + "\n" + plan.treeString)
      }
      val rowInvariant = rowInvariantProjections(plan)
      if (rowInvariant.nonEmpty) {
        warn(
          benchmark,
          s"""WARNING: these projections reference no input column, so their value is the same
             |for every row: ${rowInvariant.mkString(", ")}
             |An engine may evaluate them once per batch and broadcast the result rather than
             |per row, so the two arms are not necessarily doing comparable work. Benchmark the
             |expression over a column instead.""".stripMargin)
      }
    }

    // Check that the plan is fully Comet native before running the benchmark. Unlike the check
    // above this one does execute the query, because AQE can re-plan a join after the first
    // stage completes and the Comet operators are what we are checking for.
    checkCometPlan(benchmark, query, cometConfigs)

    benchmark.addCase("Spark") { _ =>
      withSQLConf(sparkConfigs: _*) {
        spark.sql(query).noop()
      }
    }

    benchmark.addCase("Comet") { _ =>
      withSQLConf(cometConfigs: _*) {
        spark.sql(query).noop()
      }
    }

    benchmark.run()
  }

  private[benchmark] def checkCometPlan(
      benchmark: Benchmark,
      query: String,
      cometConfigs: Seq[(String, String)]): SparkPlan = {
    var executedPlan: SparkPlan = null
    withSQLConf(cometConfigs: _*) {
      // Capture and inspect the query subtree of the same noop() write that the benchmark times.
      // Calling df.noop() leaves df's own plan unfinalized, and executing df directly can plan
      // differently from the noop write (e.g. CollectLimit instead of GlobalLimit).
      val plans = capturePlans {
        spark.sql(query).noop()
      }
      executedPlan = noopQueryPlan(plans)
      val plan = stripAQEPlan(executedPlan)
      findFirstNonCometOperator(plan).foreach { op =>
        warn(
          benchmark,
          s"""WARNING: the Comet plan is NOT fully Comet native, so the Comet case below is
             |partly or wholly measuring Spark.
             |First non-Comet operator: ${op.nodeName}
             |Comet plan:""".stripMargin + "\n" + plan.treeString)
      }
    }
    executedPlan
  }

  private def noopQueryPlan(plans: Seq[SparkPlan]): SparkPlan = {
    def extract(plan: SparkPlan): Option[SparkPlan] = plan match {
      case c: CommandResultExec => extract(c.commandPhysicalPlan)
      case w: V2TableWriteExec => Some(w.query)
      case w: DataWritingCommandExec => Some(w.child)
      case _ => None
    }
    plans.flatMap(extract).lastOption.getOrElse {
      throw new IllegalStateException(
        s"Expected a noop write plan, captured ${plans.size} plan(s):\n" +
          plans.map(_.treeString).mkString("\n--\n"))
    }
  }

  /**
   * Returns the value of `spark.sql.optimizer.excludedRules` with `rule` appended, so that
   * benchmark-specific exclusions do not clobber exclusions already configured by the caller.
   */
  protected def excludedRulesWith(rule: String): String =
    (Utils.stringToSeq(spark.conf.get(SQLConf.OPTIMIZER_EXCLUDED_RULES.key, "")) :+ rule).distinct
      .mkString(",")

  /**
   * Returns true if the plan does nothing but scan and emit columns, which means the benchmarked
   * expression was removed by the optimizer and the case measures nothing.
   *
   * Any node other than a scan, projection or row conversion counts as real work, so joins,
   * aggregates and filters are never reported as trivial even when they project bare attributes.
   */
  private def isTrivialPlan(plan: SparkPlan): Boolean = !plan.exists {
    case p: ProjectExec => p.projectList.exists(expr => !isTrivialExpr(expr))
    case _: ColumnarToRowExec | _: WholeStageCodegenExec | _: InputAdapter | _: LeafExecNode =>
      false
    case _ => true
  }

  /** A projection that copies a column or emits a constant, doing no per-row work. */
  private def isTrivialExpr(expr: Expression): Boolean = expr match {
    case _: AttributeReference | _: Literal => true
    case Alias(_: AttributeReference | _: Literal, _) => true
    case _ => false
  }

  /**
   * Projections whose value is the same for every row, because they reference no input column.
   *
   * An engine is free to evaluate these once per batch and broadcast the result, and engines
   * differ on whether they do. Comet's native `space` takes a `ColumnarValue::Scalar` and builds
   * one string per batch, while Spark's `StringSpace` calls `UTF8String.blankString` per row. The
   * two plans look identical, so nothing else here can tell them apart.
   *
   * Nondeterministic expressions are excluded: `rand()` also references no column but genuinely
   * evaluates per row.
   */
  private def rowInvariantProjections(plan: SparkPlan): Seq[Expression] =
    plan
      .collect { case p: ProjectExec => p }
      .flatMap(_.projectList)
      .filter(expr => expr.references.isEmpty && expr.deterministic && !isTrivialExpr(expr))

  /**
   * Writes a warning to the benchmark results file as well as the console. `Benchmark.out` tees
   * the two, and writing through it keeps the warning ordered against the results table that
   * `Benchmark.run` writes to the same stream.
   */
  protected def warn(benchmark: Benchmark, message: String): Unit = {
    val border = "=" * 80
    benchmark.out.println(s"\n$border\n$message\n$border")
  }

  /** The executed plan of every query that succeeded while `action` ran. */
  protected def capturePlans(action: => Unit): Seq[SparkPlan] = {
    val captured = mutable.Buffer.empty[SparkPlan]
    val listener = new QueryExecutionListener {
      override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit =
        captured += qe.executedPlan
      override def onFailure(
          funcName: String,
          qe: QueryExecution,
          exception: Exception): Unit = {}
    }
    CometListenerBusUtils.waitUntilEmpty(spark.sparkContext)
    spark.listenerManager.register(listener)
    try {
      action
      // The listener bus delivers asynchronously, so the plans are not all in hand until it has
      // drained.
      CometListenerBusUtils.waitUntilEmpty(spark.sparkContext)
    } finally {
      spark.listenerManager.unregister(listener)
    }
    captured.toSeq
  }

  /** Applies `f` to every node of `plans`, including AQE query stages and subqueries. */
  protected def collectAcross[A](plans: Seq[SparkPlan])(
      f: PartialFunction[SparkPlan, A]): Seq[A] =
    plans.flatMap(plan => collectWithSubqueries(plan)(f))

  protected def isComet(plan: SparkPlan): Boolean = plan.nodeName.startsWith("Comet")

  protected val rowGroupPruningScanConfigs: Seq[(String, String)] = Seq(
    CometConf.COMET_ENABLED.key -> "true",
    CometConf.COMET_EXEC_ENABLED.key -> "true",
    CometConf.COMET_NATIVE_SCAN_ENABLED.key -> "true",
    CometConf.COMET_BATCH_SIZE.key -> "4096",
    CometConf.COMET_PARQUET_ROW_FILTER_PUSHDOWN_ENABLED.key -> "false",
    CometConf.COMET_RESPECT_DATAFUSION_CONFIGS.key -> "true",
    "spark.comet.datafusion.execution.parquet.enable_page_index" -> "false",
    SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
    SQLConf.LEAF_NODE_DEFAULT_PARALLELISM.key -> "1",
    SQLConf.FILES_OPEN_COST_IN_BYTES.key -> "4194304")

  protected def inspectParquetFixture(directory: String, expectedFiles: Int): (Long, Seq[Int]) = {
    val path = new Path(directory)
    val files = path
      .getFileSystem(spark.sessionState.newHadoopConf())
      .listStatus(path)
      .filter(_.getPath.getName.endsWith(".parquet"))
    require(
      files.length == expectedFiles,
      s"Expected $expectedFiles files, found ${files.length}")
    val rowGroups = files.toSeq.map { file =>
      val reader = ParquetFileReader.open(
        HadoopInputFile.fromPath(file.getPath, spark.sessionState.newHadoopConf()))
      try reader.getFooter.getBlocks.asScala.size
      finally reader.close()
    }
    require(rowGroups.forall(_ > 1), s"Expected multiple row groups per file: $rowGroups")
    (files.map(_.getLen).max, rowGroups)
  }

  protected def formatParquetReaderMetrics(metrics: Map[String, SQLMetric]): Seq[String] =
    Seq(
      "output_rows",
      "bytes_scanned",
      "scan_io_data_bytes",
      "scan_io_metadata_bytes",
      "row_groups_pruned_dynamic_filter",
      "row_groups_pruned_statistics",
      "page_index_rows_pruned",
      "pushdown_rows_pruned")
      .map(name => s"$name=${metrics(name).value}")

  protected def addParquetScanCases(
      benchmark: Benchmark,
      query: String,
      caseSuffix: String = "",
      extraConf: Map[String, String] = Map.empty): Unit = {
    val suffix = if (caseSuffix.nonEmpty) s" ($caseSuffix)" else ""

    benchmark.addCase(s"SQL Parquet - Spark$suffix") { _ =>
      withSQLConf(extraConf.toSeq: _*) {
        spark.sql(query).noop()
      }
    }

    benchmark.addCase(s"SQL Parquet - Comet$suffix") { _ =>
      withSQLConf(
        (extraConf ++ Map(
          CometConf.COMET_ENABLED.key -> "true",
          CometConf.COMET_EXEC_ENABLED.key -> "true")).toSeq: _*) {
        spark.sql(query).noop()
      }
    }
  }

  protected def prepareTable(dir: File, df: DataFrame, partition: Option[String] = None): Unit = {
    val testDf = if (partition.isDefined) {
      df.write.partitionBy(partition.get)
    } else {
      df.write
    }

    saveAsParquetV1Table(testDf, dir.getCanonicalPath + "/parquetV1")
  }

  protected def saveAsParquetV1Table(df: DataFrameWriter[Row], dir: String): Unit = {
    df.mode("overwrite").option("compression", "snappy").parquet(dir)
    spark.read.parquet(dir).createOrReplaceTempView("parquetV1Table")
  }

  protected def prepareEncryptedTable(
      dir: File,
      df: DataFrame,
      partition: Option[String] = None): Unit = {
    val testDf = if (partition.isDefined) {
      df.write.partitionBy(partition.get)
    } else {
      df.write
    }

    saveAsEncryptedParquetV1Table(testDf, dir.getCanonicalPath + "/parquetV1")
  }

  /**
   * The catalog name the Iceberg benchmarks register, unless one of them asks for another.
   * `final` so that it is a compile-time constant and a subclass field can initialise from it.
   */
  protected final val defaultIcebergCatalog = "benchmark_cat"

  /**
   * Whether the Iceberg Spark runtime is on the classpath, which every Iceberg benchmark needs.
   */
  protected def icebergOnClasspath: Boolean =
    try {
      IcebergReflection.loadClass("org.apache.iceberg.spark.SparkCatalog")
      true
    } catch {
      case _: ClassNotFoundException => false
    }

  /**
   * Registers `catalog` as a Hadoop catalog rooted at `warehouseDir`.
   *
   * Every Iceberg benchmark needs these three settings and the same three lines were being
   * repeated in each of them, which is how one of them came to register `bench_cat` while the
   * rest register `benchmark_cat`.
   */
  protected def configureIcebergHadoopCatalog(
      warehouseDir: File,
      catalog: String = defaultIcebergCatalog): Unit = {
    spark.conf.set(s"spark.sql.catalog.$catalog", "org.apache.iceberg.spark.SparkCatalog")
    spark.conf.set(s"spark.sql.catalog.$catalog.type", "hadoop")
    spark.conf.set(s"spark.sql.catalog.$catalog.warehouse", warehouseDir.getAbsolutePath)
  }

  protected def prepareIcebergTable(
      dir: File,
      df: DataFrame,
      tableName: String = "icebergTable",
      partition: Option[String] = None): Unit = {
    val warehouseDir = new File(dir, "iceberg-warehouse")
    configureIcebergHadoopCatalog(warehouseDir)

    val fullTableName = s"$defaultIcebergCatalog.db.$tableName"

    // Drop table if exists
    spark.sql(s"DROP TABLE IF EXISTS $fullTableName")

    // Create a temp view from the DataFrame
    df.createOrReplaceTempView("temp_df_for_iceberg")

    // Create Iceberg table from temp view
    val partitionClause = partition.map(p => s"PARTITIONED BY ($p)").getOrElse("")
    spark.sql(s"""
      CREATE TABLE $fullTableName
      USING iceberg
      TBLPROPERTIES ('format-version'='2', 'write.parquet.compression-codec' = 'snappy')
      $partitionClause
      AS SELECT * FROM temp_df_for_iceberg
    """)

    // Create temp view for benchmarking
    spark.table(fullTableName).createOrReplaceTempView(tableName)

    spark.catalog.dropTempView("temp_df_for_iceberg")
  }

  protected def saveAsEncryptedParquetV1Table(df: DataFrameWriter[Row], dir: String): Unit = {
    val encoder = Base64.getEncoder
    val footerKey =
      encoder.encodeToString("0123456789012345".getBytes(StandardCharsets.UTF_8))
    val key1 = encoder.encodeToString("1234567890123450".getBytes(StandardCharsets.UTF_8))
    val cryptoFactoryClass =
      "org.apache.parquet.crypto.keytools.PropertiesDrivenCryptoFactory"
    withSQLConf(
      DecryptionPropertiesFactory.CRYPTO_FACTORY_CLASS_PROPERTY_NAME -> cryptoFactoryClass,
      KeyToolkit.KMS_CLIENT_CLASS_PROPERTY_NAME ->
        "org.apache.parquet.crypto.keytools.mocks.InMemoryKMS",
      InMemoryKMS.KEY_LIST_PROPERTY_NAME ->
        s"footerKey: ${footerKey}, key1: ${key1}") {
      df.mode("overwrite")
        .option("compression", "snappy")
        .option(PropertiesDrivenCryptoFactory.COLUMN_KEYS_PROPERTY_NAME, "key1: id")
        .option(PropertiesDrivenCryptoFactory.FOOTER_KEY_PROPERTY_NAME, "footerKey")
        .parquet(dir)
      spark.read.parquet(dir).createOrReplaceTempView("parquetV1Table")
    }
  }

  protected def makeDecimalDataFrame(
      values: Int,
      decimal: DecimalType,
      useDictionary: Boolean): DataFrame = {
    import spark.implicits._

    val div = if (useDictionary) 5 else values
    spark
      .range(values.toLong)
      .map(_ % div)
      .select((($"value" - 500) / 100.0) cast decimal as Symbol("dec"))
  }
}

object CometBenchmarkBase {

  private[benchmark] def onOffModes(onFirst: Boolean): Seq[(String, Boolean)] = {
    if (onFirst) {
      Seq("ON" -> true, "OFF" -> false, "ON (repeat)" -> true)
    } else {
      Seq("OFF" -> false, "ON" -> true, "OFF (repeat)" -> false)
    }
  }

  /**
   * SplitMix64 finalizer, used to turn a row id into a well distributed pseudo-random value.
   *
   * This lives in the companion object rather than the trait because referencing a trait method
   * from a Dataset closure captures `this`, which is not serializable.
   */
  def mix64(value: Long): Long = {
    var z = value + 0x9e3779b97f4a7c15L
    z = (z ^ (z >>> 30)) * 0xbf58476d1ce4e5b9L
    z = (z ^ (z >>> 27)) * 0x94d049bb133111ebL
    z ^ (z >>> 31)
  }
}
