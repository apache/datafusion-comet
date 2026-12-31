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

import java.io.File
import java.net.URI
import java.nio.charset.StandardCharsets.UTF_8
import java.util.UUID
import java.util.concurrent.atomic.AtomicLong

import scala.jdk.CollectionConverters._
import scala.util.Using

import org.apache.hadoop.fs.Path
import org.apache.iceberg.data.IcebergGenerics
import org.apache.iceberg.expressions.Expressions
import org.apache.iceberg.spark.Spark3Util
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.spark.{CometListenerBusUtils, SparkEnv}
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.sql.{CometTestBase, DataFrame, Row}
import org.apache.spark.sql.catalyst.expressions.{Ascending, DynamicPruningExpression, SortOrder}
import org.apache.spark.sql.comet._
import org.apache.spark.sql.comet.execution.shuffle.{CometNativeShuffle, CometShuffleExchangeExec}
import org.apache.spark.sql.execution.{InSubqueryExec, LocalTableScanExec, ReusedSubqueryExec, SparkPlan, SubqueryAdaptiveBroadcastExec, SubqueryBroadcastExec, SubqueryExec}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, AdaptiveSparkPlanHelper, AQEShuffleReadExec, BroadcastQueryStageExec}
import org.apache.spark.sql.execution.datasources.parquet.ParquetUtils
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.execution.exchange.{ReusedExchangeExec, ShuffleExchangeExec, ShuffleExchangeLike}
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, ByteType, DataType, FloatType, IntegerType, LongType, ShortType, StringType, StructField, StructType, TimestampNTZType, TimestampType}

import org.apache.comet.CometSparkSessionExtensions.{isSpark40Plus, isSpark41Plus, isSpark42Plus}
import org.apache.comet.IcebergScanPlanData.{distinctResiduals, fileScanTaskCount, partitionPools, partitionScans, storedPools}
import org.apache.comet.cloud.s3.MinioLocationScopedCredentialProvider
import org.apache.comet.iceberg.{IcebergReflection, RESTCatalogHelper}
import org.apache.comet.rules.CometScanRule
import org.apache.comet.serde.{OperatorOuterClass, QueryPlanSerde}
import org.apache.comet.testing.{FuzzDataGenerator, SchemaGenOptions}

/**
 * Test suite for native Iceberg scan using FileScanTasks and iceberg-rust.
 *
 * Note: Requires Iceberg dependencies to be added to pom.xml
 */
class CometIcebergNativeSuite
    extends CometTestBase
    with RESTCatalogHelper
    with AdaptiveSparkPlanHelper
    with CometIcebergTestBase {

  /** Collects all CometIcebergNativeScanExec nodes from a plan */
  private def collectIcebergNativeScans(plan: SparkPlan): Seq[CometIcebergNativeScanExec] = {
    collect(plan) { case scan: CometIcebergNativeScanExec =>
      scan
    }
  }

  private def assertSingleNativeScan(cometPlan: SparkPlan): Unit = {
    val scans = collectIcebergNativeScans(cometPlan)
    assert(
      scans.length == 1,
      s"Expected exactly 1 CometIcebergNativeScanExec but found ${scans.length}. Plan:\n$cometPlan")
  }

  /** Verifies query correctness and that exactly one CometIcebergNativeScanExec is used. */
  private def checkIcebergNativeScan(query: String): Unit = {
    val (_, cometPlan) = checkSparkAnswer(query)
    assertSingleNativeScan(cometPlan)
  }

  /**
   * [[checkIcebergNativeScan]] with two-row batches, which also checks that the native scan emits
   * more than one batch, so values carried across batch boundaries are compared with Spark.
   */
  private def checkIcebergNativeScanInSmallBatches(query: String): Unit =
    withSQLConf(CometConf.COMET_BATCH_SIZE.key -> "2") {
      checkIcebergNativeScan(query)
      val scan = collectIcebergNativeScans(sql(query).queryExecution.executedPlan).head
      val batchRows = scan.executeColumnar().map(_.numRows()).collect()
      assert(batchRows.length > 1 && batchRows.forall(_ <= 2), batchRows.mkString(", "))
    }

  /** DataFrame variant of [[checkIcebergNativeScan]] for reads needing per-read options. */
  private def checkIcebergNativeScan(df: => DataFrame): Unit = {
    val (_, cometPlan) = checkSparkAnswer(df)
    assertSingleNativeScan(cometPlan)
  }

  /**
   * [[checkIcebergNativeScan]] with nested schema pruning off, so the scan reads its full schema.
   */
  private def checkFullSchemaNativeScan(query: String): Unit =
    withSQLConf(CometConf.COMET_ICEBERG_NESTED_SCHEMA_PRUNING_ENABLED.key -> "false") {
      checkIcebergNativeScan(query)
    }

  /** [[checkIcebergNativeScan]] with nested schema pruning on, as by default, and then off. */
  private def checkPrunedAndFullReads(query: String): Unit = {
    checkIcebergNativeScan(query)
    checkFullSchemaNativeScan(query)
  }

  /**
   * Asserts a query stays native even when its DPP filter falls back (SMJ / non-Comet BHJ / reuse
   * disabled), where only the runtime filter, not the scan, reverts to Spark.
   */
  private def assertIcebergNativeScanPresent(cometPlan: SparkPlan): Unit =
    assert(
      collectIcebergNativeScans(cometPlan).nonEmpty,
      s"Expected a native Iceberg scan but found none. Plan:\n$cometPlan")

  /** Verifies query correctness and that it falls back to Spark for the given reason. */
  private def checkIcebergNativeScanFallback(query: String, reason: String): Unit = {
    val (_, cometPlan) = checkSparkAnswer(query)
    assert(
      collectIcebergNativeScans(cometPlan).isEmpty,
      s"Expected fallback to Spark ($reason) but found a CometIcebergNativeScanExec. " +
        s"Plan:\n$cometPlan")
  }

  /**
   * Verifies query correctness and that it reads `scans` native Iceberg scans, for a query that
   * reads the same table more than once.
   */
  private def checkIcebergNativeScans(query: String, scans: Int): Unit = {
    val (_, cometPlan) = checkSparkAnswer(query)
    assert(
      collectIcebergNativeScans(cometPlan).length == scans,
      s"Expected $scans CometIcebergNativeScanExec nodes. Plan:\n$cometPlan")
  }

  /**
   * Verifies query correctness and that it falls back to Spark because a projected column has
   * structs, listed in `structs` by path (for example `items.element`), whose fields were all
   * added after some data files were written.
   */
  private def checkNestedFieldEvolutionFallback(query: String, structs: String): Unit = {
    val (_, cometPlan) =
      checkSparkAnswerAndFallbackReason(query, s"differently from Spark: $structs")
    assert(
      collectIcebergNativeScans(cometPlan).isEmpty,
      s"Expected fallback to Spark but found a CometIcebergNativeScanExec. Plan:\n$cometPlan")
  }

  /** Counts non-overlapping occurrences of `needle` within `haystack`. */
  private def countByteOccurrences(haystack: Array[Byte], needle: Array[Byte]): Int = {
    require(needle.nonEmpty, "needle must be non-empty")
    var count = 0
    var i = 0
    while (i <= haystack.length - needle.length) {
      var j = 0
      while (j < needle.length && haystack(i + j) == needle(j)) j += 1
      if (j == needle.length) {
        count += 1
        i += needle.length
      } else {
        i += 1
      }
    }
    count
  }

  /** Opens the Parquet footer of the file at `path`, runs `f` on it, and always closes it. */
  private def withParquetReader[T](path: String)(f: ParquetFileReader => T): T =
    Using.resource(
      ParquetFileReader.open(
        HadoopInputFile.fromPath(new Path(path), spark.sessionState.newHadoopConf())))(f)

  test("create and query simple Iceberg table with Hadoop catalog") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.hadoop_catalog" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.hadoop_catalog.type" -> "hadoop",
        "spark.sql.catalog.hadoop_catalog.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE hadoop_catalog.db.test_table (
            id INT,
            name STRING,
            value DOUBLE
          ) USING iceberg
        """)

        spark.sql("""
          INSERT INTO hadoop_catalog.db.test_table
          VALUES (1, 'Alice', 10.5), (2, 'Bob', 20.3), (3, 'Charlie', 30.7)
        """)

        checkIcebergNativeScan("SELECT * FROM hadoop_catalog.db.test_table ORDER BY id")

        spark.sql("DROP TABLE hadoop_catalog.db.test_table")
      }
    }
  }

  test("filter pushdown - equality predicates") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.filter_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.filter_cat.type" -> "hadoop",
        "spark.sql.catalog.filter_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE filter_cat.db.filter_test (
            id INT,
            name STRING,
            value DOUBLE,
            active BOOLEAN
          ) USING iceberg
        """)

        spark.sql("""
          INSERT INTO filter_cat.db.filter_test VALUES
          (1, 'Alice', 10.5, true),
          (2, 'Bob', 20.3, false),
          (3, 'Charlie', 30.7, true),
          (4, 'Diana', 15.2, false),
          (5, 'Eve', 25.8, true)
        """)

        checkIcebergNativeScan("SELECT * FROM filter_cat.db.filter_test WHERE id = 3")

        checkIcebergNativeScan("SELECT * FROM filter_cat.db.filter_test WHERE name = 'Bob'")

        checkIcebergNativeScan("SELECT * FROM filter_cat.db.filter_test WHERE active = true")

        spark.sql("DROP TABLE filter_cat.db.filter_test")
      }
    }
  }

  test("filter pushdown - comparison operators") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.filter_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.filter_cat.type" -> "hadoop",
        "spark.sql.catalog.filter_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE filter_cat.db.comparison_test (
            id INT,
            value BIGINT
          ) USING iceberg
        """)

        spark.sql("""
          INSERT INTO filter_cat.db.comparison_test VALUES
          (1, 10), (2, 20), (3, 30), (4, 15), (5, 25)
        """)

        checkIcebergNativeScan("SELECT * FROM filter_cat.db.comparison_test WHERE value > 20")

        checkIcebergNativeScan("SELECT * FROM filter_cat.db.comparison_test WHERE value >= 20")

        checkIcebergNativeScan("SELECT * FROM filter_cat.db.comparison_test WHERE value < 20")

        checkIcebergNativeScan("SELECT * FROM filter_cat.db.comparison_test WHERE value <= 20")

        checkIcebergNativeScan("SELECT * FROM filter_cat.db.comparison_test WHERE id != 3")

        spark.sql("DROP TABLE filter_cat.db.comparison_test")
      }
    }
  }

  test("filter pushdown - AND/OR combinations") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.filter_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.filter_cat.type" -> "hadoop",
        "spark.sql.catalog.filter_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE filter_cat.db.logical_test (
            id INT,
            category STRING,
            value BIGINT
          ) USING iceberg
        """)

        spark.sql("""
          INSERT INTO filter_cat.db.logical_test VALUES
          (1, 'A', 10), (2, 'B', 20), (3, 'A', 30),
          (4, 'B', 15), (5, 'A', 25), (6, 'C', 35)
        """)

        checkIcebergNativeScan(
          "SELECT * FROM filter_cat.db.logical_test WHERE category = 'A' AND value > 20")

        checkIcebergNativeScan(
          "SELECT * FROM filter_cat.db.logical_test WHERE category = 'B' OR value > 30")

        checkIcebergNativeScan("""SELECT * FROM filter_cat.db.logical_test
             WHERE (category = 'A' AND value > 20) OR category = 'C'""")

        spark.sql("DROP TABLE filter_cat.db.logical_test")
      }
    }
  }

  test("filter pushdown - NULL checks") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.filter_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.filter_cat.type" -> "hadoop",
        "spark.sql.catalog.filter_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE filter_cat.db.null_test (
            id INT,
            optional_value DOUBLE
          ) USING iceberg
        """)

        spark.sql("""
          INSERT INTO filter_cat.db.null_test VALUES
          (1, 10.5), (2, NULL), (3, 30.7), (4, NULL), (5, 25.8)
        """)

        checkIcebergNativeScan(
          "SELECT * FROM filter_cat.db.null_test WHERE optional_value IS NULL")

        checkIcebergNativeScan(
          "SELECT * FROM filter_cat.db.null_test WHERE optional_value IS NOT NULL")

        spark.sql("DROP TABLE filter_cat.db.null_test")
      }
    }
  }

  // #7138: predicates that reach the native scan and drop rows from a file storing a narrower
  // type, unless the scan stops pushing that file's residual.
  private val narrowFilePredicates = Seq(
    "id > 0",
    "id < 3",
    "id >= 2 AND id <= 3",
    "id IN (1, 2)",
    "id IN (1, 3000000000)",
    "id < 3000000000",
    "id != 3000000000",
    "NOT (id = 2)",
    "d IN (1.5, 4.0)",
    "d != 1.5",
    "id > 0 OR d IN (1.5, 4.0)",
    "id > 0 AND d != 1.5")

  // DOUBLE range predicates stay above the scan (#7136, #7588), so the narrow-type check never
  // sees them.
  private val narrowFileUnpushedPredicates =
    Seq("d > 0.1", "d < 2.0", "id > 0 OR d < 2.0", "id > 0 AND d >= 0")

  // Equality is safe on a narrower file, so it stays pushed.
  private val equalityPredicates = Seq("id = 2", "d = 1.5")

  /** Runs `query` against Spark and returns its native scan's `narrow_type_splits`. */
  private def narrowTypeSplits(query: String): Long = {
    val (_, cometPlan) = checkSparkAnswer(query)
    assertSingleNativeScan(cometPlan)
    collectIcebergNativeScans(cometPlan).head.metrics("narrow_type_splits").value
  }

  private def checkNarrowFileScans(table: String, predicates: Seq[String], splits: Long): Unit =
    predicates.foreach { p =>
      assert(narrowTypeSplits(s"SELECT * FROM $table WHERE $p") == splits, p)
    }

  private def withNarrowFileCatalog(f: File => Unit): Unit =
    withHadoopCatalog("narrow_cat") {
      withSQLConf(
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true")(withTempIcebergDir(f))
    }

  /**
   * Writes `rows` as one Parquet file and appends it to `table` through the Java API, which does
   * not check the file's types against the table schema. Returns the file's Parquet schema.
   */
  private def appendParquetFile(
      table: String,
      dir: File,
      schema: StructType,
      rows: Seq[Row]): org.apache.parquet.schema.MessageType = {
    val out = new File(dir, s"import_${UUID.randomUUID()}").getAbsolutePath
    spark.createDataFrame(spark.sparkContext.parallelize(rows, 1), schema).write.parquet(out)
    val file = new File(out).listFiles().filter(_.getName.endsWith(".parquet")).head
    val icebergTable = Spark3Util.loadIcebergTable(spark, table)
    icebergTable
      .newAppend()
      .appendFile(
        org.apache.iceberg.DataFiles
          .builder(icebergTable.spec())
          .withPath(file.getAbsolutePath)
          .withFileSizeInBytes(file.length())
          .withRecordCount(rows.size.toLong)
          .withFormat(org.apache.iceberg.FileFormat.PARQUET)
          .build())
      .commit()
    withParquetReader(file.getAbsolutePath)(_.getFooter.getFileMetaData.getSchema)
  }

  private def parquetFieldId(id: Int): org.apache.spark.sql.types.Metadata =
    new org.apache.spark.sql.types.MetadataBuilder()
      .putLong(ParquetUtils.FIELD_ID_METADATA_KEY, id.toLong)
      .build()

  test("residuals keep rows from files written before a type promotion (#7138)") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withNarrowFileCatalog { _ =>
      val table = "narrow_cat.db.promoted"
      spark.sql(s"CREATE TABLE $table (id INT, d FLOAT) USING iceberg")
      // One file, so each predicate below affects exactly one split.
      spark.sql(s"""
        INSERT INTO $table SELECT /*+ COALESCE(1) */ * FROM VALUES
        (1, 0.1), (2, 1.5), (3, 2.5), (NULL, NULL) AS v(id, d)
      """)
      // Before the promotion, the file stores the table's types.
      checkNarrowFileScans(table, Seq("id > 1 AND d != 2.0"), splits = 0)

      spark.sql(s"ALTER TABLE $table ALTER COLUMN id TYPE BIGINT")
      spark.sql(s"ALTER TABLE $table ALTER COLUMN d TYPE DOUBLE")
      spark.sql(s"INSERT INTO $table VALUES (4, 4.0), (5, 5.0)")
      checkNarrowFileScans(table, narrowFilePredicates, splits = 1)
      checkNarrowFileScans(table, equalityPredicates ++ narrowFileUnpushedPredicates, splits = 0)

      // With the check off, the scan pushes the residual to every file.
      withSQLConf(CometConf.COMET_ICEBERG_NARROW_TYPE_CHECK_ENABLED.key -> "false") {
        val df = spark.sql(s"SELECT * FROM $table WHERE id > 0")
        df.collect()
        val scan = collectIcebergNativeScans(df.queryExecution.executedPlan).head
        assert(scan.metrics("narrow_type_splits").value == 0)
      }

      // VERSION AS OF reads with the snapshot's schema. Once id is dropped and added back, only
      // that schema says the first file stores the filtered id narrower.
      val snapshot = latestSnapshotId(table)
      spark.sql(s"ALTER TABLE $table DROP COLUMN id")
      spark.sql(s"ALTER TABLE $table ADD COLUMN id INT")
      checkNarrowFileScans(s"$table VERSION AS OF $snapshot", narrowFilePredicates, splits = 1)
    }
  }

  // iceberg-rust's page index skips every page of a narrower file, as it skips the only page of
  // each file in the test above.
  test("residuals keep rows from every page of a file written before a type promotion (#7138)") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withNarrowFileCatalog { _ =>
      val table = "narrow_cat.db.promoted_pages"
      spark.sql(s"""
        CREATE TABLE $table (id INT, d FLOAT) USING iceberg
        TBLPROPERTIES ('write.parquet.page-row-limit' = '100')
      """)
      spark
        .range(600)
        .selectExpr("CAST(id AS INT) AS id", "CAST(id AS FLOAT) AS d")
        .coalesce(1)
        .writeTo(table)
        .append()
      val files = spark.sql(s"SELECT file_path FROM $table.files").collect().map(_.getString(0))
      assert(files.length == 1, files.mkString(", "))
      val pages = withParquetReader(files.head) { reader =>
        reader.readOffsetIndex(reader.getRowGroups.get(0).getColumns.get(0)).getPageCount
      }
      assert(pages > 1, s"id is stored in $pages page")

      spark.sql(s"ALTER TABLE $table ALTER COLUMN id TYPE BIGINT")
      spark.sql(s"ALTER TABLE $table ALTER COLUMN d TYPE DOUBLE")
      // Every literal fits the file's types, so only the page index could drop these rows.
      checkNarrowFileScans(
        table,
        Seq("id > 100", "id IN (50, 250, 450)", "d IN (50.0, 250.0, 450.0)"),
        splits = 1)
      checkNarrowFileScans(table, Seq("d >= 100.0 AND d <= 300.0"), splits = 0)
    }
  }

  // Nothing in the table metadata (one schema, no name mapping) shows that the appended file is
  // narrower, as for a table promoted before Iceberg 0.12.
  test("residuals keep rows from an appended file whose field ids carry narrower types (#7138)") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withNarrowFileCatalog { dir =>
      val table = "narrow_cat.db.appended"
      spark.sql(s"CREATE TABLE $table (id BIGINT, t INT, s INT, d DOUBLE) USING iceberg")
      spark.sql(s"INSERT INTO $table VALUES (4, 4, 4, 4.0), (5, 5, 5, 5.0)")
      val fileSchema = appendParquetFile(
        table,
        dir,
        StructType(
          Seq(
            StructField("id", IntegerType, nullable = true, parquetFieldId(1)),
            StructField("t", ByteType, nullable = true, parquetFieldId(2)),
            StructField("s", ShortType, nullable = true, parquetFieldId(3)),
            StructField("d", FloatType, nullable = true, parquetFieldId(4)))),
        Seq(
          Row(1, 1.toByte, 1.toShort, 0.1f),
          Row(2, 2.toByte, 2.toShort, 1.5f),
          Row(3, 100.toByte, 30000.toShort, 2.5f),
          Row(null, null, null, null)))
      assert(fileSchema.getFields.asScala.map(_.getId.intValue()) == Seq(1, 2, 3, 4), fileSchema)
      val icebergTable = Spark3Util.loadIcebergTable(spark, table)
      assert(icebergTable.properties().get("schema.name-mapping.default") == null)
      assert(icebergTable.schemas().size() == 1)

      val narrowIntPredicates = Seq(
        "t < 200",
        "t IN (1, 200)",
        "t >= -200",
        "t != 200",
        "s < 40000",
        "s IN (2, 40000)",
        "t = 2 AND s > 1")
      checkNarrowFileScans(table, narrowFilePredicates ++ narrowIntPredicates, splits = 1)
      checkNarrowFileScans(
        table,
        equalityPredicates ++ narrowFileUnpushedPredicates ++ Seq("t = 200"),
        splits = 0)
    }
  }

  // The shape add_files, migrate and snapshot leave: no field ids, read through the name mapping.
  // The file's column order differs from the table's, so matching by position would be wrong.
  test("residuals keep rows from an imported file read through a name mapping (#7138)") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withNarrowFileCatalog { dir =>
      val table = "narrow_cat.db.imported"
      spark.sql(s"CREATE TABLE $table (id BIGINT, t INT, d DOUBLE) USING iceberg")
      spark.sql(s"INSERT INTO $table VALUES (4, 4, 4.0), (5, 5, 5.0)")
      val icebergTable = Spark3Util.loadIcebergTable(spark, table)
      icebergTable
        .updateProperties()
        .set(
          "schema.name-mapping.default",
          org.apache.iceberg.mapping.NameMappingParser
            .toJson(org.apache.iceberg.mapping.MappingUtil.create(icebergTable.schema())))
        .commit()
      val fileSchema = appendParquetFile(
        table,
        dir,
        StructType(
          Seq(
            StructField("d", FloatType),
            StructField("t", ByteType),
            StructField("id", IntegerType))),
        Seq(
          Row(0.1f, 1.toByte, 1),
          Row(1.5f, 2.toByte, 2),
          Row(2.5f, 100.toByte, 3),
          Row(null, null, null)))
      assert(fileSchema.getFields.asScala.forall(_.getId == null), fileSchema)

      checkNarrowFileScans(
        table,
        narrowFilePredicates ++ Seq("t < 200", "t IN (1, 200)"),
        splits = 1)
      checkNarrowFileScans(
        table,
        equalityPredicates ++ narrowFileUnpushedPredicates ++ Seq("t = 2"),
        splits = 0)
    }
  }

  test("filter pushdown - IN list") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.filter_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.filter_cat.type" -> "hadoop",
        "spark.sql.catalog.filter_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE filter_cat.db.in_test (
            id INT,
            name STRING
          ) USING iceberg
        """)

        spark.sql("""
          INSERT INTO filter_cat.db.in_test VALUES
          (1, 'Alice'), (2, 'Bob'), (3, 'Charlie'),
          (4, 'Diana'), (5, 'Eve'), (6, 'Frank')
        """)

        checkIcebergNativeScan("SELECT * FROM filter_cat.db.in_test WHERE id IN (2, 4, 6)")

        checkIcebergNativeScan(
          "SELECT * FROM filter_cat.db.in_test WHERE name IN ('Alice', 'Charlie', 'Eve')")

        checkIcebergNativeScan("SELECT * FROM filter_cat.db.in_test WHERE id IS NOT NULL")

        checkIcebergNativeScan("SELECT * FROM filter_cat.db.in_test WHERE id NOT IN (1, 3, 5)")

        spark.sql("DROP TABLE filter_cat.db.in_test")
      }
    }
  }

  test("verify filters are pushed to native scan") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.filter_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.filter_cat.type" -> "hadoop",
        "spark.sql.catalog.filter_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE filter_cat.db.filter_debug (
            id INT,
            value DOUBLE
          ) USING iceberg
        """)

        spark.sql("""
          INSERT INTO filter_cat.db.filter_debug VALUES
          (1, 10.5), (2, 20.3), (3, 30.7), (4, 15.2), (5, 25.8)
        """)

        checkIcebergNativeScan("SELECT * FROM filter_cat.db.filter_debug WHERE id > 2")

        spark.sql("DROP TABLE filter_cat.db.filter_debug")
      }
    }
  }

  test("small table - verify no duplicate rows (1 file)") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE test_cat.db.small_table (
            id INT,
            name STRING
          ) USING iceberg
        """)

        spark.sql("""
          INSERT INTO test_cat.db.small_table
          VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Charlie')
        """)

        checkIcebergNativeScan("SELECT * FROM test_cat.db.small_table ORDER BY id")
        checkIcebergNativeScan("SELECT COUNT(DISTINCT id) FROM test_cat.db.small_table")

        spark.sql("DROP TABLE test_cat.db.small_table")
      }
    }
  }

  test("medium table - verify correct partition count (multiple files)") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true",
        "spark.sql.files.maxRecordsPerFile" -> "10") {

        spark.sql("""
          CREATE TABLE test_cat.db.medium_table (
            id INT,
            value DOUBLE
          ) USING iceberg
        """)

        // Insert 100 rows - should create multiple files with maxRecordsPerFile=10
        spark.sql("""
          INSERT INTO test_cat.db.medium_table
          SELECT id, CAST(id * 1.5 AS DOUBLE) as value
          FROM range(100)
        """)

        // Verify results match Spark native (catches duplicates across partitions)
        checkIcebergNativeScan("SELECT * FROM test_cat.db.medium_table ORDER BY id")
        checkIcebergNativeScan("SELECT COUNT(DISTINCT id) FROM test_cat.db.medium_table")
        checkIcebergNativeScan("SELECT SUM(value) FROM test_cat.db.medium_table")

        spark.sql("DROP TABLE test_cat.db.medium_table")
      }
    }
  }

  test("large table - verify no duplicates with many files") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true",
        "spark.sql.files.maxRecordsPerFile" -> "100") {

        spark.sql("""
          CREATE TABLE test_cat.db.large_table (
            id BIGINT,
            category STRING,
            value DOUBLE
          ) USING iceberg
        """)

        // Insert 10,000 rows - with maxRecordsPerFile=100, creates ~100 files
        spark.sql("""
          INSERT INTO test_cat.db.large_table
          SELECT
            id,
            CASE WHEN id % 3 = 0 THEN 'A' WHEN id % 3 = 1 THEN 'B' ELSE 'C' END as category,
            CAST(id * 2.5 AS DOUBLE) as value
          FROM range(10000)
        """)

        checkIcebergNativeScan("SELECT COUNT(DISTINCT id) FROM test_cat.db.large_table")
        checkIcebergNativeScan("SELECT SUM(value) FROM test_cat.db.large_table")
        checkIcebergNativeScan(
          "SELECT category, COUNT(*) FROM test_cat.db.large_table GROUP BY category ORDER BY category")

        spark.sql("DROP TABLE test_cat.db.large_table")
      }
    }
  }

  test("partitioned table - verify key-grouped partitioning") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE test_cat.db.partitioned_table (
            id INT,
            category STRING,
            value DOUBLE
          ) USING iceberg
          PARTITIONED BY (category)
        """)

        spark.sql("""
          INSERT INTO test_cat.db.partitioned_table VALUES
          (1, 'A', 10.5), (2, 'B', 20.3), (3, 'C', 30.7),
          (4, 'A', 15.2), (5, 'B', 25.8), (6, 'C', 35.0),
          (7, 'A', 12.1), (8, 'B', 22.5), (9, 'C', 32.9)
        """)

        checkIcebergNativeScan("SELECT * FROM test_cat.db.partitioned_table ORDER BY id")
        checkIcebergNativeScan(
          "SELECT * FROM test_cat.db.partitioned_table WHERE category = 'A' ORDER BY id")
        checkIcebergNativeScan(
          "SELECT * FROM test_cat.db.partitioned_table WHERE category = 'B' ORDER BY id")
        checkIcebergNativeScan(
          "SELECT category, COUNT(*) FROM test_cat.db.partitioned_table GROUP BY category ORDER BY category")

        spark.sql("DROP TABLE test_cat.db.partitioned_table")
      }
    }
  }

  test("empty table - verify graceful handling") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE test_cat.db.empty_table (
            id INT,
            name STRING
          ) USING iceberg
        """)

        checkIcebergNativeScan("SELECT * FROM test_cat.db.empty_table")
        checkIcebergNativeScan("SELECT * FROM test_cat.db.empty_table WHERE id > 0")

        spark.sql("DROP TABLE test_cat.db.empty_table")
      }
    }
  }

  // MOR (Merge-On-Read) delete file tests.
  // Delete files are extracted from FileScanTasks and handled by iceberg-rust's ArrowReader,
  // which automatically applies both positional and equality deletes during scan execution.
  test("MOR table with POSITIONAL deletes - verify deletes are applied") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE test_cat.db.positional_delete_test (
            id INT,
            name STRING,
            value DOUBLE
          ) USING iceberg
          TBLPROPERTIES (
            'write.delete.mode' = 'merge-on-read',
            'write.merge.mode' = 'merge-on-read'
          )
        """)

        spark.sql("""
          INSERT INTO test_cat.db.positional_delete_test
          VALUES
            (1, 'Alice', 10.5), (2, 'Bob', 20.3), (3, 'Charlie', 30.7),
            (4, 'Diana', 15.2), (5, 'Eve', 25.8), (6, 'Frank', 35.0),
            (7, 'Grace', 12.1), (8, 'Hank', 22.5)
        """)

        spark.sql("DELETE FROM test_cat.db.positional_delete_test WHERE id IN (2, 4, 6)")

        checkIcebergNativeScan("SELECT * FROM test_cat.db.positional_delete_test ORDER BY id")

        spark.sql("DROP TABLE test_cat.db.positional_delete_test")
      }
    }
  }

  // V3 tables store positional deletes as deletion vectors (Puffin blobs) instead of position
  // delete files. This verifies Comet reads a V3 table's deletion vectors natively and applies
  // them, matching Spark.
  test("MOR V3 table with DELETION VECTORS - verify deletes are applied") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    // Format version 3 (and its deletion vectors) requires Iceberg 1.11+. Older Iceberg
    // rejects `format-version=3` at table creation.
    assume(icebergVersionAtLeast(1, 11), "Iceberg V3 tables require Iceberg 1.11+")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE test_cat.db.dv_delete_test (
            id INT,
            name STRING,
            value DOUBLE
          ) USING iceberg
          TBLPROPERTIES (
            'format-version' = '3',
            'write.delete.mode' = 'merge-on-read',
            'write.merge.mode' = 'merge-on-read'
          )
        """)

        spark.sql("""
          INSERT INTO test_cat.db.dv_delete_test
          VALUES
            (1, 'Alice', 10.5), (2, 'Bob', 20.3), (3, 'Charlie', 30.7),
            (4, 'Diana', 15.2), (5, 'Eve', 25.8), (6, 'Frank', 35.0),
            (7, 'Grace', 12.1), (8, 'Hank', 22.5)
        """)

        spark.sql("DELETE FROM test_cat.db.dv_delete_test WHERE id IN (2, 4, 6)")

        // Confirm the delete produced a deletion vector (a Puffin delete file), not a parquet
        // position-delete file or a copy-on-write rewrite, so this test actually exercises the
        // deletion-vector read path.
        val deleteFormats = spark
          .sql("SELECT file_format FROM test_cat.db.dv_delete_test.files WHERE content = 1")
          .collect()
          .map(_.getString(0))
          .toSet
        assert(
          deleteFormats.contains("PUFFIN"),
          s"expected a deletion vector (PUFFIN delete file) but found: $deleteFormats")

        checkIcebergNativeScan("SELECT * FROM test_cat.db.dv_delete_test ORDER BY id")

        spark.sql("DROP TABLE test_cat.db.dv_delete_test")
      }
    }
  }

  // A DELETE writes one deletion vector per data file it touches, and Iceberg's DV writer packs
  // every vector produced by one write task into a single Puffin file. Vectors that apply to
  // different data files therefore share a delete-file path and differ only by their content
  // offset, which is what makes the delete-file pool's identity key load-bearing: keyed on the
  // path alone (as the pool was before deletion vectors), the second and later vectors dedup into
  // the first and their data files come back with the deleted rows still in them. Keyed on the
  // whole message they stay distinct, and the path they share is interned separately so it is
  // still serialized once.
  test("V3 deletion vectors sharing one Puffin file are interned but not collapsed") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    assume(icebergVersionAtLeast(1, 11), "Iceberg V3 tables require Iceberg 1.11+")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        // The DELETE's position-delta write is hash-distributed, so a single shuffle partition
        // routes every data file's deletes to one write task and therefore into one Puffin file.
        // Left to its own devices the write can land one Puffin file per data file, in which case
        // no path is shared and the collapse this test guards against cannot happen at all.
        SQLConf.SHUFFLE_PARTITIONS.key -> "1",
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE test_cat.db.dv_shared_puffin (id INT, name STRING)
          USING iceberg
          TBLPROPERTIES (
            'format-version' = '3',
            'write.delete.mode' = 'merge-on-read',
            'write.merge.mode' = 'merge-on-read'
          )
        """)

        // One INSERT per data file. The vectors must reference distinct data files, since that is
        // what a collapse loses: the surviving vector is applied to its own data file only.
        val dataFiles = 3
        val rowsPerFile = 10
        for (f <- 0 until dataFiles) {
          val values =
            (1 to rowsPerFile).map(i => s"(${f * 100 + i}, 'n${f * 100 + i}')").mkString(", ")
          spark.sql(s"INSERT INTO test_cat.db.dv_shared_puffin VALUES $values")
        }

        // A single DELETE hitting one row in every data file: one vector per file, one Puffin file.
        val deletedIds = (0 until dataFiles).map(f => f * 100 + 1)
        spark.sql(
          s"DELETE FROM test_cat.db.dv_shared_puffin WHERE id IN (${deletedIds.mkString(", ")})")

        // Confirm the write actually produced the shared-Puffin layout before asserting anything
        // about it, so a change in how Iceberg packs vectors fails here rather than turning the
        // assertions below into a vacuous pass.
        val deleteFiles = spark
          .sql("SELECT file_format, file_path FROM test_cat.db.dv_shared_puffin.files " +
            "WHERE content = 1")
          .collect()
          .map(r => (r.getString(0), r.getString(1)))
          .toSeq
        assert(
          deleteFiles.length == dataFiles &&
            deleteFiles.forall(_._1 == "PUFFIN") &&
            deleteFiles.map(_._2).distinct.length == 1,
          s"expected $dataFiles deletion vectors packed into one Puffin file, got: $deleteFiles")

        // Correctness: a collapse leaves the other data files' deleted rows in the result, so this
        // fails on row content before any of the serde assertions below are reached.
        val (_, cometPlan) =
          checkSparkAnswerAndOperator("SELECT * FROM test_cat.db.dv_shared_puffin ORDER BY id")
        assertSingleNativeScan(cometPlan)

        val scan = collectIcebergNativeScans(cometPlan).head
        val stored = storedPools(scan)

        val vectors = stored.flatMap(_.getDeleteFilePoolList.asScala)
        assert(
          vectors.length == dataFiles,
          s"expected $dataFiles pooled deletion vectors, one per data file, but got " +
            s"${vectors.length}: vectors sharing a Puffin path were deduplicated into one")
        assert(
          vectors.forall(_.getFileFormat == IcebergReflection.FileFormats.PUFFIN),
          "expected every pooled delete file to be a deletion vector, got " +
            s"${vectors.map(_.getFileFormat).distinct}")

        // The coordinates that distinguish vectors sharing a path. Each names a different data
        // file and a different blob within the Puffin file; record_count must be set because
        // iceberg-rust rejects a vector whose declared cardinality is absent.
        assert(
          vectors.map(_.getReferencedDataFile).distinct.length == dataFiles,
          "expected a distinct referenced data file per vector, got " +
            s"${vectors.map(_.getReferencedDataFile)}")
        assert(
          vectors.map(_.getContentOffset).distinct.length == dataFiles,
          s"expected a distinct content offset per vector, got ${vectors.map(_.getContentOffset)}")
        assert(
          vectors.forall(v => v.hasRecordCount && v.getRecordCount > 0),
          s"expected every vector to carry a record count, got ${vectors.map(_.getRecordCount)}")

        // All of them point at the one interned path, which each partition serializes once
        // however many of its vectors reference it.
        val pathPool = stored.flatMap(_.getDeleteFilePathPoolList.asScala).distinct
        val resolvedPaths = partitionPools(scan).flatMap { pools =>
          pools.getDeleteFilePoolList.asScala.map(v =>
            pools.getDeleteFilePathPool(v.getFilePathIdx))
        }
        assert(
          pathPool.length == 1 && resolvedPaths.distinct == pathPool,
          s"expected one interned Puffin path referenced by every vector, got pool $pathPool " +
            s"and resolved paths $resolvedPaths")
        val occurrences =
          scan.perPartitionData.toSeq
            .map(data => countByteOccurrences(data.bytes, pathPool.head.getBytes(UTF_8)))
        // Each partition that uses the path ships it once; the common block never holds it.
        val inCommon = countByteOccurrences(scan.commonData, pathPool.head.getBytes(UTF_8))
        assert(
          inCommon == 0 && occurrences.forall(_ <= 1),
          s"Puffin path ${pathPool.head} serialized more than once: common $inCommon, " +
            s"partitions $occurrences")

        spark.sql("DROP TABLE test_cat.db.dv_shared_puffin")
      }
    }
  }

  // The same shared-Puffin layout, but with every data file in its own Spark partition. Each
  // partition ships its own vector and the Puffin path with it, and nothing goes in the common
  // block. The rows must still match Spark.
  test("V3 deletion vectors in different partitions keep their shared Puffin path") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    assume(icebergVersionAtLeast(1, 11), "Iceberg V3 tables require Iceberg 1.11+")

    withHadoopCatalog("test_cat") {
      withSQLConf(
        // One shuffle partition routes every vector into one Puffin file (see the test above).
        SQLConf.SHUFFLE_PARTITIONS.key -> "1",
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        // The tiny split size puts every data file in its own task.
        spark.sql("""
          CREATE TABLE test_cat.db.dv_split_puffin (id INT, name STRING)
          USING iceberg
          TBLPROPERTIES (
            'format-version' = '3',
            'write.delete.mode' = 'merge-on-read',
            'write.merge.mode' = 'merge-on-read',
            'read.split.target-size' = '1',
            'read.split.open-file-cost' = '1'
          )
        """)
        val dataFiles = 3
        for (f <- 0 until dataFiles) {
          val values = (1 to 10).map(i => s"(${f * 100 + i}, 'n${f * 100 + i}')").mkString(", ")
          spark.sql(s"INSERT INTO test_cat.db.dv_split_puffin VALUES $values")
        }
        val deletedIds = (0 until dataFiles).map(f => f * 100 + 1)
        spark.sql(
          s"DELETE FROM test_cat.db.dv_split_puffin WHERE id IN (${deletedIds.mkString(", ")})")

        val puffinPaths = spark
          .sql("SELECT file_path FROM test_cat.db.dv_split_puffin.files WHERE content = 1")
          .collect()
          .map(_.getString(0))
          .toSeq
        assert(
          puffinPaths.length == dataFiles && puffinPaths.distinct.length == 1,
          s"expected $dataFiles vectors in one Puffin file, got: $puffinPaths")

        val (_, cometPlan) =
          checkSparkAnswerAndOperator("SELECT * FROM test_cat.db.dv_split_puffin ORDER BY id")
        val scan = collectIcebergNativeScans(cometPlan).head
        // Each INSERT can write several data files; the split size gives each its own partition.
        val dataFileCount = spark
          .sql("SELECT count(*) FROM test_cat.db.dv_split_puffin.files WHERE content = 0")
          .collect()
          .head
          .getLong(0)
        assert(
          scan.perPartitionData.length == dataFileCount,
          "expected one partition per data file")
        val common = OperatorOuterClass.IcebergScanCommon.parseFrom(scan.commonData)
        assert(
          common.getDeleteFilePathPoolCount == 0 && common.getDeleteFilePoolCount == 0,
          s"expected no delete files in the common block: $common")
        val own = partitionScans(scan).map(_.getCommon)
        // Each vector belongs to one data file, so exactly that file's partition ships it,
        // together with one copy of the Puffin path.
        val vectorCounts = own.map(_.getDeleteFilePoolCount)
        assert(
          vectorCounts.sum == dataFiles && vectorCounts.forall(_ <= 1),
          s"vectors per partition: $vectorCounts")
        assert(
          own
            .filter(_.getDeleteFilePoolCount == 1)
            .forall(_.getDeleteFilePathPoolList.asScala.toSeq == puffinPaths.distinct),
          "expected each partition with a vector to ship the Puffin path once")
        // The partitions hold one path string between them, so a coalesced task carries it once.
        val heldPaths = scan.perPartitionData.toSeq.flatMap {
          case data: IcebergPartitionPlanData => data.deleteFilePaths.toSeq
          case other => fail(s"unexpected Iceberg plan data: $other")
        }
        assert(
          heldPaths.length == dataFiles && heldPaths.forall(_ eq heldPaths.head),
          "partitions should share one copy of the Puffin path")

        spark.sql("DROP TABLE test_cat.db.dv_split_puffin")
      }
    }
  }

  // Under Iceberg's default partition delete granularity, one position-delete file applies to every
  // data file in the partition with a compatible sequence number (DeleteFileIndex.forDataFile).
  // Interleaving inserts and deletes staggers data-file sequence numbers, so each FileScanTask sees
  // a different subset of the same delete files. A shared delete file must be serialized once in
  // each partition's plan data, not once per referencing set: duplicating it is quadratic in the
  // number of delete commits and can overflow protobuf's 2 GiB message limit (getSerializedSize()
  // returns int, so it wraps to a negative array length).
  test("delete file pool does not duplicate shared delete files (serde size)") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    // Reading scan.commonData forces Iceberg planning (ParallelIterable), which on older Iceberg
    // leaves a prefetched manifest stream open that Spark's DebugFilesystem flags at teardown.
    assume(
      icebergVersionAtLeast(1, 8),
      "ParallelIterable leaks manifest streams on older Iceberg")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE test_cat.db.delete_pool_test (id INT, name STRING)
          USING iceberg
          TBLPROPERTIES (
            'write.delete.mode' = 'merge-on-read',
            'write.merge.mode' = 'merge-on-read',
            'write.delete.granularity' = 'partition'
          )
        """)

        // Interleave inserts and deletes. Each INSERT lands a data file at an increasing sequence
        // number; each DELETE lands one partition-granularity position-delete file that references
        // (and applies to) every prior data file still holding a matching row. Data file written in
        // round r therefore sees delete files from rounds r..N-1, a distinct set per data file.
        val rounds = 5
        for (r <- 0 until rounds) {
          val base = r * 100
          val values = (1 to 50).map(i => s"(${base + i}, 'n${base + i}')").mkString(", ")
          spark.sql(s"INSERT INTO test_cat.db.delete_pool_test VALUES $values")
          // Delete one still-present row from every batch inserted so far so this delete file
          // references multiple data files (partition granularity) and applies to all of them. The
          // per-round offset (r + 2) is unique, so no row is deleted twice (which would make the
          // delete match only the newest batch and defeat the staggering).
          val ids = (0 to r).map(b => b * 100 + (r + 2)).mkString(", ")
          spark.sql(s"DELETE FROM test_cat.db.delete_pool_test WHERE id IN ($ids)")
        }

        val (_, cometPlan) =
          checkSparkAnswer("SELECT * FROM test_cat.db.delete_pool_test ORDER BY id")
        val scans = collectIcebergNativeScans(cometPlan)
        assert(scans.length == 1, s"expected one native scan, got ${scans.length}\n$cometPlan")

        val stored = storedPools(scans.head)
        val distinctPaths = stored.flatMap(_.getDeleteFilePathPoolList.asScala).distinct
        val totalReferences =
          stored.flatMap(_.getDeleteFilesPoolList.asScala).map(_.getDeleteFileIndicesCount).sum

        // Guard against a vacuous pass: we must actually exercise the shared-delete-file case
        // (more references than distinct files, i.e. at least one file shared across tasks).
        assert(
          distinctPaths.size >= 2 && totalReferences > distinctPaths.size,
          s"test setup produced too few shared delete files: ${distinctPaths.size} files, " +
            s"$totalReferences references")

        // Count raw-byte occurrences of each path so the check is agnostic to how the pool is
        // structured (set-of-copies before the fix, flat index pool after). Each partition ships
        // the delete files its tasks use, so a path may appear in several partitions, but only
        // once in each.
        val planData = scans.head.commonData +: scans.head.perPartitionData.toSeq.map(_.bytes)
        val duplicated = for {
          p <- distinctPaths
          (bytes, i) <- planData.zipWithIndex
          count = countByteOccurrences(bytes, p.getBytes(UTF_8))
          if count > 1
        } yield s"$p x$count in block $i"

        assert(
          duplicated.isEmpty,
          "delete files serialized more than once in one partition's plan data: " +
            duplicated.mkString(", "))

        spark.sql("DROP TABLE test_cat.db.delete_pool_test")
      }
    }
  }

  // Every task receives the common block, so it must not grow with the table. Each delete file
  // ships with every partition that uses it: one partition when the read is grouped by bucket,
  // each of its data files' partitions when it is not. sql-tests/iceberg/merge_on_read_partition_layout.sql checks
  // the rows both layouts read against Spark.
  test("delete files ship with each partition that uses them") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    // Reading scan.commonData forces Iceberg planning (ParallelIterable), which on older Iceberg
    // leaves a prefetched manifest stream open that Spark's DebugFilesystem flags at teardown.
    assume(
      icebergVersionAtLeast(1, 8),
      "ParallelIterable leaks manifest streams on older Iceberg")

    withHadoopCatalog("test_cat") {
      withSQLConf(
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        // The tiny split size makes every data file its own task when the read is not grouped.
        // Hash distribution writes one data file per bucket for each insert, and one delete file
        // per bucket for the delete, whatever Iceberg's defaults are.
        spark.sql("""
          CREATE TABLE test_cat.db.bucketed_mor (id INT, v STRING) USING iceberg
          PARTITIONED BY (bucket(4, id))
          TBLPROPERTIES (
            'format-version' = '2',
            'write.delete.mode' = 'merge-on-read',
            'write.delete.granularity' = 'partition',
            'write.distribution-mode' = 'hash',
            'write.delete.distribution-mode' = 'hash',
            'read.split.target-size' = '1',
            'read.split.open-file-cost' = '1')
        """)
        // Two inserts give each bucket two data files. The delete then writes one position delete
        // file per bucket, covering rows in both.
        spark.sql(
          "INSERT INTO test_cat.db.bucketed_mor " +
            "SELECT CAST(id AS INT), concat('a', id) FROM range(0, 40, 1, 1)")
        spark.sql(
          "INSERT INTO test_cat.db.bucketed_mor " +
            "SELECT CAST(id AS INT), concat('b', id) FROM range(40, 80, 1, 1)")
        spark.sql("DELETE FROM test_cat.db.bucketed_mor WHERE id % 5 = 0")

        val deleteFiles = spark
          .sql("SELECT count(*) FROM test_cat.db.bucketed_mor.files WHERE content = 1")
          .collect()
          .head
          .getLong(0)
        assert(
          deleteFiles >= 2,
          s"expected position delete files in several buckets: $deleteFiles")

        def scanOf(grouped: Boolean): CometIcebergNativeScanExec = {
          var scan: CometIcebergNativeScanExec = null
          withSQLConf(
            SQLConf.V2_BUCKETING_ENABLED.key -> "true",
            "spark.sql.iceberg.planning.preserve-data-grouping" -> grouped.toString) {
            val df = spark.sql("SELECT * FROM test_cat.db.bucketed_mor")
            df.collect()
            val plan = df.queryExecution.executedPlan
            val scans = collectIcebergNativeScans(plan)
            assert(scans.length == 1, s"expected one native scan\n$plan")
            scan = scans.head
          }
          scan
        }

        // The common block never holds per-file entries, whatever the layout.
        def assertNoFileEntries(scan: CometIcebergNativeScanExec): Unit = {
          val common = OperatorOuterClass.IcebergScanCommon.parseFrom(scan.commonData)
          assert(
            common.getDeleteFilePoolCount == 0 && common.getDeleteFilePathPoolCount == 0 &&
              common.getDeleteFilesPoolCount == 0 && common.getPartitionDataPoolCount == 0,
            s"per-file entries in the common block: $common")
        }
        def ownDeletes(scan: CometIcebergNativeScanExec): Seq[Int] =
          partitionScans(scan).map(_.getCommon.getDeleteFilePoolCount)

        // One bucket per partition: each delete file goes to exactly one partition.
        val grouped = scanOf(grouped = true)
        assertNoFileEntries(grouped)
        assert(ownDeletes(grouped).sum == deleteFiles, s"per partition: ${ownDeletes(grouped)}")

        // One data file per partition: a bucket's delete file goes to each of its data files'
        // partitions, and no partition gets more than its own bucket's delete file.
        val perFile = scanOf(grouped = false)
        assertNoFileEntries(perFile)
        assert(
          perFile.perPartitionData.length > grouped.perPartitionData.length,
          "expected the ungrouped read to put data files of one bucket in different partitions")
        assert(
          ownDeletes(perFile).sum > deleteFiles && ownDeletes(perFile).forall(_ <= 1),
          s"expected shared delete files to ship with each partition: ${ownDeletes(perFile)}")

        spark.sql("DROP TABLE test_cat.db.bucketed_mor")
      }
    }
  }

  test("bytes_scanned includes delete file I/O") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE test_cat.db.delete_bytes_test (
            id INT,
            value DOUBLE
          ) USING iceberg
          TBLPROPERTIES (
            'write.delete.mode' = 'merge-on-read',
            'write.merge.mode' = 'merge-on-read'
          )
        """)

        spark
          .range(1000)
          .selectExpr("CAST(id AS INT)", "CAST(id * 1.5 AS DOUBLE) as value")
          .coalesce(1)
          .write
          .format("iceberg")
          .mode("append")
          .saveAsTable("test_cat.db.delete_bytes_test")

        // Scan before deletes: data files only
        val dfBefore = spark.sql("SELECT * FROM test_cat.db.delete_bytes_test")
        val scanBefore = dfBefore.queryExecution.executedPlan
          .collectLeaves()
          .collect { case s: CometIcebergNativeScanExec => s }
          .head
        dfBefore.collect()
        val bytesBefore = scanBefore.metrics("bytes_scanned").value
        assert(bytesBefore > 0, s"bytes_scanned before deletes should be > 0, got $bytesBefore")

        // Create position delete files
        spark.sql("DELETE FROM test_cat.db.delete_bytes_test WHERE id < 100")

        // Scan after deletes: data files + delete files
        val dfAfter = spark.sql("SELECT * FROM test_cat.db.delete_bytes_test")
        val scanAfter = dfAfter.queryExecution.executedPlan
          .collectLeaves()
          .collect { case s: CometIcebergNativeScanExec => s }
          .head
        dfAfter.collect()
        val bytesAfter = scanAfter.metrics("bytes_scanned").value

        assert(
          bytesAfter > bytesBefore,
          s"bytes_scanned should increase after deletes: before=$bytesBefore, after=$bytesAfter")

        spark.sql("DROP TABLE test_cat.db.delete_bytes_test")
      }
    }
  }

  // One data file, one row group, many pages: nothing can be pruned at file or row-group
  // granularity, so a narrow id range reads fewer bytes than the full scan only by skipping
  // pages inside that row group. This pins iceberg-rust page-index skipping in the native scan.
  test("native scan skips pages within a single row group") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        // A 512 MB row group holds every row and 2000-row pages give the id column many pages.
        // Uncompressed storage keeps the sorted id column large, so reading all of its pages
        // is visible against the bound below: the parquet row filter alone skips payload pages
        // once the predicate is evaluated, and only page-index row selection also skips the id
        // pages, which is what this test pins. With row selection disabled the range read is
        // 8.6 MB of the 20.6 MB file and fails the bound; enabled, it is 0.6 MB.
        spark.sql("""
          CREATE TABLE test_cat.db.page_skip_test (
            id BIGINT,
            payload STRING
          ) USING iceberg
          TBLPROPERTIES (
            'write.parquet.row-group-size-bytes' = '536870912',
            'write.parquet.page-size-bytes' = '16384',
            'write.parquet.page-row-limit' = '2000',
            'write.parquet.compression-codec' = 'uncompressed'
          )
        """)

        val numRows = 1000000L
        val payloadLength = 16L
        spark
          .range(numRows)
          .repartition(1)
          .sortWithinPartitions("id")
          .selectExpr("id", "substr(sha2(cast(id AS STRING), 256), 1, 16) AS payload")
          .write
          .format("iceberg")
          .mode("append")
          .saveAsTable("test_cat.db.page_skip_test")

        val files = spark
          .sql("SELECT file_path FROM test_cat.db.page_skip_test.files")
          .collect()
        assert(files.length == 1, s"expected one data file, got ${files.mkString(", ")}")
        val dataFilePath = files.head.getString(0)

        // Check the fixture shape in the footer so it cannot silently degrade into a layout
        // where file-level or row-group-level pruning would explain the byte savings.
        val idPages = withParquetReader(dataFilePath) { reader =>
          val rowGroups = reader.getRowGroups
          assert(rowGroups.size == 1, s"expected one row group, got ${rowGroups.size}")
          val idChunk = rowGroups
            .get(0)
            .getColumns
            .asScala
            .find(_.getPath.toDotString == "id")
            .getOrElse(fail("id column chunk not found"))
          reader.readOffsetIndex(idChunk).getPageCount
        }
        assert(idPages > 50, s"expected more than 50 id pages, got $idPages")

        def runAndCollectScan(sql: String): (CometIcebergNativeScanExec, Long) = {
          val df = spark.sql(sql)
          val rows = df.collect()
          val scans = collectIcebergNativeScans(df.queryExecution.executedPlan)
          assert(scans.length == 1, s"expected one native scan, got ${scans.length}")
          (scans.head, rows.head.getLong(0))
        }

        val (fullScan, fullSum) =
          runAndCollectScan("SELECT sum(length(payload)) FROM test_cat.db.page_skip_test")
        assert(fullSum == numRows * payloadLength)
        val fullBytes = fullScan.metrics("bytes_scanned").value
        assert(fullBytes > 0, s"bytes_scanned for the full read should be > 0, got $fullBytes")

        val (rangeScan, rangeSum) = runAndCollectScan(
          "SELECT sum(length(payload)) FROM test_cat.db.page_skip_test " +
            "WHERE id BETWEEN 1000 AND 1100")
        assert(rangeSum == 101L * payloadLength)
        assert(rangeScan.metrics("output_rows").value == 101)
        val rangeBytes = rangeScan.metrics("bytes_scanned").value

        assert(fullScan.metrics("num_splits").value == 1)
        assert(rangeScan.metrics("num_splits").value == 1)
        assert(
          rangeBytes * 5 < fullBytes,
          "range query should read under 20% of the full read via page skipping: " +
            s"range=$rangeBytes, full=$fullBytes, id pages=$idPages")

      }
    }
  }

  test("MOR table with EQUALITY deletes - verify deletes are applied") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        // Create table with equality delete columns specified
        // This forces Spark to use equality deletes instead of positional deletes
        spark.sql("""
          CREATE TABLE test_cat.db.equality_delete_test (
            id INT,
            category STRING,
            value DOUBLE
          ) USING iceberg
          TBLPROPERTIES (
            'write.delete.mode' = 'merge-on-read',
            'write.merge.mode' = 'merge-on-read',
            'write.delete.equality-delete-columns' = 'id'
          )
        """)

        spark.sql("""
          INSERT INTO test_cat.db.equality_delete_test
          VALUES
            (1, 'A', 10.5), (2, 'B', 20.3), (3, 'A', 30.7),
            (4, 'B', 15.2), (5, 'A', 25.8), (6, 'C', 35.0)
        """)

        spark.sql("DELETE FROM test_cat.db.equality_delete_test WHERE id IN (2, 4)")

        checkIcebergNativeScan("SELECT * FROM test_cat.db.equality_delete_test ORDER BY id")

        spark.sql("DROP TABLE test_cat.db.equality_delete_test")
      }
    }
  }

  /**
   * Writes a genuine equality-delete file keyed on a single column and commits it via rowDelta.
   * Spark SQL only ever emits position deletes, so equality deletes must be written with
   * Iceberg's low-level writer primitives (see [[org.apache.iceberg.data.CometEqualityDeletes]]).
   */
  private def commitEqualityDelete(
      catalogName: String,
      namespace: String,
      tableName: String,
      column: String,
      value: Any,
      warehouseDir: File): Unit =
    commitEqualityDeletes(catalogName, namespace, tableName, column, Seq(value), warehouseDir)

  /** Like [[commitEqualityDelete]], with one delete file holding every value in `values`. */
  private def commitEqualityDeletes(
      catalogName: String,
      namespace: String,
      tableName: String,
      column: String,
      values: Seq[Any],
      warehouseDir: File): Unit = {
    val catalog = spark.sessionState.catalogManager
      .catalog(catalogName)
      .asInstanceOf[org.apache.iceberg.spark.SparkCatalog]
    val ident = org.apache.spark.sql.connector.catalog.Identifier.of(Array(namespace), tableName)
    val table = catalog
      .loadTable(ident)
      .asInstanceOf[org.apache.iceberg.spark.source.SparkTable]
      .table()

    val deleteRowSchema = table.schema().select(column)
    val records = values.map { value =>
      val record: org.apache.iceberg.data.Record =
        org.apache.iceberg.data.GenericRecord.create(deleteRowSchema)
      record.setField(column, value)
      record
    }
    val out = table
      .io()
      .newOutputFile(new File(warehouseDir, s"eq-delete-${System.nanoTime()}.parquet").toString)
    val deleteFile = org.apache.iceberg.data.CometEqualityDeletes.write(
      table,
      out,
      null,
      records.asJava,
      deleteRowSchema)
    table.newRowDelta().addDeletes(deleteFile).commit()
  }

  // An unpartitioned equality delete applies to every older data file, so each partition holding
  // one ships it, as Spark's Iceberg reader ships each task's delete files. The rows must still
  // match Spark, including a newer row the delete does not apply to.
  test("a global equality delete ships with each partition that uses it") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    assume(
      icebergVersionAtLeast(1, 8),
      "ParallelIterable leaks manifest streams on older Iceberg")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        // The tiny split size puts every data file in its own task.
        spark.sql("""
          CREATE TABLE test_cat.db.global_eq_delete (id INT, name STRING) USING iceberg
          TBLPROPERTIES (
            'format-version' = '2',
            'read.split.target-size' = '1',
            'read.split.open-file-cost' = '1')
        """)
        for (f <- 0 until 4) {
          val values = (1 to 10).map(i => s"(${f * 100 + i}, 'n${f * 100 + i}')").mkString(", ")
          spark.sql(s"INSERT INTO test_cat.db.global_eq_delete VALUES $values")
        }
        commitEqualityDeletes(
          "test_cat",
          "db",
          "global_eq_delete",
          "id",
          Seq(2, 105, 210, 315),
          warehouseDir)
        // A newer append the delete does not apply to: its id 2 row must survive, and the
        // partitions holding only this file must not get the delete.
        spark.sql("INSERT INTO test_cat.db.global_eq_delete VALUES (2, 'newer')")

        val (_, cometPlan) =
          checkSparkAnswerAndOperator("SELECT * FROM test_cat.db.global_eq_delete ORDER BY id")
        val scan = collectIcebergNativeScans(cometPlan).head
        val own = partitionScans(scan).map(_.getCommon)
        // Each INSERT can write several data files; the split size gives each its own partition.
        val dataFileCount = spark
          .sql("SELECT count(*) FROM test_cat.db.global_eq_delete.files WHERE content = 0")
          .collect()
          .head
          .getLong(0)
        assert(
          own.length == dataFileCount,
          s"expected one partition per data file: ${own.length}")
        // Older files' partitions ship the delete once each; the newer file's partition does not.
        val copies =
          own.map(_.getDeleteFilePoolList.asScala.count(_.getContentType == "EQUALITY_DELETES"))
        assert(
          copies.forall(_ <= 1) && copies.contains(1) && copies.contains(0),
          s"equality delete copies per partition: $copies")
        val common = OperatorOuterClass.IcebergScanCommon.parseFrom(scan.commonData)
        assert(
          common.getDeleteFilePoolCount == 0,
          s"the common block holds delete files: $common")
        // The partitions hold one serialized copy between them, so the driver keeps one and a
        // coalesced task carries one.
        val heldCopies = scan.perPartitionData.toSeq.flatMap {
          case data: IcebergPartitionPlanData => data.deleteFiles.toSeq
          case other => fail(s"unexpected Iceberg plan data: $other")
        }
        assert(
          heldCopies.length == copies.sum && heldCopies.forall(_ eq heldCopies.head),
          "partitions should share one serialized copy of the equality delete")
        val coalesced = spark.table("test_cat.db.global_eq_delete").coalesce(1)
        checkSparkAnswer(coalesced)

        // A real coalesce runs every partition in one task. That task's serialized partition
        // carries the equality delete and its path once, not once per input partition.
        val coalescedPlan = coalesced.queryExecution.executedPlan
        assert(collectIcebergNativeScans(coalescedPlan).nonEmpty, s"$coalescedPlan")
        val coalescedRdd = coalescedPlan.execute()
        assert(coalescedRdd.getNumPartitions == 1, s"$coalescedPlan")
        val taskPartition = SparkEnv.get.closureSerializer
          .newInstance()
          .serialize(coalescedRdd.partitions.head)
        val taskBytes = new Array[Byte](taskPartition.remaining())
        taskPartition.get(taskBytes)
        val eqDeletePath = scan.perPartitionData.toSeq.collectFirst {
          case data: IcebergPartitionPlanData if data.deleteFilePaths.nonEmpty =>
            data.deleteFilePaths.head
        }.get
        assert(
          copies.count(_ == 1) > 1,
          s"expected several partitions to use the delete: $copies")
        assert(
          countByteOccurrences(taskBytes, eqDeletePath.getBytes(UTF_8)) == 1 &&
            countByteOccurrences(taskBytes, heldCopies.head) == 1,
          s"the coalesced task (${taskBytes.length} bytes) should carry one copy of the delete")

        spark.sql("DROP TABLE test_cat.db.global_eq_delete")
      }
    }
  }

  private def latestSnapshotId(table: String): Long = spark
    .sql(s"SELECT snapshot_id FROM $table.snapshots ORDER BY committed_at DESC LIMIT 1")
    .collect()(0)
    .getLong(0)

  // Regression for the native scan applying an equality delete keyed on a column that has since
  // been dropped (schema evolution). The delete's field id is absent from the current schema, so
  // the serde must recover it from the table's schema history to build the task schema; before the
  // fix this errored with "field not found" / a native panic. Mirrors Iceberg-Java's
  // TestSparkReaderDeletes.testEqualityDeleteWithSchemaEvolution, which Spark SQL cannot express
  // (SQL emits only position deletes), hence the low-level equality-delete write above.
  test("equality delete on a since-dropped column is applied by the native scan") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    // Reading a table with an equality delete keyed on a since-dropped column requires Iceberg
    // 1.11+, whose DeleteFileIndex resolves the dropped field from the table's schema history.
    // Iceberg <= 1.10 NPEs in canContainEqDeletesForFile during scan planning, an upstream
    // limitation independent of Comet (plain Spark hits it too), so gate on the Iceberg version.
    assume(
      icebergVersionAtLeast(1, 11),
      "Equality delete on a dropped column requires Iceberg 1.11+ schema-history resolution")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {
        spark.sql(
          "CREATE TABLE test_cat.db.eq_delete_evolution (id INT, data STRING) USING iceberg " +
            "TBLPROPERTIES ('format-version' = '2')")
        spark.sql(
          "INSERT INTO test_cat.db.eq_delete_evolution VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        spark.sql("ALTER TABLE test_cat.db.eq_delete_evolution ADD COLUMN status STRING")
        spark.sql(
          "INSERT INTO test_cat.db.eq_delete_evolution VALUES " +
            "(4, 'd', 'ACTIVE'), (5, 'e', 'INACTIVE'), (6, 'f', 'ACTIVE')")

        // Equality delete on `status`, which is then dropped from the schema.
        commitEqualityDelete(
          "test_cat",
          "db",
          "eq_delete_evolution",
          "status",
          "INACTIVE",
          warehouseDir)
        spark.sql("ALTER TABLE test_cat.db.eq_delete_evolution DROP COLUMN status")

        // Only row 5 (status = INACTIVE) is deleted; the scan must resolve the dropped `status`
        // field from schema history to apply the delete natively.
        checkIcebergNativeScan("SELECT id, data FROM test_cat.db.eq_delete_evolution ORDER BY id")

        spark.sql("DROP TABLE test_cat.db.eq_delete_evolution")
      }
    }
  }

  // iceberg-rust fails to read a nested field that has a default value and that a data file lacks.
  // While nested schema pruning is off, the scan reads every nested field of a projected column,
  // including one the query prunes away, so the check on defaults must cover the task schema.
  test("nested field with a default value falls back when the scan reads it") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    assume(icebergVersionAtLeast(1, 11), "Nested column defaults require Iceberg 1.11+")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {
        val table = "test_cat.db.nested_default"
        spark.sql(
          s"CREATE TABLE $table (id INT, s STRUCT<a: INT>) USING iceberg " +
            "TBLPROPERTIES ('format-version' = '3')")
        spark.sql(
          s"INSERT INTO $table VALUES (1, named_struct('a', 1)), (2, named_struct('a', 2))")
        addIcebergIntColumnWithDefault(
          loadIcebergTable(spark, "test_cat", "db", "nested_default"),
          "b",
          7,
          parent = Some("s"))
        spark.sql(s"REFRESH TABLE $table")

        // The query prunes s.b, so the pruned task schema omits it.
        checkIcebergNativeScan(s"SELECT id, s.a FROM $table ORDER BY id")
        // With pruning off the scan reads s.b too, and the file lacks it.
        withSQLConf(CometConf.COMET_ICEBERG_NESTED_SCHEMA_PRUNING_ENABLED.key -> "false") {
          checkIcebergNativeScanFallback(
            s"SELECT id, s.a FROM $table ORDER BY id",
            "nested default read by the unpruned task schema")
        }
        checkIcebergNativeScanFallback(
          s"SELECT id, s.b FROM $table ORDER BY id",
          "nested default read by the query")
        spark.sql(s"DROP TABLE $table")
      }
    }
  }

  // iceberg-rust binds an equality delete's key by name, and rejects a case-insensitive name that
  // matches two columns. The delete's key is taken from the task schema, spelled exactly as in it,
  // so the binding is case sensitive. The query reads neither column, so `id` is referenced only
  // by the delete; the issue 5540 tests below read both.
  test("equality delete on a column whose name differs from another only by case") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        SQLConf.CASE_SENSITIVE.key -> "true",
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {
        val table = "test_cat.db.eq_delete_case"
        spark.sql(
          s"CREATE TABLE $table (id INT, ID STRING, v STRING) USING iceberg " +
            "TBLPROPERTIES ('format-version' = '2')")
        spark.sql(s"INSERT INTO $table VALUES (1, 'a', 'x'), (2, 'b', 'y'), (3, 'c', 'z')")
        commitEqualityDelete("test_cat", "db", "eq_delete_case", "id", 2, warehouseDir)

        // The pruned task schema holds only `v` and the key `id`. The full one holds both columns.
        checkPrunedAndFullReads(s"SELECT v FROM $table ORDER BY v")
        spark.sql(s"DROP TABLE $table")
      }
    }
  }

  // The key `s.k` is nested, which iceberg-rust cannot look up, so the scan must fall back.
  test("equality delete keyed on a nested field falls back to Spark") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {
        val table = "test_cat.db.nested_eq_delete"
        try {
          spark.sql(
            s"CREATE TABLE $table (id INT, s STRUCT<k: INT, a: INT>) USING iceberg " +
              "TBLPROPERTIES ('format-version' = '2')")
          spark.sql(
            s"INSERT INTO $table SELECT CAST(id AS INT), " +
              "named_struct('k', CAST(id % 10 AS INT), 'a', CAST(id AS INT)) FROM range(100)")

          val icebergTable = Spark3Util.loadIcebergTable(spark, table)
          val deleteRowSchema = icebergTable.schema().select("s.k")
          val struct = org.apache.iceberg.data.GenericRecord
            .create(deleteRowSchema.findField("s").`type`().asStructType())
          struct.setField("k", Integer.valueOf(3))
          val row = org.apache.iceberg.data.GenericRecord.create(deleteRowSchema)
          row.setField("s", struct)
          val out = icebergTable
            .io()
            .newOutputFile(
              new File(warehouseDir, s"eq-delete-${System.nanoTime()}.parquet").toString)
          val deleteFile = org.apache.iceberg.data.CometEqualityDeletes.write(
            icebergTable,
            out,
            null,
            java.util.Collections.singletonList[org.apache.iceberg.data.Record](row),
            deleteRowSchema,
            Some(Array(icebergTable.schema().findField("s.k").fieldId())))
          icebergTable.newRowDelta().addDeletes(deleteFile).commit()

          // Select the key: if the query leaves it out, even Spark returns the wrong rows.
          val df = spark.sql(s"SELECT count(*), sum(s.k), sum(s.a) FROM $table")
          checkAnswer(df, Row(90L, 420L, 4470L))
          val plan = df.queryExecution.executedPlan
          assert(
            collectIcebergNativeScans(plan).isEmpty,
            "A nested equality-delete key must prevent the native Iceberg scan")
          val fallbackReasons = new ExtendedExplainInfo().getFallbackReasons(plan)
          assert(
            fallbackReasons.exists(_.contains("Equality delete on nested field 'k'")),
            s"Expected nested equality-delete fallback, found: ${fallbackReasons.mkString(", ")}")
        } finally {
          spark.sql(s"DROP TABLE IF EXISTS $table PURGE")
        }
      }
    }
  }

  /** Returns one message per query failing [[checkIcebergNativeScan]], so all are reported. */
  private def failingNativeScanChecks(queries: Seq[String]): Seq[String] =
    queries.flatMap { q =>
      try {
        checkIcebergNativeScan(q)
        None
      } catch {
        case scala.util.control.NonFatal(e) =>
          val plan =
            try spark.sql(q).queryExecution.executedPlan.toString
            catch { case scala.util.control.NonFatal(pe) => s"<plan failed: ${pe.getMessage}>" }
          Some(s"QUERY: $q\nERROR: ${e.getMessage}\nPLAN:\n$plan")
      }
    }

  private def withCaseCatalog(warehouseDir: File, caseSensitive: Boolean)(f: => Unit): Unit =
    withSQLConf(
      "spark.sql.catalog.case_cat" -> "org.apache.iceberg.spark.SparkCatalog",
      "spark.sql.catalog.case_cat.type" -> "hadoop",
      "spark.sql.catalog.case_cat.warehouse" -> warehouseDir.getAbsolutePath,
      SQLConf.CASE_SENSITIVE.key -> caseSensitive.toString,
      CometConf.COMET_ENABLED.key -> "true",
      CometConf.COMET_EXEC_ENABLED.key -> "true",
      CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true")(f)

  private def importParquetInto(
      table: org.apache.iceberg.Table,
      sourceTable: String,
      stagingDir: String): Unit =
    Class
      .forName("org.apache.iceberg.spark.SparkTableUtil")
      .getMethod(
        "importSparkTable",
        classOf[org.apache.spark.sql.SparkSession],
        classOf[org.apache.spark.sql.catalyst.TableIdentifier],
        classOf[org.apache.iceberg.Table],
        classOf[String])
      .invoke(
        null,
        spark,
        new org.apache.spark.sql.catalyst.TableIdentifier(sourceTable),
        table,
        stagingDir)

  test("issue 5540: equality deletes keyed on columns a and A") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withTempIcebergDir { warehouseDir =>
      val t = "case_cat.db.case_pair_eq"
      var failures = Seq.empty[String]
      withCaseCatalog(warehouseDir, caseSensitive = true) {
        spark.sql(
          s"CREATE TABLE $t (a INT, A INT) USING iceberg TBLPROPERTIES ('format-version' = '2')")
        spark.sql(s"INSERT INTO $t VALUES (1, 20), (3, 40), (5, 60)")
        // Binding either delete key by a folded name would misread one of them.
        commitEqualityDelete("case_cat", "db", "case_pair_eq", "a", 1, warehouseDir)
        commitEqualityDelete("case_cat", "db", "case_pair_eq", "A", 40, warehouseDir)
        failures = failingNativeScanChecks(
          Seq(
            s"SELECT a, A FROM $t ORDER BY a",
            s"SELECT A FROM $t ORDER BY A",
            s"SELECT a FROM $t ORDER BY a",
            s"SELECT count(*) FROM $t"))
      }
      // `a` is ambiguous here, so name no column; Spark 4.1+ rejects the duplicates itself.
      withCaseCatalog(warehouseDir, caseSensitive = false) {
        Seq(s"SELECT * FROM $t", s"SELECT count(*) FROM $t").foreach { query =>
          if (isSpark41Plus) {
            val e = intercept[org.apache.spark.sql.AnalysisException](spark.sql(query).collect())
            assert(e.getMessage.contains("COLUMN_ALREADY_EXISTS"), e.getMessage)
          } else {
            checkIcebergNativeScan(query)
          }
        }
      }
      withCaseCatalog(warehouseDir, caseSensitive = true) {
        spark.sql(s"DROP TABLE $t")
      }
      assert(failures.isEmpty, failures.mkString("\n\n=====\n\n"))
    }
  }

  test("issue 5540: case-insensitive control on mixed-case column names") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withTempIcebergDir { warehouseDir =>
      withCaseCatalog(warehouseDir, caseSensitive = false) {
        val t = "case_cat.db.mixed_case"
        spark.sql(
          s"CREATE TABLE $t (Id INT, Val INT) USING iceberg " +
            "TBLPROPERTIES ('format-version' = '2')")
        spark.sql(s"INSERT INTO $t VALUES (1, 20), (3, 40), (5, 60)")
        commitEqualityDelete("case_cat", "db", "mixed_case", "Id", 1, warehouseDir)
        val failures = failingNativeScanChecks(
          Seq(
            s"SELECT id, VAL FROM $t ORDER BY ID",
            s"SELECT ID FROM $t WHERE val = 40",
            s"SELECT * FROM $t WHERE ID > 2 ORDER BY id"))
        spark.sql(s"DROP TABLE $t")
        assert(failures.isEmpty, failures.mkString("\n\n=====\n\n"))
      }
    }
  }

  test("issue 5540: equality delete survives a case-only column rename") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withTempIcebergDir { warehouseDir =>
      val t = "case_cat.db.case_rename"
      withCaseCatalog(warehouseDir, caseSensitive = true) {
        spark.sql(
          s"CREATE TABLE $t (id INT, val INT) USING iceberg " +
            "TBLPROPERTIES ('format-version' = '2')")
        spark.sql(s"INSERT INTO $t VALUES (1, 10), (2, 20), (3, 30)")
        commitEqualityDelete("case_cat", "db", "case_rename", "id", 2, warehouseDir)
        spark.sql(s"ALTER TABLE $t RENAME COLUMN id TO ID")
      }
      Seq(true, false).foreach { caseSensitive =>
        withCaseCatalog(warehouseDir, caseSensitive) {
          checkIcebergNativeScan(s"SELECT ID, val FROM $t ORDER BY ID")
          checkIcebergNativeScan(s"SELECT count(*) FROM $t")
        }
      }
      withCaseCatalog(warehouseDir, caseSensitive = true) {
        spark.sql(s"DROP TABLE $t")
      }
    }
  }

  test("issue 5540: name mapping onto physical columns that differ in case") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withTempIcebergDir { warehouseDir =>
      val t = "case_cat.db.case_mapped"
      val dataPath = s"${warehouseDir.getAbsolutePath}/case_mapped_src"
      withCaseCatalog(warehouseDir, caseSensitive = false) {
        spark
          .sql("SELECT CAST(id AS INT) AS ID, CAST(id * 10 AS INT) AS Val FROM range(1, 4)")
          .coalesce(1)
          .write
          .parquet(dataPath)
        spark.sql(s"CREATE TABLE $t (id INT, val INT) USING iceberg")
        // Set before the import so the file's column metrics are computed through the mapping.
        spark.sql(
          s"ALTER TABLE $t SET TBLPROPERTIES ('schema.name-mapping.default' = " +
            """'[{"field-id":1,"names":["ID"]},{"field-id":2,"names":["Val"]}]')""")
        val icebergTable = loadIcebergTable(spark, "case_cat", "db", "case_mapped")
          .asInstanceOf[org.apache.iceberg.Table]
        spark.sql(s"CREATE TABLE parquet_case_mapped USING parquet LOCATION '$dataPath'")
        try {
          importParquetInto(icebergTable, "parquet_case_mapped", s"$warehouseDir/staging")
          Seq(true, false).foreach { caseSensitive =>
            withCaseCatalog(warehouseDir, caseSensitive) {
              checkIcebergNativeScan(s"SELECT id, val FROM $t ORDER BY id")
              checkIcebergNativeScan(s"SELECT val FROM $t WHERE id = 2")
            }
          }
        } finally {
          spark.sql("DROP TABLE IF EXISTS parquet_case_mapped")
          spark.sql(s"DROP TABLE IF EXISTS $t")
        }
      }
    }
  }

  test("issue 5540: name mapping onto nested children that differ in case falls back to Spark") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    val name = "case_mapped_nested"
    val t = s"case_cat.db.$name"
    // Physical (s, x, y) names, exact and case-variant; all fall back, since any name mapping
    // over a nested column does.
    Seq(("s", "x", "y"), ("S", "X", "Y"), ("s", "X", "y")).foreach { case (sName, xName, yName) =>
      withTempIcebergDir { warehouseDir =>
        val dataPath = s"${warehouseDir.getAbsolutePath}/${name}_src"
        withCaseCatalog(warehouseDir, caseSensitive = false) {
          spark
            .sql(s"SELECT CAST(id AS INT) AS id, named_struct('$xName', CAST(id * 10 AS INT), " +
              s"'$yName', CAST(id * 100 AS INT)) AS $sName FROM range(1, 4)")
            .coalesce(1)
            .write
            .parquet(dataPath)
          spark.sql(s"CREATE TABLE $t (id INT, s STRUCT<x: INT, y: INT>) USING iceberg")
          val icebergTable = loadIcebergTable(spark, "case_cat", "db", name)
            .asInstanceOf[org.apache.iceberg.Table]
          def fieldId(path: String): Int = icebergTable.schema().findField(path).fieldId()
          val mapping =
            s"""[{"field-id":${fieldId("id")},"names":["id"]},""" +
              s"""{"field-id":${fieldId("s")},"names":["$sName"],"fields":[""" +
              s"""{"field-id":${fieldId("s.x")},"names":["$xName"]},""" +
              s"""{"field-id":${fieldId("s.y")},"names":["$yName"]}]}]"""
          spark.sql(
            s"ALTER TABLE $t SET TBLPROPERTIES ('schema.name-mapping.default' = '$mapping')")
          icebergTable.refresh()
          spark.sql(s"CREATE TABLE parquet_$name USING parquet LOCATION '$dataPath'")
          try {
            importParquetInto(icebergTable, s"parquet_$name", s"$warehouseDir/staging")
            // Spark reads the mapped children, so the checks below compare against real values.
            withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
              assert(
                spark.sql(s"SELECT id, s FROM $t ORDER BY id").collect().toSeq ==
                  (1 to 3).map(i => Row(i, Row(i * 10, i * 100))))
            }
            for {
              caseSensitive <- Seq(false, true)
              pruning <- Seq(true, false)
            } {
              withCaseCatalog(warehouseDir, caseSensitive) {
                // Spark's key prunes the fallback scan, Comet's a native one.
                withSQLConf(
                  SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> pruning.toString,
                  CometConf.COMET_ICEBERG_NESTED_SCHEMA_PRUNING_ENABLED.key -> pruning.toString) {
                  val label = s"file $sName<$xName, $yName>, caseSensitive=$caseSensitive, " +
                    s"nestedPruning=$pruning: "
                  // iceberg-rust maps top-level names only, so these fall back: natively, `s`
                  // beside `id` reads NULL (#6790) and a pruned `s.y` over `X`, `Y` reads `X`
                  // (#7134).
                  val queries = Seq(
                    s"SELECT id, s FROM $t ORDER BY id",
                    s"SELECT s FROM $t ORDER BY s.x",
                    s"SELECT s.x FROM $t ORDER BY s.x",
                    s"SELECT s.y FROM $t ORDER BY s.y",
                    s"SELECT s.y FROM $t WHERE s.x = 20")
                  withClue(label) {
                    for (query <- queries) {
                      val (_, plan) = checkSparkAnswerAndFallbackReason(
                        query,
                        "Nested columns with Iceberg name mapping")
                      assert(
                        collectIcebergNativeScans(plan).isEmpty,
                        s"found a native Iceberg scan. Plan:\n$plan")
                    }
                  }
                }
              }
            }
          } finally {
            spark.sql(s"DROP TABLE IF EXISTS parquet_$name")
            spark.sql(s"DROP TABLE IF EXISTS $t")
          }
        }
      }
    }
  }

  test("issue 5540: metadata columns beside data columns under case sensitivity") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withTempIcebergDir { warehouseDir =>
      val t = "case_cat.db.case_meta"
      var failures = Seq.empty[String]
      withCaseCatalog(warehouseDir, caseSensitive = true) {
        spark.sql(
          s"CREATE TABLE $t (id INT, Region STRING, val INT) USING iceberg " +
            "PARTITIONED BY (Region) TBLPROPERTIES ('format-version' = '2')")
        spark.sql(s"INSERT INTO $t VALUES (1, 'a', 10), (2, 'a', 20), (3, 'b', 30)")
      }
      // Metadata columns resolve by reserved field id and keep Iceberg's reserved names, so the
      // native scan's exact name check finds them too.
      Seq(true, false).foreach { caseSensitive =>
        withCaseCatalog(warehouseDir, caseSensitive) {
          failures ++= failingNativeScanChecks(Seq(
            s"SELECT _file, id FROM $t ORDER BY id",
            s"SELECT _pos, id FROM $t ORDER BY id",
            s"SELECT _partition, id FROM $t ORDER BY id",
            s"SELECT _partition.Region, id FROM $t ORDER BY id",
            s"SELECT _spec_id, id FROM $t ORDER BY id",
            s"SELECT id, Region, val, _file, _pos, _spec_id, _partition FROM $t ORDER BY id"))
            .map(f => s"[caseSensitive=$caseSensitive]\n$f")
        }
      }
      withCaseCatalog(warehouseDir, caseSensitive = true) {
        spark.sql(s"DROP TABLE $t")
      }
      assert(failures.isEmpty, failures.mkString("\n\n=====\n\n"))
    }
  }

  test("issue 5540: nested struct field renamed by case only") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withTempIcebergDir { warehouseDir =>
      val t = "case_cat.db.case_nested"
      withCaseCatalog(warehouseDir, caseSensitive = true) {
        spark.sql(
          s"CREATE TABLE $t (id INT, s STRUCT<x: INT, ts: TIMESTAMP, y: INT>) USING iceberg")
        spark.sql(
          s"INSERT INTO $t VALUES " +
            "(1, named_struct('x', 10, 'ts', TIMESTAMP '2024-01-15 10:30:00.123', 'y', 100)), " +
            "(2, named_struct('x', 20, 'ts', TIMESTAMP '2025-06-30 23:59:59.654', 'y', 200))")
        spark.sql(s"ALTER TABLE $t RENAME COLUMN s.x TO X")
      }
      withCaseCatalog(warehouseDir, caseSensitive = false) {
        Seq(
          s"SELECT id, s FROM $t ORDER BY id",
          s"SELECT id, s.X FROM $t ORDER BY id",
          s"SELECT id, s.ts FROM $t ORDER BY id",
          s"SELECT id, s.X, s.ts FROM $t ORDER BY id",
          s"SELECT id, s.ts FROM $t WHERE s.X = 20",
          s"SELECT id FROM $t WHERE s.X = 20").foreach { query =>
          checkIcebergNativeScan(query)
        }
        spark.sql(s"DROP TABLE $t")
      }
    }
  }

  test("issue 5540: nested field renamed under A beside a") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withTempIcebergDir { warehouseDir =>
      val t = "case_cat.db.case_pair_nested"
      withCaseCatalog(warehouseDir, caseSensitive = true) {
        // After the rename `a` and `A` share the shape <x, z>, since case-insensitive schema
        // pruning requests `A` with the type of `a`.
        spark.sql(
          s"CREATE TABLE $t (a STRUCT<x: INT, z: INT>, A STRUCT<x: INT, y: INT>) USING iceberg")
        spark.sql(
          s"INSERT INTO $t VALUES " +
            "(named_struct('x', 1, 'z', 2), named_struct('x', 10, 'y', 100)), " +
            "(named_struct('x', 3, 'z', 4), " +
            "named_struct('x', CAST(NULL AS INT), 'y', CAST(NULL AS INT)))")
        spark.sql(s"ALTER TABLE $t RENAME COLUMN A.y TO z")
        spark.sql(
          s"INSERT INTO $t VALUES " +
            "(named_struct('x', 5, 'z', 6), named_struct('x', 30, 'z', 300))")
      }
      // iceberg-rust matches the nested fields of `A` by field id, so `A.z` reads natively.
      withCaseCatalog(warehouseDir, caseSensitive = false) {
        val query = s"SELECT * FROM $t"
        if (isSpark41Plus) {
          val e = intercept[org.apache.spark.sql.AnalysisException](spark.sql(query).collect())
          assert(e.getMessage.contains("COLUMN_ALREADY_EXISTS"), e.getMessage)
        } else {
          checkIcebergNativeScan(query)
        }
      }
      withCaseCatalog(warehouseDir, caseSensitive = true) {
        checkIcebergNativeScan(s"SELECT a FROM $t")
        checkIcebergNativeScan(s"SELECT A FROM $t")
        spark.sql(s"DROP TABLE $t")
      }
    }
  }

  test("issue 5540: struct under A with no fields in common beside a") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withTempIcebergDir { warehouseDir =>
      val t = "case_cat.db.case_pair_disjoint"
      withCaseCatalog(warehouseDir, caseSensitive = true) {
        // `a` has the shape `A` ends up with, since case-insensitive schema pruning requests `A`
        // with the type of `a`. The file written first has none of the current fields of `A`.
        spark.sql(s"CREATE TABLE $t (a STRUCT<z: INT>, A STRUCT<y: INT>) USING iceberg")
        spark.sql(s"INSERT INTO $t VALUES (named_struct('z', 1), named_struct('y', 10))")
        spark.sql(s"ALTER TABLE $t ADD COLUMN A.z INT")
        spark.sql(s"ALTER TABLE $t DROP COLUMN A.y")
      }
      // The field id of `A`, not of `a`, has to reach the check for structs with no fields in
      // common.
      withCaseCatalog(warehouseDir, caseSensitive = false) {
        val query = s"SELECT * FROM $t"
        if (isSpark41Plus) {
          val e = intercept[org.apache.spark.sql.AnalysisException](spark.sql(query).collect())
          assert(e.getMessage.contains("COLUMN_ALREADY_EXISTS"), e.getMessage)
        } else {
          checkNestedFieldEvolutionFallback(query, "A")
        }
      }
      withCaseCatalog(warehouseDir, caseSensitive = true) {
        checkIcebergNativeScan(s"SELECT a FROM $t")
        checkNestedFieldEvolutionFallback(s"SELECT A FROM $t", "A")
        spark.sql(s"DROP TABLE $t")
      }
    }
  }

  test("MOR table with multiple delete operations - mixed delete types") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE test_cat.db.multi_delete_test (
            id INT,
            data STRING
          ) USING iceberg
          TBLPROPERTIES (
            'write.delete.mode' = 'merge-on-read',
            'write.merge.mode' = 'merge-on-read'
          )
        """)

        spark.sql("""
          INSERT INTO test_cat.db.multi_delete_test
          SELECT id, CONCAT('data_', CAST(id AS STRING)) as data
          FROM range(100)
        """)

        spark.sql("DELETE FROM test_cat.db.multi_delete_test WHERE id < 10")
        spark.sql("DELETE FROM test_cat.db.multi_delete_test WHERE id > 90")
        spark.sql("DELETE FROM test_cat.db.multi_delete_test WHERE id % 10 = 5")

        checkIcebergNativeScan("SELECT * FROM test_cat.db.multi_delete_test ORDER BY id")

        spark.sql("DROP TABLE test_cat.db.multi_delete_test")
      }
    }
  }

  // MOR positional deletes accumulated across multiple snapshots, then compacted with
  // rewrite_data_files (the equivalent of Trino's OPTIMIZE). Exercises the native delete-file
  // size fill over a multi-snapshot, post-compaction delete layout.
  test("MOR positional deletes after rewrite_data_files compaction") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    // CALL <proc> is only in Spark's own SQL grammar on 4.0+; on 3.x it needs Iceberg's
    // session-extension parser, which the Comet test session does not register.
    assume(isSpark40Plus, "CALL procedure syntax requires Spark 4.0+")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE test_cat.db.compacted_delete_test (
            id INT,
            value DOUBLE
          ) USING iceberg
          TBLPROPERTIES (
            'write.delete.mode' = 'merge-on-read',
            'write.merge.mode' = 'merge-on-read',
            'format-version' = '2'
          )
        """)

        // Build a multi-snapshot history: several inserts into separate data files,
        // interleaved with deletes that produce positional delete files.
        (0 until 5).foreach { batch =>
          val lo = batch * 100
          val hi = lo + 100
          spark.sql(s"""
            INSERT INTO test_cat.db.compacted_delete_test
            SELECT id, CAST(id AS DOUBLE) * 1.5 AS value
            FROM range($lo, $hi)
          """)
          spark.sql(
            s"DELETE FROM test_cat.db.compacted_delete_test WHERE id % 7 = 0 AND id >= $lo AND id < $hi")
        }

        // Compaction equivalent to Trino's OPTIMIZE; rewrites data files and may rewrite or
        // re-reference position delete files.
        spark.sql("CALL test_cat.system.rewrite_data_files(table => 'db.compacted_delete_test')")

        // More deletes after compaction so the live snapshot mixes pre- and post-compaction deletes.
        spark.sql("DELETE FROM test_cat.db.compacted_delete_test WHERE id % 13 = 0")

        checkIcebergNativeScan("SELECT * FROM test_cat.db.compacted_delete_test ORDER BY id")
        checkIcebergNativeScan("SELECT COUNT(*) FROM test_cat.db.compacted_delete_test")
        checkIcebergNativeScan("SELECT SUM(value) FROM test_cat.db.compacted_delete_test")

        spark.sql("DROP TABLE test_cat.db.compacted_delete_test")
      }
    }
  }

  // When a delete file cannot be statted natively, the scan must fail loudly rather than read the
  // data file with deletes silently dropped. Here we delete the positional delete file from disk
  // after it is committed, so the native fill_delete_file_sizes stat fails.
  test("delete file stat failure surfaces as an exception") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE test_cat.db.missing_delete_test (
            id INT,
            value DOUBLE
          ) USING iceberg
          TBLPROPERTIES (
            'write.delete.mode' = 'merge-on-read',
            'write.merge.mode' = 'merge-on-read',
            'format-version' = '2'
          )
        """)

        spark.sql("""
          INSERT INTO test_cat.db.missing_delete_test
          SELECT id, CAST(id AS DOUBLE) FROM range(20)
        """)
        spark.sql("DELETE FROM test_cat.db.missing_delete_test WHERE id IN (3, 7, 11)")

        // Authoritative delete file paths from Iceberg's metadata table (Comet falls back to
        // Spark for metadata tables, so this read does not depend on the native scan).
        val deletePaths = spark
          .sql("SELECT file_path FROM test_cat.db.missing_delete_test.delete_files")
          .collect()
          .map(_.getString(0))
        assert(deletePaths.nonEmpty, "expected at least one positional delete file")

        deletePaths.foreach { p =>
          // Iceberg may report the path with or without a file: scheme.
          val local = if (p.startsWith("file:")) new File(new URI(p)) else new File(p)
          assert(local.delete(), s"failed to remove delete file from disk: $p")
        }

        // If deletes were silently dropped, COUNT(*) would return a wrong count with no error and
        // this intercept would fail. The fill must fail the scan instead.
        val e = intercept[Exception] {
          spark.sql("SELECT COUNT(*) FROM test_cat.db.missing_delete_test").collect()
        }
        assert(
          e.getMessage != null && e.getMessage.contains("stat delete file"),
          s"expected a delete-file stat failure, got: ${e.getMessage}")

        spark.sql("DROP TABLE test_cat.db.missing_delete_test")
      }
    }
  }

  test("verify no duplicate rows across multiple partitions") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true",
        // Create multiple files to ensure multiple partitions
        "spark.sql.files.maxRecordsPerFile" -> "50") {

        spark.sql("""
          CREATE TABLE test_cat.db.multipart_test (
            id INT,
            data STRING
          ) USING iceberg
        """)

        spark.sql("""
          INSERT INTO test_cat.db.multipart_test
          SELECT id, CONCAT('data_', CAST(id AS STRING)) as data
          FROM range(500)
        """)

        // Critical: COUNT(*) vs COUNT(DISTINCT id) catches duplicates across partitions
        checkIcebergNativeScan("SELECT COUNT(DISTINCT id) FROM test_cat.db.multipart_test")
        checkIcebergNativeScan(
          "SELECT * FROM test_cat.db.multipart_test WHERE id < 10 ORDER BY id")
        checkIcebergNativeScan(
          "SELECT * FROM test_cat.db.multipart_test WHERE id >= 490 ORDER BY id")

        spark.sql("DROP TABLE test_cat.db.multipart_test")
      }
    }
  }

  test("filter pushdown with multi-partition table") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true",
        "spark.sql.files.maxRecordsPerFile" -> "20") {

        spark.sql("""
          CREATE TABLE test_cat.db.filter_multipart (
            id INT,
            category STRING,
            value DOUBLE
          ) USING iceberg
        """)

        spark.sql("""
          INSERT INTO test_cat.db.filter_multipart
          SELECT
            id,
            CASE WHEN id % 2 = 0 THEN 'even' ELSE 'odd' END as category,
            CAST(id * 1.5 AS DOUBLE) as value
          FROM range(200)
        """)

        checkIcebergNativeScan(
          "SELECT * FROM test_cat.db.filter_multipart WHERE id > 150 ORDER BY id")
        checkIcebergNativeScan(
          "SELECT * FROM test_cat.db.filter_multipart WHERE category = 'even' AND id < 50 ORDER BY id")
        checkIcebergNativeScan(
          "SELECT COUNT(DISTINCT id) FROM test_cat.db.filter_multipart WHERE id BETWEEN 50 AND 100")
        checkIcebergNativeScan(
          "SELECT SUM(value) FROM test_cat.db.filter_multipart WHERE category = 'odd'")

        spark.sql("DROP TABLE test_cat.db.filter_multipart")
      }
    }
  }

  test("date partitioned table with date range queries") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE test_cat.db.date_partitioned (
            id INT,
            event_date DATE,
            value STRING
          ) USING iceberg
          PARTITIONED BY (days(event_date))
        """)

        spark.sql("""
          INSERT INTO test_cat.db.date_partitioned VALUES
          (1, DATE '2024-01-01', 'a'), (2, DATE '2024-01-02', 'b'),
          (3, DATE '2024-01-03', 'c'), (4, DATE '2024-01-15', 'd'),
          (5, DATE '2024-01-16', 'e'), (6, DATE '2024-02-01', 'f')
        """)

        checkIcebergNativeScan("SELECT * FROM test_cat.db.date_partitioned ORDER BY id")
        checkIcebergNativeScan(
          "SELECT * FROM test_cat.db.date_partitioned WHERE event_date = DATE '2024-01-01'")
        checkIcebergNativeScan(
          "SELECT * FROM test_cat.db.date_partitioned WHERE event_date BETWEEN DATE '2024-01-01' AND DATE '2024-01-03' ORDER BY id")
        checkIcebergNativeScan(
          "SELECT event_date, COUNT(*) FROM test_cat.db.date_partitioned GROUP BY event_date ORDER BY event_date")

        spark.sql("DROP TABLE test_cat.db.date_partitioned")
      }
    }
  }

  test("bucket partitioned table") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE test_cat.db.bucket_partitioned (
            id INT,
            value DOUBLE
          ) USING iceberg
          PARTITIONED BY (bucket(4, id))
        """)

        spark.sql("""
          INSERT INTO test_cat.db.bucket_partitioned
          SELECT id, CAST(id * 1.5 AS DOUBLE) as value
          FROM range(100)
        """)

        checkIcebergNativeScan("SELECT * FROM test_cat.db.bucket_partitioned ORDER BY id")
        checkIcebergNativeScan("SELECT COUNT(DISTINCT id) FROM test_cat.db.bucket_partitioned")
        checkIcebergNativeScan("SELECT SUM(value) FROM test_cat.db.bucket_partitioned")
        checkIcebergNativeScan(
          "SELECT * FROM test_cat.db.bucket_partitioned WHERE id < 20 ORDER BY id")

        spark.sql("DROP TABLE test_cat.db.bucket_partitioned")
      }
    }
  }

  test("partition pruning - bucket transform verifies files are skipped") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE test_cat.db.bucket_pruning (
            id INT,
            data STRING
          ) USING iceberg
          PARTITIONED BY (bucket(8, id))
        """)

        (0 until 8).foreach { bucket =>
          spark.sql(s"""
            INSERT INTO test_cat.db.bucket_pruning
            SELECT id, CONCAT('data_', CAST(id AS STRING)) as data
            FROM range(${bucket * 100}, ${(bucket + 1) * 100})
          """)
        }

        val specificIds = Seq(5, 15, 25)
        val df = spark.sql(s"""
          SELECT * FROM test_cat.db.bucket_pruning
          WHERE id IN (${specificIds.mkString(",")})
        """)

        val scanNodes = df.queryExecution.executedPlan
          .collectLeaves()
          .collect { case s: CometIcebergNativeScanExec => s }

        assert(scanNodes.nonEmpty, "Expected at least one CometIcebergNativeScanExec node")

        val metrics = scanNodes.head.metrics

        val result = df.collect()
        assert(result.length == specificIds.length)

        // With bucket partitioning, pruning occurs at the file level, not manifest level
        // Bucket transforms use hash-based bucketing, so manifests may contain files from
        // multiple buckets. Iceberg can skip individual files based on bucket metadata,
        // but cannot skip entire manifests.
        assert(
          metrics("resultDataFiles").value < 8,
          "Bucket pruning should skip some files, but read " +
            s"${metrics("resultDataFiles").value} out of 8")
        assert(
          metrics("skippedDataFiles").value > 0,
          "Expected skipped data files due to bucket pruning, got" +
            s"${metrics("skippedDataFiles").value}")

        spark.sql("DROP TABLE test_cat.db.bucket_pruning")
      }
    }
  }

  test("partition pruning - truncate transform verifies files are skipped") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE test_cat.db.truncate_pruning (
            id INT,
            message STRING
          ) USING iceberg
          PARTITIONED BY (truncate(5, message))
        """)

        val prefixes = Seq("alpha", "bravo", "charlie", "delta", "echo")
        prefixes.zipWithIndex.foreach { case (prefix, idx) =>
          spark.sql(s"""
            INSERT INTO test_cat.db.truncate_pruning
            SELECT
              id,
              CONCAT('$prefix', '_suffix_', CAST(id AS STRING)) as message
            FROM range(${idx * 10}, ${(idx + 1) * 10})
          """)
        }

        val df = spark.sql("""
          SELECT * FROM test_cat.db.truncate_pruning
          WHERE message LIKE 'alpha%'
        """)

        val scanNodes = df.queryExecution.executedPlan
          .collectLeaves()
          .collect { case s: CometIcebergNativeScanExec => s }

        assert(scanNodes.nonEmpty, "Expected at least one CometIcebergNativeScanExec node")

        val metrics = scanNodes.head.metrics

        val result = df.collect()
        assert(result.length == 10)
        assert(result.forall(_.getString(1).startsWith("alpha")))

        // Partition pruning occurs at the manifest level, not file level
        // Each INSERT creates one manifest, so we verify skippedDataManifests
        assert(
          metrics("resultDataFiles").value == 1,
          s"Truncate pruning should only read 1 file, read ${metrics("resultDataFiles").value}")
        assert(
          metrics("skippedDataManifests").value == 4,
          s"Expected 4 skipped manifests, got ${metrics("skippedDataManifests").value}")

        spark.sql("DROP TABLE test_cat.db.truncate_pruning")
      }
    }
  }

  test("partition pruning - hour transform verifies files are skipped") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE test_cat.db.hour_pruning (
            id INT,
            event_time TIMESTAMP,
            data STRING
          ) USING iceberg
          PARTITIONED BY (hour(event_time))
        """)

        (0 until 6).foreach { hour =>
          spark.sql(s"""
            INSERT INTO test_cat.db.hour_pruning
            SELECT
              id,
              CAST('2024-01-01 $hour:00:00' AS TIMESTAMP) as event_time,
              CONCAT('event_', CAST(id AS STRING)) as data
            FROM range(${hour * 10}, ${(hour + 1) * 10})
          """)
        }

        val df = spark.sql("""
          SELECT * FROM test_cat.db.hour_pruning
          WHERE event_time >= CAST('2024-01-01 04:00:00' AS TIMESTAMP)
        """)

        val scanNodes = df.queryExecution.executedPlan
          .collectLeaves()
          .collect { case s: CometIcebergNativeScanExec => s }

        assert(scanNodes.nonEmpty, "Expected at least one CometIcebergNativeScanExec node")

        val metrics = scanNodes.head.metrics

        val result = df.collect()
        assert(result.length == 20)

        // Partition pruning occurs at the manifest level, not file level
        // Each INSERT creates one manifest, so we verify skippedDataManifests
        assert(
          metrics("resultDataFiles").value == 2,
          s"Hour pruning should read 2 files (hours 4-5), read ${metrics("resultDataFiles").value}")
        assert(
          metrics("skippedDataManifests").value == 4,
          s"Expected 4 skipped manifests (hours 0-3), got ${metrics("skippedDataManifests").value}")

        spark.sql("DROP TABLE test_cat.db.hour_pruning")
      }
    }
  }

  test("schema evolution - add column") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE test_cat.db.schema_evolution (
            id INT,
            name STRING
          ) USING iceberg
        """)

        spark.sql("""
          INSERT INTO test_cat.db.schema_evolution VALUES (1, 'Alice'), (2, 'Bob')
        """)

        spark.sql("ALTER TABLE test_cat.db.schema_evolution ADD COLUMN age INT")

        spark.sql("""
          INSERT INTO test_cat.db.schema_evolution VALUES (3, 'Charlie', 30), (4, 'Diana', 25)
        """)

        checkIcebergNativeScan("SELECT * FROM test_cat.db.schema_evolution ORDER BY id")
        checkIcebergNativeScan("SELECT id, name FROM test_cat.db.schema_evolution ORDER BY id")
        checkIcebergNativeScan(
          "SELECT id, age FROM test_cat.db.schema_evolution WHERE age IS NOT NULL ORDER BY id")

        spark.sql("DROP TABLE test_cat.db.schema_evolution")
      }
    }
  }

  test("schema evolution - drop column") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE test_cat.db.drop_column_test (
            id INT,
            name STRING,
            age INT
          ) USING iceberg
        """)

        spark.sql("""
          INSERT INTO test_cat.db.drop_column_test VALUES (1, 'Alice', 30), (2, 'Bob', 25)
        """)

        // Drop the age column
        spark.sql("ALTER TABLE test_cat.db.drop_column_test DROP COLUMN age")

        // Insert new data without the age column
        spark.sql("""
          INSERT INTO test_cat.db.drop_column_test VALUES (3, 'Charlie'), (4, 'Diana')
        """)

        // Read all data - must handle old files (with age) and new files (without age)
        checkIcebergNativeScan("SELECT * FROM test_cat.db.drop_column_test ORDER BY id")
        checkIcebergNativeScan("SELECT id, name FROM test_cat.db.drop_column_test ORDER BY id")

        spark.sql("DROP TABLE test_cat.db.drop_column_test")
      }
    }
  }

  test("schema evolution - nested field added to a struct stays native") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        val table = "test_cat.db.evo_struct"
        spark.sql(s"CREATE TABLE $table (id INT, s STRUCT<a: INT>) USING iceberg")
        spark.sql(s"INSERT INTO $table VALUES (1, named_struct('a', 1)), (2, null)")
        val snapshotBeforeAdd = spark
          .sql(s"SELECT snapshot_id FROM $table.snapshots ORDER BY committed_at DESC LIMIT 1")
          .collect()(0)
          .getLong(0)
        spark.sql(s"ALTER TABLE $table ADD COLUMN s.b INT")
        spark.sql(s"INSERT INTO $table VALUES (3, named_struct('a', 3, 'b', 30))")

        // The first file lacks s.b, which the native read fills with NULLs.
        checkIcebergNativeScan(s"SELECT id, s FROM $table ORDER BY id")
        checkIcebergNativeScan(s"SELECT s FROM $table ORDER BY s.a")
        // Spark pushes these null checks into the scan.
        checkIcebergNativeScan(s"SELECT id, s FROM $table WHERE s IS NOT NULL ORDER BY id")
        checkIcebergNativeScan(s"SELECT id FROM $table WHERE s IS NULL ORDER BY id")
        checkIcebergNativeScan(s"SELECT id, s.a FROM $table ORDER BY id")
        checkIcebergNativeScans(
          s"SELECT l.id, r.id FROM $table l JOIN $table r ON l.s = r.s ORDER BY l.id",
          2)
        // The scan reads only s.b, which the first file lacks, so that file has none of the fields
        // the scan reads.
        checkNestedFieldEvolutionFallback(s"SELECT id, s.b FROM $table ORDER BY id", "s")
        // The old snapshot's files lack s.b too, and its schema does not have the field.
        checkIcebergNativeScan(s"SELECT id, s FROM $table VERSION AS OF $snapshotBeforeAdd")
        checkIcebergNativeScan(s"SELECT id FROM $table ORDER BY id")

        // A VERSION AS OF read whose full schema is older than the table's: the pruned-away
        // nested partition source `s.k` makes the scan read its full schema, and the dropped `c`
        // makes that the snapshot's, which still has the s.b that the first file predates. The
        // native read fills it with NULLs.
        val historical = "test_cat.db.evo_struct_historical"
        spark.sql(s"""
          CREATE TABLE $historical (id INT, c INT, s STRUCT<k: STRING, a: INT>)
          USING iceberg PARTITIONED BY (s.k)
        """)
        spark.sql(s"INSERT INTO $historical VALUES (1, 100, named_struct('k', 'east', 'a', 10))")
        spark.sql(s"ALTER TABLE $historical ADD COLUMN s.b INT")
        spark.sql(s"""
          INSERT INTO $historical VALUES (2, 200, named_struct('k', 'east', 'a', 20, 'b', 99))
        """)
        val snapshotWithB = latestSnapshotId(historical)
        spark.sql(s"ALTER TABLE $historical DROP COLUMN c")
        spark.sql(s"ALTER TABLE $historical DROP COLUMN s.b")
        checkIcebergNativeScan(
          s"SELECT id, c, s.a FROM $historical VERSION AS OF $snapshotWithB ORDER BY id")

        // Unpartitioned, the same read takes the pruned schema, which leaves s.b out. With pruning
        // off it reads the full schema. Both stay native.
        val unpartitioned = "test_cat.db.evo_struct_historical_unpartitioned"
        spark.sql(s"CREATE TABLE $unpartitioned (id INT, c INT, s STRUCT<a: INT>) USING iceberg")
        spark.sql(s"INSERT INTO $unpartitioned VALUES (1, 100, named_struct('a', 10))")
        spark.sql(s"ALTER TABLE $unpartitioned ADD COLUMN s.b INT")
        spark.sql(s"INSERT INTO $unpartitioned VALUES (2, 200, named_struct('a', 20, 'b', 99))")
        val unpartitionedSnapshot = latestSnapshotId(unpartitioned)
        spark.sql(s"ALTER TABLE $unpartitioned DROP COLUMN c")
        spark.sql(s"ALTER TABLE $unpartitioned DROP COLUMN s.b")
        val unpartitionedQuery =
          s"SELECT id, c, s.a FROM $unpartitioned VERSION AS OF $unpartitionedSnapshot ORDER BY id"
        checkIcebergNativeScan(unpartitionedQuery)
        withSQLConf(CometConf.COMET_ICEBERG_NESTED_SCHEMA_PRUNING_ENABLED.key -> "false") {
          checkIcebergNativeScan(unpartitionedQuery)
        }
        // The task schema is chosen during planning, so a query planned with pruning on still
        // reads the pruned schema when it runs with pruning off.
        val planned = spark.sql(unpartitionedQuery)
        assertSingleNativeScan(planned.queryExecution.executedPlan)
        withSQLConf(CometConf.COMET_ICEBERG_NESTED_SCHEMA_PRUNING_ENABLED.key -> "false") {
          checkAnswer(planned, Seq(Row(1, 100, 10), Row(2, 200, 20)))
        }

        Seq(table, historical, unpartitioned).foreach(t => spark.sql(s"DROP TABLE $t"))
      }
    }
  }

  test("schema evolution - nested field added inside an array or a map stays native") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        val listTable = "test_cat.db.evo_list"
        spark.sql(s"CREATE TABLE $listTable (id INT, items ARRAY<STRUCT<a: INT>>) USING iceberg")
        spark.sql(s"INSERT INTO $listTable VALUES (1, array(named_struct('a', 10))), (2, null)")
        spark.sql(s"ALTER TABLE $listTable ADD COLUMN items.element.b INT")
        spark.sql(s"INSERT INTO $listTable VALUES (3, array(named_struct('a', 30, 'b', 300)))")

        checkIcebergNativeScan(s"SELECT id, items FROM $listTable ORDER BY id")
        // Spark infers isnotnull(items) below a non-outer generator and pushes it into the scan.
        checkIcebergNativeScan(
          s"SELECT id, e.a, e.b FROM $listTable LATERAL VIEW explode(items) x AS e ORDER BY id")
        checkIcebergNativeScan(s"SELECT id, posexplode(items) FROM $listTable ORDER BY id")
        checkIcebergNativeScan(s"SELECT id, inline(items) FROM $listTable ORDER BY id")

        val mapTable = "test_cat.db.evo_map"
        spark.sql(s"CREATE TABLE $mapTable (id INT, m MAP<STRING, STRUCT<a: INT>>) USING iceberg")
        spark.sql(s"INSERT INTO $mapTable VALUES (1, map('k', named_struct('a', 1))), (2, null)")
        spark.sql(s"ALTER TABLE $mapTable ADD COLUMN m.value.b INT")
        spark.sql(s"INSERT INTO $mapTable VALUES (3, map('k', named_struct('a', 3, 'b', 30)))")

        checkIcebergNativeScan(s"SELECT id, m FROM $mapTable ORDER BY id")
        checkIcebergNativeScan(s"SELECT id, explode(m) FROM $mapTable ORDER BY id")

        // A field added several levels down, and a struct-typed field.
        val deepTable = "test_cat.db.evo_deep"
        spark.sql(
          s"CREATE TABLE $deepTable (id INT, s STRUCT<l: ARRAY<STRUCT<a: INT>>>) USING iceberg")
        spark.sql(
          s"INSERT INTO $deepTable VALUES (1, named_struct('l', array(named_struct('a', 1))))")
        spark.sql(s"ALTER TABLE $deepTable ADD COLUMN s.l.element.b INT")
        spark.sql(s"ALTER TABLE $deepTable ADD COLUMN s.t STRUCT<x: INT>")
        spark.sql(
          s"INSERT INTO $deepTable VALUES (2, named_struct('l', array(named_struct('a', 2, 'b', 20)), 't', named_struct('x', 5)))")
        checkIcebergNativeScan(s"SELECT id, s FROM $deepTable ORDER BY id")

        spark.sql(s"DROP TABLE $listTable")
        spark.sql(s"DROP TABLE $mapTable")
        spark.sql(s"DROP TABLE $deepTable")
      }
    }
  }

  test("schema evolution - nested field dropped and re-added under the same name stays native") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        // The re-added s.b has a new field id, so the old file's s.b is not it and reads as NULL.
        // Drop and re-add it in one schema change, so every schema in the history has a field
        // named s.b and only the field id tells them apart.
        val table = "test_cat.db.evo_readd"
        spark.sql(s"CREATE TABLE $table (id INT, s STRUCT<a: INT, b: INT>) USING iceberg")
        spark.sql(s"INSERT INTO $table VALUES (1, named_struct('a', 1, 'b', 2))")
        loadIcebergTable(spark, "test_cat", "db", "evo_readd")
          .asInstanceOf[org.apache.iceberg.Table]
          .updateSchema()
          .deleteColumn("s.b")
          .addColumn("s", "b", org.apache.iceberg.types.Types.IntegerType.get())
          .commit()
        spark.sql(s"REFRESH TABLE $table")
        spark.sql(s"INSERT INTO $table VALUES (2, named_struct('a', 3, 'b', 4))")

        checkIcebergNativeScan(s"SELECT id, s FROM $table ORDER BY id")

        spark.sql(s"DROP TABLE $table")
      }
    }
  }

  test("schema evolution - nested field renamed stays native") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        val table = "test_cat.db.evo_rename"
        spark.sql(s"""
          CREATE TABLE $table (
            id INT,
            s STRUCT<a: INT, b: STRING>,
            items ARRAY<STRUCT<a: INT, b: INT>>,
            moved STRUCT<a: INT, b: INT>
          ) USING iceberg
        """)
        // The nulls make Iceberg write the nested fields as optional, as the table declares them.
        spark.sql(s"""
          INSERT INTO $table VALUES
            (1, named_struct('a', 1, 'b', 'x'), array(named_struct('a', 1, 'b', 2)),
             named_struct('a', 1, 'b', 2)),
            (2, named_struct('a', CAST(NULL AS INT), 'b', CAST(NULL AS STRING)),
             array(CAST(NULL AS STRUCT<a: INT, b: INT>)),
             named_struct('a', CAST(NULL AS INT), 'b', CAST(NULL AS INT)))
        """)
        spark.sql(s"ALTER TABLE $table RENAME COLUMN s.a TO z")
        spark.sql(s"ALTER TABLE $table RENAME COLUMN items.element.a TO z")
        spark.sql(s"ALTER TABLE $table ALTER COLUMN moved.b FIRST")
        spark.sql(s"ALTER TABLE $table RENAME COLUMN moved.a TO c")
        spark.sql(s"""
          INSERT INTO $table VALUES
            (3, named_struct('z', 3, 'b', 'y'), array(named_struct('z', 3, 'b', 4)),
             named_struct('b', 4, 'c', 3))
        """)

        checkIcebergNativeScan(s"SELECT id, s FROM $table ORDER BY id")
        checkIcebergNativeScan(s"SELECT id, items FROM $table ORDER BY id")
        checkIcebergNativeScan(s"SELECT id, moved FROM $table ORDER BY id")

        spark.sql(s"DROP TABLE $table")
      }
    }
  }

  // Spark reads a struct whose current fields all postdate a data file as NULL at the top level and
  // as a struct of NULLs inside another struct. The native read gives a struct of NULLs or NULL
  // depending on what else the scan reads, so these reads fall back.
  test("schema evolution - struct whose fields were all added falls back") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        val table = "test_cat.db.evo_disjoint"
        spark.sql(s"""
          CREATE TABLE $table (
            id INT,
            s STRUCT<a: INT>,
            items ARRAY<STRUCT<a: INT>>,
            outer_s STRUCT<x: INT, inner_s: STRUCT<a: INT>>,
            partial STRUCT<a: INT, b: INT>
          ) USING iceberg
        """)
        spark.sql(s"""
          INSERT INTO $table VALUES
            (1, named_struct('a', 1), array(named_struct('a', 1)),
             named_struct('x', 1, 'inner_s', named_struct('a', 1)), named_struct('a', 1, 'b', 2)),
            (2, null, null, null, null)
        """)
        spark.sql(s"ALTER TABLE $table ADD COLUMN s.b INT")
        spark.sql(s"ALTER TABLE $table DROP COLUMN s.a")
        spark.sql(s"ALTER TABLE $table ADD COLUMN items.element.b INT")
        spark.sql(s"ALTER TABLE $table DROP COLUMN items.element.a")
        spark.sql(s"ALTER TABLE $table ADD COLUMN outer_s.inner_s.b INT")
        spark.sql(s"ALTER TABLE $table DROP COLUMN outer_s.inner_s.a")
        // partial keeps b, so a file that predates the change still has one of its fields.
        spark.sql(s"ALTER TABLE $table ADD COLUMN partial.c INT")
        spark.sql(s"ALTER TABLE $table DROP COLUMN partial.a")
        spark.sql(s"""
          INSERT INTO $table VALUES
            (3, named_struct('b', 3), array(named_struct('b', 3)),
             named_struct('x', 3, 'inner_s', named_struct('b', 3)), named_struct('b', 3, 'c', 4))
        """)

        checkNestedFieldEvolutionFallback(s"SELECT s FROM $table ORDER BY id", "s")
        checkNestedFieldEvolutionFallback(s"SELECT id, s FROM $table ORDER BY id", "s")
        checkNestedFieldEvolutionFallback(s"SELECT id, s.b FROM $table ORDER BY id", "s")
        checkNestedFieldEvolutionFallback(
          s"SELECT id FROM $table WHERE s IS NULL ORDER BY id",
          "s")
        checkNestedFieldEvolutionFallback(
          s"SELECT items FROM $table ORDER BY id",
          "items.element")
        checkNestedFieldEvolutionFallback(
          s"SELECT outer_s FROM $table ORDER BY id",
          "outer_s.inner_s")
        checkNestedFieldEvolutionFallback(
          s"SELECT id, outer_s, items, s FROM $table ORDER BY id",
          "items.element, outer_s.inner_s, s")

        // A read that does not project those columns, or whose struct kept a field, stays native.
        checkIcebergNativeScan(s"SELECT id FROM $table ORDER BY id")
        checkIcebergNativeScan(s"SELECT id, partial FROM $table ORDER BY id")

        spark.sql(s"DROP TABLE $table")
      }
    }
  }

  // No schema change, so the schema evolution fallback does not apply.
  test("data file that omits an optional nested field stays native") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withHadoopCatalog("test_cat") {
      withSQLConf(
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {
        val table = "test_cat.db.omitted_nested"
        spark.sql(s"""
          CREATE TABLE $table (id INT, s STRUCT<a: INT, b: INT>, l ARRAY<STRUCT<x: INT, y: INT>>)
          USING iceberg
        """)
        withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
          spark.sql(s"""
            INSERT INTO $table VALUES
              (1, named_struct('a', 1, 'b', 10), array(named_struct('x', 1, 'y', 100)))
          """)
          // Set after the insert: accept-any-schema matches columns by name.
          spark.sql(
            s"ALTER TABLE $table SET TBLPROPERTIES ('write.spark.accept-any-schema' = 'true')")
          // This file has no s.b and no l.element.y.
          spark
            .sql("""
              SELECT 2 AS id, named_struct('a', 2) AS s, array(named_struct('x', 20)) AS l
              UNION ALL
              SELECT 3, CAST(NULL AS STRUCT<a: INT>), CAST(NULL AS ARRAY<STRUCT<x: INT>>)
            """)
            .writeTo(table)
            .append()
        }

        // Check the footers, so the test fails if a writer starts filling in the missing fields.
        val fileLeaves = spark.sql(s"SELECT file_path FROM $table.files").collect().map { row =>
          withParquetReader(row.getString(0)) { reader =>
            reader.getFooter.getFileMetaData.getSchema.getColumns.asScala
              .map(_.getPath.mkString("."))
              .toSet
          }
        }
        val omitted = Set("s.b", "l.list.element.y")
        // Check the paths against the full-schema file first, or a wrong path makes the next
        // assert always pass.
        assert(fileLeaves.exists(omitted.subsetOf), s"leaves: ${fileLeaves.mkString(", ")}")
        assert(fileLeaves.exists(!_.exists(omitted)), s"leaves: ${fileLeaves.mkString(", ")}")

        checkPrunedAndFullReads(s"SELECT * FROM $table ORDER BY id")
        checkPrunedAndFullReads(s"SELECT id, s.b FROM $table WHERE s.b IS NULL ORDER BY id")

        spark.sql(s"DROP TABLE $table")
      }
    }
  }

  test("schema evolution - nested field dropped, moved, or promoted stays native") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        val table = "test_cat.db.evo_no_add"
        spark.sql(s"""
          CREATE TABLE $table (
            id INT,
            dropped STRUCT<a: INT, b: INT>,
            moved STRUCT<a: INT, b: INT>,
            promoted STRUCT<a: INT>
          ) USING iceberg
        """)
        // Spark 4 writes the first file's nested fields as required and the second's as optional.
        // The native read casts the first layout and passes the second through, so cover both.
        spark.sql(s"""
          INSERT INTO $table VALUES
            (1, named_struct('a', 1, 'b', 2), named_struct('a', 1, 'b', 2), named_struct('a', 1))
        """)
        spark.sql(s"""
          INSERT INTO $table VALUES
            (2, named_struct('a', 2, 'b', 20), named_struct('a', 2, 'b', 20), named_struct('a', 2)),
            (3, named_struct('a', CAST(NULL AS INT), 'b', CAST(NULL AS INT)),
             named_struct('a', CAST(NULL AS INT), 'b', CAST(NULL AS INT)),
             named_struct('a', CAST(NULL AS INT)))
        """)
        spark.sql(s"ALTER TABLE $table DROP COLUMN dropped.b")
        spark.sql(s"ALTER TABLE $table ALTER COLUMN moved.b FIRST")
        spark.sql(s"ALTER TABLE $table ALTER COLUMN promoted.a TYPE BIGINT")
        spark.sql(s"""
          INSERT INTO $table VALUES
            (4, named_struct('a', 4), named_struct('b', 40, 'a', 4),
             named_struct('a', 3000000000L))
        """)

        checkIcebergNativeScan(s"SELECT * FROM $table ORDER BY id")

        spark.sql(s"DROP TABLE $table")
      }
    }
  }

  test("migration - nested name mapping falls back to Spark") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    for ((physicalName, alias) <- Seq(("x", false), ("old_x", false), ("old_x", true))) {
      withTempIcebergDir { warehouseDir =>
        withSQLConf(
          "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
          "spark.sql.catalog.test_cat.type" -> "hadoop",
          "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
          "spark.sql.iceberg.aggregate-push-down.enabled" -> "false",
          CometConf.COMET_ENABLED.key -> "true",
          CometConf.COMET_EXEC_ENABLED.key -> "true",
          CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {
          val sourceName = "name_mapping_source"
          val destName = "test_cat.db.name_mapping_dest"
          val dataPath = new File(warehouseDir, "source_data").getAbsolutePath
          val physicalSchema = StructType.fromDDL(
            s"id INT, s STRUCT<$physicalName:INT>, items ARRAY<STRUCT<$physicalName:INT>>, " +
              s"m MAP<STRING,STRUCT<anchor:INT,items:ARRAY<STRUCT<$physicalName:INT,z:INT>>," +
              s"nested:STRUCT<$physicalName:INT>>>")
          val logicalSchema = StructType.fromDDL(
            "id INT, s STRUCT<x:INT>, items ARRAY<STRUCT<x:INT>>, " +
              "m MAP<STRING,STRUCT<anchor:INT,items:ARRAY<STRUCT<x:INT,z:INT>>," +
              "nested:STRUCT<x:INT>>>")
          val rows = Seq(
            Row(1, Row(11), Seq(Row(22)), Map("k" -> Row(44, Seq(Row(33, 99)), Row(33)))),
            Row(2, null, null, null),
            Row(3, Row(null), Seq(Row(null)), Map("k" -> Row(55, Seq(Row(null, 99)), Row(null)))),
            Row(4, Row(null), Seq.empty[Row], Map.empty[String, Row]),
            Row(5, Row(66), Seq(null), Map("k" -> Row(77, null, null))),
            Row(6, null, null, Map("k" -> null)))
          withSQLConf(
            CometConf.COMET_ENABLED.key -> "false",
            "spark.sql.parquet.fieldId.write.enabled" -> "false") {
            spark
              .createDataFrame(spark.sparkContext.parallelize(rows, 1), physicalSchema)
              .write
              .parquet(dataPath)
          }
          withTable(sourceName) {
            spark.sql(
              s"CREATE TABLE $sourceName (${logicalSchema.toDDL}) " +
                s"USING parquet LOCATION '$dataPath'")
            try {
              val actions = Class
                .forName("org.apache.iceberg.spark.actions.SparkActions")
                .getMethod("get")
                .invoke(null)
              val snapshot = actions.getClass
                .getMethod("snapshotTable", classOf[String])
                .invoke(actions, sourceName)
              val destination = snapshot.getClass
                .getMethod("as", classOf[String])
                .invoke(snapshot, destName)
              destination.getClass.getMethod("execute").invoke(destination)
              val table = Spark3Util.loadIcebergTable(spark, destName)
              val mapping = table.properties().get("schema.name-mapping.default")
              assert(mapping != null)
              assert(table.schemas().size() == 1)
              if (alias) {
                table
                  .updateProperties()
                  .set(
                    "schema.name-mapping.default",
                    mapping.replace("\"x\"", "\"x\", \"old_x\""))
                  .commit()
                spark.catalog.refreshTable(destName)
              }
              // An import-time mismatch or mapping alias need not appear in schema history.
              assert(table.schemas().size() == 1)
              for (pruning <- Seq(false, true)) {
                withSQLConf(
                  "spark.sql.optimizer.nestedSchemaPruning.enabled" -> pruning.toString) {
                  // Also read a mapped sibling to cover partial map-value projection.
                  val projections = Seq(
                    "s IS NULL, items IS NULL, m IS NULL",
                    "count(s), count(items), count(m)",
                    "m['k'].anchor, m['k'].items.x IS NULL, m['k'].nested IS NULL",
                    "count(m['k'].items.x), count(m['k'].nested), count(m['k'].anchor)",
                    "m['k'].nested",
                    "id, s, items, m")
                  val queries = projections.map(p => s"SELECT $p FROM $destName") ++ Seq(
                    s"SELECT id FROM $destName WHERE s.x = 11",
                    s"SELECT id FROM $destName WHERE m['k'].anchor = 44")
                  withClue(s"physicalName=$physicalName alias=$alias pruning=$pruning: ") {
                    for (query <- queries) {
                      val (_, plan) = checkSparkAnswerAndFallbackReason(
                        query,
                        "Nested columns with Iceberg name mapping")
                      assert(collectIcebergNativeScans(plan).isEmpty)
                    }
                  }
                }
              }
              // Unprojected nested fields do not prevent primitive or row-count scans.
              checkIcebergNativeScan(s"SELECT id FROM $destName")
              checkIcebergNativeScan(s"SELECT count(*) FROM $destName")
            } finally {
              spark.sql(s"DROP TABLE IF EXISTS $destName")
            }
          }
        }
      }
    }
  }

  test("migration - basic read after migration (fallback for no field ID)") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        val sourceName = "parquet_source"
        val destName = "test_cat.db.iceberg_dest"
        val dataPath = s"${warehouseDir.getAbsolutePath}/source_data"

        // Step 1: Create regular Parquet table (without field IDs)
        spark
          .range(10)
          .selectExpr(
            "CAST(id AS INT) as id",
            "CONCAT('name_', CAST(id AS STRING)) as name",
            "CAST(id * 2 AS DOUBLE) as value")
          .write
          .mode("overwrite")
          .option("path", dataPath)
          .saveAsTable(sourceName)

        // Step 2: Snapshot the Parquet table into Iceberg using SparkActions API
        try {
          val actionsClass = Class.forName("org.apache.iceberg.spark.actions.SparkActions")
          val getMethod = actionsClass.getMethod("get")
          val actions = getMethod.invoke(null)
          val snapshotMethod = actions.getClass.getMethod("snapshotTable", classOf[String])
          val snapshotAction = snapshotMethod.invoke(actions, sourceName)
          val asMethod = snapshotAction.getClass.getMethod("as", classOf[String])
          val snapshotWithDest = asMethod.invoke(snapshotAction, destName)
          val executeMethod = snapshotWithDest.getClass.getMethod("execute")
          executeMethod.invoke(snapshotWithDest)

          // Step 3: Read the Iceberg table - Parquet files have no field IDs, so position-based mapping is used
          checkIcebergNativeScan(s"SELECT * FROM $destName ORDER BY id")
          checkIcebergNativeScan(s"SELECT id, name FROM $destName ORDER BY id")
          checkIcebergNativeScan(s"SELECT value FROM $destName WHERE id < 5 ORDER BY id")

          spark.sql(s"DROP TABLE $destName")
          spark.sql(s"DROP TABLE $sourceName")
        } catch {
          case _: ClassNotFoundException =>
            cancel("Iceberg Actions API not available - requires iceberg-spark-runtime")
        }
      }
    }
  }

  test("migration - hive-style partitioned table has partition values") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        val sourceName = "parquet_partitioned_source"
        val destName = "test_cat.db.iceberg_partitioned"
        val dataPath = s"${warehouseDir.getAbsolutePath}/partitioned_data"

        // Hive-style partitioning stores partition values in directory paths, not in data files
        spark
          .range(10)
          .selectExpr(
            "CAST(id AS INT) as partition_col",
            "CONCAT('data_', CAST(id AS STRING)) as data")
          .write
          .mode("overwrite")
          .partitionBy("partition_col")
          .option("path", dataPath)
          .saveAsTable(sourceName)

        try {
          val actionsClass = Class.forName("org.apache.iceberg.spark.actions.SparkActions")
          val getMethod = actionsClass.getMethod("get")
          val actions = getMethod.invoke(null)
          val snapshotMethod = actions.getClass.getMethod("snapshotTable", classOf[String])
          val snapshotAction = snapshotMethod.invoke(actions, sourceName)
          val asMethod = snapshotAction.getClass.getMethod("as", classOf[String])
          val snapshotWithDest = asMethod.invoke(snapshotAction, destName)
          val executeMethod = snapshotWithDest.getClass.getMethod("execute")
          executeMethod.invoke(snapshotWithDest)

          // Partition columns must have actual values from manifests, not NULL
          checkIcebergNativeScan(s"SELECT * FROM $destName ORDER BY partition_col")
          checkIcebergNativeScan(
            s"SELECT partition_col, data FROM $destName WHERE partition_col < 5 ORDER BY partition_col")

          spark.sql(s"DROP TABLE $destName")
          spark.sql(s"DROP TABLE $sourceName")
        } catch {
          case _: ClassNotFoundException =>
            cancel("Iceberg Actions API not available - requires iceberg-spark-runtime")
        }
      }
    }
  }

  test("projection - column subset, reordering, and duplication") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        // Create table with multiple columns
        spark.sql("""
          CREATE TABLE test_cat.db.proj_test (
            id INT,
            name STRING,
            value DOUBLE,
            flag BOOLEAN
          ) USING iceberg
        """)

        spark.sql("""
          INSERT INTO test_cat.db.proj_test
          VALUES (1, 'Alice', 10.5, true),
                 (2, 'Bob', 20.3, false),
                 (3, 'Charlie', 30.7, true)
        """)

        // Test 1: Column subset (only 2 of 4 columns)
        checkIcebergNativeScan("SELECT name, value FROM test_cat.db.proj_test ORDER BY id")

        // Test 2: Reordered columns (reverse order)
        checkIcebergNativeScan("SELECT value, name, id FROM test_cat.db.proj_test ORDER BY id")

        // Test 3: Duplicate columns
        checkIcebergNativeScan(
          "SELECT id, name, id AS id2 FROM test_cat.db.proj_test ORDER BY id")

        // Test 4: Single column
        checkIcebergNativeScan("SELECT name FROM test_cat.db.proj_test ORDER BY name")

        // Test 5: Different ordering with subset
        checkIcebergNativeScan("SELECT flag, id FROM test_cat.db.proj_test ORDER BY id")

        // Test 6: Multiple duplicates
        checkIcebergNativeScan(
          "SELECT name, value, name AS name2, value AS value2 FROM test_cat.db.proj_test ORDER BY id")

        spark.sql("DROP TABLE test_cat.db.proj_test")
      }
    }
  }

  test("complex type - array") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE test_cat.db.array_test (
            id INT,
            name STRING,
            values ARRAY<INT>
          ) USING iceberg
        """)

        spark.sql("""
          INSERT INTO test_cat.db.array_test
          VALUES (1, 'Alice', array(1, 2, 3)), (2, 'Bob', array(4, 5, 6))
        """)

        checkIcebergNativeScan("SELECT * FROM test_cat.db.array_test ORDER BY id")

        spark.sql("DROP TABLE test_cat.db.array_test")
      }
    }
  }

  test("complex type - map") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE test_cat.db.map_test (
            id INT,
            name STRING,
            properties MAP<STRING, INT>
          ) USING iceberg
        """)

        spark.sql("""
          INSERT INTO test_cat.db.map_test
          VALUES (1, 'Alice', map('age', 30, 'score', 95)), (2, 'Bob', map('age', 25, 'score', 87))
        """)

        checkIcebergNativeScan("SELECT * FROM test_cat.db.map_test ORDER BY id")

        spark.sql("DROP TABLE test_cat.db.map_test")
      }
    }
  }

  test("complex type - struct") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE test_cat.db.struct_test (
            id INT,
            name STRING,
            address STRUCT<city: STRING, zip: INT>
          ) USING iceberg
        """)

        spark.sql("""
          INSERT INTO test_cat.db.struct_test
          VALUES (1, 'Alice', struct('NYC', 10001)), (2, 'Bob', struct('LA', 90001))
        """)

        checkIcebergNativeScan("SELECT * FROM test_cat.db.struct_test ORDER BY id")

        spark.sql("DROP TABLE test_cat.db.struct_test")
      }
    }
  }

  // Spark's nested schema pruning reaches the native scan through the scan schema, so only the
  // nested fields a query uses are read and the wide `pad` strings beside them are skipped.
  // sql-tests/iceberg/nested_schema_pruning.sql checks the results. One data file holds every
  // row, so each `pad` column chunk is larger than iceberg-rust's 1 MiB read coalescing, which
  // would otherwise merge the reads of the kept chunks across the skipped ones.
  test("nested schema pruning reads only the nested fields the query uses") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        val table = "test_cat.db.nested_pruning"
        spark.sql(s"""
          CREATE TABLE $table (
            id INT,
            s STRUCT<a: INT, pad: STRING>,
            items ARRAY<STRUCT<x: INT, pad: STRING>>,
            m MAP<STRING, STRUCT<v: INT, pad: STRING>>
          ) USING iceberg
        """)
        spark.sql(s"""
          INSERT INTO $table
          SELECT
            CAST(id AS INT),
            named_struct('a', CAST(id AS INT), 'pad', pad),
            array(named_struct('x', CAST(id AS INT), 'pad', pad)),
            map('k', named_struct('v', CAST(id AS INT), 'pad', pad))
          FROM (
            SELECT id, concat_ws('', transform(array('a', 'b', 'c', 'd'),
              salt -> sha2(concat(CAST(id AS STRING), salt), 256))) AS pad
            FROM range(0, 20000, 1, 1))
        """)

        def bytesScanned(pruneNestedFields: Boolean): Long = {
          var bytes = 0L
          withSQLConf(
            CometConf.COMET_ICEBERG_NESTED_SCHEMA_PRUNING_ENABLED.key ->
              pruneNestedFields.toString) {
            val df = spark.sql(s"SELECT sum(s.a), count(items.x), count(m['k'].v) FROM $table")
            df.collect()
            val scans = collectIcebergNativeScans(df.queryExecution.executedPlan)
            assert(scans.length == 1, s"expected one native scan, got ${scans.length}")
            bytes = scans.head.metrics("bytes_scanned").value
          }
          bytes
        }
        val prunedBytes = bytesScanned(pruneNestedFields = true)
        val fullBytes = bytesScanned(pruneNestedFields = false)
        assert(
          prunedBytes * 4 < fullBytes,
          s"pruned read should skip the pad fields: pruned=$prunedBytes, full=$fullBytes")

        spark.sql(s"DROP TABLE $table")
      }
    }
  }

  // A pruned task schema still needs the columns iceberg-rust uses beyond the projection: the
  // partition source and the equality-delete key when the query projects neither. Tasks with
  // deletes read with the pruned schema too, and every task of a scan reads with the same one.
  // VERSION AS OF reads of columns dropped, renamed, or swapped after the snapshot use the
  // snapshot's names.
  test("nested schema pruning with deletes, partitions, and time travel") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        // Also checks that every task, tasks with deletes included, reads with one schema that
        // leaves out the pruned `pad` fields, and that the full schema read with pruning off gives
        // the same answer.
        def checkPrunedNativeScan(query: String): Unit = {
          val (_, cometPlan) = checkSparkAnswer(query)
          val scans = collectIcebergNativeScans(cometPlan)
          assert(scans.length == 1, s"expected one native scan, got ${scans.length}\n$cometPlan")
          // Planning commonData leaks manifest streams on Iceberg versions before 1.8.0.
          if (icebergVersionAtLeast(1, 8)) {
            val schemas = OperatorOuterClass.IcebergScanCommon
              .parseFrom(scans.head.commonData)
              .getSchemaPoolList
              .asScala
            assert(
              schemas.length == 1 && !schemas.head.contains("\"pad\""),
              s"$query: expected one task schema without pad, got:\n${schemas.mkString("\n")}")
          }
          checkFullSchemaNativeScan(query)
        }

        val morProperties = """
          TBLPROPERTIES (
            'format-version' = '2',
            'write.delete.mode' = 'merge-on-read',
            'write.update.mode' = 'merge-on-read',
            'write.merge.mode' = 'merge-on-read')
        """
        val rows = """
          SELECT CAST(id AS INT) AS id, IF(id % 2 = 0, 'even', 'odd') AS p,
            named_struct('a', CAST(id AS INT), 'pad', repeat('x', 100)) AS s
          FROM range(200)
        """

        val mor = "test_cat.db.nested_pruning_mor"
        spark.sql(s"""
          CREATE TABLE $mor (
            id INT, c STRING, r STRING, x INT, y INT, s STRUCT<a: INT, pad: STRING>)
          USING iceberg $morProperties
        """)
        spark.sql(s"""
          INSERT INTO $mor
          SELECT id, p, concat('r', CAST(id AS STRING)), id, -id, s FROM ($rows)
        """)
        spark.sql(s"DELETE FROM $mor WHERE id % 10 = 0")
        val snapshotWithDeletes = latestSnapshotId(mor)
        commitEqualityDelete("test_cat", "db", "nested_pruning_mor", "id", 7, warehouseDir)
        // Drop `c`, rename `r`, and swap the names of `x` and `y`.
        Seq(
          "DROP COLUMN c",
          "RENAME COLUMN r TO r2",
          "RENAME COLUMN x TO tmp",
          "RENAME COLUMN y TO x",
          "RENAME COLUMN tmp TO y").foreach(change => spark.sql(s"ALTER TABLE $mor $change"))
        checkPrunedNativeScan(s"SELECT id, s.a FROM $mor ORDER BY id")
        // The equality-delete key `id` is not projected, so the task schema appends it.
        checkPrunedNativeScan(s"SELECT s.a FROM $mor ORDER BY s.a")
        // The current table schema lacks `c` and names `r`, `x`, and `y` differently, so these
        // tasks with deletes must read with the scan schema, which keeps the snapshot's names.
        checkPrunedNativeScan(
          s"SELECT id, c, r, x, y, s.a FROM $mor VERSION AS OF $snapshotWithDeletes ORDER BY id")

        val partitioned = "test_cat.db.nested_pruning_partitioned"
        spark.sql(s"""
          CREATE TABLE $partitioned (id INT, p STRING, c STRING, s STRUCT<a: INT, pad: STRING>)
          USING iceberg PARTITIONED BY (p) $morProperties
        """)
        spark.sql(s"""
          INSERT INTO $partitioned
          SELECT id, p, concat('c', CAST(id AS STRING)), s FROM ($rows)
        """)
        spark.sql(s"DELETE FROM $partitioned WHERE id % 10 = 0")
        val partitionedSnapshot = latestSnapshotId(partitioned)
        // The partition source `p` is not projected, so the task schema appends it.
        checkPrunedNativeScan(s"SELECT id, s.a FROM $partitioned ORDER BY id")
        checkPrunedNativeScan(s"SELECT p, count(s.a) FROM $partitioned GROUP BY p ORDER BY p")
        // Once `p` takes the dropped `c`'s name, the task schema keeps the snapshot's names: `c`
        // for the dropped column, and `p` for the partition source.
        spark.sql(s"ALTER TABLE $partitioned DROP COLUMN c")
        spark.sql(s"ALTER TABLE $partitioned RENAME COLUMN p TO c")
        checkPrunedNativeScan(
          s"SELECT id, c, s.a FROM $partitioned VERSION AS OF $partitionedSnapshot ORDER BY id")

        // Two partition sources renamed into each other's names: `q` takes the dropped `c`'s name
        // and `p` takes `q`'s. The task schema names both as the snapshot does, `p` and `q`.
        val twoSources = "test_cat.db.nested_pruning_two_sources"
        spark.sql(s"""
          CREATE TABLE $twoSources (id INT, p INT, q INT, c INT, s STRUCT<a: INT, pad: STRING>)
          USING iceberg PARTITIONED BY (bucket(4, p), bucket(4, q))
        """)
        spark.sql(s"INSERT INTO $twoSources SELECT id, id % 3, id % 5, id * 10, s FROM ($rows)")
        val twoSourcesSnapshot = latestSnapshotId(twoSources)
        Seq("DROP COLUMN c", "RENAME COLUMN q TO c", "RENAME COLUMN p TO q").foreach { change =>
          spark.sql(s"ALTER TABLE $twoSources $change")
        }
        checkPrunedNativeScan(
          s"SELECT id, c, s.a FROM $twoSources VERSION AS OF $twoSourcesSnapshot ORDER BY id")

        // VERSION AS OF reads across type promotions. The batch adaptation after iceberg-rust
        // cannot narrow a promoted type back, so the full schema must have the snapshot's types,
        // not just be the newest schema that still has the dropped `c`. Each query reads one
        // promoted column, so another promotion cannot steer the choice. The pruned schema cannot
        // hold the nested partition source `s.k`, so the partitioned table reads the full schema
        // with pruning on too.
        Seq("promoted" -> "", "promoted_partitioned" -> "PARTITIONED BY (s.k)").foreach {
          case (name, partitioning) =>
            val promoted = s"test_cat.db.nested_pruning_$name"
            spark.sql(s"""
              CREATE TABLE $promoted (
                id INT, x INT, d DECIMAL(9, 2), c INT, s STRUCT<k: STRING, a: INT>)
              USING iceberg $partitioning
            """)
            spark.sql(s"""
              INSERT INTO $promoted VALUES
                (1, 10, 1.25, 100, named_struct('k', 'east', 'a', 1)),
                (2, NULL, NULL, NULL, named_struct('k', 'west', 'a', CAST(NULL AS INT)))
            """)
            val snapshot = latestSnapshotId(promoted)
            Seq(
              "ALTER COLUMN x TYPE BIGINT",
              "ALTER COLUMN d TYPE DECIMAL(18, 2)",
              "ALTER COLUMN s.a TYPE BIGINT",
              "DROP COLUMN c").foreach(change => spark.sql(s"ALTER TABLE $promoted $change"))
            Seq("x", "d", "s.a").foreach { column =>
              checkPrunedAndFullReads(
                s"SELECT id, $column, c FROM $promoted VERSION AS OF $snapshot ORDER BY id")
            }
            spark.sql(s"DROP TABLE $promoted")
        }

        Seq(mor, partitioned, twoSources).foreach(t => spark.sql(s"DROP TABLE $t"))
      }
    }
  }

  // iceberg-rust builds an equality-delete predicate once per delete file, with the names of the
  // task that loads it first, and binds it by name in every task that shares the reader, so every
  // task must give a key the same name. Adaptive split sizing is off, so the files of each table
  // land in one task group and share a reader.
  test("nested schema pruning gives each equality-delete key one name in every task") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    // Equality deletes keyed on a since-dropped column need Iceberg 1.11's schema-history lookup.
    assume(
      icebergVersionAtLeast(1, 11),
      "Equality delete on a dropped column requires Iceberg 1.11+ schema-history resolution")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        val properties = """
          TBLPROPERTIES ('format-version' = '2', 'read.split.adaptive-size.enabled' = 'false')
        """

        // A delete keyed on `y` covers only the second file. After `y` is dropped and `x0` is
        // renamed to `x`, a delete keyed on `x` covers both, so one task needs `x` and the other
        // needs `x` and `y`.
        val renamed = "test_cat.db.key_names_renamed"
        spark.sql(s"CREATE TABLE $renamed (id INT, x0 INT, y INT) USING iceberg $properties")
        spark.sql(s"INSERT INTO $renamed VALUES (1, 10, 100), (2, 20, 100)")
        spark.sql(s"INSERT INTO $renamed VALUES (3, 25, 200), (4, 30, 300)")
        commitEqualityDelete("test_cat", "db", "key_names_renamed", "y", 200, warehouseDir)
        spark.sql(s"ALTER TABLE $renamed DROP COLUMN y")
        spark.sql(s"ALTER TABLE $renamed RENAME COLUMN x0 TO x")
        commitEqualityDeletes(
          "test_cat",
          "db",
          "key_names_renamed",
          "x",
          Seq(10, 25),
          warehouseDir)
        checkPrunedAndFullReads(s"SELECT id FROM $renamed ORDER BY id")

        // Keys from schemas that never held both: `p` is dropped before `q` is added, and a delete
        // keyed on each applies to the one data file.
        val generations = "test_cat.db.key_names_generations"
        spark.sql(s"CREATE TABLE $generations (id INT, p INT) USING iceberg $properties")
        spark.sql(s"INSERT INTO $generations VALUES (1, 10), (2, 20), (3, 30)")
        commitEqualityDelete("test_cat", "db", "key_names_generations", "p", 10, warehouseDir)
        spark.sql(s"ALTER TABLE $generations DROP COLUMN p")
        spark.sql(s"ALTER TABLE $generations ADD COLUMN q INT")
        commitEqualityDelete("test_cat", "db", "key_names_generations", "q", 99, warehouseDir)
        checkPrunedAndFullReads(s"SELECT id FROM $generations ORDER BY id")

        // The first spec's files need the nested partition source `s.region`, which the query
        // prunes away, so this VERSION AS OF read uses the full schema. A global delete keyed on
        // `k` covers files of both specs, and `k` and `j` swap names after the snapshot, so the
        // full schema must carry the snapshot's names, as the pruned one does.
        val swapped = "test_cat.db.key_names_swapped"
        spark.sql(s"""
          CREATE TABLE $swapped (id INT, k INT, j INT, s STRUCT<region: STRING, a: INT>)
          USING iceberg PARTITIONED BY (s.region) $properties
        """)
        spark.sql(s"""
          INSERT INTO $swapped VALUES
            (1, 10, 100, named_struct('region', 'east', 'a', 1)),
            (2, 20, 200, named_struct('region', 'west', 'a', 2))
        """)
        loadIcebergTable(spark, "test_cat", "db", "key_names_swapped")
          .asInstanceOf[org.apache.iceberg.Table]
          .updateSpec()
          .removeField("s.region")
          .commit()
        spark.sql(s"""
          INSERT INTO $swapped VALUES
            (3, 10, 300, named_struct('region', 'east', 'a', 3)),
            (4, 30, 400, named_struct('region', 'west', 'a', 4))
        """)
        commitEqualityDelete("test_cat", "db", "key_names_swapped", "k", 10, warehouseDir)
        val snapshot = latestSnapshotId(swapped)
        Seq("RENAME COLUMN k TO tmp", "RENAME COLUMN j TO k", "RENAME COLUMN tmp TO j").foreach {
          change => spark.sql(s"ALTER TABLE $swapped $change")
        }
        checkPrunedAndFullReads(s"SELECT id, k FROM $swapped VERSION AS OF $snapshot ORDER BY id")

        Seq(renamed, generations, swapped).foreach(t => spark.sql(s"DROP TABLE $t"))
      }
    }
  }

  // Data files written without Iceberg field ids and read with no name mapping: neither reader
  // can match such a file's nested fields to the table's, so a struct's fields read as NULL.
  // Spark's reader gives them fallback readers; iceberg-rust, since apache/iceberg-rust#3437,
  // treats them as absent, whether the struct is read whole or pruned, sits in a map value, or
  // has field names that differ from the table's. Top-level columns still read. The readers
  // agree when the file stores the struct as required. They still disagree on an optional
  // struct and on a list of structs (#6794).
  test("nested fields of data files without field ids read as NULL, as in Spark") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        val dataPath = s"${warehouseDir.getAbsolutePath}/nested_no_ids"
        spark
          .sql("""
            SELECT
              CAST(id AS INT) AS id,
              named_struct('a', CAST(id AS INT), 'pad', repeat('x', 50), 'b', CAST(-id AS INT))
                AS s,
              array(named_struct('x', CAST(id AS INT), 'pad', repeat('y', 50))) AS items,
              map('k', named_struct('v', CAST(id AS INT))) AS m,
              named_struct('p', CAST(id AS INT), 'q', CAST(-id AS INT)) AS r,
              map('k', IF(id < 0, NULL, named_struct('v', CAST(id AS INT)))) AS om
            FROM range(100)
          """)
          .coalesce(1)
          .write
          .parquet(dataPath)
        spark.sql("CREATE NAMESPACE IF NOT EXISTS test_cat.db")
        val table = "test_cat.db.nested_no_ids"
        spark.sql(s"""
          CREATE TABLE $table (
            id INT,
            s STRUCT<a: INT, pad: STRING, b: INT>,
            items ARRAY<STRUCT<x: INT, pad: STRING>>,
            m MAP<STRING, STRUCT<v: INT>>,
            r STRUCT<a: INT, b: INT>,
            om MAP<STRING, STRUCT<v: INT>>
          ) USING iceberg
        """)
        try {
          val tableUtilClass = Class.forName("org.apache.iceberg.spark.SparkTableUtil")
          val icebergTable = spark.sessionState.catalogManager
            .catalog("test_cat")
            .asInstanceOf[org.apache.iceberg.spark.SparkCatalog]
            .loadTable(
              org.apache.spark.sql.connector.catalog.Identifier.of(Array("db"), "nested_no_ids"))
            .asInstanceOf[org.apache.iceberg.spark.source.SparkTable]
            .table()
          spark.sql(s"CREATE TABLE parquet_no_ids USING parquet LOCATION '$dataPath'")
          tableUtilClass
            .getMethod(
              "importSparkTable",
              classOf[org.apache.spark.sql.SparkSession],
              classOf[org.apache.spark.sql.catalyst.TableIdentifier],
              classOf[org.apache.iceberg.Table],
              classOf[String])
            .invoke(
              null,
              spark,
              new org.apache.spark.sql.catalyst.TableIdentifier("parquet_no_ids"),
              icebergTable,
              s"${warehouseDir.getAbsolutePath}/staging")
          spark.sql(
            s"ALTER TABLE $table UNSET TBLPROPERTIES IF EXISTS ('schema.name-mapping.default')")

          // Spark writes `named_struct` as a required group, so both readers agree, with the
          // struct read whole and read pruned.
          Seq(
            s"SELECT id, s FROM $table ORDER BY id",
            s"SELECT id, s.b FROM $table ORDER BY id",
            s"SELECT count(*) FROM $table WHERE s.a IS NULL",
            s"SELECT count(*) FROM $table WHERE s IS NULL",
            s"SELECT id, m FROM $table ORDER BY id",
            s"SELECT id, m['k'].v FROM $table ORDER BY id",
            s"SELECT id, r FROM $table ORDER BY id",
            s"SELECT id, r.a, r.b FROM $table ORDER BY id").foreach(checkPrunedAndFullReads)
          // And NULL is what they agree on, not the file's values.
          val rows =
            spark.sql(s"SELECT id, s.b, m['k'].v, r.a, r.b FROM $table ORDER BY id").collect()
          assert(
            rows.length == 100 && rows.forall(row => (1 to 4).forall(row.isNullAt)),
            rows.take(3).mkString(","))
          // A list of structs: Spark's reader drops the elements and returns an empty list, the
          // native read keeps each element with its fields NULL.
          val listQuery = s"SELECT items.x FROM $table ORDER BY id"
          Seq(true, false).foreach { pruneNestedFields =>
            withSQLConf(
              CometConf.COMET_ICEBERG_NESTED_SCHEMA_PRUNING_ENABLED.key ->
                pruneNestedFields.toString) {
              val df = spark.sql(listQuery)
              val native = df.collect()
              assertSingleNativeScan(df.queryExecution.executedPlan)
              assert(
                native.length == 100 && native.forall(_.getSeq[Any](0) == Seq(null)),
                native.take(3).mkString(","))
            }
          }
          withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
            val vanilla = spark.sql(listQuery).collect()
            assert(
              vanilla.length == 100 && vanilla.forall(_.getSeq[Any](0).isEmpty),
              vanilla.take(3).mkString(","))
          }
          // An optional struct, here a nullable map value: Spark's reader returns NULL for the
          // struct itself, the native read returns the struct with its fields NULL.
          val optionalQuery = s"SELECT om['k'] FROM $table ORDER BY id"
          Seq(true, false).foreach { pruneNestedFields =>
            withSQLConf(
              CometConf.COMET_ICEBERG_NESTED_SCHEMA_PRUNING_ENABLED.key ->
                pruneNestedFields.toString) {
              val df = spark.sql(optionalQuery)
              val native = df.collect()
              assertSingleNativeScan(df.queryExecution.executedPlan)
              assert(
                native.length == 100 && native.forall(_.getStruct(0) == Row(null)),
                native.take(3).mkString(","))
            }
          }
          withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
            val vanilla = spark.sql(optionalQuery).collect()
            assert(
              vanilla.length == 100 && vanilla.forall(_.isNullAt(0)),
              vanilla.take(3).mkString(","))
          }

          spark.sql(s"DROP TABLE $table")
          spark.sql("DROP TABLE parquet_no_ids")
        } catch {
          case _: ClassNotFoundException =>
            cancel("SparkTableUtil not available")
        }
      }
    }
  }

  // A table migrated from Spark-written Parquet reads its files, which have no field ids, through
  // its name mapping. iceberg-rust cannot open the list layout that `spark.sql.parquet.writeLegacyFormat`
  // writes (a two-level list) through a name mapping: the read schema it supplies keeps a field
  // id on the list's element field and the Parquet reader rejects it. The layout is only known
  // from the file, so the scan falls back for the list column and stays native for the primitives.
  test("name-mapped table with a list column from a legacy Parquet layout falls back") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        val dataPath = s"${warehouseDir.getAbsolutePath}/legacy_list"
        // Non-null elements and a non-null struct field: with `writeLegacyFormat` Spark then writes
        // the two-level layout, `repeated group array { required int32 col2 }`, the list's
        // element being the repeated group itself.
        val sparkSchema = StructType(
          Seq(
            org.apache.spark.sql.types.StructField("id", IntegerType, nullable = false),
            org.apache.spark.sql.types.StructField(
              "col1",
              ArrayType(
                StructType(Seq(
                  org.apache.spark.sql.types.StructField("col2", IntegerType, nullable = false))),
                containsNull = false))))
        val jsonRows = (0 until 10).map(i => s"""{"id": $i, "col1": [{"col2": ${i * 2}}]}""")
        withSQLConf("spark.sql.parquet.writeLegacyFormat" -> "true") {
          spark.read
            .schema(sparkSchema)
            .json(spark.createDataset(jsonRows)(org.apache.spark.sql.Encoders.STRING))
            .coalesce(1)
            .write
            .parquet(dataPath)
        }
        spark.sql("CREATE NAMESPACE IF NOT EXISTS test_cat.db")
        val table = "test_cat.db.legacy_list"
        spark.sql(s"CREATE TABLE $table (id INT, col1 ARRAY<STRUCT<col2: INT>>) USING iceberg")
        try {
          val tableUtilClass = Class.forName("org.apache.iceberg.spark.SparkTableUtil")
          val icebergTable = spark.sessionState.catalogManager
            .catalog("test_cat")
            .asInstanceOf[org.apache.iceberg.spark.SparkCatalog]
            .loadTable(
              org.apache.spark.sql.connector.catalog.Identifier.of(Array("db"), "legacy_list"))
            .asInstanceOf[org.apache.iceberg.spark.source.SparkTable]
            .table()
          // What the migrate and snapshot actions set for a table they create: `importSparkTable`
          // reads a mapping that is already there and does not create one.
          icebergTable
            .updateProperties()
            .set(
              "schema.name-mapping.default",
              org.apache.iceberg.mapping.NameMappingParser
                .toJson(org.apache.iceberg.mapping.MappingUtil.create(icebergTable.schema())))
            .commit()
          spark.sql(s"CREATE TABLE parquet_legacy_list USING parquet LOCATION '$dataPath'")
          tableUtilClass
            .getMethod(
              "importSparkTable",
              classOf[org.apache.spark.sql.SparkSession],
              classOf[org.apache.spark.sql.catalyst.TableIdentifier],
              classOf[org.apache.iceberg.Table],
              classOf[String])
            .invoke(
              null,
              spark,
              new org.apache.spark.sql.catalyst.TableIdentifier("parquet_legacy_list"),
              icebergTable,
              s"${warehouseDir.getAbsolutePath}/staging")

          // The list column: declined at planning, and Spark reads the file's values.
          val (_, listPlan) = checkSparkAnswerAndFallbackReason(
            s"SELECT id, col1 FROM $table ORDER BY id",
            "Nested columns with Iceberg name mapping")
          assert(
            collect(listPlan) { case s: CometIcebergNativeScanExec => s }.isEmpty,
            s"$listPlan")
          val read = spark.sql(s"SELECT col1[0].col2 FROM $table ORDER BY id").collect()
          assert(read.map(_.getInt(0)).toSeq == (0 until 10).map(_ * 2), read.mkString(","))

          // The primitives alone stay native.
          val (_, idPlan) = checkSparkAnswer(s"SELECT id FROM $table ORDER BY id")
          assertSingleNativeScan(idPlan)
        } finally {
          spark.sql(s"DROP TABLE IF EXISTS $table")
          spark.sql("DROP TABLE IF EXISTS parquet_legacy_list")
        }
      }
    }
  }

  test("UUID type - native Iceberg UUID column (reproduces type mismatch)") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        import org.apache.iceberg.catalog.TableIdentifier
        import org.apache.iceberg.spark.SparkCatalog
        import org.apache.iceberg.types.Types
        import org.apache.iceberg.{PartitionSpec, Schema}

        // Use Iceberg API to create table with native UUID type
        // (not possible via Spark SQL CREATE TABLE)
        // Get Spark's catalog instance to ensure the table is visible to Spark
        val sparkCatalog = spark.sessionState.catalogManager
          .catalog("test_cat")
          .asInstanceOf[SparkCatalog]

        spark.sql("CREATE NAMESPACE IF NOT EXISTS test_cat.db")

        // UUID is stored as FixedSizeBinary(16) but must be presented as Utf8 to Spark
        val schema = new Schema(
          Types.NestedField.required(1, "id", Types.IntegerType.get()),
          Types.NestedField.optional(2, "uuid", Types.UUIDType.get()))
        val tableIdent = TableIdentifier.of("db", "uuid_test")
        sparkCatalog.icebergCatalog.createTable(tableIdent, schema, PartitionSpec.unpartitioned())

        spark.sql("""
          INSERT INTO test_cat.db.uuid_test VALUES
          (1, 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'),
          (2, 'b1ffcd88-8d1a-3de7-aa5c-5aa8ac269a00'),
          (3, 'c2aade77-7e0b-2cf6-99e4-4998bc158b22')
        """)

        checkIcebergNativeScan("SELECT * FROM test_cat.db.uuid_test ORDER BY id")

        spark.sql("DROP TABLE test_cat.db.uuid_test")
      }
    }
  }

  test("verify all Iceberg planning metrics are populated") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    val icebergPlanningMetricNames = Seq(
      "totalPlanningDuration",
      "totalDataManifest",
      "scannedDataManifests",
      "skippedDataManifests",
      "resultDataFiles",
      "skippedDataFiles",
      "totalDataFileSize",
      "totalDeleteManifests",
      "scannedDeleteManifests",
      "skippedDeleteManifests",
      "totalDeleteFileSize",
      "resultDeleteFiles",
      "equalityDeleteFiles",
      "indexedDeleteFiles",
      "positionalDeleteFiles",
      "skippedDeleteFiles")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE test_cat.db.metrics_test (
            id INT,
            value DOUBLE
          ) USING iceberg
        """)

        // Create multiple files to ensure non-zero manifest/file counts
        spark
          .range(10000)
          .selectExpr("CAST(id AS INT)", "CAST(id * 1.5 AS DOUBLE) as value")
          .coalesce(1)
          .write
          .format("iceberg")
          .mode("append")
          .saveAsTable("test_cat.db.metrics_test")

        spark
          .range(10001, 20000)
          .selectExpr("CAST(id AS INT)", "CAST(id * 1.5 AS DOUBLE) as value")
          .coalesce(1)
          .write
          .format("iceberg")
          .mode("append")
          .saveAsTable("test_cat.db.metrics_test")

        val df = spark.sql("SELECT * FROM test_cat.db.metrics_test WHERE id < 10000")

        // Must extract metrics before collect() because planning happens at plan creation
        val scanNodes = df.queryExecution.executedPlan
          .collectLeaves()
          .collect { case s: CometIcebergNativeScanExec => s }

        assert(scanNodes.nonEmpty, "Expected at least one CometIcebergNativeScanExec node")

        val metrics = scanNodes.head.metrics

        icebergPlanningMetricNames.foreach { metricName =>
          assert(metrics.contains(metricName), s"metric $metricName was not found")
        }

        // Planning metrics are populated during plan creation, so they're already available
        assert(metrics("totalDataManifest").value > 0, "totalDataManifest should be > 0")
        assert(metrics("resultDataFiles").value > 0, "resultDataFiles should be > 0")
        assert(metrics("totalDataFileSize").value > 0, "totalDataFileSize should be > 0")

        df.collect()

        assert(metrics("output_rows").value == 10000)
        assert(metrics("num_splits").value > 0)
        assert(
          metrics("bytes_scanned").value > 0,
          "bytes_scanned should be > 0 after reading data files")
        // scan time is the native elapsed_compute timer; assert the raw nanos are positive so the
        // test fails if the timer is removed (the SQL-UI presence check alone passes at 0 because
        // createNanoTimingMetric starts at -1 and any set, even 0, moves it off -1).
        assert(
          metrics("elapsed_compute").value > 0,
          "scan time (elapsed_compute) should be > 0 after reading data files")
        // ImmutableSQLMetric prevents these from being reset to 0 after execution
        assert(
          metrics("totalDataManifest").value > 0,
          "totalDataManifest should still be > 0 after execution")
        assert(
          metrics("resultDataFiles").value > 0,
          "resultDataFiles should still be > 0 after execution")

        spark.sql("DROP TABLE test_cat.db.metrics_test")
      }
    }
  }

  test("Iceberg planning metrics and scan time are posted to the SQL UI") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE test_cat.db.driver_metrics_test (
            id INT,
            value DOUBLE
          ) USING iceberg
        """)
        spark
          .range(10000)
          .selectExpr("CAST(id AS INT)", "CAST(id * 1.5 AS DOUBLE) as value")
          .coalesce(1)
          .write
          .format("iceberg")
          .mode("append")
          .saveAsTable("test_cat.db.driver_metrics_test")

        // Reads the metrics the Spark SQL UI actually renders, from the status store: it resolves
        // metric name -> accumulator id -> final aggregated value the way the UI does, so it does
        // not depend on which scan node instance executed. Reading SQLMetric.value on the node (as
        // other tests do) works for the driver-computed value but does not prove the value reaches
        // the UI, which is exactly the gap this fix closes.
        def assertPlanningMetricsInUi(query: String): Unit = {
          val df = spark.sql(query)
          val scanNodes = df.queryExecution.executedPlan
            .collectLeaves()
            .collect { case s: CometIcebergNativeScanExec => s }
          assert(scanNodes.nonEmpty, s"Expected a CometIcebergNativeScanExec node for: $query")

          df.collect()
          CometListenerBusUtils.waitUntilEmpty(spark.sparkContext)

          val store = spark.sharedState.statusStore
          // The most recent execution whose scan declares the planning metrics is the one just run.
          val candidateExecIds = store
            .executionsList()
            .map(_.executionId)
            .filter(id =>
              store.execution(id).exists(_.metrics.exists(_.name == "totalDataManifest")))
          assert(
            candidateExecIds.nonEmpty,
            s"no SQL execution exposed the Iceberg scan planning metrics for: $query")
          val execId = candidateExecIds.max

          val nameToAccId =
            store.execution(execId).get.metrics.map(m => m.name -> m.accumulatorId).toMap
          val uiValues = store.executionMetrics(execId)

          // Every planning metric must have a value in the UI store. Without the driver post its
          // accumulator id never receives an update, so the store holds no entry for it.
          Seq(
            "totalDataManifest",
            "scannedDataManifests",
            "resultDataFiles",
            "totalDataFileSize",
            "totalPlanningDuration").foreach { name =>
            val accId =
              nameToAccId.getOrElse(name, fail(s"planning metric $name missing for: $query"))
            assert(
              uiValues.contains(accId),
              s"planning metric $name (accId=$accId) has no value in the SQL UI store for: " +
                s"$query; the driver metric was not posted")
          }

          // Counts known to be non-zero for this table should render as non-zero in the UI.
          Seq("totalDataManifest", "resultDataFiles").foreach { name =>
            assert(
              uiValues(nameToAccId(name)).trim != "0",
              s"$name should be non-zero for: $query, got ${uiValues(nameToAccId(name))}")
          }

          // Scan time (native elapsed_compute) is declared on the scan node and tracked in the UI.
          // The status store keys base metrics by their display name, so it appears as "scan time"
          // (unlike the Iceberg planning metrics, registered under their Iceberg names).
          assert(
            nameToAccId.contains("scan time"),
            s"scan time should be declared for: $query; metrics=${nameToAccId.keySet}")
          assert(
            uiValues.contains(nameToAccId("scan time")),
            s"scan time should have a value in the SQL UI store for: $query")
        }

        // Fused: the predicate is on a non-partition column, so Iceberg leaves it in postScanFilters
        // and the scan runs under a CometFilter. This node's own doExecuteColumnar never runs, so
        // only the PlanDataInjector.findAllPlanData hook posts the metrics.
        assertPlanningMetricsInUi("SELECT * FROM test_cat.db.driver_metrics_test WHERE id < 5000")
        // Standalone: no operator above the scan, so the scan's own doExecuteColumnar posts. This
        // covers the other call site; the postedExecutionId guard keeps the two from double-posting.
        assertPlanningMetricsInUi("SELECT * FROM test_cat.db.driver_metrics_test")

        spark.sql("DROP TABLE test_cat.db.driver_metrics_test")
      }
    }
  }

  test("verify manifest pruning metrics") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        // Partition by category to enable manifest-level pruning
        spark.sql("""
          CREATE TABLE test_cat.db.pruning_test (
            id INT,
            category STRING,
            value DOUBLE
          ) USING iceberg
          PARTITIONED BY (category)
        """)

        // Each category gets its own manifest entry
        spark.sql("""
          INSERT INTO test_cat.db.pruning_test
          SELECT id, 'A' as category, CAST(id * 1.5 AS DOUBLE) as value
          FROM range(1000)
        """)

        spark.sql("""
          INSERT INTO test_cat.db.pruning_test
          SELECT id, 'B' as category, CAST(id * 2.0 AS DOUBLE) as value
          FROM range(1000, 2000)
        """)

        spark.sql("""
          INSERT INTO test_cat.db.pruning_test
          SELECT id, 'C' as category, CAST(id * 2.5 AS DOUBLE) as value
          FROM range(2000, 3000)
        """)

        // Filter should prune B and C partitions at manifest level
        val df = spark.sql("SELECT * FROM test_cat.db.pruning_test WHERE category = 'A'")

        val scanNodes = df.queryExecution.executedPlan
          .collectLeaves()
          .collect { case s: CometIcebergNativeScanExec => s }

        assert(scanNodes.nonEmpty, "Expected at least one CometIcebergNativeScanExec node")

        val metrics = scanNodes.head.metrics

        // Iceberg prunes entire manifests when all files in a manifest don't match the filter
        assert(
          metrics("resultDataFiles").value == 1,
          s"Expected 1 result data file, got ${metrics("resultDataFiles").value}")
        assert(
          metrics("scannedDataManifests").value == 1,
          s"Expected 1 scanned manifest, got ${metrics("scannedDataManifests").value}")
        assert(
          metrics("skippedDataManifests").value == 2,
          s"Expected 2 skipped manifests, got ${metrics("skippedDataManifests").value}")

        // Verify the query actually returns correct results
        val result = df.collect()
        assert(metrics("output_rows").value == 1000)
        assert(result.length == 1000, s"Expected 1000 rows, got ${result.length}")

        spark.sql("DROP TABLE test_cat.db.pruning_test")
      }
    }
  }

  test("verify delete file metrics - MOR table") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        // Equality delete columns force MOR behavior instead of COW
        spark.sql("""
          CREATE TABLE test_cat.db.delete_metrics (
            id INT,
            category STRING,
            value DOUBLE
          ) USING iceberg
          TBLPROPERTIES (
            'write.delete.mode' = 'merge-on-read',
            'write.merge.mode' = 'merge-on-read',
            'write.delete.equality-delete-columns' = 'id'
          )
        """)

        spark.sql("""
          INSERT INTO test_cat.db.delete_metrics
          VALUES
            (1, 'A', 10.5), (2, 'B', 20.3), (3, 'A', 30.7),
            (4, 'B', 15.2), (5, 'A', 25.8), (6, 'C', 35.0)
        """)

        spark.sql("DELETE FROM test_cat.db.delete_metrics WHERE id IN (2, 4, 6)")

        val df = spark.sql("SELECT * FROM test_cat.db.delete_metrics")

        val scanNodes = df.queryExecution.executedPlan
          .collectLeaves()
          .collect { case s: CometIcebergNativeScanExec => s }

        assert(scanNodes.nonEmpty, "Expected at least one CometIcebergNativeScanExec node")

        val metrics = scanNodes.head.metrics

        // Iceberg may convert equality deletes to positional deletes internally
        assert(
          metrics("resultDeleteFiles").value > 0,
          s"Expected result delete files > 0, got ${metrics("resultDeleteFiles").value}")
        assert(
          metrics("totalDeleteFileSize").value > 0,
          s"Expected total delete file size > 0, got ${metrics("totalDeleteFileSize").value}")

        val hasDeletes = metrics("positionalDeleteFiles").value > 0 ||
          metrics("equalityDeleteFiles").value > 0
        assert(hasDeletes, "Expected either positional or equality delete files > 0")

        val result = df.collect()
        assert(metrics("output_rows").value == 3)
        assert(result.length == 3, s"Expected 3 rows after deletes, got ${result.length}")

        spark.sql("DROP TABLE test_cat.db.delete_metrics")
      }
    }
  }

  test("verify output_rows metric reflects row-level filtering in scan") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true",
        // Create relatively small files to get multiple row groups per file
        "spark.sql.files.maxRecordsPerFile" -> "1000") {

        spark.sql("""
          CREATE TABLE test_cat.db.filter_metric_test (
            id INT,
            category STRING,
            value DOUBLE
          ) USING iceberg
        """)

        // Insert 10,000 rows with mixed category values
        // This ensures row groups will have mixed data that can't be completely eliminated
        spark.sql("""
          INSERT INTO test_cat.db.filter_metric_test
          SELECT
            id,
            CASE WHEN id % 2 = 0 THEN 'even' ELSE 'odd' END as category,
            CAST(id * 1.5 AS DOUBLE) as value
          FROM range(10000)
        """)

        // Apply a highly selective filter on id that will filter ~99% of rows
        // This filter requires row-level evaluation because:
        // - Row groups contain ranges of IDs (0-999, 1000-1999, etc.)
        // - The first row group (0-999) cannot be fully eliminated by stats alone
        // - Row-level filtering must apply "id < 100" to filter out rows 100-999
        val df = spark.sql("""
          SELECT * FROM test_cat.db.filter_metric_test
          WHERE id < 100
        """)

        val scanNodes = df.queryExecution.executedPlan
          .collectLeaves()
          .collect { case s: CometIcebergNativeScanExec => s }

        assert(scanNodes.nonEmpty, "Expected at least one CometIcebergNativeScanExec node")

        val metrics = scanNodes.head.metrics

        // Execute the query to populate metrics
        val result = df.collect()

        // The filter "id < 100" should match exactly 100 rows (0-99)
        assert(result.length == 100, s"Expected 100 rows after filter, got ${result.length}")

        // CRITICAL: Verify output_rows metric matches the filtered count
        // If row-level filtering is working, this should be 100
        // If only row group filtering is working, this would be ~1000 (entire first row group)
        assert(
          metrics("output_rows").value == 100,
          s"Expected output_rows=100 (filtered count), got ${metrics("output_rows").value}. " +
            "This indicates row-level filtering may not be working correctly.")

        // Verify the filter actually selected the right rows
        val ids = result.map(_.getInt(0)).sorted
        assert(ids.head == 0, s"Expected first id=0, got ${ids.head}")
        assert(ids.last == 99, s"Expected last id=99, got ${ids.last}")
        assert(ids.forall(_ < 100), "All IDs should be < 100")

        spark.sql("DROP TABLE test_cat.db.filter_metric_test")
      }
    }
  }

  test("schema evolution - read old snapshot after column drop (VERSION AS OF)") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true",
        // Force LOCAL mode to use iceberg-rust
        "spark.sql.iceberg.read.data-planning-mode" -> "local") {

        // This test verifies that Comet correctly handles reading old snapshots after schema changes,
        // which is a form of backward schema evolution. This corresponds to these Iceberg Java tests:
        // - TestIcebergSourceHadoopTables::testSnapshotReadAfterDropColumn
        // - TestIcebergSourceHadoopTables::testSnapshotReadAfterAddAndDropColumn
        // - TestIcebergSourceHiveTables::testSnapshotReadAfterDropColumn
        // - TestIcebergSourceHiveTables::testSnapshotReadAfterAddAndDropColumn
        // - TestSnapshotSelection::testSnapshotSelectionByTagWithSchemaChange

        // Step 1: Create table with columns (id, data, category)
        spark.sql("""
          CREATE TABLE test_cat.db.schema_evolution_test (
            id INT,
            data STRING,
            category STRING
          ) USING iceberg
        """)

        // Step 2: Write data with all three columns
        spark.sql("""
          INSERT INTO test_cat.db.schema_evolution_test
          VALUES (1, 'x', 'A'), (2, 'y', 'A'), (3, 'z', 'B')
        """)

        // Get snapshot ID before schema change
        val snapshotIdBefore = spark
          .sql("SELECT snapshot_id FROM test_cat.db.schema_evolution_test.snapshots ORDER BY committed_at DESC LIMIT 1")
          .collect()(0)
          .getLong(0)

        // Verify data is correct before schema change
        checkIcebergNativeScan("SELECT * FROM test_cat.db.schema_evolution_test ORDER BY id")

        // Step 3: Drop the "data" column
        spark.sql("ALTER TABLE test_cat.db.schema_evolution_test DROP COLUMN data")

        // Step 4: Read the old snapshot (before column was dropped) using VERSION AS OF
        // This requires using the snapshot's schema, not the current table schema
        checkIcebergNativeScan(
          s"SELECT * FROM test_cat.db.schema_evolution_test VERSION AS OF $snapshotIdBefore ORDER BY id")

        spark.sql("DROP TABLE test_cat.db.schema_evolution_test")
      }
    }
  }

  test("schema evolution - branch read after adding DATE column") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true",
        "spark.sql.iceberg.read.data-planning-mode" -> "local") {

        // Reproduces: TestSelect::readAndWriteWithBranchAfterSchemaChange
        // Error: "Iceberg scan error: Unexpected => unexpected target column type Date32"
        //
        // Issue: When reading old data from a branch after the table schema evolved to add
        // a DATE column, the schema adapter fails to handle Date32 type conversion.

        // Step 1: Create table with (id, data, float_col)
        spark.sql("""
          CREATE TABLE test_cat.db.date_branch_test (
            id BIGINT,
            data STRING,
            float_col FLOAT
          ) USING iceberg
        """)

        // Step 2: Insert data
        spark.sql("""
          INSERT INTO test_cat.db.date_branch_test
          VALUES (1, 'a', 1.0), (2, 'b', 2.0), (3, 'c', CAST('NaN' AS FLOAT))
        """)

        // Step 3: Create a branch at this point using Iceberg API
        val catalog = spark.sessionState.catalogManager.catalog("test_cat")
        val ident =
          org.apache.spark.sql.connector.catalog.Identifier.of(Array("db"), "date_branch_test")
        val sparkTable = catalog
          .asInstanceOf[org.apache.iceberg.spark.SparkCatalog]
          .loadTable(ident)
          .asInstanceOf[org.apache.iceberg.spark.source.SparkTable]
        val table = sparkTable.table()
        val snapshotId = table.currentSnapshot().snapshotId()
        table.manageSnapshots().createBranch("test_branch", snapshotId).commit()

        // Step 4: Evolve schema - drop float_col, add date_col
        spark.sql("ALTER TABLE test_cat.db.date_branch_test DROP COLUMN float_col")
        spark.sql("ALTER TABLE test_cat.db.date_branch_test ADD COLUMN date_col DATE")

        // Step 5: Insert more data with the new schema
        spark.sql("""
          INSERT INTO test_cat.db.date_branch_test
          VALUES (4, 'd', DATE '2024-04-04'), (5, 'e', DATE '2024-05-05')
        """)

        // Step 6: Read from the branch using VERSION AS OF
        // This reads old data (id, data, float_col) but applies the current schema (id, data, date_col)
        // The old data files don't have date_col, so it should be NULL
        checkIcebergNativeScan(
          "SELECT * FROM test_cat.db.date_branch_test VERSION AS OF 'test_branch' ORDER BY id")

        spark.sql("DROP TABLE test_cat.db.date_branch_test")
      }
    }
  }

  test("required field projection preserves null array elements") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {
        val tableName = "test_cat.db.required_array_field_test"
        try {
          spark.sql(s"""
            CREATE TABLE $tableName (id INT NOT NULL, l ARRAY<STRUCT<a: INT NOT NULL>>)
            USING iceberg
          """)
          spark.sql(s"""
            INSERT INTO $tableName VALUES
              (1, array(named_struct('a', 1))),
              (2, NULL),
              (3, array()),
              (4, array(NULL)),
              (5, array(NULL, named_struct('a', 2)))
          """)
          // Assert the shape reaching the expression, not just the catalog's declared schema.
          val list = spark.table(tableName).schema("l").dataType.asInstanceOf[ArrayType]
          val element = list.elementType.asInstanceOf[StructType]
          assert(list.containsNull, s"expected nullable list elements, got $list")
          assert(!element("a").nullable, s"expected a required element field, got $element")
          val query = s"SELECT id, l.a FROM $tableName"
          val (_, cometPlan) = checkSparkAnswer(query)
          assertSingleNativeScan(cometPlan)
          assert(
            collect(cometPlan) { case project: CometProjectExec => project }.nonEmpty,
            s"$cometPlan")
          checkCometAnswer(
            spark.sql(query),
            Seq(
              Row(1, Seq(1)),
              Row(2, null),
              Row(3, Seq.empty[Int]),
              Row(4, Seq(null)),
              Row(5, Seq(null, 2))))
        } finally {
          spark.sql(s"DROP TABLE IF EXISTS $tableName")
        }
      }
    }
  }

  test("complex type null checks and generators preserve container semantics") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {
        val tableName = "test_cat.db.null_check_test"
        try {
          spark.sql(s"""
            CREATE TABLE $tableName (
              id INT, l ARRAY<STRUCT<a: INT>>, m MAP<STRING, STRUCT<a: INT>>, s STRUCT<a: INT>
            ) USING iceberg
          """)
          // Container nullness is distinct from emptiness, null elements and null struct fields.
          spark.sql(s"""
            INSERT INTO $tableName VALUES
              (1, array(named_struct('a', 1)), map('k', named_struct('a', 1)), named_struct('a', 1)),
              (2, NULL, NULL, NULL),
              (3, array(), map(), named_struct('a', NULL)),
              (4, array(NULL), map('k', NULL), named_struct('a', NULL)),
              (5, array(named_struct('a', NULL)), map('k', named_struct('a', NULL)), named_struct('a', NULL))
          """)
          for (column <- Seq("l", "m", "s"); predicate <- Seq("IS NULL", "IS NOT NULL")) {
            val query = s"SELECT id FROM $tableName WHERE $column $predicate"
            withClue(query) {
              val (_, cometPlan) = checkSparkAnswer(query)
              val expected =
                if (predicate == "IS NULL") Seq(Row(2)) else Seq(1, 3, 4, 5).map(Row(_))
              checkCometAnswer(spark.sql(query), expected)
              val scans = collectIcebergNativeScans(cometPlan)
              assert(scans.length == 1, s"$cometPlan")
              // Planning commonData leaks manifest streams on Iceberg versions before 1.8.0.
              if (icebergVersionAtLeast(1, 8)) {
                val residuals = storedPools(scans.head).map(_.getResidualPoolCount).sum
                assert(residuals == 0, s"unexpected complex-column residual: $query")
              }
            }
          }

          // Spark infers IS NOT NULL below ordinary generators, but not outer generators.
          // Compare generated rows, including null elements, with Spark for both generator forms.
          // Native scanning does not imply residual pushdown.
          for (column <- Seq("l", "m"); generator <- Seq("explode", "explode_outer")) {
            val query = s"SELECT id, $generator($column) FROM $tableName"
            withClue(query) {
              val (_, cometPlan) = checkSparkAnswer(query)
              assertSingleNativeScan(cometPlan)
            }
          }
        } finally {
          spark.sql(s"DROP TABLE IF EXISTS $tableName")
        }
      }
    }
  }

  // Complex type filter tests
  test("complex type filter - struct column IS NULL and IS NOT NULL") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE test_cat.db.struct_filter_test (
            id INT,
            name STRING,
            address STRUCT<city: STRING, zip: INT>
          ) USING iceberg
        """)

        spark.sql("""
          INSERT INTO test_cat.db.struct_filter_test
          VALUES
            (1, 'Alice', struct('NYC', 10001)),
            (2, 'Bob', struct('LA', 90001)),
            (3, 'Charlie', NULL),
            (4, 'Dana', struct(CAST(NULL AS STRING), CAST(NULL AS INT)))
        """)

        checkIcebergNativeScan(
          "SELECT * FROM test_cat.db.struct_filter_test WHERE address IS NULL ORDER BY id")
        checkIcebergNativeScan(
          "SELECT * FROM test_cat.db.struct_filter_test WHERE address IS NOT NULL ORDER BY id")

        spark.sql("DROP TABLE test_cat.db.struct_filter_test")
      }
    }
  }

  test("complex type filter - struct field filter") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE test_cat.db.struct_field_filter_test (
            id INT,
            name STRING,
            address STRUCT<city: STRING, zip: INT>
          ) USING iceberg
        """)

        spark.sql("""
          INSERT INTO test_cat.db.struct_field_filter_test
          VALUES
            (1, 'Alice', struct('NYC', 10001)),
            (2, 'Bob', struct('LA', 90001)),
            (3, 'Charlie', struct('NYC', 10002))
        """)

        // Test filtering on struct field - this should use native scan now!
        // iceberg-rust supports nested field filters like address.city = 'NYC'
        checkIcebergNativeScan(
          "SELECT * FROM test_cat.db.struct_field_filter_test WHERE address.city = 'NYC' ORDER BY id")

        spark.sql("DROP TABLE test_cat.db.struct_field_filter_test")
      }
    }
  }

  test("complex type filter - entire struct value") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE test_cat.db.struct_value_filter_test (
            id INT,
            name STRING,
            address STRUCT<city: STRING, zip: INT>
          ) USING iceberg
        """)

        spark.sql("""
          INSERT INTO test_cat.db.struct_value_filter_test
          VALUES
            (1, 'Alice', named_struct('city', 'NYC', 'zip', 10001)),
            (2, 'Bob', named_struct('city', 'LA', 'zip', 90001)),
            (3, 'Charlie', named_struct('city', 'NYC', 'zip', 10001))
        """)

        // Spark retains the whole-struct equality filter above the native scan.
        checkIcebergNativeScan(
          "SELECT * FROM test_cat.db.struct_value_filter_test WHERE address = named_struct('city', 'NYC', 'zip', 10001) ORDER BY id")

        spark.sql("DROP TABLE test_cat.db.struct_value_filter_test")
      }
    }
  }

  test("complex type filter - array column IS NULL") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE test_cat.db.array_filter_test (
            id INT,
            name STRING,
            values ARRAY<INT>
          ) USING iceberg
        """)

        spark.sql("""
          INSERT INTO test_cat.db.array_filter_test
          VALUES
            (1, 'Alice', array(1, 2, 3)),
            (2, 'Bob', array(4, 5, 6)),
            (3, 'Charlie', NULL)
        """)

        // The scan stays native; the retained post-scan filter enforces the list null check.
        checkIcebergNativeScan(
          "SELECT * FROM test_cat.db.array_filter_test WHERE values IS NULL ORDER BY id")

        spark.sql("DROP TABLE test_cat.db.array_filter_test")
      }
    }
  }

  test("complex type filter - array element filter") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE test_cat.db.array_element_filter_test (
            id INT,
            name STRING,
            values ARRAY<INT>
          ) USING iceberg
        """)

        spark.sql("""
          INSERT INTO test_cat.db.array_element_filter_test
          VALUES
            (1, 'Alice', array(1, 2, 3)),
            (2, 'Bob', array(4, 5, 6)),
            (3, 'Charlie', array(1, 7, 8))
        """)

        // Iceberg Java pushes only NOT NULL here, which iceberg-rust rejects, so nothing is
        // pushed; the post-scan filter enforces the predicate and the scan stays native.
        checkIcebergNativeScan(
          "SELECT * FROM test_cat.db.array_element_filter_test WHERE array_contains(values, 1) ORDER BY id")

        spark.sql("DROP TABLE test_cat.db.array_element_filter_test")
      }
    }
  }

  test("complex type filter - entire array value") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE test_cat.db.array_value_filter_test (
            id INT,
            name STRING,
            values ARRAY<INT>
          ) USING iceberg
        """)

        spark.sql("""
          INSERT INTO test_cat.db.array_value_filter_test
          VALUES
            (1, 'Alice', array(1, 2, 3)),
            (2, 'Bob', array(4, 5, 6)),
            (3, 'Charlie', array(1, 2, 3))
        """)

        // Iceberg Java pushes only NOT NULL here, which iceberg-rust rejects, so nothing is
        // pushed; the post-scan filter enforces the predicate and the scan stays native.
        checkIcebergNativeScan(
          "SELECT * FROM test_cat.db.array_value_filter_test WHERE values = array(1, 2, 3) ORDER BY id")

        spark.sql("DROP TABLE test_cat.db.array_value_filter_test")
      }
    }
  }

  test("complex type filter - map column IS NULL") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE test_cat.db.map_filter_test (
            id INT,
            name STRING,
            properties MAP<STRING, INT>
          ) USING iceberg
        """)

        spark.sql("""
          INSERT INTO test_cat.db.map_filter_test
          VALUES
            (1, 'Alice', map('age', 30, 'score', 95)),
            (2, 'Bob', map('age', 25, 'score', 87)),
            (3, 'Charlie', NULL)
        """)

        // The scan stays native; the retained post-scan filter enforces the map null check.
        checkIcebergNativeScan(
          "SELECT * FROM test_cat.db.map_filter_test WHERE properties IS NULL ORDER BY id")

        spark.sql("DROP TABLE test_cat.db.map_filter_test")
      }
    }
  }

  test("complex type filter - map key access filter") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE test_cat.db.map_key_filter_test (
            id INT,
            name STRING,
            properties MAP<STRING, INT>
          ) USING iceberg
        """)

        spark.sql("""
          INSERT INTO test_cat.db.map_key_filter_test
          VALUES
            (1, 'Alice', map('age', 30, 'score', 95)),
            (2, 'Bob', map('age', 25, 'score', 87)),
            (3, 'Charlie', map('age', 30, 'score', 80))
        """)

        // Iceberg Java pushes only NOT NULL here, which iceberg-rust rejects, so nothing is
        // pushed; the post-scan filter enforces the predicate and the scan stays native.
        checkIcebergNativeScan(
          "SELECT * FROM test_cat.db.map_key_filter_test WHERE properties['age'] = 30 ORDER BY id")

        spark.sql("DROP TABLE test_cat.db.map_key_filter_test")
      }
    }
  }

  // Test to reproduce "Field X not found in schema" errors
  // Mimics TestAggregatePushDown.testNaN() where aggregate output schema differs from table schema
  test("partitioned table with aggregates - reproduces Field not found error") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        // Create table partitioned by id, like TestAggregatePushDown.testNaN
        spark.sql("""
          CREATE TABLE test_cat.db.agg_test (
            id INT,
            data FLOAT
          ) USING iceberg
          PARTITIONED BY (id)
        """)

        spark.sql("""
          INSERT INTO test_cat.db.agg_test VALUES
          (1, CAST('NaN' AS FLOAT)),
          (1, CAST('NaN' AS FLOAT)),
          (2, 2.0),
          (2, CAST('NaN' AS FLOAT)),
          (3, CAST('NaN' AS FLOAT)),
          (3, 1.0)
        """)

        // This aggregate query's output schema is completely different from table schema
        // When iceberg-rust tries to look up partition field 'id' (field 1 in table schema),
        // it needs to find it in the full table schema, not the aggregate output schema
        checkIcebergNativeScan(
          "SELECT count(*), max(data), min(data), count(data) FROM test_cat.db.agg_test")

        spark.sql("DROP TABLE test_cat.db.agg_test")
      }
    }
  }

  test("MOR partitioned table with timestamp_ntz - reproduces NULL partition issue") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        // Create partitioned table like TestRewritePositionDeleteFiles.testTimestampNtz
        spark.sql("""
          CREATE TABLE test_cat.db.timestamp_ntz_partition_test (
            id LONG,
            ts TIMESTAMP_NTZ,
            c1 STRING,
            c2 STRING
          ) USING iceberg
          PARTITIONED BY (ts)
          TBLPROPERTIES (
            'format-version' = '2',
            'write.delete.mode' = 'merge-on-read',
            'write.merge.mode' = 'merge-on-read'
          )
        """)

        // Insert data into multiple partitions
        spark.sql("""
          INSERT INTO test_cat.db.timestamp_ntz_partition_test
          VALUES
            (1, TIMESTAMP_NTZ '2023-01-01 15:30:00', 'a', 'b'),
            (2, TIMESTAMP_NTZ '2023-01-02 15:30:00', 'c', 'd'),
            (3, TIMESTAMP_NTZ '2023-01-03 15:30:00', 'e', 'f')
        """)

        // Delete some rows to create position delete files
        spark.sql("DELETE FROM test_cat.db.timestamp_ntz_partition_test WHERE id = 2")

        // Query should work with NULL partition handling
        checkIcebergNativeScan(
          "SELECT * FROM test_cat.db.timestamp_ntz_partition_test ORDER BY id")

        spark.sql("DROP TABLE test_cat.db.timestamp_ntz_partition_test")
      }
    }
  }

  test("MOR partitioned table with decimal - reproduces NULL partition issue") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        // Create partitioned table like TestRewritePositionDeleteFiles.testDecimalPartition
        spark.sql("""
          CREATE TABLE test_cat.db.decimal_partition_test (
            id LONG,
            dec DECIMAL(18, 10),
            c1 STRING,
            c2 STRING
          ) USING iceberg
          PARTITIONED BY (dec)
          TBLPROPERTIES (
            'format-version' = '2',
            'write.delete.mode' = 'merge-on-read',
            'write.merge.mode' = 'merge-on-read'
          )
        """)

        // Insert data into multiple partitions
        spark.sql("""
          INSERT INTO test_cat.db.decimal_partition_test
          VALUES
            (1, 1.0, 'a', 'b'),
            (2, 2.0, 'c', 'd'),
            (3, 3.0, 'e', 'f')
        """)

        // Delete some rows to create position delete files
        spark.sql("DELETE FROM test_cat.db.decimal_partition_test WHERE id = 2")

        // Query should work with NULL partition handling
        checkIcebergNativeScan("SELECT * FROM test_cat.db.decimal_partition_test ORDER BY id")

        spark.sql("DROP TABLE test_cat.db.decimal_partition_test")
      }
    }
  }

  // Reproducer for the iceberg-rust FIXED_LEN_BYTE_ARRAY page-index gap (comet#4982), mirroring
  // Iceberg's TestSparkReaderWithBloomFilter: a table with decimal columns (stored as
  // FIXED_LEN_BYTE_ARRAY), bloom filters, tiny row groups (so Parquet writes a page index), and a
  // wide AND filter that includes decimal equalities. Getting this to fail lets us instrument why a
  // predicate reaches iceberg-rust's PageIndexEvaluator on a decimal column.
  test("filter on a table with a decimal column does not fail the native scan") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE test_cat.db.decimal_filter_test (
            id INT,
            id_long BIGINT,
            id_double DOUBLE,
            id_float FLOAT,
            id_string STRING,
            id_boolean BOOLEAN,
            id_date DATE,
            id_int_decimal DECIMAL(8, 2),
            id_long_decimal DECIMAL(14, 2),
            id_fixed_decimal DECIMAL(31, 2)
          ) USING iceberg
          TBLPROPERTIES (
            'format-version' = '2',
            'write.parquet.row-group-size-bytes' = '100',
            'write.parquet.bloom-filter-enabled.column.id' = 'true',
            'write.parquet.bloom-filter-enabled.column.id_long' = 'true',
            'write.parquet.bloom-filter-enabled.column.id_double' = 'true',
            'write.parquet.bloom-filter-enabled.column.id_float' = 'true',
            'write.parquet.bloom-filter-enabled.column.id_string' = 'true',
            'write.parquet.bloom-filter-enabled.column.id_boolean' = 'true',
            'write.parquet.bloom-filter-enabled.column.id_date' = 'true',
            'write.parquet.bloom-filter-enabled.column.id_int_decimal' = 'true',
            'write.parquet.bloom-filter-enabled.column.id_long_decimal' = 'true',
            'write.parquet.bloom-filter-enabled.column.id_fixed_decimal' = 'true'
          )
        """)

        // 300 rows (ids 30..329), matching the Iceberg test's value formulas.
        spark.sql("""
          INSERT INTO test_cat.db.decimal_filter_test
          SELECT
            CAST(id AS INT),
            CAST(id + 1000 AS BIGINT),
            CAST(id + 10000 AS DOUBLE),
            CAST(id + 100000 AS FLOAT),
            CONCAT('BINARY_', CAST(id AS STRING)),
            true,
            DATE '2021-09-05',
            CAST(77.77 AS DECIMAL(8, 2)),
            CAST(88.88 AS DECIMAL(14, 2)),
            CAST(99.99 AS DECIMAL(31, 2))
          FROM range(30, 330)
        """)

        checkIcebergNativeScan(
          "SELECT * FROM test_cat.db.decimal_filter_test WHERE id = 30 AND id_long = 1030 " +
            "AND id_double = 10030.0 AND id_float = 100030.0 AND id_string = 'BINARY_30' " +
            "AND id_boolean = true AND id_date = '2021-09-05' AND id_int_decimal = 77.77 " +
            "AND id_long_decimal = 88.88 AND id_fixed_decimal = 99.99")

        spark.sql("DROP TABLE test_cat.db.decimal_filter_test")
      }
    }
  }

  // Iceberg stores uuid as Parquet FIXED_LEN_BYTE_ARRAY(16), the same physical layout as decimal
  // and fixed. iceberg-rust's page-index evaluator does not support FIXED_LEN_BYTE_ARRAY, so a
  // predicate pushed over such a column fails the native scan during page-index pruning. The scan
  // must drop the residual and stay native, leaving the filter to the post-scan CometFilter.
  // The trigger is IS NOT NULL (a unary predicate): it binds without a literal and reaches the
  // page-index read. An equality would push a string literal that iceberg-rust cannot bind to a
  // UUID field (Datum bind does not coerce), dropping the whole residual before any page probe.
  test("filter on a table with a uuid column does not fail the native scan") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        import org.apache.iceberg.catalog.TableIdentifier
        import org.apache.iceberg.spark.SparkCatalog
        import org.apache.iceberg.types.Types
        import org.apache.iceberg.{PartitionSpec, Schema}

        val sparkCatalog = spark.sessionState.catalogManager
          .catalog("test_cat")
          .asInstanceOf[SparkCatalog]

        spark.sql("CREATE NAMESPACE IF NOT EXISTS test_cat.db")

        // uuid is not expressible via Spark SQL CREATE TABLE, so build the table with the Iceberg
        // API. A tiny row-group size forces multiple row groups, so Parquet writes a column index
        // for the uuid column that the pushed predicate then probes.
        val schema = new Schema(
          Types.NestedField.required(1, "id", Types.IntegerType.get()),
          Types.NestedField.optional(2, "u", Types.UUIDType.get()))
        val tableIdent = TableIdentifier.of("db", "uuid_filter_test")
        val props = new java.util.HashMap[String, String]()
        props.put("format-version", "2")
        props.put("write.parquet.row-group-size-bytes", "100")
        sparkCatalog.icebergCatalog
          .createTable(tableIdent, schema, PartitionSpec.unpartitioned(), props)

        spark.sql("""
          INSERT INTO test_cat.db.uuid_filter_test
          SELECT CAST(id AS INT), 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'
          FROM range(30, 330)
        """)

        checkIcebergNativeScan(
          "SELECT * FROM test_cat.db.uuid_filter_test WHERE id = 30 AND u IS NOT NULL")

        spark.sql("DROP TABLE test_cat.db.uuid_filter_test")
      }
    }
  }

  // Iceberg stores fixed[N] as Parquet FIXED_LEN_BYTE_ARRAY(N). As with uuid and decimal,
  // iceberg-rust's page-index evaluator does not support that physical type, so the IS NOT NULL
  // pushed over the fixed column (added by Iceberg for any filtered column) would fail the native
  // scan. The residual must be dropped so the scan stays native and CometFilter enforces it.
  test("filter on a table with a fixed column does not fail the native scan") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        import org.apache.iceberg.catalog.TableIdentifier
        import org.apache.iceberg.spark.SparkCatalog
        import org.apache.iceberg.types.Types
        import org.apache.iceberg.{PartitionSpec, Schema}

        val sparkCatalog = spark.sessionState.catalogManager
          .catalog("test_cat")
          .asInstanceOf[SparkCatalog]

        spark.sql("CREATE NAMESPACE IF NOT EXISTS test_cat.db")

        val schema = new Schema(
          Types.NestedField.required(1, "id", Types.IntegerType.get()),
          Types.NestedField.optional(2, "f", Types.FixedType.ofLength(16)))
        val tableIdent = TableIdentifier.of("db", "fixed_filter_test")
        val props = new java.util.HashMap[String, String]()
        props.put("format-version", "2")
        props.put("write.parquet.row-group-size-bytes", "100")
        sparkCatalog.icebergCatalog
          .createTable(tableIdent, schema, PartitionSpec.unpartitioned(), props)

        spark.sql("""
          INSERT INTO test_cat.db.fixed_filter_test
          SELECT CAST(id AS INT), X'00112233445566778899aabbccddeeff'
          FROM range(30, 330)
        """)

        checkIcebergNativeScan(
          "SELECT * FROM test_cat.db.fixed_filter_test WHERE id = 30 AND f IS NOT NULL")

        spark.sql("DROP TABLE test_cat.db.fixed_filter_test")
      }
    }
  }

  // Iceberg stores binary as Parquet BYTE_ARRAY. Unlike the FIXED_LEN_BYTE_ARRAY types above,
  // iceberg-rust's page-index evaluator accepts BYTE_ARRAY but decodes its column-index min/max as
  // UTF-8 (String::from_utf8(..).unwrap()), so non-UTF-8 bounds panic the native scan. The decode
  // happens in calc_row_selection before the null-count closure runs, so even a bare IS NOT NULL
  // (added by Iceberg for any filtered column) triggers it. Binary must therefore be gated like the
  // FIXED_LEN_BYTE_ARRAY types: the residual is dropped and CometFilter enforces the filter.
  test("filter on a table with a binary column does not fail the native scan") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE test_cat.db.binary_filter_test (
            id INT,
            b BINARY
          ) USING iceberg
          TBLPROPERTIES (
            'format-version' = '2',
            'write.parquet.row-group-size-bytes' = '100'
          )
        """)

        // Prepend a 0xFF byte (never valid UTF-8) so the column-index min/max for `b` cannot decode
        // as a UTF-8 string, which is what makes iceberg-rust's page-index evaluator panic.
        spark.sql("""
          INSERT INTO test_cat.db.binary_filter_test
          SELECT CAST(id AS INT), concat(X'FF', CAST(CAST(id AS STRING) AS BINARY))
          FROM range(30, 330)
        """)

        checkIcebergNativeScan(
          "SELECT * FROM test_cat.db.binary_filter_test WHERE id = 30 AND b IS NOT NULL")

        spark.sql("DROP TABLE test_cat.db.binary_filter_test")
      }
    }
  }

  private def checkResidualPredicates(table: String, predicates: Seq[String]): Unit =
    for (predicate <- predicates) {
      checkIcebergNativeScan(s"SELECT id FROM $table WHERE ($predicate)")
    }

  test("floating-point residuals preserve signed zeros in native scans") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withHadoopCatalog("test_cat") {
      withSQLConf(
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {
        val table = "test_cat.db.floating_residual_test"
        spark.sql(s"CREATE TABLE $table (id INT, f FLOAT, d DOUBLE) USING iceberg")
        try {
          withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
            // One file containing both zeros keeps file pruning from deciding the comparison.
            // Distinct ids make a missing signed-zero row observable without comparing floats.
            spark
              .sql("""
                SELECT id, CAST(v AS FLOAT) AS f, CAST(v AS DOUBLE) AS d
                FROM VALUES
                  (1, '-0.0'),
                  (2, '0.0'),
                  (3, '1.0'),
                  (4, '-1.0'),
                  (5, NULL),
                  (6, 'NaN')
                AS input(id, v)
              """)
              .coalesce(1)
              .write
              .format("iceberg")
              .mode("append")
              .saveAsTable(table)
            assert(spark.sql(s"SELECT file_path FROM $table.files").collect().length == 1)
            val rows = spark.sql(s"SELECT id, f, d FROM $table").collect().sortBy(_.getInt(0))
            assert(java.lang.Float.floatToRawIntBits(rows(0).getFloat(1)) == Int.MinValue)
            assert(java.lang.Double.doubleToRawLongBits(rows(0).getDouble(2)) == Long.MinValue)
            assert(java.lang.Float.floatToRawIntBits(rows(1).getFloat(1)) == 0)
            assert(java.lang.Double.doubleToRawLongBits(rows(1).getDouble(2)) == 0L)
          }

          for ((column, dataType) <- Seq("f" -> "FLOAT", "d" -> "DOUBLE")) {
            val zero = s"CAST(0 AS $dataType)"
            val negativeZero = s"CAST('-0.0' AS $dataType)"
            val one = s"CAST(1 AS $dataType)"
            val minusOne = s"CAST(-1 AS $dataType)"
            val predicates = Seq(
              s"$column = $zero",
              s"$column = $negativeZero",
              s"$column >= $zero",
              s"$column <= $negativeZero",
              s"$column IN ($zero, $one)",
              s"NOT ($column < $zero)",
              // Nonzero literals push equality and IN; range comparisons stay out.
              s"$column = $one",
              s"$column IN ($one, $minusOne)",
              s"NOT ($column IN ($one, $minusOne) AND id > 1)",
              s"$column < $one",
              s"$column > $minusOne",
              s"NOT ($column = $one)",
              s"$column = $zero OR id = 3",
              s"NOT ($column = $zero AND id > 1)",
              s"$column IS NULL",
              s"$column IS NOT NULL")
            checkResidualPredicates(table, predicates)
          }
        } finally {
          spark.sql(s"DROP TABLE $table")
        }
      }
    }
  }

  test("negated null-safe equality keeps NULL rows in native scans") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withHadoopCatalog("test_cat") {
      withSQLConf(
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {
        val table = "test_cat.db.null_safe_residual_test"
        spark.sql(s"CREATE TABLE $table (id INT, b BOOLEAN) USING iceberg")
        try {
          withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
            // One file keeps file pruning from deciding the comparison.
            spark
              .sql("""
                SELECT * FROM VALUES
                  (NULL, NULL), (1, true), (2, false)
                AS t(id, b)
              """)
              .coalesce(1)
              .write
              .format("iceberg")
              .mode("append")
              .saveAsTable(table)
            assert(spark.sql(s"SELECT file_path FROM $table.files").collect().length == 1)
          }
          // Iceberg converts `id <=> 1` to an equality, which is false for a NULL id in Spark but
          // NULL in the native reader, so only its negation can drop the NULL row. Spark also
          // writes that negation as IS DISTINCT FROM and, for booleans, IS NOT TRUE. A null
          // check ANDed with it rejects the NULL row either way.
          val predicates = Seq(
            "NOT (id <=> 1)",
            "NOT (id <=> 1 AND id < 5)",
            "NOT (id <=> 1) OR id = 2",
            "id IS DISTINCT FROM 1",
            "b IS NOT TRUE",
            "NOT b",
            "b = false",
            "id IS NOT NULL AND NOT (id <=> 1)",
            "NOT (id = 1)",
            "id != 1")
          checkResidualPredicates(table, predicates)
          // Spark pushes `id != 1` as `id IS NOT NULL AND NOT (id = 1)` and `b = false` as
          // `b IS NOT NULL AND NOT (b = true)`. The inferred null check covers the negated
          // equality in both, so they stay pushed. A negated `<=>`, or a `!=` inside an OR, has
          // no such check and stays out.
          // Planning commonData leaks manifest streams on Iceberg versions before 1.8.0.
          if (icebergVersionAtLeast(1, 8)) {
            for ((predicate, pushed) <- Seq(
                "b = false" -> true,
                "id != 1" -> true,
                "id IS NOT NULL AND NOT (id <=> 1)" -> true,
                "NOT (id <=> 1)" -> false,
                "b IS NOT TRUE" -> false,
                "id != 1 OR id = 2" -> false)) {
              val (_, cometPlan) = checkSparkAnswer(s"SELECT id FROM $table WHERE $predicate")
              val scans = collectIcebergNativeScans(cometPlan)
              assert(scans.length == 1, s"$cometPlan")
              assert(distinctResiduals(scans.head).size == (if (pushed) 1 else 0), s"$predicate")
            }
          }
        } finally {
          spark.sql(s"DROP TABLE $table")
        }
      }
    }
  }

  // A residual can arrive as NOT over an AND that mixes a supported conjunct with an unsupported
  // (FIXED_LEN_BYTE_ARRAY) one. Dropping only the unsupported conjunct is safe in positive
  // position (it weakens the pruning predicate), but under a NOT it strengthens it: NOT(id < 200
  // AND d = 100.00) is really id >= 200 OR d != 100.00, yet dropping the decimal conjunct and
  // negating leaves id >= 200, which prunes pages holding id < 200 rows that satisfy the filter
  // via d != 100.00. The residual must not be pushed partially in that case. This asserts results
  // match Spark; d is stored as decimal so its predicate is dropped by the page-index gate.
  test("NOT over a partially supported AND does not drop rows") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE test_cat.db.not_partial_residual_test (
            id INT,
            d DECIMAL(10, 2)
          ) USING iceberg
          TBLPROPERTIES (
            'format-version' = '2',
            'write.parquet.row-group-size-bytes' = '100'
          )
        """)

        // id ascending so row groups hold contiguous id ranges; a stronger id >= 200 pushed
        // predicate would prune the id < 200 groups entirely.
        spark.sql("""
          INSERT INTO test_cat.db.not_partial_residual_test
          SELECT CAST(id AS INT), CAST(id AS DECIMAL(10, 2))
          FROM range(30, 330)
        """)

        checkIcebergNativeScan(
          "SELECT * FROM test_cat.db.not_partial_residual_test " +
            "WHERE NOT(id < 200 AND d = 100.00)")

        spark.sql("DROP TABLE test_cat.db.not_partial_residual_test")
      }
    }
  }

  // Companion to the partial-AND test above: here both conjuncts are pushable (both int), so the
  // whole residual is pushed as NOT(a < 200 AND b > 100). rewrite_not on the native side turns that
  // into a >= 200 OR b <= 100 (negation-normal form), exercising the both-convert-under-NOT path
  // that the partial-AND elision test cannot reach. Asserts results match Spark.
  test("NOT over a fully supported AND does not drop rows") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE test_cat.db.not_full_residual_test (
            a INT,
            b INT
          ) USING iceberg
          TBLPROPERTIES (
            'format-version' = '2',
            'write.parquet.row-group-size-bytes' = '100'
          )
        """)

        // a ascending so row groups hold contiguous a ranges; a stronger a >= 200 pushed
        // predicate (from dropping the b conjunct under the NOT) would prune the a < 200 groups.
        spark.sql("""
          INSERT INTO test_cat.db.not_full_residual_test
          SELECT CAST(id AS INT), CAST(id AS INT)
          FROM range(30, 330)
        """)

        checkIcebergNativeScan(
          "SELECT * FROM test_cat.db.not_full_residual_test " +
            "WHERE NOT(a < 200 AND b > 100)")

        spark.sql("DROP TABLE test_cat.db.not_full_residual_test")
      }
    }
  }

  // Regression test for https://github.com/apache/datafusion-comet/issues/3856
  // Fixed in https://github.com/apache/iceberg-rust/pull/2301
  test("migration - INT96 timestamp") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        import org.apache.comet.testing.{DataGenOptions, FuzzDataGenerator}
        import org.apache.spark.sql.functions.monotonically_increasing_id
        import org.apache.spark.sql.types._

        val dataPath = s"${warehouseDir.getAbsolutePath}/int96_data"
        val numRows = 50
        val r = new scala.util.Random(42)

        // Exercise INT96 coercion in flat columns, structs, arrays, and maps
        val fuzzSchema = StructType(
          Seq(
            StructField("ts", TimestampType, nullable = true),
            StructField("value", DoubleType, nullable = true),
            StructField(
              "ts_struct",
              StructType(
                Seq(
                  StructField("inner_ts", TimestampType, nullable = true),
                  StructField("inner_val", DoubleType, nullable = true))),
              nullable = true),
            StructField(
              "ts_array",
              ArrayType(TimestampType, containsNull = true),
              nullable = true),
            StructField("ts_map", MapType(IntegerType, TimestampType), nullable = true)))

        // Default FuzzDataGenerator baseDate is year 3333, outside the i64 nanosecond
        // range (~1677-2262). This triggers the INT96 overflow bug if coercion is missing.
        val dataGenOptions = DataGenOptions(allowNull = false)
        val fuzzDf =
          FuzzDataGenerator.generateDataFrame(r, spark, fuzzSchema, numRows, dataGenOptions)

        val df = fuzzDf.withColumn("id", monotonically_increasing_id())

        // Write Parquet with INT96 timestamps
        withSQLConf(SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "INT96") {
          df.write.mode("overwrite").parquet(dataPath)
        }

        // Verify all timestamp columns in the Parquet file use INT96
        val parquetFiles = new java.io.File(dataPath)
          .listFiles()
          .filter(f => f.getName.endsWith(".parquet"))
        assert(parquetFiles.nonEmpty, "Expected at least one Parquet file")

        val parquetFile = parquetFiles.head
        withParquetReader(parquetFile.getAbsolutePath) { reader =>
          val parquetSchema = reader.getFooter.getFileMetaData.getSchema
          val int96Columns = parquetSchema.getColumns.asScala
            .filter(_.getPrimitiveType.getPrimitiveTypeName ==
              org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT96)
            .map(_.getPath.mkString("."))
          // Expect INT96 for: ts, ts_struct.inner_ts, ts_array.list.element, ts_map.value
          assert(
            int96Columns.size >= 4,
            s"Expected at least 4 INT96 columns but found ${int96Columns.size}: ${int96Columns.mkString(", ")}")
        }

        // Create an unpartitioned Iceberg table and import the Parquet files
        spark.sql("CREATE NAMESPACE IF NOT EXISTS test_cat.db")
        spark.sql("""
          CREATE TABLE test_cat.db.int96_test (
            ts TIMESTAMP,
            value DOUBLE,
            ts_struct STRUCT<inner_ts: TIMESTAMP, inner_val: DOUBLE>,
            ts_array ARRAY<TIMESTAMP>,
            ts_map MAP<INT, TIMESTAMP>,
            id BIGINT
          ) USING iceberg
        """)

        try {
          val tableUtilClass = Class.forName("org.apache.iceberg.spark.SparkTableUtil")
          val sparkCatalog = spark.sessionState.catalogManager
            .catalog("test_cat")
            .asInstanceOf[org.apache.iceberg.spark.SparkCatalog]
          val ident =
            org.apache.spark.sql.connector.catalog.Identifier.of(Array("db"), "int96_test")
          val sparkTable = sparkCatalog
            .loadTable(ident)
            .asInstanceOf[org.apache.iceberg.spark.source.SparkTable]
          val table = sparkTable.table()

          val stagingDir = s"${warehouseDir.getAbsolutePath}/staging"

          spark.sql(s"""CREATE TABLE parquet_temp USING parquet LOCATION '$dataPath'""")
          val sourceIdent = new org.apache.spark.sql.catalyst.TableIdentifier("parquet_temp")

          val importMethod = tableUtilClass.getMethod(
            "importSparkTable",
            classOf[org.apache.spark.sql.SparkSession],
            classOf[org.apache.spark.sql.catalyst.TableIdentifier],
            classOf[org.apache.iceberg.Table],
            classOf[String])
          importMethod.invoke(null, spark, sourceIdent, table, stagingDir)

          val distinctCount = spark
            .sql("SELECT COUNT(DISTINCT id) FROM test_cat.db.int96_test")
            .collect()(0)
            .getLong(0)
          assert(
            distinctCount == numRows,
            s"Expected $numRows distinct IDs but got $distinctCount")

          checkIcebergNativeScan(
            "SELECT id, ts, value, ts_array, ts_map FROM test_cat.db.int96_test ORDER BY id")
          checkIcebergNativeScan("SELECT id, ts FROM test_cat.db.int96_test ORDER BY id")
          checkIcebergNativeScan("SELECT id, ts_array FROM test_cat.db.int96_test ORDER BY id")
          checkIcebergNativeScan("SELECT id, ts_map FROM test_cat.db.int96_test ORDER BY id")
          // The imported file has no field ids, so neither reader can read the struct's fields
          // (apache/iceberg-rust#3437): the native scan returns the struct with NULL fields, and
          // Spark's reader, which cannot tell an optional struct's own nullness without a field
          // to read, returns NULL for the struct itself. The native read still decodes the
          // INT96 leaf, since such a file is read by whole columns, so an overflow would
          // surface here.
          val structQuery = "SELECT id, ts_struct FROM test_cat.db.int96_test ORDER BY id"
          val structDf = spark.sql(structQuery)
          val nativeStructs = structDf.collect()
          assertSingleNativeScan(structDf.queryExecution.executedPlan)
          assert(
            nativeStructs.length == numRows &&
              nativeStructs.forall(_.getStruct(1) == Row(null, null)),
            nativeStructs.take(3).mkString(","))
          withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
            val sparkStructs = spark.sql(structQuery).collect()
            assert(
              sparkStructs.length == numRows && sparkStructs.forall(_.isNullAt(1)),
              sparkStructs.take(3).mkString(","))
          }

          spark.sql("DROP TABLE test_cat.db.int96_test")
          spark.sql("DROP TABLE parquet_temp")
        } catch {
          case _: ClassNotFoundException =>
            cancel("SparkTableUtil not available")
        }
      }
    }
  }

  test("INT96 TIMESTAMP falls back with a name mapping and reads natively otherwise (#7212)") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("CREATE NAMESPACE IF NOT EXISTS test_cat.db")

        val rows = Seq(
          Row(
            -1L,
            java.sql.Timestamp.from(java.time.Instant.ofEpochSecond(-86400L, 123000L)),
            java.time.LocalDateTime.of(1969, 12, 31, 0, 0, 0, 123000),
            "-1")) ++
          (0L until 5L).map { id =>
            val instant = java.time.Instant.ofEpochSecond(id, id * 3000L)
            val ntz = java.time.LocalDateTime.of(2024, 1, 1, 0, 0, id.toInt, id.toInt * 1000)
            Row(id, java.sql.Timestamp.from(instant), ntz, id.toString)
          } ++ Seq(Row(5L, null, null, "5"))

        for (nameMapping <- Seq(true, false)) {
          val table = s"test_cat.db.int96_${if (nameMapping) "name_mapping" else "field_ids"}"
          spark.sql(
            s"CREATE TABLE $table (id BIGINT, ts TIMESTAMP, ts_ntz TIMESTAMP_NTZ, s STRING) " +
              "USING iceberg")
          val icebergTable = Spark3Util.loadIcebergTable(spark, table)
          if (nameMapping) {
            icebergTable
              .updateProperties()
              .set(
                "schema.name-mapping.default",
                org.apache.iceberg.mapping.NameMappingParser
                  .toJson(org.apache.iceberg.mapping.MappingUtil.create(icebergTable.schema())))
              .commit()
          }
          def field(name: String, dataType: DataType): StructField = {
            val id = icebergTable.schema().findField(name).fieldId()
            if (nameMapping) StructField(name, dataType, nullable = true)
            else StructField(name, dataType, nullable = true, parquetFieldId(id))
          }
          val schema = StructType(
            Seq(
              field("id", LongType),
              field("ts", TimestampType),
              field("ts_ntz", TimestampNTZType),
              field("s", StringType)))
          withSQLConf(SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "INT96") {
            val fileSchema = appendParquetFile(table, warehouseDir, schema, rows)
            assert(fileSchema.getFields.asScala.forall(f => (f.getId == null) == nameMapping))
            val tsCol = fileSchema.getColumns.asScala.find(_.getPath.mkString(".") == "ts").get
            assert(
              tsCol.getPrimitiveType.getPrimitiveTypeName ==
                org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT96,
              fileSchema)
          }

          spark.sql(s"REFRESH TABLE $table")

          for (query <- Seq(
              s"SELECT id, ts, s FROM $table ORDER BY id",
              s"SELECT ts FROM $table ORDER BY ts",
              s"SELECT id FROM $table WHERE ts > TIMESTAMP '1970-01-01 00:00:01Z' ORDER BY id")) {
            if (nameMapping) {
              val (_, plan) = checkSparkAnswerAndFallbackReason(query, "#7212")
              assert(collectIcebergNativeScans(plan).isEmpty, s"$query used the native scan")
            } else {
              checkIcebergNativeScan(query)
            }
          }
          checkIcebergNativeScan(s"SELECT id, ts_ntz, s FROM $table ORDER BY id")
        }
      }
    }
  }

  test("REST catalog with native Iceberg scan") {
    assume(!isSpark42Plus, "https://github.com/apache/datafusion-comet/issues/4969")
    assume(icebergAvailable, "Iceberg not available in classpath")

    withRESTCatalog { (restUri, _, warehouseDir) =>
      withSQLConf(
        "spark.sql.catalog.rest_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.rest_cat.catalog-impl" -> "org.apache.iceberg.rest.RESTCatalog",
        "spark.sql.catalog.rest_cat.uri" -> restUri,
        "spark.sql.catalog.rest_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true",
        CometConf.COMET_EXPLAIN_FALLBACK_ENABLED.key -> "true") {

        // Create namespace first (REST catalog requires explicit namespace creation)
        spark.sql("CREATE NAMESPACE rest_cat.db")

        // Create a table via REST catalog
        spark.sql("""
          CREATE TABLE rest_cat.db.test_table (
            id INT,
            name STRING,
            value DOUBLE
          ) USING iceberg
        """)

        spark.sql("""
          INSERT INTO rest_cat.db.test_table
          VALUES (1, 'Alice', 10.5), (2, 'Bob', 20.3), (3, 'Charlie', 30.7)
        """)

        checkIcebergNativeScan("SELECT * FROM rest_cat.db.test_table ORDER BY id")

        spark.sql("DROP TABLE rest_cat.db.test_table")
        spark.sql("DROP NAMESPACE rest_cat.db")
      }
    }
  }

  test("runtime filtering - multiple DPP filters on two partition columns") {
    assume(icebergAvailable, "Iceberg not available")
    withTempIcebergDir { warehouseDir =>
      val dimDir = new File(warehouseDir, "dim_parquet")
      withSQLConf(
        "spark.sql.catalog.runtime_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.runtime_cat.type" -> "hadoop",
        "spark.sql.catalog.runtime_cat.warehouse" -> warehouseDir.getAbsolutePath,
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "1KB",
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        // Create table partitioned by TWO columns: (data, bucket(8, id))
        // This mimics Iceberg's testMultipleRuntimeFilters
        spark.sql("""
          CREATE TABLE runtime_cat.db.multi_dpp_fact (
            id BIGINT,
            data STRING,
            date DATE,
            ts TIMESTAMP
          ) USING iceberg
          PARTITIONED BY (data, bucket(8, id))
        """)

        // Insert data - 99 rows with varying data and id values
        val df = spark
          .range(1, 100)
          .selectExpr(
            "id",
            "CAST(DATE_ADD(DATE '1970-01-01', CAST(id % 4 AS INT)) AS STRING) as data",
            "DATE_ADD(DATE '1970-01-01', CAST(id % 4 AS INT)) as date",
            "CAST(DATE_ADD(DATE '1970-01-01', CAST(id % 4 AS INT)) AS TIMESTAMP) as ts")
        df.coalesce(1)
          .write
          .format("iceberg")
          .option("fanout-enabled", "true")
          .mode("append")
          .saveAsTable("runtime_cat.db.multi_dpp_fact")

        // Create dimension table with specific id=1, data='1970-01-02'
        spark
          .createDataFrame(Seq((1L, java.sql.Date.valueOf("1970-01-02"), "1970-01-02")))
          .toDF("id", "date", "data")
          .write
          .parquet(dimDir.getAbsolutePath)
        spark.read.parquet(dimDir.getAbsolutePath).createOrReplaceTempView("dim")

        // Join on BOTH partition columns - this creates TWO DPP filters
        val query =
          """SELECT /*+ BROADCAST(d) */ f.*
            |FROM runtime_cat.db.multi_dpp_fact f
            |JOIN dim d ON f.id = d.id AND f.data = d.data
            |WHERE d.date = DATE '1970-01-02'""".stripMargin

        // Verify plan has 2 dynamic pruning expressions
        val df2 = spark.sql(query)
        val planStr = df2.queryExecution.executedPlan.toString
        // Count "dynamicpruningexpression(" to avoid matching "dynamicpruning#N" references
        val dppCount = "dynamicpruningexpression\\(".r.findAllIn(planStr).length
        assert(dppCount == 2, s"Expected 2 DPP expressions but found $dppCount in:\n$planStr")

        // Verify native Iceberg scan is used and DPP actually pruned partitions
        val (_, cometPlan) = checkSparkAnswer(query)
        val icebergScans = collectIcebergNativeScans(cometPlan)
        assert(
          icebergScans.nonEmpty,
          s"Expected CometIcebergNativeScanExec but found none. Plan:\n$cometPlan")
        // With 4 data values x 8 buckets = up to 32 partitions total
        // DPP on (data='1970-01-02', bucket(id=1)) should prune to 1
        val numPartitions = icebergScans.head.numPartitions
        assert(numPartitions == 1, s"Expected DPP to prune to 1 partition but got $numPartitions")

        // Verify AQE DPP used CometSubqueryBroadcastExec with broadcast reuse
        val subqueries = collectIcebergDPPSubqueries(cometPlan)
        assert(subqueries.size == 2, s"Expected 2 DPP subqueries but got ${subqueries.size}")
        subqueries.foreach { sub =>
          assert(
            sub.isInstanceOf[CometSubqueryBroadcastExec],
            s"Expected CometSubqueryBroadcastExec but got ${sub.getClass.getSimpleName}")
        }

        spark.sql("DROP TABLE runtime_cat.db.multi_dpp_fact")
      }
    }
  }

  test("runtime filtering - join with dynamic partition pruning") {
    assume(icebergAvailable, "Iceberg not available")
    withTempIcebergDir { warehouseDir =>
      val dimDir = new File(warehouseDir, "dim_parquet")
      withSQLConf(
        "spark.sql.catalog.runtime_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.runtime_cat.type" -> "hadoop",
        "spark.sql.catalog.runtime_cat.warehouse" -> warehouseDir.getAbsolutePath,
        // Prevent fact table from being broadcast (force dimension to be broadcast)
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "1KB",
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        // Create partitioned Iceberg table (fact table) with 3 partitions
        // Add enough data to prevent broadcast
        spark.sql("""
          CREATE TABLE runtime_cat.db.fact_table (
            id BIGINT,
            data STRING,
            date DATE
          ) USING iceberg
          PARTITIONED BY (date)
        """)

        // Insert data across multiple partitions
        spark.sql("""
          INSERT INTO runtime_cat.db.fact_table VALUES
          (1, 'a', DATE '1970-01-01'),
          (2, 'b', DATE '1970-01-02'),
          (3, 'c', DATE '1970-01-02'),
          (4, 'd', DATE '1970-01-03'),
          (5, 'e', DATE '1970-01-01'),
          (6, 'f', DATE '1970-01-02'),
          (7, 'g', DATE '1970-01-03'),
          (8, 'h', DATE '1970-01-01')
        """)

        // Create dimension table (Parquet) in temp directory
        spark
          .createDataFrame(Seq((1L, java.sql.Date.valueOf("1970-01-02"))))
          .toDF("id", "date")
          .write
          .parquet(dimDir.getAbsolutePath)
        spark.read.parquet(dimDir.getAbsolutePath).createOrReplaceTempView("dim")

        // This join should trigger dynamic partition pruning
        // Use BROADCAST hint to force dimension table to be broadcast
        val query =
          """SELECT /*+ BROADCAST(d) */ f.* FROM runtime_cat.db.fact_table f
            |JOIN dim d ON f.date = d.date AND d.id = 1
            |ORDER BY f.id""".stripMargin

        // Verify the initial plan contains dynamic pruning expression
        val df = spark.sql(query)
        val initialPlan = df.queryExecution.executedPlan
        val planStr = initialPlan.toString
        assert(
          planStr.contains("dynamicpruning"),
          s"Expected dynamic pruning in plan but got:\n$planStr")

        // Should now use native Iceberg scan with DPP
        checkIcebergNativeScan(query)

        // Verify DPP actually pruned partitions (should only scan 1 of 3 partitions)
        val (_, cometPlan) = checkSparkAnswer(query)
        val icebergScans = collectIcebergNativeScans(cometPlan)
        assert(
          icebergScans.nonEmpty,
          s"Expected CometIcebergNativeScanExec but found none. Plan:\n$cometPlan")
        // Iceberg packs these small files into one Spark partition whether or not DPP prunes, so
        // count the planned file tasks instead: 1 of the 3 date partitions' files is left. The
        // num_splits metric is not used here because the ORDER BY's range partitioning runs the
        // scan once to sample bounds and again for the shuffle, so each split is read twice.
        val plannedTasks = fileScanTaskCount(icebergScans.head)
        assert(
          plannedTasks == 1,
          s"Expected DPP to prune to 1 of 3 files but planned $plannedTasks tasks:\n$cometPlan")

        // Verify AQE DPP used CometSubqueryBroadcastExec with broadcast reuse
        val subqueries = collectIcebergDPPSubqueries(cometPlan)
        assert(subqueries.nonEmpty, s"Expected DPP subqueries in plan:\n$cometPlan")
        assertCsbBroadcastReuse(subqueries, cometPlan)

        spark.sql("DROP TABLE runtime_cat.db.fact_table")
      }
    }
  }

  // Regression test for a user reported issue
  test("double partitioning with range filter on top-level partition") {
    assume(icebergAvailable, "Iceberg not available")

    // Generate Iceberg table without Comet enabled
    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        "spark.sql.files.maxRecordsPerFile" -> "50") {

        // timestamp + geohash with multi-column partitioning
        spark.sql("""
          CREATE TABLE test_cat.db.geolocation_trips (
            outputTimestamp TIMESTAMP,
            geohash7 STRING,
            tripId STRING
          ) USING iceberg
          PARTITIONED BY (hours(outputTimestamp), truncate(3, geohash7))
          TBLPROPERTIES (
            'format-version' = '2',
            'write.distribution-mode' = 'range',
            'write.target-file-size-bytes' = '1073741824'
          )
        """)
        val schema = FuzzDataGenerator.generateSchema(
          SchemaGenOptions(primitiveTypes = Seq(TimestampType, StringType, StringType)))

        val random = new scala.util.Random(42)
        // Set baseDate to match our filter range (around 2024-01-01)
        val options = testing.DataGenOptions(
          allowNull = false,
          baseDate = 1704067200000L
        ) // 2024-01-01 00:00:00

        val df = FuzzDataGenerator
          .generateDataFrame(random, spark, schema, 1000, options)
          .toDF("outputTimestamp", "geohash7", "tripId")

        df.writeTo("test_cat.db.geolocation_trips").append()
      }

      // Query using Comet native Iceberg scan
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        // Filter for a range that does not align with hour boundaries
        // Partitioning is hours(outputTimestamp), so filter in middle of hours forces residual filter
        val startMs = 1704067200000L + 30 * 60 * 1000L // 2024-01-01 01:30:00 (30 min into hour)
        val endMs = 1704078000000L - 15 * 60 * 1000L // 2024-01-01 03:45:00 (15 min before hour)

        checkIcebergNativeScan(s"""
          SELECT COUNT(DISTINCT(tripId)) FROM test_cat.db.geolocation_trips
          WHERE timestamp_millis($startMs) <= outputTimestamp
            AND outputTimestamp < timestamp_millis($endMs)
        """)

        spark.sql("DROP TABLE test_cat.db.geolocation_trips")
      }
    }
  }

  // A large static filter on a non-partition column gives every file the identical residual, so
  // the residual pool must collapse to a single entry. Residuals serialize as IcebergPredicate
  // without expr_id/query_context, so structurally-equal residuals dedup; a regression that
  // reintroduced per-node identity metadata would make the pool grow with the task count and could
  // overflow the broadcast IcebergScanCommon.
  test("residual pool dedups a shared non-partition filter to one entry") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    // Reading scan.commonData forces Iceberg planning (ParallelIterable), which on older Iceberg
    // leaves a prefetched manifest stream open that Spark's DebugFilesystem flags at teardown.
    assume(
      icebergVersionAtLeast(1, 8),
      "ParallelIterable leaks manifest streams on older Iceberg")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE test_cat.db.residual_dedup_test (id INT, region STRING, payload STRING)
          USING iceberg
          PARTITIONED BY (region)
          TBLPROPERTIES ('format-version' = '2')
        """)

        // One data file per region, so the scan yields many FileScanTasks. The filter below is on
        // payload, a non-partition column, so each task's residual is the identical full IN.
        val values = (0 until 40)
          .flatMap(r => (0 until 25).map(i => s"($i, 'r$r', 'p$i')"))
          .mkString(", ")
        spark.sql(s"INSERT INTO test_cat.db.residual_dedup_test VALUES $values")

        val inList = (0 until 200).map(i => s"'p$i'").mkString(", ")
        val (_, cometPlan) = checkSparkAnswer(
          "SELECT * FROM test_cat.db.residual_dedup_test " +
            s"WHERE payload IN ($inList) ORDER BY id, region")
        val scans = collectIcebergNativeScans(cometPlan)
        assert(scans.length == 1, s"expected one native scan, got ${scans.length}\n$cometPlan")

        // Each partition ships the residual its tasks use once, however many tasks carry it.
        val residualsPerPartition = storedPools(scans.head).map(_.getResidualPoolCount)

        // Count how many FileScanTasks reference a residual across all partitions. Every task here
        // carries the same IN predicate, so a correct pool holds one entry shared by all of them.
        val tasksWithResidualPerPartition =
          partitionScans(scans.head).map { partition =>
            partition.getFileScanTasksList.asScala
              .count(_.hasResidualIdx)
          }
        val tasksWithResidual = tasksWithResidualPerPartition.sum

        // Guard against a vacuous pass: the dedup is only meaningful if several tasks in one
        // partition share the entry.
        assert(
          tasksWithResidualPerPartition.exists(_ > 1),
          "expected a partition with several tasks carrying a residual: " +
            tasksWithResidualPerPartition)
        // The common block holds none, and each partition with tasks ships it once.
        val expectedResiduals = 0 +: tasksWithResidualPerPartition.map(n => if (n > 0) 1 else 0)
        assert(
          residualsPerPartition == expectedResiduals,
          "expected the shared non-partition residual to dedup to 1 pool entry per partition " +
            s"across $tasksWithResidual task references, got $residualsPerPartition")

        spark.sql("DROP TABLE test_cat.db.residual_dedup_test")
      }
    }
  }

  // Regression test for https://github.com/apache/datafusion-comet/issues/3860
  // Fixed in https://github.com/apache/iceberg-rust/pull/2307
  test("filter with nested types in migrated table") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        val dataPath = s"${warehouseDir.getAbsolutePath}/nested_data"

        // Write Parquet WITHOUT Iceberg (simulates pre-migration data)
        // id is last so its leaf index is after all nested type leaves
        spark
          .sql("""
          SELECT
            named_struct('age', id * 10, 'score', id * 1.5) AS info,
            array(id, id + 1) AS tags,
            map('key', id) AS props,
            id
          FROM range(10)
        """)
          .write
          .parquet(dataPath)

        spark.sql("CREATE NAMESPACE IF NOT EXISTS test_cat.db")
        spark.sql("""
          CREATE TABLE test_cat.db.nested_migrate (
            info STRUCT<age: BIGINT, score: DOUBLE>,
            tags ARRAY<BIGINT>,
            props MAP<STRING, BIGINT>,
            id BIGINT
          ) USING iceberg
        """)

        try {
          val tableUtilClass = Class.forName("org.apache.iceberg.spark.SparkTableUtil")
          val sparkCatalog = spark.sessionState.catalogManager
            .catalog("test_cat")
            .asInstanceOf[org.apache.iceberg.spark.SparkCatalog]
          val ident =
            org.apache.spark.sql.connector.catalog.Identifier.of(Array("db"), "nested_migrate")
          val sparkTable = sparkCatalog
            .loadTable(ident)
            .asInstanceOf[org.apache.iceberg.spark.source.SparkTable]
          val table = sparkTable.table()

          val stagingDir = s"${warehouseDir.getAbsolutePath}/staging"
          spark.sql(s"""CREATE TABLE parquet_temp USING parquet LOCATION '$dataPath'""")
          val sourceIdent = new org.apache.spark.sql.catalyst.TableIdentifier("parquet_temp")

          val importMethod = tableUtilClass.getMethod(
            "importSparkTable",
            classOf[org.apache.spark.sql.SparkSession],
            classOf[org.apache.spark.sql.catalyst.TableIdentifier],
            classOf[org.apache.iceberg.Table],
            classOf[String])
          importMethod.invoke(null, spark, sourceIdent, table, stagingDir)

          // Select only flat columns to avoid Spark's Iceberg reader returning
          // null for struct fields in migrated tables (separate Spark bug)
          checkIcebergNativeScan("SELECT id FROM test_cat.db.nested_migrate ORDER BY id")

          // Filter on root column with nested types in migrated table:
          // Parquet files lack Iceberg field IDs, so iceberg-rust falls back to
          // name mapping where column_map resolution was broken for nested types
          checkIcebergNativeScan(
            "SELECT id FROM test_cat.db.nested_migrate WHERE id > 5 ORDER BY id")

          spark.sql("DROP TABLE test_cat.db.nested_migrate")
          spark.sql("DROP TABLE parquet_temp")
        } catch {
          case _: ClassNotFoundException =>
            cancel("SparkTableUtil not available")
        }
      }
    }
  }

  /** Row count written by [[createInputMetricsTable]], and the expected `recordsRead`. */
  private val inputMetricsRows = 10000L

  /**
   * Creates `table` as (id INT, value DOUBLE) holding [[inputMetricsRows]] rows spread over
   * several files, so scanning it runs multiple tasks that each read a non-zero number of bytes.
   */
  private def createInputMetricsTable(table: String): Unit = {
    spark.sql(s"CREATE TABLE $table (id INT, value DOUBLE) USING iceberg")
    spark
      .range(inputMetricsRows)
      .selectExpr("CAST(id AS INT) AS id", "CAST(id * 1.5 AS DOUBLE) AS value")
      .repartition(5)
      .write
      .format("iceberg")
      .mode("append")
      .saveAsTable(table)
  }

  /**
   * Native operators holding an Iceberg scan as a direct child, i.e. the scan is fused with them.
   */
  private def icebergScanFusingParents(plan: SparkPlan): Seq[CometNativeExec] =
    collect(plan) {
      case p: CometNativeExec if p.children.exists(_.isInstanceOf[CometIcebergNativeScanExec]) =>
        p
    }

  /**
   * Runs `body` and returns the (bytesRead, recordsRead) totals Spark reported across the tasks
   * it launched. Events from the table setup are drained first so they cannot leak into the
   * totals. Reduce-stage tasks read shuffle blocks rather than files, so they add nothing and
   * need no filtering.
   */
  private def taskInputMetrics(body: => Unit): (Long, Long) = {
    val bytesRead = new AtomicLong()
    val recordsRead = new AtomicLong()
    val listener = new SparkListener {
      override def onTaskEnd(taskEnd: SparkListenerTaskEnd): Unit = {
        bytesRead.addAndGet(taskEnd.taskMetrics.inputMetrics.bytesRead)
        recordsRead.addAndGet(taskEnd.taskMetrics.inputMetrics.recordsRead)
      }
    }
    CometListenerBusUtils.waitUntilEmpty(spark.sparkContext)
    spark.sparkContext.addSparkListener(listener)
    try {
      body
      CometListenerBusUtils.waitUntilEmpty(spark.sparkContext)
      (bytesRead.get(), recordsRead.get())
    } finally {
      spark.sparkContext.removeSparkListener(listener)
    }
  }

  /**
   * Asserts the task-level input metrics account for every row scanned and every byte the scans
   * report, which is what drives the Input column on the UI's Stages and Executors tabs.
   */
  private def assertScanInputMetrics(
      scans: Seq[CometIcebergNativeScanExec],
      bytesRead: Long,
      recordsRead: Long): Unit = {
    assert(bytesRead > 0, s"bytesRead should be > 0, got $bytesRead")
    assert(
      recordsRead == inputMetricsRows,
      s"recordsRead should equal the scanned row count $inputMetricsRows, got $recordsRead")
    val sqlBytes = scans.map(_.metrics("bytes_scanned").value).sum
    assert(
      sqlBytes == bytesRead,
      s"SQL bytes_scanned ($sqlBytes) should match task bytesRead ($bytesRead)")
  }

  /**
   * `SELECT *` leaves the scan as the root of its own native block, so Spark calls
   * `CometIcebergNativeScanExec.doExecuteColumnar` directly and that method registers the
   * input-metric reporting listener itself.
   */
  test("task-level inputMetrics.bytesRead is populated for Iceberg native scan") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        createInputMetricsTable("test_cat.db.task_metrics_test")
        try {
          val df = spark.sql("SELECT * FROM test_cat.db.task_metrics_test")
          val (bytesRead, recordsRead) = taskInputMetrics(df.collect())

          // Inspect the plan after execution so we assert on what AQE actually ran.
          val plan = df.queryExecution.executedPlan
          val scans = collectIcebergNativeScans(plan)
          assert(scans.nonEmpty, s"Expected CometIcebergNativeScanExec in plan:\n$plan")
          // No native parent, so the scan reports for itself. Pinning the shape keeps this test
          // from silently becoming a duplicate of the fused one below.
          assert(
            icebergScanFusingParents(plan).isEmpty,
            s"Expected the scan to be un-fused:\n$plan")

          assertScanInputMetrics(scans, bytesRead, recordsRead)
        } finally {
          spark.sql("DROP TABLE test_cat.db.task_metrics_test")
        }
      }
    }
  }

  /**
   * With an operator above it the scan fuses into one native block, so
   * `CometIcebergNativeScanExec.doExecuteColumnar` never runs -- the parent reads its scan child
   * via `PlanDataInjector.findAllPlanData` instead of executing it -- and reporting comes from
   * `CometNativeExec.executeColumnarWithContext`, whose `hasScanInput` gate used to match only
   * `CometNativeScanExec` and so skipped Iceberg, leaving the Input column blank.
   */
  test("task-level inputMetrics is populated when Iceberg native scan is fused into a block") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        createInputMetricsTable("test_cat.db.fused_metrics_test")
        try {
          // Arithmetic in the projection keeps it from being collapsed into the scan, so a
          // CometProjectExec sits above the scan and the two fuse into one native block.
          val df = spark.sql(
            "SELECT id + 1 AS id2, value * 2 AS value2 FROM test_cat.db.fused_metrics_test")
          val (bytesRead, recordsRead) = taskInputMetrics(df.collect())

          val plan = df.queryExecution.executedPlan
          val scans = collectIcebergNativeScans(plan)
          assert(scans.nonEmpty, s"Expected CometIcebergNativeScanExec in plan:\n$plan")
          assert(
            icebergScanFusingParents(plan).nonEmpty,
            s"Expected the scan to be fused under a native parent operator:\n$plan")

          assertScanInputMetrics(scans, bytesRead, recordsRead)
        } finally {
          spark.sql("DROP TABLE test_cat.db.fused_metrics_test")
        }
      }
    }
  }

  /**
   * The native shuffle path inlines the child's whole native subtree -- scan included -- under
   * the `ShuffleWriter` protobuf operator and executes it in the ShuffleMapTask. No
   * `CometExecRDD` runs for that subtree, so neither site above reports anything and
   * `CometNativeShuffleWriter` has its own `ctx.hasScanInput` check instead.
   *
   * Before the fix, an Iceberg scan feeding a native shuffle left the map stage's Input column
   * blank. The Parquet equivalent ("native shuffle reports task input metrics for its scan child"
   * in `CometTaskMetricsSuite`) passed all along because the old gate matched
   * `CometNativeScanExec`.
   */
  test("task-level inputMetrics is populated when Iceberg native scan feeds a native shuffle") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true",
        CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
        // "auto" would also pick native here, but pin it so a future change to the auto
        // heuristic turns this into a skip-with-assertion-failure rather than a silent
        // switch to columnar shuffle (which reports input metrics through a different path).
        CometConf.COMET_SHUFFLE_MODE.key -> "native") {

        createInputMetricsTable("test_cat.db.shuffle_metrics_test")
        try {
          val df = spark.table("test_cat.db.shuffle_metrics_test").repartition(4, col("id"))
          val (bytesRead, recordsRead) = taskInputMetrics(df.collect())

          // All three conditions are required for the writer to be the reporting site: a native
          // (not columnar) shuffle, a CometNativeExec child so `nativeChildContext` is `Some`, and
          // an Iceberg scan inside that child's subtree so `hasScanInput` must be true.
          val plan = df.queryExecution.executedPlan
          val nativeShuffles = collect(plan) {
            case s: CometShuffleExchangeExec if s.shuffleType == CometNativeShuffle => s
          }
          assert(
            nativeShuffles.nonEmpty,
            s"Expected a CometShuffleExchangeExec with CometNativeShuffle in plan:\n$plan")
          val scans = nativeShuffles.flatMap { s =>
            assert(
              s.child.isInstanceOf[CometNativeExec],
              "Expected the shuffle's child to be a CometNativeExec so its subtree is " +
                s"inlined into the writer plan, got ${s.child.getClass.getSimpleName}:\n$plan")
            collectIcebergNativeScans(s.child)
          }
          assert(
            scans.nonEmpty,
            s"Expected the Iceberg scan to be inlined under the native shuffle:\n$plan")

          assertScanInputMetrics(scans, bytesRead, recordsRead)
        } finally {
          spark.sql("DROP TABLE test_cat.db.shuffle_metrics_test")
        }
      }
    }
  }

  test("Iceberg native scan left unconsumed by a limit still reports task input metrics") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        createInputMetricsTable("test_cat.db.task_metrics_limit_test")
        try {
          // This Iceberg scan is its own native block with no JVM input, so its metrics publish
          // per batch and this covers the registration site rather than the listener order. A
          // fused Iceberg scan reports from the same CometNativeExec site as a fused Parquet
          // scan, whose order CometTaskMetricsSuite's broadcast join limit test guards.
          val query = "SELECT * FROM test_cat.db.task_metrics_limit_test LIMIT 3"
          Seq("-1", CometConf.COMET_METRICS_UPDATE_INTERVAL.defaultValueString).foreach {
            interval =>
              withSQLConf(CometConf.COMET_METRICS_UPDATE_INTERVAL.key -> interval) {
                val df = spark.sql(query)
                val (bytesRead, recordsRead) = taskInputMetrics(df.collect())
                assert(
                  collectIcebergNativeScans(df.queryExecution.executedPlan).nonEmpty,
                  "Expected CometIcebergNativeScanExec in plan")
                assert(
                  bytesRead > 0,
                  s"bytesRead should be > 0 at interval $interval, got $bytesRead")
                assert(
                  recordsRead >= 3 && recordsRead <= inputMetricsRows,
                  s"recordsRead should cover at least the limit at interval $interval, " +
                    s"got $recordsRead")
              }
          }
        } finally {
          spark.sql("DROP TABLE test_cat.db.task_metrics_limit_test")
        }
      }
    }
  }

  test("exchange reuse must not collapse scans with different pushed filters (#4774)") {
    assume(icebergAvailable, "Iceberg not available")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        // Non-AQE: ReuseExchangeAndSubquery keys reuse off Exchange.canonicalized, which is
        // where a scan's canonical form losing its pushed filters causes an incorrect collapse.
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true",
        "spark.sql.catalog.reuse_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.reuse_cat.type" -> "hadoop",
        "spark.sql.catalog.reuse_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE reuse_cat.db.reuse_table (
            id INT,
            category STRING,
            value DOUBLE
          ) USING iceberg
          PARTITIONED BY (category)
        """)

        spark.sql("""
          INSERT INTO reuse_cat.db.reuse_table VALUES
          (1, 'A', 10.0), (2, 'A', 20.0), (3, 'A', 30.0),
          (4, 'B', 100.0), (5, 'B', 200.0), (6, 'B', 300.0)
        """)

        // Each branch filters on a different partition. Iceberg pushes the predicate fully into
        // the scan, so nothing distinguishes the two branches in the plan tree above the scans.
        // If the scans canonicalize identically, reuse points branch B at branch A's exchange,
        // yielding A twice and dropping B.
        val query =
          """
            SELECT category, SUM(value) AS total
            FROM reuse_cat.db.reuse_table WHERE category = 'A' GROUP BY category
            UNION ALL
            SELECT category, SUM(value) AS total
            FROM reuse_cat.db.reuse_table WHERE category = 'B' GROUP BY category
          """

        val (_, cometPlan) = checkSparkAnswerAndOperator(query)

        // Guard against a silently-correct future regression: the two branches read different
        // partitions, so their exchanges must not be collapsed. Assert both scans survive and
        // that no ReusedExchangeExec merged the branches.
        assert(
          collectIcebergNativeScans(cometPlan).length == 2,
          "Expected 2 CometIcebergNativeScanExec (one per branch) but found " +
            s"${collectIcebergNativeScans(cometPlan).length}. Plan:\n$cometPlan")
        assert(
          collect(cometPlan) { case r: ReusedExchangeExec => r }.isEmpty,
          s"Scans with different pushed filters must not share an exchange:\n$cometPlan")

        spark.sql("DROP TABLE reuse_cat.db.reuse_table")
      }
    }
  }

  test("AQE DPP remains executable when transition reversion restores an Iceberg scan") {
    assume(icebergAvailable, "Iceberg not available")

    withTempIcebergDir { warehouseDir =>
      val dimDir = new File(warehouseDir, "dim_parquet")
      withSQLConf(
        "spark.sql.catalog.revert_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.revert_cat.type" -> "hadoop",
        "spark.sql.catalog.revert_cat.warehouse" -> warehouseDir.getAbsolutePath,
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "1KB",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "true",
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true",
        "spark.comet.exec.project.enabled" -> "false",
        CometConf.COMET_EXEC_TRANSITION_REVERT_ENABLED.key -> "true",
        CometConf.COMET_EXEC_TRANSITION_REVERT_MAX_TRANSITIONS.key -> "0") {

        withSQLConf(
          CometConf.COMET_EXEC_ENABLED.key -> "false",
          CometConf.COMET_EXEC_TRANSITION_REVERT_ENABLED.key -> "false") {
          spark.sql("""
            CREATE TABLE revert_cat.db.dpp_fact (
              id BIGINT, data STRING, date DATE
            ) USING iceberg PARTITIONED BY (date)
          """)
          spark.sql("""
            INSERT INTO revert_cat.db.dpp_fact VALUES
            (1, 'a', DATE '1970-01-01'), (2, 'b', DATE '1970-01-02'),
            (3, 'c', DATE '1970-01-02'), (4, 'd', DATE '1970-01-03')
          """)

          spark
            .createDataFrame(Seq((1L, java.sql.Date.valueOf("1970-01-02"))))
            .toDF("id", "date")
            .write
            .parquet(dimDir.getAbsolutePath)
        }
        spark.read.parquet(dimDir.getAbsolutePath).createOrReplaceTempView("revert_dpp_dim")

        val query =
          """SELECT /*+ BROADCAST(d) */ f.* FROM revert_cat.db.dpp_fact f
            |JOIN revert_dpp_dim d ON f.date = d.date AND d.id = 1""".stripMargin
        val (_, cometPlan) = checkSparkAnswer(query)

        assert(
          collectIcebergNativeScans(cometPlan).isEmpty,
          s"Transition reversion should restore the Spark Iceberg scan:\n$cometPlan")
        val scans = collect(cometPlan) {
          case scan: BatchScanExec
              if IcebergReflection.isIcebergScanClass(scan.scan.getClass.getName) =>
            scan
        }
        assert(scans.nonEmpty, s"Expected a reverted Iceberg BatchScanExec:\n$cometPlan")

        def unwrapReuse(plan: SparkPlan): SparkPlan = plan match {
          case ReusedSubqueryExec(child) => unwrapReuse(child)
          case other => other
        }
        val dppSubqueries = scans
          .flatMap(_.runtimeFilters)
          .collect { case DynamicPruningExpression(e: InSubqueryExec) => unwrapReuse(e.plan) }
        assert(
          dppSubqueries.nonEmpty,
          s"Expected DPP runtime filters on reverted scan:\n$cometPlan")
        assert(
          dppSubqueries.exists {
            case _: CometSubqueryBroadcastExec | _: SubqueryBroadcastExec => true
            case _ => false
          },
          s"Reverted scan should retain an executable DPP subquery:\n$cometPlan")
        assert(
          !dppSubqueries.exists(_.isInstanceOf[SubqueryAdaptiveBroadcastExec]),
          s"Reverted scan must not restore an AQE DPP placeholder:\n$cometPlan")

        spark.sql("DROP TABLE revert_cat.db.dpp_fact")
      }
    }
  }

  test("storage-partitioned self-join with partially clustered distribution (#6278)") {
    assume(icebergAvailable, "Iceberg not available")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.spj_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.spj_cat.type" -> "hadoop",
        "spark.sql.catalog.spj_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        // The tiny split size makes every data file its own task, so each bucket spans several
        // input partitions. Partial clustering then splits one side of the join by file and
        // replicates the other, giving the two scans different files per partition.
        spark.sql("""
          CREATE TABLE spj_cat.db.spj_self (id INT, v STRING) USING iceberg
          PARTITIONED BY (bucket(4, id))
          TBLPROPERTIES ('read.split.target-size'='1', 'read.split.open-file-cost'='1',
            'format-version'='2')
        """)
        spark.sql(
          "INSERT INTO spj_cat.db.spj_self SELECT CAST(id AS INT), concat('a', id) " +
            "FROM range(0, 40)")
        spark.sql(
          "INSERT INTO spj_cat.db.spj_self SELECT CAST(id AS INT), concat('b', id) " +
            "FROM range(0, 40, 3)")
        spark.sql(
          "INSERT INTO spj_cat.db.spj_self SELECT CAST(id AS INT), concat('c', id) " +
            "FROM range(0, 12)")

        val query =
          "SELECT a.id, a.v, b.v FROM spj_cat.db.spj_self a JOIN spj_cat.db.spj_self b " +
            "ON a.id = b.id"

        for (partiallyClustered <- Seq(false, true)) {
          withSQLConf(
            SQLConf.V2_BUCKETING_ENABLED.key -> "true",
            SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
            SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key ->
              partiallyClustered.toString,
            "spark.sql.requireAllClusterKeysForCoPartition" -> "false",
            "spark.sql.iceberg.planning.preserve-data-grouping" -> "true",
            SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
            val (_, cometPlan) = checkSparkAnswerAndOperator(query)

            // Both scans run in one native plan with no exchange between them, which is where
            // each scan must be handed its own files rather than the other side's.
            assert(
              collectIcebergNativeScans(cometPlan).length == 2,
              s"Expected 2 CometIcebergNativeScanExec. Plan:\n$cometPlan")
            assert(
              collect(cometPlan) { case e: ShuffleExchangeLike => e }.isEmpty,
              s"Expected a storage-partitioned join without a shuffle. Plan:\n$cometPlan")
          }
        }

        spark.sql("DROP TABLE spj_cat.db.spj_self")
      }
    }
  }

  // ---- AQE DPP broadcast reuse tests ----

  private def collectIcebergDPPSubqueries(plan: SparkPlan): Seq[SparkPlan] = {
    collect(plan) { case scan: CometIcebergNativeScanExec => scan }
      .flatMap(_.runtimeFilters)
      .collect { case DynamicPruningExpression(e: InSubqueryExec) =>
        e.plan
      }
  }

  /**
   * Asserts each subquery is a CometSubqueryBroadcastExec whose ASPE child contains a
   * ReusedExchangeExec or BroadcastQueryStageExec, proving AQE stageCache wired the DPP subquery
   * to the join's broadcast (no double-execution of the build side).
   */
  private def assertCsbBroadcastReuse(subqueries: Seq[SparkPlan], cometPlan: SparkPlan): Unit = {
    subqueries.foreach { sub =>
      assert(
        sub.isInstanceOf[CometSubqueryBroadcastExec],
        s"Expected CometSubqueryBroadcastExec but got ${sub.getClass.getSimpleName}")
      val csb = sub.asInstanceOf[CometSubqueryBroadcastExec]
      assert(
        csb.child.isInstanceOf[AdaptiveSparkPlanExec],
        s"Expected AdaptiveSparkPlanExec child but got ${csb.child.getClass.getSimpleName}")
      val aspe = csb.child.asInstanceOf[AdaptiveSparkPlanExec]
      val hasReuse = collect(aspe) { case r: ReusedExchangeExec => r }.nonEmpty ||
        collect(aspe) { case b: BroadcastQueryStageExec => b }.nonEmpty
      assert(
        hasReuse,
        "DPP subquery's ASPE should contain ReusedExchangeExec or " +
          s"BroadcastQueryStageExec for broadcast reuse:\n${cometPlan.treeString}")
    }
  }

  test("AQE DPP - CometSubqueryBroadcastExec replaces SubqueryAdaptiveBroadcastExec") {
    assume(icebergAvailable, "Iceberg not available")
    withTempIcebergDir { warehouseDir =>
      val dimDir = new File(warehouseDir, "dim_parquet")
      withSQLConf(
        "spark.sql.catalog.aqe_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.aqe_cat.type" -> "hadoop",
        "spark.sql.catalog.aqe_cat.warehouse" -> warehouseDir.getAbsolutePath,
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "1KB",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE aqe_cat.db.dpp_reuse_fact (
            id BIGINT, data STRING, date DATE
          ) USING iceberg PARTITIONED BY (date)
        """)
        spark.sql("""
          INSERT INTO aqe_cat.db.dpp_reuse_fact VALUES
          (1, 'a', DATE '1970-01-01'), (2, 'b', DATE '1970-01-02'),
          (3, 'c', DATE '1970-01-02'), (4, 'd', DATE '1970-01-03')
        """)

        spark
          .createDataFrame(Seq((1L, java.sql.Date.valueOf("1970-01-02"))))
          .toDF("id", "date")
          .write
          .parquet(dimDir.getAbsolutePath)
        spark.read.parquet(dimDir.getAbsolutePath).createOrReplaceTempView("aqe_dim")

        val query =
          """SELECT /*+ BROADCAST(d) */ f.* FROM aqe_cat.db.dpp_reuse_fact f
            |JOIN aqe_dim d ON f.date = d.date AND d.id = 1""".stripMargin
        val (_, cometPlan) = checkSparkAnswer(query)

        assertNoLeftoverCSAB(cometPlan)

        // Verify CometSubqueryBroadcastExec replaced SubqueryAdaptiveBroadcastExec
        val subqueries = collectIcebergDPPSubqueries(cometPlan)
        assert(subqueries.nonEmpty, s"Expected DPP subqueries in plan:\n$cometPlan")
        subqueries.foreach { sub =>
          assert(
            sub.isInstanceOf[CometSubqueryBroadcastExec],
            s"Expected CometSubqueryBroadcastExec but got ${sub.getClass.getSimpleName}")
        }

        // Verify broadcast reuse: subquery child should be an ASPE that contains a
        // BroadcastQueryStageExec (via AQE stageCache, possibly wrapped in
        // ReusedExchangeExec). Reference equality (eq) on the join's BQS does not
        // hold because convertSAB wraps a fresh exchange in a new ASPE; the actual
        // reuse manifests as ReusedExchangeExec inside the ASPE's final plan.
        assertCsbBroadcastReuse(subqueries, cometPlan)

        // Verify partition pruning. Iceberg packs these small files into one Spark partition
        // whether or not DPP prunes, so count the planned file tasks and the splits read: only
        // the file for 1970-01-02 of the 3 dates should be left.
        val icebergScans = collectIcebergNativeScans(cometPlan)
        assert(icebergScans.nonEmpty, "Expected CometIcebergNativeScanExec in plan")
        val scan = icebergScans.head
        val plannedTasks = fileScanTaskCount(scan)
        val numSplits = scan.metrics("num_splits").value
        assert(
          plannedTasks == 1 && numSplits == 1,
          s"Expected DPP to prune to 1 of 3 files, planned $plannedTasks tasks and read " +
            s"$numSplits splits:\n${cometPlan.treeString}")

        spark.sql("DROP TABLE aqe_cat.db.dpp_reuse_fact")
      }
    }
  }

  test("AQE DPP - multiple DPP filters reuse same broadcast") {
    assume(icebergAvailable, "Iceberg not available")
    withTempIcebergDir { warehouseDir =>
      val dimDir = new File(warehouseDir, "dim_parquet")
      withSQLConf(
        "spark.sql.catalog.aqe_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.aqe_cat.type" -> "hadoop",
        "spark.sql.catalog.aqe_cat.warehouse" -> warehouseDir.getAbsolutePath,
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "1KB",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE aqe_cat.db.multi_dpp_reuse (
            id BIGINT, data STRING, date DATE, ts TIMESTAMP
          ) USING iceberg PARTITIONED BY (data, bucket(8, id))
        """)
        val df = spark
          .range(1, 100)
          .selectExpr(
            "id",
            "CAST(DATE_ADD(DATE '1970-01-01', CAST(id % 4 AS INT)) AS STRING) as data",
            "DATE_ADD(DATE '1970-01-01', CAST(id % 4 AS INT)) as date",
            "CAST(DATE_ADD(DATE '1970-01-01', CAST(id % 4 AS INT)) AS TIMESTAMP) as ts")
        df.coalesce(1)
          .write
          .format("iceberg")
          .option("fanout-enabled", "true")
          .mode("append")
          .saveAsTable("aqe_cat.db.multi_dpp_reuse")

        spark
          .createDataFrame(Seq((1L, java.sql.Date.valueOf("1970-01-02"), "1970-01-02")))
          .toDF("id", "date", "data")
          .write
          .parquet(dimDir.getAbsolutePath)
        spark.read.parquet(dimDir.getAbsolutePath).createOrReplaceTempView("aqe_multi_dim")

        val query =
          """SELECT /*+ BROADCAST(d) */ f.*
            |FROM aqe_cat.db.multi_dpp_reuse f
            |JOIN aqe_multi_dim d ON f.id = d.id AND f.data = d.data
            |WHERE d.date = DATE '1970-01-02'""".stripMargin
        val (_, cometPlan) = checkSparkAnswer(query)
        assertIcebergNativeScanPresent(cometPlan)

        assertNoLeftoverCSAB(cometPlan)

        // Both DPP filters should use CometSubqueryBroadcastExec
        val subqueries = collectIcebergDPPSubqueries(cometPlan)
        assert(subqueries.size == 2, s"Expected 2 DPP subqueries but got ${subqueries.size}")
        subqueries.foreach { sub =>
          assert(
            sub.isInstanceOf[CometSubqueryBroadcastExec],
            s"Expected CometSubqueryBroadcastExec but got ${sub.getClass.getSimpleName}")
        }

        // Both should reuse the dim broadcast. Each subquery child is an ASPE that
        // contains a BroadcastQueryStageExec (or ReusedExchangeExec) - AQE stageCache
        // dedupes via canonical form rather than Java reference identity.
        assertCsbBroadcastReuse(subqueries, cometPlan)

        spark.sql("DROP TABLE aqe_cat.db.multi_dpp_reuse")
      }
    }
  }

  test("AQE DPP - two separate broadcast joins disambiguated by buildKeys") {
    assume(icebergAvailable, "Iceberg not available")
    withTempIcebergDir { warehouseDir =>
      val dim1Dir = new File(warehouseDir, "dim1_parquet")
      val dim2Dir = new File(warehouseDir, "dim2_parquet")
      withSQLConf(
        "spark.sql.catalog.aqe_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.aqe_cat.type" -> "hadoop",
        "spark.sql.catalog.aqe_cat.warehouse" -> warehouseDir.getAbsolutePath,
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "1KB",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        // Fact table partitioned by TWO columns: date and category
        spark.sql("""
          CREATE TABLE aqe_cat.db.two_join_fact (
            id BIGINT, date DATE, category STRING, value INT
          ) USING iceberg PARTITIONED BY (date, category)
        """)
        spark.sql("""
          INSERT INTO aqe_cat.db.two_join_fact VALUES
          (1, DATE '2024-01-01', 'A', 10),
          (2, DATE '2024-01-01', 'B', 20),
          (3, DATE '2024-01-02', 'A', 30),
          (4, DATE '2024-01-02', 'B', 40),
          (5, DATE '2024-01-03', 'A', 50),
          (6, DATE '2024-01-03', 'C', 60)
        """)

        // Dim1: filters on date
        spark
          .createDataFrame(Seq((java.sql.Date.valueOf("2024-01-02"), "keep")))
          .toDF("date", "label")
          .write
          .parquet(dim1Dir.getAbsolutePath)
        spark.read.parquet(dim1Dir.getAbsolutePath).createOrReplaceTempView("date_dim")

        // Dim2: filters on category
        spark
          .createDataFrame(Seq(("A", "keep")))
          .toDF("category", "label")
          .write
          .parquet(dim2Dir.getAbsolutePath)
        spark.read.parquet(dim2Dir.getAbsolutePath).createOrReplaceTempView("cat_dim")

        // Two separate broadcast joins, each creates its own DPP filter
        val query =
          """SELECT /*+ BROADCAST(d1), BROADCAST(d2) */ f.*
            |FROM aqe_cat.db.two_join_fact f
            |JOIN date_dim d1 ON f.date = d1.date
            |JOIN cat_dim d2 ON f.category = d2.category
            |WHERE d1.label = 'keep' AND d2.label = 'keep'""".stripMargin

        val (_, cometPlan) = checkSparkAnswer(query)

        assertNoLeftoverCSAB(cometPlan)

        // Should have DPP subqueries for both joins
        val subqueries = collectIcebergDPPSubqueries(cometPlan)
        assert(subqueries.nonEmpty, s"Expected DPP subqueries in plan:\n$cometPlan")

        // Each should be CometSubqueryBroadcastExec with an ASPE child wrapping the
        // build-side broadcast (reuse manifests as ReusedExchangeExec inside the ASPE).
        subqueries.foreach { sub =>
          assert(
            sub.isInstanceOf[CometSubqueryBroadcastExec],
            s"Expected CometSubqueryBroadcastExec but got ${sub.getClass.getSimpleName}")
        }

        val subqueryCsbs = subqueries.collect { case csb: CometSubqueryBroadcastExec => csb }
        assertCsbBroadcastReuse(subqueryCsbs, cometPlan)

        // buildKeys disambiguation: the two DPP subqueries should not share canonical
        // form (different join keys -> different broadcasts). Compare canonicalized
        // plans rather than Java reference identity.
        if (subqueryCsbs.size >= 2) {
          val distinctCanonical = subqueryCsbs.map(_.child.canonicalized).distinct
          assert(
            distinctCanonical.size == subqueryCsbs.size,
            s"Expected ${subqueryCsbs.size} distinct broadcasts (by canonical form) " +
              s"but got ${distinctCanonical.size}. buildKeys disambiguation may not be working.")
        }

        // Verify correct results: date=2024-01-02 AND category=A returns row (3, 2024-01-02, A, 30)
        val icebergScans = collectIcebergNativeScans(cometPlan)
        assert(icebergScans.nonEmpty, "Expected CometIcebergNativeScanExec in plan")
        assert(
          icebergScans.head.numPartitions == 1,
          s"Expected DPP to prune to 1 partition but got ${icebergScans.head.numPartitions}")

        spark.sql("DROP TABLE aqe_cat.db.two_join_fact")
      }
    }
  }

  test("AQE DPP - graceful fallback when broadcast join is not Comet") {
    assume(icebergAvailable, "Iceberg not available")
    withTempIcebergDir { warehouseDir =>
      val dimDir = new File(warehouseDir, "dim_parquet")
      withSQLConf(
        "spark.sql.catalog.aqe_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.aqe_cat.type" -> "hadoop",
        "spark.sql.catalog.aqe_cat.warehouse" -> warehouseDir.getAbsolutePath,
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "1KB",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true",
        // Disable Comet BHJ so the join stays as Spark's BroadcastHashJoinExec.
        // The rule cannot find CometBroadcastHashJoinExec and must handle gracefully.
        CometConf.COMET_EXEC_BROADCAST_HASH_JOIN_ENABLED.key -> "false",
        CometConf.COMET_EXEC_BROADCAST_EXCHANGE_ENABLED.key -> "false") {

        spark.sql("""
          CREATE TABLE aqe_cat.db.fallback_fact (
            id BIGINT, data STRING, date DATE
          ) USING iceberg PARTITIONED BY (date)
        """)
        spark.sql("""
          INSERT INTO aqe_cat.db.fallback_fact VALUES
          (1, 'a', DATE '1970-01-01'), (2, 'b', DATE '1970-01-02'),
          (3, 'c', DATE '1970-01-02'), (4, 'd', DATE '1970-01-03')
        """)

        spark
          .createDataFrame(Seq((1L, java.sql.Date.valueOf("1970-01-02"))))
          .toDF("id", "date")
          .write
          .parquet(dimDir.getAbsolutePath)
        spark.read.parquet(dimDir.getAbsolutePath).createOrReplaceTempView("fallback_dim")

        // Query should still produce correct results even without Comet BHJ
        val query =
          """SELECT /*+ BROADCAST(d) */ f.* FROM aqe_cat.db.fallback_fact f
            |JOIN fallback_dim d ON f.date = d.date AND d.id = 1
            |ORDER BY f.id""".stripMargin
        val (_, cometPlan) = checkSparkAnswer(query)
        assertIcebergNativeScanPresent(cometPlan)
        assertNoLeftoverCSAB(cometPlan)

        spark.sql("DROP TABLE aqe_cat.db.fallback_fact")
      }
    }
  }

  Seq(false, true).foreach { aqeEnabled =>
    test(s"DPP - global aggregate after pruning a single split (AQE=$aqeEnabled)") {
      assume(icebergAvailable, "Iceberg not available")
      withTempIcebergDir { warehouseDir =>
        val dimDir = new File(warehouseDir, "dim_parquet")
        withSQLConf(
          "spark.sql.catalog.aqe_cat" -> "org.apache.iceberg.spark.SparkCatalog",
          "spark.sql.catalog.aqe_cat.type" -> "hadoop",
          "spark.sql.catalog.aqe_cat.warehouse" -> warehouseDir.getAbsolutePath,
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqeEnabled.toString,
          SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "true",
          CometConf.COMET_ENABLED.key -> "true",
          CometConf.COMET_EXEC_ENABLED.key -> "true",
          CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {
          val factTable = "aqe_cat.db.single_split_dpp_fact"
          spark.sql(s"""
            CREATE TABLE $factTable (amount INT, store_id INT)
            USING iceberg PARTITIONED BY (store_id)
          """)
          try {
            spark
              .range(100)
              .selectExpr("CAST(id AS INT) AS amount", "5 AS store_id")
              .coalesce(1)
              .writeTo(factTable)
              .append()

            // The regression starts with one original split before DPP removes its file task.
            val unprunedPlan = spark.table(factTable).queryExecution.executedPlan
            assertSingleNativeScan(unprunedPlan)
            val unprunedScan = collectIcebergNativeScans(unprunedPlan).head
            assert(unprunedScan.numPartitions == 1, s"Expected one split:\n$unprunedPlan")
            assert(
              fileScanTaskCount(unprunedScan) == 1,
              s"Expected one file scan task before pruning:\n$unprunedPlan")

            spark
              .range(1)
              .selectExpr("99 AS store_id", "'X' AS country")
              .write
              .parquet(dimDir.getAbsolutePath)
            withTempView("single_split_dim") {
              spark.read
                .parquet(dimDir.getAbsolutePath)
                .createOrReplaceTempView("single_split_dim")
              val query = s"""SELECT /*+ BROADCAST(d) */ COUNT(*), SUM(f.amount)
                |FROM $factTable f JOIN single_split_dim d ON f.store_id = d.store_id
                |WHERE d.country = 'X'""".stripMargin
              val expected = Seq(Row(0L, null))
              withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
                checkAnswer(spark.sql(query), expected)
              }
              val df = spark.sql(query)
              checkCometAnswer(df, expected)

              val plan = df.queryExecution.executedPlan
              assertSingleNativeScan(plan)
              val scan = collectIcebergNativeScans(plan).head
              assert(
                collectIcebergDPPSubqueries(plan).nonEmpty,
                s"Expected executable DPP on the native scan:\n$plan")
              assert(
                partitionScans(scan).forall(_.getFileScanTasksCount == 0),
                s"Expected DPP to prune all file scan tasks:\n$plan")
              assert(scan.metrics("num_splits").value == 0, "Pruned files must not be read")
            }
          } finally {
            spark.sql(s"DROP TABLE $factTable")
          }
        }
      }
    }
  }

  for {
    aqeEnabled <- Seq(false, true)
    prunedSide <- Seq("a", "b")
  } {
    test(s"DPP - single-split sort-merge join (AQE=$aqeEnabled, pruned=$prunedSide)") {
      assume(icebergAvailable, "Iceberg not available")
      withTempIcebergDir { warehouseDir =>
        val dimDir = new File(warehouseDir, "dim_parquet")
        withSQLConf(
          "spark.sql.catalog.aqe_cat" -> "org.apache.iceberg.spark.SparkCatalog",
          "spark.sql.catalog.aqe_cat.type" -> "hadoop",
          "spark.sql.catalog.aqe_cat.warehouse" -> warehouseDir.getAbsolutePath,
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqeEnabled.toString,
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
          SQLConf.ADAPTIVE_AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
          SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "true",
          CometConf.COMET_ENABLED.key -> "true",
          CometConf.COMET_EXEC_ENABLED.key -> "true",
          CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true",
          CometConf.COMET_EXEC_SORT_MERGE_JOIN_ENABLED.key -> "true",
          CometConf.COMET_FORCE_SHJ.key -> "false") {
          val factA = "aqe_cat.db.single_split_join_a"
          val factB = "aqe_cat.db.single_split_join_b"
          val tables = Seq(factA, factB)
          def fileTaskCount(scan: CometIcebergNativeScanExec): Int =
            fileScanTaskCount(scan)

          try {
            tables.foreach { table =>
              spark.sql(s"""
                CREATE TABLE $table (id INT, v INT, store_id INT)
                USING iceberg PARTITIONED BY (store_id)
              """)
              spark
                .range(100)
                .selectExpr("CAST(id AS INT) AS id", "CAST(id AS INT) AS v", "5 AS store_id")
                .coalesce(1)
                .writeTo(table)
                .append()

              val unprunedPlan = spark.table(table).queryExecution.executedPlan
              assertSingleNativeScan(unprunedPlan)
              val scan = collectIcebergNativeScans(unprunedPlan).head
              assert(scan.numPartitions == 1, s"Expected one split for $table:\n$unprunedPlan")
              assert(
                fileTaskCount(scan) == 1,
                s"Expected one file task for $table:\n$unprunedPlan")
            }

            spark
              .range(1)
              .selectExpr("99 AS store_id", "'X' AS country")
              .write
              .parquet(dimDir.getAbsolutePath)
            withTempView("single_split_join_dim") {
              spark.read
                .parquet(dimDir.getAbsolutePath)
                .createOrReplaceTempView("single_split_join_dim")
              val query = s"""SELECT /*+ BROADCAST(d), MERGE(a, b) */ COUNT(*), SUM(b.v)
                |FROM $factA a JOIN $factB b ON a.id = b.id
                |JOIN single_split_join_dim d ON $prunedSide.store_id = d.store_id
                |WHERE d.country = 'X'""".stripMargin
              val expected = Seq(Row(0L, null))
              withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
                checkAnswer(spark.sql(query), expected)
              }
              val df = spark.sql(query)
              val initialPlan = df.queryExecution.executedPlan
              assert(
                collectIcebergNativeScans(initialPlan).size == 2,
                s"Expected two native Iceberg scans before execution:\n$initialPlan")
              assert(
                collectIcebergDPPSubqueries(initialPlan).size == 1,
                s"Expected DPP on exactly one scan before execution:\n$initialPlan")
              assert(
                collect(initialPlan) { case join: CometSortMergeJoinExec => join }.size == 1,
                s"Expected a native sort-merge join before execution:\n$initialPlan")
              checkCometAnswer(df, expected)

              val plan = df.queryExecution.executedPlan
              val scans = collectIcebergNativeScans(plan)
              if (aqeEnabled && scans.isEmpty) {
                // AQE can replace the join and its scans with an empty relation after DPP prunes
                // one input.
                // Spark 4.0+ (SPARK-48466) plans it as EmptyRelationExec, which Comet
                // converts to CometEmptyRelationExec. Spark 3.5 has no EmptyRelation node
                // and plans an empty LocalTableScanExec instead.
                val emptyRelations = if (isSpark40Plus) {
                  collect(plan) { case empty: CometEmptyRelationExec => empty }
                } else {
                  collect(plan) {
                    case empty: LocalTableScanExec if empty.rows.isEmpty => empty
                    case empty: CometLocalTableScanExec if empty.rows.isEmpty => empty
                  }
                }
                assert(
                  emptyRelations.nonEmpty,
                  s"Expected AQE to replace the pruned join with an empty relation:\n$plan")
              } else {
                assert(scans.size == 2, s"Expected two native Iceberg scans:\n$plan")
                val prunedScans = scans.filter(scan => collectIcebergDPPSubqueries(scan).nonEmpty)
                assert(prunedScans.size == 1, s"Expected DPP on exactly one scan:\n$plan")
                val prunedScan = prunedScans.head
                assert(
                  fileTaskCount(prunedScan) == 0,
                  s"Expected all file tasks to be pruned:\n$plan")
                assert(
                  prunedScan.metrics("num_splits").value == 0,
                  "Pruned files must not be read")
                assert(
                  scans.filterNot(_ eq prunedScan).map(fileTaskCount) == Seq(1),
                  s"Expected the other scan to retain its file task:\n$plan")
              }
            }
          } finally {
            tables.foreach(table => spark.sql(s"DROP TABLE IF EXISTS $table"))
          }
        }
      }
    }
  }

  test("DPP - empty Iceberg scan does not request S3 policy locations") {
    // Exercise the empty executor scan emitted when DPP preserves Spark's last partition.
    // A fresh catalog/bucket prevents a previously initialized FileIO from hiding the call.
    val identity = UUID.randomUUID().toString
    val common = OperatorOuterClass.IcebergScanCommon
      .newBuilder()
      .setMetadataLocation(s"s3://empty-scan-$identity/table/metadata/v1.metadata.json")
      .setCatalogName(s"empty_scan_$identity")
      .setDataFileConcurrencyLimit(1)
      .putCatalogProperties(
        "s3.comet.credential.provider.class",
        classOf[MinioLocationScopedCredentialProvider].getName)
      .addRequiredSchema(
        OperatorOuterClass.SparkStructField
          .newBuilder()
          .setName("amount")
          .setNullable(true)
          .setDataType(QueryPlanSerde.serializeDataType(IntegerType).get))
      .build()
    val planBytes = OperatorOuterClass.Operator
      .newBuilder()
      .setIcebergScan(OperatorOuterClass.IcebergScan.newBuilder().setCommon(common))
      .build()
      .toByteArray

    val result = spark.sparkContext
      .parallelize(Seq(1), 1)
      .mapPartitions { _ =>
        MinioLocationScopedCredentialProvider.resetCounters()
        val iterator = new CometExecIterator(
          CometExec.newIterId,
          Array.empty[Object],
          1,
          planBytes,
          CometMetricNode(Map.empty),
          1,
          0)
        try {
          var rows = 0L
          while (iterator.hasNext) {
            val batch = iterator.next()
            rows += batch.numRows()
            batch.close()
          }
          Iterator.single((rows, MinioLocationScopedCredentialProvider.locationCallCount()))
        } finally {
          iterator.close()
        }
      }
      .collect()

    assert(result.toSeq == Seq((0L, 0)), s"Expected no rows or policy requests: ${result.toSeq}")
  }

  test("AQE DPP - empty broadcast result prunes all partitions") {
    assume(icebergAvailable, "Iceberg not available")
    withTempIcebergDir { warehouseDir =>
      val dimDir = new File(warehouseDir, "dim_parquet")
      withSQLConf(
        "spark.sql.catalog.aqe_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.aqe_cat.type" -> "hadoop",
        "spark.sql.catalog.aqe_cat.warehouse" -> warehouseDir.getAbsolutePath,
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "1KB",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE aqe_cat.db.empty_dpp_fact (
            id BIGINT, data STRING, date DATE
          ) USING iceberg PARTITIONED BY (date)
        """)
        spark.sql("""
          INSERT INTO aqe_cat.db.empty_dpp_fact VALUES
          (1, 'a', DATE '1970-01-01'), (2, 'b', DATE '1970-01-02'),
          (3, 'c', DATE '1970-01-03')
        """)

        // Dim table with a value that matches NO fact partitions
        spark
          .createDataFrame(Seq((1L, java.sql.Date.valueOf("2099-12-31"))))
          .toDF("id", "date")
          .write
          .parquet(dimDir.getAbsolutePath)
        spark.read.parquet(dimDir.getAbsolutePath).createOrReplaceTempView("empty_dim")

        val query =
          """SELECT /*+ BROADCAST(d) */ f.* FROM aqe_cat.db.empty_dpp_fact f
            |JOIN empty_dim d ON f.date = d.date AND d.id = 1""".stripMargin

        // Should return empty result, DPP prunes all partitions
        val result = spark.sql(query).collect()
        assert(result.isEmpty, s"Expected empty result but got ${result.length} rows")

        val (_, cometPlan) = checkSparkAnswer(query)
        assertIcebergNativeScanPresent(cometPlan)

        assertNoLeftoverCSAB(cometPlan)

        // Verify the rule still converted the SAB
        val subqueries = collectIcebergDPPSubqueries(cometPlan)
        subqueries.foreach { sub =>
          assert(
            sub.isInstanceOf[CometSubqueryBroadcastExec],
            s"Expected CometSubqueryBroadcastExec but got ${sub.getClass.getSimpleName}")
        }

        spark.sql("DROP TABLE aqe_cat.db.empty_dpp_fact")
      }
    }
  }

  test("AQE DPP - no broadcast join (SMJ) handles SAB gracefully") {
    assume(icebergAvailable, "Iceberg not available")
    withTempIcebergDir { warehouseDir =>
      val dimDir = new File(warehouseDir, "dim_parquet")
      withSQLConf(
        "spark.sql.catalog.aqe_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.aqe_cat.type" -> "hadoop",
        "spark.sql.catalog.aqe_cat.warehouse" -> warehouseDir.getAbsolutePath,
        // Disable broadcast to force sort-merge join, no broadcast join for DPP to reuse
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE aqe_cat.db.smj_fact (
            id BIGINT, data STRING, date DATE
          ) USING iceberg PARTITIONED BY (date)
        """)
        spark.sql("""
          INSERT INTO aqe_cat.db.smj_fact VALUES
          (1, 'a', DATE '1970-01-01'), (2, 'b', DATE '1970-01-02'),
          (3, 'c', DATE '1970-01-02'), (4, 'd', DATE '1970-01-03')
        """)

        spark
          .createDataFrame(Seq((1L, java.sql.Date.valueOf("1970-01-02"))))
          .toDF("id", "date")
          .write
          .parquet(dimDir.getAbsolutePath)
        spark.read.parquet(dimDir.getAbsolutePath).createOrReplaceTempView("smj_dim")

        // No BROADCAST hint + threshold=-1 forces SMJ. DPP may still create SABs
        // but there is no broadcast join for our rule to find.
        val query =
          """SELECT f.* FROM aqe_cat.db.smj_fact f
            |JOIN smj_dim d ON f.date = d.date
            |WHERE d.id = 1
            |ORDER BY f.id""".stripMargin

        // Should produce correct results regardless of DPP path
        val (_, cometPlan) = checkSparkAnswer(query)
        assertIcebergNativeScanPresent(cometPlan)
        // Even when no BHJ exists, no CSAB should survive the rule. It emits TrueLiteral or an
        // aggregate SubqueryExec; a leftover CSAB would crash at runtime.
        assertNoLeftoverCSAB(cometPlan)

        spark.sql("DROP TABLE aqe_cat.db.smj_fact")
      }
    }
  }

  // Asserts no leftover CometSubqueryAdaptiveBroadcastExec in the plan. Any survivor
  // would throw at execution because doExecute is intentionally unimplemented.
  private def assertNoLeftoverCSAB(plan: SparkPlan): Unit = {
    val remaining = collectWithSubqueries(plan) { case s: CometSubqueryAdaptiveBroadcastExec =>
      s
    }
    assert(
      remaining.isEmpty,
      "Expected no unconverted CometSubqueryAdaptiveBroadcastExec, " +
        s"found ${remaining.size}:\n${plan.treeString}")
  }

  test("AQE DPP - ReuseAdaptiveSubquery wraps CSAB in ReusedSubqueryExec (UNION ALL)") {
    assume(icebergAvailable, "Iceberg not available")
    withTempIcebergDir { warehouseDir =>
      val dimDir = new File(warehouseDir, "dim_parquet")
      withSQLConf(
        "spark.sql.catalog.aqe_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.aqe_cat.type" -> "hadoop",
        "spark.sql.catalog.aqe_cat.warehouse" -> warehouseDir.getAbsolutePath,
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "1KB",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.DYNAMIC_PARTITION_PRUNING_REUSE_BROADCAST_ONLY.key -> "true",
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        // Two fact tables with identical partition schema; UNION ALL pushes a single
        // logical DPP through to both scans. Their SABs share buildPlan and canonicalize
        // identically, so ReuseAdaptiveSubquery wraps one in ReusedSubqueryExec.
        spark.sql("""
          CREATE TABLE aqe_cat.db.fact1 (id BIGINT, fact_date DATE)
          USING iceberg PARTITIONED BY (fact_date)
        """)
        spark.sql("""
          CREATE TABLE aqe_cat.db.fact2 (id BIGINT, fact_date DATE)
          USING iceberg PARTITIONED BY (fact_date)
        """)
        spark.sql("""
          INSERT INTO aqe_cat.db.fact1 VALUES
          (1, DATE '2024-01-01'), (2, DATE '2024-01-02'), (3, DATE '2024-01-03')
        """)
        spark.sql("""
          INSERT INTO aqe_cat.db.fact2 VALUES
          (4, DATE '2024-01-01'), (5, DATE '2024-01-02'), (6, DATE '2024-01-03')
        """)

        spark
          .createDataFrame(Seq((9L, java.sql.Date.valueOf("2024-01-02"))))
          .toDF("dim_id", "dim_date")
          .write
          .parquet(dimDir.getAbsolutePath)
        spark.read.parquet(dimDir.getAbsolutePath).createOrReplaceTempView("union_dim")

        val query =
          """SELECT /*+ BROADCAST(d) */ f.id, f.fact_date
            |FROM (
            |  SELECT id, fact_date FROM aqe_cat.db.fact1
            |  UNION ALL
            |  SELECT id, fact_date FROM aqe_cat.db.fact2
            |) f
            |JOIN union_dim d ON f.fact_date = d.dim_date
            |WHERE d.dim_id > 7""".stripMargin
        val (_, cometPlan) = checkSparkAnswer(query)
        assertIcebergNativeScanPresent(cometPlan)

        // No CSAB should survive (it would crash at execution otherwise).
        assertNoLeftoverCSAB(cometPlan)

        // Subquery dedup: exactly 1 CometSubqueryBroadcastExec shared across both
        // fact scans, plus at least 1 ReusedSubqueryExec pointer.
        val cometSubqueries = collectWithSubqueries(cometPlan) {
          case s: CometSubqueryBroadcastExec => s
        }
        assert(
          cometSubqueries.size == 1,
          "Expected exactly 1 CometSubqueryBroadcastExec (shared), got " +
            s"${cometSubqueries.size}:\n${cometPlan.treeString}")
        val reusedCsbs = collectWithSubqueries(cometPlan) {
          case r @ ReusedSubqueryExec(_: CometSubqueryBroadcastExec) => r
        }
        assert(
          reusedCsbs.nonEmpty,
          "Expected at least one ReusedSubqueryExec(CometSubqueryBroadcastExec):" +
            s"\n${cometPlan.treeString}")

        spark.sql("DROP TABLE aqe_cat.db.fact1")
        spark.sql("DROP TABLE aqe_cat.db.fact2")
      }
    }
  }

  // AQE runs CoalesceShufflePartitions before CometPlanAdaptiveDynamicPruningFilters. When that
  // rule changes a stage, AQE validates the stage by reading outputPartitioning on every node in
  // it. With Spark's UnionExec, the aggregate's shuffle read shares the final stage with the DPP
  // scan and gets coalesced, so the scan is asked for its partitioning while its DPP subquery is
  // still the adaptive placeholder. Answering must neither run that subquery nor lose the pruning.
  test("AQE DPP - shuffle coalescing in the scan's stage keeps DPP working") {
    assume(icebergAvailable, "Iceberg not available")
    withTempIcebergDir { warehouseDir =>
      val dimDir = new File(warehouseDir, "dim_parquet")
      val otherDir = new File(warehouseDir, "other_parquet")
      withSQLConf(
        "spark.sql.catalog.aqe_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.aqe_cat.type" -> "hadoop",
        "spark.sql.catalog.aqe_cat.warehouse" -> warehouseDir.getAbsolutePath,
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "1KB",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.DYNAMIC_PARTITION_PRUNING_REUSE_BROADCAST_ONLY.key -> "true",
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "true",
        SQLConf.COALESCE_PARTITIONS_PARALLELISM_FIRST.key -> "false",
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true",
        CometConf.COMET_EXEC_UNION_ENABLED.key -> "false") {

        spark.sql("""
          CREATE TABLE aqe_cat.db.coalesce_fact (amount INT, store_id INT)
          USING iceberg PARTITIONED BY (store_id)
        """)
        // One data file per store, so an unpruned scan reads 10 files and a pruned one reads 1.
        spark
          .range(100)
          .selectExpr("cast(id as int) as amount", "cast(id % 10 as int) as store_id")
          .coalesce(1)
          .sortWithinPartitions("store_id")
          .writeTo("aqe_cat.db.coalesce_fact")
          .append()

        spark
          .range(10)
          .selectExpr("cast(id as int) as store_id", "cast(id as string) as country")
          .write
          .parquet(dimDir.getAbsolutePath)
        spark.read.parquet(dimDir.getAbsolutePath).createOrReplaceTempView("coalesce_dim")
        spark
          .range(100)
          .selectExpr("cast(id % 7 as int) as k", "cast(id as int) as v")
          .write
          .parquet(otherDir.getAbsolutePath)
        spark.read.parquet(otherDir.getAbsolutePath).createOrReplaceTempView("coalesce_other")

        val query =
          """SELECT /*+ BROADCAST(d) */ f.amount AS a, f.store_id AS b
            |FROM aqe_cat.db.coalesce_fact f JOIN coalesce_dim d ON f.store_id = d.store_id
            |WHERE d.country = '3'
            |UNION ALL
            |SELECT k AS a, CAST(count(*) AS INT) AS b
            |FROM coalesce_other GROUP BY k""".stripMargin
        val (_, cometPlan) = checkSparkAnswer(query)
        assertIcebergNativeScanPresent(cometPlan)
        assertNoLeftoverCSAB(cometPlan)

        val dppScans = collectIcebergNativeScans(cometPlan).filter(
          _.runtimeFilters.exists(_.isInstanceOf[DynamicPruningExpression]))
        assert(dppScans.size == 1, s"Expected one DPP Iceberg scan:\n${cometPlan.treeString}")
        val scan = dppScans.head
        // The test only covers the bug if coalescing changed the stage holding the DPP scan.
        // That is the final stage, and TreeNode.collect stops at its query stage leaves.
        val finalStage = stripAQEPlan(cometPlan)
        assert(
          finalStage.find(_ eq scan).nonEmpty &&
            finalStage.collect {
              case r: AQEShuffleReadExec if r.isCoalescedRead => r
            }.nonEmpty,
          "Expected the DPP scan and a coalesced shuffle read in the final stage:\n" +
            cometPlan.treeString)
        assertCsbBroadcastReuse(collectIcebergDPPSubqueries(cometPlan), cometPlan)
        // The dimension filter keeps store 3 only, so DPP reads 1 of the 10 data files.
        // Iceberg filters its already planned tasks at runtime, so count the serialized tasks
        // and the splits read rather than Iceberg's planning metrics.
        val plannedTasks = fileScanTaskCount(scan)
        val numSplits = scan.metrics("num_splits").value
        assert(
          plannedTasks == 1 && numSplits == 1,
          s"Expected DPP to prune to 1 of 10 files, planned $plannedTasks tasks and read " +
            s"$numSplits splits:\n${cometPlan.treeString}")

        spark.sql("DROP TABLE aqe_cat.db.coalesce_fact")
      }
    }
  }

  test("AQE DPP - cross-stage scalar subquery with broadcast reuse") {
    assume(icebergAvailable, "Iceberg not available")
    withTempIcebergDir { warehouseDir =>
      val dimDir = new File(warehouseDir, "dim_parquet")
      withSQLConf(
        "spark.sql.catalog.aqe_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.aqe_cat.type" -> "hadoop",
        "spark.sql.catalog.aqe_cat.warehouse" -> warehouseDir.getAbsolutePath,
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "1KB",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.DYNAMIC_PARTITION_PRUNING_REUSE_BROADCAST_ONLY.key -> "true",
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE aqe_cat.db.scalar_fact (
            id BIGINT, value INT, fact_date DATE
          ) USING iceberg PARTITIONED BY (fact_date)
        """)
        spark.sql("""
          INSERT INTO aqe_cat.db.scalar_fact VALUES
          (1, 10, DATE '2024-01-01'), (2, 20, DATE '2024-01-02'),
          (3, 30, DATE '2024-01-02'), (4, 40, DATE '2024-01-03')
        """)

        spark
          .createDataFrame(Seq((1L, java.sql.Date.valueOf("2024-01-02"), "US")))
          .toDF("dim_id", "dim_date", "country")
          .write
          .parquet(dimDir.getAbsolutePath)
        spark.read.parquet(dimDir.getAbsolutePath).createOrReplaceTempView("scalar_dim")

        // Same DPP shape in main query and in an uncorrelated scalar subquery.
        // Main: BHJ over fact x dim. Scalar: independent scan x dim with same DPP.
        // The scalar subquery is a separate ASPE, so the cross-stage search via
        // context.qe.executedPlan AND subqueryCache dedup must both work.
        // BROADCAST hints on BOTH the main and scalar joins are intentional. The V1
        // analog (CometExecSuite "AQE DPP: uncorrelated scalar subquery with broadcast
        // reuse") relies on `withDppTables` running ANALYZE TABLE to populate row-level
        // stats, which lets Spark's optimizer naturally pick BuildRight (dim broadcast)
        // in both contexts. Iceberg has no clean ANALYZE-equivalent (its stats come
        // from manifest summaries), and Spark's default size estimate for the small
        // post-aggregate fact tempts AQE to broadcast fact in the scalar subquery -
        // BuildLeft instead of BuildRight - which leaves no dim broadcast for the
        // SAB to match against, falling through to TrueLiteral. The hint forces the
        // same broadcast direction Spark picks naturally for V1, so the rule and
        // subqueryCache deduplication path under test actually fires.
        val query =
          """SELECT /*+ BROADCAST(d) */
            |  f.fact_date,
            |  SUM(f.value) AS s,
            |  (SELECT /*+ BROADCAST(d2) */ SUM(f2.value)
            |   FROM aqe_cat.db.scalar_fact f2
            |   JOIN scalar_dim d2 ON f2.fact_date = d2.dim_date
            |   WHERE d2.country = 'US') AS total
            |FROM aqe_cat.db.scalar_fact f
            |JOIN scalar_dim d ON f.fact_date = d.dim_date
            |WHERE d.country = 'US'
            |GROUP BY 1""".stripMargin
        val (_, cometPlan) = checkSparkAnswer(query)
        assertIcebergNativeScanPresent(cometPlan)

        assertNoLeftoverCSAB(cometPlan)

        val countBroadcasts = collectWithSubqueries(cometPlan) {
          case _: CometSubqueryBroadcastExec => 1
        }.sum
        val countReused = collectWithSubqueries(cometPlan) {
          case ReusedSubqueryExec(_: CometSubqueryBroadcastExec) => 1
        }.sum

        assert(
          countBroadcasts == 1,
          "Expected 1 CometSubqueryBroadcastExec (shared across plans), " +
            s"got $countBroadcasts:\n${cometPlan.treeString}")
        assert(
          countReused == 1,
          s"Expected 1 ReusedSubqueryExec, got $countReused:\n${cometPlan.treeString}")

        spark.sql("DROP TABLE aqe_cat.db.scalar_fact")
      }
    }
  }

  test("AQE DPP - exchange reuse disabled falls through to aggregate SubqueryExec") {
    assume(icebergAvailable, "Iceberg not available")
    withTempIcebergDir { warehouseDir =>
      val dimDir = new File(warehouseDir, "dim_parquet")
      withSQLConf(
        "spark.sql.catalog.aqe_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.aqe_cat.type" -> "hadoop",
        "spark.sql.catalog.aqe_cat.warehouse" -> warehouseDir.getAbsolutePath,
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "1KB",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        // exchangeReuseEnabled=false drops case 1; onlyInBroadcast=false (the default
        // when stats favor running anyway) makes the rule pick case 3, not case 2.
        SQLConf.EXCHANGE_REUSE_ENABLED.key -> "false",
        SQLConf.DYNAMIC_PARTITION_PRUNING_REUSE_BROADCAST_ONLY.key -> "false",
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE aqe_cat.db.noreuse_fact (
            id BIGINT, value INT, fact_date DATE
          ) USING iceberg PARTITIONED BY (fact_date)
        """)
        // Larger fact table so PartitionPruning.pruningHasBenefit evaluates DPP
        // worth inserting even with REUSE_BROADCAST_ONLY=false.
        spark
          .range(1, 200)
          .selectExpr(
            "id",
            "cast(id as int) as value",
            "DATE_ADD(DATE '2024-01-01', CAST(id % 4 AS INT)) as fact_date")
          .write
          .format("iceberg")
          .mode("append")
          .saveAsTable("aqe_cat.db.noreuse_fact")

        spark
          .createDataFrame(Seq((1L, java.sql.Date.valueOf("2024-01-02"))))
          .toDF("dim_id", "dim_date")
          .write
          .parquet(dimDir.getAbsolutePath)
        spark.read.parquet(dimDir.getAbsolutePath).createOrReplaceTempView("noreuse_dim")

        val query =
          """SELECT /*+ BROADCAST(d) */ f.* FROM aqe_cat.db.noreuse_fact f
            |JOIN noreuse_dim d ON f.fact_date = d.dim_date
            |WHERE d.dim_id = 1
            |ORDER BY f.id""".stripMargin
        val (_, cometPlan) = checkSparkAnswer(query)
        assertIcebergNativeScanPresent(cometPlan)

        assertNoLeftoverCSAB(cometPlan)

        // With exchange reuse off, no CometSubqueryBroadcastExec is created.
        // Case 3 emits an aggregate SubqueryExec (or Spark may inline TrueLiteral).
        val csbCount = collectWithSubqueries(cometPlan) { case _: CometSubqueryBroadcastExec =>
          1
        }.sum
        assert(
          csbCount == 0,
          "Expected 0 CometSubqueryBroadcastExec when exchange reuse is off, " +
            s"got $csbCount:\n${cometPlan.treeString}")

        spark.sql("DROP TABLE aqe_cat.db.noreuse_fact")
      }
    }
  }

  test("AQE DPP - broadcast exchange count is 1 across multiple DPP filters") {
    assume(icebergAvailable, "Iceberg not available")
    withTempIcebergDir { warehouseDir =>
      val dimDir = new File(warehouseDir, "dim_parquet")
      withSQLConf(
        "spark.sql.catalog.aqe_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.aqe_cat.type" -> "hadoop",
        "spark.sql.catalog.aqe_cat.warehouse" -> warehouseDir.getAbsolutePath,
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "1KB",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE aqe_cat.db.exchg_fact (
            id BIGINT, data STRING, fact_date DATE
          ) USING iceberg PARTITIONED BY (data, fact_date)
        """)
        val df = spark
          .range(1, 50)
          .selectExpr(
            "id",
            "CAST(DATE_ADD(DATE '2024-01-01', CAST(id % 4 AS INT)) AS STRING) as data",
            "DATE_ADD(DATE '2024-01-01', CAST(id % 4 AS INT)) as fact_date")
        df.coalesce(1)
          .write
          .format("iceberg")
          .option("fanout-enabled", "true")
          .mode("append")
          .saveAsTable("aqe_cat.db.exchg_fact")

        spark
          .createDataFrame(Seq((1L, "2024-01-02", java.sql.Date.valueOf("2024-01-02"))))
          .toDF("dim_id", "data", "dim_date")
          .write
          .parquet(dimDir.getAbsolutePath)
        spark.read.parquet(dimDir.getAbsolutePath).createOrReplaceTempView("exchg_dim")

        val query =
          """SELECT /*+ BROADCAST(d) */ f.*
            |FROM aqe_cat.db.exchg_fact f
            |JOIN exchg_dim d ON f.data = d.data AND f.fact_date = d.dim_date""".stripMargin
        val (_, cometPlan) = checkSparkAnswer(query)
        assertIcebergNativeScanPresent(cometPlan)

        assertNoLeftoverCSAB(cometPlan)

        // Two DPP filters from the same join must not duplicate the dim broadcast.
        // Count broadcasts across the whole plan including subquery contexts.
        val cometBroadcasts = collectWithSubqueries(cometPlan) {
          case b: CometBroadcastExchangeExec => b
        }
        assert(
          cometBroadcasts.size == 1,
          "Expected exactly 1 CometBroadcastExchangeExec across whole plan, " +
            s"got ${cometBroadcasts.size}:\n${cometPlan.treeString}")

        spark.sql("DROP TABLE aqe_cat.db.exchg_fact")
      }
    }
  }

  // SPARK-34637: DPP-side broadcast query stage must be created before the main
  // join's broadcast stage. Iceberg is V2 BatchScan, exercising the equivalent of
  // Spark's V2 path.
  test("AQE DPP - V2 broadcast query stage creation order (SPARK-34637)") {
    assume(icebergAvailable, "Iceberg not available")
    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.aqe_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.aqe_cat.type" -> "hadoop",
        "spark.sql.catalog.aqe_cat.warehouse" -> warehouseDir.getAbsolutePath,
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "10MB",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.DYNAMIC_PARTITION_PRUNING_REUSE_BROADCAST_ONLY.key -> "true",
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE aqe_cat.db.q34637_fact (
            store_id INT, units_sold INT
          ) USING iceberg PARTITIONED BY (store_id)
        """)
        spark.sql("""
          INSERT INTO aqe_cat.db.q34637_fact VALUES
          (1, 70), (1, 70), (15, 70), (15, 70), (2, 30), (3, 40)
        """)

        // Mirrors the SPARK-34637 query: WITH clause grouped by store_id, self-joined.
        // The DPP-side broadcast stage must be created before the main BHJ's stage,
        // otherwise AQE's stageCache cannot dedupe.
        val query =
          """WITH v AS (
            |  SELECT f.store_id FROM aqe_cat.db.q34637_fact f
            |  WHERE f.units_sold = 70 GROUP BY f.store_id
            |)
            |SELECT * FROM v v1 JOIN v v2 ON v1.store_id = v2.store_id""".stripMargin
        val (_, cometPlan) = checkSparkAnswer(query)

        assertNoLeftoverCSAB(cometPlan)

        val cometSubqueries = collectWithSubqueries(cometPlan) {
          case s: CometSubqueryBroadcastExec => s
        }
        assert(
          cometSubqueries.nonEmpty,
          s"Expected CometSubqueryBroadcastExec for DPP, got 0:\n${cometPlan.treeString}")

        spark.sql("DROP TABLE aqe_cat.db.q34637_fact")
      }
    }
  }

  // SPARK-32509 (Iceberg port): DPP filter exists but no matching BHJ
  // (AUTO_BROADCASTJOIN_THRESHOLD=-1 forces SMJ). The unused DPP filter degrades to
  // `Literal.TrueLiteral`. The invariant under test: the two scans of the same table
  // canonicalize identically AFTER DPP degradation, so the fact data is read exactly once.
  // This depends on CometIcebergNativeScanExec.doCanonicalize stripping
  // DynamicPruningExpression(TrueLiteral) - analogous to FileSourceScanExec.doCanonicalize
  // on V1.
  //
  // EnsureRequirements inserts a hash shuffle for SMJ; AQE recognizes the matching canonical
  // form on the peer side and emits ReusedExchangeExec -> 1 shuffle, 1 reuse. This is the same
  // shape as V1's CometExecSuite version of this test.
  test("AQE DPP - unused DPP filter and exchange reuse (SPARK-32509)") {
    assume(icebergAvailable, "Iceberg not available")
    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.aqe_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.aqe_cat.type" -> "hadoop",
        "spark.sql.catalog.aqe_cat.warehouse" -> warehouseDir.getAbsolutePath,
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.DYNAMIC_PARTITION_PRUNING_REUSE_BROADCAST_ONLY.key -> "true",
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE aqe_cat.db.q32509_fact (
            store_id INT, units_sold INT
          ) USING iceberg PARTITIONED BY (store_id)
        """)
        // Match V1's withDppTables shape: 31 rows across many distinct store_ids -> many file
        // partitions on Iceberg's PARTITIONED BY (store_id). Multiple partitions ensure SMJ
        // sees enough work to need shuffles (Spark's planner can skip shuffles for trivially
        // small inputs). Only store_id=15 has units_sold=70, mirroring V1, so the self-join
        // WHERE units_sold=70 produces exactly one (15, 15) row.
        spark
          .range(1, 32)
          .selectExpr(
            "cast(id as int) as store_id",
            "cast(case when id = 15 then 70 else (id * 10) end as int) as units_sold")
          .write
          .format("iceberg")
          .mode("append")
          .saveAsTable("aqe_cat.db.q32509_fact")

        val query =
          """WITH v1 AS (
            |  SELECT f.store_id FROM aqe_cat.db.q32509_fact f WHERE f.units_sold = 70
            |)
            |SELECT * FROM v1 a JOIN v1 b ON a.store_id = b.store_id""".stripMargin
        val (_, cometPlan) = checkSparkAnswer(query)
        assertIcebergNativeScanPresent(cometPlan)

        assertNoLeftoverCSAB(cometPlan)

        // A single shuffle plus one reuse proves the two scans canonicalize identically after DPP
        // degrades to TrueLiteral, so fact data is read exactly once.
        val shuffleExchanges = collect(cometPlan) {
          case e: ShuffleExchangeExec => e
          case e: CometShuffleExchangeExec => e
        }
        val reusedExchanges = collect(cometPlan) { case r: ReusedExchangeExec => r }

        assert(
          shuffleExchanges.size == 1 && reusedExchanges.size == 1,
          "Expected fact data read exactly once with 1 shuffle + 1 ReusedExchange, " +
            s"got (${shuffleExchanges.size} shuffles, " +
            s"${reusedExchanges.size} reused):\n${cometPlan.treeString}")

        spark.sql("DROP TABLE aqe_cat.db.q32509_fact")
      }
    }
  }

  // TPC-DS q64 shape (#6264): a broadcast of (fact SMJ other) per UNION ALL branch, with the
  // dimension join above it. The two broadcasts differ only in the DPP filter of the fact scan
  // inside a child shuffle stage, so they must not be reused for each other.
  test("AQE DPP - broadcast over a join of DPP scans is not reused across branches (#6264)") {
    assume(icebergAvailable, "Iceberg not available")
    withTempIcebergDir { warehouseDir =>
      val dimDir = new File(warehouseDir, "dim_parquet")
      val otherDir = new File(warehouseDir, "other_parquet")
      withSQLConf(
        "spark.sql.catalog.aqe_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.aqe_cat.type" -> "hadoop",
        "spark.sql.catalog.aqe_cat.warehouse" -> warehouseDir.getAbsolutePath,
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.DYNAMIC_PARTITION_PRUNING_REUSE_BROADCAST_ONLY.key -> "true",
        // A coalesced shuffle read carries per-partition sizes that keep the two broadcasts apart.
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE aqe_cat.db.branch_fact (
            store_id INT, item INT, amount INT
          ) USING iceberg PARTITIONED BY (store_id)
        """)
        spark
          .range(1000)
          .selectExpr(
            "cast(id % 10 as int) as store_id",
            "cast(id % 13 as int) as item",
            "cast(id as int) as amount")
          .write
          .format("iceberg")
          .mode("append")
          .saveAsTable("aqe_cat.db.branch_fact")
        // Group 'a' keeps store 1 and group 'b' keeps stores 2 to 4.
        spark
          .range(10)
          .selectExpr(
            "cast(id as int) as store_id",
            "case when id = 1 then 'a' when id in (2, 3, 4) then 'b' else 'c' end as grp")
          .write
          .parquet(dimDir.getAbsolutePath)
        spark.read.parquet(dimDir.getAbsolutePath).createOrReplaceTempView("branch_dim")
        spark
          .range(13)
          .selectExpr("cast(id as int) as item", "cast(id * 10 as int) as w")
          .write
          .parquet(otherDir.getAbsolutePath)
        spark.read.parquet(otherDir.getAbsolutePath).createOrReplaceTempView("branch_other")

        val query =
          """WITH x AS (
            |  SELECT /*+ MERGE(f, o) */ f.store_id, f.item, f.amount, o.w
            |  FROM aqe_cat.db.branch_fact f JOIN branch_other o ON f.item = o.item)
            |SELECT /*+ BROADCAST(x) */ o2.item, x.store_id, x.amount, x.w
            |FROM branch_other o2 JOIN x ON o2.item = x.item
            |JOIN branch_dim d ON x.store_id = d.store_id WHERE d.grp = 'a'
            |UNION ALL
            |SELECT /*+ BROADCAST(x) */ o2.item, x.store_id, x.amount, x.w
            |FROM branch_other o2 JOIN x ON o2.item = x.item
            |JOIN branch_dim d ON x.store_id = d.store_id WHERE d.grp = 'b'""".stripMargin
        val (_, cometPlan) = checkSparkAnswer(query)
        assertIcebergNativeScanPresent(cometPlan)
        assertNoLeftoverCSAB(cometPlan)

        val dppScan: PartialFunction[SparkPlan, CometIcebergNativeScanExec] = {
          case s: CometIcebergNativeScanExec if s.runtimeFilters.nonEmpty => s
        }
        assert(
          collect(cometPlan)(dppScan).size == 2,
          s"Expected one DPP scan per branch:\n${cometPlan.treeString}")
        assertNoReusedExchangeOverDppScan(cometPlan)(dppScan)

        spark.sql("DROP TABLE aqe_cat.db.branch_fact")
      }
    }
  }

  // Multi-key BHJ where SAB build keys must keep their position so the index lookup
  // selects the right DPP value. A bug in convertSAB key handling would either pick
  // the wrong column or produce SubqueryExec instead of broadcast reuse.
  test("AQE DPP - avoid reordering broadcast join keys") {
    assume(icebergAvailable, "Iceberg not available")
    withTempIcebergDir { warehouseDir =>
      val dim2Dir = new File(warehouseDir, "dim2_parquet")
      val dim3Dir = new File(warehouseDir, "dim3_parquet")
      withSQLConf(
        "spark.sql.catalog.aqe_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.aqe_cat.type" -> "hadoop",
        "spark.sql.catalog.aqe_cat.warehouse" -> warehouseDir.getAbsolutePath,
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.DYNAMIC_PARTITION_PRUNING_REUSE_BROADCAST_ONLY.key -> "false",
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE aqe_cat.db.large (
            id BIGINT, A BIGINT, B BIGINT
          ) USING iceberg PARTITIONED BY (A)
        """)
        spark.sql("""
          INSERT INTO aqe_cat.db.large
          SELECT id, id + 1, id + 2 FROM range(100)
        """)

        spark
          .createDataFrame((0 until 10).map(i => (i.toLong, (i + 1).toLong, (i + 2).toLong)))
          .toDF("id", "C", "D")
          .write
          .parquet(dim2Dir.getAbsolutePath)
        spark.read.parquet(dim2Dir.getAbsolutePath).createOrReplaceTempView("dimTwo")

        spark
          .createDataFrame(
            (0 until 10).map(i => (i.toLong, (i + 1).toLong, (i + 2).toLong, (i + 3).toLong)))
          .toDF("id", "E", "F", "G")
          .write
          .parquet(dim3Dir.getAbsolutePath)
        spark.read.parquet(dim3Dir.getAbsolutePath).createOrReplaceTempView("dimThree")

        // Compose a query that triggers DPP via a BROADCAST join with multi-key
        // build side, and a leading SMJ that consumes (A, B) in one order while the
        // BHJ joins on (B, A) in another. If our rule reorders buildKeys, the DPP
        // value picked from the broadcast row will be wrong or DPP will degrade to
        // SubqueryExec.
        val query =
          """SELECT /*+ BROADCAST(prod) */ fact.id
            |FROM aqe_cat.db.large fact
            |LEFT JOIN dimTwo dim2 ON fact.A = dim2.C AND fact.B = dim2.D
            |JOIN dimThree prod ON fact.B = prod.F AND fact.A = prod.E
            |WHERE prod.G > 5""".stripMargin
        val (_, cometPlan) = checkSparkAnswer(query)

        assertNoLeftoverCSAB(cometPlan)

        val dpExprs = collect(cometPlan) { case s: CometIcebergNativeScanExec => s }
          .flatMap(_.runtimeFilters.collect { case d: DynamicPruningExpression =>
            d.child
          })
        val hasSubquery = dpExprs.exists {
          case InSubqueryExec(_, _: SubqueryExec, _, _, _, _) => true
          case _ => false
        }
        val hasBroadcast = dpExprs.exists {
          case InSubqueryExec(_, _: CometSubqueryBroadcastExec, _, _, _, _) => true
          case _ => false
        }
        assert(!hasSubquery, s"Should not have SubqueryExec DPP:\n${cometPlan.treeString}")
        assert(hasBroadcast, s"Should have broadcast DPP:\n${cometPlan.treeString}")

        spark.sql("DROP TABLE aqe_cat.db.large")
      }
    }
  }

  // Join key is non-atomic (struct/array of partition column). Our sabKeyIds extraction
  // via references.map(_.exprId) must traverse the wrapper so the BHJ key lookup matches.
  test("AQE DPP - non-atomic type (struct/array) join key") {
    assume(icebergAvailable, "Iceberg not available")
    withTempIcebergDir { warehouseDir =>
      val dimDir = new File(warehouseDir, "dim_parquet")
      withSQLConf(
        "spark.sql.catalog.aqe_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.aqe_cat.type" -> "hadoop",
        "spark.sql.catalog.aqe_cat.warehouse" -> warehouseDir.getAbsolutePath,
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "1KB",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        spark.sql("""
          CREATE TABLE aqe_cat.db.nonatomic_fact (
            date_id INT, store_id INT, units_sold INT
          ) USING iceberg PARTITIONED BY (store_id)
        """)
        spark
          .range(100)
          .selectExpr(
            "cast(id as int) as date_id",
            "cast(id % 10 as int) as store_id",
            "cast(id * 2 as int) as units_sold")
          .write
          .format("iceberg")
          .mode("append")
          .saveAsTable("aqe_cat.db.nonatomic_fact")

        spark
          .range(10)
          .selectExpr("cast(id as int) as store_id", "cast(id as string) as country")
          .write
          .parquet(dimDir.getAbsolutePath)
        spark.read.parquet(dimDir.getAbsolutePath).createOrReplaceTempView("nonatomic_dim")

        Seq("struct", "array").foreach { dataType =>
          val query =
            s"""SELECT /*+ BROADCAST(d) */ f.date_id, f.store_id
               |FROM aqe_cat.db.nonatomic_fact f
               |JOIN nonatomic_dim d
               |  ON $dataType(f.store_id) = $dataType(d.store_id)
               |WHERE d.country = '3'""".stripMargin
          val (_, cometPlan) = checkSparkAnswer(query)
          assertNoLeftoverCSAB(cometPlan)
        }

        spark.sql("DROP TABLE aqe_cat.db.nonatomic_fact")
      }
    }
  }

  test("native Iceberg scan does not duplicate a row group split by byte range") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.split_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.split_cat.type" -> "hadoop",
        "spark.sql.catalog.split_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {
        val dataPath = s"${warehouseDir.getAbsolutePath}/single_row_group_parquet"
        spark
          .sql("SELECT CAST(0 AS INT) AS id, repeat('x', 1024) AS payload")
          .coalesce(1)
          .write
          .mode("overwrite")
          .parquet(dataPath)
        spark.sql("""
        CREATE TABLE split_cat.db.single_row_group_split (
          id INT,
          payload STRING
        ) USING iceberg
      """)
        val parquetFiles = new File(dataPath)
          .listFiles()
          .filter(file => file.getName.startsWith("part-") && file.getName.endsWith(".parquet"))
        assert(parquetFiles.length == 1)
        val sourceParquetFile = parquetFiles.head
        val catalog = spark.sessionState.catalogManager.catalog("split_cat")
        val ident =
          org.apache.spark.sql.connector.catalog.Identifier
            .of(Array("db"), "single_row_group_split")
        val table = catalog
          .asInstanceOf[org.apache.iceberg.spark.SparkCatalog]
          .loadTable(ident)
          .asInstanceOf[org.apache.iceberg.spark.source.SparkTable]
          .table()
        val dataFile = org.apache.iceberg.DataFiles
          .builder(table.spec())
          .withPath(sourceParquetFile.getAbsolutePath)
          .withFormat(org.apache.iceberg.FileFormat.PARQUET)
          .withFileSizeInBytes(sourceParquetFile.length())
          .withRecordCount(1)
          .build()
        table.newAppend().appendFile(dataFile).commit()
        val df = spark.read
          .format("iceberg")
          .option("split-size", "64")
          .option("file-open-cost", "64")
          .load("split_cat.db.single_row_group_split")
          .where("id = 0")
          .select("id")
        checkIcebergNativeScan(df)
      }
    }
  }

  test("metadata columns - still-unsupported column falls back to Spark") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        val table = "test_cat.db.unsupported_meta_col"
        try {
          spark.sql(s"""
            CREATE TABLE $table (id INT, value DOUBLE) USING iceberg
            TBLPROPERTIES ('format-version' = '2')
          """)

          spark.sql(s"INSERT INTO $table VALUES (1, 10.5), (2, 20.3)")

          // _deleted is a real, selectable Iceberg metadata column (SparkTable.metadataColumns())
          // but is not in CometIcebergNativeScan.MetadataFieldIds, so this must fall back rather
          // than silently drop the column or crash. Guards against a future change to
          // MetadataFieldIds or the unsupportedMetadataCols filter regressing this path.
          checkIcebergNativeScanFallback(
            s"SELECT id, _deleted FROM $table ORDER BY id",
            "_deleted is not in CometIcebergNativeScan.MetadataFieldIds")
        } finally {
          spark.sql(s"DROP TABLE IF EXISTS $table PURGE")
        }
      }
    }
  }

  test("metadata columns - _pos returns row position within each file") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        val table = "test_cat.db.pos_test"
        try {
          spark.sql(s"""
            CREATE TABLE $table (id INT, name STRING) USING iceberg
          """)

          // coalesce(1) guarantees a single file so _pos is 0,1,2
          spark
            .sql("SELECT 1 as id, 'Alice' as name UNION ALL SELECT 2, 'Bob' UNION ALL SELECT 3, 'Charlie'")
            .coalesce(1)
            .write
            .format("iceberg")
            .mode("append")
            .saveAsTable(table)

          checkIcebergNativeScan(s"SELECT id, _pos FROM $table ORDER BY id")

          // _pos should be 0-indexed within the single file
          val positions = spark
            .sql(s"SELECT _pos FROM $table ORDER BY _pos")
            .collect()
            .map(_.getLong(0))
          assert(positions.toSeq == Seq(0L, 1L, 2L), s"Expected [0,1,2], got ${positions.toSeq}")
        } finally {
          spark.sql(s"DROP TABLE IF EXISTS $table PURGE")
        }
      }
    }
  }

  test("metadata columns - _pos resets per file with multiple data files") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        val table = "test_cat.db.pos_multi_file_test"
        try {
          spark.sql(s"""
            CREATE TABLE $table (id INT, value DOUBLE) USING iceberg
          """)

          // Two coalesced inserts guarantee exactly two data files
          spark
            .range(1, 4)
            .selectExpr("CAST(id AS INT)", "CAST(id * 10.0 AS DOUBLE) as value")
            .coalesce(1)
            .write
            .format("iceberg")
            .mode("append")
            .saveAsTable(table)
          spark
            .range(4, 6)
            .selectExpr("CAST(id AS INT)", "CAST(id * 10.0 AS DOUBLE) as value")
            .coalesce(1)
            .write
            .format("iceberg")
            .mode("append")
            .saveAsTable(table)

          // _pos resets to 0 at the start of each file
          checkIcebergNativeScan(s"SELECT id, _pos, _file FROM $table ORDER BY _file, _pos")

          // Verify each file starts _pos at 0
          val rows = spark
            .sql(s"SELECT _file, _pos FROM $table ORDER BY _file, _pos")
            .collect()
          val byFile = rows.groupBy(_.getString(0))
          assert(byFile.size == 2, s"Expected 2 files, got ${byFile.size}")
          byFile.foreach { case (file, fileRows) =>
            val positions = fileRows.map(_.getLong(1))
            assert(
              positions.head == 0L,
              s"File $file should start _pos at 0, got ${positions.head}")
          }
        } finally {
          spark.sql(s"DROP TABLE IF EXISTS $table PURGE")
        }
      }
    }
  }

  test("metadata columns - _spec_id returns partition spec ID") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        val table = "test_cat.db.spec_id_test"
        try {
          spark.sql(s"""
            CREATE TABLE $table (id INT, category STRING, value DOUBLE)
            USING iceberg PARTITIONED BY (category)
          """)

          spark.sql(s"""
            INSERT INTO $table VALUES
              (1, 'A', 10.0), (2, 'B', 20.0), (3, 'A', 30.0)
          """)

          checkIcebergNativeScan(s"SELECT id, _spec_id FROM $table ORDER BY id")

          // All rows written under the initial spec should have _spec_id = 0
          val result = spark.sql(s"SELECT DISTINCT _spec_id FROM $table").collect()
          assert(result.length == 1)
          assert(result(0).getInt(0) == 0)
        } finally {
          spark.sql(s"DROP TABLE IF EXISTS $table PURGE")
        }
      }
    }
  }

  test("metadata columns - _spec_id changes after partition evolution") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        import org.apache.iceberg.catalog.TableIdentifier
        import org.apache.iceberg.spark.SparkCatalog

        val table = "test_cat.db.spec_id_evolution"
        try {
          spark.sql(s"""
            CREATE TABLE $table (id INT, region STRING, category STRING)
            USING iceberg PARTITIONED BY (region)
          """)

          // Data under spec 0
          spark.sql(s"INSERT INTO $table VALUES (1, 'US', 'A'), (2, 'EU', 'B')")

          // Evolve partition spec: add category field -> spec 1
          val sparkCatalog = spark.sessionState.catalogManager
            .catalog("test_cat")
            .asInstanceOf[SparkCatalog]
          val iceTable = sparkCatalog
            .icebergCatalog()
            .loadTable(TableIdentifier.of("db", "spec_id_evolution"))
          iceTable.updateSpec().addField("category").commit()

          // Data under spec 1
          spark.sql(s"INSERT INTO $table VALUES (3, 'APAC', 'C'), (4, 'US', 'D')")

          checkIcebergNativeScan(s"SELECT id, _spec_id FROM $table ORDER BY id")

          // Rows 1,2 should have spec_id=0; rows 3,4 should have spec_id=1
          val result = spark.sql(s"SELECT id, _spec_id FROM $table ORDER BY id").collect()
          assert(result(0).getInt(1) == 0, "row 1 should have spec_id=0")
          assert(result(1).getInt(1) == 0, "row 2 should have spec_id=0")
          assert(result(2).getInt(1) == 1, "row 3 should have spec_id=1")
          assert(result(3).getInt(1) == 1, "row 4 should have spec_id=1")
        } finally {
          spark.sql(s"DROP TABLE IF EXISTS $table PURGE")
        }
      }
    }
  }

  test("metadata columns - all metadata columns together") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        val table = "test_cat.db.all_meta_cols"
        try {
          spark.sql(s"""
            CREATE TABLE $table (id INT, value DOUBLE)
            USING iceberg PARTITIONED BY (bucket(4, id))
            TBLPROPERTIES ('format-version' = '2')
          """)

          spark.sql(s"""
            INSERT INTO $table VALUES (1, 10.5), (2, 20.3), (3, 30.7)
          """)

          // Query all supported metadata columns together
          checkIcebergNativeScan(
            s"SELECT id, value, _file, _pos, _spec_id, _partition FROM $table ORDER BY id")
        } finally {
          spark.sql(s"DROP TABLE IF EXISTS $table PURGE")
        }
      }
    }
  }

  test("metadata columns - _pos with MOR deletes") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        val table = "test_cat.db.pos_delete_test"
        try {
          spark.sql(s"""
            CREATE TABLE $table (id INT, name STRING) USING iceberg
            TBLPROPERTIES (
              'write.delete.mode' = 'merge-on-read',
              'write.merge.mode' = 'merge-on-read'
            )
          """)

          spark.sql(s"""
            INSERT INTO $table VALUES
              (1, 'Alice'), (2, 'Bob'), (3, 'Charlie'), (4, 'Diana'), (5, 'Eve')
          """)

          // Delete some rows (creates position delete files)
          spark.sql(s"DELETE FROM $table WHERE id IN (2, 4)")

          // _pos should still reflect original file positions for surviving rows
          checkIcebergNativeScan(s"SELECT id, _pos FROM $table ORDER BY id")
        } finally {
          spark.sql(s"DROP TABLE IF EXISTS $table PURGE")
        }
      }
    }
  }

  // Mirrors TestSelect.simpleTypesInFilter. Float comparisons stay in the post-scan filter,
  // including when the predicate literal is a double rather than the column's float type.
  test("float column compared to a double predicate literal") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {
        val table = "test_cat.db.float_filter"
        spark.sql(s"CREATE TABLE $table (id BIGINT, f FLOAT) USING iceberg")
        spark.sql(s"INSERT INTO $table VALUES (1, 1.1), (2, 2.2), (3, 3.3)")
        checkIcebergNativeScan(spark.sql(s"SELECT id FROM $table WHERE f > 1.1 ORDER BY id"))
        spark.sql(s"DROP TABLE $table")
      }
    }
  }

  // Mirrors TestFilterPushDown.testVariantExtractFiltering, plus reads that return the variant.
  test("projected variant columns read natively") {
    assume(isSpark40Plus, "VARIANT type requires Spark 4.0+")
    assume(icebergAvailable, "Iceberg not available in classpath")
    assume(icebergVersionAtLeast(1, 10), "VARIANT type requires Iceberg 1.10+")
    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {
        val table = "test_cat.db.variant_filter"
        spark.sql(
          s"CREATE TABLE $table (id BIGINT, data VARIANT) USING iceberg " +
            "TBLPROPERTIES ('format-version' = '3')")
        spark.sql(s"""
          INSERT INTO $table VALUES
            (1, parse_json('{"num": 25}')),
            (2, parse_json('{"num": 30}')),
            (3, parse_json('{"num": 35}')),
            (4, parse_json('null')),
            (5, NULL)
        """)
        checkIcebergNativeScan(
          s"SELECT id FROM $table WHERE try_variant_get(data, '$$.num', 'int') > 30 ORDER BY id")
        checkIcebergNativeScan(s"SELECT id, to_json(data) FROM $table ORDER BY id")
        checkIcebergNativeScan(s"SELECT to_json(data) FROM $table ORDER BY 1")
        spark.sql(s"DROP TABLE $table")
      }
    }
  }

  test("variant columns added after files were written read natively") {
    assume(isSpark40Plus, "VARIANT type requires Spark 4.0+")
    assume(icebergAvailable, "Iceberg not available in classpath")
    assume(icebergVersionAtLeast(1, 10), "VARIANT type requires Iceberg 1.10+")
    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {
        val table = "test_cat.db.variant_added_column"
        try {
          spark.sql(
            s"CREATE TABLE $table (id BIGINT, nested STRUCT<label: STRING>) USING iceberg " +
              "TBLPROPERTIES ('format-version' = '3')")
          spark.sql(s"""
            INSERT INTO $table VALUES
              (1, named_struct('label', 'old')),
              (2, NULL)
          """)
          spark.sql(s"ALTER TABLE $table ADD COLUMN data VARIANT")
          spark.sql(s"ALTER TABLE $table ADD COLUMN nested.data VARIANT")
          spark.sql(s"""
            INSERT INTO $table VALUES
              (3, named_struct('label', 'new', 'data', parse_json('{"num": 3}')),
               parse_json('{"num": 30}')),
              (4, named_struct('label', NULL, 'data', NULL), NULL)
          """)

          checkIcebergNativeScan(s"SELECT id, to_json(data) FROM $table ORDER BY id")
          checkIcebergNativeScan(
            s"SELECT id, nested.label, to_json(nested.data) FROM $table ORDER BY id")
          checkIcebergNativeScanFallback(
            s"SELECT id, to_json(nested.data) FROM $table ORDER BY id",
            "Structs whose fields were all added by Iceberg schema evolution")
        } finally {
          spark.sql(s"DROP TABLE IF EXISTS $table PURGE")
        }
      }
    }
  }

  test("unprojected variant columns do not disable native Iceberg scans") {
    assume(isSpark40Plus, "VARIANT type requires Spark 4.0+")
    assume(icebergAvailable, "Iceberg not available in classpath")
    assume(icebergVersionAtLeast(1, 10), "VARIANT type requires Iceberg 1.10+")
    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {
        val table = "test_cat.db.variant_projection"
        try {
          spark.sql(
            s"CREATE TABLE $table (id BIGINT, label STRING, data VARIANT) USING iceberg " +
              "TBLPROPERTIES ('format-version' = '3')")
          spark.sql(s"""
            INSERT INTO $table VALUES
              (1, 'object', parse_json('{"num": 25}')),
              (2, NULL, parse_json('null')),
              (NULL, 'sql-null', NULL),
              (4, 'array', parse_json('[1, 2]'))
          """)

          // Iceberg 1.10's vectorized Spark reader fails on an unprojected Variant (1.10.0 with an
          // NPE, 1.10.1 with "Not implemented for variant"). Keep Variant projected for the Spark
          // reference read, then discard it from the expected rows before checking the native
          // pruned projection.
          var sparkAllRows = Seq.empty[Row]
          withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
            sparkAllRows = spark
              .sql(s"SELECT id, label, data FROM $table ORDER BY id NULLS FIRST")
              .collect()
              .map(row => Row(row.get(0), row.get(1)))
              .toSeq
          }
          assert(
            sparkAllRows ==
              Seq(Row(null, "sql-null"), Row(1L, "object"), Row(2L, null), Row(4L, "array")))
          val allRows = spark.sql(s"SELECT id, label FROM $table ORDER BY id NULLS FIRST")
          checkCometAnswer(allRows, sparkAllRows)
          assertSingleNativeScan(allRows.queryExecution.executedPlan)

          var sparkFilteredRows = Seq.empty[Row]
          withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
            sparkFilteredRows = spark
              .sql(s"SELECT id, data FROM $table " +
                "WHERE label IS NOT NULL ORDER BY id NULLS FIRST")
              .collect()
              .map(row => Row(row.get(0)))
              .toSeq
          }
          val filteredRows =
            spark.sql(s"SELECT id FROM $table WHERE label IS NOT NULL ORDER BY id NULLS FIRST")
          checkCometAnswer(filteredRows, sparkFilteredRows)
          assertSingleNativeScan(filteredRows.queryExecution.executedPlan)

          checkIcebergNativeScan(
            s"SELECT id FROM $table WHERE " +
              "try_variant_get(data, '$.num', 'int') > 20 ORDER BY id")

          // Checked against fixed answers rather than a Spark read, which hits the Iceberg 1.10
          // bug above.
          withSQLConf("spark.sql.iceberg.aggregate-push-down.enabled" -> "false") {
            val emptyProjection = spark.sql(s"SELECT COUNT(*) FROM $table")
            checkCometAnswer(emptyProjection, Seq(Row(4L)))
            assertSingleNativeScan(emptyProjection.queryExecution.executedPlan)
          }

          val files =
            spark.sql(s"SELECT file_path FROM $table.files").collect().map(_.getString(0))
          val metadataOnly = spark.sql(s"SELECT DISTINCT _file FROM $table")
          checkCometAnswer(metadataOnly, files.map(Row(_)).toSeq)
          assertSingleNativeScan(metadataOnly.queryExecution.executedPlan)
        } finally {
          spark.sql(s"DROP TABLE IF EXISTS $table PURGE")
        }
      }
    }
  }

  test("variant equality deletes fall back to Spark") {
    assume(isSpark40Plus, "VARIANT type requires Spark 4.0+")
    assume(icebergAvailable, "Iceberg not available in classpath")
    assume(icebergVersionAtLeast(1, 10), "VARIANT type requires Iceberg 1.10+")
    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {
        val tableName = "variant_equality_delete"
        val table = s"test_cat.db.$tableName"
        try {
          spark.sql(
            s"CREATE TABLE $table (id BIGINT, data VARIANT) USING iceberg " +
              "TBLPROPERTIES ('format-version' = '3')")
          spark.sql(
            s"INSERT INTO $table VALUES " +
              "(1, parse_json('1')), (2, parse_json('2'))")

          val nativePlan = spark.sql(s"SELECT id FROM $table ORDER BY id")
          assertSingleNativeScan(nativePlan.queryExecution.executedPlan)

          // Reuse the table's existing Variant without referencing newer Iceberg Variant APIs.
          val records = IcebergGenerics
            .read(Spark3Util.loadIcebergTable(spark, table))
            .where(Expressions.equal("id", 2L))
            .select("data")
            .build()
          val variant =
            try {
              val rows = records.iterator()
              assert(rows.hasNext, "Expected an Iceberg row containing the delete key")
              rows.next().getField("data")
            } finally {
              records.close()
            }

          commitEqualityDelete("test_cat", "db", tableName, "data", variant, warehouseDir)

          // Spark also lacks a Variant equality comparator, so verify the fallback plan only.
          val fallbackPlan =
            spark.sql(s"SELECT id FROM $table ORDER BY id").queryExecution.executedPlan
          assert(
            collectIcebergNativeScans(fallbackPlan).isEmpty,
            "A VARIANT equality-delete key must prevent the native Iceberg scan")
          val fallbackReasons = new ExtendedExplainInfo().getFallbackReasons(fallbackPlan)
          assert(
            fallbackReasons.exists(
              _.contains("Equality delete on unsupported column type 'data' (variant)")),
            s"Expected VARIANT equality-delete fallback, found: ${fallbackReasons.mkString(", ")}")
        } finally {
          spark.sql(s"DROP TABLE IF EXISTS $table PURGE")
        }
      }
    }
  }

  test("nested variant structs, arrays, and maps read natively") {
    assume(isSpark40Plus, "VARIANT type requires Spark 4.0+")
    assume(icebergAvailable, "Iceberg not available in classpath")
    assume(icebergVersionAtLeast(1, 10), "VARIANT type requires Iceberg 1.10+")
    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {
        val table = "test_cat.db.nested_variant_projection"
        try {
          spark.sql(
            s"CREATE TABLE $table " +
              "(id BIGINT, nested STRUCT<label: STRING, data: VARIANT>, " +
              "variants ARRAY<VARIANT>, variants_by_key MAP<STRING, VARIANT>) USING iceberg " +
              "TBLPROPERTIES ('format-version' = '3')")
          spark.sql(s"""
            INSERT INTO $table VALUES
              (1, named_struct('label', 'first', 'data', parse_json('{"num": 1}')),
               array(parse_json('{"num": 2}'), parse_json('null')),
               map('first', parse_json('{"num": 3}'))),
              (2, named_struct('label', NULL, 'data', NULL),
               array(CAST(NULL AS VARIANT)), map('sql-null', CAST(NULL AS VARIANT))),
              (3, NULL, NULL, NULL)
          """)

          var sparkScalarRows = Seq.empty[Row]
          // Iceberg 1.10 cannot materialize nested Variant values in arrays or maps, but
          // reading their sizes still projects every Variant-bearing root for Spark parity.
          withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
            sparkScalarRows = spark
              .sql("SELECT id, nested, size(variants), size(variants_by_key) " +
                s"FROM $table ORDER BY id")
              .collect()
              .map(row => Row(row.get(0)))
              .toSeq
          }
          val scalarRows = spark.sql(s"SELECT id FROM $table ORDER BY id")
          checkCometAnswer(scalarRows, sparkScalarRows)
          assertSingleNativeScan(scalarRows.queryExecution.executedPlan)

          checkIcebergNativeScan(s"SELECT id, nested.label FROM $table ORDER BY id")
          checkIcebergNativeScan(s"SELECT id, to_json(nested.data) FROM $table ORDER BY id")
          checkIcebergNativeScan(
            s"SELECT id, size(variants), size(variants_by_key) FROM $table ORDER BY id")
          // Iceberg 1.10's Spark reader, which produces the reference answer, cannot materialize
          // Variant values inside arrays or maps.
          if (icebergVersionAtLeast(1, 11)) {
            val variantsQuery =
              "SELECT id, to_json(nested.data), transform(variants, v -> to_json(v)), " +
                "transform_values(variants_by_key, (k, v) -> to_json(v)) " +
                s"FROM $table ORDER BY id"
            checkIcebergNativeScan(variantsQuery)
            checkIcebergNativeScanInSmallBatches(variantsQuery)
          }

          val snapshotId = spark
            .sql(s"SELECT snapshot_id FROM $table.snapshots ORDER BY committed_at DESC LIMIT 1")
            .collect()
            .head
            .getLong(0)
          spark.sql(s"ALTER TABLE $table RENAME COLUMN nested TO renamed")

          checkIcebergNativeScan(
            s"SELECT id, nested.label, to_json(nested.data) FROM $table " +
              s"VERSION AS OF $snapshotId ORDER BY id")
        } finally {
          spark.sql(s"DROP TABLE IF EXISTS $table PURGE")
        }
      }
    }
  }

  test("shredded variant columns read natively") {
    assume(isSpark40Plus, "VARIANT type requires Spark 4.0+")
    assume(icebergAvailable, "Iceberg not available in classpath")
    assume(icebergVersionAtLeast(1, 11), "Iceberg's Spark writer shreds variants from 1.11")
    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true",
        // The test needs Iceberg's shredding writer. Comet's native writer declines VARIANT
        // today, and this keeps the test valid if it learns to write it.
        CometConf.COMET_ICEBERG_NATIVE_WRITE_ENABLED.key -> "false") {
        val table = "test_cat.db.shredded_variant"
        try {
          spark.sql(
            s"CREATE TABLE $table (id BIGINT, data VARIANT, tags VARIANT, ts VARIANT) " +
              "USING iceberg TBLPROPERTIES ('format-version' = '3', " +
              "'write.parquet.shred-variants' = 'true')")
          // Most rows fit the shredded type. The others land in `value`: an extra field (a
          // partially shredded object), a missing field, a scalar, a variant null, and a SQL null.
          // One file, so Iceberg infers each shredded type from all of the rows.
          spark.sql(s"""
            INSERT INTO $table SELECT /*+ COALESCE(1) */ * FROM VALUES
              (1, parse_json('{"name": "a", "age": 25}'), parse_json('[1, 2]'),
               CAST(TIMESTAMP '2024-01-01 00:00:00.123456' AS VARIANT)),
              (2, parse_json('{"name": "b", "age": 30}'), parse_json('[3]'),
               CAST(TIMESTAMP '1969-12-31 23:59:59.999999' AS VARIANT)),
              (3, parse_json('{"name": "c", "age": 35, "city": "x"}'), parse_json('[]'),
               CAST(TIMESTAMP '2024-06-30 12:00:00' AS VARIANT)),
              (4, parse_json('{"name": "d"}'), parse_json('[4, "five", null]'),
               parse_json('"not a timestamp"')),
              (5, parse_json('5'), parse_json('"not an array"'), parse_json('null')),
              (6, parse_json('null'), parse_json('null'), NULL),
              (7, NULL, NULL, CAST(TIMESTAMP '2000-02-29 00:00:00' AS VARIANT))
              AS t(id, data, tags, ts)
          """)

          // Without `typed_value` in the files, this test would only read unshredded variants.
          val dataFiles =
            spark.sql(s"SELECT file_path FROM $table.files").collect().map(_.getString(0))
          assert(dataFiles.length == 1, dataFiles.mkString(", "))
          val schema = withParquetReader(dataFiles.head)(_.getFooter.getFileMetaData.getSchema)
          Seq("data", "tags", "ts").foreach { column =>
            assert(
              schema
                .getType(schema.getFieldIndex(column))
                .asGroupType()
                .containsField("typed_value"),
              s"Expected `$column` to be shredded:\n$schema")
          }

          val shreddedQuery =
            s"SELECT id, to_json(data), to_json(tags), to_json(ts) FROM $table ORDER BY id"
          checkIcebergNativeScan(shreddedQuery)
          checkIcebergNativeScanInSmallBatches(shreddedQuery)
          checkIcebergNativeScan(
            "SELECT id, try_variant_get(data, '$.name', 'string'), " +
              "try_variant_get(data, '$.age', 'int'), try_variant_get(tags, '$[0]', 'int'), " +
              s"try_variant_get(ts, '$$', 'timestamp') FROM $table ORDER BY id")
          checkIcebergNativeScan(
            s"SELECT id FROM $table WHERE try_variant_get(data, '$$.age', 'int') > 28 ORDER BY id")
          checkIcebergNativeScan(s"SELECT to_json(tags) FROM $table ORDER BY id")
        } finally {
          spark.sql(s"DROP TABLE IF EXISTS $table PURGE")
        }
      }
    }
  }

  test("TIMESTAMP_NTZ file under a TIMESTAMP column falls back with a name mapping (#7212)") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      withNarrowFileCatalog { dir =>
        val table = "narrow_cat.db.ntz_under_ts"
        spark.sql(s"CREATE TABLE $table (id BIGINT, ts TIMESTAMP) USING iceberg")
        val icebergTable = Spark3Util.loadIcebergTable(spark, table)
        icebergTable
          .updateProperties()
          .set(
            "schema.name-mapping.default",
            org.apache.iceberg.mapping.NameMappingParser
              .toJson(org.apache.iceberg.mapping.MappingUtil.create(icebergTable.schema())))
          .commit()
        appendParquetFile(
          table,
          dir,
          StructType(Seq(StructField("id", LongType), StructField("ts", TimestampNTZType))),
          Seq(Row(1L, java.time.LocalDateTime.of(2024, 1, 1, 0, 0, 1)), Row(2L, null)))
        spark.sql(s"REFRESH TABLE $table")
        for (query <- Seq(
            s"SELECT id, ts FROM $table ORDER BY id",
            s"SELECT ts FROM $table ORDER BY ts")) {
          val (_, plan) = checkSparkAnswerAndFallbackReason(query, "#7212")
          assert(collectIcebergNativeScans(plan).isEmpty, s"$query used the native scan")
        }
      }
    }
  }

  test(
    "a Variant projected next to a timestamp that a file stores with the opposite " +
      "isAdjustedToUTC flag falls back (#8005)") {
    assume(isSpark40Plus, "VARIANT type requires Spark 4.0+")
    assume(icebergAvailable, "Iceberg not available in classpath")
    assume(icebergVersionAtLeast(1, 10), "VARIANT type requires Iceberg 1.10+")
    withSQLConf(
      SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC",
      SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "TIMESTAMP_MICROS") {
      withNarrowFileCatalog { dir =>
        val stored = java.time.LocalDateTime.of(2024, 1, 1, 0, 0, 1)
        for {
          (tableType, fileType, value) <- Seq(
            ("TIMESTAMP_NTZ", TimestampType, java.sql.Timestamp.valueOf(stored)),
            ("TIMESTAMP", TimestampNTZType, stored))
          nameMapping <- Seq(true, false)
        } {
          val table = s"narrow_cat.db.flipped_${tableType.toLowerCase}_$nameMapping"
          spark.sql(
            s"CREATE TABLE $table (id BIGINT, ts $tableType) USING iceberg " +
              "TBLPROPERTIES ('format-version' = '3')")
          val icebergTable = Spark3Util.loadIcebergTable(spark, table)
          if (nameMapping) {
            icebergTable
              .updateProperties()
              .set(
                "schema.name-mapping.default",
                org.apache.iceberg.mapping.NameMappingParser
                  .toJson(org.apache.iceberg.mapping.MappingUtil.create(icebergTable.schema())))
              .commit()
          }
          def field(name: String, dt: DataType): StructField =
            if (nameMapping) StructField(name, dt)
            else {
              val id = icebergTable.schema().findField(name).fieldId()
              StructField(name, dt, nullable = true, parquetFieldId(id))
            }
          val physical = appendParquetFile(
            table,
            dir,
            StructType(Seq(field("id", LongType), field("ts", fileType))),
            Seq(Row(1L, value), Row(2L, null)))
          assert(physical.getFields.asScala.forall(f => (f.getId == null) == nameMapping))
          assert(
            physical.toString.contains(s"TIMESTAMP(MICROS,${fileType == TimestampType})"),
            physical)
          spark.sql(s"REFRESH TABLE $table")
          spark.sql(s"ALTER TABLE $table ADD COLUMN data VARIANT")
          spark.sql(s"""INSERT INTO $table
            SELECT 3L, CAST('2024-01-02 00:00:01' AS $tableType), parse_json('{"a":1}')""")
          val query = s"SELECT id, ts, to_json(data) FROM $table ORDER BY id"
          val (_, plan) = checkSparkAnswerAndFallbackReason(query, "#8005")
          assert(collectIcebergNativeScans(plan).isEmpty, s"$query used the native scan")
          checkIcebergNativeScan(s"SELECT id, to_json(data) FROM $table ORDER BY id")
        }

        val nested = "narrow_cat.db.variant_nested_timestamp"
        spark.sql(
          s"CREATE TABLE $nested (id BIGINT, s STRUCT<ts: TIMESTAMP_NTZ>, data VARIANT) " +
            "USING iceberg TBLPROPERTIES ('format-version' = '3')")
        spark.sql(s"""INSERT INTO $nested SELECT 1L,
          named_struct('ts', CAST('2024-01-02 00:00:01' AS TIMESTAMP_NTZ)), parse_json('1')""")
        val query = s"SELECT id, s, to_json(data) FROM $nested"
        val (_, plan) = checkSparkAnswerAndFallbackReason(query, "#8005")
        assert(collectIcebergNativeScans(plan).isEmpty, s"$query used the native scan")
      }
    }
  }

  test("variant columns read natively from data files without field ids") {
    assume(isSpark40Plus, "VARIANT type requires Spark 4.0+")
    assume(icebergAvailable, "Iceberg not available in classpath")
    assume(icebergVersionAtLeast(1, 10), "VARIANT type requires Iceberg 1.10+")
    withNarrowFileCatalog { dir =>
      // A file written before the variant column was added.
      val added = "narrow_cat.db.variant_added_after_file"
      spark.sql(
        s"CREATE TABLE $added (id BIGINT) USING iceberg TBLPROPERTIES ('format-version' = '3')")
      val oldFile = appendParquetFile(
        added,
        dir,
        StructType(Seq(StructField("id", LongType))),
        Seq(Row(1L), Row(2L)))
      assert(oldFile.getFields.asScala.forall(_.getId == null), oldFile)
      spark.sql(s"ALTER TABLE $added ADD COLUMN data VARIANT")
      spark.sql(s"""INSERT INTO $added VALUES (3, parse_json('{"a": 1}'))""")
      checkIcebergNativeScan(s"SELECT id, to_json(data) FROM $added ORDER BY id")

      // A file that stores the variant column itself, read by position and through a name
      // mapping, as for files imported with add_files, migrate, or snapshot.
      val rows = spark.sql("""SELECT * FROM VALUES
        (1L, parse_json('{"a": 1, "b": [true, null]}')), (2L, parse_json('"s"')),
        (3L, parse_json('null')), (4L, NULL) AS t(id, data)""")
      for (nameMapping <- Seq(false, true)) {
        val stored = s"narrow_cat.db.variant_in_file_$nameMapping"
        spark.sql(
          s"CREATE TABLE $stored (id BIGINT, data VARIANT) USING iceberg " +
            "TBLPROPERTIES ('format-version' = '3')")
        if (nameMapping) {
          val icebergTable = Spark3Util.loadIcebergTable(spark, stored)
          icebergTable
            .updateProperties()
            .set(
              "schema.name-mapping.default",
              org.apache.iceberg.mapping.NameMappingParser
                .toJson(org.apache.iceberg.mapping.MappingUtil.create(icebergTable.schema())))
            .commit()
        }
        val variantFile = appendParquetFile(stored, dir, rows.schema, rows.collect().toSeq)
        assert(variantFile.getFields.asScala.forall(_.getId == null), variantFile)
        spark.sql(s"REFRESH TABLE $stored")
        checkIcebergNativeScan(s"SELECT id, to_json(data) FROM $stored ORDER BY id")
        checkIcebergNativeScan(s"SELECT id FROM $stored WHERE data IS NULL ORDER BY id")
      }
    }
  }

  test("partition evolution - _partition contains fields from all historical specs") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        import org.apache.iceberg.catalog.TableIdentifier
        import org.apache.iceberg.spark.SparkCatalog

        spark.sql("""
          CREATE TABLE test_cat.db.part_evolution (
            id INT, region STRING, category STRING, value DOUBLE
          ) USING iceberg PARTITIONED BY (region)
        """)

        spark.sql("""
          INSERT INTO test_cat.db.part_evolution VALUES
            (1, 'US', 'A', 10.0), (2, 'EU', 'B', 20.0)
        """)

        // Add a second partition field via Iceberg Java API (partition evolution -> spec_id 1)
        val sparkCatalog = spark.sessionState.catalogManager
          .catalog("test_cat")
          .asInstanceOf[SparkCatalog]
        val table = sparkCatalog
          .icebergCatalog()
          .loadTable(TableIdentifier.of("db", "part_evolution"))
        table.updateSpec().addField("category").commit()

        spark.sql("""
          INSERT INTO test_cat.db.part_evolution VALUES
            (3, 'US', 'C', 30.0), (4, 'APAC', 'A', 40.0)
        """)

        // _partition should be a struct with BOTH region and category fields,
        // covering all historical specs. Files written under spec 0 will have
        // category=null in _partition; files under spec 1 have both populated.
        checkIcebergNativeScan(
          "SELECT id, _partition FROM test_cat.db.part_evolution ORDER BY id")

        // Verify the struct fields are accessible
        checkIcebergNativeScan(
          "SELECT id, _partition.region, _partition.category " +
            "FROM test_cat.db.part_evolution ORDER BY id")

        // Verify correctness: old rows have null category in _partition
        val result = spark
          .sql("SELECT id, _partition.category " +
            "FROM test_cat.db.part_evolution ORDER BY id")
          .collect()
        assert(result(0).isNullAt(1), "row 1 (spec 0) should have null _partition.category")
        assert(result(1).isNullAt(1), "row 2 (spec 0) should have null _partition.category")
        assert(result(2).getString(1) == "C", "row 3 (spec 1) should have category=C")
        assert(result(3).getString(1) == "A", "row 4 (spec 1) should have category=A")

        spark.sql("DROP TABLE test_cat.db.part_evolution")
      }
    }
  }

  test("partition evolution - _partition struct fields sorted by field_id ascending") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        import org.apache.iceberg.catalog.TableIdentifier
        import org.apache.iceberg.spark.SparkCatalog

        // Create table partitioned by region (gets lower field_id in partition spec)
        spark.sql("""
          CREATE TABLE test_cat.db.field_order (
            id INT, region STRING, category STRING
          ) USING iceberg PARTITIONED BY (region)
        """)

        spark.sql("""
          INSERT INTO test_cat.db.field_order VALUES (1, 'US', 'A'), (2, 'EU', 'B')
        """)

        // Evolve: add category as second partition field (gets higher field_id).
        // Without sort-by-id, spec-descending traversal would emit category before region.
        val sparkCatalog = spark.sessionState.catalogManager
          .catalog("test_cat")
          .asInstanceOf[SparkCatalog]
        val table = sparkCatalog
          .icebergCatalog()
          .loadTable(TableIdentifier.of("db", "field_order"))
        table.updateSpec().addField("category").commit()

        spark.sql("""
          INSERT INTO test_cat.db.field_order VALUES (3, 'APAC', 'C'), (4, 'US', 'D')
        """)

        // Verify _partition struct field order matches Spark (sorted by field_id ascending).
        // Spark's Java reader uses buildPartitionProjectionType which sorts by natural key order.
        checkIcebergNativeScan("SELECT id, _partition FROM test_cat.db.field_order ORDER BY id")

        // Access fields by name to confirm both are present and correctly ordered
        checkIcebergNativeScan(
          "SELECT id, _partition.region, _partition.category " +
            "FROM test_cat.db.field_order ORDER BY id")

        spark.sql("DROP TABLE test_cat.db.field_order")
      }
    }
  }

  test("partition evolution - dropped partition field preserved in _partition struct") {
    // Exercises the case CTTY raised in iceberg-rust PR #2668:
    // Java's Partitioning.buildPartitionProjectionType preserves the type of a
    // partition field that was dropped (Void in newer spec, real transform in older spec).
    // This test verifies iceberg-rust matches that behavior through Comet.
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        import org.apache.iceberg.catalog.TableIdentifier
        import org.apache.iceberg.spark.SparkCatalog

        val table = "test_cat.db.drop_part_field"
        try {
          // Spec 0: partitioned by (region, category)
          spark.sql(s"""
            CREATE TABLE $table (id INT, region STRING, category STRING, value DOUBLE)
            USING iceberg PARTITIONED BY (region, category)
          """)

          spark.sql(s"INSERT INTO $table VALUES (1, 'US', 'A', 10.0), (2, 'EU', 'B', 20.0)")

          // Evolve: drop 'category' from partition spec -> spec 1 marks category as Void
          val sparkCatalog = spark.sessionState.catalogManager
            .catalog("test_cat")
            .asInstanceOf[SparkCatalog]
          val iceTable = sparkCatalog
            .icebergCatalog()
            .loadTable(TableIdentifier.of("db", "drop_part_field"))
          iceTable.updateSpec().removeField("category").commit()

          // Insert data under spec 1 (only region partitioning)
          spark.sql(s"INSERT INTO $table VALUES (3, 'APAC', 'C', 30.0), (4, 'US', 'D', 40.0)")

          // _partition struct should still contain BOTH region and category fields.
          // Java preserves dropped partition fields in the unified type;
          // rows written under spec 1 have category=null in _partition.
          checkIcebergNativeScan(s"SELECT id, _partition FROM $table ORDER BY id")

          checkIcebergNativeScan(
            s"SELECT id, _partition.region, _partition.category FROM $table ORDER BY id")

          // Verify: spec-0 rows have category populated, spec-1 rows have category=null
          val result = spark
            .sql(s"SELECT id, _partition.category FROM $table ORDER BY id")
            .collect()
          assert(
            result(0).getString(1) == "A",
            "row 1 (spec 0) should have _partition.category=A")
          assert(
            result(1).getString(1) == "B",
            "row 2 (spec 0) should have _partition.category=B")
          assert(result(2).isNullAt(1), "row 3 (spec 1) should have null _partition.category")
          assert(result(3).isNullAt(1), "row 4 (spec 1) should have null _partition.category")
        } finally {
          spark.sql(s"DROP TABLE IF EXISTS $table PURGE")
        }
      }
    }
  }

  test("partition evolution - re-add dropped partition field") {
    // Further exercises the void-transform handling: drop a field then re-add it.
    // Java's unified type should contain the field once (not duplicated).
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        import org.apache.iceberg.catalog.TableIdentifier
        import org.apache.iceberg.spark.SparkCatalog

        val table = "test_cat.db.readd_part_field"
        try {
          // Spec 0: partitioned by (region)
          spark.sql(s"""
            CREATE TABLE $table (id INT, region STRING, value DOUBLE)
            USING iceberg PARTITIONED BY (region)
          """)

          spark.sql(s"INSERT INTO $table VALUES (1, 'US', 10.0)")

          val sparkCatalog = spark.sessionState.catalogManager
            .catalog("test_cat")
            .asInstanceOf[SparkCatalog]
          val iceTable = sparkCatalog
            .icebergCatalog()
            .loadTable(TableIdentifier.of("db", "readd_part_field"))

          // Spec 1: drop region
          iceTable.updateSpec().removeField("region").commit()
          spark.sql(s"INSERT INTO $table VALUES (2, 'EU', 20.0)")

          // Spec 2: re-add region (gets a new partition field_id but same source column)
          iceTable.refresh()
          iceTable.updateSpec().addField("region").commit()
          spark.sql(s"INSERT INTO $table VALUES (3, 'APAC', 30.0)")

          // All rows should be queryable with _partition
          checkIcebergNativeScan(s"SELECT id, _partition FROM $table ORDER BY id")

          checkIcebergNativeScan(s"SELECT id, _partition.region FROM $table ORDER BY id")
        } finally {
          spark.sql(s"DROP TABLE IF EXISTS $table PURGE")
        }
      }
    }
  }

  test("partition evolution - conflicting V1 spec field detected before native scan") {
    // Iceberg Java's own write path (e.g. updateSpec()) can never produce two specs that bind
    // the same partition field id to different source columns: TableMetadata.Builder always
    // reassigns fresh, non-conflicting field ids when a spec is added. Only V1 tables written by
    // a non-Java writer (or, as here, a hand-edited metadata.json) can have this defect --
    // exactly the case IcebergReflection.validateUnifiedPartitionType/CometScanRule's
    // unifiedPartitionTypeSupported guards against. Table *loading* does not validate this
    // (TableMetadataParser binds all non-default specs via UnboundPartitionSpec#bindUnchecked),
    // so the conflict only surfaces when something asks for the unified partition type.
    //
    // That "something" turns out to always be Spark itself, not just Comet: resolving
    // _partition's output type for any query that touches metadata columns on this table goes
    // through SparkTable.metadataColumns(), which eagerly calls the same
    // Partitioning.partitionType(table) and throws during analysis, before CometScanRule (which
    // runs during physical planning) ever sees the query. So there's no SQL query that
    // reaches CometScanRule's fallback for this case -- plain Spark can't analyze it either. This
    // test instead exercises IcebergReflection.validateUnifiedPartitionType directly, which is
    // the reflection call unifiedPartitionTypeSupported relies on to fall back safely in the
    // (currently unreached, but not guaranteed to stay that way across Iceberg versions) case
    // where analysis succeeds but the native scan's own merge would otherwise fail.
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.test_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.test_cat.type" -> "hadoop",
        "spark.sql.catalog.test_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        val table = "test_cat.db.conflicting_spec"
        try {
          spark.sql(s"""
            CREATE TABLE $table (id INT, region STRING, ts TIMESTAMP)
            USING iceberg PARTITIONED BY (region)
            TBLPROPERTIES ('format-version' = '1')
          """)
          spark.sql(s"INSERT INTO $table VALUES (1, 'US', TIMESTAMP '2024-01-01 00:00:00')")

          import org.apache.iceberg.catalog.TableIdentifier
          import org.apache.iceberg.spark.SparkCatalog

          val sparkCatalog = spark.sessionState.catalogManager
            .catalog("test_cat")
            .asInstanceOf[SparkCatalog]
          val iceTable = sparkCatalog
            .icebergCatalog()
            .loadTable(TableIdentifier.of("db", "conflicting_spec"))

          // Derive the metadata dir from the table's own reported location rather than
          // reconstructing the warehouse layout by hand, since location() may or may not carry a
          // "file:" URI scheme depending on the FileIO in use.
          val tableLocationUri = iceTable.location()
          val tableDir =
            if (tableLocationUri.contains(":")) new File(new java.net.URI(tableLocationUri))
            else new File(tableLocationUri)
          val metadataDir = new File(tableDir, "metadata")
          // Discover the current metadata version by listing files rather than trusting
          // version-hint.text: HadoopCatalog (unlike plain HadoopTables) does not always write
          // it, and Iceberg's own HadoopTableOperations falls back to a directory scan for the
          // same reason.
          val versionPattern = "^v(\\d+)\\.metadata\\.json$".r
          val currentVersion = metadataDir
            .listFiles()
            .flatMap(f => versionPattern.findFirstMatchIn(f.getName).map(_.group(1).toInt))
            .max
          val currentMetadataFile = new File(metadataDir, s"v$currentVersion.metadata.json")
          val currentMetadataJson =
            new String(java.nio.file.Files.readAllBytes(currentMetadataFile.toPath), UTF_8)

          val mapper = new com.fasterxml.jackson.databind.ObjectMapper()
          val root = mapper
            .readTree(currentMetadataJson)
            .asInstanceOf[com.fasterxml.jackson.databind.node.ObjectNode]
          val specs = root
            .get("partition-specs")
            .asInstanceOf[com.fasterxml.jackson.databind.node.ArrayNode]
          val spec0 = specs.get(0)
          val regionFieldId = spec0.get("fields").get(0).get("field-id").asInt()
          val idFieldId = root
            .get("schemas")
            .get(0)
            .get("fields")
            .elements()
            .asScala
            .find(_.get("name").asText() == "id")
            .get
            .get("id")
            .asInt()

          // New spec (id 1) reuses region's field id for a field bound to a *different* source
          // column ("id" instead of "region") -- exactly what Partitioning.partitionType()/
          // compute_unified_partition_type's equivalentIgnoringNames rejects.
          val conflictingSpec = mapper.createObjectNode()
          conflictingSpec.put("spec-id", 1)
          val conflictingFields = mapper.createArrayNode()
          val conflictingField = mapper.createObjectNode()
          conflictingField.put("source-id", idFieldId)
          conflictingField.put("field-id", regionFieldId)
          conflictingField.put("name", "id_as_region")
          conflictingField.put("transform", "identity")
          conflictingFields.add(conflictingField)
          conflictingSpec
            .set[com.fasterxml.jackson.databind.node.ObjectNode]("fields", conflictingFields)
          specs.add(conflictingSpec)

          // Round-trip through Iceberg's own parser before writing, so a malformed hand-edit
          // fails this test with a clear parse error rather than producing an unloadable table.
          val newMetadataJson = mapper.writeValueAsString(root)
          org.apache.iceberg.TableMetadataParser.fromJson(newMetadataJson)

          val newVersion = currentVersion + 1
          val newMetadataFile = new File(metadataDir, s"v$newVersion.metadata.json")
          java.nio.file.Files.write(newMetadataFile.toPath, newMetadataJson.getBytes(UTF_8))
          // Best-effort: some catalog configurations track the current version via this file;
          // others (see the directory-listing fallback above) don't require it.
          java.nio.file.Files.write(
            new File(metadataDir, "version-hint.text").toPath,
            newVersion.toString.getBytes(UTF_8))

          // Not testable end-to-end via a SQL query: resolving _partition's output type for
          // *any* query touching metadata columns on this table goes through Spark's own
          // SparkTable.metadataColumns() -> SparkMetadataColumns.partition() ->
          // Partitioning.partitionType(table), which throws this exact ValidationException
          // during analysis -- before CometScanRule (which runs during physical planning) ever
          // sees the query. So this exercises the same reflection call CometScanRule's
          // unifiedPartitionTypeSupported guards with, directly, against the conflicting table.
          iceTable.refresh()
          val reason = IcebergReflection.validateUnifiedPartitionType(iceTable)
          assert(
            reason.isDefined,
            "Expected a validation failure for conflicting partition specs")
          assert(
            reason.get.contains("Conflicting partition fields"),
            s"Expected a conflicting-partition-fields reason, got: ${reason.get}")
        } finally {
          spark.sql(s"DROP TABLE IF EXISTS $table PURGE")
        }
      }
    }
  }

  test("forward compatibility - read a table whose spec uses an unknown transform") {
    // Iceberg's forward-compatibility contract: a reader must be able to read a table partitioned
    // by a transform it does not know (one a newer writer produced). Iceberg Java parses such a
    // transform into an UnknownTransform whose toString is the original name, e.g. "zero", and
    // resolves its partition type as string -- so the field is NOT dropped from the spec and the
    // scan task carries a real partition value for it. Serializing that name verbatim makes
    // PartitionSpec deserialization fail in iceberg-rust, leaving the task holding partition values
    // with no spec, which FileScanTask validation rejects ("Non-empty FileScanTask partition
    // requires a partition spec") and the whole scan dies.
    // Upstream coverage is TestForwardCompatibility.testSparkCanReadUnknownTransform, which builds
    // the table through Iceberg's low-level manifest writers; here the same shape is reached by
    // writing an identity-partitioned table and then rewriting its spec's transform, which keeps
    // the test on APIs that are stable across the Iceberg versions Comet builds against.
    assume(icebergAvailable, "Iceberg not available in classpath")
    // Spark 4.1 validates a V2 relation's metadata columns on every read, which forces
    // SparkTable.metadataColumns() -> Partitioning.partitionType() and rejects an unknown transform
    // in the analyzer, with or without Comet. Upstream disabled its own copy of this test on 4.1 for
    // the same reason (SPARK-55626), so there is no read left to accelerate there.
    assume(
      !isSpark41Plus,
      "SPARK-55626: Spark 4.1+ cannot read a table with an unknown transform")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.fwd_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.fwd_cat.type" -> "hadoop",
        "spark.sql.catalog.fwd_cat.warehouse" -> warehouseDir.getAbsolutePath,
        // The rewrite below edits metadata behind the catalog's back, so don't let it serve the
        // pre-rewrite TableMetadata from cache.
        "spark.sql.catalog.fwd_cat.cache-enabled" -> "false",
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        val table = "fwd_cat.db.unknown_transform"
        try {
          spark.sql(s"""
            CREATE TABLE $table (id BIGINT, data STRING)
            USING iceberg PARTITIONED BY (id)
          """)
          spark.sql(s"""
            INSERT INTO $table
            VALUES (1, 'a'), (2, 'b'), (2, 'c'), (3, NULL)
          """)

          import org.apache.iceberg.catalog.TableIdentifier
          import org.apache.iceberg.spark.SparkCatalog

          val sparkCatalog = spark.sessionState.catalogManager
            .catalog("fwd_cat")
            .asInstanceOf[SparkCatalog]
          val iceTable = sparkCatalog
            .icebergCatalog()
            .loadTable(TableIdentifier.of("db", "unknown_transform"))

          val tableLocationUri = iceTable.location()
          val tableDir =
            if (tableLocationUri.contains(":")) new File(new java.net.URI(tableLocationUri))
            else new File(tableLocationUri)
          val metadataDir = new File(tableDir, "metadata")
          val versionPattern = "^v(\\d+)\\.metadata\\.json$".r
          val currentVersion = metadataDir
            .listFiles()
            .flatMap(f => versionPattern.findFirstMatchIn(f.getName).map(_.group(1).toInt))
            .max
          val currentMetadataFile = new File(metadataDir, s"v$currentVersion.metadata.json")
          val currentMetadataJson =
            new String(java.nio.file.Files.readAllBytes(currentMetadataFile.toPath), UTF_8)

          val mapper = new com.fasterxml.jackson.databind.ObjectMapper()
          val root = mapper
            .readTree(currentMetadataJson)
            .asInstanceOf[com.fasterxml.jackson.databind.node.ObjectNode]
          // Retarget the one spec the data was written under at a transform no Iceberg release
          // defines. The manifests keep the partition values the identity spec recorded, exactly as
          // upstream's fake-spec manifest does.
          val specFields = root
            .get("partition-specs")
            .asInstanceOf[com.fasterxml.jackson.databind.node.ArrayNode]
            .elements()
            .asScala
            .flatMap(_.get("fields").elements().asScala)
            .toSeq
          assert(specFields.size == 1, s"expected one partition field, got $specFields")
          specFields.foreach(
            _.asInstanceOf[com.fasterxml.jackson.databind.node.ObjectNode]
              .put("transform", "zero"))

          val newMetadataJson = mapper.writeValueAsString(root)
          // Round-trip through Iceberg's own parser so a malformed edit fails here rather than
          // producing an unloadable table, and so this test also pins that Iceberg still accepts an
          // unknown transform at load time (the premise of the whole scenario).
          val reparsed = org.apache.iceberg.TableMetadataParser.fromJson(newMetadataJson)
          assert(
            reparsed.spec().fields().get(0).transform().toString == "zero",
            "Iceberg no longer preserves an unknown transform's name")

          val newVersion = currentVersion + 1
          java.nio.file.Files.write(
            new File(metadataDir, s"v$newVersion.metadata.json").toPath,
            newMetadataJson.getBytes(UTF_8))
          java.nio.file.Files.write(
            new File(metadataDir, "version-hint.text").toPath,
            newVersion.toString.getBytes(UTF_8))

          // Read by path, with no projection on top, for the same reason upstream's test does:
          // resolving a Project's metadataOutput forces SparkTable.metadataColumns(), whose
          // _partition type comes from Partitioning.partitionType() -- which rejects an unknown
          // transform outright, in Spark's analyzer, with or without Comet. A bare relation scan is
          // therefore the whole of what any reader can do with such a table.
          checkIcebergNativeScan(spark.read.format("iceberg").load(tableDir.getAbsolutePath))
        } finally {
          spark.sql(s"DROP TABLE IF EXISTS $table PURGE")
        }
      }
    }
  }

  test("fall back to Spark when Iceberg reports an output ordering") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.sort_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.sort_cat.type" -> "hadoop",
        "spark.sql.catalog.sort_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        val table = "sort_cat.db.sorted_table"
        try {
          // Partition the table and give it a sort order. Iceberg only reports an output ordering
          // when the grouping key is non-empty (a partitioned table with preserve-data-grouping)
          // and the table has a sort order, so both are needed to exercise the real fallback path.
          spark.sql(s"""
            CREATE TABLE $table (
              id INT,
              category STRING
            ) USING iceberg
            PARTITIONED BY (category)
          """)
          // Set the sort order via the Java API; the SQL form (WRITE ORDERED BY) needs Iceberg's
          // SQL extensions, which the test session does not register.
          setIcebergSortOrderAsc(table, "id")

          // Write several files into the same partition so a sorted read needs a k-way merge.
          spark.sql(s"INSERT INTO $table VALUES (3, 'x'), (1, 'x')")
          spark.sql(s"INSERT INTO $table VALUES (4, 'x'), (2, 'x')")

          val query = s"SELECT * FROM $table ORDER BY id"

          // Baseline: the preserve-data-grouping and preserve-data-ordering configs are off, so
          // Iceberg reports no ordering and the native scan takes over.
          checkIcebergNativeScan(query)

          // The ordering-based fallback can only be exercised on Iceberg runtimes that actually
          // report an ordering (they ship SortOrderAnalyzer). Other releases do not, so skip
          // there rather than fail; the assert below still fires loudly on a capable runtime that
          // stops reporting the ordering.
          assume(
            icebergReportsOrdering,
            "Iceberg runtime does not report output ordering (no SortOrderAnalyzer)")

          // With k-way merge on, Iceberg reports an output ordering that this build cannot
          // preserve. Comet must stay on Spark, or a reported ordering is silently violated.
          withSQLConf(
            "spark.sql.iceberg.planning.preserve-data-grouping" -> "true",
            "spark.sql.iceberg.planning.preserve-data-ordering" -> "true") {

            // Confirm Iceberg actually reports the ordering first, so the test fails loudly rather
            // than going silently vacuous if a future Iceberg bump changes when ordering is
            // reported. (This planning step is Comet-disabled and does not execute the query.)
            var sparkPlan: SparkPlan = null
            withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
              sparkPlan = spark.sql(query).queryExecution.executedPlan
            }
            val orderedScans = collect(sparkPlan) {
              case b: BatchScanExec if b.ordering.exists(_.nonEmpty) => b
            }
            assert(
              orderedScans.nonEmpty,
              s"Expected Iceberg BatchScanExec to report an ordering. Plan:\n$sparkPlan")

            checkIcebergNativeScanFallback(query, "Iceberg reports an output ordering")
          }
        } finally {
          spark.sql(s"DROP TABLE IF EXISTS $table PURGE")
        }
      }
    }
  }

  test("stay native when Iceberg cannot report an ordering despite k-way merge configs") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.sort_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.sort_cat.type" -> "hadoop",
        "spark.sql.catalog.sort_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        val table = "sort_cat.db.unsorted_table"
        try {
          // Unpartitioned and no sort order, so Iceberg cannot report an ordering even with both
          // k-way merge configs on. The fallback keys off a reported ordering, not the configs,
          // so turning the configs on must not push a plain read onto Spark. Runs on every
          // profile since it needs no ordering.
          spark.sql(s"""
            CREATE TABLE $table (
              id INT,
              name STRING
            ) USING iceberg
          """)
          spark.sql(s"INSERT INTO $table VALUES (3, 'c'), (1, 'a')")
          spark.sql(s"INSERT INTO $table VALUES (4, 'd'), (2, 'b')")

          val query = s"SELECT * FROM $table ORDER BY id"

          withSQLConf(
            "spark.sql.iceberg.planning.preserve-data-grouping" -> "true",
            "spark.sql.iceberg.planning.preserve-data-ordering" -> "true") {
            checkIcebergNativeScan(query)
          }
        } finally {
          spark.sql(s"DROP TABLE IF EXISTS $table PURGE")
        }
      }
    }
  }

  test("CometScanRule falls back for an Iceberg scan that carries an ordering") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withTempIcebergDir { warehouseDir =>
      withSQLConf(
        "spark.sql.catalog.sort_cat" -> "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.sort_cat.type" -> "hadoop",
        "spark.sql.catalog.sort_cat.warehouse" -> warehouseDir.getAbsolutePath,
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "true") {

        val table = "sort_cat.db.ordered_scan_table"
        try {
          spark.sql(s"CREATE TABLE $table (id INT, name STRING) USING iceberg")
          spark.sql(s"INSERT INTO $table VALUES (3, 'c'), (1, 'a')")

          // Plan the query with Comet off, then give the Iceberg scan the ordering that a
          // reporting Iceberg runtime would attach. No Iceberg release reports one yet, so this is
          // the only way to reach the guard on every profile.
          var sparkPlan: SparkPlan = null
          withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
            sparkPlan =
              stripAQEPlan(spark.sql(s"SELECT * FROM $table").queryExecution.executedPlan)
          }
          val scan = collect(sparkPlan) { case b: BatchScanExec => b }.head

          // Apply the rule to the scan alone. BatchScanExec.equals ignores `ordering`, so
          // TreeNode.transform would treat the copy as unchanged and keep the original.
          def withOrdering(ordering: Option[Seq[SortOrder]]): SparkPlan =
            scan.copy(ordering = ordering)

          val ordered = Some(Seq(SortOrder(scan.output.head, Ascending)))

          // CometScanRule marks an accepted Iceberg scan as a CometBatchScanExec. CometExecRule
          // turns that into the native scan later. The unmodified scan and one with an empty
          // ordering are both accepted, so the assertion below is not passing for some unrelated
          // reason.
          for (ordering <- Seq(None, Some(Seq.empty[SortOrder]))) {
            val transformed = CometScanRule(spark).apply(withOrdering(ordering))
            assert(
              collect(transformed) { case s: CometBatchScanExec => s }.length == 1,
              s"Expected the scan to be accepted for ordering $ordering. Plan:\n$transformed")
          }

          val input = withOrdering(ordered)
          assert(
            collect(input) { case b: BatchScanExec => b.ordering }.head.exists(_.nonEmpty),
            s"Expected the copied scan to carry an ordering. Plan:\n$input")
          val transformed = CometScanRule(spark).apply(input)
          assert(
            collect(transformed) { case s: CometBatchScanExec => s }.isEmpty,
            s"Expected the ordered scan to stay on Spark. Plan:\n$transformed")
          assert(collect(transformed) { case b: BatchScanExec => b }.length == 1)
          val reasons = new ExtendedExplainInfo().getFallbackReasons(transformed)
          assert(
            reasons.exists(_.contains("Iceberg reports an output ordering")),
            s"Expected the ordering fallback reason but found: $reasons")
        } finally {
          spark.sql(s"DROP TABLE IF EXISTS $table PURGE")
        }
      }
    }
  }
}
