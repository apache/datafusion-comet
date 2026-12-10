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
import java.lang.Double.doubleToRawLongBits
import java.lang.Float.floatToRawIntBits
import java.lang.reflect.Modifier
import java.math.BigDecimal
import java.nio.file.{FileAlreadyExistsException, Files}
import java.sql.{Date, Timestamp}
import java.time.Instant
import java.util.concurrent.{ConcurrentHashMap, ConcurrentLinkedQueue, CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicReference

import scala.collection.mutable
import scala.concurrent.{Await, Future}
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import org.json4s.{DefaultFormats, Formats}
import org.json4s.jackson.JsonMethods.parse

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{Path => HadoopPath}
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.metadata.ParquetMetadata
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.spark.{CometListenerBusUtils, SparkConf, SparkException, SparkThrowable, Success, TaskContext}
import org.apache.spark.rdd.RDD
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.sql.CometTestBase
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, Cast}
import org.apache.spark.sql.catalyst.expressions.objects.AssertNotNull
import org.apache.spark.sql.comet.{CometCoalesceExec, CometExec, CometIcebergWriteExec, CometLocalTableScanExec, CometMergeRowsExec, CometNativeScanExec, CometSparkToColumnarExec, CometUnionExec, IcebergCommitExec, IcebergSchedulerTestProbe, IcebergWriteExec}
import org.apache.spark.sql.comet.execution.shuffle.{CometColumnarShuffle, CometNativeShuffle, CometShuffleExchangeExec}
import org.apache.spark.sql.connector.catalog.InMemoryTableCatalog
import org.apache.spark.sql.connector.write.{BatchWrite, DataWriterFactory, PhysicalWriteInfo, Write, WriterCommitMessage}
import org.apache.spark.sql.execution.{ColumnarToRowExec, ColumnarToRowTransition, LeafExecNode, LocalLimitExec, LocalTableScanExec, ProjectExec, RDDScanExec, SortExec, SparkPlan, UnionExec}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, AdaptiveSparkPlanHelper, AQEShuffleReadExec, ShuffleQueryStageExec}
import org.apache.spark.sql.execution.exchange.ShuffleExchangeLike
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.types.{BinaryType, DoubleType, IntegerType, StringType, StructField, StructType}

import org.apache.comet.CometSparkSessionExtensions.{isSpark41Plus, isSpark42Plus}
import org.apache.comet.iceberg.{IcebergReflection, IcebergWriteReportListener, PositionDeltaWrite}
import org.apache.comet.rules.CometExecRule
import org.apache.comet.serde.Unsupported
import org.apache.comet.serde.operator.CometIcebergNativeWrite

private case class WriteSnapshot(snapshotDelta: Long, plans: Seq[SparkPlan])

private case class ReportedWrite(
    writer: String,
    node: String,
    reasons: Seq[String],
    failed: Boolean)

class CometIcebergWriteActionSuite
    extends CometTestBase
    with AdaptiveSparkPlanHelper
    with CometIcebergTestBase {

  override protected def sparkConf: SparkConf = {
    super.sparkConf
      // The split plan with the native writer off: a table written outside `withNativeEnabled` is
      // the iceberg-java baseline that the native writer's output is compared against.
      .set(CometConf.COMET_ICEBERG_WRITE_SPLIT_OPERATOR_ENABLED.key, "true")
      .set(CometConf.COMET_ICEBERG_NATIVE_WRITE_ENABLED.key, "false")
      // local[N,M] sets task max failures to M; the retry test needs one retry, and
      // spark.task.maxFailures does not override this part of a local master URL.
      .setMaster("local[5,2]")
      .set(
        "spark.sql.extensions",
        "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
  }

  test("AppendData unpartitioned INSERT INTO routes through two-op") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withIcebergCatalog { _ =>
      createTable("append_unpart", partitionSpec = "")
      val snapshot = captureWrite("append_unpart") {
        spark.sql(
          "INSERT INTO cat.db.append_unpart VALUES " +
            "(1, 'us-east', 10.5), (2, 'us-west', 20.3), (3, 'eu', 30.7)")
      }
      assertExactlyOneCommit(snapshot)
      assertRows("append_unpart", expectedIds = Seq(1, 2, 3))
    }
  }

  Seq(
    "id INT NOT NULL, s STRUCT<a: INT, b: STRING>",
    "id INT NOT NULL, s STRUCT<a: INT NOT NULL, b: STRING>",
    "id INT, s STRUCT<a: INT, b: STRING> NOT NULL").zipWithIndex.foreach { case (schema, index) =>
    val adaptiveModes = if (index == 0) Seq(false, true) else Seq(false)
    adaptiveModes.foreach { adaptive =>
      test(s"native Iceberg writer: Spark validates nullable input $index, AQE=$adaptive") {
        assume(icebergAvailable)
        withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString) {
          withIcebergCatalog { _ =>
            withTempPath { path =>
              sql("SELECT 1 AS id, named_struct('a', 2, 'b', 'value') AS s").write.parquet(
                path.toString)
              val input = spark.read.parquet(path.toString)
              withTempView("required_write_source") {
                input.createOrReplaceTempView("required_write_source")
                Seq("", "PARTITIONED BY (bucket(4, id))").zipWithIndex.foreach {
                  case (partition, partIndex) =>
                    val table = s"required_input_${index}_${partIndex}_$adaptive"
                    val reference = s"${table}_jvm"
                    Seq(table, reference).foreach { name =>
                      sql(s"""CREATE TABLE cat.db.$name ($schema) USING iceberg $partition
                          |TBLPROPERTIES ('write.distribution-mode'='none')""".stripMargin)
                    }
                    def appendBoth(name: String): Unit = {
                      sql(s"INSERT INTO cat.db.$name SELECT * FROM required_write_source")
                      input.writeTo(s"cat.db.$name").append()
                    }
                    val snapshot = withNativeEnabled {
                      captureWrite(table) {
                        withSQLConf("spark.sql.adaptive.forceApply" -> adaptive.toString) {
                          appendBoth(table)
                        }
                      }
                    }
                    assert(snapshot.snapshotDelta == 2)
                    assertSparkRequiredWrite(snapshot.plans)
                    assertRequiredWriteAdaptivePlan(snapshot.plans, adaptive)
                    assert(
                      snapshot.plans.count(p =>
                        collectWithSubqueries(p) { case w: CometIcebergWriteExec =>
                          w
                        }.nonEmpty) == 2,
                      snapshot.plans.mkString("\n"))
                    withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
                      appendBoth(reference)
                    }
                    checkAnswer(
                      sql(s"SELECT * FROM cat.db.$table"),
                      sql(s"SELECT * FROM cat.db.$reference"))
                }
              }
            }
          }
        }
      }
    }
  }

  Seq(false, true).foreach { adaptive =>
    test(s"native Iceberg writer: required input keeps the default shuffle, AQE=$adaptive") {
      assume(icebergAvailable)
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString) {
        withIcebergCatalog { _ =>
          withTempPath { path =>
            sql("SELECT 1 AS id UNION ALL SELECT 2").write.parquet(path.toString)
            // Fanout isolates the Arrow-input guard from the clustered writer's
            // materialization requirement.
            val modes = if (adaptive) Seq("default") else Seq("default", "fanout")
            modes.foreach { mode =>
              val table = s"required_shuffle_${mode}_$adaptive"
              sql(s"""CREATE TABLE cat.db.$table (id INT NOT NULL)
                |USING iceberg PARTITIONED BY (bucket(4, id))""".stripMargin)
              val snapshot = withNativeEnabled {
                captureWrite(table) {
                  val writer = spark.read.parquet(path.toString).writeTo(s"cat.db.$table")
                  val configured = if (mode == "fanout") {
                    writer.option("fanout-enabled", "true")
                  } else {
                    writer
                  }
                  configured.append()
                }
              }
              assert(snapshot.snapshotDelta == 1)
              assertSparkRequiredWrite(snapshot.plans, requireBridge = false)
              assertRequiredWriteAdaptivePlan(snapshot.plans, adaptive)
              val writers =
                snapshot.plans.flatMap(p => collect(p) { case w: CometIcebergWriteExec => w })
              writers.foreach { writer =>
                assert(
                  find(writer.child)(_.isInstanceOf[CometShuffleExchangeExec]).nonEmpty,
                  s"Expected Arrow batches from Comet shuffle ($mode):\n$writer")
                val redundantBridge = find(writer.child) {
                  case bridge: CometSparkToColumnarExec =>
                    find(bridge.child)(_.isInstanceOf[CometShuffleExchangeExec]).nonEmpty
                  case _ => false
                }
                assert(
                  redundantBridge.isEmpty,
                  s"Unexpected Spark-to-Arrow conversion after the Comet shuffle ($mode):\n$writer")
              }
              checkAnswer(sql(s"SELECT * FROM cat.db.$table"), Seq(Row(1), Row(2)))
            }
          }
        }
      }
    }
  }

  test("native Iceberg writer: required input keeps writer fallback reasons") {
    assume(icebergAvailable)
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      EXTENDED_EXPLAIN_PROVIDERS_KEY -> "org.apache.comet.ExtendedExplainInfo") {
      withIcebergCatalog { _ =>
        withTempPath { path =>
          sql("SELECT 1 AS id").write.parquet(path.toString)
          withTempView("required_fallback_source") {
            val input = spark.read.parquet(path.toString)
            assert(input.schema("id").nullable)
            input.createOrReplaceTempView("required_fallback_source")
            val table = "required_fallback"
            sql(s"""CREATE TABLE cat.db.$table (id INT NOT NULL) USING iceberg
              |TBLPROPERTIES ('write.distribution-mode'='none',
              |'write.parquet.row-group-check-min-record-count'='500')""".stripMargin)
            val insert = s"INSERT INTO cat.db.$table SELECT * FROM required_fallback_source"
            withNativeEnabled {
              val reason = "write.parquet.row-group-check-min-record-count=500"
              // Spark 3.5 does not invoke extended explain providers unless it is backported.
              if (supportsExtendedExplainInfo(input.queryExecution)) {
                val explained = sql(s"EXPLAIN EXTENDED $insert").collect().mkString("\n")
                assert(explained.contains(reason), explained)
              }
              val snapshot = captureWrite(table)(sql(insert))
              assertExactlyOneCommit(snapshot)
              val writers = snapshot.plans.flatMap(p =>
                collectWithSubqueries(p) { case w: IcebergWriteExec => w })
              assert(writers.nonEmpty && writers.forall(hasRequiredProjection))
              assert(snapshot.plans.forall(p =>
                collectWithSubqueries(p) { case w: CometIcebergWriteExec => w }.isEmpty))
              assert(
                snapshot.plans.exists(p =>
                  new ExtendedExplainInfo().generateExtendedInfo(p).contains(reason)),
                snapshot.plans.mkString("\n"))

              // Removing only the declined setting must enable the same projection's bridge.
              sql(s"ALTER TABLE cat.db.$table UNSET TBLPROPERTIES " +
                "('write.parquet.row-group-check-min-record-count')")
              val native = captureWrite(table)(sql(insert))
              assert(native.snapshotDelta == 1)
              assertSparkRequiredWrite(native.plans)
            }
            checkAnswer(sql(s"SELECT * FROM cat.db.$table"), Seq(Row(1), Row(1)))
          }
        }
      }
    }
  }

  Seq(false, true).foreach { sorted =>
    test(s"native Iceberg writer: required input with array and map, sorted=$sorted") {
      assume(icebergAvailable)
      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        CometConf.COMET_BATCH_SIZE.key -> "3") {
        withIcebergCatalog { _ =>
          withTempPath { path =>
            spark
              .range(16)
              .coalesce(1)
              .selectExpr(
                "CAST(id AS INT) AS id",
                "CAST(id % 4 AS STRING) AS region",
                "array(CAST(id AS INT), CAST(NULL AS INT)) AS items",
                "map('value', IF(id % 2 = 0, CAST(id AS INT), CAST(NULL AS INT))) AS attrs",
                "array(named_struct('v', CAST(id AS INT)), " +
                  "CAST(NULL AS STRUCT<v: INT>), named_struct('v', CAST(NULL AS INT))) " +
                  "AS struct_items",
                "array(array(CAST(id AS INT), CAST(NULL AS INT)), " +
                  "CAST(array() AS ARRAY<INT>), CAST(NULL AS ARRAY<INT>)) AS nested_items",
                "map('present', named_struct('v', CAST(id AS INT)), " +
                  "'null_struct', CAST(NULL AS STRUCT<v: INT>), " +
                  "'null_field', named_struct('v', CAST(NULL AS INT))) AS struct_values",
                "map('present', array(CAST(id AS INT), CAST(NULL AS INT)), " +
                  "'empty', CAST(array() AS ARRAY<INT>), " +
                  "'null_array', CAST(NULL AS ARRAY<INT>)) AS array_values")
              .write
              .parquet(path.toString)
            val partition = if (sorted) "PARTITIONED BY (region)" else ""
            val nativeTable = s"required_complex_$sorted"
            val reference = s"${nativeTable}_jvm"
            Seq(nativeTable, reference).foreach { table =>
              sql(s"""CREATE TABLE cat.db.$table
                |(id INT NOT NULL, region STRING, items ARRAY<INT>, attrs MAP<STRING, INT>,
                |struct_items ARRAY<STRUCT<v: INT>>, nested_items ARRAY<ARRAY<INT>>,
                |struct_values MAP<STRING, STRUCT<v: INT>>, array_values MAP<STRING, ARRAY<INT>>)
                |USING iceberg $partition TBLPROPERTIES
                |('write.distribution-mode'='none', 'write.spark.fanout.enabled'='false')
                |""".stripMargin)
              if (sorted) sql(s"ALTER TABLE cat.db.$table WRITE ORDERED BY id")
            }
            val input = spark.read.parquet(path.toString)
            assert(input.schema.fields.forall(_.nullable))
            val snapshot = withNativeEnabled {
              captureWrite(nativeTable) {
                input
                  .writeTo(s"cat.db.$nativeTable")
                  .option("distribution-mode", "none")
                  .append()
              }
            }
            assert(snapshot.snapshotDelta == 1)
            assertSparkRequiredWrite(snapshot.plans)
            assert(snapshot.plans.forall(p =>
              collectWithSubqueries(p) { case e: ShuffleExchangeLike => e }.isEmpty))
            if (sorted) {
              val writers = snapshot.plans.flatMap(p =>
                collectWithSubqueries(p) { case w: CometIcebergWriteExec => w })
              assert(writers.forall(w =>
                collectWithSubqueries(w) {
                  case bridge: CometSparkToColumnarExec if collectWithSubqueries(bridge.child) {
                        case sort: SortExec if hasRequiredProjection(sort.child) => sort
                      }.nonEmpty =>
                    bridge
                }.nonEmpty))
            }
            withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
              input.writeTo(s"cat.db.$reference").option("distribution-mode", "none").append()
              checkAnswer(sql(s"SELECT * FROM cat.db.$nativeTable"), input)
              checkAnswer(
                sql(s"SELECT * FROM cat.db.$nativeTable"),
                sql(s"SELECT * FROM cat.db.$reference"))
            }
          }
        }
      }
    }
  }

  Seq(
    (
      "child NULL before division by zero",
      "SELECT CAST(NULL AS BIGINT) AS den UNION ALL SELECT 0L",
      "id BIGINT NOT NULL",
      Seq("10L DIV den AS id")),
    (
      "earlier field before later division by zero",
      "SELECT CAST(NULL AS BIGINT) AS a, 0L AS den",
      "a BIGINT NOT NULL, b BIGINT NOT NULL",
      Seq("a", "10L DIV den AS b"))).zipWithIndex.foreach {
    case ((description, source, schema, projection), index) =>
      test(s"native Iceberg writer: Spark preserves $description") {
        assume(icebergAvailable)
        withSQLConf(
          SQLConf.ANSI_ENABLED.key -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
          withIcebergCatalog { _ =>
            withTempPath { path =>
              sql(source).coalesce(1).write.parquet(path.toString)
              val nativeTable = s"required_error_native_$index"
              val jvmTable = s"required_error_jvm_$index"
              Seq(nativeTable, jvmTable).foreach { table =>
                sql(s"""CREATE TABLE cat.db.$table ($schema) USING iceberg
                  |TBLPROPERTIES ('write.distribution-mode'='none')""".stripMargin)
              }
              val (nativeError, jvmError) =
                failedWrites(nativeTable, jvmTable, checkSparkAssertions = true) { table =>
                  withSQLConf(CometConf.COMET_ENABLED.key -> (table == nativeTable).toString) {
                    spark.read
                      .parquet(path.toString)
                      .selectExpr(projection: _*)
                      .writeTo(s"cat.db.$table")
                      .append()
                  }
                }
              assertSameWriteError(requiredFieldError(nativeError), requiredFieldError(jvmError))
              Seq(nativeTable, jvmTable).foreach(assertEmptyWriteAborted)
            }
          }
        }
      }
  }

  test("native Iceberg writer: clustered input error precedes a later null") {
    assume(icebergAvailable)
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      CometConf.COMET_BATCH_SIZE.key -> "8") {
      withIcebergCatalog { _ =>
        withTempPath { path =>
          val expectedRows = Seq(Row(1, 0), Row(2, 1), Row(3, 0), Row(null, 2))
          val schema = StructType(
            Seq(
              StructField("id", IntegerType, nullable = true),
              StructField("p", IntegerType, nullable = false)))
          withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
            spark
              .createDataFrame(spark.sparkContext.parallelize(expectedRows, 1), schema)
              .write
              .parquet(path.toString)
          }
          val rows = spark.read.parquet(path.toString)
          withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
            assert(rows.collect().toSeq == expectedRows)
          }
          val candidate = "required_unclustered_native"
          val reference = "required_unclustered_jvm"
          val control = "required_unclustered_control"
          Seq(candidate, reference, control).foreach { table =>
            sql(s"""CREATE TABLE cat.db.$table (id INT NOT NULL, p INT)
              |USING iceberg PARTITIONED BY (p)""".stripMargin)
          }
          val successful = withNativeEnabled {
            captureWrite(control)(appendUnclustered(control, rows.where("id <= 2")))
          }
          assert(successful.snapshotDelta == 1)
          checkAnswer(sql(s"SELECT * FROM cat.db.$control"), expectedRows.take(2))

          // Row three revisits a closed partition before row four evaluates AssertNotNull.
          // Capture failures as in failedWrites, but the safe route here is the JVM writer.
          var candidateFailure: Throwable = null
          val candidatePlans = withNativeEnabled {
            capturePlans(spark, includeFailures = true) {
              candidateFailure = intercept[Exception](appendUnclustered(candidate, rows))
            }
          }
          var referenceFailure: Throwable = null
          var referencePlans: Seq[SparkPlan] = Seq.empty
          withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
            referencePlans = capturePlans(spark, includeFailures = true) {
              referenceFailure = intercept[Exception](appendUnclustered(reference, rows))
            }
          }
          val plans = candidatePlans ++ referencePlans
          plans.foreach(assertColumnarContract)
          assert(
            plans.forall(p =>
              collectWithSubqueries(p) {
                case s: SortExec => s
                case e: ShuffleExchangeLike => e
              }.isEmpty),
            plans.mkString("\n"))
          assert(referencePlans.exists(hasRequiredProjection), referencePlans.mkString("\n"))
          Seq(candidate, reference).foreach(assertEmptyWriteAborted)
          val expected = clusteredWriterError(referenceFailure)
          assert(expected._2.startsWith(
            "Incoming records violate the writer assumption that records are clustered by spec"))
          val actual = withClue(s"Candidate plans:\n${candidatePlans.mkString("\n")}\n") {
            clusteredWriterError(candidateFailure)
          }
          assert(actual._1 == expected._1, s"candidate $actual != jvm $expected")
          assertSameWriteError(
            causeChain(candidateFailure)(actual._1),
            causeChain(referenceFailure)(expected._1))
          val _ = assertJvmRequiredWrite(candidatePlans)
        }
      }
    }
  }

  Seq(false, true).foreach { adaptive =>
    test(s"native Iceberg writer: Spark assertion aborts after a valid prefix, AQE=$adaptive") {
      assume(icebergAvailable)
      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString,
        CometConf.COMET_BATCH_SIZE.key -> "16") {
        withIcebergCatalog { _ =>
          withTempPath { path =>
            // Cross the writer's 1,000-row file-size check before the assertion fails.
            spark
              .range(0, 2048, 1, 1)
              .selectExpr("id AS a", "IF(id=2047, CAST(NULL AS BIGINT), id) AS b")
              .write
              .parquet(path.toString)
            val tables = Seq(s"prefix_native_$adaptive", s"prefix_jvm_$adaptive")
            tables.foreach { table =>
              sql(s"""CREATE TABLE cat.db.$table (a BIGINT NOT NULL, b BIGINT NOT NULL)
                |USING iceberg TBLPROPERTIES
                |('write.distribution-mode'='none', 'write.target-file-size-bytes'='1',
                |'write.parquet.page-row-limit'='1000')""".stripMargin)
              sql(s"INSERT INTO cat.db.$table VALUES (-1L, -1L)")
            }
            val snapshots = tables.map(table => table -> countSnapshots(table)).toMap
            val committed = tables.map { table =>
              val root = dataDir(table).toPath
              val files = IcebergTestFiles.regularFiles(root)
              assert(files.nonEmpty, "seed write did not create a data file")
              table -> files
                .map(file => file -> Files.readAllBytes(root.resolve(file)).toSeq)
                .toMap
            }.toMap
            def referencedFiles(table: String): Set[String] =
              sql(s"SELECT file_path FROM cat.db.$table.files")
                .collect()
                .map(_.getString(0))
                .toSet
            val references = tables.map(table => table -> referencedFiles(table)).toMap
            val (nativeError, jvmError) =
              failedWrites(
                tables.head,
                tables.last,
                checkSparkAssertions = true,
                requireAdaptive = adaptive) { table =>
                val cometEnabled = table == tables.head
                withSQLConf(
                  CometConf.COMET_ENABLED.key -> cometEnabled.toString,
                  "spark.sql.adaptive.forceApply" -> (adaptive && cometEnabled).toString) {
                  val location = dataDir(table).getAbsolutePath
                  val existing = committed(table).keySet
                  spark.udf.register(
                    "verify_required_write_prefix",
                    (value: java.lang.Long) => {
                      if (value == null) {
                        val created = IcebergTestFiles.parquetFiles(new File(location).toPath) --
                          existing
                        // Java opens the next physical file lazily; verify a completed footer.
                        val finalized = created.exists { file =>
                          try {
                            val reader = ParquetFileReader.open(
                              HadoopInputFile.fromPath(
                                new HadoopPath(new File(location, file).toURI),
                                new Configuration()))
                            try reader.getFooter.getBlocks.asScala.exists(_.getRowCount > 0)
                            finally reader.close()
                          } catch {
                            case NonFatal(_) => false // The current file may still be open.
                          }
                        }
                        require(finalized, s"no finalized prefix before assertion: $created")
                      }
                      value
                    })
                  spark.read
                    .parquet(path.toString)
                    .selectExpr("a", "verify_required_write_prefix(b) AS b")
                    .writeTo(s"cat.db.$table")
                    .append()
                }
              }
            assertSameWriteError(requiredFieldError(nativeError), requiredFieldError(jvmError))
            tables.foreach { table =>
              assert(countSnapshots(table) == snapshots(table))
              val root = dataDir(table).toPath
              assert(IcebergTestFiles.regularFiles(root) == committed(table).keySet)
              assert(referencedFiles(table) == references(table))
              committed(table).foreach { case (file, bytes) =>
                assert(Files.readAllBytes(root.resolve(file)).toSeq == bytes)
              }
              withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
                checkAnswer(sql(s"SELECT * FROM cat.db.$table"), Seq(Row(-1L, -1L)))
              }
            }
          }
        }
      }
    }
  }

  Seq(false, true).foreach { adaptive =>
    test(s"native Iceberg writer: Spark validates only the limited input, AQE=$adaptive") {
      assume(icebergAvailable)
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString) {
        withIcebergCatalog { _ =>
          withTempPath { path =>
            sql("SELECT 1 AS id UNION ALL SELECT CAST(NULL AS INT)")
              .coalesce(1)
              .write
              .parquet(path.toString)
            val tableName = s"assert_limited_input_$adaptive"
            sql(s"CREATE TABLE cat.db.$tableName (id INT NOT NULL) USING iceberg")
            val snapshot = withNativeEnabled {
              captureWrite(tableName) {
                spark.read.parquet(path.toString).limit(1).writeTo(s"cat.db.$tableName").append()
              }
            }
            assert(snapshot.snapshotDelta == 1)
            assertSparkRequiredWrite(snapshot.plans, requireBridge = false)
            assertRequiredWriteAdaptivePlan(snapshot.plans, adaptive)
            val writers = snapshot.plans.flatMap(p =>
              collectWithSubqueries(p) { case w: CometIcebergWriteExec => w })
            assert(writers.forall(w =>
              collectWithSubqueries(w) {
                case exchange: CometShuffleExchangeExec
                    if exchange.nodeName == "CometColumnarExchange" &&
                      collectWithSubqueries(exchange.child) {
                        case limit: LocalLimitExec if hasRequiredProjection(limit.child) => limit
                      }.nonEmpty =>
                  exchange
              }.nonEmpty))
            checkAnswer(sql(s"SELECT * FROM cat.db.$tableName"), Seq(Row(1)))
          }
        }
      }
    }
  }

  Seq(false, true).foreach { adaptive =>
    test(
      s"native Iceberg writer: Arrow bridge respects a single-partition limit, AQE=$adaptive") {
      assume(icebergAvailable)
      withSessionConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> Some(adaptive.toString),
        CometConf.COMET_CONVERT_FROM_RDD_ENABLED.key -> Some("true")) {
        withIcebergCatalog { _ =>
          val table = s"required_rdd_limit_$adaptive"
          sql(s"""CREATE TABLE cat.db.$table (id INT NOT NULL) USING iceberg
            |TBLPROPERTIES ('write.distribution-mode'='none')""".stripMargin)
          val schema = StructType(Seq(StructField("id", IntegerType, nullable = true)))
          val input =
            spark.createDataFrame(
              spark.sparkContext.parallelize(Seq(Row(1), Row(null)), 1),
              schema)
          val snapshot = withNativeEnabled {
            captureWrite(table) {
              input.coalesce(1).limit(1).writeTo(s"cat.db.$table").append()
            }
          }
          assert(snapshot.snapshotDelta == 1)
          assertSparkRequiredWrite(snapshot.plans)
          assertRequiredWriteAdaptivePlan(snapshot.plans, adaptive)
          assert(snapshot.plans.forall(p =>
            collectWithSubqueries(p) { case e: ShuffleExchangeLike => e }.isEmpty))
          val writers = snapshot.plans.flatMap(p =>
            collectWithSubqueries(p) { case w: CometIcebergWriteExec => w })
          assert(writers.forall(w =>
            collectWithSubqueries(w) {
              case bridge: CometSparkToColumnarExec if collectWithSubqueries(bridge.child) {
                    case limit: LocalLimitExec if hasRequiredProjection(limit.child) => limit
                  }.nonEmpty =>
                bridge
            }.nonEmpty))
          checkAnswer(sql(s"SELECT * FROM cat.db.$table"), Seq(Row(1)))
        }
      }
    }
  }

  for (source <- Seq("local", "rdd"); enabled <- Seq(false, true)) {
    test(s"required-field bridge respects source opt-in: $source enabled=$enabled") {
      assume(icebergAvailable)
      withIcebergCatalog { _ =>
        val schema = new StructType().add("id", IntegerType, nullable = true)
        val rows = Seq(Row(1), Row(2))
        val input = if (source == "local") {
          spark.createDataFrame(rows.asJava, schema)
        } else {
          spark.createDataFrame(spark.sparkContext.parallelize(rows, 1), schema)
        }
        val table = s"bridge_source_${source}_$enabled"
        sql(s"""CREATE TABLE cat.db.$table (id INT NOT NULL) USING iceberg
          |TBLPROPERTIES ('write.distribution-mode'='none')""".stripMargin)
        val settings = Seq(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> Some("false"),
          SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
            Some("org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation"),
          CometConf.COMET_SPARK_TO_ARROW_ENABLED.key -> Some("false"),
          CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> Some(
            (source == "local" && enabled).toString),
          CometConf.COMET_CONVERT_FROM_RDD_ENABLED.key -> Some(
            (source == "rdd" && enabled).toString),
          CometConf.COMET_ICEBERG_NATIVE_WRITE_ENABLED.key -> Some("true"))
        val snapshot = withSessionConf(settings: _*) {
          settings.foreach { case (key, value) =>
            assert(spark.sessionState.conf.getConfString(key) == value.get, key)
          }
          captureWrite(table)(input.writeTo(s"cat.db.$table").append())
        }
        assert(snapshot.snapshotDelta == 1)
        if (enabled) {
          assertSparkRequiredWrite(snapshot.plans)
          val writers =
            snapshot.plans.flatMap(p => collect(p) { case w: CometIcebergWriteExec => w })
          assert(
            writers.forall(w =>
              find(w.child) { plan =>
                if (source == "local") plan.isInstanceOf[CometLocalTableScanExec]
                else plan.isInstanceOf[RDDScanExec]
              }.nonEmpty),
            snapshot.plans)
        } else {
          val writers = assertJvmRequiredWrite(
            snapshot.plans,
            "Expected the JVM writer with source conversion disabled. ")
          writers.foreach { writer =>
            def matchesSource(plan: SparkPlan): Boolean =
              if (source == "local") plan.isInstanceOf[LocalTableScanExec]
              else plan.isInstanceOf[RDDScanExec]
            assert(find(writer.child)(matchesSource).nonEmpty, writer)
            assert(find(writer.child)(_.isInstanceOf[CometSparkToColumnarExec]).isEmpty, writer)
          }
          assertWriteFallback(
            snapshot.plans,
            "row conversion requires input from Comet operators")
        }
        checkAnswer(sql(s"SELECT * FROM cat.db.$table"), rows)
      }
    }
  }

  for (shuffleConversion <- Seq(false, true)) {
    test(
      s"required-field bridge with RDD conversion off and shuffle conversion=$shuffleConversion") {
      assume(icebergAvailable)
      withIcebergCatalog { _ =>
        val rows = Seq(Row(1), Row(2))
        val schema = new StructType().add("id", IntegerType, nullable = true)
        val rdd = spark.createDataFrame(spark.sparkContext.parallelize(rows, 1), schema)
        val input = rdd.repartition(2, rdd("id"))
        val table = s"bridge_rdd_shuffle_$shuffleConversion"
        val reference = s"${table}_jvm"
        Seq(table, reference).foreach { name =>
          sql(s"""CREATE TABLE cat.db.$name (id INT NOT NULL) USING iceberg
            |TBLPROPERTIES ('write.distribution-mode'='none')""".stripMargin)
        }
        val settings = Seq(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> Some("false"),
          CometConf.COMET_SPARK_TO_ARROW_ENABLED.key -> Some("false"),
          CometConf.COMET_CONVERT_FROM_RDD_ENABLED.key -> Some("false"),
          CometConf.COMET_SHUFFLE_MODE.key -> Some("jvm"),
          CometConf.COMET_SHUFFLE_REVERT_REDUNDANT_COLUMNAR_ENABLED.key -> Some("false"),
          CometConf.COMET_SHUFFLE_CONVERT_FROM_SPARK_PLAN_ENABLED.key ->
            Some(shuffleConversion.toString),
          CometConf.COMET_ICEBERG_NATIVE_WRITE_ENABLED.key -> Some("true"))
        val snapshot = withSessionConf(settings: _*) {
          settings.foreach { case (key, value) =>
            assert(spark.sessionState.conf.getConfString(key) == value.get, key)
          }
          captureWrite(table)(input.writeTo(s"cat.db.$table").append())
        }
        assert(snapshot.snapshotDelta == 1)
        def matchesShuffle(plan: SparkPlan): Boolean = plan match {
          case shuffle: CometShuffleExchangeExec =>
            shuffleConversion && shuffle.shuffleType == CometColumnarShuffle &&
            find(shuffle.child)(_.isInstanceOf[RDDScanExec]).nonEmpty
          case shuffle: ShuffleExchangeLike =>
            !shuffleConversion && find(shuffle)(_.isInstanceOf[RDDScanExec]).nonEmpty
          case _ => false
        }
        def hasRequiredShuffle(plan: SparkPlan): Boolean = find(plan) {
          case p: ProjectExec if isRequiredProjection(p) =>
            find(p.child)(matchesShuffle).nonEmpty
          case _ => false
        }.nonEmpty
        if (shuffleConversion) {
          assertSparkRequiredWrite(
            snapshot.plans,
            writerClue = "Expected a Comet writer over the independently enabled JVM shuffle. ")
          val writers =
            snapshot.plans.flatMap(p => collect(p) { case w: CometIcebergWriteExec => w })
          assert(
            writers.forall(w =>
              find(w.child) {
                case bridge: CometSparkToColumnarExec => hasRequiredShuffle(bridge.child)
                case _ => false
              }.nonEmpty),
            snapshot.plans)
        } else {
          val writers = assertJvmRequiredWrite(snapshot.plans)
          writers.foreach { writer =>
            assert(hasRequiredShuffle(writer.child), writer)
            assert(
              find(writer.child) {
                case _: CometShuffleExchangeExec | _: CometSparkToColumnarExec => true
                case _ => false
              }.isEmpty,
              writer)
          }
          assertWriteFallback(
            snapshot.plans,
            "row conversion requires input from Comet operators")
        }
        withSessionConf(CometConf.COMET_ENABLED.key -> Some("false")) {
          input.writeTo(s"cat.db.$reference").append()
          checkAnswer(
            sql(s"SELECT * FROM cat.db.$table"),
            sql(s"SELECT * FROM cat.db.$reference"))
        }
        info(
          s"RDD conversion disabled, shuffle conversion=$shuffleConversion write plan:" +
            s"\n${snapshot.plans.mkString("\n")}")
      }
    }
  }

  private val pushProjectionThroughUnion =
    "org.apache.spark.sql.catalyst.optimizer.PushProjectionThroughUnion"

  Seq(
    "coalesce",
    "union",
    "native shuffle",
    "JVM shuffle",
    "JVM shuffle of RDD strings",
    "adaptive shuffle",
    "adaptive rule probe").foreach { producer =>
    test(s"required-field bridge with $producer input") {
      assume(icebergAvailable)
      withIcebergCatalog { _ =>
        withTempPath { path =>
          lazy val parquet = {
            sql("SELECT 1 AS id, '東京' AS value UNION ALL SELECT 2, 'é'").write.parquet(
              path.toString)
            spark.read.parquet(path.toString)
          }
          val jvmRddShuffle = producer == "JVM shuffle of RDD strings"
          val rddShuffle = producer == "native shuffle" || jvmRddShuffle
          val input = producer match {
            case "coalesce" => parquet.coalesce(1)
            case "union" => parquet.union(parquet)
            case _ if rddShuffle =>
              val schema = new StructType()
                .add("id", IntegerType, nullable = true)
                .add("value", StringType, nullable = true)
              val rows = spark.sparkContext.parallelize(Seq(Row(1, "東京"), Row(2, "é")), 2)
              val rdd = spark.createDataFrame(rows, schema)
              rdd.repartition(2, rdd("id"))
            case _ => parquet.repartition(2, parquet("id"))
          }
          val suffix = producer.toLowerCase(java.util.Locale.ROOT).replace(' ', '_')
          val table = s"bridge_producer_$suffix"
          val reference = s"${table}_jvm"
          Seq(table, reference).foreach { name =>
            sql(s"""CREATE TABLE cat.db.$name (id INT NOT NULL, value STRING) USING iceberg
                |TBLPROPERTIES ('write.distribution-mode'='none')""".stripMargin)
          }
          val ruleProbe = producer == "adaptive rule probe"
          val adaptive = producer == "adaptive shuffle" || ruleProbe
          val mode = if (producer == "JVM shuffle" || jvmRddShuffle) "jvm" else "native"
          val producerSettings = producer match {
            case "union" =>
              Seq(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> Some(pushProjectionThroughUnion))
            case _ if rddShuffle =>
              Seq(CometConf.COMET_CONVERT_FROM_SHUFFLE_INPUT_ENABLED.key -> Some("false"))
            case _ => Seq.empty
          }
          val settings = Seq(
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> Some(adaptive.toString),
            CometConf.COMET_SHUFFLE_MODE.key -> Some(mode),
            CometConf.COMET_CONVERT_FROM_RDD_ENABLED.key -> Some(rddShuffle.toString),
            CometConf.COMET_SPARK_TO_ARROW_ENABLED.key -> Some("false"),
            CometConf.COMET_ICEBERG_NATIVE_WRITE_ENABLED.key -> Some((!ruleProbe).toString)) ++
            producerSettings
          val snapshot = withSessionConf(settings: _*) {
            captureWrite(table)(input.writeTo(s"cat.db.$table").append())
          }
          assert(snapshot.snapshotDelta == 1)
          withSessionConf(CometConf.COMET_ENABLED.key -> Some("false")) {
            input.writeTo(s"cat.db.$reference").append()
            val rows = spark.table(s"cat.db.$reference").collect().toSeq
            checkAnswer(spark.table(s"cat.db.$table"), rows)
            if (rddShuffle) {
              assert(rows.size == 2, rows)
              info(
                s"Spark read $rows, snapshots=${snapshot.snapshotDelta}\n${snapshot.plans.mkString("\n")}")
            }
          }
          def matchesProducer(plan: SparkPlan): Boolean = (producer, plan) match {
            case ("coalesce", _) => plan.isInstanceOf[CometCoalesceExec]
            case ("union", _) => plan.isInstanceOf[CometUnionExec]
            case (_, shuffle: CometShuffleExchangeExec) =>
              val shuffleType = if (mode == "jvm") CometColumnarShuffle else CometNativeShuffle
              shuffle.shuffleType == shuffleType && (!rddShuffle || find(shuffle.child) {
                case b: CometSparkToColumnarExec =>
                  find(b.child)(_.isInstanceOf[RDDScanExec]).nonEmpty
                case _ => false
              }.nonEmpty)
            case _ => false
          }
          def matchesStage(plan: SparkPlan): Boolean = plan match {
            case stage: ShuffleQueryStageExec =>
              stage.isMaterialized && find(stage.plan)(matchesProducer).nonEmpty
            case _ => false
          }
          def hasRequiredProducer(plan: SparkPlan): Boolean = find(plan) {
            case p: ProjectExec if isRequiredProjection(p) =>
              if (adaptive) find(p.child)(matchesStage).nonEmpty
              else find(p.child)(matchesProducer).nonEmpty
            case _ => false
          }.nonEmpty
          if (ruleProbe) {
            val writer = assertJvmRequiredWrite(snapshot.plans).head
            val projection = collect(writer.child) {
              case p: ProjectExec
                  if isRequiredProjection(p) && find(p.child)(matchesStage).nonEmpty =>
                p
            }.headOption
              .getOrElse(fail(s"Expected a materialized stage below AssertNotNull:\n$writer"))
            assert(find(projection)(_.isInstanceOf[CometSparkToColumnarExec]).isEmpty, writer)
            val stage = find(projection.child)(matchesStage).get
            assert(projection.references.subsetOf(stage.outputSet), projection)
            // Reuse the materialized stage and write metadata. Omit execution-time wrappers
            // from the projection so the rule sees the shape it receives during planning.
            val probe = IcebergWriteExec(
              writer.batchWrite,
              writer.output,
              projection.copy(child = stage),
              writer.dispatch)
            val planned = withSessionConf(
              SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> Some("true"),
              CometConf.COMET_ICEBERG_NATIVE_WRITE_ENABLED.key -> Some("true")) {
              CometExecRule(spark).apply(probe)
            }
            val writers = collect(planned) { case w: CometIcebergWriteExec => w }
            assert(
              writers.size == 1,
              s"Expected a Comet writer from the materialized shuffle stage rule probe:\n$planned")
            val bridges = collect(writers.head.child) { case b: CometSparkToColumnarExec => b }
            assert(bridges.size == 1, planned)
            assert(
              find(bridges.head.child) {
                case p: ProjectExec if isRequiredProjection(p) =>
                  find(p.child)(_ eq stage).nonEmpty
                case _ => false
              }.nonEmpty,
              planned)
            info(s"Materialized-stage writer rule input:\n$probe\nRule output:\n$planned")
          } else if (jvmRddShuffle) {
            val writers = assertJvmRequiredWrite(snapshot.plans)
            writers.foreach { writer =>
              assert(hasRequiredProducer(writer.child), writer)
              assert(
                find(writer.child) {
                  case b: CometSparkToColumnarExec => hasRequiredProjection(b.child)
                  case _ => false
                }.isEmpty,
                writer)
            }
            assertWriteFallback(
              snapshot.plans,
              "cannot prove that string outputs contain valid UTF-8")
          } else {
            val reasons = snapshot.plans.flatMap(new ExtendedExplainInfo().getFallbackReasons(_))
            assertSparkRequiredWrite(
              snapshot.plans,
              writerClue =
                s"Expected a Comet writer over $producer input. ${reasons.mkString(", ")}\n")
            val writers =
              snapshot.plans.flatMap(p => collect(p) { case w: CometIcebergWriteExec => w })
            assert(
              writers.forall(w =>
                find(w.child) {
                  case bridge: CometSparkToColumnarExec => hasRequiredProducer(bridge.child)
                  case _ => false
                }.nonEmpty),
              s"Expected $producer below AssertNotNull and writer bridge:\n${writers.mkString("\n")}")
            if (adaptive) {
              assertRequiredWriteAdaptivePlan(snapshot.plans, adaptive = true)
              val initial = snapshot.plans.flatMap(p =>
                collect(p) {
                  case a: AdaptiveSparkPlanExec
                      if find(a.executedPlan)(_.isInstanceOf[CometIcebergWriteExec]).nonEmpty =>
                    a.initialPlan
                })
              assert(
                initial.exists(p => find(p)(_.isInstanceOf[ShuffleExchangeLike]).nonEmpty) &&
                  initial.forall(p => find(p)(_.isInstanceOf[ShuffleQueryStageExec]).isEmpty),
                initial.mkString("\n"))
              info(
                s"Initial write plan:\n${initial.mkString("\n")}" +
                  s"\nFinal write plan:\n${snapshot.plans.mkString("\n")}")
            }
          }
        }
      }
    }
  }

  Seq("Spark union", "mixed union", "union with unproven strings").foreach { producer =>
    test(s"required-field bridge with $producer input") {
      assume(icebergAvailable)
      val mixed = producer == "mixed union"
      val unsafeStrings = producer == "union with unproven strings"
      withIcebergCatalog { _ =>
        withTempPath { path =>
          sql(
            "SELECT 1 AS id, '東京' AS value, X'FF' AS bytes UNION ALL SELECT 2, 'é', X'FF'").write
            .parquet(path.toString)
          val parquet = spark.read.parquet(path.toString)
          val left = parquet.select("id", "value")
          val right = if (mixed) {
            val rows = spark.sparkContext.parallelize(Seq(Row(3, "other")), 1)
            spark.createDataFrame(rows, left.schema)
          } else if (unsafeStrings) {
            parquet.selectExpr("id", "CAST(bytes AS STRING) AS value")
          } else {
            left
          }
          val input = left.union(right)
          val suffix = producer.toLowerCase(java.util.Locale.ROOT).replace(' ', '_')
          val table = s"bridge_producer_$suffix"
          val reference = s"${table}_jvm"
          Seq(table, reference).foreach { name =>
            sql(s"""CREATE TABLE cat.db.$name (id INT NOT NULL, value STRING) USING iceberg
               |TBLPROPERTIES ('write.distribution-mode'='none')""".stripMargin)
          }
          val snapshot = withSessionConf(
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> Some("false"),
            CometConf.COMET_CONVERT_FROM_RDD_ENABLED.key -> Some("false"),
            CometConf.COMET_SPARK_TO_ARROW_ENABLED.key -> Some("false"),
            CometConf.COMET_ICEBERG_NATIVE_WRITE_ENABLED.key -> Some("true")) {
            assert(
              !spark.conf
                .getOption(SQLConf.OPTIMIZER_EXCLUDED_RULES.key)
                .exists(_.split(",").map(_.trim).contains(pushProjectionThroughUnion)))
            def append(): WriteSnapshot =
              captureWrite(table)(input.writeTo(s"cat.db.$table").append())
            if (unsafeStrings) {
              withSessionConf("spark.comet.expression.Cast.enabled" -> Some("false"))(append())
            } else append()
          }
          assert(snapshot.snapshotDelta == 1)
          withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
            input.writeTo(s"cat.db.$reference").append()
            val select = if (unsafeStrings) "id, hex(CAST(value AS BINARY))" else "*"
            val rows = sql(s"SELECT $select FROM cat.db.$reference").collect().toSeq
            checkAnswer(sql(s"SELECT $select FROM cat.db.$table"), rows)
            assert(rows.size == (if (mixed) 3 else 4), rows)
            if (unsafeStrings) assert(rows.count(_.getString(1) == "FF") == 2, rows)
            info(
              s"Spark read $rows, snapshots=${snapshot.snapshotDelta}\n${snapshot.plans.mkString("\n")}")
          }
          val eligible = !mixed && !unsafeStrings
          val writers: Seq[SparkPlan] = if (eligible) {
            val reasons = snapshot.plans.flatMap(new ExtendedExplainInfo().getFallbackReasons(_))
            assertSparkRequiredWrite(
              snapshot.plans,
              writerClue =
                s"Expected a Comet writer over the Spark union. ${reasons.mkString(", ")}\n")
            snapshot.plans.flatMap(p => collect(p) { case w: CometIcebergWriteExec => w })
          } else {
            val reason =
              if (mixed) "row conversion requires input from Comet operators"
              else "cannot prove that string outputs contain valid UTF-8"
            val jvmWriters = assertJvmRequiredWrite(snapshot.plans)
            assertWriteFallback(snapshot.plans, reason)
            jvmWriters
          }
          assert(writers.size == 1, snapshot.plans)
          val writer = writers.head
          val unions = collect(writer) { case u: UnionExec => u }
          assert(unions.size == 1 && unions.head.children.size == 2, writer)
          val union = unions.head
          val bridges = collect(writer) {
            case b: CometSparkToColumnarExec if hasRequiredProjection(b.child) => b
          }
          assert(bridges.size == (if (eligible) 1 else 0), writer)
          assert(bridges.forall(b => find(b.child)(_ eq union).nonEmpty), writer)
          val projects = union.children.map { arm =>
            val required = collect(arm) { case p: ProjectExec if isRequiredProjection(p) => p }
            assert(required.size == 1, arm)
            required.head
          }
          assert(find(projects.head.child)(_.isInstanceOf[CometNativeScanExec]).nonEmpty, union)
          val rightSource: Class[_] =
            if (mixed) classOf[RDDScanExec] else classOf[CometNativeScanExec]
          assert(find(projects(1).child)(rightSource.isInstance).nonEmpty, union)
          if (unsafeStrings) {
            val binaryCasts = projects.map(p =>
              find(p) {
                case project: ProjectExec =>
                  project.projectList.exists(_.exists {
                    case c: Cast => c.child.dataType == BinaryType && c.dataType == StringType
                    case _ => false
                  })
                case _ => false
              }.nonEmpty)
            assert(binaryCasts == Seq(false, true), union)
          }
        }
      }
    }
  }

  Seq("text", "binary_cast", "binary_map_key", "binary_map_value", "jvm_shuffle").foreach {
    source =>
      test(s"native Iceberg writer: unproven $source strings preserve invalid UTF-8 on Spark") {
        assume(icebergAvailable)
        withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          CometConf.COMET_CONVERT_FROM_TEXT_ENABLED.key -> "false",
          CometConf.COMET_SHUFFLE_MODE.key -> "jvm",
          CometConf.COMET_SHUFFLE_CONVERT_FROM_SPARK_PLAN_ENABLED.key -> "true",
          CometConf.COMET_SHUFFLE_REVERT_REDUNDANT_COLUMNAR_ENABLED.key -> "false",
          "spark.comet.expression.Cast.enabled" -> "false") {
          withIcebergCatalog { _ =>
            withTempPath { path =>
              val table = s"required_utf8_$source"
              val reference = s"${table}_jvm"
              val schema = source match {
                case "text" => "value STRING NOT NULL"
                case "binary_cast" | "jvm_shuffle" => "id INT NOT NULL, value STRING"
                case _ => "id INT NOT NULL, value MAP<STRING, STRING>"
              }
              Seq(table, reference).foreach { name =>
                sql(s"""CREATE TABLE cat.db.$name ($schema) USING iceberg
                |TBLPROPERTIES ('write.distribution-mode'='none')""".stripMargin)
              }
              val input = if (source == "text") {
                Files.write(path.toPath, Array(0xff.toByte, '\n'.toByte))
                spark.read.text(path.toString)
              } else {
                sql("SELECT 1 AS id, X'FF' AS bytes, array('valid') AS valid").write.parquet(
                  path.toString)
                val value = source match {
                  case "binary_map_key" =>
                    "map_from_arrays(array(CAST(bytes AS STRING)), valid)"
                  case "binary_map_value" =>
                    "map_from_arrays(valid, array(CAST(bytes AS STRING)))"
                  case _ => "CAST(bytes AS STRING)"
                }
                val parquet = spark.read.parquet(path.toString)
                if (source == "jvm_shuffle") {
                  val castFirst = parquet.selectExpr("id", s"$value AS value")
                  val shuffledStrings = castFirst.repartition(2, castFirst("id"))
                  assert(
                    find(shuffledStrings.queryExecution.executedPlan) {
                      case shuffle: CometShuffleExchangeExec =>
                        shuffle.shuffleType == CometColumnarShuffle &&
                        shuffle.child.output.exists(_.dataType == StringType)
                      case _ => false
                    }.nonEmpty,
                    shuffledStrings.queryExecution.executedPlan)
                  // The shuffle's UnsafeRow encoding may already replace invalid UTF-8.
                  assert(
                    requiredInputStringBytes(shuffledStrings) ==
                      Seq(Seq(0xef.toByte, 0xbf.toByte, 0xbd.toByte)))
                  parquet.repartition(2, parquet("id")).selectExpr("id", s"$value AS value")
                } else {
                  parquet.selectExpr("id", s"$value AS value")
                }
              }
              withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
                input.writeTo(s"cat.db.$reference").append()
              }
              val snapshot = withNativeEnabled {
                captureWrite(table) {
                  input.writeTo(s"cat.db.$table").append()
                }
              }
              assert(snapshot.snapshotDelta == 1)
              val writers = assertJvmRequiredWrite(
                snapshot.plans,
                "Expected the JVM writer for unproven UTF-8. ")
              val reason = if (source == "text") {
                "row conversion requires input from Comet operators"
              } else {
                "row conversion cannot prove that string outputs contain valid UTF-8"
              }
              assertWriteFallback(snapshot.plans, reason)
              if (source == "jvm_shuffle") {
                def hasCastAboveBinaryShuffle(plan: SparkPlan): Boolean = find(plan) {
                  case project: ProjectExec if project.projectList.exists(_.exists {
                        case cast: Cast =>
                          cast.child.dataType == BinaryType && cast.dataType == StringType
                        case _ => false
                      }) =>
                    find(project.child) {
                      case shuffle: CometShuffleExchangeExec =>
                        shuffle.shuffleType == CometColumnarShuffle &&
                        shuffle.child.output.exists(_.dataType == BinaryType) &&
                        !shuffle.child.output.exists(_.dataType == StringType)
                      case _ => false
                    }.nonEmpty
                  case _ => false
                }.nonEmpty
                assert(
                  writers.forall(w =>
                    find(w.child) {
                      case p: ProjectExec if isRequiredProjection(p) =>
                        hasCastAboveBinaryShuffle(p)
                      case _ => false
                    }.nonEmpty),
                  s"Expected a binary JVM shuffle before the Spark cast and assertion:\n${writers.mkString("\n")}")
                assert(
                  writers.forall(w =>
                    find(w.child)(_.isInstanceOf[CometSparkToColumnarExec]).isEmpty),
                  snapshot.plans)
                assert(
                  hasCastAboveBinaryShuffle(input.queryExecution.executedPlan),
                  input.queryExecution.executedPlan)
                assert(requiredInputStringBytes(input) == Seq(Seq(0xff.toByte)))
                info(
                  "UTF-8 boundary preserved FF through the binary shuffle and Spark cast." +
                    s"\n${snapshot.plans.mkString("\n")}")
              }
              // Read bytes through Spark too: a native reader could normalize both results.
              withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
                val value = source match {
                  case "binary_map_key" => "map_keys(value)[0]"
                  case "binary_map_value" => "map_values(value)[0]"
                  case _ => "value"
                }
                val expected = sql(s"SELECT hex(CAST($value AS BINARY)) FROM cat.db.$reference")
                val actual = sql(s"SELECT hex(CAST($value AS BINARY)) FROM cat.db.$table")
                checkAnswer(expected, Seq(Row("FF")))
                checkAnswer(actual, expected)
              }
              if (source != "text" && source != "jvm_shuffle") {
                assert(
                  writers.exists(w =>
                    collectWithSubqueries(w) {
                      case p: ProjectExec if p.projectList.exists(_.exists {
                            case c: Cast =>
                              c.child.dataType == BinaryType && c.dataType == StringType
                            case _ => false
                          }) =>
                        p
                    }.nonEmpty),
                  snapshot.plans.mkString("\n"))
              }
            }
          }
        }
      }
  }

  test("native Iceberg writer: Spark validates scalar struct fields") {
    assume(icebergAvailable)
    withIcebergCatalog { _ =>
      withTempPath { path =>
        sql("SELECT 1 AS id UNION ALL SELECT 2 UNION ALL SELECT 3")
          .coalesce(1)
          .write
          .parquet(path.toString)
        withTempView("assertion_scalar_source") {
          spark.read.parquet(path.toString).createOrReplaceTempView("assertion_scalar_source")
          sql("""CREATE TABLE cat.db.assert_scalar_struct
            |(id INT, s STRUCT<a: INT> NOT NULL) USING iceberg
            |TBLPROPERTIES ('write.distribution-mode'='none')""".stripMargin)
          val snapshot = withNativeEnabled {
            captureWrite("assert_scalar_struct") {
              sql("""INSERT INTO cat.db.assert_scalar_struct
                |SELECT id, CASE WHEN (SELECT max(id) FROM assertion_scalar_source) > 0
                |THEN named_struct('a', (SELECT max(id) FROM assertion_scalar_source))
                |ELSE CAST(NULL AS STRUCT<a: INT>) END AS s
                |FROM assertion_scalar_source""".stripMargin)
            }
          }
          assert(snapshot.snapshotDelta == 1)
          assertSparkRequiredWrite(snapshot.plans)
          checkAnswer(
            sql("SELECT * FROM cat.db.assert_scalar_struct"),
            Seq(Row(1, Row(3)), Row(2, Row(3)), Row(3, Row(3))))
        }
      }
    }
  }

  test("native Iceberg writer: Spark allows a null parent of a required nested field") {
    assume(icebergAvailable)
    withIcebergCatalog { _ =>
      withTempPath { path =>
        sql("""SELECT 1 AS id, named_struct('a', 2, 'b', 'value') AS s
          |UNION ALL SELECT 2, CAST(NULL AS STRUCT<a: INT, b: STRING>)""".stripMargin)
          .coalesce(1)
          .write
          .parquet(path.toString)
        sql("""CREATE TABLE cat.db.assert_null_parent
          |(id INT NOT NULL, s STRUCT<a: INT NOT NULL, b: STRING>) USING iceberg
          |TBLPROPERTIES ('write.distribution-mode'='none')""".stripMargin)
        val snapshot = withNativeEnabled {
          captureWrite("assert_null_parent") {
            spark.read.parquet(path.toString).writeTo("cat.db.assert_null_parent").append()
          }
        }
        assert(snapshot.snapshotDelta == 1)
        assertSparkRequiredWrite(snapshot.plans)
        checkAnswer(
          sql("SELECT * FROM cat.db.assert_null_parent"),
          Seq(Row(1, Row(2, "value")), Row(2, null)))
      }
    }
  }

  Seq(
    ("id INT NOT NULL", "CAST(NULL AS INT) AS id"),
    (
      "s STRUCT<a: INT NOT NULL, b: STRING>",
      "named_struct('a', CAST(NULL AS INT), 'b', 'value') AS s"),
    (
      "s STRUCT<a: INT, b: STRING> NOT NULL",
      "CAST(NULL AS STRUCT<a: INT, b: STRING>) AS s")).zipWithIndex.foreach {
    case ((schema, value), index) =>
      test(s"native Iceberg writer: Spark rejects null input without a commit $index") {
        assume(icebergAvailable)
        withIcebergCatalog { _ =>
          withTempPath { path =>
            sql(s"SELECT $value").write.parquet(path.toString)
            val nativeTable = s"assert_null_native_$index"
            val jvmTable = s"assert_null_jvm_$index"
            Seq(nativeTable, jvmTable).foreach { table =>
              sql(s"""CREATE TABLE cat.db.$table ($schema) USING iceberg
              |TBLPROPERTIES ('write.distribution-mode'='none')""".stripMargin)
            }
            val (nativeError, jvmError) =
              failedWrites(nativeTable, jvmTable, checkSparkAssertions = true) { table =>
                withSQLConf(CometConf.COMET_ENABLED.key -> (table == nativeTable).toString) {
                  spark.read.parquet(path.toString).writeTo(s"cat.db.$table").append()
                }
              }
            assertSameWriteError(requiredFieldError(nativeError), requiredFieldError(jvmError))
            Seq(nativeTable, jvmTable).foreach(assertEmptyWriteAborted)
          }
        }
      }
  }

  // https://github.com/apache/datafusion-comet/issues/7622
  test("split-plan write nodes do not report their own output as missing input") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      val rows = "(1, 'us-east', 10.5), (2, 'us-west', 20.3), (3, 'eu', 30.7)"
      createTable("produced_attrs_jvm", partitionSpec = "")
      createTable("produced_attrs_native", partitionSpec = "")

      val jvm = captureWrite("produced_attrs_jvm") {
        spark.sql(s"INSERT INTO cat.db.produced_attrs_jvm VALUES $rows")
      }
      val native = withNativeEnabled {
        captureWrite("produced_attrs_native") {
          spark.sql(s"INSERT INTO cat.db.produced_attrs_native VALUES $rows")
        }
      }

      val (_, jvmWrites) = collectIcebergWriteOps(jvm.plans)
      val nativeWrites = native.plans.flatMap { p =>
        collectWithSubqueries(p) { case w: CometIcebergWriteExec => w }
      }
      assert(
        jvmWrites.nonEmpty,
        s"expected an IcebergWriteExec. Plans:\n${jvm.plans.mkString("\n--\n")}")
      assert(
        nativeWrites.nonEmpty,
        s"expected a CometIcebergWriteExec. Plans:\n${native.plans.mkString("\n--\n")}")
      (jvmWrites ++ nativeWrites).foreach { w =>
        assert(w.missingInput.isEmpty, s"${w.nodeName} reports missing input ${w.missingInput}")
      }
    }
  }

  // Turning off Comet, or only its native execution as an application that uses Comet just for
  // scans or shuffle does, keeps Spark's own write operator.
  Seq(CometConf.COMET_ENABLED, CometConf.COMET_EXEC_ENABLED).foreach { flag =>
    test(s"${flag.key}=false keeps Spark's own write plan with the split flag on") {
      assume(icebergAvailable, "Iceberg not available in classpath")
      withIcebergCatalog { _ =>
        val table = flag.key.replace('.', '_')
        createTable(table, partitionSpec = "")
        // withSQLConf returns Unit before Spark 4.0, so the assertions run inside it.
        withSQLConf(flag.key -> "false") {
          val snapshot = captureWrite(table) {
            spark.sql(s"INSERT INTO cat.db.$table VALUES " +
              "(1, 'us-east', 10.5), (2, 'us-west', 20.3), (3, 'eu', 30.7)")
          }
          assert(
            snapshot.snapshotDelta == 1L,
            s"expected 1 commit, got ${snapshot.snapshotDelta}")
          val (commits, writes) = collectIcebergWriteOps(snapshot.plans)
          assert(
            commits.isEmpty && writes.isEmpty,
            s"expected Spark's own write plan with ${flag.key}=false. Plans:\n" +
              snapshot.plans.mkString("\n--\n"))
        }
        assertRows(table, expectedIds = Seq(1, 2, 3))
      }
    }
  }

  // Comet 1.1.0 documented the split flag as a user setting, so a deployment can carry it into 1.2.0.
  // With it on and `spark.comet.write.iceberg.enabled` off, the split plan stays, with iceberg-java
  // writing the files. The upgrade guide tells such deployments to unset the split flag to get
  // Spark's own operator back.
  test(
    "the split flag keeps the split plan with iceberg-java's writer when the write flag is off") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withIcebergCatalog { _ =>
      createTable("split_flag_left_on", partitionSpec = "")
      val snapshot = captureWrite("split_flag_left_on") {
        withSessionConf(
          CometConf.COMET_ICEBERG_WRITE_SPLIT_OPERATOR_ENABLED.key -> Some("true"),
          CometConf.COMET_ICEBERG_NATIVE_WRITE_ENABLED.key -> Some("false")) {
          spark.sql(
            "INSERT INTO cat.db.split_flag_left_on VALUES " +
              "(1, 'us-east', 10.5), (2, 'us-west', 20.3), (3, 'eu', 30.7)")
        }
      }
      assertExactlyOneCommit(snapshot)
      val nativeWrites = snapshot.plans.flatMap { plan =>
        collectWithSubqueries(plan) { case e: CometIcebergWriteExec => e }
      }
      assert(
        nativeWrites.isEmpty,
        "expected iceberg-java's IcebergWriteExec. Plans:\n" + snapshot.plans.mkString("\n--\n"))
      assertRows("split_flag_left_on", expectedIds = Seq(1, 2, 3))
    }
  }

  // The suite pins both write flags, so this test unsets them to see what an application that
  // sets neither gets: Spark's own write operator, even for a write the native writer could take.
  // A Parquet scan is a native input, so the write is eligible.
  // https://github.com/apache/datafusion-comet/issues/5644
  test("an eligible Iceberg write keeps Spark's own write plan when no flag is set") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withIcebergCatalog { _ =>
      withTempPath { dir =>
        spark
          .range(10)
          .selectExpr("CAST(id AS INT) AS id", "'eu' AS region", "CAST(id AS DOUBLE) AS amount")
          .write
          .parquet(dir.getCanonicalPath)
        createTable("write_defaults", partitionSpec = "")
        val snapshot = captureWrite("write_defaults") {
          withSessionConf(
            CometConf.COMET_ICEBERG_WRITE_SPLIT_OPERATOR_ENABLED.key -> None,
            CometConf.COMET_ICEBERG_NATIVE_WRITE_ENABLED.key -> None) {
            spark.read
              .parquet(dir.getCanonicalPath)
              .writeTo(s"$catalog.$ns.write_defaults")
              .append()
          }
        }
        assert(snapshot.snapshotDelta == 1L, s"expected 1 commit, got ${snapshot.snapshotDelta}")
        val (commits, writes) = collectIcebergWriteOps(snapshot.plans)
        assert(
          commits.isEmpty && writes.isEmpty,
          "expected Spark's own write plan with no flag set. Plans:\n" +
            snapshot.plans.mkString("\n--\n"))
        assertRows("write_defaults", expectedIds = 0 until 10)
      }
    }
  }

  // An application turns Comet's Iceberg writes on with spark.comet.write.iceberg.enabled alone,
  // so this test leaves the testing split flag unset. A Parquet scan is a native input, so the
  // write is eligible.
  test("an eligible Iceberg write runs natively when only the write flag is set") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withIcebergCatalog { _ =>
      withTempPath { dir =>
        spark
          .range(10)
          .selectExpr("CAST(id AS INT) AS id", "'eu' AS region", "CAST(id AS DOUBLE) AS amount")
          .write
          .parquet(dir.getCanonicalPath)
        createTable("write_flag_only", partitionSpec = "")
        val snapshot = captureWrite("write_flag_only") {
          withSessionConf(
            CometConf.COMET_ICEBERG_WRITE_SPLIT_OPERATOR_ENABLED.key -> None,
            CometConf.COMET_ICEBERG_NATIVE_WRITE_ENABLED.key -> Some("true")) {
            spark.read
              .parquet(dir.getCanonicalPath)
              .writeTo(s"$catalog.$ns.write_flag_only")
              .append()
          }
        }
        assert(snapshot.snapshotDelta == 1L, s"expected 1 commit, got ${snapshot.snapshotDelta}")
        val (commits, _) = collectIcebergWriteOps(snapshot.plans)
        val nativeWrites = snapshot.plans.flatMap { plan =>
          collectWithSubqueries(plan) { case e: CometIcebergWriteExec => e }
        }
        assert(
          commits.nonEmpty && nativeWrites.nonEmpty,
          "expected an IcebergCommitExec over a CometIcebergWriteExec. Plans:\n" +
            snapshot.plans.mkString("\n--\n"))
        assertRows("write_flag_only", expectedIds = 0 until 10)
      }
    }
  }

  // Iceberg's DeltaWriter writes a merge-on-read write's rows under either plan, so with only the
  // write flag set the write keeps Spark's own operator. Only the testing split flag plans it as
  // Comet's.
  // https://github.com/apache/datafusion-comet/issues/6240
  test("a merge-on-read write keeps Spark's own write plan when only the write flag is set") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withIcebergCatalog { _ =>
      createTable(
        "mor_defaults",
        partitionSpec = "PARTITIONED BY (region)",
        properties = Some("'format-version'='2', 'write.delete.mode'='merge-on-read'"))
      // Ids 1 and 2 share a data file, so deleting id 1 writes a delete file through WriteDelta
      // rather than dropping a whole file.
      coalesceInsert("mor_defaults", Seq((1, "a", 10.0), (2, "a", 20.0), (3, "c", 30.0)))
      val snapshot = captureWrite("mor_defaults") {
        withSessionConf(
          CometConf.COMET_ICEBERG_WRITE_SPLIT_OPERATOR_ENABLED.key -> None,
          CometConf.COMET_ICEBERG_NATIVE_WRITE_ENABLED.key -> Some("true")) {
          spark.sql(s"DELETE FROM $catalog.$ns.mor_defaults WHERE id = 1")
        }
      }
      assert(snapshot.snapshotDelta == 1L, s"expected 1 commit, got ${snapshot.snapshotDelta}")
      val (commits, writes) = collectIcebergWriteOps(snapshot.plans)
      val sparkDeltaWrites = snapshot.plans.flatMap { plan =>
        collectWithSubqueries(plan) {
          case p if p.getClass.getSimpleName == "WriteDeltaExec" => p
        }
      }
      assert(
        commits.isEmpty && writes.isEmpty && sparkDeltaWrites.nonEmpty,
        "expected Spark's WriteDeltaExec for a merge-on-read DELETE. Plans:\n" +
          snapshot.plans.mkString("\n--\n"))
      assertRows("mor_defaults", expectedIds = Seq(2, 3))
    }
  }

  // With only the write flag set, an eligible write becomes a CometIcebergWriteExec, so reverting a
  // transition-heavy stage has to put a JVM writer back rather than drop the write. The same write
  // runs first under the default threshold, which leaves its stage alone, so that the reverted run
  // is known to start from a native write rather than from one that was never eligible.
  // https://github.com/apache/datafusion-comet/issues/5719
  for (adaptive <- Seq(false, true)) {
    test(s"transition-heavy fallback keeps the write under the write flag alone, AQE=$adaptive") {
      assume(icebergAvailable, "Iceberg not available in classpath")
      withIcebergCatalog { _ =>
        withTempPath { dir =>
          spark
            .range(3)
            .selectExpr(
              "CAST(id + 1 AS INT) AS id",
              "'eu' AS region",
              "CAST(id AS DOUBLE) AS amount")
            .write
            .parquet(dir.getCanonicalPath)
          val table = s"transition_defaults_${if (adaptive) "aqe" else "no_aqe"}"
          createTable(table, partitionSpec = "")
          // Appends the source with only the write flag set, checks that it committed once, and
          // returns the plans it ran.
          def append(maxTransitions: Int): Seq[SparkPlan] = {
            var plans = Seq.empty[SparkPlan]
            // withSQLConf returns Unit before Spark 4.0, so the plans are kept from inside it.
            withSQLConf(
              SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString,
              CometConf.COMET_EXEC_TRANSITION_REVERT_ENABLED.key -> "true",
              CometConf.COMET_EXEC_TRANSITION_REVERT_MAX_TRANSITIONS.key -> maxTransitions.toString) {
              val snapshot = captureWrite(table) {
                withSessionConf(
                  CometConf.COMET_ICEBERG_WRITE_SPLIT_OPERATOR_ENABLED.key -> None,
                  CometConf.COMET_ICEBERG_NATIVE_WRITE_ENABLED.key -> Some("true")) {
                  spark.read
                    .parquet(dir.getCanonicalPath)
                    .writeTo(s"$catalog.$ns.$table")
                    .append()
                }
              }
              assert(
                snapshot.snapshotDelta == 1L,
                s"expected 1 commit, got ${snapshot.snapshotDelta}")
              plans = snapshot.plans
            }
            plans
          }

          // The default threshold of two transitions leaves the stage alone.
          val native = append(maxTransitions = 2)
          val (nativeCommits, _) = collectIcebergWriteOps(native)
          assert(
            nativeCommits.nonEmpty && native.exists { plan =>
              collectWithSubqueries(plan) { case e: CometIcebergWriteExec => e }.nonEmpty
            },
            "expected an IcebergCommitExec over a CometIcebergWriteExec. Plans:\n" +
              native.mkString("\n--\n"))

          val reverted = append(maxTransitions = 0)
          val (revertedCommits, revertedWrites) = collectIcebergWriteOps(reverted)
          assert(
            revertedCommits.nonEmpty && revertedWrites.nonEmpty && reverted.forall { plan =>
              collectWithSubqueries(plan) { case e: CometIcebergWriteExec => e }.isEmpty
            },
            "transition reversion should restore IcebergWriteExec. Plans:\n" +
              reverted.mkString("\n--\n"))
          assertRows(table, Seq(1, 1, 2, 2, 3, 3))
        }
      }
    }
  }

  test("AppendData partitioned INSERT INTO routes through two-op") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withIcebergCatalog { _ =>
      createTable("append_part", partitionSpec = "PARTITIONED BY (region)")
      val snapshot = captureWrite("append_part") {
        spark.sql(
          "INSERT INTO cat.db.append_part VALUES " +
            "(1, 'us-east', 10.5), (2, 'us-east', 20.3), (3, 'eu', 30.7)")
      }
      assertExactlyOneCommit(snapshot)
      assertRows("append_part", expectedIds = Seq(1, 2, 3))
    }
  }

  test("AppendData INSERT FROM SELECT survives the intervening exchange/sort") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withIcebergCatalog { _ =>
      createTable("src", partitionSpec = "")
      createTable("append_from_select", partitionSpec = "PARTITIONED BY (region)")
      spark.sql(
        "INSERT INTO cat.db.src VALUES " +
          "(1, 'us-east', 10.5), (2, 'us-west', 20.3), (3, 'eu', 30.7)")

      val snapshot = captureWrite("append_from_select") {
        spark.sql(
          "INSERT INTO cat.db.append_from_select " +
            "SELECT id, region, amount FROM cat.db.src ORDER BY id")
      }
      assertExactlyOneCommit(snapshot)
      assertRows("append_from_select", expectedIds = Seq(1, 2, 3))
    }
  }

  test("AppendData on an empty source still emits a single commit") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withIcebergCatalog { _ =>
      createTable("empty_target", partitionSpec = "")
      val snapshot = captureWrite("empty_target") {
        spark.sql(
          "INSERT INTO cat.db.empty_target SELECT id, region, amount " +
            "FROM (SELECT 1 AS id, 'r' AS region, 1.0 AS amount) WHERE id < 0")
      }
      assertExactlyOneCommit(snapshot)
      assertRows("empty_target", expectedIds = Seq.empty)
    }
  }

  test("AppendData from a zero-partition RDD still runs one write task and commits") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withIcebergCatalog { _ =>
      createTable("zero_part", partitionSpec = "")
      val schema = StructType(
        Seq(
          StructField("id", IntegerType),
          StructField("region", StringType),
          StructField("amount", DoubleType)))
      val emptyDf = spark.createDataFrame(spark.sparkContext.emptyRDD[Row], schema)
      assert(emptyDf.rdd.getNumPartitions == 0, "test requires a genuinely zero-partition input")

      val snapshot = captureWrite("zero_part") {
        emptyDf.writeTo(s"$catalog.$ns.zero_part").append()
      }
      assertExactlyOneCommit(snapshot)
      val commitNodes = snapshot.plans.flatMap { plan =>
        collectWithSubqueries(plan) { case c: IcebergCommitExec => c }
      }
      assert(
        commitNodes.exists(_.metrics("numCommittedMessages").value == 1),
        "expected the dummy single-partition write task to produce one commit message")
      assertRows("zero_part", expectedIds = Seq.empty)
    }
  }

  test("AQE re-plan of the writer subtree writes and commits exactly once") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withIcebergCatalog { _ =>
      createTable("aqe_replan", partitionSpec = "")
      val session = spark
      import session.implicits._
      (1 to 100)
        .map(i => (i, s"r${i % 4}", i.toDouble))
        .toDF("id", "region", "amount")
        .createOrReplaceTempView("aqe_replan_left")
      (1 to 100)
        .map(i => (i, i * 10.0))
        .toDF("id", "bonus")
        .createOrReplaceTempView("aqe_replan_right")

      // Broadcast is disabled at static planning time, so the initial plan under the writer
      // joins with a shuffle. AQE's runtime stats then re-plan it to a broadcast join, which
      // re-emits the writer subtree via IcebergWriteLogical mid-execution.
      val snapshot = captureWrite("aqe_replan") {
        withSQLConf(
          "spark.sql.adaptive.enabled" -> "true",
          "spark.sql.autoBroadcastJoinThreshold" -> "-1",
          "spark.sql.adaptive.autoBroadcastJoinThreshold" -> "10m") {
          spark.sql(
            "INSERT INTO cat.db.aqe_replan " +
              "SELECT l.id, l.region, l.amount + r.bonus " +
              "FROM aqe_replan_left l JOIN aqe_replan_right r ON l.id = r.id")
        }
      }
      assertExactlyOneCommit(snapshot)
      val broadcastJoins = snapshot.plans.flatMap { plan =>
        collectWithSubqueries(plan) {
          case j if j.nodeName.contains("BroadcastHashJoin") => j
        }
      }
      assert(
        broadcastJoins.nonEmpty,
        "expected AQE to re-plan the static shuffle join to a broadcast join. Plans:\n" +
          snapshot.plans.mkString("\n--\n"))
      assertRows("aqe_replan", expectedIds = 1 to 100)
    }
  }

  test("partitioned write under AQE keeps the clustered writer working across the shuffle") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withIcebergCatalog { _ =>
      createTable("aqe_part", partitionSpec = "PARTITIONED BY (region)")
      val session = spark
      import session.implicits._
      (1 to 500)
        .map(i => (i, s"r${i % 8}", i.toDouble))
        .toDF("id", "region", "amount")
        .createOrReplaceTempView("aqe_part_src")

      val snapshot = captureWrite("aqe_part") {
        withSQLConf(
          "spark.sql.adaptive.enabled" -> "true",
          "spark.sql.shuffle.partitions" -> "8") {
          spark.sql(s"INSERT INTO $catalog.$ns.aqe_part SELECT * FROM aqe_part_src")
        }
      }
      assertExactlyOneCommit(snapshot)
      val exchanges = snapshot.plans.flatMap { plan =>
        collectWithSubqueries(plan) { case e if e.nodeName.contains("Exchange") => e }
      }
      assert(
        exchanges.nonEmpty,
        "expected the clustered partitioned write to shuffle its input. Plans:\n" +
          snapshot.plans.mkString("\n--\n"))
      assertRows("aqe_part", expectedIds = 1 to 500)
    }
  }

  test("multi-partition partitioned write collects one commit message per task") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withIcebergCatalog { _ =>
      createTable("multi_task", partitionSpec = "PARTITIONED BY (region)")
      val session = spark
      import session.implicits._
      (1 to 100)
        .map(i => (i, s"r${i % 4}", i.toDouble))
        .toDF("id", "region", "amount")
        .createOrReplaceTempView("multi_task_src")

      val snapshot = captureWrite("multi_task") {
        withSQLConf(
          "spark.sql.adaptive.coalescePartitions.enabled" -> "false",
          "spark.sql.shuffle.partitions" -> "4") {
          spark.sql(s"INSERT INTO $catalog.$ns.multi_task SELECT * FROM multi_task_src")
        }
      }
      assertExactlyOneCommit(snapshot)
      val commitNodes = snapshot.plans.flatMap { plan =>
        collectWithSubqueries(plan) { case c: IcebergCommitExec => c }
      }
      assert(
        commitNodes.exists(_.metrics("numCommittedMessages").value >= 2),
        "expected multiple task commit messages, got " +
          s"${commitNodes.map(_.metrics("numCommittedMessages").value)}")
      assertRows("multi_task", expectedIds = 1 to 100)
    }
  }

  // Spark 4.1 recaches v2 catalog tables by name, so a cached table must pick up an append
  // that follows a schema-changing DDL; plan-based recaching on older Sparks cannot match the
  // pre-DDL cache entry, matching stock behaviour there.
  test("cached table reflects an append that follows a schema change on Spark 4.1+") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    assume(isSpark41Plus, "name-based cache refresh needs Spark 4.1+")
    withIcebergCatalog { _ =>
      createTable("cache_refresh", partitionSpec = "")
      spark.sql(s"INSERT INTO $catalog.$ns.cache_refresh VALUES (1, 'us-east', 10.0)")
      spark.sql(s"CACHE TABLE $catalog.$ns.cache_refresh")
      assert(spark.sql(s"SELECT * FROM $catalog.$ns.cache_refresh").count() == 1)

      try {
        spark.sql(s"ALTER TABLE $catalog.$ns.cache_refresh ADD COLUMN extra INT")
        spark.sql(s"INSERT INTO $catalog.$ns.cache_refresh VALUES (2, 'eu', 20.0, -1)")
        // Sorted client-side: ORDER BY over an InMemoryTableScan trips an unrelated,
        // pre-existing Comet shuffle-planning bug regardless of this config.
        val ids = spark
          .sql(s"SELECT id FROM $catalog.$ns.cache_refresh")
          .collect()
          .map(_.getInt(0))
          .sorted
          .toSeq
        assert(ids == Seq(1, 2), s"cached table missed the post-DDL append, got $ids")
      } finally {
        spark.sql(s"UNCACHE TABLE IF EXISTS $catalog.$ns.cache_refresh")
      }
    }
  }

  test("OverwriteByExpression replaces existing rows via two-op") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withIcebergCatalog { _ =>
      createTable("overwrite_static", partitionSpec = "")
      spark.sql(
        "INSERT INTO cat.db.overwrite_static VALUES " +
          "(1, 'old', 1.0), (2, 'old', 2.0), (3, 'old', 3.0)")

      val snapshot = captureWrite("overwrite_static") {
        withSQLConf("spark.sql.sources.partitionOverwriteMode" -> "STATIC") {
          spark.sql(
            "INSERT OVERWRITE cat.db.overwrite_static VALUES " +
              "(10, 'new', 100.0), (11, 'new', 110.0)")
        }
      }
      assertExactlyOneCommit(snapshot)
      assertRows("overwrite_static", expectedIds = Seq(10, 11))
    }
  }

  test("OverwritePartitionsDynamic replaces only touched partitions") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withIcebergCatalog { _ =>
      createTable("overwrite_dynamic", partitionSpec = "PARTITIONED BY (region)")
      spark.sql(
        "INSERT INTO cat.db.overwrite_dynamic VALUES " +
          "(1, 'us-east', 1.0), (2, 'us-west', 2.0), (3, 'eu', 3.0)")

      val snapshot = captureWrite("overwrite_dynamic") {
        withSQLConf("spark.sql.sources.partitionOverwriteMode" -> "DYNAMIC") {
          spark.sql("INSERT OVERWRITE cat.db.overwrite_dynamic VALUES (10, 'us-east', 100.0)")
        }
      }
      assertExactlyOneCommit(snapshot)
      val ids = spark
        .sql("SELECT id FROM cat.db.overwrite_dynamic ORDER BY id")
        .collect()
        .map(_.getInt(0))
        .toSeq
      assert(ids == Seq(2, 3, 10), s"expected (2,3,10), got $ids")
    }
  }

  test("ReplaceData (CoW DELETE) on a row predicate goes through two-op") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withIcebergCatalog { _ =>
      createTable(
        "cow_delete",
        partitionSpec = "",
        properties = Some("'write.delete.mode'='copy-on-write'"))
      withSQLConf(CometConf.COMET_ICEBERG_WRITE_SPLIT_OPERATOR_ENABLED.key -> "false") {
        coalesceInsert(
          "cow_delete",
          Seq((1, "us-east", 10.0), (2, "us-west", 20.0), (3, "eu", 30.0), (4, "us-east", 40.0)))
      }

      val snapshot = captureWrite("cow_delete") {
        spark.sql("DELETE FROM cat.db.cow_delete WHERE id = 2")
      }
      assertExactlyOneCommit(snapshot)
      assertRows("cow_delete", expectedIds = Seq(1, 3, 4))
    }
  }

  test("ReplaceData (CoW UPDATE) routes through two-op") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withIcebergCatalog { _ =>
      createTable(
        "cow_update",
        partitionSpec = "",
        properties = Some("'write.update.mode'='copy-on-write'"))
      coalesceInsert(
        "cow_update",
        Seq((1, "us-east", 10.0), (2, "us-west", 20.0), (3, "eu", 30.0)))

      val snapshot = captureWrite("cow_update") {
        spark.sql("UPDATE cat.db.cow_update SET amount = amount * 2 WHERE id = 2")
      }
      assertExactlyOneCommit(snapshot)
      val r = spark
        .sql("SELECT id, amount FROM cat.db.cow_update WHERE id = 2")
        .collect()
      assert(r.length == 1 && r(0).getDouble(1) == 40.0, s"got ${r.toSeq}")
    }
  }

  test("ReplaceData (CoW MERGE) with matched and unmatched legs routes through two-op") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withIcebergCatalog { _ =>
      createTable(
        "cow_merge",
        partitionSpec = "",
        properties = Some("'write.merge.mode'='copy-on-write'"))
      coalesceInsert("cow_merge", Seq((1, "us-east", 10.0), (2, "us-west", 20.0)))

      val snapshot = captureWrite("cow_merge") {
        spark.sql("""
          |MERGE INTO cat.db.cow_merge t
          |USING (SELECT 2 AS id, 'us-west' AS region, 200.0 AS amount UNION ALL
          |       SELECT 3 AS id, 'eu' AS region, 30.0 AS amount) s
          |ON t.id = s.id
          |WHEN MATCHED THEN UPDATE SET t.amount = s.amount
          |WHEN NOT MATCHED THEN INSERT (id, region, amount) VALUES (s.id, s.region, s.amount)
          |""".stripMargin)
      }
      assertExactlyOneCommit(snapshot)
      assertRows("cow_merge", expectedIds = Seq(1, 2, 3))
    }
  }

  test("native CoW MERGE preserves Spark summary counters with AQE on and off") {
    assumeNativeAcceleration()
    assume(isSpark41Plus, "MERGE write summaries need Spark 4.1+")
    assume(icebergVersionAtLeast(1, 11), "Iceberg snapshot MERGE summaries need Iceberg 1.11+")
    withIcebergCatalog { _ =>
      def merge(table: String): Unit = {
        spark.sql(s"""
          |MERGE INTO $catalog.$ns.$table t
          |USING (SELECT 2 AS id, 'us-west' AS region, 200.0 AS amount UNION ALL
          |       SELECT 3 AS id, 'eu' AS region, 300.0 AS amount UNION ALL
          |       SELECT 6 AS id, 'mea' AS region, 60.0 AS amount) s
          |ON t.id = s.id
          |WHEN MATCHED AND t.id = 2 THEN UPDATE SET t.amount = s.amount
          |WHEN MATCHED AND t.id = 3 THEN DELETE
          |WHEN NOT MATCHED THEN INSERT (id, region, amount) VALUES (s.id, s.region, s.amount)
          |WHEN NOT MATCHED BY SOURCE AND t.id = 4
          |  THEN UPDATE SET t.amount = t.amount + 400.0
          |WHEN NOT MATCHED BY SOURCE AND t.id = 5 THEN DELETE
          |""".stripMargin)
      }

      def summary(table: String): Map[String, String] =
        spark
          .sql(s"SELECT summary FROM $catalog.$ns.$table.snapshots " +
            "ORDER BY committed_at DESC LIMIT 1")
          .collect()(0)
          .getMap[String, String](0)
          .toMap
          .filter { case (key, _) => key.startsWith("spark.merge-into.") }

      val expected = Map(
        "spark.merge-into.num-target-rows-copied" -> "1",
        "spark.merge-into.num-target-rows-deleted" -> "2",
        "spark.merge-into.num-target-rows-updated" -> "2",
        "spark.merge-into.num-target-rows-inserted" -> "1",
        "spark.merge-into.num-target-rows-matched-updated" -> "1",
        "spark.merge-into.num-target-rows-matched-deleted" -> "1",
        "spark.merge-into.num-target-rows-not-matched-by-source-updated" -> "1",
        "spark.merge-into.num-target-rows-not-matched-by-source-deleted" -> "1")

      Seq(true, false).foreach { adaptiveEnabled =>
        val nativeTable = s"merge_summary_native_$adaptiveEnabled"
        val sparkTable = s"merge_summary_spark_$adaptiveEnabled"
        Seq(nativeTable, sparkTable).foreach { table =>
          createTable(
            table,
            partitionSpec = "",
            properties = Some("'write.merge.mode'='copy-on-write'"))
          coalesceInsert(
            table,
            Seq(
              (1, "us-east", 10.0),
              (2, "us-west", 20.0),
              (3, "eu", 30.0),
              (4, "apac", 40.0),
              (5, "latam", 50.0)))
        }

        withSQLConf(
          CometConf.COMET_EXEC_MERGE_ROWS_ENABLED.key -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptiveEnabled.toString,
          "spark.sql.autoBroadcastJoinThreshold" -> "-1",
          "spark.sql.adaptive.autoBroadcastJoinThreshold" -> "-1") {
          val snapshot = withNativeEnabled { captureWrite(nativeTable)(merge(nativeTable)) }
          assert(snapshot.snapshotDelta == 1L, s"expected one MERGE commit, got $snapshot")
          assert(
            snapshot.plans.exists(plan =>
              collectWithSubqueries(plan) { case e: CometMergeRowsExec => e }.nonEmpty),
            s"expected native MergeRows. Plans:\n${snapshot.plans.mkString("\n--\n")}")
          assert(
            snapshot.plans.exists(plan =>
              collectWithSubqueries(plan) { case e: CometIcebergWriteExec => e }.nonEmpty),
            s"expected native Iceberg writer. Plans:\n${snapshot.plans.mkString("\n--\n")}")
          withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
            merge(sparkTable)
          }
        }

        def rows(table: String): Seq[Row] =
          spark.sql(s"SELECT * FROM $catalog.$ns.$table ORDER BY id").collect().toSeq
        assert(rows(nativeTable) == rows(sparkTable))
        assert(summary(sparkTable) == expected)
        assert(summary(nativeTable) == summary(sparkTable))
      }
    }
  }

  test("failed write job aborts and leaves the table unchanged") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withIcebergCatalog { _ =>
      createTable("task_fail", partitionSpec = "")
      coalesceInsert("task_fail", Seq((1, "us-east", 10.0)))
      val session = spark
      import session.implicits._
      (1 to 10)
        .map(i => (i, s"r$i", i.toDouble))
        .toDF("id", "region", "amount")
        .createOrReplaceTempView("task_fail_src")
      spark.udf.register(
        "boom_on_seven",
        (id: Int) => {
          if (id == 7) throw new RuntimeException("boom")
          id
        })

      val before = countSnapshots("task_fail")
      val e = intercept[Exception] {
        spark.sql(
          s"INSERT INTO $catalog.$ns.task_fail " +
            "SELECT boom_on_seven(id), region, amount FROM task_fail_src")
      }
      assert(
        exceptionChain(e).exists(_.getMessage != null) &&
          exceptionChain(e).exists(t => Option(t.getMessage).exists(_.contains("boom"))),
        s"expected the injected task failure to surface, got $e")
      assert(countSnapshots("task_fail") == before, "failed write must not create a snapshot")
      assertRows("task_fail", expectedIds = Seq(1))
    }
  }

  test("commit-time validation still sees a conflicting concurrent append") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withIcebergCatalog { _ =>
      createTable(
        "conflict",
        partitionSpec = "",
        properties = Some(
          "'write.delete.mode'='copy-on-write','write.delete.isolation-level'='serializable'"))
      coalesceInsert("conflict", Seq((1, "us-east", 10.0), (2, "us-west", 20.0), (3, "eu", 30.0)))

      ConflictGate.reset()
      spark.udf.register(
        "conflict_gate",
        (id: Int) => {
          ConflictGate.enter()
          id
        })

      val before = countSnapshots("conflict")
      // The gate UDF blocks the DELETE's tasks after its scan snapshot is pinned, so the
      // append below is guaranteed to land between the scan and the commit. Runtime group
      // filtering is disabled so the conflict is detected by Iceberg's commit-time
      // validation rather than aborted earlier by the runtime file filter.
      withSQLConf("spark.sql.optimizer.runtime.rowLevelOperationGroupFilter.enabled" -> "false") {
        val delete = Future {
          spark.sql(s"DELETE FROM $catalog.$ns.conflict WHERE conflict_gate(id) = 2")
        }
        assert(
          ConflictGate.awaitScanStarted(2, TimeUnit.MINUTES),
          "DELETE never started scanning; gate UDF was not invoked")
        spark.sql(s"INSERT INTO $catalog.$ns.conflict VALUES (2, 'us-west', 99.0)")
        ConflictGate.releaseWrite()

        val e = intercept[Exception] {
          Await.result(delete, 2.minutes)
        }
        assert(
          exceptionChain(e).exists(t =>
            Option(t.getMessage).exists(_.toLowerCase.contains("conflict"))),
          s"expected Iceberg commit-time validation to fail the DELETE, got $e")
      }
      assert(
        countSnapshots("conflict") == before + 1,
        "only the concurrent append may commit; the DELETE must not")
      val ids = spark
        .sql(s"SELECT id FROM $catalog.$ns.conflict ORDER BY id")
        .collect()
        .map(_.getInt(0))
        .toSeq
      assert(ids == Seq(1, 2, 2, 3), s"expected (1,2,2,3), got $ids")
    }
  }

  test("a commit-time failure surfaces as the same exception as Spark's own write") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withIcebergCatalog { _ =>
      // A serializable overwrite validated from a snapshot older than a matching append fails
      // Iceberg's commit-time validation deterministically, without any concurrency.
      def failCommit(table: String): Throwable = {
        createTable(table, partitionSpec = "")
        coalesceInsert(table, Seq((1, "us-east", 10.0)))
        val validateFrom = spark
          .sql(s"SELECT snapshot_id FROM $catalog.$ns.$table.snapshots")
          .first()
          .getLong(0)
        coalesceInsert(table, Seq((2, "us-west", 20.0)))
        val session = spark
        import session.implicits._
        val overwrite = Seq((2, "us-west", 99.0)).toDF("id", "region", "amount")
        val before = countSnapshots(table)
        val e = intercept[Exception] {
          overwrite
            .coalesce(1)
            .writeTo(s"$catalog.$ns.$table")
            .option("isolation-level", "serializable")
            .option("validate-from-snapshot-id", validateFrom.toString)
            .overwrite($"id" === 2)
        }
        assert(countSnapshots(table) == before, "failed commit must not create a snapshot")
        assertRows(table, expectedIds = Seq(1, 2))
        e
      }

      assertFailsLikeSpark("commit_fail", expectedMessage = "conflict")(failCommit)
    }
  }

  test("a failed write job surfaces as the same exception as Spark's own write") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withIcebergCatalog { warehouseDir =>
      spark.udf.register(
        "fail_on_seven",
        (id: Int) => {
          if (id == 7) throw new RuntimeException("injected task failure")
          id
        })
      val session = spark
      import session.implicits._
      // A Parquet source, not a local relation: the optimizer would otherwise evaluate the UDF
      // while folding the local relation and fail the query before any job runs.
      val srcDir = new File(warehouseDir, "job_fail_src")
      (1 to 10)
        .map(i => (i, s"r$i", i.toDouble))
        .toDF("id", "region", "amount")
        .write
        .parquet(srcDir.getAbsolutePath)
      spark.read.parquet(srcDir.getAbsolutePath).createOrReplaceTempView("job_fail_src")

      def failJob(table: String): Throwable = {
        createTable(table, partitionSpec = "")
        coalesceInsert(table, Seq((1, "us-east", 10.0)))
        val e = intercept[Exception] {
          spark
            .table("job_fail_src")
            .selectExpr("fail_on_seven(id) AS id", "region", "amount")
            .writeTo(s"$catalog.$ns.$table")
            .append()
        }
        assertRows(table, expectedIds = Seq(1))
        e
      }

      assertFailsLikeSpark("job_fail", expectedMessage = "injected task failure")(failJob)
    }
  }

  test("a failed abort after a commit failure is wrapped the way Spark wraps it") {
    val commitFailure = new RuntimeException("injected commit failure")
    val cause = failWithFailingAbort(FailingLeafExec(failTask = false), commitFailure)
    assert(cause eq commitFailure, s"expected the commit failure as the cause, got $cause")
  }

  test("a failed abort after a job failure is wrapped the way Spark wraps it") {
    val cause = failWithFailingAbort(
      FailingLeafExec(failTask = true),
      new RuntimeException("commit must not run after a failed job"))
    assert(
      cause.isInstanceOf[SparkException] &&
        exceptionChain(cause).exists(t =>
          Option(t.getMessage).exists(_.contains("injected job failure"))),
      s"expected the job failure as the cause, got $cause")
  }

  test("non-Iceberg V2 write plans through Spark unchanged with the config on") {
    withSQLConf(
      "spark.sql.catalog.testcat" -> classOf[InMemoryTableCatalog].getName,
      CometConf.COMET_ENABLED.key -> "true",
      CometConf.COMET_EXEC_ENABLED.key -> "true") {
      spark.sql("CREATE TABLE testcat.tbl (id INT, region STRING, amount DOUBLE)")
      try {
        val plans = capturePlans(spark) {
          spark.sql("INSERT INTO testcat.tbl VALUES (1, 'us-east', 10.5)")
        }
        val (commits, writes) = collectIcebergWriteOps(plans)
        assert(commits.isEmpty, s"unexpected IcebergCommitExec on a non-Iceberg write: $commits")
        assert(writes.isEmpty, s"unexpected IcebergWriteExec on a non-Iceberg write: $writes")
        val ids = spark.sql("SELECT id FROM testcat.tbl").collect().map(_.getInt(0)).toSeq
        assert(ids == Seq(1), s"expected (1), got $ids")
      } finally {
        spark.sql("DROP TABLE IF EXISTS testcat.tbl")
      }
    }
  }

  Seq("DELETE", "UPDATE", "MERGE").foreach { command =>
    test(s"WriteDelta $command is recognized and stays on Iceberg JVM DeltaWriter") {
      assume(icebergAvailable, "Iceberg not available in classpath")
      withIcebergCatalog { _ =>
        val suffix = command.toLowerCase(java.util.Locale.ROOT)
        val cometTable = s"write_delta_${suffix}_comet"
        val jvmTable = s"write_delta_${suffix}_jvm"
        val properties =
          "'format-version'='2', 'write.delete.mode'='merge-on-read', " +
            "'write.update.mode'='merge-on-read', 'write.merge.mode'='merge-on-read'"

        Seq(cometTable, jvmTable).foreach { table =>
          createTable(
            table,
            partitionSpec = "PARTITIONED BY (region)",
            properties = Some(properties))
          withSQLConf(CometConf.COMET_ICEBERG_WRITE_SPLIT_OPERATOR_ENABLED.key -> "false") {
            // Keep ids 1 and 2 in the same Iceberg data file so DELETE id = 1 cannot be
            // satisfied as a metadata/file delete and must exercise the WriteDelta path.
            coalesceInsert(table, Seq((1, "a", 10.0), (2, "a", 20.0), (3, "c", 30.0)))
          }
        }

        def run(table: String): Unit = command match {
          case "DELETE" =>
            spark.sql(s"DELETE FROM $catalog.$ns.$table WHERE id = 1")
          case "UPDATE" =>
            spark.sql(
              s"UPDATE $catalog.$ns.$table SET region = 'updated', amount = amount + 5 " +
                "WHERE id = 2")
          case "MERGE" =>
            spark.sql(s"""
              |MERGE INTO $catalog.$ns.$table t
              |USING (
              |  SELECT 2 AS id, 'updated' AS region, 200.0 AS amount
              |  UNION ALL
              |  SELECT 4 AS id, 'new' AS region, 40.0 AS amount
              |) s
              |ON t.id = s.id
              |WHEN MATCHED THEN UPDATE SET t.region = s.region, t.amount = s.amount
              |WHEN NOT MATCHED THEN
              |  INSERT (id, region, amount) VALUES (s.id, s.region, s.amount)
              |""".stripMargin)
        }

        val jvmBefore = countSnapshots(jvmTable)
        withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
          run(jvmTable)
        }
        assert(countSnapshots(jvmTable) - jvmBefore == 1L)

        val snapshot = withNativeEnabled {
          captureWrite(cometTable) {
            run(cometTable)
          }
        }
        assert(snapshot.snapshotDelta == 1L, s"unexpected snapshot count: $snapshot")

        val deltaWrites = snapshot.plans.flatMap { plan =>
          collectWithSubqueries(plan) {
            case writer: IcebergWriteExec if writer.dispatch.isInstanceOf[PositionDeltaWrite] =>
              writer
          }
        }
        assert(
          deltaWrites.nonEmpty,
          s"expected PositionDeltaWrite dispatch. Plans:\n${snapshot.plans.mkString("\n--\n")}")
        assert(
          deltaWrites.forall { writer =>
            IcebergReflection
              .getOuterSparkWrite(writer.batchWrite)
              .flatMap(IcebergReflection.getTableFromIcebergWrite)
              .isDefined
          },
          "expected PositionDelta batch writes to expose their Iceberg table")

        val nativeWrites = snapshot.plans.flatMap { plan =>
          collectWithSubqueries(plan) { case writer: CometIcebergWriteExec => writer }
        }
        assert(
          nativeWrites.isEmpty,
          "WriteDelta must stay on Iceberg's JVM DeltaWriter. Plans:\n" +
            snapshot.plans.mkString("\n--\n"))

        def rows(table: String): Seq[Row] =
          spark
            .sql(s"SELECT id, region, amount FROM $catalog.$ns.$table ORDER BY id")
            .collect()
            .toSeq

        assert(
          rows(cometTable) == rows(jvmTable),
          s"$command result differs from the stock Iceberg JVM path")

        val summaryPrefix = command match {
          case "DELETE" => "spark.delete."
          case "UPDATE" => "spark.update."
          case "MERGE" => "spark.merge-into."
        }
        def rowLevelSummary(table: String): Map[String, String] =
          spark
            .sql(s"SELECT summary FROM $catalog.$ns.$table.snapshots " +
              "ORDER BY committed_at DESC LIMIT 1")
            .collect()(0)
            .getMap[String, String](0)
            .filter { case (key, _) => key.startsWith(summaryPrefix) }
            .toMap

        val cometSummary = rowLevelSummary(cometTable)
        val jvmSummary = rowLevelSummary(jvmTable)
        assert(
          cometSummary == jvmSummary,
          s"$command snapshot summary differs from the stock Iceberg JVM path: " +
            s"Comet=$cometSummary JVM=$jvmSummary")
        val summaryExpected =
          (command == "MERGE" && isSpark41Plus) ||
            ((command == "DELETE" || command == "UPDATE") && isSpark42Plus)
        if (summaryExpected) {
          assert(
            cometSummary.nonEmpty,
            s"expected Spark row-level summary metrics for $command, got $cometSummary")
        }
      }
    }
  }

  test("WriteDelta with a required-field assertion reports the JVM writer reason") {
    assume(icebergAvailable)
    withIcebergCatalog { _ =>
      val candidate = "delta_required_candidate"
      val reference = "delta_required_reference"
      Seq(candidate, reference).foreach { table =>
        sql(s"""CREATE TABLE cat.db.$table (id INT NOT NULL, region STRING, amount DOUBLE)
          |USING iceberg PARTITIONED BY (region)
          |TBLPROPERTIES ('format-version'='2', 'write.update.mode'='merge-on-read',
          |'write.update.distribution-mode'='none', 'write.spark.fanout.enabled'='true')
          |""".stripMargin)
        sql(s"INSERT INTO cat.db.$table VALUES (1, 'a', 10.0), (2, 'a', 20.0)")
      }
      def update(table: String): Unit = {
        sql(s"UPDATE cat.db.$table SET id = CAST(amount AS INT) WHERE id = 1")
      }
      withSessionConf(CometConf.COMET_ENABLED.key -> Some("false")) {
        update(reference)
      }
      val snapshot = withSessionConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> Some("false"),
        CometConf.COMET_ICEBERG_NATIVE_WRITE_ENABLED.key -> Some("true")) {
        captureWrite(candidate)(update(candidate))
      }
      assert(snapshot.snapshotDelta == 1)
      val (_, writers) = collectIcebergWriteOps(snapshot.plans)
      assert(writers.nonEmpty && writers.forall(_.dispatch.isInstanceOf[PositionDeltaWrite]))
      assert(
        writers.forall(w =>
          find(w.child) { plan =>
            plan.expressions.exists(_.exists(_.isInstanceOf[AssertNotNull]))
          }.nonEmpty),
        snapshot.plans.mkString("\n"))
      assertWriteFallback(snapshot.plans, "WriteDelta executes through the JVM DeltaWriter")
      assert(snapshot.plans.forall(p => find(p)(_.isInstanceOf[CometIcebergWriteExec]).isEmpty))
      withSessionConf(CometConf.COMET_ENABLED.key -> Some("false")) {
        checkAnswer(
          sql(s"SELECT * FROM cat.db.$candidate"),
          sql(s"SELECT * FROM cat.db.$reference"))
      }

      // Iceberg implements UPDATE as delete plus insert. Spark puts the assertion in Expand,
      // which cannot reach the writer's Project-based bridge check. Feed the real delta writer
      // the shape that would otherwise reach that check, without executing the probe.
      withTempPath { path =>
        sql("SELECT 1 AS id").write.parquet(path.toString)
        val parquet = spark.read.parquet(path.toString)
        val source = find(parquet.queryExecution.executedPlan)(
          _.isInstanceOf[CometNativeScanExec])
          .getOrElse(fail("Expected a Comet Parquet scan for the position-delta planning probe"))
        val id = source.output.head
        assert(id.nullable)
        val projection = ProjectExec(
          Seq(Alias(AssertNotNull(id, Seq("id")), id.name)()),
          ColumnarToRowExec(source))
        val reasons = mutable.ListBuffer.empty[String]
        assert(CometSparkToColumnarExec.isRowConversionSupported(projection, reasons), reasons)
        val writer = writers.head
        val probe =
          IcebergWriteExec(writer.batchWrite, writer.output, projection, writer.dispatch)
        val planned =
          withSessionConf(CometConf.COMET_ICEBERG_NATIVE_WRITE_ENABLED.key -> Some("true")) {
            CometExecRule(spark).apply(probe)
          }
        val result = assertJvmRequiredWrite(Seq(planned))
        assert(
          result.forall(w => find(w.child)(_.isInstanceOf[CometSparkToColumnarExec]).isEmpty),
          planned)
        assertWriteFallback(Seq(planned), "WriteDelta executes through the JVM DeltaWriter")
        val explanation = new ExtendedExplainInfo().generateExtendedInfo(planned)
        assert(
          !explanation.contains("could not resolve the effective writer constraints"),
          s"Unexpected row-constraint fallback for PositionDeltaWrite:\n$explanation")
      }
    }
  }

  test("sanity check: Spark's default DELETE path works against a Hadoop catalog") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withIcebergCatalog { _ =>
      withSQLConf(CometConf.COMET_ICEBERG_WRITE_SPLIT_OPERATOR_ENABLED.key -> "false") {
        createTable(
          "spark_cow_delete",
          partitionSpec = "",
          properties = Some("'write.delete.mode'='copy-on-write'"))
        coalesceInsert(
          "spark_cow_delete",
          Seq((1, "us-east", 10.0), (2, "us-west", 20.0), (3, "eu", 30.0), (4, "us-east", 40.0)))
        spark.sql("DELETE FROM cat.db.spark_cow_delete WHERE id = 2")
        assertRows("spark_cow_delete", expectedIds = Seq(1, 3, 4))
      }
    }
  }

  // The split flag is a testing setting, so an application turns Comet's Iceberg writes off with
  // spark.comet.write.iceberg.enabled alone. The suite already pins that flag off.
  test("spark.comet.write.iceberg.enabled=false plans Spark's V2ExistingTableWriteExec") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withIcebergCatalog { _ =>
      createTable("disabled_conf", partitionSpec = "")

      val snapshot = captureWrite("disabled_conf") {
        withSessionConf(CometConf.COMET_ICEBERG_WRITE_SPLIT_OPERATOR_ENABLED.key -> None) {
          spark.sql("INSERT INTO cat.db.disabled_conf VALUES (1, 'us-east', 10.5)")
        }
      }
      val (commits, writes) = collectIcebergWriteOps(snapshot.plans)
      assert(commits.isEmpty, s"unexpected IcebergCommitExec: $commits")
      assert(writes.isEmpty, s"unexpected IcebergWriteExec: $writes")
      assertRows("disabled_conf", expectedIds = Seq(1))
    }
  }

  // --- Round-trip parity vs Spark default path ---------------------------------------------------

  // --- Native acceleration --------------------------------------------------------------------

  test("native acceleration: AppendData INSERT FROM SELECT") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      createTable("native_source", partitionSpec = "")
      createTable("native_target", partitionSpec = "")
      spark.sql(
        "INSERT INTO cat.db.native_source VALUES " +
          "(1, 'us-east', 10.5), (2, 'us-west', 20.3), (3, 'eu', 30.7)")
      assertNativeWriteEngages("native_target", Seq(1, 2, 3)) {
        spark.sql(
          "INSERT INTO cat.db.native_target SELECT id, region, amount FROM cat.db.native_source")
      }
    }
  }

  test("native acceleration: AppendData unpartitioned VALUES") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      createTable("native_append_values", partitionSpec = "")
      assertNativeWriteEngages("native_append_values", Seq(1, 2, 3)) {
        spark.sql(
          "INSERT INTO cat.db.native_append_values VALUES " +
            "(1, 'us-east', 10.5), (2, 'us-west', 20.3), (3, 'eu', 30.7)")
      }
    }
  }

  // A Comet shuffle directly under the native write is decoded inside the write's native plan by
  // a `ShuffleScan`, rather than decoded in the JVM and imported again over FFI. Under AQE the
  // write's child is the shuffle stage or a coalesced read of it. Without AQE, Comet reads no
  // shuffle directly, so the write keeps its FFI `Scan`. Each case is written twice, with direct
  // read on and off, so the two input paths are checked against each other as well as the source.
  test("native acceleration: a write over a shuffle decodes the shuffle blocks natively") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      val columns = "id BIGINT, s STRING, d DOUBLE, st STRUCT<a: INT, b: STRING>, " +
        "arr ARRAY<INT>, m MAP<STRING, INT>, dt DATE, ts TIMESTAMP, ntz TIMESTAMP_NTZ, " +
        "dec DECIMAL(12, 3), bin BINARY, b BOOLEAN, f FLOAT, " +
        "nested ARRAY<STRUCT<x: INT, y: STRING>>, " +
        "deep STRUCT<k: MAP<STRING, ARRAY<INT>>, v: INT>"
      spark.sql(s"CREATE TABLE $catalog.$ns.shuffle_src ($columns) USING iceberg")
      spark.sql(s"""
        INSERT INTO $catalog.$ns.shuffle_src
        SELECT id,
          CASE WHEN id % 7 = 0 THEN NULL
            WHEN id % 5 = 0 THEN CONCAT('日本語-', CAST(id AS STRING))
            WHEN id % 3 = 0 THEN CONCAT('é😀-', CAST(id AS STRING))
            ELSE CONCAT('s', CAST(id AS STRING)) END,
          CASE id % 11 WHEN 0 THEN NULL WHEN 1 THEN CAST('NaN' AS DOUBLE) WHEN 2 THEN -0.0D
            WHEN 3 THEN CAST('Infinity' AS DOUBLE) WHEN 4 THEN CAST('-Infinity' AS DOUBLE)
            ELSE id / 3.0 END,
          IF(id % 13 = 0, NULL,
            NAMED_STRUCT('a', CAST(id AS INT), 'b', IF(id % 2 = 0, NULL, CAST(id AS STRING)))),
          IF(id % 17 = 0, NULL, ARRAY(CAST(id AS INT), NULL)),
          IF(id % 19 = 0, NULL, MAP(CAST(id AS STRING), CAST(id AS INT))),
          CASE WHEN id % 23 = 0 THEN NULL
            WHEN id % 23 = 1 THEN DATE '1900-01-01'
            WHEN id % 23 = 2 THEN DATE '1969-12-31'
            WHEN id % 23 = 3 THEN DATE '9999-12-31'
            ELSE DATE_ADD(DATE '1970-01-01', CAST(id * 7 AS INT)) END,
          CASE WHEN id % 29 = 0 THEN NULL
            WHEN id % 29 = 1 THEN TIMESTAMP_MICROS(-2208988800000000)
            WHEN id % 29 = 2 THEN TIMESTAMP_MICROS(-1)
            WHEN id % 29 = 3 THEN TIMESTAMP_MICROS(253402300799999999)
            ELSE TIMESTAMP_MICROS(id * 1000003) END,
          CASE WHEN id % 31 = 0 THEN NULL
            WHEN id % 31 = 1 THEN CAST(TIMESTAMP_MICROS(-2208988800000000) AS TIMESTAMP_NTZ)
            WHEN id % 31 = 2 THEN CAST(TIMESTAMP_MICROS(253402300799999999) AS TIMESTAMP_NTZ)
            ELSE CAST(TIMESTAMP_MICROS(id * 999983) AS TIMESTAMP_NTZ) END,
          IF(id % 37 = 0, NULL, CAST(CAST(id AS DECIMAL(12, 3)) / 7 AS DECIMAL(12, 3))),
          IF(id % 41 = 0, NULL, CAST(CONCAT('b', CAST(id AS STRING)) AS BINARY)),
          IF(id % 43 = 0, NULL, id % 2 = 0),
          CASE id % 10 WHEN 0 THEN CAST('NaN' AS FLOAT) WHEN 1 THEN CAST(-0.0D AS FLOAT)
            WHEN 2 THEN CAST('Infinity' AS FLOAT) WHEN 3 THEN CAST('-Infinity' AS FLOAT)
            WHEN 4 THEN NULL ELSE CAST(id AS FLOAT) / 3 END,
          IF(id % 47 = 0, NULL,
            ARRAY(NAMED_STRUCT('x', CAST(id AS INT), 'y', CONCAT('日', CAST(id AS STRING))),
              NULL, NAMED_STRUCT('x', CAST(NULL AS INT), 'y', CAST(NULL AS STRING)))),
          IF(id % 53 = 0, NULL,
            NAMED_STRUCT('k', IF(id % 2 = 0, MAP('a', ARRAY(CAST(id AS INT), NULL), 'b', ARRAY()),
              CAST(NULL AS MAP<STRING, ARRAY<INT>>)), 'v', CAST(id AS INT)))
        FROM range(0, 2000)""")

      // (case, hint, filter, AQE on, the write's leaf when direct read is on, extra confs).
      // REBALANCE runs on Comet's JVM columnar shuffle, which writes the same block format as
      // native shuffle. The `empty_partitions` case keeps 64 reducer partitions, of which the
      // filter leaves at most five with rows, so most `ShuffleScan`s reach the end of their input
      // without a block while the writer still emits its payload row.
      val cases = Seq(
        ("stage", "REPARTITION(8, id)", "", true, "SHUFFLE_SCAN", Seq.empty[(String, String)]),
        ("coalesced", "REPARTITION(id)", "", true, "SHUFFLE_SCAN", Seq.empty[(String, String)]),
        ("columnar", "REBALANCE", "", true, "SHUFFLE_SCAN", Seq.empty[(String, String)]),
        (
          "empty_partitions",
          "REPARTITION(64, id)",
          "WHERE id < 5",
          true,
          "SHUFFLE_SCAN",
          Seq(SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false")),
        // The timestamp columns hold instants, so a session time zone must not change what the
        // shuffle blocks decode to.
        (
          "non_utc_session",
          "REPARTITION(8, id)",
          "",
          true,
          "SHUFFLE_SCAN",
          Seq(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles")),
        ("no_aqe", "REPARTITION(8, id)", "", false, "SCAN", Seq.empty[(String, String)]))
      cases.foreach { case (name, hint, filter, adaptive, directReadLeaf, extraConfs) =>
        val expected =
          spark.sql(s"SELECT * FROM $catalog.$ns.shuffle_src $filter").collect().toSeq
        val fileRecordCounts = Seq(true, false).map { directRead =>
          val table = s"shuffle_${name}_$directRead"
          spark.sql(s"CREATE TABLE $catalog.$ns.$table ($columns) USING iceberg")
          // `withSQLConf` returns Unit on Spark 3.x, so it wraps only the statement.
          val snapshot = withNativeEnabled {
            captureWrite(table) {
              withSQLConf(
                (Seq(
                  SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString,
                  CometConf.COMET_SHUFFLE_DIRECT_READ_ENABLED.key -> directRead.toString) ++
                  extraConfs): _*) {
                spark.sql(s"INSERT INTO $catalog.$ns.$table " +
                  s"SELECT /*+ $hint */ * FROM $catalog.$ns.shuffle_src $filter")
              }
            }
          }
          assert(
            snapshot.snapshotDelta == 1L,
            s"$table: expected 1 commit, got ${snapshot.snapshotDelta}")
          val leaves = snapshot.plans.flatMap { plan =>
            collectWithSubqueries(plan) { case write: CometIcebergWriteExec =>
              CometExec.nativeLeaves(write.nativeOp).map(_.getOpStructCase.name)
            }
          }
          val expectedLeaf = if (directRead) directReadLeaf else "SCAN"
          assert(
            leaves == Seq(Seq(expectedLeaf)),
            s"$table: expected the write to read its input with $expectedLeaf, got $leaves. " +
              s"Plans:\n${snapshot.plans.mkString("\n--\n")}")
          // The case is only the coalesced one if AQE coalesced the reducer partitions.
          if (name == "coalesced") {
            val coalesced = snapshot.plans.flatMap { plan =>
              collectWithSubqueries(plan) { case read: AQEShuffleReadExec =>
                read.hasCoalescedPartition
              }
            }
            assert(
              coalesced.contains(true),
              s"$table: expected a coalesced shuffle read. Plans:\n${snapshot.plans.mkString("\n--\n")}")
          }
          checkAnswer(spark.table(s"$catalog.$ns.$table"), expected)
          spark
            .sql(s"SELECT record_count FROM $catalog.$ns.$table.files ORDER BY record_count")
            .collect()
            .map(_.getLong(0))
            .toSeq
        }
        assert(
          fileRecordCounts.distinct.length == 1,
          s"$name: data file record counts differ between direct read on and off: " +
            fileRecordCounts)
      }
    }
  }

  // The scheduler probe's RDD cannot wrap a shuffle that the write reads directly, because the
  // direct read needs the shuffle RDD itself. The probe still has to run before each task reads
  // its input, and the shuffle fetch is part of reading it.
  test(
    "native acceleration: the scheduler probe runs for a write that reads a shuffle directly") {
    val table = "scheduler_shuffle_direct"
    withSchedulerProbeSource(table) { source =>
      ShuffleReadProbe.reset()
      val snapshot = IcebergSchedulerTestProbe.withProbe(ShuffleReadProbe) {
        withNativeEnabled {
          captureWrite(table) {
            withSQLConf(
              SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
              SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
              CometConf.COMET_SHUFFLE_DIRECT_READ_ENABLED.key -> "true") {
              spark.read
                .parquet(source.getAbsolutePath)
                .repartition(4, org.apache.spark.sql.functions.col("id"))
                .writeTo(s"$catalog.$ns.$table")
                .append()
            }
          }
        }
      }
      val leaves = snapshot.plans.flatMap { plan =>
        collectWithSubqueries(plan) { case write: CometIcebergWriteExec =>
          CometExec.nativeLeaves(write.nativeOp).map(_.getOpStructCase.name)
        }
      }
      assert(leaves == Seq(Seq("SHUFFLE_SCAN")), leaves)
      assert(ShuffleReadProbe.partitions == Set(0, 1, 2, 3))
      assert(snapshot.snapshotDelta == 1L)
      assertRows(table, 0 until 5000)
    }
  }

  for (adaptive <- Seq(false, true)) {
    test(s"transition-heavy fallback preserves Iceberg writes with AQE=$adaptive") {
      assumeNativeAcceleration()
      withIcebergCatalog { _ =>
        val suffix = if (adaptive) "aqe" else "no_aqe"
        val nativeTable = s"transition_native_$suffix"
        val fallbackTable = s"transition_fallback_$suffix"
        createTable(nativeTable, partitionSpec = "")
        createTable(fallbackTable, partitionSpec = "")
        val values = "(1, 'us-east', 10.5), (2, 'us-west', 20.3), (3, 'eu', 30.7)"

        withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString,
          CometConf.COMET_EXEC_TRANSITION_REVERT_ENABLED.key -> "false") {
          assertNativeWriteEngages(nativeTable, Seq(1, 2, 3)) {
            spark.sql(s"INSERT INTO $catalog.$ns.$nativeTable VALUES $values")
          }
        }

        withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString,
          CometConf.COMET_EXEC_TRANSITION_REVERT_ENABLED.key -> "true",
          CometConf.COMET_EXEC_TRANSITION_REVERT_MAX_TRANSITIONS.key -> "0") {
          assertNativeWriteDoesNotEngage(fallbackTable, Seq(1, 2, 3)) {
            spark.sql(s"INSERT INTO $catalog.$ns.$fallbackTable VALUES $values")
          }
        }
      }
    }
  }

  // An unpartitioned INSERT never puts an exchange under the write, so it misses #6152: with AQE
  // off, unwrapping a transition that sits on a shuffle used to keep walking into the map stage.
  // The IN-subquery on a partitioned copy-on-write DELETE is the plan that does, and the AQE-off
  // case is the one that fails with `ColumnarBatch cannot be cast to InternalRow`.
  // `us-west` keeps a row after deleting id 2. An emptied partition makes the rewrite emit
  // nothing, and AQE then replaces the write input with an empty LocalTableScan, so the executed
  // plan no longer contains the shuffle this test is checking for.
  for (adaptive <- Seq(false, true)) {
    test(s"transition-heavy fallback preserves partitioned CoW deletes with AQE=$adaptive") {
      assumeNativeAcceleration()
      withIcebergCatalog { warehouseDir =>
        val suffix = if (adaptive) "aqe" else "no_aqe"
        val nativeTable = s"transition_cow_native_$suffix"
        val fallbackTable = s"transition_cow_fallback_$suffix"
        val props = Some("'write.delete.mode'='copy-on-write'")
        val spec = "PARTITIONED BY (region)"
        createTable(nativeTable, spec, props)
        createTable(fallbackTable, spec, props)
        val seed =
          Seq(
            (1, "us-east", 10.0),
            (2, "us-west", 20.0),
            (3, "eu", 30.0),
            (4, "us-east", 40.0),
            (5, "us-west", 50.0))
        withSQLConf(CometConf.COMET_ICEBERG_WRITE_SPLIT_OPERATOR_ENABLED.key -> "false") {
          coalesceInsert(nativeTable, seed)
          coalesceInsert(fallbackTable, seed)
        }
        def delete(table: String): Unit =
          spark.sql(
            s"DELETE FROM $catalog.$ns.$table WHERE id IN " +
              "(SELECT col1 FROM VALUES (2) AS t(col1))")

        withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString,
          CometConf.COMET_EXEC_TRANSITION_REVERT_ENABLED.key -> "false") {
          assertNativeWriteEngages(nativeTable, Seq(1, 3, 4, 5)) {
            delete(nativeTable)
          }
        }

        withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString,
          CometConf.COMET_EXEC_TRANSITION_REVERT_ENABLED.key -> "true",
          CometConf.COMET_EXEC_TRANSITION_REVERT_MAX_TRANSITIONS.key -> "0") {
          val snapshot = withNativeEnabled {
            captureWrite(fallbackTable)(delete(fallbackTable))
          }
          assertExactlyOneCommit(snapshot)
          val nativeExecs = snapshot.plans.flatMap { plan =>
            collectWithSubqueries(plan) { case e: CometIcebergWriteExec => e }
          }
          assert(
            nativeExecs.isEmpty,
            "transition reversion should restore IcebergWriteExec. Plans:\n" +
              snapshot.plans.mkString("\n--\n"))
          // AdaptiveSparkPlanExec is a leaf, so only the AQE-aware collect reaches the exchange.
          val hasExchange = snapshot.plans.exists { plan =>
            collect(plan) { case _: ShuffleExchangeLike => true }.nonEmpty
          }
          assert(
            hasExchange,
            "the delete must keep a shuffle under the write. Plans:\n" +
              snapshot.plans.mkString("\n--\n"))
          assertRows(fallbackTable, Seq(1, 3, 4, 5))
        }

        val nativeDirs = partitionDirs(warehouseDir, nativeTable)
        val fallbackDirs = partitionDirs(warehouseDir, fallbackTable)
        assert(
          fallbackDirs == nativeDirs,
          s"partition layout fallback=$fallbackDirs native=$nativeDirs")
      }
    }
  }

  // What Iceberg's Spark writer stamps for `sort_order_id` on appended files changed across
  // releases: through 1.10 `SparkWrite$WriterFactory` never wires the table sort order (files
  // get 0 even on a sorted table); 1.11 added `SparkWriteConf.outputSortOrderId` and stamps the
  // resolved order id. The native path reflects the resolver when present and defaults to 0
  // otherwise, so pin parity against the JVM writer on the same runtime instead of a literal.
  test("native acceleration: appended files carry the same sort_order_id as the JVM writer") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      // WRITE ORDERED BY (provided by IcebergSparkSessionExtensions, enabled in this suite)
      // bumps the table's sort order id to a non-default value (1).
      Seq("sorted_native", "sorted_jvm").foreach { t =>
        createTable(t, partitionSpec = "")
        spark.sql(s"ALTER TABLE cat.db.$t WRITE ORDERED BY id")
      }
      val insert = (t: String) =>
        spark.sql(
          s"INSERT INTO cat.db.$t VALUES " +
            "(3, 'eu', 30.7), (1, 'us-east', 10.5), (2, 'us-west', 20.3)")
      assertNativeWriteEngages("sorted_native", Seq(1, 2, 3))(insert("sorted_native"))
      insert("sorted_jvm")

      def sortOrderIds(t: String): Set[Int] = spark
        .sql(s"SELECT DISTINCT sort_order_id FROM cat.db.$t.data_files")
        .collect()
        .map(_.getInt(0))
        .toSet
      val nativeIds = sortOrderIds("sorted_native")
      val jvmIds = sortOrderIds("sorted_jvm")
      assert(nativeIds == jvmIds, s"native sort_order_ids $nativeIds != JVM $jvmIds")
      assert(nativeIds.size == 1, s"expected one distinct sort_order_id, got $nativeIds")
    }
  }

  test("native acceleration: AppendData partitioned by identity") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      createTable("native_append_part", partitionSpec = "PARTITIONED BY (region)")
      assertNativeWriteEngages("native_append_part", Seq(1, 2, 3)) {
        spark.sql(
          "INSERT INTO cat.db.native_append_part VALUES " +
            "(1, 'us-east', 10.5), (2, 'us-east', 20.3), (3, 'eu', 30.7)")
      }
    }
  }

  test("native acceleration: OverwriteByExpression (INSERT OVERWRITE STATIC)") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      createTable("native_overwrite_static", partitionSpec = "")
      spark.sql(
        "INSERT INTO cat.db.native_overwrite_static VALUES " +
          "(1, 'old', 1.0), (2, 'old', 2.0), (3, 'old', 3.0)")
      assertNativeWriteEngages("native_overwrite_static", Seq(10, 11)) {
        withSQLConf("spark.sql.sources.partitionOverwriteMode" -> "STATIC") {
          spark.sql(
            "INSERT OVERWRITE cat.db.native_overwrite_static VALUES " +
              "(10, 'new', 100.0), (11, 'new', 110.0)")
        }
      }
    }
  }

  test("native acceleration: OverwritePartitionsDynamic") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      createTable("native_overwrite_dyn", partitionSpec = "PARTITIONED BY (region)")
      spark.sql(
        "INSERT INTO cat.db.native_overwrite_dyn VALUES " +
          "(1, 'us-east', 1.0), (2, 'us-west', 2.0), (3, 'eu', 3.0)")
      assertNativeWriteEngages("native_overwrite_dyn", Seq(2, 3, 10)) {
        withSQLConf("spark.sql.sources.partitionOverwriteMode" -> "DYNAMIC") {
          spark.sql("INSERT OVERWRITE cat.db.native_overwrite_dyn VALUES (10, 'us-east', 100.0)")
        }
      }
    }
  }

  test("native acceleration: ReplaceData (CoW DELETE)") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      createTable(
        "native_cow_delete",
        partitionSpec = "",
        properties = Some("'write.delete.mode'='copy-on-write'"))
      // Seed via the JVM path so the assertion isolates native engagement to the DELETE.
      withSQLConf(CometConf.COMET_ICEBERG_WRITE_SPLIT_OPERATOR_ENABLED.key -> "false") {
        coalesceInsert(
          "native_cow_delete",
          Seq((1, "us-east", 10.0), (2, "us-west", 20.0), (3, "eu", 30.0), (4, "us-east", 40.0)))
      }
      assertNativeWriteEngages("native_cow_delete", Seq(1, 3, 4)) {
        spark.sql("DELETE FROM cat.db.native_cow_delete WHERE id = 2")
      }
    }
  }

  // Format version 3 makes row lineage mandatory, but iceberg-java writes lineage columns into
  // data files only when it rewrites existing rows: copy-on-write DML and rewrite_data_files, on
  // Iceberg 1.10+. An append or an overwrite writes the data columns alone, and the driver gives
  // the new rows their ids at commit time, so those writes stay native on a v3 table.
  test("native acceleration: format-version=3 appends and overwrites match iceberg-java") {
    assumeNativeAcceleration()
    withIcebergCatalog { warehouseDir =>
      Seq("v3_native", "v3_jvm").foreach { t =>
        createTable(
          t,
          partitionSpec = "PARTITIONED BY (region)",
          properties = Some("'format-version'='3'"))
      }
      // Eight partitions, so a writer that orders them differently cannot match by luck.
      val values = (1 to 32).map(i => s"($i, 'r${i % 8}', ${i * 1.5})").mkString(", ")
      def append(t: String): Unit = spark.sql(s"INSERT INTO $catalog.$ns.$t VALUES $values")
      def overwrite(t: String): Unit =
        withSQLConf("spark.sql.sources.partitionOverwriteMode" -> "DYNAMIC") {
          spark.sql(s"INSERT OVERWRITE $catalog.$ns.$t VALUES (100, 'r0', 1.0), (101, 'r1', 2.0)")
        }
      // The overwrite replaces partitions r0 and r1.
      val survivors = (1 to 32).filter(_ % 8 > 1)
      assertNativeWriteEngages("v3_native", 1 to 32)(append("v3_native"))
      assertNativeWriteEngages("v3_native", survivors ++ Seq(100, 101))(overwrite("v3_native"))
      append("v3_jvm")
      overwrite("v3_jvm")

      def rows(table: String)(query: String => String): Seq[Row] =
        spark.sql(query(s"$catalog.$ns.$table")).collect().toSeq
      def assertSameAsJvm(query: String => String): Seq[Row] = {
        val native = rows("v3_native")(query)
        val jvm = rows("v3_jvm")(query)
        assert(native == jvm, s"native ${native.mkString} != JVM ${jvm.mkString}")
        native
      }
      assertSameAsJvm(t => s"SELECT * FROM $t ORDER BY id")
      val nativeDirs = partitionDirs(warehouseDir, "v3_native")
      assert(nativeDirs == partitionDirs(warehouseDir, "v3_jvm"), s"native: $nativeDirs")
      // Aggregated per partition, so the comparison does not depend on how a write splits into
      // tasks.
      assertSameAsJvm(t => s"""
        SELECT
          partition.region,
          sum(record_count),
          min(readable_metrics.id.lower_bound),
          max(readable_metrics.id.upper_bound),
          sum(readable_metrics.amount.value_count),
          min(readable_metrics.amount.lower_bound),
          max(readable_metrics.amount.upper_bound)
        FROM $t.data_files
        GROUP BY partition.region
        ORDER BY partition.region
      """)

      // Spark exposes the lineage columns from Iceberg 1.10 on. The id a row gets follows the
      // order of the files in its commit, which follows task completion order for either writer,
      // so compare the commit each row came from rather than the id itself: the append hands out
      // ids below 32 and the overwrite ids from 32 on.
      if (icebergVersionAtLeast(1, 10)) {
        val lineage = assertSameAsJvm(t => s"""
          SELECT id, _last_updated_sequence_number, _row_id < 32 FROM $t ORDER BY id
        """)
        val expected = survivors.map(id => Row(id, 1L, true)) ++
          Seq(Row(100, 2L, false), Row(101, 2L, false))
        assert(lineage == expected, s"lineage: ${lineage.mkString}")
        val distinct = rows("v3_native")(t => s"SELECT count(DISTINCT _row_id) FROM $t")
        assert(distinct == Seq(Row(expected.length.toLong)), s"duplicate row ids: $distinct")
      }
    }
  }

  // With one file per commit the row ids are deterministic: a v3 commit gives its new rows the
  // next unused ids in file order, and each row inherits the sequence number of the commit that
  // wrote it. Copy-on-write DML on Iceberg 1.10+ writes those values into the rewritten files,
  // which the native writer does not do, so the UPDATE stays on iceberg-java and has to read the
  // ids of the natively written rows back unchanged.
  test("native acceleration: format-version=3 row lineage matches iceberg-java") {
    assumeNativeAcceleration()
    assume(icebergVersionAtLeast(1, 10), "Spark reads Iceberg row lineage from Iceberg 1.10 on")
    withIcebergCatalog { _ =>
      Seq("lineage_native", "lineage_jvm").foreach { t =>
        createTable(
          t,
          partitionSpec = "",
          properties = Some("'format-version'='3', 'write.update.mode'='copy-on-write'"))
      }
      Seq(
        Seq((1, "us-east", 10.0), (2, "us-west", 20.0), (3, "eu", 30.0)),
        Seq((4, "us-east", 40.0), (5, "eu", 50.0))).foreach { batch =>
        val snapshot = withNativeEnabled {
          captureWrite("lineage_native")(coalesceInsert("lineage_native", batch))
        }
        assert(snapshot.snapshotDelta == 1L)
        val engaged = snapshot.plans.exists { p =>
          collectWithSubqueries(p) { case e: CometIcebergWriteExec => e }.nonEmpty
        }
        assert(engaged, s"expected a native append:\n${snapshot.plans.mkString("\n--\n")}")
        coalesceInsert("lineage_jvm", batch)
      }

      def lineage(table: String): Seq[(Int, Long, Long)] =
        spark
          .sql("SELECT id, _row_id, _last_updated_sequence_number " +
            s"FROM $catalog.$ns.$table ORDER BY id")
          .collect()
          .map(r => (r.getInt(0), r.getLong(1), r.getLong(2)))
          .toSeq
      val appended = Seq((1, 0L, 1L), (2, 1L, 1L), (3, 2L, 1L), (4, 3L, 2L), (5, 4L, 2L))
      assert(lineage("lineage_native") == appended)
      assert(lineage("lineage_jvm") == appended)

      def update(table: String): Unit =
        spark.sql(s"UPDATE $catalog.$ns.$table SET amount = amount * 2 WHERE id = 2")
      val snapshot = withNativeEnabled {
        captureWrite("lineage_native")(update("lineage_native"))
      }
      assert(snapshot.snapshotDelta == 1L)
      val (_, writes) = collectIcebergWriteOps(snapshot.plans)
      assert(
        writes.nonEmpty,
        s"expected the UPDATE to keep IcebergWrite:\n${snapshot.plans.mkString("\n--\n")}")
      writes.foreach { write =>
        CometIcebergNativeWrite.getSupportLevel(write) match {
          case Unsupported(Some(reason)) => assert(reason.contains("_row_id"), reason)
          case other => fail(s"expected the lineage write to fall back, got $other")
        }
      }
      update("lineage_jvm")
      // The updated row keeps its id and takes the UPDATE's sequence number. The other rows of
      // the rewritten file keep both.
      val updated = Seq((1, 0L, 1L), (2, 1L, 3L), (3, 2L, 1L), (4, 3L, 2L), (5, 4L, 2L))
      assert(lineage("lineage_native") == updated)
      assert(lineage("lineage_jvm") == updated)
    }
  }

  // A v3 column can carry initial and write defaults. From Iceberg 1.11 Spark fills a write
  // default in at analysis, so both writers receive the same rows; Iceberg 1.10 does not expose
  // defaults to Spark, which then rejects an INSERT that omits the column. Iceberg rebuilds the
  // write schema from Spark's, which drops the defaults today; if it ever keeps them, they reach
  // iceberg-rust in the schema JSON and this covers parsing them.
  test("native acceleration: a format-version=3 column with a default matches iceberg-java") {
    assumeNativeAcceleration()
    assume(icebergVersionAtLeast(1, 10), "Column defaults require Iceberg 1.10+")
    withIcebergCatalog { _ =>
      Seq("default_native", "default_jvm").foreach { t =>
        createTable(t, partitionSpec = "", properties = Some("'format-version'='3'"))
        addIcebergIntColumnWithDefault(loadIcebergTable(spark, catalog, ns, t), "c", 7)
        spark.sql(s"REFRESH TABLE $catalog.$ns.$t")
      }
      def insertAll(t: String): Unit =
        spark.sql(s"INSERT INTO $catalog.$ns.$t VALUES (1, 'us', 1.0, 5), (2, 'eu', 2.0, NULL)")
      def insertOmitting(t: String): Unit =
        spark.sql(s"INSERT INTO $catalog.$ns.$t (id, region, amount) VALUES (3, 'ap', 3.0)")
      val fillsWriteDefault = icebergVersionAtLeast(1, 11)
      assertNativeWriteEngages("default_native", Seq(1, 2))(insertAll("default_native"))
      if (fillsWriteDefault) {
        assertNativeWriteEngages("default_native", Seq(1, 2, 3))(insertOmitting("default_native"))
      }
      insertAll("default_jvm")
      if (fillsWriteDefault) insertOmitting("default_jvm")
      def rows(t: String): Seq[Row] =
        spark.sql(s"SELECT * FROM $catalog.$ns.$t ORDER BY id").collect().toSeq
      val native = rows("default_native")
      assert(native == rows("default_jvm"), s"native: ${native.mkString}")
    }
  }

  Seq(false, true).foreach { partitioned =>
    test(
      "native acceleration: a top-level unknown column matches iceberg-java " +
        s"(partitioned = $partitioned)") {
      assumeNativeAcceleration()
      assume(icebergVersionAtLeast(1, 10), "The unknown type requires Iceberg 1.10+")
      withIcebergCatalog { _ =>
        val nativeTable = s"unknown_native_$partitioned"
        val jvmTable = s"unknown_jvm_$partitioned"
        Seq(nativeTable, jvmTable).foreach { t =>
          createTable(t, partitionSpec = "", properties = Some("'format-version'='3'"))
          addIcebergColumn(loadIcebergTable(spark, catalog, ns, t), "u", icebergUnknownType())
          spark.sql(s"ALTER TABLE $catalog.$ns.$t ADD COLUMN tail STRING")
          // `tail` sits after `u`, so its partition source index shifts once `u` is pruned.
          if (partitioned) spark.sql(s"ALTER TABLE $catalog.$ns.$t ADD PARTITION FIELD tail")
          spark.sql(s"REFRESH TABLE $catalog.$ns.$t")
        }
        def insert(t: String): Unit =
          spark.sql(
            s"INSERT INTO $catalog.$ns.$t VALUES (1, 'us', 1.0, NULL, 'a'), (2, 'eu', 2.0, NULL, NULL)")
        assertNativeWriteEngages(nativeTable, Seq(1, 2))(insert(nativeTable))
        insert(jvmTable)
        def rows(t: String): Seq[Row] =
          spark.sql(s"SELECT * FROM $catalog.$ns.$t ORDER BY id").collect().toSeq
        assert(rows(nativeTable) == rows(jvmTable))
        // Neither writer puts `u` in the data file or its metrics.
        def footerColumns(t: String): Set[String] =
          spark
            .sql(s"SELECT file_path FROM $catalog.$ns.$t.files")
            .collect()
            .flatMap { r =>
              val reader = ParquetFileReader.open(HadoopInputFile
                .fromPath(new HadoopPath(r.getString(0)), spark.sessionState.newHadoopConf()))
              try reader.getFooter.getFileMetaData.getSchema.getPaths.asScala.map(_.mkString("."))
              finally reader.close()
            }
            .toSet
        assert(footerColumns(nativeTable) == Set("id", "region", "amount", "tail"))
        assert(footerColumns(jvmTable) == footerColumns(nativeTable))
        def metricIds(t: String): Seq[Row] =
          spark
            .sql("SELECT map_keys(column_sizes), map_keys(value_counts), " +
              s"map_keys(null_value_counts) FROM $catalog.$ns.$t.files")
            .collect()
            .toSeq
        assert(metricIds(nativeTable) == metricIds(jvmTable))
      }
    }
  }

  test("native acceleration: all-NULL plain columns beside an unknown column are written") {
    assumeNativeAcceleration()
    assume(icebergVersionAtLeast(1, 10), "The unknown type requires Iceberg 1.10+")
    withIcebergCatalog { _ =>
      val t = "all_null_beside_unknown"
      createTable(t, partitionSpec = "", properties = Some("'format-version'='3'"))
      addIcebergColumn(loadIcebergTable(spark, catalog, ns, t), "u", icebergUnknownType())
      spark.sql(s"REFRESH TABLE $catalog.$ns.$t")
      // Spark casts the untyped NULLs for `region` and `amount`, so only `u` arrives as Null.
      assertNativeWriteEngages(t, Seq(1, 2)) {
        spark.sql(
          s"INSERT INTO $catalog.$ns.$t SELECT CAST(id + 1 AS INT), NULL, NULL, NULL FROM range(2)")
      }
      assert(
        spark.sql(s"SELECT region, amount, u FROM $catalog.$ns.$t").collect().toSeq ==
          Seq.fill(2)(Row(null, null, null)))
    }
  }

  test("native acceleration: a partition sourced from an unknown column falls back") {
    assumeNativeAcceleration()
    assume(icebergVersionAtLeast(1, 10), "The unknown type requires Iceberg 1.10+")
    withIcebergCatalog { _ =>
      def createUnknownPartitioned(t: String): Unit = {
        createTable(t, partitionSpec = "", properties = Some("'format-version'='3'"))
        addIcebergColumn(loadIcebergTable(spark, catalog, ns, t), "u", icebergUnknownType())
        spark.sql(s"ALTER TABLE $catalog.$ns.$t ADD PARTITION FIELD u")
        spark.sql(s"REFRESH TABLE $catalog.$ns.$t")
      }
      def insert(t: String): Unit =
        spark.sql(
          s"INSERT INTO $catalog.$ns.$t VALUES (1, 'us', 1.0, NULL), (2, 'eu', 2.0, NULL)")
      if (icebergVersionAtLeast(1, 11)) {
        val t = "unknown_partition_source"
        createUnknownPartitioned(t)
        // The native writer prunes `u`, so its partition calculator could not resolve the source.
        assertNativeWriteDoesNotEngage(t, Seq(1, 2))(insert(t))
      } else {
        // iceberg-java 1.10 has no comparator for an `unknown` partition, so Spark's own write
        // fails. The fallback must fail the same way, which it only does in iceberg-java's writer.
        withNativeEnabled {
          assertFailsLikeSpark(
            "unknown_partition_source",
            expectedMessage = "cannot determine comparator for type: unknown") { t =>
            createUnknownPartitioned(t)
            intercept[Exception](insert(t))
          }
        }
      }
    }
  }

  test("native acceleration: a driver commit failure aborts all completed task files") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      val table = "native_commit_failure"
      createTable(table, partitionSpec = "")
      // Native writes stay off for the seed. The second append is a committed change after
      // `validateFrom`, so the overwrite below asks Iceberg for serializable validation from
      // that older snapshot. The check runs inside BatchWrite.commit, after the native tasks
      // have already written their data files, and the stale snapshot makes it fail every time.
      coalesceInsert(table, Seq((1, "us-east", 10.0)))
      val validateFrom = spark
        .sql(s"SELECT snapshot_id FROM $catalog.$ns.$table.snapshots")
        .first()
        .getLong(0)
      coalesceInsert(table, Seq((2, "us-west", 20.0)))

      val before = countSnapshots(table)
      val root = dataDir(table).toPath.toAbsolutePath

      def relativePath(location: String): String = {
        val uri = new java.net.URI(location)
        val file = if (uri.getScheme == null) new File(location) else new File(uri)
        root.relativize(file.toPath.toAbsolutePath).toString
      }

      def metadataFiles: Set[String] = spark
        .sql(s"SELECT file_path FROM $catalog.$ns.$table.files")
        .collect()
        .map(row => relativePath(row.getString(0)))
        .toSet

      val committedBefore = metadataFiles
      val physicalBefore = parquetFiles(root.toFile)
      assert(committedBefore.nonEmpty, "seed writes did not create a data file")
      assert(physicalBefore == committedBefore)

      val session = spark
      import session.implicits._
      val overwrite = Seq((2, "us-west", 99.0)).toDF("id", "region", "amount")
      val (failedPlans, error) = withNativeEnabled {
        captureFailedPlans(spark) {
          overwrite
            .coalesce(1)
            .writeTo(s"$catalog.$ns.$table")
            .option("isolation-level", "serializable")
            .option("validate-from-snapshot-id", validateFrom.toString)
            .overwrite($"id" === 2)
        }
      }

      assert(
        error.toSeq
          .flatMap(exceptionChain)
          .exists(t => Option(t.getMessage).exists(_.toLowerCase.contains("conflict"))),
        s"expected Iceberg commit-time conflict, got $error")
      val nativeWrites =
        failedPlans.flatMap(p => collectWithSubqueries(p) { case w: CometIcebergWriteExec => w })
      val commits =
        failedPlans.flatMap(p => collectWithSubqueries(p) { case c: IcebergCommitExec => c })
      assert(
        nativeWrites.nonEmpty && commits.nonEmpty,
        "failed overwrite did not use the native writer and Iceberg committer:\n" +
          failedPlans.mkString("\n--\n"))

      assert(countSnapshots(table) == before, "failed commit must not create a snapshot")
      assertRows(table, expectedIds = Seq(1, 2))
      val physical = parquetFiles(root.toFile)
      val referenced = metadataFiles
      assert(
        physical == physicalBefore,
        "commit failure changed data files: " +
          s"left ${physical -- physicalBefore}, missing ${physicalBefore -- physical}")
      assert(physical == referenced, s"orphan files: ${physical -- referenced}")
    }
  }

  // https://github.com/apache/datafusion-comet/issues/5689: the Iceberg CoW rewrite plan mixes a
  // Spark-columnar `BatchScan` with row-based joins/filters underneath the write, so the write's
  // subtree needs Spark to insert columnar-to-row transitions inside it. With AQE on those
  // transitions are re-inserted when each stage materialises, which is why every other Iceberg
  // suite in this file misses the problem; with AQE off the plan gets exactly one insertion pass
  // and a missed transition fails the task with
  // `ColumnarBatch cannot be cast to InternalRow`.
  test("native acceleration: ReplaceData (CoW DELETE) with AQE disabled") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      createTable(
        "native_cow_delete_no_aqe",
        partitionSpec = "PARTITIONED BY (region)",
        properties = Some("'write.delete.mode'='copy-on-write'"))
      withSQLConf(CometConf.COMET_ICEBERG_WRITE_SPLIT_OPERATOR_ENABLED.key -> "false") {
        coalesceInsert(
          "native_cow_delete_no_aqe",
          Seq((1, "us-east", 10.0), (2, "us-west", 20.0), (3, "eu", 30.0), (4, "us-east", 40.0)))
      }
      // The IN-subquery is what puts a row-based join between the columnar CoW scan and the
      // write, so the subtree genuinely needs a transition rather than being Comet-native
      // end to end.
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        val snapshot = withNativeEnabled {
          captureWrite("native_cow_delete_no_aqe") {
            spark.sql("DELETE FROM cat.db.native_cow_delete_no_aqe WHERE id IN " +
              "(SELECT col1 FROM VALUES (2) AS t(col1))")
          }
        }
        assert(
          snapshot.snapshotDelta == 1L,
          s"expected 1 commit via native path, got ${snapshot.snapshotDelta}")
        val nativeExecs = snapshot.plans.flatMap { p =>
          collectWithSubqueries(p) { case e: CometIcebergWriteExec => e }
        }
        assert(
          nativeExecs.nonEmpty,
          "expected >= 1 CometIcebergWriteExec in captured plans, got 0. Plans:\n" +
            snapshot.plans.mkString("\n--\n"))
        // The transition Spark inserts below the write must have been stripped again, otherwise
        // `doExecuteColumnar` has no columnar child to pull Arrow batches from.
        assert(
          nativeExecs.forall(_.child.supportsColumnar),
          "the native write must sit directly on its columnar child, got " +
            nativeExecs.map(_.child.nodeName).mkString(", "))
      }
      assertRows("native_cow_delete_no_aqe", Seq(1, 3, 4))
    }
  }

  test("native acceleration: ReplaceData (CoW UPDATE)") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      createTable(
        "native_cow_update",
        partitionSpec = "",
        properties = Some("'write.update.mode'='copy-on-write'"))
      withSQLConf(CometConf.COMET_ICEBERG_WRITE_SPLIT_OPERATOR_ENABLED.key -> "false") {
        coalesceInsert(
          "native_cow_update",
          Seq((1, "us-east", 10.0), (2, "us-west", 20.0), (3, "eu", 30.0)))
      }
      // Engage natively; expected rows are the ids 1..3 (UPDATE keeps cardinality).
      assertNativeWriteEngages("native_cow_update", Seq(1, 2, 3)) {
        spark.sql("UPDATE cat.db.native_cow_update SET amount = amount * 2 WHERE id = 2")
      }
      // Spot-check the UPDATE actually rewrote row 2 (cardinality unchanged + value flipped).
      val r =
        spark.sql("SELECT id, amount FROM cat.db.native_cow_update WHERE id = 2").collect()
      assert(r.length == 1 && r(0).getDouble(1) == 40.0, s"got ${r.toSeq}")
    }
  }

  test("native acceleration: ReplaceData (CoW MERGE) honors the versioned native contract") {
    assumeNativeAcceleration()

    withIcebergCatalog { _ =>
      createTable(
        "native_cow_merge",
        partitionSpec = "",
        properties = Some("'write.merge.mode'='copy-on-write'"))
      withSQLConf(CometConf.COMET_ICEBERG_WRITE_SPLIT_OPERATOR_ENABLED.key -> "false") {
        coalesceInsert("native_cow_merge", Seq((1, "us-east", 10.0), (2, "us-west", 20.0)))
      }

      def runMerge(): Unit = {
        spark.sql("""
          |MERGE INTO cat.db.native_cow_merge t
          |USING (SELECT 2 AS id, 'us-west' AS region, 200.0 AS amount UNION ALL
          |       SELECT 3 AS id, 'eu' AS region, 30.0 AS amount) s
          |ON t.id = s.id
          |WHEN MATCHED THEN UPDATE SET t.amount = s.amount
          |WHEN NOT MATCHED THEN INSERT (id, region, amount) VALUES (s.id, s.region, s.amount)
          |""".stripMargin)
      }

      withSQLConf(CometConf.COMET_EXEC_MERGE_ROWS_ENABLED.key -> "true") {
        val snapshot = withNativeEnabled {
          captureWrite("native_cow_merge")(runMerge())
        }
        assert(
          snapshot.snapshotDelta == 1L,
          s"expected exactly one Iceberg snapshot from native MERGE, got ${snapshot.snapshotDelta}")
        val mergeExecs = snapshot.plans.flatMap { plan =>
          collectWithSubqueries(plan) { case e: CometMergeRowsExec => e }
        }
        assert(
          mergeExecs.nonEmpty,
          "expected Iceberg MERGE to execute through CometMergeRowsExec. Plans:\n" +
            snapshot.plans.mkString("\n--\n"))
        val nativeWrites = snapshot.plans.flatMap { plan =>
          collectWithSubqueries(plan) { case e: CometIcebergWriteExec => e }
        }
        assert(
          nativeWrites.nonEmpty,
          "expected Iceberg MERGE to feed CometIcebergWriteExec. Plans:\n" +
            snapshot.plans.mkString("\n--\n"))
        assertRows("native_cow_merge", expectedIds = Seq(1, 2, 3))
      }

      val updated = spark
        .sql(s"SELECT amount FROM $catalog.$ns.native_cow_merge WHERE id = 2")
        .collect()
      assert(updated.length == 1 && updated.head.getDouble(0) == 200.0)
    }
  }

  test("MERGE matches Spark on partitioned Iceberg copy-on-write and merge-on-read") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      spark
        .range(0, 20000, 1, 8)
        .selectExpr(
          "CAST(id AS INT) AS id",
          "concat('r', CAST(id % 8 AS STRING)) AS region",
          "CAST(id AS DOUBLE) AS amount")
        .createOrReplaceTempView("merge_parity_seed")
      spark
        .range(10000, 30000, 1, 8)
        .selectExpr(
          "CAST(id AS INT) AS id",
          "concat('s', CAST(id % 8 AS STRING)) AS region",
          "CASE WHEN id % 11 = 0 THEN CAST(NULL AS DOUBLE) ELSE CAST(id * 2 AS DOUBLE) END AS amount")
        .createOrReplaceTempView("merge_parity_source")

      def merge(table: String): Unit = {
        spark.sql(s"""
          |MERGE INTO $catalog.$ns.$table t
          |USING merge_parity_source s
          |ON t.id = s.id
          |WHEN MATCHED AND CAST(NULL AS BOOLEAN) THEN UPDATE SET t.amount = -999.0
          |WHEN MATCHED AND s.amount IS NULL THEN DELETE
          |WHEN MATCHED AND s.id % 5 = 0 THEN DELETE
          |WHEN MATCHED THEN UPDATE SET t.region = s.region, t.amount = s.amount + 0.5
          |WHEN NOT MATCHED AND s.id IS NOT NULL THEN
          |  INSERT (id, region, amount) VALUES (s.id, s.region, s.amount)
          |WHEN NOT MATCHED BY SOURCE AND t.id % 7 = 0 THEN DELETE
          |WHEN NOT MATCHED BY SOURCE THEN UPDATE SET t.amount = t.amount + 1.0
          |""".stripMargin)
      }

      def rows(table: String): Seq[Row] =
        spark
          .sql(s"SELECT id, region, amount FROM $catalog.$ns.$table ORDER BY id")
          .collect()
          .toSeq

      Seq(true, false).foreach { adaptiveEnabled =>
        Seq("copy-on-write" -> "cow", "merge-on-read" -> "mor").foreach { case (mode, suffix) =>
          val nativeTable = s"merge_parity_${suffix}_aqe_${adaptiveEnabled}_native"
          val sparkTable = s"merge_parity_${suffix}_aqe_${adaptiveEnabled}_spark"
          Seq(nativeTable, sparkTable).foreach { table =>
            createTable(
              table,
              partitionSpec = "PARTITIONED BY (region)",
              properties = Some(s"'format-version'='2', 'write.merge.mode'='$mode'"))
          }

          withSQLConf(
            CometConf.COMET_ENABLED.key -> "false",
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptiveEnabled.toString,
            "spark.sql.adaptive.coalescePartitions.enabled" -> "false",
            "spark.sql.shuffle.partitions" -> "8") {
            spark.sql(
              s"INSERT INTO $catalog.$ns.$nativeTable SELECT id, region, amount FROM merge_parity_seed")
            spark.sql(
              s"INSERT INTO $catalog.$ns.$sparkTable SELECT id, region, amount FROM merge_parity_seed")
          }

          val inputFiles = spark
            .sql(s"SELECT count(*) FROM $catalog.$ns.$nativeTable.data_files")
            .collect()
            .head
            .getLong(0)
          assert(inputFiles > 1L, s"expected a multi-file target, got $inputFiles file(s)")

          var snapshot: Option[WriteSnapshot] = None
          withSQLConf(
            CometConf.COMET_EXEC_MERGE_ROWS_ENABLED.key -> "true",
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptiveEnabled.toString,
            "spark.sql.adaptive.coalescePartitions.enabled" -> "false",
            "spark.sql.shuffle.partitions" -> "8") {
            snapshot = Some(withNativeEnabled {
              captureWrite(nativeTable)(merge(nativeTable))
            })
          }
          val writeSnapshot =
            snapshot.getOrElse(fail(s"$mode MERGE did not produce a write snapshot"))
          assert(
            writeSnapshot.snapshotDelta == 1L,
            s"expected exactly 1 new Iceberg snapshot for $mode, got ${writeSnapshot.snapshotDelta}. Plans:\n" +
              writeSnapshot.plans.mkString("\n--\n"))
          val commits = writeSnapshot.plans.flatMap { plan =>
            collectWithSubqueries(plan) { case c: IcebergCommitExec => c }
          }
          assert(
            commits.nonEmpty,
            s"expected >= 1 IcebergCommitExec for $mode, got 0. Plans:\n" +
              writeSnapshot.plans.mkString("\n--\n"))
          if (mode == "merge-on-read") {
            val deltaWrites = writeSnapshot.plans.flatMap { plan =>
              collectWithSubqueries(plan) {
                case writer: IcebergWriteExec
                    if writer.dispatch.isInstanceOf[PositionDeltaWrite] =>
                  writer
              }
            }
            assert(
              deltaWrites.nonEmpty,
              s"expected PositionDeltaWrite dispatch for $mode. Plans:\n" +
                writeSnapshot.plans.mkString("\n--\n"))
          }
          val mergeExecs = writeSnapshot.plans.flatMap { plan =>
            collectWithSubqueries(plan) { case e: CometMergeRowsExec => e }
          }
          assert(
            mergeExecs.nonEmpty,
            s"expected CometMergeRowsExec for $mode. Plans:\n" +
              writeSnapshot.plans.mkString("\n--\n"))

          val nativeWrites = writeSnapshot.plans.flatMap { plan =>
            collectWithSubqueries(plan) { case e: CometIcebergWriteExec => e }
          }
          if (mode == "copy-on-write") {
            assert(
              nativeWrites.nonEmpty,
              "copy-on-write MERGE should feed the native Iceberg writer on this partitioned plan")
          } else {
            assert(
              nativeWrites.isEmpty,
              "merge-on-read uses Iceberg WriteDelta and must not engage CometIcebergWriteExec")
          }

          withSQLConf(
            CometConf.COMET_ENABLED.key -> "false",
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptiveEnabled.toString,
            "spark.sql.adaptive.coalescePartitions.enabled" -> "false",
            "spark.sql.shuffle.partitions" -> "8") {
            merge(sparkTable)
          }
          assert(rows(nativeTable) == rows(sparkTable), s"$mode MERGE result differs from Spark")
          if (isSpark41Plus && icebergVersionAtLeast(1, 11)) {
            def summaryCounters(table: String): Map[String, String] =
              spark
                .sql(s"SELECT summary FROM $catalog.$ns.$table.snapshots " +
                  "ORDER BY committed_at DESC LIMIT 1")
                .collect()(0)
                .getMap[String, String](0)
                .toMap
                .filter { case (key, _) => key.startsWith("spark.merge-into.") }
            val expectedSummary = summaryCounters(sparkTable)
            assert(
              expectedSummary.size == 8,
              s"expected all Spark MERGE counters: $expectedSummary")
            assert(
              summaryCounters(nativeTable) == expectedSummary,
              s"$mode summary differs from Spark")
          }
        }
      }
    }
  }

  test("native MergeRows Iceberg cardinality violation matches Spark") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      val nativeTable = "merge_cardinality_native"
      val sparkTable = "merge_cardinality_spark"
      Seq(nativeTable, sparkTable).foreach { table =>
        createTable(
          table,
          partitionSpec = "PARTITIONED BY (region)",
          properties = Some("'format-version'='2', 'write.merge.mode'='copy-on-write'"))
      }
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        Seq(nativeTable, sparkTable).foreach { table =>
          spark.sql(
            s"INSERT INTO $catalog.$ns.$table VALUES " +
              "(42, 'r2', 42.0), (43, 'r3', 43.0)")
        }
      }

      def duplicateMerge(table: String): Unit = {
        spark.sql(s"""
          |MERGE INTO $catalog.$ns.$table t
          |USING (
          |  SELECT 42 AS id, 'a' AS region, 420.0 AS amount
          |  UNION ALL
          |  SELECT 42 AS id, 'b' AS region, 421.0 AS amount
          |) s
          |ON t.id = s.id
          |WHEN MATCHED THEN UPDATE SET t.amount = s.amount
          |""".stripMargin)
      }

      val (nativePlans, nativeError) = captureFailedPlans(spark) {
        withSQLConf(
          CometConf.COMET_EXEC_MERGE_ROWS_ENABLED.key -> "true",
          CometConf.COMET_ICEBERG_NATIVE_WRITE_ENABLED.key -> "false",
          "spark.sql.autoBroadcastJoinThreshold" -> "-1") {
          duplicateMerge(nativeTable)
        }
      }
      val nativeMergeRows = nativePlans.flatMap { plan =>
        collectWithSubqueries(plan) { case e: CometMergeRowsExec => e }
      }
      assert(
        nativeMergeRows.nonEmpty,
        "expected cardinality failure to execute through CometMergeRowsExec. Plans:\n" +
          nativePlans.mkString("\n--\n"))
      val nativeFailure =
        nativeError.getOrElse(fail("native cardinality MERGE unexpectedly succeeded"))

      val sparkError = intercept[Exception] {
        withSQLConf(
          CometConf.COMET_ENABLED.key -> "false",
          "spark.sql.autoBroadcastJoinThreshold" -> "-1") {
          duplicateMerge(sparkTable)
        }
      }
      Seq("Comet" -> nativeFailure, "Spark" -> sparkError).foreach { case (engine, error) =>
        assert(
          exceptionChain(error).exists(t =>
            Option(t.getMessage).exists(_.contains("MERGE_CARDINALITY_VIOLATION"))),
          s"$engine did not surface MERGE_CARDINALITY_VIOLATION: $error")
      }
      assertRows(nativeTable, Seq(42, 43))
      assertRows(sparkTable, Seq(42, 43))
    }
  }

  // The remaining two CoW shapes from issue #5689, with AQE off so the plan gets exactly one
  // transition-insertion pass. `captureWrite` runs `assertColumnarContract` on every captured
  // plan, so these pin the same invariant as the DELETE case over the UPDATE and MERGE rewrite
  // shapes, which put different operators between the columnar CoW scan and the write.
  test("native acceleration: ReplaceData (CoW UPDATE) with AQE disabled") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      createTable(
        "native_cow_update_no_aqe",
        partitionSpec = "PARTITIONED BY (region)",
        properties = Some("'write.update.mode'='copy-on-write'"))
      withSQLConf(CometConf.COMET_ICEBERG_WRITE_SPLIT_OPERATOR_ENABLED.key -> "false") {
        coalesceInsert(
          "native_cow_update_no_aqe",
          Seq((1, "us-east", 10.0), (2, "us-west", 20.0), (3, "eu", 30.0)))
      }
      // As in the DELETE case, the IN-subquery is what puts a row-based join between the
      // Spark-columnar CoW scan and the write.
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        assertNativeWriteEngages("native_cow_update_no_aqe", Seq(1, 2, 3)) {
          spark.sql(
            "UPDATE cat.db.native_cow_update_no_aqe SET amount = amount * 2 " +
              "WHERE id IN (SELECT col1 FROM VALUES (2) AS t(col1))")
        }
      }
      val r = spark
        .sql("SELECT amount FROM cat.db.native_cow_update_no_aqe WHERE id = 2")
        .collect()
      assert(r.length == 1 && r(0).getDouble(0) == 40.0, s"got ${r.toSeq}")
    }
  }

  test("native acceleration: ReplaceData (CoW MERGE) with AQE disabled") {
    // Partitioning puts a `CometColumnarExchange` (REBALANCE_PARTITIONS_BY_COL) immediately
    // above MergeRows, so the write still has a Comet-native child even when MergeRows itself
    // stays on the JVM. This keeps the write-side transition contract covered independently of
    // whether spark.comet.exec.mergeRows.enabled is on.
    //
    // The subtree below the write mixes a Spark-columnar `BatchScan`, a row-based MergeRows
    // path, and Comet operators, so it needs transitions inserted in three different places.
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      createTable(
        "native_cow_merge_no_aqe",
        partitionSpec = "PARTITIONED BY (region)",
        properties = Some("'write.merge.mode'='copy-on-write'"))
      withSQLConf(CometConf.COMET_ICEBERG_WRITE_SPLIT_OPERATOR_ENABLED.key -> "false") {
        coalesceInsert("native_cow_merge_no_aqe", Seq((1, "us-east", 10.0), (2, "us-west", 20.0)))
      }
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        assertNativeWriteEngages("native_cow_merge_no_aqe", Seq(1, 2, 3)) {
          spark.sql("""
            |MERGE INTO cat.db.native_cow_merge_no_aqe t
            |USING (SELECT 2 AS id, 'us-west' AS region, 200.0 AS amount UNION ALL
            |       SELECT 3 AS id, 'eu' AS region, 30.0 AS amount) s
            |ON t.id = s.id
            |WHEN MATCHED THEN UPDATE SET t.amount = s.amount
            |WHEN NOT MATCHED THEN INSERT (id, region, amount) VALUES (s.id, s.region, s.amount)
            |""".stripMargin)
        }
      }
    }
  }

  test("native acceleration: complex types (struct, array, map) round-trip with field IDs") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      // Three nested kinds in one schema so the recursive PARQUET_FIELD_ID_META_KEY decoration
      // is exercised end-to-end. Reading back via Iceberg's reader is the proof point: Iceberg
      // matches columns by field id, not by name, so a row that round-trips means every nested
      // field id made it into the Parquet metadata.
      spark.sql(s"""
        CREATE TABLE $catalog.$ns.native_complex (
          id INT,
          addr STRUCT<city: STRING, zip: INT>,
          tags ARRAY<STRING>,
          attrs MAP<STRING, INT>
        ) USING iceberg
      """)
      val snapshot = withNativeEnabled {
        captureWrite("native_complex") {
          spark.sql("""
            INSERT INTO cat.db.native_complex VALUES
              (1, named_struct('city', 'NYC', 'zip', 10001), array('a', 'b'), map('k1', 1, 'k2', 2)),
              (2, named_struct('city', 'SF',  'zip', 94016), array('c'),      map('k3', 3))
          """)
        }
      }
      assert(snapshot.snapshotDelta == 1L)
      val nativeExecs = snapshot.plans.flatMap { p =>
        collectWithSubqueries(p) { case e: CometIcebergWriteExec => e }
      }
      assert(nativeExecs.nonEmpty, "expected native write exec in captured plans")
      val rows = spark
        .sql(s"SELECT id, addr.city, addr.zip, tags, attrs FROM $catalog.$ns.native_complex" +
          " ORDER BY id")
        .collect()
      assert(rows.length == 2)
      assert(rows(0).getInt(0) == 1)
      assert(rows(0).getString(1) == "NYC")
      assert(rows(0).getInt(2) == 10001)
      assert(rows(1).getString(1) == "SF")
      assert(rows(1).getInt(2) == 94016)
    }
  }

  // Java sources float/double manifest metrics from writer-tracked state (FloatFieldMetrics):
  // NaN counted separately, bounds computed over non-NaN values, bounds dropped when every
  // value is NaN. The native path must reproduce those decisions via the JVM-side metrics
  // rebuild, so write identical data through both paths and pin the aggregated per-column
  // manifest metrics against each other.
  test("native acceleration: NaN float/double manifest metrics match the JVM writer") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      Seq("nan_native", "nan_jvm").foreach { t =>
        spark.sql(s"""
          CREATE TABLE $catalog.$ns.$t (
            id INT,
            f FLOAT,
            d DOUBLE,
            all_nan FLOAT
          ) USING iceberg
        """)
      }
      // `f`'s zero is deliberately -0.0: parquet-rs normalises zero lower bounds to -0.0 while
      // Java preserves the sign it saw (an accepted divergence), so -0.0 is the one zero where
      // both paths agree bit-for-bit and Row equality below stays exact.
      def insert(t: String): Unit = {
        spark.sql(s"""
          INSERT INTO $catalog.$ns.$t VALUES
            (1, CAST('NaN' AS FLOAT), 1.5D, CAST('NaN' AS FLOAT)),
            (2, 2.5, CAST('NaN' AS DOUBLE), CAST('NaN' AS FLOAT)),
            (3, -0.0, CAST('NaN' AS DOUBLE), CAST('NaN' AS FLOAT)),
            (4, NULL, 0.25D, NULL)
        """)
      }

      val snapshot = withNativeEnabled { captureWrite("nan_native")(insert("nan_native")) }
      assert(snapshot.snapshotDelta == 1L)
      val nativeExecs = snapshot.plans.flatMap { p =>
        collectWithSubqueries(p) { case e: CometIcebergWriteExec => e }
      }
      assert(nativeExecs.nonEmpty, "expected the NaN write to engage the native path")
      insert("nan_jvm")

      // Aggregate across data files so the assertion is robust to how the insert splits into
      // tasks; both paths run the identical upstream plan, so the file split is the same.
      def columnMetrics(t: String): Seq[Row] = {
        spark
          .sql(s"""
            SELECT
              sum(readable_metrics.f.nan_value_count),
              min(readable_metrics.f.lower_bound),
              max(readable_metrics.f.upper_bound),
              sum(readable_metrics.d.nan_value_count),
              min(readable_metrics.d.lower_bound),
              max(readable_metrics.d.upper_bound),
              sum(readable_metrics.all_nan.nan_value_count),
              min(readable_metrics.all_nan.lower_bound),
              max(readable_metrics.all_nan.upper_bound)
            FROM $catalog.$ns.$t.data_files
          """)
          .collect()
          .toSeq
      }

      val native = columnMetrics("nan_native")
      val jvm = columnMetrics("nan_jvm")
      assert(
        native == jvm,
        s"native manifest metrics ${native.mkString} != JVM manifest metrics ${jvm.mkString}")

      val row = native.head
      assert(row.getLong(0) == 1L, "f has exactly one NaN")
      assert(row.getFloat(1) == -0.0f && row.getFloat(2) == 2.5f, "f bounds skip NaN")
      assert(row.getLong(3) == 2L, "d has exactly two NaNs")
      assert(row.getLong(6) == 3L, "all_nan counts every non-null value as NaN")
      assert(row.isNullAt(7) && row.isNullAt(8), "all-NaN column has no bounds")
    }
  }

  // An OFFSET hands the writer a slice of the scan's batch, and a sliced list or map keeps its
  // whole child array, including the rows before the slice. iceberg-rust counts NaNs over that
  // whole child, so the native path counted NaNs from rows it skipped. (A plain LIMIT does not
  // show it: the JVM hop into the writer cuts the child at the slice's last offset, which drops
  // the rows after a slice but not the rows before one.) `coalesce(1)` gives the limit a
  // single-partition child, so no shuffle sits between the cut and the writer to compact the
  // batch, and one source file keeps the rows in one scan batch.
  // https://github.com/apache/datafusion-comet/issues/6146
  test("native acceleration: NaN counts under an OFFSET skip the list and map rows it drops") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      withTempPath { dir =>
        spark
          .range(100)
          .selectExpr(
            "CAST(id AS INT) AS id",
            "IF(id % 3 = 0, CAST('NaN' AS DOUBLE), CAST(id AS DOUBLE)) AS v")
          .selectExpr("id", "array(v) AS xs", "map('k', v) AS m")
          .coalesce(1)
          .write
          .parquet(dir.getCanonicalPath)
        Seq("nan_offset_native", "nan_offset_jvm").foreach { t =>
          spark.sql(s"""
            CREATE TABLE $catalog.$ns.$t (
              id INT,
              xs ARRAY<DOUBLE>,
              m MAP<STRING, DOUBLE>
            ) USING iceberg
          """)
        }
        def insert(t: String): Unit =
          spark.read
            .parquet(dir.getCanonicalPath)
            .coalesce(1)
            .offset(40)
            .limit(25)
            .writeTo(s"$catalog.$ns.$t")
            .append()

        assertNativeWriteEngages("nan_offset_native", 40 until 65)(insert("nan_offset_native"))
        insert("nan_offset_jvm")

        val native = nanValueCounts("nan_offset_native")
        val jvm = nanValueCounts("nan_offset_jvm")
        assert(native == jvm, s"native NaN counts $native != JVM NaN counts $jvm")
        // Iceberg 1.9's `ParquetMetrics` keeps no metrics for a field under a list or map, so
        // from then on both maps are empty. Before that, the written ids 40 to 64 hold eight
        // multiples of 3, NaN in the list element and the map value alike.
        val expected = if (icebergVersionAtLeast(1, 9)) Seq.empty else Seq(8L, 8L)
        assert(jvm.values.toSeq == expected, s"JVM NaN counts $jvm")
      }
    }
  }

  // `IF(cond, col, NULL)` over a nested column runs natively through `nullif`, which NULLs the
  // struct, list or map but leaves what is under it in place: a NULL struct keeps its fields'
  // values and a NULL list or map entry still points at its elements. Parquet writes nothing
  // under a NULL parent, so iceberg-java counts no NaN there, while iceberg-rust's counter used to
  // count every one of them.
  // https://github.com/apache/datafusion-comet/issues/6562
  test("native acceleration: NaN counts skip values under NULL structs, lists and maps") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      withTempPath { dir =>
        spark
          .range(100)
          .selectExpr(
            "CAST(id AS INT) AS id",
            "IF(id % 3 = 0, CAST('NaN' AS DOUBLE), CAST(id AS DOUBLE)) AS v")
          .selectExpr(
            "id",
            "v",
            "named_struct('x', v) AS s",
            "array(v) AS xs",
            "map('k', v) AS m")
          .write
          .parquet(dir.getCanonicalPath)
        Seq("nan_null_parent_native", "nan_null_parent_jvm").foreach { t =>
          spark.sql(s"""
            CREATE TABLE $catalog.$ns.$t (
              id INT,
              v DOUBLE,
              s STRUCT<x: DOUBLE>,
              xs ARRAY<DOUBLE>,
              m MAP<STRING, DOUBLE>
            ) USING iceberg
          """)
        }
        def insert(t: String): Unit =
          spark.read
            .parquet(dir.getCanonicalPath)
            .selectExpr(
              "id",
              "IF(id % 2 = 0, v, NULL) AS v",
              "IF(id % 2 = 0, s, NULL) AS s",
              "IF(id % 2 = 0, xs, NULL) AS xs",
              "IF(id % 2 = 0, m, NULL) AS m")
            .writeTo(s"$catalog.$ns.$t")
            .append()

        assertNativeWriteEngages("nan_null_parent_native", 0 until 100)(
          insert("nan_null_parent_native"))
        insert("nan_null_parent_jvm")

        val native = nanValueCounts("nan_null_parent_native")
        val jvm = nanValueCounts("nan_null_parent_jvm")
        assert(native == jvm, s"native NaN counts $native != JVM NaN counts $jvm")
        // The kept rows are the even ids, so the NaNs written are the multiples of 6 up to 96:
        // 17 each in `v` and `s.x`, and in the list element and the map value as well before
        // Iceberg 1.9's `ParquetMetrics` stopped keeping metrics under a list or map.
        val expected = Seq.fill(if (icebergVersionAtLeast(1, 9)) 2 else 4)(17L)
        assert(jvm.values.toSeq == expected, s"JVM NaN counts $jvm")
      }
    }
  }

  test("native acceleration: CTAS runs its inner append through the native writer") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      // A brand-new table has no metadata file yet, so this also pins the empty
      // metadata-location path in the proto builder.
      val snapshot = withNativeEnabled {
        captureWrite("ctas_native") {
          spark.sql(s"""
            CREATE TABLE $catalog.$ns.ctas_native USING iceberg AS
            SELECT * FROM VALUES (1, 'us', 1.0), (2, 'eu', 2.0) AS t(id, region, amount)
          """)
        }
      }
      assert(snapshot.snapshotDelta == 1L)
      val nativeExecs = snapshot.plans.flatMap { p =>
        collectWithSubqueries(p) { case e: CometIcebergWriteExec => e }
      }
      assert(nativeExecs.nonEmpty, "expected CTAS's inner append to engage the native writer")
      assertRows("ctas_native", Seq(1, 2))
    }
  }

  test("native acceleration: RTAS replaces table contents through the native writer") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      createTable("rtas_native", partitionSpec = "")
      coalesceInsert("rtas_native", Seq((1, "old", 1.0)))
      val snapshot = withNativeEnabled {
        captureWrite("rtas_native") {
          spark.sql(s"""
            REPLACE TABLE $catalog.$ns.rtas_native USING iceberg AS
            SELECT * FROM VALUES (10, 'new', 10.0), (11, 'new', 11.0) AS t(id, region, amount)
          """)
        }
      }
      val nativeExecs = snapshot.plans.flatMap { p =>
        collectWithSubqueries(p) { case e: CometIcebergWriteExec => e }
      }
      assert(nativeExecs.nonEmpty, "expected RTAS's inner append to engage the native writer")
      assertRows("rtas_native", Seq(10, 11))
    }
  }

  // iceberg-java renders a `timestamptz` partition value with
  // `DateTimeUtil.microsToIsoTimestamptz` and a `binary` one with base64; iceberg-rust's
  // `partition_to_path` renders the first as a `chrono` `DateTime<Utc>` (space separator, " UTC"
  // suffix) -- and outright panics on a pre-1970 value with a sub-second part, since
  // `microseconds_to_datetimetz` casts a negative remainder to `u32`
  // (apache/datafusion-comet#5694) -- and the second as uppercase hex. Comet renders the path
  // itself; this pins the result against the layout iceberg-java's own writer produces.
  //
  // The byte-for-byte comparison targets Iceberg 1.8+'s `microsToIsoTimestamptz` spelling.
  test("native acceleration: timestamptz and binary partition paths match iceberg-java") {
    assumeNativeAcceleration()
    withIcebergCatalog { warehouseDir =>
      // A UTC session zone makes the stored micros of each literal exact, so the expected
      // directory names below are not a function of the machine's zone.
      withSQLConf("spark.sql.session.timeZone" -> "UTC") {
        Seq("ts_path_native", "ts_path_jvm").foreach { table =>
          spark.sql(s"""
            CREATE TABLE $catalog.$ns.$table (id INT, ts TIMESTAMP, bin BINARY)
            USING iceberg PARTITIONED BY (ts, bin)
          """)
        }
        // Pre-epoch with a sub-second part (the panic case), pre-epoch on a whole second, the
        // epoch itself, and a post-epoch microsecond value.
        val values =
          "(1, TIMESTAMP '1969-12-31 23:59:58.5', X'0001FF'), " +
            "(2, TIMESTAMP '1969-12-31 23:59:58', X'00'), " +
            "(3, TIMESTAMP '1970-01-01 00:00:00', X''), " +
            "(4, TIMESTAMP '2024-04-01 19:25:00.123456', X'FF')"

        assertNativeWriteEngages("ts_path_native", Seq(1, 2, 3, 4)) {
          spark.sql(s"INSERT INTO $catalog.$ns.ts_path_native VALUES $values")
        }
        spark.sql(s"INSERT INTO $catalog.$ns.ts_path_jvm VALUES $values")

        val nativeDirs = partitionDirs(warehouseDir, "ts_path_native")
        if (icebergVersionAtLeast(1, 8)) {
          assert(nativeDirs == partitionDirs(warehouseDir, "ts_path_jvm"), s"native: $nativeDirs")
        }
        assert(
          nativeDirs.contains("ts=1969-12-31T23%3A59%3A58.5%2B00%3A00/bin=AAH%2F"),
          s"native: $nativeDirs")
        assert(
          nativeDirs.contains("ts=1970-01-01T00%3A00%3A00%2B00%3A00/bin="),
          s"native: $nativeDirs")
        assert(
          nativeDirs.contains("ts=2024-04-01T19%3A25%3A00.123456%2B00%3A00/bin=%2Fw%3D%3D"),
          s"native: $nativeDirs")

        // Values round-trip through both readers regardless of how the path was spelled.
        Seq("true", "false").foreach { cometEnabled =>
          withSQLConf(CometConf.COMET_ENABLED.key -> cometEnabled) {
            val rows =
              spark.sql(s"SELECT id, ts FROM $catalog.$ns.ts_path_native ORDER BY id").collect()
            assert(
              rows.toSeq ==
                spark
                  .sql(s"SELECT id, ts FROM $catalog.$ns.ts_path_jvm ORDER BY id")
                  .collect()
                  .toSeq,
              s"comet=$cometEnabled: $rows")
          }
        }
      }
    }
  }

  // https://github.com/apache/datafusion-comet/issues/6138. iceberg-rust compared float partition
  // values with an equality that treated -0.0 and 0.0 as one value, so its writers filed both
  // under whichever arrived first, and a read that pruned on the other value lost rows. Since
  // apache/iceberg-rust#3327 it keeps them apart and puts every NaN in one partition, as
  // iceberg-java does. One shuffle partition puts every row in one task, so the values meet in one
  // writer. The fanout writer gets them interleaved. The clustered writer gets each partition's
  // rows together: Spark's sort ties -0.0 with 0.0, so a zero that repeats could come back
  // unclustered, which both writers reject (see the next test).
  test("signed-zero and NaN float and double identity partitions match iceberg-java") {
    assumeNativeAcceleration()
    withIcebergCatalog { warehouseDir =>
      val (negF, posF, nanF) =
        ("CAST('-0.0' AS FLOAT)", "CAST(0.0 AS FLOAT)", "CAST('NaN' AS FLOAT)")
      val (negD, posD, nanD) = ("CAST('-0.0' AS DOUBLE)", "0.0D", "CAST('NaN' AS DOUBLE)")
      val zeros = Seq((negF, posD), (posF, posD), (posF, negD), (negF, negD))
      val nans = Seq((nanF, nanD), (s"-$nanF", s"-$nanD"))
      val interleaved = zeros ++ nans ++ zeros.reverse ++ nans
      Seq("true" -> interleaved, "false" -> (zeros ++ nans)).foreach { case (fanout, rows) =>
        val (nativeTable, jvmTable) = (s"zero_native_$fanout", s"zero_jvm_$fanout")
        Seq(nativeTable, jvmTable).foreach { table =>
          spark.sql(s"""
            CREATE TABLE $catalog.$ns.$table (id INT, f FLOAT, d DOUBLE)
            USING iceberg PARTITIONED BY (f, d)
            TBLPROPERTIES (
              'write.spark.fanout.enabled'='$fanout', 'write.distribution-mode'='hash')
          """)
        }
        val ids = rows.indices.map(_ + 1)
        val values = rows.zip(ids).map { case ((f, d), id) => s"($id, $f, $d)" }.mkString(", ")
        withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
          assertNativeWriteEngages(nativeTable, ids) {
            spark.sql(s"INSERT INTO $catalog.$ns.$nativeTable VALUES $values")
          }
          spark.sql(s"INSERT INTO $catalog.$ns.$jvmTable VALUES $values")
        }

        val dirs = partitionDirs(warehouseDir, nativeTable)
        assert(dirs == partitionDirs(warehouseDir, jvmTable), s"fanout=$fanout: $dirs")
        assert(
          dirs == Set(
            "f=-0.0/d=0.0",
            "f=0.0/d=0.0",
            "f=0.0/d=-0.0",
            "f=-0.0/d=-0.0",
            "f=NaN/d=NaN"))
        val committed = committedPartitions(nativeTable)
        assert(committed == committedPartitions(jvmTable), s"fanout=$fanout: $committed")

        // Iceberg prunes on the partition value, so a merged partition changes what a read
        // returns.
        Seq(s"f = $negF", s"f = $posF", s"d = $negD", s"d = $posD", s"d = $nanD", "isnan(f)")
          .foreach { predicate =>
            def matching(table: String): Seq[Int] =
              spark
                .sql(s"SELECT id FROM $catalog.$ns.$table WHERE $predicate")
                .collect()
                .map(_.getInt(0))
                .sorted
                .toSeq
            assert(matching(nativeTable) == matching(jvmTable), s"fanout=$fanout, $predicate")
          }
      }
    }
  }

  // https://github.com/apache/datafusion-comet/issues/6138. A clustered writer rejects a row for a
  // partition it has already closed. While iceberg-rust treated -0.0 and 0.0 as one value, the
  // native writer accepted these rows as one partition, where iceberg-java rejects them. Spark's
  // sort ties the two zeros, so `appendUnclustered` skips it to fix the order the writers see.
  test("clustered writer rejects interleaved signed zeros like the JVM writer") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      val (nativeTable, jvmTable) = ("zero_unclustered_native", "zero_unclustered_jvm")
      val tables = Seq(nativeTable, jvmTable)
      tables.foreach { table =>
        spark.sql(s"""
          CREATE TABLE $catalog.$ns.$table (id INT, f FLOAT, d DOUBLE)
          USING iceberg PARTITIONED BY (f, d)
        """)
      }
      // The -0.0 partition is revisited after the writer has moved on to 0.0 and closed it.
      val (negF, posF) = ("CAST('-0.0' AS FLOAT)", "CAST(0.0 AS FLOAT)")
      val rows = spark.sql(
        s"SELECT * FROM VALUES (1, $negF, 0.0D), (2, $posF, 0.0D), (3, $negF, 0.0D) " +
          "AS t(id, f, d)")

      val (nativeFailure, jvmFailure) =
        failedWrites(nativeTable, jvmTable)(appendUnclustered(_, rows))

      val (_, nativeMessage) = clusteredWriterError(nativeFailure)
      assert(
        clusteredWriterError(nativeFailure) == clusteredWriterError(jvmFailure),
        s"native message differs from the JVM writer's:\n$nativeMessage")
      assert(nativeMessage.contains("partition 'f=-0.0/d=0.0'"), nativeMessage)
      // Neither write may have committed.
      tables.foreach(assertRows(_, Seq.empty))
    }
  }

  // iceberg-java renders a `float` or `double` partition value with `Float.toString` /
  // `Double.toString`. Rust's `Display` spelled `Double.MAX_VALUE` as 309 digits instead, past the
  // 255-byte limit on one path component (apache/datafusion-comet#5836).
  test("float and double partition paths match iceberg-java") {
    assumeNativeAcceleration()
    withIcebergCatalog { warehouseDir =>
      Seq("float_path_native", "float_path_jvm").foreach { table =>
        spark.sql(s"""
          CREATE TABLE $catalog.$ns.$table (id INT, f FLOAT, d DOUBLE)
          USING iceberg PARTITIONED BY (f, d)
        """)
      }
      // A whole value, one inside the plain-notation window, and the two extremes that overran
      // the path component limit.
      val values =
        "(1, CAST(1.0 AS FLOAT), CAST(1.0 AS DOUBLE)), " +
          "(2, CAST(-0.5 AS FLOAT), CAST(1.7976931348623157E308 AS DOUBLE)), " +
          "(3, CAST(3.4028235E38 AS FLOAT), CAST(4.9E-324 AS DOUBLE)), " +
          "(4, CAST(0.001 AS FLOAT), CAST(1.0E20 AS DOUBLE))"

      assertNativeWriteEngages("float_path_native", Seq(1, 2, 3, 4)) {
        spark.sql(s"INSERT INTO $catalog.$ns.float_path_native VALUES $values")
      }
      spark.sql(s"INSERT INTO $catalog.$ns.float_path_jvm VALUES $values")

      val nativeDirs = partitionDirs(warehouseDir, "float_path_native")
      assert(nativeDirs == partitionDirs(warehouseDir, "float_path_jvm"), s"native: $nativeDirs")
      assert(
        nativeDirs == Set(
          "f=1.0/d=1.0",
          "f=-0.5/d=1.7976931348623157E308",
          "f=3.4028235E38/d=4.9E-324",
          "f=0.001/d=1.0E20"))
    }
  }

  // Two partition fields of the same decimal type share one named Avro type, `decimal_10_2`.
  // iceberg-rust defined it once per field, which the Avro specification forbids, until it moved
  // to apache-avro 0.22 (apache/iceberg-rust#3354). iceberg-java reads each native task's manifest
  // back, so this checks it still can. `decimal(38, 2)` covers the fixed-length encoding.
  test("two decimal identity partitions of the same type match iceberg-java") {
    assumeNativeAcceleration()
    withIcebergCatalog { warehouseDir =>
      Seq("10, 2", "38, 2").foreach { decimalType =>
        val suffix = decimalType.replace(", ", "_")
        val (nativeTable, jvmTable) = (s"decimal_native_$suffix", s"decimal_jvm_$suffix")
        Seq(nativeTable, jvmTable).foreach { table =>
          spark.sql(s"""
            CREATE TABLE $catalog.$ns.$table (
              id INT, d1 DECIMAL($decimalType), d2 DECIMAL($decimalType))
            USING iceberg PARTITIONED BY (d1, d2)
          """)
        }
        val values = "(1, 123.45, -6.78), (2, 0.00, 1.10)"
        assertNativeWriteEngages(nativeTable, Seq(1, 2)) {
          spark.sql(s"INSERT INTO $catalog.$ns.$nativeTable VALUES $values")
        }
        spark.sql(s"INSERT INTO $catalog.$ns.$jvmTable VALUES $values")

        val dirs = partitionDirs(warehouseDir, nativeTable)
        assert(dirs == partitionDirs(warehouseDir, jvmTable), s"decimal($decimalType): $dirs")
        assert(dirs == Set("d1=123.45/d2=-6.78", "d1=0.00/d2=1.10"))
        val committed = committedPartitions(nativeTable)
        assert(committed == committedPartitions(jvmTable), s"decimal($decimalType): $committed")
      }
    }
  }

  // https://github.com/apache/datafusion-comet/issues/6145. iceberg-rust splits the calendar with
  // `chrono`, which stops at year 262142, while a Spark date reaches year 5881580 and a timestamp
  // year 294247. Past that, rendering a `days` or identity-date partition directory panicked the
  // task, and `years` / `months` came back as NULL partition values, committed without an error.
  // Both writers run in both modes: the fanout writer and the clustered one behind Iceberg's sort.
  test("native acceleration: partitions past year 262142 match iceberg-java") {
    assumeNativeAcceleration()
    withIcebergCatalog { warehouseDir =>
      // `date_from_unix_date(100000000)` and `timestamp_micros(9000000000000000000)` from the
      // issue, their negations, and both ends of Spark's date and timestamp domains.
      val values = Seq(
        (1, "100000000", "9000000000000000000L"),
        (2, "-100000000", "-9000000000000000000L"),
        (3, "2147483647", "9223372036854775807L"),
        (4, "-2147483647 - 1", "-9223372036854775807L - 1L"))
        .map { case (id, days, micros) =>
          val d = s"date_from_unix_date($days)"
          val ts = s"timestamp_micros($micros)"
          s"($id, $d, $d, $d, $d, $ts, $ts, $ts, $ts)"
        }
        .mkString(", ")
      Seq("false", "true").foreach { fanout =>
        val (nativeTable, jvmTable) = (s"far_native_$fanout", s"far_jvm_$fanout")
        Seq(nativeTable, jvmTable).foreach { table =>
          // One source column per time transform, which is all Iceberg allows.
          spark.sql(s"""
            CREATE TABLE $catalog.$ns.$table (
              id INT, d_ident DATE, d_day DATE, d_month DATE, d_year DATE,
              ts_hour TIMESTAMP, ts_day TIMESTAMP, ts_month TIMESTAMP, ts_year TIMESTAMP)
            USING iceberg
            PARTITIONED BY (d_ident, days(d_day), months(d_month), years(d_year),
              hours(ts_hour), days(ts_day), months(ts_month), years(ts_year))
            TBLPROPERTIES ('write.spark.fanout.enabled'='$fanout')
          """)
        }
        assertNativeWriteEngages(nativeTable, Seq(1, 2, 3, 4)) {
          spark.sql(s"INSERT INTO $catalog.$ns.$nativeTable VALUES $values")
        }
        spark.sql(s"INSERT INTO $catalog.$ns.$jvmTable VALUES $values")

        val nativeDirs = partitionDirs(warehouseDir, nativeTable)
        assert(nativeDirs == partitionDirs(warehouseDir, jvmTable), s"native: $nativeDirs")
        assert(
          nativeDirs.contains(
            "d_ident=275760-09-13/d_day_day=275760-09-13/d_month_month=275760-09/" +
              "d_year_year=275760/ts_hour_hour=-202799-02-07-00/ts_day_day=287168-08-24/" +
              "ts_month_month=287168-08/ts_year_year=287168"),
          s"native: $nativeDirs")

        // The committed partition values, not just their spelling in the path.
        val committed = committedPartitions(nativeTable)
        assert(committed == committedPartitions(jvmTable), s"native: $committed")
        assert(!committed.exists(_.contains("null")))

        // `java.sql.Date` cannot hold these dates (`collect` overflows rebasing them), so read
        // them back as `LocalDate` and `Instant`.
        Seq("true", "false").foreach { cometEnabled =>
          withSQLConf(
            CometConf.COMET_ENABLED.key -> cometEnabled,
            SQLConf.DATETIME_JAVA8API_ENABLED.key -> "true") {
            def rows(table: String): Seq[Row] =
              spark.sql(s"SELECT * FROM $catalog.$ns.$table ORDER BY id").collect().toSeq
            assert(rows(nativeTable) == rows(jvmTable), s"comet=$cometEnabled")
          }
        }
      }
    }
  }

  // iceberg-java's `UpdatePartitionSpec` keeps a dropped partition field in a format-version-1
  // spec as a `void` transform so its field id survives, and `PartitionSpec#isUnpartitioned` is
  // "every field is void", not "no fields". The next write therefore runs through the
  // unpartitioned writer -- which stamps an empty partition struct -- against a spec whose fields
  // are non-empty, and iceberg-rust's `ManifestWriter` used to `zip_eq` the two and panic across
  // the JNI boundary (apache/datafusion-comet#5691).
  test("native acceleration: writes after a V1 partition field is dropped match iceberg-java") {
    assumeNativeAcceleration()
    assertDroppedPartitionFieldParity("evolved", dropSourceColumn = false)
  }

  // Dropping the `void` field's source column afterwards broke the transport manifest's
  // `partition_type` resolution too (apache/datafusion-comet#5693). Only Iceberg 1.11+ can commit
  // this at all, on either path: `PartitionSpec.partitionType` NPEs on the missing source before
  // 1.10, and `PartitionSpec.javaClasses` still does on 1.10 (`getResultType(null)` returns null).
  // 1.11 substitutes `UnknownType` in both. The driver-side commit is shared with the stock path,
  // so normalising the native manifest cannot rescue the older runtimes.
  test(
    "native acceleration: writes after a V1 partition source column is dropped match " +
      "iceberg-java") {
    assumeNativeAcceleration()
    assume(
      icebergVersionAtLeast(1, 11),
      "Iceberg < 1.11 cannot commit a dropped partition source")
    assertDroppedPartitionFieldParity("evolved_dropped", dropSourceColumn = true)
  }

  /**
   * Walks the format-version-1 partition-spec evolution from #5691 twice -- once through the
   * native writer, once through iceberg-java's -- and compares the results. `dropSourceColumn`
   * extends the walk with the #5693 stage, which drops the `void` field's source column before
   * writing again.
   */
  private def assertDroppedPartitionFieldParity(
      prefix: String,
      dropSourceColumn: Boolean): Unit = {
    val (nativeTable, jvmTable) = (s"${prefix}_native", s"${prefix}_jvm")
    withIcebergCatalog { _ =>
      Seq(nativeTable, jvmTable).foreach { table =>
        spark.sql(s"""
          CREATE TABLE $catalog.$ns.$table (id INT, region STRING)
          USING iceberg TBLPROPERTIES ('format-version'='1')
        """)
      }

      def evolve(table: String, write: (String, Seq[Int]) => Unit): Unit = {
        write("(1, 'us')", Seq(1))
        spark.sql(s"ALTER TABLE $catalog.$ns.$table ADD PARTITION FIELD region AS region_part")
        write("(2, 'eu')", Seq(1, 2))
        spark.sql(s"ALTER TABLE $catalog.$ns.$table DROP PARTITION FIELD region_part")
        // The spec is now void-only: the #5691 shape.
        write("(3, 'ap')", Seq(1, 2, 3))
        if (dropSourceColumn) {
          spark.sql(s"ALTER TABLE $catalog.$ns.$table DROP COLUMN region")
          write("(4)", Seq(1, 2, 3, 4))
        }
      }

      evolve(
        nativeTable,
        (row, expectedIds) =>
          assertNativeWriteEngages(nativeTable, expectedIds) {
            spark.sql(s"INSERT INTO $catalog.$ns.$nativeTable VALUES $row")
          })
      evolve(jvmTable, (row, _) => spark.sql(s"INSERT INTO $catalog.$ns.$jvmTable VALUES $row"))

      def rows(table: String): Seq[Row] =
        spark.sql(s"SELECT * FROM $catalog.$ns.$table ORDER BY id").collect().toSeq
      val expected =
        if (dropSourceColumn) Seq(Row(1), Row(2), Row(3), Row(4))
        else Seq(Row(1, "us"), Row(2, "eu"), Row(3, "ap"))
      assert(rows(nativeTable) == expected, s"native: ${rows(nativeTable)}")
      assert(rows(nativeTable) == rows(jvmTable))

      // The committed manifests carry the same partition summaries the JVM writer produced.
      def partitionSummaries(table: String): Seq[Row] = spark
        .sql(
          s"SELECT partition_spec_id, partition_summaries FROM $catalog.$ns.$table.manifests" +
            " ORDER BY partition_spec_id")
        .collect()
        .toSeq
      assert(
        partitionSummaries(nativeTable) == partitionSummaries(jvmTable),
        s"native: ${partitionSummaries(nativeTable)}")
    }
  }

  test("native acceleration: fanout writer handles unsorted partitioned input") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      createTable(
        "native_fanout",
        partitionSpec = "PARTITIONED BY (region)",
        properties = Some("'write.spark.fanout.enabled'='true'"))
      // Fanout writes skip Spark's partition-local sort, so partition values arrive
      // interleaved -- the mode the clustered writer would reject.
      assertNativeWriteEngages("native_fanout", Seq(1, 2, 3, 4)) {
        spark.sql(
          "INSERT INTO cat.db.native_fanout VALUES " +
            "(1, 'us-east', 1.0), (2, 'eu', 2.0), (3, 'us-east', 3.0), (4, 'eu', 4.0)")
      }
      val byRegion = spark
        .sql("SELECT region, count(*) FROM cat.db.native_fanout GROUP BY region ORDER BY region")
        .collect()
        .map(r => r.getString(0) -> r.getLong(1))
        .toSeq
      assert(byRegion == Seq("eu" -> 2L, "us-east" -> 2L), s"got $byRegion")
      val files = spark
        .sql("SELECT count(*) FROM cat.db.native_fanout.data_files")
        .collect()
        .head
        .getLong(0)
      assert(files >= 2L, s"expected at least one data file per partition, got $files")
    }
  }

  // https://github.com/apache/datafusion-comet/issues/5698. iceberg-java's `ClusteredWriter`
  // rejects unclustered input with a documented `IllegalStateException`, and callers match on both
  // the type and the message -- Iceberg's own `TestRequiredDistributionAndOrdering` does exactly
  // that. Pin the native writer against the JVM writer on the same runtime rather than against a
  // literal, so an iceberg-java wording change surfaces here as a parity failure.
  test("native acceleration: clustered writer rejects unclustered input like the JVM writer") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      val (nativeTable, jvmTable) = ("unclustered_native", "unclustered_jvm")
      val tables = Seq(nativeTable, jvmTable)
      tables.foreach(createTable(_, partitionSpec = "PARTITIONED BY (region)"))
      val session = spark
      import session.implicits._
      // "us-east" is revisited after the writer has moved on to "eu" and closed it.
      val rows =
        Seq((1, "us-east", 1.0), (2, "eu", 2.0), (3, "us-east", 3.0)).toDF(
          "id",
          "region",
          "amount")

      val (nativeFailure, jvmFailure) =
        failedWrites(nativeTable, jvmTable)(appendUnclustered(_, rows))

      val nativeError = clusteredWriterError(nativeFailure)
      val jvmError = clusteredWriterError(jvmFailure)
      // Equal depth is what makes `assertThatThrownBy(...).cause()` find it in the same place.
      assert(nativeError == jvmError, s"native $nativeError != jvm $jvmError")
      val (_, message) = jvmError
      assert(
        message.startsWith(
          "Incoming records violate the writer assumption that records are clustered by spec"),
        s"unexpected IllegalStateException from the JVM writer: $message")
      // Neither write may have committed.
      tables.foreach(assertRows(_, Seq.empty))
    }
  }

  // The error names the offending partition, so it runs into the same rendering divergence the
  // partition-path test below pins: iceberg-java base64-encodes a binary value where iceberg-rust
  // writes uppercase hex, and iceberg-rust panics outright on a pre-epoch `timestamptz` with a
  // sub-second part -- which here would crash the task before the exception was even built. Comet
  // renders the partition with the same Java-compatible formatter that names the data directories.
  //
  // Gated on Iceberg 1.8+ for the reason spelled out on that test: 1.5.x renders a `timestamptz`
  // partition value as `1969-12-31T23:59:58.500Z`, so the two writers' messages cannot agree.
  test("native acceleration: unclustered-input error names the partition like iceberg-java") {
    assumeNativeAcceleration()
    assume(icebergVersionAtLeast(1, 8), "timestamptz partition path spelling changed in 1.8")
    withIcebergCatalog { _ =>
      // A UTC session zone makes the stored micros of each literal exact, so the expected
      // rendering below is not a function of the machine's zone.
      withSQLConf("spark.sql.session.timeZone" -> "UTC") {
        val (nativeTable, jvmTable) = ("unclustered_path_native", "unclustered_path_jvm")
        Seq(nativeTable, jvmTable).foreach { table =>
          spark.sql(s"""
            CREATE TABLE $catalog.$ns.$table (id INT, ts TIMESTAMP, bin BINARY)
            USING iceberg PARTITIONED BY (ts, bin)
          """)
        }
        val session = spark
        import session.implicits._
        // -1500 epoch millis is 1969-12-31T23:59:58.5Z, the value iceberg-rust panics on. Its
        // partition is revisited after the writer has moved on to the epoch and closed it.
        val rows = Seq(
          (1, new Timestamp(-1500L), Array[Byte](0, 1, -1)),
          (2, new Timestamp(0L), Array[Byte](0)),
          (3, new Timestamp(-1500L), Array[Byte](0, 1, -1))).toDF("id", "ts", "bin")

        val (nativeFailure, jvmFailure) =
          failedWrites(nativeTable, jvmTable)(appendUnclustered(_, rows))

        val (_, nativeMessage) = clusteredWriterError(nativeFailure)
        assert(
          clusteredWriterError(nativeFailure) == clusteredWriterError(jvmFailure),
          s"native message differs from the JVM writer's:\n$nativeMessage")
        // Pinned explicitly too: base64 rather than hex for the binary value, and the ISO
        // spelling of the pre-epoch timestamp rather than a panic.
        assert(
          nativeMessage.contains("partition 'ts=1969-12-31T23%3A59%3A58.5%2B00%3A00/bin=AAH%2F'"),
          nativeMessage)
      }
    }
  }

  // https://github.com/apache/datafusion-comet/issues/6234. The native writer pulls its input
  // through an Arrow C stream, and Arrow Java hands native only the text of an exception thrown
  // while producing a batch, so the user got a CometNativeException instead of Spark's exception.
  // The first batch is read on the JVM to derive the stream's schema, which is why the overflow
  // has to land past it: row 90000 of a single 100000-row data file, so one task reads it all.
  test("native acceleration: an input error past the first batch fails like the JVM writer") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
        val (nativeTable, jvmTable) = ("overflow_native", "overflow_jvm")
        Seq("overflow_src", nativeTable, jvmTable).foreach { table =>
          spark.sql(s"CREATE TABLE $catalog.$ns.$table (v INT) USING iceberg")
        }
        withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
          spark
            .range(0, 100000, 1, 1)
            .selectExpr("CAST(id AS INT) AS v")
            .writeTo(s"$catalog.$ns.overflow_src")
            .append()
        }
        def insert(table: String): Unit =
          spark.sql(
            s"INSERT INTO $catalog.$ns.$table " +
              s"SELECT v + ${Int.MaxValue - 90000} FROM $catalog.$ns.overflow_src")

        val (nativeFailure, jvmFailure) = failedWrites(nativeTable, jvmTable)(insert)

        def overflow(failure: Throwable): (Int, Class[_], String, String) = {
          val chain = causeChain(failure)
          val depth = chain.indexWhere(_.isInstanceOf[ArithmeticException])
          assert(depth >= 0, s"no ArithmeticException in the cause chain of $failure")
          val error = chain(depth).asInstanceOf[Throwable with SparkThrowable]
          (depth, error.getClass, error.getErrorClass, error.getSqlState)
        }
        assert(overflow(jvmFailure)._3 == "ARITHMETIC_OVERFLOW", s"JVM writer: $jvmFailure")
        assert(
          overflow(nativeFailure) == overflow(jvmFailure),
          s"native writer: $nativeFailure\nJVM writer: $jvmFailure")
        Seq(nativeTable, jvmTable).foreach { table =>
          assert(spark.table(s"$catalog.$ns.$table").count() == 0, s"$table committed rows")
        }
      }
    }
  }

  test("native acceleration: target-file-size rolls on iceberg-java's 1000-row cadence") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      createTable(
        "native_roll",
        partitionSpec = "",
        properties = Some("'write.target-file-size-bytes'='1'"))
      // One upstream slice and a batch big enough to hold every row: with a 1-byte target this
      // only rolls if the writer re-checks the target size inside the batch, every 1000 rows, the
      // way iceberg-java's RollingFileWriter does. Iceberg's own
      // TestSparkDataWrite.testUnpartitionedCreateWithTargetFileSizeViaTableProperties makes the
      // same 4 x 1000 assertion against the JVM writer.
      withSQLConf(CometConf.COMET_BATCH_SIZE.key -> "8192") {
        assertNativeWriteEngages("native_roll", 1 to 4000) {
          coalesceInsert("native_roll", (1 to 4000).map(i => (i, "r", i.toDouble)))
        }
      }
      val fileRows = spark
        .sql("SELECT record_count FROM cat.db.native_roll.data_files")
        .collect()
        .map(_.getLong(0))
        .toSeq
      assert(fileRows == Seq(1000L, 1000L, 1000L, 1000L), s"unexpected file sizes: $fileRows")
    }
  }

  // https://github.com/apache/datafusion-comet/issues/6114. parquet-mr writes a column chunk
  // plain, with no dictionary page, when its first page shows the dictionary saving nothing;
  // parquet-rs on its own keeps a dictionary until it fills. Both writers write the same rows here
  // and their footers are compared column by column. `near_below` and `near_above` sit either side
  // of parquet-mr's cut-off for its 20000-row first page: a choice made from a 1000-row sample
  // would write `near_below` plain, and one made from all 30000 rows would keep a dictionary for
  // `near_above`.
  test("native acceleration: data files have dictionary pages exactly where iceberg-java's do") {
    assumeNativeAcceleration()
    withIcebergCatalog { warehouseDir =>
      // A single Parquet file read back as one task: both writers see the same rows in the same
      // order, and the native write gets a native child.
      val source = new File(warehouseDir, "dictionary_src").getAbsolutePath
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        spark
          .range(0, 30000, 1, 1)
          .selectExpr(
            "id",
            "substr(sha2(cast(id AS STRING), 256), 1, 16) AS payload",
            "concat('c', cast(id % 50 AS STRING)) AS category",
            "cast(id % 10 AS INT) AS small",
            "cast(pmod(hash(id), 5000) AS INT) AS medium",
            "cast(pmod(hash(id), 14000) AS INT) AS near_below",
            "cast(pmod(hash(id), 17000) AS INT) AS near_above",
            "timestamp_micros(1700000000000000 + id * 1000003) AS ts",
            "CASE WHEN id % 2 = 0 THEN id END AS half_null",
            "CAST(NULL AS INT) AS all_null",
            "cast(id AS DOUBLE) / 7 AS ratio",
            "cast(id % 100 AS FLOAT) AS pct",
            "CAST((id % 1000) / 100 AS DECIMAL(10, 2)) AS amount",
            "date_add(DATE'2020-01-01', cast(id % 365 AS INT)) AS day",
            "id % 3 = 0 AS flag",
            "named_struct('a', id * 7, 'b', cast(id % 7 AS INT)) AS st",
            "array(cast(id % 5 AS INT), cast(id % 3 AS INT)) AS small_list",
            "array(id * 3, id * 3 + 1) AS unique_list",
            "map(concat('k', cast(id % 4 AS STRING)), id) AS attrs",
            "repeat(sha2(cast(id AS STRING), 256), 3) AS wide_unique",
            "concat(repeat('x', 200), cast(id % 20 AS STRING)) AS wide_small")
          .write
          .parquet(source)
      }
      Seq("dict_native", "dict_jvm").foreach { t =>
        spark.sql(s"""
          CREATE TABLE $catalog.$ns.$t (
            id BIGINT, payload STRING, category STRING, small INT, medium INT,
            near_below INT, near_above INT, ts TIMESTAMP, half_null BIGINT, all_null INT,
            ratio DOUBLE, pct FLOAT, amount DECIMAL(10, 2), day DATE, flag BOOLEAN,
            st STRUCT<a: BIGINT, b: INT>, small_list ARRAY<INT>, unique_list ARRAY<BIGINT>,
            attrs MAP<STRING, BIGINT>, wide_unique STRING, wide_small STRING
          ) USING iceberg
        """)
      }
      def insert(t: String): Unit =
        spark.read.parquet(source).coalesce(1).writeTo(s"$catalog.$ns.$t").append()

      val snapshot = withNativeEnabled { captureWrite("dict_native")(insert("dict_native")) }
      assert(snapshot.snapshotDelta == 1L)
      val nativeExecs = snapshot.plans.flatMap { p =>
        collectWithSubqueries(p) { case e: CometIcebergWriteExec => e }
      }
      assert(nativeExecs.nonEmpty, "expected the write to engage the native path")
      insert("dict_jvm")

      def layout(t: String): Map[String, Boolean] = {
        val files = dataFileDictionaryPages(t)
        assert(files.size == 1, s"expected one data file for $t, got ${files.keys}")
        files.values.head
      }
      val native = layout("dict_native")
      val jvm = layout("dict_jvm")
      assert(native == jvm, s"native $native != iceberg-java $jvm")
      // Neither side may be degenerate: the table has columns of both kinds.
      val plain = Set(
        "id",
        "payload",
        "near_above",
        "ts",
        "half_null",
        "all_null",
        "ratio",
        "flag",
        "st.a",
        "unique_list.list.element",
        "attrs.key_value.value",
        "wide_unique")
      assert(native.collect { case (column, false) => column }.toSet == plain)
    }
  }

  test("native acceleration: every partition keeps or drops a dictionary like iceberg-java") {
    assumeNativeAcceleration()
    withIcebergCatalog { warehouseDir =>
      // `x` is unique in partition 0 and takes three values in partition 1, so a choice made once
      // for the whole write would get one of the two partitions wrong.
      val source = new File(warehouseDir, "partition_dictionary_src").getAbsolutePath
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        spark
          .range(0, 20000, 1, 1)
          .selectExpr(
            "id",
            "cast(id % 2 AS INT) AS p",
            "CASE WHEN id % 2 = 0 THEN id ELSE id % 3 END AS x")
          .write
          .parquet(source)
      }
      Seq("pdict_native", "pdict_jvm").foreach { t =>
        spark.sql(s"""
          CREATE TABLE $catalog.$ns.$t (id BIGINT, p INT, x BIGINT)
          USING iceberg PARTITIONED BY (p)
        """)
      }
      def insert(t: String): Unit =
        spark.read.parquet(source).writeTo(s"$catalog.$ns.$t").append()

      val snapshot = withNativeEnabled { captureWrite("pdict_native")(insert("pdict_native")) }
      assert(snapshot.snapshotDelta == 1L)
      val nativeExecs = snapshot.plans.flatMap { p =>
        collectWithSubqueries(p) { case e: CometIcebergWriteExec => e }
      }
      assert(nativeExecs.nonEmpty, "expected the write to engage the native path")
      insert("pdict_jvm")

      def layout(t: String): Map[Boolean, Map[String, Boolean]] =
        dataFileDictionaryPages(t).map { case (path, columns) =>
          path.contains("p=1") -> columns
        }
      val native = layout("pdict_native")
      assert(native == layout("pdict_jvm"))
      assert(native(false)("x") == false, s"partition 0 keeps a dictionary for x: $native")
      assert(native(true)("x") == true, s"partition 1 drops the dictionary for x: $native")
    }
  }

  /** The footer of every data file of `table`, by path. */
  private def dataFileFooters(table: String): Map[String, ParquetMetadata] =
    spark
      .sql(s"SELECT file_path FROM $catalog.$ns.$table.files")
      .collect()
      .map { row =>
        val path = row.getString(0)
        val reader = ParquetFileReader.open(
          HadoopInputFile.fromPath(new HadoopPath(path), spark.sessionState.newHadoopConf()))
        try path -> reader.getFooter
        finally reader.close()
      }
      .toMap

  /**
   * For every data file of `table`, by path: whether each of its columns has a dictionary page in
   * any row group, according to the encoding stats in the footer.
   */
  private def dataFileDictionaryPages(table: String): Map[String, Map[String, Boolean]] =
    dataFileFooters(table).map { case (path, footer) =>
      path -> footer.getBlocks.asScala
        .flatMap(_.getColumns.asScala)
        .groupBy(_.getPath.toDotString)
        .map { case (column, chunks) =>
          column -> chunks.exists { chunk =>
            val stats = chunk.getEncodingStats
            assert(stats != null, s"$column in $path has no encoding stats")
            stats.hasDictionaryPages
          }
        }
    }

  test(
    "native acceleration: parquet-mr settings iceberg-java ignores leave its files unchanged") {
    assumeNativeAcceleration()
    // Every key the parquet-mr that iceberg-java runs declares for writers, by how its writer
    // treats the key. iceberg-spark-runtime relocates parquet-mr, so read the copy it links.
    // An inert key gets a value that would change the file if the writer read it.
    val inert = Map(
      "parquet.block.row.count.limit" -> "1000",
      "parquet.block.size" -> "65536",
      "parquet.bloom.filter.adaptive.enabled" -> "true",
      "parquet.bloom.filter.candidates.number" -> "3",
      "parquet.bloom.filter.enabled" -> "true",
      "parquet.bloom.filter.expected.ndv" -> "100",
      "parquet.bloom.filter.fpp" -> "0.5",
      "parquet.bloom.filter.max.bytes" -> "1024",
      "parquet.column.statistics.enabled" -> "false",
      "parquet.compression" -> "GZIP",
      "parquet.compression.codec.zstd.bufferPool.enabled" -> "false",
      "parquet.dictionary.page.size" -> "1024",
      "parquet.enable.bytestreamsplit" -> "true",
      "parquet.enable.summary-metadata" -> "true",
      "parquet.memory.min.chunk.size" -> "1024",
      "parquet.memory.pool.ratio" -> "0.1",
      "parquet.page.row.count.limit" -> "100",
      "parquet.page.size" -> "1024",
      "parquet.page.size.check.estimate" -> "false",
      "parquet.page.size.row.check.max" -> "2",
      "parquet.page.size.row.check.min" -> "1",
      "parquet.page.value.count.threshold" -> "100",
      "parquet.page.write-checksum.enabled" -> "false",
      "parquet.size.statistics.enabled" -> "false",
      "parquet.statistics.truncate.length" -> "2",
      "parquet.summary.metadata.level" -> "ALL",
      "parquet.validation" -> "true",
      "parquet.write.support.class" -> "org.apache.parquet.hadoop.example.GroupWriteSupport",
      "parquet.writer.max-padding" -> "8388608",
      "parquet.writer.version" -> "PARQUET_2_0")
    // UnsupportedParquetMrKeys falls back on the first, and parquet.enable.dictionary is read
    // from the table properties under its own rule.
    val gated = Set("parquet.columnindex.truncate.length", "parquet.enable.dictionary")
    // Codec-level side channels, which change only compressed bytes.
    val sideChannels =
      Set("parquet.compression.codec.zstd.level", "parquet.compression.codec.zstd.workers")
    val parquetHadoop = IcebergReflection
      .loadClass("org.apache.iceberg.parquet.ParquetCodecFactory")
      .getSuperclass
      .getName
      .stripSuffix(".CodecFactory")
    val declared = Seq("ParquetOutputFormat", "codec.ZstandardCodec")
      .flatMap { name =>
        IcebergReflection.loadClass(s"$parquetHadoop.$name").getFields.toSeq.collect {
          case f if Modifier.isStatic(f.getModifiers) && f.getType == classOf[String] =>
            f.get(null).asInstanceOf[String]
        }
      }
      .filter(_.startsWith("parquet."))
      .toSet
    val unclassified = declared -- inert.keySet -- gated -- sideChannels
    assert(
      unclassified.isEmpty,
      "classify these parquet-mr keys here, and add any that iceberg-java's writer reads to " +
        s"UnsupportedParquetMrKeys: ${unclassified.toSeq.sorted.mkString(", ")}")

    withIcebergCatalog { warehouseDir =>
      // One Parquet file read back as one task, so every write sees the same rows in the same
      // order. With the small sizes above, a writer that read them would cut more row groups.
      val source = new File(warehouseDir, "parquet_mr_src").getAbsolutePath
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        spark
          .range(0, 20000, 1, 1)
          .selectExpr(
            "id",
            "substr(sha2(cast(id AS STRING), 256), 1, 16) AS payload",
            "concat('c', cast(id % 50 AS STRING)) AS category",
            "cast(id % 10 AS INT) AS small",
            "cast(id AS DOUBLE) / 7 AS ratio")
          .write
          .parquet(source)
      }
      def create(t: String, properties: Map[String, String]): Unit = {
        val props = properties
          .map { case (k, v) => s"'$k'='$v'" }
          .mkString(" TBLPROPERTIES (", ", ", ")")
        spark.sql(s"""
          CREATE TABLE $catalog.$ns.$t (
            id BIGINT, payload STRING, category STRING, small INT, ratio DOUBLE
          ) USING iceberg${if (properties.isEmpty) "" else props}
        """)
      }
      def insert(t: String): Unit =
        spark.read.parquet(source).coalesce(1).writeTo(s"$catalog.$ns.$t").append()
      def footer(t: String): (File, ParquetMetadata) = {
        val footers = dataFileFooters(t)
        assert(footers.size == 1, s"expected one data file for $t, got ${footers.keys}")
        val (path, metadata) = footers.head
        val uri = new java.net.URI(path)
        (if (uri.getScheme == null) new File(path) else new File(uri), metadata)
      }
      // Row groups and, per column, everything but the sizes and offsets.
      def shape(metadata: ParquetMetadata) = metadata.getBlocks.asScala.map { block =>
        block.getRowCount -> block.getColumns.asScala.map { c =>
          (
            c.getPath.toDotString,
            c.getCodec,
            c.getEncodings.asScala.toSet,
            c.getValueCount,
            c.getStatistics.toString)
        }
      }

      create("pq_plain", Map.empty)
      create("pq_inert", inert)
      create("pq_side", Map("parquet.compression.codec.zstd.level" -> "19"))
      create("pq_native", inert)
      Seq("pq_plain", "pq_inert", "pq_side").foreach(insert)

      // iceberg-java ignores every inert key: it writes the same bytes with them as without.
      val (plainFile, plainFooter) = footer("pq_plain")
      val (inertFile, inertFooter) = footer("pq_inert")
      assert(
        Files.readAllBytes(inertFile.toPath).sameElements(Files.readAllBytes(plainFile.toPath)),
        s"iceberg-java read an inert key: files of ${inertFile.length} and ${plainFile.length} " +
          s"bytes, footers ${shape(inertFooter)} and ${shape(plainFooter)}")

      // A side channel changes the compressed bytes and nothing else.
      val (_, sideFooter) = footer("pq_side")
      assert(shape(sideFooter) == shape(plainFooter))
      assert(
        sideFooter.getBlocks.asScala.map(_.getCompressedSize) !=
          plainFooter.getBlocks.asScala.map(_.getCompressedSize),
        "the zstd level did not reach iceberg-java's codec")

      // The native writer takes the same table, and matches iceberg-java's rows and dictionaries.
      val snapshot = withNativeEnabled { captureWrite("pq_native")(insert("pq_native")) }
      assert(snapshot.snapshotDelta == 1L)
      val nativeExecs = snapshot.plans.flatMap { p =>
        collectWithSubqueries(p) { case e: CometIcebergWriteExec => e }
      }
      assert(nativeExecs.nonEmpty, "expected the write to engage the native path")
      checkAnswer(
        spark.table(s"$catalog.$ns.pq_native"),
        spark.table(s"$catalog.$ns.pq_inert").collect().toSeq)
      assert(
        dataFileDictionaryPages("pq_native").values.toSeq ==
          dataFileDictionaryPages("pq_inert").values.toSeq)
    }
  }

  test("native acceleration: empty append commits exactly once with zero data files") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      createTable("native_empty", partitionSpec = "")
      val snapshot = withNativeEnabled {
        captureWrite("native_empty") {
          spark.sql(
            "INSERT INTO cat.db.native_empty SELECT id, region, amount " +
              "FROM (SELECT 1 AS id, 'r' AS region, 1.0 AS amount) WHERE id < 0")
        }
      }
      assert(
        snapshot.snapshotDelta == 1L,
        s"expected exactly 1 commit for the empty append, got ${snapshot.snapshotDelta}")
      val nativeExecs = snapshot.plans.flatMap { p =>
        collectWithSubqueries(p) { case e: CometIcebergWriteExec => e }
      }
      assert(nativeExecs.nonEmpty, "expected the empty append to engage the native writer")
      val files = spark
        .sql("SELECT count(*) FROM cat.db.native_empty.data_files")
        .collect()
        .head
        .getLong(0)
      assert(files == 0L, s"expected no data files from an empty append, got $files")
      assertRows("native_empty", Seq.empty)
    }
  }

  test("native acceleration: empty append to a partitioned table commits with zero data files") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      // The unpartitioned test above ends in UnpartitionedWriter::close() with nothing written;
      // these end in ClusteredWriter::close() (the partitioned default) and FanoutWriter::close()
      // respectively, with the partition splitter never invoked at all.
      Seq(
        ("native_empty_clustered", None),
        ("native_empty_fanout", Some("'write.spark.fanout.enabled'='true'"))).foreach {
        case (table, props) =>
          createTable(table, partitionSpec = "PARTITIONED BY (region)", props)
          val snapshot = withNativeEnabled {
            captureWrite(table) {
              spark.sql(s"INSERT INTO $catalog.$ns.$table SELECT id, region, amount " +
                "FROM (SELECT 1 AS id, 'r' AS region, 1.0 AS amount) WHERE id < 0")
            }
          }
          assert(
            snapshot.snapshotDelta == 1L,
            s"expected exactly 1 commit for the empty append to $table, " +
              s"got ${snapshot.snapshotDelta}")
          val nativeExecs = snapshot.plans.flatMap { p =>
            collectWithSubqueries(p) { case e: CometIcebergWriteExec => e }
          }
          assert(
            nativeExecs.nonEmpty,
            s"expected the empty append to $table to engage the native writer")
          val files = spark
            .sql(s"SELECT count(*) FROM $catalog.$ns.$table.data_files")
            .collect()
            .head
            .getLong(0)
          assert(
            files == 0L,
            s"expected no data files from an empty append to $table, got $files")
          assertRows(table, Seq.empty)
      }
    }
  }

  // --- Manifest metadata parity ---------------------------------------------------------------
  //
  // The JVM-side metrics rebuild must reproduce iceberg-java's manifest judgment calls exactly:
  // metrics modes, truncate(N) bound adjustment, per-column overrides, and the sorted-column
  // promotion inside MetricsConfig.forTable. Each test writes identical data through the native
  // and JVM paths and compares the readable per-column manifest metrics.

  /**
   * Create `nameNative`/`nameJvm` twins via `createSql`, run `insertSql` through the native path
   * (asserting it engaged) and the JVM path, then return both tables' aggregated
   * `readable_metrics` rows produced by `metricsSql` for comparison.
   */
  private def manifestMetricsParity(
      baseName: String,
      createSql: String => Seq[String],
      insertSql: String => String,
      metricsSql: String => String): (Row, Row) = {
    val nativeTable = s"${baseName}_native"
    val jvmTable = s"${baseName}_jvm"
    Seq(nativeTable, jvmTable).foreach(t => createSql(s"$catalog.$ns.$t").foreach(spark.sql))
    val snapshot = withNativeEnabled {
      captureWrite(nativeTable)(spark.sql(insertSql(s"$catalog.$ns.$nativeTable")))
    }
    assert(snapshot.snapshotDelta == 1L)
    val nativeExecs = snapshot.plans.flatMap { p =>
      collectWithSubqueries(p) { case e: CometIcebergWriteExec => e }
    }
    assert(nativeExecs.nonEmpty, s"expected the $baseName write to engage the native path")
    spark.sql(insertSql(s"$catalog.$ns.$jvmTable"))

    def collectMetrics(t: String): Row = {
      val rows = spark.sql(metricsSql(s"$catalog.$ns.$t.data_files")).collect()
      assert(rows.length == 1, s"expected one aggregated metrics row for $t")
      rows.head
    }
    (collectMetrics(nativeTable), collectMetrics(jvmTable))
  }

  test("native acceleration: string bounds are truncated like the JVM writer") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      // Both values exceed Iceberg's default truncate(16): the manifest lower bound must be the
      // 16-code-point prefix and the upper bound the prefix with its last code point incremented.
      val (native, jvm) = manifestMetricsParity(
        "trunc",
        t => Seq(s"CREATE TABLE $t (id INT, s STRING) USING iceberg"),
        t => s"""
          INSERT INTO $t VALUES
            (1, 'aaaaaaaaaaaaaaaaAAAA'),
            (2, 'zzzzzzzzzzzzzzzzZZZZ')
        """,
        f => s"""
          SELECT
            min(readable_metrics.s.lower_bound),
            max(readable_metrics.s.upper_bound),
            sum(readable_metrics.s.value_count)
          FROM $f
        """)
      assert(native == jvm, s"native $native != jvm $jvm")
      assert(native.getString(0) == "aaaaaaaaaaaaaaaa", "lower bound is the truncated prefix")
      assert(
        native.getString(1) == "zzzzzzzzzzzzzzz{",
        "upper bound is the truncated prefix with the last code point incremented")
    }
  }

  test("native acceleration: metrics mode none drops counts and bounds like the JVM writer") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      // `id` is overridden to full and must keep everything; `s` follows the `none` default and
      // must lose counts and bounds entirely.
      val (native, jvm) = manifestMetricsParity(
        "mode_none",
        t => Seq(s"""
          CREATE TABLE $t (id INT, s STRING) USING iceberg
          TBLPROPERTIES (
            'write.metadata.metrics.default'='none',
            'write.metadata.metrics.column.id'='full'
          )
        """),
        t => s"INSERT INTO $t VALUES (1, 'aaa'), (7, 'zzz')",
        f => s"""
          SELECT
            min(readable_metrics.id.lower_bound),
            max(readable_metrics.id.upper_bound),
            sum(readable_metrics.id.value_count),
            min(readable_metrics.s.lower_bound),
            max(readable_metrics.s.upper_bound),
            sum(readable_metrics.s.value_count),
            sum(readable_metrics.s.null_value_count)
          FROM $f
        """)
      assert(native == jvm, s"native $native != jvm $jvm")
      assert(native.getInt(0) == 1 && native.getInt(1) == 7 && native.getLong(2) == 2L)
      assert((3 to 6).forall(native.isNullAt), s"expected no metrics for s, got $native")
    }
  }

  test("native acceleration: counts mode with a sort order promotes sorted-column bounds") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      // Under `counts`, plain columns keep counts but no bounds; MetricsConfig.forTable promotes
      // columns of the table sort order to truncate(16), so `s` regains bounds. Pins that the
      // rebuild resolves the config from the table (with sort order), not from raw properties.
      val (native, jvm) = manifestMetricsParity(
        "mode_counts",
        t =>
          Seq(
            s"""
          CREATE TABLE $t (id INT, s STRING) USING iceberg
          TBLPROPERTIES ('write.metadata.metrics.default'='counts')
        """,
            s"ALTER TABLE $t WRITE ORDERED BY s"),
        t => s"INSERT INTO $t VALUES (1, 'aaa'), (7, 'zzz')",
        f => s"""
          SELECT
            sum(readable_metrics.id.value_count),
            min(readable_metrics.id.lower_bound),
            max(readable_metrics.id.upper_bound),
            min(readable_metrics.s.lower_bound),
            max(readable_metrics.s.upper_bound)
          FROM $f
        """)
      assert(native == jvm, s"native $native != jvm $jvm")
      assert(native.getLong(0) == 2L, "counts mode keeps value counts")
      assert(native.isNullAt(1) && native.isNullAt(2), "counts mode drops unsorted bounds")
      assert(
        native.getString(3) == "aaa" && native.getString(4) == "zzz",
        "sorted column is promoted to truncate(16) and keeps bounds")
    }
  }

  // iceberg-java's `PartitionSpec.partitionToPath` runs every partition name and value through
  // `URLEncoder.encode`, and iceberg-rust's `partition_to_path` uses the same
  // application/x-www-form-urlencoded table (apache/iceberg-rust#2875). Readers resolve files
  // through manifest metadata rather than paths, but the committed location still has to be one
  // every FileIO can open: an unescaped `#` in an S3 key is a fragment delimiter to `S3FileIO`.
  test("native acceleration: partition paths are URL-escaped like iceberg-java") {
    assumeNativeAcceleration()
    withIcebergCatalog { warehouseDir =>
      createTable("escaped_native", partitionSpec = "PARTITIONED BY (region)")
      createTable("escaped_jvm", partitionSpec = "PARTITIONED BY (region)")
      val regions = Seq("a/b", "c#d", "e?f", "g h", "i=j", "k%l", "m+n", "*-._", "日本", "")
      val values = regions.zipWithIndex
        .map { case (region, i) => s"($i, '$region', $i.5)" }
        .mkString(", ")

      assertNativeWriteEngages("escaped_native", regions.indices) {
        spark.sql(s"INSERT INTO $catalog.$ns.escaped_native VALUES $values")
      }
      spark.sql(s"INSERT INTO $catalog.$ns.escaped_jvm VALUES $values")

      // Every partition directory the native writer produced exists in the JVM writer's layout
      // and vice versa, so the two tables are byte-for-byte compatible in their data locations.
      val nativeDirs = partitionDirs(warehouseDir, "escaped_native")
      assert(
        nativeDirs == partitionDirs(warehouseDir, "escaped_jvm"),
        s"native layout: $nativeDirs")
      assert(nativeDirs.contains("region=a%2Fb") && nativeDirs.contains("region=c%23d"))
      assert(nativeDirs.contains("region=g+h") && nativeDirs.contains("region=*-._"))

      // Both Comet's native scan and iceberg-java's reader open the escaped locations.
      val expected = regions.zipWithIndex.map { case (region, i) => Row(i, region, i + 0.5) }
      Seq("true", "false").foreach { cometEnabled =>
        withSQLConf(CometConf.COMET_ENABLED.key -> cometEnabled) {
          val rows = spark
            .sql(s"SELECT id, region, amount FROM $catalog.$ns.escaped_native ORDER BY id")
            .collect()
            .toSeq
          assert(rows == expected, s"comet=$cometEnabled: $rows")
        }
      }
    }
  }

  // A one-byte target file size makes the rolling writer finalize a file at every roll point, and
  // the writer's roll points sit on a 1000-row grid, so the source has to be thousands of rows for
  // the failing task to have finalized anything. A 1000-row Comet batch size hands the writer one
  // grid step per batch, so several files are already finalized when the UDF throws on id 7000 --
  // whatever the source's own partitioning is. iceberg-java's writer abort deletes such files; the
  // native path must too.
  test("native acceleration: a failed task deletes the data files it already finalized") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      val session = spark
      import session.implicits._
      (1 to 10000)
        .map(i => (i, s"r$i", i.toDouble))
        .toDF("id", "region", "amount")
        .coalesce(1)
        .createOrReplaceTempView("cleanup_src")
      spark.udf.register(
        "boom_on_seven_cleanup",
        (id: Int) => {
          if (id == 7000) throw new RuntimeException("boom")
          id
        })
      val rollingProps = Some("'write.target-file-size-bytes'='1'")

      withNativeEnabled(withSQLConf(CometConf.COMET_BATCH_SIZE.key -> "1000") {
        // Control: the same source and settings without the failure roll into several files, so
        // the failing run below really does have finalized files to clean up.
        createTable("cleanup_control", partitionSpec = "", properties = rollingProps)
        val controlPlans = capturePlans(spark) {
          spark.sql(
            s"INSERT INTO $catalog.$ns.cleanup_control SELECT id, region, amount FROM cleanup_src")
        }
        assert(
          controlPlans.exists(p =>
            collectWithSubqueries(p) { case w: CometIcebergWriteExec => w }.nonEmpty),
          "control write did not run natively")
        val controlFiles = parquetFiles(dataDir("cleanup_control"))
        assert(controlFiles.size >= 3, s"expected the writer to roll files, got $controlFiles")

        createTable("cleanup_target", partitionSpec = "", properties = rollingProps)
        coalesceInsert("cleanup_target", Seq((0, "seed", 0.0)))
        val committed = parquetFiles(dataDir("cleanup_target"))
        assert(committed.size == 1)
        val before = countSnapshots("cleanup_target")

        val (failedPlans, error) = captureFailedPlans(spark) {
          spark.sql(s"INSERT INTO $catalog.$ns.cleanup_target " +
            "SELECT boom_on_seven_cleanup(id), region, amount FROM cleanup_src")
        }
        assert(
          error.toSeq
            .flatMap(exceptionChain)
            .exists(t => Option(t.getMessage).exists(_.contains("boom"))),
          s"expected the injected task failure to surface, got $error")
        assert(
          failedPlans.exists(p =>
            collectWithSubqueries(p) { case w: CometIcebergWriteExec => w }.nonEmpty),
          s"failed write did not run natively:\n${failedPlans.mkString("\n--\n")}")
        assert(countSnapshots("cleanup_target") == before, "failed write must not commit")
        val remaining = parquetFiles(dataDir("cleanup_target"))
        assert(
          remaining == committed,
          s"the failed task left data files behind: ${remaining -- committed}")
        assertRows("cleanup_target", expectedIds = Seq(0))
      })
    }
  }

  // The native writer reserves what its partitions hold from the task's memory pool. A fanout
  // write keeps every partition it has seen open, so over enough partitions it outgrows the pool.
  // It then writes out and closes the partitions holding the most, whose next rows open new
  // files, and finishes with more, smaller files where it would otherwise fail its task.
  test("native acceleration: a fanout write that outgrows the memory pool closes partitions") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      val session = spark
      import session.implicits._
      // One task writes 64 partitions of 1000 random 500-byte strings, the partitions taking
      // turns, so every partition keeps getting rows. That is about 32 MB, and the pool of about
      // 4 MiB (0.002 of the suite's 2 GiB off-heap size) holds an eighth of it.
      val rows = 64000
      (0 until rows)
        .map(i => (i, s"r${i % 64}", new scala.util.Random(i).alphanumeric.take(500).mkString))
        .toDF("id", "region", "payload")
        .coalesce(1)
        .createOrReplaceTempView("fanout_oom_src")
      Seq("fanout_oom", "fanout_oom_control").foreach { table =>
        // No distribution, so one task writes every partition.
        spark.sql(s"""
          CREATE TABLE $catalog.$ns.$table (id INT, region STRING, payload STRING)
          USING iceberg
          PARTITIONED BY (region)
          TBLPROPERTIES (
            'write.spark.fanout.enabled'='true',
            'write.distribution-mode'='none')
        """)
      }

      withNativeEnabled {
        // withSQLConf returns Unit before Spark 4.0, so the assertions run inside it.
        withSQLConf(CometConf.COMET_OFFHEAP_MEMORY_POOL_FRACTION.key -> "0.002") {
          val snapshot = captureWrite("fanout_oom") {
            spark.sql(s"INSERT INTO $catalog.$ns.fanout_oom SELECT * FROM fanout_oom_src")
          }
          assert(
            snapshot.snapshotDelta == 1L,
            s"expected 1 commit, got ${snapshot.snapshotDelta}")
          val writers = snapshot.plans.flatMap { plan =>
            collectWithSubqueries(plan) { case w: CometIcebergWriteExec => w }
          }
          assert(
            writers.nonEmpty,
            s"the write did not run natively:\n${snapshot.plans.mkString("\n--\n")}")
          assert(
            writers.map(_.metrics("files_closed_early").value).sum > 0,
            "the write closed no partition early")
        }

        // With the whole pool, every partition keeps its one file open.
        spark.sql(s"INSERT INTO $catalog.$ns.fanout_oom_control SELECT * FROM fanout_oom_src")
        assert(parquetFiles(dataDir("fanout_oom_control")).size == 64)
        assert(
          parquetFiles(dataDir("fanout_oom")).size > 64,
          s"${parquetFiles(dataDir("fanout_oom")).size} files for 64 partitions")
        // Compared with the source rather than the control, which is native too and could lose
        // the same rows.
        val written = spark.sql(s"SELECT id, region, payload FROM $catalog.$ns.fanout_oom")
        val source = spark.table("fanout_oom_src")
        assert(written.count() == rows)
        assert(written.exceptAll(source).isEmpty && source.exceptAll(written).isEmpty)
      }
    }
  }

  // A write that keeps one file open has no partition to close early, so when the file outgrows
  // the pool the task fails, which Spark can retry, instead of growing in memory that no budget
  // accounts for until the executor is killed.
  test("native acceleration: a write whose open file outgrows the memory pool fails its task") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      val session = spark
      import session.implicits._
      // One task writes about 32 MB of random 500-byte strings into one file, whose row group
      // outgrows the pool of about 4 MiB (0.002 of the suite's 2 GiB off-heap size).
      val rows = 64000
      (0 until rows)
        .map(i => (i, "r", new scala.util.Random(i).alphanumeric.take(500).mkString))
        .toDF("id", "region", "payload")
        .coalesce(1)
        .createOrReplaceTempView("file_oom_src")
      Seq("file_oom", "file_oom_control").foreach { table =>
        spark.sql(s"""
          CREATE TABLE $catalog.$ns.$table (id INT, region STRING, payload STRING)
          USING iceberg
        """)
      }

      withNativeEnabled {
        withSQLConf(CometConf.COMET_OFFHEAP_MEMORY_POOL_FRACTION.key -> "0.002") {
          val (failedPlans, error) = captureFailedPlans(spark) {
            spark.sql(s"INSERT INTO $catalog.$ns.file_oom SELECT * FROM file_oom_src")
          }
          assert(
            error.toSeq
              .flatMap(exceptionChain)
              .exists(t =>
                Option(t.getMessage)
                  .exists(_.contains("Additional allocation failed for IcebergWriteExec"))),
            s"expected the native writer's out-of-memory error, got $error")
          assert(
            failedPlans.exists(p =>
              collectWithSubqueries(p) { case w: CometIcebergWriteExec => w }.nonEmpty),
            s"the failed write did not run natively:\n${failedPlans.mkString("\n--\n")}")
        }
        assert(countSnapshots("file_oom") == 0L, "the failed write must not commit")
        assert(
          parquetFiles(dataDir("file_oom")).isEmpty,
          s"the failed task left data files behind: ${parquetFiles(dataDir("file_oom"))}")

        // The executor outlived the failure, and with the whole pool the same write succeeds.
        val controlPlans = capturePlans(spark) {
          spark.sql(s"INSERT INTO $catalog.$ns.file_oom_control SELECT * FROM file_oom_src")
        }
        assert(
          controlPlans.exists(p =>
            collectWithSubqueries(p) { case w: CometIcebergWriteExec => w }.nonEmpty),
          "the control write did not run natively")
        assert(
          spark.sql(s"SELECT count(*) FROM $catalog.$ns.file_oom_control").head().getLong(0)
            == rows)
      }
    }
  }

  test("native acceleration: a pre-native handoff failure cleans up task files") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      createTable("pre_handoff_target", partitionSpec = "")
      coalesceInsert("pre_handoff_target", Seq((0, "seed", 0.0)))
      val before = countSnapshots("pre_handoff_target")
      val root = dataDir("pre_handoff_target").toPath.toAbsolutePath

      def relativePath(location: String): String = {
        val uri = new java.net.URI(location)
        val file = if (uri.getScheme == null) new File(location) else new File(uri)
        root.relativize(file.toPath.toAbsolutePath).toString
      }

      def metadataFiles: Set[String] = spark
        .sql(s"SELECT file_path FROM $catalog.$ns.pre_handoff_target.files")
        .collect()
        .map(row => relativePath(row.getString(0)))
        .toSet

      val committed = metadataFiles
      assert(committed.nonEmpty, "seed write did not create a data file")
      assert(parquetFiles(root.toFile) == committed)

      val session = spark
      import session.implicits._
      (1 to 1000)
        .map(i => (i, s"r$i", i.toDouble))
        .toDF("id", "region", "amount")
        .coalesce(1)
        .createOrReplaceTempView("pre_handoff_src")

      val attempts = new AtomicReference[Vector[(Int, Int)]](Vector.empty)
      val (failedPlans, error) = withNativeEnabled {
        CometIcebergWriteExec.withPreNativeHandoffFailpoint { () =>
          val tc = TaskContext.get()
          attempts.getAndUpdate(_ :+ ((tc.partitionId(), tc.attemptNumber())))
          throw new RuntimeException("pre-native handoff injected failure")
        } {
          captureFailedPlans(spark) {
            spark.sql(s"INSERT INTO $catalog.$ns.pre_handoff_target " +
              "SELECT id, region, amount FROM pre_handoff_src")
          }
        }
      }

      assert(
        error.toSeq
          .flatMap(exceptionChain)
          .exists(t =>
            Option(t.getMessage).exists(_.contains("pre-native handoff injected failure"))),
        s"expected the handoff failure to reach Spark, got $error")
      assert(
        failedPlans.exists(p =>
          collectWithSubqueries(p) { case w: CometIcebergWriteExec => w }.nonEmpty),
        s"failed write did not run natively:\n${failedPlans.mkString("\n--\n")}")

      val handoffs = attempts.get()
      assert(handoffs.nonEmpty, "the pre-handoff failpoint was never reached")
      assert(handoffs.forall(_._1 == 0), s"expected only partition 0: $handoffs")
      assert(
        handoffs.map(_._2) == handoffs.indices.toVector,
        s"expected consecutive attempts: $handoffs")

      assert(countSnapshots("pre_handoff_target") == before, "failed write must not commit")
      assertRows("pre_handoff_target", expectedIds = Seq(0))
      val physical = parquetFiles(root.toFile)
      val referenced = metadataFiles
      assert(physical == referenced, s"orphan files: ${physical -- referenced}")
      assert(referenced == committed, s"failed write changed the table files: $referenced")
    }
  }

  test("native acceleration: a post-native handoff failure cleans up task files") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      createTable("handoff_target", partitionSpec = "")
      coalesceInsert("handoff_target", Seq((0, "seed", 0.0)))
      val before = countSnapshots("handoff_target")
      val root = dataDir("handoff_target").toPath.toAbsolutePath

      def relativePath(location: String): String = {
        val uri = new java.net.URI(location)
        val file = if (uri.getScheme == null) new File(location) else new File(uri)
        root.relativize(file.toPath.toAbsolutePath).toString
      }

      def metadataFiles: Set[String] = spark
        .sql(s"SELECT file_path FROM $catalog.$ns.handoff_target.files")
        .collect()
        .map(row => relativePath(row.getString(0)))
        .toSet

      val committed = metadataFiles
      assert(committed.nonEmpty, "seed write did not create a data file")
      assert(parquetFiles(root.toFile) == committed)

      val session = spark
      import session.implicits._
      (1 to 1000)
        .map(i => (i, s"r$i", i.toDouble))
        .toDF("id", "region", "amount")
        .coalesce(1)
        .createOrReplaceTempView("handoff_src")

      val attempts = new AtomicReference[Vector[(Int, Int, Vector[String])]](Vector.empty)
      val (failedPlans, error) = withNativeEnabled {
        CometIcebergWriteExec.withPostNativeHandoffFailpoint { locations =>
          val tc = TaskContext.get()
          attempts.getAndUpdate(_ :+ ((tc.partitionId(), tc.attemptNumber(), locations.toVector)))
          throw new RuntimeException("post-native handoff injected failure")
        } {
          captureFailedPlans(spark) {
            spark.sql(s"INSERT INTO $catalog.$ns.handoff_target " +
              "SELECT id, region, amount FROM handoff_src")
          }
        }
      }
      assert(
        error.toSeq
          .flatMap(exceptionChain)
          .exists(t =>
            Option(t.getMessage).exists(_.contains("post-native handoff injected failure"))),
        s"expected the handoff failure to reach Spark, got $error")
      assert(
        failedPlans.exists(p =>
          collectWithSubqueries(p) { case w: CometIcebergWriteExec => w }.nonEmpty),
        s"failed write did not run natively:\n${failedPlans.mkString("\n--\n")}")
      val handoffs = attempts.get()
      assert(handoffs.forall(_._1 == 0), s"expected only partition 0: $handoffs")
      assert(
        handoffs.map(_._2) == handoffs.indices.toVector,
        s"expected consecutive attempts: $handoffs")
      assert(
        handoffs.forall(_._3.nonEmpty),
        s"native payload reported no written files: $handoffs")
      val failedPaths = handoffs.flatMap(_._3).map(relativePath).toSet

      assert(countSnapshots("handoff_target") == before, "failed write must not commit")
      assertRows("handoff_target", expectedIds = Seq(0))
      val physical = parquetFiles(root.toFile)
      val referenced = metadataFiles
      assert(physical == referenced, s"orphan files: ${physical -- referenced}")
      assert(referenced == committed, s"failed write changed the table files: $referenced")
      assert(
        (failedPaths intersect physical).isEmpty,
        s"failed task files survived: $failedPaths")
      assert(
        (failedPaths intersect referenced).isEmpty,
        s"failed task files were committed: $failedPaths")
    }
  }

  test("native acceleration: a post-native handoff failure retries once") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      val table = "handoff_retry_target"
      createTable(table, partitionSpec = "")
      val session = spark
      import session.implicits._
      (1 to 1000)
        .map(i => (i, s"r$i", i.toDouble))
        .toDF("id", "region", "amount")
        .coalesce(1)
        .createOrReplaceTempView("handoff_retry_src")

      val handoffs = new AtomicReference[Vector[(Int, Vector[String])]](Vector.empty)
      val snapshot = withNativeEnabled {
        CometIcebergWriteExec.withPostNativeHandoffFailpoint { locations =>
          val attempt = TaskContext.get().attemptNumber()
          handoffs.getAndUpdate(_ :+ ((attempt, locations.toVector)))
          if (attempt == 0) throw new RuntimeException("first handoff fails")
        } {
          captureWrite(table) {
            spark.sql(s"INSERT INTO $catalog.$ns.$table " +
              "SELECT id, region, amount FROM handoff_retry_src")
          }
        }
      }
      assert(snapshot.snapshotDelta == 1L, s"expected one snapshot, got $snapshot")
      assert(
        snapshot.plans.exists(p =>
          collectWithSubqueries(p) { case w: CometIcebergWriteExec => w }.nonEmpty),
        s"retry did not run the native writer: ${snapshot.plans.mkString("\n--\n")}")
      val attempts = handoffs.get()
      assert(
        attempts.map(_._1) == Vector(0, 1),
        s"expected one failed attempt and retry: $attempts")
      assert(attempts.forall(_._2.nonEmpty), s"native handoff reported no files: $attempts")
      val root = dataDir(table).toPath.toAbsolutePath
      def relativePath(location: String): String = {
        val uri = new java.net.URI(location)
        val file = if (uri.getScheme == null) new File(location) else new File(uri)
        root.relativize(file.toPath.toAbsolutePath).toString
      }
      val failedPaths = attempts.head._2.map(relativePath).toSet
      val winnerPaths = attempts.last._2.map(relativePath).toSet
      assert(
        (failedPaths intersect winnerPaths).isEmpty,
        "retry reused failed attempt file names")
      val referenced = spark
        .sql(s"SELECT file_path FROM $catalog.$ns.$table.files")
        .collect()
        .map(row => relativePath(row.getString(0)))
        .toSet
      val physical = parquetFiles(root.toFile)
      assert(referenced == winnerPaths, s"manifest differs from retry files: $referenced")
      assert(
        physical == referenced,
        s"orphan or missing files: ${physical -- referenced}, ${referenced -- physical}")
      assert(
        (failedPaths intersect physical).isEmpty,
        s"failed attempt files survived: $failedPaths")
      assertRows(table, expectedIds = 1 to 1000)
    }
  }

  test("native acceleration: a mid-write failure retries without orphan files") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      val session = spark
      import session.implicits._
      (1 to 10000)
        .map(i => (i, s"r$i", i.toDouble))
        .toDF("id", "region", "amount")
        .coalesce(1)
        .createOrReplaceTempView("retry_src")
      // The native writer holds back a partition's first data page of rows for its dictionary
      // choice and writes nothing before then. A 1000-row page lets it finalize files well before
      // the failure at row 7000, which the default 20000-row page would not.
      createTable(
        "retry_target",
        partitionSpec = "",
        properties =
          Some("'write.target-file-size-bytes'='1', 'write.parquet.page-row-limit'='1000'"))
      NativeWriteRetryProbe.reset()
      val dataLocation = dataDir("retry_target").getAbsolutePath
      spark.udf.register(
        "reject_next_native_file_once",
        (id: Int) => NativeWriteRetryProbe.check(id, dataLocation))

      val snapshot = withNativeEnabled {
        captureWrite("retry_target") {
          withSQLConf(CometConf.COMET_BATCH_SIZE.key -> "1000") {
            spark.sql(s"INSERT INTO $catalog.$ns.retry_target " +
              "SELECT reject_next_native_file_once(id), region, amount FROM retry_src")
          }
        }
      }
      assert(snapshot.snapshotDelta == 1L, s"expected one snapshot, got $snapshot")
      assert(
        NativeWriteRetryProbe.blockerCreated,
        "the storage failure was not armed: " +
          NativeWriteRetryProbe.failureReason.getOrElse("unknown reason"))
      assert(NativeWriteRetryProbe.retrySeen, "Spark did not run a retry attempt")
      assert(NativeWriteRetryProbe.blockersRemoved, "the retry did not remove every blocker")
      val failedPaths = NativeWriteRetryProbe.failedPaths
      assert(failedPaths.nonEmpty, "the failing attempt had not finalized a data file")
      assert(
        snapshot.plans.exists(p =>
          collectWithSubqueries(p) { case w: CometIcebergWriteExec => w }.nonEmpty),
        s"retry did not use the native writer: ${snapshot.plans.mkString("\n--\n")}")

      val physical = parquetFiles(dataDir("retry_target"))
      val root = new File(dataLocation).toPath.toAbsolutePath
      val referenced = spark
        .sql(s"SELECT file_path FROM $catalog.$ns.retry_target.files")
        .collect()
        .map { row =>
          val location = row.getString(0)
          val uri = new java.net.URI(location)
          val file = if (uri.getScheme == null) new File(location) else new File(uri)
          root.relativize(file.toPath).toString
        }
        .toSet
      assert(referenced.nonEmpty)
      assert(physical == referenced, s"orphan files: ${physical -- referenced}")
      assert(
        (failedPaths intersect physical).isEmpty,
        s"failed attempt files survived: $failedPaths")
      assert(
        (failedPaths intersect referenced).isEmpty,
        s"a failed attempt file was referenced by the manifest: $failedPaths")
      val counts = spark
        .sql(s"SELECT count(*), count(DISTINCT id) FROM $catalog.$ns.retry_target")
        .head()
      assert(counts.getLong(0) == 10000L && counts.getLong(1) == 10000L)
    }
  }

  // A three-task write where one task fails only after the other two have finished: their
  // commit messages reached the driver, so it is the committer's job abort, not task cleanup,
  // that has to remove their data files.
  Seq(true, false).foreach { native =>
    test(s"a failed write job deletes the data files of tasks that completed (native=$native)") {
      assume(icebergAvailable, "Iceberg not available in classpath")
      withIcebergCatalog { _ =>
        val table = s"job_abort_$native"
        createTable(table, partitionSpec = "")
        coalesceInsert(table, Seq((0, "seed", 0.0)))
        val committed = parquetFiles(dataDir(table))
        val before = countSnapshots(table)
        JobAbortGate.reset(othersToFinish = 2)
        // One task per slice. The task whose slice holds id 25 waits for the other two while it
        // computes that slice, which runs in JVM code on its own task thread. Waiting inside the
        // UDF instead would hold the thread that evaluates the native plan, which can be a worker
        // of Comet's process-wide Tokio runtime, and with one worker the other two tasks' plans
        // could not run. See https://github.com/apache/datafusion-comet/issues/6643.
        val rows = spark.sparkContext
          .parallelize(1 to 30, numSlices = 3)
          .mapPartitions { ids =>
            val slice = ids.toVector
            if (slice.contains(25)) JobAbortGate.awaitOthers()
            slice.iterator.map(i => Row(i, s"r$i", i.toDouble))
          }
        val schema = StructType(
          Seq(
            StructField("id", IntegerType),
            StructField("region", StringType),
            StructField("amount", DoubleType)))
        spark.createDataFrame(rows, schema).createOrReplaceTempView("job_abort_src")
        spark.udf.register(
          "boom_at_25",
          (id: Int) => if (id == 25) throw new RuntimeException("boom") else id)
        val listener = new SparkListener {
          override def onTaskEnd(taskEnd: SparkListenerTaskEnd): Unit =
            if (taskEnd.reason == Success) JobAbortGate.taskFinished()
        }
        // Drain the setup writes' task-end events first, or they can count toward the gate.
        CometListenerBusUtils.waitUntilEmpty(spark.sparkContext)
        spark.sparkContext.addSparkListener(listener)
        try {
          val run = () =>
            spark.sql(
              s"INSERT INTO $catalog.$ns.$table " +
                "SELECT boom_at_25(id), region, amount FROM job_abort_src")
          val (failedPlans, error) = captureFailedPlans(spark) {
            if (native) withNativeEnabled(run()) else run()
          }
          assert(
            error.toSeq
              .flatMap(exceptionChain)
              .exists(t => Option(t.getMessage).exists(_.contains("boom"))),
            s"expected the injected task failure to surface, got $error")
          val nativeWrites = failedPlans.flatMap(p =>
            collectWithSubqueries(p) { case w: CometIcebergWriteExec => w })
          assert(
            nativeWrites.nonEmpty == native,
            s"native=$native but the failed plans were:\n${failedPlans.mkString("\n--\n")}")
        } finally {
          spark.sparkContext.removeSparkListener(listener)
        }
        assert(JobAbortGate.finished >= 2, "the gate must have seen two completed tasks")
        assert(countSnapshots(table) == before, "failed write must not commit")
        val remaining = parquetFiles(dataDir(table))
        assert(
          remaining == committed,
          s"completed tasks left data files behind: ${remaining -- committed}")
        assertRows(table, expectedIds = Seq(0))
      }
    }
  }

  test("deleteFilesQuietly removes data files through the table FileIO and never throws") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      createTable("delete_quietly", partitionSpec = "PARTITIONED BY (region)")
      spark.sql(s"INSERT INTO $catalog.$ns.delete_quietly VALUES (1, 'us', 1.0), (2, 'eu', 2.0)")
      val locations = spark
        .sql(s"SELECT file_path FROM $catalog.$ns.delete_quietly.files")
        .collect()
        .map(_.getString(0))
        .toSeq
      assert(locations.size == 2)
      val io = IcebergReflection
        .getTableIO(loadIcebergTable(spark, catalog, ns, "delete_quietly"))
        .getOrElse(fail("table.io() unavailable"))

      val deleted = IcebergReflection.deleteFilesQuietly(
        io,
        locations :+ s"${locations.head}.missing",
        "test")
      assert(deleted == locations.size + 1, s"deleted=$deleted")
      assert(parquetFiles(dataDir("delete_quietly")).isEmpty)
      // Deleting the same paths again is a no-op rather than an error.
      IcebergReflection.deleteFilesQuietly(io, locations, "test")
    }
  }

  // The gap this closes: the locations the cleanup listener works from come off the native
  // payload's own locations column, not out of the manifest, so a failure decoding that manifest
  // -- the step the locations would otherwise have to be recovered from -- is still covered.
  test("the write cleanup listener deletes the locations the native writer reported") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      createTable("listener_cleanup", partitionSpec = "PARTITIONED BY (region)")
      spark.sql(
        s"INSERT INTO $catalog.$ns.listener_cleanup VALUES (1, 'us', 1.0), (2, 'eu', 2.0)")
      val locations = spark
        .sql(s"SELECT file_path FROM $catalog.$ns.listener_cleanup.files")
        .collect()
        .map(_.getString(0))
        .toSeq
      assert(locations.size == 2)
      val io = IcebergReflection
        .getTableIO(loadIcebergTable(spark, catalog, ns, "listener_cleanup"))
        .getOrElse(fail("table.io() unavailable"))

      // The listener identifies its task from the context captured at construction, so its
      // argument goes unused; it is registered before the native payload arrives, and until it
      // has been handed the locations it owns nothing and must leave the table alone.
      val cleanup = new CometIcebergWriteExec.WrittenFileCleanup(io)
      cleanup.onTaskFailure(null, new RuntimeException("boom"))
      assert(parquetFiles(dataDir("listener_cleanup")).size == 2)

      cleanup.own(locations)
      cleanup.onTaskFailure(null, new RuntimeException("boom"))
      assert(parquetFiles(dataDir("listener_cleanup")).isEmpty)
    }
  }

  test("the written-file locations column round-trips the native framing") {
    // Mirrors `encode_locations` in `iceberg_write.rs`.
    def encode(locations: Seq[String]): Array[Byte] = {
      val bytes = new java.io.ByteArrayOutputStream()
      val out = new java.io.DataOutputStream(bytes)
      out.writeInt(locations.size)
      locations.foreach { location =>
        val utf8 = location.getBytes(java.nio.charset.StandardCharsets.UTF_8)
        out.writeInt(utf8.length)
        out.write(utf8)
      }
      bytes.toByteArray
    }
    // Explicit lengths rather than a separator, so a path is decoded as one location whatever it
    // contains: an escaped partition path, a newline, non-ASCII.
    val locations = Seq(
      "s3://bucket/t/data/00000-00001-op-00001.parquet",
      "file:/tmp/t/data/region=a%2Fb/00000-00001-op-00002.parquet",
      "file:/tmp/t/data/odd\nname.parquet",
      "file:/tmp/t/data/日本.parquet")
    assert(CometIcebergWriteExec.decodeLocations(encode(locations)) == locations)
    assert(CometIcebergWriteExec.decodeLocations(encode(Nil)) == Nil)
    assert(CometIcebergWriteExec.decodeLocations(Array.emptyByteArray) == Nil)
    // A framing divergence between the two sides has to fail loudly rather than hand cleanup a
    // truncated list of files to delete.
    val trailing = encode(locations) :+ 0.toByte
    assert(
      intercept[IllegalArgumentException](
        CometIcebergWriteExec.decodeLocations(trailing)).getMessage
        .contains("trailing byte"))
  }

  test("native acceleration: wide primitive types keep JVM-parity values and manifest metrics") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      // A non-UTC session zone is the case where a silent timestamp shift would hide: `ts`
      // (timestamptz) must be normalised through the zone while `ts_ntz` must pass through
      // untouched. The remaining columns widen the type surface the native writer is pinned on:
      // both decimal encodings (int64-backed and fixed-16-backed), date, binary, boolean, bigint,
      // and float.
      withSQLConf("spark.sql.session.timeZone" -> "America/New_York") {
        val (native, jvm) = manifestMetricsParity(
          "wide",
          t => Seq(s"""
            CREATE TABLE $t (
              id BIGINT,
              flag BOOLEAN,
              f FLOAT,
              dec9 DECIMAL(9, 2),
              dec38 DECIMAL(38, 10),
              d DATE,
              ts TIMESTAMP,
              ts_ntz TIMESTAMP_NTZ,
              bin BINARY
            ) USING iceberg
          """),
          t => s"""
            INSERT INTO $t VALUES
              (1, true, 1.5, 12345.67, 1234567890.1234567890,
               DATE'2024-03-15', TIMESTAMP'2024-03-15 10:30:00',
               TIMESTAMP_NTZ'2024-03-15 10:30:00', X'0102'),
              (2, false, -2.25, -0.01, -0.0000000001,
               DATE'1969-12-31', TIMESTAMP'1969-12-31 23:59:59',
               TIMESTAMP_NTZ'1969-12-31 23:59:59', X'FF00')
          """,
          f => s"""
            SELECT
              min(readable_metrics.ts.lower_bound), max(readable_metrics.ts.upper_bound),
              min(readable_metrics.ts_ntz.lower_bound), max(readable_metrics.ts_ntz.upper_bound),
              min(readable_metrics.d.lower_bound), max(readable_metrics.d.upper_bound),
              min(readable_metrics.dec9.lower_bound), max(readable_metrics.dec9.upper_bound),
              min(readable_metrics.dec38.lower_bound), max(readable_metrics.dec38.upper_bound),
              min(readable_metrics.f.lower_bound), max(readable_metrics.f.upper_bound),
              min(readable_metrics.bin.lower_bound), max(readable_metrics.bin.upper_bound),
              sum(readable_metrics.flag.value_count), sum(readable_metrics.id.value_count)
            FROM $f
          """)
        assert(native == jvm, s"native $native != jvm $jvm")

        def rows(t: String): Seq[Row] =
          spark.table(s"$catalog.$ns.$t").orderBy("id").collect().toSeq
        assert(rows("wide_native") == rows("wide_jvm"))
        // Absolute semantics, not just twin parity: the timestamptz value must read back as the
        // same zoned instant it was written as, and the ntz value must be zone-independent.
        val matched = spark
          .sql(s"""
            SELECT count(*) FROM $catalog.$ns.wide_native
            WHERE ts = TIMESTAMP'2024-03-15 10:30:00'
              AND ts_ntz = TIMESTAMP_NTZ'2024-03-15 10:30:00'
          """)
          .collect()
          .head
          .getLong(0)
        assert(matched == 1L, "timestamp values shifted on the native write path")
      }
    }
  }

  test(
    "native Iceberg writer: required-field bridge preserves primitive values and UTC partitions") {
    assume(icebergAvailable)
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles",
      SQLConf.DATETIME_JAVA8API_ENABLED.key -> "false",
      SQLConf.TIMESTAMP_TYPE.key -> "TIMESTAMP_LTZ",
      SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "TIMESTAMP_MICROS") {
      withIcebergCatalog { warehouseDir =>
        withTempPath { path =>
          val columns = "ts TIMESTAMP, dt DATE, dec_value DECIMAL(38,10), f FLOAT, d DOUBLE"
          def row(id: Int, ts: String, date: String, decimal: String, f: Float, d: Double): Row =
            Row(
              id,
              Timestamp.from(Instant.parse(ts)),
              Date.valueOf(date),
              new BigDecimal(decimal),
              f,
              d)

          // The first two instants straddle UTC midnight. The next one crosses local midnight
          // but still belongs to the second UTC partition.
          val expectedRows = Seq(
            row(
              1,
              "1969-12-31T23:59:59.999999Z",
              "1969-12-31",
              "1234567890123456789012345678.0123456789",
              -0.0f,
              0.0d),
            row(
              2,
              "1970-01-01T00:00:00.000001Z",
              "1970-01-01",
              "-1234567890123456789012345678.9876543210",
              0.0f,
              -0.0d),
            row(
              3,
              "1970-01-01T08:00:00.000001Z",
              "2000-02-29",
              "0.0000000001",
              Float.NaN,
              Double.NaN),
            row(4, "1970-01-02T00:00:00.123456Z", "2024-03-01", "-0.0000000001", 1.25f, -2.5d))
          spark
            .createDataFrame(
              spark.sparkContext.parallelize(expectedRows, 1),
              StructType.fromDDL(s"id INT, $columns"))
            .write
            .parquet(path.toString)
          val input = spark.read.parquet(path.toString)
          assert(input.schema("id").nullable)

          val (nativeTable, jvmTable) = ("required_primitive_native", "required_primitive_jvm")
          val tables = Seq(nativeTable, jvmTable)
          tables.foreach { table =>
            sql(s"""CREATE TABLE $catalog.$ns.$table (id INT NOT NULL, $columns)
              |USING iceberg PARTITIONED BY (days(ts))
              |TBLPROPERTIES ('write.spark.fanout.enabled'='false')
              |""".stripMargin)
            sql(s"ALTER TABLE $catalog.$ns.$table WRITE ORDERED BY id")
          }
          def append(table: String): Unit =
            input.writeTo(s"$catalog.$ns.$table").option("distribution-mode", "none").append()

          val native = withNativeEnabled { captureWrite(nativeTable)(append(nativeTable)) }
          assert(native.snapshotDelta == 1)
          assertSparkRequiredWrite(native.plans)

          val jvm = captureWrite(jvmTable)(append(jvmTable))
          assertExactlyOneCommit(jvm)
          val (_, javaWriters) = collectIcebergWriteOps(jvm.plans)
          assert(javaWriters.forall(hasRequiredProjection), jvm.plans.mkString("\n"))
          assert(jvm.plans.forall(p =>
            collectWithSubqueries(p) { case w: CometIcebergWriteExec => w }.isEmpty))

          def partitionSummaries(table: String): Seq[Row] = spark
            .sql(s"SELECT partition_summaries FROM $catalog.$ns.$table.manifests")
            .collect()
            .flatMap(_.getSeq[Row](0))
            .toSeq

          withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
            tables.foreach { table =>
              val rows = sql(s"SELECT * FROM $catalog.$ns.$table ORDER BY id").collect()
              assert(rows.length == expectedRows.length, table)
              rows.zip(expectedRows).foreach { case (actual, expected) =>
                assert(actual.toSeq.take(4) == expected.toSeq.take(4), s"$table: $actual")
                val (f, expectedF) = (actual.getFloat(4), expected.getFloat(4))
                val (d, expectedD) = (actual.getDouble(5), expected.getDouble(5))
                val floatMatches =
                  if (expectedF.isNaN) f.isNaN
                  else floatToRawIntBits(f) == floatToRawIntBits(expectedF)
                val doubleMatches =
                  if (expectedD.isNaN) d.isNaN
                  else doubleToRawLongBits(d) == doubleToRawLongBits(expectedD)
                assert(floatMatches && doubleMatches, s"$table: $actual")
              }

              assert(
                partitionDirs(warehouseDir, table) == Set(
                  "ts_day=1969-12-31",
                  "ts_day=1970-01-01",
                  "ts_day=1970-01-02"))
              val partitions = sql(s"""SELECT partition.ts_day, record_count
                |FROM $catalog.$ns.$table.files ORDER BY partition.ts_day""".stripMargin)
                .collect()
                .toSeq
              assert(
                partitions == Seq(
                  Row(Date.valueOf("1969-12-31"), 1L),
                  Row(Date.valueOf("1970-01-01"), 2L),
                  Row(Date.valueOf("1970-01-02"), 1L)),
                s"$table: $partitions")
            }
            val summaries = partitionSummaries(nativeTable)
            assert(summaries == partitionSummaries(jvmTable), s"native summaries: $summaries")
            assert(summaries.size == 1, s"native summaries: $summaries")
            val summary = summaries.head
            assert(!summary.getAs[Boolean]("contains_null"))
            assert(summary.getAs[String]("lower_bound") == "1969-12-31")
            assert(summary.getAs[String]("upper_bound") == "1970-01-02")
          }
        }
      }
    }
  }

  Seq(false, true).foreach { laterNull =>
    test(
      "native Iceberg writer: fixed-length validation preserves the first error, " +
        s"laterNull=$laterNull") {
      assume(icebergAvailable)
      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        CometConf.COMET_BATCH_SIZE.key -> "8") {
        withIcebergCatalog { _ =>
          withTempPath { path =>
            val schema = StructType(
              Seq(
                StructField("id", IntegerType, nullable = true),
                StructField("fx", BinaryType, nullable = true)))
            val invalidRows = Seq(Row(1, Array[Byte](1, 2, 3))) ++
              (if (laterNull) Seq(Row(null, Array[Byte](5, 6, 7, 8))) else Seq.empty)
            val invalidPath = new File(path, "invalid").toString
            val validPath = new File(path, "valid").toString
            withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
              spark
                .createDataFrame(spark.sparkContext.parallelize(invalidRows, 1), schema)
                .write
                .parquet(invalidPath)
              spark
                .createDataFrame(
                  spark.sparkContext.parallelize(
                    Seq(Row(1, Array[Byte](1, 2, 3, 4)), Row(2, Array[Byte](5, 6, 7, 8))),
                    1),
                  schema)
                .write
                .parquet(validPath)
              val expectedInput = Seq(Row(1, "010203")) ++
                (if (laterNull) Seq(Row(null, "05060708")) else Seq.empty)
              assert(
                spark.read.parquet(invalidPath).selectExpr("id", "hex(fx)").collect().toSeq ==
                  expectedInput)
            }
            val candidate = s"required_fixed_native_$laterNull"
            val reference = s"required_fixed_jvm_$laterNull"
            val nativeControl = s"required_fixed_control_native_$laterNull"
            val jvmControl = s"required_fixed_control_jvm_$laterNull"
            Seq(candidate, reference, nativeControl, jvmControl).foreach { table =>
              sql(s"""CREATE TABLE $catalog.$ns.$table (id INT NOT NULL) USING iceberg
                |TBLPROPERTIES ('write.distribution-mode'='none',
                |'write.parquet.dict-size-bytes'='1')""".stripMargin)
              addIcebergColumn(
                loadIcebergTable(spark, catalog, ns, table),
                "fx",
                icebergFixedType(4))
              sql(s"REFRESH TABLE $catalog.$ns.$table")
            }
            val valid = spark.read.parquet(validPath)
            val successful = withNativeEnabled {
              captureWrite(nativeControl) {
                valid.writeTo(s"$catalog.$ns.$nativeControl").append()
              }
            }
            assert(successful.snapshotDelta == 1)
            assertJvmRequiredWrite(successful.plans)
            assert(
              successful.plans.forall(p =>
                collectWithSubqueries(p) {
                  case s: SortExec => s
                  case e: ShuffleExchangeLike => e
                }.isEmpty),
              successful.plans.mkString("\n"))
            withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
              valid.writeTo(s"$catalog.$ns.$jvmControl").append()
              assert(countSnapshots(jvmControl) == 1)
              Seq(nativeControl, jvmControl).foreach { table =>
                checkAnswer(
                  sql(s"SELECT id, hex(fx) FROM $catalog.$ns.$table"),
                  Seq(Row(1, "01020304"), Row(2, "05060708")))
              }
            }

            // A one-byte dictionary limit forces the first fixed(4) value through Parquet's
            // plain writer, which rejects its three bytes before any later null assertion.
            def appendInvalid(table: String): Unit =
              spark.read.parquet(invalidPath).writeTo(s"$catalog.$ns.$table").append()
            var candidateFailure: Throwable = null
            val candidatePlans = withNativeEnabled {
              capturePlans(spark, includeFailures = true) {
                candidateFailure = intercept[Exception](appendInvalid(candidate))
              }
            }
            var referenceFailure: Throwable = null
            withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
              referenceFailure = intercept[Exception](appendInvalid(reference))
            }
            assertJvmRequiredWrite(candidatePlans)
            Seq(candidate, reference).foreach(assertEmptyWriteAborted)
            val expected = causeChain(referenceFailure).last
            assert(expected.isInstanceOf[IllegalArgumentException], expected.toString)
            assert(
              expected.getMessage.contains("Fixed Binary size 3") &&
                expected.getMessage.contains("field type length 4"),
              expected.toString)
            val actual = causeChain(candidateFailure).last
            assertSameWriteError(actual, expected)
          }
        }
      }
    }
  }

  test("native acceleration: fixed(N) column round-trips like the JVM writer") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      // Spark DDL cannot declare `fixed(N)`, so evolve the schema through the Iceberg API. Spark
      // plans the column as BinaryType; the native writer casts Binary -> FixedSizeBinary(4),
      // which only holds when every value is exactly 4 bytes -- pinned here.
      Seq("fx_native", "fx_jvm").foreach { t =>
        spark.sql(s"CREATE TABLE $catalog.$ns.$t (id INT) USING iceberg")
        addIcebergColumn(loadIcebergTable(spark, catalog, ns, t), "fx", icebergFixedType(4))
        spark.sql(s"REFRESH TABLE $catalog.$ns.$t")
      }
      def insert(t: String): Unit =
        spark.sql(s"INSERT INTO $catalog.$ns.$t VALUES (1, X'DEADBEEF'), (2, X'00FF10AB')")
      val snapshot = withNativeEnabled {
        captureWrite("fx_native")(insert("fx_native"))
      }
      assert(snapshot.snapshotDelta == 1L)
      val nativeExecs = snapshot.plans.flatMap { p =>
        collectWithSubqueries(p) { case e: CometIcebergWriteExec => e }
      }
      assert(nativeExecs.nonEmpty, "expected the fixed(N) write to engage the native path")
      insert("fx_jvm")

      def rows(t: String): Seq[Row] =
        spark.table(s"$catalog.$ns.$t").orderBy("id").collect().toSeq
      assert(rows("fx_native") == rows("fx_jvm"))
      def metrics(t: String): Row = spark
        .sql(s"""
          SELECT
            min(readable_metrics.fx.lower_bound),
            max(readable_metrics.fx.upper_bound),
            sum(readable_metrics.fx.value_count)
          FROM $catalog.$ns.$t.data_files
        """)
        .collect()
        .head
      assert(metrics("fx_native") == metrics("fx_jvm"))
    }
  }

  test("Comet-written rows round-trip through Spark's reader unchanged") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withIcebergCatalog { _ =>
      createTable("parity_comet", partitionSpec = "PARTITIONED BY (region)")
      createTable("parity_spark", partitionSpec = "PARTITIONED BY (region)")

      spark.sql(
        "INSERT INTO cat.db.parity_comet VALUES " +
          "(1, 'us', 1.5), (2, 'eu', 2.5), (3, 'ap', 3.5), (4, 'us', 4.5)")

      withSQLConf(CometConf.COMET_ICEBERG_WRITE_SPLIT_OPERATOR_ENABLED.key -> "false") {
        spark.sql(
          "INSERT INTO cat.db.parity_spark VALUES " +
            "(1, 'us', 1.5), (2, 'eu', 2.5), (3, 'ap', 3.5), (4, 'us', 4.5)")
      }

      val cometRows: Array[Row] = spark
        .sql("SELECT id, region, amount FROM cat.db.parity_comet ORDER BY id")
        .collect()
      val sparkRows: Array[Row] = spark
        .sql("SELECT id, region, amount FROM cat.db.parity_spark ORDER BY id")
        .collect()
      assert(cometRows.toSeq == sparkRows.toSeq, s"$cometRows vs $sparkRows")
    }
  }

  test("write custom metrics are registered on the committer only") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withIcebergCatalog { _ =>
      createTable("metrics_once", partitionSpec = "")
      val snapshot = captureWrite("metrics_once") {
        spark.sql(s"INSERT INTO $catalog.$ns.metrics_once VALUES (1, 'us-east', 10.5)")
      }
      assertExactlyOneCommit(snapshot)
      val (commits, writes) = collectIcebergWriteOps(snapshot.plans)
      writes.foreach { w =>
        assert(
          w.metrics.keySet == Set("numOutputRows"),
          s"IcebergWriteExec must not re-register the write's custom metrics, got ${w.metrics.keySet}")
      }
      // Iceberg publishes write custom metrics from 1.9 on; older versions expose none.
      commits.head.metrics.get("addedDataFiles").foreach { m =>
        assert(m.value == 1L, s"expected addedDataFiles=1 on the committer, got ${m.value}")
      }
    }
  }

  test("AppendData round-trips all primitive types unchanged") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withIcebergCatalog { _ =>
      spark.sql(s"""
        CREATE TABLE $catalog.$ns.prim_types (
          b BOOLEAN, ti TINYINT, si SMALLINT, i INT, bi BIGINT,
          f FLOAT, d DOUBLE, dec DECIMAL(18,4),
          s STRING, bin BINARY, dt DATE, ts TIMESTAMP
        ) USING iceberg""")
      val literals =
        "(true, CAST(1 AS TINYINT), CAST(2 AS SMALLINT), 3, CAST(4 AS BIGINT), " +
          "CAST(1.5 AS FLOAT), 2.5D, CAST(12.3456 AS DECIMAL(18,4)), " +
          "'hello', X'0102', DATE'2024-01-15', TIMESTAMP'2024-01-15 10:00:00'), " +
          "(false, CAST(NULL AS TINYINT), CAST(NULL AS SMALLINT), CAST(NULL AS INT), " +
          "CAST(NULL AS BIGINT), CAST(NULL AS FLOAT), CAST(NULL AS DOUBLE), " +
          "CAST(NULL AS DECIMAL(18,4)), CAST(NULL AS STRING), CAST(NULL AS BINARY), " +
          "CAST(NULL AS DATE), CAST(NULL AS TIMESTAMP))"
      val snapshot = captureWrite("prim_types") {
        spark.sql(s"INSERT INTO $catalog.$ns.prim_types VALUES $literals")
      }
      assertExactlyOneCommit(snapshot)
      checkAnswer(
        spark.sql(s"SELECT * FROM $catalog.$ns.prim_types"),
        spark.sql(s"SELECT * FROM VALUES $literals"))
    }
  }

  test("AppendData writes NULLs in every column") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withIcebergCatalog { _ =>
      createTable("nulls_all", partitionSpec = "")
      val snapshot = captureWrite("nulls_all") {
        spark.sql(s"""INSERT INTO $catalog.$ns.nulls_all VALUES
          (CAST(NULL AS INT), CAST(NULL AS STRING), CAST(NULL AS DOUBLE)),
          (1, NULL, 1.0),
          (2, 'r', NULL)""")
      }
      assertExactlyOneCommit(snapshot)
      checkAnswer(
        spark.sql(s"SELECT id, region, amount FROM $catalog.$ns.nulls_all"),
        Seq(Row(null, null, null), Row(1, null, 1.0), Row(2, "r", null)))
    }
  }

  test("AppendData round-trips STRUCT, ARRAY, and MAP columns") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withIcebergCatalog { _ =>
      spark.sql(s"""
        CREATE TABLE $catalog.$ns.nested_types (
          id INT,
          s STRUCT<a: INT, b: STRING>,
          arr ARRAY<INT>,
          m MAP<STRING, INT>
        ) USING iceberg""")
      val snapshot = captureWrite("nested_types") {
        spark.sql(s"""INSERT INTO $catalog.$ns.nested_types VALUES
          (1, named_struct('a', 10, 'b', 'x'), array(1, 2, 3), map('k1', 1, 'k2', 2)),
          (2, named_struct('a', CAST(NULL AS INT), 'b', CAST(NULL AS STRING)),
              CAST(NULL AS ARRAY<INT>), CAST(NULL AS MAP<STRING, INT>))""")
      }
      assertExactlyOneCommit(snapshot)
      checkAnswer(
        spark.sql(s"SELECT id, s.a, s.b, arr, m FROM $catalog.$ns.nested_types"),
        Seq(
          Row(1, 10, "x", Seq(1, 2, 3), Map("k1" -> 1, "k2" -> 2)),
          Row(2, null, null, null, null)))
    }
  }

  test("CoW MERGE with only a matched DELETE leg routes through two-op") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withIcebergCatalog { _ =>
      createTable(
        "merge_del",
        partitionSpec = "",
        properties = Some("'write.merge.mode'='copy-on-write'"))
      coalesceInsert("merge_del", Seq((1, "a", 1.0), (2, "b", 2.0), (3, "c", 3.0)))

      val snapshot = captureWrite("merge_del") {
        spark.sql(s"""
          |MERGE INTO $catalog.$ns.merge_del t
          |USING (SELECT 2 AS id UNION ALL SELECT 3 AS id) s
          |ON t.id = s.id
          |WHEN MATCHED THEN DELETE
          |""".stripMargin)
      }
      assertExactlyOneCommit(snapshot)
      assertRows("merge_del", expectedIds = Seq(1))
    }
  }

  test("CoW MERGE with a NOT MATCHED BY SOURCE leg routes through two-op") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withIcebergCatalog { _ =>
      createTable(
        "merge_nmbs",
        partitionSpec = "",
        properties = Some("'write.merge.mode'='copy-on-write'"))
      coalesceInsert("merge_nmbs", Seq((1, "a", 1.0), (2, "b", 2.0), (3, "c", 3.0)))

      val snapshot = captureWrite("merge_nmbs") {
        spark.sql(s"""
          |MERGE INTO $catalog.$ns.merge_nmbs t
          |USING (SELECT 2 AS id) s
          |ON t.id = s.id
          |WHEN MATCHED THEN UPDATE SET t.amount = t.amount + 100
          |WHEN NOT MATCHED BY SOURCE THEN DELETE
          |""".stripMargin)
      }
      assertExactlyOneCommit(snapshot)
      assertRows("merge_nmbs", expectedIds = Seq(2))
      checkAnswer(spark.sql(s"SELECT amount FROM $catalog.$ns.merge_nmbs"), Seq(Row(102.0)))
    }
  }

  test("AppendData to a bucket- and truncate-partitioned table routes through two-op") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withIcebergCatalog { _ =>
      spark.sql(s"""
        CREATE TABLE $catalog.$ns.bucketed (
          id INT, region STRING, amount DOUBLE
        ) USING iceberg PARTITIONED BY (bucket(4, id), truncate(2, region))""")
      val snapshot = captureWrite("bucketed") {
        spark.sql(
          s"INSERT INTO $catalog.$ns.bucketed VALUES " +
            "(1, 'aa', 1.0), (2, 'ab', 2.0), (3, 'bb', 3.0), (4, 'bc', 4.0), (5, 'cc', 5.0)")
      }
      assertExactlyOneCommit(snapshot)
      assertRows("bucketed", expectedIds = Seq(1, 2, 3, 4, 5))
    }
  }

  test("AppendData to a days()-partitioned table routes each day to its own partition") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withIcebergCatalog { _ =>
      spark.sql(s"""
        CREATE TABLE $catalog.$ns.by_day (
          id INT, ts TIMESTAMP, amount DOUBLE
        ) USING iceberg PARTITIONED BY (days(ts))""")
      val snapshot = captureWrite("by_day") {
        spark.sql(
          s"INSERT INTO $catalog.$ns.by_day VALUES " +
            "(1, TIMESTAMP'2024-01-15 10:00:00', 1.0), " +
            "(2, TIMESTAMP'2024-01-15 10:00:00', 2.0), " +
            "(3, TIMESTAMP'2024-02-15 10:00:00', 3.0)")
      }
      assertExactlyOneCommit(snapshot)
      val partitions = spark
        .sql(s"SELECT count(*) FROM $catalog.$ns.by_day.partitions")
        .collect()
        .head
        .getLong(0)
      assert(partitions == 2, s"expected 2 day partitions, got $partitions")
      val ids = spark
        .sql(s"SELECT id FROM $catalog.$ns.by_day ORDER BY id")
        .collect()
        .map(_.getInt(0))
        .toSeq
      assert(ids == Seq(1, 2, 3), s"expected Seq(1, 2, 3), got $ids")
    }
  }

  // The staged CTAS/RTAS operators run their inner append as its own `AppendData` QueryExecution,
  // which IcebergWriteStrategy intercepts like any other append.
  test("CTAS and RTAS write through the split operators") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withIcebergCatalog { _ =>
      val session = spark
      import session.implicits._
      (1 to 5)
        .map(i => (i, s"r${i % 2}", i.toDouble))
        .toDF("id", "region", "amount")
        .createOrReplaceTempView("ctas_src")

      def assertSplitUsage(plans: Seq[SparkPlan], statement: String): Unit = {
        val (commits, writes) = collectIcebergWriteOps(plans)
        assert(
          commits.nonEmpty && writes.nonEmpty,
          s"expected the $statement inner append to plan through the split operators: $plans")
      }

      val ctasPlans = capturePlans(spark) {
        spark.sql(s"CREATE TABLE $catalog.$ns.ctas_tgt USING iceberg AS SELECT * FROM ctas_src")
      }
      assertSplitUsage(ctasPlans, "CTAS")
      assert(countSnapshots("ctas_tgt") == 1L, "CTAS must land exactly one snapshot")
      assertRows("ctas_tgt", expectedIds = Seq(1, 2, 3, 4, 5))

      val rtasPlans = capturePlans(spark) {
        (1 to 2)
          .map(i => (i, s"r$i", i.toDouble))
          .toDF("id", "region", "amount")
          .writeTo(s"$catalog.$ns.ctas_tgt")
          .using("iceberg")
          .createOrReplace()
      }
      assertSplitUsage(rtasPlans, "RTAS")
      assertRows("ctas_tgt", expectedIds = Seq(1, 2))
    }
  }

  test("scheduler probe is not notified when commit fails") {
    withTempIcebergDir { gates =>
      val failure = new RuntimeException("injected commit failure")
      var commits = 0
      var aborts = 0
      val batchWrite = new BatchWrite {
        override def createBatchWriterFactory(info: PhysicalWriteInfo): DataWriterFactory =
          throw new UnsupportedOperationException
        override def commit(messages: Array[WriterCommitMessage]): Unit = {
          commits += 1
          throw failure
        }
        override def abort(messages: Array[WriterCommitMessage]): Unit = { aborts += 1 }
      }
      val probe = SharedIcebergSchedulerProbe(gates.getAbsolutePath, "smoke", 10000L)
      IcebergSchedulerTestProbe.withProbe(probe) {
        val exec =
          IcebergCommitExec(batchWrite, new Write {}, () => (), FailingLeafExec(failTask = false))
        assert(intercept[RuntimeException](exec.executeCollect()) eq failure)
      }
      assert(commits == 1 && aborts == 1)
      assert(!Files.exists(gates.toPath.resolve("committed")))
    }
  }

  Seq("release-native", "release-all").foreach { release =>
    test(s"native acceleration: scheduler probe blocks until $release") {
      val table = "scheduler_" + release.replace('-', '_')
      withSchedulerProbeSource(table) { source =>
        withTempIcebergDir { gates =>
          val probe = SharedIcebergSchedulerProbe(gates.getAbsolutePath, "executor-loss", 60000L)
          IcebergSchedulerTestProbe.withProbe(probe) {
            val job = Future {
              withNativeEnabled {
                withSQLConf(CometConf.COMET_BATCH_SIZE.key -> "1000") {
                  spark.read
                    .parquet(source.getAbsolutePath)
                    .coalesce(1)
                    .writeTo(s"$catalog.$ns.$table")
                    .append()
                }
              }
            }
            try {
              IcebergSchedulerFiles.await("writer input gate", 30000L)({
                job.value.foreach(_.get)
                IcebergSchedulerFiles.progress(gates.toPath).nonEmpty
              })(IcebergSchedulerFiles.paths(gates.toPath).mkString("\n"))
              val attempt = IcebergSchedulerFiles.progress(gates.toPath).head
              assert(
                attempt.files.exists(p => Files.size(IcebergSchedulerFiles.localPath(p)) > 0L))
              // A ready marker alone cannot show that the hook actually waits. Require the
              // write to remain blocked, with neither handoff nor commit, before releasing it.
              intercept[scala.concurrent.TimeoutException](Await.result(job, 250.millis))
              assert(IcebergSchedulerFiles.attempts(gates.toPath, "handoff").isEmpty)
              assert(countSnapshots(table) == 0L)
              val releasePath = if (release == "release-native") {
                gates.toPath.resolve(s"attempt-${attempt.attempt}/release-native")
              } else gates.toPath.resolve("release-all")
              IcebergSchedulerFiles.touch(releasePath)
              Await.result(job, 30.seconds)
              val handoffs = IcebergSchedulerFiles.attempts(gates.toPath, "handoff")
              assert(handoffs.size == 1 && handoffs.head.attempt == attempt.attempt)
              assert(Files.exists(gates.toPath.resolve("committed")))
              assert(countSnapshots(table) == 1L)
              assertRows(table, 0 until 5000)
            } finally {
              IcebergSchedulerFiles.touch(gates.toPath.resolve("release-all"))
              Await.ready(job, 30.seconds)
            }
          }
        }
      }
    }
  }

  test("native acceleration: scheduler probe timeout fails the attempt and retries cleanly") {
    val table = "scheduler_timeout"
    withSchedulerProbeSource(table) { source =>
      withTempIcebergDir { gates =>
        val failures = new ConcurrentLinkedQueue[SparkListenerTaskEnd]()
        val listener = new SparkListener {
          override def onTaskEnd(e: SparkListenerTaskEnd): Unit = {
            if (e.reason != Success) {
              val _ = failures.add(e)
            }
          }
        }
        val context = spark.sparkContext
        context.addSparkListener(listener)
        try {
          val probe = SharedIcebergSchedulerProbe(gates.getAbsolutePath, "executor-loss", 250L)
          withNativeEnabled {
            withSQLConf(CometConf.COMET_BATCH_SIZE.key -> "1000") {
              IcebergSchedulerTestProbe.withProbe(probe) {
                spark.read
                  .parquet(source.getAbsolutePath)
                  .coalesce(1)
                  .writeTo(s"$catalog.$ns.$table")
                  .append()
              }
            }
          }
          CometListenerBusUtils.waitUntilEmpty(context)
          val progress = IcebergSchedulerFiles.progress(gates.toPath)
          assert(progress.size == 1 && progress.head.files.nonEmpty)
          val failed = progress.head
          assert(
            failures.asScala.exists(e =>
              e.taskInfo.taskId == failed.attempt &&
                e.reason.toString.contains("Timed out waiting for release-native")))
          assert(
            IcebergSchedulerFiles
              .attempts(gates.toPath, "failure")
              .exists(_.attempt == failed.attempt))
          val handoffs = IcebergSchedulerFiles.attempts(gates.toPath, "handoff")
          assert(handoffs.size == 1)
          assert(handoffs.head.partition == failed.partition && handoffs.head.number == 1)
          assert(handoffs.head.attempt != failed.attempt)
          val root = dataDir(table).toPath.toAbsolutePath.normalize()
          val referenced = spark
            .sql(s"SELECT file_path FROM $catalog.$ns.$table.files")
            .collect()
            .map(r => IcebergSchedulerFiles.relative(root, r.getString(0)))
            .toSet
          val winnerFiles = handoffs.head.files.map(IcebergSchedulerFiles.relative(root, _)).toSet
          val failedFiles = failed.files.map(IcebergSchedulerFiles.relative(root, _)).toSet
          assert(referenced.nonEmpty && referenced == winnerFiles)
          assert(IcebergTestFiles.parquetFiles(root) == referenced)
          assert((failedFiles intersect referenced).isEmpty)
          assert(countSnapshots(table) == 1L)
          assertRows(table, 0 until 5000)
        } finally context.removeSparkListener(listener)
      }
    }
  }

  private def withSchedulerProbeSource(table: String)(body: File => Unit): Unit = {
    assumeNativeAcceleration()
    withIcebergCatalog { warehouse =>
      createTable(
        table,
        partitionSpec = "",
        properties = Some(
          "'write.distribution-mode'='none', 'write.target-file-size-bytes'='1', " +
            "'write.parquet.page-row-limit'='1000'"))
      val source = new File(warehouse, table + "_source")
      spark
        .range(0L, 5000L, 1L, 1)
        .selectExpr("CAST(id AS INT) AS id", "'r' AS region", "CAST(id AS DOUBLE) AS amount")
        .write
        .parquet(source.getAbsolutePath)
      body(source)
    }
  }

  test("scheduler probe failure after commit never calls abort") {
    withTempIcebergDir { gates =>
      var commits = 0
      var aborts = 0
      val batchWrite = new BatchWrite {
        override def createBatchWriterFactory(info: PhysicalWriteInfo): DataWriterFactory =
          throw new UnsupportedOperationException
        override def commit(messages: Array[WriterCommitMessage]): Unit = { commits += 1 }
        override def abort(messages: Array[WriterCommitMessage]): Unit = { aborts += 1 }
      }
      // Duplicate markers throw in the real probe, even with a successful BatchWrite.commit.
      IcebergSchedulerFiles.touch(gates.toPath.resolve("committed"))
      val probe = SharedIcebergSchedulerProbe(gates.getAbsolutePath, "smoke", 10000L)
      IcebergSchedulerTestProbe.withProbe(probe) {
        val exec =
          IcebergCommitExec(batchWrite, new Write {}, () => (), FailingLeafExec(failTask = false))
        intercept[java.nio.file.FileAlreadyExistsException](exec.executeCollect())
      }
      assert(commits == 1)
      assert(aborts == 0, "a post-commit observer must not abort committed data")
    }
  }

  test("native acceleration: scheduler probe failure preserves committed files") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      createTable("scheduler_committed", partitionSpec = "")
      withTempIcebergDir { gates =>
        IcebergSchedulerFiles.touch(gates.toPath.resolve("committed"))
        val probe = SharedIcebergSchedulerProbe(gates.getAbsolutePath, "smoke", 10000L)
        val before = countSnapshots("scheduler_committed")
        val plans = withNativeEnabled {
          capturePlans(spark, includeFailures = true) {
            val error = intercept[Exception] {
              IcebergSchedulerTestProbe.withProbe(probe) {
                coalesceInsert(
                  "scheduler_committed",
                  (0 until 100).map(i => (i, "r", i.toDouble)))
              }
            }
            assert(
              exceptionChain(error).exists(
                _.isInstanceOf[java.nio.file.FileAlreadyExistsException]))
          }
        }
        assert(plans.exists(p =>
          collectWithSubqueries(p) { case w: CometIcebergWriteExec =>
            w
          }.nonEmpty))
        assert(countSnapshots("scheduler_committed") - before == 1L)
        val referenced = spark
          .sql(s"SELECT file_path FROM $catalog.$ns.scheduler_committed.files")
          .collect()
          .map(_.getString(0))
          .toSet
        assert(referenced.nonEmpty)
        assert(referenced.forall(p => Files.size(IcebergSchedulerFiles.localPath(p)) > 0L))
        assertRows("scheduler_committed", expectedIds = 0 until 100)
      }
    }
  }

  test("native acceleration: scheduler probe observes files before native handoff") {
    assumeNativeAcceleration()
    withIcebergCatalog { warehouse =>
      createTable(
        "scheduler_progress",
        partitionSpec = "",
        properties = Some(
          "'write.distribution-mode'='none', 'write.target-file-size-bytes'='1', " +
            "'write.parquet.page-row-limit'='1000'"))
      val source = new File(warehouse, "scheduler_progress_source")
      spark
        .range(0L, 5000L, 1L, 1)
        .selectExpr("CAST(id AS INT) AS id", "'r' AS region", "CAST(id AS DOUBLE) AS amount")
        .write
        .parquet(source.getAbsolutePath)
      withTempIcebergDir { gates =>
        IcebergSchedulerFiles.touch(gates.toPath.resolve("release-all"))
        val probe = SharedIcebergSchedulerProbe(gates.getAbsolutePath, "executor-loss", 10000L)
        val snapshot = withNativeEnabled {
          captureWrite("scheduler_progress") {
            withSQLConf(CometConf.COMET_BATCH_SIZE.key -> "1000") {
              IcebergSchedulerTestProbe.withProbe(probe) {
                spark.read
                  .parquet(source.getAbsolutePath)
                  .coalesce(1)
                  .writeTo(s"$catalog.$ns.scheduler_progress")
                  .append()
              }
            }
          }
        }
        assert(snapshot.snapshotDelta == 1L)
        assert(collectIcebergWriteOps(snapshot.plans)._1.nonEmpty)
        assert(snapshot.plans.exists(p =>
          collectWithSubqueries(p) { case w: CometIcebergWriteExec =>
            w
          }.nonEmpty))
        val progress = IcebergSchedulerFiles.progress(gates.toPath)
        assert(progress.size == 1)
        val attempt = progress.head
        assert(
          attempt.rows == 4000L && attempt.files.nonEmpty,
          s"progress=$attempt; handoffs=${IcebergSchedulerFiles.attempts(gates.toPath, "handoff")}")
        val marker = parse(
          new String(
            Files.readAllBytes(
              gates.toPath.resolve(s"attempt-${attempt.attempt}/native-progress.json")),
            java.nio.charset.StandardCharsets.UTF_8))
        implicit val formats: Formats = DefaultFormats
        val sizes = (marker \ "fileBytes").extract[Map[String, Long]]
        assert(sizes.keySet == attempt.files.toSet)
        assert(sizes.values.exists(_ > 0L), "no physical bytes before handoff")
        val handoffs = IcebergSchedulerFiles.attempts(gates.toPath, "handoff")
        assert(handoffs.size == 1 && handoffs.head.attempt == attempt.attempt)
        assert(
          attempt.files
            .map(IcebergSchedulerFiles.localPath)
            .toSet
            .subsetOf(handoffs.head.files.map(IcebergSchedulerFiles.localPath).toSet))
        assertRows("scheduler_progress", expectedIds = 0 until 5000)
      }
    }
  }

  test("native acceleration: scheduler probe records handoff and accepted files") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    withIcebergCatalog { _ =>
      createTable("scheduler_smoke", partitionSpec = "")
      withTempIcebergDir { gates =>
        val probe = SharedIcebergSchedulerProbe(gates.getAbsolutePath, "smoke", 10000L)
        // Round-trip the actual probe, rather than depending on local-mode static state.
        val bytes = new java.io.ByteArrayOutputStream()
        val output = new java.io.ObjectOutputStream(bytes)
        try output.writeObject(probe)
        finally output.close()
        val input =
          new java.io.ObjectInputStream(new java.io.ByteArrayInputStream(bytes.toByteArray))
        val restored =
          try input.readObject().asInstanceOf[SharedIcebergSchedulerProbe]
          finally input.close()
        val snapshot = withNativeEnabled {
          IcebergSchedulerTestProbe.withProbe(restored) {
            captureWrite("scheduler_smoke") {
              coalesceInsert("scheduler_smoke", (0 until 100).map(i => (i, "r", i.toDouble)))
            }
          }
        }
        assert(
          snapshot.snapshotDelta == 1L,
          s"expected 1 snapshot, got ${snapshot.snapshotDelta}")
        assert(
          collectIcebergWriteOps(snapshot.plans)._1.nonEmpty,
          s"expected IcebergCommitExec in captured plans:\n${snapshot.plans.mkString("\n--\n")}")
        val nativeWrites = snapshot.plans.flatMap { plan =>
          collectWithSubqueries(plan) { case w: CometIcebergWriteExec => w }
        }
        assert(
          nativeWrites.nonEmpty,
          "expected CometIcebergWriteExec in captured plans:\n" +
            snapshot.plans.mkString("\n--\n"))
        val handoffs = IcebergSchedulerFiles.attempts(gates.toPath, "handoff")
        assert(handoffs.size == 1 && handoffs.head.files.nonEmpty)
        assert(IcebergSchedulerFiles.attempts(gates.toPath, "complete").size == 1)
        val accepted = parse(
          new String(
            Files.readAllBytes(gates.toPath.resolve("accepted-0.json")),
            java.nio.charset.StandardCharsets.UTF_8))
        implicit val formats: Formats = DefaultFormats
        assert((accepted \ "files").extract[Seq[String]].toSet == handoffs.head.files.toSet)
        assert(Files.exists(gates.toPath.resolve("committed")))
        assertRows("scheduler_smoke", expectedIds = 0 until 100)
        val root = dataDir("scheduler_smoke").toPath.toAbsolutePath.normalize()
        val owned = handoffs.head.files.map(IcebergSchedulerFiles.relative(root, _)).toSet
        val referenced = spark
          .sql(s"SELECT file_path FROM $catalog.$ns.scheduler_smoke.files")
          .collect()
          .map(r => IcebergSchedulerFiles.relative(root, r.getString(0)))
          .toSet
        assert(IcebergTestFiles.parquetFiles(root) == owned && referenced == owned)
      }
    }
  }

  private val catalog = "cat"
  private val ns = "db"

  private def withIcebergCatalog(f: File => Unit): Unit = withTempIcebergDir { warehouseDir =>
    withSQLConf(
      s"spark.sql.catalog.$catalog" -> "org.apache.iceberg.spark.SparkCatalog",
      s"spark.sql.catalog.$catalog.type" -> "hadoop",
      s"spark.sql.catalog.$catalog.warehouse" -> warehouseDir.getAbsolutePath,
      CometConf.COMET_ENABLED.key -> "true",
      CometConf.COMET_EXEC_ENABLED.key -> "true") {
      f(warehouseDir)
    }
  }

  private def createTable(
      tableName: String,
      partitionSpec: String,
      properties: Option[String] = None): Unit = {
    val props = properties.map(s => s" TBLPROPERTIES ($s)").getOrElse("")
    spark.sql(s"""
      CREATE TABLE $catalog.$ns.$tableName (
        id INT,
        region STRING,
        amount DOUBLE
      ) USING iceberg
      $partitionSpec
      $props
    """)
  }

  private def coalesceInsert(tableName: String, rows: Seq[(Int, String, Double)]): Unit = {
    val session = spark
    import session.implicits._
    rows
      .toDF("id", "region", "amount")
      .coalesce(1)
      .writeTo(s"$catalog.$ns.$tableName")
      .append()
  }

  /**
   * Appends `rows` as a single task with the table's distribution and ordering disabled and
   * fanout off. That is the supported way to hand a clustered writer input it cannot accept, and
   * what Iceberg's own `TestRequiredDistributionAndOrdering` does: without the first option
   * Iceberg requests a partition-local sort that would cluster the rows, and without the second
   * the fanout writer would accept them.
   */
  private def appendUnclustered(tableName: String, rows: DataFrame): Unit =
    rows
      .coalesce(1)
      .writeTo(s"$catalog.$ns.$tableName")
      .option("use-table-distribution-and-ordering", "false")
      .option("fanout-enabled", "false")
      .append()

  /**
   * Where the clustered writer's `IllegalStateException` sits in `t`'s cause chain, and what it
   * says. Stage ids and driver stack traces make the enclosing `SparkException` messages differ
   * between runs, so only the writer's own exception can be compared across writers.
   */
  private def clusteredWriterError(t: Throwable): (Int, String) = {
    val chain = causeChain(t)
    val depth = chain.indexWhere(_.isInstanceOf[IllegalStateException])
    assert(depth >= 0, s"no IllegalStateException in the cause chain of $t")
    (depth, chain(depth).getMessage)
  }

  /**
   * Runs `write` against `nativeTable` with the native writer and against `jvmTable` with the JVM
   * writer, expects both to fail, and returns the two failures. The native write has to go
   * through [[CometIcebergWriteExec]], so a fallback to the JVM writer cannot pass as parity.
   */
  private def failedWrites(
      nativeTable: String,
      jvmTable: String,
      checkSparkAssertions: Boolean = false,
      requireAdaptive: Boolean = false)(write: String => Unit): (Throwable, Throwable) = {
    var nativeFailure: Throwable = null
    val nativePlans = withNativeEnabled {
      capturePlans(spark, includeFailures = true) {
        nativeFailure = intercept[Exception](write(nativeTable))
      }
    }
    val jvmFailure = intercept[Exception](write(jvmTable))
    if (checkSparkAssertions) assertSparkRequiredWrite(nativePlans)
    if (requireAdaptive)
      assertRequiredWriteAdaptivePlan(nativePlans, adaptive = true, completed = false)
    assert(
      nativePlans.exists(p =>
        collectWithSubqueries(p) { case e: CometIcebergWriteExec => e }.nonEmpty),
      "expected the failed write to have gone through CometIcebergWriteExec. Plans:\n" +
        nativePlans.mkString("\n--\n"))
    (nativeFailure, jvmFailure)
  }

  private def assertRequiredWriteAdaptivePlan(
      plans: Seq[SparkPlan],
      adaptive: Boolean,
      completed: Boolean = true): Unit = {
    def containsWriter(plan: SparkPlan): Boolean =
      find(plan)(_.isInstanceOf[CometIcebergWriteExec]).nonEmpty

    val writes = plans.filter(containsWriter)
    assert(writes.nonEmpty, plans.mkString("\n"))
    writes.foreach { plan =>
      val adaptiveWrites = collect(plan) {
        case a: AdaptiveSparkPlanExec if containsWriter(a.executedPlan) => a
      }
      assert(adaptiveWrites.nonEmpty == adaptive, s"Expected write AQE=$adaptive:\n$plan")
      if (completed) {
        assert(
          adaptiveWrites.forall(_.isFinalPlan),
          s"Expected a final adaptive write plan:\n$plan")
      }
    }
  }

  private def requiredFieldError(error: Throwable): Throwable = causeChain(error)
    .find { e =>
      e.isInstanceOf[NullPointerException] || (e match {
        case s: SparkThrowable => s.getErrorClass == "NOT_NULL_ASSERT_VIOLATION"
        case _ => false
      })
    }
    .getOrElse(fail(s"Expected Spark's null assertion failure, got $error"))

  private def isRequiredProjection(plan: ProjectExec): Boolean =
    plan.projectList.exists(_.exists(_.isInstanceOf[AssertNotNull]))

  private def requiredInputStringBytes(input: DataFrame): Seq[Seq[Byte]] =
    input.queryExecution.toRdd.map(_.getUTF8String(1).getBytes.toVector).collect().toSeq

  private def hasRequiredProjection(plan: SparkPlan): Boolean = collectWithSubqueries(plan) {
    case p: ProjectExec if isRequiredProjection(p) => p
  }.nonEmpty

  private def assertJvmRequiredWrite(
      plans: Seq[SparkPlan],
      writerClue: String = ""): Seq[IcebergWriteExec] = {
    assert(
      plans.forall(p => collectWithSubqueries(p) { case w: CometIcebergWriteExec => w }.isEmpty),
      writerClue + plans.mkString("\n"))
    val writers = plans.flatMap(p => collectWithSubqueries(p) { case w: IcebergWriteExec => w })
    assert(writers.nonEmpty && writers.forall(hasRequiredProjection), plans.mkString("\n"))
    plans.foreach(assertColumnarContract)
    writers
  }

  private def assertWriteFallback(plans: Seq[SparkPlan], reason: String): Unit = {
    val explanation =
      plans.map(p => new ExtendedExplainInfo().generateExtendedInfo(p)).mkString("\n")
    assert(explanation.contains(reason), s"Expected $reason in the write fallback:\n$explanation")
  }

  private def assertSameWriteError(actual: Throwable, expected: Throwable): Unit = {
    assert(actual.getClass == expected.getClass, s"$actual != $expected")
    assert(actual.getMessage == expected.getMessage, s"$actual != $expected")
  }

  private def assertEmptyWriteAborted(table: String): Unit = {
    assert(countSnapshots(table) == 0)
    assert(parquetFiles(dataDir(table)).isEmpty)
    checkAnswer(sql(s"SELECT * FROM $catalog.$ns.$table"), Seq.empty[Row])
  }

  private def assertSparkRequiredWrite(
      plans: Seq[SparkPlan],
      requireBridge: Boolean = true,
      writerClue: String = ""): Unit = {
    val writers =
      plans.flatMap(p => collectWithSubqueries(p) { case w: CometIcebergWriteExec => w })
    assert(writers.nonEmpty, writerClue + plans.mkString("\n"))
    writers.foreach { writer =>
      assert(
        hasRequiredProjection(writer),
        s"Expected Spark's required-field projection:\n$writer")
      if (requireBridge) {
        assert(
          collectWithSubqueries(writer) {
            case bridge: CometSparkToColumnarExec if hasRequiredProjection(bridge.child) => bridge
          }.nonEmpty,
          s"Expected Spark's required-field projection to feed Arrow into the native writer:\n$writer")
      }
    }
    plans.foreach(assertColumnarContract)
  }

  private def captureWrite(tableName: String)(action: => Unit): WriteSnapshot = {
    val before = countSnapshots(tableName)
    val plans = capturePlans(spark)(action)
    // Every write in this suite gets the columnar contract checked, not just the ones written to
    // exercise it: a Comet rewrite that hides part of a subtree from Spark's transition-insertion
    // pass is a whole class of bug (issue #5689) and the check is free once the plans are here.
    plans.foreach(assertColumnarContract)
    plans.foreach(assertWriteNodesProduceOutput)
    WriteSnapshot(countSnapshots(tableName) - before, plans)
  }

  /**
   * The table's `data` directory, resolved from `Table.location()` rather than from the warehouse
   * conf: Spark caches the catalog instance per session, so a later test's warehouse setting does
   * not necessarily govern where its tables are created.
   */
  private def dataDir(tableName: String): File = {
    val table = loadIcebergTable(spark, catalog, ns, tableName)
    val location = table.getClass.getMethod("location").invoke(table).toString
    val uri = new java.net.URI(location)
    val root = if (uri.getScheme == null) new File(location) else new File(uri)
    new File(root, "data")
  }

  /** Relative paths of every parquet file under `dir`, or empty when it does not exist yet. */
  private def parquetFiles(dir: File): Set[String] =
    IcebergTestFiles.parquetFiles(dir.toPath)

  private def countSnapshots(tableName: String): Long =
    try {
      spark
        .sql(s"SELECT count(*) FROM $catalog.$ns.$tableName.snapshots")
        .collect()
        .head
        .getLong(0)
    } catch {
      case _: Throwable => 0L
    }

  private def collectIcebergWriteOps(
      plans: Seq[SparkPlan]): (Seq[IcebergCommitExec], Seq[IcebergWriteExec]) = {
    val commits = plans.flatMap { plan =>
      collectWithSubqueries(plan) { case c: IcebergCommitExec => c }
    }
    val writes = plans.flatMap { plan =>
      collectWithSubqueries(plan) { case w: IcebergWriteExec => w }
    }
    (commits, writes)
  }

  private def assertExactlyOneCommit(snapshot: WriteSnapshot): Unit = {
    assert(
      snapshot.snapshotDelta == 1L,
      s"expected exactly 1 new Iceberg snapshot, got ${snapshot.snapshotDelta}. Plans:\n" +
        snapshot.plans.mkString("\n--\n"))
    val (commits, writes) = collectIcebergWriteOps(snapshot.plans)
    assert(
      commits.nonEmpty,
      s"expected >= 1 IcebergCommitExec in captured plans, got ${commits.size}. Plans:\n" +
        snapshot.plans.mkString("\n--\n"))
    assert(
      writes.nonEmpty,
      s"expected >= 1 IcebergWriteExec in captured plans, got ${writes.size}. Plans:\n" +
        snapshot.plans.mkString("\n--\n"))
  }

  /**
   * The partition directory of every committed data file, relative to the table's `data/`
   * location. Comparing this set between a natively-written table and a JVM-written twin pins the
   * on-disk layout against iceberg-java's `PartitionSpec#partitionToPath`.
   */
  private def partitionDirs(warehouseDir: File, tableName: String): Set[String] = {
    val location = warehouseDir.toURI.toString.stripSuffix("/")
    spark
      .sql(s"SELECT file_path FROM $catalog.$ns.$tableName.files")
      .collect()
      .map(_.getString(0))
      .map { path =>
        val relative = path.stripPrefix(location).split("/data/", 2)(1)
        relative.substring(0, relative.lastIndexOf('/'))
      }
      .toSet
  }

  /** Each data file's committed partition value and record count, sorted. */
  private def committedPartitions(tableName: String): Seq[String] =
    spark
      .sql(s"SELECT CAST(partition AS STRING), record_count FROM $catalog.$ns.$tableName.files")
      .collect()
      .map(_.toString)
      .toSeq
      .sorted

  /**
   * The table's NaN counts summed over its data files, keyed by field id. Two tables created from
   * the same DDL get the same ids, so their maps compare directly.
   */
  private def nanValueCounts(tableName: String): Map[Int, Long] =
    spark
      .sql(s"SELECT nan_value_counts FROM $catalog.$ns.$tableName.data_files")
      .collect()
      .toSeq
      .flatMap(_.getMap[Int, Long](0).toSeq)
      .groupBy(_._1)
      .map { case (id, counts) => id -> counts.map(_._2).sum }

  private def assertRows(tableName: String, expectedIds: Seq[Int]): Unit = {
    val ids = spark
      .sql(s"SELECT id FROM $catalog.$ns.$tableName ORDER BY id")
      .collect()
      .map(_.getInt(0))
      .toSeq
    assert(ids == expectedIds, s"expected $expectedIds, got $ids")
  }

  /** Native acceleration shared assumption -- currently just the Iceberg-on-classpath check. */
  private def assumeNativeAcceleration(): Unit = {
    assume(icebergAvailable, "Iceberg not available in classpath")
  }

  /**
   * Every row-consuming operator must receive row-based input. Spark guarantees that by inserting
   * `ColumnarToRow` transitions in `ApplyColumnarRulesAndInsertTransitions`; an operator that
   * Comet rewrote in a way that skips the insertion pass shows up here as a row-based node with a
   * columnar-only child, and would fail at runtime with a `ColumnarBatch cannot be cast to
   * InternalRow` `ClassCastException` rather than at planning time.
   *
   * `CometIcebergWriteExec` is the one legitimate exception: it is row-based on the outside but
   * pulls Arrow batches from its Comet-native child over FFI (see the class docstring), so the
   * transition below it is deliberately stripped again by `EliminateRedundantTransitions`.
   */
  private def assertColumnarContract(plan: SparkPlan): Unit = {
    val violations = collectWithSubqueries(plan) {
      case p
          if !p.supportsColumnar && !p.isInstanceOf[ColumnarToRowTransition] &&
            !p.isInstanceOf[CometIcebergWriteExec] &&
            p.children.exists(c => c.supportsColumnar && !c.supportsRowBased) =>
        p
    }
    assert(
      violations.isEmpty,
      "row-based operators consuming columnar-only children (missing ColumnarToRow): " +
        s"${violations.map(_.nodeName).mkString(", ")}. Plan:\n$plan")
  }

  /**
   * The split plan's write nodes create the commit-message attribute they output, so they must
   * declare it in `producedAttributes`. Otherwise Spark counts it as missing input and EXPLAIN
   * prints the node with a `!` prefix (issue #7622).
   */
  private def assertWriteNodesProduceOutput(plan: SparkPlan): Unit = {
    val violations = collectWithSubqueries(plan) {
      case w @ (_: IcebergWriteExec | _: CometIcebergWriteExec) if w.missingInput.nonEmpty => w
    }
    assert(
      violations.isEmpty,
      "write nodes with missing input: " +
        s"${violations.map(w => s"${w.nodeName} ${w.missingInput}").mkString(", ")}. Plan:\n$plan")
  }

  /**
   * Flip [[CometConf.COMET_ICEBERG_NATIVE_WRITE_ENABLED]] for the duration of `action`.
   *
   * We also enable [[CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED]] (default off) so VALUES-
   * driven INSERTs have a Comet-native upstream -- `requiresNativeChildren = true` would
   * otherwise short-circuit the conversion to `CometIcebergWriteExec` because Spark emits a bare
   * `LocalTableScanExec` for inline `VALUES`. Using `sessionState.conf.setConfString` directly
   * (rather than `withSQLConf`) keeps the override visible to the columnar rule across some Spark
   * version / session-state combinations where `withSQLConf` loses the override before the rule
   * fires.
   */
  private def withNativeEnabled[T](action: => T): T =
    withSessionConf(
      CometConf.COMET_ICEBERG_NATIVE_WRITE_ENABLED.key -> Some("true"),
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> Some("true"))(action)

  /**
   * Sets each key to its value, or unsets it for `None`, for the duration of `action`, then puts
   * back the value each key had before. It writes the session conf directly; see
   * [[withNativeEnabled]] for why. A key is restored rather than unset because this suite pins
   * both write flags, and unsetting one would leave its default in place of the suite's value.
   */
  private def withSessionConf[T](settings: (String, Option[String])*)(action: => T): T = {
    val conf = spark.sessionState.conf
    def set(key: String, value: Option[String]): Unit = value match {
      case Some(v) => conf.setConfString(key, v)
      case None => conf.unsetConf(key)
    }
    val previous = settings.map { case (key, _) => key -> Option(conf.getConfString(key, null)) }
    settings.foreach { case (key, value) => set(key, value) }
    try action
    finally previous.foreach { case (key, value) => set(key, value) }
  }

  /**
   * Strongest invariant we can pin on a single native write: commit-count advanced by exactly one
   * (same as the JVM-path assertion -- AQE re-planning never duplicates commits) AND at least one
   * [[CometIcebergWriteExec]] appears in some captured plan AND the resulting row set matches.
   */
  // https://github.com/apache/datafusion-comet/issues/5776. iceberg-rust's `FanoutWriter` keeps
  // its per-partition writers in a `HashMap` and closes them by iterating it, so the data-file
  // order a task returned followed Rust's per-process `RandomState`. That order is the manifest
  // entry order, which is the scan-task order, which is the row order of an unordered
  // `SELECT *` -- and Iceberg's own
  // `TestMetadataTablesWithPartitionEvolution.testPartitionColumnNamedPartition` compares such a
  // `SELECT *` positionally against what iceberg-java wrote.
  //
  // What is asserted here is determinism, not parity: iceberg-java's fanout writer iterates its
  // own `StructLikeMap`, so the two writers only agree where that map order and path order happen
  // to coincide -- which they do for the ascending partition values the upstream test uses. See
  // the fanout entry under accepted divergences in `iceberg-writes.md`.
  //
  // Eight partitions rather than the two that test uses: an unfixed writer lands in path order by
  // luck 1 time in 8!, where with two it would pass half the time.
  test("native acceleration: a fanout write lists its data files in a stable order") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      val fanout = Some("'write.spark.fanout.enabled'='true'")
      createTable("fanout_order", partitionSpec = "PARTITIONED BY (region)", properties = fanout)
      val values = (0 until 8).map(i => s"($i, 'r$i', $i.5)").mkString(", ")

      assertNativeWriteEngages("fanout_order", 0 until 8) {
        spark.sql(s"INSERT INTO $catalog.$ns.fanout_order VALUES $values")
      }

      val paths = spark
        .sql(s"SELECT file_path FROM $catalog.$ns.fanout_order.files")
        .collect()
        .toSeq
        .map(_.getString(0))
      assert(paths.size == 8, s"expected one file per partition, got $paths")
      assert(paths == paths.sorted, s"fanout data files are not listed in path order: $paths")

      // The manifest order is what an unordered read comes back in, so it is stable too, as long
      // as the native scan reads one data file at a time.
      withSQLConf(CometConf.COMET_ICEBERG_DATA_FILE_CONCURRENCY_LIMIT.key -> "1") {
        val ids = spark.sql(s"SELECT id FROM $catalog.$ns.fanout_order").collect().toSeq
        assert(ids.map(_.getInt(0)) == (0 until 8), s"unordered read: ${ids.mkString(", ")}")
      }
    }
  }

  test("write report records which writer ran each Iceberg write") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      createTable("report_parquet", partitionSpec = "PARTITIONED BY (region)")
      createTable(
        "report_orc",
        partitionSpec = "",
        properties = Some("'write.format.default'='orc'"))
      createTable(
        "report_delta",
        partitionSpec = "PARTITIONED BY (region)",
        properties = Some("'format-version'='2', 'write.delete.mode'='merge-on-read'"))
      withSQLConf(CometConf.COMET_ICEBERG_WRITE_SPLIT_OPERATOR_ENABLED.key -> "false") {
        coalesceInsert("report_delta", Seq((1, "us-east", 1.5), (2, "us-east", 2.5)))
      }

      val writes = reportedWrites {
        withNativeEnabled {
          // Collecting the result runs a second query over the command's result; the write
          // must still be reported once.
          spark
            .sql(s"INSERT INTO $catalog.$ns.report_parquet VALUES (1, 'us-east', 1.5)")
            .collect()
          spark.sql(s"INSERT INTO $catalog.$ns.report_orc VALUES (2, 'eu', 2.5)")
          spark.sql(s"DELETE FROM $catalog.$ns.report_delta WHERE id = 1")
        }
        withSQLConf(CometConf.COMET_ICEBERG_WRITE_SPLIT_OPERATOR_ENABLED.key -> "false") {
          spark.sql(s"INSERT INTO $catalog.$ns.report_parquet VALUES (3, 'eu', 3.5)")
        }
      }
      val expectedWriters = Seq("native", "jvm", "jvm", "spark")
      assert(writes.map(_.writer) == expectedWriters, writes.mkString("\n"))
      assert(writes(1).reasons.exists(_.contains("only parquet")))
      assert(writes.last.node == "AppendData")
      assert(writes.forall(!_.failed))
    }
  }

  test("write report records a CTAS and an RTAS once each") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      val writes = reportedWrites {
        withNativeEnabled {
          spark.sql(s"""
            CREATE TABLE $catalog.$ns.report_ctas USING iceberg AS
            SELECT * FROM VALUES (1, 'us', 1.0), (2, 'eu', 2.0) AS t(id, region, amount)
          """)
          spark.sql(s"""
            REPLACE TABLE $catalog.$ns.report_ctas USING iceberg AS
            SELECT * FROM VALUES (3, 'us', 3.0) AS t(id, region, amount)
          """)
        }
      }
      val expected = Seq("native" -> "CometIcebergWrite", "native" -> "CometIcebergWrite")
      assert(writes.map(w => w.writer -> w.node) == expected, writes.mkString("\n"))
      assert(writes.forall(!_.failed))
      assertRows("report_ctas", Seq(3))
    }
  }

  test("write report records a streaming micro-batch write") {
    assumeNativeAcceleration()
    withIcebergCatalog { _ =>
      createTable("report_stream", partitionSpec = "")
      withTempIcebergDir { dir =>
        val source = new File(dir, "source").getAbsolutePath
        val session = spark
        import session.implicits._
        Seq((1, "us", 1.0), (2, "eu", 2.0)).toDF("id", "region", "amount").write.parquet(source)
        val schema = spark.table(s"$catalog.$ns.report_stream").schema

        val writes = reportedWrites {
          withNativeEnabled {
            spark.readStream
              .schema(schema)
              .parquet(source)
              .writeStream
              .format("iceberg")
              .outputMode("append")
              .trigger(Trigger.AvailableNow())
              .option("checkpointLocation", new File(dir, "checkpoint").getAbsolutePath)
              .toTable(s"$catalog.$ns.report_stream")
              .awaitTermination()
          }
        }
        assert(
          writes.map(w => w.writer -> w.node) == Seq("spark" -> "WriteToDataSourceV2"),
          writes.mkString("\n"))
        assert(writes.forall(!_.failed))
        assertRows("report_stream", Seq(1, 2))
      }
    }
  }

  /** The Iceberg writes `IcebergWriteReportListener` records while `action` runs, in order. */
  private def reportedWrites(action: => Unit): Seq[ReportedWrite] = {
    var writes = Seq.empty[ReportedWrite]
    withTempIcebergDir { reportDir =>
      val listener = new IcebergWriteReportListener(
        new SparkConf()
          .set(CometConf.COMET_ICEBERG_WRITE_REPORT_DIR.key, reportDir.getAbsolutePath))
      // Drain the setup writes' events first, or they can reach the listener and be reported.
      CometListenerBusUtils.waitUntilEmpty(spark.sparkContext)
      spark.listenerManager.register(listener)
      try {
        action
        CometListenerBusUtils.waitUntilEmpty(spark.sparkContext)
      } finally {
        spark.listenerManager.unregister(listener)
      }

      implicit val formats: Formats = DefaultFormats
      writes = reportDir
        .listFiles()
        .toSeq
        .flatMap(f => Files.readAllLines(f.toPath).asScala)
        .map { line =>
          val w = parse(line)
          ReportedWrite(
            (w \ "writer").extract[String],
            (w \ "node").extract[String],
            (w \ "reasons").extract[Seq[String]],
            (w \ "failed").extract[Boolean])
        }
    }
    writes
  }

  private def assertNativeWriteEngages(tableName: String, expectedIds: Seq[Int])(
      action: => Unit): Unit = {
    val snapshot = withNativeEnabled { captureWrite(tableName)(action) }
    assert(
      snapshot.snapshotDelta == 1L,
      s"expected 1 commit via native path, got ${snapshot.snapshotDelta}. Plans:\n" +
        snapshot.plans.mkString("\n--\n"))
    val nativeExecs = snapshot.plans.flatMap { p =>
      collectWithSubqueries(p) { case e: CometIcebergWriteExec => e }
    }
    assert(
      nativeExecs.nonEmpty,
      "expected >= 1 CometIcebergWriteExec in captured plans, got 0. Plans:\n" +
        snapshot.plans.mkString("\n--\n"))
    assertRows(tableName, expectedIds)
  }

  /**
   * For writes that should fall back even when the native writer is enabled: exactly one commit,
   * no CometIcebergWriteExec, and the resulting row set is still correct.
   */
  private def assertNativeWriteDoesNotEngage(tableName: String, expectedIds: Seq[Int])(
      action: => Unit): Unit = {
    val snapshot = withNativeEnabled { captureWrite(tableName)(action) }
    assertExactlyOneCommit(snapshot)
    val nativeExecs = snapshot.plans.flatMap { p =>
      collectWithSubqueries(p) { case e: CometIcebergWriteExec => e }
    }
    assert(
      nativeExecs.isEmpty,
      s"expected NO CometIcebergWriteExec, got ${nativeExecs.size}. Plans:\n" +
        snapshot.plans.mkString("\n--\n"))
    assertRows(tableName, expectedIds)
  }

  /**
   * Runs `fail` against a fresh table on Spark's own V2 write path and then on the split plan,
   * and asserts both failures mention `expectedMessage` (lower case) and that the split plan
   * threw the same exception type, with the same type of cause, as Spark did.
   */
  private def assertFailsLikeSpark(tablePrefix: String, expectedMessage: String)(
      fail: String => Throwable): Unit = {
    // Spark 3.x's `withSQLConf` returns `Unit`, hence the var.
    var sparkError: Throwable = null
    withSQLConf(CometConf.COMET_ICEBERG_WRITE_SPLIT_OPERATOR_ENABLED.key -> "false") {
      sparkError = fail(s"${tablePrefix}_spark")
    }
    val (plans, splitError) = captureFailedPlans(spark) {
      throw fail(s"${tablePrefix}_split")
    }
    assert(
      collectIcebergWriteOps(plans)._1.nonEmpty,
      "expected the failing write to run through IcebergCommitExec:\n" +
        plans.mkString("\n--\n"))
    Seq(sparkError, splitError.get).foreach { e =>
      assert(
        exceptionChain(e).exists(t =>
          Option(t.getMessage).exists(_.toLowerCase.contains(expectedMessage))),
        s"expected a failure mentioning '$expectedMessage', got $e")
    }
    def shape(t: Throwable): (Class[_], Option[Class[_]]) =
      (t.getClass, Option(t.getCause).map(_.getClass))
    assert(
      shape(splitError.get) == shape(sparkError),
      s"split plan threw ${shape(splitError.get)} but Spark's write threw ${shape(sparkError)}\n" +
        s"split: ${splitError.get}\nspark: $sparkError")
  }

  /**
   * Runs an [[IcebergCommitExec]] over `child` whose commit throws `commitFailure` and whose
   * abort fails. Asserts the failure is wrapped the way Spark's `V2TableWriteExec.writeWithV2`
   * (3.5 through 4.2) wraps it, in `QueryExecutionErrors.writingJobFailedError` with the abort
   * failure suppressed on the original failure, and returns that original failure.
   */
  private def failWithFailingAbort(child: SparkPlan, commitFailure: Throwable): Throwable = {
    val abortFailure = new RuntimeException("injected abort failure")
    val batchWrite = new BatchWrite {
      override def createBatchWriterFactory(info: PhysicalWriteInfo): DataWriterFactory =
        throw new UnsupportedOperationException
      override def commit(messages: Array[WriterCommitMessage]): Unit = throw commitFailure
      override def abort(messages: Array[WriterCommitMessage]): Unit = throw abortFailure
    }
    val exec = IcebergCommitExec(batchWrite, new Write {}, () => (), child)
    val e = intercept[SparkException](exec.executeCollect())
    assert(e.getMessage.contains("Writing job failed"), s"unexpected message: ${e.getMessage}")
    val cause = e.getCause
    assert(
      cause.getSuppressed.contains(abortFailure),
      s"expected the abort failure suppressed on the cause, got ${cause.getSuppressed.toSeq}")
    cause
  }

  private def exceptionChain(t: Throwable): Seq[Throwable] = {
    val chain = mutable.Buffer.empty[Throwable]
    var current = t
    while (current != null && !chain.contains(current)) {
      chain += current
      current = current.getCause
    }
    chain.toSeq
  }

}

/** Makes the local file store reject a later data-file write in the first native attempt. */
private object NativeWriteRetryProbe {
  @volatile private var firstAttemptFiles = Set.empty[String]
  @volatile private var sawRetry = false
  @volatile private var blockerPaths = Set.empty[String]
  @volatile private var createdBlocker = false
  @volatile private var firstAttemptFailure: Option[String] = None

  def reset(): Unit = synchronized {
    firstAttemptFiles = Set.empty
    sawRetry = false
    blockerPaths = Set.empty
    createdBlocker = false
    firstAttemptFailure = None
  }

  def failedPaths: Set[String] = firstAttemptFiles

  def retrySeen: Boolean = sawRetry

  def blockerCreated: Boolean = createdBlocker

  def blockersRemoved: Boolean = blockerPaths.isEmpty

  def failureReason: Option[String] = firstAttemptFailure

  private def failProbe(reason: String): Nothing = {
    firstAttemptFailure = Some(reason)
    throw new IllegalStateException(reason)
  }

  private def armBlockers(dataLocation: String): Unit = {
    val root = new File(dataLocation).toPath
    val files = IcebergTestFiles.parquetFiles(root)
    firstAttemptFiles = files
    // The unpartitioned writer has at most one file open; two paths mean at least one
    // earlier file has already been finalized before this input-side failure.
    if (files.size < 2) {
      failProbe("native writer did not finalize before injection")
    }
    val numbered = files.map { relative =>
      val name = new File(relative).getName
      val pattern = "^(.*)-(\\d{5})\\.parquet$".r
      name match {
        case pattern(prefix, number) => (prefix, number.toInt)
        case _ => failProbe(s"unexpected native file name: $name")
      }
    }
    val prefixes = numbered.map(_._1)
    if (prefixes.size != 1) {
      failProbe(s"expected one native task prefix, got $prefixes")
    }
    val maxFileNumber = numbered.map(_._2).max
    (1 to 4).foreach { offset =>
      val number = maxFileNumber + offset
      val blocker = root.resolve(s"${prefixes.head}-${"%05d".format(number)}.parquet")
      try {
        Files.createDirectory(blocker)
        blockerPaths += blocker.toString
        createdBlocker = true
      } catch {
        // The writer can advance between the directory walk and blocker creation. Keep
        // arming later file numbers rather than turning that harmless skew into the failure.
        case _: FileAlreadyExistsException =>
      }
    }
    if (!createdBlocker) {
      failProbe(s"native writer advanced past all blocker candidates after $maxFileNumber")
    }
    // The file:// store rejects writes at these paths with EISDIR. A small range tolerates
    // the native pipeline being a few files ahead of the projection's filesystem view.
    // Attempt-unique names keep the blockers clear of the second writer until it removes them.
  }

  def check(id: Int, dataLocation: String): Int = {
    if (id == 7000) {
      val attempt = TaskContext.get().attemptNumber()
      if (attempt == 0) {
        try armBlockers(dataLocation)
        catch {
          case NonFatal(e) =>
            if (firstAttemptFailure.isEmpty) {
              val detail = Option(e.getMessage).filter(_.nonEmpty).getOrElse(e.getClass.getName)
              firstAttemptFailure = Some(detail)
            }
            throw e
        }
      } else {
        blockerPaths.foreach(path => Files.deleteIfExists(new File(path).toPath))
        blockerPaths = Set.empty
        sawRetry = true
      }
    }
    id
  }
}

/**
 * Blocks the DELETE's write job between its scan-snapshot pin and its commit so the test can
 * inject a conflicting commit. Top-level so the UDF closure doesn't capture the suite.
 */
/**
 * Lets the failing task of a multi-task write wait until the other tasks have finished, so the
 * driver has their commit messages when the job fails. Top-level so the closure that waits on it
 * doesn't capture the suite.
 */
private object JobAbortGate {
  @volatile private var others = new CountDownLatch(0)
  @volatile private var count = 0

  def reset(othersToFinish: Int): Unit = {
    others = new CountDownLatch(othersToFinish)
    count = 0
  }

  def taskFinished(): Unit = synchronized {
    count += 1
    others.countDown()
  }

  def finished: Int = count

  def awaitOthers(): Unit = {
    if (!others.await(2, TimeUnit.MINUTES)) {
      throw new IllegalStateException("JobAbortGate: the other tasks never finished")
    }
  }
}

/**
 * A leaf whose single task fails when `failTask` is set, and which otherwise produces no
 * partitions, so an [[IcebergCommitExec]] above it goes straight to its commit.
 */
private case class FailingLeafExec(failTask: Boolean) extends LeafExecNode {
  override def output: Seq[Attribute] = Nil

  override protected def doExecute(): RDD[InternalRow] =
    if (failTask) {
      sparkContext
        .parallelize(Seq(0), 1)
        .map[InternalRow](_ => throw new RuntimeException("injected job failure"))
    } else {
      sparkContext.emptyRDD[InternalRow]
    }
}

private object ConflictGate {
  @volatile private var scanStarted = new CountDownLatch(1)
  @volatile private var writeReleased = new CountDownLatch(1)

  def reset(): Unit = {
    scanStarted = new CountDownLatch(1)
    writeReleased = new CountDownLatch(1)
  }

  def enter(): Unit = {
    scanStarted.countDown()
    if (!writeReleased.await(2, TimeUnit.MINUTES)) {
      throw new IllegalStateException("ConflictGate was never released")
    }
  }

  def awaitScanStarted(timeout: Long, unit: TimeUnit): Boolean = scanStarted.await(timeout, unit)

  def releaseWrite(): Unit = writeReleased.countDown()
}

/** Records the partitions whose input the probe saw, in the one JVM of a local test. */
private[comet] object ShuffleReadProbe extends IcebergSchedulerTestProbe {
  private val seen = ConcurrentHashMap.newKeySet[Integer]()

  def reset(): Unit = seen.clear()
  def partitions: Set[Int] = seen.asScala.map(_.intValue()).toSet

  override def beforeInput(): Unit = seen.add(TaskContext.getPartitionId())
  override def afterInput(rows: Long, dataLocation: String, operationId: String): Unit = {}
  override def afterHandoff(locations: Seq[String]): Unit = {}
  override def accepted(partition: Int, locations: Seq[String]): Unit = {}
  override def committed(): Unit = {}
}
