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

package org.apache.comet.parquet

import java.io.{File, IOException}
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger

import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters._
import scala.util.{Random, Using}

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileAlreadyExistsException, FileSystem, Path}
import org.apache.hadoop.fs.s3a.commit.S3ACommitterFactory
import org.apache.hadoop.fs.s3a.commit.magic.MagicS3GuardCommitterFactory
import org.apache.hadoop.mapreduce.{JobContext, TaskAttemptContext}
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.metadata.CompressionCodecName
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.parquet.schema.{MessageType, Type}
import org.apache.spark.{SPARK_VERSION_SHORT, SparkThrowable}
import org.apache.spark.internal.io.{FileCommitProtocol, FileNameSpec}
import org.apache.spark.internal.io.cloud.{BindingParquetOutputCommitter, PathOutputCommitProtocol}
import org.apache.spark.memory.MemoryMode
import org.apache.spark.sql.{AnalysisException, DataFrame, Row, SaveMode}
import org.apache.spark.sql.catalyst.{CatalystTypeConverters, InternalRow, TableIdentifier}
import org.apache.spark.sql.catalyst.expressions.CodegenObjectFactoryMode
import org.apache.spark.sql.catalyst.expressions.aggregate.Final
import org.apache.spark.sql.catalyst.optimizer.ConstantFolding
import org.apache.spark.sql.comet.{CometBatchScanExec, CometColumnarToRowExec, CometHashAggregateExec, CometNativeScanExec, CometNativeWriteExec, CometProjectExec, CometScanExec, CometSparkToColumnarExec, CometWriteFilesExec}
import org.apache.spark.sql.execution.{ColumnarToRowTransition, FileSourceScanExec, SparkPlan, SQLExecution}
import org.apache.spark.sql.execution.command.DataWritingCommandExec
import org.apache.spark.sql.execution.datasources.{BasicWriteTaskStats, BasicWriteTaskStatsTracker, FileFormatWriter, SQLHadoopMapReduceCommitProtocol, WriteFilesExec, WriteJobStatsTracker, WriteTaskStats, WriteTaskStatsTracker}
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.execution.vectorized.ColumnVectorUtils
import org.apache.spark.sql.functions.{array, col, map, struct, when}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, IntegerType, LongType, MapType, Metadata, MetadataBuilder, StringType, StructField, StructType}
import org.apache.spark.sql.vectorized.{ColumnarBatch, ColumnVector}

import org.apache.comet.CometConf
import org.apache.comet.CometSparkSessionExtensions.isSpark40Plus
import org.apache.comet.hadoop.fs.RecordingFileSystem
import org.apache.comet.rules.RevertNativeForTransitionHeavyStages
import org.apache.comet.serde.operator.NativeWriteUtils
import org.apache.comet.testing.{DataGenOptions, FuzzDataGenerator, SchemaGenOptions}

class CometParquetWriterSuite extends CometParquetWriterTestBase {

  import testImplicits._

  test("partitioned write with empty string partition value") {
    withTempPath { path =>
      Seq(("", 1), ("a", 2))
        .toDF("part", "value")
        .write
        .partitionBy("part")
        .parquet(path.toString)
      Using(FileSystem.get(spark.sparkContext.hadoopConfiguration)) { fs =>
        val partitions = fs
          .listStatus(new Path(path.toString))
          .filter(_.isDirectory)
          .map(_.getPath.getName)
          .sorted
        assert(partitions.contains("part=a"))
        assert(!partitions.contains("part="))
        assert(partitions.count(_.startsWith("part=__HIVE_DEFAULT_PARTITION__")) == 1)
      }
      checkAnswer(spark.read.parquet(path.toString), Row(1, null) :: Row(2, "a") :: Nil)
    }
  }

  test("basic parquet write") {
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath

      // Create test data and write it to a temp parquet file first
      withTempPath { inputDir =>
        val inputPath = createTestData(inputDir)

        withSQLConf(
          CometConf.COMET_NATIVE_PARQUET_WRITE_ENABLED.key -> "true",
          SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Halifax",
          nativeWriteAllowIncompatKey -> "true",
          CometConf.COMET_EXEC_ENABLED.key -> "true") {

          writeWithCometNativeWriteExec(inputPath, outputPath)

          verifyWrittenFile(outputPath)
        }
      }
    }
  }

  test("basic parquet write with native scan child") {
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath

      // Create test data and write it to a temp parquet file first
      withTempPath { inputDir =>
        val inputPath = createTestData(inputDir)

        withSQLConf(
          CometConf.COMET_NATIVE_PARQUET_WRITE_ENABLED.key -> "true",
          SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Halifax",
          nativeWriteAllowIncompatKey -> "true",
          CometConf.COMET_EXEC_ENABLED.key -> "true") {

          val capturedPlan = writeWithCometNativeWriteExec(inputPath, outputPath)
          capturedPlan.foreach { plan =>
            val hasNativeScan = plan.exists {
              case _: CometNativeScanExec => true
              case _ => false
            }

            assert(
              hasNativeScan,
              s"Expected CometNativeScanExec in the plan, but got:\n${plan.treeString}")
          }

          verifyWrittenFile(outputPath)
        }
      }
    }
  }

  for (adaptive <- Seq(false, true)) {
    test(s"transition-heavy fallback restores the Spark write plan with AQE=$adaptive") {
      // Force a transition below the writer on both paths: Spark 3.x replaces the command,
      // whereas Spark 4.x replaces only its WriteFilesExec child.
      withTempPath { dir =>
        withTempPath { inputDir =>
          val inputPath = createTestData(inputDir)
          val nativeOutput = new File(dir, "native-output").getAbsolutePath
          val commonConf = Seq(
            CometConf.COMET_NATIVE_PARQUET_WRITE_ENABLED.key -> "true",
            SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Halifax",
            CometConf.COMET_OPERATOR_DATA_WRITING_COMMAND_ALLOW_INCOMPAT.key -> "true",
            CometConf.COMET_EXEC_ENABLED.key -> "true",
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString)

          withSQLConf(
            (commonConf :+
              (CometConf.COMET_EXEC_TRANSITION_REVERT_ENABLED.key -> "false")): _*) {
            val df = spark.read.parquet(inputPath)
            val nativePlan = captureWritePlan(path => df.write.parquet(path), nativeOutput)
            assertHasCometNativeWriteExec(nativePlan)
            verifyWrittenFile(nativeOutput)
            val nativeWrite: SparkPlan = nativePlan
              .collectFirst {
                case write: CometNativeWriteExec => write
                case write: CometWriteFilesExec => write
              }
              .getOrElse(fail(s"expected a native parquet writer:\n$nativePlan"))
            val stageWithTransition = nativeWrite.withNewChildren(
              Seq(CometSparkToColumnarExec(CometColumnarToRowExec(nativeWrite.children.head))))
            assert(
              stageWithTransition.collect { case _: ColumnarToRowTransition => true }.nonEmpty,
              s"test requires a C2R transition:\n$stageWithTransition")

            var fallbackPlan: SparkPlan = null
            withSQLConf(
              CometConf.COMET_EXEC_TRANSITION_REVERT_ENABLED.key -> "true",
              CometConf.COMET_EXEC_TRANSITION_REVERT_MAX_TRANSITIONS.key -> "0") {
              val stagePlan = if (isSpark40Plus) {
                val command = nativePlan
                  .collectFirst { case node: DataWritingCommandExec => node }
                  .getOrElse(fail(s"expected a Spark write command:\n$nativePlan"))
                command.withNewChildren(Seq(stageWithTransition))
              } else {
                stageWithTransition
              }
              fallbackPlan = RevertNativeForTransitionHeavyStages(spark)(stagePlan)
            }
            assertNoCometNativeWriteExec(fallbackPlan)
            val commands = fallbackPlan.collect { case command: DataWritingCommandExec =>
              command
            }
            assert(
              commands.exists(_.child.isInstanceOf[WriteFilesExec]),
              s"expected DataWritingCommandExec -> WriteFilesExec after fallback:\n$fallbackPlan")

            deletePath(nativeOutput)
            SQLExecution.withNewExecutionId(spark.range(0).queryExecution) {
              fallbackPlan.executeCollect()
            }
            verifyWrittenFile(nativeOutput)
          }
        }
      }
    }
  }

  for (adaptive <- Seq(false, true)) {
    test(
      s"transition-heavy fallback restores parquet writes through the query pipeline with AQE=$adaptive") {
      withTempPath { dir =>
        val nativeOutput = new File(dir, "native-output").getAbsolutePath
        val fallbackOutput = new File(dir, "fallback-output").getAbsolutePath
        // Row source, matching the Iceberg VALUES e2e: native write engages via SparkToColumnar.
        val commonConf = Seq(
          CometConf.COMET_NATIVE_PARQUET_WRITE_ENABLED.key -> "true",
          CometConf.COMET_SPARK_TO_ARROW_ENABLED.key -> "true",
          SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Halifax",
          CometConf.COMET_OPERATOR_DATA_WRITING_COMMAND_ALLOW_INCOMPAT.key -> "true",
          CometConf.COMET_EXEC_ENABLED.key -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString)

        def rangeWrite(path: String): Unit =
          spark.range(0, 1000, 1, numPartitions = 4).toDF("id").write.parquet(path)

        val sparkOutput = new File(dir, "spark-output").getAbsolutePath
        withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
          rangeWrite(sparkOutput)
        }

        withSQLConf(
          (commonConf :+
            (CometConf.COMET_EXEC_TRANSITION_REVERT_ENABLED.key -> "false")): _*) {
          val nativePlan = captureWritePlan(rangeWrite, nativeOutput)
          assertHasCometNativeWriteExec(nativePlan)
          assertWrittenRows(nativeOutput, sparkOutput, 1000)
        }

        withSQLConf(
          (commonConf ++ Seq(
            CometConf.COMET_EXEC_TRANSITION_REVERT_ENABLED.key -> "true",
            CometConf.COMET_EXEC_TRANSITION_REVERT_MAX_TRANSITIONS.key -> "0")): _*) {
          val fallbackPlan = captureWritePlan(rangeWrite, fallbackOutput)
          assertTransitionHeavyParquetFallback(fallbackPlan)
          assertWrittenRows(fallbackOutput, sparkOutput, 1000)
        }
      }
    }
  }

  for (adaptive <- Seq(false, true)) {
    test(s"transition-heavy fallback restores a union of row sources with AQE=$adaptive") {
      withTempPath { dir =>
        val nativeOutput = new File(dir, "native-union-output").getAbsolutePath
        val fallbackOutput = new File(dir, "fallback-union-output").getAbsolutePath
        val commonConf = Seq(
          CometConf.COMET_NATIVE_PARQUET_WRITE_ENABLED.key -> "true",
          CometConf.COMET_SPARK_TO_ARROW_ENABLED.key -> "true",
          SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Halifax",
          CometConf.COMET_OPERATOR_DATA_WRITING_COMMAND_ALLOW_INCOMPAT.key -> "true",
          CometConf.COMET_EXEC_ENABLED.key -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString)

        def unionedWrite(path: String): Unit = {
          val left = spark.range(0, 1000, 1, numPartitions = 2).toDF("id")
          val mid = spark.range(1000, 2000, 1, numPartitions = 2).toDF("id")
          val right = spark.range(2000, 3000, 1, numPartitions = 2).toDF("id")
          left.union(mid).union(right).write.parquet(path)
        }

        val sparkOutput = new File(dir, "spark-output").getAbsolutePath
        withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
          unionedWrite(sparkOutput)
        }

        withSQLConf(
          (commonConf :+
            (CometConf.COMET_EXEC_TRANSITION_REVERT_ENABLED.key -> "false")): _*) {
          val nativePlan = captureWritePlan(unionedWrite, nativeOutput)
          assertHasCometNativeWriteExec(nativePlan)
          assertWrittenRows(nativeOutput, sparkOutput, 3000)
        }

        withSQLConf(
          (commonConf ++ Seq(
            CometConf.COMET_EXEC_TRANSITION_REVERT_ENABLED.key -> "true",
            CometConf.COMET_EXEC_TRANSITION_REVERT_MAX_TRANSITIONS.key -> "0")): _*) {
          val fallbackPlan = captureWritePlan(unionedWrite, fallbackOutput)
          assertTransitionHeavyParquetFallback(fallbackPlan)
          assertWrittenRows(fallbackOutput, sparkOutput, 3000)
        }
      }
    }
  }

  test("basic parquet write with repartition") {
    withTempPath { dir =>
      // Create test data and write it to a temp parquet file first
      withTempPath { inputDir =>
        val inputPath = createTestData(inputDir)
        Seq(true, false).foreach(adaptive => {
          // Create a new output path for each AQE value
          val outputPath = new File(dir, s"output_aqe_$adaptive.parquet").getAbsolutePath

          withSQLConf(
            CometConf.COMET_NATIVE_PARQUET_WRITE_ENABLED.key -> "true",
            "spark.sql.adaptive.enabled" -> adaptive.toString,
            SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Halifax",
            nativeWriteAllowIncompatKey -> "true",
            CometConf.COMET_EXEC_ENABLED.key -> "true") {

            writeWithCometNativeWriteExec(inputPath, outputPath, Some(10))
            verifyWrittenFile(outputPath)
          }
        })
      }
    }
  }

  test(
    "native parquet writer preserves Catalyst nullability and honors field ID write settings") {
    val requiredMetadata = parquetFieldMetadata(11)
    val optionalMetadata = parquetFieldMetadata(22)
    val data = spark
      .range(0, 3)
      .select(
        $"id".as("required_number", requiredMetadata),
        when($"id" === 1L, $"id".cast(StringType)).as("optional_text", optionalMetadata),
        $"id".as("unmapped_number"))

    assert(!data.schema("required_number").nullable)
    assert(data.schema("optional_text").nullable)

    Seq(None, Some(true), Some(false)).foreach { configuredValue =>
      withTempPath { dir =>
        val outputPath = new File(dir, "output.parquet").getAbsolutePath

        withNativeWriter {
          def writeAndVerify(): Unit = {
            val plan = captureWritePlan(path => data.write.parquet(path), outputPath)
            assertHasCometNativeWriteExec(plan)

            val expectedIds = configuredValue.getOrElse(true)
            assertParquetSchemas(outputPath) { schema =>
              val root = schema.asGroupType()
              val required = root.getType("required_number")
              val optional = root.getType("optional_text")
              val unmapped = root.getType("unmapped_number")

              assert(required.getRepetition == Type.Repetition.REQUIRED)
              assert(optional.getRepetition == Type.Repetition.OPTIONAL)
              assert(
                Option(required.getId).map(_.intValue()) ==
                  (if (expectedIds) Some(11) else None))
              assert(
                Option(optional.getId).map(_.intValue()) ==
                  (if (expectedIds) Some(22) else None))
              assert(unmapped.getId == null)
            }
          }

          configuredValue match {
            case Some(enabled) =>
              withSQLConf(SQLConf.PARQUET_FIELD_ID_WRITE_ENABLED.key -> enabled.toString) {
                writeAndVerify()
              }
            case None =>
              assert(spark.conf.get(SQLConf.PARQUET_FIELD_ID_WRITE_ENABLED.key).toBoolean)
              writeAndVerify()
          }
        }
      }
    }
  }

  test("native parquet writer preserves nested and Delta collection field IDs") {
    val detailsMetadata = parquetFieldMetadata(100)
    val requiredChildMetadata = parquetFieldMetadata(101)
    val optionalChildMetadata = parquetFieldMetadata(102)
    val innerMetadata = parquetFieldMetadata(130, "inner.element" -> 131L)
    val tagsMetadata = parquetFieldMetadata(200, "tags.element" -> 201L)
    val attrsMetadata =
      parquetFieldMetadata(300, "attrs.key" -> 301L, "attrs.value" -> 302L)

    val data = spark
      .range(0, 2)
      .select(
        struct(
          $"id".as("required_child", requiredChildMetadata),
          when($"id" === 1L, $"id").as("optional_child", optionalChildMetadata),
          array($"id").as("inner", innerMetadata)).as("details", detailsMetadata),
        array(when($"id" === 1L, $"id")).as("tags", tagsMetadata),
        map($"id".cast(StringType), when($"id" === 1L, $"id")).as("attrs", attrsMetadata))

    Seq(true, false).foreach { writeFieldIds =>
      withTempPath { dir =>
        val outputPath = new File(dir, "output.parquet").getAbsolutePath

        withNativeWriter {
          withSQLConf(SQLConf.PARQUET_FIELD_ID_WRITE_ENABLED.key -> writeFieldIds.toString) {
            val plan = captureWritePlan(path => data.write.parquet(path), outputPath)
            assertHasCometNativeWriteExec(plan)

            assertParquetSchemas(outputPath) { schema =>
              val root = schema.asGroupType()

              def assertField(field: Type, id: Int, nullable: Boolean): Unit = {
                val expectedRepetition =
                  if (nullable) Type.Repetition.OPTIONAL else Type.Repetition.REQUIRED
                assert(field.getRepetition == expectedRepetition)
                assert(Option(field.getId).map(_.intValue()) ==
                  (if (writeFieldIds) Some(id) else None))
              }

              val details = root.getType("details")
              assertField(details, 100, nullable = false)
              val detailsGroup = details.asGroupType()
              assertField(detailsGroup.getType("required_child"), 101, nullable = false)
              assertField(detailsGroup.getType("optional_child"), 102, nullable = true)

              val inner = detailsGroup.getType("inner")
              assertField(inner, 130, nullable = false)
              val innerList = inner.asGroupType().getType(0)
              assert(innerList.getRepetition == Type.Repetition.REPEATED)
              assertField(innerList.asGroupType().getType(0), 131, nullable = false)

              val tags = root.getType("tags")
              assertField(tags, 200, nullable = false)
              val tagsList = tags.asGroupType().getType(0)
              assert(tagsList.getRepetition == Type.Repetition.REPEATED)
              assertField(tagsList.asGroupType().getType(0), 201, nullable = true)

              val attrs = root.getType("attrs")
              assertField(attrs, 300, nullable = false)
              val entries = attrs.asGroupType().getType(0)
              assert(entries.getRepetition == Type.Repetition.REPEATED)
              val entriesGroup = entries.asGroupType()
              assertField(entriesGroup.getType("key"), 301, nullable = false)
              assertField(entriesGroup.getType("value"), 302, nullable = true)
            }
          }
        }

        checkAnswer(spark.read.parquet(outputPath), data)
      }
    }
  }

  test("Spark reads native parquet output by field ID after nested columns are renamed") {
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath
      val numberMetadata = parquetFieldMetadata(11)
      val textMetadata = parquetFieldMetadata(22)
      val structMetadata = parquetFieldMetadata(100)
      val structChildMetadata = parquetFieldMetadata(101)
      val itemsMetadata = parquetFieldMetadata(200, "original_items.element" -> 201L)
      val itemChildMetadata = parquetFieldMetadata(202)
      val lookupMetadata =
        parquetFieldMetadata(300, "original_lookup.key" -> 301L, "original_lookup.value" -> 302L)
      val data = spark
        .range(1, 3)
        .select(
          $"id".as("original_number", numberMetadata),
          $"id".cast(StringType).as("original_text", textMetadata),
          struct($"id".as("original_child", structChildMetadata))
            .as("original_struct", structMetadata),
          array(struct($"id".as("original_item_child", itemChildMetadata)))
            .as("original_items", itemsMetadata),
          map($"id".cast(StringType), $"id")
            .as("original_lookup", lookupMetadata))

      withNativeWriter {
        withSQLConf(SQLConf.PARQUET_FIELD_ID_WRITE_ENABLED.key -> "true") {
          val plan = captureWritePlan(path => data.write.parquet(path), outputPath)
          assertHasCometNativeWriteExec(plan)
        }
      }

      val renamedSchema = StructType(
        Seq(
          StructField(
            "renamed_lookup",
            MapType(StringType, LongType, valueContainsNull = true),
            nullable = true,
            metadata = parquetFieldMetadata(
              300,
              "renamed_lookup.key" -> 301L,
              "renamed_lookup.value" -> 302L)),
          StructField(
            "renamed_items",
            ArrayType(
              StructType(
                Seq(
                  StructField(
                    "renamed_item_child",
                    LongType,
                    nullable = true,
                    metadata = itemChildMetadata))),
              containsNull = true),
            nullable = true,
            metadata = parquetFieldMetadata(200, "renamed_items.element" -> 201L)),
          StructField(
            "renamed_struct",
            StructType(
              Seq(
                StructField(
                  "renamed_child",
                  LongType,
                  nullable = true,
                  metadata = structChildMetadata))),
            nullable = true,
            metadata = structMetadata),
          StructField("renamed_text", StringType, nullable = true, metadata = textMetadata),
          StructField("renamed_number", LongType, nullable = true, metadata = numberMetadata)))

      // Array element and map key/value names are structural in Spark, so rename the
      // collection fields and the struct field inside the array element instead.
      withSQLConf(
        CometConf.COMET_ENABLED.key -> "false",
        SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key -> "true") {
        checkAnswer(
          spark.read.schema(renamedSchema).parquet(outputPath),
          Seq(
            Row(Map("1" -> 1L), Seq(Row(1L)), Row(1L), "1", 1L),
            Row(Map("2" -> 2L), Seq(Row(2L)), Row(2L), "2", 2L)))
      }
    }
  }

  test("parquet write with each supported compression codec") {
    Seq("none", "uncompressed", "snappy", "lz4", "zstd", "gzip").foreach { codec =>
      withTempPath { dir =>
        val outputPath = new File(dir, s"output_$codec.parquet").getAbsolutePath
        val df = spark.range(0, 100).selectExpr("id", "cast(id as string) as name")

        withSQLConf(
          CometConf.COMET_NATIVE_PARQUET_WRITE_ENABLED.key -> "true",
          nativeWriteAllowIncompatKey -> "true",
          CometConf.COMET_EXEC_ENABLED.key -> "true",
          SQLConf.PARQUET_COMPRESSION.key -> codec) {

          val plan = captureWritePlan(path => df.write.parquet(path), outputPath)
          assertHasCometNativeWriteExec(plan)
        }

        checkAnswer(spark.read.parquet(outputPath), df.collect())
        assertParquetCodec(outputPath, expectedCodecName(codec))
      }
    }
  }

  test("parquet write honors parquet.compression option over SQLConf default") {
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath
      val df = spark.range(0, 100).selectExpr("id", "cast(id as string) as name")

      withSQLConf(
        CometConf.COMET_NATIVE_PARQUET_WRITE_ENABLED.key -> "true",
        nativeWriteAllowIncompatKey -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        SQLConf.PARQUET_COMPRESSION.key -> "snappy") {

        val plan = captureWritePlan(
          path => df.write.option("parquet.compression", "gzip").parquet(path),
          outputPath)
        assertHasCometNativeWriteExec(plan)
      }

      checkAnswer(spark.read.parquet(outputPath), df.collect())
      assertParquetCodec(outputPath, CompressionCodecName.GZIP)
    }
  }

  test("parquet write honors compression option over parquet.compression and SQLConf") {
    // Precedence, highest to lowest, matches Spark's ParquetOptions:
    //   `compression` write option > `parquet.compression` write option > spark.sql.parquet.compression.codec
    // Use a distinct wrong codec at each lower layer so any leak surfaces as a codec mismatch.
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath
      val df = spark.range(0, 100).selectExpr("id", "cast(id as string) as name")

      withSQLConf(
        CometConf.COMET_NATIVE_PARQUET_WRITE_ENABLED.key -> "true",
        nativeWriteAllowIncompatKey -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        SQLConf.PARQUET_COMPRESSION.key -> "zstd") {

        val plan = captureWritePlan(
          path =>
            df.write
              .option("compression", "gzip")
              .option("parquet.compression", "snappy")
              .parquet(path),
          outputPath)
        assertHasCometNativeWriteExec(plan)
      }

      checkAnswer(spark.read.parquet(outputPath), df.collect())
      assertParquetCodec(outputPath, CompressionCodecName.GZIP)
    }
  }

  test("parquet write honors a mixed-case compression option") {
    // Spark resolves write options through a CaseInsensitiveMap (ParquetOptions) and
    // DataFrameWriter hands the caller's keys through verbatim, so `Compression` really does ask
    // for gzip. Reading it case-sensitively would fall through to the SQLConf default and write
    // SNAPPY into a file Spark had already named `...-c000.gz.parquet`.
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath
      val df = spark.range(0, 100).selectExpr("id", "cast(id as string) as name")

      withSQLConf(
        CometConf.COMET_NATIVE_PARQUET_WRITE_ENABLED.key -> "true",
        nativeWriteAllowIncompatKey -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        SQLConf.PARQUET_COMPRESSION.key -> "snappy") {

        val plan = captureWritePlan(
          path => df.write.option("Compression", "gzip").parquet(path),
          outputPath)
        assertHasCometNativeWriteExec(plan)
      }

      checkAnswer(spark.read.parquet(outputPath), df.collect())
      assertParquetCodec(outputPath, CompressionCodecName.GZIP)
      // Spark names the file; Comet fills it. The extension is the only externally visible
      // statement of the codec, so it has to agree with the footer.
      listPartFileNames(outputPath).foreach { name =>
        assert(name.endsWith(".gz.parquet"), s"Expected a gzip file name, got '$name'")
      }
    }
  }

  test("parquet write with a mixed-case unsupported compression codec falls back to Spark") {
    // The other half of the case bug, and the dangerous half: a case-sensitive read misses the
    // option entirely, finds `snappy` in the SQLConf, decides the codec is supported, and writes
    // SNAPPY bytes into a file Spark named `...-c000.lz4raw.parquet`.
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath
      val df = spark.range(0, 100).selectExpr("id", "cast(id as string) as name")

      withSQLConf(
        CometConf.COMET_NATIVE_PARQUET_WRITE_ENABLED.key -> "true",
        nativeWriteAllowIncompatKey -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        SQLConf.PARQUET_COMPRESSION.key -> "snappy") {

        val plan = captureWritePlan(
          path => df.write.option("Compression", "lz4_raw").parquet(path),
          outputPath)
        assertNoCometNativeWriteExec(plan)
      }

      checkAnswer(spark.read.parquet(outputPath), df.collect())
      assertParquetCodec(outputPath, CompressionCodecName.LZ4_RAW)
    }
  }

  test("parquet write records the Spark version in the footer") {
    // Spark's ParquetWriteSupport writes org.apache.spark.version, and the datetime rebase logic
    // of both Spark and Comet's native scan reads it back to tell Spark 3.0+ files from older ones.
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath
      val df = spark.range(0, 100).selectExpr("id", "cast(id as string) as name")

      withNativeWriter {
        val plan = captureWritePlan(path => df.write.parquet(path), outputPath)
        assertHasCometNativeWriteExec(plan)
      }

      val conf = spark.sparkContext.hadoopConfiguration
      val partFiles = new File(outputPath).listFiles().filter(_.getName.startsWith("part-"))
      assert(partFiles.nonEmpty, s"No part files found under $outputPath")
      partFiles.foreach { partFile =>
        val inputFile = HadoopInputFile.fromPath(new Path(partFile.getAbsolutePath), conf)
        Using.resource(ParquetFileReader.open(inputFile)) { reader =>
          val metadata = reader.getFooter.getFileMetaData.getKeyValueMetaData
          assert(metadata.get("org.apache.spark.version") == SPARK_VERSION_SHORT)
        }
      }
    }
  }

  test("parquet write of a pre-1582 date reads back unchanged under LEGACY read rebase") {
    // The version footer key is what makes readers treat the file as written by Spark 3.0+. Without
    // it, LEGACY read rebase shifts these dates. This also pins down that the native writer writes
    // proleptic Gregorian values, the invariant behind writing the key without legacy markers.
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath
      val df = spark
        .range(0, 3)
        .selectExpr("id", "date_add(DATE'1500-01-01', CAST(id AS INT)) AS d")

      withNativeWriter {
        val plan = captureWritePlan(path => df.write.parquet(path), outputPath)
        assertHasCometNativeWriteExec(plan)
      }

      val expected = df.collect()
      withSQLConf(SQLConf.PARQUET_REBASE_MODE_IN_READ.key -> "LEGACY") {
        checkAnswer(spark.read.parquet(outputPath), expected.toSeq)
        withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
          checkAnswer(spark.read.parquet(outputPath), expected.toSeq)
        }
      }
    }
  }

  test("parquet write falls back to Spark when the datetime write rebase mode is LEGACY") {
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath
      val df =
        spark.range(0, 10).selectExpr("id", "date_add(DATE'2000-01-01', CAST(id AS INT)) AS d")

      withNativeWriter {
        withSQLConf(SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key -> "LEGACY") {
          val plan = captureWritePlan(path => df.write.parquet(path), outputPath)
          assertNoCometNativeWriteExec(plan)
        }
      }
    }
  }

  test("parquet write with unsupported compression codec falls back to Spark") {
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath
      val df = spark.range(0, 100).selectExpr("id", "cast(id as string) as name")

      withSQLConf(
        CometConf.COMET_NATIVE_PARQUET_WRITE_ENABLED.key -> "true",
        nativeWriteAllowIncompatKey -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        SQLConf.PARQUET_COMPRESSION.key -> "lz4_raw") {

        val plan = captureWritePlan(path => df.write.parquet(path), outputPath)
        assertNoCometNativeWriteExec(plan)
      }

      checkAnswer(spark.read.parquet(outputPath), df.collect())
      assertParquetCodec(outputPath, CompressionCodecName.LZ4_RAW)
    }
  }

  test("parquet write with array type") {
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath

      val df = Seq((1, Seq(1, 2, 3)), (2, Seq(4, 5)), (3, Seq[Int]()), (4, Seq(6, 7, 8, 9)))
        .toDF("id", "values")

      writeComplexTypeData(df, outputPath, 4)
    }
  }

  test("parquet write with struct type") {
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath

      val df =
        Seq((1, ("Alice", 30)), (2, ("Bob", 25)), (3, ("Charlie", 35))).toDF("id", "person")

      writeComplexTypeData(df, outputPath, 3)
    }
  }

  test("parquet write with map type") {
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath

      val df = Seq(
        (1, Map("a" -> 1, "b" -> 2)),
        (2, Map("c" -> 3)),
        (3, Map[String, Int]()),
        (4, Map("d" -> 4, "e" -> 5, "f" -> 6))).toDF("id", "properties")

      writeComplexTypeData(df, outputPath, 4)
    }
  }

  test("parquet write with array of structs") {
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath

      val df = Seq(
        (1, Seq(("Alice", 30), ("Bob", 25))),
        (2, Seq(("Charlie", 35))),
        (3, Seq[(String, Int)]())).toDF("id", "people")

      writeComplexTypeData(df, outputPath, 3)
    }
  }

  test("parquet write with struct containing array") {
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath

      val df = spark.sql("""
        SELECT
          1 as id,
          named_struct('name', 'Team A', 'scores', array(95, 87, 92)) as team
        UNION ALL SELECT
          2 as id,
          named_struct('name', 'Team B', 'scores', array(88, 91)) as team
        UNION ALL SELECT
          3 as id,
          named_struct('name', 'Team C', 'scores', array(100)) as team
      """)

      writeComplexTypeData(df, outputPath, 3)
    }
  }

  test("parquet write with map with struct values") {
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath

      val df = spark.sql("""
        SELECT
          1 as id,
          map('emp1', named_struct('name', 'Alice', 'age', 30),
              'emp2', named_struct('name', 'Bob', 'age', 25)) as employees
        UNION ALL SELECT
          2 as id,
          map('emp3', named_struct('name', 'Charlie', 'age', 35)) as employees
      """)

      writeComplexTypeData(df, outputPath, 2)
    }
  }

  test("parquet write with deeply nested types") {
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath

      // Create deeply nested structure: array of maps containing arrays
      val df = spark.sql("""
        SELECT
          1 as id,
          array(
            map('key1', array(1, 2, 3), 'key2', array(4, 5)),
            map('key3', array(6, 7, 8, 9))
          ) as nested_data
        UNION ALL SELECT
          2 as id,
          array(
            map('key4', array(10, 11))
          ) as nested_data
      """)

      writeComplexTypeData(df, outputPath, 2)
    }
  }

  test("parquet write with nullable complex types") {
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath

      // Test nulls at various levels
      val df = spark.sql("""
        SELECT
          1 as id,
          array(1, null, 3) as arr_with_nulls,
          named_struct('a', 1, 'b', cast(null as int)) as struct_with_nulls,
          map('x', 1, 'y', cast(null as int)) as map_with_nulls
        UNION ALL SELECT
          2 as id,
          cast(null as array<int>) as arr_with_nulls,
          cast(null as struct<a:int, b:int>) as struct_with_nulls,
          cast(null as map<string, int>) as map_with_nulls
        UNION ALL SELECT
          3 as id,
          array(4, 5, 6) as arr_with_nulls,
          named_struct('a', 7, 'b', 8) as struct_with_nulls,
          map('z', 9) as map_with_nulls
      """)

      writeComplexTypeData(df, outputPath, 3)
    }
  }

  test("parquet write with decimal types within complex types") {
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath

      val df = spark.sql("""
        SELECT
          1 as id,
          array(cast(1.23 as decimal(10,2)), cast(4.56 as decimal(10,2))) as decimal_arr,
          named_struct('amount', cast(99.99 as decimal(10,2))) as decimal_struct,
          map('price', cast(19.99 as decimal(10,2))) as decimal_map
        UNION ALL SELECT
          2 as id,
          array(cast(7.89 as decimal(10,2))) as decimal_arr,
          named_struct('amount', cast(0.01 as decimal(10,2))) as decimal_struct,
          map('price', cast(0.50 as decimal(10,2))) as decimal_map
      """)

      writeComplexTypeData(df, outputPath, 2)
    }
  }

  test("parquet write with temporal types within complex types") {
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath

      val df = spark.sql("""
        SELECT
          1 as id,
          array(date'2024-01-15', date'2024-02-20') as date_arr,
          named_struct('ts', timestamp'2024-01-15 10:30:00') as ts_struct,
          map('event', timestamp'2024-03-01 14:00:00') as ts_map
        UNION ALL SELECT
          2 as id,
          array(date'2024-06-30') as date_arr,
          named_struct('ts', timestamp'2024-07-04 12:00:00') as ts_struct,
          map('event', timestamp'2024-12-25 00:00:00') as ts_map
      """)

      writeComplexTypeData(df, outputPath, 2)
    }
  }

  test("parquet write with empty arrays and maps") {
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath

      val df = Seq(
        (1, Seq[Int](), Map[String, Int]()),
        (2, Seq(1, 2), Map("a" -> 1)),
        (3, Seq[Int](), Map[String, Int]())).toDF("id", "arr", "mp")

      writeComplexTypeData(df, outputPath, 3)
    }
  }

  test("parquet write complex types fuzz test") {
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath

      // Generate test data with complex types enabled
      val schema = FuzzDataGenerator.generateSchema(
        SchemaGenOptions(generateArray = true, generateStruct = true, generateMap = true))
      val df = FuzzDataGenerator.generateDataFrame(
        new Random(42),
        spark,
        schema,
        500,
        DataGenOptions(generateNegativeZero = false))

      writeComplexTypeData(df, outputPath, 500)
    }
  }

  test("SaveMode.ErrorIfExists writes natively when target does not exist") {
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath
      val sourcePath = new File(dir, "source.parquet").getAbsolutePath
      withNativeWriter {
        val df = materializeAsCometSource(
          (1 to 100).map(i => (i, s"str_$i")).toDF("id", "name"),
          sourcePath)
        val plan =
          captureWritePlan(p => df.write.mode(SaveMode.ErrorIfExists).parquet(p), outputPath)
        assertHasCometNativeWriteExec(plan)
        checkAnswer(spark.read.parquet(outputPath), df)
      }
    }
  }

  test("SaveMode.ErrorIfExists throws when target directory has data") {
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath
      val original = (1 to 100).map(i => (i, s"orig_$i")).toDF("id", "name")
      // Pre-populate target with Spark's writer so the second write hits the exists check.
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        original.write.parquet(outputPath)
      }
      val partFilesBefore = listPartFileNames(outputPath)

      withNativeWriter {
        val newDf = (200 to 250).map(i => (i, s"new_$i")).toDF("id", "name")
        intercept[AnalysisException] {
          newDf.write.mode(SaveMode.ErrorIfExists).parquet(outputPath)
        }
      }

      // Original files must remain untouched.
      assert(
        listPartFileNames(outputPath) == partFilesBefore,
        "ErrorIfExists must not modify the target when it already exists")
      checkAnswer(spark.read.parquet(outputPath), original)
    }
  }

  test("SaveMode.Overwrite writes natively when target does not exist") {
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath
      val sourcePath = new File(dir, "source.parquet").getAbsolutePath
      withNativeWriter {
        val df = materializeAsCometSource(
          (1 to 100).map(i => (i, s"str_$i")).toDF("id", "name"),
          sourcePath)
        val plan = captureWritePlan(p => df.write.mode(SaveMode.Overwrite).parquet(p), outputPath)
        assertHasCometNativeWriteExec(plan)
        checkAnswer(spark.read.parquet(outputPath), df)
      }
    }
  }

  test("SaveMode.Overwrite replaces existing parquet data") {
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath
      val sourcePath = new File(dir, "source.parquet").getAbsolutePath
      val original = (1 to 200).map(i => (i, s"old_$i")).toDF("id", "name")
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        original.write.parquet(outputPath)
      }

      withNativeWriter {
        val replacement = materializeAsCometSource(
          (1 to 50).map(i => (i, s"new_$i")).toDF("id", "name"),
          sourcePath)
        val plan =
          captureWritePlan(p => replacement.write.mode(SaveMode.Overwrite).parquet(p), outputPath)
        assertHasCometNativeWriteExec(plan)
        checkAnswer(spark.read.parquet(outputPath), replacement)
      }
    }
  }

  test("SaveMode.Overwrite with empty DataFrame clears target") {
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath
      val original = (1 to 200).map(i => (i, s"str_$i")).toDF("id", "name")
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        original.write.parquet(outputPath)
      }

      withNativeWriter {
        // Empty inline source falls back to Spark's writer (LocalTableScan is not Comet-native);
        // this test asserts the SaveMode.Overwrite + empty semantic, not writer identity.
        original.limit(0).write.mode(SaveMode.Overwrite).parquet(outputPath)
      }

      // Read with explicit schema in case the write produced no part files.
      val readback = spark.read.schema(original.schema).parquet(outputPath)
      assert(readback.count() == 0L, "Overwrite with an empty DataFrame must yield zero rows")
    }
  }

  test("SaveMode.Append writes natively when target does not exist") {
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath
      val sourcePath = new File(dir, "source.parquet").getAbsolutePath
      withNativeWriter {
        val df = materializeAsCometSource(
          (1 to 100).map(i => (i, s"str_$i")).toDF("id", "name"),
          sourcePath)
        val plan = captureWritePlan(p => df.write.mode(SaveMode.Append).parquet(p), outputPath)
        assertHasCometNativeWriteExec(plan)
        checkAnswer(spark.read.parquet(outputPath), df)
      }
    }
  }

  test("SaveMode.Append adds new files alongside existing data") {
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath
      val sourcePath = new File(dir, "source.parquet").getAbsolutePath
      val first = (1 to 100).map(i => (i, s"first_$i")).toDF("id", "name")
      // Seed the target with the vanilla Spark writer so Comet's append runs against real files.
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        first.write.parquet(outputPath)
      }
      val filesBefore = listPartFileNames(outputPath)

      withNativeWriter {
        val second = materializeAsCometSource(
          (101 to 150).map(i => (i, s"second_$i")).toDF("id", "name"),
          sourcePath)
        val plan =
          captureWritePlan(p => second.write.mode(SaveMode.Append).parquet(p), outputPath)
        assertHasCometNativeWriteExec(plan)

        val filesAfter = listPartFileNames(outputPath)
        assert(
          filesAfter.size > filesBefore.size,
          s"Append should have added new part files (before=${filesBefore.size}, " +
            s"after=${filesAfter.size})")
        assert(
          filesBefore.subsetOf(filesAfter),
          "Append must not remove the pre-existing part files")
        checkAnswer(spark.read.parquet(outputPath), first.union(second))
      }
    }
  }

  test("SaveMode.Append with empty DataFrame does not lose existing data") {
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath
      val original = (1 to 100).map(i => (i, s"str_$i")).toDF("id", "name")
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        original.write.parquet(outputPath)
      }
      val partFilesBefore = listPartFileNames(outputPath)

      withNativeWriter {
        val empty = original.limit(0)
        empty.write.mode(SaveMode.Append).parquet(outputPath)
      }

      // Empty append must never lose data; may or may not create empty part files.
      val partFilesAfter = listPartFileNames(outputPath)
      assert(
        partFilesBefore.subsetOf(partFilesAfter),
        "Empty append must not delete existing part files")
      checkAnswer(spark.read.parquet(outputPath), original)
    }
  }

  test("SaveMode.Ignore writes natively when target does not exist") {
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath
      val sourcePath = new File(dir, "source.parquet").getAbsolutePath
      withNativeWriter {
        val df = materializeAsCometSource(
          (1 to 100).map(i => (i, s"str_$i")).toDF("id", "name"),
          sourcePath)
        val plan = captureWritePlan(p => df.write.mode(SaveMode.Ignore).parquet(p), outputPath)
        assertHasCometNativeWriteExec(plan)
        checkAnswer(spark.read.parquet(outputPath), df)
      }
    }
  }

  test("SaveMode.Ignore is a no-op when target has data") {
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath
      val original = (1 to 100).map(i => (i, s"orig_$i")).toDF("id", "name")
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        original.write.parquet(outputPath)
      }
      val partFilesBefore = listPartFileNames(outputPath)

      withNativeWriter {
        val other = (200 to 250).map(i => (i, s"other_$i")).toDF("id", "name")
        // InsertIntoHadoopFsRelationCommand.run() skips the write on Ignore + existing target.
        other.write.mode(SaveMode.Ignore).parquet(outputPath)
      }

      assert(
        listPartFileNames(outputPath) == partFilesBefore,
        "Ignore must not add or remove files when the target already exists")
      checkAnswer(spark.read.parquet(outputPath), original)
    }
  }

  test("output path needing URI escaping still writes natively") {
    // The output path reaches the serde as `Path.toString`, which leaves characters that are
    // illegal in a URI unescaped. `URI.create` then throws for a space or a literal `%`, costing
    // the write its native path - silently on Spark 3.x, where the serde catches the failure and
    // hands the write back to Spark.
    Seq("dir with space", "dir%with%percent", "dir with space and %25").foreach { dirName =>
      withTempPath { dir =>
        val outputPath = new File(new File(dir, dirName), "output.parquet").getAbsolutePath
        val sourcePath = new File(dir, "source.parquet").getAbsolutePath
        withNativeWriter {
          val df = materializeAsCometSource(
            (1 to 100).map(i => (i, s"str_$i")).toDF("id", "name"),
            sourcePath)
          val plan = captureWritePlan(p => df.write.parquet(p), outputPath)
          assertHasCometNativeWriteExec(plan)
          checkAnswer(spark.read.parquet(outputPath), df)
        }
      }
    }
  }

  test("HDFS destinations needing URI escaping are declined at planning") {
    // The local case above writes natively, but HDFS cannot: `create_hdfs_object_store` hands the
    // now-escaped `url.path()` to `object_store::path::Path::parse`, so the native writer would
    // create `dir%20with%20space` while Spark's committer commits `dir with space`. Job commit
    // would succeed with the data somewhere else, so the write has to stay on Spark until the
    // native path handling preserves Hadoop filenames.
    //
    // Non-ASCII names are the case a `getRawPath != getPath` comparison alone cannot see:
    // `java.net.URI` leaves non-ASCII path characters alone, so both accessors agree, while
    // `percent_encoding` escapes every non-ASCII byte regardless of the encode set and the native
    // writer creates `caf%C3%A9`. Built from code points because scalastyle forbids non-ASCII
    // source characters.
    def cp(codePoints: Int*): String = codePoints.map(Character.toChars(_).mkString).mkString
    val eAcute = cp(0x00e9) // precomposed LATIN SMALL LETTER E WITH ACUTE
    val combiningAcute = cp(0x0301) // COMBINING ACUTE ACCENT, applied to a plain "e"
    val cjk = cp(0x65e5, 0x672c, 0x8a9e) // "nihongo"
    val emoji = cp(0x1f642) // astral plane, so a surrogate pair on the JVM
    val uUmlaut = cp(0x00fc)

    Seq(
      "hdfs://ns/dir with space/output.parquet",
      "hdfs://ns/dir%with%percent/output.parquet",
      "hdfs://ns/nested/dir with space/output.parquet",
      s"hdfs://ns/caf$eAcute/output.parquet",
      s"hdfs://ns/cafe$combiningAcute/output.parquet",
      s"hdfs://ns/$cjk/output.parquet",
      s"hdfs://ns/$emoji/output.parquet",
      // Non-ASCII in a nested segment rather than the leaf.
      s"hdfs://ns/${uUmlaut}ber/nested/output.parquet",
      // The remaining ASCII characters the native parser escapes.
      "hdfs://ns/quote\"here/output.parquet",
      "hdfs://ns/hash#here/output.parquet",
      "hdfs://ns/angle<here>/output.parquet",
      "hdfs://ns/question?here/output.parquet",
      "hdfs://ns/back`tick/output.parquet",
      "hdfs://ns/brace{here}/output.parquet").foreach { path =>
      assert(
        NativeWriteUtils.escapedHdfsDestination(path, "part").isDefined,
        s"expected $path to be declined")
    }

    // Ordinary HDFS paths, and local paths of any shape, are unaffected. Keeping these passing is
    // the point of gating on the exact set the native parser rewrites rather than on "not plain
    // ASCII alphanumerics", which would decline the partition directories Spark actually writes.
    Seq(
      "hdfs://ns/plain/output.parquet",
      "hdfs://ns/part-00000-a1b2.c3d4-c000.snappy.parquet",
      "hdfs://ns/dt=2026-09-09/hour=17/output.parquet",
      "hdfs://ns/_temporary/0/_temporary/attempt_202609091700_0001_m_000000_0/part-0.parquet",
      "file:///tmp/dir with space/output.parquet",
      "file:///tmp/dir%with%percent/output.parquet",
      s"file:///tmp/caf$eAcute/output.parquet").foreach { path =>
      assert(
        NativeWriteUtils.escapedHdfsDestination(path, "part").isEmpty,
        s"expected $path to be accepted")
    }

    // The directory is only half of the committed path. `mapreduce.output.basename` puts
    // caller-controlled text into every file name, and `?`/`#` are worse there than anywhere
    // else: the native URL parser treats them as delimiters and truncates, so every task would
    // write the same file name and they would overwrite each other during commit.
    val plainHdfs = "hdfs://ns/plain/output.parquet"
    val declinedBasenames = Seq(
      "part?x",
      "part#x",
      "part with space",
      s"caf$eAcute",
      // A literal `%` is the case the native-escaping set alone cannot see: the `url` parser
      // leaves `%` untouched, so only Java's escaping catches it. `part%25` is the same
      // character arriving as an escape sequence rather than as a stray sign.
      "part%foo",
      "part%25",
      // Escaped by `java.net.URI` but not by the native parser, so likewise only the Java half
      // of the check sees them.
      "part[0]",
      "part^x",
      "part|x")
    declinedBasenames.foreach { basename =>
      assert(
        NativeWriteUtils.escapedHdfsDestination(plainHdfs, basename).isDefined,
        s"expected basename '$basename' to be declined")
    }
    val acceptedBasenames = Seq("part", "out", "data_v2", "part-of-it")
    acceptedBasenames.foreach { basename =>
      assert(
        NativeWriteUtils.escapedHdfsDestination(plainHdfs, basename).isEmpty,
        s"expected basename '$basename' to be accepted")
    }
    assert(
      NativeWriteUtils
        .escapedHdfsDestination("file:///tmp/plain/output.parquet", "part?x")
        .isEmpty,
      "local writes use the path verbatim, so the basename cannot diverge there")

    // Planning can only decline what it can predict. The path a task actually writes comes from
    // FileCommitProtocol.newTaskTempFile, which a custom commit protocol owns, so the same check
    // runs again at execution time - as a hard failure, because by then the only alternative is
    // committing successfully with the data somewhere else.
    NativeWriteUtils.checkNativeWriteDestination(
      "hdfs://ns/out/_temporary/0/attempt_1_m_0_0/part-00000-abc-c000.snappy.parquet")
    NativeWriteUtils.checkNativeWriteDestination("file:/tmp/out/part?x-00000.parquet")
    intercept[UnsupportedOperationException] {
      NativeWriteUtils.checkNativeWriteDestination(
        "hdfs://ns/out/_temporary/0/attempt_1_m_0_0/part?x-00000-abc-c000.snappy.parquet")
    }

    // The two guards have to agree exactly. Planning admitting something the task guard then
    // rejects is not a safe direction to be wrong in: the write has already been accepted, so
    // the job aborts at execution time instead of quietly falling back to Spark's writer. Check
    // that on the name `HadoopMapReduceCommitProtocol.getFilename` actually builds.
    def committedPath(basename: String): String =
      s"$plainHdfs/_temporary/0/_temporary/attempt_202609091700_0001_m_000000_0/" +
        s"$basename-00000-a1b2c3d4-e5f6-c000.snappy.parquet"
    (declinedBasenames ++ acceptedBasenames).foreach { basename =>
      val declinedAtPlanning =
        NativeWriteUtils.escapedHdfsDestination(plainHdfs, basename).isDefined
      val rejectedAtRuntime =
        try {
          NativeWriteUtils.checkNativeWriteDestination(committedPath(basename))
          false
        } catch {
          case _: UnsupportedOperationException => true
        }
      assert(
        declinedAtPlanning == rejectedAtRuntime,
        s"basename '$basename': declined at planning = $declinedAtPlanning, but the task guard " +
          s"on ${committedPath(basename)} says $rejectedAtRuntime")
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Commit-protocol checks run on both writers. Tests requiring the surrounding Spark write
  // command are gated to Spark 4.0+, where Comet replaces only WriteFilesExec.
  // ---------------------------------------------------------------------------------------------

  test("write creates a _SUCCESS marker") {
    // https://github.com/apache/datafusion-comet/issues/2985 - the marker comes from
    // HadoopMapReduceCommitProtocol.commitJob on both native writer paths.
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath
      withTempPath { srcDir =>
        val df = materializeAsCometSource(
          (1 to 100).map(i => (i, s"n_$i")).toDF("id", "name"),
          new File(srcDir, "src.parquet").getAbsolutePath)
        withNativeWriter {
          val plan = captureWritePlan(p => df.write.parquet(p), outputPath)
          assertHasCometNativeWriteExec(plan)
        }
      }
      assert(
        new File(outputPath, "_SUCCESS").exists(),
        s"Expected a _SUCCESS marker in $outputPath, found: " +
          new File(outputPath).list().mkString(", "))
    }
  }

  test("written file names follow Spark's naming convention") {
    // The file name comes from FileCommitProtocol.newTaskTempFile and must be used verbatim:
    // part-<partition>-<uuid>-c<counter>.<codec>.parquet. Committers that track individual files
    // and tools that parse these names depend on it.
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath
      withTempPath { srcDir =>
        val df = materializeAsCometSource(
          (1 to 100).map(i => (i, s"n_$i")).toDF("id", "name"),
          new File(srcDir, "src.parquet").getAbsolutePath)
        withNativeWriter {
          withSQLConf(SQLConf.PARQUET_COMPRESSION.key -> "snappy") {
            val plan = captureWritePlan(p => df.write.parquet(p), outputPath)
            assertHasCometNativeWriteExec(plan)
          }
        }
      }

      val partFiles = listPartFileNames(outputPath)
      assert(partFiles.nonEmpty, s"No part files written to $outputPath")
      val namePattern = """part-\d{5}-[0-9a-f\-]{36}-c\d{3}\.snappy\.parquet""".r
      partFiles.foreach { name =>
        assert(
          namePattern.pattern.matcher(name).matches(),
          s"File name '$name' does not match Spark's part-file naming convention")
      }
    }
  }

  test("local output basenames match Spark's version-specific commit protocol") {
    // Spark 4.0+ honors the basename, including literal '%' on local storage where the path
    // reaches the native writer verbatim. Spark 3.x ignores the option and always uses "part".
    Seq("out", "part%foo").foreach { basename =>
      withTempPath { dir =>
        val outputPath = new File(dir, "output.parquet").getAbsolutePath
        withTempPath { srcDir =>
          val df = materializeAsCometSource(
            (1 to 100).map(i => (i, s"n_$i")).toDF("id", "name"),
            new File(srcDir, "src.parquet").getAbsolutePath)
          withNativeWriter {
            val plan = captureWritePlan(
              p => df.write.option(NativeWriteUtils.BASE_OUTPUT_NAME, basename).parquet(p),
              outputPath)
            assertHasCometNativeWriteExec(plan)
          }
          val written =
            new File(outputPath).listFiles().map(_.getName).filter(_.endsWith(".parquet"))
          val expectedBasename = if (isSpark40Plus) basename else "part"
          assert(
            written.nonEmpty && written.forall(_.startsWith(s"$expectedBasename-")),
            s"expected every data file to be named '$expectedBasename-...', found: " +
              written.mkString(", "))
          checkAnswer(spark.read.parquet(outputPath), df)
        }
      }
    }
  }

  test("INSERT INTO ... SELECT is visible to subsequent reads") {
    // https://github.com/apache/datafusion-comet/issues/3521 - reads returned no rows because the
    // bespoke write path never refreshed the catalog cache. On Spark 4.0+ Spark's command does
    // that itself; on 3.x CometNativeWriteExec repeats it after the job commits.
    withTable("comet_write_target", "comet_write_source") {
      withNativeWriter {
        sql("CREATE TABLE comet_write_source(id bigint, name string) USING parquet")
        sql("CREATE TABLE comet_write_target(id bigint, name string) USING parquet")
      }
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        sql("INSERT INTO comet_write_source VALUES (1, 'a'), (2, 'b')")
      }
      withNativeWriter {
        // Assert the write itself went native: a fallback to Spark's writer would make the
        // read-back pass for the wrong reason.
        assertHasCometNativeWriteExec(
          captureWritePlan(
            sql("INSERT INTO comet_write_target SELECT id, name FROM comet_write_source")))
      }
      checkAnswer(spark.table("comet_write_target"), Row(1L, "a") :: Row(2L, "b") :: Nil)
    }
  }

  test("a native overwrite of a cached path recaches the data") {
    withTempPath { dir =>
      val target = new File(dir, "target").getAbsolutePath
      val source = new File(dir, "source").getAbsolutePath
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        spark.range(0, 5).write.parquet(target)
        spark.range(100, 103).write.parquet(source)
      }
      val cached = spark.read.parquet(target).cache()
      try {
        assert(cached.count() == 5)
        withNativeWriter {
          assertHasCometNativeWriteExec(
            captureWritePlan(
              spark.read.parquet(source).write.mode(SaveMode.Overwrite).parquet(target)))
        }
        // Spark recaches every cached plan that reads the output path once the write commits.
        checkAnswer(cached, (100L until 103L).map(Row(_)))
      } finally {
        cached.unpersist()
      }
    }
  }

  test("a native write rejects case-insensitively duplicate column names") {
    withTempPath { dir =>
      val source = new File(dir, "source").getAbsolutePath
      val target = new File(dir, "target")
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        spark.range(3).selectExpr("id AS a", "id AS b").write.parquet(source)
      }
      withNativeWriter {
        val (plan, e) = captureFailedWritePlan(
          spark.read
            .parquet(source)
            .selectExpr("a", "b AS A")
            .write
            .mode(SaveMode.Overwrite)
            .parquet(target.getAbsolutePath))
        // Spark's own writer rejects these columns too, so a fallback would also pass the checks
        // below without exercising the native writer's check.
        assertHasCometNativeWriteExec(plan)
        assert(e.isInstanceOf[AnalysisException], e)
        assert(e.getMessage.contains("COLUMN_ALREADY_EXISTS"), e.getMessage)
      }
      assert(!target.exists(), "nothing may be written when the columns are rejected")
    }
  }

  test("a native INSERT into a cached table recaches the table") {
    withTable("comet_write_target", "comet_write_source") {
      sql("CREATE TABLE comet_write_source(id bigint) USING parquet")
      sql("CREATE TABLE comet_write_target(id bigint) USING parquet")
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        sql("INSERT INTO comet_write_source VALUES (1), (2)")
        sql("INSERT INTO comet_write_target VALUES (0)")
      }
      sql("CACHE TABLE comet_write_target")
      try {
        checkAnswer(spark.table("comet_write_target"), Row(0L))
        withNativeWriter {
          assertHasCometNativeWriteExec(
            captureWritePlan(
              sql("INSERT INTO comet_write_target SELECT id FROM comet_write_source")))
        }
        checkAnswer(spark.table("comet_write_target"), Seq(Row(0L), Row(1L), Row(2L)))
      } finally {
        sql("UNCACHE TABLE IF EXISTS comet_write_target")
      }
    }
  }

  for {
    autoUpdate <- Seq(true, false)
    overwrite <- Seq(false, true)
  } {
    val insert = if (overwrite) "INSERT OVERWRITE" else "INSERT INTO"
    test(s"native $insert maintains table stats with size autoUpdate=$autoUpdate") {
      withTable("comet_write_target", "comet_write_source") {
        withSQLConf(SQLConf.AUTO_SIZE_UPDATE_ENABLED.key -> autoUpdate.toString) {
          sql("CREATE TABLE comet_write_source(id bigint) USING parquet")
          sql("CREATE TABLE comet_write_target(id bigint) USING parquet")
          withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
            sql("INSERT INTO comet_write_source SELECT id FROM range(100)")
            sql("INSERT INTO comet_write_target VALUES (0)")
          }
          sql("ANALYZE TABLE comet_write_target COMPUTE STATISTICS NOSCAN")
          val target = TableIdentifier("comet_write_target")
          val catalog = spark.sessionState.catalog
          val statsBefore = catalog.getTableMetadata(target).stats
          assert(statsBefore.isDefined)

          withNativeWriter {
            assertHasCometNativeWriteExec(
              captureWritePlan(
                sql(s"$insert comet_write_target SELECT id FROM comet_write_source")))
          }

          // Mirrors CommandUtils.updateTableStats, which Spark runs after the write commits.
          val statsAfter = catalog.getTableMetadata(target).stats
          if (autoUpdate) {
            val location = new Path(catalog.getTableMetadata(target).location)
            val fs = location.getFileSystem(spark.sessionState.newHadoopConf())
            val dataSize = fs
              .listStatus(location)
              .filterNot(f =>
                f.getPath.getName.startsWith("_") || f.getPath.getName.startsWith("."))
              .map(_.getLen)
              .sum
            assert(statsAfter.map(_.sizeInBytes) == Some(BigInt(dataSize)))
            assert(statsAfter != statsBefore)
          } else {
            assert(statsAfter.isEmpty, s"stale stats were left in place: $statsAfter")
          }
        }
      }
    }
  }

  test("dynamic partition overwrite falls back to Spark") {
    // A dynamic overwrite is a partitioned write, which both native writers decline - but the
    // consequence of getting it wrong is silent data loss across untouched partitions, so assert
    // the fallback and the semantics explicitly rather than relying on the partitioning check.
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath
      val original = Seq((1, "a"), (2, "b")).toDF("id", "part")
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        original.write.partitionBy("part").parquet(outputPath)
      }

      withNativeWriter {
        withSQLConf(SQLConf.PARTITION_OVERWRITE_MODE.key -> "DYNAMIC") {
          val replacement = Seq((3, "b")).toDF("id", "part")
          val plan = captureWritePlan(
            p => replacement.write.mode(SaveMode.Overwrite).partitionBy("part").parquet(p),
            outputPath)
          assertNoCometNativeWriteExec(plan)
        }
      }

      // part=a is untouched, part=b is replaced: the defining property of a dynamic overwrite.
      checkAnswer(spark.read.parquet(outputPath), Row(1, "a") :: Row(3, "b") :: Nil)
    }
  }

  test("write with maxRecordsPerFile falls back to Spark") {
    assume(isSpark40Plus, "Requires the WriteFilesExec seam")
    // Spark's SingleDirectoryDataWriter rolls a new file every maxRecordsPerFile rows, bumping the
    // -c<counter> suffix. Comet asks the commit protocol for one file per task, so it must decline
    // rather than quietly produce a different file layout.
    Seq(
      "spark.sql.files.maxRecordsPerFile" -> ((df: DataFrame, p: String) => df.write.parquet(p)),
      // The write option takes precedence over the conf in FileFormatWriter, so it must be
      // honored here too - with the conf left at its default of 0.
      "maxRecordsPerFile-option" -> ((df: DataFrame, p: String) =>
        df.write.option("maxRecordsPerFile", "10").parquet(p))).foreach { case (label, write) =>
      withTempPath { dir =>
        val outputPath = new File(dir, "output.parquet").getAbsolutePath
        val sourcePath = new File(dir, "source.parquet").getAbsolutePath
        withNativeWriter {
          val df = materializeAsCometSource(
            (1 to 100).map(i => (i, s"str_$i")).toDF("id", "name").repartition(1),
            sourcePath)
          val confs =
            if (label == "spark.sql.files.maxRecordsPerFile") Seq(label -> "10") else Seq.empty
          withSQLConf(confs: _*) {
            val plan = captureWritePlan(p => write(df, p), outputPath)
            assertNoCometNativeWriteExec(plan)
          }
          checkAnswer(spark.read.parquet(outputPath), df)
        }
        // Spark's writer rolled the 100 rows of the single partition into 10 files of 10 rows.
        assert(
          listPartFileNames(outputPath).size == 10,
          s"$label: expected 10 rolled part files, got ${listPartFileNames(outputPath)}")
      }
    }
  }

  test("empty input still writes a schema-only file (SPARK-23271)") {
    // An empty input must still leave a schema behind for downstream readers: `spark.read.parquet`
    // of the output must see the write's schema, not fail. Comet reaches this in two ways - if the
    // native child has one partition producing no batches, the partition-0 branch of the write
    // task writes a metadata-only file; if it produces zero partitions, the writer swaps in a
    // dummy single-partition RDD to get to the same branch. Both CometWriteFilesExec (Spark 4.0+)
    // and CometNativeWriteExec (Spark 3.x) do this. This test exercises the first; the
    // zero-partition swap is covered by the empty-directory test below and, on Spark 4.0+,
    // by CometEmptyRelationParquetWriterSuite.
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath
      val sourcePath = new File(dir, "source.parquet").getAbsolutePath
      withNativeWriter {
        val empty = materializeAsCometSource(
          (1 to 100).map(i => (i, s"str_$i")).toDF("id", "name"),
          sourcePath).where("id < 0")
        val plan = captureWritePlan(p => empty.write.parquet(p), outputPath)
        assertHasCometNativeWriteExec(plan)

        val partFiles = listPartFileNames(outputPath)
        assert(partFiles.size == 1, s"Expected exactly one schema-only part file, got $partFiles")
        // Reading without an explicit schema is the point: the file must carry it.
        val readBack = spark.read.parquet(outputPath)
        assert(readBack.count() == 0L)
        assert(readBack.schema.map(_.name) == Seq("id", "name"))
      }
    }
  }

  test("a zero-partition native scan writes a schema-only file (#5303)") {
    withTempPath { dir =>
      val source = new File(dir, "empty-source")
      assert(source.mkdirs())
      val output = new File(dir, "output")
      withNativeWriter {
        val empty = spark.read.schema("id INT, name STRING").parquet(source.getAbsolutePath)
        val scans = collect(empty.queryExecution.executedPlan) { case scan: CometNativeScanExec =>
          scan
        }
        assert(scans.size == 1, empty.queryExecution.executedPlan.toString)
        assert(scans.head.executeColumnar().getNumPartitions == 0)

        val plan = captureWritePlan(p => empty.write.parquet(p), output.getAbsolutePath)
        assertHasCometNativeWriteExec(plan)
        assert(new File(output, "_SUCCESS").isFile)
        assert(listPartFileNames(output.getAbsolutePath).size == 1)
        assert(!new File(output, "_temporary").exists())
        val readBack = spark.read.parquet(output.getAbsolutePath)
        assert(readBack.schema == empty.schema)
        assert(readBack.collect().isEmpty)
      }
    }
  }

  test("INSERT INTO ... SELECT writes the target table's column names") {
    assume(isSpark40Plus, "Requires the WriteFilesExec seam")
    // https://github.com/apache/datafusion-comet/issues/3426, which is Spark's own
    // `INSERT INTO TABLE - complex type but different names` (sql/core InsertSuite) with a
    // top-level rename added. On the Spark 3.x writer this returns no rows at all (#3521), so
    // the scenario is a regression test for the whole design rather than for one line: Comet
    // takes the schema from `WriteJobDescription.dataColumns`, but Spark's
    // `castAndRenameQueryOutput` has already aliased the query's output to the target's names
    // and cast the struct to the target's nested names, so reading the child's output instead
    // would produce the same file today. `dataColumns` is still the right source - it is what
    // Spark guarantees, and it is the only one that stays correct once partitioned writes are
    // supported, since those exclude the partition columns from the data schema.
    withTempPath { dir =>
      val targetPath = new File(dir, "target").getAbsolutePath
      withTable("comet_rename_target", "comet_rename_source") {
        withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
          sql(
            "CREATE TABLE comet_rename_source(id bigint, s struct<a: string, b: string>) " +
              "USING parquet")
          sql(
            "CREATE TABLE comet_rename_target(total bigint, p struct<c: string, d: string>) " +
              s"USING parquet LOCATION '$targetPath'")
          sql("INSERT INTO comet_rename_source SELECT 1, named_struct('a', 'x', 'b', 'y')")
        }

        withNativeWriter {
          assertHasCometNativeWriteExec(
            captureWritePlan(
              sql("INSERT INTO comet_rename_target SELECT id + 1, s FROM comet_rename_source")))
        }

        // Read the names out of the file itself: the catalog would report the target's schema
        // whatever the file said, which is exactly how this went unnoticed.
        assertParquetSchemas(targetPath) { schema =>
          assert(
            schema.getFields.asScala.map(_.getName) == Seq("total", "p"),
            s"Expected the target table's column names in the written file, got $schema")
          val nested = schema.getFields.asScala.last.asGroupType()
          assert(
            nested.getFields.asScala.map(_.getName) == Seq("c", "d"),
            s"Expected the target table's nested field names in the written file, got $schema")
        }
        checkAnswer(spark.table("comet_rename_target"), Row(2L, Row("x", "y")) :: Nil)
      }
    }
  }

  private def withInsertWriter(nativeWriter: Boolean)(f: => Unit): Unit =
    if (nativeWriter) withNativeWriter(f) else f

  private def assertCometInsert(plan: SparkPlan, nativeWriter: Boolean): Unit =
    if (nativeWriter) {
      assertHasCometNativeWriteExec(plan)
    } else {
      assert(plan.exists(_.isInstanceOf[CometProjectExec]), plan.treeString)
    }

  private def withNarrowingTables(sourceType: String, targetType: String, values: Seq[String])(
      f: => Unit): Unit =
    withTable("comet_narrow_source", "comet_narrow_target") {
      sql(s"CREATE TABLE comet_narrow_source(c $sourceType) USING parquet")
      sql(s"CREATE TABLE comet_narrow_target(c $targetType) USING parquet")
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        sql(s"INSERT INTO comet_narrow_source VALUES ${values.map(v => s"($v)").mkString(", ")}")
      }
      withClue(s"$sourceType -> $targetType: ")(f)
    }

  private def narrowingInsert(select: String): String =
    s"INSERT INTO comet_narrow_target SELECT $select FROM comet_narrow_source"

  /** Runs `select` into the target in Spark, and returns its error. */
  private def sparkInsertError(select: String): SparkThrowable with Throwable = {
    var error: SparkThrowable with Throwable = null
    withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
      error = structuredError(intercept[Exception](sql(narrowingInsert(select))), "Spark")
    }
    error
  }

  /**
   * Runs `select` into the target in Comet, and returns its error. The check runs natively, or
   * through the JVM codegen dispatcher when `dispatched`, as inside the lambda of the `transform`
   * that narrows array elements and map keys and values.
   */
  private def cometInsertError(
      select: String,
      nativeWriter: Boolean,
      dispatched: Boolean = false,
      extraDispatched: Seq[String] = Nil,
      aggregate: Boolean = false): SparkThrowable with Throwable = {
    var error: SparkThrowable with Throwable = null
    withInsertWriter(nativeWriter) {
      val (plan, e) = captureFailedWritePlan(sql(narrowingInsert(select)))
      if (aggregate) {
        assert(
          plan.exists {
            case agg: CometHashAggregateExec => agg.modes.contains(Final)
            case _ => false
          },
          plan.treeString)
        if (nativeWriter) {
          assertHasCometNativeWriteExec(plan)
        }
      } else {
        assertCometInsert(plan, nativeWriter)
      }
      val check = Seq("checkoverflowintableinsert")
      if (dispatched) {
        assertExpressionImpl(plan, native = Nil, dispatched = check ++ extraDispatched)
      } else {
        assertExpressionImpl(plan, native = check, dispatched = extraDispatched)
      }
      error = structuredError(e, "Comet")
    }
    error
  }

  private def assertSameError(
      actual: SparkThrowable with Throwable,
      expected: SparkThrowable with Throwable): Unit = {
    assertSameErrorClass(actual, expected)
    assert(actual.getMessage == expected.getMessage)
  }

  /** Runs `select` into the target in Spark and in Comet, and returns Spark's error. */
  private def assertInsertFailsAsSpark(
      select: String,
      nativeWriter: Boolean,
      dispatched: Boolean = false,
      extraDispatched: Seq[String] = Nil,
      aggregate: Boolean = false): SparkThrowable with Throwable = {
    val expected = sparkInsertError(select)
    assertSameError(
      cometInsertError(select, nativeWriter, dispatched, extraDispatched, aggregate),
      expected)
    expected
  }

  for (nativeWriter <- Seq(false, true)) {
    test(s"a narrowing INSERT stays in Comet (native writer: $nativeWriter)") {
      val inserts = Seq(
        ("bigint", "int", Seq("1", "NULL", "2147483647", "-2147483648")),
        ("int", "tinyint", Seq("127", "-128")),
        ("bigint", "smallint", Seq("32767", "-32768")),
        ("double", "bigint", Seq("1.5", "-2.9", "NULL")),
        ("decimal(20,2)", "decimal(10,2)", Seq("1.25", "-99999999.99", "NULL")),
        ("decimal(20,2)", "int", Seq("1.99", "-7.5")),
        ("struct<x: bigint>", "struct<x: int>", Seq("named_struct('x', 1)", "NULL")),
        ("array<bigint>", "array<int>", Seq("array(1, NULL, -2)", "NULL")),
        ("map<bigint, bigint>", "map<int, int>", Seq("map(1, 2147483647)", "NULL")))
      inserts.foreach { case (sourceType, targetType, values) =>
        withNarrowingTables(sourceType, targetType, values) {
          withTable("comet_narrow_expected") {
            sql(s"CREATE TABLE comet_narrow_expected(c $targetType) USING parquet")
            withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
              sql("INSERT INTO comet_narrow_expected SELECT c FROM comet_narrow_source")
            }
            withInsertWriter(nativeWriter) {
              val plan = captureWritePlan(
                sql("INSERT INTO comet_narrow_target SELECT c FROM comet_narrow_source"))
              assertCometInsert(plan, nativeWriter)
            }
            checkAnswer(spark.table("comet_narrow_target"), spark.table("comet_narrow_expected"))
          }
        }
      }
    }

    test(
      s"a narrowing INSERT that overflows fails as Spark does (native writer: $nativeWriter)") {
      val overflows = Seq(
        ("bigint", "int", "3000000000"),
        ("bigint", "int", "-2147483649"),
        ("int", "tinyint", "128"),
        ("bigint", "smallint", "-32769"),
        ("double", "int", "double('NaN')"),
        ("double", "bigint", "double('Infinity')"),
        ("double", "bigint", "1e20"),
        ("double", "decimal(10,2)", "1e12"),
        ("decimal(20,2)", "decimal(10,2)", "123456789012.34"),
        ("decimal(20,2)", "int", "3000000000.5"),
        ("struct<x: bigint>", "struct<x: int>", "named_struct('x', 3000000000)"),
        ("array<bigint>", "array<int>", "array(1, 3000000000)"),
        ("map<bigint, bigint>", "map<int, int>", "map(3000000000, 1)"),
        ("map<bigint, bigint>", "map<int, int>", "map(1, 3000000000)"))
      overflows.foreach { case (sourceType, targetType, value) =>
        withNarrowingTables(sourceType, targetType, Seq(value)) {
          val inLambda = sourceType.startsWith("array") || sourceType.startsWith("map")
          val error = assertInsertFailsAsSpark("c", nativeWriter, dispatched = inLambda)
          assert(error.getErrorClass == "CAST_OVERFLOW_IN_TABLE_INSERT", error)
        }
      }

      // Spark reports any arithmetic error under the cast as an overflow of the column.
      withNarrowingTables("bigint", "int", Seq("1")) {
        withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
          val error = assertInsertFailsAsSpark("c div 0", nativeWriter)
          assert(error.getErrorClass == "CAST_OVERFLOW_IN_TABLE_INSERT", error)
        }
      }

      // Other errors under the cast keep their class and query context.
      withNarrowingTables("string", "int", Seq("'abc'")) {
        withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
          val error = assertInsertFailsAsSpark("CAST(c AS BIGINT)", nativeWriter)
          assert(error.getErrorClass == "CAST_INVALID_INPUT", error)
          assert(error.getQueryContext.nonEmpty, error)
        }
      }
    }

    test(
      s"a narrowing INSERT with a shared cast fails as Spark does (native writer: $nativeWriter)") {
      // Spark's generated code evaluates the cast that both columns share before the checks, so
      // it reports the cast's own error. Without subexpression elimination, or without generated
      // code, where the shared cast is evaluated inside the first check, it reports the column.
      val noCodegen = CodegenObjectFactoryMode.NO_CODEGEN.toString
      val cases = Seq(
        Seq.empty[(String, String)] -> "CAST_OVERFLOW",
        Seq(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false") -> "CAST_OVERFLOW",
        Seq(SQLConf.SUBEXPRESSION_ELIMINATION_ENABLED.key -> "false") ->
          "CAST_OVERFLOW_IN_TABLE_INSERT",
        Seq(SQLConf.CODEGEN_FACTORY_MODE.key -> noCodegen) -> "CAST_OVERFLOW_IN_TABLE_INSERT")
      cases.foreach { case (confs, errorClass) =>
        withNarrowingTables("bigint", "int, d int", Seq("3000000000")) {
          withSQLConf(confs: _*) {
            val error = assertInsertFailsAsSpark("c, c", nativeWriter)
            assert(error.getErrorClass == errorClass, s"$confs: $error")
          }
        }
      }
    }

    test(
      s"a narrowing INSERT with a shared aggregate result cast fails as Spark does (native writer: $nativeWriter)") {
      withNarrowingTables("bigint", "int, d int", Seq("3000000000")) {
        val error = assertInsertFailsAsSpark("sum(c), sum(c)", nativeWriter, aggregate = true)
        assert(error.getErrorClass == "CAST_OVERFLOW_IN_TABLE_INSERT", error)
      }
    }

    test(
      "a narrowing INSERT that shares an expression below the cast differs from Spark " +
        s"(native writer: $nativeWriter)") {
      // Spark evaluates the shared `c div 0` before the checks and reports DIVIDE_BY_ZERO. Comet
      // wraps both casts, so it reports what Spark does without subexpression elimination.
      withNarrowingTables("bigint", "int, d smallint", Seq("1")) {
        withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
          val shared = sparkInsertError("c div 0, c div 0")
          assert(shared.getErrorClass == "DIVIDE_BY_ZERO", shared)
          var expected: SparkThrowable with Throwable = null
          withSQLConf(SQLConf.SUBEXPRESSION_ELIMINATION_ENABLED.key -> "false") {
            expected = sparkInsertError("c div 0, c div 0")
          }
          assert(expected.getErrorClass == "CAST_OVERFLOW_IN_TABLE_INSERT", expected)
          assertSameError(cometInsertError("c div 0, c div 0", nativeWriter), expected)
        }
      }
    }

    test(
      s"a narrowing INSERT with a rewritten cast keeps its error (native writer: $nativeWriter)") {
      // SPARK-42286: Spark rethrows the child's error as it is when the optimizer has replaced the
      // cast under CheckOverflowInTableInsert, here by pushing it into the CASE WHEN branches.
      val inserts = Seq(
        "tinyint" -> ("0 - (CASE WHEN c = 1.2345678901234567E19D THEN 1.2345678901234567E19D " +
          "ELSE c END)"),
        "decimal(9,0)" -> "0 - (CASE WHEN c = 1 THEN 1 ELSE c END)")
      inserts.foreach { case (targetType, select) =>
        withNarrowingTables("double", targetType, Seq("1.2345678901234567E19D")) {
          val error = assertInsertFailsAsSpark(select, nativeWriter)
          assert(error.getErrorClass != "CAST_OVERFLOW_IN_TABLE_INSERT", error)
        }
      }
    }
  }

  test("a narrowing INSERT of an overflowing literal fails as Spark does") {
    withNarrowingTables("bigint", "int", Seq("1")) {
      withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> ConstantFolding.ruleName) {
        val error = assertInsertFailsAsSpark(
          "3000000000L",
          nativeWriter = false,
          extraDispatched = Seq("cast"))
        assert(error.getErrorClass == "CAST_OVERFLOW_IN_TABLE_INSERT", error)
      }
    }
  }

  test("an empty partition writes no file and still commits") {
    // The write task's `partitionId != 0 && !batches.hasNext` branch must skip newTaskTempFile
    // altogether and still commit the task, matching FileFormatWriter's EmptyDirectoryDataWriter.
    // Hash-partitioning into eight and keeping a single id leaves at most one partition with
    // rows, so at most two files can appear: that one, plus partition 0's schema-only file when
    // the row did not land there.
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath
      val sourcePath = new File(dir, "source.parquet").getAbsolutePath
      withNativeWriter {
        // AQE would coalesce the eight partitions back down to one on data this small, which
        // would remove the empty partitions the test is about.
        withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
          val df = materializeAsCometSource(
            (1 to 100).map(i => (i, s"str_$i")).toDF("id", "name"),
            sourcePath)
            .repartition(8, col("id"))
            .where("id = 7")

          val plan = captureWritePlan(p => df.write.parquet(p), outputPath)
          assertHasCometNativeWriteExec(plan)

          val partFiles = listPartFileNames(outputPath)
          assert(partFiles.nonEmpty, "The partition holding the row must have written a file")
          assert(
            partFiles.size <= 2,
            s"Empty partitions must not write files, but got ${partFiles.size}: $partFiles")
          checkAnswer(spark.read.parquet(outputPath), Row(7, "str_7") :: Nil)
        }
      }
    }
  }

  test("write statistics trackers receive row contents across batches") {
    val schema = StructType(
      Seq(
        StructField("id", LongType),
        StructField("text", StringType),
        StructField(
          "details",
          StructType(Seq(StructField("number", LongType), StructField("label", StringType)))),
        StructField("items", ArrayType(LongType))))
    val expected = Seq(
      Row(1L, "alpha", Row(11L, "first"), Seq(1L, null)),
      Row(null, null, null, null),
      Row(3L, "", Row(null, null), Seq.empty[Long]),
      Row(4L, "中文", Row(44L, "last"), Seq(4L, 5L)))
    val filePath = "/tmp/part-00000.parquet"
    val first = new RecordingStatsTracker
    val second = new RecordingStatsTracker
    val basic = new BasicWriteTaskStatsTracker(spark.sparkContext.hadoopConfiguration)

    val reportRows = CometWriteFilesExec.recordRows(Seq(first, basic, second), filePath, schema)
    expected.grouped(2).foreach { rows =>
      Using.resource(
        ColumnVectorUtils.toBatch(schema, MemoryMode.ON_HEAP, rows.iterator.asJava)) { batch =>
        reportRows(batch)
      }
    }

    val toScala = CatalystTypeConverters.createToScalaConverter(schema)
    Seq(first, second).foreach { tracker =>
      assert(
        tracker.rows.map { case (path, row) => (path, toScala(row)) }.toSeq ==
          expected.map(row => (filePath, row)))
    }
    assert(basic.getFinalStats(0L).asInstanceOf[BasicWriteTaskStats].numRows == expected.size)
  }

  test("write statistics trackers receive no callbacks for an empty batch") {
    val tracker = new RecordingStatsTracker
    val basic = new BasicWriteTaskStatsTracker(spark.sparkContext.hadoopConfiguration)
    Using.resource(new ColumnarBatch(Array.empty[ColumnVector], 0)) { batch =>
      CometWriteFilesExec.recordRows(
        Seq(basic, tracker),
        "/tmp/part-00000.parquet",
        StructType(Nil))(batch)
    }
    assert(tracker.rows.isEmpty)
    assert(basic.getFinalStats(0L).asInstanceOf[BasicWriteTaskStats].numRows == 0)
  }

  test("write statistics support InternalRow.anyNull") {
    val nullRows = ArrayBuffer.empty[Boolean]
    val tracker = new RecordingStatsTracker {
      override def newRow(filePath: String, row: InternalRow): Unit = {
        nullRows += row.anyNull
        super.newRow(filePath, row)
      }
    }
    val schema = StructType(Seq(StructField("id", LongType), StructField("value", StringType)))
    val rows = Seq(Row(1L, "one"), Row(2L, null), Row(null, "three"))
    Using.resource(ColumnVectorUtils.toBatch(schema, MemoryMode.ON_HEAP, rows.iterator.asJava)) {
      batch =>
        CometWriteFilesExec.recordRows(Seq(tracker), "/tmp/part-00000.parquet", schema)(batch)
    }
    assert(nullRows.toSeq == Seq(false, true, true))
  }

  test("write statistics skip row iteration for basic trackers and no trackers") {
    val basicTrackers =
      Seq.fill(2)(new BasicWriteTaskStatsTracker(spark.sparkContext.hadoopConfiguration))
    val batch = new ColumnarBatch(Array.empty[ColumnVector], 3) {
      override def rowIterator(): java.util.Iterator[InternalRow] =
        throw new AssertionError("Row iteration is unnecessary for basic trackers or no trackers")
    }
    Using.resource(batch) { batch =>
      CometWriteFilesExec.recordRows(Seq.empty, "/tmp/part-00000.parquet", StructType(Nil))(batch)
      CometWriteFilesExec.recordRows(basicTrackers, "/tmp/part-00000.parquet", StructType(Nil))(
        batch)
    }
    basicTrackers.foreach { tracker =>
      assert(tracker.getFinalStats(0L).asInstanceOf[BasicWriteTaskStats].numRows == 3)
    }
  }

  test("write statistics reject physical type drift before reading rows") {
    val tracker = new RecordingStatsTracker
    val schema = StructType(Seq(StructField("id", LongType)))
    val reportRows = CometWriteFilesExec.recordRows(Seq(tracker), "/tmp/part.parquet", schema)
    val actualSchema = StructType(Seq(StructField("id", IntegerType)))
    Using.resource(
      ColumnVectorUtils.toBatch(actualSchema, MemoryMode.ON_HEAP, Seq(Row(1)).iterator.asJava)) {
      batch =>
        val failure = intercept[UnsupportedOperationException](reportRows(batch))
        assert(failure.getMessage.contains("types differ from the write schema"))
        assert(tracker.rows.isEmpty)
        // The count-only path leaves conversion to native ScanExec as before.
        val basic = new BasicWriteTaskStatsTracker(spark.sparkContext.hadoopConfiguration)
        CometWriteFilesExec.recordRows(Seq(basic), "/tmp/part.parquet", schema)(batch)
        assert(basic.getFinalStats(0L).asInstanceOf[BasicWriteTaskStats].numRows == 1)
    }
  }

  test("write statistics allow nested field renames and different nullability") {
    val tracker = new RecordingStatsTracker
    val actualSchema = StructType(
      Seq(
        StructField(
          "original",
          StructType(Seq(StructField("old_name", LongType, nullable = true))),
          nullable = true)))
    val schema = StructType(
      Seq(
        StructField(
          "renamed",
          StructType(Seq(StructField("new_name", LongType, nullable = false))),
          nullable = false)))
    Using.resource(
      ColumnVectorUtils
        .toBatch(actualSchema, MemoryMode.ON_HEAP, Seq(Row(Row(7L))).iterator.asJava)) { batch =>
      CometWriteFilesExec.recordRows(Seq(tracker), "/tmp/part.parquet", schema)(batch)
    }
    assert(tracker.rows.head._2.getStruct(0, 1).getLong(0) == 7L)
  }

  test("write statistics supply row contents to BasicWriteTaskStatsTracker subclasses") {
    val recording = new RecordingStatsTracker
    val tracker = new BasicWriteTaskStatsTracker(spark.sparkContext.hadoopConfiguration) {
      override def newRow(filePath: String, row: InternalRow): Unit = {
        super.newRow(filePath, row)
        recording.newRow(filePath, row)
      }
    }
    val schema = StructType(Seq(StructField("id", LongType)))
    val rows = Seq(Row(7L), Row(11L))
    val filePath = "/tmp/part-00001.parquet"
    Using.resource(ColumnVectorUtils.toBatch(schema, MemoryMode.ON_HEAP, rows.iterator.asJava)) {
      batch => CometWriteFilesExec.recordRows(Seq(tracker), filePath, schema)(batch)
    }
    assert(
      recording.rows.map { case (path, row) => (path, row.getLong(0)) }.toSeq ==
        Seq((filePath, 7L), (filePath, 11L)))
    assert(tracker.getFinalStats(0L).asInstanceOf[BasicWriteTaskStats].numRows == 2)
  }

  test("write statistics propagate tracker failures") {
    val failure = new IOException("injected row statistics failure")
    val tracker = new RecordingStatsTracker {
      override def newRow(filePath: String, row: InternalRow): Unit = {
        super.newRow(filePath, row)
        if (row.getLong(0) == 2L) throw failure
      }
    }
    val schema = StructType(Seq(StructField("id", LongType)))
    val rows = Seq(Row(1L), Row(2L), Row(3L))
    Using.resource(ColumnVectorUtils.toBatch(schema, MemoryMode.ON_HEAP, rows.iterator.asJava)) {
      batch =>
        val thrown = intercept[IOException] {
          CometWriteFilesExec.recordRows(Seq(tracker), "/tmp/part-00000.parquet", schema)(batch)
        }
        assert(thrown eq failure)
    }
    assert(tracker.rows.map(_._2.getLong(0)).toSeq == Seq(1L, 2L))
  }

  Seq(None, Some(0), Some(16)).foreach { failAfterRows =>
    test(s"write statistics through native writer (fail after rows: $failAfterRows)") {
      assume(isSpark40Plus, "Requires the WriteFilesExec seam")
      withTempPath { dir =>
        withNativeWriter {
          withSQLConf(
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
            CometConf.COMET_BATCH_SIZE.key -> "16") {
            val expected = (0L until 64L).map { i =>
              (i, if (i % 3 == 0) None else Some(s"value_$i"))
            }
            val df = materializeAsCometSource(
              expected.toDF("id", "value").repartition(1),
              new File(dir, "source").getAbsolutePath)
            val outputPath = new File(dir, "output").getAbsolutePath
            // Exercise failures during initial batch prefetch and after native code has
            // consumed a batch, where the exception comes from an Arrow-stream callback.
            val tracker = new NativeWriteRowStatsTracker(failAfterRows.getOrElse(Int.MaxValue))
            FailingCommitProtocol.reset()
            try {
              def write(): Unit = writeWithRowStatsTracker(
                df,
                new File(dir, "template").getAbsolutePath,
                outputPath,
                tracker,
                new FailingCommitProtocol(UUID.randomUUID().toString, outputPath, false))

              if (failAfterRows.isDefined) {
                val failure = intercept[Exception](write())
                // Arrow's C stream can wrap the callback exception; its message must survive.
                assert(
                  causeChain(failure).exists(e =>
                    Option(e.getMessage).exists(
                      _.contains(NativeWriteRowStatsTracker.failureMessage))))
                assert(FailingCommitProtocol.abortTaskCalled)
                assert(tracker.taskStats.isEmpty)
                assert(listPartFileNames(outputPath).isEmpty)
                assert(!new File(outputPath, "_temporary").exists())
              } else {
                write()
                assert(tracker.taskStats.flatMap(_.rows).sortBy(_._1) == expected)
                assert(tracker.taskStats.nonEmpty)
                assert(tracker.taskStats.forall(_.fileClosed))
                assert(tracker.taskStats.forall(_.filePath.endsWith(".parquet")))
                assert(!FailingCommitProtocol.abortTaskCalled)
                checkAnswer(spark.read.parquet(outputPath), df)
              }
            } finally {
              FailingCommitProtocol.reset()
            }
          }
        }
      }
    }
  }

  test("write statistics preserve copied native nested and decimal rows") {
    assume(isSpark40Plus, "Requires the WriteFilesExec seam")
    withTempPath { dir =>
      withNativeWriter {
        withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          CometConf.COMET_BATCH_SIZE.key -> "16") {
          val input = spark
            .range(65)
            .coalesce(1)
            .selectExpr(
              "id",
              "case when id % 7 = 0 then null else named_struct('label', 'repeat', " +
                "'items', array(id, cast(null as bigint))) end as nested",
              "cast(id * 10000000000000.1234 as decimal(24, 4)) as amount",
              "map('key', cast(id / 3.0 as decimal(20, 4))) as amounts",
              "cast('2020-01-02 03:04:05.123456' as timestamp) as ts",
              "cast('2020-01-02 03:04:05.123456' as timestamp_ntz) as local_ts")
          val sourcePath = new File(dir, "source").getAbsolutePath
          val df = materializeAsCometSource(input, sourcePath)
          val expected = readSparkRows(sourcePath)
          val outputPath = new File(dir, "output").getAbsolutePath
          val tracker = new NativeWriteCopyStatsTracker
          writeWithRowStatsTracker(
            df,
            new File(dir, "template").getAbsolutePath,
            outputPath,
            tracker,
            new SQLHadoopMapReduceCommitProtocol(UUID.randomUUID().toString, outputPath, false))

          // The task and all its Arrow batches are closed before copied rows reach the driver.
          val toScala = CatalystTypeConverters.createToScalaConverter(df.schema)
          val recorded = tracker.rows.map(row => toScala(row).asInstanceOf[Row]).toArray
          compareRows(df.schema, expected, recorded)
          compareRows(df.schema, expected, readSparkRows(outputPath))
        }
      }
    }
  }

  test("write statistics accept native interval subtype erasure") {
    assume(isSpark40Plus, "Requires the WriteFilesExec seam")
    withTempPath { dir =>
      withNativeWriter {
        withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          CometConf.COMET_BATCH_SIZE.key -> "16") {
          val df = materializeAsCometSource(
            spark.range(65).coalesce(1).toDF(),
            new File(dir, "source").getAbsolutePath)
            .selectExpr("id", "INTERVAL '1' HOUR AS elapsed")
          val outputPath = new File(dir, "output").getAbsolutePath
          val tracker = new NativeWriteCopyStatsTracker
          // The native vector reconstructs DAY TO SECOND while Catalyst retains HOUR.
          // Both use microseconds in getLong; the guard must accept this metadata difference.
          writeWithRowStatsTracker(
            df,
            new File(dir, "template").getAbsolutePath,
            outputPath,
            tracker,
            new SQLHadoopMapReduceCommitProtocol(UUID.randomUUID().toString, outputPath, false))
          assert(
            tracker.rows.map(row => (row.getLong(0), row.getLong(1))).sortBy(_._1) ==
              (0L until 65L).map(id => (id, 3600000000L)))
        }
      }
    }
  }

  test("a failing task aborts and cleans up its staging file") {
    // Both native writers must call committer.abortTask and rethrow. Injecting the
    // failure through the commit protocol rather than the data lets the write get as far as
    // creating a staging file, so the cleanup is actually observable.
    //
    // The second write at the end is a fresh write of the same data, not an automatic task retry
    // and not a speculative attempt: it only shows that the failed job left nothing behind that
    // would break the next one. Task-attempt isolation itself is Spark's `newTaskTempFile`, and
    // is still untested here.
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath
      val sourcePath = new File(dir, "source.parquet").getAbsolutePath
      withNativeWriter {
        val df = materializeAsCometSource(
          (1 to 100).map(i => (i, s"str_$i")).toDF("id", "name").repartition(1),
          sourcePath)

        FailingCommitProtocol.reset()
        try {
          withSQLConf(
            SQLConf.FILE_COMMIT_PROTOCOL_CLASS.key -> classOf[FailingCommitProtocol].getName) {
            FailingCommitProtocol.failOnCommitTask = true
            val e = intercept[Exception] {
              df.write.parquet(outputPath)
            }
            assert(
              causeChain(e).exists(_.getMessage == FailingCommitProtocol.message),
              s"Expected the injected failure to propagate, got: $e")
            assert(
              FailingCommitProtocol.abortTaskCalled,
              "CometWriteFilesExec must call committer.abortTask when the task fails")
          }
        } finally {
          FailingCommitProtocol.reset()
        }

        // The failed job leaves no data behind: no committed part files and no staging tree.
        assert(
          listPartFileNames(outputPath).isEmpty,
          s"A failed write must not leave part files: ${listPartFileNames(outputPath)}")
        assert(
          !new File(outputPath, "_temporary").exists(),
          "A failed write must not leave a _temporary staging directory behind")

        // The same write, without the injected failure, still produces correct output.
        val plan = captureWritePlan(p => df.write.mode(SaveMode.Overwrite).parquet(p), outputPath)
        assertHasCometNativeWriteExec(plan)
        checkAnswer(spark.read.parquet(outputPath), df)
      }
    }
  }

  test("a task file the native writer cannot create is created through Hadoop") {
    // The native writer creates only local and HDFS files. Every other file is created through
    // Hadoop's FileSystem API (see HadoopFileOutput) and the native writer only supplies the
    // bytes. RecordingFileSystemCommitProtocol puts task files on a scheme the native writer
    // cannot open at all, so the write can only succeed that way.
    withRecordingFileSystem(rows = 1000, partitions = 3) { (df, outputPath) =>
      val plan = captureWritePlan(p => df.write.parquet(p), outputPath)
      assertHasCometNativeWriteExec(plan)

      val created = RecordingFileSystem.created.asScala.toSeq
      assert(created.size == 3, s"Expected one file per task, got $created")
      assert(created.forall(_.startsWith(RecordingFileSystem.PREFIX)), created)
      // Closed, which is where a FileSystem such as S3A completes or records the upload, and
      // only once the native writer had written all of it.
      assert(RecordingFileSystem.closed.asScala.toSet == created.toSet)
      assert(RecordingFileSystem.aborted.isEmpty)

      checkAnswer(spark.read.parquet(outputPath), df)
      assert(listPartFileNames(outputPath).size == 3)
      assert(new File(outputPath, "_SUCCESS").exists())
    }
  }

  test("a failed write through Hadoop aborts the file and fails with what its stream threw") {
    // A file the JVM created is discarded when the native write fails: aborted, so that S3A
    // abandons the upload rather than completing a truncated file. The native writer fails with
    // the exception the stream threw, which the JVM rethrows as it was, and the task fails with
    // it as the cause of TASK_WRITE_FAILED, as Spark's writer fails it.
    withRecordingFileSystem(rows = 100, partitions = 1) { (df, outputPath) =>
      RecordingFileSystem.failWrites = true
      val (plan, error) = captureFailedWritePlan(df.write.parquet(outputPath))
      assertHasCometNativeWriteExec(plan)
      assertWriteFailedWith(error, RecordingFileSystem.WRITE_FAILURE)

      assert(RecordingFileSystem.created.size == 1)
      assert(RecordingFileSystem.aborted.asScala == RecordingFileSystem.created.asScala)
      assert(RecordingFileSystem.closed.isEmpty)
      assertNoTaskOutput(outputPath)
    }
  }

  /**
   * Checks that `error` is Spark's TASK_WRITE_FAILED for a cause chain that holds the
   * `IOException` with `message` that the stream threw.
   */
  private def assertWriteFailedWith(error: Throwable, message: String): Unit = {
    val chain = causeChain(error)
    assert(
      chain.exists(e => Option(e.getMessage).exists(_.contains("[TASK_WRITE_FAILED]"))),
      s"Expected Spark's TASK_WRITE_FAILED, got: $error")
    assert(
      chain.exists {
        case e: IOException => e.getMessage == message
        case _ => false
      },
      s"Expected the stream's own IOException, got: $error")
  }

  /** Checks that a failed write left neither a part file nor a staging directory. */
  private def assertNoTaskOutput(outputPath: String): Unit = {
    assert(
      listPartFileNames(outputPath).isEmpty,
      s"A failed write must not leave part files: ${listPartFileNames(outputPath)}")
    assert(!new File(outputPath, "_temporary").exists())
  }

  /**
   * `rows` rows of random strings of 100 two-byte UTF-8 characters, in one partition. Neither
   * dictionary encoding nor a codec shrinks them much, so a file of them is about 200 bytes a
   * row.
   */
  private def randomNonAsciiStrings(rows: Int): DataFrame = {
    val random = new Random(42)
    (1 to rows)
      .map(i => (i, Seq.fill(100)((0x0400 + random.nextInt(256)).toChar).mkString))
      .toDF("id", "name")
      .repartition(1)
  }

  test("a file of several MiB is written through Hadoop in writes of at most 1 MiB") {
    // The native writer hands the JVM at most 1 MiB at a time, through one Java array it reuses,
    // so only a file larger than that sends more than one write.
    withRecordingFileSystem(randomNonAsciiStrings(30000)) { (df, outputPath) =>
      val plan =
        captureWritePlan(p => df.write.option("compression", "none").parquet(p), outputPath)
      assertHasCometNativeWriteExec(plan)
      checkAnswer(spark.read.parquet(outputPath), df)

      val parts = new File(outputPath).listFiles().filter(_.getName.startsWith("part-"))
      assert(parts.length == 1, parts.mkString(", "))
      val fileSize = parts.head.length()
      assert(fileSize > 4 * 1024 * 1024, s"Expected a file of several MiB, got $fileSize bytes")
      val lengths = RecordingFileSystem.writeLengths.asScala.map(_.intValue).toSeq
      assert(lengths.forall(_ <= 1024 * 1024), lengths)
      assert(lengths.size >= fileSize / (1024 * 1024), lengths)
      assert(lengths.map(_.toLong).sum == fileSize)
    }
  }

  test("a write that fails partway through a file aborts what it already wrote") {
    // The third write fails, after two MiB of the file have reached the stream.
    withRecordingFileSystem(randomNonAsciiStrings(30000)) { (df, outputPath) =>
      RecordingFileSystem.failAtWrite = 3
      val (plan, error) =
        captureFailedWritePlan(df.write.option("compression", "none").parquet(outputPath))
      assertHasCometNativeWriteExec(plan)
      assertWriteFailedWith(error, RecordingFileSystem.WRITE_FAILURE)

      assert(RecordingFileSystem.writeLengths.size == 2, RecordingFileSystem.writeLengths)
      assert(RecordingFileSystem.created.size == 1)
      assert(RecordingFileSystem.aborted.asScala == RecordingFileSystem.created.asScala)
      assert(RecordingFileSystem.closed.isEmpty)
      assertNoTaskOutput(outputPath)
    }
  }

  test("a file whose close fails fails its task, which is aborted") {
    // With S3A, closing a file uploads its last part and records the pending upload, so this is
    // where a write through S3A is most likely to fail. The file is not aborted after a failed
    // close, as Spark's writer does not abort it either, and the commit protocol's abortTask
    // removes what is left of it.
    withRecordingFileSystem(rows = 100, partitions = 1) { (df, outputPath) =>
      RecordingFileSystem.failCloses = true
      val (plan, error) = captureFailedWritePlan(df.write.parquet(outputPath))
      assertHasCometNativeWriteExec(plan)
      assertWriteFailedWith(error, RecordingFileSystem.CLOSE_FAILURE)

      assert(RecordingFileSystem.created.size == 1)
      assert(RecordingFileSystem.closed.isEmpty)
      assert(RecordingFileSystem.aborted.isEmpty)
      assert(RecordingFileSystemCommitProtocol.abortedTasks.get == 1)
      assertNoTaskOutput(outputPath)
    }
  }

  test("a failed write closes a file whose stream cannot abort") {
    // As Spark's writer closes its file when a write fails. The commit protocol's abortTask then
    // removes it.
    withRecordingFileSystem(rows = 100, partitions = 1) { (df, outputPath) =>
      RecordingFileSystem.abortable = false
      RecordingFileSystem.failWrites = true
      val (plan, error) = captureFailedWritePlan(df.write.parquet(outputPath))
      assertHasCometNativeWriteExec(plan)
      assertWriteFailedWith(error, RecordingFileSystem.WRITE_FAILURE)

      assert(RecordingFileSystem.created.size == 1)
      assert(RecordingFileSystem.closed.asScala == RecordingFileSystem.created.asScala)
      assert(RecordingFileSystem.aborted.isEmpty)
      assert(RecordingFileSystemCommitProtocol.abortedTasks.get == 1)
      assertNoTaskOutput(outputPath)
    }
  }

  /** The message of a TaskOutputFileAlreadyExistException, which the job's error carries. */
  private val fastFailMessage = "can not write to output file"

  /** Whether `error`, or one of its causes, is or names the exception `simpleName`. */
  private def mentions(error: Throwable, simpleName: String): Boolean =
    causeChain(error).exists(e =>
      e.getClass.getSimpleName == simpleName || Option(e.getMessage).exists(
        _.contains(simpleName)))

  test("a task file that already exists fails the task as Spark's writer fails it") {
    // Creating the task's file through Hadoop does not overwrite, as parquet-mr's does not. As in
    // Spark, whose data writer creates the file in its constructor, outside the handler that
    // wraps a write failure, the FileAlreadyExistsException is thrown as it is whatever
    // spark.sql.execution.fastFailOnFileFormatOutput says.
    Seq(true, false).foreach { fastFail =>
      withRecordingFileSystem(rows = 100, partitions = 1) { (df, outputPath) =>
        RecordingFileSystemCommitProtocol.createTaskFiles = true
        withSQLConf(SQLConf.FASTFAIL_ON_FILEFORMAT_OUTPUT.key -> fastFail.toString) {
          val (plan, error) = captureFailedWritePlan(df.write.parquet(outputPath))
          assertHasCometNativeWriteExec(plan)

          assert(mentions(error, "FileAlreadyExistsException"), s"fastFail=$fastFail: $error")
          assert(!mentions(error, fastFailMessage), s"$error")
          assert(!mentions(error, "TASK_WRITE_FAILED"), s"$error")
        }

        // The file was never created through the recording stream, so nothing needs aborting.
        assert(RecordingFileSystem.created.isEmpty)
        assert(RecordingFileSystem.aborted.isEmpty)
      }
    }
  }

  test("a file that exists at task commit fails the task, without a retry if so configured") {
    // The commit is where a FileAlreadyExistsException reaches the handler that Spark's writer
    // has around the write and the commit. With
    // spark.sql.execution.fastFailOnFileFormatOutput the task fails the job without a retry, as
    // a TaskOutputFileAlreadyExistException, and otherwise as TASK_WRITE_FAILED.
    Seq(true, false).foreach { fastFail =>
      withRecordingFileSystem(rows = 100, partitions = 1) { (df, outputPath) =>
        RecordingFileSystemCommitProtocol.failCommitTask = true
        withSQLConf(SQLConf.FASTFAIL_ON_FILEFORMAT_OUTPUT.key -> fastFail.toString) {
          val (plan, error) = captureFailedWritePlan(df.write.parquet(outputPath))
          assertHasCometNativeWriteExec(plan)

          assert(mentions(error, "FileAlreadyExistsException"), s"fastFail=$fastFail: $error")
          assert(mentions(error, fastFailMessage) == fastFail, s"$error")
          assert(mentions(error, "TASK_WRITE_FAILED") != fastFail, s"$error")
        }

        assert(RecordingFileSystemCommitProtocol.abortedTasks.get == 1)
        assertNoTaskOutput(outputPath)
      }
    }
  }

  /**
   * Writes `df` with Spark's own writer, which the native write must match, and checks that
   * `outputPath` holds the same schema and rows. Parquet files are compared by what Spark reads
   * from them: the two writers differ in the footer's `created_by` and in the file's layout, so
   * their bytes are not identical.
   */
  private def assertMatchesSparkWriter(df: DataFrame, outputPath: String): Unit =
    withTempPath { sparkDir =>
      val sparkPath = new File(sparkDir, "spark.parquet").getAbsolutePath
      withSQLConf(
        CometConf.COMET_ENABLED.key -> "false",
        SQLConf.FILE_COMMIT_PROTOCOL_CLASS.key ->
          SQLConf.FILE_COMMIT_PROTOCOL_CLASS.defaultValueString) {
        df.write.option("compression", "none").parquet(sparkPath)
        val expected = spark.read.parquet(sparkPath)
        val actual = spark.read.parquet(outputPath)
        assert(actual.schema == expected.schema)
        checkAnswer(actual, expected)
        checkAnswer(actual, df)
      }
    }

  /**
   * Nested, nullable and temporal columns around random non-ASCII strings: a struct with an array
   * and a map, nulls in the struct and the strings, decimals, a date, and a timestamp and a
   * timestamp_ntz, which the session time zone shifts differently. A file of `rows` of them is
   * about 800 bytes a row.
   */
  private def nestedAndTemporalSource(rows: Int): DataFrame =
    randomNonAsciiStrings(rows).selectExpr(
      "id",
      "named_struct('name', name, 'tags', array(name, substring(name, 1, 10)), " +
        "'attrs', map(substring(name, 1, 5), cast(id as decimal(20, 4)))) AS nested",
      "if(id % 7 = 0, null, name) AS maybe_name",
      "if(id % 5 = 0, null, named_struct('first', name, 'second', cast(id as decimal(10, 2)))) " +
        "AS maybe_struct",
      "cast(id * 1000.0001 as decimal(20, 4)) AS amount",
      "date_add(date'2024-01-15', id % 400) AS day",
      "timestamp_seconds(1705314600 + id * 7919) AS ts",
      "cast(timestamp_seconds(1705314600 + id * 7919) as timestamp_ntz) AS ts_ntz")

  test("nested and temporal columns are written through Hadoop as Spark's writer writes them") {
    // Written in several chunks, since the file is several MiB.
    withRecordingFileSystem(nestedAndTemporalSource(8000)) { (df, outputPath) =>
      val plan =
        captureWritePlan(p => df.write.option("compression", "none").parquet(p), outputPath)
      assertHasCometNativeWriteExec(plan)

      val parts = new File(outputPath).listFiles().filter(_.getName.startsWith("part-"))
      assert(parts.length == 1, parts.mkString(", "))
      assert(parts.head.length() > 4 * 1024 * 1024, s"${parts.head.length()} bytes")
      assert(RecordingFileSystem.writeLengths.size > 4, RecordingFileSystem.writeLengths)
      assert(RecordingFileSystem.closed.asScala == RecordingFileSystem.created.asScala)

      assertMatchesSparkWriter(df, outputPath)
    }
  }

  test("complex and temporal types are written through Hadoop") {
    // The Hadoop route only forwards the encoded Parquet bytes, so a nested or temporal file must
    // survive it unchanged. These are the shapes `nestedAndTemporalSource` does not have: an
    // array of structs, a map with struct values, a decimal at the maximum precision, a date long
    // before the epoch (still after the 1582 calendar cutover, which Spark 3.x refuses to write
    // without a rebase mode), and a CJK string.
    withRecordingFileSystem {
      spark
        .range(0, 5000)
        .selectExpr(
          "id",
          // a struct holding an array of structs, a map, and a nullable field
          "named_struct('arr', array(named_struct('k', id, 'v', CAST(id AS STRING))), " +
            "'m', map('x', id), 'maybe', CASE WHEN id % 3 = 0 THEN NULL ELSE id END) AS nested",
          "array(named_struct('a', id, 'b', id * 2)) AS arr_of_structs",
          "map(CAST(id AS STRING), named_struct('p', id, 'q', id)) AS map_struct",
          "CAST(id AS DECIMAL(38, 10)) AS dec",
          "date_add(DATE'1600-01-01', CAST(id AS INT)) AS d",
          "timestamp_micros(id * 1000000) AS ts",
          "CAST(timestamp_micros(id * 1000000) AS TIMESTAMP_NTZ) AS ts_ntz",
          "concat('名前-', CAST(id AS STRING), '-café-naïve') AS s")
    } { (df, outputPath) =>
      val plan =
        captureWritePlan(p => df.write.option("compression", "none").parquet(p), outputPath)
      assertHasCometNativeWriteExec(plan)
      // The source has several partitions, so the files close in any order.
      assert(RecordingFileSystem.created.size > 0)
      assert(
        RecordingFileSystem.closed.asScala.toSet == RecordingFileSystem.created.asScala.toSet)

      checkAnswer(spark.read.parquet(outputPath), df)
      assertMatchesSparkWriter(df, outputPath)
    }
  }

  test("a write of nested and temporal columns that fails partway is aborted") {
    withRecordingFileSystem(nestedAndTemporalSource(8000)) { (df, outputPath) =>
      RecordingFileSystem.failAtWrite = 3
      val (plan, error) =
        captureFailedWritePlan(df.write.option("compression", "none").parquet(outputPath))
      assertHasCometNativeWriteExec(plan)
      assertWriteFailedWith(error, RecordingFileSystem.WRITE_FAILURE)

      assert(RecordingFileSystem.created.size == 1)
      assert(RecordingFileSystem.aborted.asScala == RecordingFileSystem.created.asScala)
      assert(RecordingFileSystem.closed.isEmpty)
      assertNoTaskOutput(outputPath)
    }
  }

  test("the default codec and several tasks match Spark's writer through Hadoop") {
    withRecordingFileSystem(nestedAndTemporalSource(300).repartition(3)) { (df, outputPath) =>
      val plan = captureWritePlan(p => df.write.parquet(p), outputPath)
      assertHasCometNativeWriteExec(plan)
      assert(RecordingFileSystem.created.size == 3, RecordingFileSystem.created)
      assertMatchesSparkWriter(df, outputPath)
    }
  }

  test("an INSERT into a table of the V2 file source is written natively through Hadoop") {
    // With Parquet off spark.sql.sources.useV1SourceList the table resolves to the V2 file
    // source, whose inserts Spark's FallBackFileSourceV2 plans as a V1 write again. Spark plans
    // no other write to such a table: `DataFrameWriter` never plans a V2 file write (SPARK-28396)
    // and `writeTo` is rejected ("Cannot write into v1 table"). So this is the one way a V2 file
    // source reaches the route.
    withRecordingFileSystem(rows = 100, partitions = 2) { (df, _) =>
      withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> "") {
        withTable("v2_file_target") {
          sql("CREATE TABLE v2_file_target (id INT, name STRING) USING parquet")
          df.createOrReplaceTempView("v2_file_source")
          val plan =
            captureWritePlan(sql("INSERT INTO v2_file_target SELECT * FROM v2_file_source"))
          assertHasCometNativeWriteExec(plan)
          assert(RecordingFileSystem.created.size == 2, RecordingFileSystem.created)
          // The two tasks run concurrently, so their files close in any order.
          assert(
            RecordingFileSystem.closed.asScala.toSet == RecordingFileSystem.created.asScala.toSet)
          checkAnswer(spark.table("v2_file_target"), df)
        }
      }
    }
  }

  test("S3 writes plan natively when S3A's magic committer commits them") {
    // Planning admits an S3 destination only when the magic committer will commit it, as
    // `PathOutputCommitterFactory` and `S3ACommitterFactory` resolve the committer. Other S3
    // writes stay on Spark's writer for now, see `NativeWriteUtils.unsupportedFileSystem`.
    val pathOutput = NativeWriteUtils.PathOutputCommitProtocolClass
    val defaultProtocol = SQLConf.FILE_COMMIT_PROTOCOL_CLASS.defaultValueString
    val bindingCommitter =
      SQLConf.PARQUET_OUTPUT_COMMITTER_CLASS.key -> NativeWriteUtils.BindingParquetOutputCommitterClass
    val s3aFactory = S3ACommitterFactory.CLASSNAME
    val magicFactory = MagicS3GuardCommitterFactory.CLASSNAME
    // Main code names spark-hadoop-cloud's classes rather than linking them.
    assert(pathOutput == classOf[PathOutputCommitProtocol].getName)
    assert(
      NativeWriteUtils.BindingParquetOutputCommitterClass ==
        classOf[BindingParquetOutputCommitter].getName)
    val s3aSchemeFactory = "mapreduce.outputcommitter.factory.scheme.s3a" -> s3aFactory
    val magicName = "fs.s3a.committer.name" -> "magic"

    def usesMagic(protocol: String, settings: (String, String)*)(
        path: String = "s3a://bucket/warehouse/table"): Boolean = {
      val conf = new Configuration(false)
      settings.foreach { case (key, value) => conf.set(key, value) }
      NativeWriteUtils.usesS3AMagicCommitter(path, protocol, conf)
    }

    // What Spark 4.1 configures when spark-hadoop-cloud is on the classpath (SPARK-47618).
    assert(usesMagic(pathOutput, s3aSchemeFactory, magicName, bindingCommitter)())
    // Either binding asks the committer factory on its own.
    assert(usesMagic(pathOutput, s3aSchemeFactory, magicName)())
    assert(usesMagic(defaultProtocol, s3aSchemeFactory, magicName, bindingCommitter)())
    // Without one, the committer is Spark's own FileOutputCommitter, whatever S3A's settings.
    assert(!usesMagic(defaultProtocol, s3aSchemeFactory, magicName)())
    // A protocol Comet does not know may never instantiate the binding committer.
    assert(
      !usesMagic("com.example.CommitProtocol", s3aSchemeFactory, magicName, bindingCommitter)())
    // A subclass of PathOutputCommitProtocol asks the factory as PathOutputCommitProtocol does.
    assert(
      usesMagic(classOf[FailingPathOutputCommitProtocol].getName, s3aSchemeFactory, magicName)())
    assert(
      !usesMagic(
        classOf[RecordingFileSystemCommitProtocol].getName,
        s3aSchemeFactory,
        magicName)())

    // The global factory key wins over the destination scheme's, in either direction.
    val globalFactory = "mapreduce.outputcommitter.factory.class"
    assert(usesMagic(pathOutput, globalFactory -> magicFactory)())
    assert(
      !usesMagic(
        pathOutput,
        globalFactory -> "org.apache.hadoop.mapreduce.lib.output.FileOutputCommitterFactory",
        s3aSchemeFactory,
        magicName)())
    // The scheme key is the destination's own, for any scheme S3A serves.
    assert(!usesMagic(pathOutput, s3aSchemeFactory, magicName)("s3://bucket/warehouse/table"))
    assert(
      usesMagic(
        pathOutput,
        "mapreduce.outputcommitter.factory.scheme.s3" -> s3aFactory,
        magicName)("s3://bucket/warehouse/table"))
    // No factory means FileOutputCommitterFactory.
    assert(!usesMagic(pathOutput, magicName)())

    // MagicS3GuardCommitterFactory creates the magic committer whatever the name says, while
    // S3ACommitterFactory creates the one named, matched as exactly as S3A matches it.
    assert(
      usesMagic(pathOutput, "mapreduce.outputcommitter.factory.scheme.s3a" -> magicFactory)())
    Seq("file", "directory", "partitioned", "staging", "Magic", "").foreach { name =>
      assert(
        !usesMagic(pathOutput, s3aSchemeFactory, "fs.s3a.committer.name" -> name)(),
        s"committer name '$name'")
    }
    // A bucket's own committer name never decides it. S3ACommitterFactory reads the job's name
    // first, and Spark's Hadoop configuration always has one, `file` from core-default.xml.
    assert(new Configuration().getTrimmed("fs.s3a.committer.name") == "file")
    def usesMagicWithDefaults(settings: (String, String)*): Boolean = {
      val conf = new Configuration()
      conf.set("mapreduce.outputcommitter.factory.scheme.s3a", s3aFactory)
      settings.foreach { case (key, value) => conf.set(key, value) }
      NativeWriteUtils.usesS3AMagicCommitter("s3a://bucket/warehouse/table", pathOutput, conf)
    }
    assert(!usesMagicWithDefaults())
    assert(!usesMagicWithDefaults("fs.s3a.bucket.bucket.committer.name" -> "magic"))
    assert(usesMagicWithDefaults(magicName))
    assert(usesMagicWithDefaults(magicName, "fs.s3a.bucket.bucket.committer.name" -> "file"))
    assert(
      !usesMagicWithDefaults(
        "fs.s3a.committer.name" -> "directory",
        "fs.s3a.bucket.bucket.committer.name" -> "magic"))

    // Each task then decides by the path its committer returned: the magic committer's own files
    // are created through S3A, while local and HDFS files are created natively.
    assert(
      !NativeWriteUtils.nativeWriterCreatesFile(
        "s3a://bucket/warehouse/table/__magic_job-0001/job-0001/tasks/" +
          "attempt_0001_m_000000_0/__base/part-00000-0001-c000.snappy.parquet"))
    assert(NativeWriteUtils.nativeWriterCreatesFile("file:/tmp/table/part-00000.parquet"))
    assert(NativeWriteUtils.nativeWriterCreatesFile("hdfs://ns/table/part-00000.parquet"))
  }

  test("a row group the pool cannot hold fails its task with a native out-of-memory error") {
    // The native writer reserves its in-progress row group from the task's memory pool, so a row
    // group that outgrows the pool fails the task, which Spark can retry, instead of growing in
    // memory that no budget accounts for until the executor is killed.
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath
      val sourcePath = new File(dir, "source.parquet").getAbsolutePath
      withNativeWriter {
        // One task writes about 10 MB of random strings, which snappy cannot shrink, into a single
        // row group, against a pool of about 4 MiB: 0.002 of the suite's 2 GiB off-heap size.
        val rows = 20000
        val df = materializeAsCometSource(
          (0 until rows)
            .map(i => (i, new Random(i).alphanumeric.take(500).mkString))
            .toDF("id", "payload")
            .repartition(1),
          sourcePath)
        withSQLConf(CometConf.COMET_OFFHEAP_MEMORY_POOL_FRACTION.key -> "0.002") {
          val e = intercept[Exception] {
            df.write.parquet(outputPath)
          }
          val outOfMemory = causeChain(e)
            .flatMap(t => Option(t.getMessage))
            .exists(_.contains("Additional allocation failed for ParquetWriterExec"))
          assert(outOfMemory, s"Expected the native writer's out-of-memory error, got: $e")
        }

        // The executor outlived the failure, and with the whole pool the same write succeeds.
        val plan = captureWritePlan(p => df.write.mode(SaveMode.Overwrite).parquet(p), outputPath)
        assertHasCometNativeWriteExec(plan)
        assert(spark.read.parquet(outputPath).count() == rows)
      }
    }
  }

  test("the Spark 3.x opt-in key still enables native writes on Spark 4.0+") {
    assume(isSpark40Plus, "Requires the WriteFilesExec seam")
    // The opt-in moved from DataWritingCommandExec to WriteFilesExec with the operator. Jobs that
    // had already enabled the experimental writer must not silently fall back, so the old key is
    // registered as a deprecated alternative - and CometExecRule resolves operator configs by name
    // rather than through the ConfigEntry, so isOperatorAllowIncompat has to honor it too.
    withTempPath { dir =>
      val outputPath = new File(dir, "output.parquet").getAbsolutePath
      val sourcePath = new File(dir, "source.parquet").getAbsolutePath
      withSQLConf(
        CometConf.COMET_NATIVE_PARQUET_WRITE_ENABLED.key -> "true",
        CometConf.COMET_EXEC_ENABLED.key -> "true") {
        val df = materializeAsCometSource(
          (1 to 100).map(i => (i, s"str_$i")).toDF("id", "name"),
          sourcePath)

        withSQLConf(CometConf.COMET_OPERATOR_DATA_WRITING_COMMAND_ALLOW_INCOMPAT.key -> "true") {
          assertHasCometNativeWriteExec(
            captureWritePlan(p => df.write.mode(SaveMode.Overwrite).parquet(p), outputPath))
        }

        // An explicitly set new key wins over the deprecated one.
        withSQLConf(
          CometConf.COMET_OPERATOR_DATA_WRITING_COMMAND_ALLOW_INCOMPAT.key -> "true",
          CometConf.COMET_OPERATOR_WRITE_FILES_ALLOW_INCOMPAT.key -> "false") {
          assertNoCometNativeWriteExec(
            captureWritePlan(p => df.write.mode(SaveMode.Overwrite).parquet(p), outputPath))
        }
      }
    }
  }

  private def writeWithRowStatsTracker(
      df: DataFrame,
      templatePath: String,
      outputPath: String,
      tracker: WriteJobStatsTracker,
      committer: FileCommitProtocol): Unit = {
    // V1 DataFrameWriter has no public tracker injection point. Obtain the real native write
    // node and pass it through FileFormatWriter again with our tracker installed.
    val plan = captureWritePlan(p => df.write.parquet(p), templatePath)
    assertHasCometNativeWriteExec(plan)
    val writer = plan.collectFirst { case write: CometWriteFilesExec => write }.get.copy()
    SQLExecution.withNewExecutionId(df.queryExecution) {
      FileFormatWriter.write(
        sparkSession = spark,
        plan = writer,
        fileFormat = new ParquetFileFormat,
        committer = committer,
        outputSpec = FileFormatWriter.OutputSpec(outputPath, Map.empty, writer.child.output),
        hadoopConf = spark.sessionState.newHadoopConf(),
        partitionColumns = Seq.empty,
        bucketSpec = None,
        statsTrackers = Seq(tracker),
        options = Map.empty)
    }
  }

  private def createTestData(inputDir: File): String = {
    val inputPath = new File(inputDir, "input.parquet").getAbsolutePath
    val schema = FuzzDataGenerator.generateSchema(
      SchemaGenOptions(generateArray = false, generateStruct = false, generateMap = false))
    val df = FuzzDataGenerator.generateDataFrame(
      new Random(42),
      spark,
      schema,
      1000,
      DataGenOptions(generateNegativeZero = false))
    withSQLConf(
      CometConf.COMET_EXEC_ENABLED.key -> "false",
      SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Denver") {
      df.write.parquet(inputPath)
    }
    inputPath
  }

  private def listPartFileNames(dir: String): Set[String] = {
    val outputDir = new File(dir)
    if (!outputDir.exists() || !outputDir.isDirectory) {
      Set.empty
    } else {
      outputDir
        .listFiles()
        .filter(_.getName.startsWith("part-"))
        .map(_.getName)
        .toSet
    }
  }

  private def deletePath(path: String): Unit = {
    def delete(file: File): Unit = {
      if (file.isDirectory) {
        Option(file.listFiles()).foreach(_.foreach(delete))
      }
      file.delete()
    }
    delete(new File(path))
  }

  /**
   * Spark 3.x replaces the whole command with `CometNativeWriteExec`, and Spark then inserts a
   * C2R above that columnar node, so `maxTransitions = 0` reverts the stage back to
   * `DataWritingCommandExec` -> `WriteFilesExec`. Spark 4.0+ leaves the command in place and does
   * not insert a C2R above `CometWriteFilesExec`. These row sources only add `SparkToColumnar`,
   * which is an R2C, so the stage is not transition-heavy and the native write stays.
   */
  private def assertTransitionHeavyParquetFallback(plan: SparkPlan): Unit = {
    if (isSpark40Plus) {
      assertHasCometNativeWriteExec(plan)
    } else {
      assertNoCometNativeWriteExec(plan)
      assertRestoredParquetWriteCommand(plan)
    }
  }

  private def assertRestoredParquetWriteCommand(plan: SparkPlan): Unit = {
    assert(
      plan
        .collect { case command: DataWritingCommandExec => command }
        .exists(_.child.isInstanceOf[WriteFilesExec]),
      s"expected DataWritingCommandExec -> WriteFilesExec after fallback:\n$plan")
  }

  // Compare every row with Spark-written data using the row-based parquet reader, so this
  // check is independent of Comet scans and detects duplicates or missing union inputs.
  private def assertWrittenRows(
      outputPath: String,
      sparkOutputPath: String,
      expectedRows: Int): Unit = {
    val outputDir = new File(outputPath)
    val partFiles = outputDir.listFiles().filter(_.getName.startsWith("part-"))
    assert(partFiles.length > 1, s"Expected multiple part files under $outputPath")
    withSQLConf(
      CometConf.COMET_ENABLED.key -> "false",
      SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "false") {
      val expected = spark.read.parquet(sparkOutputPath).collect().toSeq
      assert(expected.size == expectedRows)
      checkAnswer(spark.read.parquet(outputPath), expected)
    }
  }

  private def writeWithCometNativeWriteExec(
      inputPath: String,
      outputPath: String,
      num_partitions: Option[Int] = None): Option[SparkPlan] = {
    val df = spark.read.parquet(inputPath)

    val plan = captureWritePlan(
      path => num_partitions.fold(df)(n => df.repartition(n)).write.parquet(path),
      outputPath)

    assertHasCometNativeWriteExec(plan)

    Some(plan)
  }

  private def verifyWrittenFile(outputPath: String, expectedRows: Int = 1000): Unit = {
    // Verify the data was written correctly
    val resultDf = spark.read.parquet(outputPath)
    assert(resultDf.count() == expectedRows, s"Expected $expectedRows rows to be written")

    // Verify multiple part files were created
    val outputDir = new File(outputPath)
    val partFiles = outputDir.listFiles().filter(_.getName.startsWith("part-"))
    // With 1000 rows and default parallelism, we should get multiple partitions
    assert(partFiles.length > 1, "Expected multiple part files to be created")

    // read with and without Comet and compare
    val sparkRows = readSparkRows(outputPath)
    val cometRows = readCometRows(outputPath)
    val schema = spark.read.parquet(outputPath).schema
    compareRows(schema, sparkRows, cometRows)
  }

  private def expectedCodecName(sparkCodec: String): CompressionCodecName = sparkCodec match {
    case "none" | "uncompressed" => CompressionCodecName.UNCOMPRESSED
    case "snappy" => CompressionCodecName.SNAPPY
    case "lz4" => CompressionCodecName.LZ4
    case "zstd" => CompressionCodecName.ZSTD
    case "gzip" => CompressionCodecName.GZIP
    case other => fail(s"unexpected codec: $other")
  }

  private def parquetFieldMetadata(id: Long, nestedIds: (String, Long)*): Metadata = {
    val metadata = new MetadataBuilder().putLong("parquet.field.id", id)
    if (nestedIds.nonEmpty) {
      val nestedMetadata = new MetadataBuilder()
      nestedIds.foreach { case (name, nestedId) => nestedMetadata.putLong(name, nestedId) }
      metadata.putMetadata("parquet.field.nested.ids", nestedMetadata.build())
    }
    metadata.build()
  }

  private def assertParquetSchemas(outputPath: String)(verify: MessageType => Unit): Unit = {
    val conf = spark.sparkContext.hadoopConfiguration
    val partFiles = new File(outputPath).listFiles().filter(_.getName.startsWith("part-"))
    assert(partFiles.nonEmpty, s"No part files found under $outputPath")

    partFiles.foreach { partFile =>
      val inputFile = HadoopInputFile.fromPath(new Path(partFile.getAbsolutePath), conf)
      Using.resource(ParquetFileReader.open(inputFile)) { reader =>
        verify(reader.getFooter.getFileMetaData.getSchema)
      }
    }
  }

  /**
   * Asserts that every column chunk in every part file under `outputPath` reports `expected` as
   * its compression codec. Reading the data back is not enough on its own: a Parquet reader
   * honors whatever the footer says, so a write that silently ignored the requested codec would
   * still round-trip.
   */
  private def assertParquetCodec(outputPath: String, expected: CompressionCodecName): Unit = {
    val conf = spark.sparkContext.hadoopConfiguration
    val partFiles = new File(outputPath).listFiles().filter(_.getName.startsWith("part-"))
    assert(partFiles.nonEmpty, s"No part files found under $outputPath")

    partFiles.foreach { partFile =>
      val inputFile = HadoopInputFile.fromPath(new Path(partFile.getAbsolutePath), conf)
      Using.resource(ParquetFileReader.open(inputFile)) { reader =>
        val codecs = reader.getFooter.getBlocks.asScala
          .flatMap(_.getColumns.asScala)
          .map(_.getCodec)
          .toSet
        assert(
          codecs == Set(expected),
          s"Expected all column chunks in ${partFile.getName} to use $expected, found $codecs")
      }
    }
  }

  private def writeComplexTypeData(
      inputDf: DataFrame,
      outputPath: String,
      expectedRows: Int): Unit = {
    withTempPath { inputDir =>
      val inputPath = new File(inputDir, "input.parquet").getAbsolutePath

      // First write the input data without Comet
      withSQLConf(
        CometConf.COMET_ENABLED.key -> "false",
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Denver") {
        inputDf.write.parquet(inputPath)
      }

      // read the generated Parquet file and write with Comet native writer
      withSQLConf(
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        // enable experimental native writes
        nativeWriteAllowIncompatKey -> "true",
        CometConf.COMET_NATIVE_PARQUET_WRITE_ENABLED.key -> "true",
        // Disable unsigned small int safety check for ShortType columns
        CometConf.COMET_PARQUET_UNSIGNED_SMALL_INT_CHECK.key -> "false",
        // use a different timezone to make sure that timezone handling works with nested types
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Halifax") {

        val parquetDf = spark.read.parquet(inputPath)

        // Capture plan and verify CometNativeWriteExec is used
        val plan = captureWritePlan(path => parquetDf.write.parquet(path), outputPath)
        assertHasCometNativeWriteExec(plan)
      }

      // Verify round-trip: read with Spark and Comet, compare results
      val sparkRows = readSparkRows(outputPath)
      val cometRows = readCometRows(outputPath)
      assert(sparkRows.length == expectedRows, s"Expected $expectedRows rows")
      val schema = spark.read.parquet(outputPath).schema
      compareRows(schema, sparkRows, cometRows)
    }
  }

  private def compareRows(
      schema: StructType,
      sparkRows: Array[Row],
      cometRows: Array[Row]): Unit = {
    import scala.jdk.CollectionConverters._
    // Convert collected rows back to DataFrames for checkAnswer
    val sparkDf = spark.createDataFrame(sparkRows.toSeq.asJava, schema)
    val cometDf = spark.createDataFrame(cometRows.toSeq.asJava, schema)
    checkAnswer(sparkDf, cometDf)
  }

  private def hasCometScan(plan: SparkPlan): Boolean = {
    stripAQEPlan(plan).exists {
      case _: CometScanExec => true
      case _: CometNativeScanExec => true
      case _: CometBatchScanExec => true
      case _ => false
    }
  }

  private def hasSparkScan(plan: SparkPlan): Boolean = {
    stripAQEPlan(plan).exists {
      case _: FileSourceScanExec => true
      case _ => false
    }
  }

  private def readSparkRows(path: String): Array[Row] = {
    var rows: Array[Row] = null
    withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
      val df = spark.read.parquet(path)
      val plan = df.queryExecution.executedPlan
      assert(
        hasSparkScan(plan) && !hasCometScan(plan),
        s"Expected Spark scan (not Comet) when COMET_ENABLED=false:\n${plan.treeString}")
      rows = df.collect()
    }
    rows
  }

  private def readCometRows(path: String): Array[Row] = {
    var rows: Array[Row] = null
    withSQLConf(CometConf.COMET_NATIVE_SCAN_ENABLED.key -> "true") {
      val df = spark.read.parquet(path)
      val plan = df.queryExecution.executedPlan
      assert(
        hasCometScan(plan),
        s"Expected Comet scan when COMET_NATIVE_SCAN_ENABLED=true:\n${plan.treeString}")
      rows = df.collect()
    }
    rows
  }

}

/**
 * A commit protocol that fails `commitTask` on demand, to exercise the abort branch of
 * `CometWriteFilesExec.executeTask`.
 *
 * Failing at commit rather than mid-write means the task has already asked for a staging file and
 * written it, so `abortTask` has something real to clean up. Spark instantiates this reflectively
 * per job via `spark.sql.sources.commitProtocolClass`, hence the companion object for the flags -
 * the tests run in `local[*]`, so executors share the driver's JVM and see them.
 */
class FailingCommitProtocol(jobId: String, path: String, dynamicPartitionOverwrite: Boolean)
    extends SQLHadoopMapReduceCommitProtocol(jobId, path, dynamicPartitionOverwrite) {

  override def commitTask(
      taskContext: TaskAttemptContext): FileCommitProtocol.TaskCommitMessage = {
    if (FailingCommitProtocol.failOnCommitTask) {
      throw new IOException(FailingCommitProtocol.message)
    }
    super.commitTask(taskContext)
  }

  override def abortTask(taskContext: TaskAttemptContext): Unit = {
    FailingCommitProtocol.abortTaskCalled = true
    super.abortTask(taskContext)
  }
}

object FailingCommitProtocol {
  val message = "injected commitTask failure"

  @volatile var failOnCommitTask: Boolean = false
  @volatile var abortTaskCalled: Boolean = false

  def reset(): Unit = {
    failOnCommitTask = false
    abortTaskCalled = false
  }
}

/**
 * A commit protocol that hands out its task files on [[RecordingFileSystem]] rather than on the
 * local file system the write is committed to, as S3A's staging committers hand out task files on
 * a different file system from the destination.
 *
 * Both name the same local files, so Spark's `FileOutputCommitter` commits them as usual. But the
 * native writer can only create local and HDFS files itself, so it has to have each one created
 * through Hadoop's FileSystem API, which the recording file system observes.
 */
class RecordingFileSystemCommitProtocol(
    jobId: String,
    path: String,
    dynamicPartitionOverwrite: Boolean)
    extends SQLHadoopMapReduceCommitProtocol(jobId, path, dynamicPartitionOverwrite) {

  override def newTaskTempFile(
      taskContext: TaskAttemptContext,
      dir: Option[String],
      spec: FileNameSpec): String = {
    val localFile = new Path(super.newTaskTempFile(taskContext, dir, spec))
    if (RecordingFileSystemCommitProtocol.createTaskFiles) {
      // As a leftover of an earlier attempt would be, so that creating the task's file fails.
      val file = new File(localFile.toUri.getPath)
      file.getParentFile.mkdirs()
      file.createNewFile()
    }
    RecordingFileSystem.PREFIX + localFile.toUri.getPath
  }

  override def commitTask(
      taskContext: TaskAttemptContext): FileCommitProtocol.TaskCommitMessage = {
    if (RecordingFileSystemCommitProtocol.failCommitTask) {
      throw new FileAlreadyExistsException("injected: the task's output already exists")
    }
    super.commitTask(taskContext)
  }

  override def abortTask(taskContext: TaskAttemptContext): Unit = {
    RecordingFileSystemCommitProtocol.abortedTasks.incrementAndGet()
    super.abortTask(taskContext)
  }
}

object RecordingFileSystemCommitProtocol {

  /** How many task attempts were aborted. Static, since the tests run in local mode. */
  val abortedTasks = new AtomicInteger(0)

  /** Whether a task's file exists already when the task is handed its name. */
  @volatile var createTaskFiles: Boolean = false

  /** Whether committing a task fails because its output already exists. */
  @volatile var failCommitTask: Boolean = false

  def reset(): Unit = {
    abortedTasks.set(0)
    createTaskFiles = false
    failCommitTask = false
  }
}

/**
 * `PathOutputCommitProtocol` that can fail task or job commit before it commits anything, as a
 * driver or executor failing there would. The switches are static, since the tests run in local
 * mode.
 */
class FailingPathOutputCommitProtocol(
    jobId: String,
    dest: String,
    dynamicPartitionOverwrite: Boolean)
    extends PathOutputCommitProtocol(jobId, dest, dynamicPartitionOverwrite) {

  override def commitTask(
      taskContext: TaskAttemptContext): FileCommitProtocol.TaskCommitMessage = {
    if (FailingPathOutputCommitProtocol.failCommitTask) {
      throw new IOException(FailingPathOutputCommitProtocol.CommitTaskFailure)
    }
    super.commitTask(taskContext)
  }

  override def commitJob(
      jobContext: JobContext,
      taskCommits: Seq[FileCommitProtocol.TaskCommitMessage]): Unit = {
    if (FailingPathOutputCommitProtocol.failCommitJob) {
      throw new IOException(FailingPathOutputCommitProtocol.CommitJobFailure)
    }
    super.commitJob(jobContext, taskCommits)
  }
}

object FailingPathOutputCommitProtocol {
  val CommitTaskFailure = "injected task commit failure"
  val CommitJobFailure = "injected job commit failure"

  @volatile var failCommitTask: Boolean = false
  @volatile var failCommitJob: Boolean = false

  def reset(): Unit = {
    failCommitTask = false
    failCommitJob = false
  }
}

/**
 * A `WriteTaskStatsTracker` that is not Spark's own, recording what Comet hands it.
 *
 * Copies rows because the columnar batch iterator reuses its row object.
 */
class RecordingStatsTracker extends WriteTaskStatsTracker {
  val rows: ArrayBuffer[(String, InternalRow)] = ArrayBuffer.empty

  override def newPartition(partitionValues: InternalRow): Unit = {}
  override def newFile(filePath: String): Unit = {}
  override def closeFile(filePath: String): Unit = {}
  override def newRow(filePath: String, row: InternalRow): Unit = rows += ((filePath, row.copy()))
  override def getFinalStats(taskCommitTime: Long): WriteTaskStats =
    BasicWriteTaskStats(Seq.empty, 0, 0, rows.size.toLong)
}

case class NativeWriteRecordedStats(
    rows: Seq[(Long, Option[String])],
    filePath: String,
    fileClosed: Boolean)
    extends WriteTaskStats

class NativeWriteRowStatsTracker(failAfterRows: Int) extends WriteJobStatsTracker {
  var taskStats: Seq[NativeWriteRecordedStats] = Seq.empty

  override def newTaskInstance(): WriteTaskStatsTracker = new WriteTaskStatsTracker {
    private val rows = ArrayBuffer.empty[(Long, Option[String])]
    private var currentFile = ""
    private var fileClosed = false

    override def newPartition(partitionValues: InternalRow): Unit = {}
    override def newFile(filePath: String): Unit = {
      assert(currentFile.isEmpty)
      currentFile = filePath
    }
    override def newRow(filePath: String, row: InternalRow): Unit = {
      assert(filePath == currentFile && !fileClosed)
      if (rows.size == failAfterRows) {
        throw new IOException(NativeWriteRowStatsTracker.failureMessage)
      }
      assert(row.anyNull == row.isNullAt(1))
      rows += ((row.getLong(0), Option(row.getUTF8String(1)).map(_.toString)))
    }
    override def closeFile(filePath: String): Unit = {
      assert(filePath == currentFile && !fileClosed)
      fileClosed = true
    }
    override def getFinalStats(taskCommitTime: Long): WriteTaskStats =
      NativeWriteRecordedStats(rows.toSeq, currentFile, fileClosed)
  }

  override def processStats(stats: Seq[WriteTaskStats], jobCommitTime: Long): Unit = {
    taskStats = stats.map(_.asInstanceOf[NativeWriteRecordedStats])
  }
}

object NativeWriteRowStatsTracker {
  val failureMessage = "injected row statistics failure"
}

case class NativeWriteCopiedStats(rows: Seq[InternalRow]) extends WriteTaskStats

class NativeWriteCopyStatsTracker extends WriteJobStatsTracker {
  var rows: Seq[InternalRow] = Seq.empty

  override def newTaskInstance(): WriteTaskStatsTracker = new RecordingStatsTracker {
    override def newRow(filePath: String, row: InternalRow): Unit = {
      assert(row.anyNull == (0 until row.numFields).exists(row.isNullAt))
      super.newRow(filePath, row)
    }
    override def getFinalStats(taskCommitTime: Long): WriteTaskStats =
      NativeWriteCopiedStats(this.rows.map(_._2).toSeq)
  }

  override def processStats(stats: Seq[WriteTaskStats], jobCommitTime: Long): Unit = {
    rows = stats.flatMap(_.asInstanceOf[NativeWriteCopiedStats].rows)
  }
}
