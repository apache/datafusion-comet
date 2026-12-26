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

import java.io.File
import java.math.{BigDecimal, BigInteger}
import java.sql.Timestamp
import java.time.{ZoneId, ZoneOffset}
import java.util.{Base64, Collections}

import scala.reflect.ClassTag
import scala.reflect.runtime.universe.TypeTag

import org.scalactic.source.Position
import org.scalatest.Tag

import org.apache.arrow.vector.types.pojo.{ArrowType, DictionaryEncoding, Field => ArrowField, FieldType, Schema => ArrowSchema}
import org.apache.hadoop.fs.Path
import org.apache.parquet.example.data.simple.SimpleGroup
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.MessageTypeParser
import org.apache.spark.{SparkException, SparkThrowable}
import org.apache.spark.sql.{CometTestBase, DataFrame, Row}
import org.apache.spark.sql.catalyst.optimizer.{ConvertToLocalRelation, OptimizeIn}
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.comet.{CometNativeScanExec, CometScanExec}
import org.apache.spark.sql.comet.util.Utils
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.datasources.SchemaColumnConvertNotSupportedException
import org.apache.spark.sql.execution.datasources.parquet.ParquetUtils
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

import com.google.common.primitives.UnsignedLong

import org.apache.comet.CometConf
import org.apache.comet.CometSparkSessionExtensions.{isSpark40Plus, isSpark41Plus}
import org.apache.comet.vector.CometVector

abstract class ParquetReadSuite extends CometTestBase {
  import testImplicits._

  testStandardAndLegacyModes("decimals") {
    Seq(16, 1024).foreach { batchSize =>
      withSQLConf(
        CometConf.COMET_EXEC_ENABLED.key -> false.toString,
        CometConf.COMET_BATCH_SIZE.key -> batchSize.toString) {
        var combinations = Seq((5, 2), (1, 0), (18, 10), (18, 17), (19, 0), (38, 37))
        // If ANSI mode is on, the combination (1, 1) will cause a runtime error. Otherwise, the
        // decimal RDD contains all null values and should be able to read back from Parquet.

        if (!SQLConf.get.ansiEnabled) {
          combinations = combinations ++ Seq((1, 1))
        }
        for ((precision, scale) <- combinations; useDictionary <- Seq(false, true)) {
          withTempPath { dir =>
            val data = makeDecimalRDD(1000, DecimalType(precision, scale), useDictionary)
            data.write.parquet(dir.getCanonicalPath)
            readParquetFile(dir.getCanonicalPath) { df =>
              {
                checkAnswer(df, data.collect().toSeq)
              }
            }
          }
        }
      }
    }
  }

  test("simple count") {
    withParquetTable((0 until 10).map(i => (i, i.toString)), "tbl") {
      assert(sql("SELECT * FROM tbl WHERE _1 % 2 == 0").count() == 5)
    }
  }

  // Spark ignores ARROW:schema during Parquet schema inference:
  // https://github.com/apache/spark/blob/v4.2.0/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/parquet/ParquetFileFormat.scala#L585-L599
  // With binaryAsString, Spark maps unannotated BINARY to StringType:
  // https://github.com/apache/spark/blob/v4.2.0/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/parquet/ParquetSchemaConverter.scala#L344-L350
  test("native scan casts Arrow dictionary binary values with Spark semantics") {
    checkDictionaryBinaryAsString(ArrowType.Binary.INSTANCE, inferSchema = true)
    checkDictionaryBinaryAsString(ArrowType.LargeBinary.INSTANCE, inferSchema = false)
  }

  private def checkDictionaryBinaryAsString(valueType: ArrowType, inferSchema: Boolean): Unit = {
    withTempDir { dir =>
      val path = new Path(dir.toURI.toString, "dictionary-binary.parquet")
      val parquetSchema = MessageTypeParser.parseMessageType("""message root {
          |  optional binary value;
          |}
          |""".stripMargin)
      val arrowField = new ArrowField(
        "value",
        new FieldType(
          true,
          valueType,
          new DictionaryEncoding(0L, false, new ArrowType.Int(32, true))),
        Collections.emptyList[ArrowField]())
      val arrowSchema = new ArrowSchema(Collections.singletonList(arrowField))
      val metadata = Collections.singletonMap(
        "ARROW:schema",
        Base64.getEncoder.encodeToString(arrowSchema.serializeAsMessage()))
      val writer = ExampleParquetWriter
        .builder(path)
        .withType(parquetSchema)
        .withDictionaryEncoding(true)
        .withExtraMetaData(metadata)
        .withConf(spark.sessionState.newHadoopConf())
        .build()

      try {
        Seq(
          Array[Byte](0x66, 0x80.toByte, 0x6f),
          Array[Byte](0x66, 0x80.toByte, 0x6f),
          Array[Byte](0x76, 0x61, 0x6c, 0x69, 0x64)).foreach { bytes =>
          val row = new SimpleGroup(parquetSchema)
          row.add(0, Binary.fromConstantByteArray(bytes))
          writer.write(row)
        }
        writer.write(new SimpleGroup(parquetSchema))
      } finally {
        writer.close()
      }

      withSQLConf(SQLConf.PARQUET_BINARY_AS_STRING.key -> inferSchema.toString) {
        val reader = if (inferSchema) spark.read else spark.read.schema("value string")
        val df = reader.parquet(path.toString)
        val (_, cometPlan) = checkSparkAnswerAndOperator(df)
        assert(
          collect(cometPlan) { case scan: CometNativeScanExec => scan }.nonEmpty,
          "Expected a CometNativeScanExec")
        checkAnswer(
          df.selectExpr("hex(value)", "value IS NULL"),
          Seq(
            Row("66EFBFBD6F", false),
            Row("66EFBFBD6F", false),
            Row("76616C6964", false),
            Row(null, true)))
      }
    }
  }

  // Ignored while Comet is on DataFusion 56: its file-schema coercion reads nested BINARY as
  // Utf8 without validating UTF-8, so the native scan panics in debug builds.
  // Re-enable once https://github.com/apache/datafusion/issues/27065 is fixed.
  // https://github.com/apache/datafusion-comet/issues/7469
  ignore("native scan decodes invalid UTF-8 in nested BINARY read as string") {
    withTempDir { dir =>
      val path = new Path(dir.toURI.toString, "nested-binary.parquet")
      val parquetSchema = MessageTypeParser.parseMessageType("""message root {
          |  optional group arr (LIST) {
          |    repeated group list {
          |      optional binary element;
          |    }
          |  }
          |  optional group st {
          |    optional binary name;
          |  }
          |  optional group m (MAP) {
          |    repeated group key_value {
          |      required binary key;
          |      optional binary value;
          |    }
          |  }
          |  optional int32 id;
          |}
          |""".stripMargin)
      val valid = Binary.fromString("one")
      val invalid = Binary.fromConstantByteArray(Array[Byte](0x41, 0xff.toByte, 0x42))
      // The same bytes with U+FFFD in place of FF: a second map key that decoding would
      // collapse onto the invalid one.
      val replaced = Binary.fromString("A\uFFFDB")
      val writer = createParquetWriter(parquetSchema, path)
      try {
        // Valid values, then a null list element, struct field and map value, then invalid
        // values, then null containers, so one batch mixes nulls, valid and invalid values.
        Seq(Some(valid), None, Some(invalid)).zipWithIndex.foreach { case (value, id) =>
          val row = new SimpleGroup(parquetSchema)
          val arr = row.addGroup("arr")
          arr.addGroup("list").append("element", valid)
          val element = arr.addGroup("list")
          val st = row.addGroup("st")
          val m = row.addGroup("m")
          val entry = m.addGroup("key_value").append("key", value.getOrElse(valid))
          value.foreach { value =>
            element.append("element", value)
            st.append("name", value)
            entry.append("value", value)
          }
          if (value.contains(invalid)) {
            m.addGroup("key_value").append("key", replaced).append("value", valid)
          }
          row.add("id", id)
          writer.write(row)
        }
        val nullContainers = new SimpleGroup(parquetSchema)
        nullContainers.add("id", 3)
        writer.write(nullContainers)
      } finally {
        writer.close()
      }

      val readSchema = "arr array<string>, st struct<name: string>, m map<string, string>, id int"
      // Reads with binaryAsString, then with a read schema that declares the strings.
      Seq(("true", None), ("false", Some(readSchema))).foreach { case (binaryAsString, schema) =>
        withSQLConf(SQLConf.PARQUET_BINARY_AS_STRING.key -> binaryAsString) {
          val reader = schema.map(spark.read.schema(_)).getOrElse(spark.read)
          val df = reader.parquet(path.toString)
          assert(
            df.schema.catalogString ===
              "struct<arr:array<string>,st:struct<name:string>,m:map<string,string>,id:int>")

          // Collected values match Spark, and the scan runs natively.
          val (_, cometPlan) = checkSparkAnswerAndOperator(df)
          assert(
            collect(cometPlan) { case scan: CometNativeScanExec => scan }.nonEmpty,
            s"Expected a CometNativeScanExec:\n${cometPlan.treeString}")

          // Each invalid nested value holds U+FFFD (EF BF BD) in place of FF, except a map
          // key, which keeps its bytes as Spark does: the two keys stay distinct, and looking
          // up the replaced one returns its own value.
          checkAnswer(
            df.where("id = 2")
              .selectExpr(
                "hex(arr[1])",
                "hex(st.name)",
                "hex(map_keys(m)[0])",
                "hex(map_values(m)[0])",
                "size(map_from_entries(map_entries(m)))",
                "m['A\uFFFDB']"),
            Row("41EFBFBD42", "41EFBFBD42", "41FF42", "41EFBFBD42", 2, "one"))
        }
      }
    }
  }

  test("basic data types") {
    Seq(7, 1024).foreach { batchSize =>
      withSQLConf(CometConf.COMET_BATCH_SIZE.key -> batchSize.toString) {
        val data = (-100 to 100).map { i =>
          (
            i % 2 == 0,
            i,
            i.toByte,
            i.toShort,
            i.toLong,
            i.toFloat,
            i.toDouble,
            DateTimeUtils.toJavaDate(i))
        }
        if (!hasUnsignedSmallIntSafetyCheck(conf)) {
          checkParquetScan(data)
        }
        checkParquetFile(data)
      }
    }
  }

  test("basic data types with dictionary") {
    Seq(7, 1024).foreach { batchSize =>
      withSQLConf(CometConf.COMET_BATCH_SIZE.key -> batchSize.toString) {
        val data = (-100 to 100).map(_ % 4).map { i =>
          (
            i % 2 == 0,
            i,
            i.toByte,
            i.toShort,
            i.toLong,
            i.toFloat,
            i.toDouble,
            DateTimeUtils.toJavaDate(i))
        }
        if (!hasUnsignedSmallIntSafetyCheck(conf)) {
          checkParquetScan(data)
        }
        checkParquetFile(data)
      }
    }
  }

  test("basic filters") {
    val data = (-100 to 100).map { i =>
      (
        i % 2 == 0,
        i,
        i.toByte,
        i.toShort,
        i.toLong,
        i.toFloat,
        i.toDouble,
        DateTimeUtils.toJavaDate(i))
    }
    val filter = (row: Row) => row.getBoolean(0)
    if (!hasUnsignedSmallIntSafetyCheck(conf)) {
      checkParquetScan(data, filter)
    }
    checkParquetFile(data, filter)
  }

  test("raw binary test") {
    val data = (1 to 4).map(i => Tuple1(Array.fill(3)(i.toByte)))
    withParquetDataFrame(data) { df =>
      assertResult(data.map(_._1.mkString(",")).sorted) {
        df.collect().map(_.getAs[Array[Byte]](0).mkString(",")).sorted
      }
    }
  }

  test("string") {
    val data = (1 to 4).map(i => Tuple1(i.toString))
    // Property spark.sql.parquet.binaryAsString shouldn't affect Parquet files written by Spark SQL
    // as we store Spark SQL schema in the extra metadata.
    withSQLConf(SQLConf.PARQUET_BINARY_AS_STRING.key -> "false")(checkParquetFile(data))
    withSQLConf(SQLConf.PARQUET_BINARY_AS_STRING.key -> "true")(checkParquetFile(data))
  }

  test("string with dictionary") {
    Seq((100, 5), (1000, 10)).foreach { case (total, divisor) =>
      val data = (1 to total).map(i => Tuple1((i % divisor).toString))
      // Property spark.sql.parquet.binaryAsString shouldn't affect Parquet files written by Spark SQL
      // as we store Spark SQL schema in the extra metadata.
      withSQLConf(SQLConf.PARQUET_BINARY_AS_STRING.key -> "false")(checkParquetFile(data))
      withSQLConf(SQLConf.PARQUET_BINARY_AS_STRING.key -> "true")(checkParquetFile(data))
    }
  }

  test("long string + reserve additional space for value buffer") {
    withSQLConf(CometConf.COMET_BATCH_SIZE.key -> 16.toString) {
      val data = (1 to 100).map(i => (i, i.toString * 10))
      checkParquetFile(data)
    }
  }

  test("timestamp") {
    Seq(true, false).foreach { dictionaryEnabled =>
      withTempDir { dir =>
        val path = new Path(dir.toURI.toString, "part-r-0.parquet")
        val expected = makeRawTimeParquetFile(path, dictionaryEnabled = dictionaryEnabled, 10000)
        readParquetFile(path.toString) { df =>
          checkAnswer(
            df.select($"_0", $"_1", $"_2", $"_3", $"_4", $"_5"),
            expected.map {
              case None =>
                Row(null, null, null, null, null, null)
              case Some(i) =>
                val ts = new java.sql.Timestamp(i)
                val ldt = ts.toLocalDateTime
                  .atZone(ZoneId.systemDefault())
                  .withZoneSameInstant(ZoneOffset.UTC)
                  .toLocalDateTime
                Row(ts, ts, ts, ldt, ts, ldt)
            })
        }
      }
    }
  }

  // https://github.com/apache/datafusion-comet/issues/7213
  test("native scan read failure names only the corrupt file of a multi-file task") {
    val errorClass =
      if (isSpark40Plus) "FAILED_READ_FILE.NO_HINT" else "_LEGACY_ERROR_TEMP_2064"
    withTempDir { dir =>
      // Spark orders a task's files by size, largest first. Make the healthy file the larger one,
      // so the task reads it first and the error cannot just name the task's first file.
      val healthyPath = new Path(dir.toURI.toString, "healthy.parquet")
      makeParquetFileAllPrimitiveTypes(healthyPath, dictionaryEnabled = false, 5000)
      val corruptPath = new Path(dir.toURI.toString, "corrupt.parquet")
      makeParquetFileAllPrimitiveTypes(corruptPath, dictionaryEnabled = false, 1000)
      // Overwrite page data after the magic header and keep the footer, so the file still plans
      // and the native reader fails while decoding it.
      val raf = new java.io.RandomAccessFile(new java.io.File(corruptPath.toUri), "rw")
      try {
        raf.seek(8)
        raf.write(Array.fill[Byte](math.min(2048, (raf.length() / 2).toInt))(0xff.toByte))
      } finally {
        raf.close()
      }

      withSQLConf(
        SQLConf.FILES_MIN_PARTITION_NUM.key -> "1",
        SQLConf.FILES_MAX_PARTITION_BYTES.key -> "134217728") {
        readParquetFile(dir.toString) { df =>
          val scans = collect(df.queryExecution.executedPlan) { case scan: CometNativeScanExec =>
            scan
          }
          // One task reads both files.
          assert(scans.flatMap(_.perPartitionFilePaths.map(_.size)).toSeq == Seq(2))
          val error = intercept[SparkException](df.collect())
          val chain = causeChain(error)
          val readError = chain
            .collectFirst {
              case e: SparkThrowable if e.getErrorClass == errorClass => e
            }
            .getOrElse(fail(s"Expected $errorClass in:\n  ${chain.mkString("\n  ")}"))
          // Path normalizes file:/// and file:/ spellings of the same file.
          assert(new Path(readError.getMessageParameters.get("path")) == corruptPath, readError)
        }
      }
    }
  }

  // https://github.com/apache/datafusion-comet/issues/4316
  test("native scan schema conversion error names the file that cannot be converted") {
    withTempDir { dir =>
      val goodDir = new File(dir, "good").getCanonicalPath
      val badDir = new File(dir, "bad").getCanonicalPath
      // The good file is larger, so the task reads it before the bad one.
      spark.range(5000).selectExpr("CAST(id AS INT) AS a").coalesce(1).write.parquet(goodDir)
      Seq("x").toDF("a").coalesce(1).write.parquet(badDir)
      val badFile = new File(badDir).listFiles().map(_.getName).find(_.endsWith(".parquet")).get

      withSQLConf(
        SQLConf.FILES_MIN_PARTITION_NUM.key -> "1",
        SQLConf.FILES_MAX_PARTITION_BYTES.key -> "134217728") {
        val df = spark.read.schema("a int").parquet(goodDir, badDir)
        assert(collect(df.queryExecution.executedPlan) { case s: CometNativeScanExec =>
          s
        }.nonEmpty)
        val error = intercept[SparkException](df.collect())
        val messages = causeChain(error).map(e => String.valueOf(e.getMessage))
        val chain = messages.mkString("\n  ")
        assert(
          causeChain(error).exists(_.isInstanceOf[SchemaColumnConvertNotSupportedException]),
          chain)
        // Spark 3.5 says "Parquet column cannot be converted in file <path>", and Spark 4 raises
        // FAILED_READ_FILE.PARQUET_COLUMN_DATA_TYPE_MISMATCH naming the file.
        assert(
          messages.exists(_.contains(badFile)),
          s"Expected the error to name $badFile:\n  $chain")
        assert(!messages.exists(_.contains(goodDir)), s"Expected only the bad file:\n  $chain")
      }
    }
  }

  test("TIMESTAMP_MILLIS overflow fails in native scan") {
    // Spark routes both TimestampType and TimestampNTZType through LongAsMicrosUpdater:
    // https://github.com/apache/spark/blob/v4.2.0/sql/core/src/main/java/org/apache/spark/sql/execution/datasources/parquet/ParquetVectorUpdaterFactory.java#L140-L164
    // The updater calls checked millisToMicros for direct and dictionary values:
    // https://github.com/apache/spark/blob/v4.2.0/sql/core/src/main/java/org/apache/spark/sql/execution/datasources/parquet/ParquetVectorUpdaterFactory.java#L800-L833
    // Matches Spark's positive and negative overflow cases:
    // https://github.com/apache/spark/blob/v4.2.0/sql/core/src/test/resources/sql-tests/inputs/timestamp.sql#L74-L83
    val errorClass =
      if (isSpark40Plus) "FAILED_READ_FILE.NO_HINT" else "_LEGACY_ERROR_TEMP_2064"

    Seq(false, true).foreach { dictionaryEnabled =>
      Seq(92233720368547758L, -92233720368547758L).foreach { millis =>
        withTempDir { dir =>
          val path = new Path(dir.toURI.toString, "bad timestamp%.parquet")
          val healthyPath = new Path(dir.toURI.toString, "healthy.parquet")
          val schema = MessageTypeParser.parseMessageType("""
            |message root {
            |  optional int64 ts(TIMESTAMP_MILLIS);
            |  optional int64 ts_ntz(TIMESTAMP(MILLIS,false));
            |  optional group s {
            |    optional int64 ts(TIMESTAMP_MILLIS);
            |    optional int64 ts_ntz(TIMESTAMP(MILLIS,false));
            |  }
            |  optional group a (LIST) {
            |    repeated group list {
            |      optional int64 element(TIMESTAMP_MILLIS);
            |    }
            |  }
            |  optional group m (MAP) {
            |    repeated group key_value {
            |      required int64 key(TIMESTAMP_MILLIS);
            |      optional int64 value(TIMESTAMP(MILLIS,false));
            |    }
            |  }
            |}
            |""".stripMargin)
          val writer = createParquetWriter(schema, path, dictionaryEnabled)
          // A single row falls back to PLAIN even with dictionary encoding enabled, because
          // a one-entry dictionary page is not smaller than the raw values. Write enough
          // repeated rows for the writer to keep dictionary-encoded data pages.
          (0 until 16).foreach { _ =>
            val record = new SimpleGroup(schema)
            record.add(0, millis)
            record.add(1, millis)
            val nested = record.addGroup(2)
            nested.add(0, millis)
            nested.add(1, millis)
            record.addGroup(3).addGroup(0).add(0, millis)
            val entry = record.addGroup(4).addGroup(0)
            entry.add(0, millis)
            entry.add(1, millis)
            writer.write(record)
          }
          writer.close()

          // Spark orders a task's files by size, largest first. Make the healthy file the larger
          // one, so the task reads it before the failing file and the error cannot just name the
          // task's first file.
          val healthyWriter = createParquetWriter(schema, healthyPath, dictionaryEnabled)
          (0 until 2000).foreach { i =>
            val healthyRecord = new SimpleGroup(schema)
            healthyRecord.add(0, i.toLong)
            healthyRecord.add(1, i.toLong)
            healthyWriter.write(healthyRecord)
          }
          healthyWriter.close()

          val footerReader = org.apache.parquet.hadoop.ParquetFileReader.open(
            org.apache.parquet.hadoop.util.HadoopInputFile
              .fromPath(path, spark.sessionState.newHadoopConf()))
          try {
            footerReader.getFooter.getBlocks.forEach { block =>
              block.getColumns.forEach { column =>
                assert(
                  column.getEncodingStats.hasDictionaryEncodedPages == dictionaryEnabled,
                  s"expected hasDictionaryEncodedPages=$dictionaryEnabled " +
                    s"for column ${column.getPath}")
              }
            }
          } finally {
            footerReader.close()
          }

          Seq(false, true).foreach { ansiEnabled =>
            withSQLConf(
              SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString,
              SQLConf.FILES_MIN_PARTITION_NUM.key -> "1",
              SQLConf.FILES_MAX_PARTITION_BYTES.key -> "134217728") {
              readParquetFile(dir.toString) { df =>
                val queries = Seq("ts", "ts_ntz", "s", "s.ts", "s.ts_ntz", "a", "m")
                  .map(column => df.select(column)) :+ df.select("ts").repartition(1)
                queries.foreach { selected =>
                  val scans = collect(selected.queryExecution.executedPlan) {
                    case scan: CometNativeScanExec => scan
                  }
                  assert(scans.nonEmpty)
                  scans.foreach { scan =>
                    assert(scan.perPartitionFilePaths.length == 1)
                    assert(scan.perPartitionFilePaths.head.size == 2)
                    assert(
                      new java.net.URI(scan.perPartitionFilePaths.head.head) == healthyPath.toUri)
                  }

                  val error = checkSparkError(selected, errorClass)
                  assert(new java.net.URI(error.getMessageParameters.get("path")) == path.toUri)
                  assert(error.getCause.getClass == classOf[ArithmeticException])
                  assert(error.getCause.getMessage == "long overflow")
                }
              }
            }
          }
        }
      }
    }
  }

  test("TIMESTAMP_MILLIS overflow after the first batch of a file") {
    // Spark 3.5 wraps a reader error in cannotReadFilesError only while FileScanRDD reads
    // the first batch of a file split. A later batch throws from hasNext without the wrapper:
    // https://github.com/apache/spark/blob/v3.5.9/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/FileScanRDD.scala#L126-L132
    // https://github.com/apache/spark/blob/v3.5.9/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/FileScanRDD.scala#L285-L298
    // Spark 4.x wraps every batch through attachFilePath, as Comet does on every version:
    // https://github.com/apache/spark/blob/v4.1.3/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/FileScanRDD.scala#L133-L143
    val errorClass =
      if (isSpark40Plus) "FAILED_READ_FILE.NO_HINT" else "_LEGACY_ERROR_TEMP_2064"

    withTempDir { dir =>
      val path = new Path(dir.toURI.toString, "part-r-0.parquet")
      val schema = MessageTypeParser.parseMessageType("""
          |message root {
          |  optional int64 ts(TIMESTAMP_MILLIS);
          |}
          |""".stripMargin)
      val writer = createParquetWriter(schema, path)
      (0 to 5000).foreach { i =>
        val record = new SimpleGroup(schema)
        record.add(0, if (i == 5000) 92233720368547758L else i.toLong)
        writer.write(record)
      }
      writer.close()

      // One row group read in 4096-row batches puts row 5000 in the second batch of both readers.
      withSQLConf(
        SQLConf.PARQUET_VECTORIZED_READER_BATCH_SIZE.key -> "4096",
        CometConf.COMET_BATCH_SIZE.key -> "4096") {
        readParquetFile(path.toString) { df =>
          val error = if (isSpark40Plus) {
            checkSparkError(df, errorClass)
          } else {
            checkCometOperators(stripAQEPlan(df.queryExecution.executedPlan))
            val (sparkError, cometError) = checkSparkAnswerMaybeThrows(df)
            // Spark's job failure is caused by the bare overflow. Comet's is caused by the
            // file-read error, which adds one SparkException above the overflow.
            val sparkCauses = causeChain(sparkError.getOrElse(fail("Spark did not fail")))
            val cometCauses = causeChain(cometError.getOrElse(fail("Comet did not fail")))
            assert(
              sparkCauses.map(_.getClass) ==
                Seq(classOf[SparkException], classOf[ArithmeticException]))
            assert(sparkCauses.last.getMessage == "long overflow")
            assert(cometCauses.map(_.getClass) ==
              Seq(classOf[SparkException], classOf[SparkException], classOf[ArithmeticException]))
            cometCauses(1).asInstanceOf[SparkException]
          }
          assert(error.getErrorClass == errorClass)
          assert(new java.net.URI(error.getMessageParameters.get("path")) == path.toUri)
          assert(error.getCause.getClass == classOf[ArithmeticException])
          assert(error.getCause.getMessage == "long overflow")
        }
      }
    }
  }

  test("filtered TIMESTAMP_MILLIS scans do not convert values Spark can skip") {
    Seq(false, true).foreach { dictionaryEnabled =>
      withTempDir { dir =>
        val path = new Path(dir.toURI.toString, "part-r-0.parquet")
        val schema = MessageTypeParser.parseMessageType("""
          |message root {
          |  optional int32 id;
          |  optional int64 ts(TIMESTAMP_MILLIS);
          |  optional group s {
          |    optional int64 ts(TIMESTAMP_MILLIS);
          |  }
          |}
          |""".stripMargin)
        val writer = createParquetWriter(schema, path, dictionaryEnabled)
        (0 until 32).foreach { i =>
          val record = new SimpleGroup(schema)
          record.add(0, if (i % 2 == 0) 1 else 3)
          // Milliseconds that overflow Long when converted to microseconds
          record.add(1, 9223372036854776L)
          record.addGroup(2).add(0, 9223372036854776L)
          writer.write(record)
        }
        writer.close()

        val footerReader = org.apache.parquet.hadoop.ParquetFileReader.open(
          org.apache.parquet.hadoop.util.HadoopInputFile
            .fromPath(path, spark.sessionState.newHadoopConf()))
        try {
          val idEncoding =
            footerReader.getFooter.getBlocks.get(0).getColumns.get(0).getEncodingStats
          assert(idEncoding.hasDictionaryEncodedPages == dictionaryEnabled)
          assert(!dictionaryEnabled || !idEncoding.hasNonDictionaryEncodedPages)
        } finally {
          footerReader.close()
        }

        def timestampIn(size: Int): String =
          (0 until size)
            .map(i => f"timestamp'1970-01-01 00:00:$i%02d'")
            .mkString("ts IN (", ", ", ")")

        val predicates = Seq(
          "ts < timestamp'1970-01-01 00:00:00'",
          timestampIn(20),
          timestampIn(21),
          "ts <=> timestamp'1970-01-01 00:00:00'",
          "s.ts < timestamp'1970-01-01 00:00:00'",
          "id < 0") ++ (if (dictionaryEnabled) Seq("id = 2") else Seq.empty)
        Seq(false, true).foreach { ansiEnabled =>
          Seq(false, true).foreach { rowFilterPushdown =>
            withSQLConf(
              SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString,
              CometConf.COMET_PARQUET_ROW_FILTER_PUSHDOWN_ENABLED.key ->
                rowFilterPushdown.toString) {
              readParquetFile(path.toString) { df =>
                predicates.foreach { predicate =>
                  val filtered = df.where(predicate)
                  assert(collect(filtered.queryExecution.executedPlan) {
                    case _: CometNativeScanExec => true
                  }.nonEmpty)
                  checkSparkAnswer(filtered)
                }

                if (CometConf.COMET_SCHEMA_EVOLUTION_ENABLED) {
                  val widenedSchema = StructType(
                    Seq(
                      StructField("id", LongType),
                      StructField("ts", TimestampType),
                      StructField("s", StructType(Seq(StructField("ts", TimestampType))))))
                  readParquetFile(path.toString, Some(widenedSchema)) { widened =>
                    checkSparkAnswer(widened.where("id < 0").select("ts"))
                  }
                }
              }
            }
          }
        }

        withSQLConf(
          SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> "true",
          "spark.comet.expression.IsNull.enabled" -> "false") {
          readParquetFile(path.toString) { df =>
            val filtered = df.where("id IS NULL").select("ts")
            assert(collect(filtered.queryExecution.executedPlan) { case _: CometNativeScanExec =>
              true
            }.nonEmpty)
            checkSparkAnswer(filtered)
          }
        }

        if (isSpark40Plus && dictionaryEnabled) {
          withTempView("timestamp_millis_lookup") {
            Seq(2).toDF("k").createOrReplaceTempView("timestamp_millis_lookup")
            withSQLConf("spark.comet.expression.EqualNullSafe.enabled" -> "false") {
              readParquetFile(path.toString) { df =>
                val filtered = df
                  .where("id <=> (SELECT max(k) FROM timestamp_millis_lookup)")
                  .select("ts")
                assert(collect(filtered.queryExecution.executedPlan) {
                  case _: CometNativeScanExec => true
                }.nonEmpty)
                checkSparkAnswer(filtered)
              }
            }
          }
        }
      }
    }
  }

  test("filtered TIMESTAMP_MILLIS scan preserves empty NOT IN null semantics") {
    withTempDir { dir =>
      val path = new Path(dir.toURI.toString, "part-r-0.parquet")
      val schema = MessageTypeParser.parseMessageType("""
        |message root {
        |  optional int64 ts(TIMESTAMP_MILLIS);
        |}
        |""".stripMargin)
      val writer = createParquetWriter(schema, path)
      writer.write(new SimpleGroup(schema))
      val epoch = new SimpleGroup(schema)
      epoch.add(0, 0L)
      writer.write(epoch)
      writer.close()

      Seq(false, true).foreach { rowFilterPushdown =>
        withSQLConf(
          SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
            Seq(ConvertToLocalRelation.ruleName, OptimizeIn.ruleName).mkString(","),
          "spark.sql.legacy.nullInEmptyListBehavior" -> "false",
          CometConf.COMET_PARQUET_ROW_FILTER_PUSHDOWN_ENABLED.key -> rowFilterPushdown.toString) {
          readParquetFile(path.toString) { df =>
            val filtered = df.filter(!df("ts").isin())
            assert(collect(filtered.queryExecution.executedPlan) { case _: CometNativeScanExec =>
              true
            }.nonEmpty)
            checkSparkAnswer(filtered)
          }
        }
      }
    }
  }

  test("timestamp as int96") {
    import testImplicits._

    val N = 100
    val ts = "2020-01-01 01:02:03.123456"
    Seq(false, true).foreach { dictionaryEnabled =>
      Seq(false, true).foreach { conversionEnabled =>
        withSQLConf(
          SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "INT96",
          SQLConf.PARQUET_INT96_TIMESTAMP_CONVERSION.key -> conversionEnabled.toString) {
          withTempPath { path =>
            Seq
              .tabulate(N)(_ => ts)
              .toDF("ts1")
              .select($"ts1".cast("timestamp").as("ts"))
              .repartition(1)
              .write
              .option("parquet.enable.dictionary", dictionaryEnabled)
              .parquet(path.getCanonicalPath)

            checkAnswer(
              spark.read.parquet(path.getCanonicalPath).select($"ts".cast("string")),
              Seq.tabulate(N)(_ => Row(ts)))
          }
        }
      }
    }
  }

  test("batch paging on basic types") {
    Seq(1, 2, 4, 9).foreach { batchSize =>
      withSQLConf(CometConf.COMET_BATCH_SIZE.key -> batchSize.toString) {
        val data = (1 to 10).map(i => (i, i.toByte, i.toShort, i.toFloat, i.toDouble, i.toString))
        checkParquetFile(data)
      }
    }
  }

  test("nulls") {
    val allNulls = (
      null.asInstanceOf[java.lang.Boolean],
      null.asInstanceOf[Integer],
      null.asInstanceOf[java.lang.Long],
      null.asInstanceOf[java.lang.Float],
      null.asInstanceOf[java.lang.Double],
      null.asInstanceOf[java.lang.String])

    withParquetDataFrame(allNulls :: Nil) { df =>
      val rows = df.collect()
      assert(rows.length === 1)
      assert(rows.head === Row(Seq.fill(6)(null): _*))
      assert(df.where("_1 is null").count() == 1)
    }
  }

  test("mixed nulls and non-nulls") {
    val rand = new scala.util.Random(42)
    val data = (0 to 100).map { i =>
      val row: (Boolean, Integer, java.lang.Long, java.lang.Float, java.lang.Double, String) = {
        if (rand.nextBoolean()) {
          (i % 2 == 0, i, i.toLong, i.toFloat, i.toDouble, i.toString)
        } else {
          (
            null.asInstanceOf[java.lang.Boolean],
            null.asInstanceOf[Integer],
            null.asInstanceOf[java.lang.Long],
            null.asInstanceOf[java.lang.Float],
            null.asInstanceOf[java.lang.Double],
            null.asInstanceOf[String])
        }
      }
      row
    }
    checkParquetFile(data)
  }

  test("vector reloading with all non-null values") {
    def makeRawParquetFile(
        path: Path,
        dictionaryEnabled: Boolean,
        n: Int,
        numNonNulls: Int): Seq[Option[Int]] = {
      val schemaStr =
        """
          |message root {
          | optional int32 _1;
          |}
        """.stripMargin

      val schema = MessageTypeParser.parseMessageType(schemaStr)
      val writer = createParquetWriter(schema, path, dictionaryEnabled = dictionaryEnabled)

      val expected = (0 until n).map { i =>
        if (i >= numNonNulls) {
          None
        } else {
          Some(i)
        }
      }
      expected.foreach { opt =>
        val record = new SimpleGroup(schema)
        opt match {
          case Some(i) =>
            record.add(0, i)
          case _ =>
        }
        writer.write(record)
      }

      writer.close()
      expected
    }

    Seq(2, 99, 1024).foreach { numNonNulls =>
      withTempDir { dir =>
        val path = new Path(dir.toURI.toString, "part-r-0.parquet")
        val expected = makeRawParquetFile(path, dictionaryEnabled = false, 1024, numNonNulls)
        withSQLConf(CometConf.COMET_BATCH_SIZE.key -> "2") {
          readParquetFile(path.toString) { df =>
            checkAnswer(
              df,
              expected.map {
                case None =>
                  Row(null)
                case Some(i) =>
                  Row(i)
              })
          }
        }
      }
    }
  }

  test("test lazy materialization skipping") {
    def makeRawParquetFile(
        path: Path,
        dictionaryEnabled: Boolean,
        pageSize: Int,
        pageRowCountLimit: Int,
        expected: Seq[Row]): Unit = {
      val schemaStr =
        """
          |message root {
          |  optional int32   _1;
          |  optional binary  _2(UTF8);
          |}
        """.stripMargin

      val schema = MessageTypeParser.parseMessageType(schemaStr)
      val writer = createParquetWriter(
        schema,
        path,
        dictionaryEnabled = dictionaryEnabled,
        pageSize = pageSize,
        dictionaryPageSize = pageSize,
        pageRowCountLimit = pageRowCountLimit)

      expected.foreach { row =>
        val record = new SimpleGroup(schema)
        record.add(0, row.getInt(0))
        record.add(1, row.getString(1))
        writer.write(record)
      }

      writer.close()
    }

    val skip = Row(0, "a") // row to skip by lazy materialization
    val read = Row(1, "b") // row not to skip
    // The initial page row count is always 100 in ParquetWriter, even with pageRowCountLimit config
    // Thus, use this header to fill in the first 100
    val header = Seq.fill(100)(skip)

    val expected = Seq( // spotless:off
      read, read, read, read, // read all rows in the page
      skip, skip, skip, skip, // skip all rows in the page
      skip, skip, skip, skip, // consecutively skip all rows in the page
      read, skip, skip, read, // skip middle rows in the page
      skip, read, read, skip, // read middle rows in the page
      skip, read, skip, read, // skip and read in turns
      read, skip, read, skip // skip and read in turns
    ) // spotless:on

    withTempDir { dir =>
      val path = new Path(dir.toURI.toString, "part-r-0.parquet")
      withSQLConf(
        CometConf.COMET_BATCH_SIZE.key -> "4",
        CometConf.COMET_EXEC_ENABLED.key -> "false") {
        makeRawParquetFile(path, dictionaryEnabled = false, 1024, 4, header ++ expected)
        readParquetFile(path.toString) { df =>
          checkAnswer(df.filter("_1 != 0"), expected.filter(_.getInt(0) != 0))
        }
      }
    }
  }

  test("test multiple pages with mixed PLAIN_DICTIONARY and PLAIN encoding") {
    // TODO: consider merging this with the same method above
    def makeRawParquetFile(path: Path, n: Int): Seq[Option[Int]] = {
      val dictionaryPageSize = 1024
      val pageRowCount = 500
      val schemaStr =
        """
          |message root {
          |  optional boolean _1;
          |  optional int32   _2(INT_8);
          |  optional int32   _3(INT_16);
          |  optional int32   _4;
          |  optional int64   _5;
          |  optional float   _6;
          |  optional double  _7;
          |  optional binary  _8(UTF8);
          |}
        """.stripMargin

      val schema = MessageTypeParser.parseMessageType(schemaStr)
      val writer = createParquetWriter(
        schema,
        path,
        dictionaryEnabled = true,
        dictionaryPageSize = dictionaryPageSize,
        pageRowCountLimit = pageRowCount)

      val rand = new scala.util.Random(42)
      val expected = (0 until n).map { i =>
        // use a single value for the first page, to make sure dictionary encoding kicks in
        val value = if (i < pageRowCount) i % 8 else i
        if (rand.nextBoolean()) None
        else Some(value)
      }

      expected.foreach { opt =>
        val record = new SimpleGroup(schema)
        opt match {
          case Some(i) =>
            record.add(0, i % 2 == 0)
            record.add(1, i.toByte.toInt)
            record.add(2, i.toShort.toInt)
            record.add(3, i)
            record.add(4, i.toLong)
            record.add(5, i.toFloat)
            record.add(6, i.toDouble)
            record.add(7, i.toString * 100)
          case _ =>
        }
        writer.write(record)
      }

      writer.close()
      expected
    }

    Seq(16, 128).foreach { batchSize =>
      withSQLConf(CometConf.COMET_BATCH_SIZE.key -> batchSize.toString) {
        withTempDir { dir =>
          val path = new Path(dir.toURI.toString, "part-r-0.parquet")
          val expected = makeRawParquetFile(path, 10000)
          readParquetFile(path.toString) { df =>
            checkAnswer(
              df,
              expected.map {
                case None =>
                  Row(null, null, null, null, null, null, null, null)
                case Some(i) =>
                  Row(
                    i % 2 == 0,
                    i.toByte,
                    i.toShort,
                    i,
                    i.toLong,
                    i.toFloat,
                    i.toDouble,
                    i.toString * 100)
              })
          }
        }
      }
    }
  }

  test("skip vector re-loading") {
    Seq(false, true).foreach { enableDictionary =>
      withSQLConf(
        CometConf.COMET_BATCH_SIZE.key -> 7.toString,
        CometConf.COMET_EXEC_ENABLED.key -> "true") {
        // Make sure this works with Comet native execution too
        val data = (1 to 100)
          .map(_ % 5) // trigger dictionary encoding
          .map(i => (i, i.toByte, i.toShort, i.toFloat, i.toDouble, i.toString))
        withParquetTable(data, "tbl", withDictionary = enableDictionary) {
          val df = sql("SELECT count(*) FROM tbl WHERE _1 >= 0")
          checkAnswer(df, Row(100) :: Nil)
        }
      }
    }
  }

  test("partition columns - multiple batch") {
    withSQLConf(
      CometConf.COMET_BATCH_SIZE.key -> 7.toString,
      CometConf.COMET_EXEC_ENABLED.key -> "false",
      CometConf.COMET_ENABLED.key -> "true") {
      Seq("a", null).foreach { partValue =>
        withTempPath { dir =>
          (1 to 100)
            .map(v => (partValue.asInstanceOf[String], v))
            .toDF("pcol", "col")
            .repartition(1)
            .write
            .format("parquet")
            .partitionBy("pcol")
            .save(dir.getCanonicalPath)
          val df = spark.read.format("parquet").load(dir.getCanonicalPath)
          assert(df.filter("col > 90").count() == 10)
        }
      }
    }
  }

  test("read _metadata constant columns via native scan") {
    // TODO(https://github.com/apache/datafusion-comet/issues/3432): `_metadata.row_index` is
    // generated per row by the reader, not constant per file, so it needs DataFusion's
    // virtual-column mechanism rather than the partition-value path used here. Not covered.
    // file_block_start and file_block_length fall back; see the test below.
    withTempPath { dir =>
      (1 to 100).toDF("id").repartition(1).write.parquet(dir.getCanonicalPath)
      val df = spark.read
        .parquet(dir.getCanonicalPath)
        .select(
          $"id",
          $"_metadata.file_path",
          $"_metadata.file_name",
          $"_metadata.file_size",
          $"_metadata.file_modification_time")
      checkSparkAnswerAndOperator(df)
    }
  }

  test("_metadata.file_block_start and file_block_length fall back to Spark") {
    // When Spark splits a file, DataFusion keeps a row group in the split that holds its first
    // page and Spark keeps it in the split that holds its midpoint, so these per-split values
    // would be wrong for some rows if the scan ran natively (#6505).
    withSQLConf(SQLConf.FILES_MAX_PARTITION_BYTES.key -> "4096") {
      withTempPath { dir =>
        spark
          .range(0, 5000)
          .selectExpr("id", "concat('value_', cast(id as string)) as s")
          .coalesce(1)
          .write
          .parquet(dir.getCanonicalPath)
        withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
          assert(
            spark.read.parquet(dir.getCanonicalPath).rdd.getNumPartitions > 1,
            "the file has to be split across partitions for this test to mean anything")
        }

        val df = spark.read.parquet(dir.getCanonicalPath)
        for (column <- Seq("file_block_start", "file_block_length")) {
          checkSparkAnswerAndFallbackReason(
            df.select($"id", $"s", $"_metadata.$column"),
            s"Metadata column(s) $column is not supported")
        }
        // The per-file constants don't depend on which split reads a row group.
        checkSparkAnswerAndOperator(
          df.select($"id", $"s", $"_metadata.file_path", $"_metadata.file_size"))
      }
    }
  }

  /**
   * Two tiny files easily fit in one Spark partition by data volume, but
   * spark.sql.files.minPartitionNum defaults to the session's target parallelism, which pushes
   * maxSplitBytes down to spark.sql.files.openCostInBytes; a single file's own virtual open-cost
   * surcharge then already consumes that budget, so Spark schedules one file per task instead of
   * packing both together. Forcing minPartitionNum to 1 is what actually gets both files into one
   * partition, so partition2Proto's multi-file loop is exercised instead of one file per task.
   */
  private val forceSinglePartitionConf: (String, String) =
    SQLConf.FILES_MIN_PARTITION_NUM.key -> "1"

  /**
   * Writes two Parquet files with distinct row counts (and thus distinct file sizes) into `dir`,
   * and returns their (file_path, file_size) pairs sorted by size. Discovers them with Comet
   * disabled so the tests below filter on ground truth rather than hardcoded assumptions.
   */
  private def writeTwoFilesAndDiscoverMetadata(dir: File): Array[(String, Long)] = {
    (1 to 5).toDF("id").repartition(1).write.mode("overwrite").parquet(dir.getCanonicalPath)
    (1000 to 1999).toDF("id").repartition(1).write.mode("append").parquet(dir.getCanonicalPath)
    var files: Array[(String, Long)] = null
    withSQLConf(forceSinglePartitionConf) {
      assert(
        spark.read.parquet(dir.getCanonicalPath).rdd.getNumPartitions == 1,
        "expected both files to be packed into the same Spark partition, to exercise " +
          "partition2Proto's multi-file loop rather than one file per task")
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        files = spark.read
          .parquet(dir.getCanonicalPath)
          .select($"_metadata.file_path", $"_metadata.file_size")
          .distinct()
          .as[(String, Long)]
          .collect()
          .sortBy(_._2)
      }
    }
    files
  }

  test("filter on _metadata.file_size selects rows from the matching file only") {
    withTempPath { dir =>
      val files = writeTwoFilesAndDiscoverMetadata(dir)
      assert(files.length == 2, s"expected two distinct files, got ${files.toSeq}")
      val (_, smallerSize) = files(0)

      withSQLConf(forceSinglePartitionConf) {
        val df = spark.read
          .parquet(dir.getCanonicalPath)
          .filter($"_metadata.file_size" === smallerSize)
          .select($"id")
        checkSparkAnswerAndOperator(df)
      }
    }
  }

  test("filter on _metadata.file_size using a range predicate") {
    withTempPath { dir =>
      val files = writeTwoFilesAndDiscoverMetadata(dir)
      val (_, smallerSize) = files(0)

      withSQLConf(forceSinglePartitionConf) {
        val df = spark.read
          .parquet(dir.getCanonicalPath)
          .filter($"_metadata.file_size" > smallerSize)
          .select($"id")
        checkSparkAnswerAndOperator(df)
      }
    }
  }

  test("filter combining _metadata column and a data column") {
    withTempPath { dir =>
      val files = writeTwoFilesAndDiscoverMetadata(dir)
      val (_, largerSize) = files(1)

      withSQLConf(forceSinglePartitionConf) {
        val df = spark.read
          .parquet(dir.getCanonicalPath)
          .filter($"_metadata.file_size" === largerSize && $"id" > 1500)
          .select($"id")
        checkSparkAnswerAndOperator(df)
      }
    }
  }

  test("filter on _metadata.file_path exact match") {
    withTempPath { dir =>
      val files = writeTwoFilesAndDiscoverMetadata(dir)
      val (targetPath, _) = files(0)

      withSQLConf(forceSinglePartitionConf) {
        val df = spark.read
          .parquet(dir.getCanonicalPath)
          .filter($"_metadata.file_path" === targetPath)
          .select($"id")
        checkSparkAnswerAndOperator(df)
      }
    }
  }

  test("read _metadata constant columns together with a real Hive partition column") {
    withTempPath { dir =>
      Seq((1, "a"), (2, "a"), (3, "b"), (4, "b"))
        .toDF("id", "pcol")
        .repartition(1)
        .write
        .partitionBy("pcol")
        .parquet(dir.getCanonicalPath)
      val df = spark.read
        .parquet(dir.getCanonicalPath)
        .select($"id", $"pcol", $"_metadata.file_path", $"_metadata.file_size")
      checkSparkAnswerAndOperator(df)
    }
  }

  test("filter combining a real Hive partition column and a metadata column") {
    withTempPath { dir =>
      Seq((1, "a"), (2, "a"), (3, "b"), (4, "b"))
        .toDF("id", "pcol")
        .repartition(1)
        .write
        .partitionBy("pcol")
        .parquet(dir.getCanonicalPath)
      val df = spark.read
        .parquet(dir.getCanonicalPath)
        .filter($"pcol" === "b" && $"_metadata.file_size" > 0)
        .select($"id")
      checkSparkAnswerAndOperator(df)
    }
  }

  test("_metadata.file_path and file_name are url-encoded for a directory with a space") {
    withTempDir { parent =>
      val dir = new File(parent, "dir with space")
      (1 to 10).toDF("id").repartition(1).write.parquet(dir.getCanonicalPath)
      val df = spark.read
        .parquet(dir.getCanonicalPath)
        .select($"id", $"_metadata.file_path", $"_metadata.file_name")
      checkSparkAnswerAndOperator(df)
    }
  }

  test("_metadata column does not collide with a data column of the same name") {
    withTempPath { dir =>
      Seq((1L, 10), (2L, 20))
        .toDF("file_size", "x")
        .repartition(1)
        .write
        .parquet(dir.getCanonicalPath)
      val df = spark.read
        .parquet(dir.getCanonicalPath)
        .select($"file_size", $"x", $"_metadata.file_size".as("meta_size"))
      checkSparkAnswerAndOperator(df)
    }
  }

  test("_metadata column does not collide with a partition column of the same name") {
    withTempPath { dir =>
      Seq((1, 100L), (2, 200L))
        .toDF("id", "file_size")
        .repartition(1)
        .write
        .partitionBy("file_size")
        .parquet(dir.getCanonicalPath)
      val df = spark.read
        .parquet(dir.getCanonicalPath)
        .select($"id", $"file_size", $"_metadata.file_size")
      checkSparkAnswerAndOperator(df)
    }
  }

  test("fix: string partition column with incorrect offset buffer") {
    def makeRawParquetFile(
        path: Path,
        dictionaryEnabled: Boolean,
        n: Int,
        pageSize: Int): Seq[Option[Int]] = {
      val schemaStr =
        """
          |message root {
          |  optional binary                  _1(UTF8);
          |}
    """.stripMargin

      val schema = MessageTypeParser.parseMessageType(schemaStr)
      val writer = createParquetWriter(
        schema,
        path,
        dictionaryEnabled = dictionaryEnabled,
        pageSize = pageSize,
        dictionaryPageSize = pageSize,
        rowGroupSize = 1024 * 128)

      val rand = new scala.util.Random(42)
      val expected = (0 until n).map { i =>
        if (rand.nextBoolean()) {
          None
        } else {
          Some(i)
        }
      }
      expected.foreach { opt =>
        val record = new SimpleGroup(schema)
        opt match {
          case Some(i) =>
            record.add(0, i.toString * 48)
          case _ =>
        }
        writer.write(record)
      }

      writer.close()
      expected
    }

    withTable("tbl") {
      withTempDir { dir =>
        val path = new Path(dir.toURI.toString, "part-r-0.parquet")
        makeRawParquetFile(path, false, 10000, 128)

        sql("CREATE TABLE tbl (value STRING, p STRING) USING PARQUET PARTITIONED BY (p) ")
        sql(s"ALTER TABLE tbl ADD PARTITION (p='a') LOCATION '$dir'")
        assert(sql("SELECT DISTINCT p FROM tbl").count() == 1)
      }
    }

  }

  test("missing columns") {
    withTempPath { dir =>
      Seq("a", "b").toDF("col1").write.parquet(dir.getCanonicalPath)

      // Create a schema where `col2` doesn't exist in the file schema
      var schema =
        StructType(Seq(StructField("col1", StringType), StructField("col2", IntegerType)))
      var df = spark.read.schema(schema).parquet(dir.getCanonicalPath)
      checkAnswer(df, Row("a", null) :: Row("b", null) :: Nil)

      // Should be the same when the missing column is at the beginning of the schema

      schema = StructType(Seq(StructField("col0", BooleanType), StructField("col1", StringType)))
      df = spark.read.schema(schema).parquet(dir.getCanonicalPath)
      checkAnswer(df, Row(null, "a") :: Row(null, "b") :: Nil)
    }
  }

  test("nested struct with new child field") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath

      val df1 = sql("SELECT 1 c1, named_struct('c3', 2, 'c4', named_struct('c5', 3, 'c6', 4)) c2")
      val df2 = sql(
        "SELECT 1 c1, named_struct('c3', 2, 'c4', named_struct('c5', 3, 'c6', 4, 'c7', 5)) c2")
      val dir1 = s"$path${File.separator}part=one"
      val dir2 = s"$path${File.separator}part=two"

      df1.write.parquet(dir1)
      df2.write.parquet(dir2)

      var df = spark.read
        .schema(df2.schema)
        .load(path)
        .select($"c1", $"c2.c3")

      // read a leaf field
      val expected1 =
        Seq(Row(1, 2), Row(1, 2))
      checkAnswer(df, expected1)

      // read a struct field
      df = spark.read
        .schema(df2.schema)
        .load(path)
        .select($"c1", $"c2")
      val expected2 =
        Seq(Row(1, Row(2, Row(3, 4, null))), Row(1, Row(2, Row(3, 4, 5))))
      checkAnswer(df, expected2)

      // read a missing field
      df = spark.read
        .schema(df2.schema)
        .load(path)
        .select($"c1", $"c2.c4.c7")
      val expected3 =
        Seq(Row(1, null), Row(1, 5))
      checkAnswer(df, expected3)
    }
  }

  test("reading required fields in structs") {
    Seq(true, false).foreach { dictionaryEnabled =>
      def makeRawParquetFile(path: Path): Unit = {
        val schemaStr =
          """message schema {
            |  optional int32 a;
            |  required group b {
            |    optional int32 b1;
            |    required int32 b2;
            |  }
            |  optional group c {
            |    required int32 c1;
            |    optional int32 c2;
            |  }
            |}
        """.stripMargin
        val schema = MessageTypeParser.parseMessageType(schemaStr)

        val writer = createParquetWriter(schema, path, dictionaryEnabled)

        // All optional fields are specified
        var record = new SimpleGroup(schema)
        record.add("a", 1)
        var b = record.addGroup("b")
        b.add("b1", 1)
        b.add("b2", 1)
        val c = record.addGroup("c")
        c.add("c1", 1)
        c.add("c2", 1)
        writer.write(record)

        // No optional values
        record = new SimpleGroup(schema)
        record.add("a", 2)
        b = record.addGroup("b")
        b.add("b1", 2)
        b.add("b2", 2)
        writer.write(record)

        writer.close()
      }

      withTempDir { dir =>
        val path = new Path(dir.toURI.toString, "part-r-0.parquet")
        makeRawParquetFile(path)

        withParquetTable(spark.read.format("parquet").load(path.toString), "complex_types") {
          // required struct field with optional field
          var df = sql("select a, b from complex_types")
          checkSparkAnswer(df)

          // Missing optional struct field
          df = sql("select a, c from complex_types")
          checkSparkAnswer(df)

          // Missing optional struct field with nested required field
          // TODO: This produces incorrect results in the native Parquet scan
          //          df = sql("select a, c.c1 from complex_types")
          //          checkSparkAnswer(df)

          // required nested field in a struct
          df = sql("select a, b.b2 from complex_types")
          checkSparkAnswer(df)

        }
      }
    }
  }

  // TODO: This test fails for the native Parquet scan
  ignore(" Missing optional struct field with nested required field") {
    Seq(true, false).foreach { dictionaryEnabled =>
      def makeRawParquetFile(path: Path): Unit = {
        val schemaStr =
          """message schema {
            |  optional int32 a;
            |  required group b {
            |    optional int32 b1;
            |    required int32 b2;
            |  }
            |  optional group c {
            |    required int32 c1;
            |    optional int32 c2;
            |  }
            |}
        """.stripMargin
        val schema = MessageTypeParser.parseMessageType(schemaStr)

        val writer = createParquetWriter(schema, path, dictionaryEnabled)

        // All optional fields are specified
        var record = new SimpleGroup(schema)
        record.add("a", 1)
        var b = record.addGroup("b")
        b.add("b1", 1)
        b.add("b2", 1)
        val c = record.addGroup("c")
        c.add("c1", 1)
        c.add("c2", 1)
        writer.write(record)

        // No optional values
        record = new SimpleGroup(schema)
        record.add("a", 2)
        b = record.addGroup("b")
        b.add("b1", 2)
        b.add("b2", 2)
        writer.write(record)

        writer.close()
      }

      withTempDir { dir =>
        val path = new Path(dir.toURI.toString, "part-r-0.parquet")
        makeRawParquetFile(path)

        withParquetTable(spark.read.format("parquet").load(path.toString), "complex_types") {
          // Missing optional struct field with nested required field
          // TODO: This produces incorrect results in the native Parquet scan
          val df = sql("select a, c.c1 from complex_types")
          checkSparkAnswer(df)

        }
      }
    }
  }

  test("missing required fields in structs") {
    Seq(true, false).foreach { dictionaryEnabled =>
      def makeRawParquetFile(path: Path): Unit = {
        val schemaStr =
          """message schema {
            |  optional int32 a;
            |  required group b {
            |    optional int32 b1;
            |    required int32 b2;
            |  }
            |  optional group c {
            |    required int32 c1;
            |    optional int32 c2;
            |  }
            |}
        """.stripMargin
        val schema = MessageTypeParser.parseMessageType(schemaStr)
        val writer = createParquetWriter(schema, path, dictionaryEnabled)
        // Missing required field b.b2
        val record = new SimpleGroup(schema)
        record.add("a", 3)
        val b = record.addGroup("b")
        b.add("b1", 4)
        writer.write(record)

        writer.close()
      }

      withTempDir { dir =>
        val path = new Path(dir.toURI.toString, "part-r-0.parquet")
        makeRawParquetFile(path)

        withParquetTable(
          spark.read.format("parquet").load(path.toString),
          "complex_types_missing_struct") {
          // missing required nested field in a struct
          var failed = false
          try {
            val df = sql("select a, b.b2 from complex_types_missing_struct")
            checkSparkAnswer(df)
          } catch {
            case _: Exception => failed = true
          }
          assert(failed)
          // missing required struct field
          failed = false
          try {
            val df = sql("select a, b from complex_types_missing_struct")
            checkSparkAnswer(df)
          } catch {
            case _: Exception => failed = true
          }
          assert(failed)
        }
      }
    }
  }

  test("unsigned int supported") {
    Seq(true, false).foreach { dictionaryEnabled =>
      def makeRawParquetFile(path: Path): Unit = {
        val schemaStr =
          """message root {
            |  required INT32 a(UINT_8);
            |  required INT32 b(UINT_16);
            |  required INT32 c(UINT_32);
            |}
        """.stripMargin
        val schema = MessageTypeParser.parseMessageType(schemaStr)

        val writer = createParquetWriter(schema, path, dictionaryEnabled)

        (0 until 10).foreach { n =>
          val record = new SimpleGroup(schema)
          record.add(0, n.toByte + Byte.MaxValue)
          record.add(1, n.toShort + Short.MaxValue)
          record.add(2, n + Int.MaxValue)
          writer.write(record)
        }
        writer.close()
      }

      withTempDir { dir =>
        val path = new Path(dir.toURI.toString, "part-r-0.parquet")
        makeRawParquetFile(path)
        readParquetFile(path.toString) { df =>
          checkAnswer(
            df,
            (0 until 10).map(n =>
              Row(n.toByte + Byte.MaxValue, n.toShort + Short.MaxValue, n + Int.MaxValue.toLong)))
        }
      }
    }
  }

  test("unsigned long supported") {
    Seq(true, false).foreach { dictionaryEnabled =>
      def makeRawParquetFile(path: Path): Unit = {
        val schemaStr =
          """message root {
            |  required INT64 a(UINT_64);
            |}
        """.stripMargin
        val schema = MessageTypeParser.parseMessageType(schemaStr)

        val writer = createParquetWriter(schema, path, dictionaryEnabled)

        (0 until 10).map(_.toLong).foreach { n =>
          val record = new SimpleGroup(schema)
          record.add(0, n + Long.MaxValue)
          writer.write(record)
        }
        writer.close()
      }

      withTempDir { dir =>
        val path = new Path(dir.toURI.toString, "part-r-0.parquet")
        makeRawParquetFile(path)
        readParquetFile(path.toString) { df =>
          checkAnswer(
            df,
            (0 until 10).map(n =>
              Row(
                new BigDecimal(UnsignedLong.fromLongBits(n + Long.MaxValue).bigIntegerValue()))))
        }
      }
    }
  }

  test("enum support") {
    // https://github.com/apache/parquet-format/blob/master/LogicalTypes.md
    // "enum type should interpret ENUM annotated field as a UTF-8"
    Seq(true, false).foreach { dictionaryEnabled =>
      def makeRawParquetFile(path: Path): Unit = {
        val schemaStr =
          """message root {
            |  required BINARY a(ENUM);
            |}
        """.stripMargin
        val schema = MessageTypeParser.parseMessageType(schemaStr)

        val writer = createParquetWriter(schema, path, dictionaryEnabled)

        (0 until 10).map(_.toLong).foreach { n =>
          val record = new SimpleGroup(schema)
          record.add(0, n.toString)
          writer.write(record)
        }
        writer.close()
      }

      withTempDir { dir =>
        val path = new Path(dir.toURI.toString, "part-r-0.parquet")
        makeRawParquetFile(path)
        readParquetFile(path.toString) { df =>
          checkAnswer(df, (0 until 10).map(n => Row(n.toString)))
        }
      }
    }
  }

  test("FIXED_LEN_BYTE_ARRAY support") {
    Seq(true, false).foreach { dictionaryEnabled =>
      def makeRawParquetFile(path: Path): Unit = {
        val schemaStr =
          """message root {
            |  required FIXED_LEN_BYTE_ARRAY(1) a;
            |  required FIXED_LEN_BYTE_ARRAY(3) b;
            |}
        """.stripMargin
        val schema = MessageTypeParser.parseMessageType(schemaStr)

        val writer = createParquetWriter(schema, path, dictionaryEnabled)

        (0 until 10).map(_.toString).foreach { n =>
          val record = new SimpleGroup(schema)
          record.add(0, n)
          record.add(1, n + n + n)
          writer.write(record)
        }
        writer.close()
      }

      withTempDir { dir =>
        val path = new Path(dir.toURI.toString, "part-r-0.parquet")
        makeRawParquetFile(path)
        readParquetFile(path.toString) { df =>
          checkAnswer(
            df,
            (48 until 58).map(n => // char '0' is 48 in ascii
              Row(Array(n), Array(n, n, n))))
        }
      }
    }
  }

  test("schema evolution") {
    // Comet's widening behavior tracks the Spark version (see ShimCometConf):
    // 3.x rejects INT32 -> LONG and FLOAT -> DOUBLE on read, 4.x accepts.
    Seq(true, false).foreach { useDictionary =>
      val data = (0 until 100).map(i => {
        val v = if (useDictionary) i % 5 else i
        (v, v.toFloat)
      })
      val readSchema =
        StructType(Seq(StructField("_1", LongType, false), StructField("_2", DoubleType, false)))

      withParquetDataFrame(data, schema = Some(readSchema)) { df =>
        if (CometConf.COMET_SCHEMA_EVOLUTION_ENABLED) {
          checkAnswer(df, data.map(Row.fromTuple))
        } else {
          assertThrows[SparkException](df.collect())
        }
      }
    }
  }

  test("native scan rejects string read as non-string/binary type") {
    // Regression guard for https://github.com/apache/datafusion-comet/issues/4088.
    // Spark's vectorized reader rejects reading a Parquet BINARY column as
    // anything except StringType, BinaryType, or a binary-encoded decimal (see
    // TypeUtil.checkParquetType, BINARY case). The native Parquet scan
    // must do the same in its schema adapter rather than letting DataFusion's
    // cast silently parse the bytes or reinterpret them.
    withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> "parquet") {
      withTempPath { dir =>
        val path = dir.getCanonicalPath
        Seq("a", "b", "c").toDF("c").write.parquet(path)
        // Cover representative non-string/binary target types: numeric,
        // boolean, date, and timestamp. Each would silently produce wrong
        // results without the schema-adapter guard.
        Seq("int", "bigint", "double", "boolean", "date", "timestamp").foreach { sqlType =>
          val df = spark.read.schema(s"c $sqlType").parquet(path)
          assertThrows[SparkException](df.collect())
        }
      }
    }
  }

  test("native scan rejects BINARY (no decimal annotation) read as DecimalType") {
    // Regression guard for https://github.com/apache/datafusion-comet/issues/4351,
    // mirroring the BINARY -> DECIMAL(37, 1) iteration in SPARK-34212.
    withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> "parquet") {
      withTempPath { dir =>
        val path = dir.getCanonicalPath
        // CAST('1.2' AS BINARY) writes BYTE_ARRAY with no decimal annotation.
        sql("SELECT CAST('1.2' AS BINARY) c").write.parquet(path)
        Seq("DECIMAL(3, 2)", "DECIMAL(18, 1)", "DECIMAL(37, 1)").foreach { schema =>
          val outer = intercept[SparkException] {
            spark.read.schema(s"c $schema").parquet(path).collect()
          }
          // Walk the cause chain: Comet's shim adds an extra SparkException
          // wrap on Spark 3.x compared to vanilla Spark.
          val chain = causeChain(outer)
          assert(
            chain.exists(_.isInstanceOf[
              org.apache.spark.sql.execution.datasources.SchemaColumnConvertNotSupportedException]),
            s"expected SchemaColumnConvertNotSupportedException for $schema; chain was:\n" +
              chain.map(t => s"  ${t.getClass.getName}: ${t.getMessage}").mkString("\n"))
        }
      }
    }
  }

  test("native scan rejects incompatible decimal precision/scale") {
    // Regression guard for #4089 and #4343. Spark's `isDecimalTypeMatched`
    // accepts decimal-to-decimal only when `scaleIncrease >= 0` AND
    // `precisionIncrease >= scaleIncrease`.
    withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> "parquet") {
      val cases = Seq(
        // (file_p, file_s, read_p, read_s)
        (10, 2, 5, 0), // #4089: scale narrows.
        (10, 2, 5, 2), // precision-only narrowing.
        (10, 4, 5, 2), // integer-precision narrowing (int-prec 6 -> 3).
        (5, 2, 5, 3)
      ) // scale widening overflows the integer side.
      cases.foreach { case (filePrec, fileScale, readPrec, readScale) =>
        withTempPath { dir =>
          val path = dir.getCanonicalPath
          spark
            .sql(s"select cast('1.23' as decimal($filePrec,$fileScale)) as d " +
              s"union all select cast('4.56' as decimal($filePrec,$fileScale))")
            .write
            .parquet(path)
          val df = spark.read.schema(s"d decimal($readPrec,$readScale)").parquet(path)
          assertThrows[SparkException](df.collect())
        }
      }
    }
  }

  test("native scan rejects integer read as too-narrow decimal") {
    // Regression guard for #4344. Spark's `canReadAsDecimal` requires
    // `precision - scale >= 10` for INT32 sources and `>= 20` for INT64.
    withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> "parquet") {
      // INT32 source (Byte/Short/Int all written as INT32 by Spark).
      Seq("byte", "short", "int").foreach { writeType =>
        withTempPath { dir =>
          val path = dir.getCanonicalPath
          spark.range(1, 4).selectExpr(s"cast(id as $writeType) as c").write.parquet(path)
          val df = spark.read.schema("c decimal(9, 0)").parquet(path)
          assertThrows[SparkException](df.collect())
        }
      }
      // INT64 source.
      withTempPath { dir =>
        val path = dir.getCanonicalPath
        spark.range(1, 4).selectExpr("cast(id as long) as c").write.parquet(path)
        val df = spark.read.schema("c decimal(19, 0)").parquet(path)
        assertThrows[SparkException](df.collect())
      }
    }
  }

  test("native scan rejects primitive Parquet conversions Spark rejects") {
    // Regression guard for #4297. `getUpdater` has no branch for these
    // (write_type, read_type) pairs.
    withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> "parquet") {
      val cases = Seq(
        ("bigint", "8589934592", "int"),
        ("double", "1e40", "float"),
        ("float", "1.5", "bigint"),
        ("bigint", "1", "double"),
        ("int", "33554433", "float"),
        ("int", "1", "timestamp"),
        ("int", "1", "timestamp_ntz"),
        ("bigint", "1", "date"),
        ("double", "1.0", "bigint"),
        ("date", "DATE'2020-01-01'", "timestamp"),
        ("timestamp", "TIMESTAMP'2020-01-01 00:00:00'", "date"),
        ("timestamp_ntz", "TIMESTAMP_NTZ'2020-01-01 00:00:00'", "date"))
      cases.foreach { case (writeType, sourceLiteral, readType) =>
        withTempPath { dir =>
          val path = dir.getCanonicalPath
          spark.sql(s"select cast($sourceLiteral as $writeType) as c").write.parquet(path)
          val df = spark.read.schema(s"c $readType").parquet(path)
          withClue(s"$writeType -> $readType: ") {
            assertThrows[SparkException](df.collect())
          }
        }
      }
    }
  }

  test("native scan rejects nested Parquet conversions Spark rejects") {
    // Regression guard for #5671. Spark's vectorized reader runs
    // `ParquetVectorUpdaterFactory.getUpdater` on every leaf column, nested or not, so the
    // conversions the top-level rejection tests above cover must also be rejected inside
    // structs, arrays and maps instead of being silently cast (NULLs, parsed strings) or
    // crashing the native reader.
    withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> "parquet") {
      val cases = Seq(
        // (written expression, read schema)
        ("named_struct('x', cast(5000000000 as bigint))", "s struct<x:int>"),
        ("named_struct('x', 1)", "s struct<x:string>"),
        ("named_struct('d', cast('123456.78' as decimal(10,2)))", "s struct<d:decimal(5,2)>"),
        ("named_struct('x', '12')", "s struct<x:int>"),
        ("named_struct('x', 1)", "s struct<x:array<int>>"),
        ("named_struct('x', array(1))", "s struct<x:int>"),
        ("array(cast(5000000000 as bigint))", "s array<int>"),
        ("map('k', cast(5000000000 as bigint))", "s map<string,int>"),
        ("array(named_struct('x', cast(5000000000 as bigint)))", "s array<struct<x:int>>"))
      cases.foreach { case (writeExpr, readSchema) =>
        withTempPath { dir =>
          val path = dir.getCanonicalPath
          spark.sql(s"select $writeExpr as s").write.parquet(path)
          withClue(s"$writeExpr read as $readSchema: ") {
            withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
              intercept[SparkException] {
                spark.read.schema(readSchema).parquet(path).collect()
              }
            }
            val df = spark.read.schema(readSchema).parquet(path)
            val plan = df.queryExecution.executedPlan
            assert(
              collect(plan) { case scan: CometNativeScanExec => scan }.nonEmpty,
              s"Expected a native Comet scan before collecting:\n$plan")
            val cometErr = intercept[SparkException](df.collect())
            val chain = causeChain(cometErr)
            assert(
              chain.exists(
                _.isInstanceOf[org.apache.spark.sql.execution.datasources.SchemaColumnConvertNotSupportedException]),
              "expected SchemaColumnConvertNotSupportedException; chain was:\n" +
                chain.map(t => s"  ${t.getClass.getName}: ${t.getMessage}").mkString("\n"))
            if (readSchema == "s array<struct<x:int>>") {
              assert(chain.exists(t =>
                Option(t.getMessage).exists(_.contains("[s, list, element, x]"))))
            }
          }
        }
      }
    }
  }

  test("native scan reads files with nothing to decode whose types Spark rejects") {
    // Regression guard for #6506. Spark checks a conversion only while it decodes a row group,
    // so an empty file, or one whose only row group a filter prunes, reads even when a column
    // has a type the read schema can't convert. The native scan used to reject such a file
    // when it opened it.
    withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> "parquet") {
      val cases = Seq(
        // (written expression of the read type, written expression of another type, read type)
        ("named_struct('x', 1)", "named_struct('x', 'a')", "struct<x:int>"),
        (
          "named_struct('d', cast(1.23 as decimal(10,2)))",
          "named_struct('d', cast(1.2345 as decimal(10,4)))",
          "struct<d:decimal(10,2)>"),
        ("array(1)", "array('a')", "array<int>"),
        ("map('k', 1)", "map('k', 'v')", "map<string,int>"),
        ("named_struct('x', array(1))", "named_struct('x', 1)", "struct<x:array<int>>"),
        ("1", "'a'", "int"))
      cases.foreach { case (matching, mismatched, readType) =>
        withClue(s"$mismatched read as $readType: ") {
          withTempPath { dir =>
            val path = dir.getCanonicalPath
            spark.sql(s"select $matching as s").write.parquet(path)
            spark.sql(s"select $mismatched as s where false").write.mode("append").parquet(path)
            checkSparkAnswerAndOperator(spark.read.schema(s"s $readType").parquet(path))
          }
          withTempPath { dir =>
            val path = dir.getCanonicalPath
            spark.sql(s"select 100 as id, $matching as s").write.parquet(path)
            spark.sql(s"select 1 as id, $mismatched as s").write.mode("append").parquet(path)
            val df = spark.read.schema(s"id int, s $readType").parquet(path)
            checkSparkAnswerAndOperator(df.where("id = 100"))
            // The pruned row group still fails in both engines when it is decoded.
            val (sparkError, cometError) = checkSparkAnswerMaybeThrows(df)
            assert(sparkError.isDefined && cometError.isDefined, s"$sparkError, $cometError")
          }
        }
      }
      // Spark fails a shape it can't clip when it opens the file, so an empty file with one
      // still fails, even after a field whose type Spark only rejects while decoding.
      withTempPath { dir =>
        val path = dir.getCanonicalPath
        spark.sql("select named_struct('a', 1, 'b', 1) as s").write.parquet(path)
        spark
          .sql("select named_struct('a', 'x', 'b', array(1)) as s where false")
          .write
          .mode("append")
          .parquet(path)
        val (sparkError, cometError) =
          checkSparkAnswerMaybeThrows(spark.read.schema("s struct<a:int, b:int>").parquet(path))
        assert(sparkError.isDefined && cometError.isDefined, s"$sparkError, $cometError")
      }
    }
  }

  test("native scan rejects legacy LIST shape mismatches before decoding") {
    for (legacy <- Seq(false, true); empty <- Seq(false, true)) {
      withSQLConf(
        SQLConf.USE_V1_SOURCE_LIST.key -> "parquet",
        SQLConf.PARQUET_WRITE_LEGACY_FORMAT.key -> legacy.toString) {
        withTempPath { dir =>
          val path = dir.getCanonicalPath
          val rows = spark.sql("select 1 as id, array(1) as a")
          (if (empty) rows.where("false") else rows).write.parquet(path)
          for (element <- Seq("array<int>", "map<int,int>")) {
            val df = spark.read
              .schema(s"id int, a array<$element>")
              .parquet(path)
              .where("id = 100")
            if (legacy) {
              checkCometOperators(stripAQEPlan(df.queryExecution.executedPlan))
              val (sparkError, cometError) = checkSparkAnswerMaybeThrows(df)
              assert(sparkError.isDefined && cometError.isDefined, s"$sparkError, $cometError")
            } else {
              checkSparkAnswerAndOperator(df)
            }
          }
        }
      }
    }
  }

  test("native scan preserves duplicate field error types with row filter pushdown") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
        spark.range(5).selectExpr("id as A", "id as B", "id as b").write.parquet(path)
      }
      for (pushdown <- Seq(false, true)) {
        withSQLConf(
          SQLConf.USE_V1_SOURCE_LIST.key -> "parquet",
          SQLConf.CASE_SENSITIVE.key -> "false",
          CometConf.COMET_PARQUET_ROW_FILTER_PUSHDOWN_ENABLED.key -> pushdown.toString) {
          val df = spark.read.schema("A long, B long").parquet(path).where("A = 1")
          checkCometOperators(stripAQEPlan(df.queryExecution.executedPlan))
          val (sparkError, cometError) = checkSparkAnswerMaybeThrows(df)
          Seq("Spark" -> sparkError, "Comet" -> cometError).foreach { case (engine, error) =>
            val chain = error.toSeq.flatMap(causeChain)
            assert(
              chain.exists(e =>
                e.getClass.getName == "org.apache.spark.SparkRuntimeException" &&
                  e.getMessage.contains("Found duplicate field")),
              s"$engine: ${chain.mkString("\n")}")
          }
        }
      }
    }
  }

  test("native scan preserves conversion errors with row filter pushdown") {
    for (pushdown <- Seq(false, true); nested <- Seq(false, true)) {
      withSQLConf(
        SQLConf.USE_V1_SOURCE_LIST.key -> "parquet",
        CometConf.COMET_PARQUET_ROW_FILTER_PUSHDOWN_ENABLED.key -> pushdown.toString) {
        withTempPath { dir =>
          val path = dir.getCanonicalPath
          val value = if (nested) "named_struct('x', 'bad')" else "'bad'"
          val readType = if (nested) "struct<x:int>" else "int"
          spark
            .sql(s"select 1 as id, $value as s union all select 3 as id, $value as s")
            .coalesce(1)
            .write
            .option("parquet.enable.dictionary", "false")
            .parquet(path)
          val df = spark.read.schema(s"id int, s $readType").parquet(path)
          // Statistics retain [1, 3], but no row passes id = 2.
          checkCometOperators(stripAQEPlan(df.queryExecution.executedPlan))
          val (sparkError, cometError) = checkSparkAnswerMaybeThrows(df.where("id = 2"))
          Seq("Spark" -> sparkError, "Comet" -> cometError).foreach { case (engine, error) =>
            val chain = error.toSeq.flatMap(causeChain)
            assert(
              chain.exists(
                _.isInstanceOf[org.apache.spark.sql.execution.datasources.SchemaColumnConvertNotSupportedException]),
              s"$engine: ${chain.mkString("\n")}")
          }
          // Format pruning must still suppress the decode-time mismatch (#6506).
          checkSparkAnswerAndOperator(df.where("id = 100"))
          // A mismatch in an unrequested column must not affect the scan.
          checkSparkAnswerAndOperator(df.select("id").where("id = 2"))
        }
      }
    }
  }

  test("native scan rejects TIMESTAMP(NANOS) read as timestamp like Spark") {
    // Regression guard for https://github.com/apache/datafusion-comet/issues/7034. Spark's
    // writer cannot produce TIMESTAMP(NANOS), so timestamp_nanos.parquet was written with
    // PyArrow. Its leaves, in file order, are `id int`, then TIMESTAMP(NANOS) leaves that are
    // UTC-adjusted (`t`, `s.t`, the elements of `a` and the values of `m`) or not (`u`, the
    // elements of `b` and `v.element.n`), with non-NANOS leaves in between (`s.i`, `m.key`,
    // `v.element.x`) and a trailing TIMESTAMP_MICROS `w`. `v` is a list_view in the file's
    // ARROW:schema. In the row with id 1 every NANOS value is 2020-09-13 12:26:40.123456789 UTC
    // and `w` is 2020-09-13 12:26:40.123456 UTC; the row with id 2 is null or empty. Spark has
    // no updater that reads TIMESTAMP(NANOS) as timestamp or timestamp_ntz.
    val path = getResourceParquetFilePath("test-data/timestamp_nanos.parquet")
    val readTypes = Seq(
      "t timestamp",
      "u timestamp",
      "s struct<t: timestamp>",
      "a array<timestamp>",
      "b array<timestamp>",
      "m map<string, timestamp>",
      "v array<struct<n: timestamp>>",
      "t timestamp_ntz",
      "u timestamp_ntz")
    for (pushdown <- Seq(false, true)) {
      withSQLConf(
        SQLConf.USE_V1_SOURCE_LIST.key -> "parquet",
        CometConf.COMET_PARQUET_ROW_FILTER_PUSHDOWN_ENABLED.key -> pushdown.toString) {
        for (readType <- readTypes) {
          val df = spark.read.schema(s"id int, $readType").parquet(path).where("id > 0")
          checkCometOperators(stripAQEPlan(df.queryExecution.executedPlan))
          val (sparkError, cometError) = checkSparkAnswerMaybeThrows(df)
          Seq("Spark" -> sparkError, "Comet" -> cometError).foreach { case (engine, error) =>
            val chain = error.toSeq.flatMap(causeChain)
            assert(
              chain.exists(_.isInstanceOf[SchemaColumnConvertNotSupportedException]),
              s"$engine, $readType, row filter pushdown $pushdown: ${chain.mkString("\n")}")
          }
        }
        // The TIMESTAMP(NANOS) leaves only fail the read when they are requested as timestamps.
        // Spark reads them as bigint, which must still match with the footer check now running
        // for this file. The other leaves must keep their own Parquet types: a miscount in the
        // footer check's leaf marking would tag one of them as TIMESTAMP(NANOS) and fail them.
        Seq(
          "id int",
          "id int, t bigint, s struct<t: bigint>, b array<bigint>, m map<string, bigint>",
          "id int, w timestamp",
          "id int, s struct<i: int>",
          "id int, v array<struct<x: int>>").foreach { schema =>
          checkSparkAnswerAndOperator(spark.read.schema(schema).parquet(path).where("id > 0"))
        }
      }
    }
  }

  test("native scan reads INT96 timestamps with row filter pushdown like Spark") {
    // The row filter path checks conversions against the file's raw Arrow schema, where an
    // INT96 leaf is still a nanosecond timestamp, so this guards against mistaking it for
    // TIMESTAMP(NANOS) (#7034).
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      withSQLConf(SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "INT96") {
        spark
          .sql("""
            |SELECT 1 AS id, ts, named_struct('ts', ts) AS s, array(ts, NULL) AS a
            |FROM VALUES (TIMESTAMP'2020-01-01 01:02:03.123456') AS v(ts)
            |UNION ALL SELECT 2, NULL, NULL, NULL
            |""".stripMargin)
          .coalesce(1)
          .write
          .parquet(path)
      }
      for (pushdown <- Seq(false, true)) {
        withSQLConf(
          SQLConf.USE_V1_SOURCE_LIST.key -> "parquet",
          CometConf.COMET_PARQUET_ROW_FILTER_PUSHDOWN_ENABLED.key -> pushdown.toString) {
          checkSparkAnswerAndOperator(spark.read.parquet(path).where("id > 0"))
          checkSparkAnswerAndOperator(spark.read.parquet(path).where("id > 0").select("ts"))
        }
      }
    }
  }

  test("nested schema evolution follows Spark's per-version widening rules") {
    // Companion to "schema evolution": `INT32 -> bigint` inside a struct is gated by the same
    // per-Spark-version constant as the top level (see ShimCometConf), and accepted nested
    // conversions keep working now that nested leaves are validated (#5671).
    withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> "parquet") {
      withTempPath { dir =>
        val path = dir.getCanonicalPath
        spark
          .sql("select named_struct('x', 1) as s union all select named_struct('x', 2)")
          .write
          .parquet(path)
        val df = spark.read.schema("s struct<x:bigint, y:string>").parquet(path)
        if (CometConf.COMET_SCHEMA_EVOLUTION_ENABLED) {
          checkSparkAnswerAndOperator(df)
        } else {
          assertThrows[SparkException](df.collect())
        }
      }
    }
  }

  test("nested TIMESTAMP_MILLIS columns read as timestamp") {
    // Accepted nested conversion (TIMESTAMP_MILLIS -> TIMESTAMP_MICROS inside an array and a
    // struct) must keep working now that nested leaves are validated (#5671).
    withSQLConf(
      SQLConf.USE_V1_SOURCE_LIST.key -> "parquet",
      SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "TIMESTAMP_MILLIS") {
      withTempPath { dir =>
        val path = dir.getCanonicalPath
        spark
          .sql("select array(timestamp'2020-01-01 00:00:00.123') as a, " +
            "named_struct('t', timestamp'2020-01-02 00:00:00.456') as s")
          .write
          .parquet(path)
        checkSparkAnswerAndOperator(spark.read.parquet(path))
      }
    }
  }

  test("type widening: byte → short/int/long, short → int/long, int → long") {
    // Widening of INT32 -> LONG is only allowed when Comet's type-promotion
    // default permits it (Spark 4.x). See ShimCometConf.
    assume(CometConf.COMET_SCHEMA_EVOLUTION_ENABLED)
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      val values = 1 to 10
      val options: Map[String, String] = Map.empty[String, String]

      // Input types and corresponding DataFrames
      val inputDFs = Seq(
        "byte" -> values.map(_.toByte).toDF("col1"),
        "short" -> values.map(_.toShort).toDF("col1"),
        "int" -> values.map(_.toInt).toDF("col1"))

      // Target Spark read schemas for widening
      val widenTargets = Seq(
        "short" -> values.map(_.toShort).toDF("col1"),
        "int" -> values.map(_.toInt).toDF("col1"),
        "long" -> values.map(_.toLong).toDF("col1"))

      for ((inputType, inputDF) <- inputDFs) {
        val writePath = s"$path/$inputType"
        inputDF.write.format("parquet").options(options).save(writePath)

        for ((targetType, targetDF) <- widenTargets) {
          // Only test valid widenings (e.g., don't test int → short)
          val wideningValid = (inputType, targetType) match {
            case ("byte", "short" | "int" | "long") => true
            case ("short", "int" | "long") => true
            case ("int", "long") => true
            case _ => false
          }

          if (wideningValid) {
            val reader = spark.read
              .schema(s"col1 $targetType")
              .format("parquet")
              .options(options)
              .load(writePath)

            checkAnswer(reader, targetDF)
          }
        }
      }
    }
  }

  test("read byte, int, short, long together") {
    // Reading INT32-encoded files under a LONG schema only succeeds when Comet's
    // type-promotion default permits it (Spark 4.x). See ShimCometConf.
    assume(CometConf.COMET_SCHEMA_EVOLUTION_ENABLED)
    withTempPath { dir =>
      val path = dir.getCanonicalPath

      val byteDF = (Byte.MaxValue - 2 to Byte.MaxValue).map(_.toByte).toDF("col1")
      val shortDF = (Short.MaxValue - 2 to Short.MaxValue).map(_.toShort).toDF("col1")
      val intDF = (Int.MaxValue - 2 to Int.MaxValue).toDF("col1")
      val longDF = (Long.MaxValue - 2 to Long.MaxValue).toDF("col1")
      val unionDF = byteDF.union(shortDF).union(intDF).union(longDF)

      val byteDir = s"$path${File.separator}part=byte"
      val shortDir = s"$path${File.separator}part=short"
      val intDir = s"$path${File.separator}part=int"
      val longDir = s"$path${File.separator}part=long"

      val options: Map[String, String] = Map.empty[String, String]

      byteDF.write.format("parquet").options(options).save(byteDir)
      shortDF.write.format("parquet").options(options).save(shortDir)
      intDF.write.format("parquet").options(options).save(intDir)
      longDF.write.format("parquet").options(options).save(longDir)

      val df = spark.read
        .schema(unionDF.schema)
        .format("parquet")
        .options(options)
        .load(path)
        .select("col1")

      checkAnswer(df, unionDF)
    }
  }

  test("read dictionary encoded decimals written as FIXED_LEN_BYTE_ARRAY") {
    // In this test, data is encoded using Parquet page v2 format, but with PLAIN encoding
    checkAnswer(
      // Decimal column in this file is encoded using plain dictionary
      readResourceParquetFile("test-data/dec-in-fixed-len.parquet"),
      spark.range(1 << 4).select($"id" % 10 cast DecimalType(10, 2) as "fixed_len_dec"))
  }

  test("read long decimals with precision <= 9") {
    // decimal32-written-as-64-bit.snappy.parquet was generated using a 3rd-party library. It has
    // 10 rows of Decimal(9, 1) written as LongDecimal instead of an IntDecimal
    var df = readResourceParquetFile("test-data/decimal32-written-as-64-bit.snappy.parquet")
    assert(10 == df.collect().length)
    var first10Df = df.head(10)
    assert(
      Seq(792059492, 986842987, 540247998, null, 357991078, 494131059, 92536396, 426847157,
        -999999999, 204486094)
        .zip(first10Df)
        .forall(d =>
          d._2.isNullAt(0) && d._1 == null ||
            d._1 == d._2.getDecimal(0).unscaledValue().intValue()))

    // decimal32-written-as-64-bit-dict.snappy.parquet was generated using a 3rd-party library. It
    // has 2048 rows of Decimal(3, 1) written as LongDecimal instead of an IntDecimal
    df = readResourceParquetFile("test-data/decimal32-written-as-64-bit-dict.snappy.parquet")
    assert(2048 == df.collect().length)
    first10Df = df.head(10)
    assert(
      Seq(751, 937, 511, null, 337, 467, 84, 403, -999, 190)
        .zip(first10Df)
        .forall(d =>
          d._2.isNullAt(0) && d._1 == null ||
            d._1 == d._2.getDecimal(0).unscaledValue().intValue()))

    val last10Df = df.tail(10)
    assert(
      Seq(866, 20, 492, 76, 824, 604, 343, 820, 864, 243)
        .zip(last10Df)
        .forall(d => d._1 == d._2.getDecimal(0).unscaledValue().intValue()))
  }

  private val actions: Seq[DataFrame => DataFrame] = Seq(
    "_1 = 500",
    "_1 = 500 or _1 = 1500",
    "_1 = 500 or _1 = 501 or _1 = 1500",
    "_1 = 500 or _1 = 501 or _1 = 1000 or _1 = 1500",
    "_1 >= 500 and _1 < 1000",
    "(_1 >= 500 and _1 < 1000) or (_1 >= 1500 and _1 < 1600)").map(f =>
    (df: DataFrame) => df.filter(f))

  test("test lazy materialization when batch size is small") {
    val df = spark.range(0, 2000).selectExpr("id as _1", "cast(id as string) as _11")
    checkParquetDataFrame(df)(actions: _*)
  }

  test("test lazy materialization when batch size is small (dict encode)") {
    val df = spark.range(0, 2000).selectExpr("id as _1", "cast(id % 10 as string) as _11")
    checkParquetDataFrame(df)(actions: _*)
  }

  private def testStandardAndLegacyModes(testName: String)(f: => Unit): Unit = {
    test(s"Standard mode - $testName") {
      withSQLConf(SQLConf.PARQUET_WRITE_LEGACY_FORMAT.key -> "false") { f }
    }

    test(s"Legacy mode - $testName") {
      withSQLConf(SQLConf.PARQUET_WRITE_LEGACY_FORMAT.key -> "true") { f }
    }
  }

  private def checkParquetFile[T <: Product: ClassTag: TypeTag](
      data: Seq[T],
      f: Row => Boolean = _ => true): Unit = {
    withParquetDataFrame(data)(r => checkAnswer(r.filter(f), data.map(Row.fromTuple).filter(f)))
  }

  protected def checkParquetScan[T <: Product: ClassTag: TypeTag](
      data: Seq[T],
      f: Row => Boolean = _ => true): Unit

  /**
   * create parquet file with various page sizes and batch sizes
   */
  private def checkParquetDataFrame(df: DataFrame)(actions: (DataFrame => DataFrame)*): Unit = {
    Seq(true, false).foreach { enableDictionary =>
      Seq(64, 127, 4049).foreach { pageSize =>
        withTempPath(file => {
          df.coalesce(1)
            .write
            .option("parquet.page.size", pageSize.toString)
            .option("parquet.enable.dictionary", enableDictionary.toString)
            .parquet(file.getCanonicalPath)

          Seq(true, false).foreach { enableCometExec =>
            Seq(4, 13, 4049).foreach { batchSize =>
              withSQLConf(
                CometConf.COMET_BATCH_SIZE.key -> batchSize.toString,
                CometConf.COMET_EXEC_ENABLED.key -> enableCometExec.toString) {
                readParquetFile(file.getCanonicalPath) { parquetDf =>
                  actions.foreach { action =>
                    checkAnswer(action(parquetDf), action(df))
                  }
                }
              }
            }
          }
        })
      }
    }
  }

  def testScanner(cometEnabled: String, scanner: String, v1: Option[String] = None): Unit = {
    withSQLConf(
      CometConf.COMET_ENABLED.key -> cometEnabled,
      CometConf.COMET_EXEC_ENABLED.key -> cometEnabled,
      SQLConf.USE_V1_SOURCE_LIST.key -> v1.getOrElse("")) {
      withParquetTable(Seq((Long.MaxValue, 1), (Long.MaxValue, 2)), "tbl") {
        val df = spark.sql("select * from tbl")
        assert(
          stripAQEPlan(df.queryExecution.executedPlan)
            .collectLeaves()
            .head
            .toString()
            .startsWith(scanner))
      }
    }
  }

  private def withId(id: Int) =
    new MetadataBuilder().putLong(ParquetUtils.FIELD_ID_METADATA_KEY, id.toLong).build()

  // Based on Spark ParquetIOSuite.test("vectorized reader: array of nested struct")
  test("array of nested struct with and without field id") {
    val nestedSchema = StructType(
      Seq(StructField(
        "_1",
        StructType(Seq(
          StructField("_1", StringType, nullable = true, withId(1)), // Field ID 1
          StructField(
            "_2",
            ArrayType(StructType(Seq(
              StructField("_1", StringType, nullable = true, withId(2)), // Field ID 2
              StructField("_2", StringType, nullable = true, withId(3)) // Field ID 3
            ))),
            nullable = true))),
        nullable = true)))
    val nestedSchemaNoId = StructType(
      Seq(StructField(
        "_1",
        StructType(Seq(
          StructField("_1", StringType, nullable = true),
          StructField(
            "_2",
            ArrayType(StructType(Seq(
              StructField("_1", StringType, nullable = true),
              StructField("_2", StringType, nullable = true)))),
            nullable = true))),
        nullable = true)))
    // data matching the schema
    val data = Seq(
      Row(Row("a", null)),
      Row(Row("b", Seq(Row("c", "d")))),
      Row(null),
      Row(Row("e", Seq(Row("f", null), Row(null, "g")))),
      Row(Row(null, null)),
      Row(Row(null, Seq(null))),
      Row(Row(null, Seq(Row(null, null), Row("h", null), null))),
      Row(Row("i", Seq())),
      Row(null))
    val answer =
      Row(Row("a", null)) ::
        Row(Row("b", Seq(Row("c", "d")))) ::
        Row(null) ::
        Row(Row("e", Seq(Row("f", null), Row(null, "g")))) ::
        Row(Row(null, null)) ::
        Row(Row(null, Seq(null))) ::
        Row(Row(null, Seq(Row(null, null), Row("h", null), null))) ::
        Row(Row("i", Seq())) ::
        Row(null) ::
        Nil

    withSQLConf(SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key -> "true") {
      val df = spark.createDataFrame(spark.sparkContext.parallelize(data), nestedSchema)
      withTempPath { path =>
        df.write.parquet(path.getCanonicalPath)
        readParquetFile(path.getCanonicalPath) { df =>
          checkAnswer(df, answer)
        }
      }
      val df2 = spark.createDataFrame(spark.sparkContext.parallelize(data), nestedSchemaNoId)
      withTempPath { path =>
        df2.write.parquet(path.getCanonicalPath)
        readParquetFile(path.getCanonicalPath) { df =>
          checkAnswer(df, answer)
        }
      }
    }
  }

  // Based on Spark ParquetFieldIdIOSuite.test("Parquet reads infer fields using field ids
  // correctly"). Verifies that Comet's native Parquet scan resolves columns by field id
  // rather than by name (the read schema names differ from what is in the file).
  test("read by Parquet field id when names differ") {
    val writeSchema = StructType(
      Seq(
        StructField("random", IntegerType, nullable = true, withId(1)),
        StructField("name", StringType, nullable = true, withId(0))))
    val readSchema = StructType(
      Seq(
        StructField("a", StringType, nullable = true, withId(0)),
        StructField("b", IntegerType, nullable = true, withId(1))))
    val writeData = Seq(Row(100, "text"), Row(200, "more"))

    withSQLConf(SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key -> "true") {
      withTempPath { dir =>
        spark
          .createDataFrame(spark.sparkContext.parallelize(writeData), writeSchema)
          .write
          .mode("overwrite")
          .parquet(dir.getCanonicalPath)
        val df = spark.read.schema(readSchema).parquet(dir.getCanonicalPath)
        val (_, cometPlan) = checkSparkAnswerAndOperator(df)
        val scan = collect(cometPlan) { case scan: CometNativeScanExec => scan }.head
        val fieldIds = scan
          .executeColumnar()
          .mapPartitions { batches =>
            batches.map { batch =>
              try {
                batch
                  .column(0)
                  .asInstanceOf[CometVector]
                  .getValueVector
                  .getField
                  .getMetadata
                  .get(CometParquetUtils.PARQUET_FIELD_ID_META_KEY)
              } finally {
                batch.close()
              }
            }
          }
          .collect()
          .toSet
        assert(fieldIds == Set("0"))
      }
    }
  }

  // Based on Spark ParquetFieldIdIOSuite.test("SPARK-38094: absence of field ids: reading nested
  // schema"). Exercises ID matching at every nesting level (struct, array<struct>, map). Names
  // differ from the file at every level.
  test("read nested types by Parquet field id when names differ") {
    val writeSchema = StructType(
      Seq(StructField(
        "outer",
        StructType(Seq(
          StructField("inner_a", IntegerType, nullable = true, withId(11)),
          StructField(
            "inner_arr",
            ArrayType(StructType(Seq(
              StructField("ea", StringType, nullable = true, withId(21)),
              StructField("eb", IntegerType, nullable = true, withId(22))))),
            nullable = true,
            withId(12)),
          StructField(
            "inner_map",
            MapType(StringType, IntegerType, valueContainsNull = true),
            nullable = true,
            withId(13)))),
        nullable = true,
        withId(1))))

    val readSchema = StructType(
      Seq(StructField(
        "renamed_outer",
        StructType(Seq(
          StructField("renamed_a", IntegerType, nullable = true, withId(11)),
          StructField(
            "renamed_arr",
            ArrayType(StructType(Seq(
              StructField("renamed_ea", StringType, nullable = true, withId(21)),
              StructField("renamed_eb", IntegerType, nullable = true, withId(22))))),
            nullable = true,
            withId(12)),
          StructField(
            "renamed_map",
            MapType(StringType, IntegerType, valueContainsNull = true),
            nullable = true,
            withId(13)))),
        nullable = true,
        withId(1))))

    val data = Seq(
      Row(Row(1, Seq(Row("x", 10), Row("y", 20)), Map("k1" -> 100))),
      Row(Row(2, Seq(Row("z", 30)), Map("k2" -> 200, "k3" -> 300))))

    withSQLConf(SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key -> "true") {
      withTempPath { dir =>
        spark
          .createDataFrame(spark.sparkContext.parallelize(data), writeSchema)
          .write
          .mode("overwrite")
          .parquet(dir.getCanonicalPath)
        val df = spark.read.schema(readSchema).parquet(dir.getCanonicalPath)
        checkSparkAnswerAndOperator(df)
      }
    }
  }

  Seq(false, true).foreach { arrayOfStruct =>
    val shape = if (arrayOfStruct) "array of struct" else "struct"
    test(s"pruned Parquet field ids follow the scan schema for a renamed root $shape") {
      val inner = new StructType()
        .add("a", IntegerType, true, withId(11))
        .add("b", IntegerType, true, withId(12))
      val dataType = if (arrayOfStruct) ArrayType(inner) else inner
      val writeSchema = new StructType()
        .add("id", IntegerType, true, withId(2))
        .add("original", dataType, true, withId(1))
        .add("part", IntegerType)
      val readSchema = new StructType()
        .add("id", IntegerType, true, withId(2))
        .add("renamed", dataType, true, withId(1))
        .add("part", IntegerType)
      val nestedRows = if (arrayOfStruct) {
        Seq(
          Row(Seq(Row(1, 10), null, Row(null, 30))),
          Row(Seq(Row(2, 20))),
          Row(Seq.empty),
          Row(null),
          Row(Seq(Row(3, 40))))
      } else {
        Seq(Row(Row(1, 10)), Row(Row(2, 20)), Row(Row(null, 30)), Row(null), Row(Row(3, 40)))
      }
      val rows = nestedRows.zipWithIndex.map { case (row, id) => Row(id, row.get(0), id % 2) }
      val projected = if (arrayOfStruct) {
        Seq(Row(Seq(1, null, null)), Row(Seq(2)), Row(Seq.empty), Row(null), Row(Seq(3)))
      } else {
        Seq(Row(1), Row(2), Row(null), Row(null), Row(3))
      }
      val predicate = if (arrayOfStruct) "array_contains(renamed.a, 2)" else "renamed.a > 1"
      val filtered = if (arrayOfStruct) Seq(Row(Seq(2))) else Seq(Row(2), Row(3))
      val filteredIds = if (arrayOfStruct) Seq(Row(1, 1)) else Seq(Row(1, 1), Row(4, 0))
      val nonNullCount = if (arrayOfStruct) 4L else 3L

      withSQLConf(
        SQLConf.PARQUET_FIELD_ID_WRITE_ENABLED.key -> "true",
        SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key -> "true") {
        withTempPath { dir =>
          spark
            .createDataFrame(spark.sparkContext.parallelize(rows), writeSchema)
            .write
            .partitionBy("part")
            .parquet(dir.getCanonicalPath)
          Seq(false, true).foreach { pruning =>
            withSQLConf(SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> pruning.toString) {
              withClue(s"nested schema pruning $pruning: ") {
                // Pruning removes the root id from requiredSchema while scan.output still carries
                // it. With no id, the renamed root is absent from the file by name, so Spark reads
                // null even though its output has an id.
                val hasRootId = !pruning
                def read(): DataFrame =
                  spark.read.schema(readSchema).parquet(dir.getCanonicalPath)
                def checkRead(query: => DataFrame, expected: Seq[Row]): Unit = {
                  val (_, plan) = checkSparkAnswerAndOperator(query)
                  val scans = collect(plan) { case scan: CometNativeScanExec => scan }
                  assert(scans.size == 1, s"expected one CometNativeScanExec:\n$plan")
                  val root = scans.head.requiredSchema("renamed")
                  assert(root.metadata.contains(ParquetUtils.FIELD_ID_METADATA_KEY) == hasRootId)
                  val requestedInner = root.dataType match {
                    case ArrayType(elementType: StructType, _) => elementType
                    case struct: StructType => struct
                    case other => fail(s"unexpected root type: $other")
                  }
                  assert(
                    requestedInner.fieldNames.toSeq == (if (pruning) Seq("a") else Seq("a", "b")))
                  checkAnswer(query, expected)
                }

                checkRead(
                  read().select("renamed.a"),
                  if (hasRootId) projected else Seq.fill(rows.size)(Row(null)))
                checkRead(
                  read().where(predicate).select("renamed.a"),
                  if (hasRootId) filtered else Seq.empty)
                // A filter-only nested root must not shift the data or partition outputs.
                checkRead(
                  read().where(predicate).select("id", "part"),
                  if (hasRootId) filteredIds else Seq.empty)
                checkRead(
                  read().selectExpr("count(renamed.a)"),
                  Seq(Row(if (hasRootId) nonNullCount else 0L)))
                if (pruning) {
                  withSQLConf(SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key -> "false") {
                    checkRead(read().select("renamed.a"), Seq.fill(rows.size)(Row(null)))
                  }
                }
              }
            }
          }
        }
      }
    }
  }

  // The two shapes of #6192. A nested column dropped and added back under its old name gets a
  // fresh field id, so the file holds `struct<x (id 1), y (id 2)>` while the table reads
  // `struct<x (id 3), y (id 2)>`, and a swapped pair reads `struct<x (id 2), y (id 1)>`. The
  // names line up at every position, which is exactly what the metadata-only relabel shortcut
  // in the native cast looks for, so without the field id check in that shortcut the scan
  // hands back the file's values by position. Spark returns null for the re-added `x` and
  // keeps `y`, and swaps the two values for the swapped ids. Each nesting is read on its own,
  // so a wrong answer names the level that produced it. Before Spark 4.1 the vectorized reader
  // raises on both reads below a list or map, since its column vector rejects the clipped
  // struct, which carries a placeholder field for the unmatched id and the file's field order
  // for the swapped ids, so that comparison with Spark runs from 4.1 on. The pinned rows hold
  // everywhere.
  test("nested field ids resolve by id below struct, list and map, not by position") {
    def struct(xId: Int, yId: Int): StructType = new StructType()
      .add("x", LongType, true, withId(xId))
      .add("y", LongType, true, withId(yId))
    def schema(inner: StructType): StructType = new StructType()
      .add("id", LongType, true, withId(10))
      .add("s", inner, true, withId(11))
      .add("l", ArrayType(inner), true, withId(12))
      .add("m", MapType(StringType, inner), true, withId(13))
    val writeData = Seq(
      Row(1L, Row(1L, 10L), Seq(Row(2L, 20L), Row(3L, 30L)), Map("k" -> Row(4L, 40L))),
      Row(2L, Row(5L, 50L), Seq(Row(6L, 60L), null), Map("a" -> Row(7L, 70L), "b" -> null)),
      Row(3L, Row(null, 80L), Seq(), Map()),
      Row(4L, null, null, null))
    // Each read schema with what Spark answers for one file struct `(x, y)` under it.
    val cases = Seq(
      ("dropped and re-added", struct(3, 2), (r: Row) => Row(null, r.get(1))),
      ("swapped", struct(2, 1), (r: Row) => Row(r.get(1), r.get(0))))
    val columns = Seq(("s", 1), ("l", 2), ("m", 3))

    withSQLConf(
      SQLConf.PARQUET_FIELD_ID_WRITE_ENABLED.key -> "true",
      SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key -> "true") {
      withTempPath { dir =>
        spark
          .createDataFrame(spark.sparkContext.parallelize(writeData), schema(struct(1, 2)))
          .write
          .mode("overwrite")
          .parquet(dir.getCanonicalPath)
        for ((label, readStruct, remap) <- cases; (column, index) <- columns) {
          withClue(s"$label, column $column: ") {
            def read(): DataFrame = spark.read
              .schema(schema(readStruct))
              .parquet(dir.getCanonicalPath)
              .select("id", column)
              .sort("id")
            def remapNested(value: Any): Any = value match {
              case null => null
              case r: Row => remap(r)
              case seq: Seq[_] => seq.map(remapNested)
              case map: Map[_, _] => map.map { case (k, v) => k -> remapNested(v) }
            }
            val expected = writeData.map(r => Row(r.get(0), remapNested(r.get(index))))

            if (column == "s" || isSpark41Plus) {
              checkSparkAnswerAndOperator(read())
            }
            val plan = stripAQEPlan(read().queryExecution.executedPlan)
            assert(
              collect(plan) { case scan: CometNativeScanExec => scan }.nonEmpty,
              s"expected CometNativeScanExec in the plan:\n$plan")
            // Pin the values too, so the test states what Spark answers rather than only
            // that Comet agrees with it.
            checkAnswer(read(), expected)
          }
        }
      }
    }
  }

  // The duplicate field id error Comet raises for `df` must carry the message Spark raises
  // for the same read, with the matching file fields listed the way `matchIdField` lists
  // them. `matched` is that list, for instance `"1": [x, y]`.
  // Spark 4 wraps field-id errors in FAILED_READ_FILE.NO_HINT, whose `path` names the data file
  // in `dir` that failed. Spark 3.5 raises them unwrapped, naming no file.
  private def assertFailedReadFileIn(error: Throwable, dir: File): Unit = {
    if (isSpark40Plus) {
      val chain = causeChain(error)
      val readError = chain
        .collectFirst {
          case e: SparkThrowable if e.getErrorClass == "FAILED_READ_FILE.NO_HINT" => e
        }
        .getOrElse(fail(s"Expected FAILED_READ_FILE.NO_HINT in:\n  ${chain.mkString("\n  ")}"))
      val path = readError.getMessageParameters.get("path")
      // Compare decoded local paths, so file:/// and file:/ spellings of the same file agree.
      val file = new File(new Path(path).toUri.getPath)
      assert(
        file.getParentFile.getCanonicalPath == dir.getCanonicalPath &&
          file.getName.endsWith(".parquet"),
        s"Expected a data file in $dir, got $path")
    }
  }

  private def checkDuplicateFieldIdMessage(df: => DataFrame, matched: String): Unit = {
    val (sparkError, cometError) = checkSparkAnswerMaybeThrows(df)
    // The deepest cause carrying the text: the wrappers above it quote it with a stack trace.
    def message(error: Option[Throwable]): String =
      error.toSeq
        .flatMap(causeChain)
        .flatMap(e => Option(e.getMessage))
        .reverse
        .find(_.contains("Found duplicate field(s)"))
        .getOrElse(fail(s"expected a duplicate field id error, got: $error"))
    val expected = message(sparkError)
    assert(
      expected.contains(s"Found duplicate field(s) $matched in id mapping mode"),
      s"Spark did not raise the expected duplicate field id error: $expected")
    assert(message(cometError) == expected)
  }

  // Port of Spark `ParquetFieldIdIOSuite.test("multiple id matches")` so the shim error path
  // is exercised on both 3.x and 4.x. The stock suite is the CI signal but it requires the
  // Spark test jars and `withAllParquetReaders`. Keeping a copy here lets us iterate locally.
  // On top of the port, the message is compared with Spark's in full.
  test("multiple id matches") {
    withSQLConf(SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key -> "true") {
      withTempPath { dir =>
        val readSchema =
          new StructType()
            .add("a", IntegerType, true, withId(1))

        val writeSchema =
          new StructType()
            .add("a", IntegerType, true, withId(1))
            .add("rand1", StringType, true, withId(2))
            .add("rand2", StringType, true, withId(1))

        val writeData = Seq(Row(100, "text", "txt"), Row(200, "more", "mr"))
        spark
          .createDataFrame(spark.sparkContext.parallelize(writeData), writeSchema)
          .write
          .mode("overwrite")
          .parquet(dir.getCanonicalPath)

        val cause = intercept[SparkException] {
          spark.read.schema(readSchema).parquet(dir.getCanonicalPath).collect()
        }.getCause
        assert(
          cause.isInstanceOf[RuntimeException] &&
            cause.getMessage.contains("Found duplicate field(s)"))
        checkDuplicateFieldIdMessage(
          spark.read.schema(readSchema).parquet(dir.getCanonicalPath),
          """"1": [a, rand2]""")
      }
    }
  }

  test("duplicate field id inside a struct is rejected when a requested id matches two fields") {
    // The requested struct names one id that two file fields carry. A requested schema that
    // repeats an id itself is declined at planning time, so this is the shape the native scan
    // still has to refuse. The schema adapter refuses it while resolving the file's fields,
    // with the message Spark raises for the same read.
    withSQLConf(SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key -> "true") {
      withTempPath { dir =>
        val schema =
          new StructType()
            .add(
              "s",
              new StructType()
                .add("x", LongType, true, withId(1))
                .add("y", LongType, true, withId(1)),
              true,
              withId(2))
        val readSchema =
          new StructType()
            .add("s", new StructType().add("x", LongType, true, withId(1)), true, withId(2))

        val writeData = Seq(Row(Row(42L, 43L)))
        spark
          .createDataFrame(spark.sparkContext.parallelize(writeData), schema)
          .write
          .mode("overwrite")
          .parquet(dir.getCanonicalPath)

        val df = spark.read.schema(readSchema).parquet(dir.getCanonicalPath)
        val scans = stripAQEPlan(df.queryExecution.executedPlan).collect {
          case scan: CometNativeScanExec => scan
        }
        assert(scans.nonEmpty, "expected CometNativeScanExec in the plan")
        val error = intercept[SparkException] {
          df.collect()
        }
        val cause = error.getCause
        assert(
          cause.isInstanceOf[RuntimeException] &&
            cause.getMessage.contains("Found duplicate field(s)"))
        assertFailedReadFileIn(error, dir)
        checkDuplicateFieldIdMessage(df, """"1": [x, y]""")
      }
    }
  }

  // Port of Spark `ParquetFieldIdIOSuite.test("read parquet file without ids")`, for the same
  // reason as the duplicate-id test above. It runs with the read flag off as well, since Spark's
  // `ParquetReadSupport` checks for missing ids before it consults the flag, and with id zero as
  // one of the read schemas, since zero is an id like any other.
  test("read parquet file without ids") {
    Seq("true", "false").foreach { readEnabled =>
      withSQLConf(SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key -> readEnabled) {
        withTempPath { dir =>
          val readSchema =
            new StructType()
              .add("a", IntegerType, true, withId(1))

          val writeSchema =
            new StructType()
              .add("a", IntegerType, true)
              .add("rand1", StringType, true)
              .add("rand2", StringType, true)

          val writeData = Seq(Row(100, "text", "txt"), Row(200, "more", "mr"))
          spark
            .createDataFrame(spark.sparkContext.parallelize(writeData), writeSchema)
            .write
            .mode("overwrite")
            .parquet(dir.getCanonicalPath)

          val idZeroSchema = new StructType().add("a", IntegerType, true, withId(0))
          Seq(readSchema, readSchema.add("b", StringType, true), idZeroSchema).foreach { schema =>
            withClue(s"read flag $readEnabled, schema $schema: ") {
              val error = intercept[SparkException] {
                spark.read.schema(schema).parquet(dir.getCanonicalPath).collect()
              }
              val cause = error.getCause
              assert(cause.isInstanceOf[RuntimeException] &&
                cause.getMessage.contains("Parquet file schema doesn't contain any field Ids"))
              assertFailedReadFileIn(error, dir)
              withSQLConf(SQLConf.IGNORE_MISSING_PARQUET_FIELD_ID.key -> "true") {
                val df = spark.read.schema(schema).parquet(dir.getCanonicalPath)
                if (readEnabled.toBoolean) {
                  // Spark's own assertion: no file field carries a requested id, so every
                  // column is null filled.
                  val expectedValues = (1 to schema.length).map(_ => null)
                  checkAnswer(df, Row(expectedValues: _*) :: Row(expectedValues: _*) :: Nil)
                } else {
                  checkSparkAnswerAndOperator(df)
                }
              }
            }
          }
        }
      }
    }
  }

  // Spark's `containsFieldIds` walks the whole file schema, so ids that sit only on struct
  // children count. The root field whose id the file lacks is null filled rather than rejected.
  test("a file whose field ids are only on nested fields reads without a missing-id error") {
    withSQLConf(SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key -> "true") {
      withTempPath { dir =>
        val nested = StructType(Seq(StructField("a", IntegerType, nullable = true, withId(11))))
        val writeSchema = new StructType().add("s", nested, true)
        val readSchema = new StructType()
          .add("s", nested, true)
          .add("missing", IntegerType, true, withId(7))
        val writeData = Seq(Row(Row(1)), Row(Row(2)))
        spark
          .createDataFrame(spark.sparkContext.parallelize(writeData), writeSchema)
          .write
          .mode("overwrite")
          .parquet(dir.getCanonicalPath)

        checkSparkAnswerAndOperator(spark.read.schema(readSchema).parquet(dir.getCanonicalPath))
      }
    }
  }

  // Spark's `containsFieldIds` walks the raw Parquet schema, where an id may sit on the
  // repeated `list` or `key_value` group of a list or map, which no Spark or Arrow field ever
  // shows. Such a file carries ids, so it is not rejected. With the read flag on, the root
  // fields ask for ids that no root field of the file carries and are null filled.
  test("ids on repeated list and key_value groups count as file ids") {
    withTempDir { dir =>
      val path = new Path(dir.toURI.toString, "part-r-0.parquet")
      val schema = MessageTypeParser.parseMessageType("""
        |message schema {
        |  optional group l (LIST) {
        |    repeated group list = 5 {
        |      optional int32 element;
        |    }
        |  }
        |  optional group m (MAP) {
        |    repeated group key_value = 6 {
        |      required int32 key;
        |      optional int32 value;
        |    }
        |  }
        |}
        |""".stripMargin)
      val writer = createParquetWriter(schema, path)
      (1 to 2).foreach { i =>
        val record = new SimpleGroup(schema)
        record.addGroup(0).addGroup(0).add(0, i)
        val entry = record.addGroup(1).addGroup(0)
        entry.add(0, i)
        entry.add(1, i * 10)
        writer.write(record)
      }
      writer.close()

      val readSchema = new StructType()
        .add("l", ArrayType(IntegerType), true, withId(5))
        .add("m", MapType(IntegerType, IntegerType), true, withId(6))
      Seq("false", "true").foreach { readEnabled =>
        withSQLConf(SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key -> readEnabled) {
          withClue(s"read flag $readEnabled: ") {
            checkSparkAnswerAndOperator(
              spark.read.schema(readSchema).parquet(dir.getCanonicalPath))
          }
        }
      }
    }
  }

  // Spark checks for missing ids against the pruned schema it hands the reader, so an id on a
  // column or struct child the query never reads does not reject a file without ids, and a
  // count reads no column at all. A read that touches an id-bearing field still raises.
  test("missing ids are checked against the pruned read schema") {
    withSQLConf(SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true") {
      withTempPath { dir =>
        val writeSchema = new StructType()
          .add("a", IntegerType)
          .add("b", IntegerType)
          .add("s", new StructType().add("a", IntegerType).add("b", IntegerType))
        val readSchema = new StructType()
          .add("a", IntegerType, true, withId(1))
          .add("b", IntegerType)
          .add(
            "s",
            new StructType().add("a", IntegerType, true, withId(11)).add("b", IntegerType))
        val writeData = Seq(Row(1, 2, Row(3, 4)), Row(5, 6, Row(7, 8)))
        spark
          .createDataFrame(spark.sparkContext.parallelize(writeData), writeSchema)
          .write
          .mode("overwrite")
          .parquet(dir.getCanonicalPath)

        def read(): DataFrame = spark.read.schema(readSchema).parquet(dir.getCanonicalPath)
        checkSparkAnswerAndOperator(read().select("b"))
        checkSparkAnswerAndOperator(read().select("s.b"))
        checkSparkAnswerAndOperator(read().selectExpr("count(*)"))
        assertMissingFieldIds(read().select("a"))
        assertMissingFieldIds(read().select("s.a"))
      }
    }
  }

  // Spark writes timestamps as INT96 by default. The id on `s` is in the Parquet schema, which
  // the check reads, so the file opens and `s` resolves by name.
  test("field ids on a struct holding a timestamp survive the missing-id check") {
    withSQLConf(SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key -> "false") {
      withTempPath { dir =>
        val nested = new StructType().add("a", IntegerType).add("ts", TimestampType)
        val schema = new StructType().add("s", nested, true, withId(1))
        val ts = Timestamp.valueOf("2020-01-01 00:00:00")
        val writeData = Seq(Row(Row(1, ts)), Row(Row(2, ts)))
        spark
          .createDataFrame(spark.sparkContext.parallelize(writeData), schema)
          .write
          .mode("overwrite")
          .parquet(dir.getCanonicalPath)

        checkSparkAnswerAndOperator(spark.read.schema(schema).parquet(dir.getCanonicalPath))
      }
    }
  }

  // Spark writes timestamps as INT96 by default, and the native scan's INT96 coercion rebuilds
  // struct, list and map fields, which must keep their metadata or an id on the container is
  // lost and the column reads as nulls. The read renames the column so only its id matches it.
  private val int96Ts = Timestamp.valueOf("2020-01-01 00:00:00")
  private val int96Inner = new StructType().add("a", IntegerType).add("ts", TimestampType)

  Seq[(String, DataType, Any)](
    ("struct", int96Inner, Row(1, int96Ts)),
    ("list", ArrayType(int96Inner), Seq(Row(1, int96Ts), Row(2, int96Ts))),
    ("map", MapType(StringType, int96Inner), Map("k" -> Row(1, int96Ts)))).foreach {
    case (label, dataType, value) =>
      test(s"an id on a $label column holding an INT96 timestamp matches it natively") {
        withSQLConf(SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key -> "true") {
          withTempPath { dir =>
            val rows = Seq(Row(value), Row(null))
            withSQLConf(
              CometConf.COMET_ENABLED.key -> "false",
              SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "INT96") {
              spark
                .createDataFrame(
                  spark.sparkContext.parallelize(rows),
                  new StructType().add("c", dataType, true, withId(1)))
                .write
                .parquet(dir.getCanonicalPath)
            }
            val readSchema = new StructType().add("renamed", dataType, true, withId(1))
            val df = spark.read.schema(readSchema).parquet(dir.getCanonicalPath)
            checkSparkAnswerAndOperator(df)
            checkAnswer(df, rows)
          }
        }
      }
  }

  // Ids on a struct below a struct or a list, and on its INT96 leaf, match renamed fields.
  // Spark's vectorized reader before 4.0 rejects the renamed struct below the list, so the
  // comparison with Spark runs from 4.0 on and the pinned rows hold everywhere.
  test("an id on a struct nested in a struct or list with an INT96 leaf matches it natively") {
    def schema(innerName: String, tsName: String): StructType = {
      def inner(innerId: Int, tsId: Int): StructType = new StructType().add(
        innerName,
        new StructType().add("a", IntegerType).add(tsName, TimestampType, true, withId(tsId)),
        true,
        withId(innerId))
      new StructType().add("s", inner(2, 3)).add("l", ArrayType(inner(4, 5)))
    }
    val rows = Seq(
      Row(Row(Row(1, int96Ts)), Seq(Row(Row(2, int96Ts)), Row(Row(3, int96Ts)))),
      Row(Row(null), Seq(Row(Row(4, null)), null)))

    withSQLConf(SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key -> "true") {
      withTempPath { dir =>
        withSQLConf(
          CometConf.COMET_ENABLED.key -> "false",
          SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "INT96") {
          spark
            .createDataFrame(spark.sparkContext.parallelize(rows), schema("inner", "ts"))
            .write
            .parquet(dir.getCanonicalPath)
        }
        val df = spark.read
          .schema(schema("renamed_inner", "renamed_ts"))
          .parquet(dir.getCanonicalPath)
        if (isSpark40Plus) {
          checkSparkAnswerAndOperator(df)
        }
        val plan = stripAQEPlan(df.queryExecution.executedPlan)
        assert(
          collect(plan) { case scan: CometNativeScanExec => scan }.nonEmpty,
          s"expected CometNativeScanExec in the plan:\n$plan")
        checkAnswer(df, rows)
      }
    }
  }

  // A Variant column is a struct of value and metadata in the Arrow schema, so the same coercion
  // rebuilds it when the file holds an INT96 column anywhere, and its id has to survive.
  test("an id on a Variant column next to an INT96 timestamp matches it natively") {
    assume(Utils.variantType.isDefined, "VariantType requires Spark 4.0+")
    withSQLConf(
      SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key -> "true",
      "spark.sql.variant.allowReadingShredded" -> "true",
      "spark.sql.variant.pushVariantIntoScan" -> "false") {
      withTempPath { dir =>
        withSQLConf(
          CometConf.COMET_ENABLED.key -> "false",
          SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "INT96") {
          spark
            .sql("""SELECT parse_json(j) AS v, t AS ts FROM VALUES
              |  ('{"a":1}', TIMESTAMP'2020-01-01 00:00:00'), (NULL, NULL) AS input(j, t)
              |""".stripMargin)
            .select(col("v").as("v", withId(1)), col("ts"))
            .coalesce(1)
            .write
            .parquet(dir.getCanonicalPath)
        }
        val readSchema = new StructType()
          .add("renamed", Utils.variantType.get, true, withId(1))
          .add("ts", TimestampType)
        val df = spark.read.schema(readSchema).parquet(dir.getCanonicalPath)
        checkSparkAnswerAndOperator(df)
        checkAnswer(
          df.selectExpr("to_json(renamed)", "ts"),
          Row("""{"a":1}""", int96Ts) :: Row(null, null) :: Nil)
      }
    }
  }

  // Spark checks each file on its own. A directory holding one file with ids and one without
  // raises on the second, and with `ignoreMissing` the file without ids reads as nulls because
  // no root field of it carries the requested id. Each side is written as one file. Spread over
  // the session's cores, each write would also leave an empty `part-00000`, and on Spark 3.x a
  // file without ids read after an empty one in the same task raises inside one more
  // `SparkException`, so the error the job reports would depend on which task failed first.
  test("a file without ids next to a file with ids is checked on its own") {
    withSQLConf(SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key -> "true") {
      withTempPath { dir =>
        val idSchema = new StructType().add("x", IntegerType, true, withId(1))
        val plainSchema = new StructType().add("a", IntegerType, true)
        val readSchema = new StructType().add("a", IntegerType, true, withId(1))
        spark
          .createDataFrame(spark.sparkContext.parallelize(Seq(Row(100), Row(200))), idSchema)
          .repartition(1)
          .write
          .mode("overwrite")
          .parquet(dir.getCanonicalPath)
        spark
          .createDataFrame(spark.sparkContext.parallelize(Seq(Row(1), Row(2))), plainSchema)
          .repartition(1)
          .write
          .mode("append")
          .parquet(dir.getCanonicalPath)

        assertMissingFieldIds(spark.read.schema(readSchema).parquet(dir.getCanonicalPath))

        withSQLConf(SQLConf.IGNORE_MISSING_PARQUET_FIELD_ID.key -> "true") {
          val df = spark.read.schema(readSchema).parquet(dir.getCanonicalPath)
          checkSparkAnswerAndOperator(df)
          checkAnswer(df, Row(100) :: Row(200) :: Row(null) :: Row(null) :: Nil)
        }
      }
    }
  }

  // Spark's own assertion from `ParquetFieldIdIOSuite`: the `SparkException` a read raises has
  // the `RuntimeException` from `ParquetReadSupport` as its cause.
  private def isMissingFieldIdsError(error: Throwable): Boolean = {
    val cause = error.getCause
    cause.isInstanceOf[RuntimeException] &&
    cause.getMessage.contains("Parquet file schema doesn't contain any field Ids")
  }

  // Spark and Comet both raise the missing field ids error for `df`, and Comet plans the read
  // natively, so the error comes from the native check rather than from a fallback to Spark.
  protected final def assertMissingFieldIds(df: => DataFrame): Unit = {
    checkCometOperators(stripAQEPlan(df.queryExecution.executedPlan))
    val (sparkError, cometError) = checkSparkAnswerMaybeThrows(df)
    Seq("Spark" -> sparkError, "Comet" -> cometError).foreach { case (engine, error) =>
      assert(
        error.exists(isMissingFieldIdsError),
        s"$engine: " + error.map(causeChain(_).mkString("\n  ")).getOrElse("no error"))
    }
  }
}

class ParquetReadV1Suite extends ParquetReadSuite with AdaptiveSparkPlanHelper {
  override protected def test(testName: String, testTags: Tag*)(testFun: => Any)(implicit
      pos: Position): Unit = {
    super.test(testName, testTags: _*)(withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> "parquet") {
      testFun
    })(pos)
  }

  override def checkParquetScan[T <: Product: ClassTag: TypeTag](
      data: Seq[T],
      f: Row => Boolean = _ => true): Unit = {
    withParquetDataFrame(data) { r =>
      val scans = collect(r.filter(f).queryExecution.executedPlan) {
        case p: CometScanExec =>
          p
        case p: CometNativeScanExec =>
          p
      }
      if (CometConf.COMET_ENABLED.get()) {
        assert(scans.nonEmpty)
      } else {
        assert(scans.isEmpty)
      }
    }
  }

  test("Test V1 parquet scan uses respective scanner") {
    Seq(("false", "FileScan parquet"), ("true", "CometNativeScan")).foreach {
      case (cometEnabled, expectedScanner) =>
        testScanner(cometEnabled, scanner = expectedScanner, v1 = Some("parquet"))
    }
  }

  test("test V1 parquet native scan -- case insensitive") {
    withTempPath { path =>
      spark.range(10).toDF("a").write.parquet(path.toString)
      withTable("test") {
        sql("create table test (A long) using parquet options (path '" + path + "')")
        val df = sql("select A from test")
        checkSparkAnswer(df)
        // TODO: pushed down filters do not used schema adapter in datafusion, will cause empty result
        // val df = sql("select * from test where A > 5")
        // checkSparkAnswer(df)
      }
    }
  }

  test("test V1 parquet scan filter pushdown of primitive types") {
    withTempPath { dir =>
      val path = new Path(dir.toURI.toString, "test1.parquet")
      val rows = 1000
      withSQLConf(CometConf.COMET_PARQUET_UNSIGNED_SMALL_INT_CHECK.key -> "true") {
        makeParquetFileAllPrimitiveTypes(
          path,
          dictionaryEnabled = false,
          0,
          rows,
          nullEnabled = false)
      }
      Seq(true, false).foreach { pushDown =>
        withSQLConf(
          SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> pushDown.toString,
          CometConf.COMET_PARQUET_ROW_FILTER_PUSHDOWN_ENABLED.key -> "true") {
          Seq(
            ("_1 = true", Math.ceil(rows.toDouble / 2)), // Boolean
            ("_2 = 1", Math.ceil(rows.toDouble / 256)), // Byte
            ("_3 = 1", 1), // Short
            ("_4 = 1", 1), // Integer
            ("_5 = 1", 1), // Long
            ("_6 = 1.0", 1), // Float
            ("_7 = 1.0", 1), // Double
            (s"_8 = '${1.toString * 48}'", 1), // String
            ("_21 = to_binary('1', 'utf-8')", 1), // binary
            ("_15 = 0.0", 1), // DECIMAL(5, 2)
            ("_16 = 0.0", 1), // DECIMAL(18, 10)
            (
              s"_17 = ${new BigDecimal(new BigInteger(("1" * 16).getBytes), 37).toString}",
              Math.ceil(rows.toDouble / 10)
            ), // DECIMAL(38, 37)
            (s"_19 = TIMESTAMP '${DateTimeUtils.toJavaTimestamp(1)}'", 1), // Timestamp
            ("_20 = DATE '1970-01-02'", 1) // Date
          ).foreach { case (whereCause, expectedRows) =>
            val df = spark.read
              .parquet(path.toString)
              .where(whereCause)
            val (_, cometPlan) = checkSparkAnswer(df)
            val scan = collect(cometPlan) {
              case p: CometScanExec =>
                assert(p.dataFilters.nonEmpty)
                p
              case p: CometNativeScanExec =>
                assert(p.dataFilters.nonEmpty)
                p
            }
            assert(scan.size == 1)

            if (pushDown) {
              assert(scan.head.metrics("output_rows").value == expectedRows)
            } else {
              assert(scan.head.metrics("output_rows").value == rows)
            }
          }
        }
      }
    }
  }

  test("read basic complex types") {
    // Array indexing in the queries below would throw INVALID_ARRAY_INDEX under ANSI.
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
      Seq(true, false).foreach(dictionaryEnabled => {
        withTempPath { dir =>
          val path = new Path(dir.toURI.toString, "complex_types.parquet")
          makeParquetFileComplexTypes(path, dictionaryEnabled, 10)
          withParquetTable(path.toUri.toString, "complex_types") {
            checkSparkAnswerAndOperator(sql("select * from complex_types"))
            // First level
            checkSparkAnswerAndOperator(sql(
              "select optional_array, array_of_struct, optional_map, complex_map from complex_types"))
            // second nested level
            checkSparkAnswerAndOperator(
              sql(
                "select optional_array[0], " +
                  "array_of_struct[0].field1, " +
                  "array_of_struct[0].optional_nested_array, " +
                  "optional_map.key, " +
                  "optional_map.value, " +
                  "map_keys(complex_map), " +
                  "map_entries(complex_map), " +
                  "map_values(complex_map) " +
                  "from complex_types"))
            // leaf fields
            checkSparkAnswerAndOperator(
              sql(
                "select optional_array[0], " +
                  "array_of_struct[0].field1, " +
                  "array_of_struct[0].optional_nested_array[0], " +
                  "optional_map.key, " +
                  "optional_map.value, " +
                  "map_keys(complex_map)[0].key_field1, " +
                  "map_keys(complex_map)[0].key_field2, " +
                  "map_entries(complex_map)[0].key, " +
                  "map_entries(complex_map)[0].value, " +
                  "map_values(complex_map)[0].value_field1, " +
                  "map_values(complex_map)[0].value_field2 " +
                  "from complex_types"))
          }
        }
      })
    }
  }

  test("reading ancient dates before 1582") {
    // Verify that legacy dates (before 1582-10-15) are read without error.
    // Comet does not support datetime rebasing, so these dates are read as if they were
    // written using the Proleptic Gregorian calendar (no rebase, no exception).
    val file =
      getResourceParquetFilePath("test-data/before_1582_date_v3_2_0.snappy.parquet")

    val df = spark.read.parquet(file)

    // Verify Comet scan is in the plan
    val plan = df.queryExecution.executedPlan
    checkCometOperators(plan)

    // Verify all 8 rows are read and contain dates before 1582
    val rows = df.collect()
    assert(rows.length == 8, s"Expected 8 rows, got ${rows.length}")
    rows.foreach { row =>
      val date = row.getDate(0)
      assert(date.toLocalDate.getYear < 1582, s"Expected date before 1582, got $date")
    }
  }

  private def writeMillisFixture(path: Path, secondRowMillis: Long): Unit = {
    val schema = MessageTypeParser.parseMessageType("""
      |message root {
      |  optional int64 id;
      |  optional int64 match_id;
      |  optional int64 ts(TIMESTAMP_MILLIS);
      |  optional group s {
      |    optional int32 k;
      |    optional int64 ts(TIMESTAMP_MILLIS);
      |  }
      |}
      |""".stripMargin)
    val writer = createParquetWriter(schema, path)
    Seq(0L, secondRowMillis).zipWithIndex.foreach { case (millis, k) =>
      val record = new SimpleGroup(schema)
      record.add(0, k.toLong)
      record.add(1, 0L)
      record.add(2, millis)
      val nested = record.addGroup(3)
      nested.add(0, k)
      nested.add(1, millis)
      writer.write(record)
    }
    writer.close()
  }

  private def writeFieldIdFixture(path: Path): Unit = {
    val schema = MessageTypeParser.parseMessageType("""
      |message root {
      |  optional int64 a = 1;
      |  optional int64 b = 2;
      |  optional group s = 3 {
      |    optional int32 k = 4;
      |  }
      |}
      |""".stripMargin)
    val writer = createParquetWriter(schema, path)
    val rec = new SimpleGroup(schema)
    rec.add(0, 10L)
    rec.add(1, 20L)
    rec.addGroup(2).add(0, 1)
    writer.write(rec)
    writer.close()
  }

  private def newV1OwnerSession(): org.apache.spark.sql.SparkSession = {
    val owner = spark.newSession()
    owner.conf.set(SQLConf.USE_V1_SOURCE_LIST.key, "parquet")
    owner
  }

  private def withOwnerViews(key: String, viewPrefix: String)(
      read: org.apache.spark.sql.SparkSession => DataFrame)(
      check: (String, String) => Unit): Unit = {
    val viewTrue = s"${viewPrefix}_true"
    val viewFalse = s"${viewPrefix}_false"
    val ownerTrue = newV1OwnerSession()
    ownerTrue.conf.set(key, "true")
    val ownerFalse = newV1OwnerSession()
    ownerFalse.conf.set(key, "false")
    withGlobalTempView(viewTrue, viewFalse) {
      read(ownerTrue).createOrReplaceGlobalTempView(viewTrue)
      read(ownerFalse).createOrReplaceGlobalTempView(viewFalse)
      check(s"global_temp.$viewTrue", s"global_temp.$viewFalse")
    }
  }

  private def assertPlanFallbackReason(df: DataFrame, expectedSubstring: String): Unit = {
    val plan = df.queryExecution.executedPlan
    assert(collect(plan) { case s: CometNativeScanExec => s }.isEmpty)
    val reasons = new org.apache.comet.ExtendedExplainInfo().getFallbackReasons(plan)
    assert(
      reasons.exists(_.contains(expectedSubstring)),
      s"Expected fallback containing '$expectedSubstring', got: ${reasons.mkString(", ")}")
  }

  test(
    "global temp view Parquet reader honors owner caseSensitivity and retains query SQL analysis") {
    withTempDir { dir =>
      val path = new Path(dir.toURI.toString, "safe_millis.parquet")
      writeMillisFixture(path, secondRowMillis = 1000L)
      val caseKey = SQLConf.CASE_SENSITIVE.key

      withOwnerViews(caseKey, "v_case")(
        _.read.schema("id long, match_id long, TS timestamp").parquet(path.toString)) {
        (vSens, vInsens) =>
          withSQLConf(caseKey -> "false") {
            checkSparkAnswerAndOperator(
              spark.sql(s"SELECT TS FROM $vSens WHERE id <=> match_id"),
              Seq(classOf[CometNativeScanExec]))
          }

          withSQLConf(caseKey -> "true") {
            checkSparkAnswerAndOperator(
              spark.sql(s"SELECT TS FROM $vInsens WHERE id <=> match_id"),
              Seq(classOf[CometNativeScanExec]))
            val err = intercept[org.apache.spark.sql.AnalysisException] {
              spark.sql(s"SELECT ts FROM $vInsens WHERE id <=> match_id")
            }
            assert(err.getMessage.contains("ts"))
          }

          Seq("false", "true").foreach { queryCase =>
            withSQLConf(caseKey -> queryCase) {
              val unionDf = spark.sql(
                s"SELECT 0 AS b, TS FROM $vSens WHERE id <=> match_id " +
                  "UNION ALL " +
                  s"SELECT 1 AS b, TS FROM $vInsens WHERE id <=> match_id")
              val (_, cometPlan) = checkSparkAnswerAndOperator(unionDf)
              assert(collect(cometPlan) { case s: CometNativeScanExec => s }.size == 2)
            }
          }
      }
    }
  }

  test("global temp view Parquet duplicate-field fallback honors owner caseSensitivity") {
    withTempDir { dir =>
      val dupPath = new Path(dir.toURI.toString, "dup_struct.parquet")
      val dupSchema = MessageTypeParser.parseMessageType("""
        |message root {
        |  optional group s {
        |    optional int64 a;
        |    optional int64 A;
        |  }
        |}
        |""".stripMargin)
      val dupWriter = createParquetWriter(dupSchema, dupPath)
      val rec = new SimpleGroup(dupSchema)
      val grp = rec.addGroup(0)
      grp.add(0, 1L)
      grp.add(1, 2L)
      dupWriter.write(rec)
      dupWriter.close()

      val caseKey = SQLConf.CASE_SENSITIVE.key
      val owner = newV1OwnerSession()
      owner.conf.set(caseKey, "true")

      withGlobalTempView("v_dup_struct") {
        owner.read
          .schema("s struct<a: long, A: long>")
          .parquet(dupPath.toString)
          .createOrReplaceGlobalTempView("v_dup_struct")

        withSQLConf(caseKey -> "false") {
          val df = spark.sql("SELECT s FROM global_temp.v_dup_struct")
          val (_, cometPlan) = checkSparkAnswerAndOperator(df)
          assert(collect(cometPlan) { case s: CometNativeScanExec => s }.size == 1)
        }

        owner.conf.set(caseKey, "false")
        withSQLConf(caseKey -> "true") {
          assertPlanFallbackReason(
            spark.sql("SELECT s FROM global_temp.v_dup_struct"),
            "field names collide case-insensitively")
        }
      }
    }
  }

  test("global temp view Parquet case-insensitive fallback checks unread serialized roots") {
    withTempDir { dir =>
      val path = new Path(dir.toURI.toString, "unread_root_case.parquet")
      val caseKey = SQLConf.CASE_SENSITIVE.key
      withSQLConf(CometConf.COMET_ENABLED.key -> "false", caseKey -> "true") {
        spark.sql("SELECT 42 AS `V`, 99 AS tail").write.parquet(path.toString)
      }

      val owner = newV1OwnerSession()
      owner.conf.set(caseKey, "true")

      withGlobalTempView("v_unread_alias", "v_unread_tail") {
        val base = owner.read.schema("v int, V int, tail int").parquet(path.toString)
        val chosenView = base.selectExpr("V AS chosen")
        assert(chosenView.queryExecution.analyzed.resolved)
        chosenView.createOrReplaceGlobalTempView("v_unread_alias")
        val tailView = base.select("tail")
        assert(tailView.queryExecution.analyzed.resolved)
        tailView.createOrReplaceGlobalTempView("v_unread_tail")

        withSQLConf(caseKey -> "true") {
          val dfSens = spark.sql("SELECT chosen FROM global_temp.v_unread_alias")
          checkSparkAnswerAndOperator(dfSens, Seq(classOf[CometNativeScanExec]))
          checkAnswer(dfSens, Seq(Row(42)))
        }

        owner.conf.set(caseKey, "false")
        withSQLConf(caseKey -> "true") {
          val dfColliding = spark.sql("SELECT chosen FROM global_temp.v_unread_alias")
          assertPlanFallbackReason(dfColliding, "field names collide case-insensitively")
          checkAnswer(dfColliding, Seq(Row(42)))
          checkSparkAnswer(dfColliding)

          val dfNonColliding = spark.sql("SELECT tail FROM global_temp.v_unread_tail")
          checkSparkAnswerAndOperator(dfNonColliding, Seq(classOf[CometNativeScanExec]))
          checkAnswer(dfNonColliding, Seq(Row(99)))
        }
      }
    }
  }

  test("global temp view Parquet reader honors owner static filterPushdown") {
    val errorClass =
      if (isSpark40Plus) "FAILED_READ_FILE.NO_HINT" else "_LEGACY_ERROR_TEMP_2064"
    withTempDir { dir =>
      val path = new Path(dir.toURI.toString, "overflow_static.parquet")
      writeMillisFixture(path, secondRowMillis = Long.MaxValue / 1000 + 1)
      val pushKey = SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key

      withOwnerViews(pushKey, "v_push")(_.read.parquet(path.toString)) { (vPushOn, vPushOff) =>
        withSQLConf(pushKey -> "false") {
          checkSparkAnswerAndOperator(
            spark.sql(s"SELECT s.ts FROM $vPushOn WHERE s.k < 0"),
            Seq(classOf[CometNativeScanExec]))
          checkSparkAnswerAndOperator(spark.sql(s"SELECT max(s.ts) FROM $vPushOn WHERE s.k < 0"))
        }

        withSQLConf(pushKey -> "true") {
          val errAgg = checkSparkError(
            spark.sql(s"SELECT max(s.ts) FROM $vPushOff WHERE s.k < 0"),
            errorClass)
          assert(errAgg.getCause.isInstanceOf[ArithmeticException])
          assert(errAgg.getCause.getMessage == "long overflow")

          val errProj =
            checkSparkError(spark.sql(s"SELECT s.ts FROM $vPushOff WHERE s.k < 0"), errorClass)
          assert(errProj.getCause.isInstanceOf[ArithmeticException])
          assert(errProj.getCause.getMessage == "long overflow")

          val intDf = spark.sql(s"SELECT id FROM $vPushOff WHERE s.k < 0")
          val (_, cometIntPlan) = checkSparkAnswerAndOperator(intDf)
          val scans = collect(cometIntPlan) { case s: CometNativeScanExec => s }
          assert(scans.size == 1 && scans.head.metrics("output_rows").value == 2)
        }
      }
    }
  }

  test("global temp view Parquet reader honors owner scalar-subquery filterPushdown") {
    assume(isSpark40Plus)
    withTempDir { dir =>
      val path = new Path(dir.toURI.toString, "overflow_subq.parquet")
      writeMillisFixture(path, secondRowMillis = Long.MaxValue / 1000 + 1)
      val pushKey = SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key

      withOwnerViews(pushKey, "v_subq")(_.read.parquet(path.toString)) { (vSubqOn, vSubqOff) =>
        withSQLConf(pushKey -> "false") {
          checkSparkAnswerAndOperator(
            spark.sql(s"SELECT s.ts FROM $vSubqOn " +
              "WHERE s.k < (SELECT min(cast(id as int)) FROM range(2))"))
        }

        withSQLConf(pushKey -> "true") {
          val errSubq = checkSparkError(
            spark.sql(s"SELECT s.ts FROM $vSubqOff " +
              "WHERE s.k < (SELECT min(cast(id as int)) FROM range(2))"),
            "FAILED_READ_FILE.NO_HINT")
          assert(errSubq.getCause.isInstanceOf[ArithmeticException])
          assert(errSubq.getCause.getMessage == "long overflow")
        }
      }
    }
  }

  test("global temp view Parquet pushdown honors owner setting at reader construction") {
    assume(isSpark40Plus)
    withTempDir { dir =>
      val path = new Path(dir.toURI.toString, "timing_millis.parquet")
      writeMillisFixture(path, secondRowMillis = Long.MaxValue / 1000 + 1)
      val pushKey = SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key

      // When pushdown is unchanged and there are no scalar subqueries, commonData must preserve
      // the exact NativeScanCommon bytes serialized during planning (without bumping expr_id).
      val ownerKeep = newV1OwnerSession()
      ownerKeep.conf.set(pushKey, "true")
      withGlobalTempView("v_keep") {
        ownerKeep.read.parquet(path.toString).createOrReplaceGlobalTempView("v_keep")
        withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false", pushKey -> "false") {
          val staticDf = spark.sql("SELECT s.ts FROM global_temp.v_keep WHERE s.k < 0")
          val staticScan =
            collect(staticDf.queryExecution.executedPlan) { case s: CometNativeScanExec =>
              s
            }.head
          val plannedCommon = staticScan.nativeOp.getNativeScan.getCommon
          assert(plannedCommon.getHasDataFilters && plannedCommon.getDataFiltersCount > 0)
          val plannedBytes = plannedCommon.toByteArray
          assert(staticDf.collect().isEmpty)
          assert(java.util.Arrays.equals(plannedBytes, staticScan.commonData))
          assert(staticDf.collect().isEmpty)
          assert(java.util.Arrays.equals(plannedBytes, staticScan.commonData))

          val mixedDf = spark.sql(
            "SELECT s.ts FROM global_temp.v_keep " +
              "WHERE id >= 0 AND s.k < (SELECT min(cast(id as int)) FROM range(2))")
          val mixedScan =
            collect(mixedDf.queryExecution.executedPlan) { case s: CometNativeScanExec => s }.head
          val mixedPlanned = mixedScan.nativeOp.getNativeScan.getCommon
          val staticCount = mixedPlanned.getDataFiltersCount
          assert(staticCount > 0)
          assert(mixedDf.collect().isEmpty)
          val firstMixedBytes = mixedScan.commonData
          val mixedParsed =
            org.apache.comet.serde.OperatorOuterClass.NativeScanCommon.parseFrom(firstMixedBytes)
          assert(mixedParsed.getDataFiltersCount == staticCount + 1)
          assert((0 until staticCount).forall(i =>
            mixedParsed.getDataFilters(i) == mixedPlanned.getDataFilters(i)))
          assert(mixedDf.collect().isEmpty)
          assert(java.util.Arrays.equals(firstMixedBytes, mixedScan.commonData))
        }
      }

      Seq(
        "SELECT s.ts FROM global_temp.v_timing WHERE s.k < 0",
        "SELECT s.ts FROM global_temp.v_timing " +
          "WHERE s.k < (SELECT min(cast(id as int)) FROM range(2))")
        .foreach { querySql =>
          Seq(("false", "true"), ("true", "false")).foreach { case (planPush, execPush) =>
            Seq("false", "true").foreach { queryPush =>
              val owner = newV1OwnerSession()
              owner.conf.set(pushKey, planPush)
              withGlobalTempView("v_timing") {
                owner.read.parquet(path.toString).createOrReplaceGlobalTempView("v_timing")
                withSQLConf(
                  SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
                  pushKey -> queryPush) {
                  val sparkDf = {
                    var d: DataFrame = null
                    withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
                      d = spark.sql(querySql)
                      d.queryExecution.executedPlan
                    }
                    d
                  }
                  val cometDf = spark.sql(querySql)
                  assert(collect(cometDf.queryExecution.executedPlan) {
                    case s: CometNativeScanExec =>
                      s
                  }.size == 1)

                  owner.conf.set(pushKey, execPush)
                  if (execPush == "true") {
                    assert(sparkDf.collect().isEmpty)
                    assert(cometDf.collect().isEmpty)
                    owner.conf.set(pushKey, "false")
                    assert(cometDf.collect().isEmpty)
                  } else {
                    val sparkErr = intercept[SparkException](sparkDf.collect())
                    val cometErr = intercept[SparkException](cometDf.collect())
                    assert(causeChain(sparkErr).exists(_.getMessage == "long overflow"))
                    assert(causeChain(cometErr).exists(_.getMessage == "long overflow"))
                  }
                }
              }
            }
          }
        }
    }
  }

  test("global temp view Parquet reader honors owner fieldId matching") {
    withTempDir { dir =>
      val path = new Path(dir.toURI.toString, "field_id.parquet")
      writeFieldIdFixture(path)
      val fieldIdKey = SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key
      val metaId1 = new MetadataBuilder().putLong("parquet.field.id", 1L).build()
      val readByIdSchema = StructType(Seq(StructField("b", LongType, nullable = true, metaId1)))

      withOwnerViews(fieldIdKey, "v_fid")(_.read.schema(readByIdSchema).parquet(path.toString)) {
        (vIdOn, vIdOff) =>
          withSQLConf(fieldIdKey -> "false") {
            checkSparkAnswerAndOperator(
              spark.sql(s"SELECT b FROM $vIdOn"),
              Seq(classOf[CometNativeScanExec]))
          }
          withSQLConf(fieldIdKey -> "true") {
            checkSparkAnswerAndOperator(
              spark.sql(s"SELECT b FROM $vIdOff"),
              Seq(classOf[CometNativeScanExec]))
          }
      }
    }
  }

  test("global temp view Parquet duplicate fieldId fallback honors owner setting") {
    withTempDir { dir =>
      val path = new Path(dir.toURI.toString, "field_id_dup.parquet")
      writeFieldIdFixture(path)
      val fieldIdKey = SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key
      val metaId1 = new MetadataBuilder().putLong("parquet.field.id", 1L).build()
      val dupFields = StructType(
        Seq(
          StructField("a", LongType, nullable = true, metaId1),
          StructField("b", LongType, nullable = true, metaId1)))
      val dupNestedSchema = StructType(Seq(StructField("s", dupFields, nullable = true)))

      Seq(
        (dupFields, "b", "duplicate Parquet field ids"),
        (dupFields, "a, b", "Unsupported schema"),
        (dupNestedSchema, "s", "Unsupported schema")).zipWithIndex.foreach {
        case ((schema, colName, reason), idx) =>
          withOwnerViews(fieldIdKey, s"v_fid_dup_$idx")(
            _.read.schema(schema).parquet(path.toString)) { (vIdOn, vIdOff) =>
            withSQLConf(fieldIdKey -> "false") {
              assertPlanFallbackReason(spark.sql(s"SELECT $colName FROM $vIdOn"), reason)
            }
            withSQLConf(fieldIdKey -> "true") {
              checkSparkAnswerAndOperator(
                spark.sql(s"SELECT $colName FROM $vIdOff"),
                Seq(classOf[CometNativeScanExec]))
            }
          }
      }
    }
  }

  test("global temp view Parquet reader honors owner missing-struct nullness setting") {
    assume(isSpark41Plus)
    withTempDir { dir =>
      val path = new Path(dir.toURI.toString, "missing_struct.parquet")
      writeFieldIdFixture(path)
      val nullStructKey = "spark.sql.legacy.parquet.returnNullStructIfAllFieldsMissing"
      val missingLeafSchema = StructType(
        Seq(StructField("s", StructType(Seq(StructField("zz", IntegerType, nullable = true))))))

      withOwnerViews(nullStructKey, "v_struct")(
        _.read.schema(missingLeafSchema).parquet(path.toString)) { (vNull, vNonNull) =>
        withSQLConf(nullStructKey -> "false") {
          checkSparkAnswerAndOperator(spark.sql(s"SELECT s IS NULL FROM $vNull"))
        }
        withSQLConf(nullStructKey -> "true") {
          checkSparkAnswerAndOperator(spark.sql(s"SELECT s IS NULL FROM $vNonNull"))
        }
      }
    }
  }

  test("global temp view Parquet Variant scan honors owner timestamp inference settings") {
    assume(Utils.variantType.isDefined, "VariantType requires Spark 4.0+")
    withTempPath { dir =>
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        spark
          .sql("""SELECT parse_json('{"a":1}') AS v""")
          .coalesce(1)
          .write
          .parquet(dir.getCanonicalPath)
      }
      Seq(
        (SQLConf.LEGACY_PARQUET_NANOS_AS_LONG.key, false),
        (SQLConf.PARQUET_INFER_TIMESTAMP_NTZ_ENABLED.key, true)).zipWithIndex.foreach {
        case ((confKey, ownerTrueIsNative), idx) =>
          withOwnerViews(confKey, s"v_var_$idx")(_.read.parquet(dir.getCanonicalPath)) {
            (vTrue, vFalse) =>
              val (vNative, qForNative, vFallback, qForFallback) =
                if (ownerTrueIsNative) (vTrue, "false", vFalse, "true")
                else (vFalse, "true", vTrue, "false")

              withSQLConf(
                "spark.sql.variant.allowReadingShredded" -> "true",
                "spark.sql.variant.pushVariantIntoScan" -> "false",
                confKey -> qForNative) {
                checkSparkAnswerAndOperator(
                  spark.sql(s"SELECT v FROM $vNative"),
                  Seq(classOf[CometNativeScanExec]))
              }

              withSQLConf(
                "spark.sql.variant.allowReadingShredded" -> "true",
                "spark.sql.variant.pushVariantIntoScan" -> "false",
                confKey -> qForFallback) {
                assertPlanFallbackReason(
                  spark.sql(s"SELECT v FROM $vFallback"),
                  "Native Variant scans require default Parquet timestamp inference")
              }
          }
      }
    }
  }

  test("global temp view Parquet reader honors owner enableVectorizedReader") {
    withTempDir { dir =>
      val path = new Path(dir.toURI.toString, "dec_narrow.parquet")
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        spark.sql("SELECT CAST(123456 AS DECIMAL(9, 0)) AS x").write.parquet(path.toString)
      }
      val vecKey = SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key
      val allowKey = CometConf.COMET_SCAN_ALLOW_DISABLED_PARQUET_VECTORIZED_READER.key

      withOwnerViews(vecKey, "v_vec")(_.read.schema("x decimal(4, 0)").parquet(path.toString)) {
        (vVecOn, vVecOff) =>
          // CometTestBase sets allowDisabledParquetVectorizedReader=true; restore the false
          // default so the vectorized-reader gate is exercised.
          withSQLConf(vecKey -> "true", allowKey -> "false") {
            val df = spark.sql(s"SELECT x FROM $vVecOff")
            assertPlanFallbackReason(df, s"$vecKey=false")
            checkAnswer(df, Seq(Row(null)))
            checkSparkAnswer(df)
          }

          withSQLConf(vecKey -> "false", allowKey -> "false") {
            val df = spark.sql(s"SELECT x FROM $vVecOn")
            assert(collect(df.queryExecution.executedPlan) { case s: CometNativeScanExec =>
              s
            }.size == 1)
            var sparkErr: SparkException = null
            withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
              sparkErr = intercept[SparkException](spark.sql(s"SELECT x FROM $vVecOn").collect())
            }
            val cometErr = intercept[SparkException](df.collect())
            assert(
              causeChain(sparkErr).exists(
                _.isInstanceOf[SchemaColumnConvertNotSupportedException]))
            assert(
              causeChain(cometErr).exists(
                _.isInstanceOf[SchemaColumnConvertNotSupportedException]))
          }

          withSQLConf(vecKey -> "true", allowKey -> "true") {
            val df = spark.sql(s"SELECT x FROM $vVecOff")
            assert(collect(df.queryExecution.executedPlan) { case s: CometNativeScanExec =>
              s
            }.size == 1)
          }
      }
    }
  }

  test("global temp view Parquet reader honors owner fieldId.read.ignoreMissing") {
    withTempDir { dir =>
      val path = new Path(dir.toURI.toString, "no_field_ids.parquet")
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        spark.sql("SELECT 100 AS a").write.parquet(path.toString)
      }
      val readIdKey = SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key
      val ignoreMissingKey = SQLConf.IGNORE_MISSING_PARQUET_FIELD_ID.key
      val schemaWithId = StructType(
        Seq(
          StructField(
            "a",
            IntegerType,
            nullable = true,
            new MetadataBuilder().putLong("parquet.field.id", 1L).build())))

      Seq(true, false).zipWithIndex.foreach { case (readIdEnabled, idx) =>
        withOwnerViews(ignoreMissingKey, s"v_fid_ign_$idx") { owner =>
          owner.conf.set(readIdKey, readIdEnabled.toString)
          owner.read.schema(schemaWithId).parquet(path.toString)
        } { (vIgnoreOn, vIgnoreOff) =>
          withSQLConf(readIdKey -> readIdEnabled.toString, ignoreMissingKey -> "false") {
            val df = spark.sql(s"SELECT a FROM $vIgnoreOn")
            checkSparkAnswerAndOperator(df, Seq(classOf[CometNativeScanExec]))
            checkAnswer(df, Seq(Row(if (readIdEnabled) null else 100)))
          }

          withSQLConf(readIdKey -> readIdEnabled.toString, ignoreMissingKey -> "true") {
            assertMissingFieldIds(spark.sql(s"SELECT a FROM $vIgnoreOff"))
          }
        }
      }
    }
  }

  test("global temp view Parquet reader honors owner int96TimestampConversion") {
    withTempDir { dir =>
      val impalaFile = new File(dir, "impala_timestamp.parq")
      val resStream = Thread
        .currentThread()
        .getContextClassLoader
        .getResourceAsStream("test-data/impala_timestamp.parq")
      assert(resStream != null, "Missing test-data/impala_timestamp.parq resource")
      try {
        val copied = java.nio.file.Files
          .copy(resStream, impalaFile.toPath, java.nio.file.StandardCopyOption.REPLACE_EXISTING)
        assert(copied > 0L)
      } finally {
        resStream.close()
      }
      val impalaPath = impalaFile.getCanonicalPath

      val nestedPath = new Path(dir.toURI.toString, "nested_ts.parquet")
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        spark
          .sql(
            "SELECT 7 AS id, " +
              "array(TIMESTAMP '2020-01-01 00:00:00') AS arr, " +
              "map(1, TIMESTAMP '2020-01-01 00:00:00') AS mp")
          .write
          .parquet(nestedPath.toString)
      }

      val int96Key = SQLConf.PARQUET_INT96_TIMESTAMP_CONVERSION.key
      val tzKey = SQLConf.SESSION_LOCAL_TIMEZONE.key

      Seq("Asia/Taipei", "America/Los_Angeles").zipWithIndex.foreach { case (ownerTz, idx) =>
        withOwnerViews(int96Key, s"v_int96_$idx") { owner =>
          owner.conf.set(tzKey, ownerTz)
          owner.read.parquet(impalaPath)
        } { (vConvOn, vConvOff) =>
          withSQLConf(int96Key -> "false", tzKey -> "UTC") {
            val dfOn = spark.sql(s"SELECT unix_timestamp(ts) FROM $vConvOn")
            assertPlanFallbackReason(dfOn, s"$int96Key=true")
            checkSparkAnswer(dfOn)

            val dfFilterCount = spark.sql(
              s"SELECT count(*) FROM $vConvOn WHERE ts < TIMESTAMP '2001-01-01 00:00:00'")
            assertPlanFallbackReason(dfFilterCount, s"$int96Key=true")
            checkSparkAnswer(dfFilterCount)

            // Projections that do not read TimestampType stay native.
            val dfCountOnly = spark.sql(s"SELECT count(*) FROM $vConvOn")
            checkSparkAnswerAndOperator(dfCountOnly, Seq(classOf[CometNativeScanExec]))

            val dfOff = spark.sql(s"SELECT unix_timestamp(ts) FROM $vConvOff")
            val (_, cometPlanOff) = checkSparkAnswerAndOperator(dfOff)
            assert(collect(cometPlanOff) { case s: CometNativeScanExec => s }.size == 1)

            val unionDf = spark.sql(
              s"SELECT 0 AS src, unix_timestamp(ts) AS u FROM $vConvOn " +
                "UNION ALL " +
                s"SELECT 1 AS src, unix_timestamp(ts) AS u FROM $vConvOff")
            checkSparkAnswer(unionDf)
            val unionPlan = unionDf.queryExecution.executedPlan
            assert(collect(unionPlan) { case s: CometNativeScanExec => s }.size == 1)
            assert(collect(unionPlan) {
              case f: org.apache.spark.sql.execution.FileSourceScanExec => f
            }.size == 1)
          }
        }
      }

      // Nested Array/Map TimestampType columns fall back when owner conversion is enabled,
      // while integer-only projections and Spark 4.0+ TIMESTAMP_NTZ reads stay native.
      withOwnerViews(int96Key, "v_int96_nested") { owner =>
        owner.conf.set(tzKey, "Asia/Taipei")
        owner.read.parquet(nestedPath.toString)
      } { (vNestedOn, _) =>
        withSQLConf(int96Key -> "false", tzKey -> "UTC") {
          assertPlanFallbackReason(spark.sql(s"SELECT arr FROM $vNestedOn"), s"$int96Key=true")
          assertPlanFallbackReason(spark.sql(s"SELECT mp FROM $vNestedOn"), s"$int96Key=true")
          checkSparkAnswerAndOperator(
            spark.sql(s"SELECT id FROM $vNestedOn"),
            Seq(classOf[CometNativeScanExec]))
        }
      }

      if (isSpark40Plus) {
        withOwnerViews(int96Key, "v_int96_ntz") { owner =>
          owner.conf.set(tzKey, "Asia/Taipei")
          owner.read.schema("ts timestamp_ntz").parquet(impalaPath)
        } { (vNtzOn, _) =>
          withSQLConf(int96Key -> "false", tzKey -> "UTC") {
            checkSparkAnswerAndOperator(
              spark.sql(s"SELECT ts FROM $vNtzOn"),
              Seq(classOf[CometNativeScanExec]))
          }
        }
      }
    }
  }
}
