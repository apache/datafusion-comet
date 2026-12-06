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

package org.apache.comet.exec

import scala.util.Try

import org.scalactic.source.Position
import org.scalatest.Tag

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.parquet.hadoop.{ParquetFileReader, ParquetWriter}
import org.apache.parquet.hadoop.api.WriteSupport
import org.apache.parquet.hadoop.api.WriteSupport.WriteContext
import org.apache.parquet.io.api.RecordConsumer
import org.apache.parquet.schema.MessageTypeParser
import org.apache.spark.sql.{CometTestBase, DataFrame, Row}
import org.apache.spark.sql.comet.CometNativeScanExec
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.datasources.SchemaColumnConvertNotSupportedException
import org.apache.spark.sql.functions.{array, col}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

import org.apache.comet.{CometConf, CometNativeException, ExtendedExplainInfo}
import org.apache.comet.CometSparkSessionExtensions.isSpark41Plus

class CometNativeReaderSuite extends CometTestBase with AdaptiveSparkPlanHelper {

  override protected def test(testName: String, testTags: Tag*)(testFun: => Any)(implicit
      pos: Position): Unit = {
    super.test(testName, testTags: _*) {
      withSQLConf(
        CometConf.COMET_EXEC_ENABLED.key -> "true",
        SQLConf.USE_V1_SOURCE_LIST.key -> "parquet",
        CometConf.COMET_ENABLED.key -> "true",
        CometConf.COMET_EXPLAIN_FALLBACK_ENABLED.key -> "false") {
        testFun
      }
    }
  }

  private def causeMessages(error: Throwable): String =
    causeChain(error).flatMap(e => Option(e.getMessage)).mkString("\n")

  test("duplicate Parquet field names - Spark logical schema legality") {
    withTempPath { path =>
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        spark.range(3).coalesce(1).write.parquet(path.toString)
        Seq(
          "s struct<dup: bigint, dup: bigint>",
          "s array<struct<dup: bigint, dup: bigint>>",
          "s map<string, struct<dup: bigint, dup: bigint>>",
          "s struct<t: struct<dup: bigint, dup: bigint>>").foreach { schema =>
          val error = intercept[org.apache.spark.sql.AnalysisException] {
            spark.read.schema(schema).parquet(path.toString).collect()
          }
          assert(error.getMessage.contains("COLUMN_ALREADY_EXISTS"), error.getMessage)
        }
      }
    }
  }

  Seq(
    ("two children", "named_struct('dup', id, 'dup', id + 100)", "struct<dup: bigint>"),
    (
      "three children",
      "named_struct('dup', id, 'dup', id + 100, 'dup', id + 200)",
      "struct<dup: bigint>"),
    (
      "distinct sibling",
      "named_struct('dup', id, 'dup', id + 100, 'other', id + 900)",
      "struct<dup: bigint, other: bigint>"),
    (
      "array element",
      "array(named_struct('dup', id, 'dup', id + 100))",
      "array<struct<dup: bigint>>"),
    (
      "map value",
      "map('key', named_struct('dup', id, 'dup', id + 100))",
      "map<string, struct<dup: bigint>>")).foreach { case (shape, expression, readType) =>
    Seq(1, 4096).foreach { batchSize =>
      test(s"duplicate Parquet field names fail clearly - $shape batch $batchSize") {
        withSQLConf(
          SQLConf.CASE_SENSITIVE.key -> "true",
          CometConf.COMET_BATCH_SIZE.key -> batchSize.toString) {
          withTempPath { path =>
            withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
              spark
                .range(3)
                .coalesce(1)
                .selectExpr(s"$expression as s")
                .write
                .parquet(path.toString)
              // The file is readable by Spark with an explicit schema.
              assert(
                spark.read.schema(s"s $readType").parquet(path.toString).collect().length == 3)
            }
            val df = spark.read.schema(s"s $readType").parquet(path.toString)
            assert(
              find(df.queryExecution.executedPlan)(_.isInstanceOf[CometNativeScanExec]).isDefined)
            val error = intercept[Exception](df.collect())
            val messages = causeMessages(error)
            assert(messages.contains("duplicate Parquet field name 'dup'"), messages)
            assert(!messages.toLowerCase.contains("case-insensitive"), messages)
            // The refusal is Comet's own execution error, the class the root duplicate check
            // raises too, and never Spark's INTERNAL_ERROR, which is reserved for engine bugs.
            val chain = causeChain(error)
            assert(chain.exists(_.isInstanceOf[CometNativeException]), messages)
            assert(!messages.contains("INTERNAL_ERROR"), messages)
          }
        }
      }
    }
  }

  test("duplicate Parquet field names - multiple files and schema merge") {
    withTempPath { cleanPath =>
      withTempPath { duplicatePath =>
        withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
          spark
            .range(3)
            .coalesce(1)
            .selectExpr("named_struct('dup', id, 'other', id + 900) as s")
            .write
            .parquet(cleanPath.toString)
          spark
            .range(3)
            .coalesce(1)
            .selectExpr("named_struct('dup', id, 'dup', id + 100, 'other', id + 900) as s")
            .write
            .parquet(duplicatePath.toString)
        }
        val paths = Seq(cleanPath.toString, duplicatePath.toString)
        Seq("true", "false").foreach { mergeSchema =>
          Seq(true, false).foreach { caseSensitive =>
            withSQLConf(SQLConf.CASE_SENSITIVE.key -> caseSensitive.toString) {
              // mergeSchema only affects inference; an explicit schema reads the unique sibling.
              val unique = spark.read
                .option("mergeSchema", mergeSchema)
                .schema("s struct<other: bigint>")
                .parquet(paths: _*)
              assert(find(unique.queryExecution.executedPlan)(
                _.isInstanceOf[CometNativeScanExec]).isDefined)
              checkSparkAnswerAndOperator(unique)
              checkAnswer(unique, Seq(900L, 901L, 902L, 900L, 901L, 902L).map(n => Row(Row(n))))
              checkAnswer(
                unique.where("s.other >= 901"),
                Seq(901L, 902L, 901L, 902L).map(n => Row(Row(n))))
              val duplicate = spark.read
                .option("mergeSchema", mergeSchema)
                .schema("s struct<dup: bigint>")
                .parquet(paths: _*)
              assert(find(duplicate.queryExecution.executedPlan)(
                _.isInstanceOf[CometNativeScanExec]).isDefined)
              val error = intercept[Exception](duplicate.collect())
              assert(causeMessages(error).toLowerCase.contains("duplicate"), causeMessages(error))
            }
          }
        }
        withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
          val inferred = intercept[org.apache.spark.sql.AnalysisException] {
            spark.read.parquet(duplicatePath.toString).schema
          }
          assert(inferred.getMessage.contains("COLUMN_ALREADY_EXISTS"), inferred.getMessage)
        }
      }
    }
  }

  test("duplicate Parquet field names - unprojected fields and repeated reads") {
    withTempPath { path =>
      withSQLConf(CometConf.COMET_ENABLED.key -> "false", SQLConf.CASE_SENSITIVE.key -> "true") {
        spark
          .range(3)
          .selectExpr("id", "named_struct('dup', id, 'dup', id + 100) as s")
          .write
          .parquet(path.toString)
      }
      Seq(true, false).foreach { caseSensitive =>
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> caseSensitive.toString) {
          val name = if (caseSensitive) "id" else "ID"
          val df = spark.read
            .schema(s"$name bigint, s struct<dup: bigint>")
            .parquet(path.toString)
            .select(name)
          assert(
            find(df.queryExecution.executedPlan)(_.isInstanceOf[CometNativeScanExec]).isDefined)
          (1 to 2).foreach { _ =>
            checkAnswer(df, Seq(Row(0L), Row(1L), Row(2L)))
            checkAnswer(df.where("id > 1000"), Seq.empty)
            checkAnswer(df.selectExpr("count(*)"), Seq(Row(3L)))
          }
        }
      }
    }
  }

  test("duplicate Parquet field names - root group and unprojected root duplicates") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      withTempPath { path =>
        writeDirect(
          path.toString,
          "message spark_schema { optional int64 a = 1; optional int64 a = 2; optional int64 b = 3; }",
          { rc =>
            rc.startMessage()
            Seq(("a", 0, 1L), ("a", 1, 2L), ("b", 2, 3L)).foreach { case (name, index, value) =>
              rc.startField(name, index)
              rc.addLong(value)
              rc.endField(name, index)
            }
            rc.endMessage()
          })
        withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
          checkAnswer(spark.read.schema("a bigint").parquet(path.toString), Seq(Row(1L)))
        }
        val selected = spark.read.schema("a bigint").parquet(path.toString)
        assert(
          find(selected.queryExecution.executedPlan)(
            _.isInstanceOf[CometNativeScanExec]).isDefined)
        val error = intercept[Exception](selected.collect())
        val messages = causeMessages(error)
        assert(messages.contains("duplicate Parquet field name 'a'"), messages)
        val valid = spark.read.schema("b bigint").parquet(path.toString)
        assert(
          find(valid.queryExecution.executedPlan)(_.isInstanceOf[CometNativeScanExec]).isDefined)
        (1 to 2).foreach { _ => checkAnswer(valid, Seq(Row(3L))) }
        withSQLConf(SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key -> "true") {
          val schema = new StructType().add(
            "renamed_b",
            LongType,
            nullable = true,
            new MetadataBuilder().putLong("parquet.field.id", 3L).build())
          val byId = spark.read.schema(schema).parquet(path.toString)
          assert(
            find(byId.queryExecution.executedPlan)(_.isInstanceOf[CometNativeScanExec]).isDefined)
          (1 to 2).foreach { _ => checkAnswer(byId, Seq(Row(3L))) }
          for (id <- Seq(1L, 2L); name <- Seq("a", "renamed_a")) {
            val duplicateSchema = new StructType().add(
              name,
              LongType,
              nullable = true,
              new MetadataBuilder().putLong("parquet.field.id", id).build())
            val duplicate = spark.read.schema(duplicateSchema).parquet(path.toString)
            val error = intercept[Exception](duplicate.collect())
            val messages = causeMessages(error)
            assert(messages.contains("duplicate Parquet field name 'a'"), messages)
          }
        }
      }
    }
  }

  test(
    "duplicate Parquet field names - distinct siblings and repeated names in separate groups") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      withTempPath { path =>
        withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
          spark
            .range(3)
            .selectExpr(
              "named_struct('dup', id, 'Dup', id + 100) as s",
              "named_struct('dup', id + 200) as t")
            .write
            .parquet(path.toString)
        }
        def read = spark.read
          .schema("s struct<dup: bigint, Dup: bigint>, t struct<dup: bigint>")
          .parquet(path.toString)
        assert(
          find(read.queryExecution.executedPlan)(_.isInstanceOf[CometNativeScanExec]).isDefined)
        checkSparkAnswer(read)
      }
    }
  }

  test("native reader case sensitivity") {
    withTempPath { path =>
      spark.range(10).toDF("a").write.parquet(path.toString)
      Seq(true, false).foreach { caseSensitive =>
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> caseSensitive.toString) {
          val tbl = s"case_sensitivity_${caseSensitive}_${System.currentTimeMillis()}"
          sql(s"create table $tbl (A long) using parquet options (path '" + path + "')")
          val df = sql(s"select A from $tbl")
          checkSparkAnswer(df)
        }
      }
    }
  }

  test("native reader duplicate fields in case-insensitive mode") {
    withTempPath { path =>
      // Write parquet with columns A, B, b (B and b are duplicates case-insensitively)
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
        spark
          .range(5)
          .selectExpr("id as A", "id as B", "id as b")
          .write
          .mode("overwrite")
          .parquet(path.toString)
      }
      val tbl = s"dup_fields_${System.currentTimeMillis()}"
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
        sql(s"create table $tbl (A long, B long) using parquet options (path '${path}')")
      }
      // In case-insensitive mode, selecting B should fail because both B and b match
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
        val e = intercept[Exception] {
          sql(s"select B from $tbl").collect()
        }
        assert(
          e.getMessage.contains("duplicate field") ||
            e.getMessage.contains("Found duplicate field") ||
            (e.getCause != null && e.getCause.getMessage.contains("duplicate field")) ||
            (e.getCause != null && e.getCause.getMessage.contains("Found duplicate field")),
          s"Expected duplicate field error, got: ${e.getMessage}")
      }
      // In case-sensitive mode, selecting B should work fine
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
        val df = sql(s"select A from $tbl")
        assert(df.collect().length == 5)
      }
      sql(s"drop table if exists $tbl")
    }
  }

  test("native reader duplicate top-level fields in case-insensitive mode (non-ASCII)") {
    withTempPath { path =>
      // Two distinct top-level columns that fold to the same name under toLowerCase(Locale.ROOT).
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
        spark
          .range(5)
          .selectExpr("id as `CAFÉ`", "id as `café`")
          .write
          .mode("overwrite")
          .parquet(path.toString)
      }
      val readSchema = new StructType().add("Café", LongType, nullable = true)
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
        val df = spark.read.schema(readSchema).parquet(path.toString)
        // Confirm Comet's native scan raises this, not a Spark fallback that emits the same
        // _LEGACY_ERROR_TEMP_2093 "duplicate field" substring for the same input.
        assert(
          find(df.queryExecution.executedPlan)(_.isInstanceOf[CometNativeScanExec]).isDefined,
          "expected a CometNativeScanExec so the duplicate error is raised by Comet")
        val e = intercept[Exception] {
          df.collect()
        }
        assert(
          e.getMessage.contains("duplicate field") ||
            (e.getCause != null && e.getCause.getMessage.contains("duplicate field")),
          s"Expected duplicate field error, got: ${e.getMessage}")
      }
    }
  }

  for (requestedName <- Seq("Café", "café")) {
    test(s"native reader duplicate nested struct fields: $requestedName (case-insensitive)") {
      withTempPath { path =>
        // Sibling struct fields that fold to the same name; the nested convert must raise the same
        // duplicate-field error Spark raises, not panic or resolve arbitrarily.
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
          spark
            .range(3)
            .selectExpr("named_struct('CAFÉ', id, 'café', id) as s")
            .write
            .mode("overwrite")
            .parquet(path.toString)
        }
        val readSchema =
          new StructType()
            .add("s", new StructType().add(requestedName, LongType, nullable = true))
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
          val df = spark.read.schema(readSchema).parquet(path.toString)
          // Confirm Comet's native scan (its nested Struct convert) raises this, not a Spark
          // fallback that emits the same "duplicate field" substring for the same input.
          assert(
            find(df.queryExecution.executedPlan)(_.isInstanceOf[CometNativeScanExec]).isDefined,
            "expected a CometNativeScanExec so the duplicate error is raised by Comet")
          val e = intercept[Exception] {
            df.collect()
          }
          assert(
            e.getMessage.contains("duplicate field") ||
              (e.getCause != null && e.getCause.getMessage.contains("duplicate field")),
            s"Expected duplicate field error, got: ${e.getMessage}")
        }
      }
    }
  }

  test("native reader case-insensitive resolution for top-level and nested struct fields") {
    // Files carry mixed-case top-level and nested field names. Reading them back
    // through a differently cased schema must mirror Spark's ParquetReadSupport.
    // With spark.sql.caseSensitive=false the fields resolve via
    // name.toLowerCase(Locale.ROOT). With caseSensitive=true they must not match,
    // so the struct reads as null. Covers ASCII and non-ASCII folding, at both the
    // top level and inside a struct.
    val cases = Seq(
      ("PersonInfo", "FirstName", "personinfo", "firstname"),
      ("CAFÉ", "RÉSUMÉ", "café", "résumé"))

    cases.foreach { case (fileTop, fileInner, readTop, readInner) =>
      withTempPath { path =>
        val fileSchema = new StructType().add(
          fileTop,
          new StructType()
            .add(fileInner, StringType, nullable = true)
            .add("Age", IntegerType, nullable = true),
          nullable = true)
        val data = java.util.Arrays.asList(Row(Row("John", 35)), Row(Row("Jane", 40)))
        spark
          .createDataFrame(data, fileSchema)
          .repartition(1)
          .write
          .parquet(path.toString)

        // Read schema differs in case at the top level, the nested field, and Age.
        val readSchema = new StructType().add(
          readTop,
          new StructType()
            .add(readInner, StringType, nullable = true)
            .add("age", IntegerType, nullable = true),
          nullable = true)

        // Case-insensitive: names resolve to the file's differently cased fields.
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
          val df = spark.read.schema(readSchema).parquet(path.toString)
          val (_, cometPlan) = checkSparkAnswerAndOperator(df)
          assert(
            cometPlan.collect { case n: CometNativeScanExec => n }.nonEmpty,
            "Expected a CometNativeScanExec")
          assert(
            df.collect().forall(!_.isNullAt(0)),
            s"case-insensitive read of $readTop should resolve to $fileTop, not null")
        }

        // Case-sensitive: the differently cased names must not match, so the native
        // reader returns a null struct, exactly as Spark does.
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
          val df = spark.read.schema(readSchema).parquet(path.toString)
          checkSparkAnswer(df)
          assert(
            df.collect().forall(_.isNullAt(0)),
            s"case-sensitive read of $readTop should not match $fileTop")
        }
      }
    }
  }

  test("native reader non-ASCII fold follows the JVM Unicode table") {
    // `Ƛ` (U+A7DC) is a witness for the JNI fold: Rust's `to_lowercase` folds it to `ƛ`
    // (U+019B) but JDK 11/17/21/22 leave it unchanged, so a case-insensitive read of `ƛ`
    // against a file column `Ƛ` must resolve the way the JVM does (no match, all null) rather
    // than the way a Rust in-process fold would (match, the id values). Asserting through
    // `checkSparkAnswer` rather than a literal null keeps it honest on a future JDK that does
    // fold `Ƛ`. Unlike the `U+A7C0`/`U+10570` families, no JDK we support folds `Ƛ`, so this
    // stays stable.
    withTempPath { path =>
      spark.range(3).selectExpr("id as `Ƛ`").write.parquet(path.toString)
      val readSchema = new StructType().add("ƛ", LongType, nullable = true)
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
        val df = spark.read.schema(readSchema).parquet(path.toString)
        val (_, cometPlan) = checkSparkAnswerAndOperator(df)
        assert(
          cometPlan.collect { case n: CometNativeScanExec => n }.nonEmpty,
          "Expected a CometNativeScanExec")
      }
    }
  }

  test("duplicate Parquet field names - exact-name projection works in both resolver modes") {
    withTempPath { path =>
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        spark
          .range(3)
          .coalesce(1)
          .selectExpr("named_struct('dup', id, 'dup', id + 100, 'other', id + 900) as s")
          .write
          .parquet(path.toString)
      }
      Seq(true, false).foreach { caseSensitive =>
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> caseSensitive.toString) {
          val df = spark.read.schema("s struct<other: bigint>").parquet(path.toString)
          assert(
            find(df.queryExecution.executedPlan)(_.isInstanceOf[CometNativeScanExec]).isDefined)
          checkSparkAnswerAndOperator(df)
          checkAnswer(df, Seq(Row(Row(900L)), Row(Row(901L)), Row(Row(902L))))
        }
      }
    }
  }

  Seq(
    (
      "map",
      "map('k', named_struct('dup', id, 'dup', id + 100, 'other', id + 900))",
      "s map<string, struct<other: bigint>>"),
    (
      "case",
      "named_struct('dup', id, 'dup', id + 100, 'other', id + 900)",
      "S struct<OTHER: bigint>")).foreach { case (shape, expression, schema) =>
    test(s"duplicate Parquet field names - non-pruning $shape fails clearly") {
      withTempPath { path =>
        withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
          spark.range(3).coalesce(1).selectExpr(s"$expression as s").write.parquet(path.toString)
          assert(spark.read.schema(schema).parquet(path.toString).collect().length == 3)
        }
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
          val df = spark.read.schema(schema).parquet(path.toString)
          assert(
            find(df.queryExecution.executedPlan)(_.isInstanceOf[CometNativeScanExec]).isDefined)
          val error = intercept[Exception](df.collect())
          val messages = causeMessages(error)
          assert(messages.contains("duplicate Parquet field name 'dup'"), messages)
        }
      }
    }
  }

  Seq(
    (
      "struct",
      "named_struct('dup', id, 'dup', id + 100, 'other', id + 900)",
      "struct<other: bigint>",
      "s.other",
      (n: Long) => Row(Row(n))),
    (
      "deeper",
      "named_struct('t', named_struct('dup', id, 'dup', id + 100, 'other', id + 900))",
      "struct<t: struct<other: bigint>>",
      "s.t.other",
      (n: Long) => Row(Row(Row(n)))),
    (
      "array",
      "array(named_struct('dup', id, 'dup', id + 100, 'other', id + 900))",
      "array<struct<other: bigint>>",
      "s[0].other",
      (n: Long) => Row(Seq(Row(n)))))
    .foreach { case (shape, expression, readType, predicate, expected) =>
      test(s"duplicate Parquet field names - $shape projection and positive filter") {
        withTempPath { path =>
          withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
            spark
              .range(3)
              .coalesce(1)
              .selectExpr(s"$expression as s")
              .write
              .parquet(path.toString)
          }
          Seq(1, 4096).foreach { batchSize =>
            withSQLConf(
              SQLConf.CASE_SENSITIVE.key -> "true",
              CometConf.COMET_BATCH_SIZE.key -> batchSize.toString,
              CometConf.COMET_PARQUET_ROW_FILTER_PUSHDOWN_ENABLED.key -> "true") {
              val df = spark.read.schema(s"s $readType").parquet(path.toString)
              assert(
                find(df.queryExecution.executedPlan)(
                  _.isInstanceOf[CometNativeScanExec]).isDefined)
              checkAnswer(df, Seq(900L, 901L, 902L).map(expected))
              checkSparkAnswer(df)
              val filtered = df.where(s"$predicate >= 901")
              checkAnswer(filtered, Seq(901L, 902L).map(expected))
              checkSparkAnswer(filtered)
            }
          }
        }
      }
    }

  test("native reader - read simple STRUCT fields") {
    testSingleLineQuery(
      """
        |select named_struct('firstName', 'John', 'lastName', 'Doe', 'age', 35) as personal_info union all
        |select named_struct('firstName', 'Jane', 'lastName', 'Doe', 'age', 40) as personal_info
        |""".stripMargin,
      "select personal_info.* from tbl")
  }

  test("native reader - read simple ARRAY fields") {
    testSingleLineQuery(
      """
        |select array(1, 2, 3) as arr union all
        |select array(2, 3, 4) as arr
        |""".stripMargin,
      "select arr from tbl")
  }

  test("native reader - read STRUCT of ARRAY fields") {
    testSingleLineQuery(
      """
        |select named_struct('col', arr) c0 from
        |(
        |  select array(1, 2, 3) as arr union all
        |  select array(2, 3, 4) as arr
        |)
        |""".stripMargin,
      "select c0 from tbl")
  }

  test("native reader - read ARRAY of ARRAY fields") {
    testSingleLineQuery(
      """
        |select array(arr0, arr1) c0 from
        |(
        |  select array(1, 2, 3) as arr0, array(2, 3, 4) as arr1
        |)
        |""".stripMargin,
      "select c0 from tbl")
  }

  test("native reader - read ARRAY of STRUCT fields") {
    testSingleLineQuery(
      """
        |select array(str0, str1) c0 from
        |(
        |  select named_struct('a', 1, 'b', 'n') str0, named_struct('a', 2, 'b', 'w') str1
        |)
        |""".stripMargin,
      "select c0 from tbl")
  }

  test("native reader - read STRUCT of STRUCT fields") {
    testSingleLineQuery(
      """
        |select named_struct('a', str0, 'b', str1) c0 from
        |(
        |  select named_struct('a', 1, 'b', 'n') str0, named_struct('c', 2, 'd', 'w') str1
        |)
        |""".stripMargin,
      "select c0 from tbl")
  }

  test("native reader - read STRUCT of ARRAY of STRUCT fields") {
    testSingleLineQuery(
      """
        |select named_struct('a', array(str0, str1), 'b', array(str2, str3)) c0 from
        |(
        |  select named_struct('a', 1, 'b', 'n') str0,
        |         named_struct('a', 2, 'b', 'w') str1,
        |         named_struct('x', 3, 'y', 'a') str2,
        |         named_struct('x', 4, 'y', 'c') str3
        |)
        |""".stripMargin,
      "select c0 from tbl")
  }

  test("native reader - read ARRAY of STRUCT of ARRAY fields") {
    testSingleLineQuery(
      """
        |select array(named_struct('a', a0, 'b', a1), named_struct('a', a2, 'b', a3)) c0 from
        |(
        |  select array(1, 2, 3) a0,
        |         array(2, 3, 4) a1,
        |         array(3, 4, 5) a2,
        |         array(4, 5, 6) a3
        |)
        |""".stripMargin,
      "select c0 from tbl")
  }

  test("native reader - read simple MAP fields") {
    testSingleLineQuery(
      """
        |select map('a', 1) as c0 union all
        |select map('b', 2)
        |""".stripMargin,
      "select c0 from tbl")
  }

  test("native reader - read MAP of value ARRAY fields") {
    testSingleLineQuery(
      """
        |select map('a', array(1), 'c', array(3)) as c0 union all
        |select map('b', array(2))
        |""".stripMargin,
      "select c0 from tbl")
  }

  test("native reader - read MAP of value STRUCT fields") {
    testSingleLineQuery(
      """
        |select map('a', named_struct('f0', 0, 'f1', 'foo'), 'b', named_struct('f0', 1, 'f1', 'bar')) as c0 union all
        |select map('c', named_struct('f2', 0, 'f1', 'baz')) as c0
        |""".stripMargin,
      "select c0 from tbl")
  }

  test("native reader - read MAP of value MAP fields") {
    testSingleLineQuery(
      """
        |select map('a', map('a1', 1, 'b1', 2), 'b', map('a2', 2, 'b2', 3)) as c0 union all
        |select map('c', map('a3', 3, 'b3', 4))
        |""".stripMargin,
      "select c0 from tbl")
  }

  test("native reader - read STRUCT of MAP fields") {
    testSingleLineQuery(
      """
        |select named_struct('m0', map('a', 1)) as c0 union all
        |select named_struct('m1', map('b', 2))
        |""".stripMargin,
      "select c0 from tbl")
  }

  test("native reader - read ARRAY of MAP fields") {
    testSingleLineQuery(
      """
        |select array(map('a', 1), map('b', 2)) as c0 union all
        |select array(map('c', 3))
        |""".stripMargin,
      "select c0 from tbl")
  }

  test("native reader - read ARRAY of MAP of ARRAY value fields") {
    testSingleLineQuery(
      """
        |select array(map('a', array(1, 2, 3), 'b', array(2, 3, 4)), map('c', array(4, 5, 6), 'd', array(7, 8, 9))) as c0 union all
        |select array(map('x', array(1, 2, 3), 'y', array(2, 3, 4)), map('c', array(4, 5, 6), 'z', array(7, 8, 9)))
        |""".stripMargin,
      "select c0 from tbl")
  }

  test("native reader - read STRUCT of MAP of STRUCT value fields") {
    testSingleLineQuery(
      """
        |select named_struct('m0', map('a', named_struct('f0', 1)), 'm1', map('b', named_struct('f1', 1))) as c0 union all
        |select named_struct('m0', map('c', named_struct('f2', 1)), 'm1', map('d', named_struct('f3', 1))) as c0
        |""".stripMargin,
      "select c0 from tbl")
  }

  test("native reader - read MAP of ARRAY of MAP fields") {
    testSingleLineQuery(
      """
        |select map('a', array(map(1, 'a', 2, 'b'), map(1, 'a', 2, 'b'))) as c0 union all
        |select map('b', array(map(1, 'a', 2, 'b'), map(1, 'a', 2, 'b'))) as c0
        |""".stripMargin,
      "select c0 from tbl")
  }

  test("native reader - read MAP of STRUCT of MAP fields") {
    testSingleLineQuery(
      """
        |select map('a', named_struct('f0', map(1, 'b')), 'b', named_struct('f0', map(1, 'b'))) as c0 union all
        |select map('c', named_struct('f0', map(1, 'b'))) as c0
        |""".stripMargin,
      "select c0 from tbl")
  }
  test("native reader - read a STRUCT subfield from ARRAY of STRUCTS - second field") {
    testSingleLineQuery(
      """
        | select array(str0, str1) c0 from
        | (
        |   select
        |     named_struct('a', 1, 'b', 'n', 'c', 'x') str0,
        |     named_struct('a', 2, 'b', 'w', 'c', 'y') str1
        | )
        |""".stripMargin,
      "select c0[0].b col0 from tbl")
  }

  test("native reader - read a STRUCT subfield - field from second") {
    testSingleLineQuery(
      """
        |select 1 a, named_struct('a', 1, 'b', 'n') c0
        |""".stripMargin,
      "select c0.b from tbl")
  }

  test("native reader - read a STRUCT subfield from ARRAY of STRUCTS - field from first") {
    testSingleLineQuery(
      """
        | select array(str0, str1) c0 from
        | (
        |   select
        |     named_struct('a', 1, 'b', 'n', 'c', 'x') str0,
        |     named_struct('a', 2, 'b', 'w', 'c', 'y') str1
        | )
        |""".stripMargin,
      "select c0[0].a, c0[0].b, c0[0].c from tbl")
  }

  test("native reader - read a STRUCT subfield from ARRAY of STRUCTS - reverse fields") {
    testSingleLineQuery(
      """
        | select array(str0, str1) c0 from
        | (
        |   select
        |     named_struct('a', 1, 'b', 'n', 'c', 'x') str0,
        |     named_struct('a', 2, 'b', 'w', 'c', 'y') str1
        | )
        |""".stripMargin,
      "select c0[0].c, c0[0].b, c0[0].a from tbl")
  }

  test("native reader - read a STRUCT subfield from ARRAY of STRUCTS - skip field") {
    testSingleLineQuery(
      """
        | select array(str0, str1) c0 from
        | (
        |   select
        |     named_struct('a', 1, 'b', 'n', 'c', 'x') str0,
        |     named_struct('a', 2, 'b', 'w', 'c', 'y') str1
        | )
        |""".stripMargin,
      "select c0[0].a, c0[0].c from tbl")
  }

  test("native reader - read a STRUCT subfield from ARRAY of STRUCTS - duplicate first field") {
    testSingleLineQuery(
      """
        | select array(str0, str1) c0 from
        | (
        |   select
        |     named_struct('a', 1, 'b', 'n', 'c', 'x') str0,
        |     named_struct('a', 2, 'b', 'w', 'c', 'y') str1
        | )
        |""".stripMargin,
      "select c0[0].a, c0[0].a from tbl")
  }

  test("native reader - select nested field from a complex map[struct, struct] using map_keys") {
    testSingleLineQuery(
      """
        | select map(str0, str1) c0 from
        | (
        |   select named_struct('a', cast(1 as long), 'b', cast(2 as long), 'c', cast(3 as long)) str0,
        |          named_struct('x', cast(8 as long), 'y', cast(9 as long), 'z', cast(0 as long)) str1 union all
        |   select named_struct('a', cast(3 as long), 'b', cast(4 as long), 'c', cast(5 as long)) str0,
        |          named_struct('x', cast(6 as long), 'y', cast(7 as long), 'z', cast(8 as long)) str1
        | )
        |""".stripMargin,
      "select map_keys(c0).b from tbl")
  }

  test(
    "native reader - select nested field from a complex map[struct, struct] using map_values") {
    testSingleLineQuery(
      """
        | select map(str0, str1) c0 from
        | (
        |   select named_struct('a', cast(1 as long), 'b', cast(2 as long), 'c', cast(3 as long)) str0,
        |          named_struct('x', cast(8 as long), 'y', cast(9 as long), 'z', cast(0 as long)) str1 union all
        |   select named_struct('a', cast(3 as long), 'b', cast(4 as long), 'c', cast(5 as long)) str0,
        |          named_struct('x', cast(6 as long), 'y', cast(7 as long), 'z', cast(8 as long)) str1 union all
        |   select named_struct('a', cast(31 as long), 'b', cast(41 as long), 'c', cast(51 as long)), null
        | )
        |""".stripMargin,
      "select map_values(c0).y from tbl")
  }

  test("native reader - select struct field with user defined schema") {
    // extract existing A column
    var readSchema = new StructType().add(
      "c0",
      new StructType()
        .add("a", IntegerType, nullable = true),
      nullable = true)

    testSingleLineQuery(
      """
        | select named_struct('a', 0, 'b', 'xyz') c0
        |""".stripMargin,
      "select * from tbl",
      readSchema = Some(readSchema))

    // extract existing A column, nonexisting X
    readSchema = new StructType().add(
      "c0",
      new StructType()
        .add("a", IntegerType, nullable = true)
        .add("x", StringType, nullable = true),
      nullable = true)

    testSingleLineQuery(
      """
        | select named_struct('a', 0, 'b', 'xyz') c0
        |""".stripMargin,
      "select * from tbl",
      readSchema = Some(readSchema))

    // extract nonexisting X, Y columns
    readSchema = new StructType().add(
      "c0",
      new StructType()
        .add("y", IntegerType, nullable = true)
        .add("x", StringType, nullable = true),
      nullable = true)

    testSingleLineQuery(
      """
        | select named_struct('a', 0, 'b', 'xyz') c0
        |""".stripMargin,
      "select * from tbl",
      readSchema = Some(readSchema))
  }

  test("native reader - extract map by key") {
    // existing key
    testSingleLineQuery(
      """
        | select map(str0, str1) c0 from
        | (
        |    select 'key0' str0, named_struct('a', 1, 'b', 'str') str1
        | )
        |""".stripMargin,
      "select c0['key0'] from tbl")

    // existing key, existing struct subfield
    testSingleLineQuery(
      """
        | select map(str0, str1) c0 from
        | (
        |    select 'key0' str0, named_struct('a', 1, 'b', 'str') str1
        | )
        |""".stripMargin,
      "select c0['key0'].b from tbl")

    // nonexisting key
    testSingleLineQuery(
      """
        | select map(str0, str1) c0 from
        | (
        |    select 'key0' str0, named_struct('a', 1, 'b', 'str') str1
        | )
        |""".stripMargin,
      "select c0['key1'] from tbl")

    // nonexisting key, existing struct subfield
    testSingleLineQuery(
      """
        | select map(str0, str1) c0 from
        | (
        |    select 'key0' str0, named_struct('a', 1, 'b', 'str') str1
        | )
        |""".stripMargin,
      "select c0['key1'].b from tbl")
  }

  test("native reader - support ARRAY literal INT fields") {
    testSingleLineQuery(
      """
        |select 1 a
        |""".stripMargin,
      "select array(1, 2, null, 3, null) from tbl")
  }

  test("native reader - support ARRAY literal BOOL fields") {
    testSingleLineQuery(
      """
        |select 1 a
        |""".stripMargin,
      "select array(true, null, false, null) from tbl")
  }

  test("native reader - support ARRAY literal NULL fields") {
    testSingleLineQuery(
      """
        |select 1 a
        |""".stripMargin,
      "select array(null) from tbl")
  }

  test("native reader - support empty ARRAY literal") {
    testSingleLineQuery(
      """
        |select 1 a
        |""".stripMargin,
      "select array() from tbl")
  }

  test("native reader - support ARRAY literal BYTE fields") {
    testSingleLineQuery(
      """
        |select 1 a
        |""".stripMargin,
      "select array(cast(1 as byte), cast(2 as byte), null, cast(3 as byte), null) from tbl")
  }

  test("native reader - support ARRAY literal SHORT fields") {
    testSingleLineQuery(
      """
        |select 1 a
        |""".stripMargin,
      "select array(cast(1 as short), cast(2 as short), null, cast(3 as short), null) from tbl")
  }

  test("native reader - support ARRAY literal DATE fields") {
    testSingleLineQuery(
      """
        |select 1 a
        |""".stripMargin,
      "select array(CAST('2024-01-01' AS DATE), CAST('2024-02-01' AS DATE), null, CAST('2024-03-01' AS DATE), null) from tbl")
  }

  test("native reader - support ARRAY literal LONG fields") {
    testSingleLineQuery(
      """
        |select 1 a
        |""".stripMargin,
      "select array(cast(1 as bigint), cast(2 as bigint), null, cast(3 as bigint), null) from tbl")
  }

  test("native reader - support ARRAY literal TIMESTAMP fields") {
    testSingleLineQuery(
      """
        |select 1 a
        |""".stripMargin,
      "select array(CAST('2024-01-01 10:00:00' AS TIMESTAMP), CAST('2024-01-02 10:00:00' AS TIMESTAMP), null, CAST('2024-01-03 10:00:00' AS TIMESTAMP), null) from tbl")
  }

  test("native reader - support ARRAY literal TIMESTAMP TZ fields") {
    testSingleLineQuery(
      """
        |select 1 a
        |""".stripMargin,
      "select array(CAST('2024-01-01 10:00:00' AS TIMESTAMP_NTZ), CAST('2024-01-02 10:00:00' AS TIMESTAMP_NTZ), null, CAST('2024-01-03 10:00:00' AS TIMESTAMP_NTZ), null) from tbl")
  }

  test("native reader - support ARRAY literal FLOAT fields") {
    testSingleLineQuery(
      """
        |select 1 a
        |""".stripMargin,
      "select array(cast(1 as float), cast(2 as float), null, cast(3 as float), null) from tbl")
  }

  test("native reader - support ARRAY literal DOUBLE fields") {
    testSingleLineQuery(
      """
        |select 1 a
        |""".stripMargin,
      "select array(cast(1 as double), cast(2 as double), null, cast(3 as double), null) from tbl")
  }

  test("native reader - support ARRAY literal STRING fields") {
    testSingleLineQuery(
      """
        |select 1 a
        |""".stripMargin,
      "select array('a', 'bc', null, 'def', null) from tbl")
  }

  test("native reader - support ARRAY literal DECIMAL fields") {
    testSingleLineQuery(
      """
        |select 1 a
        |""".stripMargin,
      "select array(cast(1 as decimal(10, 2)), cast(2.5 as decimal(10, 2)), null, cast(3.75 as decimal(10, 2)), null) from tbl")
  }

  test("native reader - support ARRAY literal BINARY fields") {
    testSingleLineQuery(
      """
        |select 1 a
        |""".stripMargin,
      "select array(cast('a' as binary), cast('bc' as binary), null, cast('def' as binary), null) from tbl")
  }

  test("SPARK-18053: ARRAY equality is broken") {
    withTable("array_tbl") {
      spark.range(10).select(array(col("id")).as("arr")).write.saveAsTable("array_tbl")
      assert(sql("SELECT * FROM array_tbl where arr = ARRAY(1L)").count() == 1)
    }
  }

  test("native reader - support ARRAY literal nested ARRAY fields") {
    testSingleLineQuery(
      """
        |select 1 a
        |""".stripMargin,
      "select array(array(1, 2, null), array(), array(10), null, array(null)) from tbl")
  }

  // Regression test found during DataFusion 53 upgrade (PR #3629).
  // Spark's SchemaPruningSuite tests (e.g. "select a single complex field array
  // and in clause", "select explode of nested field of array of struct") were
  // failing because wrap_all_type_mismatches in Comet's schema adapter looked up
  // the logical field by column index instead of by name. Filter expressions
  // built against the pruned required_schema had "friends" at index 0, but the
  // full logical_file_schema had "id: Int32" at index 0.
  test("native reader - nested schema pruning with array of struct and filter") {
    testSingleLineQuery(
      """
        |select
        |  0 as id,
        |  named_struct('first', 'Jane', 'middle', 'X.', 'last', 'Doe') as name,
        |  '123 Main Street' as address,
        |  1 as pets,
        |  array(
        |    named_struct('first', 'Susan', 'middle', 'Z.', 'last', 'Smith')
        |  ) as friends
        |union all
        |select
        |  1 as id,
        |  named_struct('first', 'John', 'middle', 'Y.', 'last', 'Doe') as name,
        |  '321 Wall Street' as address,
        |  3 as pets,
        |  array(
        |    named_struct('first', 'Alice', 'middle', 'A.', 'last', 'Jones')
        |  ) as friends
        |""".stripMargin,
      "select friends.middle from tbl where friends.first[0] = 'Susan'")
  }

  // SPARK-39393: bare "repeated int32" (protobuf-style, no wrapping list group)
  // should be readable without crashing on missing def levels.
  // SPARK-39393: Parquet does not support predicate pushdown on repeated columns.
  // A bare "repeated int32 f" (protobuf-style, no wrapping LIST group) must not
  // have IsNotNull pushed into the Parquet reader. Comet filters these out in
  // CometScanExec.supportedDataFilters so the predicate is evaluated after
  // reading. Without that, DataFusion's list predicate pushdown would push
  // IsNotNull as a RowFilter, triggering an arrow-rs ListArrayReader crash.
  test("native reader - read bare repeated primitive field") {
    withTempDir { dir =>
      val path = new Path(dir.toURI.toString, "protobuf-parquet").toString
      val schema =
        """message protobuf_style {
          |  repeated int32 f;
          |}
        """.stripMargin

      writeDirect(
        path,
        schema,
        { rc =>
          rc.startMessage()
          rc.startField("f", 0)
          rc.addInteger(1)
          rc.addInteger(2)
          rc.endField("f", 0)
          rc.endMessage()
        })

      // Read without filter
      checkAnswer(spark.read.parquet(dir.getCanonicalPath), Seq(Row(Seq(1, 2))))

      // Read with isnotnull filter — the filter should not be pushed down into
      // the Parquet reader for repeated primitive fields (SPARK-39393), but the
      // query should still return correct results by evaluating the filter after
      // reading.
      checkAnswer(
        spark.read.parquet(dir.getCanonicalPath).filter("isnotnull(f)"),
        Seq(Row(Seq(1, 2))))
    }
  }

  Seq(None, Some("true"), Some("false")).foreach { legacy =>
    test(s"issue #7030: missing nested fields - legacy ${legacy.getOrElse("default")}") {
      val fileSchema = StructType.fromDDL(
        "id int, arrs array<struct<x:int>>, s struct<c:struct<x:int>>, " +
          "mixed struct<mm:map<string,struct<x:int>>, sa:array<struct<x:int>>>, " +
          "present struct<x:int>")
      val readSchema = StructType.fromDDL(
        "id int, arrs array<struct<missing:int>>, s struct<c:struct<missing:int>>, " +
          "mixed struct<mm:map<string,struct<missing:int>>, " +
          "sa:array<struct<missing:int>>>, present struct<x:int>")
      val rows = java.util.Arrays.asList(
        Row(1, Seq(Row(1)), Row(Row(1)), Row(Map("k" -> Row(1)), Seq(Row(1))), Row(null)),
        Row(2, Seq.empty, Row(Row(null)), Row(Map.empty, Seq.empty), Row(null)),
        Row(3, null, null, null, null),
        Row(4, Seq(null), Row(null), Row(Map("k" -> null), Seq(null)), Row(null)))

      withTempPath { path =>
        withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
          // Keep a file without null parents so its statistics cannot hide incorrect pruning.
          spark
            .createDataFrame(rows.subList(0, 1), fileSchema)
            .coalesce(1)
            .write
            .parquet(path.toString)
          spark
            .createDataFrame(rows.subList(1, rows.size()), fileSchema)
            .coalesce(1)
            .write
            .mode("append")
            .parquet(path.toString)
        }
        val legacyConf =
          legacy.toSeq.map("spark.sql.legacy.parquet.returnNullStructIfAllFieldsMissing" -> _)
        for (pruning <- Seq("true", "false")) {
          withSQLConf(
            (legacyConf ++ Seq(
              "spark.sql.parquet.enableNestedColumnVectorizedReader" -> "true",
              "spark.sql.optimizer.nestedSchemaPruning.enabled" -> pruning,
              CometConf.COMET_BATCH_SIZE.key -> "1")): _*) {
            def read(): DataFrame = spark.read.schema(readSchema).parquet(path.toString)
            val nativeScan = Seq(classOf[CometNativeScanExec])
            checkSparkAnswerAndOperator(read(), nativeScan)
            for (predicate <- Seq("arrs IS NULL", "s IS NULL", "mixed.sa IS NULL")) {
              checkSparkAnswerAndOperator(read().where(predicate), nativeScan)
            }
            checkSparkAnswerAndOperator(
              read().selectExpr(
                "id",
                "arrs IS NULL",
                "s IS NULL",
                "mixed IS NULL",
                "mixed.sa IS NULL",
                "present IS NULL"),
              nativeScan)
            checkSparkAnswerAndOperator(
              read().selectExpr(
                "count(arrs)",
                "count(s)",
                "count(mixed)",
                "count(mixed.sa)",
                "count(present)"),
              nativeScan)
          }
        }
      }
    }
  }

  test("issue #4136: struct with all requested fields missing in file") {
    // SPARK-53535 (Spark 4.1) added LEGACY_PARQUET_RETURN_NULL_STRUCT_IF_ALL_FIELDS_MISSING.
    // With the new default (false), Spark's vectorized reader appends a "marker" leaf field to
    // the Parquet read schema so it can distinguish a null parent row from a non-null parent
    // whose requested fields are all missing from the file, then truncates the marker out of
    // the ColumnarBatch. Comet's native scans don't implement this, so they conflate the two
    // cases and return Row(null) for non-null parents.
    assume(
      isSpark41Plus,
      "LEGACY_PARQUET_RETURN_NULL_STRUCT_IF_ALL_FIELDS_MISSING was introduced in Spark 4.1")

    val tableSchema = new StructType().add(
      "_1",
      new StructType()
        .add("_1", IntegerType)
        .add("_2", StringType),
      nullable = true)

    // Read schema requests _3, _4 — fields that don't exist in the file's _1 struct.
    val readSchema = new StructType().add(
      "_1",
      new StructType()
        .add("_3", IntegerType, nullable = true)
        .add("_4", LongType, nullable = true),
      nullable = true)

    val data = java.util.Arrays.asList(
      Row(Row(1, "a")), // non-null parent, requested fields missing in file
      Row(Row(2, null)), // non-null parent, requested fields missing in file
      Row(null) // null parent
    )

    withTempPath { path =>
      spark
        .createDataFrame(data, tableSchema)
        .write
        .parquet(path.getCanonicalPath)

      // Mirror the toggles in Spark's `vectorized reader: missing all struct fields` test in
      // ParquetIOSuite, including off-heap on/off and the explicit nested-column vectorized
      // reader flag. We've seen CI fail on the off-heap branch when the on-heap branch passes.
      for {
        offheapEnabled <- Seq("true", "false")
        legacy <- Seq("true", "false")
      } withSQLConf(
        "spark.sql.parquet.enableNestedColumnVectorizedReader" -> "true",
        "spark.sql.legacy.parquet.returnNullStructIfAllFieldsMissing" -> legacy,
        "spark.sql.columnVector.offheap.enabled" -> offheapEnabled) {
        val df = spark.read.schema(readSchema).parquet(path.getCanonicalPath)
        checkSparkAnswer(df)
      }
    }
  }

  test("issue #4136: struct with only NullType fields in file (SPARK-54220)") {
    // The upstream SPARK-54220 test writes `Tuple1((null, null))` which is inferred as a struct
    // of NullType fields on disk, then reads it with a schema that asks for Int/String fields
    // instead. Spark encodes NullType as `BOOLEAN + LogicalType::Unknown`, which parquet-rs
    // accepts since apache/arrow-rs#9855 (#4199).
    assume(isSpark41Plus, "Parquet writes of NullType columns need Spark 4.1")

    val tableSchema = new StructType().add(
      "_1",
      new StructType()
        .add("_1", NullType)
        .add("_2", NullType),
      nullable = true)

    val readSchema = new StructType().add(
      "_1",
      new StructType()
        .add("_3", IntegerType, nullable = true)
        .add("_4", StringType, nullable = true),
      nullable = true)

    val data =
      java.util.Arrays.asList(Row(Row(null, null)), Row(Row(null, null)), Row(null))

    withTempPath { path =>
      spark
        .createDataFrame(data, tableSchema)
        .write
        .parquet(path.getCanonicalPath)

      for {
        offheapEnabled <- Seq("true", "false")
        legacy <- Seq("true", "false")
      } withSQLConf(
        "spark.sql.parquet.enableNestedColumnVectorizedReader" -> "true",
        "spark.sql.legacy.parquet.returnNullStructIfAllFieldsMissing" -> legacy,
        "spark.sql.columnVector.offheap.enabled" -> offheapEnabled) {
        val df = spark.read.schema(readSchema).parquet(path.getCanonicalPath)
        checkSparkAnswer(df)
      }
    }
  }

  private def withFieldId(name: String, id: Int): StructField =
    StructField(
      name,
      LongType,
      nullable = true,
      new MetadataBuilder().putLong("parquet.field.id", id.toLong).build())

  /**
   * The message of the PARQUET_FIELD_REQUESTED_MORE_THAN_ONCE error in `error`'s cause chain, if
   * it holds one. Spark raises it when two requested fields of a struct, or of the top-level
   * schema, select the same Parquet field. SPARK-60262 added it in 4.0.5, 4.1.4, 4.2.1 and 4.3.0.
   * The message of the innermost exception is used, because the job failure above it carries the
   * stack trace of the task.
   */
  private def fieldRequestedMoreThanOnce(error: Throwable): Option[String] =
    causeChain(error).reverse
      .flatMap(e => Option(e.getMessage))
      .find(_.contains("PARQUET_FIELD_REQUESTED_MORE_THAN_ONCE"))

  /**
   * Runs `compareRows`, the comparison of Comet's answer with Spark's, when Spark can read
   * `query`. A Spark with SPARK-60262 fails a read where two requested fields select the same
   * file field, so there is no answer to compare. Comet's scan has to fail the same way then,
   * with the same error, and that is all there is to check. It is the native reader that has to
   * raise it, unless `native` is false because the test expects the scan to fall back to Spark.
   * An earlier Spark reads the file, or fails in some other way that the test asserts itself, and
   * `compareRows` runs as it always did.
   */
  private def whenSparkReads(query: => DataFrame, native: Boolean = true)(
      compareRows: => Unit): Unit = {
    // Read the way fieldClaimReference does. Spark's vectorized reader returns garbage for this
    // conflict on a Spark without SPARK-60262 (#6994), and some of the garbage throws.
    // Spark 3.5's withSQLConf returns Unit, so the error is captured instead of returned.
    var sparkError: Option[Throwable] = None
    withSQLConf(
      CometConf.COMET_ENABLED.key -> "false",
      SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "false",
      SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> "false") {
      sparkError = Try(query.collect()).failed.toOption
    }
    sparkError.flatMap(fieldRequestedMoreThanOnce) match {
      case None => compareRows
      case Some(expected) =>
        val df = query
        val scans = collect(df.queryExecution.executedPlan) { case scan: CometNativeScanExec =>
          scan
        }
        assert(
          scans.nonEmpty == native,
          s"expected ${if (native) "a" else "no"} native scan:\n${df.queryExecution.executedPlan}")
        val actual = intercept[Exception](df.collect())
        assert(
          fieldRequestedMoreThanOnce(actual).contains(expected),
          s"Comet's error differs from Spark's:\n${causeMessages(actual)}\nSpark's:\n$expected")
    }
  }

  private def withFieldClaimFile(nested: Boolean, empty: Boolean = false)(
      f: (String, StructType) => Unit): Unit = {
    val id10 = new MetadataBuilder().putLong("parquet.field.id", 10L).build()
    def wrapSchema(fields: StructType): StructType =
      if (nested) StructType(Seq(StructField("s", fields, nullable = true, id10)))
      else fields
    val writeSchema = wrapSchema(StructType(Seq(withFieldId("A", 1))))
    val readSchema = wrapSchema(
      StructType(Seq(withFieldId("x", 1), StructField("a", LongType, nullable = true))))
    withSQLConf(
      SQLConf.CASE_SENSITIVE.key -> "false",
      SQLConf.PARQUET_FIELD_ID_WRITE_ENABLED.key -> "true",
      SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key -> "true") {
      withTempPath { path =>
        withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
          val rows =
            if (empty) Seq.empty[Row]
            else (1L to 3L).map(value => if (nested) Row(Row(value)) else Row(value))
          spark
            .createDataFrame(spark.sparkContext.parallelize(rows, 1), writeSchema)
            .write
            .parquet(path.getCanonicalPath)
        }
        f(path.getCanonicalPath, readSchema)
      }
    }
  }

  private def fieldClaimReference(query: => DataFrame): Seq[Row] = {
    var rows = Seq.empty[Row]
    withSQLConf(
      CometConf.COMET_ENABLED.key -> "false",
      SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "false",
      SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> "false") {
      val df = query
      val scans = collect(df.queryExecution.executedPlan) { case scan: FileSourceScanExec =>
        scan
      }
      assert(scans.nonEmpty && scans.forall(!_.supportsColumnar))
      rows = df.collect().toSeq
    }
    rows
  }

  private def checkNativeFieldClaimAnswer(df: DataFrame, expected: Seq[Row]): Unit = {
    assert(
      collect(df.queryExecution.executedPlan) { case scan: CometNativeScanExec => scan }.nonEmpty,
      s"expected native field claim resolution:\n${df.queryExecution.executedPlan}")
    checkAnswer(df, expected)
  }

  for {
    nested <- Seq(false, true)
    pruning <- (if (nested) Seq(false, true) else Seq(false))
    selected <- Seq("both", "id", "name")
  } {
    test(
      s"Parquet field claims projection - nested=$nested pruning=$pruning selected=$selected") {
      withFieldClaimFile(nested) { (path, schema) =>
        withSQLConf(SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> pruning.toString) {
          def query: DataFrame = {
            val df = spark.read.schema(schema).parquet(path)
            val prefix = if (nested) "s." else ""
            val names = selected match {
              case "both" => Seq("x", "a")
              case "id" => Seq("x")
              case "name" => Seq("a")
            }
            df.select(names.map(name => col(prefix + name)): _*)
          }
          whenSparkReads(query) {
            val expected = fieldClaimReference(query)
            checkNativeFieldClaimAnswer(query, expected)
          }
        }
      }
    }
  }

  for {
    nested <- Seq(false, true)
    pushdown <- Seq(false, true)
    predicate <- Seq("missing is null", "missing is not null", "id greater than one")
  } {
    test(
      s"Parquet field claims filters - nested=$nested pushdown=$pushdown predicate=$predicate") {
      withFieldClaimFile(nested) { (path, schema) =>
        withSQLConf(
          SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> "true",
          CometConf.COMET_PARQUET_ROW_FILTER_PUSHDOWN_ENABLED.key -> pushdown.toString) {
          def query: DataFrame = {
            val df = spark.read.schema(schema).parquet(path)
            val prefix = if (nested) "s." else ""
            val x = col(prefix + "x")
            val a = col(prefix + "a")
            val condition = predicate match {
              case "missing is null" => a.isNull
              case "missing is not null" => a.isNotNull
              case "id greater than one" => x > 1L
            }
            df.where(condition).select(x, a)
          }
          whenSparkReads(query) {
            val expected = fieldClaimReference(query)
            val values = predicate match {
              case "missing is null" => Seq(1L, 2L, 3L)
              case "missing is not null" => Seq.empty[Long]
              case "id greater than one" => Seq(2L, 3L)
            }
            assert(expected.sortBy(_.toString) == values.map(value => Row(value, null)))
            val df = query
            checkNativeFieldClaimAnswer(df, expected)
            if (!nested && pushdown && predicate == "id greater than one") {
              val scans = collect(df.queryExecution.executedPlan) {
                case scan: CometNativeScanExec =>
                  scan
              }
              assert(
                scans.exists(scan =>
                  scan.metrics("pushdown_rows_pruned").value +
                    scan.metrics("pushdown_rows_matched").value > 0))
            }
          }
        }
      }
    }
  }

  for {
    nested <- Seq(false, true)
    reverse <- Seq(false, true)
    kind <- Seq("struct", "array", "map")
  } {
    test(s"Parquet field claims complex source - nested=$nested reverse=$reverse kind=$kind") {
      val (dataType, values): (DataType, Seq[Any]) = kind match {
        case "struct" =>
          (new StructType().add("v", LongType), Seq(Row(11L), Row(null), null))
        case "array" =>
          (
            ArrayType(LongType, containsNull = true),
            Seq(Seq(11L, null, 33L), Seq.empty[Long], null))
        case "map" =>
          (
            MapType(StringType, LongType, valueContainsNull = true),
            Seq(Map("k" -> 11L, "nil" -> null), Map.empty[String, Long], null))
      }
      val id1 = new MetadataBuilder().putLong("parquet.field.id", 1L).build()
      val id10 = new MetadataBuilder().putLong("parquet.field.id", 10L).build()
      def wrapSchema(fields: StructType): StructType =
        if (nested) StructType(Seq(StructField("s", fields, nullable = true, id10))) else fields
      def wrapRow(fields: Row): Row = if (nested) Row(fields) else fields
      val writeSchema =
        wrapSchema(StructType(Seq(StructField("A", dataType, nullable = true, id1))))
      val fields = Seq(
        StructField("x", dataType, nullable = true, id1),
        StructField("a", dataType, nullable = true))
      val readSchema = wrapSchema(StructType(if (reverse) fields.reverse else fields))
      val expected =
        values.map(value => wrapRow(if (reverse) Row(null, value) else Row(value, null)))
      withSQLConf(
        SQLConf.CASE_SENSITIVE.key -> "false",
        SQLConf.PARQUET_FIELD_ID_WRITE_ENABLED.key -> "true",
        SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key -> "true") {
        withTempPath { path =>
          withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
            spark
              .createDataFrame(
                spark.sparkContext.parallelize(values.map(value => wrapRow(Row(value))), 1),
                writeSchema)
              .write
              .parquet(path.getCanonicalPath)
          }
          def query: DataFrame = spark.read.schema(readSchema).parquet(path.getCanonicalPath)
          whenSparkReads(query) {
            withSQLConf(
              CometConf.COMET_ENABLED.key -> "false",
              SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "false") {
              val df = query
              val scans = collect(df.queryExecution.executedPlan) {
                case scan: FileSourceScanExec =>
                  scan
              }
              assert(scans.nonEmpty && scans.forall(!_.supportsColumnar))
              checkAnswer(df, expected)
            }
            checkNativeFieldClaimAnswer(query, expected)
          }
        }
      }
    }
  }

  for (nested <- Seq(false, true)) {
    test(
      s"Parquet field claims - repeated requested ids fall back to parquet-mr - nested=$nested") {
      withFieldClaimFile(nested) { (path, _) =>
        val aliases = StructType(Seq(withFieldId("x", 1), withFieldId("y", 1)))
        val schema = if (nested) new StructType().add("s", aliases) else aliases
        def query: DataFrame = spark.read.schema(schema).parquet(path)
        whenSparkReads(query, native = false) {
          val expected =
            (1L to 3L).map(value => if (nested) Row(Row(null, value)) else Row(null, value))
          assert(fieldClaimReference(query).sortBy(_.toString) == expected.sortBy(_.toString))
          withSQLConf(
            SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "false",
            CometConf.COMET_SCAN_ALLOW_DISABLED_PARQUET_VECTORIZED_READER.key -> "true") {
            val df = query
            val plan = df.queryExecution.executedPlan
            assert(collect(plan) { case scan: CometNativeScanExec => scan }.isEmpty)
            val reasons = new ExtendedExplainInfo().getFallbackReasons(plan)
            assert(reasons.exists(_.contains("duplicate Parquet field ids")), s"$reasons\n$plan")
            checkAnswer(df, expected)
          }
        }
      }
    }
  }

  test("Parquet field claims - the error names the file that holds the conflict") {
    // A read that spans two files fails on the one where a requested id and a requested name
    // select the same file field. `x` reads field id 1 and `a` reads the field named `a` in any
    // case, which is one field of `conflict` and two of `clean`. Spark names the file that
    // failed in FAILED_READ_FILE, and the native reader has to as well.
    withSQLConf(
      SQLConf.CASE_SENSITIVE.key -> "false",
      SQLConf.PARQUET_FIELD_ID_WRITE_ENABLED.key -> "true",
      SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key -> "true") {
      withTempPath { dir =>
        def write(name: String, schema: StructType): java.io.File = {
          val path = new java.io.File(dir, name)
          withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
            spark
              .createDataFrame(spark.sparkContext.parallelize((1L to 3L).map(Row(_)), 1), schema)
              .write
              .parquet(path.getCanonicalPath)
          }
          path
        }
        def dataFile(directory: java.io.File): String =
          directory
            .listFiles()
            .map(_.getName)
            .filter(name => name.endsWith(".parquet") && !name.startsWith("."))
            .head
        val clean = write("clean", StructType(Seq(withFieldId("x", 1))))
        val conflict = write("conflict", StructType(Seq(withFieldId("A", 1))))
        val readSchema =
          StructType(Seq(withFieldId("x", 1), StructField("a", LongType, nullable = true)))
        def query: DataFrame =
          spark.read.schema(readSchema).parquet(clean.getCanonicalPath, conflict.getCanonicalPath)
        def readFailure(error: Throwable): String =
          causeChain(error)
            .flatMap(e => Option(e.getMessage))
            .find(_.contains("FAILED_READ_FILE"))
            .getOrElse(fail(s"no FAILED_READ_FILE error:\n${causeMessages(error)}"))

        var sparkError: Option[Throwable] = None
        withSQLConf(
          CometConf.COMET_ENABLED.key -> "false",
          SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "false",
          SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> "false") {
          sparkError = Try(query.collect()).failed.toOption
        }
        // Spark fails the read only from 4.0.5, 4.1.4 and 4.2.1.
        assume(sparkError.exists(fieldRequestedMoreThanOnce(_).isDefined))

        val failing = dataFile(conflict)
        assert(readFailure(sparkError.get).contains(failing), causeMessages(sparkError.get))

        val df = query
        val scans = collect(df.queryExecution.executedPlan) { case scan: CometNativeScanExec =>
          scan
        }
        assert(scans.nonEmpty, s"expected a native scan:\n${df.queryExecution.executedPlan}")
        val actual = intercept[Exception](df.collect())
        assert(fieldRequestedMoreThanOnce(actual).isDefined, causeMessages(actual))
        assert(
          readFailure(actual).contains(failing),
          s"the error does not name $failing:\n${causeMessages(actual)}")
      }
    }
  }

  test("Parquet field claims - pruned losing container does not add a schema error") {
    withFieldClaimFile(nested = true) { (path, _) =>
      val fields = StructType(
        Seq(
          withFieldId("x", 1),
          StructField("a", new StructType().add("v", LongType), nullable = true)))
      val schema = new StructType().add("s", fields)
      withSQLConf(SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true") {
        def query: DataFrame = spark.read.schema(schema).parquet(path).select("s.x")
        val expected = fieldClaimReference(query)
        assert(expected == Seq(Row(1L), Row(2L), Row(3L)))
        checkNativeFieldClaimAnswer(query, expected)
      }
    }
  }

  for {
    reverse <- Seq(false, true)
    empty <- Seq(false, true)
  } {
    test(
      s"Parquet field claims - losing leaf retains deferred rejection - reverse=$reverse empty=$empty") {
      withFieldClaimFile(nested = true, empty = empty) { (path, schema) =>
        val fields = Seq(withFieldId("x", 1), StructField("a", IntegerType, nullable = true))
        val readType = StructType(if (reverse) fields.reverse else fields)
        val readSchema = StructType(Seq(schema("s").copy(dataType = readType)))
        def query: DataFrame = spark.read.schema(readSchema).parquet(path)

        whenSparkReads(query) {
          def checkDeferredRejection(df: DataFrame): Unit = {
            if (empty) {
              checkAnswer(df, Seq.empty[Row])
            } else {
              val error = intercept[Exception](df.collect())
              val messages = causeMessages(error)
              assert(
                causeChain(error).exists(
                  _.isInstanceOf[SchemaColumnConvertNotSupportedException]),
                messages)
              assert(messages.contains("[s, A]") && messages.contains("INT64"), messages)
            }
          }

          withSQLConf(SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "true") {
            withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
              val df = query
              val scans = collect(df.queryExecution.executedPlan) {
                case scan: FileSourceScanExec =>
                  scan
              }
              assert(scans.nonEmpty && scans.forall(_.supportsColumnar))
              checkDeferredRejection(df)
            }
            val df = query
            assert(
              collect(df.queryExecution.executedPlan) { case scan: CometNativeScanExec =>
                scan
              }.nonEmpty,
              s"expected native losing-leaf validation:\n${df.queryExecution.executedPlan}")
            checkDeferredRejection(df)
          }

          // parquet-mr has no deferred updater check on the losing leaf and returns NULL.
          val expected =
            if (empty) Seq.empty[Row]
            else (1L to 3L).map(value => Row(if (reverse) Row(null, value) else Row(value, null)))
          assert(fieldClaimReference(query).sortBy(_.toString) == expected.sortBy(_.toString))
        }
      }
    }
  }

  for {
    shape <- Seq("struct", "array", "map")
    reverse <- Seq(false, true)
    empty <- Seq(false, true)
  } {
    test(
      s"Parquet field claims - losing container still fails schema validation - shape=$shape reverse=$reverse empty=$empty") {
      def wrapType(fields: StructType): DataType = shape match {
        case "struct" => fields
        case "array" => ArrayType(fields, containsNull = true)
        case "map" => MapType(StringType, fields, valueContainsNull = true)
      }
      val writeType = wrapType(StructType(Seq(withFieldId("A", 1))))
      val fields = Seq(
        withFieldId("x", 1),
        StructField("a", new StructType().add("v", LongType), nullable = true))
      val readType = wrapType(StructType(if (reverse) fields.reverse else fields))
      val value: Any = shape match {
        case "struct" => Row(7L)
        case "array" => Seq(Row(7L))
        case "map" => Map("k" -> Row(7L))
      }
      withSQLConf(
        SQLConf.CASE_SENSITIVE.key -> "false",
        SQLConf.PARQUET_FIELD_ID_WRITE_ENABLED.key -> "true",
        SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key -> "true") {
        withTempPath { path =>
          withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
            val rows = if (empty) Seq.empty[Row] else Seq(Row(value))
            spark
              .createDataFrame(
                spark.sparkContext.parallelize(rows, 1),
                new StructType().add("s", writeType))
              .write
              .parquet(path.getCanonicalPath)
          }
          def query: DataFrame =
            spark.read.schema(new StructType().add("s", readType)).parquet(path.getCanonicalPath)

          for (vectorized <- Seq(false, true)) {
            withSQLConf(
              CometConf.COMET_ENABLED.key -> "false",
              SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> vectorized.toString) {
              val error = intercept[Exception](query.collect())
              assert(causeMessages(error).contains("is not a group"), causeMessages(error))
            }
          }
          val df = query
          assert(
            collect(df.queryExecution.executedPlan) { case scan: CometNativeScanExec =>
              scan
            }.nonEmpty,
            s"expected native schema validation:\n${df.queryExecution.executedPlan}")
          val error = intercept[Exception](df.collect())
          val messages = causeMessages(error)
          assert(messages.contains("INT64") && messages.contains("A"), messages)
        }
      }
    }
  }

  for {
    reverse <- Seq(false, true)
    readIds <- Seq(false, true)
    selected <- Seq("x", "y", "z")
  } {
    test(
      s"Parquet field claims - repeated root ids single-column projection - reverse=$reverse readIds=$readIds selected=$selected") {
      val fields = Seq(withFieldId("x", 1), withFieldId("y", 1), withFieldId("z", 2))
      val readSchema = StructType(if (reverse) fields.reverse else fields)
      val writeSchema = StructType(Seq(withFieldId("A", 1), withFieldId("z", 2)))
      val expected = Seq(Row(if (selected == "z") 9L else if (readIds) 7L else null))
      withSQLConf(
        SQLConf.PARQUET_FIELD_ID_WRITE_ENABLED.key -> "true",
        SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key -> readIds.toString) {
        withTempPath { path =>
          withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
            spark
              .createDataFrame(spark.sparkContext.parallelize(Seq(Row(7L, 9L)), 1), writeSchema)
              .write
              .parquet(path.getCanonicalPath)
          }
          def query: DataFrame =
            spark.read.schema(readSchema).parquet(path.getCanonicalPath).select(selected)

          // Either Spark reader can read one alias alone. Keep both aliases in dataSchema to
          // exercise the difference between Spark's projection and native root remapping.
          for (vectorized <- Seq(false, true)) {
            withSQLConf(
              CometConf.COMET_ENABLED.key -> "false",
              SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> vectorized.toString) {
              val df = query
              val scans = collect(df.queryExecution.executedPlan) {
                case scan: FileSourceScanExec =>
                  scan
              }
              assert(scans.nonEmpty && scans.forall(_.supportsColumnar == vectorized))
              scans.foreach { scan =>
                assert(scan.requiredSchema.fieldNames.toSeq == Seq(selected))
                assert(scan.relation.dataSchema.fieldNames.toSeq == readSchema.fieldNames.toSeq)
              }
              checkAnswer(df, expected)
            }
          }
          withSQLConf(
            CometConf.COMET_ENABLED.key -> "true",
            SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "true") {
            val df = query
            checkAnswer(df, expected)
            val plan = df.queryExecution.executedPlan
            val native = collect(plan) { case scan: CometNativeScanExec => scan }.nonEmpty
            if (readIds && selected != "z") {
              assert(!native, s"expected a fallback for a projected repeated id:\n$plan")
              val reasons = new ExtendedExplainInfo().getFallbackReasons(plan)
              assert(
                reasons.exists(_.contains("duplicate Parquet field ids")),
                s"$reasons\n$plan")
            } else {
              // Unread duplicate IDs must not disable an unrelated root or name-based reads.
              assert(native, s"unexpected fallback for an unrelated root or disabled IDs:\n$plan")
            }
          }
        }
      }
    }
  }

  for {
    (shape, dataType) <- Seq(
      ("root", LongType),
      ("struct", LongType),
      ("nested struct", LongType),
      ("array", LongType),
      ("map", LongType),
      ("root", IntegerType),
      ("struct", IntegerType))
    reverse <- Seq(false, true)
    fileName <- Seq("A", "a")
  } {
    test(
      s"Parquet field claims prefer id over name - $shape $dataType reverse=$reverse file=$fileName") {
      def wrapSchema(fields: StructType): StructType = shape match {
        case "root" => fields
        case "struct" => new StructType().add("s", fields)
        case "nested struct" => new StructType().add("s", new StructType().add("t", fields))
        case "array" => new StructType().add("s", ArrayType(fields, containsNull = true))
        case "map" =>
          new StructType().add("s", MapType(StringType, fields, valueContainsNull = true))
      }

      def wrapRow(fields: Row): Row = shape match {
        case "root" => fields
        case "struct" => Row(fields)
        case "nested struct" => Row(Row(fields))
        case "array" => Row(Seq(fields, null))
        case "map" => Row(Map("value" -> fields, "null" -> null))
      }

      val values: Seq[Any] = dataType match {
        case IntegerType => Seq[java.lang.Integer](11, null, 33, 44, 55)
        case LongType => Seq[java.lang.Long](11L, null, 33L, 44L, 55L)
      }
      val parentNulls = if (shape == "root") Seq.empty else Seq(Row(null))
      val writeSchema =
        wrapSchema(StructType(Seq(withFieldId(fileName, 1).copy(dataType = dataType))))
      val fields = Seq(
        withFieldId("x", 1).copy(dataType = dataType),
        StructField("a", dataType, nullable = true))
      val readSchema = wrapSchema(StructType(if (reverse) fields.reverse else fields))
      withSQLConf(
        // Cover folded matching for A and exact, case-sensitive matching for a.
        SQLConf.CASE_SENSITIVE.key -> (fileName == "a").toString,
        SQLConf.PARQUET_FIELD_ID_WRITE_ENABLED.key -> "true",
        CometConf.COMET_BATCH_SIZE.key -> "2") {
        withTempPath { path =>
          withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
            val rows = values.map(value => wrapRow(Row(value))) ++ parentNulls
            spark
              .createDataFrame(spark.sparkContext.parallelize(rows, 1), writeSchema)
              .write
              .parquet(path.getCanonicalPath)
          }
          for (useFieldId <- Seq(true, false)) {
            withSQLConf(SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key -> useFieldId.toString) {
              whenSparkReads(spark.read.schema(readSchema).parquet(path.getCanonicalPath)) {
                val df = spark.read.schema(readSchema).parquet(path.getCanonicalPath)
                assert(
                  collect(df.queryExecution.executedPlan) { case scan: CometNativeScanExec =>
                    scan
                  }.nonEmpty,
                  "expected a native scan to exercise Comet's field claim arbitration")
                val expected = values.map { value =>
                  val fields = if (useFieldId) Seq(value, null) else Seq(null, value)
                  wrapRow(Row.fromSeq(if (reverse) fields.reverse else fields))
                } ++ parentNulls
                // Spark's vectorized reader can return zeros or stale values for this conflict
                // (#6994). Compare with parquet-mr, whose losing field is defined to be NULL.
                val reference = fieldClaimReference {
                  spark.read.schema(readSchema).parquet(path.getCanonicalPath)
                }
                assert(reference.sortBy(_.toString) == expected.sortBy(_.toString))
                checkAnswer(df, expected)
              }
            }
          }
        }
      }
    }
  }

  /**
   * Write a one-row file and assert Comet hands the read back to Spark under field id matching,
   * and keeps it native without.
   *
   * The file must carry no key-value metadata: arrow-rs folds Spark's metadata into the physical
   * schema, so a Spark-written file never compares equal to the requested schema and always
   * reaches the expression adapter that would have caught the ambiguity. `writeDirect` is what
   * keeps the metadata out. See https://github.com/apache/datafusion-comet/issues/5801.
   */
  private def checkDuplicateFieldIdsFallBack(
      messageType: String,
      writeRecord: RecordConsumer => Unit,
      readSchema: StructType): Unit = withTempPath { dir =>
    writeDirect(
      new Path(dir.getCanonicalPath, "duplicate-field-ids.parquet").toString,
      messageType,
      writeRecord)

    withSQLConf(SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key -> "true") {
      val df = spark.read.schema(readSchema).parquet(dir.getCanonicalPath)
      val plan = df.queryExecution.executedPlan
      assert(
        collect(plan) { case scan: CometNativeScanExec => scan }.isEmpty,
        s"expected no native scan, got:\n$plan")
      val error = intercept[Exception](df.collect())
      assert(
        causeChain(error).exists(e =>
          String.valueOf(e.getMessage).contains("""Found duplicate field(s) "1"""")),
        s"unexpected error: $error")
    }

    withSQLConf(SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key -> "false") {
      val df = spark.read.schema(readSchema).parquet(dir.getCanonicalPath)
      assert(
        collect(df.queryExecution.executedPlan) { case scan: CometNativeScanExec =>
          scan
        }.nonEmpty,
        "expected a native scan with field id matching off")
      checkSparkAnswer(df)
    }
  }

  test("native scan declines a nested struct whose fields repeat a Parquet field id") {
    // Spark resolves each requested field to the one Parquet field carrying its id and raises when
    // more than one answers. DataFusion's opener skips the expression adapter when the file's
    // physical schema compares equal to the logical schema and no predicate is pushed, so the
    // native scan read this positionally and returned rows where Spark raises.
    checkDuplicateFieldIdsFallBack(
      """message spark_schema {
        |  optional group s {
        |    optional int64 x = 1;
        |    optional int64 y = 1;
        |  }
        |}
      """.stripMargin,
      { rc: RecordConsumer =>
        rc.startMessage()
        rc.startField("s", 0)
        rc.startGroup()
        rc.startField("x", 0)
        rc.addLong(10L)
        rc.endField("x", 0)
        rc.startField("y", 1)
        rc.addLong(20L)
        rc.endField("y", 1)
        rc.endGroup()
        rc.endField("s", 0)
        rc.endMessage()
      },
      StructType(
        Seq(
          StructField(
            "s",
            StructType(Seq(withFieldId("x", 1), withFieldId("y", 1))),
            nullable = true))))
  }

  test("native scan declines top-level fields that repeat a Parquet field id") {
    // The same ambiguity one level up. It reaches the guard through a different override, because
    // `isTypeSupported` only sees field data types and so never compares two top-level fields.
    checkDuplicateFieldIdsFallBack(
      """message spark_schema {
        |  optional int64 x = 1;
        |  optional int64 y = 1;
        |}
      """.stripMargin,
      { rc: RecordConsumer =>
        rc.startMessage()
        rc.startField("x", 0)
        rc.addLong(10L)
        rc.endField("x", 0)
        rc.startField("y", 1)
        rc.addLong(20L)
        rc.endField("y", 1)
        rc.endMessage()
      },
      StructType(Seq(withFieldId("x", 1), withFieldId("y", 1))))
  }

  test("native scan declines a nested struct whose field names collide case-insensitively") {
    // #6136: `s` in the file has the requested type, so the native scan read it positionally
    // instead of raising like Spark. `writeDirect` reproduces the issue's metadata-free file.
    withTempPath { dir =>
      writeDirect(
        new Path(dir.getCanonicalPath, "case-colliding-names.parquet").toString,
        """message spark_schema {
          |  optional group s {
          |    optional int64 x;
          |    optional int64 X;
          |  }
          |}
        """.stripMargin,
        { rc: RecordConsumer =>
          rc.startMessage()
          rc.startField("s", 0)
          rc.startGroup()
          rc.startField("x", 0)
          rc.addLong(10L)
          rc.endField("x", 0)
          rc.startField("X", 1)
          rc.addLong(20L)
          rc.endField("X", 1)
          rc.endGroup()
          rc.endField("s", 0)
          rc.endMessage()
        })

      // Spark's analyzer rejects this schema case-insensitively, so analyze case-sensitively and
      // plan and run case-insensitively.
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
        val df = spark.read.schema("s struct<x: bigint, X: bigint>").parquet(dir.getCanonicalPath)
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
          val plan = df.queryExecution.executedPlan
          val reasons = new ExtendedExplainInfo().getFallbackReasons(plan)
          assert(reasons.exists(_.contains("collide case-insensitively")), s"$reasons\n$plan")
          val messages = causeMessages(intercept[Exception](df.collect()))
          assert(
            messages.contains(
              """Found duplicate field(s) "x": [x, X] in case-insensitive mode"""),
            messages)
        }
      }
    }
  }

  /** Write a Parquet file using a raw RecordConsumer for full schema control. */
  private def writeDirect(
      path: String,
      schema: String,
      recordWriters: (RecordConsumer => Unit)*): Unit = {
    val messageType = MessageTypeParser.parseMessageType(schema)
    val writeSupport = new DirectWriteSupport(messageType)
    class Builder extends ParquetWriter.Builder[RecordConsumer => Unit, Builder](new Path(path)) {
      override def getWriteSupport(conf: Configuration): WriteSupport[RecordConsumer => Unit] =
        writeSupport

      override def self(): Builder = this
    }
    val writer = new Builder().build()
    try recordWriters.foreach(writer.write)
    finally writer.close()
  }

  test("native scan does not duplicate a row group split by byte range") {
    // Mirrors the native Iceberg scan duplication bug (#4590): a single-row-group Parquet
    // file split into many sub-row-group byte ranges must still return each row once.
    withTempPath { path =>
      // One row group, one matching row. payload pads the file so it spans many splits.
      spark
        .sql("SELECT CAST(0 AS INT) AS id, repeat('x', 4096) AS payload")
        .coalesce(1)
        .write
        .mode("overwrite")
        .parquet(path.toString)

      withSQLConf(
        // Force Spark to split the single file into many sub-row-group byte ranges.
        SQLConf.FILES_MAX_PARTITION_BYTES.key -> "64",
        SQLConf.FILES_OPEN_COST_IN_BYTES.key -> "64") {
        // Guard the scenario: without multiple splits the test proves nothing about
        // midpoint-vs-overlap row group assignment.
        val numParts = spark.read.parquet(path.toString).select("id").rdd.getNumPartitions
        assert(numParts > 1, s"expected the file to be split into >1 partition, got $numParts")

        val df = spark.read.parquet(path.toString).where("id = 0").select("id")
        val rows = df.collect()
        assert(rows.length == 1, s"Expected 1 row, got ${rows.length}: ${rows.mkString(", ")}")
      }
    }
  }

  test("row-level pushdown reaches native scan when rowFilterPushdown.enabled is set") {
    // Regression test for #4990: `table_parquet_options.global` never saw session-level
    // `datafusion.execution.parquet.*` settings, so `pushdown_filters`/`reorder_filters` set via
    // `spark.comet.parquet.rowFilterPushdown.enabled` never reached the reader even though the
    // flag was translated into the DataFusion session config.
    withTempPath { dir =>
      spark
        .range(0, 1000)
        .toDF("c1")
        .repartition(1)
        .write
        .format("parquet")
        .save(dir.toString)

      def rowLevelPushdownMetrics(): (Long, Long) = {
        val df = spark.read.parquet(dir.toString).where("c1 > 500")
        val (_, cometPlan) = checkSparkAnswerAndOperator(df)
        val nativeScans = cometPlan.collect { case n: CometNativeScanExec => n }
        assert(nativeScans.nonEmpty, "Expected a CometNativeScanExec")
        val metrics = nativeScans.head.metrics
        (metrics("pushdown_rows_pruned").value, metrics("pushdown_rows_matched").value)
      }

      // Default: rowFilterPushdown.enabled is false, so no per-row RowFilter evaluation
      // happens at the scan; CometFilter above the scan does the row-level reduction instead.
      val (prunedDefault, matchedDefault) = rowLevelPushdownMetrics()
      assert(
        prunedDefault == 0 && matchedDefault == 0,
        "Expected no row-level pushdown by default, got " +
          s"pruned=$prunedDefault matched=$matchedDefault")

      withSQLConf(CometConf.COMET_PARQUET_ROW_FILTER_PUSHDOWN_ENABLED.key -> "true") {
        val (pruned, matched) = rowLevelPushdownMetrics()
        assert(
          pruned + matched > 0,
          "Expected row-level pushdown to fire once rowFilterPushdown.enabled is set")
      }
    }
  }

  test("datafusion escape hatch override wins over rowFilterPushdown.enabled") {
    // Regression test for the precedence fix: an explicit `spark.comet.datafusion.
    // execution.parquet.pushdown_filters=false` (behind respectDataFusionConfigs) must not be
    // silently forced back to `true` by rowFilterPushdown.enabled.
    withTempPath { dir =>
      spark
        .range(0, 1000)
        .toDF("c1")
        .repartition(1)
        .write
        .format("parquet")
        .save(dir.toString)

      withSQLConf(
        CometConf.COMET_PARQUET_ROW_FILTER_PUSHDOWN_ENABLED.key -> "true",
        CometConf.COMET_RESPECT_DATAFUSION_CONFIGS.key -> "true",
        "spark.comet.datafusion.execution.parquet.pushdown_filters" -> "false") {
        val df = spark.read.parquet(dir.toString).where("c1 > 500")
        val (_, cometPlan) = checkSparkAnswerAndOperator(df)
        val nativeScans = cometPlan.collect { case n: CometNativeScanExec => n }
        assert(nativeScans.nonEmpty, "Expected a CometNativeScanExec")
        val metrics = nativeScans.head.metrics
        val pruned = metrics("pushdown_rows_pruned").value
        val matched = metrics("pushdown_rows_matched").value
        assert(
          pruned == 0 && matched == 0,
          "Expected the explicit pushdown_filters=false override to win over " +
            s"rowFilterPushdown.enabled, got pruned=$pruned matched=$matched")
      }
    }
  }

  test("row-group statistics pruning fires for native Parquet scan dataFilters") {
    // Regression test for the identity-cast pruning gap. DataFusion's default
    // PhysicalExprAdapter inserts a CastExpr around Column refs whenever the logical
    // and physical Arrow Fields differ at all, including metadata or nullability with
    // identical data types. Comet then translates that CastExpr into a Spark Cast,
    // which DataFusion's pruning-predicate analyzer cannot peel back to a column,
    // so build_pruning_predicates returns None and no row groups are pruned. The
    // fix skips the wrap when source and target types are equal.
    withTempPath { dir =>
      withSQLConf(SQLConf.LEAF_NODE_DEFAULT_PARALLELISM.key -> "1") {
        spark
          .range(0, 1000)
          .toDF("c1")
          .repartition(1)
          .write
          .option("parquet.block.size", "1024")
          .format("parquet")
          .save(dir.toString)

        val parquetFile = dir
          .listFiles()
          .find(_.getName.endsWith(".parquet"))
          .getOrElse(fail("No parquet file was written"))
        val reader = ParquetFileReader.open(
          org.apache.parquet.hadoop.util.HadoopInputFile
            .fromPath(new Path(parquetFile.getAbsolutePath), spark.sessionState.newHadoopConf()))
        val numRowGroups =
          try reader.getRowGroups.size()
          finally reader.close()
        assert(numRowGroups > 1, s"Test setup needs >1 row groups, got $numRowGroups")

        val df = spark.read.parquet(dir.toString).where("c1 > 500")
        val (_, cometPlan) = checkSparkAnswerAndOperator(df)
        val nativeScans = cometPlan.collect { case n: CometNativeScanExec => n }
        assert(nativeScans.nonEmpty, "Expected a CometNativeScanExec")
        val metrics = nativeScans.head.metrics
        val pruned = metrics("row_groups_pruned_statistics").value
        val matched = metrics("row_groups_matched_statistics").value
        assert(
          pruned + matched == numRowGroups,
          s"pruned ($pruned) + matched ($matched) should equal numRowGroups ($numRowGroups)")
        assert(
          pruned > 0,
          "Row-group statistics pruning did not fire " +
            s"(pruned=$pruned, matched=$matched of $numRowGroups total)")
      }
    }
  }

  test("row-group statistics pruning fires for a floating-point comparison") {
    // Native comparisons normalize float operands to follow Spark's ordering, which pruning
    // cannot see through. A scan's data filters are built without that normalization, so they
    // still prune, and the Filter above the scan applies Spark's semantics to the rows. Spark
    // orders NaN above every other value, so `d > 500.0D` matches the NaN in the first row
    // group even though every other value there is smaller: pruning must keep that row group.
    withTempPath { dir =>
      withSQLConf(SQLConf.LEAF_NODE_DEFAULT_PARALLELISM.key -> "1") {
        spark
          .range(0, 1000)
          .selectExpr("IF(id = 10, double('NaN'), CAST(id AS DOUBLE)) AS d")
          .repartition(1)
          .write
          .option("parquet.block.size", "1024")
          .format("parquet")
          .save(dir.toString)

        val parquetFile = dir
          .listFiles()
          .find(_.getName.endsWith(".parquet"))
          .getOrElse(fail("No parquet file was written"))
        val reader = ParquetFileReader.open(
          org.apache.parquet.hadoop.util.HadoopInputFile
            .fromPath(new Path(parquetFile.getAbsolutePath), spark.sessionState.newHadoopConf()))
        val numRowGroups =
          try reader.getRowGroups.size()
          finally reader.close()
        assert(numRowGroups > 1, s"Test setup needs >1 row groups, got $numRowGroups")

        val df = spark.read.parquet(dir.toString).where("d > 500.0D")
        val (_, cometPlan) = checkSparkAnswerAndOperator(df)
        val nativeScans = cometPlan.collect { case n: CometNativeScanExec => n }
        assert(nativeScans.nonEmpty, "Expected a CometNativeScanExec")
        val metrics = nativeScans.head.metrics
        val pruned = metrics("row_groups_pruned_statistics").value
        val matched = metrics("row_groups_matched_statistics").value
        assert(
          pruned > 0 && pruned + matched == numRowGroups,
          "Row-group statistics pruning did not fire " +
            s"(pruned=$pruned, matched=$matched of $numRowGroups total)")
        assert(df.collect().exists(_.getDouble(0).isNaN), "The NaN row was filtered out")
      }
    }
  }

  test("bloom filter pruning matches either signed zero for a floating-point equality") {
    // A bloom filter holds the bits of each value, so `-0.0` and `0.0` are separate entries,
    // while Spark's `=` matches either zero. The scan's data filter probes for both, so the file
    // holding `-0.0` and the file holding `0.0` are both read for either zero. Spark's own reader
    // probes with the literal's bits and skips the file holding the other zero, so the expected
    // rows are written out instead of compared with Spark's.
    import testImplicits._
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      Seq(Seq(-1.0, -0.0, 1.0), Seq(-2.0, 0.0, 2.0)).foreach { values =>
        values
          .toDF("d")
          .coalesce(1)
          .write
          .mode("append")
          .option("parquet.bloom.filter.enabled#d", "true")
          .option("parquet.enable.dictionary", "false")
          .parquet(path)
      }

      def bloomFilterPruning(df: DataFrame): (Long, Long) = {
        val scans = collect(df.queryExecution.executedPlan) { case s: CometNativeScanExec => s }
        assert(scans.size == 1, s"Expected one CometNativeScanExec:\n${df.queryExecution}")
        val metrics = scans.head.metrics
        (
          metrics("row_groups_pruned_bloom_filter").value,
          metrics("row_groups_matched_bloom_filter").value)
      }

      Seq("-0.0D", "0.0D").foreach { zero =>
        val df = spark.read.parquet(path).where(s"d = $zero")
        checkAnswer(df, Seq(Row(-0.0), Row(0.0)))
        assert(bloomFilterPruning(df) == ((0L, 2L)), s"d = $zero")
      }
      // The statistics of both files cover 0.5, so only their bloom filters prune them.
      val df = spark.read.parquet(path).where("d = 0.5D")
      checkAnswer(df, Seq.empty[Row])
      assert(bloomFilterPruning(df) == ((2L, 0L)), "d = 0.5D")
    }
  }

  test("datafusion escape hatch pruning=false disables row-group statistics pruning") {
    // Regression test pinning the `pruning` field of the newly-plumbed session
    // `ParquetOptions` at the level users care about: an explicit
    // `spark.comet.datafusion.execution.parquet.pruning=false` must actually turn off
    // row-group statistics pruning at the native scan, not just be copied into
    // `get_options()`'s output.
    withTempPath { dir =>
      withSQLConf(SQLConf.LEAF_NODE_DEFAULT_PARALLELISM.key -> "1") {
        spark
          .range(0, 1000)
          .toDF("c1")
          .repartition(1)
          .write
          .option("parquet.block.size", "1024")
          .format("parquet")
          .save(dir.toString)

        val parquetFile = dir
          .listFiles()
          .find(_.getName.endsWith(".parquet"))
          .getOrElse(fail("No parquet file was written"))
        val reader = ParquetFileReader.open(
          org.apache.parquet.hadoop.util.HadoopInputFile
            .fromPath(new Path(parquetFile.getAbsolutePath), spark.sessionState.newHadoopConf()))
        val numRowGroups =
          try reader.getRowGroups.size()
          finally reader.close()
        assert(numRowGroups > 1, s"Test setup needs >1 row groups, got $numRowGroups")

        withSQLConf(
          CometConf.COMET_RESPECT_DATAFUSION_CONFIGS.key -> "true",
          "spark.comet.datafusion.execution.parquet.pruning" -> "false") {
          val df = spark.read.parquet(dir.toString).where("c1 > 500")
          val (_, cometPlan) = checkSparkAnswerAndOperator(df)
          val nativeScans = cometPlan.collect { case n: CometNativeScanExec => n }
          assert(nativeScans.nonEmpty, "Expected a CometNativeScanExec")
          val metrics = nativeScans.head.metrics
          val pruned = metrics("row_groups_pruned_statistics").value
          val matched = metrics("row_groups_matched_statistics").value
          assert(
            pruned == 0 && matched == numRowGroups,
            "Expected the explicit pruning=false override to disable row-group statistics " +
              s"pruning, got pruned=$pruned matched=$matched of $numRowGroups total")
        }
      }
    }
  }

  /** Runs `df` and returns the summed `bytes_scanned` metric across its native scans. */
  private def bytesScanned(df: DataFrame): Long = {
    val (_, cometPlan) = checkSparkAnswerAndOperator(df)
    val scans = cometPlan.collect { case n: CometNativeScanExec => n }
    assert(scans.nonEmpty, "Expected a CometNativeScanExec")
    scans.map(_.metrics("bytes_scanned").value).sum
  }

  test("issue #4859: native scan honors pruned nested ReadSchema for array<struct>") {
    // Regression repro: the native scan pushes only a top-level projection vector into
    // DataFusion, so a plain Column("events") ref yields ProjectionMask::roots and the
    // whole nested column (all leaves) is read even though Spark's pruned ReadSchema asks
    // for a single leaf. Selecting only the small `id` leaf must scan far fewer bytes than
    // also selecting the large `payload` leaf; before the fix they are ~equal.
    withTempPath { path =>
      withSQLConf(
        SQLConf.LEAF_NODE_DEFAULT_PARALLELISM.key -> "1",
        SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true") {
        // events: array<struct<id: bigint, payload: string>>. `payload` is a distinct,
        // high-entropy uuid per row so it dominates the on-disk column size and resists
        // compression; `id` is a sequential long that compresses to almost nothing.
        spark
          .range(0, 20000)
          .selectExpr("array(named_struct('id', id, 'payload', uuid())) as events")
          .repartition(1)
          .write
          .mode("overwrite")
          .parquet(path.toString)

        val idOnly =
          bytesScanned(spark.read.parquet(path.toString).selectExpr("events.id"))
        val idAndPayload =
          bytesScanned(
            spark.read.parquet(path.toString).selectExpr("events.id", "events.payload"))

        assert(
          idOnly < idAndPayload / 2,
          "native scan read the whole nested column despite pruned ReadSchema " +
            s"(bytes_scanned: events.id=$idOnly, events.id+payload=$idAndPayload)")
      }
    }
  }

  test("issue #4859: leaf pruning through array<struct<struct>> drops siblings at each level") {
    withTempPath { path =>
      withSQLConf(
        SQLConf.LEAF_NODE_DEFAULT_PARALLELISM.key -> "1",
        SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true") {
        // events: array<struct<id, inner: struct<a, blob>>>. `blob` is the dominant
        // high-entropy leaf. Selecting events.inner.a must prune both the top-level
        // sibling `id` and the inner sibling `blob`.
        spark
          .range(0, 20000)
          .selectExpr(
            "array(named_struct('id', id, 'inner', named_struct('a', id, 'blob', uuid()))) as events")
          .repartition(1)
          .write
          .mode("overwrite")
          .parquet(path.toString)

        val aOnly =
          bytesScanned(spark.read.parquet(path.toString).selectExpr("events.inner.a"))
        val aAndBlob =
          bytesScanned(
            spark.read
              .parquet(path.toString)
              .selectExpr("events.inner.a", "events.inner.blob"))

        assert(
          aOnly < aAndBlob / 2,
          "native scan read unrequested nested leaves through array<struct<struct>> " +
            s"(bytes_scanned: events.inner.a=$aOnly, events.inner.a+blob=$aAndBlob)")
      }
    }
  }
}

private class DirectWriteSupport(schema: org.apache.parquet.schema.MessageType)
    extends WriteSupport[RecordConsumer => Unit] {
  private var recordConsumer: RecordConsumer = _

  override def init(configuration: Configuration): WriteContext =
    new WriteContext(schema, java.util.Collections.emptyMap())

  override def write(recordWriter: RecordConsumer => Unit): Unit =
    recordWriter(recordConsumer)

  override def prepareForWrite(rc: RecordConsumer): Unit =
    this.recordConsumer = rc
}
