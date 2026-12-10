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

import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration._
import scala.util.Random

import org.apache.spark.SparkThrowable
import org.apache.spark.sql.{CometTestBase, DataFrame, Row, SaveMode, SparkSession}
import org.apache.spark.sql.catalyst.analysis.UnresolvedAttribute
import org.apache.spark.sql.catalyst.expressions.{Days, Hours, Literal}
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.comet.{CometLocalLimitExec, CometProjectExec}
import org.apache.spark.sql.execution.ProjectExec
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.joins.BroadcastHashJoinExec
import org.apache.spark.sql.functions.{col, count}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DataTypes, StructField, StructType}

import org.apache.comet.CometSparkSessionExtensions.isSpark40Plus
import org.apache.comet.serde.{CometDateFormat, CometTimeZone, CometTruncDate, CometTruncTimestamp}
import org.apache.comet.testing.{DataGenOptions, FuzzDataGenerator}

class CometTemporalExpressionSuite extends CometTestBase with AdaptiveSparkPlanHelper {

  /** Timezones used to verify that TimestampNTZ operations are timezone-independent. */
  private val crossTimezones =
    Seq("UTC", "America/Los_Angeles", "Europe/London", "Asia/Tokyo")

  /**
   * Dates around 2024 stay inside DataFusion `date_trunc`'s TimestampNanosecond range
   * (approximately 1678 through 2262). The fuzz generator's default `baseDate` is year 3333,
   * which only exercises Comet's wide-range fallback.
   */
  private val dataFusionRangeBaseDate: Long =
    new java.text.SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse("2024-06-15 12:00:00").getTime

  private def deepestSparkThrowable(error: Throwable): SparkThrowable with Throwable =
    causeChain(error)
      .collect { case e: SparkThrowable with Throwable => e }
      .lastOption
      .getOrElse(
        fail(s"No SparkThrowable in cause chain: ${causeChain(error).map(_.getClass.getName)}"))

  test("make_date restores a prepared row iterator on a worker with no active session") {
    withSQLConf(
      SQLConf.ANSI_ENABLED.key -> "true",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false") {
      withTempPath { path =>
        spark.range(1, 4, 1, 1).selectExpr("int(id) AS m").write.parquet(path.getCanonicalPath)
        val dates = spark.read
          .parquet(path.getCanonicalPath)
          .selectExpr("unix_date(make_date(2024, m, 1)) AS d")
        val query = dates.queryExecution
        val expected = dates.collect().map(_.getInt(0))
        assert(query.executedPlan.exists(_.isInstanceOf[CometProjectExec]))
        val worker = Future {
          val previous = SparkSession.getActiveSession
          SparkSession.clearActiveSession()
          try {
            val actual = query.toRdd.map(_.getInt(0)).collect()
            assert(SparkSession.getActiveSession.isEmpty)
            assert(actual.sameElements(expected))
          } finally {
            previous.foreach(SparkSession.setActiveSession)
          }
        }(ExecutionContext.global)
        Await.result(worker, 30.seconds)
      }
    }
  }

  test("make_date preserves observation counters across an eager local checkpoint") {
    withSQLConf(
      SQLConf.ANSI_ENABLED.key -> "true",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false") {
      withParquetDataFrame(Seq(1, 2, 3).map(Tuple1(_))) { months =>
        val observed = months
          .selectExpr("_1 AS m", "unix_date(make_date(2024, _1, 1)) AS d")
          .observe("months", count("*").as("rows"))
        // A row observation calls child.execute() even when the action is collect().
        assert(observed.collect().length == 3)
        assert(observed.queryExecution.observedMetrics == Map("months" -> Row(3L)))
        assert(observed.queryExecution.executedPlan.exists(_.isInstanceOf[ProjectExec]))

        val dates = observed.selectExpr("d", "unix_date(make_date(2025, m, 1)) AS next_year")
        dates.localCheckpoint(eager = true)
        assert(dates.queryExecution.observedMetrics == Map("months" -> Row(3L)))
      }
    }
  }

  test("make_date evaluates only rows requested from a prepared QueryExecution") {
    withTempPath { path =>
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        spark
          .range(0L, 2L, 1L, 1)
          .selectExpr("if(id = 0, 2024, 6000000) AS y", "if(id = 0, 1, 13) AS m")
          .write
          .parquet(path.getCanonicalPath)
      }

      val cases = Seq(
        (true, "2024, m", "MonthOfYear"),
        (true, "y, 1", "ARITHMETIC_OVERFLOW"),
        (false, "y, 1", "ARITHMETIC_OVERFLOW"))
      for {
        (ansi, args, error) <- cases
        adaptive <- Seq(false, true)
      } {
        withSQLConf(
          SQLConf.ANSI_ENABLED.key -> ansi.toString,
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString,
          CometConf.COMET_BATCH_SIZE.key -> "8192") {
          val source = spark.read.parquet(path.getCanonicalPath)
          // Give AQE an actual stage and keep both years in one partition.
          val input = if (adaptive) source.repartition(1) else source
          val dates = input.selectExpr(s"unix_date(make_date($args, 1)) AS d")
          for (limited <- Seq(false, true)) {
            val df = if (limited) dates.limit(2) else dates
            val plan = df.queryExecution.executedPlan
            val rows = df.queryExecution.toRdd
            assert(rows.take(1).head.getInt(0) == 19723, plan.treeString)
            assert(collect(plan) { case p: CometProjectExec => p }.nonEmpty, plan.treeString)
            if (limited && !adaptive) {
              assert(plan.exists(_.isInstanceOf[CometLocalLimitExec]), plan.treeString)
            }
            val failure = intercept[Exception](rows.count())
            assert(causeChain(failure).exists(_.toString.contains(error)))
          }
        }
      }
    }
  }

  test("make_date does not evaluate an invalid row beyond a partial consumer") {
    import testImplicits._

    withSQLConf(
      SQLConf.ANSI_ENABLED.key -> "true",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
        "org.apache.spark.sql.catalyst.optimizer.PushProjectionThroughLimit",
      CometConf.COMET_BATCH_SIZE.key -> "8192") {
      withTempPath { path =>
        withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
          spark
            .range(2)
            .coalesce(1)
            .selectExpr(
              "CAST(CASE WHEN id = 0 THEN 1 ELSE 13 END AS INT) AS m",
              "CASE WHEN id = 0 THEN '2024' ELSE 'bad' END AS year_text")
            .write
            .parquet(path.getCanonicalPath)
        }
        withTempView("make_date_limit") {
          spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("make_date_limit")
          for (codegen <- Seq(false, true)) {
            withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString) {
              val query = "SELECT unix_date(make_date(2024, m, 1)) FROM make_date_limit LIMIT 1"
              var expected = Seq.empty[Row]
              withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
                expected = sql(query).collect().toSeq
              }
              assert(expected == Seq(Row(19723)))
              val df = sql(query)
              val plan = stripAQEPlan(df.queryExecution.executedPlan)
              assert(plan.collect { case p: ProjectExec => p }.isEmpty, plan.treeString)
              assert(plan.collect { case p: CometProjectExec => p }.size == 1, plan.treeString)
              assert(plan.collect { case p: CometLocalLimitExec => p }.size == 1, plan.treeString)
              assert(
                !new ExtendedExplainInfo()
                  .getFallbackReasons(plan)
                  .exists(_.contains("make_date")),
                plan.treeString)
              assert(df.collect().toSeq == expected)

              val unlimited = query.stripSuffix(" LIMIT 1")
              val generated =
                sql("SELECT explode(array(make_date(2024, m, 1))) FROM make_date_limit")
              assert(generated.queryExecution.toRdd.take(1).head.getInt(0) == 19723)
              val partialConsumers: Seq[(String, DataFrame => Seq[Row])] = Seq(
                ("RDD.take", df => df.rdd.take(1).toSeq),
                (
                  "mapPartitions",
                  df => df.as[Int].mapPartitions(_.take(1)).collect().toSeq.map(Row(_))))
              partialConsumers.foreach { case (name, consume) =>
                withClue(s"$name codegen=$codegen: ") {
                  withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
                    expected = consume(sql(unlimited))
                  }
                  assert(expected == Seq(Row(19723)))
                  assert(consume(sql(unlimited)) == expected)
                }
              }

              // LIMIT can also skip an eager date argument produced by an earlier projection.
              val yearQuery = """
                |SELECT r, unix_date(make_date(y, 1, 1)), r + 1 FROM (
                |  SELECT rand(7L) AS r, CAST(year_text AS INT) AS y FROM make_date_limit
                |) LIMIT 1
                |""".stripMargin
              withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
                expected = sql(yearQuery).collect().toSeq
              }
              assert(expected.size == 1 && expected.head.getInt(1) == 19723)
              withSQLConf(CometConf.getExprEnabledConfigKey("MakeDate") -> "false") {
                val uncapped = sql(yearQuery.trim.stripSuffix("LIMIT 1"))
                assert(uncapped.queryExecution.toRdd.take(1).head.getInt(1) == 19723)
              }
              val observedYear = sql("SELECT CAST(year_text AS INT) AS y FROM make_date_limit")
                .observe("years", count("*").as("rows"))
                .selectExpr("unix_date(make_date(y, 1, 1))")
              assert(observedYear.queryExecution.toRdd.take(1).head.getInt(0) == 19723)

              val yearDf = sql(yearQuery)
              assert(yearDf.collect().toSeq == expected)
              val yearPlan = stripAQEPlan(yearDf.queryExecution.executedPlan)
              assert(yearPlan.collect { case p: ProjectExec => p }.size == 2, yearPlan.treeString)
              assert(
                yearPlan.collect { case p: CometProjectExec => p }.isEmpty,
                yearPlan.treeString)

              // A join key needs the cast on visited rows, but LIMIT still skips later rows.
              val joinedYearQuery = """
                |SELECT /*+ BROADCAST(b) */ p.r, unix_date(make_date(p.y, 1, 1)), p.r + 1 FROM (
                |  SELECT rand(7L) AS r, CAST(year_text AS INT) AS y FROM make_date_limit
                |) p JOIN (SELECT 2024 AS k UNION ALL SELECT 2025 AS k) b ON p.y = b.k
                |LIMIT 1
                |""".stripMargin
              withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
                expected = sql(joinedYearQuery).collect().toSeq
              }
              assert(expected.size == 1 && expected.head.getInt(1) == 19723)
              val joinedYearDf = sql(joinedYearQuery)
              assert(joinedYearDf.collect().toSeq == expected)
              val joinedYearPlan = stripAQEPlan(joinedYearDf.queryExecution.executedPlan)
              assert(
                joinedYearPlan.collect {
                  case p: ProjectExec if p.output.exists(_.name == "r") => p
                }.size == 2,
                joinedYearPlan.treeString)
              assert(
                joinedYearPlan.collect { case join: BroadcastHashJoinExec => join }.size == 1,
                joinedYearPlan.treeString)

              // A full collection must still evaluate the second row in the native expression.
              val full = sql(unlimited)
              checkCometOperators(stripAQEPlan(full.queryExecution.executedPlan))
              val (sparkError, cometError) = checkSparkAnswerMaybeThrows(full)
              Seq("Spark" -> sparkError, "Comet" -> cometError).foreach { case (engine, error) =>
                withClue(s"$engine codegen=$codegen: ") {
                  assert(
                    error.exists(e => causeChain(e).exists(_.toString.contains("MonthOfYear"))))
                }
              }
            }
          }
        }
      }
    }
  }

  test("next_day and make_date ANSI errors match Spark exceptions") {
    withSQLConf(
      SQLConf.ANSI_ENABLED.key -> "true",
      SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
        "org.apache.spark.sql.catalyst.optimizer.ConstantFolding") {
      Seq(
        "SELECT next_day(date('2024-01-01'), 'NOT_A_DAY')",
        "SELECT make_date(2024, 13, 1)",
        // 999999999 instead overflows the epoch-day conversion as a plain ArithmeticException.
        "SELECT make_date(1000000000, 1, 1)",
        "SELECT make_date(1000000000, 13, 0)")
        .foreach { query =>
          val df = sql(query)
          checkCometOperators(stripAQEPlan(df.queryExecution.executedPlan))

          val (sparkError, cometError) = checkSparkAnswerMaybeThrows(df)
          val sparkFailure = sparkError.getOrElse(fail(s"Spark did not fail for: $query"))
          val cometFailure = cometError.getOrElse(fail(s"Comet did not fail for: $query"))
          val expected = deepestSparkThrowable(sparkFailure)
          val actual = deepestSparkThrowable(cometFailure)

          assert(actual.getClass == expected.getClass)
          assert(actual.getErrorClass == expected.getErrorClass)
          assert(actual.getSqlState == expected.getSqlState)
          assert(actual.getMessageParameters == expected.getMessageParameters)
          assert(actual.getMessage == expected.getMessage)
          assert(!causeChain(cometFailure).exists(_.isInstanceOf[CometNativeException]))
        }
    }
  }

  test("trunc (TruncDate)") {
    checkTruncDate(dataFusionRangeBaseDate)
  }

  test("trunc (TruncDate) - dates outside DataFusion nanosecond range") {
    checkTruncDate(FuzzDataGenerator.defaultBaseDate)
  }

  private def checkTruncDate(baseDate: Long): Unit = {
    val supportedFormats = CometTruncDate.supportedFormats
    val unsupportedFormats = Seq("invalid")

    val r = new Random(42)
    val schema = StructType(
      Seq(
        StructField("c0", DataTypes.DateType, true),
        StructField("c1", DataTypes.StringType, true)))
    val df = FuzzDataGenerator.generateDataFrame(
      r,
      spark,
      schema,
      1000,
      DataGenOptions(baseDate = baseDate))

    df.createOrReplaceTempView("tbl")

    for (format <- supportedFormats) {
      checkSparkAnswerAndOperator(s"SELECT c0, trunc(c0, '$format') from tbl order by c0, c1")
    }
    for (format <- unsupportedFormats) {
      // Formats outside the native set have no native path, but TruncDate mixes in
      // CodegenDispatchFallback, so they route through the JVM codegen dispatcher (Spark's own
      // TruncDate.doGenCode inside the Comet pipeline) and stay native while matching Spark
      // exactly (an invalid format yields null in both engines).
      checkSparkAnswerAndOperator(s"SELECT c0, trunc(c0, '$format') from tbl order by c0, c1")
    }

    // Non-literal format strings are Incompatible on the native path, so Comet routes them
    // through the codegen dispatcher and still executes natively.
    checkSparkAnswerAndOperator("SELECT c0, trunc(c0, c1) from tbl order by c0, c1")
  }

  test("session timezone IDs are normalized for native code") {
    // Spark accepts these through `ZoneId.of(id, ZoneId.SHORT_IDS)`, but native code only parses
    // IANA names and `+HH`, `+HHMM` or `+HH:MM` offsets.
    val expected = Seq(
      "UTC" -> Some("UTC"),
      "Etc/UTC" -> Some("UTC"),
      "GMT" -> Some("UTC"),
      "Z" -> Some("UTC"),
      "+00:00" -> Some("UTC"),
      "+8" -> Some("+08:00"),
      "-08" -> Some("-08:00"),
      "+08:00:00" -> Some("+08:00"),
      "GMT+8" -> Some("+08:00"),
      "UTC+08:00" -> Some("+08:00"),
      "EST" -> Some("-05:00"),
      "PST" -> Some("America/Los_Angeles"),
      "IST" -> Some("Asia/Kolkata"),
      "America/Los_Angeles" -> Some("America/Los_Angeles"),
      // native code has no way to express an offset with seconds
      "+05:45:30" -> None)
    for ((id, nativeId) <- expected) {
      assert(CometTimeZone.nativeId(Some(id)) == nativeId, id)
    }
    // Spark leaves the timezone unset only on casts that do not use it
    assert(CometTimeZone.nativeId(None).contains("UTC"))
  }

  test("native tzdata version is reported") {
    assert(NativeBase.getTzdataVersion.matches("[0-9]{4}[a-z]"), NativeBase.getTzdataVersion)
    assert(NativeBase.tzdataMismatchWarning("2025b", "2025b") == null)
    val warning = NativeBase.tzdataMismatchWarning("2025b", "2023c")
    assert(warning.contains("2025b") && warning.contains("2023c"), warning)
  }

  test("date_trunc (TruncTimestamp) - reading from DataFrame") {
    val supportedFormats = CometTruncTimestamp.supportedFormats
    val unsupportedFormats = Seq("invalid")

    createTimestampTestData(dataFusionRangeBaseDate).createOrReplaceTempView("tbl")

    // TODO test fails with non-UTC timezone
    // https://github.com/apache/datafusion-comet/issues/2649
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      for (format <- supportedFormats) {
        checkSparkAnswerAndOperator(s"SELECT c0, date_trunc('$format', c0) from tbl order by c0")
      }
      for (format <- unsupportedFormats) {
        // Formats outside the native set have no native path, but TruncTimestamp mixes in
        // CodegenDispatchFallback, so they route through the JVM codegen dispatcher (Spark's own
        // TruncTimestamp.doGenCode inside the Comet pipeline) and stay native while matching
        // Spark exactly (an invalid format yields null in both engines).
        checkSparkAnswerAndOperator(s"SELECT c0, date_trunc('$format', c0) from tbl order by c0")
      }
      // Non-literal format strings are Incompatible on the native path, so Comet routes them
      // through the codegen dispatcher and still executes natively.
      checkSparkAnswerAndOperator("SELECT c0, date_trunc(fmt, c0) from tbl order by c0, fmt")
    }
  }

  test("date_trunc (TruncTimestamp) - reading from Parquet") {
    val supportedFormats = CometTruncTimestamp.supportedFormats
    val unsupportedFormats = Seq("invalid")

    withTempDir { path =>
      createTimestampTestData(dataFusionRangeBaseDate).write
        .mode(SaveMode.Overwrite)
        .parquet(path.toString)
      spark.read.parquet(path.toString).createOrReplaceTempView("tbl")

      // TODO test fails with non-UTC timezone
      // https://github.com/apache/datafusion-comet/issues/2649
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
        for (format <- supportedFormats) {
          checkSparkAnswerAndOperator(
            s"SELECT c0, date_trunc('$format', c0) from tbl order by c0")
        }
        for (format <- unsupportedFormats) {
          // Formats outside the native set have no native path, but TruncTimestamp mixes in
          // CodegenDispatchFallback, so they route through the JVM codegen dispatcher (Spark's
          // own TruncTimestamp.doGenCode inside the Comet pipeline) and stay native while
          // matching Spark exactly (an invalid format yields null in both engines).
          checkSparkAnswerAndOperator(
            s"SELECT c0, date_trunc('$format', c0) from tbl order by c0")
        }
        // Non-literal format strings are Incompatible on the native path, so Comet routes them
        // through the codegen dispatcher and still executes natively.
        checkSparkAnswerAndOperator("SELECT c0, date_trunc(fmt, c0) from tbl order by c0, fmt")
      }
    }
  }

  test("date_trunc (TruncTimestamp) - timestamps outside DataFusion nanosecond range") {
    createTimestampTestData(FuzzDataGenerator.defaultBaseDate).createOrReplaceTempView("tbl")
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      for (format <- Seq("year", "week", "hour")) {
        checkSparkAnswerAndOperator(s"SELECT c0, date_trunc('$format', c0) from tbl order by c0")
      }
    }
  }

  test("date_trunc - non-UTC timezone routes via codegen dispatcher") {
    // The native date_trunc is Incompatible in non-UTC sessions
    // (https://github.com/apache/datafusion-comet/issues/2649), so with allowIncompatible=false
    // the expression rides the codegen dispatcher (running Spark's own TruncTimestamp.doGenCode
    // inside the Comet pipeline) and stays native while matching Spark exactly.
    createTimestampTestData().createOrReplaceTempView("tbl")

    val nonUtcTimezones = Seq("America/Los_Angeles", "Europe/London", "Asia/Tokyo")
    for (tz <- nonUtcTimezones) {
      withSQLConf(
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> tz,
        CometConf.COMET_SCALA_UDF_CODEGEN_ENABLED.key -> "true") {
        for (format <- CometTruncTimestamp.supportedFormats) {
          checkSparkAnswerAndImpl(
            s"SELECT c0, date_trunc('$format', c0) from tbl order by c0",
            native = Seq.empty,
            dispatched = Seq("date_trunc"))
        }
      }
    }
  }

  test("date_trunc - non-UTC timezone falls back when codegen dispatcher disabled") {
    // With the dispatcher disabled, the Incompatible non-UTC case (#2649) has no native path
    // and falls back to Spark.
    createTimestampTestData().createOrReplaceTempView("tbl")

    val nonUtcTimezones = Seq("America/New_York", "Europe/London")
    for (tz <- nonUtcTimezones) {
      withSQLConf(
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> tz,
        CometConf.COMET_SCALA_UDF_CODEGEN_ENABLED.key -> "false") {
        checkSparkAnswerAndFallbackReason(
          "SELECT c0, date_trunc('HOUR', c0) from tbl order by c0",
          CometConf.COMET_SCALA_UDF_CODEGEN_ENABLED.key)
      }
    }
  }

  test("date_trunc - non-UTC timezone takes native path when allowIncompatible is enabled") {
    // With the schema and DST fixes (#2649), the native path produces Spark-identical results
    // for any non-UTC timezone whose DST transitions are 1-hour and whose dates fall within
    // chrono-tz's precomputed DST horizon (currently ~year 2100). A base date in 2024 keeps the
    // generator well inside that window.
    createTimestampTestData(dataFusionRangeBaseDate).createOrReplaceTempView("tbl")

    val nonUtcTimezones = Seq("America/New_York", "Europe/London", "Asia/Tokyo")
    for (tz <- nonUtcTimezones) {
      withSQLConf(
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> tz,
        "spark.comet.expression.TruncTimestamp.allowIncompatible" -> "true",
        CometConf.COMET_SCALA_UDF_CODEGEN_ENABLED.key -> "false") {
        for (format <- CometTruncTimestamp.supportedFormats) {
          checkSparkAnswerAndImpl(
            s"SELECT c0, date_trunc('$format', c0) from tbl order by c0",
            native = Seq("date_trunc"),
            dispatched = Seq.empty)
        }
      }
    }
  }

  test("unix_timestamp - timestamp input") {
    createTimestampTestData().createOrReplaceTempView("tbl")
    for (timezone <- Seq("UTC", "America/Los_Angeles")) {
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> timezone) {
        checkSparkAnswerAndOperator("SELECT c0, unix_timestamp(c0) from tbl order by c0")
      }
    }
  }

  test("unix_timestamp - date input") {
    val r = new Random(42)
    val dateSchema = StructType(Seq(StructField("d", DataTypes.DateType, true)))
    val dateDF = FuzzDataGenerator.generateDataFrame(r, spark, dateSchema, 100, DataGenOptions())
    dateDF.createOrReplaceTempView("date_tbl")
    for (timezone <- Seq("UTC", "America/Los_Angeles")) {
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> timezone) {
        checkSparkAnswerAndOperator("SELECT d, unix_timestamp(d) from date_tbl order by d")
      }
    }
  }

  test("unix_timestamp - timestamp_ntz input") {
    // TimestampNTZ stores local time without timezone, so the unix
    // timestamp is the value divided by microseconds per second (no timezone conversion).
    // Verify this produces the same result regardless of session timezone.
    val r = new Random(42)
    val ntzSchema = StructType(Seq(StructField("ts_ntz", DataTypes.TimestampNTZType, true)))
    val ntzDF = FuzzDataGenerator.generateDataFrame(r, spark, ntzSchema, 100, DataGenOptions())
    ntzDF.createOrReplaceTempView("ntz_tbl")
    for (tz <- crossTimezones) {
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> tz) {
        checkSparkAnswerAndOperator(
          "SELECT ts_ntz, unix_timestamp(ts_ntz) from ntz_tbl order by ts_ntz")
      }
    }
  }

  test("hour/minute/second - timestamp_ntz input") {
    // TimestampNTZ extracts time components directly from the stored local time, so the native
    // path applies no timezone conversion and the result is the same regardless of session
    // timezone (https://github.com/apache/datafusion-comet/issues/3180).
    val r = new Random(42)
    val ntzSchema = StructType(Seq(StructField("ts_ntz", DataTypes.TimestampNTZType, true)))
    val ntzDF = FuzzDataGenerator.generateDataFrame(r, spark, ntzSchema, 100, DataGenOptions())
    ntzDF.createOrReplaceTempView("ntz_tbl")
    for (tz <- crossTimezones) {
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> tz) {
        checkSparkAnswerAndOperator(
          "SELECT ts_ntz, hour(ts_ntz), minute(ts_ntz), second(ts_ntz) from ntz_tbl order by ts_ntz")
      }
    }
  }

  test("date_trunc - timestamp_ntz input") {
    // TimestampNTZ truncation should be timezone-independent.
    // Verify the result is the same regardless of session timezone.
    // Catalyst wraps the NTZ child in cast(ts_ntz as timestamp). The native path is
    // Compatible only when the session timezone is UTC; for non-UTC sessions it is
    // Incompatible (https://github.com/apache/datafusion-comet/issues/2649), so Comet
    // routes those through the codegen dispatcher. Either way the projection stays native
    // and must match Spark.
    val r = new Random(42)
    val ntzSchema = StructType(Seq(StructField("ts_ntz", DataTypes.TimestampNTZType, true)))
    // Use a reasonable date range (around year 2024) to avoid chrono-tz DST calculation
    // issues with far-future dates. The default baseDate is year 3333 which is beyond
    // the range where chrono-tz can reliably calculate DST transitions.
    val ntzDF = FuzzDataGenerator.generateDataFrame(
      r,
      spark,
      ntzSchema,
      100,
      DataGenOptions(baseDate = dataFusionRangeBaseDate))
    ntzDF.createOrReplaceTempView("ntz_tbl")
    for (tz <- crossTimezones) {
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> tz) {
        for (format <- CometTruncTimestamp.supportedFormats) {
          checkSparkAnswerAndOperator(
            s"SELECT ts_ntz, date_trunc('$format', ts_ntz) from ntz_tbl order by ts_ntz")
        }
      }
    }
  }

  test("date_format - timestamp_ntz input") {
    // TimestampNTZ is timezone-independent, so date_format must produce the same string
    // regardless of session timezone. With the codegen dispatcher enabled, non-UTC sessions
    // stay in Comet by running Spark's own `DateFormatClass.doGenCode` via the dispatcher.
    val r = new Random(42)
    val ntzSchema = StructType(Seq(StructField("ts_ntz", DataTypes.TimestampNTZType, true)))
    val ntzDF = FuzzDataGenerator.generateDataFrame(r, spark, ntzSchema, 100, DataGenOptions())
    ntzDF.createOrReplaceTempView("ntz_tbl")
    val supportedFormats =
      CometDateFormat.supportedFormats.keys.toSeq.filterNot(_.contains("'"))
    withSQLConf(CometConf.COMET_SCALA_UDF_CODEGEN_ENABLED.key -> "true") {
      for (tz <- crossTimezones) {
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> tz) {
          for (format <- supportedFormats) {
            checkSparkAnswerAndOperator(
              s"SELECT ts_ntz, date_format(ts_ntz, '$format') from ntz_tbl order by ts_ntz")
          }
        }
      }
    }
  }

  test("timestamp_ntz - cross-timezone Parquet round-trip") {
    // This test verifies the key TimestampNTZ invariant: data written to a
    // timestamp_ntz Parquet column under one session timezone can be read by
    // another session with a different timezone and produce identical results.
    // This is the defining characteristic of TimestampNTZ vs TimestampType.
    val writeTimezones = Seq("America/Los_Angeles", "Asia/Tokyo", "UTC")
    val readTimezones = Seq("Europe/London", "America/New_York", "UTC", "Pacific/Auckland")

    for (writeTz <- writeTimezones) {
      withTempDir { dir =>
        // Write data with one session timezone
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> writeTz) {
          val data = Seq(
            Row("2024-01-15T08:30:00"),
            Row("2024-07-04T23:59:59.999999"),
            Row("1970-01-01T00:00:00"),
            Row("2024-03-10T02:30:00"), // DST spring-forward time in US
            Row("2024-11-03T01:30:00"), // DST fall-back time in US
            Row(null))
          val schema = StructType(Seq(StructField("ts_str", DataTypes.StringType, true)))
          spark
            .createDataFrame(spark.sparkContext.parallelize(data), schema)
            .selectExpr("CAST(ts_str AS TIMESTAMP_NTZ) AS ts_ntz")
            .write
            .mode(SaveMode.Overwrite)
            .parquet(dir.toString)
        }

        // Read with different session timezones and verify results are identical
        for (readTz <- readTimezones) {
          withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> readTz) {
            spark.read.parquet(dir.toString).createOrReplaceTempView("ntz_cross_tz")
            // Casts and unix_timestamp are supported natively for NTZ in any session TZ
            checkSparkAnswerAndOperator(
              "SELECT ts_ntz, CAST(ts_ntz AS STRING) FROM ntz_cross_tz ORDER BY ts_ntz")
            checkSparkAnswerAndOperator(
              "SELECT ts_ntz, CAST(ts_ntz AS DATE) FROM ntz_cross_tz ORDER BY ts_ntz")
            checkSparkAnswerAndOperator(
              "SELECT ts_ntz, unix_timestamp(ts_ntz) FROM ntz_cross_tz ORDER BY ts_ntz")
            // hour/minute/second run natively for NTZ without timezone conversion (issue #3180),
            // and date_trunc is Incompatible when the session timezone is non-UTC (issue #2649),
            // so the latter rides the codegen dispatcher; both stay native while matching Spark.
            checkSparkAnswerAndOperator(
              "SELECT ts_ntz, hour(ts_ntz), minute(ts_ntz), second(ts_ntz) FROM ntz_cross_tz ORDER BY ts_ntz")
            checkSparkAnswerAndOperator(
              "SELECT ts_ntz, date_trunc('HOUR', ts_ntz) FROM ntz_cross_tz ORDER BY ts_ntz")
          }
        }
      }
    }
  }

  test("unix_timestamp - string input uses codegen dispatch") {
    withTempView("string_tbl") {
      // Create test data with timestamp strings
      val schema = StructType(Seq(StructField("ts_str", DataTypes.StringType, true)))
      val data = Seq(
        Row("2020-01-01 00:00:00"),
        Row("2021-06-15 12:30:45"),
        Row("2022-12-31 23:59:59"),
        Row(null))
      spark
        .createDataFrame(spark.sparkContext.parallelize(data), schema)
        .createOrReplaceTempView("string_tbl")

      withSQLConf(
        SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
          "org.apache.spark.sql.catalyst.optimizer.ConstantFolding") {
        for (allowIncompatible <- Seq("false", "true")) {
          withSQLConf(
            CometConf.getExprAllowIncompatConfigKey("UnixTimestamp") -> allowIncompatible) {
            for (query <- Seq(
                "SELECT unix_timestamp(ts_str) FROM string_tbl",
                "SELECT unix_timestamp(ts_str, 'yyyy-MM-dd HH:mm:ss') FROM string_tbl",
                "SELECT unix_timestamp('2024-06-15', 'yyyy-MM-dd') FROM string_tbl")) {
              checkSparkAnswerAndImpl(
                query,
                native = Seq.empty,
                dispatched = Seq("unix_timestamp"))
            }
          }
        }
      }
    }
  }

  test("unix_timestamp - collated strings use codegen even when native is opted into") {
    assume(isSpark40Plus, "string collation requires Spark 4.0+")
    withTempView("string_tbl") {
      val schema = StructType(Seq(StructField("ts_str", DataTypes.StringType, true)))
      val data = Seq(Row("2020-01-01 00:00:00"), Row("2021-06-15 12:30:45"), Row(null))
      spark
        .createDataFrame(spark.sparkContext.parallelize(data), schema)
        .createOrReplaceTempView("string_tbl")

      // Strings have no native path, even when incompatible expressions are allowed.
      for (allowIncompatible <- Seq("false", "true")) {
        withSQLConf(
          CometConf.getExprAllowIncompatConfigKey("UnixTimestamp") -> allowIncompatible) {
          for (query <- Seq(
              "SELECT unix_timestamp(ts_str, 'yyyy-MM-dd HH:mm:ss' COLLATE UTF8_LCASE) " +
                "FROM string_tbl",
              "SELECT unix_timestamp(ts_str COLLATE UTF8_LCASE) FROM string_tbl")) {
            checkSparkAnswerAndImpl(query, native = Seq.empty, dispatched = Seq("unix_timestamp"))
          }
        }
      }
    }
  }

  test("unix_timestamp - date and timestamp inputs ignore collated formats and stay native") {
    assume(isSpark40Plus, "string collation requires Spark 4.0+")
    val data = Seq(
      (
        java.sql.Date.valueOf("2024-06-15"),
        java.sql.Timestamp.valueOf("2024-06-15 10:30:45"),
        java.time.LocalDateTime.parse("2024-06-15T10:30:45")),
      (
        java.sql.Date.valueOf("1969-12-31"),
        java.sql.Timestamp.valueOf("1969-12-31 23:59:59.500000"),
        java.time.LocalDateTime.parse("1969-12-31T23:59:59.500000")),
      (null, null, null))
    withParquetTable(data, "tbl") {
      for {
        column <- Seq("_1", "_2", "_3")
        format <- Seq("'unused'", "CAST(NULL AS STRING)")
        allowIncompatible <- Seq("false", "true")
      } {
        withSQLConf(
          CometConf.getExprAllowIncompatConfigKey("UnixTimestamp") -> allowIncompatible) {
          checkSparkAnswerAndImpl(
            s"SELECT unix_timestamp($column, $format COLLATE UTF8_LCASE) FROM tbl",
            native = Seq("unix_timestamp"),
            dispatched = Seq.empty)
        }
      }
    }
  }

  // Time-window grouping (PreciseTimestampConversion / KnownNullable) is covered by the SQL file
  // test spark/src/test/resources/sql-tests/expressions/datetime/window.sql.

  private def createTimestampTestData(
      baseDate: Long = FuzzDataGenerator.defaultBaseDate): DataFrame = {
    val r = new Random(42)
    val schema = StructType(
      Seq(
        StructField("c0", DataTypes.TimestampType, true),
        StructField("fmt", DataTypes.StringType, true)))
    FuzzDataGenerator.generateDataFrame(
      r,
      spark,
      schema,
      1000,
      DataGenOptions(baseDate = baseDate))
  }

  test("last_day") {
    val r = new Random(42)
    val schema = StructType(Seq(StructField("c0", DataTypes.DateType, true)))
    val df = FuzzDataGenerator.generateDataFrame(r, spark, schema, 1000, DataGenOptions())
    df.createOrReplaceTempView("tbl")

    // Basic test with random dates
    checkSparkAnswerAndOperator("SELECT c0, last_day(c0) FROM tbl ORDER BY c0")

    // Disable constant folding to ensure literal expressions are executed by Comet
    withSQLConf(
      SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
        "org.apache.spark.sql.catalyst.optimizer.ConstantFolding") {
      // Test with literal dates - various months
      checkSparkAnswerAndOperator(
        "SELECT last_day(DATE('2024-01-15')), last_day(DATE('2024-02-15')), last_day(DATE('2024-12-01'))")

      // Test leap year handling (February)
      checkSparkAnswerAndOperator(
        "SELECT last_day(DATE('2024-02-01')), last_day(DATE('2023-02-01'))")

      // Test null handling
      checkSparkAnswerAndOperator("SELECT last_day(NULL)")
    }
  }

  test("datediff") {
    val r = new Random(42)
    val schema = StructType(
      Seq(
        StructField("c0", DataTypes.DateType, true),
        StructField("c1", DataTypes.DateType, true)))
    val df = FuzzDataGenerator.generateDataFrame(r, spark, schema, 1000, DataGenOptions())
    df.createOrReplaceTempView("tbl")

    // Basic test with random dates
    checkSparkAnswerAndOperator("SELECT c0, c1, datediff(c0, c1) FROM tbl ORDER BY c0, c1")

    // Disable constant folding to ensure literal expressions are executed by Comet
    withSQLConf(
      SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
        "org.apache.spark.sql.catalyst.optimizer.ConstantFolding") {
      // Test positive difference (end date > start date)
      checkSparkAnswerAndOperator("SELECT datediff(DATE('2009-07-31'), DATE('2009-07-30'))")

      // Test negative difference (end date < start date)
      checkSparkAnswerAndOperator("SELECT datediff(DATE('2009-07-30'), DATE('2009-07-31'))")

      // Test same dates (should be 0)
      checkSparkAnswerAndOperator("SELECT datediff(DATE('2009-07-30'), DATE('2009-07-30'))")

      // Test larger date differences
      checkSparkAnswerAndOperator("SELECT datediff(DATE('2024-01-01'), DATE('2020-01-01'))")

      // Test null handling
      checkSparkAnswerAndOperator("SELECT datediff(NULL, DATE('2009-07-30'))")
      checkSparkAnswerAndOperator("SELECT datediff(DATE('2009-07-30'), NULL)")

      // Test leap year edge cases
      // 1900 was NOT a leap year (divisible by 100 but not 400)
      // 2000 WAS a leap year (divisible by 400)
      // So Feb 27 to Mar 1 spans different number of days:
      // 1900: 2 days (Feb 28, Mar 1)
      // 2000: 3 days (Feb 28, Feb 29, Mar 1)
      checkSparkAnswerAndOperator("SELECT datediff(DATE('1900-03-01'), DATE('1900-02-27'))")
      checkSparkAnswerAndOperator("SELECT datediff(DATE('2000-03-01'), DATE('2000-02-27'))")

      // Additional leap year tests
      // 2004 was a leap year (divisible by 4, not by 100)
      checkSparkAnswerAndOperator("SELECT datediff(DATE('2004-03-01'), DATE('2004-02-28'))")
      // 2100 will NOT be a leap year (divisible by 100 but not 400)
      checkSparkAnswerAndOperator("SELECT datediff(DATE('2100-03-01'), DATE('2100-02-28'))")
    }
  }

  test("date_format with timestamp column") {
    // Filter out formats with embedded quotes that need special handling
    val supportedFormats = CometDateFormat.supportedFormats.keys.toSeq
      .filterNot(_.contains("'"))

    createTimestampTestData().createOrReplaceTempView("tbl")

    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      for (format <- supportedFormats) {
        checkSparkAnswerAndOperator(s"SELECT c0, date_format(c0, '$format') from tbl order by c0")
      }
      // Test ISO format with embedded quotes separately using double-quoted string
      checkSparkAnswerAndOperator(
        "SELECT c0, date_format(c0, \"yyyy-MM-dd'T'HH:mm:ss\") from tbl order by c0")
    }
  }

  test("date_format with specific format strings") {
    // Test specific format strings with explicit timestamp data
    createTimestampTestData().createOrReplaceTempView("tbl")

    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      // Date formats
      checkSparkAnswerAndOperator("SELECT c0, date_format(c0, 'yyyy-MM-dd') from tbl order by c0")
      checkSparkAnswerAndOperator("SELECT c0, date_format(c0, 'yyyy/MM/dd') from tbl order by c0")

      // Time formats
      checkSparkAnswerAndOperator("SELECT c0, date_format(c0, 'HH:mm:ss') from tbl order by c0")
      checkSparkAnswerAndOperator("SELECT c0, date_format(c0, 'HH:mm') from tbl order by c0")

      // Combined formats
      checkSparkAnswerAndOperator(
        "SELECT c0, date_format(c0, 'yyyy-MM-dd HH:mm:ss') from tbl order by c0")

      // Day/month names
      checkSparkAnswerAndOperator("SELECT c0, date_format(c0, 'EEEE') from tbl order by c0")
      checkSparkAnswerAndOperator("SELECT c0, date_format(c0, 'MMMM') from tbl order by c0")

      // 12-hour time
      checkSparkAnswerAndOperator("SELECT c0, date_format(c0, 'hh:mm:ss a') from tbl order by c0")

      // ISO format (use double single-quotes to escape the literal T)
      checkSparkAnswerAndOperator(
        "SELECT c0, date_format(c0, \"yyyy-MM-dd'T'HH:mm:ss\") from tbl order by c0")
    }
  }

  test("date_format with literal timestamp") {
    // Test specific literal timestamp formats
    // Disable constant folding to ensure Comet actually executes the expression
    withSQLConf(
      SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC",
      SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
        "org.apache.spark.sql.catalyst.optimizer.ConstantFolding") {
      checkSparkAnswerAndOperator(
        "SELECT date_format(TIMESTAMP '2024-03-15 14:30:45', 'yyyy-MM-dd')")
      checkSparkAnswerAndOperator(
        "SELECT date_format(TIMESTAMP '2024-03-15 14:30:45', 'yyyy-MM-dd HH:mm:ss')")
      checkSparkAnswerAndOperator(
        "SELECT date_format(TIMESTAMP '2024-03-15 14:30:45', 'HH:mm:ss')")
      checkSparkAnswerAndOperator("SELECT date_format(TIMESTAMP '2024-03-15 14:30:45', 'EEEE')")
      checkSparkAnswerAndOperator(
        "SELECT date_format(TIMESTAMP '2024-03-15 14:30:45', 'hh:mm:ss a')")
    }
  }

  test("date_format with null") {
    withSQLConf(
      SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC",
      SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
        "org.apache.spark.sql.catalyst.optimizer.ConstantFolding") {
      checkSparkAnswerAndOperator("SELECT date_format(CAST(NULL AS TIMESTAMP), 'yyyy-MM-dd')")
    }
  }

  test("date_format unsupported format routes via codegen dispatcher") {
    createTimestampTestData().createOrReplaceTempView("tbl")

    withSQLConf(
      SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC",
      CometConf.COMET_SCALA_UDF_CODEGEN_ENABLED.key -> "true") {
      checkSparkAnswerAndImpl(
        "SELECT c0, date_format(c0, 'yyyy-MM-dd EEEE') from tbl order by c0",
        native = Seq.empty,
        dispatched = Seq("date_format"))
    }
  }

  test("date_format unsupported format falls back when codegen dispatcher disabled") {
    createTimestampTestData().createOrReplaceTempView("tbl")

    withSQLConf(
      SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC",
      CometConf.COMET_SCALA_UDF_CODEGEN_ENABLED.key -> "false") {
      checkSparkAnswerAndFallbackReason(
        "SELECT c0, date_format(c0, 'yyyy-MM-dd EEEE') from tbl order by c0",
        CometConf.COMET_SCALA_UDF_CODEGEN_ENABLED.key)
    }
  }

  test("date_format with non-UTC timezone routes via codegen dispatcher") {
    createTimestampTestData().createOrReplaceTempView("tbl")

    val nonUtcTimezones =
      Seq("America/New_York", "America/Los_Angeles", "Europe/London", "Asia/Tokyo")

    for (tz <- nonUtcTimezones) {
      withSQLConf(
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> tz,
        CometConf.COMET_SCALA_UDF_CODEGEN_ENABLED.key -> "true") {
        checkSparkAnswerAndImpl(
          "SELECT c0, date_format(c0, 'yyyy-MM-dd HH:mm:ss') from tbl order by c0",
          native = Seq.empty,
          dispatched = Seq("date_format"))
      }
    }
  }

  test("date_format with non-UTC timezone falls back when codegen dispatcher disabled") {
    createTimestampTestData().createOrReplaceTempView("tbl")

    val nonUtcTimezones = Seq("America/New_York", "Europe/London")

    for (tz <- nonUtcTimezones) {
      withSQLConf(
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> tz,
        CometConf.COMET_SCALA_UDF_CODEGEN_ENABLED.key -> "false") {
        checkSparkAnswerAndFallbackReason(
          "SELECT c0, date_format(c0, 'yyyy-MM-dd HH:mm:ss') from tbl order by c0",
          CometConf.COMET_SCALA_UDF_CODEGEN_ENABLED.key)
      }
    }
  }

  test("date_format with non-UTC timezone takes native path when allowIncompatible is enabled") {
    createTimestampTestData().createOrReplaceTempView("tbl")

    val nonUtcTimezones = Seq("America/New_York", "Europe/London", "Asia/Tokyo")

    for (tz <- nonUtcTimezones) {
      withSQLConf(
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> tz,
        "spark.comet.expression.DateFormatClass.allowIncompatible" -> "true",
        CometConf.COMET_SCALA_UDF_CODEGEN_ENABLED.key -> "false") {
        // Native to_char results may diverge from Spark for non-UTC timezones (the reason the
        // JVM UDF is the default), so we only check that execution stays inside Comet. ORDER BY
        // is omitted to keep the plan free of AQEShuffleRead.
        val df = sql("SELECT c0, date_format(c0, 'yyyy-MM-dd') from tbl")
        df.collect()
        checkCometOperators(stripAQEPlan(df.queryExecution.executedPlan))
        assertExpressionImpl(df.queryExecution.executedPlan, Seq("date_format"), Seq.empty)
      }
    }
  }

  test("unix_date") {
    val r = new Random(42)
    val schema = StructType(Seq(StructField("c0", DataTypes.DateType, true)))
    val df = FuzzDataGenerator.generateDataFrame(r, spark, schema, 1000, DataGenOptions())
    df.createOrReplaceTempView("tbl")

    // Basic test
    checkSparkAnswerAndOperator("SELECT c0, unix_date(c0) FROM tbl ORDER BY c0")

    // Test with literal dates
    checkSparkAnswerAndOperator(
      "SELECT unix_date(DATE('1970-01-01')), unix_date(DATE('1970-01-02')), unix_date(DATE('2024-01-01'))")

    // Test dates before Unix epoch (should return negative values)
    checkSparkAnswerAndOperator(
      "SELECT unix_date(DATE('1969-12-31')), unix_date(DATE('1960-01-01'))")

    // Test null handling
    checkSparkAnswerAndOperator("SELECT unix_date(NULL)")
  }

  /**
   * Checks that the Comet-evaluated DataFrame produces the same results as the baseline DataFrame
   * evaluated by native Spark JVM, and that Comet native operators are used. This is needed
   * because Days is a PartitionTransformExpression that extends Unevaluable, so
   * checkSparkAnswerAndOperator cannot be used directly.
   */
  private def checkDays(cometDF: DataFrame, baselineDF: DataFrame): Unit = {
    // Ensure the expected answer is evaluated solely by native Spark JVM (Comet off)
    var expected: Array[Row] = Array.empty
    withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
      expected = baselineDF.collect()
    }
    checkAnswer(cometDF, expected.toSeq)
    checkCometOperators(stripAQEPlan(cometDF.queryExecution.executedPlan))
  }

  test("days - date input") {
    val r = new Random(42)
    val dateSchema = StructType(Seq(StructField("d", DataTypes.DateType, true)))
    val dateDF = FuzzDataGenerator.generateDataFrame(r, spark, dateSchema, 1000, DataGenOptions())

    checkDays(
      dateDF.select(col("d"), getColumnFromExpression(Days(UnresolvedAttribute("d")))),
      dateDF.selectExpr("d", "unix_date(d)"))
  }

  test("days - timestamp input") {
    val r = new Random(42)
    val tsSchema = StructType(Seq(StructField("ts", DataTypes.TimestampType, true)))
    val tsDF = FuzzDataGenerator.generateDataFrame(r, spark, tsSchema, 1000, DataGenOptions())

    for (timezone <- Seq("UTC", "America/Los_Angeles", "Asia/Tokyo")) {
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> timezone) {
        checkDays(
          tsDF.select(col("ts"), getColumnFromExpression(Days(UnresolvedAttribute("ts")))),
          tsDF.selectExpr("ts", "cast(floor(unix_micros(ts) / 86400000000D) as int)"))
      }
    }
  }

  test("days - literal edge cases") {
    withSQLConf(
      SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
        "org.apache.spark.sql.catalyst.optimizer.ConstantFolding") {

      val dummyDF = spark.range(1)

      // Pre-epoch (should return negative day numbers)
      checkDays(
        dummyDF.select(
          getColumnFromExpression(
            Days(Literal.create(java.sql.Date.valueOf("1969-12-31"), DataTypes.DateType))),
          getColumnFromExpression(
            Days(Literal.create(java.sql.Date.valueOf("1960-01-01"), DataTypes.DateType)))),
        dummyDF.selectExpr("unix_date(DATE('1969-12-31'))", "unix_date(DATE('1960-01-01'))"))

      // Epoch and post-epoch
      checkDays(
        dummyDF.select(
          getColumnFromExpression(
            Days(Literal.create(java.sql.Date.valueOf("1970-01-01"), DataTypes.DateType))),
          getColumnFromExpression(
            Days(Literal.create(java.sql.Date.valueOf("1970-01-02"), DataTypes.DateType))),
          getColumnFromExpression(
            Days(Literal.create(java.sql.Date.valueOf("2024-01-01"), DataTypes.DateType)))),
        dummyDF.selectExpr(
          "unix_date(DATE('1970-01-01'))",
          "unix_date(DATE('1970-01-02'))",
          "unix_date(DATE('2024-01-01'))"))

      // Timestamp literals
      checkDays(
        dummyDF.select(
          getColumnFromExpression(Days(Literal
            .create(java.sql.Timestamp.valueOf("1970-01-01 00:00:00"), DataTypes.TimestampType))),
          getColumnFromExpression(
            Days(
              Literal.create(
                java.sql.Timestamp.valueOf("2024-06-15 10:30:00"),
                DataTypes.TimestampType)))),
        dummyDF.selectExpr(
          "cast(floor(unix_micros(TIMESTAMP('1970-01-01 00:00:00')) / 86400000000D) as int)",
          "cast(floor(unix_micros(TIMESTAMP('2024-06-15 10:30:00')) / 86400000000D) as int)"))

      // One microsecond before the epoch. Days are counted in UTC and floored, so this is day -1
      // even though it is already 1970-01-01 in Asia/Tokyo.
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "Asia/Tokyo") {
        checkDays(
          dummyDF.select(getColumnFromExpression(Days(Literal(-1L, DataTypes.TimestampType)))),
          dummyDF.selectExpr("-1"))
      }

      // Null handling
      checkDays(
        dummyDF.select(getColumnFromExpression(Days(Literal.create(null, DataTypes.DateType)))),
        dummyDF.selectExpr("unix_date(cast(NULL as date))"))
    }
  }

  /**
   * Checks that the Comet-evaluated DataFrame produces the same results as the baseline DataFrame
   * evaluated by native Spark JVM, and that Comet native operators are used. This is needed
   * because Hours is a PartitionTransformExpression that extends Unevaluable.
   */
  private def checkHours(cometDF: DataFrame, baselineDF: DataFrame): Unit = {
    // Ensure the expected answer is evaluated solely by native Spark JVM (Comet off)
    var expected: Array[Row] = Array.empty
    withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
      expected = baselineDF.collect()
    }
    checkAnswer(cometDF, expected.toSeq)
    checkCometOperators(stripAQEPlan(cometDF.queryExecution.executedPlan))
  }

  test("hours - timestamp input") {
    val r = new Random(42)
    val tsSchema = StructType(Seq(StructField("ts", DataTypes.TimestampType, true)))
    val tsDF = FuzzDataGenerator.generateDataFrame(r, spark, tsSchema, 1000, DataGenOptions())

    for (timezone <- Seq("UTC", "America/Los_Angeles", "Asia/Tokyo")) {
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> timezone) {
        checkHours(
          tsDF.select(col("ts"), getColumnFromExpression(Hours(UnresolvedAttribute("ts")))),
          tsDF.selectExpr("ts", "cast(floor(unix_micros(ts) / 3600000000D) as int)"))
      }
    }
  }

  test("hours - timestamp_ntz input") {
    val r = new Random(42)
    val ntzSchema = StructType(Seq(StructField("ts", DataTypes.TimestampNTZType, true)))
    val ntzDF = FuzzDataGenerator.generateDataFrame(r, spark, ntzSchema, 1000, DataGenOptions())

    // Baseline matches micros / hour.
    val _spark = spark
    import _spark.implicits._
    val expectedDF = ntzDF
      .map { row =>
        val ts = row.getAs[java.time.LocalDateTime]("ts")
        val hoursCol: java.lang.Integer =
          if (ts == null) null
          else
            Integer.valueOf(
              Math.floorDiv(DateTimeUtils.localDateTimeToMicros(ts), 3600000000L).toInt)
        (ts, hoursCol)
      }
      .toDF("ts", "hours")

    checkHours(
      ntzDF.select(col("ts"), getColumnFromExpression(Hours(UnresolvedAttribute("ts")))),
      expectedDF)
  }

  test("cast TimestampNTZ to Timestamp - DST edge cases") {
    val data = Seq(
      Row(java.time.LocalDateTime.parse("2024-03-31T01:30:00")), // Spring forward (Europe/London)
      Row(java.time.LocalDateTime.parse("2024-10-27T01:30:00")) // Fall back (Europe/London)
    )
    val schema = StructType(Seq(StructField("ts_ntz", DataTypes.TimestampNTZType, true)))
    spark
      .createDataFrame(spark.sparkContext.parallelize(data), schema)
      .createOrReplaceTempView("dst_tbl")

    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "Europe/London") {
      checkSparkAnswerAndOperator(
        "SELECT ts_ntz, CAST(ts_ntz AS TIMESTAMP) FROM dst_tbl ORDER BY ts_ntz")
    }
  }
}
