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
import java.nio.charset.StandardCharsets

import scala.collection.mutable.ListBuffer
import scala.jdk.CollectionConverters._
import scala.util.Random

import org.apache.hadoop.fs.Path
import org.apache.spark.{SPARK_VERSION, SparkConf}
import org.apache.spark.sql.{CometTestBase, DataFrame, Row, SaveMode}
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, Cast, EvalMode, Literal}
import org.apache.spark.sql.catalyst.parser.ParseException
import org.apache.spark.sql.comet.{CometCollectLimitExec, CometGlobalLimitExec, CometLocalLimitExec, CometProjectExec}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.functions.{col, monotonically_increasing_id}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, BinaryType, BooleanType, ByteType, DataType, DataTypes, DateType, DecimalType, DoubleType, FloatType, IntegerType, LongType, MapType, NumericType, ShortType, StringType, StructField, StructType, TimestampNTZType, TimestampType}

import org.apache.comet.expressions.{CometCast, CometEvalMode}
import org.apache.comet.rules.CometScanTypeChecker
import org.apache.comet.serde.{Compatible, Incompatible, QueryPlanSerde, SparkFixes, SupportLevel, Unsupported}

/**
 * Spark-parity coverage for Comet's **native** `Cast` implementation, and for the
 * `CometCast.isSupported` matrix that decides which casts reach it.
 *
 * Scope: for every `(from, to)` type pair that `CometCast` reports as `Compatible` or
 * `Incompatible`, run the cast against Spark as the oracle and assert both that the results match
 * and — via `checkSparkAnswerAndOperator` — that the native kernel actually executed. Support
 * decisions themselves (`Compatible` / `Incompatible` / `Unsupported`, and the reason strings)
 * are asserted directly against `CometCast.isSupported`.
 *
 * Out of scope: the JVM codegen dispatch path. `CometCast` mixes in `CodegenDispatchFallback`, so
 * a cast that `isSupported` rejects still runs inside the Comet operator by way of the
 * Arrow-direct codegen dispatcher, evaluating Spark's own `Cast` against Arrow vectors. That path
 * is covered by `CometCodegenSuite` and friends. Where this suite touches it at all, it does so
 * only to pin that an `Unsupported` cast keeps the enclosing operator native rather than falling
 * back to Spark; it does not attempt to cover dispatch semantics.
 *
 * Because of that split, a cast marked `Unsupported` here is not untested overall — it is tested
 * through the dispatcher instead. Adding a native cast implementation therefore means moving a
 * pair out of the `Unsupported` assertions and into the parity matrix below.
 */
class CometNativeCastSuite
    extends CometTestBase
    with AdaptiveSparkPlanHelper
    with CometCodegenAssertions {

  import testImplicits._

  test("LIMIT skips a failing conditional literal cast and retains Comet projection") {
    withTempPath { path =>
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        spark
          .range(5)
          .selectExpr("id", "CAST(id AS STRING) AS value")
          .coalesce(1)
          .write
          .parquet(path.getCanonicalPath)
      }
      withSQLConf(
        SQLConf.ANSI_ENABLED.key -> "true",
        CometConf.COMET_SCALA_UDF_CODEGEN_ENABLED.key -> "true",
        CometConf.COMET_BATCH_SIZE.key -> "8192") {
        withParquetTable(path.getCanonicalPath, "cast_branch_rows") {
          // Both rows share a batch. The native projection must receive only row 0: masking
          // the cast by its IF condition alone would still evaluate the failing row 1.
          val cast = "CAST(IF(id = 1, 'bad', value) AS INT)"
          val masked = s"SELECT $cast AS parsed FROM cast_branch_rows LIMIT 1"
          // ConstantFolding must leave the throwing literal cast inside the conditional.
          val badCasts = sql(masked).queryExecution.optimizedPlan
            .flatMap(_.expressions)
            .flatMap(_.collect {
              case c: Cast
                  if c.child.isInstanceOf[Literal] &&
                    Option(c.child.asInstanceOf[Literal].value).exists(_.toString == "bad") =>
                c
            })
          assert(badCasts.nonEmpty)
          val (_, plan) = checkSparkAnswerAndOperator(
            sql(masked),
            includeClasses = Seq(classOf[CometProjectExec]))
          assert(new ExtendedExplainInfo().getCodegenDispatchExpressions(plan).contains("cast"))
          checkSparkError(
            sql(s"SELECT $cast FROM cast_branch_rows LIMIT 2"),
            "CAST_INVALID_INPUT")

          // CollectLimit evaluates the prefix before dropping OFFSET rows. Moving an offset
          // below the projection would incorrectly hide this error in the skipped first row.
          checkSparkError(
            sql(
              "SELECT CAST(IF(id = 0, 'bad', value) AS INT) " +
                "FROM cast_branch_rows LIMIT 1 OFFSET 1"),
            "CAST_INVALID_INPUT")

          withSQLConf(CometConf.COMET_BATCH_SIZE.key -> "2") {
            // The cap is cumulative across batches: emit [0, 1], then slice [2, 3] to [2].
            val acrossBatches = "SELECT CAST(IF(id = 3, 'bad', value) AS INT) " +
              "FROM cast_branch_rows"
            checkSparkAnswerAndOperator(
              sql(s"$acrossBatches LIMIT 3"),
              includeClasses = Seq(classOf[CometProjectExec]))
            checkSparkError(sql(s"$acrossBatches LIMIT 4"), "CAST_INVALID_INPUT")
          }
        }
      }
    }
  }

  test("non-collect LIMIT preserves projection input caps with AQE") {
    // Spark 3.5 puts no LocalLimit below the shuffle for LIMIT with OFFSET, so Spark itself
    // evaluates the projection on every row.
    assume(
      CometSparkSessionExtensions.isSpark40Plus,
      "Spark 3.5 plans LIMIT with OFFSET without a LocalLimit")
    withTempPath { path =>
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        spark
          .range(5)
          .selectExpr("id", "CAST(id AS STRING) AS value")
          .coalesce(1)
          .write
          .parquet(path.getCanonicalPath)
      }
      for (aqe <- Seq("false", "true")) {
        withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe,
          SQLConf.ANSI_ENABLED.key -> "true",
          CometConf.COMET_SCALA_UDF_CODEGEN_ENABLED.key -> "true",
          CometConf.COMET_BATCH_SIZE.key -> "8192") {
          withParquetTable(path.getCanonicalPath, "non_collect_cast_rows") {
            val (_, plan) = checkSparkAnswerAndOperator(
              sql("""SELECT parsed FROM (
                  |  SELECT CAST(IF(id = 3, 'bad', value) AS INT) AS parsed
                  |  FROM non_collect_cast_rows LIMIT 2 OFFSET 1
                  |) q WHERE parsed >= 0""".stripMargin),
              includeClasses = Seq(classOf[CometLocalLimitExec], classOf[CometProjectExec]))
            // AQE can remove the global limit after the shuffle materializes enough rows.
            if (aqe == "false") {
              assert(collect(plan) { case p: CometGlobalLimitExec => p }.nonEmpty)
            }
            val project = collect(plan) { case p: CometProjectExec => p }.find {
              _.child.isInstanceOf[CometLocalLimitExec]
            }.get
            assert(project.child.asInstanceOf[CometLocalLimitExec].limit == 3)
          }
        }
      }
    }
  }

  test("non-collect LIMIT caps projection input in each partition") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.ANSI_ENABLED.key -> "true",
      CometConf.COMET_SCALA_UDF_CODEGEN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_RANGE_ENABLED.key -> "true") {
      withTempView("non_collect_partition_rows") {
        spark.range(0, 4, 1, 2).createOrReplaceTempView("non_collect_partition_rows")
        val (_, plan) = checkSparkAnswerAndOperator(
          sql("""SELECT parsed FROM (
              |  SELECT CAST(IF(id % 2 = 1, 'bad', '0') AS INT) AS parsed
              |  FROM non_collect_partition_rows LIMIT 1
              |) q WHERE parsed >= 0""".stripMargin),
          includeClasses = Seq(
            classOf[CometLocalLimitExec],
            classOf[CometGlobalLimitExec],
            classOf[CometProjectExec]))
        val localLimit = collect(plan) {
          case p: CometLocalLimitExec if p.child.isInstanceOf[CometProjectExec] => p
        }.head
        // Each partition starts with a valid row, followed by an invalid one.
        val rowsPerPartition = localLimit
          .executeColumnar()
          .mapPartitions(batches => Iterator(batches.map(_.numRows()).sum))
          .collect()
        assert(rowsPerPartition.toSeq == Seq(1, 1))
      }
    }
  }

  test("LIMIT caps each partition before a failing conditional literal cast") {
    withSQLConf(
      SQLConf.ANSI_ENABLED.key -> "true",
      CometConf.COMET_SCALA_UDF_CODEGEN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_RANGE_ENABLED.key -> "true") {
      withTempView("cast_partition_rows") {
        spark.range(0, 4, 1, 2).createOrReplaceTempView("cast_partition_rows")
        val (_, plan) = checkSparkAnswerAndOperator(
          sql(
            "SELECT CAST(IF(id % 2 = 1, 'bad', '0') AS INT) " +
              "FROM cast_partition_rows LIMIT 1"),
          includeClasses = Seq(classOf[CometProjectExec]))
        val limit = collect(plan) { case p: CometCollectLimitExec => p }.head
        assert(limit.child.executeColumnar().getNumPartitions == 2)
        // executeCollect may stop after the first partition. The columnar path reads both
        // partitions before the final limit, so each must cap its input before its bad row.
        val rowsPerPartition = limit
          .executeColumnar()
          .mapPartitions(batches => Iterator.single(batches.map(_.numRows()).sum))
          .collect()
        assert(rowsPerPartition.toSeq == Seq(1))
      }
    }
  }

  test("successful and non-ANSI literal casts fold and retain Comet projection") {
    withParquetTable(Seq(Tuple1(0), Tuple1(1)), "cast_branch_controls") {
      for (ansi <- Seq("true", "false")) {
        withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
          // Serialize directly so Spark's ConstantFolding cannot hide Comet's folding path.
          val folded = QueryPlanSerde.exprToProto(Cast(Literal("1"), IntegerType), Seq.empty)
          assert(folded.exists(expr => expr.hasLiteral && expr.getLiteral.getIntVal == 1))
          val query = "SELECT CAST(IF(_1 = 1, '1', CAST(_1 AS STRING)) AS INT) " +
            "FROM cast_branch_controls"
          checkSparkAnswerAndOperator(sql(query))
        }
      }
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
        val folded = QueryPlanSerde.exprToProto(Cast(Literal("bad"), IntegerType), Seq.empty)
        assert(folded.exists(expr => expr.hasLiteral && expr.getLiteral.getIsNull))
        val query = "SELECT CAST(IF(_1 = 1, 'bad', CAST(_1 AS STRING)) AS INT) " +
          "FROM cast_branch_controls"
        checkSparkAnswerAndOperator(sql(query))
      }
    }
  }

  // Casts in this suite predominantly test non-ANSI semantics (silent overflow/null on
  // invalid input); tests that target ANSI behavior opt in explicitly via withSQLConf.
  override protected def sparkConf: SparkConf =
    super.sparkConf.set(SQLConf.ANSI_ENABLED.key, "false")

  /** Create a data generator using a fixed seed so that tests are reproducible */
  private val gen = DataGenerator.DEFAULT

  /** Number of random data items to generate in each test */
  private val dataSize = 10000

  // we should eventually add more whitespace chars here as documented in
  // https://docs.oracle.com/javase/8/docs/api/java/lang/Character.html#isWhitespace-char-
  // but this is likely a reasonable starting point for now
  private val whitespaceChars = " \t\r\n"

  /**
   * We use these characters to construct strings that potentially represent valid numbers such as
   * `-12.34d` or `4e7`. Invalid numeric strings will also be generated, such as `+e.-d`.
   */
  private val numericPattern = "0123456789deEf+-." + whitespaceChars

  private val datePattern = "0123456789/" + whitespaceChars

  private val timestampPattern = "0123456789/:T-.+Z" + whitespaceChars

  lazy val usingParquetExecWithIncompatTypes: Boolean =
    hasUnsignedSmallIntSafetyCheck(conf)

  // Timezone list to check temporal type casts
  private val representativeTimezones = Seq(
    // UTC
    "UTC",
    // North America
    "America/New_York",
    "America/Chicago",
    "America/Denver",
    "America/Los_Angeles",
    "America/Sao_Paulo", // South America, UTC-3 (no DST in winter)
    // Europe
    "Europe/London",
    "Europe/Paris",
    "Europe/Berlin",
    // Africa
    "Africa/Cairo", // UTC+2, no DST
    "Africa/Johannesburg", // UTC+2, no DST
    // Middle East
    "Asia/Dubai", // UTC+4, no DST
    // Asia/Tehran omitted: IANA tzdata for 1977-1979 Iran has been revised multiple times
    // (UTC+4 vs UTC+3:30 as standard for parts of that period), causing JDK and chrono-tz
    // to disagree on historical dates. Use Asia/Dubai for UTC+4 coverage.
    // Asia
    "Asia/Tokyo",
    "Asia/Shanghai",
    // Asia/Singapore omitted: changed UTC+7:30 -> UTC+8 in 1982; test dates go back to 1970
    // and JDK tzdata versions may disagree with chrono-tz on the historical offset.
    "Asia/Kolkata", // UTC+5:30 (half-hour offset)
    "Asia/Kathmandu", // UTC+5:45 (quarter-hour offset)
    // Oceania
    "Australia/Sydney",
    "Pacific/Auckland",
    "Pacific/Chatham" // UTC+12:45 (quarter-hour offset)
  )

  test("all valid cast combinations covered") {
    val names = testNames

    def assertTestsExist(fromTypes: Seq[DataType], toTypes: Seq[DataType]): Unit = {
      for (fromType <- fromTypes) {
        for (toType <- toTypes) {
          val expectedTestName = s"cast $fromType to $toType"
          val testExists = names.contains(expectedTestName)
          if (Cast.canCast(fromType, toType)) {
            if (fromType == toType) {
              if (testExists) {
                fail(s"Found redundant test for no-op cast: $expectedTestName")
              }
            } else if (!testExists) {
              fail(s"Missing test: $expectedTestName")
            } else {
              val testIgnored =
                tags.get(expectedTestName).exists(s => s.contains("org.scalatest.Ignore"))
              CometCast.isSupported(fromType, toType, None, CometEvalMode.LEGACY) match {
                case Compatible(_, _) =>
                  if (testIgnored) {
                    fail(
                      s"Cast from $fromType to $toType is reported as compatible " +
                        "with Spark but the test is ignored")
                  }
                case _ =>
                  if (!testIgnored) {
                    fail(
                      s"We claim that cast from $fromType to $toType is not compatible " +
                        "with Spark but the test is not ignored")
                  }
              }
            }
          } else if (testExists) {
            fail(s"Found test for cast that Spark does not support: $expectedTestName")
          }
        }
      }
    }

    assertTestsExist(CometCast.supportedTypes, CometCast.supportedTypes)
  }

  // CAST from BooleanType

  test("cast BooleanType to ByteType") {
    castTest(generateBools(), DataTypes.ByteType)
  }

  test("cast BooleanType to ShortType") {
    castTest(generateBools(), DataTypes.ShortType)
  }

  test("cast BooleanType to IntegerType") {
    castTest(generateBools(), DataTypes.IntegerType)
  }

  test("cast BooleanType to LongType") {
    castTest(generateBools(), DataTypes.LongType)
  }

  test("cast BooleanType to FloatType") {
    castTest(generateBools(), DataTypes.FloatType)
  }

  test("cast BooleanType to DoubleType") {
    castTest(generateBools(), DataTypes.DoubleType)
  }

  // Boolean -> Decimal has no native path and is routed through the JVM codegen dispatcher, so
  // `CometCast.isSupported` reports it as unsupported and the matrix-consistency test above
  // requires this one to be ignored. The test would actually pass if un-ignored; the suite
  // predates codegen dispatch and cannot yet express "runs in Comet without a native kernel".
  // https://github.com/apache/datafusion-comet/issues/5186 tracks teaching the suite that
  // distinction, at which point this test can be re-enabled. Execution coverage in the meantime,
  // including the ANSI overflow edge cases, lives in
  // `sql-tests/expressions/cast/cast_boolean_to_decimal{,_ansi}.sql`.
  ignore("cast BooleanType to DecimalType(10,2)") {
    castTest(generateBools(), DataTypes.createDecimalType(10, 2))
  }

  test("cast BooleanType to DecimalType is not supported natively") {
    Seq(
      DataTypes.createDecimalType(10, 2),
      DataTypes.createDecimalType(14, 4),
      DataTypes.createDecimalType(30, 0)).foreach { toType =>
      assert(
        CometCast.isSupported(BooleanType, toType, None, CometEvalMode.LEGACY) ==
          Unsupported(Some(s"Cast from $BooleanType to $toType is not supported")))
    }
  }

  test("cast BooleanType to DecimalType(14,4)") {
    castTest(generateBools(), DataTypes.createDecimalType(14, 4))
  }

  test("cast BooleanType to DecimalType(30,0)") {
    castTest(generateBools(), DataTypes.createDecimalType(30, 0))
  }

  test("cast BooleanType to StringType") {
    castTest(generateBools(), DataTypes.StringType)
  }

  test("cast BooleanType to TimestampType") {
    // Spark does not support ANSI or Try mode for Boolean to Timestamp casts
    castTest(generateBools(), DataTypes.TimestampType, testAnsi = false, testTry = false)
  }

  // CAST from ByteType

  test("cast ByteType to BooleanType") {
    castTest(
      generateBytes(),
      DataTypes.BooleanType,
      hasIncompatibleType = usingParquetExecWithIncompatTypes)
  }

  test("cast ByteType to ShortType") {
    castTest(
      generateBytes(),
      DataTypes.ShortType,
      hasIncompatibleType = usingParquetExecWithIncompatTypes)
  }

  test("cast ByteType to IntegerType") {
    castTest(
      generateBytes(),
      DataTypes.IntegerType,
      hasIncompatibleType = usingParquetExecWithIncompatTypes)
  }

  test("cast ByteType to LongType") {
    castTest(
      generateBytes(),
      DataTypes.LongType,
      hasIncompatibleType = usingParquetExecWithIncompatTypes)
  }

  test("cast ByteType to FloatType") {
    castTest(
      generateBytes(),
      DataTypes.FloatType,
      hasIncompatibleType = usingParquetExecWithIncompatTypes)
  }

  test("cast ByteType to DoubleType") {
    castTest(
      generateBytes(),
      DataTypes.DoubleType,
      hasIncompatibleType = usingParquetExecWithIncompatTypes)
  }

  test("cast ByteType to DecimalType(10,2)") {
    castTest(
      generateBytes(),
      DataTypes.createDecimalType(10, 2),
      hasIncompatibleType = usingParquetExecWithIncompatTypes)
  }

  test("cast ByteType to StringType") {
    castTest(
      generateBytes(),
      DataTypes.StringType,
      hasIncompatibleType = usingParquetExecWithIncompatTypes)
  }

  test("cast ByteType to BinaryType") {
    //    Spark does not support ANSI or Try mode
    castTest(
      generateBytes(),
      DataTypes.BinaryType,
      hasIncompatibleType = usingParquetExecWithIncompatTypes,
      testAnsi = false,
      testTry = false)
  }

  test("cast ByteType to TimestampType") {
    representativeTimezones.foreach { tz =>
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> tz) {
        castTest(
          generateBytes(),
          DataTypes.TimestampType,
          hasIncompatibleType = usingParquetExecWithIncompatTypes)
      }
    }
  }

  // CAST from ShortType

  test("cast ShortType to BooleanType") {
    castTest(
      generateShorts(),
      DataTypes.BooleanType,
      hasIncompatibleType = usingParquetExecWithIncompatTypes)
  }

  test("cast ShortType to ByteType") {
    // https://github.com/apache/datafusion-comet/issues/311
    castTest(
      generateShorts(),
      DataTypes.ByteType,
      hasIncompatibleType = usingParquetExecWithIncompatTypes)
  }

  test("cast ShortType to IntegerType") {
    castTest(
      generateShorts(),
      DataTypes.IntegerType,
      hasIncompatibleType = usingParquetExecWithIncompatTypes)
  }

  test("cast ShortType to LongType") {
    castTest(
      generateShorts(),
      DataTypes.LongType,
      hasIncompatibleType = usingParquetExecWithIncompatTypes)
  }

  test("cast ShortType to FloatType") {
    castTest(
      generateShorts(),
      DataTypes.FloatType,
      hasIncompatibleType = usingParquetExecWithIncompatTypes)
  }

  test("cast ShortType to DoubleType") {
    castTest(
      generateShorts(),
      DataTypes.DoubleType,
      hasIncompatibleType = usingParquetExecWithIncompatTypes)
  }

  test("cast ShortType to DecimalType(10,2)") {
    castTest(
      generateShorts(),
      DataTypes.createDecimalType(10, 2),
      hasIncompatibleType = usingParquetExecWithIncompatTypes)
  }

  test("cast ShortType to StringType") {
    castTest(
      generateShorts(),
      DataTypes.StringType,
      hasIncompatibleType = usingParquetExecWithIncompatTypes)
  }

  test("cast ShortType to BinaryType") {
//    Spark does not support ANSI or Try mode
    castTest(
      generateShorts(),
      DataTypes.BinaryType,
      hasIncompatibleType = usingParquetExecWithIncompatTypes,
      testAnsi = false,
      testTry = false)
  }

  test("cast ShortType to TimestampType") {
    representativeTimezones.foreach { tz =>
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> tz) {
        castTest(
          generateShorts(),
          DataTypes.TimestampType,
          hasIncompatibleType = usingParquetExecWithIncompatTypes)
      }
    }
  }

  // CAST from integer

  test("cast IntegerType to BooleanType") {
    castTest(generateInts(), DataTypes.BooleanType)
  }

  test("cast IntegerType to ByteType") {
    // https://github.com/apache/datafusion-comet/issues/311
    castTest(generateInts(), DataTypes.ByteType)
  }

  test("cast IntegerType to ShortType") {
    // https://github.com/apache/datafusion-comet/issues/311
    castTest(generateInts(), DataTypes.ShortType)
  }

  test("cast IntegerType to LongType") {
    castTest(generateInts(), DataTypes.LongType)
  }

  test("cast IntegerType to FloatType") {
    castTest(generateInts(), DataTypes.FloatType)
  }

  test("cast IntegerType to DoubleType") {
    castTest(generateInts(), DataTypes.DoubleType)
  }

  test("cast IntegerType to DecimalType(10,2)") {
    castTest(generateInts(), DataTypes.createDecimalType(10, 2))
  }

  test("cast IntegerType to DecimalType(10,2) overflow check") {
    val intToDecimal10OverflowValues =
      Seq(Int.MinValue, -100000000, -100000001, 100000000, 100000001, Int.MaxValue).toDF("a")
    castTest(intToDecimal10OverflowValues, DataTypes.createDecimalType(10, 2))
  }

  test("cast IntegerType to DecimalType check arbitrary scale and precision") {
    Seq(DecimalType.MAX_PRECISION, DecimalType.MAX_SCALE, 0, 10, 15)
      .combinations(2)
      .map({ c =>
        castTest(generateInts(), DataTypes.createDecimalType(c.head, c.last))
      })
  }

  test("cast IntegerType to StringType") {
    castTest(generateInts(), DataTypes.StringType)
  }

  test("cast IntegerType to BinaryType") {
    //    Spark does not support ANSI or Try mode
    castTest(generateInts(), DataTypes.BinaryType, testAnsi = false, testTry = false)
  }

  test("cast IntegerType to TimestampType") {
    representativeTimezones.foreach { tz =>
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> tz) {
        castTest(generateInts(), DataTypes.TimestampType)
      }
    }
  }

  // CAST from LongType

  test("cast LongType to BooleanType") {
    castTest(generateLongs(), DataTypes.BooleanType)
  }

  test("cast LongType to ByteType") {
    // https://github.com/apache/datafusion-comet/issues/311
    castTest(generateLongs(), DataTypes.ByteType)
  }

  test("cast LongType to ShortType") {
    // https://github.com/apache/datafusion-comet/issues/311
    castTest(generateLongs(), DataTypes.ShortType)
  }

  test("cast LongType to IntegerType") {
    // https://github.com/apache/datafusion-comet/issues/311
    castTest(generateLongs(), DataTypes.IntegerType)
  }

  test("cast LongType to FloatType") {
    castTest(generateLongs(), DataTypes.FloatType)
  }

  test("cast LongType to DoubleType") {
    castTest(generateLongs(), DataTypes.DoubleType)
  }

  test("cast LongType to DecimalType(10,2)") {
    castTest(generateLongs(), DataTypes.createDecimalType(10, 2))
  }

  test("cast LongType to StringType") {
    castTest(generateLongs(), DataTypes.StringType)
  }

  test("cast LongType to BinaryType") {
    //    Spark does not support ANSI or Try mode
    castTest(generateLongs(), DataTypes.BinaryType, testAnsi = false, testTry = false)
  }

  test("cast LongType to TimestampType") {
    // Cast back to long avoids java.sql.Timestamp overflow during collect() for extreme values
    representativeTimezones.foreach { tz =>
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> tz) {
        withTable("t1") {
          generateLongs().write.saveAsTable("t1")
          val df = spark.sql("select a, cast(cast(a as timestamp) as long) from t1")
          checkSparkAnswerAndOperator(df)
        }
      }
    }
  }

  // CAST from FloatType

  test("cast FloatType to BooleanType") {
    castTest(generateFloats(), DataTypes.BooleanType)
  }

  test("cast FloatType to ByteType") {
    castTest(generateFloats(), DataTypes.ByteType)
  }

  test("cast FloatType to ShortType") {
    castTest(generateFloats(), DataTypes.ShortType)
  }

  test("cast FloatType to IntegerType") {
    castTest(generateFloats(), DataTypes.IntegerType)
  }

  test("cast FloatType to LongType") {
    castTest(generateFloats(), DataTypes.LongType)
  }

  // Boundary values of the ANSI casts from floating point to integral types
  // (https://github.com/apache/datafusion-comet/issues/5673). Spark accepts a value when
  // `floor(x) <= MaxValue && ceil(x) >= MinValue` holds in double precision and then truncates it
  // towards zero with saturation, so the exactly representable bounds are valid inputs and, since
  // Long.MaxValue.toDouble == 2^63, so is ±2^63 for BIGINT. Casts to TINYINT and SMALLINT first
  // apply the INT range check and then require the truncated INT to fit the narrower type.
  //
  // Values that must overflow are cast one at a time so that each of them is checked in both
  // engines. Comet renders the offending value in the error message with Rust's `{:e}` format,
  // which only agrees with Java's Double.toString/Float.toString for large values with several
  // significant digits, so the overflowing values are chosen from that range; the exact bounds of
  // the narrower targets (such as 128.0 for TINYINT or 2^31 as a FLOAT for INT) are covered by the
  // native unit tests in numeric.rs.

  test("cast FloatType to IntegerType - ANSI boundary values") {
    // 2147483520.0f is the largest float below 2^31 (Int.MaxValue.toFloat rounds up to 2^31)
    castTest(
      withNulls(Seq(2147483520.0f, Int.MinValue.toFloat, -2147483520.0f)).toDF("a"),
      DataTypes.IntegerType,
      useDataFrameDiff = true)
    Seq(2.5e9f, -2.5e9f, Float.NaN).foreach { v =>
      castTest(
        Seq(v).toDF("a"),
        DataTypes.IntegerType,
        expectAnsiFailure = true,
        useDataFrameDiff = true)
    }
  }

  test("cast FloatType to LongType - ANSI boundary values") {
    castTest(
      withNulls(Seq(Math.nextDown(Long.MaxValue.toFloat), Long.MinValue.toFloat)).toDF("a"),
      DataTypes.LongType,
      useDataFrameDiff = true)
    // Long.MaxValue.toFloat == 2^63 is accepted by Spark and saturates to Long.MaxValue.
    // TODO: try_cast is not compared for this value because the native TRY path goes through
    // Arrow's cast, which returns NULL for 2^63 where Spark returns Long.MaxValue
    castTest(
      withNulls(Seq(Long.MaxValue.toFloat)).toDF("a"),
      DataTypes.LongType,
      testTry = false,
      useDataFrameDiff = true)
    Seq(
      Math.nextUp(Long.MaxValue.toFloat),
      Math.nextDown(Long.MinValue.toFloat),
      1.5e19f,
      -1.5e19f,
      Float.NaN).foreach { v =>
      castTest(
        Seq(v).toDF("a"),
        DataTypes.LongType,
        expectAnsiFailure = true,
        useDataFrameDiff = true)
    }
  }

  test("cast FloatType to ShortType - ANSI boundary values") {
    castTest(
      withNulls(Seq(Short.MaxValue.toFloat, Short.MinValue.toFloat, 32767.9f, -32768.9f))
        .toDF("a"),
      DataTypes.ShortType,
      useDataFrameDiff = true)
    // 1.5e7 passes the INT range check but does not fit a SMALLINT; 2.5e9 fails the INT check
    Seq(1.5e7f, -1.5e7f, 2.5e9f, -2.5e9f, Float.NaN).foreach { v =>
      castTest(
        Seq(v).toDF("a"),
        DataTypes.ShortType,
        expectAnsiFailure = true,
        useDataFrameDiff = true)
    }
  }

  test("cast FloatType to ByteType - ANSI boundary values") {
    castTest(
      withNulls(Seq(Byte.MaxValue.toFloat, Byte.MinValue.toFloat, 127.9f, -128.9f)).toDF("a"),
      DataTypes.ByteType,
      useDataFrameDiff = true)
    // 1.5e7 passes the INT range check but does not fit a TINYINT; 2.5e9 fails the INT check
    Seq(1.5e7f, -1.5e7f, 2.5e9f, -2.5e9f, Float.NaN).foreach { v =>
      castTest(
        Seq(v).toDF("a"),
        DataTypes.ByteType,
        expectAnsiFailure = true,
        useDataFrameDiff = true)
    }
  }

  test("cast FloatType to DoubleType") {
    castTest(generateFloats(), DataTypes.DoubleType)
  }

  test("cast FloatType to DecimalType(10,2)") {
    castTest(generateFloats(), DataTypes.createDecimalType(10, 2))
  }

  // Values whose shortest decimal form sits exactly on a rounding tie while the binary
  // value is just below it, so rounding the binary value disagrees with Spark's
  // Double.toString-based rounding (https://github.com/apache/datafusion-comet/issues/1371)
  private val decimalRoundingEdgeCases =
    Seq(0.5153125d, -0.5153125d, 0.5203125d, 1.005d, -1.005d, 99.995d, -99.995d, 0.999995d)

  private def castRoundingEdgeCasesTest(input: DataFrame): Unit = {
    Seq(
      DataTypes.createDecimalType(10, 2),
      DataTypes.createDecimalType(8, 6),
      DataTypes.createDecimalType(4, 2)).foreach { toType =>
      castTest(input, toType)
    }
  }

  test("cast FloatType to DecimalType - rounding edge cases") {
    castRoundingEdgeCasesTest(withNulls(decimalRoundingEdgeCases.map(_.toFloat)).toDF("a"))
  }

  test("cast FloatType to StringType") {
    // https://github.com/apache/datafusion-comet/issues/312
    val r = new Random(0)
    val values = Seq(
      Float.MaxValue,
      Float.MinValue,
      Float.NaN,
      Float.PositiveInfinity,
      Float.NegativeInfinity,
      1.0f,
      -1.0f,
      Short.MinValue.toFloat,
      Short.MaxValue.toFloat,
      -0.0f,
      0.0f) ++
      Range(0, dataSize).map(_ => r.nextFloat())
    castTest(withNulls(values).toDF("a"), DataTypes.StringType)
  }

  test("cast FloatType to TimestampType") {
    representativeTimezones.foreach { tz =>
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> tz) {
        // Use useDFDiff to avoid collect() which fails on extreme timestamp values
        castTest(generateFloats(), DataTypes.TimestampType, useDataFrameDiff = true)
      }
    }
  }

  // CAST from DoubleType

  test("cast DoubleType to BooleanType") {
    castTest(generateDoubles(), DataTypes.BooleanType)
  }

  test("cast DoubleType to ByteType") {
    castTest(generateDoubles(), DataTypes.ByteType)
  }

  test("cast DoubleType to ShortType") {
    castTest(generateDoubles(), DataTypes.ShortType)
  }

  test("cast DoubleType to IntegerType") {
    castTest(generateDoubles(), DataTypes.IntegerType)
  }

  test("cast DoubleType to LongType") {
    castTest(generateDoubles(), DataTypes.LongType)
  }

  test("cast DoubleType to IntegerType - ANSI boundary values") {
    castTest(
      withNulls(Seq(Int.MaxValue.toDouble, Int.MinValue.toDouble, 2147483647.5d, -2147483648.5d))
        .toDF("a"),
      DataTypes.IntegerType,
      useDataFrameDiff = true)
    Seq(2147483648.0d, -2147483649.0d, 2147483648.5d, -2147483649.5d).foreach { v =>
      castTest(
        Seq(v).toDF("a"),
        DataTypes.IntegerType,
        expectAnsiFailure = true,
        useDataFrameDiff = true)
    }
  }

  test("cast DoubleType to LongType - ANSI boundary values") {
    castTest(
      withNulls(Seq(Math.nextDown(Long.MaxValue.toDouble), Long.MinValue.toDouble)).toDF("a"),
      DataTypes.LongType,
      useDataFrameDiff = true)
    // Long.MaxValue.toDouble == 2^63 is accepted by Spark and saturates to Long.MaxValue.
    // TODO: try_cast is not compared for this value because the native TRY path goes through
    // Arrow's cast, which returns NULL for 2^63 where Spark returns Long.MaxValue
    castTest(
      withNulls(Seq(Long.MaxValue.toDouble)).toDF("a"),
      DataTypes.LongType,
      testTry = false,
      useDataFrameDiff = true)
    Seq(
      Math.nextUp(Long.MaxValue.toDouble),
      Math.nextDown(Long.MinValue.toDouble),
      1.5e19d,
      -1.5e19d).foreach { v =>
      castTest(
        Seq(v).toDF("a"),
        DataTypes.LongType,
        expectAnsiFailure = true,
        useDataFrameDiff = true)
    }
  }

  test("cast DoubleType to ShortType - ANSI boundary values") {
    castTest(
      withNulls(Seq(Short.MaxValue.toDouble, Short.MinValue.toDouble, 32767.9d, -32768.9d))
        .toDF("a"),
      DataTypes.ShortType,
      useDataFrameDiff = true)
    // 2147483647.5 passes the INT range check but the truncated INT does not fit a SMALLINT;
    // 2147483648.0 fails the INT range check itself
    Seq(2147483647.5d, -2147483648.5d, 2147483648.0d, -2147483649.0d).foreach { v =>
      castTest(
        Seq(v).toDF("a"),
        DataTypes.ShortType,
        expectAnsiFailure = true,
        useDataFrameDiff = true)
    }
  }

  test("cast DoubleType to ByteType - ANSI boundary values") {
    castTest(
      withNulls(Seq(Byte.MaxValue.toDouble, Byte.MinValue.toDouble, 127.9d, -128.9d)).toDF("a"),
      DataTypes.ByteType,
      useDataFrameDiff = true)
    // 2147483647.5 passes the INT range check but the truncated INT does not fit a TINYINT;
    // 2147483648.0 fails the INT range check itself
    Seq(2147483647.5d, -2147483648.5d, 2147483648.0d, -2147483649.0d).foreach { v =>
      castTest(
        Seq(v).toDF("a"),
        DataTypes.ByteType,
        expectAnsiFailure = true,
        useDataFrameDiff = true)
    }
  }

  test("cast DoubleType to FloatType") {
    castTest(generateDoubles(), DataTypes.FloatType)
  }

  test("cast DoubleType to DecimalType(10,2)") {
    castTest(generateDoubles(), DataTypes.createDecimalType(10, 2))
  }

  test("cast DoubleType to DecimalType - rounding edge cases") {
    castRoundingEdgeCasesTest(withNulls(decimalRoundingEdgeCases).toDF("a"))
  }

  test("cast DoubleType to StringType") {
    // https://github.com/apache/datafusion-comet/issues/312
    val r = new Random(0)
    val values = Seq(
      Double.MaxValue,
      Double.MinValue,
      Double.NaN,
      Double.PositiveInfinity,
      Double.NegativeInfinity,
      1.0d,
      -1.0d,
      Int.MinValue.toDouble,
      Int.MaxValue.toDouble,
      -0.0d,
      0.0d) ++
      Range(0, dataSize).map(_ => r.nextDouble())
    castTest(withNulls(values).toDF("a"), DataTypes.StringType)
  }

  test("cast DoubleType to TimestampType") {
    representativeTimezones.foreach { tz =>
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> tz) {
        // Use useDFDiff to avoid collect() which fails on extreme timestamp values
        castTest(generateDoubles(), DataTypes.TimestampType, useDataFrameDiff = true)
      }
    }
  }

  // CAST from DecimalType(10,2)

  test("cast DecimalType(10,2) to BooleanType") {
    castTest(generateDecimalsPrecision10Scale2(), DataTypes.BooleanType)
  }

  test("cast DecimalType(10,2) to ByteType") {
    castTest(generateDecimalsPrecision10Scale2(), DataTypes.ByteType)
  }

  test("cast DecimalType(10,2) to ShortType") {
    castTest(generateDecimalsPrecision10Scale2(), DataTypes.ShortType)
    castTest(
      generateDecimalsPrecision10Scale2(Seq(BigDecimal("-96833550.07"))),
      DataTypes.ShortType)
  }

  test("cast DecimalType(10,2) to IntegerType") {
    castTest(generateDecimalsPrecision10Scale2(), DataTypes.IntegerType)
  }

  test("cast DecimalType(10,2) to LongType") {
    castTest(generateDecimalsPrecision10Scale2(), DataTypes.LongType)
  }

  test("cast DecimalType(10,2) to FloatType") {
    castTest(generateDecimalsPrecision10Scale2(), DataTypes.FloatType)
  }

  test("cast DecimalType(10,2) to DoubleType") {
    castTest(generateDecimalsPrecision10Scale2(), DataTypes.DoubleType)
  }

  // CAST from DecimalType(15,5): fractional truncation for int/long; int overflow possible

  test("cast DecimalType(15,5) to IntegerType") {
    castTest(generateDecimalsPrecision15Scale5(), DataTypes.IntegerType)
  }

  test("cast DecimalType(15,5) to LongType") {
    castTest(generateDecimalsPrecision15Scale5(), DataTypes.LongType)
  }

  test("cast DecimalType(15,5) to BooleanType") {
    castTest(generateDecimalsPrecision15Scale5(), DataTypes.BooleanType)
  }

  // CAST from DecimalType(20,0): large integers with no fractional part; long overflow possible

  test("cast DecimalType(20,0) to IntegerType") {
    castTest(generateDecimalsPrecision20Scale0(), DataTypes.IntegerType)
  }

  test("cast DecimalType(20,0) to LongType") {
    castTest(generateDecimalsPrecision20Scale0(), DataTypes.LongType)
  }

  test("cast DecimalType(20,0) to BooleanType") {
    castTest(generateDecimalsPrecision20Scale0(), DataTypes.BooleanType)
  }

  test("cast DecimalType(38,18) to ByteType") {
    castTest(generateDecimalsPrecision38Scale18(), DataTypes.ByteType)
  }

  test("cast DecimalType(38,18) to ShortType") {
    castTest(generateDecimalsPrecision38Scale18(), DataTypes.ShortType)
    castTest(
      generateDecimalsPrecision38Scale18(Seq(BigDecimal("-99999999999999999999.07"))),
      DataTypes.ShortType)
  }

  test("cast DecimalType(38,18) to IntegerType") {
    castTest(generateDecimalsPrecision38Scale18(), DataTypes.IntegerType)
    castTest(
      generateDecimalsPrecision38Scale18(Seq(BigDecimal("-99999999999999999999.07"))),
      DataTypes.IntegerType)
  }

  test("cast DecimalType(38,18) to LongType") {
    castTest(generateDecimalsPrecision38Scale18(), DataTypes.LongType)
    castTest(
      generateDecimalsPrecision38Scale18(Seq(BigDecimal("-99999999999999999999.07"))),
      DataTypes.LongType)
  }

  test("cast DecimalType(38,18) to FloatType") {
    castTest(generateDecimalsPrecision38Scale18(), DataTypes.FloatType)
    // small fractions exercise the i128 / 10^scale precision path
    castTest(
      generateDecimalsPrecision38Scale18(
        Seq(
          BigDecimal("0.000000000000000001"),
          BigDecimal("-0.000000000000000001"),
          BigDecimal("1.500000000000000000"),
          BigDecimal("123456789.123456789"))),
      DataTypes.FloatType)
    castTest(generateDecimalsWithLargeUnscaledValues(), DataTypes.FloatType)
  }

  test("cast DecimalType(38,18) to DoubleType") {
    castTest(generateDecimalsPrecision38Scale18(), DataTypes.DoubleType)
    // small fractions exercise the i128 / 10^scale precision path
    castTest(
      generateDecimalsPrecision38Scale18(
        Seq(
          BigDecimal("0.000000000000000001"),
          BigDecimal("-0.000000000000000001"),
          BigDecimal("1.500000000000000000"),
          BigDecimal("123456789.123456789"))),
      DataTypes.DoubleType)
    castTest(generateDecimalsWithLargeUnscaledValues(), DataTypes.DoubleType)
  }

  test("cast DecimalType(38,18) to BooleanType") {
    castTest(generateDecimalsPrecision38Scale18(), DataTypes.BooleanType)
    // tiny non-zero values must be true; only exact zero is false
    castTest(
      generateDecimalsPrecision38Scale18(
        Seq(BigDecimal("0.000000000000000001"), BigDecimal("-0.000000000000000001"))),
      DataTypes.BooleanType)
  }

  test("cast DecimalType(10,2) to StringType") {
    castTest(generateDecimalsPrecision10Scale2(), DataTypes.StringType)
  }

  test("cast DecimalType(38,18) to StringType") {
    castTest(generateDecimalsPrecision38Scale18(), DataTypes.StringType)
  }

  test("cast DecimalType(38,10) to FloatType") {
    castTest(generateDecimalsPrecision38Scale10(), DataTypes.FloatType)
  }

  test("cast DecimalType(38,10) to DoubleType") {
    castTest(generateDecimalsPrecision38Scale10(), DataTypes.DoubleType)
  }

  test("cast DecimalType with negative scale to StringType") {
    // Negative-scale decimals are a legacy Spark feature gated on
    // spark.sql.legacy.allowNegativeScaleOfDecimal=true. Spark LEGACY cast uses Java's
    // BigDecimal.toString() which produces scientific notation for negative-scale values
    // (e.g. 12300 stored as Decimal(7,-2) with unscaled=123 → "1.23E+4").
    // CometCast.canCastToString checks the
    // config and returns Incompatible when it is false.
    //
    // Parquet does not support negative-scale decimals so we use checkSparkAnswer directly
    // (no parquet round-trip) to avoid schema coercion.

    // With config enabled, enable localTableScan so Comet can take over the full plan
    // and execute the cast natively. Parquet does not support negative-scale decimals so
    // the data is kept in-memory; localTableScan.enabled bridges that gap.
    withSQLConf(
      "spark.sql.legacy.allowNegativeScaleOfDecimal" -> "true",
      "spark.comet.exec.localTableScan.enabled" -> "true") {
      val dfNeg2 = Seq(
        Some(BigDecimal("0")),
        Some(BigDecimal("100")),
        Some(BigDecimal("12300")),
        Some(BigDecimal("-99900")),
        Some(BigDecimal("9999900")),
        None)
        .toDF("b")
        .withColumn("a", col("b").cast(DecimalType(7, -2)))
        .drop("b")
        .select(col("a").cast(DataTypes.StringType).as("result"))
      checkSparkAnswerAndOperator(dfNeg2)

      val dfNeg4 = Seq(
        Some(BigDecimal("0")),
        Some(BigDecimal("10000")),
        Some(BigDecimal("120000")),
        Some(BigDecimal("-9990000")),
        None)
        .toDF("b")
        .withColumn("a", col("b").cast(DecimalType(7, -4)))
        .drop("b")
        .select(col("a").cast(DataTypes.StringType).as("result"))
      checkSparkAnswerAndOperator(dfNeg4)
    }

    // With config disabled (default): the SQL parser rejects negative scale, so
    // negative-scale decimals cannot be created through normal SQL paths.
    // CometCast.isSupported returns Incompatible for this case, ensuring Comet does
    // not attempt native execution if such a value ever reaches the planner.
    // Note: DecimalType(7, -2) must be constructed while config=true, because the
    // constructor itself checks the config and throws if negative scale is disallowed.
    var negScaleType: DecimalType = null
    withSQLConf("spark.sql.legacy.allowNegativeScaleOfDecimal" -> "true") {
      negScaleType = DecimalType(7, -2)
    }
    withSQLConf("spark.sql.legacy.allowNegativeScaleOfDecimal" -> "false") {
      assert(
        CometCast.isSupported(negScaleType, DataTypes.StringType, None, CometEvalMode.LEGACY) ==
          Incompatible(Some(CometCast.negativeScaleDecimalToStringReason)))
    }
  }

  test("negative-scale decimal casts route through the codegen dispatcher") {
    // The support levels for `Decimal(neg) -> integral` are covered by the test below. This one
    // covers the two directions that test does not, and asserts the routing: `CometCast` mixes in
    // `CodegenDispatchFallback`, so `Unsupported` does not fall the projection back to Spark, it
    // runs Spark's own `doGenCode` inside the Comet pipeline. That is safe for a negative scale
    // because the generated code works on `Decimal` / `BigDecimal` and Arrow carries the unscaled
    // value with the scale as metadata, so no `10^|scale|` arithmetic is reachable.
    // `DecimalType(_, s<0)` must be constructed under allowNegativeScaleOfDecimal=true because
    // the case class initializer reads the flag, so wrap everything in one block.
    // ConvertToLocalRelation is excluded so the cast runs on the plan rather than being folded
    // away at plan time (#4789).
    withSQLConf(
      "spark.sql.legacy.allowNegativeScaleOfDecimal" -> "true",
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
        "org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation") {
      // A narrow and a wide negative-scale type: `unit` is the smallest magnitude each can hold
      // exactly, so the samples survive the round trip instead of collapsing to zero.
      Seq((DecimalType(10, -1), 10L), (DecimalType(20, -5), 100000L)).foreach {
        case (negScaleType, unit) =>
          val intTypes =
            Seq(
              DataTypes.ByteType,
              DataTypes.ShortType,
              DataTypes.IntegerType,
              DataTypes.LongType)
          intTypes.foreach { intType =>
            assert(
              CometCast.isSupported(intType, negScaleType, None, CometEvalMode.LEGACY) ==
                Unsupported(Some(CometCast.negativeScaleDecimalFromIntegralReason)),
              s"expected $intType -> $negScaleType to be Unsupported")
          }
          assert(
            CometCast
              .isSupported(negScaleType, DataTypes.TimestampType, None, CometEvalMode.LEGACY) ==
              Unsupported(Some(CometCast.negativeScaleDecimalToTimestampReason)))

          val values = Seq(10L * unit, 20L * unit, 30L * unit)
          assertCodegenRan {
            checkSparkAnswerAndOperator(
              values.toDF("i").select(col("i").cast(negScaleType).as("v")))
          }
          // Build the neg-scale column via string -> Decimal(neg), a known-safe cast, so the
          // source construction does not depend on any of the guards under test.
          val negDec =
            values.map(_.toString).toDF("s").select(col("s").cast(negScaleType).as("v"))
          assertCodegenRan {
            checkSparkAnswerAndOperator(
              negDec.select(col("v").cast(DataTypes.IntegerType).as("i")))
          }
          assertCodegenRan {
            checkSparkAnswerAndOperator(
              negDec.select(col("v").cast(DataTypes.TimestampType).as("t")))
          }
      }
    }
  }

  test("cast DecimalType to TINYINT/SMALLINT/INT in ANSI and TRY modes checks DOUBLE rounding") {
    val incompat = Incompatible(Some(CometCast.decimalToIntegralDoubleRoundingReason))

    // Boundaries where DOUBLE conversion can round a decimal to a neighboring integer:
    // p >= 17 and scale >= 14 (TINYINT), 12 (SMALLINT), 7 (INT).
    val preFixExpectations: Seq[(DecimalType, DataType, SupportLevel)] = Seq(
      (DecimalType(16, 7), IntegerType, Compatible()),
      (DecimalType(16, 12), ShortType, Compatible()),
      (DecimalType(16, 14), ByteType, Compatible()),
      (DecimalType(16, 16), ByteType, Compatible()),
      (DecimalType(17, 6), IntegerType, Compatible()),
      (DecimalType(17, 7), IntegerType, incompat),
      (DecimalType(18, 7), IntegerType, incompat),
      (DecimalType(20, 10), IntegerType, incompat),
      (DecimalType(17, 11), ShortType, Compatible()),
      (DecimalType(17, 12), ShortType, incompat),
      (DecimalType(20, 15), ShortType, incompat),
      (DecimalType(17, 13), ByteType, Compatible()),
      (DecimalType(17, 14), ByteType, incompat),
      (DecimalType(20, 17), ByteType, incompat),
      (DecimalType(38, 18), LongType, Compatible()),
      (DecimalType(20, 0), IntegerType, Compatible()),
      (DecimalType(20, 0), ShortType, Compatible()),
      (DecimalType(20, 0), ByteType, Compatible()))

    val expectedMap =
      if (SparkFixes.truncatesDecimalToIntegralExactly(SPARK_VERSION)) Compatible() else incompat

    Seq(CometEvalMode.ANSI, CometEvalMode.TRY).foreach { evalMode =>
      preFixExpectations.foreach { case (fromType, toType, preFixLevel) =>
        assert(
          CometCast.canCastFromDecimal(fromType, toType, evalMode, sparkVersion = "4.1.3") ==
            preFixLevel,
          s"$fromType -> $toType ($evalMode) on Spark 4.1.3")
        assert(
          CometCast.canCastFromDecimal(fromType, toType, evalMode, sparkVersion = "4.5.0") ==
            Compatible(),
          s"$fromType -> $toType ($evalMode) on Spark 4.5.0")
      }

      assert(
        CometCast.isSupported(
          MapType(IntegerType, DecimalType(20, 17)),
          MapType(IntegerType, ByteType),
          None,
          evalMode) == expectedMap)
    }
  }

  test("cast DecimalType with negative scale to integral types is not supported natively") {
    // The native decimal to integral kernels divide by 10^scale, which overflows for a negative
    // scale: a debug build panics on a batch with a value, and a release build wraps the divisor
    // to zero and fails even on an all-null batch. CometCast reports these casts as Unsupported,
    // so Spark's own cast runs and the results match Spark's. Parquet cannot hold negative-scale
    // decimals, so the data stays in memory and localTableScan lets Comet plan the cast. Spark
    // would evaluate a projection over the in-memory rows on the driver, so ConvertToLocalRelation
    // is excluded to make the cast reach Comet.
    val integralTypes = Seq(ByteType, ShortType, IntegerType, LongType)
    withSQLConf(
      "spark.sql.legacy.allowNegativeScaleOfDecimal" -> "true",
      "spark.comet.exec.localTableScan.enabled" -> "true",
      SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
        "org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation",
      SQLConf.ANSI_ENABLED.key -> "false") {
      val negScaleType = DecimalType(7, -2)
      Seq(CometEvalMode.LEGACY, CometEvalMode.ANSI, CometEvalMode.TRY).foreach { evalMode =>
        integralTypes.foreach { toType =>
          assert(
            CometCast.isSupported(negScaleType, toType, None, evalMode) ==
              Unsupported(Some(CometCast.negativeScaleDecimalToIntegralReason)))
        }
      }

      // One table with values and one that is all null, which the native kernels used to answer
      // with nulls.
      val withValues = Seq(
        Some(BigDecimal("0")),
        Some(BigDecimal("100")),
        Some(BigDecimal("12300")),
        Some(BigDecimal("-99900")),
        None)
      val allNull = Seq.fill(3)(Option.empty[BigDecimal])
      Seq(withValues, allNull).foreach { values =>
        integralTypes.foreach { toType =>
          val df = values
            .toDF("b")
            .withColumn("a", col("b").cast(negScaleType))
            .drop("b")
            .select(col("a").cast(toType).as("result"))
          checkSparkAnswer(df)
        }
      }
    }
  }

  test("Spark fallback reads a negative-scale decimal column from a Comet batch") {
    // `CometVector.getDecimal` has the same unscaled-long fast path as the dispatcher's reader,
    // and Spark reads every Comet batch through it after `CometColumnarToRow`. Using `v` twice
    // keeps two projections, so the division falls back to Spark while the cast that builds `v`
    // runs natively, and Spark then reads a `Decimal(10,-1)` column out of a Comet batch. Before
    // the scale check that threw `ArrayIndexOutOfBoundsException: Index -1`.
    // `Decimal(20,-5)` takes the `BigDecimal` branch and was never affected, so it is here to pin
    // that the wide path still works.
    withSQLConf(
      "spark.sql.legacy.allowNegativeScaleOfDecimal" -> "true",
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
        "org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation") {
      Seq(DecimalType(10, -1), DecimalType(20, -5)).foreach { negScaleType =>
        val df = Seq("100", "-100", "0")
          .toDF("s")
          .select(col("s").cast(negScaleType).as("v"))
          .selectExpr("v / cast(3 as decimal(10, 0)) as q", "cast(v as int) as i")
        checkSparkAnswer(df)
      }
    }
  }

  test("dispatched cast reads a materialized negative-scale decimal column correctly") {
    // The test above builds the negative-scale column inside the same projection as the cast
    // under test, so `CollapseProject` folds them together and the dispatched expression never
    // reads a `Decimal(neg)` input vector. Excluding `CollapseProject` keeps the decimal as a
    // real input, which is the case that broke: the dispatcher's unscaled-long reader produces a
    // long-backed `Decimal`, and Spark's integer conversion then indexes `Decimal.POW_10(scale)`,
    // which throws for a negative scale. TRY mode swallowed that into NULL and LEGACY mode failed
    // the query, both against Spark returning the original values.
    withSQLConf(
      "spark.sql.legacy.allowNegativeScaleOfDecimal" -> "true",
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
        ("org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation," +
          "org.apache.spark.sql.catalyst.optimizer.CollapseProject")) {
      Seq((DecimalType(10, -1), 10L), (DecimalType(20, -5), 100000L)).foreach {
        case (negScaleType, unit) =>
          val base = Seq(10L * unit, -10L * unit, 0L)
            .map(_.toString)
            .toDF("s")
            .select(col("s").cast(negScaleType).as("v"))
          // int and bigint are guarded, so they go through the dispatcher.
          Seq("try_cast(v as int)", "cast(v as int)", "cast(v as bigint)").foreach { e =>
            assertCodegenRan {
              checkSparkAnswerAndOperator(base.selectExpr(e))
            }
          }
          // double is not guarded, so it stays on the native path. It reads the same input vector,
          // so it pins that the reader change did not break the native side.
          checkSparkAnswerAndOperator(base.selectExpr("cast(v as double)"))
      }
    }
  }

  test("safe casts around negative-scale decimal run natively (regression pin)") {
    // The guard in canCastFromDecimal / canCastFromByte-Short-Int-Long only rejects the
    // paths that scale-align an integer (int <-> Decimal(neg), Decimal(neg) -> Timestamp).
    // All other cast directions to/from Decimal(neg) run natively today because they
    // don't perform that alignment. Pin those paths here so a future change that adds
    // scale-alignment to one of them can't silently reintroduce the #5013 panic.
    withSQLConf(
      "spark.sql.legacy.allowNegativeScaleOfDecimal" -> "true",
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
        "org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation") {
      val negScaleCases = Seq((DecimalType(10, -1), 10), (DecimalType(20, -5), 100000))
      negScaleCases.foreach { case (negScaleType, unit) =>
        val strs = Seq(10 * unit, 20 * unit, 30 * unit).map(_.toString)
        val negDec = strs.toDF("s").select(col("s").cast(negScaleType).as("v"))
        // Casts INTO Decimal(neg) that don't scale-align an integer.
        checkSparkAnswerAndOperator(strs.toDF("s").select(col("s").cast(negScaleType)))
        checkSparkAnswerAndOperator(
          strs.toDF("s").select(col("s").cast(DecimalType(20, 0)).cast(negScaleType)))
        withSQLConf(CometConf.getExprAllowIncompatConfigKey(classOf[Cast]) -> "true") {
          val floats = Seq(1.0f * unit, 2.5f * unit)
          val doubles = Seq(1.0d * unit, 2.5d * unit)
          checkSparkAnswerAndOperator(floats.toDF("n").select(col("n").cast(negScaleType)))
          checkSparkAnswerAndOperator(doubles.toDF("n").select(col("n").cast(negScaleType)))
        }
        // Casts OUT of Decimal(neg) that don't scale-align an integer. Float and double are
        // included: `decimal128_to_f64` / `decimal128_to_f32` round the exact decimal value
        // once and handle a negative scale deliberately (#5684).
        checkSparkAnswerAndOperator(negDec.select(col("v").cast(FloatType)))
        checkSparkAnswerAndOperator(negDec.select(col("v").cast(DoubleType)))
        checkSparkAnswerAndOperator(negDec.select(col("v").cast(StringType)))
        checkSparkAnswerAndOperator(negDec.select(col("v").cast(DecimalType(38, 10))))
        checkSparkAnswerAndOperator(negDec.select(col("v").cast(BooleanType)))
      }
    }
  }

  test("cast DecimalType(10,2) to TimestampType") {
    castTest(generateDecimalsPrecision10Scale2(), DataTypes.TimestampType)
  }

  test("cast DecimalType(38,10) to TimestampType") {
    castTest(generateDecimalsPrecision38Scale18(), DataTypes.TimestampType)
  }

  // CAST from StringType

  test("cast StringType to BooleanType") {
    val testValues =
      (Seq("TRUE", "True", "true", "FALSE", "False", "false", "1", "0", "", null) ++
        gen.generateStrings(dataSize, "truefalseTRUEFALSEyesno10" + whitespaceChars, 8)).toDF("a")
    castTest(testValues, DataTypes.BooleanType)
  }

  /**
   * Padding used to check that Comet trims exactly the byte set each Spark cast trims. See
   * `conversion_funcs::trim` in the native crate for the two regimes and their cast targets, and
   * https://github.com/apache/datafusion-comet/issues/5149. Spark itself is the oracle here, so
   * the expectations do not need to be spelled out.
   */
  private val trimPadding: Seq[String] =
    ((0x00 to 0x20) ++ // trimmed by both regimes
      Seq(0x7f) ++ // DELETE: trimmed by the `trimAll` regime only
      // whitespace to Unicode, but never trimmed by Spark
      Seq(0x85, 0xa0, 0x1680, 0x2000, 0x2005, 0x200a, 0x2028, 0x2029, 0x202f, 0x205f, 0x3000))
      .map(_.toChar.toString)

  /**
   * `value` with each [[trimPadding]] entry in leading, trailing, both and interior position,
   * plus the padding on its own and the empty string, which trim to nothing.
   */
  private def trimPaddedValues(value: String): Seq[String] =
    "" +: trimPadding.flatMap(pad =>
      Seq(pad + value, value + pad, pad + value + pad, value.take(1) + pad + value.drop(1), pad))

  test("cast StringType to BooleanType - whitespace trim parity") {
    castTest(trimPaddedValues("true").toDF("a"), DataTypes.BooleanType)
  }

  test("cast StringType to integral types - whitespace trim parity") {
    val values = trimPaddedValues("12").toDF("a")
    Seq(DataTypes.ByteType, DataTypes.ShortType, DataTypes.IntegerType, DataTypes.LongType)
      .foreach(castTest(values, _))
  }

  test("cast StringType to floating point and decimal types - whitespace trim parity") {
    val values = trimPaddedValues("1.5").toDF("a")
    Seq(DataTypes.FloatType, DataTypes.DoubleType, DataTypes.createDecimalType(10, 2))
      .foreach(castTest(values, _))
  }

  test("cast StringType to DateType - whitespace trim parity") {
    castTest(trimPaddedValues("2020-01-01").toDF("a"), DataTypes.DateType)
  }

  test("cast StringType to timestamp types - whitespace trim parity") {
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      val values = trimPaddedValues("2020-01-01 12:34:56").toDF("a")
      Seq(DataTypes.TimestampType, DataTypes.TimestampNTZType).foreach(castTest(values, _))
    }
  }

  test("cast StringType to timestamp types - ANSI rejects a value that trims to nothing") {
    // Spark's parseTimestampString finds no segments in such a value, so ANSI mode raises
    // CAST_INVALID_INPUT for it like for any other malformed value. The batch-wide ANSI check in
    // the parity test above cannot see this, since other rows in its batch raise as well.
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      for {
        value <- Seq("", " ", "\t", "\u0001", "\u007f")
        toType <- Seq(DataTypes.TimestampType, DataTypes.TimestampNTZType)
      } castTest(Seq(value).toDF("a"), toType, expectAnsiFailure = true)
    }
  }

  private val castStringToIntegralInputs: Seq[String] = Seq(
    "",
    ".",
    "+",
    "-",
    "+.",
    "-.",
    "-0",
    "+1",
    "-1",
    ".2",
    "-.2",
    "1e1",
    "1.1d",
    "1.1f",
    Byte.MinValue.toString,
    (Byte.MinValue.toShort - 1).toString,
    Byte.MaxValue.toString,
    (Byte.MaxValue.toShort + 1).toString,
    Short.MinValue.toString,
    (Short.MinValue.toInt - 1).toString,
    Short.MaxValue.toString,
    (Short.MaxValue.toInt + 1).toString,
    Int.MinValue.toString,
    (Int.MinValue.toLong - 1).toString,
    Int.MaxValue.toString,
    (Int.MaxValue.toLong + 1).toString,
    Long.MinValue.toString,
    Long.MaxValue.toString,
    "-9223372036854775809", // Long.MinValue -1
    "9223372036854775808" // Long.MaxValue + 1
  )

  test("cast StringType to ByteType") {
    // test with hand-picked values
    castTest(castStringToIntegralInputs.toDF("a"), DataTypes.ByteType)
    // fuzz test
    castTest(gen.generateStrings(dataSize, numericPattern, 4).toDF("a"), DataTypes.ByteType)
  }

  test("cast StringType to ShortType") {
    // test with hand-picked values
    castTest(castStringToIntegralInputs.toDF("a"), DataTypes.ShortType)
    // fuzz test
    castTest(gen.generateStrings(dataSize, numericPattern, 5).toDF("a"), DataTypes.ShortType)
  }

  test("cast StringType to IntegerType") {
    // test with hand-picked values
    castTest(castStringToIntegralInputs.toDF("a"), DataTypes.IntegerType)
    // fuzz test
    castTest(gen.generateStrings(dataSize, numericPattern, 8).toDF("a"), DataTypes.IntegerType)
  }

  test("cast StringType to LongType") {
    // test with hand-picked values
    castTest(castStringToIntegralInputs.toDF("a"), DataTypes.LongType)
    // fuzz test
    castTest(gen.generateStrings(dataSize, numericPattern, 8).toDF("a"), DataTypes.LongType)
  }

  test("cast StringType to DoubleType") {
    // https://github.com/apache/datafusion-comet/issues/326
    castTest(gen.generateStrings(dataSize, numericPattern, 8).toDF("a"), DataTypes.DoubleType)
  }

  test("cast StringType to FloatType") {
    castTest(gen.generateStrings(dataSize, numericPattern, 8).toDF("a"), DataTypes.FloatType)
  }

  val specialValues: Seq[String] = Seq(
    "1.5f",
    "1.5F",
    "2.0d",
    "2.0D",
    "3.14159265358979d",
    "inf",
    "Inf",
    "INF",
    "+inf",
    "+Infinity",
    "-inf",
    "-Infinity",
    "NaN",
    "nan",
    "NAN",
    "1.23e4",
    "1.23E4",
    "-1.23e-4",
    "  123.456789  ",
    "0.0",
    "-0.0",
    "",
    "xyz",
    null)

  test("cast StringType to FloatType special values") {
    Seq(true, false).foreach { ansiMode =>
      castTest(specialValues.toDF("a"), DataTypes.FloatType, testAnsi = ansiMode)
    }
  }

  test("cast StringType to DoubleType special values") {
    Seq(true, false).foreach { ansiMode =>
      castTest(specialValues.toDF("a"), DataTypes.DoubleType, testAnsi = ansiMode)
    }
  }

//  This is to pass the first `all cast combinations are covered`
  test("cast StringType to DecimalType(10,2)") {
    val values = gen.generateStrings(dataSize, numericPattern, 12).toDF("a")
    castTest(values, DataTypes.createDecimalType(10, 2), testAnsi = false)
  }

  test("cast StringType to DecimalType(10,2) fuzz") {
    val values = gen.generateStrings(dataSize, numericPattern, 12).toDF("a")
    Seq(true, false).foreach(ansiEnabled =>
      castTest(values, DataTypes.createDecimalType(10, 2), testAnsi = ansiEnabled))
  }

  test("cast StringType to DecimalType(2,2)") {
    val values = gen.generateStrings(dataSize, numericPattern, 12).toDF("a")
    Seq(true, false).foreach(ansiEnabled =>
      castTest(values, DataTypes.createDecimalType(2, 2), testAnsi = ansiEnabled))
  }

  test("cast StringType to DecimalType check if right exception message is thrown") {
    val values = Seq("d11307\n").toDF("a")
    Seq(true, false).foreach(ansiEnabled =>
      castTest(values, DataTypes.createDecimalType(2, 2), testAnsi = ansiEnabled))
  }

  test("cast StringType to DecimalType(2,2) check if right exception is being thrown") {
    val values = gen.generateInts(10000).map("    " + _).toDF("a")
    Seq(true, false).foreach(ansiEnabled =>
      castTest(values, DataTypes.createDecimalType(2, 2), testAnsi = ansiEnabled))
  }

  test("cast StringType to DecimalType(38,10) high precision - check 0 mantissa") {
    // Without SPARK-60118, Spark limits zero to 38 integral digits like any other value, so
    // 0e37 casts to 0 and 0e38 does not.
    val values =
      Seq("0e31", "000e3375", "0e40", "0E+695", "0e5887677", "0e37", "0e38").toDF("a")
    Seq(true, false).foreach(ansiEnabled =>
      castTest(values, DataTypes.createDecimalType(38, 10), testAnsi = ansiEnabled))
  }

  // The tests above compare the cast with the Spark they run on, and SparkFixesSuite covers the
  // setting for each Spark version.
  test("cast StringType to DecimalType sets the decimal options for the running Spark version") {
    val a = AttributeReference("a", StringType)()
    val cast =
      CometCast.convert(Cast(a, DecimalType(38, 10)), Seq(a), binding = false).map(_.getCast)
    val version = org.apache.spark.SPARK_VERSION
    assert(
      cast.map(_.getDecimalZeroAnyExponent) ==
        Some(SparkFixes.castsZeroWithAnyExponentToDecimal(version)))
    assert(
      cast.map(_.getDecimalTinyToZero) == Some(SparkFixes.castsTinyStringToDecimalZero(version)))
  }

  test(
    "cast StringType to DecimalType sets the integral-digit limit option from the legacy config") {
    val a = AttributeReference("a", StringType)()
    Seq(true, false).foreach { allowNegativeScale =>
      withSQLConf("spark.sql.legacy.allowNegativeScaleOfDecimal" -> allowNegativeScale.toString) {
        val proto = CometCast.convert(Cast(a, DecimalType(38, 10)), Seq(a), binding = false)
        assert(proto.map(_.getCast.getDecimalSkipIntegralDigitLimit) == Some(allowNegativeScale))
      }
    }
  }

  test("cast StringType to DecimalType(38,10) high precision") {
    val values = gen.generateStrings(dataSize, numericPattern, 38).toDF("a")
    Seq(true, false).foreach(ansiEnabled =>
      castTest(values, DataTypes.createDecimalType(38, 10), testAnsi = ansiEnabled))
  }

  test("cast StringType to DecimalType - null bytes and fullwidth digits") {
    // Spark trims null bytes (\u0000) from both ends of a string before parsing,
    // matching its whitespace-trim behavior. Null bytes in the middle produce NULL.
    // Fullwidth digits (U+FF10-U+FF19) are treated as numeric equivalents to ASCII digits.
    val values = Seq(
      // null byte positions
      "123\u0000",
      "\u0000123",
      "12\u00003",
      "1\u00002\u00003",
      "\u0000",
      // null byte with decimal point
      "12\u0000.45",
      "12.\u000045",
      // fullwidth digits (U+FF10-U+FF19)
      "１２３.４５", // "123.45" in fullwidth
      "１２３",
      "-１２３.４５",
      "+１２３.４５",
      "１２３.４５E２",
      // mixed fullwidth and ASCII
      "1２3.4５",
      null).toDF("a")
    castTest(values, DataTypes.createDecimalType(10, 2))
  }

  test("cast StringType to DecimalType(10,2) basic values") {
    val values = Seq(
      "123.45",
      "-67.89",
      "-67.89",
      "-67.895",
      "67.895",
      "0.001",
      "999.99",
      "123.456",
      "123.45D",
      ".5",
      "5.",
      "+123.45",
      "  123.45  ",
      "inf",
      "",
      "abc",
      // values from https://github.com/apache/datafusion-comet/issues/325
      "0",
      "1",
      "+1.0",
      ".34",
      "-10.0",
      "4e7",
      null).toDF("a")
    Seq(true, false).foreach(ansiEnabled =>
      castTest(values, DataTypes.createDecimalType(10, 2), testAnsi = ansiEnabled))
  }

  test("cast StringType to Decimal type scientific notation") {
    val values = Seq(
      "1.23E-5",
      "1.23e10",
      "1.23E+10",
      "-1.23e-5",
      "1e5",
      "1E-2",
      "-1.5e3",
      "1.23E0",
      "0e0",
      "1.23e",
      "e5",
      null).toDF("a")
    Seq(true, false).foreach(ansiEnabled =>
      castTest(values, DataTypes.createDecimalType(23, 8), testAnsi = ansiEnabled))
  }

  test("cast StringType to BinaryType") {
    castTest(gen.generateStrings(dataSize, numericPattern, 8).toDF("a"), DataTypes.BinaryType)
  }

  test("cast StringType to DateType") {
    val validDates = Seq(
      "262142-01-01",
      "262142-01-01 ",
      "262142-01-01T ",
      "262142-01-01T 123123123",
      "-262143-12-31",
      "-262143-12-31 ",
      "-262143-12-31T",
      "-262143-12-31T ",
      "-262143-12-31T 123123123",
      "2020",
      "2020-1",
      "2020-1-1",
      "2020-01",
      "2020-01-01",
      "2020-1-01 ",
      "2020-01-1",
      "02020-01-01",
      "2020-01-01T",
      "2020-10-01T  1221213",
      "002020-01-01  ",
      "0002020-01-01  123344",
      "-3638-5")
    val invalidDates = Seq(
      "0",
      "202",
      "3/",
      "3/3/",
      "3/3/2020",
      "3#3#2020",
      "2020-010-01",
      "2020-10-010",
      "2020-10-010T",
      "--262143-12-31",
      "--262143-12-31T 1234 ",
      "abc-def-ghi",
      "abc-def-ghi jkl",
      "2020-mar-20",
      "not_a_date",
      // parseable shapes that are not real calendar dates
      "2016-13-01",
      "2016-02-30",
      "2016-01-32",
      "2021-02-29",
      "2020-04-31",
      "2020-00-15",
      "2020-01-00",
      "2020-2-30",
      "2020-13-1",
      "2020-02-30T",
      "T2",
      "\t\n3938\n8",
      "8701\t",
      "\n8757",
      "7593\t\t\t",
      "\t9374 \n ",
      "\n 9850 \t",
      "\r\n\t9840",
      "\t9629\n",
      "\r\n 9629 \r\n",
      "\r\n 962 \r\n",
      "\r\n 62 \r\n")

    // due to limitations of NaiveDate we only support years between 262143 BC and 262142 AD
    // Filter out strings where the leading digit sequence represents a year > 262142.
    // All 5-digit years (10000-99999) are within bounds; only 6-digit years may exceed the limit.
    val fuzzDates = gen
      .generateStrings(dataSize, datePattern, 8)
      .filterNot { str =>
        val yearStr = str.trim.takeWhile(_.isDigit)
        yearStr.length > 6 || (yearStr.length == 6 && yearStr.toInt > 262142)
      }
    castTest((validDates ++ invalidDates ++ fuzzDates).toDF("a"), DataTypes.DateType)
  }

  // https://github.com/apache/datafusion-comet/issues/2215
  test("(ansi) cast error message should include SQL query") {
    withSQLConf(
      SQLConf.ANSI_ENABLED.key -> "true",
      CometConf.COMET_ENABLED.key -> "true",
      CometConf.COMET_EXEC_ENABLED.key -> "true") {
      withTable("cast_error_msg") {
        // Create a table with string data using DataFrame API
        Seq("a").toDF("s").write.format("parquet").saveAsTable("cast_error_msg")
        // Try to cast invalid string to date - should throw exception with SQL context
        val exception =
          checkSparkError(sql("select cast(s as date) from cast_error_msg"), "CAST_INVALID_INPUT")
        val errorMessage = exception.getMessage

        assert(
          errorMessage.contains("select cast(s as date) from cast_error_msg"),
          s"Error message should contain SQL query text but got: $errorMessage")
      }
    }
  }

  test("(ansi) failing cast of a literal raises Spark's own exception when reached") {
    // SPARK-60119 makes this cast return 0.00, so Spark folds the literal and nothing fails.
    assume(
      !SparkFixes.castsTinyStringToDecimalZero(org.apache.spark.SPARK_VERSION),
      "Spark with SPARK-60119 casts this literal to 0.00 instead of failing")
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      withTable("cast_literal_branch") {
        Seq(0L, 1L, 2L).toDF("id").write.format("parquet").saveAsTable("cast_literal_branch")
        // cast_literal_ansi.sql covers failing casts that raise an error class. This string's
        // scale fits in an int, so it parses, but rounding it to the target scale fails in Spark
        // with a raw `ArithmeticException`, which has no error class to compare.
        val df = sql(
          "SELECT CASE WHEN id = 1 THEN CAST('1e-2147483647' AS DECIMAL(10,2)) " +
            "ELSE CAST(0 AS DECIMAL(10,2)) END FROM cast_literal_branch")
        checkCometOperators(stripAQEPlan(df.queryExecution.executedPlan))
        val (sparkError, cometError) = checkSparkAnswerMaybeThrows(df)
        def rootCause(e: Throwable): Throwable =
          Iterator.iterate(e)(_.getCause).takeWhile(_ != null).toSeq.last
        val expected = rootCause(sparkError.getOrElse(fail("Spark did not fail")))
        val actual = rootCause(cometError.getOrElse(fail("Comet did not fail")))
        assert(actual.getClass == expected.getClass, s"Spark: $expected, Comet: $actual")
        assert(actual.getMessage == expected.getMessage)
      }
    }
  }

  test("(ansi) cast a long decimal coefficient with an extreme negative exponent") {
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      withTempPath { dir =>
        val data = roundtripParquet(Seq("9" * 40 + "e-2147483647").toDF("s"), dir)
        val df = data.select(col("s").cast(DecimalType(10, 2)))
        checkCometOperators(stripAQEPlan(df.queryExecution.executedPlan))
        // Before SPARK-60119 Spark throws a raw ArithmeticException (#6966).
        val (sparkError, cometError) = checkSparkAnswerMaybeThrows(df)
        assert(sparkError.isDefined == cometError.isDefined)
      }
    }
  }

  test("(ansi) cast string to negative-scale decimal fails when rescaling overflows an int") {
    assume(
      !SparkFixes.castsTinyStringToDecimalZero(org.apache.spark.SPARK_VERSION),
      "Spark with SPARK-60119 casts this string to 0, see the test below")
    withSQLConf(
      SQLConf.ANSI_ENABLED.key -> "true",
      "spark.sql.legacy.allowNegativeScaleOfDecimal" -> "true") {
      withTable("cast_decimal_rescale") {
        Seq("1e-2147483647").toDF("s").write.format("parquet").saveAsTable("cast_decimal_rescale")
        // The parsed scale fits in an int, but the difference to the target scale does not, so
        // Spark's `BigDecimal.setScale` fails. The native cast must not round it to zero. Spark
        // raises a raw `ArithmeticException`, so only failure is compared here; see
        // https://github.com/apache/datafusion-comet/issues/6966.
        val df = spark.table("cast_decimal_rescale").select(col("s").cast(DecimalType(10, -2)))
        checkCometOperators(stripAQEPlan(df.queryExecution.executedPlan))
        val (sparkError, cometError) = checkSparkAnswerMaybeThrows(df)
        assert(sparkError.isDefined, "Spark did not fail")
        assert(cometError.isDefined, "Comet did not fail")
      }
    }
  }

  // Spark with SPARK-60119 skips `BigDecimal.setScale` for a value far below the target scale's
  // ulp, so these strings cast to 0 in every eval mode where Spark used to fail, as the test above
  // expects. See https://github.com/apache/datafusion-comet/issues/7187.
  test("cast string far below a negative target scale to decimal returns 0 (SPARK-60119)") {
    assume(
      SparkFixes.castsTinyStringToDecimalZero(org.apache.spark.SPARK_VERSION),
      "Spark fails this cast before SPARK-60119, see the test above")
    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf(
        SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString,
        "spark.sql.legacy.allowNegativeScaleOfDecimal" -> "true") {
        withTable("cast_decimal_rescale") {
          // The first four are far below the target scale's ulp, "123" rounds to one ulp (1E+2)
          // and NULL stays NULL.
          Seq("1e-2147483647", "-1e-2147483647", "12e-2147483647", "1e-100000000", "123", null)
            .toDF("s")
            .write
            .format("parquet")
            .saveAsTable("cast_decimal_rescale")
          val df = spark.table("cast_decimal_rescale").select(col("s").cast(DecimalType(10, -2)))
          checkCometOperators(stripAQEPlan(df.queryExecution.executedPlan))
          checkSparkAnswer(df)
          val unscaled = df.collect().map(row => Option(row.getDecimal(0)).map(_.unscaledValue))
          assert(unscaled.count(_.exists(_.signum == 0)) == 4, s"ansi=$ansiEnabled")
          assert(unscaled.count(_.exists(_.intValue == 1)) == 1, s"ansi=$ansiEnabled")
          assert(unscaled.count(_.isEmpty) == 1, s"ansi=$ansiEnabled")
        }
      }
    }
  }

  test("cast StringType to TimestampType - UTC") {
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      val values = Seq(
        "2020",
        "2020-01",
        "2020-01-01",
        "2020-01-01T12",
        "2020-01-01T12:34",
        "2020-01-01T12:34:56",
        "2020-01-01T12:34:56.123456",
        "T2",
        "-9?",
        "0100",
        "0100-01",
        "0100-01-01",
        "0100-01-01T12",
        "0100-01-01T12:34",
        "0100-01-01T12:34:56",
        "0100-01-01T12:34:56.123456",
        "10000",
        "10000-01",
        "10000-01-01",
        "10000-01-01T12",
        "10000-01-01T12:34",
        "10000-01-01T12:34:56",
        "10000-01-01T12:34:56.123456",
        "213170",
        "213170-06",
        "213170-06-15",
        "213170-06-15T12",
        "213170-06-15T12:34",
        "213170-06-15T12:34:56",
        "213170-06-15T12:34:56.123456")
      castTimestampTest(values.toDF("a"), DataTypes.TimestampType, assertNative = true)
    }
  }

  test("cast StringType to TimestampType") {
    withSQLConf((SQLConf.SESSION_LOCAL_TIMEZONE.key, "UTC")) {
      val fuzzValues = gen.generateStrings(dataSize, timestampPattern, 8)
      val values = Seq("2020-01-01T12:34:56.123456", "T2") ++ fuzzValues
      castTest(values.toDF("a"), DataTypes.TimestampType)
    }
  }

  test("cast StringType to TimestampType - subset of supported values") {
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "Asia/Kathmandu") {
      val values = Seq(
        "2020",
        "2020-01",
        "2020-01-01",
        "2020-01-01T12",
        "2020-01-01T12:34",
        "2020-01-01T12:34:56",
        "2020-01-01T12:34:56.123456",
        "T2",
        "-9?",
        "100",
        "100-01",
        "100-01-01",
        "100-01-01T12",
        "100-01-01T12:34",
        "100-01-01T12:34:56",
        "100-01-01T12:34:56.123456",
        "0100",
        "0100-01",
        "0100-01-01",
        "0100-01-01T12",
        "0100-01-01T12:34",
        "0100-01-01T12:34:56",
        "0100-01-01T12:34:56.123456",
        "10000",
        "10000-01",
        "10000-01-01",
        "10000-01-01T12",
        "10000-01-01T12:34",
        "10000-01-01T12:34:56",
        "10000-01-01T12:34:56.123456",
        // Space separator
        "2020-01-01 12",
        "2020-01-01 12:34",
        "2020-01-01 12:34:56",
        "2020-01-01 12:34:56.123456",
        // Z and offset suffixes
        "2020-01-01T12:34:56Z",
        "2020-01-01T12:34:56+05:30",
        "2020-01-01T12:34:56-08:00",
        // Single-digit hour offset (extract_offset_suffix supports ±H:MM)
        "2020-01-01T12:34:56+5:30",
        // Second-precision offsets, the forms Java's ZoneOffset.of accepts
        "2020-01-01T12:34:56+08:00:30",
        "2020-01-01T12:34:56-01:30:15",
        "2020-01-01T12:34:56+080030",
        // Spark rejects a short minute or second segment once seconds are present
        "2020-01-01T12:34:56+8:0:3",
        // T-prefixed time-only with colon
        "T12:34",
        "T12:34:56",
        "T12:34:56.123456",
        // Bare time-only (hour:minute)
        "12:34",
        "12:34:56",
        // Negative year
        "-0001-01-01T12:34:56")
      castTimestampTest(values.toDF("a"), DataTypes.TimestampType, assertNative = true)
    }
  }

  test("cast StringType to TimestampType - T-hour-only whitespace handling") {
    // Spark 4.0+ changed whitespace handling for T-prefixed time-only strings:
    //   - Spark 3.x: trims all whitespace first, so " T2" → valid timestamp
    //   - Spark 4.0+: raw bytes are used; leading whitespace causes the T-check to fail → null
    // Comet matches the behaviour of whichever Spark version is running (controlled via
    // is_spark4_plus in the Cast proto, set from CometSparkSessionExtensions.isSpark40Plus).
    // This test compares Comet output against Spark output for all cases — no hard-coded
    // null/valid assertions needed.
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      val values = Seq(
        // Bare T-hour-only: no leading whitespace (valid on all versions)
        "T2", // single-digit hour
        "T23", // two-digit hour
        "T0", // midnight
        // Bare T-hour-only: trailing whitespace only (valid on all versions)
        "T2 ", // trailing space
        "T2\t", // trailing tab
        "T2\n", // trailing newline
        // Bare T-hour-only: leading whitespace (null on 4.0+, valid on 3.x)
        " T2", // leading space
        "\tT2", // leading tab
        "\nT2", // leading newline
        "\r\nT2", // leading CRLF
        "\t T2", // tab then space
        "  T2", // double space
        // T-hour:minute with leading whitespace (null on 4.0+, valid on 3.x)
        " T2:30",
        "\tT2:30",
        "\nT2:30",
        // ISO control characters are trimmed like whitespace, on either side
        "\u0001T2",
        "\u007fT2:30",
        "T2\u0001",
        // Non-ASCII whitespace is never trimmed (null on all versions)
        "\u3000T2",
        "T2\u3000",
        // Full datetime: leading whitespace (valid on all versions — full trim applies)
        " 2020-01-01T12:34:56",
        "\t2020-01-01T12:34:56",
        "\n2020-01-01T12:34:56",
        "\r\n2020-01-01T12:34:56")
      castTimestampTest(values.toDF("a"), DataTypes.TimestampType, assertNative = true)
    }
  }

  test("cast StringType to TimestampType - time-only offset leading whitespace") {
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      // One Parquet-backed column value per query exercises each input in Legacy, TRY and ANSI.
      // Spark 4 rejects the leading whitespace; Spark 3.5 accepts it. NTZ rejects time-only input.
      Seq("\tT1:2:3 +08:00", " T1:2:3.4 +08:00", "T1:2:3 +08:00").foreach { value =>
        castTimestampTest(Seq(value).toDF("a"), DataTypes.TimestampType, assertNative = true)
        castTimestampTest(Seq(value).toDF("a"), DataTypes.TimestampNTZType, assertNative = true)
      }
    }
  }

  Seq(DataTypes.TimestampType, DataTypes.TimestampNTZType).foreach { toType =>
    test(s"cast StringType to $toType - out-of-range years") {
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
        Seq("294249-01-01", "294249-01-01 00:00:00", "-290310-01-01").foreach { value =>
          castTimestampTest(Seq(value).toDF("a"), toType, assertNative = true)
        }
      }
    }
  }

  test("cast StringType to TimestampNTZType") {
    representativeTimezones.foreach { tz =>
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> tz) {
        val values = Seq(
          "2020-01-01T12:34:56.123456",
          "2020-01-01T12:34:56",
          "2020-01-01 12:34:56",
          "2020-01-01",
          "2020-01",
          "2020",
          "2020-06-15T12:30:00Z",
          "2020-06-15T12:30:00+05:30",
          "2020-06-15T12:30:00-08:00",
          "2020-06-15T12:30:00 UTC",
          "2020-06-15T12:30:00+08:00:30",
          "2020-06-15T12:30:00-01:30:15",
          "2020-06-15T12:30:00+8:0:3",
          "2024-03-10 02:30:00",
          "2024-11-03 01:30:00",
          "not a timestamp",
          "",
          "T12:34:56",
          "12:34:56",
          "2020-02-29 00:00:00",
          "2023-02-29 00:00:00",
          null)
        castTimestampTest(values.toDF("a"), DataTypes.TimestampNTZType, assertNative = true)
      }
    }
  }

  // Spark's SparkDateTimeUtils.parseTimestampString validates each segment with isValidDigits:
  // month/day/hour/minute/second take 1-2 digits, the fraction may be empty, a timestamp year
  // takes at most 6 digits (only a date takes 7), and a zone id is only recognised after the
  // seconds segment. Keep explicit cases as well as fuzz coverage for these segment boundaries.
  private val sparkSegmentRuleTimestamps = Seq(
    // 1-2 digit segments
    "2020-1",
    "2020-1-1",
    "2020-10-1",
    "2020-12-1",
    "-0001-01-01T12:34:56",
    "2021-11-22 10:54:27 +08:00",
    "2020-01-01 12:34:56 Z",
    "2020-01-01 12:34:56\t+08:00",
    "2020-01-01 12:34:56\n+08:00",
    "2020-01-01 12:34:56.123 +08:00",
    "2020-01-01 12:34:56. +08:00",
    "2020-01-01 12:34:56  +08:00",
    "2020-01-01 12:34:56 -08:00",
    "2020-01-01 12:34:56 Europe/Moscow",
    "-0001-01-01T12:34:56 +08:00",
    "-0001-01-01T12:34:56-08:00",
    "2020-1-1T1",
    "2020-1-1 1:2",
    "2020-01-01 12:34:5",
    "2020-1-1T1:2:3.4",
    // empty fraction, alone and before a zone
    "2020-01-01 12:34:56.",
    "2020-01-01 12:34:56.Z",
    // 6-digit year is the timestamp maximum
    "002020-01-01 00:00:00")

  private val sparkSegmentRuleMalformedTimestamps = Seq(
    "-0002020-01-01",
    "2020-01-01 12:34:56.1٢٢٢",
    "T1:2:3.1٢٢٢",
    // Spark's scanner only accepts ASCII digits in timestamp segments
    "٢020-1-1",
    "2020-٢",
    "2020-01-٢",
    "2020-1-1T٢",
    "2020-01-01T1:٢",
    "2020-01-01T1:2:٣",
    "2020-1-1T1:2:3.٢",
    "2020-1-1T1:2:3.٢Z",
    "T٢",
    "T1:٢",
    "T1:2:٣",
    "T1:2:3.٢",
    "1:٢",
    "1:2:٣",
    "1:2:3.٢",
    // zone suffix before the seconds segment
    "2020-01-01 12:34 +08:00",
    "2020-01-01 12 +08:00",
    "2020-01-01 +08:00",
    "2020-01-01 Z",
    "2020-01 +08:00",
    "2020 +08:00",
    "2020Z",
    "2020-10-01Z",
    "2020-01-01+05:30",
    "2020-01-01-08:00",
    "2020-10-01 UTC",
    "2020-01-01T12Z",
    "2020-01-01T12:34Z",
    "2020-01-01 12:34 UTC",
    "2020-01-01T12:34:Z",
    // 7-digit year
    "0002020-01-01",
    "0002020-01-01 00:00:00",
    // 3-digit segments
    "2020-001-01",
    "2020-01-01T12:345")

  test("cast StringType to TimestampType - Spark segment rules") {
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      castTimestampTest(
        sparkSegmentRuleTimestamps.toDF("a"),
        DataTypes.TimestampType,
        assertNative = true)
      // One row per query so that every malformed value is checked under ANSI mode rather
      // than only the first row that fails a batch.
      sparkSegmentRuleMalformedTimestamps.foreach { value =>
        castTimestampTest(Seq(value).toDF("a"), DataTypes.TimestampType, assertNative = true)
      }
    }
  }

  test("cast StringType to TimestampNTZType - Spark segment rules") {
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      castTimestampTest(
        sparkSegmentRuleTimestamps.toDF("a"),
        DataTypes.TimestampNTZType,
        assertNative = true)
      sparkSegmentRuleMalformedTimestamps.foreach { value =>
        castTimestampTest(Seq(value).toDF("a"), DataTypes.TimestampNTZType, assertNative = true)
      }
    }
  }

  test("cast StringType to TimestampType/TimestampNTZType - whitespace before zone suffix") {
    // Zone names use Java String.trim (<= U+0020), not Unicode whitespace trimming.
    val values = Seq(0x01, 0x0b, 0x0c, 0x1f, 0x7f, 0x00a0, 0x2009, 0x3000)
      .map(ws => s"2020-01-01 12:34:56${ws.toChar}+08:00") ++ Seq(
      "2020-01-01 12:34:56\u00a0UTC",
      "2020-01-01 12:34:56\u00a0Z",
      "2020-01-01 12:34:56.123\u00a0+08:00")
    for (tz <- Seq("UTC", "America/Los_Angeles")) {
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> tz) {
        // One Parquet-backed value at a time checks every invalid input in ANSI as well.
        for (value <- values;
          dataType <- Seq(DataTypes.TimestampType, DataTypes.TimestampNTZType)) {
          castTimestampTest(Seq(value).toDF("a"), dataType, assertNative = true)
        }
      }
    }
  }

  test("cast StringType to TimestampType/TimestampNTZType - numeric offset validation") {
    val malformed = Seq(
      "2020-1\u0967",
      "2020-\u09671",
      "2020-01-1\u0967",
      "2020-01-\u09671") ++ Seq("+08:000", "+008:00", "+18:01", "-18:01", "+1:+1", "+1\u0967")
      .flatMap(offset => Seq(s"2020-01-01 12:34:56 $offset", s"2020-01-01 12:34:56$offset"))
    val valid = Seq("+08:00", "+8:0", "+0800", "+17:59", "+18:00", "-18:00")
      .map(offset => s"2020-01-01 12:34:56 $offset")
    for (tz <- Seq("UTC", "America/Los_Angeles")) {
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> tz) {
        // Each Parquet-backed value is checked separately in legacy, TRY and ANSI modes.
        for (value <- malformed ++ valid;
          dataType <- Seq(DataTypes.TimestampType, DataTypes.TimestampNTZType)) {
          castTimestampTest(Seq(value).toDF("a"), dataType, assertNative = true)
        }
      }
    }
  }

  // CAST from BinaryType

  test("cast BinaryType to StringType") {
    castTest(generateBinary(), DataTypes.StringType)
  }

  test("cast BinaryType to StringType - valid UTF-8 inputs") {
    castTest(gen.generateStrings(dataSize, numericPattern, 8).toDF("a"), DataTypes.StringType)
  }

  test("cast BinaryType to StringType - invalid UTF-8 bytes are replaced") {
    // Arrow strings must be valid UTF-8, so Comet decodes the bytes the way the JVM's
    // `new String(bytes, UTF_8)` does, replacing each ill-formed sequence with U+FFFD (#4488).
    // Spark applies the same replacement when the string is materialized, so the results match,
    // but pin the replacement explicitly here so a change in the native decoder is caught.
    val values: Seq[Array[Byte]] = Seq(
      "abc".getBytes(StandardCharsets.UTF_8), // valid, preserved as is
      Array[Byte](0xff.toByte, 0xfe.toByte), // two invalid bytes
      Array[Byte](0xed.toByte, 0xa0.toByte, 0x80.toByte), // surrogate range, one replacement
      Array[Byte]('a'.toByte, 0xc3.toByte), // truncated two-byte sequence
      Array.emptyByteArray)
    castTest(values.toDF("a"), DataTypes.StringType)

    withTempPath { dir =>
      // Carry an explicit index so the rows can be put back in input order after the round-trip.
      val indexed = values.zipWithIndex.toDF("a", "i")
      val df = roundtripParquet(indexed, dir)
        .coalesce(1)
        .orderBy(col("i"))
        .select(col("a").cast(DataTypes.StringType).as("casted"))
      checkSparkAnswerAndOperator(df)

      val actual = df.collect().map(_.getString(0))
      // The JVM decoder is the oracle: Comet must produce the same string Spark renders.
      assert(actual.toSeq === values.map(new String(_, StandardCharsets.UTF_8)))
      assert(actual(0) === "abc")
      assert(actual(1) === "\uFFFD\uFFFD")
      assert(actual(2) === "\uFFFD")
      assert(actual(3) === "a\uFFFD")
      assert(actual(4) === "")
    }
  }

  // CAST from DateType

  // Date to Boolean/Byte/Short/Int/Long/Float/Double/Decimal casts always return NULL
  // in LEGACY mode. In ANSI and TRY mode, Spark throws AnalysisException at
  // query parsing time. Hence, ANSI and Try mode are disabled in tests

  test("cast DateType to BooleanType") {
    castTest(generateDates(), DataTypes.BooleanType, testAnsi = false, testTry = false)
  }

  test("cast DateType to ByteType") {
    castTest(generateDates(), DataTypes.ByteType, testAnsi = false, testTry = false)
  }

  test("cast DateType to ShortType") {
    castTest(generateDates(), DataTypes.ShortType, testAnsi = false, testTry = false)
  }

  test("cast DateType to IntegerType") {
    castTest(generateDates(), DataTypes.IntegerType, testAnsi = false, testTry = false)
  }

  test("cast DateType to LongType") {
    castTest(generateDates(), DataTypes.LongType, testAnsi = false, testTry = false)
  }

  test("cast DateType to FloatType") {
    castTest(generateDates(), DataTypes.FloatType, testAnsi = false, testTry = false)
  }

  test("cast DateType to DoubleType") {
    castTest(generateDates(), DataTypes.DoubleType, testAnsi = false, testTry = false)
  }

  test("cast DateType to DecimalType(10,2)") {
    castTest(
      generateDates(),
      DataTypes.createDecimalType(10, 2),
      testAnsi = false,
      testTry = false)
  }

  test("cast DateType to StringType") {
    // generateDates() covers: 1970-2027 sampled monthly, DST transition dates, and edge
    // cases including "999-01-01" (year < 1000, zero-padded to "0999-01-01") and
    // "12345-01-01" (year > 9999, no truncation). Date→String is timezone-independent.
    castTest(generateDates(), DataTypes.StringType)
  }

  test("cast DateType to TimestampType") {
    representativeTimezones.foreach { tz =>
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> tz) {
        castTest(generateDates(), DataTypes.TimestampType)
      }
    }
  }

  test("cast DateType to TimestampNTZType") {
    representativeTimezones.foreach { tz =>
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> tz) {
        castTimestampTest(generateDates(), DataTypes.TimestampNTZType, assertNative = true)
      }
    }
  }

  // CAST from TimestampType

  ignore("cast TimestampType to BooleanType") {
    // Arrow error: Cast error: Casting from Timestamp(Microsecond, Some("America/Los_Angeles")) to Boolean not supported
    castTest(generateTimestamps(), DataTypes.BooleanType)
  }

  ignore("cast TimestampType to ByteType") {
    // https://github.com/apache/datafusion-comet/issues/352
    // input: 2023-12-31 10:00:00.0, expected: 32, actual: null
    castTest(generateTimestamps(), DataTypes.ByteType)
  }

  ignore("cast TimestampType to ShortType") {
    // https://github.com/apache/datafusion-comet/issues/352
    // input: 2023-12-31 10:00:00.0, expected: -21472, actual: null
    castTest(generateTimestamps(), DataTypes.ShortType)
  }

  ignore("cast TimestampType to IntegerType") {
    // https://github.com/apache/datafusion-comet/issues/352
    // input: 2023-12-31 10:00:00.0, expected: 1704045600, actual: null
    castTest(generateTimestamps(), DataTypes.IntegerType)
  }

  test("cast TimestampType to LongType") {
    castTest(generateTimestampsExtended(), DataTypes.LongType)
  }

  ignore("cast TimestampType to FloatType") {
    // https://github.com/apache/datafusion-comet/issues/352
    // input: 2023-12-31 10:00:00.0, expected: 1.7040456E9, actual: 1.7040456E15
    castTest(generateTimestamps(), DataTypes.FloatType)
  }

  ignore("cast TimestampType to DoubleType") {
    // https://github.com/apache/datafusion-comet/issues/352
    // input: 2023-12-31 10:00:00.0, expected: 1.7040456E9, actual: 1.7040456E15
    castTest(generateTimestamps(), DataTypes.DoubleType)
  }

  ignore("cast TimestampType to DecimalType(10,2)") {
    // https://github.com/apache/datafusion-comet/issues/1280
    // Native cast invoked for unsupported cast from Timestamp(Microsecond, Some("Etc/UTC")) to Decimal128(10, 2)
    castTest(generateTimestamps(), DataTypes.createDecimalType(10, 2))
  }

  test("cast TimestampType to StringType") {
    castTest(generateTimestamps(), DataTypes.StringType)
  }

  test("cast TimestampType to DateType") {
    castTest(generateTimestamps(), DataTypes.DateType)
  }

  test("cast TimestampType to TimestampNTZType") {
    representativeTimezones.foreach { tz =>
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> tz) {
        castTimestampTest(generateTimestamps(), DataTypes.TimestampNTZType, assertNative = true)
      }
    }
  }

  // Complex Types

  test("cast StructType to StringType") {
    Seq(true, false).foreach { dictionaryEnabled =>
      withTempDir { dir =>
        val path = new Path(dir.toURI.toString, "test.parquet")
        makeParquetFileAllPrimitiveTypes(path, dictionaryEnabled = dictionaryEnabled, 10000)
        withParquetTable(path.toString, "tbl") {
          // primitives
          checkSparkAnswerAndOperator(
            "SELECT CAST(struct(_1, _2, _3, _4, _5, _6, _7, _8) as string) FROM tbl")
          // the same field, add _11 and _12 again when
          // https://github.com/apache/datafusion-comet/issues/2256 resolved
          checkSparkAnswerAndOperator("SELECT CAST(struct(_11, _12) as string) FROM tbl")
          // decimals
          // TODO add _16 when https://github.com/apache/datafusion-comet/issues/1068 is resolved
          checkSparkAnswerAndOperator("SELECT CAST(struct(_15, _17) as string) FROM tbl")
          // dates & timestamps
          checkSparkAnswerAndOperator("SELECT CAST(struct(_18, _19, _20) as string) FROM tbl")
          // named struct
          checkSparkAnswerAndOperator(
            "SELECT CAST(named_struct('a', _1, 'b', _2) as string) FROM tbl")
          // nested struct
          checkSparkAnswerAndOperator(
            "SELECT CAST(named_struct('a', named_struct('b', _1, 'c', _2)) as string) FROM tbl")
        }
      }
    }

    val nestedType =
      StructType(Seq(StructField("long_value", LongType), StructField("bool_value", BooleanType)))
    val structType = StructType(
      Seq(
        StructField("int_value", IntegerType),
        StructField("string_value", StringType),
        StructField("nested_value", nestedType)))
    val schema = StructType(Seq(StructField("a", structType)))
    val rows = Seq(
      Row(Row(1, "one", Row(10L, true))),
      Row(Row(null, "missing-int", Row(-2L, false))),
      Row(Row(3, null, null)),
      Row(null))

    castTest(spark.createDataFrame(rows.asJava, schema), StringType)
  }

  test("cast StructType to StructType") {
    Seq(true, false).foreach { dictionaryEnabled =>
      withTempDir { dir =>
        val path = new Path(dir.toURI.toString, "test.parquet")
        makeParquetFileAllPrimitiveTypes(path, dictionaryEnabled = dictionaryEnabled, 10000)
        withParquetTable(path.toString, "tbl") {
          checkSparkAnswerAndOperator(
            "SELECT CAST(CASE WHEN _1 THEN struct(_1, _2, _3, _4) ELSE null END as " +
              "struct<_1:string, _2:string, _3:string, _4:string>) FROM tbl")
        }
      }
    }

    val fromNestedType = StructType(Seq(StructField("inner_int", IntegerType)))
    val fromType = StructType(
      Seq(
        StructField("long_value", LongType),
        StructField("string_value", StringType),
        StructField("nested_value", fromNestedType)))
    val toNestedType = StructType(Seq(StructField("renamed_inner_long", LongType)))
    val toType = StructType(
      Seq(
        StructField("renamed_byte", ByteType),
        StructField("renamed_string", StringType),
        StructField("renamed_nested", toNestedType)))
    val schema = StructType(Seq(StructField("a", fromType)))
    val rows = Seq(
      Row(Row(1L, "one", Row(10))),
      Row(Row(127L, null, Row(-20))),
      Row(Row(null, "missing-long", null)),
      Row(null))

    castTest(spark.createDataFrame(rows.asJava, schema), toType)

    val overflowFromType = StructType(
      Seq(StructField("long_value", LongType), StructField("string_value", StringType)))
    val overflowToType = StructType(
      Seq(StructField("renamed_byte", ByteType), StructField("renamed_string", StringType)))
    val overflowSchema = StructType(Seq(StructField("a", overflowFromType)))
    val overflowRows = Seq(
      Row(Row(1L, "fits")),
      Row(Row(128L, "too-large")),
      Row(Row(-129L, "too-small")),
      Row(Row(null, "missing-long")),
      Row(null))

    castTest(
      spark.createDataFrame(overflowRows.asJava, overflowSchema),
      overflowToType,
      expectAnsiFailure = true)
  }

  test("cast StructType to StructType with different names") {
    withTable("tab1") {
      sql("""
           |CREATE TABLE tab1 (s struct<a: string, b: string>)
           |USING parquet
         """.stripMargin)
      sql("INSERT INTO TABLE tab1 SELECT named_struct('col1','1','col2','2')")
      checkSparkAnswerAndOperator(
        "SELECT CAST(s AS struct<field1:string, field2:string>) AS new_struct FROM tab1")
    }
  }

  test("cast to a struct with duplicate field names is unsupported") {
    val sourceType = StructType(Seq(StructField("p", IntegerType), StructField("q", IntegerType)))
    val duplicateTarget =
      StructType(Seq(StructField("x", IntegerType), StructField("x", IntegerType)))
    val uniqueTarget =
      StructType(Seq(StructField("x", IntegerType), StructField("y", IntegerType)))
    val reason = CometCast.duplicateStructFieldNamesReason

    Seq(
      sourceType -> duplicateTarget,
      DataTypes.NullType -> duplicateTarget,
      ArrayType(DataTypes.NullType) -> ArrayType(duplicateTarget),
      ArrayType(sourceType) -> ArrayType(duplicateTarget),
      MapType(StringType, sourceType) -> MapType(StringType, duplicateTarget)).foreach {
      case (fromType, toType) =>
        assert(
          CometCast.isSupported(fromType, toType, None, CometEvalMode.LEGACY) ==
            Unsupported(Some(reason)))
    }
    assert(
      CometCast
        .isSupported(sourceType, uniqueTarget, None, CometEvalMode.LEGACY)
        .isInstanceOf[Compatible])

  }

  test("cast between decimals with different precision and scale") {
    val rowData = Seq(
      Row(BigDecimal("12345.6789")),
      Row(BigDecimal("9876.5432")),
      Row(BigDecimal("123.4567")))
    val df = spark.createDataFrame(
      spark.sparkContext.parallelize(rowData),
      StructType(Seq(StructField("a", DataTypes.createDecimalType(10, 4)))))

    castTest(df, DecimalType(6, 2), expectAnsiFailure = true)
  }

  test("cast between decimals with higher precision than source") {
    // cast between Decimal(10, 2) to Decimal(10,4)
    castTest(generateDecimalsPrecision10Scale2(), DataTypes.createDecimalType(10, 4))
  }

  test("cast StringType to DecimalType with negative scale (allowNegativeScaleOfDecimal)") {
    // With allowNegativeScaleOfDecimal=true, Spark allows DECIMAL(p, s) where s < 0.
    // The value is rounded to the nearest 10^|s| — e.g. DECIMAL(10,-4) rounds to
    // the nearest 10000. This requires the legacy SQL parser config to be enabled.
    withSQLConf("spark.sql.legacy.allowNegativeScaleOfDecimal" -> "true") {
      val values =
        Seq("12500", "15000", "99990000", "-12500", "0", "0.001", "abc", null).toDF("a")
      // testTry=false: try_cast uses SQL string interpolation (toType.sql → "DECIMAL(10,-4)")
      // which the SQL parser rejects regardless of allowNegativeScaleOfDecimal.
      castTest(values, DataTypes.createDecimalType(10, -4), testTry = false)
      val fortyDigits = Seq("1" + "0" * 39).toDF("a")
      castTest(fortyDigits, DataTypes.createDecimalType(10, -35), testTry = false)

      withTempPath { dir =>
        val data = roundtripParquet(Seq("1." + "0" * 50).toDF("s"), dir)
        Seq(col("s"), col("s").cast(DecimalType(10, 0))).foreach { input =>
          checkSparkAnswerAndFallbackReason(
            data.filter(input.cast(DecimalType(10, -256)).cast("boolean")),
            "Decimal scale -256 does not fit in a signed byte")
        }
      }
    }
  }

  test("cast between decimals with negative precision") {
    // cast to negative scale
    checkSparkAnswerMaybeThrows(
      spark.sql("select a, cast(a as DECIMAL(10,-4)) from t order by a")) match {
      case (Some(expected: ParseException), Some(actual: ParseException)) =>
        assert(
          expected.getMessage.contains("PARSE_SYNTAX_ERROR") && actual.getMessage.contains(
            "PARSE_SYNTAX_ERROR"))
      case (expected, actual) =>
        fail(
          s"Expected Spark and Comet throw ParseException, but got Spark=$expected and Comet=$actual")
    }
  }

  test("cast between decimals with zero precision") {
    // cast between Decimal(10, 2) to Decimal(10,0)
    castTest(generateDecimalsPrecision10Scale2(), DataTypes.createDecimalType(10, 0))
  }

  test("cast ArrayType to StringType") {
    val hasIncompatibleType =
      (dt: DataType) => !CometScanTypeChecker().isTypeSupported(dt, "a", ListBuffer.empty)
    Seq(
      BooleanType,
      StringType,
      ByteType,
      IntegerType,
      LongType,
      ShortType,
      FloatType,
      DoubleType,
      BinaryType,
      DecimalType(10, 2),
      DecimalType(38, 18),
      DataTypes.TimestampNTZType).foreach { dt =>
      val input = generateArrays(100, dt)
      castTest(input, StringType, hasIncompatibleType = hasIncompatibleType(input.schema))
    }
  }

  test("cast ArrayType to StringType - float double binary edge cases") {
    def bytes(values: Int*): Array[Byte] = values.map(_.toByte).toArray

    def arrayInput(elementType: DataType, values: Seq[Any]): DataFrame = {
      val schema = StructType(Seq(StructField("a", ArrayType(elementType), true)))
      spark.createDataFrame(values.map(Row(_)).asJava, schema)
    }

    castTest(
      arrayInput(
        FloatType,
        Seq(
          Seq[Any](Float.MaxValue, Float.MinValue, Float.MinPositiveValue),
          Seq[Any](Float.NaN, Float.PositiveInfinity, Float.NegativeInfinity),
          Seq[Any](null, -0.0f, 0.0f),
          Seq.empty[Any],
          null)),
      StringType)

    castTest(
      arrayInput(
        DoubleType,
        Seq(
          Seq[Any](Double.MaxValue, Double.MinValue, Double.MinPositiveValue),
          Seq[Any](Double.NaN, Double.PositiveInfinity, Double.NegativeInfinity),
          Seq[Any](null, -0.0d, 0.0d),
          Seq.empty[Any],
          null)),
      StringType)

    castTest(
      arrayInput(
        BinaryType,
        Seq(
          Seq[Any](bytes(97, 98, 99), Array.empty[Byte]),
          Seq[Any](bytes(0, 1, 2, 127), bytes(-128, -1)),
          Seq[Any](null, bytes(0xff, 0xfe), bytes(10, 13)),
          Seq.empty[Any],
          null)),
      StringType)
  }

  test("cast ArrayType to ArrayType") {
    val types = Seq(
      BooleanType,
      StringType,
      ByteType,
      IntegerType,
      LongType,
      ShortType,
      FloatType,
      DoubleType,
      DecimalType(10, 2),
      DecimalType(38, 18),
      DateType,
      TimestampType,
      DataTypes.TimestampNTZType,
      BinaryType)
    testArrayCastMatrix(types, ArrayType(_), generateArrays(100, _))

    val schema = StructType(Seq(StructField("a", ArrayType(LongType))))
    val rows = Seq(
      Row(Seq[Any](1L, 127L, null)),
      Row(Seq[Any](128L)),
      Row(Seq[Any](-129L, 0L)),
      Row(Seq.empty[Any]),
      Row(null))

    castTest(
      spark.createDataFrame(rows.asJava, schema),
      ArrayType(ByteType),
      expectAnsiFailure = true)
  }

  test("cast MapType to MapType") {
    // https://github.com/apache/datafusion-comet/issues/4491
    // Native cast_map_to_map already handles the Parquet `key_value` vs
    // Spark `entries` field-name difference, so we only need to verify that
    // the planner routes Map→Map casts into it. The map column must be read
    // natively for the cast to be exercised by Comet, which only happens
    // under the V1 Parquet scan, so we pin USE_V1_SOURCE_LIST=parquet.
    val schema =
      StructType(Seq(StructField("a", MapType(IntegerType, IntegerType), nullable = true)))
    val rows = Range(0, 100).map { i =>
      if (i % 10 == 0) Row(null)
      else if (i % 7 == 0) Row(Map.empty[Int, Int])
      else Row(Map(i -> (i + 1), (i + 2) -> (i + 3)))
    }
    val input = spark.createDataFrame(rows.asJava, schema)

    withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> "parquet") {
      Seq(
        MapType(LongType, LongType),
        MapType(IntegerType, StringType),
        MapType(StringType, DoubleType)).foreach { toType =>
        castTest(input, toType)
      }
    }
  }

  test("TRY cast of a map key that can fail is Unsupported") {
    // https://github.com/apache/datafusion-comet/issues/5995
    def level(from: DataType, to: DataType, mode: EvalMode.Value = EvalMode.TRY) =
      CometCast.getSupportLevel(Cast(AttributeReference("m", from)(), to, None, mode))
    val narrowing = (MapType(LongType, IntegerType), MapType(IntegerType, IntegerType))
    val expected = Unsupported(Some(CometCast.tryCastNullMapKeyReason))
    assert(level(narrowing._1, narrowing._2) == expected)
    // Only TRY nulls a failing key. Legacy wraps and ANSI raises.
    Seq(EvalMode.LEGACY, EvalMode.ANSI).foreach { mode =>
      assert(level(narrowing._1, narrowing._2, mode).isInstanceOf[Compatible])
    }
    // A widening key cast cannot fail, and neither can these.
    assert(
      level(MapType(IntegerType, IntegerType), MapType(LongType, LongType))
        .isInstanceOf[Compatible])
    Seq(
      BooleanType -> IntegerType,
      IntegerType -> BooleanType,
      TimestampType -> LongType,
      TimestampType -> DateType,
      DoubleType -> FloatType,
      DecimalType(10, 2) -> FloatType,
      DecimalType(10, 2) -> DoubleType,
      StringType -> BinaryType,
      ArrayType(LongType) -> ArrayType(IntegerType)).foreach { case (from, to) =>
      assert(
        level(MapType(from, IntegerType), MapType(to, IntegerType)).isInstanceOf[Compatible],
        s"$from")
    }
    val structKey = (
      StructType(Seq(StructField("a", LongType))),
      StructType(Seq(StructField("a", IntegerType))))
    assert(
      level(MapType(structKey._1, IntegerType), MapType(structKey._2, IntegerType))
        .isInstanceOf[Compatible])
    // These have no native path, but are no longer refused for a null key, so they route through
    // the codegen dispatcher; the SQL fixture pins that with expect_dispatch(try_cast).
    Seq(BooleanType -> DecimalType(2, 0), IntegerType -> BinaryType, TimestampType -> BooleanType)
      .foreach { case (from, to) =>
        assert(
          level(MapType(from, IntegerType), MapType(to, IntegerType)) ==
            Unsupported(Some(s"Cast from $from to $to is not supported")),
          s"$from")
      }
    // A value cast that can fail only becomes a null value, so the map stays native.
    assert(
      level(MapType(IntegerType, LongType), MapType(LongType, IntegerType))
        .isInstanceOf[Compatible])
    // A map inside an array key can still get a null key.
    assert(
      level(
        MapType(ArrayType(MapType(LongType, IntegerType)), IntegerType),
        MapType(ArrayType(MapType(IntegerType, IntegerType)), IntegerType)) == expected)
    // A boolean key does not fit a decimal with no integral digits.
    assert(
      level(MapType(BooleanType, IntegerType), MapType(DecimalType(1, 1), IntegerType)) ==
        expected)
    // Date to timestamp is an upcast in Spark, but it overflows for extreme dates.
    assert(level(MapType(DateType, IntegerType), MapType(TimestampType, IntegerType)) == expected)
    // A map nested in an array and in a map value.
    assert(level(ArrayType(narrowing._1), ArrayType(narrowing._2)) == expected)
    assert(
      level(MapType(IntegerType, narrowing._1), MapType(IntegerType, narrowing._2)) == expected)
    // An earlier Incompatible struct field does not hide it (#6200).
    var negScaleType: DecimalType = null
    withSQLConf("spark.sql.legacy.allowNegativeScaleOfDecimal" -> "true") {
      negScaleType = DecimalType(7, -2)
    }
    withSQLConf("spark.sql.legacy.allowNegativeScaleOfDecimal" -> "false") {
      assert(
        level(
          StructType(Seq(StructField("a", negScaleType), StructField("m", narrowing._1))),
          StructType(Seq(StructField("a", StringType), StructField("m", narrowing._2)))) ==
          expected)
    }
  }

  test("cannotFail keeps main's answer for existing type pairs") {
    val numericWidening =
      Seq(ByteType, ShortType, IntegerType, LongType, FloatType, DoubleType)
    val integralDigits =
      Map[DataType, Int](ByteType -> 3, ShortType -> 5, IntegerType -> 10, LongType -> 20)
    def mainKeyCastCannotFail(from: DataType, to: DataType): Boolean =
      (from, to) match {
        case _ if from == to => true
        case (f, t) if numericWidening.contains(f) && numericWidening.contains(t) =>
          numericWidening.indexOf(f) < numericWidening.indexOf(t)
        case (f, t: DecimalType) if integralDigits.contains(f) =>
          t.precision - t.scale >= integralDigits(f)
        case (f: DecimalType, t: DecimalType) =>
          t.scale >= f.scale && t.precision - t.scale >= f.precision - f.scale
        case (_: NumericType | BooleanType | DateType | TimestampType, StringType) => true
        case _ => false
      }
    def mainCannotFail(from: DataType, to: DataType, mode: EvalMode.Value): Boolean = {
      val hasTimestamp = Seq(from, to).exists(
        SupportLevel.containsType(_, classOf[TimestampType], classOf[TimestampNTZType]))
      val dateToString = SupportLevel.containsType(from, classOf[DateType]) &&
        SupportLevel.containsType(to, classOf[StringType])
      def atomic(dt: DataType): Boolean = dt match {
        case _: NumericType | _: StringType | BooleanType | BinaryType | DateType => true
        case _ => false
      }
      !hasTimestamp && !dateToString && (mode match {
        case EvalMode.TRY => true
        case EvalMode.LEGACY if atomic(from) && atomic(to) => true
        case _ if from == StringType && to == BinaryType => true
        case _ => mainKeyCastCannotFail(from, to)
      })
    }
    val types = CometCast.supportedTypes ++ Seq(
      ArrayType(IntegerType),
      ArrayType(StringType),
      ArrayType(TimestampType),
      StructType(Seq(StructField("f", IntegerType))),
      StructType(Seq(StructField("f", StringType))),
      StructType(Seq(StructField("f", DateType))),
      MapType(IntegerType, IntegerType),
      MapType(StringType, IntegerType))
    for {
      from <- types
      to <- types
      mode <- Seq(EvalMode.LEGACY, EvalMode.ANSI, EvalMode.TRY)
    } {
      val cast = Cast(AttributeReference("a", from)(), to, None, mode)
      assert(
        CometCast.cannotFail(cast) == mainCannotFail(from, to, mode),
        s"cannotFail($from -> $to, $mode)")
    }
  }

  test("cast MapType propagates Incompatible from inner value cast") {
    // Negative-scale Decimal → String is Incompatible when
    // spark.sql.legacy.allowNegativeScaleOfDecimal is disabled (see canCastToString).
    // The Map arm must propagate that Incompatible up rather than silently
    // marking the whole Map → Map cast Compatible.
    // Note: DecimalType(7, -2) must be constructed while the config is enabled, because
    // the constructor itself checks the config and throws if negative scale is disallowed.
    var negScaleType: DecimalType = null
    withSQLConf("spark.sql.legacy.allowNegativeScaleOfDecimal" -> "true") {
      negScaleType = DecimalType(7, -2)
    }
    withSQLConf("spark.sql.legacy.allowNegativeScaleOfDecimal" -> "false") {
      assert(
        CometCast.isSupported(
          MapType(IntegerType, negScaleType),
          MapType(IntegerType, StringType),
          None,
          CometEvalMode.LEGACY) ==
          Incompatible(Some(CometCast.negativeScaleDecimalToStringReason)))
    }
  }

  test("cast MapType propagates Unsupported from nested value cast") {
    // Map<Int, Map<Int, Int>> → Map<Int, String>: the inner Map → String
    // cast is Unsupported, and that must propagate through the outer Map
    // arm rather than being silently swallowed.
    val innerFrom = MapType(IntegerType, IntegerType)
    val expectedMessage = s"Cast from $innerFrom to ${DataTypes.StringType} is not supported"
    assert(
      CometCast.isSupported(
        MapType(IntegerType, innerFrom),
        MapType(IntegerType, StringType),
        None,
        CometEvalMode.LEGACY) ==
        Unsupported(Some(expectedMessage)))
  }

  // https://github.com/apache/datafusion-comet/issues/6200
  // Nested isSupported used to return the first non-Compatible child, so an earlier
  // Incompatible (negative-scale decimal → string) could mask a later Unsupported.
  // Boolean → Decimal is Unsupported; that pair is used as the Unsupported child.
  test("struct to struct prefers Unsupported over Incompatible regardless of field order") {
    val (negScaleType, unsupportedTo) = nestedCastSupportFixtures()
    val unsupportedReason =
      Some(s"Cast from $BooleanType to $unsupportedTo is not supported")
    def struct(a: DataType, b: DataType): StructType =
      StructType(Seq(StructField("a", a), StructField("b", b)))
    withSQLConf("spark.sql.legacy.allowNegativeScaleOfDecimal" -> "false") {
      assert(
        CometCast.isSupported(
          struct(negScaleType, BooleanType),
          struct(StringType, unsupportedTo),
          None,
          CometEvalMode.TRY) == Unsupported(unsupportedReason))
      assert(
        CometCast.isSupported(
          struct(BooleanType, negScaleType),
          struct(unsupportedTo, StringType),
          None,
          CometEvalMode.TRY) == Unsupported(unsupportedReason))
    }
  }

  test("struct to string prefers Unsupported over Incompatible regardless of field order") {
    val (negScaleType, _) = nestedCastSupportFixtures()
    val unsupportedFrom = MapType(IntegerType, IntegerType)
    val unsupportedReason =
      Some(s"Cast from $unsupportedFrom to ${DataTypes.StringType} is not supported")
    def struct(a: DataType, b: DataType): StructType =
      StructType(Seq(StructField("a", a), StructField("b", b)))
    withSQLConf("spark.sql.legacy.allowNegativeScaleOfDecimal" -> "false") {
      assert(
        CometCast.isSupported(
          struct(negScaleType, unsupportedFrom),
          StringType,
          None,
          CometEvalMode.TRY) == Unsupported(unsupportedReason))
      assert(
        CometCast.isSupported(
          struct(unsupportedFrom, negScaleType),
          StringType,
          None,
          CometEvalMode.TRY) == Unsupported(unsupportedReason))
    }
  }

  test("map prefers Unsupported over Incompatible regardless of key/value order") {
    val (negScaleType, unsupportedTo) = nestedCastSupportFixtures()
    val unsupportedReason =
      Some(s"Cast from $BooleanType to $unsupportedTo is not supported")
    withSQLConf("spark.sql.legacy.allowNegativeScaleOfDecimal" -> "false") {
      assert(
        CometCast.isSupported(
          MapType(negScaleType, BooleanType),
          MapType(StringType, unsupportedTo),
          None,
          CometEvalMode.TRY) == Unsupported(unsupportedReason))
      assert(
        CometCast.isSupported(
          MapType(BooleanType, negScaleType),
          MapType(unsupportedTo, StringType),
          None,
          CometEvalMode.TRY) == Unsupported(unsupportedReason))
    }
  }

  test("cast ArrayType(DateType) to unsupported ArrayType routes through codegen dispatch") {
    // Boundary case rather than dispatch coverage: these pairs have no native cast, so all this
    // asserts is that `Unsupported` keeps the operator native via `CodegenDispatchFallback`
    // instead of falling back to Spark. Dispatch semantics belong in the codegen suites.
    val fromType = ArrayType(DateType)
    val unsupportedElementTypes =
      Seq(BooleanType, ByteType, ShortType, LongType, FloatType, DoubleType, DecimalType(10, 2))
    val input = generateArrays(100, DateType)

    withTempPath { dir =>
      val data = roundtripParquet(input, dir).coalesce(1)

      withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
        unsupportedElementTypes.foreach { toElementType =>
          val toType = ArrayType(toElementType)
          val expectedMessage = s"Cast from $fromType to $toType is not supported"

          assert(
            CometCast.isSupported(fromType, toType, None, CometEvalMode.LEGACY) ==
              Unsupported(Some(expectedMessage)))
          checkSparkAnswerAndOperator(data.select(col("a").cast(toType).as("converted")))
        }
      }
    }
  }

  test("cast StructType and MapType with DateType to numeric routes through codegen dispatch") {
    // LEGACY DATE to a numeric or boolean type is always null. `convert` folds the top-level cast
    // to a null literal, but a struct field or map value reaches the native cast, which returns
    // the day count for INT and fails for the other targets. Results are covered by
    // `cast_complex.sql`; this pins the support levels that keep those casts off the native path.
    def struct(dt: DataType): StructType = StructType(Seq(StructField("d", dt)))
    val nullResultTypes = Seq(
      BooleanType,
      ByteType,
      ShortType,
      IntegerType,
      LongType,
      FloatType,
      DoubleType,
      DecimalType(10, 2))
    nullResultTypes.foreach { toElementType =>
      Seq(
        struct(DateType) -> struct(toElementType),
        MapType(StringType, DateType) -> MapType(StringType, toElementType),
        ArrayType(struct(DateType)) -> ArrayType(struct(toElementType))).foreach {
        case (fromType, toType) =>
          val level = CometCast.isSupported(fromType, toType, None, CometEvalMode.LEGACY)
          assert(level.isInstanceOf[Unsupported], s"$fromType to $toType: $level")
      }
    }
    // Other DATE casts nested in a struct or map keep the support level of the element cast.
    Seq(TimestampType, DataTypes.TimestampNTZType, StringType).foreach { toElementType =>
      Seq(
        struct(DateType) -> struct(toElementType),
        MapType(StringType, DateType) -> MapType(StringType, toElementType)).foreach {
        case (fromType, toType) =>
          val level = CometCast.isSupported(fromType, toType, None, CometEvalMode.LEGACY)
          assert(level.isInstanceOf[Compatible], s"$fromType to $toType: $level")
      }
    }
  }

  // https://github.com/apache/datafusion-comet/issues/3906
  test("cast nested ArrayType to nested ArrayType") {
    val types = Seq(
      BooleanType,
      StringType,
      ByteType,
      IntegerType,
      LongType,
      ShortType,
      FloatType,
      DoubleType,
      DecimalType(10, 2),
      DecimalType(38, 18),
      DateType,
      TimestampType,
      BinaryType)
    testArrayCastMatrix(types, dt => ArrayType(ArrayType(dt)), dt => generateNestedArrays(20, dt))
  }

  // CAST from TimestampNTZType

  test("cast TimestampNTZType to StringType") {
    // TimestampNTZ is timezone-independent, so casting to string should produce
    // the same result regardless of the session timezone.
    for (tz <- representativeTimezones) {
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> tz) {
        castTest(generateTimestampNTZ(), DataTypes.StringType)
      }
    }
  }

  test("cast TimestampNTZType to DateType") {
    representativeTimezones.foreach { tz =>
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> tz) {
        castTimestampTest(generateTimestampNTZ(), DataTypes.DateType, assertNative = true)
      }
    }
  }

  test("cast TimestampNTZType to TimestampType") {
    representativeTimezones.foreach { tz =>
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> tz) {
        castTimestampTest(generateTimestampNTZ(), DataTypes.TimestampType, assertNative = true)
      }
    }
  }

  test("cast to and from VariantType matches Spark") {
    // VariantType has no native path in Comet and the codegen dispatcher cannot serialize it
    // either, so the operator falls back to Spark. Guarded on Spark 4.0+ (parse_json / VARIANT
    // are unavailable in 3.x).
    assume(CometSparkSessionExtensions.isSpark40Plus, "VariantType requires Spark 4.0+")
    withTable("variant_cast") {
      sql("CREATE TABLE variant_cast(id INT, s STRING) USING parquet")
      sql("""
          |INSERT INTO variant_cast VALUES
          |  (1, '{"a": 1}'),
          |  (2, '{"b": [1, 2, 3]}'),
          |  (3, cast(null as string))
          """.stripMargin)
      checkSparkAnswer(
        "SELECT id, CAST(parse_json(s) AS STRING) AS v FROM variant_cast ORDER BY id")
      checkSparkAnswer(
        "SELECT id, CAST(CAST(s AS VARIANT) AS STRING) AS v FROM variant_cast ORDER BY id")
    }
  }

  private def testArrayCastMatrix(
      elementTypes: Seq[DataType],
      wrapType: DataType => DataType,
      generateInput: DataType => DataFrame): Unit = {
    for (fromType <- elementTypes) {
      val input = generateInput(fromType)
      for (toType <- elementTypes) {
        val name = s"cast $fromType to $toType"
        val fromWrappedType = wrapType(fromType)
        val toWrappedType = wrapType(toType)
        if (fromType != toType &&
          testNames.contains(name) &&
          !tags
            .get(name)
            .exists(s => s.contains("org.scalatest.Ignore")) &&
          Cast.canCast(fromWrappedType, toWrappedType) &&
          isCompatible(fromWrappedType, toWrappedType, CometEvalMode.LEGACY)) {
          val ansiSupported =
            isCompatible(fromWrappedType, toWrappedType, CometEvalMode.ANSI)
          val trySupported =
            isCompatible(fromWrappedType, toWrappedType, CometEvalMode.TRY)
          castTest(input, toWrappedType, testAnsi = ansiSupported, testTry = trySupported)
        }
      }
    }
  }

  // DecimalType(10, -2) must be built while negative scale is allowed; the constructor
  // itself checks the config. Boolean → Decimal is the nested Unsupported child.
  private def nestedCastSupportFixtures(): (DecimalType, DecimalType) = {
    var negScaleType: DecimalType = null
    withSQLConf("spark.sql.legacy.allowNegativeScaleOfDecimal" -> "true") {
      negScaleType = DecimalType(10, -2)
    }
    (negScaleType, DecimalType(10, 2))
  }

  private def isCompatible(
      fromType: DataType,
      toType: DataType,
      evalMode: CometEvalMode.Value): Boolean =
    CometCast.isSupported(fromType, toType, None, evalMode) match {
      case Compatible(_, _) => true
      case _ => false
    }

  private def generateFloats(): DataFrame = {
    withNulls(gen.generateFloats(dataSize)).toDF("a")
  }

  private def generateSafeFloatValues(): Seq[Float] = {
    Seq(-123456.75f, -1.0f, 0.0f, 1.0f, 123456.75f)
  }

  private def generateDoubles(): DataFrame = {
    withNulls(gen.generateDoubles(dataSize)).toDF("a")
  }

  private def generateSafeDoubleValues(): Seq[Double] = {
    Seq(-123456.75d, -1.0d, 0.0d, 1.0d, 123456.75d)
  }

  private def generateBools(): DataFrame = {
    withNulls(Seq(true, false)).toDF("a")
  }

  private def generateBytes(): DataFrame = {
    withNulls(gen.generateBytes(dataSize)).toDF("a")
  }

  private def generateShorts(): DataFrame = {
    withNulls(gen.generateShorts(dataSize)).toDF("a")
  }

  private def generateInts(): DataFrame = {
    withNulls(gen.generateInts(dataSize)).toDF("a")
  }

  private def generateLongs(): DataFrame = {
    withNulls(gen.generateLongs(dataSize)).toDF("a")
  }

  private def generateSafeLongValues(): Seq[Long] = {
    Seq(-123456789L, -1L, 0L, 1L, 123456789L)
  }

  private def generateArrays(rowNum: Int, elementType: DataType): DataFrame = {
    val schema = StructType(Seq(StructField("a", ArrayType(elementType), true)))
    def buildRows(values: Seq[Any]): Seq[Row] = {
      Range(0, rowNum).map { i =>
        Row(
          Seq[Any](
            values(i % values.length),
            if (i % 3 == 0) null else values((i + 1) % values.length),
            values((i + 2) % values.length)))
      }
    }

    def withEdgeCaseRows(generatedRows: Seq[Row]): Seq[Row] = {
      val sampleValue =
        generatedRows.find(_.get(0) != null).flatMap(_.getSeq[Any](0).headOption).orNull
      Seq(Row(Seq(sampleValue, null, sampleValue)), Row(Seq.empty[Any]), Row(null)) ++
        generatedRows
    }

    elementType match {
      case DateType =>
        val stringSchema = StructType(Seq(StructField("a", ArrayType(StringType), true)))
        spark
          .createDataFrame(
            withEdgeCaseRows(buildRows(generateDateLiterals())).asJava,
            stringSchema)
          .select(col("a").cast(ArrayType(DateType)).as("a"))
      case TimestampType =>
        val stringSchema = StructType(Seq(StructField("a", ArrayType(StringType), true)))
        spark
          .createDataFrame(
            withEdgeCaseRows(buildRows(generateTimestampLiterals())).asJava,
            stringSchema)
          .select(col("a").cast(ArrayType(TimestampType)).as("a"))
      case dt if dt == DataTypes.TimestampNTZType =>
        val stringSchema = StructType(Seq(StructField("a", ArrayType(StringType), true)))
        spark
          .createDataFrame(
            withEdgeCaseRows(buildRows(generateTimestampLiterals())).asJava,
            stringSchema)
          .select(col("a").cast(ArrayType(DataTypes.TimestampNTZType)).as("a"))
      case FloatType =>
        spark.createDataFrame(
          withEdgeCaseRows(buildRows(generateSafeFloatValues())).asJava,
          schema)
      case DoubleType =>
        spark.createDataFrame(
          withEdgeCaseRows(buildRows(generateSafeDoubleValues())).asJava,
          schema)
      case LongType =>
        spark.createDataFrame(
          withEdgeCaseRows(buildRows(generateSafeLongValues())).asJava,
          schema)
      case BinaryType =>
        val values = generateBinary().collect().map(_.getAs[Array[Byte]]("a")).toSeq
        spark.createDataFrame(withEdgeCaseRows(buildRows(values)).asJava, schema)
      case _ =>
        spark.createDataFrame(withEdgeCaseRows(gen.generateRows(rowNum, schema)).asJava, schema)
    }
  }

  private def generateNestedArrays(rowNum: Int, elementType: DataType): DataFrame = {
    val schema = StructType(Seq(StructField("a", ArrayType(ArrayType(elementType)), true)))
    val innerArrays = generateArrays(rowNum, elementType)
      .collect()
      .map { row =>
        if (row.isNullAt(0)) {
          null
        } else {
          row.getSeq[Any](0)
        }
      }
      .toSeq

    def buildRows(values: Seq[Seq[Any]]): Seq[Row] = {
      Range(0, rowNum).map { i =>
        Row(
          Seq[Any](
            values(i % values.length),
            // Keep every third row's middle nested-array element null.
            if (i % 3 == 0) null else values((i + 1) % values.length),
            values((i + 2) % values.length)))
      }
    }

    val sampleValue = innerArrays.find(_ != null).orNull
    val rows = Seq(Row(Seq(sampleValue, null, sampleValue)), Row(Seq.empty[Any]), Row(null)) ++
      buildRows(innerArrays)
    spark.createDataFrame(rows.asJava, schema)
  }

  // https://github.com/apache/datafusion-comet/issues/2038
  test("test implicit cast to dictionary with case when and dictionary type") {
    withSQLConf("parquet.enable.dictionary" -> "true") {
      withParquetTable((0 until 10000).map(i => (i < 5000, "one")), "tbl") {
        val df = spark.sql("select case when (_1 = true) then _2 else '' end as aaa from tbl")
        checkSparkAnswerAndOperator(df)
      }
    }
  }

  private def generateDecimalsPrecision10Scale2(): DataFrame = {
    val values = Seq(
      BigDecimal("-99999999.999"),
      BigDecimal("-123456.789"),
      BigDecimal("-32768.678"),
      // Short Min
      BigDecimal("-32767.123"),
      BigDecimal("-128.12312"),
      // Byte Min
      BigDecimal("-127.123"),
      BigDecimal("0.0"),
      // Byte Max
      BigDecimal("127.123"),
      BigDecimal("128.12312"),
      BigDecimal("32767.122"),
      // Short Max
      BigDecimal("32768.678"),
      BigDecimal("123456.789"),
      BigDecimal("99999999.999"))
    generateDecimalsPrecision10Scale2(values)
  }

  private def generateDecimalsPrecision10Scale2(values: Seq[BigDecimal]): DataFrame = {
    withNulls(values).toDF("b").withColumn("a", col("b").cast(DecimalType(10, 2))).drop("b")
  }

  private def generateDecimalsPrecision15Scale5(): DataFrame = {
    val values = Seq(
      // just above Int.MAX_VALUE (2147483647) — overflows IntegerType
      BigDecimal("2147483648.12345"),
      BigDecimal("-2147483649.12345"),
      // fits in both int and long; exercises fractional truncation
      BigDecimal("123.45678"),
      BigDecimal("-123.45678"),
      // tiny non-zero — boolean must be true
      BigDecimal("0.00001"),
      BigDecimal("-0.00001"),
      BigDecimal("0.00000"))
    withNulls(values).toDF("b").withColumn("a", col("b").cast(DecimalType(15, 5))).drop("b")
  }

  private def generateDecimalsPrecision20Scale0(): DataFrame = {
    val values = Seq(
      // just above Long.MAX_VALUE (9223372036854775807) — overflows LongType
      BigDecimal("9223372036854775808"),
      BigDecimal("-9223372036854775809"),
      // overflows IntegerType, fits in LongType
      BigDecimal("2147483648"),
      BigDecimal("-2147483649"),
      BigDecimal("1"),
      BigDecimal("-1"),
      BigDecimal("0"))
    withNulls(values).toDF("b").withColumn("a", col("b").cast(DecimalType(20, 0))).drop("b")
  }

  private def generateDecimalsPrecision38Scale18(): DataFrame = {
    val values = Seq(
      BigDecimal("-99999999999999999999.999999999999"),
      BigDecimal("-9223372036854775808.234567"),
      // Long Min
      BigDecimal("-9223372036854775807.123123"),
      BigDecimal("-2147483648.123123123"),
      // Int Min
      BigDecimal("-2147483647.123123123"),
      BigDecimal("-123456.789"),
      BigDecimal("0.00000000000"),
      // Small-magnitude non-zero: adj_exp = -9 + 0 = -9 < -6, so LEGACY produces
      // scientific notation "1E-9" / "1.000000000E-9" rather than plain "0.000000001".
      BigDecimal("0.000000001"),
      BigDecimal("-0.000000001"),
      BigDecimal("123456.789"),
      // Int Max
      BigDecimal("2147483647.123123123"),
      BigDecimal("2147483648.123123123"),
      BigDecimal("9223372036854775807.123123"),
      // Long Max
      BigDecimal("9223372036854775808.234567"),
      BigDecimal("99999999999999999999.999999999999"))
    generateDecimalsPrecision38Scale18(values)
  }

  private def generateDecimalsPrecision38Scale18(values: Seq[BigDecimal]): DataFrame = {
    withNulls(values).toDF("a")
  }

  // https://github.com/apache/datafusion-comet/issues/5670: with 18 fractional digits, every
  // value of magnitude >= 0.01 has an unscaled representation above 2^53, so rounding the
  // unscaled value to a double before dividing by 10^18 lands one ulp away from Spark's
  // BigDecimal.doubleValue() / floatValue() for ordinary values such as these.
  private def generateDecimalsWithLargeUnscaledValues(): DataFrame = {
    generateDecimalsPrecision38Scale18(
      Seq(
        BigDecimal("12345.6789"),
        BigDecimal("-12345.6789"),
        BigDecimal("123456.789012"),
        BigDecimal("76543.21"),
        BigDecimal("-76543.21"),
        BigDecimal("577312.285583388355022308")))
  }

  private def generateDecimalsPrecision38Scale10(): DataFrame = {
    val values = Seq(
      // https://github.com/apache/datafusion-comet/issues/5670: just above the midpoint of the
      // floats 16777216 and 16777218. Its nearest double (16777217.0) is exactly that midpoint
      // and narrows to 16777216, whereas BigDecimal.floatValue() rounds once, to 16777218.
      BigDecimal("16777217.0000000001"),
      BigDecimal("-16777217.0000000001"),
      BigDecimal("16777216.9999999999"),
      BigDecimal("12345.6789"),
      BigDecimal("-12345.6789"),
      // unscaled value above 2^53
      BigDecimal("1234567.8901234567"),
      BigDecimal("0.0000000001"),
      BigDecimal("0"))
    withNulls(values).toDF("b").withColumn("a", col("b").cast(DecimalType(38, 10))).drop("b")
  }

  private def generateDateLiterals(): Seq[String] = {
    // add 1st, 10th, 20th of each month from epoch to 2027
    val sampledDates = (1970 to 2027).flatMap { year =>
      (1 to 12).flatMap { month =>
        Seq(1, 10, 20).map(day => f"$year-$month%02d-$day%02d")
      }
    }

    // DST transition dates (1970-2099) for US, EU, Australia
    val dstDates = (1970 to 2099).flatMap { year =>
      Seq(
        // spring forward
        s"$year-03-08",
        s"$year-03-09",
        s"$year-03-10",
        s"$year-03-11",
        s"$year-03-14",
        s"$year-03-15",
        s"$year-03-25",
        s"$year-03-26",
        s"$year-03-27",
        s"$year-03-28",
        s"$year-03-29",
        s"$year-03-30",
        s"$year-03-31",
        // April (Australia fall back)
        s"$year-04-01",
        s"$year-04-02",
        s"$year-04-03",
        s"$year-04-04",
        s"$year-04-05",
        // October (EU fall back and Australia spring forward)
        s"$year-10-01",
        s"$year-10-02",
        s"$year-10-03",
        s"$year-10-04",
        s"$year-10-05",
        s"$year-10-25",
        s"$year-10-26",
        s"$year-10-27",
        s"$year-10-28",
        s"$year-10-29",
        s"$year-10-30",
        s"$year-10-31",
        // US fall back
        s"$year-11-01",
        s"$year-11-02",
        s"$year-11-03",
        s"$year-11-04",
        s"$year-11-05",
        s"$year-11-06",
        s"$year-11-07",
        s"$year-11-08")
    }

    // Edge cases
    val edgeCases = Seq("1969-12-31", "2000-02-29", "999-01-01", "12345-01-01")
    (sampledDates ++ dstDates ++ edgeCases).distinct
  }

  private def generateDates(): DataFrame = {
    val values = generateDateLiterals()
    withNulls(values).toDF("b").withColumn("a", col("b").cast(DataTypes.DateType)).drop("b")
  }

  // Extended values are Timestamps that are outside dates supported chrono::DateTime and
  // therefore not supported by operations using it.
  private def generateTimestampsExtended(): DataFrame = {
    val values = Seq("290000-12-31T01:00:00+02:00")
    generateTimestamps().unionByName(
      values.toDF("str").select(col("str").cast(DataTypes.TimestampType).as("a")))
  }

  private def generateTimestampLiterals(): Seq[String] =
    Seq(
      "2024-01-01T12:34:56.123456",
      "2024-01-01T01:00:00Z",
      "9999-12-31T01:00:00-02:00",
      "2024-12-31T01:00:00+02:00")

  private def generateTimestamps(): DataFrame = {
    val values = generateTimestampLiterals()
    withNulls(values)
      .toDF("str")
      .withColumn("a", col("str").cast(DataTypes.TimestampType))
      .drop("str")
  }

  private def generateTimestampNTZ(): DataFrame = {
    val values = generateTimestampLiterals()
    withNulls(values)
      .toDF("str")
      .withColumn("a", col("str").cast(DataTypes.TimestampNTZType))
      .drop("str")
  }

  private def generateBinary(): DataFrame = {
    val r = new Random(0)
    val bytes = new Array[Byte](8)
    val values: Seq[Array[Byte]] = Range(0, dataSize).map(_ => {
      r.nextBytes(bytes)
      bytes.clone()
    })
    values.toDF("a")
  }

  private def withNulls[T](values: Seq[T]): Seq[Option[T]] = {
    values.map(v => Some(v)) ++ Seq(None)
  }

  private def castTimestampTest(input: DataFrame, toType: DataType, assertNative: Boolean) = {
    withTempPath { dir =>
      val data = roundtripParquet(input, dir).coalesce(1)
      data.createOrReplaceTempView("t")

      withSQLConf((SQLConf.ANSI_ENABLED.key, "false")) {
        // cast() should return null for invalid inputs when ansi mode is disabled
        val df = data.withColumn("converted", col("a").cast(toType))
        if (assertNative) {
          checkSparkAnswerAndOperator(df)
        } else {
          checkSparkAnswer(df)
        }

        // try_cast() should always return null for invalid inputs
        val df2 = spark.sql(s"select try_cast(a as ${toType.sql}) from t")
        checkSparkAnswer(df2)
      }

      // with ANSI enabled, we should produce the same exception as Spark
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
        val df = data.withColumn("converted", col("a").cast(toType))
        checkSparkAnswerMaybeThrows(df) match {
          case (None, None) =>
          // both succeeded, results already compared
          case (None, Some(e)) =>
            throw e
          case (Some(e), None) =>
            val msg = if (e.getCause != null) e.getCause.getMessage else e.getMessage
            fail(s"Comet should have failed with $msg")
          case (Some(sparkException), Some(cometException)) =>
            val sparkMessage =
              if (sparkException.getCause != null) sparkException.getCause.getMessage
              else sparkException.getMessage
            val cometMessage =
              if (cometException.getCause != null) cometException.getCause.getMessage
              else cometException.getMessage
            if (CometSparkSessionExtensions.isSpark40Plus) {
              assert(sparkMessage.contains("SQLSTATE"))
              assert(
                sparkMessage.startsWith(
                  cometMessage.substring(0, math.min(40, cometMessage.length))))
            } else {
              assert(cometMessage == sparkMessage)
            }
        }
        // try_cast()
        val dfTryCast = spark.sql(s"select try_cast(a as ${toType.sql}) from t")
        checkSparkAnswer(dfTryCast)
      }
    }
  }

  private def castTest(
      input: DataFrame,
      toType: DataType,
      hasIncompatibleType: Boolean = false,
      testAnsi: Boolean = true,
      testTry: Boolean = true,
      expectAnsiFailure: Boolean = false,
      useDataFrameDiff: Boolean = false): Unit = {

    withTempPath { dir =>
      val data = roundtripParquet(input, dir).coalesce(1)
      val dataWithRowId = data.withColumn("__row_id", monotonically_increasing_id())

      withSQLConf((SQLConf.ANSI_ENABLED.key, "false")) {
        // cast() should return null for invalid inputs when ansi mode is disabled
        val df = dataWithRowId
          .select(col("__row_id"), col("a"), col("a").cast(toType).as("casted"))
          .orderBy(col("__row_id"))
          .drop("__row_id")
        if (useDataFrameDiff) {
          assertDataFrameEqualsWithExceptions(df, assertCometNative = !hasIncompatibleType)
        } else {
          if (hasIncompatibleType) {
            checkSparkAnswer(df)
          } else {
            checkSparkAnswerAndOperator(df)
          }
        }

        if (testTry) {
          val df2 = tryCastWithRowId(dataWithRowId, toType)
          if (hasIncompatibleType) {
            checkSparkAnswer(df2)
          } else {
            if (useDataFrameDiff) {
              assertDataFrameEqualsWithExceptions(df2, assertCometNative = !hasIncompatibleType)
            } else {
              checkSparkAnswerAndOperator(df2)
            }
          }
        }
      }

      if (testAnsi) {
        // with ANSI enabled, we should produce the same exception as Spark
        withSQLConf(
          SQLConf.ANSI_ENABLED.key -> "true",
          CometConf.getExprAllowIncompatConfigKey(classOf[Cast]) -> "true") {

          // cast() should throw exception on invalid inputs when ansi mode is enabled
          val df = dataWithRowId
            .select(col("__row_id"), col("a"), col("a").cast(toType).as("converted"))
            .orderBy(col("__row_id"))
            .drop("__row_id")
          if (expectAnsiFailure) {
            assert(!hasIncompatibleType, "Expected ANSI failures must use Comet native execution")
            checkCometOperators(stripAQEPlan(df.queryExecution.executedPlan))
          }
          val res = if (useDataFrameDiff) {
            assertDataFrameEqualsWithExceptions(df, assertCometNative = !hasIncompatibleType)
          } else {
            checkSparkAnswerMaybeThrows(df)
          }
          if (expectAnsiFailure) {
            assert(res._1.isDefined, "Expected Spark ANSI cast to fail")
            assert(res._2.isDefined, "Expected Comet ANSI cast to fail")
          }
          res match {
            case (None, None) =>
            // neither system threw an exception
            case (None, Some(e)) =>
              throw e
            case (Some(e), None) =>
              // Spark failed but Comet succeeded
              fail(s"Comet should have failed with ${e.getCause.getMessage}")
            case (Some(sparkException), Some(cometException)) =>
              // both systems threw an exception so we make sure they are the same
              val sparkMessage =
                if (sparkException.getCause != null) sparkException.getCause.getMessage
                else sparkException.getMessage
              val cometMessage =
                if (cometException.getCause != null) cometException.getCause.getMessage
                else cometException.getMessage
              if (CometSparkSessionExtensions.isSpark40Plus) {
                // for Spark 4 we expect to sparkException carries the message
                assert(sparkMessage.contains("SQLSTATE"))
                // we compare a subset of the error message. Comet grabs the query
                // context eagerly so it displays the call site at the
                // line of code where the cast method was called, whereas spark grabs the context
                // lazily and displays the call site at the line of code where the error is checked.
                assert(
                  sparkMessage.startsWith(
                    cometMessage.substring(0, math.min(40, cometMessage.length))))
              } else {
                // For Spark 3.x we expect to reproduce the error message exactly.
                assert(cometMessage == sparkMessage)
              }
          }
        }

        if (testTry) {
          val df2 = tryCastWithRowId(dataWithRowId, toType)
          if (useDataFrameDiff) {
            assertDataFrameEqualsWithExceptions(df2, assertCometNative = !hasIncompatibleType)
          } else {
            if (hasIncompatibleType) {
              checkSparkAnswer(df2)
            } else {
              checkSparkAnswerAndOperator(df2)
            }
          }
        }
      }
    }
  }

  private def tryCastWithRowId(dataWithRowId: DataFrame, toType: DataType): DataFrame = {
    dataWithRowId.createOrReplaceTempView("t")
    // try_cast() should always return null for invalid inputs
    // not using spark DSL since `try_cast` is only available from Spark 4.x
    spark
      .sql(s"select __row_id, a, try_cast(a as ${toType.sql}) as casted from t order by __row_id")
      .drop("__row_id")
  }

  private def roundtripParquet(df: DataFrame, tempDir: File): DataFrame = {
    val filename = new File(tempDir, s"castTest_${System.currentTimeMillis()}.parquet").toString
    df.write.mode(SaveMode.Overwrite).parquet(filename)
    spark.read.parquet(filename)
  }
}
