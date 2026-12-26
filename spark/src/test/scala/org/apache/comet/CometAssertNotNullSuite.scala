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

import scala.util.{Success, Try}

import org.apache.spark.sql.{Column, CometTestBase, DataFrame}
import org.apache.spark.sql.catalyst.expressions.{And, CaseWhen, Cast, CreateNamedStruct, Divide, GetStructField, GreaterThan, If, IsNotNull, IsNull, Literal, Or}
import org.apache.spark.sql.catalyst.expressions.objects.AssertNotNull
import org.apache.spark.sql.comet.execution.shuffle.CometShuffleExchangeExec
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.functions.{col, length, max, sum, transform}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DoubleType, IntegerType, NullType}

import org.apache.comet.serde.CometAssertNotNull

/**
 * `AssertNotNull` is a `NonSQLExpression`, so SQL file tests cannot call it. These tests build it
 * through the DataFrame API, as Spark's encoders and V2 table writes do.
 */
class CometAssertNotNullSuite extends CometTestBase {

  private val allTypes = """SELECT * FROM VALUES
    (true, cast(-128 AS TINYINT), 2147483647, cast(-9223372036854775808 AS BIGINT),
      cast('NaN' AS FLOAT), cast('-Infinity' AS DOUBLE),
      cast('99999999999999999999.999999999999999999' AS DECIMAL(38, 18)),
      cast(-0.01 AS DECIMAL(10, 2)), '你好, 世界', cast('こんにちは' AS BINARY),
      DATE '0001-01-01', TIMESTAMP '1900-01-01 00:00:00 UTC',
      TIMESTAMP_NTZ '9999-12-31 23:59:59.999999',
      array(1, NULL), array(named_struct('x', cast(NULL AS INT), 'm', map('k', 1))),
      map('ключ', array(1, NULL)),
      named_struct('a', NULL, 'b', array(named_struct('c', 'é')),
        'm', map('k', cast(NULL AS INT)))),
    (false, cast(127 AS TINYINT), -2147483648, cast(9223372036854775807 AS BIGINT),
      cast(-0.0 AS FLOAT), cast(1e308 AS DOUBLE),
      cast('-99999999999999999999.999999999999999999' AS DECIMAL(38, 18)),
      cast(99999999.99 AS DECIMAL(10, 2)), '', cast('' AS BINARY),
      DATE '9999-12-31', TIMESTAMP '2262-04-11 23:47:16.854775 UTC',
      TIMESTAMP_NTZ '0001-01-01 00:00:00',
      array(), array(), map(), named_struct('a', 1, 'b', array(), 'm', map()))
    AS t(b, i8, i32, i64, f, d, dec38, dec10, s, bin, dt, ts, ntz, arr, arr_st, m, st)"""

  private def assertNotNull(df: DataFrame, column: String, path: Seq[String]): Column =
    getColumnFromExpression(AssertNotNull(columnExpression(df.col(column)), path))

  /**
   * Comet runs the check natively only where an operator reads every row, as a write does. A
   * shuffle on top is the simplest such reader.
   */
  private def readInFull(df: DataFrame): DataFrame = df.repartition(1)

  private def checkNative(df: => DataFrame): (SparkPlan, SparkPlan) =
    checkSparkAnswerAndImpl(readInFull(df), native = Seq("assertnotnull"))

  private val partlyChecked = CometAssertNotNull.PartlyCheckedRowsReason

  /** Both engines fail with the same exception class and message, and Comet fails natively. */
  private def assertSameNotNullError(query: => DataFrame, checkNative: Boolean = true): Unit = {
    val df = readInFull(query)
    if (checkNative) {
      val plan = stripAQEPlan(df.queryExecution.executedPlan)
      checkCometOperators(plan)
      assertExpressionImpl(plan, native = Seq("assertnotnull"), dispatched = Nil)
    }
    checkSparkAnswerMaybeThrows(df) match {
      case (Some(sparkError), Some(cometError)) =>
        assertSameNotNullViolation(sparkError, cometError)
      case result => fail(s"Expected both Spark and Comet to fail, got $result")
    }
  }

  /** `query(passing)` matches Spark natively, and `query("true")` fails as Spark does. */
  private def checkPassesAndFails(passing: String)(query: String => DataFrame): Unit = {
    checkNative(query(passing))
    assertSameNotNullError(query("true"))
  }

  test("AssertNotNull returns non-null values of every type natively") {
    withTempPath { dir =>
      // Spark 3.5 refuses to write dates before 1582 unless told not to rebase them.
      withSQLConf(
        SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key -> "CORRECTED",
        SQLConf.PARQUET_INT96_REBASE_MODE_IN_WRITE.key -> "CORRECTED") {
        sql(allTypes).write.parquet(dir.getCanonicalPath)
      }
      withParquetTable(dir.getCanonicalPath, "tbl") {
        val df = spark.table("tbl")
        checkNative(df.select(df.columns.toSeq.map(c => assertNotNull(df, c, Seq(c)).as(c)): _*))
      }
    }
  }

  test("AssertNotNull fails with Spark's error on a NULL") {
    val input = sql("""SELECT * FROM VALUES
      (1, 'a', named_struct('x', 1), array(1), map('k', 1)),
      (2, 'b', named_struct('x', 2), array(CAST(NULL AS INT)), map('k', CAST(NULL AS INT))),
      (3, NULL, named_struct('x', NULL), array(3), map('k', 3)),
      (NULL, 'd', NULL, NULL, NULL),
      (5, 'e', named_struct('x', 5), array(5), map('k', 5)) AS t(i, s, st, arr, m)""")
    withTempPath { dir =>
      input.repartition(1).write.parquet(dir.getCanonicalPath)
      withParquetTable(dir.getCanonicalPath, "tbl") {
        // A batch size of 2 puts each NULL in a later batch than the first.
        withSQLConf(CometConf.COMET_BATCH_SIZE.key -> "2") {
          for ((column, path) <- Seq(
              "i" -> Seq("i"),
              "s" -> Seq("top level Product or row object"),
              "st" -> Seq("s", "a"),
              "arr" -> Seq("arr"),
              "m" -> Seq("m"),
              "i" -> Seq("列_1", "😀 field"))) {
            assertSameNotNullError {
              val df = spark.table("tbl")
              df.select(assertNotNull(df, column, path))
            }
          }
          // NULLs inside a non-null struct, array or map pass; only the value itself is checked.
          val df = spark.table("tbl").where("i IS NOT NULL")
          checkNative(df.select(Seq("st", "arr", "m").map(c => assertNotNull(df, c, Seq(c))): _*))
        }
      }
    }
  }

  test("AssertNotNull in a branch Spark does not take is not evaluated") {
    val input = sql("""SELECT * FROM VALUES
      (1, named_struct('a', 1, 'b', 'x')),
      (-1, NULL),
      (2, named_struct('a', 2, 'b', NULL)) AS t(i, st)""")
    withTempPath { dir =>
      // One file, so the skipped NULL row shares a batch with rows the check does run on.
      input.repartition(1).write.parquet(dir.getCanonicalPath)
      withParquetTable(dir.getCanonicalPath, "tbl") {
        val df = spark.table("tbl")
        val st = columnExpression(df.col("st"))
        val checkedA = AssertNotNull(GetStructField(st, 0, Some("a")), Seq("st", "a"))
        // How Spark writes a nullable struct into a struct column with a NOT NULL field. Its NULL
        // branch has the target type, where field `a` is not nullable.
        val struct =
          CreateNamedStruct(
            Seq(Literal("a"), checkedA, Literal("b"), GetStructField(st, 1, Some("b"))))
        val rebuilt = If(IsNull(st), Literal(null, struct.dataType), struct)
        checkNative(df.select(getColumnFromExpression(rebuilt)))

        val caseWhen =
          CaseWhen(
            Seq(GreaterThan(columnExpression(df.col("i")), Literal(0)) -> checkedA),
            Some(Literal(0)))
        checkNative(df.select(getColumnFromExpression(caseWhen)))

        // AND and OR evaluate their right side only for rows the left side has not decided.
        val positive = GreaterThan(checkedA, Literal(0))
        checkNative(df.select(getColumnFromExpression(And(IsNotNull(st), positive))))
        checkNative(df.select(getColumnFromExpression(Or(IsNull(st), positive))))
      }
    }
  }

  // Spark's write plans put the check right before the shuffle that feeds the writer.
  test("AssertNotNull feeds native shuffle and aggregation") {
    withParquetTable((0 until 100).map(i => (i, s"k${i % 7}")), "tbl") {
      val df = spark.table("tbl")
      val checked =
        df.select(
          assertNotNull(df, "_1", Seq("_1")).as("v"),
          assertNotNull(df, "_2", Seq("_2")).as("k"))
      val (_, cometPlan) = checkNative(checked.repartition(4, col("k")))
      assert(
        collect(cometPlan) { case s: CometShuffleExchangeExec => s }.nonEmpty,
        s"expected native shuffle in:\n$cometPlan")
      // An aggregate may read a column for only some rows, so the check under it stays in Spark.
      checkSparkAnswerAndFallbackReason(checked.groupBy("k").agg(sum("v")), partlyChecked)
    }
    // A NULL reaching the check fails the native shuffle write with Spark's error.
    withParquetTable((0 until 100).map(i => (i, if (i == 57) null else s"k${i % 7}")), "nulls") {
      assertSameNotNullError {
        val df = spark.table("nulls")
        df.select(
          assertNotNull(df, "_1", Seq("_1")).as("v"),
          assertNotNull(df, "_2", Seq("_2")).as("k"))
          .repartition(4, col("k"))
      }
    }
  }

  test("AssertNotNull checks the value its child computes") {
    withParquetTable(Seq((1, 1), (2, 0), (3, 3)), "tbl") {
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
        // 2.0 / 0.0 is NULL without ANSI, from inputs that are not NULL.
        checkPassesAndFails("_2 != 0") { predicate =>
          val df = spark.table("tbl").where(predicate)
          val ratio =
            Divide(
              Cast(columnExpression(df.col("_1")), DoubleType),
              Cast(columnExpression(df.col("_2")), DoubleType))
          df.select(getColumnFromExpression(AssertNotNull(ratio, Seq("ratio"))))
        }
      }
    }
  }

  test("AssertNotNull on an empty input and on a NULL literal") {
    withParquetTable(Seq((1, "a"), (2, "b"), (3, null)), "tbl") {
      // With no row there is nothing to check. The filter may leave no batch at all, so the
      // Rust tests cover a NULL constant over an empty batch.
      for (dataType <- Seq(IntegerType, NullType)) {
        checkPassesAndFails("_1 > 10") { predicate =>
          spark
            .table("tbl")
            .where(predicate)
            .select(getColumnFromExpression(AssertNotNull(Literal(null, dataType), Seq("c"))))
        }
      }
      // A filter that removes the NULLs first leaves nothing to fail on.
      val df = spark.table("tbl").where("_2 IS NOT NULL")
      checkNative(df.select(assertNotNull(df, "_2", Seq("_2"))))
    }
  }

  test("AssertNotNull on a low-cardinality string column") {
    withTempPath { dir =>
      // Few distinct values, so Parquet writes the column with a dictionary. The scan may decode
      // it; the Rust tests cover a dictionary array that reaches the check.
      spark
        .range(1000)
        .selectExpr(
          "id",
          "CASE WHEN id = 999 THEN NULL WHEN id % 2 = 0 THEN 'ä' ELSE '日本' END AS s")
        .repartition(1)
        .write
        .parquet(dir.getCanonicalPath)
      withParquetTable(dir.getCanonicalPath, "tbl") {
        checkPassesAndFails("id < 999") { predicate =>
          val df = spark.table("tbl").where(predicate)
          df.select(assertNotNull(df, "s", Seq("s")))
        }
      }
    }
  }

  test("AssertNotNull inside a lambda matches Spark") {
    // How Spark writes array<int> into a column of array<int NOT NULL>.
    withParquetTable(Seq((1, Seq(Option(1), Option(2))), (2, Seq(Option(3), None))), "tbl") {
      def checked(predicate: String): DataFrame =
        spark
          .table("tbl")
          .where(predicate)
          .select(transform(
            col("_2"),
            x =>
              getColumnFromExpression(AssertNotNull(columnExpression(x), Seq("_2", "element")))))
      // The lambda runs in Comet through the JVM codegen dispatcher, not as a native expression.
      checkSparkAnswerAndImpl(readInFull(checked("_1 = 1")), dispatched = Seq("transform"))
      val failing = stripAQEPlan(readInFull(checked("true")).queryExecution.executedPlan)
      checkCometOperators(failing)
      assertExpressionImpl(failing, native = Nil, dispatched = Seq("transform"))
      assertSameNotNullError(checked("true"), checkNative = false)
    }
  }

  test("AssertNotNull under a LIMIT checks only the rows the limit reads") {
    withTempPath { dir =>
      // One file in id order, so the limit reads rows in order and stops well before the NULL in
      // row 57.
      spark
        .range(100)
        .selectExpr("CAST(IF(id = 57, NULL, id) AS INT) AS v")
        .coalesce(1)
        .write
        .parquet(dir.getCanonicalPath)
      withParquetTable(dir.getCanonicalPath, "tbl") {
        for (aqe <- Seq(true, false)) {
          withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString) {
            val df = spark.table("tbl")
            val checked = df.select(assertNotNull(df, "v", Seq("v")).as("v")).limit(5)
            // A collect limit, and a local limit, which Spark puts under a global limit.
            checkSparkAnswerAndFallbackReason(checked, partlyChecked)
            checkSparkAnswerAndFallbackReason(checked.agg(sum("v")), partlyChecked)
          }
        }
      }
    }
  }

  test("AssertNotNull after a sort with a LIMIT checks only the top rows") {
    // Several files, so the top rows come from more than one partition. The NULL sorts last.
    withParquetTable((0 until 100).map(i => Tuple1(if (i == 42) None else Some(i))), "tbl") {
      val df = spark.table("tbl")
      val sorted = df.orderBy(col("_1").asc_nulls_last)
      val checked = sorted.select(assertNotNull(sorted, "_1", Seq("_1")).as("v"))
      checkSparkAnswerAndFallbackReason(checked.limit(5), partlyChecked)
      checkSparkAnswerAndFallbackReason(checked.limit(5).offset(2), partlyChecked)
      // The NULL sorts first, into the OFFSET rows, which Spark skips before projecting.
      val nullsFirst = df.orderBy(col("_1").asc_nulls_first)
      checkSparkAnswerAndFallbackReason(
        nullsFirst.select(assertNotNull(nullsFirst, "_1", Seq("_1")).as("v")).limit(5).offset(1),
        partlyChecked)
    }
    // Spark projects only the global top rows. With the five-way local parallelism, row 20 leads a
    // partition, so it is in that top 5 but not the global top 5. Row 1 is one of the OFFSET rows.
    withParquetTable(
      (0 until 100).map(i => (i, if (i == 1 || i == 20) None else Some(i))),
      "t2") {
      val sorted = spark.table("t2").orderBy("_1")
      val checked = sorted.select(assertNotNull(sorted, "_2", Seq("_2")).as("v"))
      checkSparkAnswerAndFallbackReason(checked.limit(5).offset(2), partlyChecked)
    }
  }

  test("AssertNotNull planned below an OFFSET stays in Spark") {
    withTempPath { dir =>
      // One file in id order, with the NULL in the first row, which the OFFSET skips.
      spark
        .range(10)
        .selectExpr("CAST(IF(id = 0, NULL, id) AS INT) AS v")
        .coalesce(1)
        .write
        .parquet(dir.getCanonicalPath)
      withParquetTable(dir.getCanonicalPath, "tbl") {
        // coalesce(1) leaves nothing to shuffle before the OFFSET, so Spark projects only the
        // rows the OFFSET keeps. The aggregate keeps the OFFSET off the root, where a collect
        // would read every row.
        val df = spark.table("tbl").coalesce(1)
        val checked = df.select(assertNotNull(df, "v", Seq("v")).as("v"))
        for (limited <- Seq(checked.offset(1), checked.limit(3).offset(1))) {
          checkSparkAnswerAndFallbackReason(limited.agg(sum("v")), partlyChecked)
        }
      }
    }
  }

  // Spark merges a check over an aggregate into the aggregate's result expressions, as it does for
  // a write of GROUP BY.
  test("AssertNotNull folded into an aggregate with no LIMIT runs in the Comet aggregate") {
    withParquetTable((0 until 20).map(i => (i % 5, i)), "tbl") {
      val grouped = spark.table("tbl").groupBy("_1").agg(sum("_2").as("s"))
      val checked = grouped.select(assertNotNull(grouped, "_1", Seq("k")).as("k"), col("s"))
      // Spark checks every group here too, so the aggregate stays in Comet.
      checkSparkAnswerAndOperator(readInFull(checked))
    }
    // A NULL group fails the native aggregate with Spark's error.
    withParquetTable((0 until 20).map(i => (if (i == 7) None else Some(i % 5), i)), "nulls") {
      assertSameNotNullError {
        val grouped = spark.table("nulls").groupBy("_1").agg(sum("_2").as("s"))
        grouped.select(assertNotNull(grouped, "_1", Seq("k")).as("k"), col("s"))
      }
    }
  }

  test("AssertNotNull folded into an aggregate under a LIMIT checks only the groups it reads") {
    withTempPath { dir =>
      // max over a string makes Spark use a sort aggregate, and one shuffle partition makes it
      // emit the groups in key order. Column s is NULL only in group 50, which LIMIT 5 never
      // reads. It is not the last group, which the native aggregate would hold back anyway.
      // Column s0 is NULL only in group 0, the one OFFSET 1 drops.
      spark
        .range(100)
        .selectExpr(
          "CAST(id AS INT) AS k",
          "IF(id = 50, NULL, CAST(id AS STRING)) AS s",
          "IF(id = 0, NULL, CAST(id AS STRING)) AS s0")
        .write
        .parquet(dir.getCanonicalPath)
      withParquetTable(dir.getCanonicalPath, "tbl") {
        withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
          def checked(column: String): DataFrame = {
            val grouped = spark.table("tbl").groupBy("k").agg(max(column).as("m"))
            grouped.select(col("k"), assertNotNull(grouped, "m", Seq("m")).as("m"))
          }
          val lengths = sum(length(col("m")))
          // A collect limit, and a local limit, which the aggregate above keeps off the root.
          for (limited <- Seq(checked("s").limit(5), checked("s").limit(5).agg(lengths))) {
            checkSparkAnswerAndFallbackReason(limited, partlyChecked)
          }
          // An OFFSET with no local limit under it. A sort aggregate with grouping keys has no
          // generated code, so Spark checks the skipped group too. Comet still leaves the
          // aggregate to Spark and fails the same way.
          withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
            val offset = checked("s0").offset(1).agg(lengths)
            val plan = offset.queryExecution.executedPlan
            assert(
              new ExtendedExplainInfo()
                .getFallbackReasons(plan)
                .exists(_.contains(partlyChecked)),
              plan)
            checkSparkAnswerMaybeThrows(offset) match {
              case (None, None) =>
              case (Some(sparkError), Some(cometError)) =>
                assertSameNotNullViolation(sparkError, cometError)
              case result => fail(s"Expected the same outcome as Spark, got $result")
            }
          }
        }
      }
    }
  }

  test("AssertNotNull runs natively only under an operator that reads every row") {
    withParquetTable((0 until 10).map(i => Tuple1(i)), "tbl") {
      val df = spark.table("tbl")
      val checked = df.select(assertNotNull(df, "_1", Seq("_1")).as("v"))
      checkSparkAnswerAndImpl(checked.repartition(2, col("v")), native = Seq("assertnotnull"))
      // A global sort shuffles its input first.
      checkSparkAnswerAndImpl(checked.sort("v"), native = Seq("assertnotnull"))
      // A caller of the plan, such as take or a scalar subquery, can stop reading early. A sort
      // reads all of its input only once something pulls it, so it does not help.
      checkSparkAnswerAndFallbackReason(checked, partlyChecked)
      checkSparkAnswerAndFallbackReason(checked.sortWithinPartitions("v"), partlyChecked)
      checkSparkAnswerAndFallbackReason(checked.where("v > 2"), partlyChecked)
    }
  }

  test("AssertNotNull from an encoder leaves a typed filter to the codegen dispatcher") {
    import testImplicits._
    withParquetTable((0 until 10).map(i => (i.toLong, i % 2 == 0)), "tbl") {
      // The deserializer checks each nullable primitive column. Comet runs it through the JVM,
      // as before it had a native AssertNotNull, so the filter stays in Comet.
      val df = spark.table("tbl").as[(Long, Boolean)].filter(_._2).toDF()
      val (_, plan) = checkSparkAnswerAndOperator(df)
      assert(
        plan.exists(_.expressions.exists(_.exists(_.isInstanceOf[AssertNotNull]))),
        s"expected the encoder's check in:\n$plan")
    }
  }

  test("AssertNotNull falls back when disabled") {
    withParquetTable(Seq(Tuple1(1)), "tbl") {
      withSQLConf(CometConf.getExprEnabledConfigKey("AssertNotNull") -> "false") {
        val df = spark.table("tbl")
        checkSparkAnswerAndFallbackReason(
          readInFull(df.select(assertNotNull(df, "_1", Seq("_1")))),
          "Expression support is disabled. Set spark.comet.expression.AssertNotNull.enabled=" +
            "true to enable it.")
      }
    }
  }

  // Cases where Spark evaluates an AssertNotNull only for some rows, collected from the review of
  // #7155. Each one registers AssertNotNull as `ann` and checks that Comet does what Spark does.

  private def withAnn(f: => Unit): Unit = {
    spark.sessionState.functionRegistry
      .createOrReplaceTempFunction("ann", e => AssertNotNull(e.head, Seq("ann")), "scala_udf")
    f
  }

  /** Writes each `VALUES` query to one Parquet file and registers it under its name. */
  private def withTables(tables: (String, String)*)(f: => Unit): Unit = withAnn {
    withTempDir { dir =>
      tables.foreach { case (name, query) =>
        val path = s"${dir.getCanonicalPath}/$name"
        sql(query).repartition(1).write.parquet(path)
        spark.read.parquet(path).createOrReplaceTempView(name)
      }
      withTempView(tables.map(_._1): _*)(f)
    }
  }

  /** Both engines return the same rows, or both fail with the same error. */
  private def assertSameOutcome(query: String): Unit = {
    checkSparkAnswerMaybeThrows(sql(query)) match {
      case (None, None) =>
      case (Some(sparkError), Some(cometError)) =>
        val cometChain = causeChain(cometError)
        assert(!cometChain.exists(_.isInstanceOf[CometNativeException]), cometError)
        val expected = causeChain(sparkError).last
        val actual = cometChain.last
        assert(actual.getClass == expected.getClass, s"Spark: $expected\nComet: $actual")
        assert(actual.getMessage == expected.getMessage)
      case (sparkError, cometError) =>
        fail(s"Spark failed with $sparkError, Comet failed with $cometError")
    }
  }

  private val noAqe = SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false"
  private val nativeRange = CometConf.COMET_EXEC_RANGE_ENABLED.key -> "true"

  test("hole: semi and anti join condition stops at the first match") {
    withTables(
      "l" -> "SELECT * FROM VALUES (0) AS l(id)",
      "r" -> "SELECT * FROM VALUES (0, CAST(NULL AS BOOLEAN)), (1, NULL) AS r(id, flag)") {
      for (joinType <- Seq("LEFT SEMI", "LEFT ANTI")) {
        assertSameOutcome(s"""SELECT /*+ BROADCAST(r) */ * FROM l $joinType JOIN r
          ON IF(l.id = r.id, true, ann(r.flag))""")
      }
    }
  }

  test("hole: sample reads only the sampled rows") {
    withTables("t" -> "SELECT CAST(id AS INT) AS id FROM range(100)") {
      var sampled = Array.empty[Int]
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        sampled = spark.table("t").sample(false, 0.1, 7).collect().map(_.getInt(0))
      }
      assert(sampled.nonEmpty && sampled.length < 100)
      assertSameOutcome(s"""SELECT * FROM (
        SELECT ann(IF(id IN (${sampled.mkString(", ")}), id, NULL)) AS v FROM t
      ) TABLESAMPLE (10 PERCENT) REPEATABLE (7)""")
    }
  }

  test("hole: a projection above reads the checked column only for some rows") {
    withTables("t" -> "SELECT CAST(0 AS BIGINT) AS id") {
      withSQLConf(noAqe) {
        assertSameOutcome("""SELECT IF(id = 0, CAST(0 AS BIGINT), checked) AS result, nonce
          FROM (SELECT id, ann(IF(id = 0, CAST(NULL AS BIGINT), id)) AS checked, rand(0) AS nonce
          FROM t)""")
      }
    }
  }

  test("hole: packed outer join keys skip the second key when the first is NULL") {
    withTables(
      "l" -> "SELECT * FROM VALUES (CAST(NULL AS INT), CAST(NULL AS INT)) AS l(a, b)",
      "r" -> "SELECT * FROM VALUES (1, 2) AS r(c, d)") {
      assertSameOutcome(
        "SELECT /*+ BROADCAST(r) */ * FROM l LEFT JOIN r ON l.a = r.c AND ann(l.b) = r.d")
    }
  }

  test("hole: broadcast build key is checked even when the probe side is empty") {
    withTables(
      "z" -> "SELECT CAST(1 AS INT) AS k WHERE false",
      "b" -> "SELECT CAST(NULL AS INT) AS k") {
      assertSameOutcome("SELECT /*+ BROADCAST(b) */ * FROM z JOIN b ON z.k = ann(b.k)")
    }
  }

  test("hole: hash key of a shuffle with no data columns") {
    withAnn {
      withSQLConf(noAqe, nativeRange, SQLConf.SHUFFLE_PARTITIONS.key -> "2") {
        assertSameOutcome("""SELECT count(*) FROM (
          SELECT 1 FROM range(0, 3, 1, 1) DISTRIBUTE BY ann(CAST(NULL AS INT))) q""")
      }
    }
  }

  test("hole: sort-merge join does not pull its sorted side where the other side is empty") {
    // The aggregate's output is already partitioned by k, so no shuffle sits between it and the
    // join's sort. Put the NULL group in a partition where l has no rows: Spark's join never
    // pulls the sort there, so it never computes that group.
    val partitions = 4
    def partitionOf(k: Int): Int =
      sql(s"SELECT pmod(hash(CAST($k AS INT)), $partitions)").head.getInt(0)
    val nullKey = (2 to 100).find(k => partitionOf(k) != partitionOf(1)).get
    withTables(
      "l" -> "SELECT CAST(1 AS INT) AS k",
      "r" -> s"SELECT * FROM VALUES (1, 10), ($nullKey, CAST(NULL AS INT)) AS r(k, v)") {
      withSQLConf(
        noAqe,
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.SHUFFLE_PARTITIONS.key -> partitions.toString) {
        val query = """SELECT * FROM l
          JOIN (SELECT k, ann(max(v)) AS m FROM r GROUP BY k) g ON l.k = g.k"""
        withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
          val plan = sql(query).queryExecution.executedPlan.toString
          assert(plan.contains("SortMergeJoin"), plan)
        }
        assertSameOutcome(query)
      }
    }
  }

  test("hole: hash key of a shuffle with one reducer") {
    withTables(
      "l" -> "SELECT * FROM VALUES (CAST(NULL AS INT), CAST(NULL AS INT)) AS l(a, b)",
      "r" -> "SELECT * FROM VALUES (1, 2) AS r(c, d)") {
      withSQLConf(noAqe, SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
        assertSameOutcome("""SELECT /*+ SHUFFLE_HASH(r) */ l.a FROM l
          LEFT JOIN (SELECT c, d FROM r WHERE c < 0) r ON l.a = r.c AND ann(l.b) = r.d""")
      }
    }
  }

  test("hole: filter pushed into the Parquet scan under a LIMIT") {
    withTables(
      "p" -> "SELECT * FROM VALUES (0, true), (1, CAST(NULL AS BOOLEAN)) AS p(id, flag)") {
      withSQLConf(CometConf.COMET_PARQUET_ROW_FILTER_PUSHDOWN_ENABLED.key -> "true") {
        assertSameOutcome(
          "SELECT id FROM p WHERE IF((SELECT max(id) FROM p) > 0, ann(flag), true) LIMIT 1")
      }
    }
  }

  test("hole: scalar subquery reads at most two rows") {
    withAnn {
      withSQLConf(nativeRange) {
        assertSameOutcome(
          "SELECT (SELECT ann(IF(id < 2, id, CAST(NULL AS BIGINT))) FROM range(0, 3, 1, 1))")
      }
    }
  }

  test("hole: FIRST evaluates its argument until it has a value") {
    withTables("t" -> "SELECT * FROM VALUES (1), (CAST(NULL AS INT)) AS t(v)") {
      assertSameOutcome("SELECT first(ann(v)) FROM t")
    }
  }

  test("hole: aggregate FILTER skips rows before the argument") {
    withTables("t" -> "SELECT * FROM VALUES (1), (CAST(NULL AS INT)) AS t(v)") {
      assertSameOutcome("SELECT min(ann(v)) FILTER (WHERE v IS NOT NULL) FROM t")
    }
  }

  test("hole: toRdd.take reads only the first row") {
    withTables("t" -> "SELECT id FROM range(2048)") {
      val query = "SELECT ann(IF(id < 2047, id, CAST(NULL AS BIGINT))) AS v FROM t"
      def take(): Try[Long] = Try(sql(query).queryExecution.toRdd.take(1).head.getLong(0))
      var expected: Try[Long] = null
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") { expected = take() }
      assert(expected == Success(0L))
      assert(take() == expected)
    }
  }
}
