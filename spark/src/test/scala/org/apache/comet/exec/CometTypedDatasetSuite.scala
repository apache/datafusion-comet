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

import java.time.Duration
import java.util.concurrent.atomic.AtomicLong

import org.apache.spark.sql.{CometTestBase, DataFrame, Dataset}
import org.apache.spark.sql.catalyst.expressions.aggregate.Partial
import org.apache.spark.sql.comet.{CometBroadcastHashJoinExec, CometHashAggregateExec, CometSparkToColumnarExec}
import org.apache.spark.sql.comet.execution.shuffle.{CometColumnarShuffle, CometNativeShuffle, CometShuffleExchangeExec}
import org.apache.spark.sql.execution.{ColumnarToRowExec, ColumnarToRowTransition, SerializeFromObjectExec, SparkPlan, WholeStageCodegenExec}
import org.apache.spark.sql.functions.{array_max, broadcast, col, max, size, sum}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.ArrayType

import org.apache.comet.{CometConf, ExtendedExplainInfo}
import org.apache.comet.CometSparkSessionExtensions.isSpark40Plus

// Top-level, so the encoders need no outer pointer, which is the ordinary user shape.
case class TypedDsRec(a: Int, b: String)

case class TypedDsWide(i: Int, s: String, d: java.math.BigDecimal, opt: Option[Long])

case class TypedDsNested(id: Int, inner: TypedDsRec, tags: Seq[String])

case class TypedDsDurations(id: Int, d: Duration)

case class TypedDsDurationSeqs(id: Int, ds: Seq[Duration])

case class TypedDsDecimal(k: java.math.BigDecimal, v: Long)

case class TypedDsDecimalDurations(k: java.math.BigDecimal, d: Duration)

case class TypedDsLongs(n: Long, xs: Seq[Long])

case class TypedDsPrimitiveSeqs(id: Int, xs: Seq[Int], ls: Array[Long])

case class TypedDsArrays(
    key: String,
    decs: Seq[java.math.BigDecimal],
    tss: Seq[java.sql.Timestamp],
    dates: Seq[java.sql.Date],
    bins: Seq[Array[Byte]],
    flags: Seq[Boolean],
    longs: Array[Long],
    maybe: Option[Seq[Int]],
    inner: TypedDsLongs)

case class TypedDsScalarArrays(
    key: String,
    strs: Seq[String],
    longs: Seq[Long],
    optLongs: Seq[Option[Long]],
    doubles: Seq[Double])

/** Counts calls to a user function. Comet tests run in local mode, so tasks see this object. */
object TypedDsCounter {
  val calls = new AtomicLong(0)
}

/** Tests for [[CometConf.COMET_CONVERT_FROM_TYPED_DATASET_ENABLED]]. */
class CometTypedDatasetSuite extends CometTestBase {

  import testImplicits._

  /** Defines a test that runs with the typed Dataset output conversion enabled. */
  private def convertTest(name: String)(f: => Unit): Unit =
    test(name) {
      withSQLConf(CometConf.COMET_CONVERT_FROM_TYPED_DATASET_ENABLED.key -> "true")(f)
    }

  /** `rows` rows of `TypedDsRec` in a Parquet table, read back as a typed Dataset. */
  private def withRecs(rows: Int = 200)(f: Dataset[TypedDsRec] => Unit): Unit =
    withParquetTable((0 until rows).map(i => (i, (i % 13).toString)), "tbl") {
      f(spark.sql("SELECT _1 AS a, _2 AS b FROM tbl").as[TypedDsRec])
    }

  private def conversions(plan: SparkPlan): Seq[CometSparkToColumnarExec] =
    collectWithSubqueries(plan) { case c: CometSparkToColumnarExec => c }

  /**
   * Spark inserts no columnar transitions below a `CometSparkToColumnarExec`, so the rule adds
   * them for the typed operation's own operators. Without one, an operator reads its Comet child
   * through `CometExec.doExecute`, Spark's interpreted columnar-to-row path, which gives the
   * right answer slowly, so only the plan shows it.
   */
  private def assertRowOperatorsReadThroughTransitions(plan: SparkPlan): Unit = {
    // `InputAdapter` and `WholeStageCodegenExec` report their child's `supportsColumnar`.
    val bare = collectWithSubqueries(plan) {
      case p
          if !p.supportsColumnar && !p.isInstanceOf[ColumnarToRowTransition] &&
            p.children.exists(_.supportsColumnar) =>
        p
    }
    assert(bare.isEmpty, s"row operators read a columnar child without a transition:\n$plan")
    assert(
      collectWithSubqueries(plan) { case c: ColumnarToRowExec => c }.isEmpty,
      s"expected Comet's columnar-to-row transitions, not Spark's:\n$plan")
  }

  /**
   * Checks the answer, that everything above the typed operation runs natively, and that the
   * operation's output is converted right above its `SerializeFromObjectExec`.
   */
  private def checkConverted(df: DataFrame): SparkPlan = {
    val (_, plan) =
      checkSparkAnswerAndOperator(df, includeClasses = Seq(classOf[CometSparkToColumnarExec]))
    conversions(plan).foreach { c =>
      val converted = c.child match {
        case w: WholeStageCodegenExec => w.child
        case other => other
      }
      assert(
        converted.isInstanceOf[SerializeFromObjectExec],
        s"expected the conversion directly above SerializeFromObject:\n$plan")
    }
    assertRowOperatorsReadThroughTransitions(plan)
    // The transitions are added on the first of the rule's passes under AQE. A later pass must
    // not report them as operators Comet failed to convert.
    val reasons = new ExtendedExplainInfo().getFallbackReasons(plan)
    assert(!reasons.exists(_.contains("ColumnarToRow")), reasons)
    plan
  }

  private def nativePartialAggregates(plan: SparkPlan): Seq[CometHashAggregateExec] =
    collectWithSubqueries(plan) {
      case a: CometHashAggregateExec if a.modes.contains(Partial) => a
    }

  convertTest("the aggregate and the shuffle above a map run natively") {
    withRecs() { ds =>
      Seq("true", "false").foreach { aqe =>
        withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe) {
          val plan = checkConverted(ds.map(r => TypedDsRec(r.a + 1, r.b)).groupBy("b").count())
          assert(nativePartialAggregates(plan).nonEmpty, s"AQE $aqe:\n$plan")
        }
      }
    }
  }

  convertTest("flatMap, mapPartitions, mapGroups and cogroup") {
    withRecs() { ds =>
      checkConverted(ds.flatMap(r => Seq(r, TypedDsRec(-r.a, r.b))).groupBy("b").count())
      checkConverted(ds.mapPartitions(_.map(r => TypedDsRec(r.a + 1, r.b))).groupBy("b").count())
      checkConverted(
        ds.groupByKey(_.b)
          .mapGroups((k, rows) => TypedDsRec(rows.map(_.a).sum, k))
          .groupBy("a")
          .count())
      checkConverted(
        ds.groupByKey(_.b)
          .cogroup(ds.groupByKey(_.b))((k, left, right) =>
            Iterator(TypedDsRec(left.size + right.size, k)))
          .groupBy("a")
          .count())
    }
  }

  convertTest("a Dataset built from an RDD of objects") {
    val ds = spark.sparkContext
      .parallelize((0 until 200).map(i => TypedDsRec(i, (i % 13).toString)), 4)
      .toDS()
    checkConverted(ds.groupBy("b").agg(sum("a")))
  }

  convertTest("a broadcast join above the typed operation runs natively") {
    withRecs() { ds =>
      withParquetTable((0 until 13).map(i => (i.toString, s"name$i")), "dim") {
        val dim = spark.table("dim").toDF("b", "name")
        val plan = checkConverted(ds.map(r => TypedDsRec(r.a * 2, r.b)).join(broadcast(dim), "b"))
        assert(
          collectWithSubqueries(plan) { case j: CometBroadcastHashJoinExec => j }.nonEmpty,
          plan)
      }
    }
  }

  convertTest("decimal, string, Option, nested struct and string array fields") {
    val wide = (1 to 40).map(i =>
      (i, s"s$i", new java.math.BigDecimal(s"$i.25"), if (i % 3 == 0) None else Some(i * 10L)))
    withParquetTable(wide, "wide") {
      val ds = spark.sql("SELECT _1 AS i, _2 AS s, _3 AS d, _4 AS opt FROM wide").as[TypedDsWide]
      checkConverted(
        ds.map(r => TypedDsWide(r.i % 4, r.s, r.d, r.opt.map(_ + 1)))
          .groupBy("i")
          .agg(sum("d"), sum("opt")))
    }
    val nested = (1 to 30).map(i => (i, (i, s"n$i"), Seq(s"t$i", null)))
    withParquetTable(nested, "nested") {
      val ds = spark
        .sql(
          "SELECT _1 AS id, named_struct('a', _2._1, 'b', _2._2) AS inner, _3 AS tags " +
            "FROM nested")
        .as[TypedDsNested]
      checkConverted(
        ds.map(r => TypedDsNested(r.id % 3, TypedDsRec(r.inner.a, r.inner.b), r.tags.reverse))
          .groupBy("id")
          .count())
    }
  }

  convertTest("a mapPartitions emitting scalar arrays feeds a native aggregate") {
    // Off, so the operator checks see the plan that runs.
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      withRecs(300) { ds =>
        val records = ds.mapPartitions { rows =>
          rows.flatMap { r =>
            // 0 to 2 output rows per input row.
            (0 until r.a % 3).map { k =>
              val n = r.a % 4
              TypedDsScalarArrays(
                s"key-${r.b}",
                Seq.tabulate(n)(j => if (j == 1) "東京" else if (j == 2) null else s"s$j"),
                Seq.tabulate(n)(j => if (j == 0) Long.MaxValue - r.a else r.a.toLong * j - k),
                Seq.tabulate(n)(j => if (j == 2) None else Some(Long.MinValue + r.a + j)),
                Seq.tabulate(n)(j => if (j == 1) Double.NaN else r.a * 0.5 + j))
            }
          }
        }
        val plan = checkConverted(
          records
            .groupBy("key")
            .agg(
              sum(size(col("longs"))),
              sum(size(col("optLongs"))),
              sum(size(col("doubles"))),
              max(array_max(col("longs")))))
        assert(nativePartialAggregates(plan).nonEmpty, plan)
        assertExpressionImpl(plan, native = Seq("size", "array_max"), dispatched = Seq.empty)
        // Spark prunes the columns the aggregate does not read, so compare every value here.
        checkConverted(records.filter(col("key").isNotNull).toDF())
      }
    }
  }

  convertTest("mapGroups emitting decimal, timestamp, date, binary and long arrays") {
    // Off, so the operator checks see the plan that runs.
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      val maxDecimal = new java.math.BigDecimal("99999999999999999999.999999999999999999")
      withRecs(120) { ds =>
        val arrays = ds.groupByKey(_.b).mapGroups { (key, rows) =>
          val as = rows.map(_.a).toSeq.sorted
          // 0 to 3 elements, so every branch below produces a value.
          val n = key.toInt % 4
          TypedDsArrays(
            key,
            Seq.tabulate(n)(j =>
              if (j == 0) maxDecimal else if (j == 1) null else maxDecimal.negate()),
            Seq.tabulate(n)(j =>
              if (j == 1) null
              else
                java.sql.Timestamp.from(
                  java.time.Instant.parse(s"${1900 + key.toInt * 10}-03-10T10:30:00Z"))),
            Seq.tabulate(n)(j =>
              if (j == 1) null else java.sql.Date.valueOf(s"000${j + 1}-01-01")),
            Seq.tabulate(n)(j => if (j == 1) null else Array.fill(j + 1)(as.head.toByte)),
            as.map(_ % 2 == 0),
            as.map(_.toLong * Int.MaxValue).toArray,
            if (as.head % 3 == 0) None else Some(as.take(n)),
            TypedDsLongs(as.size.toLong, as.map(a => Long.MinValue + a)))
        }
        val plan = checkConverted(
          arrays
            .groupBy(size(col("flags")).as("k"))
            .agg(
              sum(size(col("decs"))),
              sum(size(col("tss"))),
              sum(size(col("dates"))),
              sum(size(col("bins"))),
              sum(size(col("longs"))),
              sum(size(col("maybe"))),
              sum(size(col("inner.xs")))))
        assert(nativePartialAggregates(plan).nonEmpty, plan)
        assertExpressionImpl(plan, native = Seq("size"), dispatched = Seq.empty)
        // A native filter above the typed operation makes Comet convert every column, so this
        // compares all the array values, not just their sizes.
        checkConverted(arrays.filter(col("key").isNotNull).toDF())
      }
    }
  }

  convertTest(
    "arrays of primitives, whose elements the encoder marks non-null, feed native kernels") {
    // Off, so the operator checks see the plan that runs.
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      withRecs() { ds =>
        val arrays = ds.map(r =>
          TypedDsPrimitiveSeqs(
            r.a,
            Seq.tabulate(r.a % 4)(j => r.a * j),
            Array.tabulate(r.a % 3)(j => Long.MaxValue - j)))
        assert(
          Seq("xs", "ls").forall(c =>
            !arrays.schema(c).dataType.asInstanceOf[ArrayType].containsNull),
          arrays.schema)
        // "converts arrays and maps whose elements and values are not null" in CometExecSuite
        // runs slice and array_insert over the int array. These cover the long array and the
        // other kernels.
        val more = Seq(
          "id",
          "slice(ls, 2, 1) AS ls1",
          "array_insert(ls, 1, 0L) AS ls2",
          "array_distinct(xs) AS d",
          "array_remove(xs, 0) AS r",
          "sort_array(xs, false) AS srt",
          "array_union(xs, array(1, 2)) AS u",
          "array_contains(xs, 0) AS c",
          "array_append(ls, 0L) AS app",
          "array_max(ls) AS mx",
          "array_position(xs, 0) AS pos",
          "flatten(array(xs, xs)) AS f")
        val plan = checkConverted(arrays.selectExpr(more: _*))
        // A kernel that Comet sent to the JVM codegen dispatcher would not test the native code.
        assertExpressionImpl(
          plan,
          native = Seq(
            "slice",
            "array_insert",
            "array_distinct",
            "array_remove",
            "sort_array",
            "array_union",
            "array_contains",
            "array_max",
            "array_position",
            "flatten") ++
            // Spark 4 rewrites array_append to array_insert, so only 3.5 reports it by name.
            (if (isSpark40Plus) Seq.empty else Seq("array_append")),
          dispatched = Seq.empty)
        checkConverted(arrays.repartition(3, col("id")).selectExpr(more: _*))
      }
    }
  }

  convertTest("nothing above the typed operation consumes Arrow, so nothing is converted") {
    withRecs() { ds =>
      val (_, plan) = checkSparkAnswer(ds.map(r => TypedDsRec(r.a + 1, r.b)).toDF())
      assert(conversions(plan).isEmpty, plan)
      assertRowOperatorsReadThroughTransitions(plan)
    }
  }

  convertTest("columns the conversion does not support keep the operators above on Spark") {
    val ds = spark
      .range(20)
      .map(i => TypedDsDurations((i.longValue % 3).toInt, Duration.ofDays(i.longValue)))
    val (_, plan) = checkSparkAnswerAndFallbackReason(
      // The aggregate reads `d`, or Spark would prune it from the serializer.
      ds.groupBy("id").agg(max(col("d"))),
      "Comet cannot convert the output of a typed Dataset operation to Arrow because it " +
        "does not support the type of these columns: d: interval day to second")
    assert(conversions(plan).isEmpty, plan)
  }

  convertTest("an array of a type the conversion does not support is not converted") {
    val ds = spark
      .range(20)
      .map(i =>
        TypedDsDurationSeqs((i.longValue % 3).toInt, Seq(Duration.ofDays(i.longValue), null)))
    val (_, plan) = checkSparkAnswerAndFallbackReason(
      // The aggregate reads `ds`, or Spark would prune it from the serializer.
      ds.groupBy("id").agg(max(size(col("ds")))),
      "Comet cannot convert the output of a typed Dataset operation to Arrow because it " +
        "does not support the type of these columns: ds: array<interval day to second>")
    assert(conversions(plan).isEmpty, plan)
  }

  convertTest("a join on wide decimal keys with an input that is not converted") {
    // The left input converts its output to Arrow for native shuffle; the right input's
    // interval column keeps it on Spark's shuffle. Both shuffles must place matching wide
    // decimal keys in the same partitions.
    withSQLConf(
      CometConf.COMET_SHUFFLE_MODE.key -> "auto",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.ADAPTIVE_AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
      SQLConf.SHUFFLE_PARTITIONS.key -> "10") {
      for (adaptive <- Seq(false, true)) {
        withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString) {
          val left = spark
            .range(0, 100, 1, 2)
            .map(i => TypedDsDecimal(new java.math.BigDecimal(i.longValue), i.longValue))
            .alias("l")
          val right = spark
            .range(0, 100, 1, 2)
            .map(i =>
              TypedDsDecimalDurations(
                new java.math.BigDecimal(i.longValue),
                Duration.ofDays(i.longValue)))
            .alias("r")
          val df = left.join(right, col("l.k") === col("r.k")).select(col("l.v"), col("r.d"))
          val (_, plan) = checkSparkAnswer(df)
          assert(conversions(plan).nonEmpty, plan)
          // The left input's shuffle is the only one of Comet's, and it is native.
          val exchanges = collect(plan) { case e: CometShuffleExchangeExec => e }
          assert(exchanges.count(_.shuffleType == CometNativeShuffle) == 1, plan.treeString)
          assert(exchanges.count(_.shuffleType == CometColumnarShuffle) == 0, plan.treeString)
        }
      }
    }
  }

  convertTest("the user function runs once per row") {
    withRecs(500) { ds =>
      TypedDsCounter.calls.set(0)
      val df = ds
        .map { r =>
          TypedDsCounter.calls.incrementAndGet()
          TypedDsRec(r.a, r.b)
        }
        .groupBy("b")
        .count()
      assert(df.collect().map(_.getLong(1)).sum == 500)
      assert(conversions(df.queryExecution.executedPlan).nonEmpty, df.queryExecution.executedPlan)
      assert(TypedDsCounter.calls.get() == 500)
    }
  }

  convertTest("an exception from the user function fails the query") {
    // One partition, so the failing row is past the first batch, where an error from a JVM input
    // reaches the native plan through the Arrow stream rather than on the JVM.
    withTempPath { path =>
      spark
        .range(20000)
        .selectExpr("CAST(id AS INT) AS a", "CAST(id % 13 AS STRING) AS b")
        .coalesce(1)
        .write
        .parquet(path.toString)
      val df = spark.read
        .parquet(path.toString)
        .as[TypedDsRec]
        .map { r =>
          if (r.a == 15000) throw new IllegalArgumentException("typed map failed at 15000")
          r
        }
        .groupBy("b")
        .count()
      assert(conversions(df.queryExecution.executedPlan).nonEmpty, df.queryExecution.executedPlan)
      val e = intercept[Exception](df.collect())
      assert(
        causeChain(e).exists(t => Option(t.getMessage).exists(_.contains("failed at 15000"))),
        e)
    }
  }

  /**
   * One partition whose user function throws on row 30. Spark computes typed rows as they are
   * read, so a reader that stops before row 30 never reaches it, but an Arrow batch would.
   */
  private def failsOnRow30: Dataset[Long] =
    spark
      .range(0, 100, 1, 1)
      .map { i =>
        if (i == 30L) {
          throw new IllegalArgumentException("unexpected evaluation of row 30")
        }
        i + 1L
      }

  convertTest("a limit does not evaluate typed Dataset rows beyond the result") {
    Seq("true", "false").foreach { aqe =>
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe) {
        val (_, plan) = checkSparkAnswerAndFallbackReason(
          failsOnRow30.toDF().limit(1),
          "Comet does not convert the output of a typed Dataset operation when a limit can " +
            "stop reading it early")
        assert(conversions(plan).isEmpty, s"AQE $aqe:\n$plan")
      }
    }
  }

  convertTest("a mapPartitions function does not evaluate typed Dataset rows it never reads") {
    Seq("true", "false").foreach { aqe =>
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe) {
        // The filter between the two typed operations is what the conversion would run natively.
        val (_, plan) = checkSparkAnswerAndFallbackReason(
          failsOnRow30.filter(col("value") > 0L).mapPartitions(_.take(1)).toDF(),
          "Comet does not convert the output of a typed Dataset operation when a mapPartitions " +
            "function can stop reading it early")
        assert(conversions(plan).isEmpty, s"AQE $aqe:\n$plan")
      }
    }
  }

  convertTest("code reading Dataset.rdd does not evaluate typed Dataset rows it never reads") {
    Seq("true", "false").foreach { aqe =>
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe) {
        val filtered = failsOnRow30.filter(col("value") > 0L)
        assert(filtered.rdd.take(1).toSeq == Seq(1L))
        // When the Dataset ends in a typed operation, Spark drops the deserializer that `rdd`
        // adds, so the root of the plan is that operation, or a typed filter over it.
        assert(filtered.map(_ + 1L).rdd.take(1).toSeq == Seq(2L))
        assert(filtered.map(_ + 1L).filter((v: Long) => v > 0L).rdd.take(1).toSeq == Seq(2L))
      }
    }
  }

  convertTest("a limit above an aggregate keeps the conversion the aggregate reads all of") {
    withRecs() { ds =>
      Seq("true", "false").foreach { aqe =>
        withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe) {
          // There are 13 groups, so the limit keeps all of them in whatever order they come.
          checkConverted(ds.map(r => TypedDsRec(r.a + 1, r.b)).groupBy("b").count().limit(20))
        }
      }
    }
  }

  // https://github.com/apache/datafusion-comet/issues/6573
  convertTest("input_file_name above a map keeps the map's output on Spark") {
    withTempPath { dir =>
      spark.range(9000).repartition(3).write.parquet(dir.toString)
      // The filter would run in Comet above the conversion, which would read ahead of the files
      // Spark's reader is on when Spark evaluates input_file_name in the project.
      val df = spark.read
        .parquet(dir.toString)
        .as[Long]
        .map(_ + 1)
        .toDF("id")
        .where("id >= 0")
        .selectExpr("input_file_name()", "input_file_block_start()", "input_file_block_length()")
      val (_, plan) = checkSparkAnswerAndFallbackReason(
        df,
        "Spark to Arrow conversion is not compatible with input_file_name")
      assert(conversions(plan).isEmpty, plan)
    }
  }

  test("off by default") {
    withRecs() { ds =>
      val (_, plan) = checkSparkAnswer(ds.map(r => TypedDsRec(r.a + 1, r.b)).groupBy("b").count())
      assert(conversions(plan).isEmpty, plan)
      assert(nativePartialAggregates(plan).isEmpty, plan)
    }
  }
}
