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

import org.apache.spark.sql.{CometTestBase, DataFrame, Row}
import org.apache.spark.sql.comet.{CometExplodeExec, CometNativeScanExec}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanExec
import org.apache.spark.sql.execution.exchange.ReusedExchangeExec
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.internal.SQLConf

import org.apache.comet.CometConf

class CometGenerateExecSuite extends CometTestBase {

  import testImplicits._

  for (generator <- Seq("explode", "posexplode");
    input <- Seq("s.arr", "slice(s.arr, 1, 10)");
    adaptive <- Seq(false, true)) {
    test(s"generator identity preserves exchange reuse: $generator($input), AQE=$adaptive") {
      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString,
        SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true",
        SQLConf.SHUFFLE_PARTITIONS.key -> "2",
        CometConf.COMET_SHUFFLE_ENABLED.key -> "true",
        CometConf.COMET_SHUFFLE_MODE.key -> "native",
        CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true") {
        val rows = Seq(
          (1, Array[Integer](10, 20)),
          (2, Array.empty[Integer]),
          (3, null.asInstanceOf[Array[Integer]]),
          (4, Array[Integer](null)))
        val data = rows.toDF("k", "arr").selectExpr("k", "named_struct('arr', arr) AS s")
        withTempPath { path =>
          data.write.parquet(path.getAbsolutePath)
          withParquetTable(path.getAbsolutePath, "t") {
            val outputs = if (generator == "posexplode") "(pos, v)" else "v"
            def branch(outer: Boolean): DataFrame = {
              val function = if (outer) s"${generator}_outer" else generator
              sql(s"SELECT k, $function($input) AS $outputs FROM t").repartition(2, col("k"))
            }
            def nativeGenerator(df: DataFrame): CometExplodeExec =
              collectFirst(df.queryExecution.executedPlan) { case generate: CometExplodeExec =>
                generate
              }.getOrElse(fail("Expected native generator"))

            val ordinary = branch(false)
            val outer = branch(true)
            // Computed inputs avoid InferFiltersFromGenerate masking unequal semantics.
            checkSparkAnswerAndOperator(ordinary.unionAll(outer), classOf[ReusedExchangeExec])
            val populated = if (generator == "posexplode") {
              Seq(Row(1, 0, 10), Row(1, 1, 20), Row(4, 0, null))
            } else {
              Seq(Row(1, 10), Row(1, 20), Row(4, null))
            }
            val padded = if (generator == "posexplode") {
              Seq(Row(2, null, null), Row(3, null, null))
            } else {
              Seq(Row(2, null), Row(3, null))
            }
            checkAnswer(ordinary.unionAll(outer), populated ++ populated ++ padded)
            assert(!nativeGenerator(ordinary).sameResult(nativeGenerator(outer)))

            val same = branch(false)
            assert(nativeGenerator(ordinary).sameResult(nativeGenerator(same)))
            assert(
              nativeGenerator(ordinary).semanticHash() == nativeGenerator(same).semanticHash())
            val (_, reusedPlan) =
              checkSparkAnswerAndOperator(ordinary.unionAll(same), classOf[ReusedExchangeExec])
            if (adaptive) {
              assert(reusedPlan.isInstanceOf[AdaptiveSparkPlanExec])
            }
            assertExchangeReuseOver(reusedPlan, "Expected equivalent post-generator reuse") {
              case generate: CometExplodeExec => generate
            }
          }
        }
      }
    }
  }

  test("posexplode with a computed array from Parquet") {
    withSQLConf(CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true") {
      val input = Seq((1, "axb"), (2, ""), (3, null), (4, "xxc"))
      withParquetDataFrame(input) { parquet =>
        withParquetTable(parquet.toDF("id", "s"), "t") {
          for (generator <- Seq("posexplode", "posexplode_outer")) {
            val df = sql(s"SELECT id, $generator(split(s, 'x')) AS (pos, value) FROM t")
            checkSparkAnswerAndOperator(df)
          }
        }
      }
    }
  }

  test("explode with simple array") {
    withSQLConf(
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true") {
      val df = Seq((1, Array(1, 2, 3)), (2, Array(4, 5)), (3, Array(6)))
        .toDF("id", "arr")
        .selectExpr("id", "explode(arr) as value")
      checkSparkAnswerAndOperator(df)
    }
  }

  test("explode with empty array") {
    withSQLConf(
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true") {
      val df = Seq((1, Array(1, 2)), (2, Array.empty[Int]), (3, Array(3)))
        .toDF("id", "arr")
        .selectExpr("id", "explode(arr) as value")
      checkSparkAnswerAndOperator(df)
    }
  }

  test("explode with null array") {
    withSQLConf(
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true") {
      val df = Seq((1, Some(Array(1, 2))), (2, None), (3, Some(Array(3))))
        .toDF("id", "arr")
        .selectExpr("id", "explode(arr) as value")
      checkSparkAnswerAndOperator(df)
    }
  }

  test("explode_outer with simple array") {
    withSQLConf(
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true") {
      val df = Seq((1, Array(1, 2, 3)), (2, Array(4, 5)), (3, Array(6)))
        .toDF("id", "arr")
        .selectExpr("id", "explode_outer(arr) as value")
      checkSparkAnswerAndOperator(df)
    }
  }

  test("explode_outer with empty array") {
    withSQLConf(
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true") {
      val df = Seq((1, Array(1, 2)), (2, Array.empty[Int]), (3, Array(3)))
        .toDF("id", "arr")
        .selectExpr("id", "explode_outer(arr) as value")
      checkSparkAnswerAndOperator(df)
    }
  }

  test("explode_outer with null array") {
    withSQLConf(
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true") {
      val df = Seq((1, Some(Array(1, 2))), (2, None), (3, Some(Array(3))))
        .toDF("id", "arr")
        .selectExpr("id", "explode_outer(arr) as value")
      checkSparkAnswerAndOperator(df)
    }
  }

  test("explode with multiple columns") {
    withSQLConf(
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true") {
      val df = Seq((1, "A", Array(1, 2, 3)), (2, "B", Array(4, 5)), (3, "C", Array(6)))
        .toDF("id", "name", "arr")
        .selectExpr("id", "name", "explode(arr) as value")
      checkSparkAnswerAndOperator(df)
    }
  }

  test("explode with array of strings") {
    withSQLConf(
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true") {
      val df = Seq((1, Array("a", "b", "c")), (2, Array("d", "e")), (3, Array("f")))
        .toDF("id", "arr")
        .selectExpr("id", "explode(arr) as value")
      checkSparkAnswerAndOperator(df)
    }
  }

  test("explode with filter") {
    withSQLConf(
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true") {
      val df = Seq((1, Array(1, 2, 3)), (2, Array(4, 5, 6)), (3, Array(7, 8, 9)))
        .toDF("id", "arr")
        .selectExpr("id", "explode(arr) as value")
        .filter(col("value") > 5)
      checkSparkAnswerAndOperator(df)
    }
  }

  test("explode fallback when disabled") {
    withSQLConf(
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "false") {
      val df = Seq((1, Array(1, 2, 3)), (2, Array(4, 5)))
        .toDF("id", "arr")
        .selectExpr("id", "explode(arr) as value")
      checkSparkAnswerAndFallbackReason(
        df,
        "Native support for operator GenerateExec is disabled")
    }
  }

  for (generator <- Seq("explode", "explode_outer", "posexplode", "posexplode_outer")) {
    test(s"$generator with JVM-fed map input") {
      withSQLConf(
        CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
        CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true") {
        val input = Seq(
          (1, Map("b" -> Integer.valueOf(20), "a" -> Integer.valueOf(10))),
          (2, Map.empty[String, Integer]),
          (3, null.asInstanceOf[Map[String, Integer]]),
          (4, Map("null" -> null.asInstanceOf[Integer])))
          .toDF("id", "m")
        checkMapGenerator(input, "m", generator)
      }
    }

    test(s"$generator with map input across batch boundaries") {
      withSQLConf(
        CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true",
        CometConf.COMET_BATCH_SIZE.key -> "4") {
        val rows = (0 until 16).map { i =>
          val m = i % 4 match {
            case 0 => null.asInstanceOf[Map[Int, java.lang.Integer]]
            case 1 => Map.empty[Int, java.lang.Integer]
            case _ =>
              (0 until 13).map { j =>
                j -> (if (j % 3 == 0) null else java.lang.Integer.valueOf(i * 100 + j))
              }.toMap
          }
          val booleans = Option(m)
            .map(_.map { case (key, value) =>
              // A period of five cannot hide a wrong bitmap offset at four-row batch boundaries.
              key -> (if (value == null) null else java.lang.Boolean.valueOf((i + key) % 5 < 2))
            })
            .orNull
          (i, m, booleans)
        }
        withParquetDataFrame(rows) { input =>
          // One map exceeds the output batch size. Carry the map through too, so
          // outer padding cannot accidentally replace the original empty map.
          val maps = input.toDF("id", "ints", "booleans")
          Seq("ints", "booleans").foreach { name =>
            withClue(s"$name: ") { checkMapGenerator(maps, name, generator) }
          }
        }
      }
    }

    test(s"$generator splits a map before repeating a wide carried column") {
      withSQLConf(
        CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true",
        CometConf.COMET_BATCH_SIZE.key -> "256") {
        val payload = "x" * (1024 * 1024)
        val entries = (0 until 2049).map(i => i -> i).toMap
        withParquetDataFrame(Seq((payload, entries))) { input =>
          val generated = input.toDF("payload", "m").selectExpr("payload", s"$generator(m)")
          val aggregates = Seq(
            "sum(CAST(length(concat(payload, CAST(key AS STRING))) AS BIGINT))",
            "sum(CAST(value AS BIGINT))") ++
            (if (generator.startsWith("pos")) Seq("sum(CAST(pos AS BIGINT))") else Nil)
          val query = generated.selectExpr(aggregates: _*)
          checkSparkAnswerAndOperator(query, Seq(classOf[CometExplodeExec]))
        }
      }
    }
  }

  private def checkMapGenerator(input: DataFrame, name: String, generator: String): Unit = {
    val query = input.selectExpr("id", name, s"$generator($name)")
    checkSparkAnswerAndOperator(query, Seq(classOf[CometExplodeExec]))
    checkSparkSchema(query)
  }

  for (generator <- Seq("explode", "explode_outer", "posexplode", "posexplode_outer");
    adaptive <- Seq(false, true)) {
    test(s"map followed by array generators stay native: $generator, AQE=$adaptive") {
      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString,
        CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true") {
        val rows = Seq(
          (1, Map("keep" -> Seq[Integer](10, null, 20), "drop" -> Seq[Integer](30))),
          (2, Map.empty[String, Seq[Integer]]),
          (3, null.asInstanceOf[Map[String, Seq[Integer]]]))
        withParquetDataFrame(rows) { input =>
          val mapAliases = if (generator.startsWith("pos")) "(map_pos, k, a)" else "(k, a)"
          val arrayAliases = if (generator.startsWith("pos")) "(array_pos, v)" else "v"
          val generated = input
            .toDF("id", "m")
            .selectExpr("id", s"$generator(m) AS $mapAliases")
            .filter("k IS NULL OR k <> 'drop'")
            .selectExpr("*", s"$generator(a) AS $arrayAliases")
            .repartition(2, col("id"))
          val (_, plan) = checkSparkAnswerAndOperator(generated, Seq(classOf[CometExplodeExec]))
          assert(collect(plan) { case e: CometExplodeExec => e }.size == 2)
          assert(collect(plan) { case e: CometNativeScanExec => e }.nonEmpty)
          checkSparkSchema(generated)
        }
      }
    }
  }

  test("single map generator with array values stays native") {
    withSQLConf(CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true") {
      withParquetDataFrame(Seq((1, Map("a" -> Seq(10, 20), "b" -> Seq.empty[Int])))) { input =>
        checkMapGenerator(input.toDF("id", "m"), "m", "explode")
      }
    }
  }

  test("array-only generator chain stays native") {
    withSQLConf(CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true") {
      withParquetDataFrame(Seq((1, Seq(Seq(10, 20), Seq(30))))) { input =>
        val generated = input
          .toDF("id", "a")
          .selectExpr("id", "explode(a) AS inner_array")
          .selectExpr("id", "explode(inner_array) AS value")
        checkSparkAnswerAndOperator(generated, Seq(classOf[CometExplodeExec]))
        assert(collect(generated.queryExecution.executedPlan) { case e: CometExplodeExec =>
          e
        }.size == 2)
      }
    }
  }

  for (generator <- Seq("explode", "explode_outer", "posexplode", "posexplode_outer");
    adaptive <- Seq(false, true)) {
    test(s"array followed by map generators stay native: $generator, AQE=$adaptive") {
      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString,
        CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true") {
        val rows = Seq(
          (1, Seq(Map("a" -> Integer.valueOf(10), "b" -> null), Map.empty[String, Integer])),
          (2, Seq.empty[Map[String, Integer]]),
          (3, null.asInstanceOf[Seq[Map[String, Integer]]]),
          (4, Seq(null.asInstanceOf[Map[String, Integer]], Map("c" -> Integer.valueOf(30)))))
        withParquetDataFrame(rows) { input =>
          val arrayAliases = if (generator.startsWith("pos")) "(array_pos, m)" else "m"
          val mapAliases = if (generator.startsWith("pos")) "(map_pos, k, v)" else "(k, v)"
          val generated = input
            .toDF("id", "a")
            .selectExpr("id", s"$generator(a) AS $arrayAliases")
            .selectExpr("*", s"$generator(m) AS $mapAliases")
            .repartition(2, col("id"))
          val (_, plan) = checkSparkAnswerAndOperator(generated, Seq(classOf[CometExplodeExec]))
          assert(collect(plan) { case e: CometExplodeExec => e }.size == 2)
          checkSparkSchema(generated)
        }
      }
    }
  }

  test("stack with an argument Comet cannot run natively falls back") {
    withSQLConf(
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_SCALA_UDF_CODEGEN_ENABLED.key -> "false") {
      spark.udf.register("plus_one", (i: Int) => i + 1)
      val df = Seq((1, 10), (2, 20))
        .toDF("id", "v")
        .selectExpr("id", "stack(2, v, plus_one(v))")
      checkSparkAnswerAndFallbackReason(
        df,
        s"${CometConf.COMET_SCALA_UDF_CODEGEN_ENABLED.key}=false")
    }
  }

  test("stack reports a reason that rejects its rewritten array as a whole") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        spark
          .range(0, 2, 1, 1)
          .selectExpr(
            "CAST(2020 + id AS INT) AS y",
            "date_add(DATE '2025-01-02', CAST(id AS INT)) AS dt")
          .write
          .parquet(path)
      }
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
        // Read back from Parquet, `dt` is nullable, so `make_date` must run in Spark.
        val df = spark.read
          .parquet(path)
          .selectExpr("stack(1, datediff(dt, make_date(y, 1, 1)))")
        checkSparkAnswerAndFallbackReason(
          df,
          "make_date requires Spark evaluation under DateDiff")
      }
    }
  }

  test("stack with more than 50 rows falls back") {
    withSQLConf(CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true") {
      val values = (1 to 51).map(i => s"v + $i").mkString(", ")
      val df = Seq((1, 10), (2, 20)).toDF("id", "v").selectExpr("id", s"stack(51, $values)")
      checkSparkAnswerAndFallbackReason(df, "stack with more than 50 rows is not supported")
    }
  }

  test("stack with 50 rows runs natively") {
    withSQLConf(CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true") {
      val values = (1 to 50).map(i => s"v + $i").mkString(", ")
      val df = Seq((1, 10), (2, 20)).toDF("id", "v").selectExpr("id", s"stack(50, $values)")
      checkSparkAnswerAndOperator(df)
    }
  }

  test("inline over an array of structs with no fields falls back") {
    withSQLConf(CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true") {
      Seq("inline", "inline_outer").foreach { fn =>
        val df =
          Seq((1, 10), (2, 20)).toDF("id", "v").selectExpr(s"$fn(array(struct(), struct()))")
        checkSparkAnswerAndFallbackReason(
          df,
          "inline over an array of structs with no fields is not supported")
      }
    }
  }

  test("a generator under a limit evaluates only the input rows the limit needs") {
    // The valid row comes first, and Spark stops reading before the row that divides by zero.
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        spark.range(0, 2, 1, 1).selectExpr("id", "1L - id AS d").write.parquet(path)
      }
      spark.read.parquet(path).createOrReplaceTempView("t")
      withSQLConf(
        SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        Seq(
          "SELECT stack(2, 10L DIV d, id) FROM t LIMIT 2",
          "SELECT stack(2, 10L DIV d, id) FROM t LIMIT 1 OFFSET 1",
          "SELECT inline(array(named_struct('a', 10L DIV d))) FROM t LIMIT 1",
          "SELECT inline_outer(array(named_struct('a', 10L DIV d))) FROM t LIMIT 1",
          "SELECT explode(array(10L DIV d, id)) FROM t LIMIT 2",
          "SELECT explode_outer(array(10L DIV d)) FROM t LIMIT 1",
          "SELECT id, stack(2, q, id) FROM (SELECT id, 10L DIV d AS q FROM t) LIMIT 2",
          "SELECT id, stack(2, b, id) FROM (SELECT id, q + q AS b FROM " +
            "(SELECT id, 10L DIV d AS q FROM t)) LIMIT 2")
          .foreach(query => checkSparkAnswerAndOperator(sql(query)))
        // One more output row needs the second input row in both engines.
        checkSparkError(sql("SELECT stack(2, 10L DIV d, id) FROM t LIMIT 3"), "DIVIDE_BY_ZERO")
      }
    }
  }

  test("stack over strings runs natively when its input is split below the generator") {
    // The planner evaluates the built array over `batchSize / 4` input rows at a time.
    withSQLConf(CometConf.COMET_BATCH_SIZE.key -> "10") {
      withParquetTable(
        (0 until 100).map(i => (i, s"s$i", if (i % 7 == 0) null else s"日本$i")),
        "t") {
        checkSparkAnswerAndOperator(
          sql("SELECT _1, stack(4, _2, _3, _3, _2, _2, _3, _3, _2) FROM t"))
        checkSparkAnswerAndOperator(sql("SELECT _1, posexplode(array(_2, _3, _2, _3)) FROM t"))
      }
    }
  }

  test("chained generators whose columns share a name keep a sort on the first one") {
    // Both inner generators name their column `col0` (or `x`) natively, and the outer generator
    // carries both. The outer sort on `a` must not be taken as satisfied by the inner sort on `b`.
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        spark.range(0, 2, 1, 1).write.parquet(path)
      }
      spark.read.parquet(path).createOrReplaceTempView("t")
      val generators = Seq(
        ("stack(1, id)", "stack(1, -id)"),
        ("inline(array(named_struct('x', id)))", "inline(array(named_struct('x', -id)))"))
      for ((first, second) <- generators; aqe <- Seq("true", "false")) {
        withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe) {
          val df = sql(s"""
            |SELECT * FROM (
            |  SELECT * FROM t
            |  LATERAL VIEW $first u AS a
            |  LATERAL VIEW $second v AS b
            |  SORT BY b
            |) q
            |LATERAL VIEW $first w AS c
            |SORT BY a""".stripMargin)
          checkSparkAnswerAndOperator(df)
          assert(df.collect().map(_.getAs[Long]("a")).toSeq == Seq(0L, 1L))
        }
      }
    }
  }

  test("explode with nullable projected column") {
    withSQLConf(
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true") {
      val df = Seq((1, Some("A"), Array(1, 2)), (2, None, Array(3, 4)), (3, Some("C"), Array(5)))
        .toDF("id", "name", "arr")
        .selectExpr("id", "name", "explode(arr) as value")
      checkSparkAnswerAndOperator(df)
    }
  }

  test("explode_outer with nullable projected column") {
    withSQLConf(
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true") {
      val df =
        Seq((1, Some("A"), Array(1, 2)), (2, None, Array.empty[Int]), (3, Some("C"), Array(5)))
          .toDF("id", "name", "arr")
          .selectExpr("id", "name", "explode_outer(arr) as value")
      checkSparkAnswerAndOperator(df)
    }
  }

  test("explode with mixed null, empty, and non-empty arrays") {
    withSQLConf(
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true") {
      val df = Seq(
        (1, Some(Array(1, 2))),
        (2, None),
        (3, Some(Array.empty[Int])),
        (4, Some(Array(3))),
        (5, None),
        (6, Some(Array(4, 5, 6))))
        .toDF("id", "arr")
        .selectExpr("id", "explode(arr) as value")
      checkSparkAnswerAndOperator(df)
    }
  }

  test("explode_outer with mixed null, empty, and non-empty arrays") {
    withSQLConf(
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true") {
      val df = Seq(
        (1, Some(Array(1, 2))),
        (2, None),
        (3, Some(Array.empty[Int])),
        (4, Some(Array(3))),
        (5, None),
        (6, Some(Array(4, 5, 6))))
        .toDF("id", "arr")
        .selectExpr("id", "explode_outer(arr) as value")
      checkSparkAnswerAndOperator(df)
    }
  }

  test("explode with multiple nullable columns") {
    withSQLConf(
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true") {
      val df = Seq(
        (Some(1), Some("A"), Some(100), Array(1, 2)),
        (None, Some("B"), None, Array(3)),
        (Some(3), None, Some(300), Array(4, 5)),
        (None, None, None, Array(6)))
        .toDF("id", "name", "value", "arr")
        .selectExpr("id", "name", "value", "explode(arr) as element")
      checkSparkAnswerAndOperator(df)
    }
  }

  test("posexplode with simple array") {
    withSQLConf(
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true") {
      val df = Seq((1, Array(10, 20, 30)), (2, Array(40, 50)), (3, Array(60)))
        .toDF("id", "arr")
        .selectExpr("id", "posexplode(arr) as (pos, value)")
      checkSparkAnswerAndOperator(df)
    }
  }

  test("posexplode with empty array") {
    withSQLConf(
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true") {
      val df = Seq((1, Array(1, 2)), (2, Array.empty[Int]), (3, Array(3)))
        .toDF("id", "arr")
        .selectExpr("id", "posexplode(arr) as (pos, value)")
      checkSparkAnswerAndOperator(df)
    }
  }

  test("posexplode with null array") {
    withSQLConf(
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true") {
      val df = Seq((1, Some(Array(1, 2))), (2, None), (3, Some(Array(3))))
        .toDF("id", "arr")
        .selectExpr("id", "posexplode(arr) as (pos, value)")
      checkSparkAnswerAndOperator(df)
    }
  }

  test("posexplode_outer with simple array") {
    withSQLConf(
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true") {
      val df = Seq((1, Array(10, 20, 30)), (2, Array(40, 50)), (3, Array(60)))
        .toDF("id", "arr")
        .selectExpr("id", "posexplode_outer(arr) as (pos, value)")
      checkSparkAnswerAndOperator(df)
    }
  }

  test("posexplode with array of strings") {
    withSQLConf(
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true") {
      val df = Seq((1, Array("a", "b", "c")), (2, Array("d", "e")), (3, Array("f")))
        .toDF("id", "arr")
        .selectExpr("id", "posexplode(arr) as (pos, value)")
      checkSparkAnswerAndOperator(df)
    }
  }

  test("posexplode with nullable elements") {
    withSQLConf(
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true") {
      val df = Seq(
        (1, Array[Option[Int]](Some(1), None, Some(3))),
        (2, Array[Option[Int]](None, Some(5))),
        (3, Array[Option[Int]](Some(6))))
        .toDF("id", "arr")
        .selectExpr("id", "posexplode(arr) as (pos, value)")
      checkSparkAnswerAndOperator(df)
    }
  }

  test("posexplode with multiple projected columns") {
    withSQLConf(
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true") {
      val df =
        Seq((1, "A", Array(10, 20, 30)), (2, "B", Array(40, 50)), (3, "C", Array(60)))
          .toDF("id", "name", "arr")
          .selectExpr("id", "name", "posexplode(arr) as (pos, value)")
      checkSparkAnswerAndOperator(df)
    }
  }

  test("posexplode with map input falls back when disabled") {
    withSQLConf(
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "false") {
      val df = Seq((1, Map("a" -> 1, "b" -> 2)), (2, Map("c" -> 3)))
        .toDF("id", "map")
        .selectExpr("id", "posexplode(map) as (pos, key, value)")
      checkSparkAnswerAndFallbackReason(
        df,
        "Native support for operator GenerateExec is disabled")
    }
  }

  test("posexplode with array of structs") {
    withSQLConf(
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true") {
      val df = Seq(
        (1, Array((10, "a"), (20, "b"))),
        (2, Array((30, "c"))),
        (3, Array.empty[(Int, String)]))
        .toDF("id", "arr")
        .selectExpr("id", "posexplode(arr) as (pos, value)")
        .selectExpr("id", "pos", "value._1 as v1", "value._2 as v2")
      checkSparkAnswerAndOperator(df)
    }
  }

  test("posexplode in lateral view") {
    withSQLConf(
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true") {
      withTempView("t") {
        Seq((1, Array(10, 20, 30)), (2, Array(40, 50)), (3, Array(60)))
          .toDF("id", "arr")
          .createOrReplaceTempView("t")
        val df =
          sql("SELECT t.id, p.pos, p.col FROM t LATERAL VIEW posexplode(t.arr) p AS pos, col")
        checkSparkAnswerAndOperator(df)
      }
    }
  }

  test("posexplode of literal array") {
    withSQLConf(
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true") {
      val df = Seq(1, 2, 3)
        .toDF("id")
        .selectExpr("id", "posexplode(array(100, 200, 300)) as (pos, value)")
      checkSparkAnswerAndOperator(df)
    }
  }

  test("posexplode across batch boundary with small batch size") {
    // Force ScanExec to emit multiple small batches so that UnnestExec sees the parallel
    // positions/values lists across batch boundaries. Element values are non-trivial so wrong
    // alignment between pos and value would be visible in the answer.
    withSQLConf(
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true",
      CometConf.COMET_BATCH_SIZE.key -> "4") {
      val rows = (1 to 12).map { i =>
        (i, (0 until (i % 5 + 1)).map(j => i * 100 + j).toArray)
      }
      val df = rows
        .toDF("id", "arr")
        .selectExpr("id", "posexplode(arr) as (pos, value)")
      checkSparkAnswerAndOperator(df)
    }
  }

  test("explode_outer across batch boundary with mixed empty/null rows") {
    // Mix null, empty, and non-empty rows and force multiple small batches so that the
    // per-row output lengths are recomputed on each batch with a different offset pattern,
    // and so that some chunk boundaries fall on a substituted row.
    withSQLConf(
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true",
      CometConf.COMET_BATCH_SIZE.key -> "4") {
      val rows: Seq[(Int, Option[Array[Int]])] = (1 to 40).map { i =>
        val arr = i % 5 match {
          case 0 => None
          case 1 => Some(Array.empty[Int])
          case _ => Some((0 until (i % 5)).map(j => i * 100 + j).toArray)
        }
        (i, arr)
      }
      val df = rows
        .toDF("id", "arr")
        .selectExpr("id", "explode_outer(arr) as value")
      checkSparkAnswerAndOperator(df)
    }
  }

  test("posexplode_outer across batch boundary with mixed empty/null rows") {
    // Same shape as the explode_outer counterpart but exercises the parallel positions
    // branch, where the `pos` and `value` arrays are unnested together and must be padded
    // to the same per-row length.
    withSQLConf(
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true",
      CometConf.COMET_BATCH_SIZE.key -> "4") {
      val rows: Seq[(Int, Option[Array[Int]])] = (1 to 40).map { i =>
        val arr = i % 5 match {
          case 0 => None
          case 1 => Some(Array.empty[Int])
          case _ => Some((0 until (i % 5)).map(j => i * 100 + j).toArray)
        }
        (i, arr)
      }
      val df = rows
        .toDF("id", "arr")
        .selectExpr("id", "posexplode_outer(arr) as (pos, value)")
      checkSparkAnswerAndOperator(df)
    }
  }

  // Regression tests for https://github.com/apache/datafusion-comet/issues/5224.
  //
  // A native limit with a non-zero offset produces a batch whose `ListArray` has a non-zero
  // offset base (`LimitStream::poll_and_skip` does `batch.slice(self.skip, ...)`). Before the
  // fix, `ListPositionsExpr` rebuilt a fresh values array numbered from zero but reused the
  // input's original offset buffer, so `ListArray::new` panicked with
  // "Max offset of N exceeds length of values M".
  //
  // `spark.sql.leafNodeDefaultParallelism = 1` is required rather than cosmetic: with the
  // default parallelism each partition produces a one-row batch, `LimitStream` discards whole
  // batches instead of slicing, and the bug is masked. AQE off just keeps the plan readable.

  test("posexplode over limit with offset") {
    withSQLConf(
      "spark.sql.adaptive.enabled" -> "false",
      "spark.sql.leafNodeDefaultParallelism" -> "1",
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true") {
      withTempView("t") {
        Seq((1, Array(1, 2, 3)), (2, Array(4, 5)), (3, Array(6)), (4, Array(7, 8)), (5, Array(9)))
          .toDF("id", "arr")
          .createOrReplaceTempView("t")
        val df = sql("SELECT id, posexplode(arr) FROM (SELECT id, arr FROM t LIMIT 4 OFFSET 1)")
        checkSparkAnswerAndOperator(df)
      }
    }
  }

  test("posexplode_outer over limit with offset") {
    withSQLConf(
      "spark.sql.adaptive.enabled" -> "false",
      "spark.sql.leafNodeDefaultParallelism" -> "1",
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true") {
      withTempView("t") {
        Seq(
          (1, Some(Array(1, 2, 3))),
          (2, None),
          (3, Some(Array.empty[Int])),
          (4, Some(Array(7, 8))),
          (5, None))
          .toDF("id", "arr")
          .createOrReplaceTempView("t")
        val df =
          sql("SELECT id, posexplode_outer(arr) FROM (SELECT id, arr FROM t LIMIT 4 OFFSET 1)")
        checkSparkAnswerAndOperator(df)
      }
    }
  }

  test("explode over limit with offset") {
    // Plain `explode` does not build `ListPositionsExpr`, so it did not trigger #5224.
    // Guarded here so that a future regression in the values path is caught alongside the
    // posexplode fix.
    withSQLConf(
      "spark.sql.adaptive.enabled" -> "false",
      "spark.sql.leafNodeDefaultParallelism" -> "1",
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true") {
      withTempView("t") {
        Seq((1, Array(1, 2, 3)), (2, Array(4, 5)), (3, Array(6)), (4, Array(7, 8)), (5, Array(9)))
          .toDF("id", "arr")
          .createOrReplaceTempView("t")
        val df = sql("SELECT id, explode(arr) FROM (SELECT id, arr FROM t LIMIT 4 OFFSET 1)")
        checkSparkAnswerAndOperator(df)
      }
    }
  }

  test("explode_outer over limit with offset") {
    // Exercises the outer path on a sliced input with a non-zero offset base, which is what
    // the fix in `ListPositionsExpr` keeps the parallel `pos` branch safe against. This test
    // covers the `explode_outer` shape without the `pos` branch.
    withSQLConf(
      "spark.sql.adaptive.enabled" -> "false",
      "spark.sql.leafNodeDefaultParallelism" -> "1",
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true") {
      withTempView("t") {
        Seq(
          (1, Some(Array(1, 2, 3))),
          (2, None),
          (3, Some(Array.empty[Int])),
          (4, Some(Array(7, 8))),
          (5, None))
          .toDF("id", "arr")
          .createOrReplaceTempView("t")
        val df =
          sql("SELECT id, explode_outer(arr) FROM (SELECT id, arr FROM t LIMIT 4 OFFSET 1)")
        checkSparkAnswerAndOperator(df)
      }
    }
  }

  // A single input row whose flattened output exceeds COMET_BATCH_SIZE forces
  // UnnestExec to emit multiple output batches from one input row. This is a
  // distinct axis from cross-batch input slicing (covered above): pos values
  // must remain contiguous across the split, and `explode` / `explode_outer`
  // must preserve element order. Existing batch-boundary tests use arrays of
  // at most 5 elements against COMET_BATCH_SIZE=4, so no test forced this
  // one-input-many-output-batches shape until now.

  test("posexplode single row exceeds batch size") {
    withSQLConf(
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true",
      CometConf.COMET_BATCH_SIZE.key -> "8") {
      val df = Seq(
        (1, (0 until 30).toArray),
        (2, Array(100, 101)),
        (3, Array.empty[Int]),
        (4, (0 until 20).map(i => 200 + i).toArray))
        .toDF("id", "arr")
        .selectExpr("id", "posexplode(arr) as (pos, value)")
      checkSparkAnswerAndOperator(df)
    }
  }

  test("posexplode_outer single row exceeds batch size") {
    withSQLConf(
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true",
      CometConf.COMET_BATCH_SIZE.key -> "8") {
      val df = Seq(
        (1, Some((0 until 30).toArray)),
        (2, Some(Array(100, 101))),
        (3, None),
        (4, Some(Array.empty[Int])),
        (5, Some((0 until 20).map(i => 200 + i).toArray)))
        .toDF("id", "arr")
        .selectExpr("id", "posexplode_outer(arr) as (pos, value)")
      checkSparkAnswerAndOperator(df)
    }
  }

  test("explode single row exceeds batch size") {
    withSQLConf(
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
      CometConf.COMET_EXEC_EXPLODE_ENABLED.key -> "true",
      CometConf.COMET_BATCH_SIZE.key -> "8") {
      val df = Seq(
        (1, (0 until 30).toArray),
        (2, Array(100, 101)),
        (3, Array.empty[Int]),
        (4, (0 until 20).map(i => 200 + i).toArray))
        .toDF("id", "arr")
        .selectExpr("id", "explode(arr) as value")
      checkSparkAnswerAndOperator(df)
    }
  }

  // The native explode slices each output batch out of the exploded child instead of gathering
  // it, so an exploded boolean, or a boolean field of an exploded struct, leaves native at a
  // non-zero bit offset. Arrow Java ignores that offset on import, so native has to zero it at
  // every level before export, including in a struct built over the booleans and in the input to
  // a Scala UDF, or they come back wrong after the first output batch.
  // https://github.com/apache/datafusion-comet/issues/6464
  private def withBooleanArrays(numRows: Long, arrayLength: Long)(f: => Unit): Unit = {
    withTempPath { dir =>
      // One file, so a single input batch explodes into several output batches.
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        spark
          .range(0L, numRows, 1L, 1)
          .selectExpr(
            "id",
            s"transform(sequence(1, $arrayLength), i -> named_struct(" +
              "'b', hash(id, i) % 2 = 0, " +
              "'bn', IF(hash(id, i, 7) % 5 = 0, NULL, hash(id, i, 3) % 2 = 0), " +
              "'n', id * 1000 + i)) AS structs",
            // No NULLs, so the null check Spark wraps around a primitive UDF argument selects
            // every row, and the UDF reads the exploded batch rather than a filtered copy.
            s"transform(sequence(1, $arrayLength), i -> hash(id, i, 11) % 2 = 0) AS bools")
          .write
          .parquet(dir.getCanonicalPath)
      }
      withParquetTable(dir.getCanonicalPath, "t")(f)
    }
  }

  for (generator <- Seq("explode", "explode_outer", "posexplode", "posexplode_outer")) {
    test(s"$generator of structs keeps boolean fields past the first output batch") {
      // With the default batch size, 13 elements a row give output batches of 8190 rows, so the
      // later batches start both on and off a byte boundary.
      withBooleanArrays(numRows = 3000, arrayLength = 13) {
        checkSparkAnswerAndOperator(sql(s"SELECT id, $generator(structs) FROM t"))
      }
    }
  }

  test("explode of structs keeps boolean fields when one row exceeds the batch size") {
    // A single row spans batches at elements 100 and 200, including non-byte-aligned bitmaps.
    withSQLConf(CometConf.COMET_BATCH_SIZE.key -> "100") {
      withBooleanArrays(numRows = 1, arrayLength = 250) {
        checkSparkAnswerAndOperator(sql("SELECT id, explode(structs) FROM t"))
      }
    }
  }

  test("named_struct over an exploded boolean keeps its values") {
    withBooleanArrays(numRows = 3000, arrayLength = 13) {
      checkSparkAnswerAndOperator(
        sql("SELECT id, named_struct('v', v) FROM (SELECT id, explode(bools) AS v FROM t)"))
    }
  }

  test("boolean ScalaUDF over an exploded boolean keeps its values") {
    spark.udf.register("flip", (x: Boolean) => !x)
    withBooleanArrays(numRows = 3000, arrayLength = 13) {
      checkSparkAnswerAndOperator(
        sql("SELECT id, flip(v) FROM (SELECT id, explode(bools) AS v FROM t)"))
    }
  }

}
