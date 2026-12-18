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

import scala.util.Random

import org.apache.spark.sql.CometTestBase
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper

import org.apache.comet.testing.{DataGenOptions, FuzzDataGenerator, ParquetGenerator, SchemaGenOptions}
import org.apache.comet.udf.codegen.CometScalaUDFCodegen

/**
 * Test suite for Spark `hash` (murmur3) and `xxhash64` compatibility between Spark and Comet.
 *
 * These tests verify that Comet's native implementations produce identical results to Spark for
 * all supported data types.
 */
class CometHashExpressionSuite extends CometTestBase with AdaptiveSparkPlanHelper {

  private def checkNativeHashes(query: String): Unit = {
    withSQLConf(CometConf.COMET_SCALA_UDF_CODEGEN_ENABLED.key -> "true") {
      CometScalaUDFCodegen.resetStats()
      checkSparkAnswerAndImpl(sql(query), native = Seq("hash", "xxhash64"))
      val stats = CometScalaUDFCodegen.stats()
      assert(
        stats.compileCount + stats.cacheHitCount == 0,
        s"unexpected dispatcher activity: $stats")
    }
  }

  test("hash - decimal (precision <= 18)") {
    Seq((10, 2), (18, 0), (18, 10)).foreach { case (precision, scale) =>
      withTable("t") {
        sql(s"CREATE TABLE t(c DECIMAL($precision, $scale)) USING parquet")
        sql("INSERT INTO t VALUES (1.23), (-1.23), (0.0), (null)")
        checkNativeHashes("SELECT c, hash(c), xxhash64(c) FROM t ORDER BY c")
      }
    }
  }

  test("hash - decimal (precision > 18)") {
    Seq((19, 0), (20, 2), (38, 0), (38, 10), (38, 38)).foreach { case (precision, scale) =>
      withTable("t") {
        sql(s"CREATE TABLE t(c DECIMAL($precision, $scale)) USING parquet")
        val max = BigInt(10).pow(precision) - 1
        val unscaled = Seq(BigInt(0), max, -max) ++
          Seq(1, 127, 128, 129, 255, 256, 32767, 32768).flatMap(v =>
            Seq(BigInt(v), -BigInt(v))) ++
          Seq(
            BigInt(Long.MaxValue),
            BigInt(Long.MaxValue) + 1,
            BigInt(Long.MinValue),
            BigInt(Long.MinValue) - 1)
        val values = unscaled.map { v =>
          val decimal = new java.math.BigDecimal(v.bigInteger, scale).toPlainString
          s"(CAST('$decimal' AS DECIMAL($precision, $scale)))"
        }
        sql(s"INSERT INTO t VALUES ${(values :+ "(null)").mkString(",")}")
        checkNativeHashes("SELECT c, hash(c), xxhash64(c) FROM t")
        checkNativeHashes("SELECT hash(1, c, c), xxhash64(1, c, c) FROM t")
      }
    }
  }

  test("hash - array of decimal (precision > 18)") {
    withTable("t") {
      sql("CREATE TABLE t(c ARRAY<DECIMAL(38, 0)>) USING parquet")
      sql("""INSERT INTO t VALUES (array(127, 128, -128, -129)),
          (array(99999999999999999999999999999999999999BD, null, -1)),
          (array()), (array(null)), (null)""")
      checkNativeHashes("SELECT hash(c), xxhash64(c), hash(1, c, c), xxhash64(1, c, c) FROM t")
    }
  }

  test("hash - struct with decimal (precision > 18)") {
    withTable("t") {
      sql("CREATE TABLE t(c STRUCT<a: INT, b: DECIMAL(38, 2)>) USING parquet")
      sql("""INSERT INTO t VALUES (named_struct('a', 1, 'b', 1.28)),
          (named_struct('a', 2, 'b', -1.29)), (named_struct('a', null, 'b', null)),
          (named_struct('a', 3, 'b', 999999999999999999999999999999999999.99BD)), (null)""")
      checkNativeHashes("SELECT hash(c), xxhash64(c), hash(1, c, c), xxhash64(1, c, c) FROM t")
      checkNativeHashes("SELECT hash(array(c, c)), xxhash64(array(c, c)) FROM t")
    }
  }

  test("hash - map with decimal (precision > 18) keys and values") {
    withSQLConf("spark.sql.legacy.allowHashOnMapType" -> "true") {
      withTable("t") {
        sql("CREATE TABLE t(c MAP<DECIMAL(38, 0), DECIMAL(38, 0)>) USING parquet")
        sql("""INSERT INTO t VALUES (map(128, -129, -128, 127)),
            (map(99999999999999999999999999999999999999BD, null)),
            (map()), (null)""")
        checkNativeHashes("SELECT hash(c), xxhash64(c), hash(1, c, c), xxhash64(1, c, c) FROM t")
      }
    }
  }

  test("hash - fuzz test") {
    val r = new Random(42)
    val options = SchemaGenOptions(generateStruct = true)
    val schema = FuzzDataGenerator.generateNestedSchema(r, 50, 1, 2, options)
    withTempPath { filename =>
      ParquetGenerator.makeParquetFile(
        r,
        spark,
        filename.toString,
        schema,
        1000,
        DataGenOptions())
      spark.read.parquet(filename.toString).createOrReplaceTempView("t1")
      for (col <- schema.fields) {
        val name = col.name
        checkSparkAnswer(s"select $name, hash($name), xxhash64($name) from t1 order by $name")
      }
    }
  }
}
