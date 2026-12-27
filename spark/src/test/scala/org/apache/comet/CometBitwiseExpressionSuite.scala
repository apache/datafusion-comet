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

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.CometTestBase

class CometBitwiseExpressionSuite extends CometTestBase {

  test("bitwise_get - throws exceptions") {
    def checkSparkAndCometEqualThrows(query: String): Unit = {
      checkSparkAnswerMaybeThrows(sql(query)) match {
        case (Some(sparkExc), Some(cometExc)) =>
          assert(sparkExc.getMessage == cometExc.getMessage)
        case _ => fail("Exception should be thrown")
      }
    }
    checkSparkAndCometEqualThrows("select bit_get(1000, -30)")
    checkSparkAndCometEqualThrows("select bit_get(cast(1000 as byte), 9)")
    checkSparkAndCometEqualThrows("select bit_count(cast(null as byte), 4)")
    checkSparkAndCometEqualThrows("select bit_count(1000, cast(null as int))")
  }

  // SQL cannot write a Parquet UINT_32 column directly, so keep UINT_32 coverage in Scala.
  test("bitwise_get and bitwise_count over Parquet UINT_32") {
    Seq(true, false).foreach { dictionaryEnabled =>
      withTempDir { dir =>
        val path = new Path(dir.toURI.toString, "test.parquet")
        makeParquetFileAllPrimitiveTypes(path, dictionaryEnabled, 0, 10000, nullEnabled = false)
        val table = spark.read.parquet(path.toString)
        checkSparkAnswerAndOperator(
          table.selectExpr(
            "bit_get(_11, 0)",
            "bit_get(_11, 31)",
            "bit_get(_11, 32)",
            "bit_get(_11, 63)",
            "bit_count(_11)"))
      }
    }
  }
}
