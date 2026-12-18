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

package org.apache.comet.serde.operator

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import org.apache.iceberg.expressions.Expressions
import org.apache.spark.sql.catalyst.expressions.AttributeReference
import org.apache.spark.sql.types.VariantType

class CometIcebergNativeScanVariantSuite extends AnyFunSuite with Matchers {

  test("variant null residuals are not serialized") {
    for (predicate <- Seq(Expressions.isNull("value"), Expressions.notNull("value"))) {
      withClue(predicate) {
        CometIcebergNativeScan
          .icebergExprToProto(
            predicate,
            Seq(AttributeReference("value", VariantType)()),
            Set.empty)
          .isEmpty shouldBe true
      }
    }
  }
}
