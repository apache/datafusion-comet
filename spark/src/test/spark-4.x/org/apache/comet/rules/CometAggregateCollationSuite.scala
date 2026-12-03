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

package org.apache.comet.rules

import scala.jdk.CollectionConverters._

import org.apache.spark.sql.{CometTestBase, Row}
import org.apache.spark.sql.catalyst.expressions.aggregate.Partial
import org.apache.spark.sql.comet.{CometBaseAggregate, CometSortAggregateExec}
import org.apache.spark.sql.execution.aggregate.BaseAggregateExec
import org.apache.spark.sql.types.{ArrayType, DataType, StringType, StructField, StructType}

import org.apache.comet.{CometConf, CometExplainInfo}
import org.apache.comet.serde.{OperatorOuterClass, QueryPlanSerde}

/**
 * `canAggregateBeConverted` must reject the same grouping keys as `CometBaseAggregate.doConvert`.
 * End-to-end SQL cannot reach this today: Spark sorts collated grouping keys and Comet declines
 * that sort, so the aggregate never gets a native child. Plan the query with Comet disabled and
 * call the checks directly instead. See https://github.com/apache/datafusion-comet/issues/6906.
 */
class CometAggregateCollationSuite extends CometTestBase {

  private val collatedReason = "Grouping on non-default collated strings is not supported"

  private val lcase = StringType("UTF8_LCASE")

  private def partialAggregate(keyType: DataType, keys: Seq[Any]): BaseAggregateExec = {
    val schema = StructType(Seq(StructField("k", keyType)))
    val rows = keys.map(Row(_)).asJava
    var aggregate: BaseAggregateExec = null
    withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
      withTempView("collation_agg") {
        spark.createDataFrame(rows, schema).createOrReplaceTempView("collation_agg")
        val plan =
          spark
            .sql("SELECT k, count(*) FROM collation_agg GROUP BY k")
            .queryExecution
            .executedPlan
        aggregate = stripAQEPlan(plan)
          .collectFirst {
            case agg: BaseAggregateExec
                if agg.aggregateExpressions.nonEmpty &&
                  agg.aggregateExpressions.forall(_.mode == Partial) =>
              agg
          }
          .getOrElse(fail(s"No Partial aggregate for $keyType in:\n$plan"))
      }
    }
    assert(aggregate.groupingExpressions.map(_.dataType) == Seq(keyType), aggregate.toString)
    aggregate
  }

  private def stringKeyAggregate(keyType: StringType): BaseAggregateExec =
    partialAggregate(keyType, Seq("a", "A", "b"))

  /**
   * Calls `doConvert` directly, so the sort below a collated key cannot mask its result, and
   * returns the result with the fallback reasons it recorded on the aggregate. `doConvert` is
   * shared by every aggregate serde, so the sort aggregate one stands in for all of them.
   */
  private def convertDirectly(
      aggregate: BaseAggregateExec): (Option[OperatorOuterClass.Operator], Set[String]) = {
    val result =
      CometSortAggregateExec.doConvert(aggregate, OperatorOuterClass.Operator.newBuilder())
    (result, aggregate.getTagValue(CometExplainInfo.FALLBACK_REASONS).getOrElse(Set.empty))
  }

  private def assertRejectsCollatedKey(aggregate: BaseAggregateExec): Unit = {
    assert(!CometExecRule(spark).canAggregateBeConverted(aggregate, Partial))
    assert(
      CometBaseAggregate
        .unsupportedGroupingReason(aggregate.groupingExpressions)
        .contains(collatedReason))
    val (result, reasons) = convertDirectly(aggregate)
    assert(result.isEmpty)
    assert(reasons.contains(collatedReason), reasons)
  }

  test("canAggregateBeConverted rejects a non-default collated grouping key (issue #6906)") {
    val aggregate = stringKeyAggregate(lcase)
    assert(QueryPlanSerde.isStringCollationType(aggregate.groupingExpressions.head.dataType))
    assert(!CometExecRule(spark).canAggregateBeConverted(aggregate, Partial))
    assert(
      CometBaseAggregate
        .unsupportedGroupingReason(aggregate.groupingExpressions)
        .contains(collatedReason))
  }

  test("doConvert falls back on a non-default collated grouping key with the collation reason") {
    val (result, reasons) = convertDirectly(stringKeyAggregate(lcase))
    assert(result.isEmpty)
    assert(reasons.contains(collatedReason), reasons)
  }

  test("a grouping key with a nested collated string in a struct is rejected") {
    val keyType = StructType(Seq(StructField("s", lcase)))
    assertRejectsCollatedKey(partialAggregate(keyType, Seq(Row("a"), Row("A"), Row("b"))))
  }

  test("a grouping key with a nested collated string in an array is rejected") {
    val keyType = ArrayType(lcase)
    assertRejectsCollatedKey(partialAggregate(keyType, Seq(Seq("a"), Seq("A"), Seq("b"))))
  }

  test("canAggregateBeConverted still accepts a default UTF8_BINARY grouping key") {
    val aggregate = stringKeyAggregate(StringType)
    assert(CometExecRule(spark).canAggregateBeConverted(aggregate, Partial))
    assert(CometBaseAggregate.unsupportedGroupingReason(aggregate.groupingExpressions).isEmpty)
  }
}
