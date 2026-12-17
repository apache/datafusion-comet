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

import java.nio.charset.StandardCharsets.UTF_8

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Distinct, Generate, Join, LogicalPlan, Sample, Sort}
import org.apache.spark.sql.execution.{HiveResult, SQLExecution}
import org.apache.spark.sql.types._

/**
 * Writes the records of a SQL file test in sqllogictest format, with Spark's answers as the
 * expected results, so that an engine without Spark can run the same tests
 * (`native/comet-unplugged`).
 *
 * Values are formatted by Spark's `HiveResult`, as Spark's own SQL golden files are. An empty
 * string is written `(empty)` and a newline `\n`, because sqllogictest separates rows by line and
 * values by whitespace. Rows of a query whose plan is not sorted are written in the order
 * `rowsort` puts them in: compared value by value, as UTF-8 bytes.
 */
object SqlFileSlt {

  def statement(sql: String): String = s"statement ok\n${clean(sql)}\n"

  def error(sql: String): String = s"statement error\n${clean(sql)}\n"

  def query(df: DataFrame, sql: String): String = {
    val schema = df.schema
    // As Dataset.collect does, so that tasks see the session's settings, such as ANSI mode.
    val rows = SQLExecution
      .withNewExecutionId(df.queryExecution, Some(sql)) {
        HiveResult.hiveResultString(df.queryExecution.executedPlan)
      }
      .map(row => row.split("\t", -1).toSeq.map(escape))
    if (schema.isEmpty) {
      return statement(sql)
    }
    val sorted = isSorted(df.queryExecution.analyzed)
    val ordered = if (sorted) rows else rows.sortWith(compareRows(_, _) < 0)
    val types = schema.fields.map(f => typeChar(f.dataType)).mkString
    val mode = if (sorted) "" else " rowsort"
    s"query $types$mode\n${clean(sql)}\n----\n" + ordered.map(_.mkString(" ") + "\n").mkString
  }

  def file(source: String, configs: Seq[(String, String)], records: Seq[String]): String = {
    val header = Seq(s"# Generated from $source by CometSqlFileTestSuite on Spark " +
      s"${org.apache.spark.SPARK_VERSION}. Do not edit: change the .sql file and regenerate.") ++
      configs.map { case (key, value) => s"# spark-config: $key=$value" }
    (header.mkString("\n") +: records.map(_.stripSuffix("\n"))).mkString("\n\n") + "\n"
  }

  /** sqllogictest ends a record at a blank line. */
  private def clean(sql: String): String =
    sql.split("\n").map(_.stripTrailing()).filter(_.nonEmpty).mkString("\n")

  private def escape(value: String): String =
    if (value.isEmpty) "(empty)" else value.replace("\n", "\\n")

  private def typeChar(dataType: DataType): Char = dataType match {
    case BooleanType => 'B'
    case ByteType | ShortType | IntegerType | LongType => 'I'
    case FloatType | DoubleType | _: DecimalType => 'R'
    case _: StringType | _: CharType | _: VarcharType => 'T'
    case DateType => 'D'
    case TimestampType | TimestampNTZType => 'P'
    case _ => '?'
  }

  /** `SQLQueryTestHelper.isSemanticallySorted`, which Spark's golden files use. */
  private def isSorted(plan: LogicalPlan): Boolean = plan match {
    case _: Join | _: Aggregate | _: Generate | _: Sample | _: Distinct => false
    case sort: Sort if sort.global => true
    case _ => plan.children.exists(isSorted)
  }

  private def compareRows(a: Seq[String], b: Seq[String]): Int = {
    a.iterator
      .zip(b.iterator)
      .map { case (x, y) =>
        java.util.Arrays.compareUnsigned(x.getBytes(UTF_8), y.getBytes(UTF_8))
      }
      .find(_ != 0)
      .getOrElse(a.length.compare(b.length))
  }
}
