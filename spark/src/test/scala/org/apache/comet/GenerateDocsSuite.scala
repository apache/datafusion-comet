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

import java.io.{BufferedOutputStream, ByteArrayOutputStream}
import java.nio.charset.StandardCharsets

import org.scalatest.funsuite.AnyFunSuite

import org.apache.spark.sql.comet.util.Utils

import org.apache.comet.expressions.CometEvalMode
import org.apache.comet.serde.{CometMakeTimestamp, CometRLike, CometToUnixTimestamp, NativeOptInAvailable}

class GenerateDocsSuite extends AnyFunSuite {

  private val configKey = "spark.comet.expression.RLike.allowIncompatible"

  test("conditional-native expressions describe both default routing paths") {
    assert(CometRLike.hasConditionalNativeDefault)

    val markdown = GenerateDocs.renderExpressionCompatNotes(
      Seq(GenerateDocs.ExprNotes(
        "RLike",
        CometRLike.getCompatibleNotes(),
        CometRLike.getIncompatibleReasons(),
        Seq.empty,
        nativeOptIn = true,
        nativeOptInConfigKey = configKey,
        conditionalNativeDefault = true,
        codegenDispatchFallback = false)))

    val expected =
      s"""
         |## RLike
         |
         |The following cases use Comet's native implementation by default:
         |
         |- A `UTF8_BINARY` literal pattern admitted by the [plan-time compatibility analyzer](../../regex.md#when-the-rust-engine-is-safe) is evaluated natively by default.
         |
         |For applicable cases that are not selected for native execution automatically, `RLike` is evaluated in the JVM using Spark's own code-generated implementation (run inside the Comet pipeline) by default. Set `$configKey=true` to explicitly select Comet's native implementation, which has the following differences from Spark:
         |
         |- For applicable literal patterns outside the automatically admitted subset, the native Rust regex engine may behave differently from Java regex.
         |""".stripMargin

    assert(markdown == expected)
    assert(!markdown.contains("By default, `RLike` is evaluated in the JVM"))
    assert(!markdown.contains("differences from Spark are always present"))
    assert(
      markdown.contains(
        "[plan-time compatibility analyzer](../../regex.md#when-the-rust-engine-is-safe)"))
  }

  test("dispatch-only datetime expressions have no native opt-in compatibility notes") {
    val notes =
      Seq("MakeTimestamp" -> CometMakeTimestamp, "ToUnixTimestamp" -> CometToUnixTimestamp).map {
        case (name, serde) =>
          GenerateDocs.ExprNotes(
            name,
            serde.getCompatibleNotes(),
            serde.getIncompatibleReasons(),
            serde.getUnsupportedReasons(),
            nativeOptIn = serde.isInstanceOf[NativeOptInAvailable],
            nativeOptInConfigKey = CometConf.getExprAllowIncompatConfigKey(name),
            conditionalNativeDefault = false,
            codegenDispatchFallback = false)
      }
    assert(GenerateDocs.renderExpressionCompatNotes(notes).isEmpty)
  }

  test("ordinary native opt-in expression output is unchanged") {
    val markdown = GenerateDocs.renderExpressionCompatNotes(
      Seq(GenerateDocs.ExprNotes(
        "OptInExpr",
        Seq.empty,
        Seq("Native difference."),
        Seq.empty,
        nativeOptIn = true,
        nativeOptInConfigKey = "spark.comet.expression.OptInExpr.allowIncompatible",
        conditionalNativeDefault = false,
        codegenDispatchFallback = false)))

    val expected =
      "\n## OptInExpr\n" +
        "\nBy default, `OptInExpr` is evaluated in the JVM using Spark's own code-generated" +
        " implementation (run inside the Comet pipeline), which matches Spark exactly." +
        " Set `spark.comet.expression.OptInExpr.allowIncompatible=true` to opt into Comet's" +
        " native implementation instead, which has the following differences from Spark:\n\n" +
        "- Native difference.\n"

    assert(markdown == expected)
  }

  test("ordinary expression headings are unchanged") {
    val markdown = GenerateDocs.renderExpressionCompatNotes(
      Seq(GenerateDocs.ExprNotes(
        "OrdinaryExpr",
        Seq("Always-present difference."),
        Seq("Incompatible case."),
        Seq("Unsupported case."),
        nativeOptIn = false,
        nativeOptInConfigKey = "spark.comet.expression.OrdinaryExpr.allowIncompatible",
        conditionalNativeDefault = false,
        codegenDispatchFallback = false)))

    assert(
      markdown.contains(
        "The following differences from Spark are always present and do not require any " +
          "additional configuration:"))
    assert(
      markdown.contains(
        "The following incompatibilities cause `OrdinaryExpr` to fall back to Spark by " +
          "default."))
    assert(
      markdown.contains(
        "The following cases are not supported by Comet and always fall back to Spark,"))
  }

  test("cast compatibility matrix reflects TimeType on Spark 4.1+") {
    Seq(CometEvalMode.LEGACY, CometEvalMode.TRY, CometEvalMode.ANSI).foreach { mode =>
      val baos = new ByteArrayOutputStream()
      val out = new BufferedOutputStream(baos)
      GenerateDocs.writeCastMatrixForMode(out, mode)
      out.flush()
      val markdown = baos.toString(StandardCharsets.UTF_8.name())
      val tableRows = markdown.linesIterator.filter(_.startsWith("|")).toSeq
      assert(tableRows.size > 2)

      val headers = tableRows.head.split("\\|").map(_.trim).drop(2)
      val dataRows = tableRows
        .drop(2)
        .map { row =>
          val cells = row.split("\\|").map(_.trim).drop(1)
          cells.head -> cells.tail
        }
        .toMap

      Utils.defaultTimeType match {
        case Some(_) =>
          val timeIdx = headers.indexOf("time")
          assert(timeIdx >= 0, s"Expected time column in $mode cast matrix")
          val timeRow =
            dataRows.getOrElse("time", fail(s"Expected time row in $mode cast matrix"))
          assert(timeRow(timeIdx) == "-")

          val stringIdx = headers.indexOf("string")
          assert(stringIdx >= 0)
          assert(timeRow(stringIdx) == "U")
          assert(dataRows("string")(timeIdx) == "U")

          assert(timeRow.forall(Set("-", "N/A", "U").contains))
          assert(dataRows.values.forall(row => Set("-", "N/A", "U").contains(row(timeIdx))))
        case None =>
          assert(!headers.contains("time"))
          assert(!dataRows.contains("time"))
      }
    }
  }
}
