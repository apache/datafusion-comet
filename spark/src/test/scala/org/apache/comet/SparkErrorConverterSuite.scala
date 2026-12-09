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

import java.time.DateTimeException

import org.scalatest.funsuite.AnyFunSuite

import org.apache.spark.{SPARK_VERSION, SparkException, SparkThrowable}
import org.apache.spark.sql.comet.shims.ShimParquetErrors
import org.apache.spark.sql.comet.util.Utils

import org.apache.comet.CometSparkSessionExtensions.isSpark40Plus

class SparkErrorConverterSuite extends AnyFunSuite {

  test("ArithmeticOverflow preserves the suggested function") {
    for (function <- Seq("try_add", "try_subtract", "try_multiply")) {
      val error = SparkErrorConverter
        .convertErrorType(
          "ArithmeticOverflow",
          "ARITHMETIC_OVERFLOW",
          Map("fromType" -> "long", "functionName" -> function),
          Array.empty,
          null)
        .getOrElse(fail("Expected arithmetic overflow"))
      assert(error.isInstanceOf[ArithmeticException])
      assert(error.asInstanceOf[SparkThrowable].getErrorClass == "ARITHMETIC_OVERFLOW")
      assert(
        error.getMessage.contains(
          s"Use '$function' to tolerate overflow and return NULL instead."))
    }
  }

  private def castToDatetimeError(fromType: String, value: String): Throwable =
    SparkErrorConverter
      .convertErrorType(
        "InvalidInputInCastToDatetime",
        "CAST_INVALID_INPUT",
        Map("fromType" -> fromType, "toType" -> "TIMESTAMP", "value" -> value),
        Array.empty,
        "")
      .getOrElse(fail("Expected InvalidInputInCastToDatetime to be converted"))

  test("InvalidInputInCastToDatetime prints a double value as Spark does") {
    for (value <- Seq("NaN", "Infinity", "-Infinity")) {
      val error = castToDatetimeError("DOUBLE", value)
      // SparkDateTimeException is private[spark], so check its public parent.
      assert(error.isInstanceOf[DateTimeException])
      assert(error.asInstanceOf[SparkThrowable].getErrorClass == "CAST_INVALID_INPUT")
      assert(
        error.getMessage.contains(
          s"""The value $value of the type "DOUBLE" cannot be cast to "TIMESTAMP""""),
        error.getMessage)
    }
  }

  test("InvalidInputInCastToDatetime still quotes a string value") {
    val error = castToDatetimeError("STRING", "abc")
    assert(error.isInstanceOf[DateTimeException])
    assert(
      error.getMessage.contains("""The value 'abc' of the type "STRING" cannot be cast"""),
      error.getMessage)
  }

  test("ArithmeticOverflow without a suggested function remains compatible") {
    // Accept both older payloads without the key and unary errors with an empty function.
    for (params <- Seq(
        Map("fromType" -> "integer"),
        Map("fromType" -> "integer", "functionName" -> ""))) {
      val error = SparkErrorConverter
        .convertErrorType("ArithmeticOverflow", "ARITHMETIC_OVERFLOW", params, Array.empty, null)
        .getOrElse(fail("Expected arithmetic overflow"))
      assert(error.asInstanceOf[SparkThrowable].getErrorClass == "ARITHMETIC_OVERFLOW")
      assert(error.asInstanceOf[SparkThrowable].getMessageParameters.get("alternative") == "")
      assert(!error.getMessage.contains("try_"))
    }
  }

  test("CannotReadFile converts to a FAILED_READ_FILE SparkException naming the file") {
    val ex = SparkErrorConverter
      .convertErrorType(
        "CannotReadFile",
        "",
        Map(
          "filePath" -> "file:/tmp/data/part-0.parquet",
          "message" -> "Parquet error: bad footer"),
        Array.empty,
        null)
      .getOrElse(fail("Expected CannotReadFile to be converted to a Spark exception"))
    // `cannotReadFilesError` IS the FAILED_READ_FILE path. Assert on the version-stable message
    // ("Encountered error while reading file ...") rather than the `FAILED_READ_FILE` literal,
    // which only Spark 4.x prepends to getMessage as the error-class tag (3.5 does not).
    assert(ex.getMessage.contains("Encountered error while reading file"))
    assert(ex.getMessage.contains("part-0.parquet"))
  }

  test("CannotReadFile with empty native path names the file of a single-file task") {
    // A read failure raised outside the native Parquet scan carries no path; when the task reads
    // one file, convertToSparkException names it from the task's file list.
    val json =
      """{"errorType":"CannotReadFile","errorClass":"",""" +
        """"params":{"filePath":"","message":"Parquet error: bad footer"}}"""
    val ex = SparkErrorConverter.convertToSparkException(
      new org.apache.comet.exceptions.CometQueryExecutionException(json),
      taskFilePaths = Seq("file:/tmp/data/part-7.parquet"))
    // Version-stable assertion (see above): only Spark 4.x renders the FAILED_READ_FILE class tag.
    assert(ex.getMessage.contains("Encountered error while reading file"))
    assert(ex.getMessage.contains("part-7.parquet"))
  }

  test("CannotReadFile with empty native path names no file of a multi-file task") {
    // Naming the task's joined file list would blame files that did not fail.
    val json =
      """{"errorType":"CannotReadFile","errorClass":"",""" +
        """"params":{"filePath":"","message":"Parquet error: bad footer"}}"""
    val ex = SparkErrorConverter.convertToSparkException(
      new org.apache.comet.exceptions.CometQueryExecutionException(json),
      taskFilePaths = Seq("file:/tmp/data/part-7.parquet", "file:/tmp/data/part-8.parquet"))
    assert(ex.getMessage.contains("Encountered error while reading file"))
    assert(!ex.getMessage.contains("part-7.parquet"))
    assert(!ex.getMessage.contains("part-8.parquet"))
  }

  test("CannotReadFile prefers the native path over the per-task file list") {
    // When the native error supplied a path, keep it rather than the fallback list.
    val json =
      """{"errorType":"CannotReadFile","errorClass":"",""" +
        """"params":{"filePath":"file:/tmp/data/native.parquet","message":"Parquet error: corrupt footer"}}"""
    val ex = SparkErrorConverter.convertToSparkException(
      new org.apache.comet.exceptions.CometQueryExecutionException(json),
      taskFilePaths = Seq("file:/tmp/data/fallback.parquet"))
    assert(ex.getMessage.contains("native.parquet"))
    assert(!ex.getMessage.contains("fallback.parquet"))
  }

  test("ParquetTimestampOverflow wraps the arithmetic cause in a file-read SparkException") {
    val path = "file:///tmp/data/bad%20timestamp%25.parquet"
    val json =
      s"""{"errorType":"ParquetTimestampOverflow","errorClass":"","params":{"filePath":"$path"}}"""
    val ex = SparkErrorConverter.convertToSparkException(
      new org.apache.comet.exceptions.CometQueryExecutionException(json),
      taskFilePaths = Seq("file:///tmp/data/healthy.parquet", path))
    assert(ex.getClass == classOf[SparkException])
    val error = ex.asInstanceOf[SparkException]
    val errorClass =
      if (isSpark40Plus) "FAILED_READ_FILE.NO_HINT" else "_LEGACY_ERROR_TEMP_2064"
    assert(error.getErrorClass == errorClass)
    assert(error.getMessageParameters.get("path") == path)
    assert(error.getCause.getClass == classOf[ArithmeticException])
    assert(error.getCause.getMessage == "long overflow")
  }

  private val ReadAncientDatetimeClass =
    "INCONSISTENT_BEHAVIOR_CROSS_VERSION.READ_ANCIENT_DATETIME"

  private def assertReadAncientDatetime(
      ex: Throwable,
      format: String,
      config: String,
      option: String): Unit = ex match {
    // SparkUpgradeException is private[spark], so match on the public SparkThrowable.
    case e: SparkThrowable if ex.getClass.getName == "org.apache.spark.SparkUpgradeException" =>
      assert(e.getErrorClass == ReadAncientDatetimeClass)
      val params = e.getMessageParameters
      assert(params.get("format") == format)
      assert(params.get("config") == s""""$config"""")
      assert(params.get("option") == s""""$option"""")
    case other => fail(s"Expected SparkUpgradeException, got $other")
  }

  Seq(
    ("Parquet", "spark.sql.parquet.datetimeRebaseModeInRead", "datetimeRebaseMode"),
    ("Parquet INT96", "spark.sql.parquet.int96RebaseModeInRead", "int96RebaseMode")).foreach {
    case (format, config, option) =>
      test(s"ReadAncientDatetime converts to SparkUpgradeException for $format") {
        val ex = SparkErrorConverter
          .convertErrorType(
            "ReadAncientDatetime",
            ReadAncientDatetimeClass,
            Map("format" -> format, "column" -> "d"),
            Array.empty,
            null)
          .getOrElse(fail("Expected ReadAncientDatetime to be converted to a Spark exception"))
        assertReadAncientDatetime(ex, format, config, option)
      }

      test(s"ReadAncientDatetime native JSON converts to SparkUpgradeException for $format") {
        val json =
          s"""{"errorType":"ReadAncientDatetime","errorClass":"$ReadAncientDatetimeClass",""" +
            s""""params":{"format":"$format","column":"d"}}"""
        val ex = SparkErrorConverter.convertToSparkException(
          new org.apache.comet.exceptions.CometQueryExecutionException(json))
        assertReadAncientDatetime(ex, format, config, option)
      }
  }

  test("ReadAncientDatetime with an unknown format fails rather than converting") {
    val e = intercept[Exception] {
      SparkErrorConverter.convertErrorType(
        "ReadAncientDatetime",
        ReadAncientDatetimeClass,
        Map("format" -> "ORC", "column" -> "d"),
        Array.empty,
        null)
    }
    assert(e.getMessage.contains("Unrecognized format ORC"))
  }

  private def castOverflowError(fromType: String, value: String): Throwable = {
    SparkErrorConverter
      .convertErrorType(
        "CastOverFlow",
        "CAST_OVERFLOW",
        Map("fromType" -> fromType, "toType" -> "INT", "value" -> value),
        Array.empty,
        null)
      .getOrElse(fail("Expected CastOverFlow to be converted to a Spark exception"))
  }

  private def assertCastOverflowContains(
      fromType: String,
      value: String,
      expectedMessagePart: String): Unit = {
    val err = castOverflowError(fromType, value)
    assert(
      !err.isInstanceOf[NumberFormatException],
      s"Unexpected parse failure for $fromType $value")
    assert(
      err.getMessage.contains(expectedMessagePart),
      s"Expected '${err.getMessage}' to contain '$expectedMessagePart' for $fromType $value")
  }

  private def assertCastOverflowContainsNaN(fromType: String, value: String): Unit = {
    val err = castOverflowError(fromType, value)
    assert(
      !err.isInstanceOf[NumberFormatException],
      s"Unexpected parse failure for $fromType $value")
    assert(
      err.getMessage.toLowerCase.contains("nan"),
      s"Expected '${err.getMessage}' to contain NaN for $fromType $value")
  }

  test("CastOverFlow conversion handles all float positive infinity literals") {
    Seq("inf", "+inf", "infinity", "+infinity").foreach { value =>
      assertCastOverflowContains("FLOAT", value, "Infinity")
    }
  }

  test("CastOverFlow conversion handles all float negative infinity literals") {
    Seq("-inf", "-infinity").foreach { value =>
      assertCastOverflowContains("FLOAT", value, "-Infinity")
    }
  }

  test("CastOverFlow conversion handles all float NaN literals") {
    Seq("nan", "+nan", "-nan").foreach { value =>
      assertCastOverflowContainsNaN("FLOAT", value)
    }
  }

  test("CastOverFlow conversion handles float standard numeric literal fallback") {
    assertCastOverflowContains("FLOAT", "1.5", "1.5")
  }

  test("CastOverFlow conversion handles all double positive infinity literals") {
    Seq("inf", "infd", "+inf", "+infd", "infinity", "infinityd", "+infinity", "+infinityd")
      .foreach { value =>
        assertCastOverflowContains("DOUBLE", value, "Infinity")
      }
  }

  test("CastOverFlow conversion handles all double negative infinity literals") {
    Seq("-inf", "-infd", "-infinity", "-infinityd").foreach { value =>
      assertCastOverflowContains("DOUBLE", value, "-Infinity")
    }
  }

  test("CastOverFlow conversion handles all double NaN literals") {
    Seq("nan", "nand", "+nan", "+nand", "-nan", "-nand").foreach { value =>
      assertCastOverflowContainsNaN("DOUBLE", value)
    }
  }

  test("CastOverFlow conversion handles double standard numeric literal fallback") {
    assertCastOverflowContains("DOUBLE", "1.5", "1.5")
    assertCastOverflowContains("DOUBLE", "1.5d", "1.5")
  }

  test("a field requested more than once fails the read on the Spark releases that raise it") {
    // SPARK-60262 is in 4.0.5, 4.1.4, 4.2.1 and 4.3.0, and never reaches the 3.5 line. Another
    // build can carry it under an older version string, so only a plain release is pinned.
    assume(SPARK_VERSION.matches("""\d+\.\d+\.\d+"""))
    val raises = Utils.majorMinorPatchVersion(SPARK_VERSION).exists {
      case (4, 0, patch) => patch >= 5
      case (4, 1, patch) => patch >= 4
      case (4, 2, patch) => patch >= 1
      case (major, minor, _) => major > 4 || (major == 4 && minor >= 3)
    }
    assert(ShimParquetErrors.failsOnFieldRequestedMoreThanOnce == raises, SPARK_VERSION)
  }

  test("ParquetFieldRequestedMoreThanOnce converts to the read failure Spark raises") {
    assume(ShimParquetErrors.failsOnFieldRequestedMoreThanOnce)
    val error = SparkErrorConverter
      .convertErrorType(
        "ParquetFieldRequestedMoreThanOnce",
        "PARQUET_FIELD_REQUESTED_MORE_THAN_ONCE",
        Map(
          "requestedFields" -> "`x`, `a`",
          "parquetField" -> "`A`",
          "filePath" -> "file:/tmp/f.parquet"),
        Array.empty,
        "")
      .getOrElse(fail("Expected ParquetFieldRequestedMoreThanOnce to be converted"))
    assert(error.asInstanceOf[SparkThrowable].getErrorClass == "FAILED_READ_FILE.NO_HINT")
    val cause = error.getCause.asInstanceOf[SparkThrowable]
    assert(cause.getErrorClass == "PARQUET_FIELD_REQUESTED_MORE_THAN_ONCE")
    assert(
      error.getCause.getMessage.contains(
        "Requested fields `x`, `a` resolve to the same Parquet field `A`, which can be read " +
          "only once."))
  }
}
