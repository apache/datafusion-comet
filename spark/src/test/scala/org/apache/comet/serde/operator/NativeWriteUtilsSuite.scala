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

import org.apache.spark.sql.catalyst.expressions.AttributeReference
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, DateType, IntegerType, StructField, StructType, TimestampNTZType, TimestampType}

class NativeWriteUtilsSuite extends AnyFunSuite {

  private def withConf[T](pairs: (String, String)*)(f: => T): T = {
    val conf = new SQLConf
    pairs.foreach { case (k, v) => conf.setConfString(k, v) }
    SQLConf.withExistingConf(conf)(f)
  }

  private val intAttr = AttributeReference("id", IntegerType)()
  private val dateAttr = AttributeReference("d", DateType)()
  private val tsAttr = AttributeReference("ts", TimestampType)()
  private val tsNtzAttr = AttributeReference("ts_ntz", TimestampNTZType)()
  private val nestedTsAttr =
    AttributeReference("s", StructType(Seq(StructField("ts", ArrayType(TimestampType)))))()

  test(
    "int96RebaseModeInWrite=LEGACY does not fall back for TIMESTAMP_MICROS in CORRECTED mode") {
    Seq("TIMESTAMP_MICROS", "timestamp_micros").foreach { outputType =>
      withConf(
        SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> outputType,
        SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key -> "CORRECTED",
        SQLConf.PARQUET_INT96_REBASE_MODE_IN_WRITE.key -> "LEGACY") {
        assert(
          NativeWriteUtils.legacyDatetimeRebaseWriteReason(Seq(intAttr, tsAttr)).isEmpty,
          s"expected no fallback for outputTimestampType=$outputType")
        assert(
          NativeWriteUtils.legacyDatetimeRebaseWriteReason(Seq(nestedTsAttr)).isEmpty,
          s"expected no fallback for nested timestamp with outputTimestampType=$outputType")
        assert(
          NativeWriteUtils.legacyDatetimeRebaseWriteReason(Seq(dateAttr, tsAttr)).isEmpty,
          s"expected no fallback for date+timestamp with outputTimestampType=$outputType")
      }
    }
  }

  test("int96RebaseModeInWrite=LEGACY keeps fallback for TIMESTAMP_MILLIS") {
    Seq("TIMESTAMP_MILLIS", "timestamp_millis").foreach { outputType =>
      withConf(
        SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> outputType,
        SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key -> "CORRECTED",
        SQLConf.PARQUET_INT96_REBASE_MODE_IN_WRITE.key -> "LEGACY") {
        Seq(Seq(intAttr, tsAttr), Seq(nestedTsAttr), Seq(dateAttr, tsAttr)).foreach { output =>
          val reason = NativeWriteUtils.legacyDatetimeRebaseWriteReason(output)
          assert(reason.isDefined, s"expected fallback for outputTimestampType=$outputType")
          assert(reason.get.contains(SQLConf.PARQUET_INT96_REBASE_MODE_IN_WRITE.key))
          assert(
            reason.get.contains(s"${SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key}=TIMESTAMP_MILLIS"))
        }
        assert(NativeWriteUtils.legacyDatetimeRebaseWriteReason(Seq(intAttr, dateAttr)).isEmpty)
        assert(NativeWriteUtils.legacyDatetimeRebaseWriteReason(Seq(intAttr, tsNtzAttr)).isEmpty)
      }
    }
  }

  test("int96RebaseModeInWrite=LEGACY keeps fallback when datetimeRebaseModeInWrite=EXCEPTION") {
    Seq("TIMESTAMP_MICROS", "TIMESTAMP_MILLIS").foreach { outputType =>
      withConf(
        SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> outputType,
        SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key -> "EXCEPTION",
        SQLConf.PARQUET_INT96_REBASE_MODE_IN_WRITE.key -> "LEGACY") {
        Seq(Seq(intAttr, tsAttr), Seq(nestedTsAttr), Seq(dateAttr, tsAttr)).foreach { output =>
          val reason = NativeWriteUtils.legacyDatetimeRebaseWriteReason(output)
          assert(
            reason.isDefined,
            s"expected fallback for outputTimestampType=$outputType with EXCEPTION mode")
          assert(reason.get.contains(SQLConf.PARQUET_INT96_REBASE_MODE_IN_WRITE.key))
          assert(reason.get.contains(s"${SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key}=EXCEPTION"))
        }
        assert(NativeWriteUtils.legacyDatetimeRebaseWriteReason(Seq(intAttr, dateAttr)).isEmpty)
        assert(NativeWriteUtils.legacyDatetimeRebaseWriteReason(Seq(intAttr, tsNtzAttr)).isEmpty)
      }
    }
  }

  test("int96RebaseModeInWrite=LEGACY falls back when writing INT96 timestamps") {
    Seq(None, Some("INT96"), Some("int96")).foreach { outputTypeOpt =>
      Seq("CORRECTED", "EXCEPTION").foreach { datetimeMode =>
        val baseConfs = Seq(
          SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key -> datetimeMode,
          SQLConf.PARQUET_INT96_REBASE_MODE_IN_WRITE.key -> "LEGACY")
        val confs = baseConfs ++
          outputTypeOpt.map(SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> _).toSeq
        withConf(confs: _*) {
          Seq(Seq(intAttr, tsAttr), Seq(nestedTsAttr)).foreach { output =>
            val reason = NativeWriteUtils.legacyDatetimeRebaseWriteReason(output)
            assert(
              reason.isDefined,
              s"expected fallback for outputTimestampType=$outputTypeOpt, mode=$datetimeMode")
            assert(reason.get.contains(SQLConf.PARQUET_INT96_REBASE_MODE_IN_WRITE.key))
            assert(!reason.get.contains(SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key))
          }
          assert(NativeWriteUtils.legacyDatetimeRebaseWriteReason(Seq(intAttr, dateAttr)).isEmpty)
          assert(
            NativeWriteUtils.legacyDatetimeRebaseWriteReason(Seq(intAttr, tsNtzAttr)).isEmpty)
        }
      }
    }
  }

  test("non-LEGACY int96RebaseModeInWrite does not add fallbacks") {
    Seq("INT96", "TIMESTAMP_MICROS", "TIMESTAMP_MILLIS").foreach { outputType =>
      Seq("CORRECTED", "EXCEPTION").foreach { datetimeMode =>
        Seq("CORRECTED", "EXCEPTION").foreach { int96Mode =>
          withConf(
            SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> outputType,
            SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key -> datetimeMode,
            SQLConf.PARQUET_INT96_REBASE_MODE_IN_WRITE.key -> int96Mode) {
            assert(
              NativeWriteUtils.legacyDatetimeRebaseWriteReason(Seq(dateAttr, tsAttr)).isEmpty,
              s"unexpected fallback for $outputType / $datetimeMode / $int96Mode")
          }
        }
      }
    }
  }

  test("datetimeRebaseModeInWrite=LEGACY falls back for dates and timestamps") {
    Seq("INT96", "TIMESTAMP_MICROS", "TIMESTAMP_MILLIS").foreach { outputType =>
      withConf(
        SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> outputType,
        SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key -> "LEGACY",
        SQLConf.PARQUET_INT96_REBASE_MODE_IN_WRITE.key -> "CORRECTED") {
        Seq(Seq(dateAttr), Seq(tsAttr), Seq(nestedTsAttr)).foreach { output =>
          val reason = NativeWriteUtils.legacyDatetimeRebaseWriteReason(output)
          assert(reason.isDefined, s"expected fallback for $output with $outputType")
          assert(reason.get.contains(SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key))
          assert(!reason.get.contains(SQLConf.PARQUET_INT96_REBASE_MODE_IN_WRITE.key))
        }
        assert(NativeWriteUtils.legacyDatetimeRebaseWriteReason(Seq(intAttr, tsNtzAttr)).isEmpty)
      }
    }
  }

  test("both LEGACY modes report int96RebaseModeInWrite only when outputTimestampType is INT96") {
    Seq("TIMESTAMP_MICROS", "TIMESTAMP_MILLIS").foreach { outputType =>
      withConf(
        SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> outputType,
        SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key -> "LEGACY",
        SQLConf.PARQUET_INT96_REBASE_MODE_IN_WRITE.key -> "LEGACY") {
        val reason = NativeWriteUtils.legacyDatetimeRebaseWriteReason(Seq(tsAttr))
        assert(reason.isDefined)
        assert(reason.get.contains(SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key))
        assert(!reason.get.contains(SQLConf.PARQUET_INT96_REBASE_MODE_IN_WRITE.key))
      }
    }

    withConf(
      SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "INT96",
      SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key -> "LEGACY",
      SQLConf.PARQUET_INT96_REBASE_MODE_IN_WRITE.key -> "LEGACY") {
      val reason = NativeWriteUtils.legacyDatetimeRebaseWriteReason(Seq(tsAttr))
      assert(reason.isDefined)
      assert(reason.get.contains(SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key))
      assert(reason.get.contains(SQLConf.PARQUET_INT96_REBASE_MODE_IN_WRITE.key))
    }
  }
}
