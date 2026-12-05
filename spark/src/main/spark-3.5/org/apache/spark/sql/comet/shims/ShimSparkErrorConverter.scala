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

package org.apache.spark.sql.comet.shims

import java.io.FileNotFoundException

import scala.util.matching.Regex

import org.apache.spark.{QueryContext, SparkDateTimeException, SparkException}
import org.apache.spark.sql.catalyst.trees.SQLQueryContext
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.execution.datasources.{DataSourceUtils, SchemaColumnConvertNotSupportedException}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

object ShimSparkErrorConverter {
  val ObjectLocationPattern: Regex = "Object at location (.+?) not found".r
}

/**
 * Spark 3.5 implementation for converting error types to proper Spark exceptions.
 *
 * Handles all error cases using the Spark 3.5 QueryExecutionErrors API. The 4 cases with API
 * differences from Spark 4.0 are handled with Spark 3.x-specific calls.
 */
trait ShimSparkErrorConverter {

  private def sqlCtx(context: Array[QueryContext]): SQLQueryContext =
    context.headOption.map(_.asInstanceOf[SQLQueryContext]).getOrElse(null)

  private def parseFloatLiteral(value: String): Float = {
    value.toLowerCase match {
      case "inf" | "+inf" | "infinity" | "+infinity" => Float.PositiveInfinity
      case "-inf" | "-infinity" => Float.NegativeInfinity
      case "nan" | "+nan" | "-nan" => Float.NaN
      case _ => value.toFloat
    }
  }

  private def parseDoubleLiteral(value: String): Double = {
    val normalized = value.toLowerCase.stripSuffix("d")
    normalized match {
      case "inf" | "+inf" | "infinity" | "+infinity" => Double.PositiveInfinity
      case "-inf" | "-infinity" => Double.NegativeInfinity
      case "nan" | "+nan" | "-nan" => Double.NaN
      case _ => normalized.toDouble
    }
  }

  def convertErrorType(
      errorType: String,
      errorClass: String,
      params: Map[String, Any],
      context: Array[QueryContext],
      summary: String): Option[Throwable] = {
    val _ = (errorClass, summary)

    errorType match {

      case "DivideByZero" =>
        Some(QueryExecutionErrors.divideByZeroError(sqlCtx(context)))

      case "RemainderByZero" =>
        Some(QueryExecutionErrors.divideByZeroError(sqlCtx(context)))

      case "IntervalDividedByZero" =>
        Some(QueryExecutionErrors.intervalDividedByZeroError(sqlCtx(context)))

      case "BinaryArithmeticOverflow" =>
        // Spark 3.x does not take functionName parameter
        Some(
          QueryExecutionErrors.binaryArithmeticCauseOverflowError(
            params("value1").toString.toShort,
            params("symbol").toString,
            params("value2").toString.toShort))

      case "ArithmeticOverflow" =>
        val fromType = params("fromType").toString
        val functionName = params.get("functionName").map(_.toString).getOrElse("")
        Some(
          QueryExecutionErrors
            .arithmeticOverflowError(fromType + " overflow", functionName, sqlCtx(context)))

      case "IntegralDivideOverflow" =>
        Some(QueryExecutionErrors.overflowInIntegralDivideError(sqlCtx(context)))

      case "DecimalSumOverflow" =>
        // Spark 3.x takes SQLQueryContext, not QueryContext
        Some(QueryExecutionErrors.overflowInSumOfDecimalError(sqlCtx(context)))

      case "NumericValueOutOfRange" =>
        // Use Java BigDecimal to avoid Scala BigDecimal's DECIMAL128 MathContext rewriting.
        val decimal = Decimal(new java.math.BigDecimal(params("value").toString))
        Some(
          QueryExecutionErrors.cannotChangeDecimalPrecisionError(
            decimal,
            params("precision").toString.toInt,
            params("scale").toString.toInt,
            sqlCtx(context)))

      case "DatetimeOverflow" =>
        Some(
          new SparkException(
            errorClass = "DATETIME_OVERFLOW",
            messageParameters = params.map { case (k, v) => (k, v.toString) },
            cause = null))

      case "InvalidArrayIndex" =>
        Some(
          QueryExecutionErrors.invalidArrayIndexError(
            params("indexValue").toString.toInt,
            params("arraySize").toString.toInt,
            sqlCtx(context)))

      case "InvalidElementAtIndex" =>
        Some(
          QueryExecutionErrors.invalidElementAtIndexError(
            params("indexValue").toString.toInt,
            params("arraySize").toString.toInt,
            sqlCtx(context)))

      case "InvalidIndexOfZero" =>
        Some(QueryExecutionErrors.invalidIndexOfZeroError(sqlCtx(context)))

      case "InvalidBitmapPosition" =>
        Some(
          QueryExecutionErrors.invalidBitmapPositionError(
            params("bitPosition").toString.toLong,
            params("bitmapNumBytes").toString.toLong))

      case "DuplicatedMapKey" =>
        Some(QueryExecutionErrors.duplicateMapKeyFoundError(params("key")))

      case "NullMapKey" =>
        Some(QueryExecutionErrors.nullAsMapKeyNotAllowedError())

      case "MapKeyValueDiffSizes" =>
        Some(QueryExecutionErrors.mapDataKeyArrayLengthDiffersFromValueArrayLengthError())

      case "ExceedMapSizeLimit" =>
        Some(QueryExecutionErrors.exceedMapSizeLimitError(params("size").toString.toInt))

      case "CollectionSizeLimitExceeded" =>
        // createArrayWithElementsExceedLimitError takes (count: Any) in Spark 3.5; pass the
        // decimal string through since the reported length can exceed Long range.
        Some(
          QueryExecutionErrors.createArrayWithElementsExceedLimitError(
            params("numElements").toString))

      case "SequenceIllegalBoundaries" =>
        // Spark 3.x codegen throws a plain IllegalArgumentException for sequence boundaries.
        Some(
          new IllegalArgumentException(
            s"Illegal sequence boundaries: ${params("start")} to ${params("stop")} " +
              s"by ${params("step")}"))

      case "SequenceBatchTooLarge" =>
        // Comet-specific per-batch limit for native `sequence`. Point the user at
        // spark.comet.batchSize since Spark itself has no equivalent guard.
        Some(
          new SparkException(
            "Comet's native `sequence` kernel cannot materialize a batch with " +
              s"${params("totalElements")} total elements: it exceeds the per-batch " +
              "limit or the allocator refused the reservation. Lower " +
              "`spark.comet.batchSize` so fewer rows are grouped per batch.",
            null))

      case "Internal" =>
        Some(SparkException.internalError(params("message").toString))

      case "NotNullAssertViolation" =>
        // Spark 3.5's AssertNotNull throws a plain NullPointerException, not an error class.
        Some(
          new NullPointerException(
            "Null value appeared in non-nullable field:" + params("walkedTypePath") +
              "If the schema is inferred from a Scala tuple/case class, or a Java bean, " +
              "please try to use scala.Option[_] or other nullable types " +
              "(e.g. java.lang.Integer instead of int/scala.Int)."))

      case "ValueIsNull" =>
        Some(
          QueryExecutionErrors.fieldCannotBeNullError(
            params.getOrElse("rowIndex", 0).toString.toInt,
            params("fieldName").toString))

      case "CannotParseTimestamp" =>
        Some(
          QueryExecutionErrors.ansiDateTimeParseError(new Exception(params("message").toString)))

      case "IllegalDayOfWeek" =>
        Some(
          QueryExecutionErrors
            .ansiIllegalArgumentError(s"Illegal input for day of week: ${params("string")}"))

      case "DatetimeFieldOutOfBounds" =>
        Some(
          QueryExecutionErrors.ansiDateTimeError(
            new java.time.DateTimeException(params("rangeMessage").toString)))

      case "InvalidFractionOfSecond" =>
        Some(QueryExecutionErrors.invalidFractionOfSecondError())

      case "CastInvalidValue" =>
        val str = UTF8String.fromString(params("value").toString)
        val targetType = getDataType(params("toType").toString)
        Some(
          QueryExecutionErrors
            .invalidInputInCastToNumberError(targetType, str, sqlCtx(context)))

      case "InvalidInputInCastToDatetime" if params("fromType").toString == "DOUBLE" =>
        val targetType = getDataType(params("toType").toString)
        Some(
          QueryExecutionErrors.invalidInputInCastToDatetimeError(
            parseDoubleLiteral(params("value").toString),
            targetType,
            sqlCtx(context)))

      case "InvalidInputInCastToDatetime" =>
        val expression =
          s"'${params("value").toString.replace("\\", "\\\\").replace("'", "\\'")}'"
        val sourceType = s""""${params("fromType").toString}""""
        val targetType = s""""${params("toType").toString}""""
        Some(
          new SparkDateTimeException(
            errorClass = "CAST_INVALID_INPUT",
            messageParameters = Map(
              "expression" -> expression,
              "sourceType" -> sourceType,
              "targetType" -> targetType,
              "ansiConfig" -> "\"spark.sql.ansi.enabled\""),
            context = context,
            summary = summary))

      case "CastOverFlow" =>
        val fromType = getDataType(params("fromType").toString)
        val toType = getDataType(params("toType").toString)
        val valueStr = params("value").toString

        val typedValue: Any = fromType match {
          case _: DecimalType =>
            val cleanStr = if (valueStr.endsWith("BD")) valueStr.dropRight(2) else valueStr
            Decimal(cleanStr)
          case ByteType =>
            val cleanStr = if (valueStr.endsWith("T")) valueStr.dropRight(1) else valueStr
            cleanStr.toByte
          case ShortType =>
            val cleanStr = if (valueStr.endsWith("S")) valueStr.dropRight(1) else valueStr
            cleanStr.toShort
          case IntegerType => valueStr.toInt
          case LongType =>
            val cleanStr = if (valueStr.endsWith("L")) valueStr.dropRight(1) else valueStr
            cleanStr.toLong
          case FloatType => parseFloatLiteral(valueStr)
          case DoubleType => parseDoubleLiteral(valueStr)
          case StringType => UTF8String.fromString(valueStr)
          case _ => valueStr
        }

        Some(QueryExecutionErrors.castingCauseOverflowError(typedValue, fromType, toType))

      case "CannotParseDecimal" =>
        Some(QueryExecutionErrors.cannotParseDecimalError())

      case "InvalidUtf8String" =>
        // invalidUTF8StringError does not exist in Spark 3.x; use generic fallback
        Some(
          new SparkException(
            errorClass = "INVALID_UTF8_STRING",
            messageParameters = params.map { case (k, v) => (k, v.toString) },
            cause = null))

      case "UnexpectedPositiveValue" =>
        Some(
          QueryExecutionErrors.unexpectedValueForStartInFunctionError(
            params("parameterName").toString))

      case "UnexpectedNegativeValue" =>
        Some(
          QueryExecutionErrors.unexpectedValueForLengthInFunctionError(
            params("parameterName").toString))

      case "InvalidRegexGroupIndex" =>
        Some(
          QueryExecutionErrors.invalidRegexGroupIndexError(
            params("functionName").toString,
            params("groupCount").toString.toInt,
            params("groupIndex").toString.toInt))

      case "InvalidUrl" =>
        Some(
          QueryExecutionErrors.invalidUrlError(
            UTF8String.fromString(params("url").toString),
            new java.net.URISyntaxException(params("url").toString, "Invalid URL")))

      case "DatatypeCannotOrder" =>
        Some(
          QueryExecutionErrors.orderedOperationUnsupportedByDataTypeError(
            params("dataType").toString))

      case "ScalarSubqueryTooManyRows" =>
        // multipleRowScalarSubqueryError was renamed to multipleRowSubqueryError in Spark 3.x
        Some(QueryExecutionErrors.multipleRowSubqueryError(sqlCtx(context)))

      case "MergeCardinalityViolation" =>
        Some(QueryExecutionErrors.mergeCardinalityViolationError())

      case "IntervalArithmeticOverflowWithSuggestion" =>
        // Spark 3.x uses a single intervalArithmeticOverflowError method
        Some(
          QueryExecutionErrors.intervalArithmeticOverflowError(
            "Interval arithmetic overflow",
            params.get("functionName").map(_.toString).getOrElse(""),
            sqlCtx(context)))

      case "IntervalArithmeticOverflowWithoutSuggestion" =>
        Some(
          QueryExecutionErrors
            .intervalArithmeticOverflowError("Interval arithmetic overflow", "", sqlCtx(context)))

      case "DuplicateFieldCaseInsensitive" =>
        Some(
          QueryExecutionErrors.foundDuplicateFieldInCaseInsensitiveModeError(
            params("requiredFieldName").toString,
            params("matchedOrcFields").toString))

      case "DuplicateFieldByFieldId" =>
        // Mirror Spark's `ParquetReadSupport.matchIdField` which calls
        // `foundDuplicateFieldInFieldIdLookupModeError` when more than one Parquet field
        // shares an id requested by the read schema.
        Some(
          QueryExecutionErrors.foundDuplicateFieldInFieldIdLookupModeError(
            params("requiredId").toString.toInt,
            params("matchedFields").toString))

      case "ParquetMissingFieldIds" =>
        // Mirror Spark's `ParquetReadSupport.inferSchema`, which throws a plain
        // `RuntimeException` (not a SparkException) when the read schema requests field
        // ids and the file carries none.
        Some(
          new RuntimeException(
            "Spark read schema expects field Ids, but Parquet file schema doesn't " +
              "contain any field Ids. Please remove the field ids from Spark schema or " +
              "ignore missing ids by setting " +
              "`spark.sql.parquet.fieldId.read.ignoreMissing = true`"))

      case "ParquetSchemaConvert" =>
        // Mirror Spark's FileScanRDD: wrap the SchemaColumnConvertNotSupportedException
        // in a SparkException whose message is "Parquet column cannot be converted in
        // file <path>...". The native side may not have the file path; an empty path
        // still produces a message that contains "Parquet column cannot be converted in
        // file" (which is what Spark's own SQL tests assert).
        val column = params("column").toString
        val physicalType = params("physicalType").toString
        val logicalType = params("sparkType").toString
        val filePath = params.get("filePath").map(_.toString).getOrElse("")
        val cause =
          new SchemaColumnConvertNotSupportedException(column, physicalType, logicalType)
        Some(
          QueryExecutionErrors.unsupportedSchemaColumnConvertError(
            filePath,
            column,
            logicalType,
            physicalType,
            cause))

      case "FileNotFound" =>
        val msg = params("message").toString
        // Extract file path from native error message and format like Hadoop's
        // FileNotFoundException: "File <path> does not exist"
        val path = ShimSparkErrorConverter.ObjectLocationPattern
          .findFirstMatchIn(msg)
          .map(_.group(1))
          .getOrElse(msg)
        Some(
          QueryExecutionErrors.readCurrentFileNotFoundError(
            new FileNotFoundException(s"File $path does not exist")))

      case "ParquetTimestampOverflow" =>
        // Spark 3.5's FileScanRDD wraps a reader error in cannotReadFilesError only while
        // nextIterator reads the first batch of a file split; an overflow in a later batch
        // reaches the user as the bare ArithmeticException. Comet wraps the overflow from every
        // batch, as Spark 4.x does, instead of mirroring those batch boundaries. The difference
        // is declared in the Parquet compatibility guide (compatibility/scans.md).
        val filePath = params.get("filePath").map(_.toString).getOrElse("")
        Some(
          QueryExecutionErrors
            .cannotReadFilesError(new ArithmeticException("long overflow"), filePath))

      case "ReadAncientDatetime" =>
        // Spark raises this unwrapped, not as FAILED_READ_FILE. The helper picks the rebase
        // config for the format and throws on a format it does not know.
        Some(DataSourceUtils.newRebaseExceptionInRead(params("format").toString))

      case "CannotReadFile" =>
        // A per-file read failure (corrupt/truncated/deleted parquet, object_store, IO) classified
        // by typed DataFusionError variant on the native side. Wrap in the FAILED_READ_FILE
        // SparkException Spark itself produces when its own parquet reader fails. `filePath` is
        // supplied by the native object_store NotFound error or, when empty, filled by
        // SparkErrorConverter from the per-task file list.
        val message = params.get("message").map(_.toString).getOrElse("")
        val filePath = params.get("filePath").map(_.toString).getOrElse("")
        Some(QueryExecutionErrors.cannotReadFilesError(new SparkException(message), filePath))

      case _ =>
        None
    }
  }

  private def getDataType(typeName: String): DataType = {
    typeName.toUpperCase match {
      case "BYTE" | "TINYINT" => ByteType
      case "SHORT" | "SMALLINT" => ShortType
      case "INT" | "INTEGER" => IntegerType
      case "LONG" | "BIGINT" => LongType
      case "FLOAT" | "REAL" => FloatType
      case "DOUBLE" => DoubleType
      case "DECIMAL" => DecimalType.SYSTEM_DEFAULT
      case "STRING" | "VARCHAR" => StringType
      case "BINARY" => BinaryType
      case "BOOLEAN" => BooleanType
      case "DATE" => DateType
      case "TIMESTAMP" => TimestampType
      case _ =>
        try {
          DataType.fromDDL(typeName)
        } catch {
          case _: Exception =>
            // fromDDL rejects types that are syntactically invalid in SQL DDL, such as
            // DECIMAL(p,s) with a negative scale (valid when allowNegativeScaleOfDecimal=true).
            // Parse those manually rather than silently falling back to StringType.
            if (typeName.toUpperCase.startsWith("DECIMAL(") && typeName.endsWith(")")) {
              val inner = typeName.substring("DECIMAL(".length, typeName.length - 1)
              val parts = inner.split(",")
              if (parts.length == 2) {
                try {
                  DataTypes.createDecimalType(parts(0).trim.toInt, parts(1).trim.toInt)
                } catch {
                  case _: Exception => StringType
                }
              } else StringType
            } else StringType
        }
    }
  }
}
