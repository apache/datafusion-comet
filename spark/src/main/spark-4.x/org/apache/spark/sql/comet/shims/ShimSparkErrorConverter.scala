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

import org.apache.spark.{QueryContext, SparkException, SparkIllegalArgumentException}
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.errors.{DataTypeErrors, QueryExecutionErrors}
import org.apache.spark.sql.execution.datasources.{DataSourceUtils, SchemaColumnConvertNotSupportedException}
import org.apache.spark.sql.execution.python.CometPythonException
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

import org.apache.comet.CometSparkSessionExtensions.isSpark41Plus

object ShimSparkErrorConverter {
  val ObjectLocationPattern: Regex = "Object at location (.+?) not found".r
}

/**
 * Spark 4.0-specific implementation for converting error types to proper Spark exceptions.
 */
trait ShimSparkErrorConverter {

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

  /**
   * Convert error type string and parameters to appropriate Spark exception. Version-specific
   * implementations call the correct QueryExecutionErrors.* methods.
   *
   * @param errorType
   *   The error type from JSON (e.g., "DivideByZero")
   * @param errorClass
   *   The Spark error class (e.g., "DIVIDE_BY_ZERO")
   * @param params
   *   Error parameters from JSON
   * @param context
   *   QueryContext array with SQL text and position information
   * @param summary
   *   Formatted summary string showing error location
   * @return
   *   Throwable (specific exception type from QueryExecutionErrors), or None if unknown
   */
  def convertErrorType(
      errorType: String,
      _errorClass: String,
      params: Map[String, Any],
      context: Array[QueryContext],
      _summary: String): Option[Throwable] = {

    errorType match {

      case "DivideByZero" =>
        Some(QueryExecutionErrors.divideByZeroError(context.headOption.orNull))

      case "RemainderByZero" =>
        if (isSpark41Plus) {
          Some(
            new SparkException(
              errorClass = "REMAINDER_BY_ZERO",
              messageParameters = Map("config" -> "\"spark.sql.ansi.enabled\""),
              cause = null))
        } else {
          Some(QueryExecutionErrors.divideByZeroError(context.headOption.orNull))
        }

      case "IntervalDividedByZero" =>
        Some(QueryExecutionErrors.intervalDividedByZeroError(context.headOption.orNull))

      case "BinaryArithmeticOverflow" =>
        Some(
          QueryExecutionErrors.binaryArithmeticCauseOverflowError(
            params("value1").toString.toShort,
            params("symbol").toString,
            params("value2").toString.toShort,
            params("functionName").toString))

      case "ArithmeticOverflow" =>
        val fromType = params("fromType").toString
        val functionName = params.get("functionName").map(_.toString).getOrElse("")
        Some(
          QueryExecutionErrors
            .arithmeticOverflowError(
              fromType + " overflow",
              functionName,
              context.headOption.orNull))

      case "IntegralDivideOverflow" =>
        Some(QueryExecutionErrors.overflowInIntegralDivideError(context.headOption.orNull))

      case "DecimalSumOverflow" =>
        val functionName = params.get("functionName").map(_.toString).getOrElse("sum")
        Some(
          QueryExecutionErrors
            .overflowInSumOfDecimalError(context.headOption.orNull, s"try_$functionName"))

      case "NumericValueOutOfRange" =>
        // Use Java BigDecimal to avoid Scala BigDecimal's DECIMAL128 MathContext rewriting.
        val decimal = Decimal(new java.math.BigDecimal(params("value").toString))
        Some(
          DataTypeErrors.cannotChangeDecimalPrecisionError(
            decimal,
            params("precision").toString.toInt,
            params("scale").toString.toInt,
            context.headOption.orNull))

      case "DatetimeOverflow" =>
        // Spark 4.0 doesn't have datetimeOverflowError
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
            context.headOption.orNull))

      case "InvalidElementAtIndex" =>
        Some(
          QueryExecutionErrors.invalidElementAtIndexError(
            params("indexValue").toString.toInt,
            params("arraySize").toString.toInt,
            context.headOption.orNull))

      case "InvalidIndexOfZero" =>
        Some(QueryExecutionErrors.invalidIndexOfZeroError(context.headOption.orNull))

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
        // Pass the count as its decimal string since the reported length can exceed Long range.
        Some(
          QueryExecutionErrors.createArrayWithElementsExceedLimitError(
            params.getOrElse("functionName", "array").toString,
            params("numElements").toString))

      case "SequenceIllegalBoundaries" =>
        // Matches what Spark 4.x codegen throws for sequence boundaries.
        Some(
          new SparkIllegalArgumentException(
            errorClass = "_LEGACY_ERROR_TEMP_3243",
            messageParameters = Map(
              "start" -> params("start").toString,
              "stop" -> params("stop").toString,
              "step" -> params("step").toString)))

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
        Some(
          QueryExecutionErrors.foundNullValueForNotNullableFieldError(
            params("fieldName").toString))

      case "ValueIsNull" =>
        Some(
          QueryExecutionErrors.fieldCannotBeNullError(
            params.getOrElse("rowIndex", 0).toString.toInt,
            params("fieldName").toString))

      case "CannotParseTimestamp" =>
        Some(
          QueryExecutionErrors.ansiDateTimeParseError(
            new Exception(params("message").toString),
            params("suggestedFunc").toString))

      case "IllegalDayOfWeek" =>
        Some(
          new SparkIllegalArgumentException(
            errorClass = "ILLEGAL_DAY_OF_WEEK",
            messageParameters = Map("string" -> params("string").toString)))

      case "DatetimeFieldOutOfBounds" =>
        Some(
          QueryExecutionErrors.ansiDateTimeArgumentOutOfRange(
            new java.time.DateTimeException(params("rangeMessage").toString)))

      case "InvalidFractionOfSecond" =>
        Some(QueryExecutionErrors.invalidFractionOfSecondError(params("value").toString.toDouble))

      case "CastInvalidValue" =>
        val str = UTF8String.fromString(params("value").toString)
        val targetType = getDataType(params("toType").toString)
        Some(
          QueryExecutionErrors
            .invalidInputInCastToNumberError(targetType, str, context.headOption.orNull))

      case "InvalidInputInCastToDatetime" if params("fromType").toString == "DOUBLE" =>
        val targetType = getDataType(params("toType").toString)
        Some(
          QueryExecutionErrors.invalidInputInCastToDatetimeError(
            parseDoubleLiteral(params("value").toString),
            targetType,
            context.headOption.orNull))

      case "InvalidInputInCastToDatetime" =>
        val str = UTF8String.fromString(params("value").toString)
        val targetType = getDataType(params("toType").toString)
        Some(
          QueryExecutionErrors
            .invalidInputInCastToDatetimeError(str, targetType, context.headOption.orNull))

      case "CastOverFlow" =>
        val fromType = getDataType(params("fromType").toString)
        val toType = getDataType(params("toType").toString)
        val valueStr = params("value").toString

        // Convert string value to appropriate type for toSQLValue
        val typedValue: Any = fromType match {
          case _: DecimalType =>
            // Parse decimal string (may have "BD" suffix from BigDecimal.toString)
            val cleanStr = if (valueStr.endsWith("BD")) valueStr.dropRight(2) else valueStr
            Decimal(cleanStr)
          case ByteType =>
            // Strip "T" suffix for TINYINT literals
            val cleanStr = if (valueStr.endsWith("T")) valueStr.dropRight(1) else valueStr
            cleanStr.toByte
          case ShortType =>
            // Strip "S" suffix for SMALLINT literals
            val cleanStr = if (valueStr.endsWith("S")) valueStr.dropRight(1) else valueStr
            cleanStr.toShort
          case IntegerType => valueStr.toInt
          case LongType =>
            // Strip "L" suffix for BIGINT literals
            val cleanStr = if (valueStr.endsWith("L")) valueStr.dropRight(1) else valueStr
            cleanStr.toLong
          case FloatType => parseFloatLiteral(valueStr)
          case DoubleType => parseDoubleLiteral(valueStr)
          case StringType => UTF8String.fromString(valueStr)
          case _ => valueStr // Fallback to string
        }

        Some(QueryExecutionErrors.castingCauseOverflowError(typedValue, fromType, toType))

      case "CannotParseDecimal" =>
        Some(QueryExecutionErrors.cannotParseDecimalError())

      case "MalformedVariant" =>
        Some(QueryExecutionErrors.malformedVariant())

      case "InvalidUtf8String" =>
        val hexStr = UTF8String.fromString(params("hexString").toString)
        Some(QueryExecutionErrors.invalidUTF8StringError(hexStr))

      case "UnexpectedPositiveValue" =>
        Some(
          QueryExecutionErrors.unexpectedValueForStartInFunctionError(
            params("parameterName").toString))

      case "UnexpectedNegativeValue" =>
        Some(
          QueryExecutionErrors.unexpectedValueForLengthInFunctionError(
            params("parameterName").toString,
            params("actualValue").toString.toInt))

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
        Some(QueryExecutionErrors.multipleRowScalarSubqueryError(context.headOption.orNull))

      case "MergeCardinalityViolation" =>
        Some(QueryExecutionErrors.mergeCardinalityViolationError())

      case "IntervalArithmeticOverflowWithSuggestion" =>
        Some(
          QueryExecutionErrors.withSuggestionIntervalArithmeticOverflowError(
            params.get("functionName").map(_.toString).getOrElse(""),
            context.headOption.orNull))

      case "IntervalArithmeticOverflowWithoutSuggestion" =>
        Some(
          QueryExecutionErrors.withoutSuggestionIntervalArithmeticOverflowError(
            context.headOption.orNull))

      case "DuplicateFieldCaseInsensitive" =>
        Some(
          QueryExecutionErrors.foundDuplicateFieldInCaseInsensitiveModeError(
            params("requiredFieldName").toString,
            params("matchedOrcFields").toString))

      case "DuplicateFieldByFieldId" =>
        // Mirror Spark's `ParquetReadSupport.matchIdField` which calls
        // `foundDuplicateFieldInFieldIdLookupModeError`. Wrap in FAILED_READ_FILE.NO_HINT
        // so the outer exception is a SparkException (matches what Spark's `FileScanRDD`
        // produces for stock parquet-mr at task boundary on 4.x); keeps the underlying
        // SparkRuntimeException as `getCause` so tests that assert a RuntimeException
        // with "Found duplicate field(s)" still pass.
        val dupCause = QueryExecutionErrors.foundDuplicateFieldInFieldIdLookupModeError(
          params("requiredId").toString.toInt,
          params("matchedFields").toString)
        val filePath = params.get("filePath").map(_.toString).getOrElse("")
        Some(QueryExecutionErrors.cannotReadFilesError(dupCause, filePath))

      case "ParquetMissingFieldIds" =>
        // Mirror Spark's `ParquetReadSupport.inferSchema`. Same wrapping rationale as
        // `DuplicateFieldByFieldId`: wrap the RuntimeException in FAILED_READ_FILE.NO_HINT
        // so the outer is a SparkException.
        val missingCause = new RuntimeException(
          "Spark read schema expects field Ids, but Parquet file schema doesn't " +
            "contain any field Ids. Please remove the field ids from Spark schema or " +
            "ignore missing ids by setting " +
            "`spark.sql.parquet.fieldId.read.ignoreMissing = true`")
        val missingPath = params.get("filePath").map(_.toString).getOrElse("")
        Some(QueryExecutionErrors.cannotReadFilesError(missingCause, missingPath))

      case "ParquetVariantAnnotationMismatch" =>
        // Mirror Spark's `ParquetToSparkSchemaConverter.checkConversionRequirement`, which throws
        // an AnalysisException while converting the schema. Spark's file scan surfaces that as a
        // FAILED_READ_FILE SparkException with the AnalysisException as its cause, which is the
        // shape `ParquetVariantShreddingSuite` asserts. The rejection happens while adapting the
        // schema, so the native side has no file path, and the message reads "reading file " with
        // nothing after it. `SparkErrorConverter`'s fallback to the per-task file list does not
        // help: it is populated only for RDDs built by `CometNativeScanExec`, and this error
        // surfaces through the projection above the scan. `ParquetSchemaConvert` below has the
        // same empty path for the same reason.
        val variantCause = new AnalysisException(
          errorClass = "_LEGACY_ERROR_TEMP_3071",
          messageParameters = Map(
            "msg" -> ("Invalid Spark read type: expected " + params("column") +
              " to be variant type but found " + params("sparkType"))))
        val variantPath = params.get("filePath").map(_.toString).getOrElse("")
        Some(QueryExecutionErrors.cannotReadFilesError(variantCause, variantPath))

      case "ParquetSchemaConvert" =>
        // Mirror Spark 4.0's FileDataSourceV2: wrap the
        // SchemaColumnConvertNotSupportedException in a FAILED_READ_FILE
        // SparkException whose message is "Parquet column cannot be converted in file
        // <path>...". The native side may not have the file path; an empty path still
        // produces a message that contains "Parquet column cannot be converted in
        // file" (which is what Spark's own SQL tests assert).
        val column = params("column").toString
        val physicalType = params("physicalType").toString
        val logicalType = params("sparkType").toString
        val filePath = params.get("filePath").map(_.toString).getOrElse("")
        val cause =
          new SchemaColumnConvertNotSupportedException(column, physicalType, logicalType)
        Some(QueryExecutionErrors
          .parquetColumnDataTypeMismatchError(filePath, column, logicalType, physicalType, cause))

      case "FileNotFound" =>
        val msg = params("message").toString
        val path = ShimSparkErrorConverter.ObjectLocationPattern
          .findFirstMatchIn(msg)
          .map(_.group(1))
          .getOrElse(msg)
        Some(
          QueryExecutionErrors
            .fileNotExistError(path, new FileNotFoundException(s"File $path does not exist")))

      case "ParquetTimestampOverflow" =>
        val filePath = params.get("filePath").map(_.toString).getOrElse("")
        Some(
          QueryExecutionErrors
            .cannotReadFilesError(new ArithmeticException("long overflow"), filePath))

      case "ReadAncientDatetime" =>
        // Spark raises this unwrapped, not as FAILED_READ_FILE. The helper picks the rebase
        // config for the format and throws on a format it does not know.
        Some(DataSourceUtils.newRebaseExceptionInRead(params("format").toString))

      case "PythonException" =>
        Some(CometPythonException(params("traceback").toString))

      case "CannotReadFile" =>
        // A per-file read failure (corrupt/truncated/deleted parquet, object_store, IO) classified
        // by typed DataFusionError variant on the native side. Wrap in the FAILED_READ_FILE
        // SparkException Spark itself produces when its own parquet reader fails. `filePath` is
        // supplied by the native Parquet scan or, for a single-file task, by SparkErrorConverter.
        val message = params.get("message").map(_.toString).getOrElse("")
        val filePath = params.get("filePath").map(_.toString).getOrElse("")
        Some(QueryExecutionErrors.cannotReadFilesError(new SparkException(message), filePath))

      case _ =>
        // Unknown error type - return None to trigger fallback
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
