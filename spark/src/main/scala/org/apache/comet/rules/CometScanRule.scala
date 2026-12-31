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

import java.lang.{Boolean => JBoolean}
import java.net.URI
import java.time.ZoneOffset
import java.util.Locale
import java.util.concurrent.ConcurrentHashMap

import scala.collection.mutable
import scala.collection.mutable.ListBuffer
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import org.apache.hadoop.conf.Configuration
import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{Attribute, DynamicPruningExpression, GenericInternalRow, InputFileBlockLength, InputFileBlockStart, InputFileName}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.util.{sideBySide, ArrayBasedMapData, DateTimeUtils, GenericArrayData, MetadataColumnHelper}
import org.apache.spark.sql.catalyst.util.ResolveDefaultColumns.getExistenceDefaultValues
import org.apache.spark.sql.comet.{CometBatchScanExec, CometScanExec, CometScanUtils}
import org.apache.spark.sql.execution.{FileSourceScanExec, InSubqueryExec, SparkPlan, SubqueryAdaptiveBroadcastExec}
import org.apache.spark.sql.execution.datasources.{FilePartition, HadoopFsRelation}
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.execution.datasources.v2.csv.CSVScan
import org.apache.spark.sql.execution.datasources.v2.text.TextScan
import org.apache.spark.sql.internal.{SQLConf, StaticSQLConf}
import org.apache.spark.sql.types._

import org.apache.comet.{CometConf, DataTypeSupport, NativeBase}
import org.apache.comet.CometConf._
import org.apache.comet.CometSparkSessionExtensions.{isCometLoaded, withFallbackReason, withFallbackReasons}
import org.apache.comet.iceberg.{CometIcebergNativeScanMetadata, IcebergReflection, IcebergStorageSchemes}
import org.apache.comet.objectstore.{AbfsAuthResolver, NativeConfig}
import org.apache.comet.parquet.CometParquetUtils.{encryptionEnabled, isEncryptionConfigSupported, readFieldId}
import org.apache.comet.serde.SupportLevel
import org.apache.comet.serde.operator.{CometIcebergNativeScan, CometNativeScan}
import org.apache.comet.shims.{CometTypeShim, ShimCometStreaming, ShimFileFormat, ShimSubqueryBroadcast}

/**
 * Spark physical optimizer rule for replacing Spark scans with Comet scans.
 */
case class CometScanRule(session: SparkSession)
    extends Rule[SparkPlan]
    with CometTypeShim
    with ShimSubqueryBroadcast {

  private lazy val showTransformations = CometConf.COMET_EXPLAIN_TRANSFORMATIONS.get()

  override def apply(plan: SparkPlan): SparkPlan = {
    val newPlan = _apply(plan)
    if (showTransformations && !newPlan.fastEquals(plan)) {
      logInfo(s"""
           |=== Applying Rule $ruleName ===
           |${sideBySide(plan.treeString, newPlan.treeString).mkString("\n")}
           |""".stripMargin)
    }
    newPlan
  }

  private def _apply(plan: SparkPlan): SparkPlan = {
    if (!isCometLoaded(conf)) return plan

    // Comet does not support structured streaming. The parallel guard in
    // CometExecRule only stops operator wrapping, so without this check we
    // would still rewrite scans to CometScanExec in a streaming plan.
    if (ShimCometStreaming.isStreamingPlan(plan)) return plan

    def isSupportedScanNode(plan: SparkPlan): Boolean = plan match {
      case _: FileSourceScanExec => true
      case _: BatchScanExec => true
      case _ => false
    }

    val fullPlan = plan

    // The session's `fs.comet.libhdfs.schemes`, resolved once per relation session for this
    // application: `newHadoopConf()` copies the whole Hadoop conf, and every V1 scan needs it.
    val sessionLibhdfsSchemes = mutable.Map.empty[SparkSession, Set[String]]
    def libhdfsSchemesOf(relationSession: SparkSession): Set[String] =
      sessionLibhdfsSchemes.getOrElseUpdate(
        relationSession,
        NativeConfig.resolveLibhdfsSchemes(relationSession.sessionState.newHadoopConf()))

    def transformScan(scanNode: SparkPlan): SparkPlan = scanNode match {
      case scan if !CometConf.COMET_NATIVE_SCAN_ENABLED.get(conf) =>
        withFallbackReason(scan, "Comet Scan is not enabled")

      // data source V1
      case scanExec: FileSourceScanExec =>
        transformV1Scan(fullPlan, scanExec, libhdfsSchemesOf)

      // data source V2
      //
      // NOTE: the Iceberg metadata-table bailout is NOT here either, for the same reason. It
      // matches on a table-name suffix (`files`, `snapshots`, ...), which a contrib's own table
      // could legitimately end with; rejecting here would decline such a scan before the contrib
      // is ever offered it. `transformV2Scan` applies the guard right after its contrib hook
      // declines.
      case scanExec: BatchScanExec =>
        transformV2Scan(fullPlan, scanExec)
    }

    plan.transform {
      case scan if isSupportedScanNode(scan) => transformScan(scan)
    }
  }

  /**
   * Whether this V2 scan reads an Iceberg metadata table, which Comet does not support.
   *
   * Matches on the table-name suffix, so it is only meaningful once contribs have had their turn
   * -- see the call site in `transformV2Scan`.
   */
  private def isIcebergMetadataTable(scanExec: BatchScanExec): Boolean = {
    // List of Iceberg metadata tables:
    // https://iceberg.apache.org/docs/latest/spark-queries/#inspecting-tables
    val metadataTableSuffix = Set(
      "history",
      "metadata_log_entries",
      "snapshots",
      "entries",
      "files",
      "manifests",
      "partitions",
      "position_deletes",
      "all_data_files",
      "all_delete_files",
      "all_entries",
      "all_manifests")

    // Match case-insensitively: metadata tables surface lowercase via the path form
    // (...metadata.json#all_manifests) but uppercase via the catalog-identifier form
    // (db.table.ALL_DATA_FILES), and the latter must hit this gate too rather than fall through
    // to reflection that fails on the metadata-table class.
    val name = scanExec.table.name().toLowerCase(Locale.ROOT)
    metadataTableSuffix.exists(name.endsWith)
  }

  private def transformV1Scan(
      plan: SparkPlan,
      scanExec: FileSourceScanExec,
      sessionLibhdfsSchemes: SparkSession => Set[String]): SparkPlan = {
    // Give any optional, out-of-tree scan contrib (e.g. Delta) first crack at this scan, ahead of
    // every built-in guard below. A contrib may support things Comet's built-in V1 scan does not
    // -- the Delta contrib synthesises `_metadata.*` in its own reader -- so applying those guards
    // first would decline such a scan before the contrib was ever offered it. A registered contrib
    // either claims the scan (returning its marker node) or declines via its own
    // `withFallbackReason` message. On a default build no contrib is registered, so this returns
    // None immediately and the behaviour below is unchanged.
    scanExec.relation match {
      case r: HadoopFsRelation =>
        CometScanContrib.tryTransformV1(plan, session, scanExec, r) match {
          case Some(handled) => return handled
          case None => // no contrib claimed it; fall through to Comet's built-in handling
        }
      case _ => // not a file relation; the built-in path below reports it
    }

    // fileConstantMetadataColumns (file_path, file_name, file_size, file_block_start,
    // file_block_length, file_modification_time) are known before opening the file and
    // supported below via the same projection mechanism as partition columns. The exceptions
    // are file_block_start and file_block_length. They are constant per split, but when Spark
    // splits a file, which split reads a row group is a reader decision: DataFusion keeps a row
    // group in the split that holds its first page, while Spark's parquet-mr reader keeps it in
    // the split that holds its midpoint, so rows would report the wrong split
    // (https://github.com/apache/datafusion-comet/issues/6505). Those two, and any other metadata
    // column (currently only `_metadata.row_index`, generated per row by the reader), fall back.
    val constantMetadataColNames = scanExec.fileConstantMetadataColumns
      .map(_.name)
      .toSet -- Set("file_block_start", "file_block_length")
    val unsupportedMetadataColNames =
      metadataCols(scanExec).filterNot(constantMetadataColNames.contains)
    if (unsupportedMetadataColNames.nonEmpty) {
      return withFallbackReason(
        scanExec,
        s"Metadata column(s) ${unsupportedMetadataColNames.mkString(", ")} is not supported")
    }

    scanExec.relation match {
      case r: HadoopFsRelation =>
        if (!CometScanExec.isFileFormatSupported(r.fileFormat)) {
          return withFallbackReason(scanExec, s"Unsupported file format ${r.fileFormat}")
        }
        // NOTE: the object_store scheme gate lives in `nativeScan` (below), shared with the
        // non-contrib path. The contrib delegation at the top of this method runs before it, so
        // contrib scans are unaffected; vanilla V1 scans hit the gate when this calls `nativeScan`.
        val hadoopConf = r.sparkSession.sessionState.newHadoopConfWithOptions(r.options)

        // TODO is this restriction valid for all native scan types?
        val possibleDefaultValues = getExistenceDefaultValues(scanExec.requiredSchema)
        if (possibleDefaultValues.exists(d => {
            d != null && (d.isInstanceOf[ArrayBasedMapData] || d
              .isInstanceOf[GenericInternalRow] || d.isInstanceOf[GenericArrayData])
          })) {
          // Spark already converted these to Java-native types, so we can't check SQL types.
          // ArrayBasedMapData, GenericInternalRow, GenericArrayData correspond to maps, structs,
          // and arrays respectively.
          withFallbackReason(
            scanExec,
            "Full native scan disabled because default values for nested types are not supported")
          return scanExec
        }

        nativeScan(plan, session, scanExec, r, hadoopConf, sessionLibhdfsSchemes)
          .getOrElse(scanExec)

      case _ =>
        withFallbackReason(scanExec, s"Unsupported relation ${scanExec.relation}")
    }
  }

  private def nativeScan(
      plan: SparkPlan,
      session: SparkSession,
      scanExec: FileSourceScanExec,
      r: HadoopFsRelation,
      hadoopConf: Configuration,
      sessionLibhdfsSchemes: SparkSession => Set[String]): Option[SparkPlan] = {
    if (!COMET_EXEC_ENABLED.get()) {
      withFallbackReason(
        scanExec,
        s"Native Parquet scan requires ${COMET_EXEC_ENABLED.key} to be enabled")
      return None
    }
    // Comet's native readers go through object_store, which only understands a fixed set of URL
    // schemes; see rootPathFallbackReason for the scheme, multi-store, and path checks.
    val rootPathReason = CometScanRule.rootPathFallbackReason(
      "Native Parquet scan",
      r.location.rootPaths.map(_.toUri),
      sessionLibhdfsSchemes(r.sparkSession),
      hadoopConf,
      scanExec.bucketedScan)
    if (rootPathReason.nonEmpty) {
      withFallbackReason(scanExec, rootPathReason.get)
      return None
    }
    // Disabling the vectorized reader opts into parquet-mr's permissive behavior
    // (silent overflow / null-on-narrowing). Comet has no parquet-mr-equivalent
    // backend, so by default fall back to Spark. Users can opt in to letting Comet
    // replace the scan via COMET_SCAN_ALLOW_DISABLED_PARQUET_VECTORIZED_READER.
    if (!conf.parquetVectorizedReaderEnabled &&
      !COMET_SCAN_ALLOW_DISABLED_PARQUET_VECTORIZED_READER.get()) {
      withFallbackReason(
        scanExec,
        "Native Parquet scan is incompatible with " +
          s"${SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key}=false; set " +
          s"${COMET_SCAN_ALLOW_DISABLED_PARQUET_VECTORIZED_READER.key}=true to opt in")
      return None
    }
    // Check the projected and partition schemas before the scan-level checks so that an
    // unsupported column type is reported as such (e.g. "Unsupported s of type VariantType")
    // rather than as the coarser serialization failure that CometNativeScan.isSupported would
    // report for the same column.
    if (!isSchemaSupported(scanExec, r)) {
      return None
    }
    if (!CometNativeScan.isSupported(scanExec)) {
      return None
    }
    val encryptionConfigured = encryptionEnabled(hadoopConf)
    if (encryptionConfigured && !isEncryptionConfigSupported(hadoopConf)) {
      withFallbackReason(scanExec, "Native Parquet scan does not support encryption")
      return None
    }
    // TODO: Remove this fallback once DataFusion can ignore embedded Arrow schema hints and
    // preserve Spark's ENUM inference without losing Parquet decryption state.
    // https://github.com/apache/datafusion-comet/issues/5477
    if (encryptionConfigured &&
      scanExec.requiredSchema.exists(field => isVariantType(field.dataType))) {
      withFallbackReason(scanExec, "Native Parquet Variant scans do not support encryption")
      return None
    }
    // DataFusion expects paths like at.list.array when coercing INT96 to microseconds.
    // It misses legacy paths like at.bag.array, so decoding in nanoseconds can overflow.
    // TODO: Remove this fallback once Comet pins a DataFusion release that includes
    // https://github.com/apache/datafusion/pull/26464
    // https://github.com/apache/datafusion-comet/issues/7029
    if (encryptionConfigured && containsTimestampInArray(scanExec.requiredSchema)) {
      withFallbackReason(
        scanExec,
        "Parquet scan with encryption configured may overflow INT96 timestamps in legacy arrays")
      return None
    }
    // input_file_name, input_file_block_start, and input_file_block_length read values that
    // Spark's FileScanRDD sets. The native DataFusion scan does not use FileScanRDD, so these
    // expressions would return empty/default values.
    if (CometScanRule.readsInputFileBlock(plan)) {
      withFallbackReason(
        scanExec,
        "Native Parquet scan is not compatible with input_file_name, " +
          "input_file_block_start, or input_file_block_length")
      return None
    }
    // Check the name directly instead of calling findRowIndexColumnIndexInSchema, which validates
    // the temporary column's type and can throw a raw RuntimeException. Falling back lets Spark's
    // Parquet reader wrap that validation failure as FAILED_READ_FILE.
    if (scanExec.requiredSchema.fieldNames.contains(
        ShimFileFormat.ROW_INDEX_TEMPORARY_COLUMN_NAME)) {
      withFallbackReason(scanExec, "Native Parquet scan does not support row index generation")
      return None
    }
    Some(CometScanExec(scanExec, session))
  }

  private def containsTimestampInArray(dt: DataType): Boolean = dt match {
    case ArrayType(element, _) =>
      SupportLevel.containsType(element, classOf[TimestampType], classOf[TimestampNTZType])
    case StructType(fields) => fields.exists(f => containsTimestampInArray(f.dataType))
    case MapType(key, value, _) =>
      containsTimestampInArray(key) || containsTimestampInArray(value)
    case _ => false
  }

  private def transformV2Scan(plan: SparkPlan, scanExec: BatchScanExec): SparkPlan = {

    // Give any optional, out-of-tree scan contrib (e.g. Lance) first crack at this V2 scan. On a
    // default build no contrib is registered, so this returns None and we proceed with Comet's
    // built-in V2 handling below. A registered contrib either claims the scan or declines via its
    // own `withFallbackReason` fallback message.
    CometScanContrib.tryTransformV2(scanExec) match {
      case Some(handled) => return handled
      case None => // proceed with vanilla logic
    }

    // Iceberg metadata tables are matched by table-name suffix (`files`, `snapshots`, ...), which
    // a contrib's own table could legitimately end with. Running the check here -- after the
    // contrib hook has declined -- means a contrib that owns such a table still gets to claim it,
    // while the fallback for a genuine Iceberg metadata table is unchanged.
    if (isIcebergMetadataTable(scanExec)) {
      return withFallbackReason(scanExec, "Iceberg Metadata tables are not supported")
    }

    // As in transformV1Scan: these expressions read InputFileBlockHolder, which the source's own
    // reader sets per file. Comet's native V2 scans (Iceberg, CSV) do not, so they would return
    // empty/default values (https://github.com/apache/datafusion-comet/issues/6707).
    if (CometScanRule.readsInputFileBlock(plan)) {
      return withFallbackReason(
        scanExec,
        "Native V2 scan is not compatible with input_file_name, " +
          "input_file_block_start, or input_file_block_length")
    }

    // NOTE: there is no blanket metadata-column guard here. Comet's built-in V2 paths handle
    // metadata columns individually -- the Iceberg path supports the ones in
    // `CometIcebergNativeScan.MetadataFieldIds` and rejects the rest, the CSV path rejects all --
    // and each of those runs below, after the contrib hook. Hoisting a blanket guard to here would
    // both regress that per-path support and decline a contrib's scan before it was offered.

    scanExec.scan match {
      case scan: CSVScan if COMET_CSV_V2_NATIVE_ENABLED.get() =>
        if (scanExec.output.exists(_.isMetadataCol)) {
          return withFallbackReason(
            scanExec,
            "Metadata columns are not supported for CSV V2 scans")
        }
        val fallbackReasons = new ListBuffer[String]()
        val schemaSupported =
          CometBatchScanExec.isSchemaSupported(scan.readDataSchema, fallbackReasons)
        if (!schemaSupported) {
          fallbackReasons += s"Schema ${scan.readDataSchema} is not supported"
        }
        val partitionSchemaSupported =
          CometBatchScanExec.isSchemaSupported(scan.readPartitionSchema, fallbackReasons)
        if (!partitionSchemaSupported) {
          fallbackReasons += s"Partition schema ${scan.readPartitionSchema} is not supported"
        }
        val corruptedRecordsColumnName =
          SQLConf.get.getConf(SQLConf.COLUMN_NAME_OF_CORRUPT_RECORD)
        val containsCorruptedRecordsColumn =
          !scan.readDataSchema.fieldNames.contains(corruptedRecordsColumnName)
        if (!containsCorruptedRecordsColumn) {
          fallbackReasons += "Comet doesn't support the processing of corrupted records"
        }
        val isInferSchemaEnabled = scan.options.getBoolean("inferSchema", false)
        if (isInferSchemaEnabled) {
          fallbackReasons += "Comet doesn't support inferSchema=true option"
        }
        val delimiter =
          Option(scan.options.get("delimiter"))
            .orElse(Option(scan.options.get("sep")))
            .getOrElse(",")
        val isSingleCharacterDelimiter = delimiter.length == 1
        if (!isSingleCharacterDelimiter) {
          fallbackReasons +=
            s"Comet supports only single-character delimiters, but got: '$delimiter'"
        }
        // The native reader parses a timestamp without an offset as UTC. Spark parses it in the
        // CSV `timeZone` option, which defaults to the session timezone.
        val timeZone = Option(scan.options.get(DateTimeUtils.TIMEZONE_OPTION))
          .getOrElse(SQLConf.get.sessionLocalTimeZone)
        val parsesTimestampsLikeSpark =
          !scan.readDataSchema.exists(_.dataType == TimestampType) ||
            DateTimeUtils.getZoneId(timeZone).normalized() == ZoneOffset.UTC
        if (!parsesTimestampsLikeSpark) {
          fallbackReasons += "Comet's native CSV reader parses timestamps in UTC, but the CSV " +
            s"timezone is $timeZone"
        }
        if (schemaSupported && partitionSchemaSupported && containsCorruptedRecordsColumn
          && !isInferSchemaEnabled && isSingleCharacterDelimiter && parsesTimestampsLikeSpark) {
          CometBatchScanExec(
            scanExec.clone().asInstanceOf[BatchScanExec],
            runtimeFilters = scanExec.runtimeFilters)
        } else {
          withFallbackReasons(scanExec, fallbackReasons.toSet)
        }

      case scan: TextScan if COMET_TEXT_V2_NATIVE_ENABLED.get() =>
        if (scanExec.output.exists(_.isMetadataCol)) {
          return withFallbackReason(
            scanExec,
            "Metadata columns are not supported for Text V2 scans")
        }
        // A native scan is useless without native execution: with exec disabled, CometExecRule
        // leaves this CometBatchScanExec unconverted and it fails at runtime. Require native exec.
        if (!COMET_EXEC_ENABLED.get()) {
          return withFallbackReason(
            scanExec,
            s"Native Text scan requires ${COMET_EXEC_ENABLED.key} to be enabled")
        }
        // input_file_name/_block_start/_block_length are already handled by the blanket V2 gate
        // near the top of transformV2Scan, so no Text-specific check is needed here.
        val fallbackReasons = new ListBuffer[String]()
        val schemaSupported =
          CometBatchScanExec.isSchemaSupported(scan.readDataSchema, fallbackReasons)
        if (!schemaSupported) {
          fallbackReasons += s"Schema ${scan.readDataSchema} is not supported"
        }
        // Spark's text source allows only a single data column (TextScan.verifyReadSchema). A
        // user-forced multi-column read schema is invalid; fall back so Spark raises its structured
        // AnalysisException rather than letting the native reader fail with an opaque error.
        if (scan.readDataSchema.size > 1) {
          fallbackReasons += "Text data source supports only a single column"
        }
        // Partition columns are not implemented for native Text scans (unlike the native CSV path,
        // which forwards them). Fall back to Spark for partitioned reads rather than drop them.
        if (scan.readPartitionSchema.nonEmpty) {
          fallbackReasons += "Comet does not support partition columns in native Text scans"
        }
        // Build the Hadoop conf from the scan's read options with their case preserved, like
        // Spark's TextScan.createReaderFactory (Hadoop keys are case sensitive, but the scan's
        // option map lowercases them).
        val hadoopConf = session.sessionState.newHadoopConfWithOptions(
          scan.options.asCaseSensitiveMap.asScala.toMap)
        val textOptions =
          new org.apache.spark.sql.execution.datasources.text.TextOptions(
            scan.options.asScala.toMap)
        // The files this scan reads. `fileIndex.inputFiles` also lists files that partition
        // pruning dropped, so the per-file checks below use the selected partitions instead.
        val selectedFiles =
          scanExec.inputPartitions.flatMap(_.asInstanceOf[FilePartition].files.toSeq)
        // The native reader loads each file whole. Spark splits a large uncompressed text file
        // into byte-range partitions (TextScan.isSplitable), and each split would then re-read and
        // buffer the whole file with no memory-pool reservation. Restrict native execution to
        // unsplit files (the small build-side lookups this targets); Spark handles large files.
        if (selectedFiles.exists(_.start != 0)) {
          fallbackReasons += "Comet native Text scan does not support files split into byte " +
            "ranges (large files)"
        }
        // The native reader loads each file whole and does not reserve the buffer against the
        // memory pool, so bound the per-file size; larger files fall back to Spark. This keeps the
        // feature to the small lookup tables it targets, whatever maxPartitionBytes says. A
        // wholetext file becomes one Arrow string value, and a lossy UTF-8 decode can expand
        // ill-formed bytes up to 3x, so cap it at Int.MaxValue/3 to keep the decoded value under
        // Arrow's 2GB 32-bit string-offset limit (the native reader also fails cleanly if a value
        // still overflows).
        val maxTextFileSize = COMET_SCAN_TEXT_MAX_FILE_SIZE.get()
        val maxFileBytes =
          if (textOptions.wholeText) math.min(maxTextFileSize, Int.MaxValue.toLong / 3)
          else maxTextFileSize
        if (selectedFiles.exists(_.length > maxFileBytes)) {
          fallbackReasons += "Comet native Text scan does not read files larger than " +
            s"${COMET_SCAN_TEXT_MAX_FILE_SIZE.key} ($maxFileBytes bytes)"
        }
        // Comet's native plan does not carry a compression codec, so the native reader would feed
        // raw compressed bytes to the line splitter. Spark auto-detects a codec by file extension,
        // from the decoded path (`Path(URI)`), so a name like `a b.gz` keeps its suffix. The
        // version-aware ShimFileFormat.compressedFileCheck also catches the non-standard
        // .gzip/.zstd extensions on Spark 4.1+ that CompressionCodecFactory alone misses.
        val isCompressed = ShimFileFormat.compressedFileCheck(hadoopConf)
        val hasCompressedFile =
          selectedFiles.exists(file => isCompressed(new org.apache.hadoop.fs.Path(file.pathUri)))
        if (hasCompressedFile) {
          fallbackReasons += "Comet does not support compressed text files"
        }
        // Hadoop's local filesystem verifies a `.<name>.crc` checksum file when one exists and
        // raises a ChecksumException if the data no longer matches it. The native reader reads the
        // file directly and would return the altered rows, so fall back for such files.
        if (selectedFiles.exists(file =>
            CometScanRule.hasLocalChecksumFile(hadoopConf, file.pathUri))) {
          fallbackReasons += "Comet native Text scan does not support local files that have a " +
            "Hadoop checksum (.crc) file"
        }
        // Spark skips unreadable/missing files when these are set; the native reader's DataFusion
        // FileStream fails the whole scan instead (OnError::Fail). Fall back to match Spark.
        if (SQLConf.get.ignoreCorruptFiles || scan.options.getBoolean(
            "ignoreCorruptFiles",
            false)) {
          fallbackReasons += "Comet native Text scan does not support ignoreCorruptFiles"
        }
        if (SQLConf.get.ignoreMissingFiles || scan.options.getBoolean(
            "ignoreMissingFiles",
            false)) {
          fallbackReasons += "Comet native Text scan does not support ignoreMissingFiles"
        }
        // Only Spark's line reader consults the settings below. The wholetext reader does not,
        // so a value it never reads must not fail or fall back a wholetext query.
        if (!textOptions.wholeText) {
          // Spark's line reader skips any line at or over
          // mapreduce.input.linerecordreader.line.maxlength (default unlimited); the key can come
          // from spark.hadoop.*, core-site.xml, or a read option. The native reader does not
          // truncate, so fall back when a finite limit is set. A value that is not an integer
          // fails Spark's reader, so fall back and let Spark report it.
          val maxLineLength = scala.util.Try(
            hadoopConf.getInt("mapreduce.input.linerecordreader.line.maxlength", Int.MaxValue))
          if (maxLineLength.map(_ != Int.MaxValue).getOrElse(true)) {
            fallbackReasons += "Comet native Text scan does not support " +
              "mapreduce.input.linerecordreader.line.maxlength"
          }
          // Spark passes `mapreduce.job.input.file.must.*` to the filesystem's open call as
          // mandatory options, and the read fails if the filesystem cannot honor one. The native
          // reader opens files itself and cannot enforce them, so fall back and let Spark decide.
          if (hadoopConf
              .iterator()
              .asScala
              .exists(_.getKey.startsWith("mapreduce.job.input.file.must."))) {
            fallbackReasons += "Comet native Text scan does not support mandatory file-open " +
              "options (mapreduce.job.input.file.must.*)"
          }
          // Spark reads a custom line separator with Hadoop's LineReader.readCustomLine, which on
          // a mismatch backtracks only one byte instead of following the separator's own prefix
          // overlap. For a separator that overlaps itself (e.g. "aab", whose "aa" prefix can
          // restart a match) that reader can split differently from the native reader's exact
          // substring scan, and the difference depends on where the separator falls across
          // Hadoop's input buffer boundaries. Fall back so the two always agree.
          textOptions.lineSeparatorInRead.foreach { sep =>
            if (CometScanRule.separatorSelfOverlaps(sep)) {
              fallbackReasons += "Comet native Text scan does not support a self-overlapping " +
                "line separator (Spark's line reader can split it differently)"
            }
          }
        }
        // Comet's native reader opens files through object_store, which only understands a fixed
        // set of URL schemes. A text file on a custom Hadoop scheme (viewfs://, oss://, ...) or a
        // path object_store rejects would be claimed here then hard-fail at execution, whereas
        // Spark reads it via the Hadoop FS API. Use the same shared gate as the native Parquet
        // path, on the selected files rather than the root paths: a legal Hadoop filename inside
        // a directory (for example one with a tab in its name) can pass for its parent and still
        // be rejected by object_store. A scan that spans several object stores is split per store
        // in the serde.
        CometScanRule
          .rootPathFallbackReason(
            "Native Text scan",
            selectedFiles.map(_.pathUri).distinct,
            NativeConfig.resolveLibhdfsSchemes(session.sessionState.newHadoopConf()),
            hadoopConf,
            isBucketedScan = false)
          .foreach(fallbackReasons += _)
        if (fallbackReasons.isEmpty) {
          CometBatchScanExec(
            scanExec.clone().asInstanceOf[BatchScanExec],
            runtimeFilters = scanExec.runtimeFilters)
        } else {
          withFallbackReasons(scanExec, fallbackReasons.toSet)
        }

      // Iceberg scan - detected by class name. SparkStagedScan covers reads issued by
      // RewriteDataFiles (and similar maintenance actions) where the planner has already
      // staged FileScanTasks via ScanTaskSetManager.
      case _ if IcebergReflection.isIcebergScanClass(scanExec.scan.getClass.getName) =>
        val fallbackReasons = new ListBuffer[String]()

        // Native Iceberg scan requires both configs to be enabled
        if (!COMET_ICEBERG_NATIVE_ENABLED.get()) {
          fallbackReasons += "Native Iceberg scan disabled because " +
            s"${COMET_ICEBERG_NATIVE_ENABLED.key} is not enabled"
          return withFallbackReasons(scanExec, fallbackReasons.toSet)
        }

        if (!COMET_EXEC_ENABLED.get()) {
          fallbackReasons += "Native Iceberg scan disabled because " +
            s"${COMET_EXEC_ENABLED.key} is not enabled"
          return withFallbackReasons(scanExec, fallbackReasons.toSet)
        }

        // Check for unsupported metadata columns in Iceberg scans
        val unsupportedMetadataCols = scanExec.output.filter(_.isMetadataCol).filterNot { attr =>
          CometIcebergNativeScan.MetadataFieldIds.keySet.contains(attr.name)
        }
        if (unsupportedMetadataCols.nonEmpty) {
          fallbackReasons += "Unsupported Iceberg metadata columns: " +
            unsupportedMetadataCols.map(_.name).mkString(", ")
          return withFallbackReasons(scanExec, fallbackReasons.toSet)
        }

        // This build of Comet has no native k-way merge for sorted Iceberg data. When Iceberg
        // groups a partition's sorted files and reports an output ordering (e.g. with the
        // preserve-data-ordering config on), EnsureRequirements may already have dropped the Sort
        // above this scan because Spark trusts that report. Comet's native reader concatenates a
        // partition's files in arbitrary order, so taking over the scan would silently return
        // unsorted rows that Spark believes are sorted -> wrong results. scanExec.ordering is
        // Spark's own view of the reported ordering and is exactly the condition under which the
        // Sort gets dropped, so we key off it. Stay on Spark, whose Iceberg reader produces the
        // sorted output it promised. This only needs scanExec, so we check it before the metadata
        // reads below, which can go over the network for REST and S3 catalogs.
        if (scanExec.ordering.exists(_.nonEmpty)) {
          fallbackReasons += "Iceberg reports an output ordering that this build of Comet cannot " +
            "preserve in the native scan; staying on Spark to keep the reported ordering"
          return withFallbackReasons(scanExec, fallbackReasons.toSet)
        }

        val typeChecker = CometScanTypeChecker()
        // Filter out metadata columns from schema check -- their types are handled
        // by iceberg-rust directly (e.g., _partition can be an empty struct for
        // unpartitioned tables which the general type checker rejects).
        val metadataColNames = scanExec.output.filter(_.isMetadataCol).map(_.name).toSet
        val dataSchema = if (metadataColNames.nonEmpty) {
          val filtered =
            scanExec.scan.readSchema().filter(f => !metadataColNames.contains(f.name))
          new org.apache.spark.sql.types.StructType(filtered.toArray)
        } else {
          scanExec.scan.readSchema()
        }
        val schemaSupported =
          typeChecker.isSchemaSupported(dataSchema, fallbackReasons)

        if (!schemaSupported) {
          fallbackReasons += "Comet extension is not enabled for " +
            s"${scanExec.scan.getClass.getSimpleName}: Schema not supported"
        }

        // Built once and reused below (metadata extraction, the file-scheme gate) rather than
        // rebuilding a Configuration per read.
        val hadoopConf = session.sessionState.newHadoopConf()
        val s3CompliantSchemes = NativeConfig.resolveS3CompliantSchemes(hadoopConf)

        // Validate the FileScanTasks up front: the data/delete file buckets it resolves decide
        // which bucket's per-bucket S3 settings the single native FileIO consumes (see
        // catalogProperties below), so this must run before we build them. The task list is
        // handed to `extract` below so the reflective accessor runs once per scan.
        val (icebergTasks, taskValidation) =
          try {
            IcebergReflection.getTasks(scanExec.scan) match {
              case Some(tasks) =>
                (tasks, CometScanRule.validateIcebergFileScanTasks(tasks, s3CompliantSchemes))
              case None =>
                fallbackReasons += "Iceberg reflection failure: Could not extract FileScanTasks"
                return withFallbackReasons(scanExec, fallbackReasons.toSet)
            }
          } catch {
            case e: Exception =>
              fallbackReasons += "Iceberg reflection failure: Could not validate " +
                s"FileScanTasks: ${e.getMessage}"
              return withFallbackReasons(scanExec, fallbackReasons.toSet)
          }

        // The native FileIO reads DATA and DELETE files; the metadata JSON was already read
        // JVM-side during planning. Its single global S3 config therefore targets the data bucket,
        // NOT the metadata bucket. When data/delete files span multiple S3 buckets, one FileIO
        // cannot carry each bucket's per-bucket endpoint/credentials, so fall back.
        if (taskValidation.dataFileBuckets.size > 1) {
          fallbackReasons += "Iceberg scan reads data/delete files across multiple S3 buckets " +
            s"(${taskValidation.dataFileBuckets.toSeq.sorted.mkString(", ")}); Comet's native " +
            "reader uses a single object-store configuration per scan and cannot apply " +
            "per-bucket S3 settings to each"
          return withFallbackReasons(scanExec, fallbackReasons.toSet)
        }
        val icebergDataBucket: Option[String] = taskValidation.dataFileBuckets.headOption

        // Extract all Iceberg metadata once using reflection.
        // If any required reflection fails, this returns None, and we fall back to Spark.
        // First get metadataLocation and catalogProperties which are needed by the factory.
        val tableOpt = IcebergReflection.getTable(scanExec.scan)

        val metadataLocationOpt = tableOpt.flatMap { table =>
          IcebergReflection.getMetadataLocation(table)
        }

        var abfsDeclined = false
        val metadataOpt = metadataLocationOpt.flatMap { metadataLocation =>
          try {
            // For REST catalogs, the metadata file may not exist on disk since metadata
            // is fetched via HTTP. Check if file exists; if not, use table location instead.
            val metadataUri = new java.net.URI(metadataLocation)

            val metadataFile = new java.io.File(metadataUri.getPath)

            val effectiveLocation =
              if (!metadataFile.exists() && metadataUri.getScheme == "file") {
                // Metadata file doesn't exist (REST catalog with InMemoryFileIO or similar)
                // Use table location instead for FileIO initialization

                tableOpt
                  .flatMap { table =>
                    try {
                      val locationMethod = IcebergReflection.getMethod(table.getClass, "location")
                      val tableLocation = locationMethod.invoke(table).asInstanceOf[String]
                      Some(tableLocation)
                    } catch {
                      case _: Exception =>
                        Some(metadataLocation)
                    }
                  }
                  .getOrElse(metadataLocation)
              } else {
                metadataLocation
              }

            val effectiveUri = new java.net.URI(effectiveLocation)

            // Only a scheme the native Iceberg reader can open is worth resolving credentials
            // for: the ABFS resolver may run a KeyProvider, and the scan is rejected below anyway.
            val hadoopS3Options =
              if (CometScanRule.isIcebergReadableScheme(effectiveUri, s3CompliantSchemes) &&
                !NativeConfig.isAbfs(effectiveUri)) {
                NativeConfig.extractObjectStoreOptions(hadoopConf, effectiveUri)
              } else {
                Map.empty[String, String]
              }

            // Promote the DATA bucket's per-bucket `fs.s3a.bucket.<b>.*` settings to global (what
            // the native FileIO reads), NOT the metadata bucket's: the FileIO opens data/delete
            // files, and Iceberg allows a data location (`write.data.path`) in a different bucket
            // than the metadata. `icebergDataBucket` is the single bucket those files resolve to
            // (multi-bucket already fell back above); None for a local/GCS/OSS table needs no
            // promotion.
            val hadoopDerivedProperties =
              CometIcebergNativeScan.hadoopToIcebergS3Properties(
                hadoopS3Options,
                icebergDataBucket)

            // Declares the HDFS nameservices the data/delete files name, and forwards the client
            // settings the session set. Merged before the catalog's properties, so a catalog's own
            // declaration or setting wins.
            val hdfsProperties = CometIcebergNativeScan.hadoopToIcebergHdfsProperties(
              hadoopConf,
              taskValidation.hdfsAuthorities)

            // Forward the full FileIO property bag (including credentials.uri, OAuth tokens,
            // tenant-id, etc.) so a CometS3CredentialProvider can see everything LoadTableResponse
            // returned. The storage-prefix narrowing happens native-side just before
            // FileIOBuilder.with_prop, since iceberg-rust's FileIO is the only consumer that
            // requires the narrowed view.
            val fileIOProperties = tableOpt
              .flatMap(IcebergReflection.getFileIOProperties)
              .getOrElse(Map.empty)

            // Iceberg reads the alias opt-in from catalog_properties (IcebergScanCommon has no
            // object_store_options), and hadoopToIcebergS3Properties drops non-fs.s3a keys, so
            // re-add it. load_file_io narrows catalog_properties to storage-prefix keys before
            // iceberg-rust's FileIO, so the alias key never reaches FileIO -- but it is still
            // handed, unfiltered, to CometS3CredentialBridge, so a custom credential provider sees
            // it. That is intended: the provider gets the full property bag.
            // A nameservice the catalog declares with Hadoop's own keys is not also given a
            // default-port host declaration.
            val derivedHdfsProperties = hdfsProperties.filterNot { case (key, _) =>
              key.startsWith("hdfs.name-node.") &&
              fileIOProperties.contains(
                s"hadoop.dfs.ha.namenodes.${key.stripPrefix("hdfs.name-node.")}")
            }
            // Resolved against the Hadoop conf the table's FileIO holds, which carries the
            // catalog's `hadoop.fs.azure.*` overlays; the session conf would miss them.
            val adlsOutcome: Either[String, Map[String, String]] =
              if (NativeConfig.isAbfs(effectiveUri)) {
                CometIcebergNativeScan.untranslatedAdlsKeysReason(fileIOProperties) match {
                  case Some(reason) => Left(reason)
                  case None =>
                    try {
                      val fileIOConf = tableOpt
                        .flatMap(IcebergReflection.getFileIOHadoopConf)
                        .getOrElse(new Configuration(false))
                      val outcome = AbfsAuthResolver.resolve(fileIOConf, effectiveUri)
                      AbfsAuthResolver.nativeFallbackReason(effectiveUri, outcome) match {
                        case Some(reason) => Left(reason)
                        case None =>
                          CometIcebergNativeScan.abfsToIcebergAdlsProperties(
                            effectiveUri,
                            outcome)
                      }
                    } catch {
                      case NonFatal(e) =>
                        Left(
                          "Could not read the Hadoop configuration of the table's FileIO to " +
                            s"resolve its ABFS authentication: ${e.getMessage}")
                    }
                }
              } else {
                Right(Map.empty)
              }
            val adlsProperties = adlsOutcome.getOrElse(Map.empty[String, String])

            val catalogProperties =
              hadoopDerivedProperties ++ derivedHdfsProperties ++ adlsProperties ++
                fileIOProperties ++
                hadoopS3Options
                  .get(COMET_S3_COMPLIANT_SCHEMES_KEY)
                  .map(COMET_S3_COMPLIANT_SCHEMES_KEY -> _)

            if (adlsOutcome.isLeft) {
              adlsOutcome.left.foreach(fallbackReasons += _)
              abfsDeclined = true
              None
            } else {
              CometIcebergNativeScanMetadata.extract(
                scanExec.scan,
                effectiveLocation,
                catalogProperties,
                icebergTasks,
                taskValidation.requiredFieldIds)
            }
          } catch {
            case e: Exception =>
              logError(
                s"Failed to extract catalog properties from Iceberg scan: ${e.getMessage}",
                e)
              None
          }
        }

        // If metadata extraction failed, fall back to Spark
        val metadata = metadataOpt match {
          case Some(m) => m
          case None =>
            if (!abfsDeclined) {
              fallbackReasons += "Failed to extract Iceberg metadata via reflection"
            }
            return withFallbackReasons(scanExec, fallbackReasons.toSet)
        }

        // Gate the metadata location's scheme. It is the string storage_factory_for /
        // load_file_io dispatch on, yet unlike the data- and delete-file paths (gated in
        // validateIcebergFileScanTasks) it otherwise reaches native unchecked: an unsupported
        // scheme would be claimed by the planner, then die at execution with `Unsupported
        // storage scheme`. metadata.metadataLocation is the effectiveLocation extract() was
        // handed, already parsed above. Schemeless local-catalog paths pass.
        val metadataUri = new java.net.URI(metadata.metadataLocation)
        val metadataSchemeSupported =
          if (CometScanRule.isIcebergReadableScheme(metadataUri, s3CompliantSchemes)) {
            true
          } else {
            fallbackReasons += "Iceberg metadata location uses filesystem scheme " +
              s"'${metadataUri.getScheme}', which Comet's native Iceberg reader cannot open " +
              "(object_store may recognize it but iceberg-rust's storage factory cannot build " +
              s"it). ${CometScanRule.icebergSupportedSchemesMessage(s3CompliantSchemes)}"
            false
          }

        // The native scan opens every data and delete file through one storage, built from the
        // metadata location's scheme (`load_file_io` in iceberg_scan.rs), so a file on another
        // backend fails at open time: an `hdfs://` file handed to the local storage, a local path
        // to the S3 one. Declined here instead; the multi-bucket check above is the same idea one
        // level down.
        val metadataFamily = CometScanRule.storageFamily(metadataUri.getScheme)
        val foreignFamilies =
          taskValidation.fileSchemes.map(CometScanRule.storageFamily) - metadataFamily
        val storageFamiliesConsistent = foreignFamilies.isEmpty || {
          fallbackReasons += "Iceberg scan reads data/delete files on storage " +
            s"${foreignFamilies.toSeq.sorted.map(f => s"'$f'").mkString(", ")} while the table " +
            s"metadata is on '$metadataFamily'; Comet's native Iceberg reader opens every file " +
            "of a scan through one storage backend, chosen from the metadata location"
          false
        }

        val abfsAuthoritiesConsistent =
          CometScanRule.abfsAuthorityReason(metadataUri, taskValidation.abfsAuthorities) match {
            case Some(reason) =>
              fallbackReasons += reason
              false
            case None => true
          }

        // Now perform all validation using the pre-extracted metadata
        // Check if table uses a FileIO implementation compatible with iceberg-rust.
        // Comet's native reader bypasses Iceberg Java's FileIO entirely and reads through
        // iceberg-rust's own storage layer instead. Only allow known-compatible implementations
        // whose backing storage that layer can reach via standard URL schemes.
        val fileIOCompatible = IcebergReflection.getFileIO(metadata.table) match {
          case Some(fileIO) if IcebergReflection.isCompatibleFileIO(fileIO) =>
            true
          case Some(fileIO) =>
            fallbackReasons += s"FileIO ${fileIO.getClass.getName} is not supported by " +
              "Comet's native reader (bypasses Iceberg Java FileIO)"
            false
          case None =>
            fallbackReasons += "Could not check FileIO compatibility"
            false
        }

        // Check Iceberg table format version

        // V3 adds column types iceberg-rust cannot read (variant, geometry, geography, unknown)
        // and column default values; those are handled by the allow-list and default-value checks
        // below, which fall back per-table. This gate only bounds the format version. Deletion
        // vectors (a V3 delete feature) are read natively; the delete-file gate accepts their
        // Puffin format.
        val formatVersion = IcebergReflection.getFormatVersion(metadata.table)
        val formatVersionSupported = formatVersion match {
          case Some(v) =>
            if (v > 3) {
              fallbackReasons += "Iceberg table format version " +
                s"$v is not supported. " +
                "Comet supports Iceberg table format V1, V2, and V3"
              false
            } else {
              true
            }
          case None =>
            fallbackReasons += "Could not verify Iceberg table format version"
            false
        }

        // Projected roots are matched by field ID so historical snapshots still identify renamed
        // columns. Both schema checks below use them.
        val projectedDataColumns = scanExec.output.filterNot(_.isMetadataCol)
        val projectedFieldIds =
          projectedDataColumns.map(attr => metadata.globalFieldIdMapping.get(attr.name))
        val resolvedProjectedFieldIds = projectedFieldIds.flatten.toSet
        val hasUnresolvedProjectedFieldIds = projectedFieldIds.exists(_.isEmpty)

        // Column default values are a V3 feature, so V1/V2 tables cannot have them and need no
        // check. Only inspect V3 tables. iceberg-rust does not synthesize a V3 initial-default for
        // a column absent from a data file (it fails a nested one), so a scan reading such a
        // column must fall back. That is the query's schema and, while nested schema pruning is
        // off, the whole of each projected column in the task schema, which holds nested fields
        // the query's does not. A V3 table implies an Iceberg version new enough to expose
        // initialDefault(), so a reflection failure here is unexpected and also falls back rather
        // than risk a crash.
        val defaultValuesSupported =
          if (!formatVersion.exists(_ >= 3)) {
            true
          } else {
            try {
              val readDefaults = metadata.taskSchema.toSeq.flatMap { schema =>
                if (hasUnresolvedProjectedFieldIds) {
                  IcebergReflection.columnsWithInitialDefault(schema)
                } else {
                  IcebergReflection.columnsWithInitialDefault(schema, resolvedProjectedFieldIds)
                }
              }
              val defaulted =
                (IcebergReflection.columnsWithInitialDefault(
                  metadata.scanSchema) ++ readDefaults).distinct
              if (defaulted.nonEmpty) {
                fallbackReasons += "Iceberg column(s) with V3 default values are not yet " +
                  s"supported by Comet's native reader: ${defaulted.mkString(", ")}"
                false
              } else {
                true
              }
            } catch {
              case e: Exception =>
                fallbackReasons += "Iceberg reflection failure: could not verify V3 default " +
                  s"values: ${e.getMessage}"
                false
            }
          }

        // iceberg-rust applies name mappings only at the root (#6790). Nested columns can
        // disappear during projection, or reach the adapter with physical field names that
        // cannot distinguish a mapped alias from a genuinely missing field. Schema history
        // does not detect names that already differed when the files were imported.
        val nestedNameMappingSupported = !(metadata.nameMapping.isDefined &&
          projectedDataColumns.exists(_.dataType match {
            case _: StructType | _: ArrayType | _: MapType => true
            case _ => false
          }))
        if (!nestedNameMappingSupported) {
          fallbackReasons += "Nested columns with Iceberg name mapping are not yet supported " +
            "by Comet's native reader (#6790)"
        }

        // iceberg-rust coerces INT96 timestamps to timezone-less microseconds even for
        // `timestamptz` (Spark `TIMESTAMP`) columns, so field-ID projection drops the column
        // when other columns are also projected and fills it with NULLs (#7212). Files with
        // INT96 timestamps typically enter Iceberg via `add_files`, `migrate`, or `snapshot`
        // with `schema.name-mapping.default` (external INT96 files with embedded field IDs and
        // no name mapping are not detected at planning time).
        // TODO(#7212): Remove this fallback together with the #7212 doc notes in
        // docs/source/user-guide/latest/iceberg.md (both bullets and the non-TIMESTAMP
        // qualifier on #6790) in the same change that pins an iceberg-rust revision containing
        // https://github.com/apache/iceberg-rust/pull/3632, which needs Arrow 60 (after #7249
        // and #7798).
        val timestampNameMappingSupported = !(metadata.nameMapping.isDefined &&
          projectedDataColumns.exists(_.dataType == TimestampType))
        if (!timestampNameMappingSupported) {
          fallbackReasons += "TIMESTAMP columns with Iceberg name mapping are not yet " +
            "supported by Comet's native reader (#7212)"
        }

        // The full task schema can be serialized to native, but iceberg-rust can represent
        // Variant in that schema as long as no projected field contains one. Check projected
        // roots strictly, and allow Variant only under entirely unprojected roots. Other
        // unsupported types still fail closed everywhere. An empty data projection is also strict
        // because iceberg-rust currently interprets an empty field-id list as a request for every
        // column.
        val fullTaskSchema = metadata.fullTaskSchema.getOrElse(metadata.tableSchema)
        val schemaTypesSupported =
          try {
            val fullSchema = IcebergReflection.toSparkSchema(fullTaskSchema)
            // DataTypeSupport recursively dispatches back to this override for struct fields,
            // array elements, and map entries, so Variant is allowed at any nesting depth only
            // when its entire top-level Iceberg field is unprojected.
            val unprojectedTypeChecker = new CometScanTypeChecker() {
              override def isTypeSupported(
                  dt: DataType,
                  name: String,
                  reasons: ListBuffer[String]): Boolean =
                isVariantType(dt) || super.isTypeSupported(dt, name, reasons)
            }
            val tableFieldIds = IcebergReflection.buildFieldIdMapping(fullTaskSchema)

            fullSchema.fields.forall { field =>
              val isProjected = projectedDataColumns.isEmpty ||
                hasUnresolvedProjectedFieldIds ||
                tableFieldIds.get(field.name).forall(resolvedProjectedFieldIds.contains)
              val checker = if (isProjected) typeChecker else unprojectedTypeChecker
              checker.isTypeSupported(field.dataType, field.name, fallbackReasons)
            }
          } catch {
            case e: Exception =>
              fallbackReasons += "Iceberg reflection failure: could not verify column " +
                s"types: ${e.getMessage}"
              false
          }

        // iceberg-rust matches a data file's nested fields to the table's by field id, filling in
        // a field the file lacks with NULLs and applying renames, so schema evolution that adds,
        // renames, drops or reorders nested fields reads correctly. One shape still differs from
        // Spark: a struct (at any depth) whose fields in the schema the scan reads were all added
        // after a file was written. The native read returns a struct of NULLs or NULL there,
        // depending on what else the scan reads, where Spark returns NULL for a top-level struct
        // and a struct of NULLs for a nested one. The schema the scan reads is the task schema (see
        // CometIcebergNativeScanMetadata.taskSchema), which holds only the nested fields Spark
        // keeps while nested schema pruning is on, and which for VERSION AS OF can be older than
        // the table's. A FileScanTask does not record which schema wrote its file, so fall back
        // when any schema in the table's history has such a struct in a projected column.
        val nestedFieldsSupported =
          try {
            val schemas = Seq(metadata.tableSchema, metadata.scanSchema) ++ metadata.taskSchema
            val fieldIds =
              if (hasUnresolvedProjectedFieldIds) {
                schemas.flatMap(IcebergReflection.buildFieldIdMapping(_).values).toSet
              } else {
                resolvedProjectedFieldIds
              }
            val disjoint = metadata.taskSchema.toSeq
              .flatMap(IcebergReflection.structsWithNoFieldsInCommon(metadata.table, _, fieldIds))
              .distinct
              .sorted
            if (disjoint.nonEmpty) {
              fallbackReasons += "Structs whose fields were all added by Iceberg schema " +
                "evolution are not yet supported by Comet's native reader, which reads data " +
                "files written before the change differently from Spark: " +
                disjoint.mkString(", ")
            }
            disjoint.isEmpty
          } catch {
            case e: Exception =>
              fallbackReasons += "Iceberg reflection failure: could not compare nested fields " +
                s"with the table's schema history: ${e.getMessage}"
              false
          }

        // The native Parquet reader decrypts 128-bit and 256-bit AES-GCM data keys (16- or
        // 32-byte). 192-bit is unsupported because the underlying crypto has no AES-192-GCM. Fall
        // back for anything else. None means the table is unencrypted. Reflection failure also
        // falls back.
        val encryptionKeyLengthSupported =
          try {
            IcebergReflection.encryptionDataKeyLength(metadata.table) match {
              case Some(len) if len != 16 && len != 32 =>
                fallbackReasons += s"Iceberg table encryption with a ${len * 8}-bit data key is " +
                  "not yet supported by Comet's native reader (only 128-bit and 256-bit AES-GCM)"
                false
              case _ => true
            }
          } catch {
            case e: Exception =>
              fallbackReasons += "Iceberg reflection failure: could not verify encryption key " +
                s"length: ${e.getMessage}"
              false
          }

        // Check if all files are Parquet format and use supported filesystem schemes.
        // (FileScanTask validation ran once, up front; see taskValidation.)
        val allSupportedFilesystems = if (taskValidation.unsupportedSchemes.isEmpty) {
          true
        } else {
          fallbackReasons += "Iceberg scan contains files with filesystem schemes not supported " +
            "by Comet's native Iceberg reader (object_store recognizes them but iceberg-rust's " +
            "storage factory cannot build them): " +
            s"${taskValidation.unsupportedSchemes.toSeq.sorted.mkString(", ")}. " +
            CometScanRule.icebergSupportedSchemesMessage(s3CompliantSchemes)
          false
        }

        // Hostless non-alias locations are unopenable; see hasOpenableAuthority.
        val allLocationsOpenable = taskValidation.hostlessLocation match {
          case Some(loc) =>
            fallbackReasons += "Iceberg scan references a data/delete file location without a " +
              s"URL host ('$loc'); Comet's native Iceberg reader opens files by their raw " +
              "location and cannot promote a bucket from the path"
            false
          case None => true
        }

        // iceberg-rust's HDFS client cannot use an executor's delegation tokens: opendal builds
        // every client for a synthetic nameservice, and the client looks tokens up by that name.
        // A portless authority must be a declared nameservice (see hadoopToIcebergHdfsProperties).
        def hdfsScanSupported(): Boolean = {
          val authentication = hadoopConf.getTrimmed("hadoop.security.authentication", "simple")
          val secure = !authentication.equalsIgnoreCase("simple")
          if (secure) {
            fallbackReasons += "Iceberg scan reads HDFS with " +
              s"hadoop.security.authentication=$authentication, but Comet's native Iceberg " +
              "reader cannot authenticate to HDFS with delegation tokens"
          }
          val undeclared = CometIcebergNativeScan.undeclaredHdfsNameservice(
            taskValidation.hdfsAuthorities,
            metadata.catalogProperties)
          undeclared.foreach { ns =>
            fallbackReasons += s"Iceberg scan reads HDFS authority '$ns', which has no port and " +
              "which the Hadoop configuration does not declare as a nameservice " +
              s"(dfs.ha.namenodes.$ns, and a host:port dfs.namenode.rpc-address.$ns.<id> for " +
              "each NameNode)"
          }
          // The client connects as HADOOP_USER_NAME, or as the executor's OS user, never as the
          // Spark user the JVM reader runs as (opendal exposes no user setting). Claimed only
          // when the executors are known to read as the Spark user: HADOOP_USER_NAME set to it
          // in their environment, or, in local mode, the JVM's own user. The setting is read
          // from the SparkContext's configuration, which launched the executors: a session can
          // hold the key in its SQLConf (`SET`, or a builder option on an existing context)
          // without the executors ever seeing it.
          val sparkUser = session.sparkContext.sparkUser
          val executorEnvKey = "spark.executorEnv.HADOOP_USER_NAME"
          val executorUser = Option(session.sparkContext.getConf.get(executorEnvKey, null))
            .orElse {
              if (session.sparkContext.isLocal) {
                Some(sys.env.getOrElse("HADOOP_USER_NAME", System.getProperty("user.name")))
              } else {
                None
              }
            }
          val identityKnown = executorUser.contains(sparkUser)
          if (!identityKnown) {
            fallbackReasons += "Iceberg scan reads HDFS as the executors' user " +
              s"${executorUser.map(u => s"'$u'").getOrElse("(unknown)")} rather than the Spark " +
              s"user '$sparkUser'; set $executorEnvKey=$sparkUser so Comet's native Iceberg " +
              "reader connects as the Spark user"
          }
          // The client is built without KMS support and rejects every file of an encryption
          // zone. Probed only once the scan is otherwise eligible, so an undeclared nameservice
          // is not also dialed.
          val encryptionZoneFallback =
            if (secure || undeclared.nonEmpty || !identityKnown) None
            else {
              CometIcebergNativeScan.hdfsEncryptionZoneFallback(
                hadoopConf,
                taskValidation.hdfsDirectories,
                tableUuid = tableOpt.flatMap(IcebergReflection.getTableUuid),
                ttlSeconds = session.sessionState.conf
                  .getConf(StaticSQLConf.METADATA_CACHE_TTL_SECONDS))
            }
          encryptionZoneFallback.foreach(fallbackReasons += _)
          !secure && undeclared.isEmpty && identityKnown && encryptionZoneFallback.isEmpty
        }
        val hdfsSupported = taskValidation.hdfsAuthorities.isEmpty || {
          if (COMET_ICEBERG_NATIVE_HDFS_ENABLED.get()) {
            hdfsScanSupported()
          } else {
            fallbackReasons += "Iceberg scan reads HDFS files, and " +
              s"${COMET_ICEBERG_NATIVE_HDFS_ENABLED.key} is false"
            false
          }
        }

        if (!taskValidation.allParquet) {
          fallbackReasons += "Iceberg scan contains non-Parquet files (ORC or Avro). " +
            "Comet only supports Parquet files in Iceberg tables"
        }

        // Partition values are deserialized via iceberg-rust's Literal::try_from_json()
        // which has incomplete type support (binary/fixed unimplemented, decimals limited)
        val partitionTypesSupported = (for {
          partitionSpec <- IcebergReflection.getPartitionSpec(metadata.table)
        } yield {
          val unsupportedTypes =
            IcebergReflection.validatePartitionTypes(partitionSpec, metadata.scanSchema)

          if (unsupportedTypes.nonEmpty) {
            unsupportedTypes.foreach { case (fieldName, typeStr, reason) =>
              fallbackReasons +=
                s"Partition column '$fieldName' with type $typeStr is not yet supported by " +
                  s"iceberg-rust: $reason"
            }
            false
          } else {
            true
          }
        }).getOrElse {
          // Fall back to Spark if reflection fails - cannot verify safety
          val msg =
            "Iceberg reflection failure: Could not verify partition types compatibility"
          logError(msg)
          fallbackReasons += msg
          false
        }

        // The `_partition` metadata column projects the table's unified partition type -- the
        // merge of all historical specs. iceberg-rust computes that merge at scan time and errors
        // (DataInvalid) when specs bind one field id to incompatible source/transform pairs (only
        // possible in V1 tables, which do not keep partition field ids unique across specs). That
        // error would fail the native scan with no chance to fall back, so when `_partition` is
        // projected we run Iceberg Java's equivalent check here and fall back if it cannot merge.
        val unifiedPartitionTypeSupported =
          if (scanExec.output.exists(a => a.isMetadataCol && a.name == "_partition")) {
            IcebergReflection.validateUnifiedPartitionType(metadata.table) match {
              case Some(reason) =>
                fallbackReasons += "Iceberg table has partition specs whose unified partition " +
                  s"type cannot be computed for the _partition metadata column: $reason"
                false
              case None => true
            }
          } else {
            true
          }

        // Check for unsupported transform functions in residual expressions
        // iceberg-rust can only handle identity transforms in residuals; all other transforms
        // (truncate, bucket, year, month, day, hour) must fall back to Spark
        val transformFunctionsSupported = taskValidation.nonIdentityTransform match {
          case Some(transformType) =>
            fallbackReasons +=
              s"Iceberg transform function '$transformType' in residual expression " +
                "is not yet supported by iceberg-rust. " +
                "Only identity transforms are supported."
            false
          case None =>
            true
        }

        // Check for unsupported struct and Variant types in delete files
        val deleteFileTypesSupported = {
          var hasUnsupportedDeletes = false

          try {
            if (!taskValidation.deleteFiles.isEmpty) {
              val historicSchemas = IcebergReflection.getAllSchemas(metadata.table)
              // Check every schema, as a dropped equality key exists only in the history.
              val topLevelIds = (metadata.tableSchema +: historicSchemas)
                .flatMap(IcebergReflection.buildFieldIdMapping(_).values)
                .toSet
              val contentFileClass =
                IcebergReflection.loadClass(IcebergReflection.ClassNames.CONTENT_FILE)
              val deleteFileClass =
                IcebergReflection.loadClass(IcebergReflection.ClassNames.DELETE_FILE)
              taskValidation.deleteFiles.asScala.foreach { deleteFile =>
                // iceberg-rust reads Parquet delete files (position and equality) and Puffin
                // deletion vectors. Avro/ORC deletes must be applied by Spark.
                IcebergReflection.getFileFormat(contentFileClass, deleteFile) match {
                  case Some(fmt)
                      if fmt.equalsIgnoreCase(IcebergReflection.FileFormats.PARQUET) ||
                        fmt.equalsIgnoreCase(IcebergReflection.FileFormats.PUFFIN) =>
                  case Some(fmt) =>
                    hasUnsupportedDeletes = true
                    fallbackReasons +=
                      s"Delete file format '$fmt' is not supported by iceberg-rust. " +
                        "Only Parquet and Puffin delete files can be applied natively."
                  case None =>
                    hasUnsupportedDeletes = true
                    logWarning(
                      "Could not determine Iceberg delete file format; falling back to Spark")
                    fallbackReasons += "Could not determine Iceberg delete file format"
                }

                val equalityFieldIds =
                  IcebergReflection.getEqualityFieldIds(deleteFileClass, deleteFile)

                if (!equalityFieldIds.isEmpty) {
                  equalityFieldIds.asScala.foreach { fieldId =>
                    val fid = fieldId.asInstanceOf[Int]
                    // Resolve against the current schema, then the table's schema history: an
                    // equality delete may be keyed on a column that has since been dropped, which
                    // the serde must still put in the task schema to apply the delete natively.
                    val inCurrentSchema =
                      IcebergReflection.getFieldInfo(metadata.tableSchema, fid)
                    val fieldInfo = inCurrentSchema.orElse(
                      historicSchemas.iterator
                        .flatMap(s => IcebergReflection.getFieldInfo(s, fid))
                        .toSeq
                        .headOption)
                    if (inCurrentSchema.isEmpty && fieldInfo.isDefined) {
                      logDebug(
                        s"Iceberg equality-delete field id $fid is absent from the current table " +
                          "schema; resolved from schema history (likely a dropped column)")
                    }
                    fieldInfo match {
                      // Nested keys fall back: iceberg-rust only looks up top-level columns.
                      case Some((fieldName, _)) if !topLevelIds(fid) =>
                        hasUnsupportedDeletes = true
                        fallbackReasons +=
                          s"Equality delete on nested field '$fieldName' (id $fid) is not yet " +
                            "supported by iceberg-rust, which resolves equality field ids " +
                            "among top-level columns only."
                      case Some((fieldName, fieldType)) =>
                        if (fieldType.contains("struct") || fieldType.equalsIgnoreCase(
                            "variant")) {
                          hasUnsupportedDeletes = true
                          fallbackReasons +=
                            s"Equality delete on unsupported column type '$fieldName' " +
                              s"($fieldType) is not yet supported by iceberg-rust. " +
                              "Struct and Variant types in equality deletes " +
                              "require datum conversion support that is not yet implemented."
                        }
                      case None =>
                        hasUnsupportedDeletes = true
                        logWarning(
                          s"Iceberg equality-delete field id $fid unresolvable in the table " +
                            "schema or its history; falling back to Spark")
                        fallbackReasons +=
                          s"Equality delete references field id $fid which cannot be resolved " +
                            "in the table schema or its history"
                    }
                  }
                }
              }
            }
          } catch {
            case e: Exception =>
              // Reflection failure means we cannot verify safety - must fall back
              hasUnsupportedDeletes = true
              fallbackReasons += "Iceberg reflection failure: Could not verify delete file " +
                s"types for safety: ${e.getMessage}"
          }

          !hasUnsupportedDeletes
        }

        // Check that all DPP subqueries use InSubqueryExec which we know how to handle.
        // Future Spark versions might introduce new subquery types we haven't tested.
        val dppSubqueriesSupported = {
          val unsupportedSubqueries = scanExec.runtimeFilters.collect {
            case DynamicPruningExpression(e) if !e.isInstanceOf[InSubqueryExec] =>
              e.getClass.getSimpleName
          }
          // Check for multi-index DPP which we don't support yet.
          // SPARK-46946 changed SubqueryAdaptiveBroadcastExec from index: Int to indices: Seq[Int]
          // as a preparatory refactor for future features (Null Safe Equality DPP, multiple
          // equality predicates). Currently indices always has one element, but future Spark
          // versions might use multiple indices.
          val multiIndexDpp = scanExec.runtimeFilters.exists {
            case DynamicPruningExpression(e: InSubqueryExec) =>
              e.plan match {
                case sab: SubqueryAdaptiveBroadcastExec =>
                  getSubqueryBroadcastIndices(sab).length > 1
                case _ => false
              }
            case _ => false
          }
          if (unsupportedSubqueries.nonEmpty) {
            fallbackReasons +=
              s"Unsupported DPP subquery types: ${unsupportedSubqueries.mkString(", ")}. " +
                "CometIcebergNativeScanExec only supports InSubqueryExec for DPP"
            false
          } else if (multiIndexDpp) {
            // See SPARK-46946 for context on multi-index DPP
            fallbackReasons +=
              "Multi-index DPP (indices.length > 1) is not yet supported. " +
                "See SPARK-46946 for context."
            false
          } else {
            true
          }
        }

        // Every task needs each partition source and equality-delete key under one name (see
        // IcebergReflection.nativeTaskSchemas).
        val taskSchemaNamesSupported = metadata.fullTaskSchema.isDefined
        if (!taskSchemaNamesSupported) {
          fallbackReasons += "Comet's native Iceberg reader cannot name a partition source or " +
            "equality-delete key the same way in every task: no schema in the table's history " +
            "names it apart from the columns the scan reads"
        }

        if (schemaSupported && fileIOCompatible && formatVersionSupported &&
          defaultValuesSupported && schemaTypesSupported && encryptionKeyLengthSupported &&
          taskValidation.allParquet && allSupportedFilesystems && allLocationsOpenable &&
          metadataSchemeSupported && storageFamiliesConsistent && abfsAuthoritiesConsistent &&
          partitionTypesSupported &&
          unifiedPartitionTypeSupported &&
          transformFunctionsSupported && deleteFileTypesSupported && dppSubqueriesSupported &&
          nestedFieldsSupported && taskSchemaNamesSupported && hdfsSupported &&
          nestedNameMappingSupported && timestampNameMappingSupported) {
          CometBatchScanExec(
            scanExec.clone().asInstanceOf[BatchScanExec],
            runtimeFilters = scanExec.runtimeFilters,
            nativeIcebergScanMetadata = Some(metadata))
        } else {
          withFallbackReasons(scanExec, fallbackReasons.toSet)
        }

      case other =>
        withFallbackReason(
          scanExec,
          s"Unsupported scan: ${other.getClass.getName}. " +
            "Comet Scan only supports Parquet and Iceberg Parquet file formats")
    }
  }

  private def metadataCols(plan: SparkPlan): Seq[String] = {
    plan.expressions.collect {
      case a: Attribute if a.isMetadataCol => a.name
    }
  }

  private def isSchemaSupported(scanExec: FileSourceScanExec, r: HadoopFsRelation): Boolean = {
    val fallbackReasons = new ListBuffer[String]()
    val typeChecker = CometScanTypeChecker()
    // Admit Variant only at a required root in ordinary Parquet. Recursive and Iceberg type
    // checks continue to use CometScanTypeChecker's stricter support rules.
    val requiredSchemaChecker = new CometScanTypeChecker {
      override def isTypeSupported(
          dt: DataType,
          name: String,
          reasons: ListBuffer[String]): Boolean =
        isVariantType(dt) || typeChecker.isTypeSupported(dt, name, reasons)
    }
    val schemaSupported =
      requiredSchemaChecker.isSchemaSupported(scanExec.requiredSchema, fallbackReasons)
    if (!schemaSupported) {
      withFallbackReason(
        scanExec,
        s"Unsupported schema ${scanExec.requiredSchema}: ${fallbackReasons.mkString(", ")}")
      return false
    }
    val partitionSchemaSupported =
      typeChecker.isSchemaSupported(r.partitionSchema, fallbackReasons)
    if (!partitionSchemaSupported) {
      withFallbackReason(
        scanExec,
        s"Unsupported partitioning schema ${scanExec.requiredSchema}: " +
          fallbackReasons.mkString(", "))
      return false
    }
    true
  }
}

case class CometScanTypeChecker() extends DataTypeSupport with CometTypeShim {

  /**
   * `isTypeSupported` only ever sees a field's *data type*, so nothing there can compare two
   * top-level fields. Spark's field id ambiguity applies at the schema root too, so check it
   * here.
   */
  override def isSchemaSupported(
      schema: StructType,
      fallbackReasons: ListBuffer[String]): Boolean = {
    if (duplicateFieldIds(schema.fields)) {
      fallbackReasons += "duplicate Parquet field ids among top-level fields"
      false
    } else {
      super.isSchemaSupported(schema, fallbackReasons)
    }
  }

  override def isTypeSupported(
      dt: DataType,
      name: String,
      fallbackReasons: ListBuffer[String]): Boolean = {
    dt match {
      case ShortType if CometConf.COMET_PARQUET_UNSIGNED_SMALL_INT_CHECK.get() =>
        fallbackReasons += "Native Parquet scan may not handle unsigned UINT_8 correctly for " +
          s"$dt. Set ${CometConf.COMET_PARQUET_UNSIGNED_SMALL_INT_CHECK.key}=false to allow " +
          "native execution if your data does not contain unsigned small integers. " +
          CometConf.COMPAT_GUIDE
        false
      case dt if isTimeType(dt) =>
        // The native Parquet reader has not been taught to decode the TIME logical type into
        // an Arrow Time64(NANOSECOND) vector, so fall back to Spark for scans that expose one.
        fallbackReasons += s"Unsupported $name of type $dt (native Parquet scan does not " +
          "support TIME)"
        false
      case dt if isStringCollationType(dt) =>
        // we don't need specific support for collation in scans, but this
        // is a convenient place to force the whole query to fall back to Spark for now
        false
      case s: StructType if isVariantStruct(s) =>
        // Spark 4.0's PushVariantIntoScan rewrites a VariantType column into a struct of typed
        // fields plus per-field VariantMetadata, expecting the scan to honor Parquet variant
        // shredding semantics. Comet's native scan does not, so fall back to Spark.
        fallbackReasons +=
          s"Unsupported $name of type VariantType (shredded; not supported by native scan)"
        false
      case s: StructType if s.fields.isEmpty =>
        false
      case StructType(fields) if duplicateFieldIds(fields) =>
        // Under field id matching Spark resolves each requested field to the one Parquet field
        // carrying its id and raises when more than one answers. Comet reads such a struct
        // positionally instead, so hand the read back to Spark and let it report the ambiguity.
        fallbackReasons += s"Unsupported ${name}: struct with duplicate Parquet field ids"
        false
      case _ =>
        super.isTypeSupported(dt, name, fallbackReasons)
    }
  }

  /** True when the session resolves Parquet fields by id and `fields` repeat one. */
  private def duplicateFieldIds(fields: Array[StructField]): Boolean =
    readFieldId(SQLConf.get) && DataTypeSupport.hasDuplicateFieldIds(fields)
}

object CometScanRule extends Logging {

  /**
   * Whether any node in `plan` evaluates `input_file_name`, `input_file_block_start` or
   * `input_file_block_length`. These read `InputFileBlockHolder`, a thread-local that the reader
   * producing the rows (`FileScanRDD`, the V2 file readers, `HadoopRDD`, `NewHadoopRDD`,
   * connector readers such as Iceberg's) sets as it moves from file to file, so they only return
   * each row's values when Spark evaluates them as that reader produces the row.
   */
  def readsInputFileBlock(plan: SparkPlan): Boolean =
    plan.exists(node =>
      node.expressions.exists(_.exists {
        case _: InputFileName | _: InputFileBlockStart | _: InputFileBlockLength => true
        case _ => false
      }))

  /**
   * True when a custom line separator overlaps itself -- some proper prefix of the separator is
   * also a suffix of one of its prefixes, so a partial match can restart (e.g. "aab", or "aba").
   * Spark splits custom separators with Hadoop's LineReader.readCustomLine, which backtracks only
   * one byte on a mismatch instead of following that overlap, so for such a separator it can
   * split differently from the native reader's exact substring scan. Uses the KMP prefix
   * function: any nonzero entry means the separator overlaps itself.
   */
  private[rules] def separatorSelfOverlaps(sep: Array[Byte]): Boolean = {
    val f = new Array[Int](sep.length)
    var k = 0
    var overlaps = false
    var i = 1
    while (i < sep.length) {
      while (k > 0 && sep(i) != sep(k)) {
        k = f(k - 1)
      }
      if (sep(i) == sep(k)) {
        k += 1
      }
      f(i) = k
      if (k > 0) {
        overlaps = true
      }
      i += 1
    }
    overlaps
  }

  // Memo of `NativeBase.isObjectStoreSchemeSupported`, keyed by the probe URL rather than the
  // scheme: object_store's parser keys on (scheme, host-presence), so an authorityless URL would
  // otherwise poison the authority-bearing form of the same scheme.
  private val schemeSupportCache = new ConcurrentHashMap[String, JBoolean]()

  /**
   * True when Comet's native Parquet scan can read this URI's scheme: object_store recognizes it
   * (asked of the native layer, the source of truth) OR it is an opt-in S3-compliant alias. If
   * native can't be consulted (library not loaded), assume supported -- the gate is only an
   * early-fallback optimization and such a build can't run the native scan anyway.
   */
  // private[comet] (not [rules]) so contrib scan extensions can apply the same gate.
  private[comet] def isNativelyReadableScheme(
      uri: URI,
      s3CompliantSchemes: Set[String]): Boolean = {
    val scheme = uri.getScheme
    if (scheme == null) return true
    val lower = scheme.toLowerCase(Locale.ROOT)
    if (s3CompliantSchemes.contains(lower)) return true
    // Probe a scheme(+fixed dummy host) URL, never the caller's authority/path: the fixed host
    // keeps the two host-presence answers apart, and dropping the real path avoids a spurious
    // `false` from chars object_store rejects in a `Path` (e.g. Iceberg's `p=%0A`).
    val probe =
      if (uri.getRawAuthority != null) s"$lower://comet-probe-host/" else s"$lower:///"
    schemeSupportCache
      .computeIfAbsent(probe, p => JBoolean.valueOf(probeObjectStore(p)))
      .booleanValue()
  }

  /**
   * A scan root path with the classification the V1 scheme gates share, computed once so the
   * gates cannot disagree about which schemes each of them exempts.
   */
  private[rules] case class RootPathInfo(
      uri: URI,
      scheme: Option[String],
      isLibhdfs: Boolean,
      isAlias: Boolean)

  private[rules] def classifyRootPaths(
      uris: Seq[URI],
      libhdfsSchemes: Set[String],
      s3CompliantSchemes: Set[String]): Seq[RootPathInfo] =
    uris.map { uri =>
      val scheme = NativeConfig.lowerScheme(uri)
      RootPathInfo(
        uri,
        scheme,
        isLibhdfs = scheme.exists(libhdfsSchemes.contains),
        isAlias = scheme.exists(s3CompliantSchemes.contains))
    }

  /**
   * True when a local file has a Hadoop checksum file (`.<name>.crc`) next to it. Hadoop's local
   * filesystem verifies the data against that file on every read, which the native reader does
   * not. Only local paths are checked; other filesystems are not asked, because creating one is
   * costly. If the filesystem cannot be asked, assume a checksum file exists.
   */
  private[rules] def hasLocalChecksumFile(hadoopConf: Configuration, uri: URI): Boolean = {
    val isLocal = Option(uri.getScheme).forall(_.equalsIgnoreCase("file"))
    isLocal && scala.util
      .Try {
        val path = new org.apache.hadoop.fs.Path(uri)
        path.getFileSystem(hadoopConf) match {
          case fs: org.apache.hadoop.fs.ChecksumFileSystem =>
            fs.getRawFileSystem.exists(fs.getChecksumFile(path))
          case _ => false
        }
      }
      .getOrElse(true)
  }

  /**
   * Why a native scan of `rootUris` must fall back because of the filesystem scheme or path, or
   * None. A custom Hadoop FileSystem (e.g. registered via spark.hadoop.fs.<scheme>.impl) would
   * surface at execution time as `Generic URL error: Unable to recognise URL "..."`, so those are
   * declined and Spark's reader, which goes through the Hadoop FS API, handles the scan. Whether
   * object_store recognizes a scheme is answered by the native layer itself
   * (`NativeBase.isObjectStoreSchemeSupported`) rather than a hardcoded list, so the planner
   * can't drift from object_store's actual support. Shared by the Parquet V1 and Text V2 gates;
   * `scanName` starts each reason.
   *
   * EXCEPT schemes native routes through libhdfs (`hdfs` by default). A scheme the reader options
   * add to that list is declined; see NativeConfig.resolveScanLibhdfsSchemes.
   * `sessionLibhdfsSchemes` is the session's libhdfs list, and `hadoopConf` is the session's conf
   * with the scan's reader options.
   */
  private[rules] def rootPathFallbackReason(
      scanName: String,
      rootUris: Seq[URI],
      sessionLibhdfsSchemes: Set[String],
      hadoopConf: Configuration,
      isBucketedScan: Boolean): Option[String] = {
    val libhdfs = NativeConfig.resolveScanLibhdfsSchemes(sessionLibhdfsSchemes, hadoopConf)
    val libhdfsSchemes = libhdfs.libhdfs
    // Opt-in S3-compliant alias schemes (e.g. `blob`) from `fs.comet.s3Compliant.schemes`. Read
    // from the Hadoop config, like the libhdfs list above, so `core-site.xml` is honored. The
    // native object_store gate no longer claims aliases, so admit them here where the Hadoop
    // config is available.
    val s3CompliantSchemes = NativeConfig.resolveS3CompliantSchemes(hadoopConf)

    // Classify each root path once; see RootPathInfo.
    val roots = classifyRootPaths(rootUris, libhdfsSchemes, s3CompliantSchemes)

    val scanOnlyLibhdfsSchemes = roots.flatMap(_.scheme).filter(libhdfs.scanOnly.contains).toSet
    if (scanOnlyLibhdfsSchemes.nonEmpty) {
      return Some(
        s"$scanName does not support filesystem scheme(s) " +
          s"${scanOnlyLibhdfsSchemes.toSeq.sorted.mkString(", ")} listed in " +
          s"$COMET_LIBHDFS_SCHEMES_KEY only through reader options")
    }
    val unsupportedFsSchemes = roots.iterator.flatMap { root =>
      root.scheme.filter(_ =>
        !root.isLibhdfs && !isNativelyReadableScheme(root.uri, s3CompliantSchemes))
    }.toSet
    if (unsupportedFsSchemes.nonEmpty) {
      return Some(s"Unsupported filesystem schemes: ${unsupportedFsSchemes.mkString(", ")}")
    }
    // An early check on the root paths, with both scheme lists from the Hadoop conf as native
    // reads them (not libhdfsSchemes above). The serde checks the listed files.
    val multiStoreReason = CometScanUtils.multiStoreFallbackReason(
      scanName,
      roots.map(_.uri),
      s3CompliantSchemes,
      NativeConfig.resolveLibhdfsSchemes(hadoopConf),
      isBucketedScan)
    if (multiStoreReason.nonEmpty) {
      return multiStoreReason
    }
    // A scheme object_store recognizes can still carry a path it rejects (e.g. a directory whose
    // name contains a newline -> `%0A` in the URI), which native execution would hard-fail on.
    // Only object_store-native schemes are probed: aliases (normalized to s3:// natively) and
    // libhdfs schemes route elsewhere. Root paths only -- a rejected character deeper in the tree
    // still fails at execution.
    roots
      .find(root =>
        root.scheme.isDefined && !root.isLibhdfs && !root.isAlias &&
          !objectStoreAcceptsPath(root.uri))
      .map(root =>
        s"$scanName cannot open path '${root.uri}': object_store " +
          "rejects it (e.g. an unsupported character in the path)")
  }

  /**
   * Ask the native object_store parser whether it can build `url`: both the scheme and, via
   * `Path::from_url_path`, the key. On any native error (e.g. the library isn't loaded), assume
   * yes -- these gates are only early-fallback optimizations, and such a build can't run the
   * native scan anyway.
   *
   * Callers pass either a synthetic scheme-only probe (cached, see [[isNativelyReadableScheme]])
   * or a real path (uncached), because `Path::from_url_path` rejects characters object_store
   * forbids in a key, e.g. a directory name containing a newline (`%0A` in the URI).
   */
  private def probeObjectStore(url: String): Boolean =
    try NativeBase.isObjectStoreSchemeSupported(url)
    catch { case _: Throwable => true }

  /** [[probeObjectStore]] against a URI's real path, not just its scheme. Uncached. */
  // private[comet] (not [rules]) so contrib scan extensions can apply the same gate.
  private[comet] def objectStoreAcceptsPath(uri: URI): Boolean =
    probeObjectStore(uri.toString)

  /**
   * Schemes Comet's native Iceberg scan can open, loaded from the native storage factory over JNI
   * so this gate cannot drift from `storage_factory_for`. Lazy so that constructing the rule does
   * not touch the native library before `isCometLoaded` has been consulted. Opt-in aliases from
   * `fs.comet.s3Compliant.schemes` are additive (see `isIcebergReadableScheme`); the write path
   * loads its own set (`CometIcebergNativeWrite.SupportedStorageSchemes`).
   */
  private lazy val icebergReadableSchemes: Set[String] = IcebergStorageSchemes.read

  /**
   * True when the Iceberg scan gate admits `scheme`, written exactly as recorded. Native opens a
   * location by its raw scheme, and OpenDAL's S3 backend checks it against a `scheme://bucket/`
   * prefix whose scheme comes from `Url::parse` and so is lowercase: `S3://` is not `s3://`, and
   * `BLOB://` is not an opted-in `blob`. The alias set is lowercase
   * (`NativeConfig.parseSchemeSet`), so an alias is admitted only when the location writes it in
   * lowercase. The Parquet gate stays case-insensitive because it rewrites alias URLs to `s3://`
   * before anything opens them.
   */
  private def isAdmittedIcebergScheme(scheme: String, s3CompliantSchemes: Set[String]): Boolean =
    icebergReadableSchemes.contains(scheme) || s3CompliantSchemes.contains(scheme)

  /**
   * "Supported schemes: ..." suffix shared by the Iceberg scheme-fallback messages. Lists the
   * built-in Iceberg-readable allowlist plus the opt-in S3-compliant aliases.
   */
  private[rules] def icebergSupportedSchemesMessage(s3CompliantSchemes: Set[String]): String = {
    val schemes = (icebergReadableSchemes ++ s3CompliantSchemes).toSeq.sorted.mkString(", ")
    s"Supported schemes: $schemes"
  }

  /**
   * Scheme gate for the Iceberg scan path: admit schemes iceberg-rust's storage factory can build
   * (`icebergReadableSchemes`) or opt-in S3-compliant aliases (`fs.comet.s3Compliant.schemes`),
   * plus schemeless local paths (which route to its LocalFs backend).
   */
  private[rules] def isIcebergReadableScheme(
      uri: URI,
      s3CompliantSchemes: Set[String]): Boolean = {
    val scheme = uri.getScheme
    if (scheme == null) return true
    isAdmittedIcebergScheme(scheme, s3CompliantSchemes)
  }

  /**
   * True when iceberg-rust can actually open a data/delete file location whose scheme is already
   * known Iceberg-readable, not just recognize that scheme. iceberg-rust opens files by their raw
   * recorded location, and every backend except LocalFs derives the bucket from the URL host and
   * does NOT promote it from the key. So a hostless `s3`/`s3a`/`gs`/`oss` location fails with a
   * missing-bucket error and is not openable. `file` and schemeless paths route to LocalFs and
   * need no host.
   *
   * The one exception is an opt-in S3-compliant alias, which the native reader opens by promoting
   * the bucket from the first path segment (`s3_blob_fs_support.rs`), so a hostless
   * `blob:///bucket/key.parquet` IS openable when it carries a promotable bucket segment.
   */
  private[rules] def hasOpenableAuthority(uri: URI, s3CompliantSchemes: Set[String]): Boolean = {
    val scheme = NativeConfig.lowerScheme(uri)
    scheme.isEmpty || scheme.contains("file") || uri.getRawAuthority != null ||
    // Hostless: only an opt-in alias is openable, by promoting the bucket from the first path
    // segment natively. Other schemes still need a host.
    (scheme.exists(s3CompliantSchemes.contains) &&
      NativeConfig.bucketForUri(uri, s3CompliantSchemes).isDefined)
  }

  /**
   * Single-pass validation of Iceberg FileScanTasks.
   *
   * Consolidates file format, filesystem scheme, per-location openability (host presence),
   * data-bucket collection, residual transform, and delete file checks into one iteration for
   * better performance with large tables.
   */
  def validateIcebergFileScanTasks(
      tasks: java.util.List[_],
      s3CompliantSchemes: Set[String]): IcebergTaskValidationResult = {
    val contentScanTaskClass =
      IcebergReflection.loadClass(IcebergReflection.ClassNames.CONTENT_SCAN_TASK)
    val contentFileClass =
      IcebergReflection.loadClass(IcebergReflection.ClassNames.CONTENT_FILE)
    val fileScanTaskClass =
      IcebergReflection.loadClass(IcebergReflection.ClassNames.FILE_SCAN_TASK)
    val unboundPredicateClass =
      IcebergReflection.loadClass(IcebergReflection.ClassNames.UNBOUND_PREDICATE)
    val deleteFileClass =
      IcebergReflection.loadClass(IcebergReflection.ClassNames.DELETE_FILE)

    // Resolve all method lookups outside the loop
    val fileMethod = IcebergReflection.getMethod(contentScanTaskClass, "file")
    val formatMethod = IcebergReflection.getMethod(contentFileClass, "format")
    val pathMethod = IcebergReflection.getMethod(contentFileClass, "path")
    val residualMethod = IcebergReflection.getMethod(contentScanTaskClass, "residual")
    val deletesMethod = IcebergReflection.getMethod(fileScanTaskClass, "deletes")
    val specMethod = IcebergReflection.getMethod(fileScanTaskClass, "spec")
    val termMethod = IcebergReflection.getMethod(unboundPredicateClass, "term")

    var allParquet = true
    val unsupportedSchemes = mutable.Set[String]()
    var nonIdentityTransform: Option[String] = None
    // Many tasks share a partition spec, and a delete file can apply to many data files, so each
    // distinct instance is inspected once.
    def identitySet(): java.util.Set[Any] =
      java.util.Collections.newSetFromMap(new java.util.IdentityHashMap[Any, java.lang.Boolean]())
    val specs = identitySet()
    val seenDeleteFiles = identitySet()
    val deleteFiles = new java.util.ArrayList[Any]()
    // Buckets the native FileIO must read (data + delete files), for the single-config check in
    // CometScanRule; only S3-family locations contribute (see NativeConfig.bucketForUri).
    val dataFileBuckets = mutable.Set[String]()
    // Schemes of the data/delete files the native FileIO opens, for the storage-family check in
    // CometScanRule; a schemeless path is local, as iceberg-rust's `scheme_of` reads it.
    val fileSchemes = mutable.Set[String]()
    // HDFS authorities and directories of the data/delete files, for the HDFS checks in
    // CometScanRule.
    val hdfsAuthorities = mutable.Set[String]()
    val hdfsDirectories = mutable.Set[String]()
    val abfsAuthorities = mutable.Set[String]()
    // First data/delete location with a readable scheme but no URL host (see
    // hasOpenableAuthority); non-empty => decline. One example suffices for the message.
    var hostlessLocation: Option[String] = None

    // Classify one data/delete file location; see `icebergReadableSchemes` for why that allowlist
    // is narrower than the Parquet native gate. Runs per data and delete file, so the scheme and
    // the bucket are each derived once and threaded down.
    def inspectLocation(rawPath: String): Unit = {
      val uri =
        try new URI(rawPath)
        catch { case _: java.net.URISyntaxException => return }
      // A schemeless local path routes to iceberg-rust's LocalFs and needs no host.
      val scheme = uri.getScheme
      if (scheme == null) {
        fileSchemes += "file"
        return
      }
      if (!isAdmittedIcebergScheme(scheme, s3CompliantSchemes)) {
        unsupportedSchemes += scheme
      } else if (!hasOpenableAuthority(uri, s3CompliantSchemes)) {
        if (hostlessLocation.isEmpty) hostlessLocation = Some(rawPath)
      } else {
        fileSchemes += scheme
        if (NativeConfig.isAbfs(uri)) {
          abfsAuthorities += uri.getRawAuthority
        } else if (scheme == "hdfs") {
          hdfsAuthorities += uri.getRawAuthority
          val slash = rawPath.lastIndexOf('/')
          if (slash > 0) hdfsDirectories += rawPath.substring(0, slash)
        } else {
          // bucketForUri yields None for non-S3-family URIs, so no scheme re-check is needed.
          NativeConfig.bucketForUri(uri, s3CompliantSchemes).foreach(dataFileBuckets += _)
        }
      }
    }

    tasks.asScala.foreach { task =>
      val dataFile = fileMethod.invoke(task)

      // File format check
      val fileFormat = formatMethod.invoke(dataFile).toString
      if (fileFormat != IcebergReflection.FileFormats.PARQUET) {
        allParquet = false
      }

      inspectLocation(pathMethod.invoke(dataFile).toString)

      // Residual transform check (short-circuit if already found unsupported)
      if (nonIdentityTransform.isEmpty && fileScanTaskClass.isInstance(task)) {
        try {
          val residual = residualMethod.invoke(task)
          if (unboundPredicateClass.isInstance(residual)) {
            val term = termMethod.invoke(residual)
            // A term with no transform() is a simple reference, which is fine.
            IcebergReflection.findMethod(term.getClass, "transform").foreach { transformMethod =>
              val transformStr = transformMethod.invoke(term).toString
              if (transformStr != IcebergReflection.Transforms.IDENTITY) {
                nonIdentityTransform = Some(transformStr)
              }
            }
          }
        } catch {
          case _: Exception => // Skip tasks where we can't get residual
        }
      }

      // Collect delete files and check their schemes
      if (fileScanTaskClass.isInstance(task)) {
        // Unlike the checks around it, a failure here propagates: the spec decides which columns
        // every task schema needs, and a schema that misses one fails the native scan.
        Option(specMethod.invoke(task)).foreach(specs.add)
        try {
          val deletes = deletesMethod.invoke(task).asInstanceOf[java.util.List[_]]
          deletes.asScala.foreach { deleteFile =>
            if (seenDeleteFiles.add(deleteFile)) {
              deleteFiles.add(deleteFile)
              IcebergReflection.extractFileLocation(contentFileClass, deleteFile).foreach {
                deletePath => inspectLocation(deletePath)
              }
            }
          }
        } catch {
          case _: Exception => // ignore errors accessing delete files
        }
      }
    }

    // The columns every native task schema holds beyond the projection: partition sources and
    // equality-delete keys (see IcebergReflection.nativeTaskSchemas).
    val requiredFieldIds =
      specs.asScala.flatMap(IcebergReflection.partitionFieldSourceIds).toSet ++
        deleteFiles.asScala.flatMap { deleteFile =>
          IcebergReflection
            .getEqualityFieldIds(deleteFileClass, deleteFile)
            .asScala
            .map(_.asInstanceOf[java.lang.Integer].intValue())
        }

    IcebergTaskValidationResult(
      allParquet,
      unsupportedSchemes.toSet,
      nonIdentityTransform,
      deleteFiles,
      dataFileBuckets.toSet,
      fileSchemes.toSet,
      hdfsAuthorities.toSet,
      hdfsDirectories.toSet,
      hostlessLocation,
      requiredFieldIds,
      abfsAuthorities.toSet)
  }

  /**
   * Why a scan with these ABFS locations cannot use the one authentication resolved for the
   * metadata location, or None. A password in any userinfo declines: Hadoop reads `c:pw` as the
   * container but iceberg-rust reads `c`, so they would read different containers. The message
   * never carries the userinfo.
   */
  private[rules] def abfsAuthorityReason(
      metadataUri: URI,
      dataAuthorities: Set[String]): Option[String] = {
    val metadataAuthority =
      if (NativeConfig.isAbfs(metadataUri)) Option(metadataUri.getRawAuthority) else None
    def hasPassword(authority: String): Boolean = {
      val at = authority.lastIndexOf('@')
      at > 0 && {
        val userInfo = authority.substring(0, at)
        userInfo.contains(':') || userInfo.contains('@')
      }
    }
    if ((metadataAuthority.toSet ++ dataAuthorities).exists(hasPassword)) {
      Some(
        "Iceberg scan has an ABFS location whose user info carries a password; Comet's native " +
          "Iceberg reader and Hadoop would read different containers")
    } else {
      metadataAuthority.flatMap { expected =>
        val foreign = dataAuthorities - expected
        if (foreign.isEmpty) {
          None
        } else {
          Some(
            "Iceberg scan reads ABFS data/delete files from " +
              s"${foreign.toSeq.sorted.map(a => s"'$a'").mkString(", ")} while the table " +
              s"metadata is on '$expected'; Comet's native Iceberg reader uses one ADLS " +
              "authentication per scan")
        }
      }
    }
  }

  /**
   * The native storage backend a data/delete file scheme routes to (`storage_factory_for` in
   * iceberg_common.rs): `s3` and `s3a` share one, a schemeless path is local, and every other
   * scheme, an S3-compliant alias included, is its own.
   */
  private[rules] def storageFamily(scheme: String): String = scheme match {
    case null | "file" => "file"
    case "s3" | "s3a" => "s3"
    case other => other
  }
}

/**
 * Result of single-pass validation over Iceberg FileScanTasks.
 */
case class IcebergTaskValidationResult(
    allParquet: Boolean,
    unsupportedSchemes: Set[String],
    nonIdentityTransform: Option[String],
    deleteFiles: java.util.List[_],
    dataFileBuckets: Set[String],
    fileSchemes: Set[String],
    hdfsAuthorities: Set[String],
    hdfsDirectories: Set[String],
    hostlessLocation: Option[String],
    requiredFieldIds: Set[Int],
    abfsAuthorities: Set[String] = Set.empty)
