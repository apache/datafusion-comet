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

import java.math.BigDecimal
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.util.{Base64, UUID}

import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import org.json4s.JsonDSL._
import org.json4s.jackson.JsonMethods._

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.hadoop.hdfs.client.HdfsClientConfigKeys
import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.comet.{CometBatchScanExec, CometNativeExec, IcebergPartitionPlanData, PartitionPlanData}
import org.apache.spark.sql.comet.shims.ShimDataSourceRDDPartition
import org.apache.spark.sql.execution.datasources.v2.{BatchScanExec, DataSourceRDD, DataSourceRDDPartition}
import org.apache.spark.sql.types._

import com.google.protobuf.ByteString

import org.apache.comet.{CometConf, ConfigEntry}
import org.apache.comet.DataTypeSupport.isComplexType
import org.apache.comet.iceberg.{CometIcebergNativeScanMetadata, IcebergReflection}
import org.apache.comet.objectstore.{AbfsAuthResolver, NativeConfig}
import org.apache.comet.serde.{CometOperatorSerde, OperatorOuterClass}
import org.apache.comet.serde.OperatorOuterClass.{Operator, SparkStructField}
import org.apache.comet.serde.QueryPlanSerde.serializeDataType

object CometIcebergNativeScan extends CometOperatorSerde[CometBatchScanExec] with Logging {

  override def enabledConfig: Option[ConfigEntry[Boolean]] = None

  /**
   * Constants specific to Iceberg expression conversion (not in shared IcebergReflection).
   */
  private object Constants {
    // Iceberg expression operation names
    object Operations {
      val IS_NULL = "IS_NULL"
      val IS_NOT_NULL = "IS_NOT_NULL"
      val NOT_NULL = "NOT_NULL"
      val EQ = "EQ"
      val NOT_EQ = "NOT_EQ"
      val LT = "LT"
      val LT_EQ = "LT_EQ"
      val GT = "GT"
      val GT_EQ = "GT_EQ"
      val IN = "IN"
    }

    // Iceberg expression class name suffixes
    object ExpressionTypes {
      val UNBOUND_PREDICATE = "UnboundPredicate"
      val AND = "And"
      val OR = "Or"
      val NOT = "Not"
      // The only UnboundTerm shape this serde converts. The others, UnboundTransform and (on
      // Iceberg versions that have it) UnboundExtract, are declined; see referencedColumn.
      val NAMED_REFERENCE = "NamedReference"
    }
  }

  /** Iceberg binary comparison operation names mapped to their IcebergPredicate operator. */
  private val binaryOps: Map[String, OperatorOuterClass.IcebergPredicateOperator] = Map(
    Constants.Operations.EQ -> OperatorOuterClass.IcebergPredicateOperator.Eq,
    Constants.Operations.NOT_EQ -> OperatorOuterClass.IcebergPredicateOperator.NotEq,
    Constants.Operations.LT -> OperatorOuterClass.IcebergPredicateOperator.LessThan,
    Constants.Operations.LT_EQ -> OperatorOuterClass.IcebergPredicateOperator.LessThanOrEq,
    Constants.Operations.GT -> OperatorOuterClass.IcebergPredicateOperator.GreaterThan,
    Constants.Operations.GT_EQ -> OperatorOuterClass.IcebergPredicateOperator.GreaterThanOrEq)

  // Iceberg reserved field IDs for metadata columns.
  // These must match iceberg-rust's constants in crates/iceberg/src/metadata_columns.rs:
  //   RESERVED_FIELD_ID_FILE      = i32::MAX - 1  (2147483646)
  //   RESERVED_FIELD_ID_POS       = i32::MAX - 2  (2147483645)
  //   RESERVED_FIELD_ID_SPEC_ID   = i32::MAX - 4  (2147483643)
  //   RESERVED_FIELD_ID_PARTITION = i32::MAX - 5  (2147483642)
  // Scala's Int.MaxValue == 2^31 - 1 == Rust's i32::MAX.
  val MetadataFieldIds: Map[String, Int] =
    Map(
      "_file" -> (Int.MaxValue - 1),
      "_pos" -> (Int.MaxValue - 2),
      "_spec_id" -> (Int.MaxValue - 4),
      "_partition" -> (Int.MaxValue - 5))

  /**
   * Wraps an Iceberg partition value (a typed primitive) in a PartitionValue. The value encoding
   * is shared with predicate literals via [[icebergLiteralToProto]].
   */
  private def partitionValueToProto(
      fieldId: Int,
      fieldTypeStr: String,
      value: Any): OperatorOuterClass.PartitionValue =
    OperatorOuterClass.PartitionValue
      .newBuilder()
      .setFieldId(fieldId)
      .setLiteral(icebergLiteralToProto(fieldTypeStr, value))
      .build()

  /**
   * Converts an Iceberg primitive value to a typed IcebergLiteral, keyed on the Iceberg type
   * name. Protobuf is less verbose than JSON; timestamps/dates/decimals are serialized as their
   * integer or byte encodings rather than strings. Shared by partition values and predicate
   * literals.
   */
  private def icebergLiteralToProto(
      fieldTypeStr: String,
      value: Any): OperatorOuterClass.IcebergLiteral = {
    val builder = OperatorOuterClass.IcebergLiteral.newBuilder()

    if (value == null) {
      builder.setIsNull(true)
    } else {
      fieldTypeStr match {
        case t if t.startsWith("timestamp") =>
          val micros = value match {
            case l: java.lang.Long => l.longValue()
            case i: java.lang.Integer => i.longValue()
            case _ => value.toString.toLong
          }
          if (t.contains("tz")) {
            builder.setTimestampTzVal(micros)
          } else {
            builder.setTimestampVal(micros)
          }

        case "date" =>
          val days = value.asInstanceOf[java.lang.Integer].intValue()
          builder.setDateVal(days)

        case d if d.startsWith("decimal(") =>
          val bigDecimal = value match {
            case bd: BigDecimal => bd
            case _ => new BigDecimal(value.toString)
          }
          builder.setDecimalVal(
            OperatorOuterClass.IcebergDecimal
              .newBuilder()
              .setUnscaled(ByteString.copyFrom(bigDecimal.unscaledValue().toByteArray))
              .setPrecision(bigDecimal.precision())
              .setScale(bigDecimal.scale())
              .build())

        case "string" =>
          builder.setStringVal(value.toString)

        case "int" =>
          val intVal = value match {
            case i: java.lang.Integer => i.intValue()
            case l: java.lang.Long => l.intValue()
            case _ => value.toString.toInt
          }
          builder.setIntVal(intVal)

        case "long" =>
          val longVal = value match {
            case l: java.lang.Long => l.longValue()
            case i: java.lang.Integer => i.longValue()
            case _ => value.toString.toLong
          }
          builder.setLongVal(longVal)

        case "float" =>
          val floatVal = value match {
            case f: java.lang.Float => f.floatValue()
            case d: java.lang.Double => d.floatValue()
            case _ => value.toString.toFloat
          }
          builder.setFloatVal(floatVal)

        case "double" =>
          val doubleVal = value match {
            case d: java.lang.Double => d.doubleValue()
            case f: java.lang.Float => f.doubleValue()
            case _ => value.toString.toDouble
          }
          builder.setDoubleVal(doubleVal)

        case "boolean" =>
          val boolVal = value match {
            case b: java.lang.Boolean => b.booleanValue()
            case _ => value.toString.toBoolean
          }
          builder.setBoolVal(boolVal)

        case "uuid" =>
          // UUID as bytes (16 bytes) or string
          val uuidBytes = value match {
            case uuid: UUID =>
              val bb = ByteBuffer.wrap(new Array[Byte](16))
              bb.putLong(uuid.getMostSignificantBits)
              bb.putLong(uuid.getLeastSignificantBits)
              bb.array()
            case _ =>
              // Parse UUID string and convert to bytes
              val uuid = UUID.fromString(value.toString)
              val bb = ByteBuffer.wrap(new Array[Byte](16))
              bb.putLong(uuid.getMostSignificantBits)
              bb.putLong(uuid.getLeastSignificantBits)
              bb.array()
          }
          builder.setUuidVal(ByteString.copyFrom(uuidBytes))

        case t if t.startsWith("fixed[") || t.startsWith("binary") =>
          val bytes = value match {
            case bytes: Array[Byte] => bytes
            case _ => value.toString.getBytes("UTF-8")
          }
          if (t.startsWith("fixed")) {
            builder.setFixedVal(ByteString.copyFrom(bytes))
          } else {
            builder.setBinaryVal(ByteString.copyFrom(bytes))
          }

        // Fallback: infer type from Java type ?
        case _ =>
          value match {
            case s: String => builder.setStringVal(s)
            case i: java.lang.Integer => builder.setIntVal(i.intValue())
            case l: java.lang.Long => builder.setLongVal(l.longValue())
            case d: java.lang.Double => builder.setDoubleVal(d.doubleValue())
            case f: java.lang.Float => builder.setFloatVal(f.floatValue())
            case b: java.lang.Boolean => builder.setBoolVal(b.booleanValue())
            case other => builder.setStringVal(other.toString)
          }
      }
    }

    builder.build()
  }

  /**
   * An encrypted ContentFile's plaintext StandardKeyMetadata blob as a protobuf ByteString, or
   * None for an unencrypted file (keyMetadata() returns null). `method` is the cached
   * ContentFile.keyMetadata() accessor. A reflection failure here is intentionally not caught: by
   * serde time the plan is already committed to the native scan, so there is no fallback, and
   * silently dropping the key of an encrypted file would fail obscurely in the native reader.
   */
  private def keyMetadataBytes(
      method: java.lang.reflect.Method,
      contentFile: Any): Option[com.google.protobuf.ByteString] =
    method.invoke(contentFile) match {
      case buf: java.nio.ByteBuffer if buf.remaining() > 0 =>
        Some(com.google.protobuf.ByteString.copyFrom(buf.duplicate()))
      case _ => None
    }

  /**
   * A DeleteFile accessor added by Iceberg's deletion-vector support, or None when there is no
   * value to forward.
   *
   * None covers the two benign cases: the method is absent, on an Iceberg version predating
   * deletion vectors where no vector can be missed, or it returns null, which is how a delete
   * file that is not a deletion vector answers. An invocation failure is deliberately left to
   * propagate, like `keyMetadataBytes` above -- dropping a vector's coordinates would apply none
   * of its deletes and silently return the deleted rows.
   */
  private def deletionVectorField(
      clazz: Class[_],
      methodName: String,
      deleteFile: Any): Option[AnyRef] =
    IcebergReflection.findMethod(clazz, methodName).flatMap(m => Option(m.invoke(deleteFile)))

  /**
   * Reads equality-delete field IDs for the native serde path. The accessor is required on every
   * supported Iceberg DeleteFile API, so a missing method or invocation failure must propagate. A
   * null return is distinct: Iceberg uses it for files without equality keys.
   */
  private def requiredEqualityFieldIds(
      deleteFileClass: Class[_],
      deleteFile: Any): java.util.List[Integer] = {
    val method = IcebergReflection.getMethod(deleteFileClass, "equalityFieldIds")
    val ids = method.invoke(deleteFile).asInstanceOf[java.util.List[Integer]]
    if (ids == null) new java.util.ArrayList[Integer]() else ids
  }

  /**
   * Extracts delete files from an Iceberg FileScanTask as a list (for deduplication).
   *
   * Delete-file size is not serialized; the native scan stats each file for it (see
   * IcebergScanExec::fill_delete_file_sizes). The manifest size cannot be trusted as a substitute
   * (apache/iceberg#12554).
   */
  private def extractDeleteFilesList(
      task: Any,
      contentFileClass: Class[_],
      fileScanTaskClass: Class[_],
      deleteFileClass: Class[_]): Seq[(String, OperatorOuterClass.IcebergDeleteFile)] = {
    try {
      // keyMetadata() is declared on ContentFile; present across all supported Iceberg versions.
      val keyMetadataMethod = IcebergReflection.getMethod(contentFileClass, "keyMetadata")

      val deletes = IcebergReflection.getDeleteFilesFromTask(task, fileScanTaskClass)

      deletes.asScala
        .map(serializeDeleteFile(_, contentFileClass, deleteFileClass, keyMetadataMethod))
        .toSeq
    } catch {
      case e: Exception =>
        val msg =
          "Iceberg reflection failure: Failed to extract deletes from FileScanTask: " +
            s"${e.getMessage}"
        logError(msg)
        throw new RuntimeException(msg, e)
    }
  }

  /**
   * Serializes a single Iceberg DeleteFile to protobuf. Returns the file's path apart from the
   * message, which leaves `file_path_idx` unset: the index depends on which partition holds the
   * file, and is set when the partition's message is built (see IcebergPartitionPlanData).
   *
   * Required delete metadata must never fall back to guessed values after native execution has
   * been selected. Missing accessors and invocation failures therefore propagate.
   */
  private[operator] def serializeDeleteFile(
      deleteFile: Any,
      contentFileClass: Class[_],
      deleteFileClass: Class[_],
      keyMetadataMethod: java.lang.reflect.Method)
      : (String, OperatorOuterClass.IcebergDeleteFile) = {
    val deletePath = IcebergReflection
      .extractFileLocation(contentFileClass, deleteFile)
      .getOrElse(
        throw new RuntimeException(
          "Neither location() nor path() is declared on this Iceberg version's " +
            "ContentFile -- cannot extract delete file path from FileScanTask"))

    val deleteBuilder = OperatorOuterClass.IcebergDeleteFile.newBuilder()

    val contentMethod = IcebergReflection.getMethod(deleteFileClass, "content")
    val contentType = contentMethod.invoke(deleteFile).toString
    deleteBuilder.setContentType(contentType)

    // "PARQUET", or "PUFFIN" for a V3 deletion vector. iceberg-rust selects its
    // deletion-vector reader on this, and a wrong value reads a Puffin blob as Parquet, so an
    // undeterminable format is fatal: by serde time there is no fallback left.
    val fileFormat = IcebergReflection
      .getFileFormat(contentFileClass, deleteFile)
      .getOrElse(
        throw new RuntimeException(
          "ContentFile.format() is not declared on this Iceberg version -- cannot tell a " +
            "deletion vector from a Parquet delete file"))
    deleteBuilder.setFileFormat(fileFormat)

    val specIdMethod = IcebergReflection.getMethod(deleteFileClass, "specId")
    deleteBuilder.setPartitionSpecId(specIdMethod.invoke(deleteFile).asInstanceOf[Int])

    val equalityFieldIds = requiredEqualityFieldIds(deleteFileClass, deleteFile)
    val isEqualityDelete = contentType == IcebergReflection.ContentTypes.EQUALITY_DELETES
    if (isEqualityDelete && equalityFieldIds.isEmpty) {
      throw new IllegalStateException(
        s"Iceberg equality delete file '$deletePath' has no equality field IDs")
    }
    deleteBuilder.addAllEqualityIds(equalityFieldIds)

    // Gated on the format, not on the accessors returning a value: Iceberg also sets
    // referencedDataFile on file-scoped Parquet position deletes, where iceberg-rust ignores
    // it. Forwarding it there would serialize a data-file path per delete file that nothing
    // reads, and would invite keying deletion-vector detection on the field instead of on
    // fileFormat, which is the only discriminator.
    if (fileFormat.equalsIgnoreCase(IcebergReflection.FileFormats.PUFFIN)) {
      deletionVectorField(deleteFileClass, "referencedDataFile", deleteFile)
        .foreach(p => deleteBuilder.setReferencedDataFile(p.asInstanceOf[String]))
      deletionVectorField(deleteFileClass, "contentOffset", deleteFile)
        .foreach(o => deleteBuilder.setContentOffset(o.asInstanceOf[java.lang.Long]))
      deletionVectorField(deleteFileClass, "contentSizeInBytes", deleteFile)
        .foreach(s => deleteBuilder.setContentSizeInBytes(s.asInstanceOf[java.lang.Long]))
    }

    // recordCount is declared on ContentFile, so it is present on every supported Iceberg
    // version and a lookup failure is a real defect rather than an old-version absence.
    // iceberg-rust rejects a deletion vector without it, since it checks the count against
    // the cardinality it decodes from the blob.
    deleteBuilder.setRecordCount(
      IcebergReflection
        .getMethod(contentFileClass, "recordCount")
        .invoke(deleteFile)
        .asInstanceOf[java.lang.Long])

    // Encrypted delete files carry a plaintext StandardKeyMetadata blob; forward it verbatim.
    // Unencrypted delete files leave the field unset.
    keyMetadataBytes(keyMetadataMethod, deleteFile).foreach(deleteBuilder.setKeyMetadata)

    (deletePath, deleteBuilder.build())
  }

  /**
   * Serializes partition spec and data from an Iceberg FileScanTask.
   *
   * Extracts partition specification (field definitions and transforms) and partition data
   * (actual values) from the task. This information is used by the native execution engine to
   * build a constants_map for identity-transformed partition columns and to handle
   * partition-level filtering.
   */
  private def serializePartitionData(
      task: Any,
      contentScanTaskClass: Class[_],
      fileScanTaskClass: Class[_],
      taskBuilder: OperatorOuterClass.IcebergFileScanTask.Builder,
      commonBuilder: OperatorOuterClass.IcebergScanCommon.Builder,
      partitionSpecToPoolIndex: mutable.HashMap[String, Int],
      partitionPools: OperatorOuterClass.IcebergScanCommon.Builder,
      partitionDataToPoolIndex: mutable.HashMap[String, Int]): Unit = {
    try {
      val specMethod = IcebergReflection.getMethod(fileScanTaskClass, "spec")
      val spec = specMethod.invoke(task)

      if (spec != null) {
        // Get the partition type/schema from the spec. Needed regardless of whether this task
        // ends up value-less below.
        // Get the partition type and the spec's partition fields (index-aligned) up front so the
        // live-field set below can drive every serialized artifact from a single filter.
        val partitionType =
          IcebergReflection.getMethod(spec.getClass, "partitionType").invoke(spec)
        val fields = IcebergReflection
          .getMethod(partitionType.getClass, "fields")
          .invoke(partitionType)
          .asInstanceOf[java.util.List[_]]
        val specFields = IcebergReflection
          .getMethod(spec.getClass, "fields")
          .invoke(spec)
          .asInstanceOf[java.util.List[_]]

        def getFieldType(field: Any): String =
          IcebergReflection.getMethod(field.getClass, "type").invoke(field).toString

        // Single source of truth for which partition fields survive into the serialized task. A
        // field whose source column was dropped has an unknown result type: iceberg-rust cannot
        // deserialize it, resolves every remaining field's source against the task schema (void
        // fields included, via Transform::Void::result_type), and rejects a spec whose field count
        // differs from the partition values. Deriving fieldsJson, the spec fields, and the values
        // from this one list keeps all three index-aligned structurally rather than by convention.
        val liveFields = fields.asScala.zipWithIndex.flatMap { case (typeField, idx) =>
          val fieldType = getFieldType(typeField)
          if (fieldType == IcebergReflection.TypeNames.UNKNOWN) None
          else Some((idx, typeField, specFields.get(idx), fieldType))
        }.toList

        val fieldsJson = liveFields.map { case (_, typeField, _, fieldType) =>
          val fieldId = IcebergReflection
            .getMethod(typeField.getClass, "fieldId")
            .invoke(typeField)
            .asInstanceOf[Int]
          val fieldName = IcebergReflection
            .getMethod(typeField.getClass, "name")
            .invoke(typeField)
            .asInstanceOf[String]
          val required = !IcebergReflection
            .getMethod(typeField.getClass, "isOptional")
            .invoke(typeField)
            .asInstanceOf[Boolean]
          ("id" -> fieldId) ~
            ("name" -> fieldName) ~
            ("required" -> required) ~
            ("type" -> fieldType)
        }

        // Serializes the spec (live fields only) and its index-aligned partition-type-pool entry,
        // then points the task at that pool index. An all-dropped spec yields an empty-fields spec
        // here, so this is the sole spec emitter. See parse_file_scan_tasks_from_common in
        // planner.rs: native correlates the spec and type pools by index to recover, per spec, the
        // spec_id used to merge partition types across historical specs (newest spec_id first).
        def serializeRealSpec(): Unit = {
          try {
            val specId =
              IcebergReflection.getMethod(spec.getClass, "specId").invoke(spec).asInstanceOf[Int]
            val liveSpecFields = liveFields.map { case (_, _, specField, _) =>
              val sourceId = IcebergReflection
                .getMethod(specField.getClass, "sourceId")
                .invoke(specField)
                .asInstanceOf[Int]
              val fieldId = IcebergReflection
                .getMethod(specField.getClass, "fieldId")
                .invoke(specField)
                .asInstanceOf[Int]
              val name = IcebergReflection
                .getMethod(specField.getClass, "name")
                .invoke(specField)
                .asInstanceOf[String]
              val transform = IcebergReflection.Transforms.forNative(
                IcebergReflection
                  .getMethod(specField.getClass, "transform")
                  .invoke(specField)
                  .toString)
              ("source-id" -> sourceId) ~
                ("field-id" -> fieldId) ~
                ("name" -> name) ~
                ("transform" -> transform)
            }

            val specJson = compact(render(("spec-id" -> specId) ~ ("fields" -> liveSpecFields)))
            val specIdx = partitionSpecToPoolIndex.getOrElseUpdate(
              specJson, {
                val idx = partitionSpecToPoolIndex.size
                commonBuilder.addPartitionSpecPool(specJson)
                // Pure StructType format iceberg-rust's deserializer accepts:
                // {"type":"struct","fields":[...]}. Built from the same live fields, so the type
                // pool stays index-aligned with the spec pool.
                val partitionTypeJson = compact(
                  render(("type" -> "struct") ~
                    ("fields" -> fieldsJson)))
                commonBuilder.addPartitionTypePool(partitionTypeJson)
                idx
              })
            val _ = taskBuilder.setPartitionSpecIdx(specIdx)
          } catch {
            case e: Exception =>
              logWarning(s"Failed to serialize partition spec to JSON: ${e.getMessage}")
          }
        }

        // Get partition data from the task (via file().partition())
        val partitionMethod = IcebergReflection.getMethod(contentScanTaskClass, "partition")
        val partitionData = partitionMethod.invoke(task)

        if (partitionData != null) {
          // Serialize partition data to protobuf for native execution.
          // The native execution engine uses partition_data protobuf messages to
          // build a constants_map, which provides partition values to identity-
          // transformed partition columns. Non-identity transforms (bucket, truncate,
          // days, etc.) read values from data files.
          //
          // IMPORTANT: Use partition field IDs (not source field IDs) to match
          // the schema.

          // liveFields already excludes dropped-source (unknown-type) fields; map each surviving
          // field's partition value by its index in the partition struct.
          val getValueMethod = IcebergReflection
            .getMethod(partitionData.getClass, "get", classOf[Int], classOf[Class[_]])
          val partitionValues: Seq[OperatorOuterClass.PartitionValue] =
            liveFields.map { case (idx, typeField, _, fieldType) =>
              val fieldId = IcebergReflection
                .getMethod(typeField.getClass, "fieldId")
                .invoke(typeField)
                .asInstanceOf[Int]
              val value =
                getValueMethod.invoke(partitionData, Integer.valueOf(idx), classOf[Object])
              partitionValueToProto(fieldId, fieldType, value)
            }

          // Emit the spec from the same live fields, keeping spec and values consistent through
          // partition evolution: an all-dropped spec yields empty fields and empty values (native
          // accepts this, matching Spark's null _partition), and a mixed spec never carries a
          // dropped-source field whose id native could not resolve.
          serializeRealSpec()

          // Always send partition data (empty when there are no values) so native never sees a
          // spec without data. Native uses it to build the identity-transform constants_map and,
          // together with the spec above, the _partition column.
          val partitionDataProto = OperatorOuterClass.PartitionData
            .newBuilder()
            .addAllValues(partitionValues.asJava)
            .build()

          // Deduplicate by protobuf bytes (use Base64 string as key)
          val partitionDataBytes = partitionDataProto.toByteArray
          val partitionDataKey = Base64.getEncoder.encodeToString(partitionDataBytes)

          val partitionDataIdx = partitionDataToPoolIndex.getOrElseUpdate(
            partitionDataKey, {
              val idx = partitionDataToPoolIndex.size
              partitionPools.addPartitionDataPool(partitionDataProto)
              idx
            })
          val _ = taskBuilder.setPartitionDataIdx(partitionDataIdx)
        } else {
          // Defensive: ContentScanTask.partition() returns an empty struct (never null) for
          // unpartitioned tables in practice. If it is ever null we cannot compute values, so
          // just register the file's real spec (preserving the pre-refactor behaviour) to keep
          // _spec_id correct.
          serializeRealSpec()
        }
      }
    } catch {
      case e: Exception =>
        val msg =
          "Iceberg reflection failure: Failed to extract partition data from FileScanTask: " +
            s"${e.getMessage}"
        logError(msg, e)
        throw new RuntimeException(msg, e)
    }
  }

  /**
   * Transforms Hadoop S3A configuration keys to Iceberg FileIO property keys.
   *
   * Iceberg-rust's FileIO expects Iceberg-format keys (e.g., s3.access-key-id), not Hadoop keys
   * (e.g., fs.s3a.access.key). This function converts Hadoop keys extracted from Spark's
   * configuration to the format expected by iceberg-rust. The key mapping itself lives in
   * `NativeConfig.s3aSuffixToIcebergGlobalKey`, shared with the vendor-key translation.
   *
   * @param targetBucket
   *   the bucket whose Hadoop per-bucket `fs.s3a.bucket.<b>.*` settings are promoted to global
   *   `s3.*`. Required with no default: the pinned iceberg-rust S3 parser reads ONLY global
   *   `s3.*` (never `s3.bucket.*`), so the caller must decide, and a `= None` default would
   *   silently restore the old lossy behavior for a future caller that forgets to pass it. Both
   *   call sites pass the DATA bucket, which Iceberg allows to differ from the metadata bucket.
   *   TODO: drop the promotion once iceberg-rust is unpinned to a release whose S3 parser reads
   *   `s3.bucket.*`.
   */
  def hadoopToIcebergS3Properties(
      hadoopProps: Map[String, String],
      targetBucket: Option[String]): Map[String, String] = {
    val targetPrefix = targetBucket.map(bucket => s"fs.s3a.bucket.$bucket.")
    val global = Map.newBuilder[String, String]
    // Promoted target-bucket keys must win over their global namesakes, so they are collected
    // separately and merged last. Prefix-matched (not split) so dotted bucket names survive.
    val promoted = Map.newBuilder[String, String]

    hadoopProps.foreach { case (key, value) =>
      // Per-bucket keys for OTHER buckets fall through every branch and are dropped: the pinned
      // parser would ignore an `s3.bucket.*` emission anyway.
      targetPrefix match {
        case Some(prefix) if key.startsWith(prefix) =>
          NativeConfig.s3aSuffixToIcebergGlobalKey
            .get(key.stripPrefix(prefix))
            .foreach(promoted += _ -> value)
        case _ if key.startsWith("fs.s3a.") =>
          NativeConfig.s3aSuffixToIcebergGlobalKey
            .get(key.stripPrefix("fs.s3a."))
            .foreach(global += _ -> value)
        // Keys already in Iceberg format pass through.
        case _ if key.startsWith("s3.") => global += key -> value
        case _ => // not an object-store key
      }
    }

    global.result() ++ promoted.result()
  }

  /**
   * Renames the Hadoop ABFS authentication resolved for `uri` to iceberg-rust's `adls.*`
   * properties, or returns why native cannot use it. The account is the first label of the host,
   * so OneLake and sovereign-cloud hosts work. Mechanisms that run Java code per request (MSI,
   * workload identity, custom providers) have no iceberg-rust equivalent and decline.
   */
  private[comet] def abfsToIcebergAdlsProperties(
      uri: java.net.URI,
      outcome: AbfsAuthResolver.Outcome): Either[String, Map[String, String]] = {
    import AbfsAuthResolver.{Keys, Providers}
    val host = Option(uri.getHost).getOrElse("")
    val account = host.takeWhile(_ != '.')
    val accountProps: Map[String, String] =
      if (account.nonEmpty) Map("adls.account-name" -> account) else Map.empty
    def unsupported(what: String): Either[String, Map[String, String]] =
      scala.util.Left(s"Native Iceberg scan cannot use the ABFS authentication $what for $host")
    outcome match {
      case AbfsAuthResolver.Unconfigured => scala.util.Right(accountProps)
      case AbfsAuthResolver.Resolved("SharedKey", _, values) =>
        values
          .get(Keys.ACCOUNT_KEY)
          .map(key =>
            scala.util.Right(accountProps + ("adls.account-key" -> key)): Either[
              String,
              Map[String, String]])
          .getOrElse(unsupported("(SharedKey without an account key)"))
      case AbfsAuthResolver.Resolved("SAS", _, values) =>
        values
          .get(Keys.SAS_FIXED_TOKEN)
          .map(token =>
            scala.util.Right(accountProps + ("adls.sas-token" -> token)): Either[
              String,
              Map[String, String]])
          .getOrElse(unsupported("(SAS without a fixed token)"))
      case AbfsAuthResolver.Resolved("OAuth", Some(Providers.CLIENT_CREDS), values) =>
        (
          values.get(Keys.CLIENT_ID),
          values.get(Keys.CLIENT_SECRET),
          values.get(Keys.CLIENT_ENDPOINT).flatMap(oauthEndpointParts)) match {
          case (Some(id), Some(secret), Some((tenant, authorityHost))) =>
            scala.util.Right(
              accountProps ++ Map(
                "adls.client-id" -> id,
                "adls.client-secret" -> secret,
                "adls.tenant-id" -> tenant,
                "adls.authority-host" -> authorityHost))
          case (_, _, None) => unsupported("(OAuth client endpoint without a tenant)")
          case _ => unsupported("(OAuth client credentials are incomplete)")
        }
      case AbfsAuthResolver.Resolved(authType, provider, _) =>
        unsupported(s"(auth type $authType${provider.map(" with provider " + _).getOrElse("")})")
      case AbfsAuthResolver.Declined(authType, provider, _) =>
        unsupported(s"(auth type $authType${provider.map(" with provider " + _).getOrElse("")})")
      case AbfsAuthResolver.Failed(_, message) =>
        scala.util.Left(s"Hadoop ABFS authentication failed on the driver for $host: $message")
    }
  }

  /**
   * Tenant id and authority host of an OAuth token endpoint, by the same rule as the native
   * Parquet path's `oauth_endpoint_parts` (`azure.rs`): the tenant is the segment before the last
   * `oauth2`, and segments before it stay in the authority host.
   */
  private[comet] def oauthEndpointParts(endpoint: String): Option[(String, String)] = {
    val uri = scala.util.Try(new java.net.URI(endpoint.trim)).toOption
    uri.flatMap { u =>
      for {
        scheme <- Option(u.getScheme).map(_.toLowerCase(java.util.Locale.ROOT))
        if scheme == "http" || scheme == "https"
        host <- Option(u.getHost).map(_.toLowerCase(java.util.Locale.ROOT))
        if host.nonEmpty
        segments = Option(u.getRawPath).filter(_.nonEmpty).getOrElse("/").split("/", -1).drop(1)
        tenantAt = Some(segments.lastIndexOf("oauth2")).filter(_ > 0).map(_ - 1).getOrElse(0)
        tenant <- segments.lift(tenantAt).filter(_.nonEmpty)
      } yield {
        val defaultPort = if (scheme == "https") 443 else 80
        val port = if (u.getPort == -1 || u.getPort == defaultPort) "" else s":${u.getPort}"
        val origin = s"$scheme://$host$port"
        (tenant, (origin +: segments.take(tenantAt).toSeq).mkString("/"))
      }
    }
  }

  /** The `adls.*` keys iceberg-rust's `azdls_config_parse` reads, spelled exactly. */
  private val icebergRustAdlsKeys: Set[String] = Set(
    "adls.account-name",
    "adls.account-key",
    "adls.sas-token",
    "adls.tenant-id",
    "adls.client-id",
    "adls.client-secret",
    "adls.authority-host")

  /**
   * Why the FileIO properties cannot be honoured, or None. `ADLSFileIO` reads credentials under
   * its own keys (`adls.sas-token.<account>`, `adls.connection-string.<account>`,
   * `adls.auth.shared-key.account.*`), which iceberg-rust ignores, so a claimed scan would run
   * under the executor's ambient identity. Key names only, never values.
   */
  private[comet] def untranslatedAdlsKeysReason(
      fileIOProperties: Map[String, String]): Option[String] = {
    val untranslated = fileIOProperties.keys
      .filter(key => key.startsWith("adls.") && !icebergRustAdlsKeys.contains(key))
      .toSeq
      .sorted
    if (untranslated.isEmpty) {
      None
    } else {
      Some("Iceberg FileIO carries ADLS properties that Comet's native Iceberg reader does not " +
        s"read (${untranslated.mkString(", ")}); only HadoopFileIO ABFS settings are translated")
    }
  }

  /**
   * The client settings iceberg-rust's HDFS backend reads from its configuration and the JVM
   * client reads too (hdfs-native 0.14, `common/config.rs`). The client otherwise reads only the
   * executors' `$HADOOP_CONF_DIR`, so a value the session sets would never reach it. Not
   * forwarded: the per-nameservice `dfs.client.failover.*.<ns>` keys, which the client would look
   * up under a nameservice name of opendal's own, and `dfs.data.transfer.protection`, on which
   * the client negotiates SASL whenever it is set where the JVM client does so only on a secure
   * cluster, which falls back.
   */
  private[comet] val forwardedHdfsClientKeys: Seq[String] = Seq(
    "dfs.client.use.datanode.hostname",
    "dfs.client.socket-timeout",
    "dfs.client.failover.max.attempts",
    "dfs.client.failover.sleep.base.millis",
    "dfs.client.failover.sleep.max.millis")

  /**
   * The HDFS properties a scan of `authorities` needs from the Hadoop configuration, for
   * iceberg-rust's HDFS backend: nameservice declarations, and the client settings of
   * [[forwardedHdfsClientKeys]] that the session set (a value from Hadoop's own `*-default.xml`
   * is not a setting, and forwarded would override the executors' XML), as `hadoop.<key>`.
   *
   * The backend dials an authority with a port as written, but resolves a portless one
   * (`hdfs://ns1/...`) only through a nameservice declared in the FileIO properties, never
   * through `$HADOOP_CONF_DIR`. A nameservice the Hadoop configuration declares in full, with
   * `dfs.ha.namenodes.<ns>` and a `host:port` `dfs.namenode.rpc-address.<ns>.<id>` for each
   * NameNode, becomes `hdfs.name-node.<ns>` with its NameNodes in declaration order. An authority
   * the configuration knows nothing of is a single NameNode on Hadoop's default port, as
   * `DFSUtilClient.getNNAddress` dials it for the JVM client. A name in `dfs.nameservices`
   * without NameNodes, or with one that has no port, is left out, and
   * [[undeclaredHdfsNameservice]] then declines the scan.
   */
  def hadoopToIcebergHdfsProperties(
      hadoopConf: Configuration,
      authorities: Set[String]): Map[String, String] = {
    val clientSettings = if (authorities.isEmpty) {
      Map.empty[String, String]
    } else {
      forwardedHdfsClientKeys.flatMap { key =>
        val sources = Option(hadoopConf.getPropertySources(key)).getOrElse(Array.empty[String])
        val set = sources.nonEmpty && !sources.exists(_.endsWith("-default.xml"))
        if (set) Option(hadoopConf.getTrimmed(key)).map(s"hadoop.$key" -> _) else None
      }.toMap
    }
    val logicalNames = hadoopConf.getTrimmedStringCollection("dfs.nameservices").asScala.toSet
    val declarations = hdfsNameservices(authorities).flatMap { ns =>
      val nameNodes = hadoopConf
        .getTrimmedStrings(s"dfs.ha.namenodes.$ns")
        .map(id => hadoopConf.getTrimmed(s"dfs.namenode.rpc-address.$ns.$id"))
      if (nameNodes.nonEmpty) {
        if (nameNodes.forall(hasPort)) Some(s"hdfs.name-node.$ns" -> nameNodes.mkString(","))
        else None
      } else if (logicalNames.contains(ns)) {
        None
      } else {
        Some(
          s"hdfs.name-node.$ns" -> s"$ns:${HdfsClientConfigKeys.DFS_NAMENODE_RPC_PORT_DEFAULT}")
      }
    }.toMap
    declarations ++ clientSettings
  }

  /**
   * The first portless HDFS authority among `authorities` that `properties` declares neither with
   * iceberg-rust's `hdfs.name-node.<ns>` nor with Hadoop's `dfs.ha.namenodes.<ns>`.
   */
  def undeclaredHdfsNameservice(
      authorities: Set[String],
      properties: Map[String, String]): Option[String] =
    hdfsNameservices(authorities).find { ns =>
      !properties.contains(s"hdfs.name-node.$ns") &&
      !properties.contains(s"hadoop.dfs.ha.namenodes.$ns")
    }

  private def hdfsNameservices(authorities: Set[String]): Seq[String] =
    authorities.filterNot(hasPort).toSeq.sorted

  /**
   * Listings taken for the encryption-zone check, by filesystem URI, table UUID and parent
   * directory: when each was taken, and the encrypted flag of every child, by name. A data
   * directory cannot become a zone root once it holds files, and a table dropped and created
   * again at the same path, inside a new zone or not, has a new UUID, so a listing is reused
   * until it is older than `spark.sql.metadataCacheTTLSeconds`, or than
   * [[DefaultEncryptionZoneListingAgeSeconds]] when that is unset. Every child is kept, not only
   * the directories one scan reads, so a later scan of other partitions of the table lists
   * nothing; what is kept is bounded to [[MaxKeptEncryptionZoneEntries]] children in all, the
   * least recently used parents leaving first. Accessed under the map's own lock: a read moves
   * the parent to the front.
   */
  private val listedParents =
    new java.util.LinkedHashMap[(String, String, String), (Long, Map[String, Boolean])](
      64,
      0.75f,
      true)
  private var keptEntryCount = 0

  private def keptListing(key: (String, String, String)): Option[(Long, Map[String, Boolean])] =
    listedParents.synchronized(Option(listedParents.get(key)))

  private def keepListing(
      key: (String, String, String),
      listing: (Long, Map[String, Boolean]),
      maxKeptEntries: Int): Unit = listedParents.synchronized {
    Option(listedParents.put(key, listing)).foreach(old => keptEntryCount -= old._2.size)
    keptEntryCount += listing._2.size
    val eldestFirst = listedParents.entrySet().iterator()
    while (keptEntryCount > maxKeptEntries && eldestFirst.hasNext) {
      keptEntryCount -= eldestFirst.next().getValue._2.size
      eldestFirst.remove()
    }
  }

  /** Children the kept listings hold, in all. */
  private[comet] def keptEncryptionZoneEntries: Int = listedParents.synchronized(keptEntryCount)

  /**
   * Directory entries one scan may list for the encryption-zone check before it is declined
   * instead. At HDFS's default page of 1000 entries (`dfs.ls.limit`) that is a thousand NameNode
   * round trips, and a directory holds at most about a million entries by default
   * (`dfs.namenode.fs-limits.max-directory-items`).
   */
  private[comet] val MaxEncryptionZoneEntriesPerScan = 1000000

  /** Children the kept listings may hold in all, on the order of 100 bytes each. */
  private[comet] val MaxKeptEncryptionZoneEntries = 1000000

  /** How long a listing is kept when `spark.sql.metadataCacheTTLSeconds` is unset. */
  private[comet] val DefaultEncryptionZoneListingAgeSeconds = 3600L

  /**
   * Why a scan of `directories`, HDFS directories of data and delete files, must not be claimed
   * on account of HDFS encryption zones, or None. iceberg-rust's HDFS client is built without KMS
   * support and rejects every file of a zone. The NameNode flags each path inside a zone as
   * encrypted, directories included, so one listing of a parent tells the flag of every data
   * directory under it: the partitions of a table cost one call, not one each. A listing is kept
   * per table (see [[listedParents]]), and a directory missing from a kept listing, a new
   * partition, lists its parent again. A cluster that cannot hold a zone at all, one whose
   * NameNode advertises no key provider (a client-cached call) and whose session configures none,
   * is not listed. A scan that would list more than `maxEntries` directory entries is declined
   * once that many are listed; the parents listed whole are kept, so a later scan continues from
   * them.
   */
  def hdfsEncryptionZoneFallback(
      hadoopConf: Configuration,
      directories: Set[String],
      tableUuid: Option[String] = None,
      ttlSeconds: Long = -1L,
      maxEntries: Int = MaxEncryptionZoneEntriesPerScan,
      maxKeptEntries: Int = MaxKeptEncryptionZoneEntries,
      nowMillis: Long = System.currentTimeMillis()): Option[String] = {
    val configuredProvider =
      Seq("hadoop.security.key.provider.path", "dfs.encryption.key.provider.uri")
        .exists(key => hadoopConf.getTrimmed(key, "").nonEmpty)
    val maxAgeMillis =
      (if (ttlSeconds > 0) ttlSeconds else DefaultEncryptionZoneListingAgeSeconds) * 1000
    def fresh(listedAt: Long): Boolean = nowMillis - listedAt < maxAgeMillis
    // A directory at the root of the filesystem has no parent and is listed itself.
    val byParent = directories.toSeq.sorted.map(new Path(_)).groupBy { dir =>
      Option(dir.getParent).getOrElse(dir)
    }
    var entries = 0
    def budgetReason(parent: Path): String =
      s"Iceberg scan reads HDFS directories under '$parent' and beyond, which the check for " +
        s"encryption zones did not reach within its budget of $maxEntries directory entries; " +
        "a later scan continues from the listings kept"
    byParent.toSeq
      .sortBy(_._1.toString)
      .iterator
      .map { case (parent, dirs) =>
        try {
          val fs = parent.getFileSystem(hadoopConf)
          val key = (fs.getUri.toString, tableUuid.getOrElse(""), parent.toString)
          // Children are kept by name: every directory here is a child of `parent`.
          val kept = keptListing(key).collect {
            case (listedAt, flags)
                if fresh(listedAt) && dirs.forall(dir => flags.contains(dir.getName)) =>
              flags
          }
          def encryptedReason(flags: Map[String, Boolean]): Option[String] =
            dirs.find(dir => flags.getOrElse(dir.getName, false)).map { dir =>
              s"Iceberg scan reads HDFS directory '$dir', which is in an encryption zone; " +
                "Comet's native Iceberg reader cannot decrypt HDFS encryption zones"
            }
          kept match {
            case Some(flags) => encryptedReason(flags)
            case None =>
              val canHoldZones = configuredProvider ||
                Option(fs.getServerDefaults(parent).getKeyProviderUri).exists(_.trim.nonEmpty)
              if (!canHoldZones) {
                None
              } else if (entries >= maxEntries) {
                Some(budgetReason(parent))
              } else {
                // Paged on HDFS, so a parent beyond the budget costs the budget, no more.
                val listing = fs.listStatusIterator(parent)
                val listed = Map.newBuilder[String, Boolean]
                while (entries < maxEntries && listing.hasNext) {
                  val status = listing.next()
                  listed += status.getPath.getName -> status.isEncrypted
                  entries += 1
                }
                if (listing.hasNext) {
                  Some(budgetReason(parent))
                } else {
                  val children = listed.result()
                  val missing = dirs
                    .filterNot(dir => children.contains(dir.getName))
                    .map(dir => dir.getName -> fs.getFileStatus(dir).isEncrypted)
                  val flags = children ++ missing
                  keepListing(key, (nowMillis, flags), maxKeptEntries)
                  encryptedReason(flags)
                }
              }
          }
        } catch {
          case NonFatal(e) =>
            logWarning(s"Could not tell whether HDFS directories under $parent are encrypted", e)
            Some(
              s"Iceberg scan reads HDFS directories under '$parent', whose status could not be " +
                s"read (${e.getClass.getSimpleName}: ${e.getMessage}); Comet's native Iceberg " +
                "reader cannot decrypt HDFS encryption zones, so the scan is not claimed")
        }
      }
      .collectFirst { case Some(reason) => reason }
  }

  private def hasPort(address: String): Boolean =
    address != null && {
      val colon = address.lastIndexOf(':')
      colon > address.lastIndexOf(']') && colon < address.length - 1 &&
      address.substring(colon + 1).forall(_.isDigit)
    }

  /** iceberg-rust's per-I/O-call timeout, set from `spark.comet.iceberg.ioTimeout`. */
  def ioTimeoutProperty(): (String, String) =
    "opendal.io-timeout-ms" -> CometConf.COMET_ICEBERG_IO_TIMEOUT.get().toString

  /**
   * Converts an Iceberg residual Expression into an IcebergPredicate for the native scan.
   *
   * Residuals come from Iceberg's ResidualEvaluator (partial evaluation of the scan filter
   * against each file's partition data). iceberg-rust prunes row groups and pages with the
   * predicate and also filters rows by it, so what this returns may be weaker than the residual
   * but never stronger. Iceberg keeps every predicate that can survive into a residual in the
   * scan's postScanFilters, so the filter above the scan re-applies whatever is not pushed, but
   * it cannot restore rows the scan dropped. Uses reflection because Iceberg's expression classes
   * are not on Spark's classpath at planning time; residuals are unbound predicates carrying a
   * NamedReference (column name) and a literal.
   *
   * Not pushing a residual therefore takes one of two forms, kept deliberately distinct:
   *
   *   - `None` is a decision. Every point that returns it has established that this serde does
   *     not model the node, term shape, operation, column or literal in front of it, so the
   *     predicate is left to the post-scan filter.
   *   - An exception means reflection over Iceberg's expression API did something unexpected, so
   *     no such decision was reached. It propagates instead of folding into `None`, which would
   *     make the two indistinguishable; see [[serializeResidual]].
   */
  def icebergExprToProto(
      icebergExpr: Any,
      output: Seq[Attribute],
      pageIndexUnsupportedColumns: Set[String]): Option[OperatorOuterClass.IcebergPredicate] =
    icebergExprToProto(
      icebergExpr,
      output.map(attr => attr.name -> attr).toMap,
      pageIndexUnsupportedColumns,
      underNot = false,
      parentIsAnd = false)

  /**
   * `underNot` is true beneath a NOT. The native side pushes that NOT down to the leaves, so a
   * leaf whose negation the native reader evaluates differently from Spark is declined.
   * `parentIsAnd` is true for the child of an AND, whose `attributes` already reflect the
   * `NOT_NULL` conjuncts of the whole chain.
   */
  private def icebergExprToProto(
      icebergExpr: Any,
      attributes: Map[String, Attribute],
      pageIndexUnsupportedColumns: Set[String],
      underNot: Boolean,
      parentIsAnd: Boolean): Option[OperatorOuterClass.IcebergPredicate] = {
    val exprClass = icebergExpr.getClass
    def call(method: String): Any =
      IcebergReflection.getMethod(exprClass, method).invoke(icebergExpr)
    def convertChild(
        child: Any,
        underNot: Boolean,
        childAttributes: Map[String, Attribute],
        parentIsAnd: Boolean) =
      icebergExprToProto(
        child,
        childAttributes,
        pageIndexUnsupportedColumns,
        underNot,
        parentIsAnd)

    if (exprClass.getName.endsWith(Constants.ExpressionTypes.UNBOUND_PREDICATE)) {
      val operation = call("op").toString

      referencedColumn(call("term")).flatMap { columnName =>
        // Iceberg names a nested reference by its dotted path ("struct.field"), which never matches
        // a top-level scan output attribute, so a residual on a nested field drops here. That miss
        // is also why the top-level-only pageIndexUnsupportedColumns gate below stays sound.
        attributes.get(columnName).flatMap { attribute =>
          import Constants.Operations._
          import OperatorOuterClass.IcebergPredicateOperator
          // iceberg-rust binds accessors only for primitive fields. Containers cannot be partition
          // columns, so exact partition selection cannot remove their null checks from the
          // post-scan filter. That filter also enforces predicates unsupported by the page index.
          if (pageIndexUnsupportedColumns.contains(columnName) ||
            isComplexType(attribute.dataType)) {
            None
          } else {
            operation match {
              case IS_NULL => Some(unaryPredicate(columnName, IcebergPredicateOperator.IsNull))
              case IS_NOT_NULL | NOT_NULL =>
                Some(unaryPredicate(columnName, IcebergPredicateOperator.NotNull))
              // Iceberg converts Spark's null-safe `id <=> 1` to `id = 1`, which Spark evaluates
              // to false for a NULL id and the native reader to NULL. Both reject the row, but
              // for `NOT (id <=> 1)` Spark keeps it while the native reader still drops it. A
              // NOT_NULL conjunct of an enclosing AND makes the column non-nullable here.
              case EQ if underNot && attribute.nullable => None
              // Spark sorts every NaN above all numbers. The native row filter sorts negative NaNs
              // below them, and iceberg-rust prunes row groups on min/max statistics that can
              // leave NaN out, or hold it as both when parquet-mr 1.9 or earlier starts a row
              // group with NaN. The pinned revision includes apache/iceberg-rust#3502, which fixes
              // the NaN-bound row-group pruning; page-index and row-filter semantics still need
              // checking before relaxing this exclusion (#7588).
              case LT | LT_EQ | GT | GT_EQ
                  if attribute.dataType == FloatType || attribute.dataType == DoubleType =>
                None
              case op if binaryOps.contains(op) =>
                binaryPredicate(exprClass, icebergExpr, columnName, attribute, binaryOps(op))
              case IN => setPredicate(exprClass, icebergExpr, columnName, attribute)
              // NOT_IN is inherently unprunable from column stats, so it is not pushed.
              case _ => None
            }
          }
        }
      }
    } else if (exprClass.getName.endsWith(Constants.ExpressionTypes.AND)) {
      // A row whose column is NULL fails a conjunct `NOT_NULL(column)`, so the whole AND is
      // false in Spark and the native reader alike. The other conjuncts can then treat the column
      // as non-nullable. Spark infers that conjunct for the columns a filter compares, so it keeps
      // `c = false`, which Spark rewrites to `NOT c`, pushable on a nullable boolean. The root of
      // an AND chain collects the `NOT_NULL` columns of the whole chain, which child ANDs reuse.
      val nonNullAttributes =
        if (parentIsAnd) {
          attributes
        } else {
          attributes ++ notNullColumns(icebergExpr).flatMap { name =>
            attributes.get(name).map(attribute => name -> attribute.withNullability(false))
          }
        }
      val left = convertChild(call("left"), underNot, nonNullAttributes, parentIsAnd = true)
      val right = convertChild(call("right"), underNot, nonNullAttributes, parentIsAnd = true)
      (left, right) match {
        // Push the residual only if it converts whole. Dropping a conjunct is safe in positive
        // position but strengthens the predicate under a NOT (De Morgan), which would wrongly
        // prune, and tracking polarity across arbitrary nesting is error prone. So an
        // unconvertible conjunct elides the whole residual; the post-scan CometFilter is exact.
        case (Some(l), Some(r)) => Some(logicalPredicate(isAnd = true, l, r))
        case _ => None
      }
    } else if (exprClass.getName.endsWith(Constants.ExpressionTypes.OR)) {
      val left = convertChild(call("left"), underNot, attributes, parentIsAnd = false)
      val right = convertChild(call("right"), underNot, attributes, parentIsAnd = false)
      // Dropping a disjunct would strengthen the predicate and wrongly prune, so require both.
      (left, right) match {
        case (Some(l), Some(r)) => Some(logicalPredicate(isAnd = false, l, r))
        case _ => None
      }
    } else if (exprClass.getName.endsWith(Constants.ExpressionTypes.NOT)) {
      convertChild(call("child"), underNot = true, attributes, parentIsAnd = false)
        .map(notPredicate)
    } else {
      // Anything else, such as Expressions.alwaysTrue or alwaysFalse, or a node type a future
      // Iceberg introduces, carries no pushdown this serde can express.
      None
    }
  }

  /**
   * The column a predicate term names, if the term is a bare column reference. UnboundTransform
   * (and UnboundExtract, on Iceberg versions that have it) answers ref() with its *source*
   * column, so reading the name off it would push `bucket(4, id) = 2` as `id = 2` and drop every
   * matching row whose id is not 2. CometScanRule declines a non-identity transform at planning
   * time, but only when the residual is a bare predicate rather than one under AND/OR/NOT, so the
   * term shape is checked here too rather than assumed.
   */
  private def referencedColumn(term: Any): Option[String] =
    if (term.getClass.getName.endsWith(Constants.ExpressionTypes.NAMED_REFERENCE)) {
      Some(IcebergReflection.getMethod(term.getClass, "name").invoke(term).asInstanceOf[String])
    } else {
      None
    }

  /**
   * `columns` plus those that a `NOT_NULL` conjunct of this AND chain checks by bare reference.
   */
  private def notNullColumns(icebergExpr: Any, columns: Set[String] = Set.empty): Set[String] = {
    import Constants.Operations._
    val exprClass = icebergExpr.getClass
    def call(method: String): Any =
      IcebergReflection.getMethod(exprClass, method).invoke(icebergExpr)
    if (exprClass.getName.endsWith(Constants.ExpressionTypes.AND)) {
      val left = notNullColumns(call("left"), columns)
      notNullColumns(call("right"), left)
    } else if (exprClass.getName.endsWith(Constants.ExpressionTypes.UNBOUND_PREDICATE)) {
      call("op").toString match {
        case IS_NOT_NULL | NOT_NULL => referencedColumn(call("term")).fold(columns)(columns + _)
        case _ => columns
      }
    } else {
      columns
    }
  }

  /**
   * Converts a FileScanTask's residual with [[icebergExprToProto]], failing the query if that
   * throws. The converter returns None only for a residual it deliberately leaves to the
   * post-scan filter, so a failure means this serde has misread Iceberg's expression API. Serde
   * runs after CometScanRule committed the scan to native execution, so there is no fallback to
   * take.
   */
  private[operator] def serializeResidual(
      residual: Any,
      output: Seq[Attribute],
      pageIndexUnsupportedColumns: Set[String]): Option[OperatorOuterClass.IcebergPredicate] =
    try {
      icebergExprToProto(residual, output, pageIndexUnsupportedColumns)
    } catch {
      case e: Exception =>
        val msg = "Iceberg reflection failure: Failed to convert residual expression " +
          s"'$residual' from FileScanTask: ${e.getMessage}"
        logError(msg)
        throw new RuntimeException(msg, e)
    }

  private def unaryPredicate(
      column: String,
      op: OperatorOuterClass.IcebergPredicateOperator): OperatorOuterClass.IcebergPredicate =
    OperatorOuterClass.IcebergPredicate
      .newBuilder()
      .setUnary(OperatorOuterClass.IcebergUnaryPredicate.newBuilder().setColumn(column).setOp(op))
      .build()

  private def binaryPredicate(
      exprClass: Class[_],
      icebergExpr: Any,
      column: String,
      attribute: Attribute,
      op: OperatorOuterClass.IcebergPredicateOperator)
      : Option[OperatorOuterClass.IcebergPredicate] = {
    val literal = IcebergReflection.getMethod(exprClass, "literal").invoke(icebergExpr)
    predicateLiteralToProto(attribute.dataType, icebergLiteralValue(literal)).map { lit =>
      OperatorOuterClass.IcebergPredicate
        .newBuilder()
        .setBinary(
          OperatorOuterClass.IcebergBinaryPredicate
            .newBuilder()
            .setColumn(column)
            .setOp(op)
            .setValue(lit))
        .build()
    }
  }

  private def setPredicate(
      exprClass: Class[_],
      icebergExpr: Any,
      column: String,
      attribute: Attribute): Option[OperatorOuterClass.IcebergPredicate] = {
    val literals =
      IcebergReflection
        .getMethod(exprClass, "literals")
        .invoke(icebergExpr)
        .asInstanceOf[java.util.List[_]]
    val protoLiterals =
      literals.asScala.map(l =>
        predicateLiteralToProto(attribute.dataType, icebergLiteralValue(l)))
    if (protoLiterals.isEmpty || protoLiterals.exists(_.isEmpty)) {
      None
    } else {
      val setBuilder = OperatorOuterClass.IcebergSetPredicate
        .newBuilder()
        .setColumn(column)
        .setOp(OperatorOuterClass.IcebergPredicateOperator.In)
      // Sort literals so an IN list that Iceberg happens to iterate in a different order per file
      // still deduplicates in the residual pool. Encode each key once (sortBy re-invokes its key
      // function per comparison).
      protoLiterals.flatten
        .map(lit => (Base64.getEncoder.encodeToString(lit.toByteArray), lit))
        .sortBy(_._1)
        .foreach { case (_, lit) => setBuilder.addValues(lit) }
      Some(OperatorOuterClass.IcebergPredicate.newBuilder().setSet(setBuilder).build())
    }
  }

  private def logicalPredicate(
      isAnd: Boolean,
      left: OperatorOuterClass.IcebergPredicate,
      right: OperatorOuterClass.IcebergPredicate): OperatorOuterClass.IcebergPredicate = {
    val logical = OperatorOuterClass.IcebergLogicalPredicate
      .newBuilder()
      .setLeft(left)
      .setRight(right)
    val builder = OperatorOuterClass.IcebergPredicate.newBuilder()
    if (isAnd) builder.setAnd(logical) else builder.setOr(logical)
    builder.build()
  }

  private def notPredicate(
      child: OperatorOuterClass.IcebergPredicate): OperatorOuterClass.IcebergPredicate =
    OperatorOuterClass.IcebergPredicate.newBuilder().setNot(child).build()

  /** Extracts the raw Java value from an Iceberg Literal via reflection. */
  private def icebergLiteralValue(icebergLiteral: Any): Any = {
    val literalClass = IcebergReflection.loadClass(IcebergReflection.ClassNames.LITERAL)
    IcebergReflection.getMethod(literalClass, "value").invoke(icebergLiteral)
  }

  /**
   * Builds a predicate literal from its Iceberg value and the column's Spark type. Returns None
   * for null (IS NULL is a separate op), for Spark types that cannot be mapped safely to an
   * IcebergLiteral, and for float literals the native reader compares differently from Spark.
   * Columns backed by Parquet FIXED_LEN_BYTE_ARRAY (decimal/uuid/fixed) or BYTE_ARRAY (binary)
   * are dropped earlier by the column gate in icebergExprToProto and never reach here.
   */
  private def predicateLiteralToProto(
      sparkType: DataType,
      value: Any): Option[OperatorOuterClass.IcebergLiteral] = {
    if (value == null) {
      return None
    }
    val builder = OperatorOuterClass.IcebergLiteral.newBuilder()
    sparkType match {
      case _: BooleanType => builder.setBoolVal(value.asInstanceOf[java.lang.Boolean])
      // Spark byte/short map to Iceberg int (32-bit); iceberg-rust has no narrower integer type, so
      // widening to int_val matches how it stores and prunes these columns.
      case _: ByteType | _: ShortType | _: IntegerType =>
        builder.setIntVal(value.asInstanceOf[java.lang.Number].intValue())
      case _: LongType => builder.setLongVal(value.asInstanceOf[java.lang.Number].longValue())
      // The native reader compares floats by bit pattern, so -0.0 does not equal 0.0 as it does
      // in Spark. Any other literal except NaN compares the same way in both. A FLOAT literal must
      // also narrow exactly, or the native reader would compare against a different value.
      case _: FloatType =>
        val number = value.asInstanceOf[java.lang.Number]
        val narrowed = number.floatValue()
        if (narrowed.isNaN || narrowed == 0.0f || narrowed.toDouble != number.doubleValue()) {
          return None
        }
        builder.setFloatVal(narrowed)
      case _: DoubleType =>
        val double = value.asInstanceOf[java.lang.Number].doubleValue()
        if (double.isNaN || double == 0.0) {
          return None
        }
        builder.setDoubleVal(double)
      case _: DateType => builder.setDateVal(value.asInstanceOf[java.lang.Number].intValue())
      case _: StringType => builder.setStringVal(value.toString)
      case _: TimestampType =>
        builder.setTimestampTzVal(value.asInstanceOf[java.lang.Number].longValue())
      case _: TimestampNTZType =>
        builder.setTimestampVal(value.asInstanceOf[java.lang.Number].longValue())
      case _ => return None
    }
    Some(builder.build())
  }

  /**
   * Converts a CometBatchScanExec to a minimal placeholder IcebergScan operator.
   *
   * Returns a placeholder operator with only metadata_location for matching during partition
   * injection. All other fields (catalog properties, required schema, pools, partition data) are
   * set by serializePartitions() at execution time after DPP resolves.
   */
  override def convert(
      scan: CometBatchScanExec,
      builder: Operator.Builder,
      childOp: Operator*): Option[OperatorOuterClass.Operator] = {

    val metadata = scan.nativeIcebergScanMetadata.getOrElse {
      throw new IllegalStateException(
        "Programming error: CometBatchScanExec.nativeIcebergScanMetadata is None. " +
          "Metadata should have been extracted in CometScanRule.")
    }

    val icebergScanBuilder = OperatorOuterClass.IcebergScan.newBuilder()
    val commonBuilder = OperatorOuterClass.IcebergScanCommon.newBuilder()

    // metadata_location and scan_hash_code are set here for PlanDataInjector's key (see the
    // scan_hash_code field comment in operator.proto). Everything else (catalog_properties,
    // required_schema, pools) is set by serializePartitions() at execution time, so setting it
    // here would be wasted work.
    commonBuilder.setMetadataLocation(metadata.metadataLocation)
    commonBuilder.setScanHashCode(scan.scan.hashCode())

    icebergScanBuilder.setCommon(commonBuilder.build())
    // partition field intentionally empty - will be populated at execution time

    builder.clearChildren()
    Some(builder.setIcebergScan(icebergScanBuilder).build())
  }

  /**
   * Serializes partitions from inputRDD at execution time.
   *
   * Called after doPrepare() has resolved DPP subqueries. Builds pools and per-partition data in
   * one pass from the DPP-filtered partitions.
   *
   * The result splits into a common block plus one block per Spark partition. Protobuf serializes
   * by value and shares nothing between repeated fields, so repeated values are interned into
   * pools and referenced by index. Pooling also keeps a message under protobuf's 2 GiB limit
   * (getSerializedSize returns int and wraps past it), which matters for anything that scales
   * with the number of tasks.
   *
   * Every task deserializes the common block, so it holds only what does not grow with the files:
   * schemas, partition specs and types, name mappings and projected field ids. Partition values,
   * residuals, delete files and their paths and sets are interned per partition, so each task
   * gets only the entries its own files use. Keeping them in the common block made each task's
   * plan as large as the whole scan's delete metadata.
   *
   * Delete files use two levels: a flat pool of unique files, plus a per-task list of indices
   * into it. One delete file applies to many data files under Iceberg's default partition delete
   * granularity, so each partition stores it once and references it many times, as Iceberg's own
   * DeleteFileIndex does. Across partitions, each delete file and residual is serialized once and
   * shared by reference (see IcebergPartitionPlanData), so a coalesced task carries it once and
   * the driver keeps one copy.
   *
   * @param scanExec
   *   The BatchScanExec whose inputRDD contains the DPP-filtered partitions
   * @param output
   *   The output attributes for the scan
   * @param metadata
   *   Pre-extracted Iceberg metadata from CometScanRule
   * @return
   *   Tuple of (commonBytes, perPartitionData) for native execution
   */
  def serializePartitions(
      scanExec: BatchScanExec,
      output: Seq[Attribute],
      metadata: CometIcebergNativeScanMetadata): (Array[Byte], Array[PartitionPlanData]) = {

    val commonBuilder = OperatorOuterClass.IcebergScanCommon.newBuilder()

    // Deduplication structures for the pools in the common block - map unique values to indices
    val partitionSpecToPoolIndex = mutable.HashMap[String, Int]()
    val nameMappingToPoolIndex = mutable.HashMap[String, Int]()

    // A delete file is often used by many partitions, so it is serialized once for the whole
    // scan, and every partition that uses it holds the same array and the same path string (see
    // IcebergPartitionPlanData). Keyed on the path and the whole message: V3 deletion vectors for
    // different data files share one Puffin file and differ only by content offset, so a path key
    // would collapse them and drop every vector but the first.
    val sharedDeleteFiles =
      mutable.HashMap[(String, OperatorOuterClass.IcebergDeleteFile), (String, Array[Byte])]()
    // Every deletion vector in a commit lives in one Puffin file, so one path string is shared by
    // as many delete files as there are data files.
    val sharedDeleteFilePaths = mutable.HashMap[String, String]()
    var sharedDeleteFileBytes = 0L
    // A residual is often the scan's whole filter, used by every partition, so it is shared the
    // same way.
    val sharedResiduals = mutable.HashMap[OperatorOuterClass.IcebergPredicate, Array[Byte]]()
    var sharedResidualBytes = 0L

    // The per-file pools of one partition, so a task never holds entries that only other
    // partitions use. Within a partition each entry is stored once.
    final class PartitionPools {
      val builder: OperatorOuterClass.IcebergScanCommon.Builder =
        OperatorOuterClass.IcebergScanCommon.newBuilder()
      val partitionData = mutable.HashMap[String, Int]()
      // The partition's delete files, in the order its delete-file sets index them. The sets are
      // lists of indices into them, so a delete file that applies to many data files (Iceberg's
      // default partition delete granularity) is stored once rather than once per FileScanTask.
      val deleteFiles = mutable.HashMap[(String, OperatorOuterClass.IcebergDeleteFile), Int]()
      val deleteFileBytes = mutable.ArrayBuffer[Array[Byte]]()
      val deleteFilePaths = mutable.ArrayBuffer[String]()
      val deleteFileSets = mutable.HashMap[Seq[Int], Int]()
      // The partition's residuals, in the order its tasks index them.
      val residuals = mutable.HashMap[OperatorOuterClass.IcebergPredicate, Int]()
      val residualBytes = mutable.ArrayBuffer[Array[Byte]]()

      def internDeleteFile(file: (String, OperatorOuterClass.IcebergDeleteFile)): Int =
        deleteFiles.getOrElseUpdate(
          file, {
            val (path, bytes) = sharedDeleteFiles.getOrElseUpdate(
              file, {
                val bytes = file._2.toByteArray
                sharedDeleteFileBytes += bytes.length
                (sharedDeleteFilePaths.getOrElseUpdate(file._1, file._1), bytes)
              })
            deleteFileBytes += bytes
            deleteFilePaths += path
            deleteFileBytes.size - 1
          })

      def internResidual(residual: OperatorOuterClass.IcebergPredicate): Int =
        residuals.getOrElseUpdate(
          residual, {
            residualBytes += sharedResiduals.getOrElseUpdate(
              residual, {
                val bytes = residual.toByteArray
                sharedResidualBytes += bytes.length
                bytes
              })
            residualBytes.size - 1
          })

      def build(scan: OperatorOuterClass.IcebergScan.Builder): IcebergPartitionPlanData = {
        if (partitionData.nonEmpty || deleteFileSets.nonEmpty) {
          scan.setCommon(builder)
        }
        new IcebergPartitionPlanData(
          scan.build().toByteArray,
          deleteFileBytes.toArray,
          deleteFilePaths.toArray,
          residualBytes.toArray)
      }
    }
    // Entries in the per-file pools, summed over partitions, for the log.
    var partitionDataEntries = 0
    var deleteFileEntries = 0
    var deleteFileSetEntries = 0
    var residualEntries = 0
    // Columns whose Iceberg type iceberg-rust cannot use for page-index pruning; residual
    // predicates over them are dropped (see icebergExprToProto). Computed once from the full table
    // schema so a filter column projected out of the scan output is still recognized.
    val pageIndexUnsupportedColumns =
      IcebergReflection.pageIndexUnsupportedColumns(metadata.tableSchema)

    // iceberg-rust reads every leaf of a projected column that the task schema holds. Reading with
    // the pruned task schema skips the nested fields Spark's schema pruning removed, which the
    // full schema would read and decode only to drop later. Every task reads with the same schema
    // (see IcebergReflection.nativeTaskSchemas), so its pool entry and the projected field ids are
    // the same for every task too.
    val taskSchema: AnyRef = metadata.taskSchema
      .getOrElse(
        throw new IllegalStateException(
          "No native Iceberg task schema. CometScanRule should have fallen back to Spark."))
      .asInstanceOf[AnyRef]
    val nameToFieldId = IcebergReflection.buildFieldIdMapping(taskSchema)
    val projectFieldIds = OperatorOuterClass.ProjectFieldIdList.newBuilder()
    output.foreach { attr =>
      projectFieldIds.addFieldIds(
        nameToFieldId
          .get(attr.name)
          .orElse(metadata.globalFieldIdMapping.get(attr.name))
          .orElse(CometIcebergNativeScan.MetadataFieldIds.get(attr.name))
          .getOrElse {
            throw new IllegalStateException(
              s"Column '${attr.name}' not found in task schema, global schema, " +
                "or metadata field IDs. This indicates a bug in CometScanRule " +
                "validation -- all output columns should be resolvable.")
          })
    }
    commonBuilder.addProjectFieldIdsPool(projectFieldIds.build())

    val perPartition = mutable.ArrayBuffer[IcebergPartitionPlanData]()

    var totalTasks = 0

    commonBuilder.setMetadataLocation(metadata.metadataLocation)
    commonBuilder.setDataFileConcurrencyLimit(
      CometConf.COMET_ICEBERG_DATA_FILE_CONCURRENCY_LIMIT.get())
    commonBuilder.setNarrowTypeCheck(CometConf.COMET_ICEBERG_NARROW_TYPE_CHECK_ENABLED.get())
    metadata.catalogName.foreach(commonBuilder.setCatalogName)
    (metadata.catalogProperties + ioTimeoutProperty()).foreach { case (key, value) =>
      commonBuilder.putCatalogProperties(key, value)
    }

    output.foreach { attr =>
      val field = SparkStructField
        .newBuilder()
        .setName(attr.name)
        .setNullable(attr.nullable)
      serializeDataType(attr.dataType).foreach(field.setDataType)
      commonBuilder.addRequiredSchema(field.build())
    }

    // Load Iceberg classes once (avoid repeated class loading in loop)
    val contentScanTaskClass =
      IcebergReflection.loadClass(IcebergReflection.ClassNames.CONTENT_SCAN_TASK)
    val fileScanTaskClass =
      IcebergReflection.loadClass(IcebergReflection.ClassNames.FILE_SCAN_TASK)
    val contentFileClass =
      IcebergReflection.loadClass(IcebergReflection.ClassNames.CONTENT_FILE)
    val schemaParserClass =
      IcebergReflection.loadClass(IcebergReflection.ClassNames.SCHEMA_PARSER)
    val schemaClass =
      IcebergReflection.loadClass(IcebergReflection.ClassNames.SCHEMA)
    val deleteFileClass =
      IcebergReflection.loadClass(IcebergReflection.ClassNames.DELETE_FILE)
    // Accessors used by the per-task loop
    val fileMethod = IcebergReflection.getMethod(contentScanTaskClass, "file")
    val startMethod = IcebergReflection.getMethod(contentScanTaskClass, "start")
    val lengthMethod = IcebergReflection.getMethod(contentScanTaskClass, "length")
    val residualMethod = IcebergReflection.getMethod(contentScanTaskClass, "residual")
    val fileSizeInBytesMethod = IcebergReflection.getMethod(contentFileClass, "fileSizeInBytes")
    // keyMetadata() is declared on ContentFile (present across all supported Iceberg versions).
    // For encrypted tables it returns the plaintext StandardKeyMetadata blob; null otherwise.
    val keyMetadataMethod = IcebergReflection.getMethod(contentFileClass, "keyMetadata")
    val toJsonMethod =
      IcebergReflection.getMethod(schemaParserClass, "toJson", schemaClass)
    commonBuilder.addSchemaPool(toJsonMethod.invoke(null, taskSchema).asInstanceOf[String])

    // Access inputRDD - safe now, DPP is resolved
    scanExec.inputRDD match {
      case rdd: DataSourceRDD =>
        val partitions = rdd.partitions
        partitions.foreach { partition =>
          val partitionBuilder = OperatorOuterClass.IcebergScan.newBuilder()
          val pools = new PartitionPools

          val inputPartitions = ShimDataSourceRDDPartition
            .inputPartitions(partition.asInstanceOf[DataSourceRDDPartition])

          inputPartitions.foreach { inputPartition =>
            val inputPartClass = inputPartition.getClass

            {
              val taskGroupMethod =
                IcebergReflection.getDeclaredMethod(inputPartClass, "taskGroup")
              val taskGroup = taskGroupMethod.invoke(inputPartition)

              val tasksMethod = IcebergReflection.getMethod(taskGroup.getClass, "tasks")
              val tasksCollection =
                tasksMethod.invoke(taskGroup).asInstanceOf[java.util.Collection[_]]

              tasksCollection.asScala.foreach { task =>
                totalTasks += 1

                val taskBuilder = OperatorOuterClass.IcebergFileScanTask.newBuilder()

                val dataFile = fileMethod.invoke(task)

                val filePathOpt =
                  IcebergReflection.extractFileLocation(contentFileClass, dataFile)

                filePathOpt match {
                  case Some(filePath) =>
                    taskBuilder.setDataFilePath(filePath)
                  case None =>
                    val msg =
                      "Neither location() nor path() is declared on this Iceberg version's " +
                        "ContentFile -- cannot extract file path from data file"
                    logError(msg)
                    throw new RuntimeException(msg)
                }

                val start = startMethod.invoke(task).asInstanceOf[Long]
                taskBuilder.setStart(start)

                val length = lengthMethod.invoke(task).asInstanceOf[Long]
                taskBuilder.setLength(length)

                val fileSizeInBytes =
                  fileSizeInBytesMethod.invoke(dataFile).asInstanceOf[Long]
                taskBuilder.setFileSizeInBytes(fileSizeInBytes)

                // Encrypted data files carry a plaintext StandardKeyMetadata blob; forward it
                // verbatim for iceberg-rust to decode. Unencrypted files leave the field unset.
                keyMetadataBytes(keyMetadataMethod, dataFile).foreach(taskBuilder.setKeyMetadata)

                // One task schema and one projection for the whole scan, both at pool index 0.
                taskBuilder.setSchemaIdx(0)
                taskBuilder.setProjectFieldIdsIdx(0)

                val deleteFilesList =
                  extractDeleteFilesList(
                    task,
                    contentFileClass,
                    fileScanTaskClass,
                    deleteFileClass)
                if (deleteFilesList.nonEmpty) {
                  // Intern each delete file into the partition's delete files, then dedup this
                  // task's set as the resulting list of indices.
                  val deleteFileIndices = deleteFilesList.map(pools.internDeleteFile)
                  val deleteFilesIdx = pools.deleteFileSets.getOrElseUpdate(
                    deleteFileIndices, {
                      val idx = pools.deleteFileSets.size
                      val listBuilder = OperatorOuterClass.DeleteFileList.newBuilder()
                      deleteFileIndices.foreach(idx => listBuilder.addDeleteFileIndices(idx))
                      pools.builder.addDeleteFilesPool(listBuilder.build())
                      idx
                    })
                  taskBuilder.setDeleteFilesIdx(deleteFilesIdx)
                }

                val residualExprOpt =
                  serializeResidual(
                    residualMethod.invoke(task),
                    output,
                    pageIndexUnsupportedColumns)

                residualExprOpt.foreach { residual =>
                  taskBuilder.setResidualIdx(pools.internResidual(residual))
                }

                serializePartitionData(
                  task,
                  contentScanTaskClass,
                  fileScanTaskClass,
                  taskBuilder,
                  commonBuilder,
                  partitionSpecToPoolIndex,
                  pools.builder,
                  pools.partitionData)

                metadata.nameMapping.foreach { nm =>
                  val nmIdx = nameMappingToPoolIndex.getOrElseUpdate(
                    nm, {
                      val idx = nameMappingToPoolIndex.size
                      commonBuilder.addNameMappingPool(nm)
                      idx
                    })
                  taskBuilder.setNameMappingIdx(nmIdx)
                }

                partitionBuilder.addFileScanTasks(taskBuilder.build())
              }
            }
          }

          partitionDataEntries += pools.partitionData.size
          deleteFileEntries += pools.deleteFiles.size
          deleteFileSetEntries += pools.deleteFileSets.size
          residualEntries += pools.residuals.size
          perPartition += pools.build(partitionBuilder)
        }
      case other =>
        throw new IllegalStateException(
          s"Expected DataSourceRDD from BatchScanExec, got ${other.getClass.getName}")
    }

    // Log deduplication summary
    val allPoolSizes = Seq(
      commonBuilder.getSchemaPoolCount,
      partitionSpecToPoolIndex.size,
      nameMappingToPoolIndex.size,
      commonBuilder.getProjectFieldIdsPoolCount,
      partitionDataEntries,
      deleteFileEntries,
      deleteFileSetEntries,
      residualEntries)

    val avgDedup = if (totalTasks == 0) {
      "0.0"
    } else {
      val nonEmptyPools = allPoolSizes.filter(_ > 0)
      if (nonEmptyPools.isEmpty) {
        "0.0"
      } else {
        val avgUnique = nonEmptyPools.sum.toDouble / nonEmptyPools.length
        f"${(1.0 - avgUnique / totalTasks) * 100}%.1f"
      }
    }

    // Per-pool byte sizes to diagnose an oversized common message. Sizes sum as Long because a
    // single pool at or past protobuf's 2 GiB message limit overflows the int getSerializedSize,
    // and the logging runs before toByteArray so the breakdown survives even if that allocation
    // fails. String pools carry JSON or file paths, whose serialized size is the UTF-8 length.
    def sumSizes(sizes: Iterator[Int]): Long = sizes.map(_.toLong).sum
    def sumStrBytes(strings: mutable.Buffer[String]): Long =
      strings.iterator.map(_.getBytes(UTF_8).length.toLong).sum
    val commonPoolBytes: Seq[(String, Int, Long)] = Seq(
      (
        "schema",
        commonBuilder.getSchemaPoolCount,
        sumStrBytes(commonBuilder.getSchemaPoolList.asScala)),
      (
        "partition_type",
        commonBuilder.getPartitionTypePoolCount,
        sumStrBytes(commonBuilder.getPartitionTypePoolList.asScala)),
      (
        "partition_spec",
        commonBuilder.getPartitionSpecPoolCount,
        sumStrBytes(commonBuilder.getPartitionSpecPoolList.asScala)),
      (
        "name_mapping",
        commonBuilder.getNameMappingPoolCount,
        sumStrBytes(commonBuilder.getNameMappingPoolList.asScala)),
      (
        "project_field_ids",
        commonBuilder.getProjectFieldIdsPoolCount,
        sumSizes(
          commonBuilder.getProjectFieldIdsPoolList.asScala.iterator.map(_.getSerializedSize))))

    val perPartitionSizes = perPartition.map(_.scan.length.toLong)
    val perPartitionTotal = perPartitionSizes.sum
    val perPartitionMax = if (perPartitionSizes.isEmpty) 0L else perPartitionSizes.max

    logInfo(s"IcebergScan: $totalTasks tasks, ${allPoolSizes.size} pools ($avgDedup% avg dedup)")
    logInfo(
      "  Common pools (unique/bytes): " +
        commonPoolBytes
          .map { case (name, count, bytes) => s"$name=$count/$bytes" }
          .mkString(", ") +
        s"; total=${commonPoolBytes.map(_._3).sum} bytes")
    logInfo(
      "  Per-partition pool entries, summed over partitions: " +
        s"partition_data=$partitionDataEntries, delete_file=$deleteFileEntries, " +
        s"delete_files_set=$deleteFileSetEntries, residual=$residualEntries")
    logInfo(
      "  Held once and shared by the partitions that use them: " +
        s"${sharedDeleteFiles.size} delete files, ${sharedDeleteFilePaths.size} paths, " +
        s"$sharedDeleteFileBytes bytes; ${sharedResiduals.size} residuals, " +
        s"$sharedResidualBytes bytes")
    logInfo(
      s"  Per-partition messages, without delete files and residuals: ${perPartition.size}, " +
        s"total=$perPartitionTotal bytes, max=$perPartitionMax bytes")

    (commonBuilder.build().toByteArray, perPartition.toArray[PartitionPlanData])
  }

  override def createExec(nativeOp: Operator, op: CometBatchScanExec): CometNativeExec = {
    import org.apache.spark.sql.comet.CometIcebergNativeScanExec

    // Extract metadata - it must be present at this point
    val metadata = op.nativeIcebergScanMetadata.getOrElse {
      throw new IllegalStateException(
        "Programming error: CometBatchScanExec.nativeIcebergScanMetadata is None. " +
          "Metadata should have been extracted in CometScanRule.")
    }

    // Extract metadataLocation from the native operator's common data
    val metadataLocation = nativeOp.getIcebergScan.getCommon.getMetadataLocation

    // Pass BatchScanExec reference for deferred serialization (DPP support)
    // Serialization happens at execution time after doPrepare() resolves DPP subqueries
    CometIcebergNativeScanExec(nativeOp, op.wrapped, op.session, metadataLocation, metadata)
  }
}
