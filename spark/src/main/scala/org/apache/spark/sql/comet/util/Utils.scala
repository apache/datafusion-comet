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

package org.apache.spark.sql.comet.util

import java.io.{DataInputStream, DataOutputStream, File}
import java.nio.ByteBuffer
import java.nio.channels.Channels

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import org.apache.arrow.c.CDataDictionaryProvider
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector._
import org.apache.arrow.vector.complex.{BaseRepeatedValueVector, ListVector, MapVector, StructVector}
import org.apache.arrow.vector.dictionary.{Dictionary, DictionaryProvider}
import org.apache.arrow.vector.dictionary.DictionaryProvider.MapDictionaryProvider
import org.apache.arrow.vector.ipc.{ArrowStreamReader, ArrowStreamWriter}
import org.apache.arrow.vector.ipc.message.ArrowFieldNode
import org.apache.arrow.vector.types._
import org.apache.arrow.vector.types.pojo.{ArrowType, Field, FieldType, Schema}
import org.apache.arrow.vector.util.{OversizedAllocationException, VectorSchemaRootAppender}
import org.apache.spark.{SparkEnv, SparkException}
import org.apache.spark.internal.Logging
import org.apache.spark.io.CompressionCodec
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.comet.CometBroadcastValue
import org.apache.spark.sql.comet.execution.arrow.{ArrowReaderIterator, ConstantColumnVectors}
import org.apache.spark.sql.execution.vectorized.ConstantColumnVector
import org.apache.spark.sql.types._
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.util.io.{ChunkedByteBuffer, ChunkedByteBufferOutputStream}

import org.apache.comet.CometArrowAllocator
import org.apache.comet.Constants.COMET_CONF_DIR_ENV
import org.apache.comet.shims.CometTypeShim
import org.apache.comet.vector.CometVector

object Utils extends CometTypeShim with Logging {
  private val VariantExtensionName = "arrow.parquet.variant"

  def majorMinorPatchVersion(version: String): Option[(Int, Int, Int)] =
    org.apache.spark.util.VersionUtils.majorMinorPatchVersion(version)

  def getConfPath(confFileName: String): String = {
    sys.env
      .get(COMET_CONF_DIR_ENV)
      .map { t => new File(s"$t${File.separator}$confFileName") }
      .filter(_.isFile)
      .map(_.getAbsolutePath)
      .orNull
  }

  def stringToSeq(str: String): Seq[String] = {
    str.split(",").iterator.map(_.trim()).filter(_.nonEmpty).toList
  }

  /** bridges the function call to Spark's Util */
  def getSimpleName(cls: Class[_]): String = {
    org.apache.spark.util.Utils.getSimpleName(cls)
  }

  def fromArrowField(field: Field): DataType = {
    field.getType match {
      case _: ArrowType.Map =>
        val elementField = field.getChildren.get(0)
        val keyType = fromArrowField(elementField.getChildren.get(0))
        val valueType = fromArrowField(elementField.getChildren.get(1))
        MapType(keyType, valueType, elementField.getChildren.get(1).isNullable)
      case ArrowType.List.INSTANCE =>
        val elementField = field.getChildren().get(0)
        val elementType = fromArrowField(elementField)
        ArrayType(elementType, containsNull = elementField.isNullable)
      case ArrowType.Struct.INSTANCE =>
        Option(field.getMetadata)
          .flatMap(metadata =>
            Option(metadata.get(ArrowType.ExtensionType.EXTENSION_METADATA_KEY_NAME)))
          .filter(_ == VariantExtensionName)
          .flatMap(_ => variantType)
          .getOrElse {
            val fields = field.getChildren().asScala.map { child =>
              val dt = fromArrowField(child)
              StructField(child.getName, dt, child.isNullable)
            }
            StructType(fields.toSeq)
          }
      case arrowType => fromArrowType(arrowType)
    }
  }

  def fromArrowType(dt: ArrowType): DataType = dt match {
    case ArrowType.Bool.INSTANCE => BooleanType
    case int: ArrowType.Int if int.getIsSigned && int.getBitWidth == 8 => ByteType
    case int: ArrowType.Int if int.getIsSigned && int.getBitWidth == 8 * 2 => ShortType
    case int: ArrowType.Int if int.getIsSigned && int.getBitWidth == 8 * 4 => IntegerType
    case int: ArrowType.Int if int.getIsSigned && int.getBitWidth == 8 * 8 => LongType
    case float: ArrowType.FloatingPoint if float.getPrecision == FloatingPointPrecision.SINGLE =>
      FloatType
    case float: ArrowType.FloatingPoint if float.getPrecision == FloatingPointPrecision.DOUBLE =>
      DoubleType
    case ArrowType.Utf8.INSTANCE => StringType
    // Large (64-bit offset) variants: a PyArrow UDF's Python output may use large_string /
    // large_binary (e.g. pandas 3 backs string columns with Arrow large types), and mapInArrow
    // passes those types straight through to the JVM. CometPlainVector reads both offset widths.
    case ArrowType.LargeUtf8.INSTANCE => StringType
    case ArrowType.Binary.INSTANCE => BinaryType
    case ArrowType.LargeBinary.INSTANCE => BinaryType
    case _: ArrowType.FixedSizeBinary => BinaryType
    case d: ArrowType.Decimal => DecimalType(d.getPrecision, d.getScale)
    case date: ArrowType.Date if date.getUnit == DateUnit.DAY => DateType
    case ts: ArrowType.Timestamp
        if ts.getUnit == TimeUnit.MICROSECOND && ts.getTimezone == null =>
      TimestampNTZType
    case ts: ArrowType.Timestamp if ts.getUnit == TimeUnit.MICROSECOND => TimestampType
    case ArrowType.Null.INSTANCE => NullType
    case yi: ArrowType.Interval if yi.getUnit == IntervalUnit.YEAR_MONTH =>
      YearMonthIntervalType()
    case di: ArrowType.Interval if di.getUnit == IntervalUnit.DAY_TIME => DayTimeIntervalType()
    case ci: ArrowType.Interval if ci.getUnit == IntervalUnit.MONTH_DAY_NANO =>
      CalendarIntervalType
    case d: ArrowType.Duration if d.getUnit == TimeUnit.MICROSECOND => DayTimeIntervalType()
    case t: ArrowType.Time if t.getUnit == TimeUnit.NANOSECOND && t.getBitWidth == 64 =>
      defaultTimeType.getOrElse(
        throw new UnsupportedOperationException(s"Unsupported data type: ${dt.toString}"))
    case _ => throw new UnsupportedOperationException(s"Unsupported data type: ${dt.toString}")
  }

  /**
   * Default Spark 4.1+ `TimeType` (`TIME(6)`), resolved reflectively so this file compiles
   * against Spark 3.5 and 4.0 where `TimeType` does not exist.
   */
  lazy val defaultTimeType: Option[DataType] = {
    try {
      // scalastyle:off classforname
      val clazz = Class.forName("org.apache.spark.sql.types.TimeType$")
      // scalastyle:on classforname
      val module = clazz.getField("MODULE$").get(null)
      Some(clazz.getMethod("apply").invoke(module).asInstanceOf[DataType])
    } catch {
      case _: ClassNotFoundException => None
    }
  }

  def fromArrowSchema(schema: Schema): StructType = {
    StructType(schema.getFields.asScala.map { field =>
      val dt = fromArrowField(field)
      StructField(field.getName, dt, field.isNullable)
    }.toArray)
  }

  /** Maps data type from Spark to Arrow. NOTE: timeZoneId required for TimestampTypes */
  def toArrowType(dt: DataType, timeZoneId: String): ArrowType =
    dt match {
      case BooleanType => ArrowType.Bool.INSTANCE
      case ByteType => new ArrowType.Int(8, true)
      case ShortType => new ArrowType.Int(8 * 2, true)
      case IntegerType => new ArrowType.Int(8 * 4, true)
      case LongType => new ArrowType.Int(8 * 8, true)
      case FloatType => new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE)
      case DoubleType => new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE)
      case _: StringType => ArrowType.Utf8.INSTANCE
      case dt if isStringCollationType(dt) => ArrowType.Utf8.INSTANCE
      case BinaryType => ArrowType.Binary.INSTANCE
      case DecimalType.Fixed(precision, scale) => new ArrowType.Decimal(precision, scale, 128)
      case DateType => new ArrowType.Date(DateUnit.DAY)
      case TimestampType =>
        if (timeZoneId == null) {
          throw new UnsupportedOperationException(
            s"${TimestampType.catalogString} must supply timeZoneId parameter")
        } else {
          new ArrowType.Timestamp(TimeUnit.MICROSECOND, timeZoneId)
        }
      case TimestampNTZType =>
        new ArrowType.Timestamp(TimeUnit.MICROSECOND, null)
      case NullType => ArrowType.Null.INSTANCE
      case dt if isTimeType(dt) =>
        new ArrowType.Time(TimeUnit.NANOSECOND, 64)
      case _: YearMonthIntervalType => new ArrowType.Interval(IntervalUnit.YEAR_MONTH)
      // Spark stores DayTimeIntervalType as microseconds in an int64, matching Arrow
      // Duration(Microsecond) rather than the lossy Interval(DayTime) {days, millis} layout.
      case _: DayTimeIntervalType => new ArrowType.Duration(TimeUnit.MICROSECOND)
      case CalendarIntervalType => new ArrowType.Interval(IntervalUnit.MONTH_DAY_NANO)
      case _ =>
        throw new UnsupportedOperationException(
          s"Unsupported data type: [${dt.getClass.getName}] ${dt.catalogString}")
    }

  /** Maps field from Spark to Arrow. NOTE: timeZoneId required for TimestampType */
  def toArrowField(name: String, dt: DataType, nullable: Boolean, timeZoneId: String): Field = {
    dt match {
      case ArrayType(elementType, containsNull) =>
        val fieldType = new FieldType(nullable, ArrowType.List.INSTANCE, null)
        new Field(
          name,
          fieldType,
          Seq(toArrowField("element", elementType, containsNull, timeZoneId)).asJava)
      case StructType(fields) =>
        val fieldType = new FieldType(nullable, ArrowType.Struct.INSTANCE, null)
        new Field(
          name,
          fieldType,
          fields
            .map { field =>
              toArrowField(field.name, field.dataType, field.nullable, timeZoneId)
            }
            .toSeq
            .asJava)
      case MapType(keyType, valueType, valueContainsNull) =>
        val mapType = new FieldType(nullable, new ArrowType.Map(false), null)
        // Note: Map Type struct can not be null, Struct Type key field can not be null
        new Field(
          name,
          mapType,
          Seq(
            toArrowField(
              MapVector.DATA_VECTOR_NAME,
              new StructType()
                .add(MapVector.KEY_NAME, keyType, nullable = false)
                .add(MapVector.VALUE_NAME, valueType, nullable = valueContainsNull),
              nullable = false,
              timeZoneId)).asJava)
      case dataType =>
        val fieldType = new FieldType(nullable, toArrowType(dataType, timeZoneId), null)
        new Field(name, fieldType, Seq.empty[Field].asJava)
    }
  }

  /**
   * Maps schema from Spark to Arrow. NOTE: timeZoneId required for TimestampType in StructType
   */
  def toArrowSchema(schema: StructType, timeZoneId: String): Schema = {
    new Schema(schema.map { field =>
      toArrowField(field.name, field.dataType, field.nullable, timeZoneId)
    }.asJava)
  }

  /**
   * Build a `StructType` from a sequence of Spark `Attribute`s. Avoids
   * `StructType.fromAttributes` (removed in Spark 4) and `DataTypeUtils.fromAttributes` (only on
   * 4) so the same call works across supported Spark versions.
   */
  def fromAttributes(attributes: Seq[Attribute]): StructType =
    StructType(attributes.map(a => StructField(a.name, a.dataType, a.nullable, a.metadata)))

  /**
   * Bridges Spark's package-private check for unchanged types with widened nested nullability.
   */
  def equalsIgnoreCompatibleNullability(from: DataType, to: DataType): Boolean =
    DataType.equalsIgnoreCompatibleNullability(from, to)

  /**
   * Serializes a list of `ColumnarBatch` into an output stream. This method must be in `spark`
   * package because `ChunkedByteBufferOutputStream` is spark private class. As it uses Arrow
   * classes, it must be in `common` module.
   *
   * @param batches
   *   the output batches, each batch is a list of Arrow vectors wrapped in `CometVector`
   * @param out
   *   the output stream
   */
  def serializeBatches(batches: Iterator[ColumnarBatch]): Iterator[(Long, ChunkedByteBuffer)] = {
    lazy val codec = CompressionCodec.createCodec(SparkEnv.get.conf)
    batches.map { batch =>
      val dictionaryProvider: CDataDictionaryProvider = new CDataDictionaryProvider

      val (fieldVectors, batchProviderOpt) = getBatchFieldVectors(batch)
      try {
        // Tiny shuffle batches otherwise allocate and zero a full 1 MiB heap chunk each. Keep
        // larger chunks for large inputs, where a small fixed chunk would fragment the output.
        val dictionaryBytes = batchProviderOpt
          .map { provider =>
            provider.getDictionaryIds.asScala.foldLeft(0L) { (bytes, id) =>
              bytes + provider.lookup(id).getVector.getBufferSize
            }
          }
          .getOrElse(0L)
        val batchBytes = fieldVectors.foldLeft(dictionaryBytes)(_ + _.getBufferSize)
        val chunkSize = math.max(4096L, math.min(1024 * 1024L, batchBytes)).toInt
        val cbbos = new ChunkedByteBufferOutputStream(chunkSize, ByteBuffer.allocate)
        val out = new DataOutputStream(codec.compressedOutputStream(cbbos))
        val root = new VectorSchemaRoot(fieldVectors.asJava)
        if (fieldVectors.isEmpty) {
          // VSR cannot infer rowCount without field vectors
          root.setRowCount(batch.numRows())
        }
        val provider = batchProviderOpt.getOrElse(dictionaryProvider)

        // VectorSchemaRootAppender, which coalesces broadcast batches, assumes offsets that start
        // at zero.
        withRebasedOffsets(root) { written =>
          val writer = new ArrowStreamWriter(written, provider, Channels.newChannel(out))
          writer.start()
          writer.writeBatch()
          root.clear()
          writer.close()
        }

        if (out.size() > 0) {
          (batch.numRows().toLong, cbbos.toChunkedByteBuffer)
        } else {
          (batch.numRows().toLong, new ChunkedByteBuffer(Array.empty[ByteBuffer]))
        }
      } catch {
        case NonFatal(e) =>
          // The batch's own vectors stay with their owner. The ones made for this write are held
          // by nothing else, and a narrowed copy can be close to 2 GiB.
          closeAfterFailure(allocatedFor(batch, fieldVectors), e)
          throw e
      }
    }
  }

  /**
   * Runs `write` on `root` itself when none of its vectors is a slice of a larger one, and
   * otherwise on a slice of it that rebases the offsets to zero and leaves out the bytes or
   * elements outside them, which Arrow Java would write. The slice shares the other buffers and
   * holds its own references on them, so it is closed whether `write` returns or fails, as it
   * does when a cancelled broadcast interrupts the task.
   */
  private[sql] def withRebasedOffsets[T](root: VectorSchemaRoot)(
      write: VectorSchemaRoot => T): T = {
    val written =
      if (root.getFieldVectors.asScala.forall(holdsOnlyItsOwnValues)) root
      else root.slice(0, root.getRowCount)
    try write(written)
    finally if (written ne root) written.close()
  }

  /**
   * Whether every vector in `vector`, its children included, holds only the bytes or elements its
   * own offsets cover.
   *
   * arrow-rs slices a string, binary, list or map array by moving the start of its offsets, and
   * the C Data import keeps them, so a vector imported from a sliced native array has offsets
   * that start past zero. The rows before the slice stay at the front of its data buffer, or of
   * its child vector for a list or map. The first slice of an array starts at zero instead, and a
   * list or map still has the elements of the later slices in its child, which is longer than the
   * last offset. A string or binary vector stops writing its data at the last offset, so only its
   * first offset can show a slice.
   */
  private def holdsOnlyItsOwnValues(vector: FieldVector): Boolean = {
    val ownsItsValues = vector match {
      case v: BaseVariableWidthVector if v.getValueCount > 0 =>
        v.getOffsetBuffer.getInt(0) == 0
      case v: BaseRepeatedValueVector if v.getValueCount > 0 =>
        v.getOffsetBuffer.getInt(0) == 0 &&
        v.getOffsetBuffer.getInt(v.getValueCount.toLong * BaseRepeatedValueVector.OFFSET_WIDTH) ==
          v.getDataVector.getValueCount
      case _ => true
    }
    ownsItsValues && vector.getChildrenFromFields.asScala.forall(holdsOnlyItsOwnValues)
  }

  /**
   * The classes that carry the output of [[serializeBatches]] out of Comet, for Kryo registration
   * by [[org.apache.comet.CometKryoRegistrator]].
   *
   * Spark registers `ChunkedByteBuffer` itself but not an array of them, and
   * `CometBroadcastExchangeExec` broadcasts a [[CometBroadcastValue]], which holds exactly that
   * array, so a native broadcast fails under `spark.kryo.registrationRequired=true` whichever
   * Comet features are enabled.
   */
  def arrowBytesKryoClasses: Seq[Class[_]] = Seq(
    classOf[CometBroadcastValue],
    classOf[ChunkedByteBuffer],
    classOf[Array[ChunkedByteBuffer]],
    // A ChunkedByteBuffer's own chunks. ChunkedByteBufferOutputStream allocates them on heap.
    classOf[Array[ByteBuffer]],
    ByteBuffer.allocate(1).getClass)

  /**
   * Decodes the byte arrays back to ColumnarBatchs and put them into buffer.
   *
   * @param bytes
   *   the serialized batches
   * @param source
   *   the class that calls this method
   * @return
   *   an iterator of ColumnarBatch
   */
  def decodeBatches(bytes: ChunkedByteBuffer, source: String): Iterator[ColumnarBatch] = {
    if (bytes.size == 0) {
      return Iterator.empty
    }

    // use Spark's compression codec (LZ4 by default) and not Comet's compression
    val codec = CompressionCodec.createCodec(SparkEnv.get.conf)
    val cbbis = bytes.toInputStream()
    val ins = new DataInputStream(codec.compressedInputStream(cbbis))
    // batches are in Arrow IPC format
    new ArrowReaderIterator(Channels.newChannel(ins), source)
  }

  /**
   * The most bytes of values a string or binary vector of a coalesced broadcast batch holds.
   * `VectorAppender` grows a data buffer by doubling it, and Arrow refuses a buffer of 2^31
   * bytes, so 2^30 is as far as an appended vector can grow (#7192).
   */
  private val MaxCoalescedValueBytes = 1L << 30

  /**
   * Coalesces many small Arrow IPC batches into as few batches as Arrow can hold for
   * broadcasting, usually one.
   *
   * Why this is necessary: The broadcast exchange collects shuffle output by calling
   * getByteArrayRdd, which serializes each ColumnarBatch independently into its own
   * ChunkedByteBuffer. The shuffle reader (CometBlockStoreShuffleReader) produces one
   * ColumnarBatch per shuffle block, and there is one block per writer task per output partition.
   * So with W writer tasks and P output partitions, the broadcast collects up to W * P tiny
   * batches. For example, with 400 writer tasks and 500 partitions, 1M rows would arrive as ~200K
   * batches of ~5 rows each.
   *
   * Without coalescing, every consumer task in the broadcast join would independently deserialize
   * all of these tiny Arrow IPC streams, paying per-stream overhead (schema parsing, buffer
   * allocation) for each one. With coalescing, we decode and append all batches into one
   * VectorSchemaRoot on the driver, then re-serialize once. Each consumer task then deserializes
   * a single Arrow IPC stream.
   *
   * A broadcast whose string or binary values do not fit one vector is written as several
   * batches: a batch that would take a vector past `maxValueBytes` starts the next one.
   *
   * @param maxValueBytes
   *   the most bytes of values a string or binary vector of one coalesced batch may hold
   */
  def coalesceBroadcastBatches(
      input: Iterator[ChunkedByteBuffer],
      maxValueBytes: Long = MaxCoalescedValueBytes): (Array[ChunkedByteBuffer], Long, Long) = {
    val buffers = input.filterNot(_.size == 0).toArray
    if (buffers.isEmpty) {
      return (Array.empty, 0L, 0L)
    }

    val allocator = org.apache.comet.CometArrowAllocator
      .newChildAllocator("broadcast-coalesce", 0, Long.MaxValue)
    try {
      var schema: Schema = null
      var targetRoot: VectorSchemaRoot = null
      // The rows appended to targetRoot, which VSRAppender does not count without columns.
      var targetRows = 0L
      var totalRows = 0L
      var batchCount = 0
      val coalesced = scala.collection.mutable.ArrayBuffer.empty[ChunkedByteBuffer]

      val codec = CompressionCodec.createCodec(SparkEnv.get.conf)

      // Writes targetRoot as one Arrow IPC stream, and releases it.
      def writeTarget(): Unit = {
        if (targetRoot.getSchema.getFields.isEmpty) {
          // VSRAppender does not update rowCount with no columns
          targetRoot.setRowCount(targetRows.toInt)
        }

        assert(
          targetRoot.getRowCount.toLong == targetRows,
          s"Row count mismatch after coalesce: ${targetRoot.getRowCount} != $targetRows")

        val outputStream = new ChunkedByteBufferOutputStream(1024 * 1024, ByteBuffer.allocate)
        val compressedOutputStream =
          new DataOutputStream(codec.compressedOutputStream(outputStream))
        val writer =
          new ArrowStreamWriter(targetRoot, null, Channels.newChannel(compressedOutputStream))
        try {
          writer.start()
          writer.writeBatch()
        } finally {
          writer.close()
        }

        coalesced += outputStream.toChunkedByteBuffer
        targetRoot.close()
        targetRoot = null
        targetRows = 0L
      }

      try {
        for (bytes <- buffers) {
          val compressedInputStream =
            new DataInputStream(codec.compressedInputStream(bytes.toInputStream()))
          val reader =
            new ArrowStreamReader(Channels.newChannel(compressedInputStream), allocator)
          try {
            // Comet decodes dictionaries during execution, so this shouldn't happen.
            // If it does, fall back to the original uncoalesced buffers because each
            // partition can have a different dictionary, and appending index vectors
            // would silently mix indices from incompatible dictionaries.
            if (!reader.getDictionaryVectors.isEmpty) {
              logWarning(
                "Unexpected dictionary-encoded column during BroadcastExchange coalescing; " +
                  "skipping coalesce")
              reader.close()
              if (targetRoot != null) {
                targetRoot.close()
                targetRoot = null
              }
              return (buffers, 0L, 0L)
            }
            while (reader.loadNextBatch()) {
              val sourceRoot = reader.getVectorSchemaRoot
              if (targetRows > 0 && exceedsValueBytes(targetRoot, sourceRoot, maxValueBytes)) {
                writeTarget()
              }
              if (targetRoot == null) {
                // Every coalesced batch takes the first one's schema, so a batch that does not
                // match it still leaves the broadcast uncoalesced.
                if (schema == null) schema = sourceRoot.getSchema
                targetRoot = VectorSchemaRoot.create(schema, allocator)
                targetRoot.allocateNew()
              }
              try {
                // Appending needs offsets that start at zero, which serializeBatches writes.
                VectorSchemaRootAppender.append(targetRoot, sourceRoot)
              } catch {
                // Arrow throws OversizedAllocationException for a batch that is too large to
                // append even after the split above.
                case e @ (_: IllegalArgumentException | _: OversizedAllocationException) =>
                  logWarning(
                    "Arrow batches cannot be appended during BroadcastExchange coalescing; " +
                      "skipping coalesce",
                    e)
                  targetRoot.close()
                  targetRoot = null
                  return (buffers, 0L, 0L)
              }
              targetRows += sourceRoot.getRowCount
              totalRows += sourceRoot.getRowCount
              batchCount += 1
            }
          } finally {
            reader.close()
          }
        }

        if (targetRoot == null) {
          return (Array.empty, 0L, 0L)
        }
        writeTarget()

        logInfo(
          s"Coalesced $batchCount broadcast batches into ${coalesced.length} ($totalRows rows)")

        (coalesced.toArray, batchCount.toLong, totalRows)
      } finally {
        if (targetRoot != null) {
          targetRoot.close()
        }
      }
    } finally {
      allocator.close()
    }
  }

  /**
   * Whether appending `source` to `target` would take a string or binary vector of `target`, at
   * any depth, past `maxValueBytes` of values.
   */
  private def exceedsValueBytes(
      target: VectorSchemaRoot,
      source: VectorSchemaRoot,
      maxValueBytes: Long): Boolean = {
    def exceeds(t: FieldVector, s: FieldVector): Boolean = {
      val valueBytes = (t, s) match {
        case (tv: BaseVariableWidthVector, sv: BaseVariableWidthVector) =>
          tv.sizeOfValueBuffer.toLong + sv.sizeOfValueBuffer
        case _ => 0L
      }
      valueBytes > maxValueBytes ||
      t.getChildrenFromFields.asScala.zip(s.getChildrenFromFields.asScala).exists {
        case (tc, sc) => exceeds(tc, sc)
      }
    }
    target.getFieldVectors.asScala.zip(source.getFieldVectors.asScala).exists { case (t, s) =>
      exceeds(t, s)
    }
  }

  /**
   * Whether every column in `batch` is an Arrow-backed `CometVector`, so [[getBatchFieldVectors]]
   * can hand out its vectors directly. Callers that may receive batches from a plan they did not
   * build (e.g. Comet's cache serializer, which Spark hands the cached plan's columnar output)
   * use this to convert foreign vectors to Arrow instead of tripping the exception below.
   *
   * Stricter than what [[getBatchFieldVectors]] accepts: a `ConstantColumnVector` is rejected
   * here even though that method materializes one, so such a batch takes the conversion path
   * rather than being materialized column by column.
   */
  def isArrowBacked(batch: ColumnarBatch): Boolean =
    (0 until batch.numCols()).forall { i =>
      batch.column(i) match {
        // Not every CometVector is handed out as it stands: a CometPlainVector can wrap a
        // LargeVarCharVector or LargeVarBinaryVector (an accelerated mapInArrow returning
        // pa.large_string(), for instance), which getFieldVector rejects and
        // getBatchFieldVectorsWithProviders replaces with a 32-bit copy. So check the vector
        // itself and let the caller convert such a batch.
        case v: CometVector => isSupportedFieldVector(v.getValueVector)
        case _ => false
      }
    }

  /**
   * Field vectors of `batch` and the dictionaries they refer to, as one provider.
   *
   * Some of the vectors may have been allocated here rather than taken from `batch`; see
   * [[getBatchFieldVectorsWithProviders]]. They are released with the rest when the caller clears
   * the vectors it wrote, or by [[closeAfterFailure]] if the write fails.
   */
  def getBatchFieldVectors(
      batch: ColumnarBatch): (Seq[FieldVector], Option[DictionaryProvider]) = {
    val columns = getBatchFieldVectorsWithProviders(batch)
    val vectors = columns.map(_._1)
    try {
      (vectors, combineDictionaryProviders(columns))
    } catch {
      case NonFatal(e) =>
        closeAfterFailure(allocatedFor(batch, vectors), e)
        throw e
    }
  }

  /**
   * The vectors of `vectors`, which were returned for `batch`, that were allocated for it rather
   * than taken from it: a 32-bit copy of a large-offset column, or a materialized
   * `ConstantColumnVector`. Whoever holds the returned vectors is the only one who can release
   * them, and `batch` still owns the rest.
   */
  def allocatedFor(batch: ColumnarBatch, vectors: Seq[FieldVector]): Seq[FieldVector] = {
    val borrowed = (0 until batch.numCols()).flatMap { i =>
      batch.column(i) match {
        case v: CometVector => Some(v.getValueVector)
        case _ => None
      }
    }
    vectors.filterNot(v => borrowed.exists(_ eq v))
  }

  /** Closes `vectors` for a caller that is failing with `failure`, which keeps any error. */
  def closeAfterFailure(vectors: Seq[ValueVector], failure: Throwable): Unit =
    vectors.foreach { v =>
      try v.close()
      catch { case NonFatal(closeError) => failure.addSuppressed(closeError) }
    }

  /**
   * The dictionaries every dictionary-encoded column of `columns` refers to, as one provider.
   *
   * Columns of a batch need not share a provider. A batch assembled from several upstream readers
   * -- a shuffle reader's output, or a broadcast that coalesces many blocks -- carries a
   * dictionary-backed column with whichever provider its own reader built, so one batch can hold
   * several. Writing the whole batch emits one schema covering every column and resolves each
   * column's dictionary ID against the single provider the writer was given, so handing it any
   * one column's provider fails with "Could not find dictionary with ID n" for the others.
   */
  private def combineDictionaryProviders(
      columns: Seq[(FieldVector, Option[DictionaryProvider])]): Option[DictionaryProvider] = {
    val dictionaries = scala.collection.mutable.LinkedHashMap.empty[Long, Dictionary]

    columns.foreach { case (vector, providerOpt) =>
      val encoding = vector.getField.getDictionary
      if (encoding != null) {
        val id = encoding.getId
        val dictionary = lookupDictionary(vector, providerOpt)
        dictionaries.get(id) match {
          // Every provider seen here descends from one upstream reader, which numbers the
          // dictionaries it hands out, so two columns sharing an ID share the dictionary itself.
          // A genuine clash would need renumbering, which means rewriting each vector's field,
          // so refuse rather than silently decode one column against another's dictionary.
          case Some(existing) if existing.getVector ne dictionary.getVector =>
            throw new SparkException(
              s"Columns of the same batch carry different dictionaries under ID $id")
          case _ => dictionaries.put(id, dictionary)
        }
      }
    }

    if (dictionaries.isEmpty) None
    else Some(new MapDictionaryProvider(dictionaries.values.toSeq: _*))
  }

  /**
   * The dictionary a dictionary-encoded column refers to, or a failure naming the column.
   *
   * Shared with the cache serializer, which decodes dictionary-encoded columns rather than
   * folding their providers together, so that both report a missing dictionary the same way.
   */
  def lookupDictionary(
      vector: FieldVector,
      providerOpt: Option[DictionaryProvider]): Dictionary = {
    val id = vector.getField.getDictionary.getId
    val dictionary = providerOpt.map(_.lookup(id)).orNull
    if (dictionary == null) {
      throw new SparkException(
        s"Column ${vector.getField.getName} is dictionary encoded with ID $id, but no " +
          "dictionary with that ID was provided")
    }
    dictionary
  }

  /**
   * Field vectors of `batch` paired with the dictionary provider each column was decoded with.
   *
   * [[getBatchFieldVectors]] folds these into one provider covering the whole batch, which is
   * what a single stream over every column needs. Comet's cache serializer keeps the pairing
   * instead: its payload has no schema message to describe a dictionary encoding, so it decodes
   * each such column against the provider that column arrived with.
   *
   * Not every returned vector is `batch`'s own. A large-offset column is replaced by a 32-bit
   * copy and a `ConstantColumnVector` by a materialized one, and the caller releases those, as
   * [[allocatedFor]] tells them apart. A caller that only unloads or closes the vectors it
   * decoded itself would leak them. If a later column fails, the ones already made are closed
   * here before the failure is rethrown.
   */
  def getBatchFieldVectorsWithProviders(
      batch: ColumnarBatch): Seq[(FieldVector, Option[DictionaryProvider])] =
    getBatchFieldVectorsWithProviders(batch, CometArrowAllocator)

  private[comet] def getBatchFieldVectorsWithProviders(
      batch: ColumnarBatch,
      allocator: BufferAllocator): Seq[(FieldVector, Option[DictionaryProvider])] = {
    val rows = batch.numRows()
    // Vectors made here rather than taken from `batch`. The caller releases them with the rest of
    // what it writes, but if a later column fails it never gets them, so they are closed here.
    val made = scala.collection.mutable.ArrayBuffer.empty[FieldVector]
    def keep(vector: FieldVector): FieldVector = {
      made += vector
      vector
    }

    try {
      (0 until batch.numCols()).map { index =>
        batch.column(index) match {
          case a: CometVector =>
            val valueVector = a.getValueVector
            val provider =
              if (valueVector.getField.getDictionary != null) Some(a.getDictionaryProvider)
              else None

            val fieldVector = valueVector match {
              case v: LargeVarCharVector => keep(narrowOffsets(v, allocator))
              case v: LargeVarBinaryVector => keep(narrowOffsets(v, allocator))
              case v =>
                val supported = getFieldVector(v, "serialize")
                if (hasLargeOffsetVector(supported)) keep(narrowOffsets(supported, allocator))
                else supported
            }
            (fieldVector, provider)

          case cv: ConstantColumnVector =>
            // Spark wraps file-source partition columns and other per-batch constants in
            // `ConstantColumnVector`. Materialise to an Arrow vector so the serialisation path
            // doesn't reject the batch. "UTC" is intentional -- see `ConstantColumnVectors`.
            val materialized = keep(
              ConstantColumnVectors
                .materialize(cv, cv.dataType(), rows, s"_const_$index", allocator, "UTC"))
            (materialized, None)

          case c =>
            throw new SparkException(
              s"Comet execution only takes Arrow Arrays, but got ${c.getClass}. " +
                "This typically happens when a Comet scan falls back to Spark due to " +
                "unsupported data types (e.g., complex types like structs, arrays, or maps). " +
                "To resolve this, you can: " +
                "(1) enable spark.comet.scan.allowIncompatible=true to use a compatible native " +
                "scan variant, or " +
                "(2) enable spark.comet.convert.parquet.enabled=true to convert Spark Parquet " +
                "data to Arrow format automatically.")
        }
      }
    } catch {
      case NonFatal(e) =>
        closeAfterFailure(made.toSeq, e)
        throw e
    }
  }

  /**
   * Whether `vector` or any descendant is a 64-bit-offset string or binary vector that must be
   * narrowed to 32-bit offsets before writing.
   */
  private def hasLargeOffsetVector(vector: FieldVector): Boolean = vector match {
    case _: LargeVarCharVector | _: LargeVarBinaryVector => true
    case _ => vector.getChildrenFromFields.asScala.exists(hasLargeOffsetVector)
  }

  private def narrowedField(field: Field): Field = {
    val fieldType = field.getFieldType
    val narrowType = fieldType.getType match {
      case ArrowType.LargeUtf8.INSTANCE => ArrowType.Utf8.INSTANCE
      case ArrowType.LargeBinary.INSTANCE => ArrowType.Binary.INSTANCE
      case other => other
    }
    val narrowedFieldType =
      if (narrowType eq fieldType.getType) {
        fieldType
      } else {
        new FieldType(
          fieldType.isNullable,
          narrowType,
          fieldType.getDictionary,
          fieldType.getMetadata)
      }
    val children = field.getChildren.asScala.map(narrowedField).asJava
    new Field(field.getName, narrowedFieldType, children)
  }

  /**
   * A copy of `source` with every `LargeVarCharVector` and `LargeVarBinaryVector` -- at the top
   * level or nested inside struct, list, or map columns -- narrowed to 32-bit offsets (`Utf8` or
   * `Binary`), while sharing every other buffer with `source`.
   *
   * A PyArrow UDF can hand back a `large_string` or `large_binary` column (directly or inside a
   * nested column), which Comet reads but [[getFieldVector]] does not accept at the top level and
   * which would otherwise keep 64-bit offsets when nested. The column is still `StringType` or
   * `BinaryType`, which Comet otherwise carries as `Utf8` or `Binary`, so it is written in that
   * form. Whatever reads the bytes back then gets the type it plans for, and the batches of one
   * broadcast share a schema whichever offset width each arrived with:
   * [[coalesceBroadcastBatches]] appends them to a root built from the first one's schema, and a
   * native plan reading them takes its input stream's schema from the first one too. Only a
   * vector holding more data than 32-bit offsets can address is refused.
   *
   * Like a materialized `ConstantColumnVector`, the copy is released when the caller clears the
   * vectors it wrote. `source` itself stays with its owner.
   */
  private def narrowOffsets(source: FieldVector, allocator: BufferAllocator): FieldVector = {
    // A nested copy shares every buffer but the narrowed ones with `source`, and Arrow can only
    // share a buffer between allocators under the same root. A top-level vector is fully copied.
    val owner = source match {
      case _: BaseLargeVariableWidthVector => allocator
      case _ if source.getAllocator.getRoot eq allocator.getRoot => allocator
      case _ => source.getAllocator
    }
    val target = narrowedField(source.getField).createVector(owner)
    try {
      populateNarrowed(source, target)
      target
    } catch {
      case NonFatal(e) =>
        target.close()
        throw e
    }
  }

  private def populateNarrowed(source: FieldVector, target: FieldVector): Unit =
    (source, target) match {
      case (large: BaseLargeVariableWidthVector, narrow: BaseVariableWidthVector) =>
        copyNarrowedOffsets(large, narrow)
      case _ =>
        target.loadFieldBuffers(
          new ArrowFieldNode(source.getValueCount.toLong, source.getNullCount.toLong),
          source.getFieldBuffers)
        source.getChildrenFromFields.asScala
          .zip(target.getChildrenFromFields.asScala)
          .foreach { case (srcChild, dstChild) =>
            populateNarrowed(srcChild, dstChild)
          }
    }

  private def copyNarrowedOffsets(
      large: BaseLargeVariableWidthVector,
      narrow: BaseVariableWidthVector): Unit = {
    val numValues = large.getValueCount
    val largeOffsets = large.getOffsetBuffer
    val largeWidth = BaseLargeVariableWidthVector.OFFSET_WIDTH.toLong
    // An empty vector need not have an offset buffer to read.
    val start = if (numValues == 0) 0L else largeOffsets.getLong(0)
    val dataLength =
      if (numValues == 0) 0L else largeOffsets.getLong(numValues * largeWidth) - start
    if (dataLength > Int.MaxValue) {
      throw new SparkException(
        s"Column ${large.getField.getName} holds $dataLength bytes of data, more than 32-bit " +
          "offsets can address")
    }

    narrow.allocateNew(dataLength, numValues)
    if (numValues > 0) {
      // An Arrow Java vector has no array offset, so validity bit i belongs to value i even when
      // the offsets start past zero, and the bitmap is copied from bit 0.
      val validityBytes = BitVectorHelper.getValidityBufferSizeFromCount(numValues).toLong
      narrow.getValidityBuffer.setBytes(0, large.getValidityBuffer, 0, validityBytes)
      val offsets = narrow.getOffsetBuffer
      (0 to numValues).foreach { i =>
        val offset = largeOffsets.getLong(i * largeWidth) - start
        offsets.setInt(i.toLong * BaseVariableWidthVector.OFFSET_WIDTH, offset.toInt)
      }
      narrow.getDataBuffer.setBytes(0, large.getDataBuffer, start, dataLength)
    }
    // setValueCount overwrites every value after lastSet with an empty one, so mark them all
    // as written.
    narrow.setLastSet(numValues - 1)
    narrow.setValueCount(numValues)
  }

  /** Whether [[getFieldVector]] accepts this vector, without throwing to find out. */
  def isSupportedFieldVector(valueVector: ValueVector): Boolean = valueVector match {
    case _: BitVector | _: TinyIntVector | _: SmallIntVector | _: IntVector | _: BigIntVector |
        _: Float4Vector | _: Float8Vector | _: VarCharVector | _: DecimalVector |
        _: DateDayVector | _: TimeStampMicroTZVector | _: VarBinaryVector |
        _: FixedSizeBinaryVector | _: TimeStampMicroVector | _: StructVector | _: ListVector |
        _: MapVector | _: NullVector | _: TimeNanoVector =>
      true
    case _ => false
  }

  def getFieldVector(valueVector: ValueVector, reason: String): FieldVector = {
    if (isSupportedFieldVector(valueVector)) {
      valueVector.asInstanceOf[FieldVector]
    } else {
      throw new SparkException(s"Unsupported Arrow Vector for $reason: ${valueVector.getClass}")
    }
  }
}
