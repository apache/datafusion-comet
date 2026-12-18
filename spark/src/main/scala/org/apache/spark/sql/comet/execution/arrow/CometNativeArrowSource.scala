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

package org.apache.spark.sql.comet.execution.arrow

import java.util.concurrent.ConcurrentHashMap

import scala.jdk.CollectionConverters._
import scala.reflect.ClassTag

import org.apache.arrow.c.{ArrowArrayStream, Data}
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.{VectorLoader, VectorSchemaRoot, VectorUnloader}
import org.apache.arrow.vector.dictionary.Dictionary
import org.apache.arrow.vector.ipc.ArrowReader
import org.apache.arrow.vector.types.pojo.{Field, FieldType, Schema}
import org.apache.spark.TaskContext
import org.apache.spark.internal.Logging
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.comet.util.Utils
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.vectorized.ColumnarBatch

import org.apache.comet.CometArrowAllocator
import org.apache.comet.vector.{CometDictionaryVector, CometVector, NativeUtil}

/**
 * A Comet operator that produces its output as Arrow data, consumable either as JVM
 * `ColumnarBatch`es (`doExecuteColumnar`) or, when the consumer is a Comet native executor,
 * directly as the Arrow C Stream Interface (`doExecuteAsArrowStream`), skipping the intermediate
 * `RDD[ColumnarBatch]` layer.
 *
 * Implementors supply only [[mapToReaders]] (their source RDD + per-partition `ArrowReader`); the
 * two execution paths here differ solely in whether each partition's reader is drained into
 * `ColumnarBatch`es or exported as a stream.
 */
trait CometNativeArrowSource extends SparkPlan {

  /**
   * Build this operator's per-partition `ArrowReader` and hand it to `consume`, returning the
   * output RDD. `consume` is provided by this trait: `CometArrowStream.readerBatchIter` for the
   * JVM columnar path, `CometArrowStream.stream` for the native C Stream path.
   */
  protected def mapToReaders[T: ClassTag](
      consume: (String, BufferAllocator => ArrowReader) => Iterator[T]): RDD[T]

  override protected def doExecuteColumnar(): RDD[ColumnarBatch] =
    mapToReaders(CometArrowStream.readerBatchIter)

  /**
   * The output as one Arrow C stream per partition. `wrapReader` may wrap the partition's reader
   * before it is exported, to observe the batches native pulls.
   */
  def doExecuteAsArrowStream(
      wrapReader: (BufferAllocator, ArrowReader) => ArrowReader = (_, reader) => reader)
      : RDD[ArrowArrayStream] =
    mapToReaders((name, readerFactory) =>
      CometArrowStream.stream(name, allocator => wrapReader(allocator, readerFactory(allocator))))
}

object CometArrowStream extends Logging {

  /**
   * Native side asserts `Timestamp(Microsecond, Some("UTC"))` regardless of session timezone;
   * Spark's internal timestamp representation is always UTC microseconds anyway, and a non-UTC
   * timezone here would only show up as schema metadata that breaks Arrow RowConverter
   * validation. See COMET-2720.
   */
  val NATIVE_TIMEZONE: String = "UTC"

  /**
   * Wrap `iter`, invoking `onNext` with each element before yielding it. Used to drive SQL
   * metrics off the reader input without a bespoke iterator class per operator.
   */
  def countingIterator[T](iter: Iterator[T], onNext: T => Unit): Iterator[T] =
    new Iterator[T] {
      override def hasNext: Boolean = iter.hasNext
      override def next(): T = {
        val elem = iter.next()
        onNext(elem)
        elem
      }
    }

  /**
   * Wrap an `RDD[ColumnarBatch]` whose batches are Arrow-backed into an `RDD[ArrowArrayStream]`.
   */
  def wrapColumnarBatchRDD(
      rdd: RDD[ColumnarBatch],
      sparkSchema: StructType,
      timeZoneId: String,
      name: String): RDD[ArrowArrayStream] = {
    // Arrow `Schema` is not Serializable; only Spark's `StructType` is. Build the Arrow schema
    // inside the per-task body so the closure cleaner doesn't try to ship a Schema across.
    rdd.mapPartitionsInternal { batchIter =>
      val expected = Utils.toArrowSchema(sparkSchema, timeZoneId)
      val (arrowSchema, iter) = reconcileStreamSchema(name, expected, batchIter)
      stream(name, allocator => new ColumnarBatchArrowReader(allocator, arrowSchema, iter))
    }
  }

  /**
   * Wrap a single per-partition `Iterator[ColumnarBatch]` (Arrow-backed) and return the exported
   * `ArrowArrayStream`. For callers outside `CometExecRDD` that hand a JNI input slot directly to
   * a `CometExecIterator`.
   */
  def fromColumnarBatchIter(
      iter: Iterator[ColumnarBatch],
      sparkSchema: StructType,
      timeZoneId: String,
      name: String): ArrowArrayStream = {
    val expected = Utils.toArrowSchema(sparkSchema, timeZoneId)
    val (arrowSchema, reconciled) = reconcileStreamSchema(name, expected, iter)
    stream(name, allocator => new ColumnarBatchArrowReader(allocator, arrowSchema, reconciled))
      .next()
  }

  /**
   * Build the `inputObjects` array that `CometExecIterator` / `CometExec.getCometIterator` pass
   * to native `createPlan`, for the common case of a single scan input fed by one per-partition
   * `Iterator[ColumnarBatch]`. The iterator is exported to one `ArrowArrayStream` (Arrow C
   * Stream) and boxed as the lone element, using the native timezone.
   */
  def inputObjects(
      iter: Iterator[ColumnarBatch],
      sparkSchema: StructType,
      name: String): Array[Object] =
    Array[Object](fromColumnarBatchIter(iter, sparkSchema, NATIVE_TIMEZONE, name))

  /**
   * Build the stream's advertised Arrow schema from the actual `CometVector` types in the first
   * batch, not from `expected` (which derives from the consumer's Spark-declared types). Native
   * operators like `ScanExec` already cast their input to the declared scan-input schema in
   * `build_record_batch`, so the truthful schema lets that cast actually fire. Advertising
   * `expected` instead silently mislabels Int32 buffers as Int64 (and similar) and corrupts on
   * import.
   *
   * If the first batch's column types differ from `expected` in their `DataType` (timezone-only
   * differences on `Timestamp` are ignored), log one warning naming the operator, column, and
   * type drift; the cast happens transparently downstream in native.
   */
  private[arrow] def reconcileStreamSchema(
      name: String,
      expected: Schema,
      iter: Iterator[ColumnarBatch]): (Schema, Iterator[ColumnarBatch]) = {
    val buffered = iter.buffered
    if (!buffered.hasNext) {
      // Empty partition: keep the consumer-declared schema; consumer can still build its plan.
      return (expected, buffered)
    }
    val first = buffered.head
    val expectedFields = expected.getFields
    val actualFields = (0 until first.numCols()).map { i =>
      val col = first.column(i) match {
        case c: CometVector => c
        case other =>
          throw new IllegalStateException(
            s"$name expects CometVector type, but column $i is a ${other.getClass.getName}")
      }

      // The Arrow C Stream exports the producer's actual Arrow schema. If the
      // consumer-declared schema has fewer fields, fall back to the producer's
      // field and synthesize a non-null field name, since Arrow Field names cannot
      // be null.
      val expectedField =
        if (i < expectedFields.size()) {
          expectedFields.get(i)
        } else {
          val raw = col.getValueVector.getField
          new Field(s"_c$i", raw.getFieldType, raw.getChildren)
        }

      actualFieldOf(col, expectedField)
    }
    val mismatches = actualFields.zip(expectedFields.asScala).zipWithIndex.collect {
      case ((actual, exp), idx) if actual.getType != exp.getType =>
        s"col[$idx] '${exp.getName}': expected ${exp.getType}, child produced ${actual.getType}"
    }
    if (mismatches.nonEmpty) {
      logWarning(
        s"CometArrowStream '$name' input schema mismatch: ${mismatches.mkString("; ")}. " +
          "Native ScanExec will cast at the boundary. This usually means a DataFusion-Spark " +
          "function declares a different return type than Spark catalyst.")
    }
    (new Schema(actualFields.asJava), buffered)
  }

  /**
   * The Arrow field that this column's buffers will look like once unloaded. For a
   * `CometDictionaryVector`, [[ColumnarBatchArrowReader]] decodes it via
   * `DictionaryEncoder.decode` before unloading, so the wire-level field is the dictionary's
   * *value* type, not `Dictionary<index, value>`. For everything else, use the underlying value
   * vector's field.
   *
   * Field name and metadata come from `expected` so that consumers indexing by name keep working.
   * Nullability is the union of the two: a CometVector that happens to hold no nulls in this
   * batch can still be nullable per Spark's contract (the next batch may have one), and a column
   * whose actual buffer carries validity bits must stay nullable even if Spark thought otherwise.
   * Taking only `raw.isNullable` here would advertise non-nullable when the next batch does carry
   * a null and crash native validation. Both inputs are borrowed and unchanged; the returned
   * field owns no buffers. Missing dictionary metadata or provider entries propagate the shared
   * accessor's named column error.
   */
  private def actualFieldOf(col: CometVector, expected: Field): Field = {
    val raw = col match {
      case d: CometDictionaryVector =>
        d.getDictionary.getVector.getField
      case _ => col.getValueVector.getField
    }
    val nullable = expected.isNullable || raw.isNullable
    val fieldType =
      new FieldType(nullable, raw.getType, raw.getDictionary, expected.getMetadata)
    new Field(expected.getName, fieldType, raw.getChildren)
  }

  /**
   * Allocate a child allocator, build a reader, export it as an `ArrowArrayStream`, and register
   * task-completion cleanup. Returns a single-element iterator so this composes with
   * `RDD.mapPartitionsInternal`.
   *
   * Close ordering: when native drops its `RecordBatchStreamReader`, the C release callback fires
   * synchronously into `ExportedArrayStreamPrivateData.close` -> `reader.close` -> the VSR's
   * buffers are released. The task-completion listener registered here runs strictly after that
   * (Spark fires listeners in reverse registration order, and the listener that drops the native
   * plan is registered later by `CometExecIterator`), so `allocator.close` finds zero outstanding
   * bytes.
   *
   * Native takes the stream on the plan's first `executePlan`. The listener releases a stream
   * native never took (plan creation failed, the consumer was never polled, the task failed
   * first, or planning failed before reaching this input) itself: `ArrowArrayStream.close` alone
   * frees only the C struct, leaving the reader open and pinned for the life of the executor by
   * the JNI global ref that arrow-java holds on the stream's private data. Taking the stream
   * leaves a null release callback in the JVM's struct, and arrow-java's `release` skips a null
   * callback, so a stream native took is still released only once.
   *
   * The reader is wrapped so that what it throws while native pulls a batch stays available to
   * [[inputFailure]] until the task completes.
   */
  def stream(
      name: String,
      readerFactory: BufferAllocator => ArrowReader): Iterator[ArrowArrayStream] = {
    val context = TaskContext.get()
    val allocator = CometArrowAllocator.newChildAllocator(name, 0, Long.MaxValue)
    var reader: FailureRecordingReader = null
    var arrowStream: ArrowArrayStream = null
    try {
      reader = new FailureRecordingReader(allocator, readerFactory(allocator))
      arrowStream = ArrowArrayStream.allocateNew(allocator)
      Data.exportArrayStream(allocator, reader, arrowStream)
    } catch {
      case t: Throwable =>
        // Roll back partial setup before rethrowing -- nothing has been registered with
        // TaskContext yet, so without this the allocator (and possibly the reader/stream) leaks.
        closeQuietly(arrowStream)
        closeQuietly(reader)
        closeQuietly(allocator)
        throw t
    }
    if (context != null) {
      val streamRef = arrowStream
      exportedReaders.put(streamRef, reader)
      context.addTaskCompletionListener[Unit] { _ =>
        exportedReaders.remove(streamRef)
        // Release before close: `close` frees the struct that `release` reads.
        streamRef.release()
        streamRef.close()
        allocator.close()
      }
    }
    Iterator.single(arrowStream)
  }

  /**
   * The reader behind each stream exported by [[stream]] whose task has not completed yet, keyed
   * by the stream object that its consumer holds as an input.
   */
  private val exportedReaders = new ConcurrentHashMap[ArrowArrayStream, FailureRecordingReader]()

  /**
   * What the reader behind `stream` threw while native pulled a batch from it, if anything. Arrow
   * Java's exported stream catches that throwable and hands native only its text, so the native
   * plan fails with a `CometNativeException` built from the text. The throwable itself is what
   * the task would have thrown without Comet, so the plan's consumer rethrows it instead.
   */
  def inputFailure(stream: ArrowArrayStream): Option[Throwable] =
    Option(exportedReaders.get(stream)).flatMap(reader => Option(reader.failure))

  /**
   * Forwards everything to `reader`, keeping the first throwable its `loadNextBatch` throws for
   * [[inputFailure]]. Its own `ArrowReader` state is never initialized: every method that the
   * stream exporter calls is forwarded, and so is `close`.
   */
  private final class FailureRecordingReader(allocator: BufferAllocator, reader: ArrowReader)
      extends ArrowReader(allocator) {

    @volatile var failure: Throwable = _

    override def loadNextBatch(): Boolean =
      try reader.loadNextBatch()
      catch {
        case t: Throwable =>
          if (failure == null) failure = t
          throw t
      }

    override def getVectorSchemaRoot(): VectorSchemaRoot = reader.getVectorSchemaRoot()

    override def getDictionaryVectors(): java.util.Map[java.lang.Long, Dictionary] =
      reader.getDictionaryVectors()

    override def lookup(id: Long): Dictionary = reader.lookup(id)

    override def getDictionaryIds(): java.util.Set[java.lang.Long] = reader.getDictionaryIds()

    override def bytesRead(): Long = reader.bytesRead()

    override def close(): Unit = reader.close()

    override def close(closeReadSource: Boolean): Unit = reader.close(closeReadSource)

    override protected def closeReadSource(): Unit = ()

    override protected def readSchema(): Schema = reader.getVectorSchemaRoot().getSchema
  }

  /** Close a resource, swallowing any error, for use in rollback paths. Null-safe. */
  private def closeQuietly(c: AutoCloseable): Unit = {
    if (c != null) {
      try c.close()
      catch { case _: Throwable => () }
    }
  }

  /**
   * Drive an `ArrowReader` from a per-task body and emit `ColumnarBatch`es with independent
   * vectors retaining the reader's buffers. Batches remain valid until the iterator advances;
   * closing a batch does not close the reader's reusable vectors. The supplied factory builds the
   * reader against a fresh child allocator; both close at task completion. This is the non-native
   * consumer path (`doExecuteColumnar`) -- the native consumer path uses [[stream]] to export
   * instead.
   */
  def readerBatchIter(
      name: String,
      readerFactory: BufferAllocator => ArrowReader): Iterator[ColumnarBatch] = {
    val context = TaskContext.get()
    val allocator = CometArrowAllocator.newChildAllocator(name, 0, Long.MaxValue)
    val reader =
      try readerFactory(allocator)
      catch {
        case t: Throwable =>
          closeQuietly(allocator)
          throw t
      }
    var batchRoot: VectorSchemaRoot = null
    def closeBatchRoot(): Unit = {
      if (batchRoot != null) {
        batchRoot.close()
        batchRoot = null
      }
    }
    if (context != null) {
      context.addTaskCompletionListener[Unit] { _ =>
        try closeBatchRoot()
        finally {
          try reader.close()
          finally allocator.close()
        }
      }
    }
    new Iterator[ColumnarBatch] {
      // Lazily prefetch one batch so `hasNext` can answer without consuming.
      private var loaded: Boolean = false
      private var hasMore: Boolean = false

      private def ensureLoaded(): Unit = {
        if (!loaded) {
          closeBatchRoot()
          hasMore = reader.loadNextBatch()
          loaded = true
        }
      }

      override def hasNext: Boolean = {
        ensureLoaded()
        hasMore
      }

      override def next(): ColumnarBatch = {
        ensureLoaded()
        if (!hasMore) {
          throw new NoSuchElementException("No more batches")
        }
        loaded = false
        val root = reader.getVectorSchemaRoot
        batchRoot = VectorSchemaRoot.create(root.getSchema, allocator)
        val recordBatch = new VectorUnloader(root).getRecordBatch
        try new VectorLoader(batchRoot).load(recordBatch)
        finally recordBatch.close()
        NativeUtil.rootAsBatch(batchRoot)
      }
    }
  }
}
