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

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.ipc.ArrowReader
import org.apache.arrow.vector.types.pojo.Schema
import org.apache.spark.sql.catalyst.InternalRow

/**
 * `ArrowReader` over an iterator of Spark `InternalRow`s, writing up to `maxRecordsPerBatch` rows
 * per call into the reader's stable VSR via `ArrowWriter`, or fewer if a column's offsets would
 * otherwise pass `maxOffset`, the largest Arrow can address. `onRows` is told each batch's row
 * count, so a metric need not wrap the row iterator and pay a call per row.
 *
 * `ArrowWriter.create` calls `vector.allocateNew`, which releases any prior buffers and allocates
 * fresh ones. This is required for FFI safety: previously-exported batches retain their buffers
 * via the C release callback, so reusing those buffers in place would corrupt native consumers
 * still holding the prior batch.
 */
private[comet] class RowArrowReader(
    allocator: BufferAllocator,
    arrowSchema: Schema,
    rowIter: Iterator[InternalRow],
    maxRecordsPerBatch: Int,
    onConversionNs: Long => Unit = _ => (),
    onRows: Int => Unit = _ => (),
    maxOffset: Int = Int.MaxValue)
    extends ArrowReader(allocator) {

  require(maxRecordsPerBatch > 0, "Maximum records per batch must be positive")

  private val rows = new RowSource(rowIter)

  override protected def readSchema(): Schema = arrowSchema

  override def bytesRead(): Long = 0L

  override protected def closeReadSource(): Unit = ()

  override def loadNextBatch(): Boolean = {
    prepareLoadNextBatch()

    if (!rows.hasNext) {
      return false
    }

    val startNs = System.nanoTime()
    val writer = ArrowWriter.create(getVectorSchemaRoot, maxRecordsPerBatch, maxOffset)
    val rowCount = rows.writeTo(writer, maxRecordsPerBatch)
    writer.finish()
    onConversionNs(System.nanoTime() - startNs)
    onRows(rowCount)
    true
  }
}

/**
 * Spark rows to write into successive Arrow batches. Spark reuses its rows, so one that did not
 * fit in a batch is held here, without advancing `rowIter`, until the next batch takes it.
 */
private[arrow] class RowSource(rowIter: Iterator[InternalRow]) {
  private var held: InternalRow = _

  def hasNext: Boolean = held != null || rowIter.hasNext

  /** Writes rows until there are `maxRows` or `writer` is full, and returns how many. */
  def writeTo(writer: ArrowWriter, maxRows: Int): Int = {
    var row = held
    held = null
    var rowCount = 0
    while (rowCount < maxRows && held == null && (row != null || rowIter.hasNext)) {
      if (row == null) {
        row = rowIter.next()
      }
      if (writer.tryWrite(row)) {
        row = null
        rowCount += 1
      } else {
        held = row
      }
    }
    rowCount
  }
}
