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

package org.apache.comet.vector

import java.io.IOException
import java.nio.file.{Files, Paths}
import java.util.Collections
import java.util.concurrent.{FutureTask, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

import scala.util.Using

import org.scalatest.funsuite.AnyFunSuite

import org.apache.arrow.c.{ArrowArray, ArrowArrayStream, ArrowSchema, Data}
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.{IntVector, VarCharVector}
import org.apache.arrow.vector.dictionary.Dictionary
import org.apache.arrow.vector.dictionary.DictionaryProvider.MapDictionaryProvider
import org.apache.arrow.vector.ipc.ArrowReader
import org.apache.arrow.vector.types.pojo.{ArrowType, DictionaryEncoding, Field, FieldType, Schema}

class CometCDataSuite extends AnyFunSuite {
  // Maven points java.io.tmpdir at target/tmp. This suite can run before Spark creates it,
  // and the default Arrow loader needs it to extract its library on the first export.
  Files.createDirectories(Paths.get(System.getProperty("java.io.tmpdir")))

  private class Source(alloc: RootAllocator, fail: Boolean) extends ArrowReader(alloc) {
    val closes = new AtomicInteger()
    private var emitted = false

    override def bytesRead(): Long = 0L

    override def readSchema(): Schema =
      new Schema(Collections.singletonList(Field.nullable("id", new ArrowType.Int(32, true))))

    override def closeReadSource(): Unit = {
      closes.incrementAndGet()
      ()
    }

    override def loadNextBatch(): Boolean = {
      if (fail) throw new IOException("stream read failed")
      if (emitted) return false
      val root = getVectorSchemaRoot
      root.allocateNew()
      root.getVector(0).asInstanceOf[IntVector].setSafe(0, 42)
      root.setRowCount(1)
      emitted = true
      true
    }
  }

  test("an imported stream owns its callbacks after it moves to another thread") {
    Using.resource(new RootAllocator()) { allocator =>
      val source = new Source(allocator, fail = false)
      val stream = ArrowArrayStream.allocateNew(allocator)
      Data.exportArrayStream(allocator, source, stream)
      val task = new FutureTask[Unit](() => {
        Using.resource(Data.importArrayStream(allocator, stream)) { reader =>
          assert(reader.loadNextBatch())
          val root = reader.getVectorSchemaRoot
          assert(root.getRowCount == 1)
          assert(root.getVector(0).asInstanceOf[IntVector].get(0) == 42)
          assert(!reader.loadNextBatch())
          ()
        }
      })
      new Thread(task).start()
      task.get(30, TimeUnit.SECONDS)
      assert(source.closes.get() == 1)
      assert(allocator.getAllocatedMemory == 0L)
    }
  }

  test("an error survives the stream callback and closing the stream releases its reader") {
    Using.resource(new RootAllocator()) { allocator =>
      val source = new Source(allocator, fail = true)
      val stream = ArrowArrayStream.allocateNew(allocator)
      Data.exportArrayStream(allocator, source, stream)
      Using.resource(Data.importArrayStream(allocator, stream)) { reader =>
        val e = intercept[IOException](reader.loadNextBatch())
        assert(e.getMessage.contains("stream read failed"))
      }
      assert(source.closes.get() == 1)
      assert(allocator.getAllocatedMemory == 0L)
    }
  }

  test("releasing a dictionary export releases dictionary data and schema exactly once") {
    Using.resource(new RootAllocator()) { allocator =>
      val keyType = new ArrowType.Int(32, true)
      val encoding = new DictionaryEncoding(11L, false, keyType)
      val keys = new IntVector("keys", new FieldType(true, keyType, encoding), allocator)
      val values = new VarCharVector("values", allocator)
      val provider = new MapDictionaryProvider(new Dictionary(values, encoding))
      Using.resources(
        keys,
        provider,
        ArrowArray.allocateNew(allocator),
        ArrowSchema.allocateNew(allocator)) { (indices, dictionaries, array, schema) =>
        indices.allocateNew(1)
        indices.setSafe(0, 0)
        indices.setValueCount(1)
        values.allocateNew()
        values.setSafe(0, Array[Byte](42))
        values.setValueCount(1)
        Data.exportVector(allocator, indices, dictionaries, array, schema)
        assert(array.snapshot().dictionary != 0L)
        assert(schema.snapshot().dictionary != 0L)
        array.release()
        schema.release()
        assert(array.snapshot().release == 0L)
        assert(schema.snapshot().release == 0L)
        array.release()
        schema.release()
      }
      assert(allocator.getAllocatedMemory == 0L)
    }
  }
}
