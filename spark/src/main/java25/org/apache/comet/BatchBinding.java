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

package org.apache.comet;

import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.SymbolLookup;
import java.lang.invoke.MethodHandle;

import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowSchema;

import static java.lang.foreign.ValueLayout.ADDRESS;
import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;

final class BatchBinding extends NativeBase implements AutoCloseable {
  // Resolve the same library loaded by NativeBase. A second copy cannot own this plan.
  private static final MethodHandle NEXT =
      Linker.nativeLinker()
          .downcallHandle(
              SymbolLookup.loaderLookup()
                  .find("comet_execute_plan_v1")
                  .orElseThrow(() -> new UnsatisfiedLinkError("Missing comet_execute_plan_v1")),
              FunctionDescriptor.of(
                  JAVA_LONG, JAVA_INT, JAVA_INT, JAVA_LONG, ADDRESS, ADDRESS, JAVA_INT));

  private final Arena arena;
  private final MemorySegment arrays;
  private final MemorySegment schemas;
  private final int columns;

  private static void raiseError(long plan) {
    FfmDowncalls.invoke(BatchBinding.class, "raiseError", plan);
  }

  BatchBinding(Native nativeLib, int columns) {
    FfmDowncalls.requireLoaded();
    this.columns = columns;
    // Task completion can release the iterator on a different thread.
    arena = Arena.ofShared();
    try {
      long bytes = Math.multiplyExact(8L, columns);
      MemorySegment table = arena.allocate(Math.max(8, 2 * bytes), 8);
      arrays = table.asSlice(0, bytes);
      schemas = table.asSlice(bytes, bytes);
    } catch (Throwable failure) {
      arena.close();
      throw failure;
    }
  }

  long execute(int stage, int partition, long plan, ArrowArray[] data, ArrowSchema[] types) {
    if (data.length != columns || types.length != columns) {
      throw new IllegalArgumentException("Mismatched Comet output columns");
    }
    for (int i = 0; i < columns; i++) {
      arrays.setAtIndex(JAVA_LONG, i, data[i].memoryAddress());
      schemas.setAtIndex(JAVA_LONG, i, types[i].memoryAddress());
    }

    final long rows;
    try {
      rows = (long) NEXT.invokeExact(stage, partition, plan, arrays, schemas, columns);
    } catch (RuntimeException | Error e) {
      throw e;
    } catch (Throwable e) {
      throw new IllegalStateException("Comet FFM invocation failed", e);
    }
    if (rows == -2L) {
      // The plan owns a pending error until the JVM consumes it or the plan is released.
      raiseError(plan);
      throw new IllegalStateException("Comet FFM execution failed without an exception");
    }
    if (rows < -1L) {
      throw new IllegalStateException("Invalid Comet FFM plan handle");
    }
    return rows;
  }

  @Override
  public void close() {
    arena.close();
  }
}
