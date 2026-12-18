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

package org.apache.arrow.c;

import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemorySegment;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.arrow.c.ArrayExporter.ExportedArrayPrivateData;
import org.apache.arrow.c.ArrayStreamExporter.ExportedArrayStreamPrivateData;
import org.apache.arrow.c.SchemaExporter.ExportedSchemaPrivateData;
import org.apache.arrow.c.jni.CDataJniException;
import org.apache.arrow.c.jni.PrivateData;

import static java.lang.foreign.ValueLayout.ADDRESS;
import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;

/**
 * Java 25 implementation of the Arrow C Data and C Stream callbacks. This lives beside the Arrow
 * exporters to access their package-private state without reflection.
 */
public abstract class CometCData {
  private static final Linker LINKER = Linker.nativeLinker();
  private static final FunctionDescriptor RELEASE = FunctionDescriptor.ofVoid(ADDRESS);
  private static final FunctionDescriptor READ = FunctionDescriptor.of(JAVA_INT, ADDRESS, ADDRESS);
  private static final FunctionDescriptor ERROR = FunctionDescriptor.of(ADDRESS, ADDRESS);
  private static final MethodHandle RELEASE_NATIVE = LINKER.downcallHandle(RELEASE);
  private static final MethodHandle READ_NATIVE = LINKER.downcallHandle(READ);
  private static final MethodHandle ERROR_NATIVE = LINKER.downcallHandle(ERROR);

  // AIDEV-NOTE: Consumers move descriptors by value and release them on arbitrary threads. Keep
  // the owner alive by its opaque private_data token, never by the original struct address.
  private static final AtomicLong NEXT_ID = new AtomicLong();
  private static final ConcurrentHashMap<Long, PrivateData> OWNERS = new ConcurrentHashMap<>();

  // In all three 64-bit Arrow structs the final two words are release and private_data.
  private static final int ARRAY = 80;
  private static final int SCHEMA = 72;
  private static final int STREAM = 40;
  private static final MemorySegment RELEASE_ARRAY = stub("dropArray", RELEASE);
  private static final MemorySegment RELEASE_SCHEMA = stub("dropSchema", RELEASE);
  private static final MemorySegment RELEASE_STREAM = stub("dropStream", RELEASE);
  private static final MemorySegment GET_SCHEMA = stub("getSchema", READ);
  private static final MemorySegment GET_NEXT = stub("getNext", READ);
  private static final MemorySegment GET_LAST_ERROR = stub("getLastError", ERROR);

  protected CometCData() {
    if (ADDRESS.byteSize() != Long.BYTES) {
      throw new UnsupportedOperationException("Comet requires the 64-bit Arrow C Data ABI");
    }
  }

  private static MemorySegment stub(String name, FunctionDescriptor signature) {
    try {
      MethodHandle target =
          MethodHandles.lookup().findStatic(CometCData.class, name, signature.toMethodType());
      return LINKER.upcallStub(target, signature, Arena.global());
    } catch (ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  private static MemorySegment view(long address, int size) {
    if (address == 0) {
      throw new IllegalArgumentException("Null Arrow struct");
    }
    return MemorySegment.ofAddress(address).reinterpret(size);
  }

  private static void export(MemorySegment struct, PrivateData owner, MemorySegment release) {
    long id = NEXT_ID.incrementAndGet();
    OWNERS.put(id, owner);
    try {
      struct.set(JAVA_LONG, struct.byteSize() - 8, id);
      struct.set(ADDRESS, struct.byteSize() - 16, release);
    } catch (Throwable failure) {
      OWNERS.remove(id);
      throw failure;
    }
  }

  public final void exportArray(long address, PrivateData owner) {
    export(view(address, ARRAY), owner, RELEASE_ARRAY);
  }

  public final void exportSchema(long address, PrivateData owner) {
    export(view(address, SCHEMA), owner, RELEASE_SCHEMA);
  }

  public final void exportArrayStream(long address, PrivateData owner) {
    MemorySegment stream = view(address, STREAM);
    stream.set(ADDRESS, 0, GET_SCHEMA);
    stream.set(ADDRESS, 8, GET_NEXT);
    stream.set(ADDRESS, 16, GET_LAST_ERROR);
    export(stream, new Stream((ExportedArrayStreamPrivateData) owner), RELEASE_STREAM);
  }

  public final void releaseArray(long address) {
    release(address, ARRAY, RELEASE_ARRAY);
  }

  public final void releaseSchema(long address) {
    release(address, SCHEMA, RELEASE_SCHEMA);
  }

  public final void releaseArrayStream(long address) {
    release(address, STREAM, RELEASE_STREAM);
  }

  private static void release(long address, int size, MemorySegment localCallback) {
    MemorySegment struct = view(address, size);
    MemorySegment callback = struct.get(ADDRESS, size - 16);
    if (callback.address() == 0) {
      return;
    }
    if (callback.address() == localCallback.address()) {
      drop(struct, size);
      return;
    }
    try {
      RELEASE_NATIVE.invokeExact(callback, struct);
    } catch (Throwable failure) {
      throw new IllegalStateException("Failed to release Arrow struct", failure);
    }
  }

  private static void dropArray(MemorySegment struct) {
    drop(struct, ARRAY);
  }

  private static void dropSchema(MemorySegment struct) {
    drop(struct, SCHEMA);
  }

  private static void dropStream(MemorySegment struct) {
    drop(struct, STREAM);
  }

  // AIDEV-NOTE: No Throwable may leave an FFM upcall. Arrow release has no error return channel.
  private static void drop(MemorySegment pointer, int size) {
    try {
      MemorySegment struct = pointer.reinterpret(size);
      struct.set(ADDRESS, size - 16, MemorySegment.NULL);
      long id = struct.get(JAVA_LONG, size - 8);
      struct.set(JAVA_LONG, size - 8, 0L);
      try (PrivateData owner = OWNERS.remove(id)) {
        // Arrow's close() frees the storage of the child structs, not the buffers they own.
        if (owner instanceof ExportedArrayPrivateData data) {
          dropChildren(data.children, data.dictionary);
        } else if (owner instanceof ExportedSchemaPrivateData data) {
          dropChildren(data.children, data.dictionary);
        }
      }
    } catch (Throwable failure) {
      try {
        System.getLogger(CometCData.class.getName())
            .log(System.Logger.Level.WARNING, "Arrow release failed", failure);
      } catch (Throwable ignored) {
        // A failed logger cannot be allowed to unwind through native code either.
      }
    }
  }

  private static void dropChildren(List<? extends BaseStruct> children, BaseStruct dictionary) {
    if (children != null) {
      children.forEach(BaseStruct::release);
    }
    if (dictionary != null) {
      dictionary.release();
    }
  }

  private static final class Stream implements PrivateData {
    private final ExportedArrayStreamPrivateData source;
    private Arena errorStorage;
    private MemorySegment error = MemorySegment.NULL;

    Stream(ExportedArrayStreamPrivateData source) {
      this.source = source;
    }

    private void clearError() {
      if (errorStorage != null) {
        error = MemorySegment.NULL;
        errorStorage.close();
        errorStorage = null;
      }
    }

    int read(long address, boolean schema) {
      clearError();
      int status = schema ? source.getSchema(address) : source.getNext(address);
      if (status != 0 && source.lastError != null) {
        // The C string must remain valid until the next operation on the stream or its release.
        errorStorage = Arena.ofShared();
        error = errorStorage.allocate(source.lastError.length + 1L);
        error.asSlice(0, source.lastError.length).copyFrom(MemorySegment.ofArray(source.lastError));
      }
      return status;
    }

    @Override
    public void close() {
      clearError();
      source.close();
    }
  }

  private static Stream source(MemorySegment stream) {
    return (Stream) OWNERS.get(stream.reinterpret(STREAM).get(JAVA_LONG, STREAM - 8));
  }

  private static int getSchema(MemorySegment stream, MemorySegment out) {
    try {
      return source(stream).read(out.address(), true);
    } catch (Throwable failure) {
      return 5; // EIO
    }
  }

  private static int getNext(MemorySegment stream, MemorySegment out) {
    try {
      return source(stream).read(out.address(), false);
    } catch (Throwable failure) {
      return 5; // EIO
    }
  }

  private static MemorySegment getLastError(MemorySegment stream) {
    try {
      return source(stream).error;
    } catch (Throwable failure) {
      return MemorySegment.NULL;
    }
  }

  public final void getSchemaArrayStream(long stream, long out) throws CDataJniException {
    read(stream, out, 0);
  }

  public final void getNextArrayStream(long stream, long out) throws CDataJniException {
    read(stream, out, 8);
  }

  private static void read(long address, long out, int offset) throws CDataJniException {
    MemorySegment stream = view(address, STREAM);
    if (stream.get(ADDRESS, STREAM - 16).address() == 0) {
      throw new CDataJniException(22, "Arrow stream has been released");
    }
    MemorySegment callback = stream.get(ADDRESS, offset);
    if (callback.address() == 0 || out == 0) {
      throw new CDataJniException(22, "Invalid Arrow stream callback or output");
    }
    try {
      int status = (int) READ_NATIVE.invokeExact(callback, stream, MemorySegment.ofAddress(out));
      if (status != 0) {
        MemorySegment getError = stream.get(ADDRESS, 16);
        MemorySegment error =
            getError.address() == 0
                ? MemorySegment.NULL
                : (MemorySegment) ERROR_NATIVE.invokeExact(getError, stream);
        throw new CDataJniException(
            status,
            error.address() == 0
                ? "Arrow stream read failed"
                : error.reinterpret(Integer.MAX_VALUE).getString(0));
      }
    } catch (CDataJniException e) {
      throw e;
    } catch (Throwable failure) {
      throw new IllegalStateException("Failed to invoke Arrow stream callback", failure);
    }
  }
}
