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
import java.lang.invoke.MethodHandles;
import java.lang.reflect.Array;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import static java.lang.foreign.ValueLayout.ADDRESS;
import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;
import static java.lang.invoke.MethodType.methodType;

/** The Java side of Comet's v1 callback ABI. Object references are opaque 64-bit handles. */
public final class FfmCallbacks {
  static final FunctionDescriptor ABI =
      FunctionDescriptor.of(
          JAVA_LONG,
          JAVA_LONG,
          JAVA_LONG,
          JAVA_LONG,
          JAVA_LONG,
          JAVA_LONG,
          JAVA_LONG,
          JAVA_LONG,
          ADDRESS.withTargetLayout(JAVA_LONG));

  private static final ConcurrentHashMap<Long, Object> REFERENCES = new ConcurrentHashMap<>();
  private static final AtomicLong NEXT = new AtomicLong();
  private static final OutOfMemoryError CALLBACK_FAILURE =
      new OutOfMemoryError("Could not retain Comet callback failure");
  private static boolean registered;

  private FfmCallbacks() {}

  static int liveReferencesForTesting() {
    return REFERENCES.size();
  }

  static MemorySegment stub(Arena arena) throws ReflectiveOperationException {
    MethodHandle callback =
        MethodHandles.lookup().findStatic(FfmCallbacks.class, "invoke", ABI.toMethodType());
    return Linker.nativeLinker().upcallStub(callback, ABI, arena);
  }

  public static synchronized void register() {
    if (registered) return;
    MethodHandle install =
        Linker.nativeLinker()
            .downcallHandle(
                SymbolLookup.loaderLookup()
                    .find("comet_register_callbacks_v1")
                    .orElseThrow(
                        () -> new UnsatisfiedLinkError("Missing comet_register_callbacks_v1")),
                FunctionDescriptor.of(JAVA_INT, ADDRESS));
    // A native worker can call back after the task that created it has returned.
    try {
      int result = (int) install.invokeExact(stub(Arena.global()));
      if (result != 0)
        throw new IllegalStateException("Comet callback registration failed: " + result);
      registered = true;
    } catch (RuntimeException | Error e) {
      throw e;
    } catch (Throwable e) {
      throw new IllegalStateException("Comet callback registration failed", e);
    }
  }

  // AIDEV-NOTE: A task creates handles, but arbitrary native workers can use and release them.
  // Each owner gets its own handle, even if the underlying Java object is identical.
  public static long retain(Object object) {
    if (object == null) return 0;
    long handle = NEXT.updateAndGet(Math::incrementExact);
    REFERENCES.put(handle, object);
    return handle;
  }

  private static Object entry(long handle, boolean consume) {
    if (handle == 0) return null;
    if (handle == -1) return CALLBACK_FAILURE;
    Object value = consume ? REFERENCES.remove(handle) : REFERENCES.get(handle);
    if (value == null) throw new IllegalStateException("Unknown Comet reference " + handle);
    return value;
  }

  static Object get(long handle) {
    Object value = entry(handle, false);
    return value instanceof BorrowedBuffer ? ((BorrowedBuffer) value).buffer : value;
  }

  public static Object take(long handle) {
    Object value = entry(handle, true);
    if (value instanceof BorrowedBuffer) {
      ((BorrowedBuffer) value).release();
      throw new IllegalStateException("A borrowed native buffer cannot escape its callback");
    }
    return value;
  }

  public static void release(long handle) {
    Object value = entry(handle, true);
    if (value instanceof BorrowedBuffer) ((BorrowedBuffer) value).release();
  }

  private static long duplicate(long handle) {
    Object value = entry(handle, false);
    if (value instanceof BorrowedBuffer) return ((BorrowedBuffer) value).duplicate();
    return retain(value);
  }

  // Only buffers made from Rust memory have a borrow scope. Java-owned shuffle buffers
  // are kept alive by ordinary handles, which never close or change the caller's buffer.
  private static final class BorrowedBuffer {
    private final Arena arena;
    private final ByteBuffer buffer;
    private int owners = 1;

    private BorrowedBuffer(Arena arena, ByteBuffer buffer) {
      this.arena = arena;
      this.buffer = buffer;
    }

    static long borrow(long address, long bytes) {
      Arena arena = Arena.ofShared();
      try {
        ByteBuffer buffer = memory(address, bytes).reinterpret(arena, null).asByteBuffer();
        return retain(new BorrowedBuffer(arena, buffer));
      } catch (Throwable t) {
        arena.close();
        throw t;
      }
    }

    synchronized long duplicate() {
      if (owners == 0) throw new IllegalStateException("Expired Comet buffer");
      long id = retain(this);
      owners++;
      return id;
    }

    synchronized void release() {
      if (--owners == 0) arena.close();
    }
  }

  private static ByteBuffer direct(long handle) {
    ByteBuffer buffer = (ByteBuffer) get(handle);
    if (!buffer.isDirect()) throw new IllegalArgumentException("Expected a direct byte buffer");
    return buffer;
  }

  static MemorySegment memory(long address, long length) {
    if (length < 0 || (address == 0 && length != 0)) {
      throw new IllegalArgumentException("Invalid native memory range");
    }
    return MemorySegment.ofAddress(address).reinterpret(length);
  }

  private static String text(long address, long length) {
    return new String(memory(address, length).toArray(JAVA_BYTE), StandardCharsets.UTF_8);
  }

  private static long stringBytes(long handle, long address, long capacity) {
    byte[] bytes = ((String) get(handle)).getBytes(StandardCharsets.UTF_8);
    if (address != 0) {
      if (bytes.length > capacity) throw new IndexOutOfBoundsException("String buffer too small");
      memory(address, bytes.length).copyFrom(MemorySegment.ofArray(bytes));
    }
    return bytes.length;
  }

  private static Object newArray(int width, int count) {
    switch (width) {
      case 1:
        return new byte[count];
      case 4:
        return new int[count];
      case 8:
        return new long[count];
      default:
        throw new IllegalArgumentException("Invalid array element size " + width);
    }
  }

  private static void transfer(
      long handle, long index, long count, long pointer, long width, boolean writing) {
    Object array = get(handle);
    MemorySegment heap;
    if (width == 1) heap = MemorySegment.ofArray((byte[]) array);
    else if (width == 4) heap = MemorySegment.ofArray((int[]) array);
    else if (width == 8) heap = MemorySegment.ofArray((long[]) array);
    else throw new IllegalArgumentException("Invalid array element size " + width);
    long bytes = Math.multiplyExact(count, width);
    MemorySegment slice = heap.asSlice(Math.multiplyExact(index, width), bytes);
    MemorySegment nativeBytes = memory(pointer, bytes);
    if (writing) slice.copyFrom(nativeBytes);
    else nativeBytes.copyFrom(slice);
  }

  private static Class<?> findClass(long address, long length) throws ClassNotFoundException {
    // FFM may attach a thread with a null context class loader.
    String name = text(address, length).replace('/', '.');
    return Class.forName(name, false, FfmCallbacks.class.getClassLoader());
  }

  private static long invoke(
      long op, long a, long b, long c, long d, long e, long f, MemorySegment error) {
    // AIDEV-NOTE: A Throwable escaping an FFM upcall terminates the process. Rust supplies
    // a zeroed error word and owns the returned failure handle, including on a worker thread.
    try {
      switch (Math.toIntExact(op)) {
        case 0:
          // Entering the upcall attaches the native worker as a daemon.
          return 0;
        case 1:
          release(a);
          return 0;
        case 2:
          return duplicate(a);
        case 3:
          return retain(text(a, b));
        case 4:
          return stringBytes(a, b, c);
        case 5:
          return Array.getLength(get(a));
        case 6:
          return retain(((Object[]) get(a))[Math.toIntExact(b)]);
        case 7:
          return retain(newArray(Math.toIntExact(a), Math.toIntExact(b)));
        case 8:
          transfer(a, b, c, d, e, false);
          return 0;
        case 9:
          transfer(a, b, c, d, e, true);
          return 0;
        case 10:
          return BorrowedBuffer.borrow(a, b);
        case 11:
          // JNI's direct address and capacity cover the full view, regardless of position.
          return MemorySegment.ofBuffer(direct(a).duplicate().clear()).address();
        case 12:
          return direct(a).capacity();
        case 13:
          return retain(findClass(a, b));
        case 14:
          return retain(get(a).getClass());
        case 15:
          return FfmMembers.resolve((Class<?>) get(a), text(b, c), text(d, e), Math.toIntExact(f));
        case 16:
          return FfmMembers.call(a, b, c, d);
        case 17:
          return retain(
              MethodHandles.lookup()
                  .findConstructor(
                      findClass(a, b).asSubclass(Throwable.class),
                      methodType(void.class, String.class))
                  .invoke(text(c, d)));
        case 18:
          // libhdfs can crash reporting a missing class before its JNI cache is initialized.
          ClassLoader loader = ClassLoader.getSystemClassLoader();
          Class.forName("org.apache.hadoop.conf.Configuration", false, loader);
          Class.forName("org.apache.hadoop.hdfs.DistributedFileSystem", false, loader);
          Class.forName("org.apache.commons.lang3.exception.ExceptionUtils", false, loader);
          return 0;
        default:
          throw new IllegalArgumentException("Unknown Comet callback " + op);
      }
    } catch (Throwable t) {
      long failure = -1;
      try {
        failure = retain(t);
      } catch (Throwable ignored) {
        // -1 names the preallocated failure. No second allocation is needed.
      }
      error.set(JAVA_LONG, 0, failure);
      return 0;
    }
  }
}
