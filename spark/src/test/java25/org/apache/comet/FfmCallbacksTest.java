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

import java.io.FileNotFoundException;
import java.lang.foreign.Arena;
import java.lang.foreign.Linker;
import java.lang.foreign.MemorySegment;
import java.lang.invoke.MethodHandle;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.lang.foreign.ValueLayout.JAVA_LONG;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class FfmCallbacksTest {
  private final Arena arena = Arena.ofShared();
  private MethodHandle dispatch;

  @Before
  public void open() throws Throwable {
    // Exercise the actual native ABI, including the supplied error output pointer.
    dispatch = Linker.nativeLinker().downcallHandle(FfmCallbacks.stub(arena), FfmCallbacks.ABI);
  }

  @After
  public void close() {
    arena.close();
  }

  private long send(long op, long... args) throws Throwable {
    long[] p = new long[6];
    System.arraycopy(args, 0, p, 0, args.length);
    MemorySegment error = arena.allocate(JAVA_LONG);
    long result = (long) dispatch.invokeExact(op, p[0], p[1], p[2], p[3], p[4], p[5], error);
    long exception = error.get(JAVA_LONG, 0);
    if (exception != 0) throw (Throwable) FfmCallbacks.take(exception);
    return result;
  }

  private MemorySegment bytes(String value) {
    return arena.allocateFrom(JAVA_BYTE, value.getBytes(StandardCharsets.UTF_8));
  }

  private long resolve(long owner, String name, String descriptor, int kind) throws Throwable {
    MemorySegment method = bytes(name);
    MemorySegment type = bytes(descriptor);
    return send(
        15, owner, method.address(), method.byteSize(), type.address(), type.byteSize(), kind);
  }

  private long call(long method, long receiver, long... args) throws Throwable {
    long pointer = args.length == 0 ? 0 : arena.allocateFrom(JAVA_LONG, args).address();
    return send(16, method, receiver, pointer, args.length);
  }

  @Test
  public void handlesHaveIndependentLifetimesAndCountUtf8Bytes() throws Throwable {
    String value = "🌊\0Ü";
    MemorySegment text = bytes(value);
    long first = send(3, text.address(), text.byteSize());
    long second = send(2, first);
    assertNotEquals(first, second);
    send(1, first);
    assertThrows(IllegalStateException.class, () -> send(2, first));
    assertEquals(text.byteSize(), send(4, second));
    MemorySegment target = arena.allocate(text.byteSize());
    assertThrows(IndexOutOfBoundsException.class, () -> send(4, second, target.address(), 1));
    assertEquals(text.byteSize(), send(4, second, target.address(), target.byteSize()));
    assertEquals(-1, text.mismatch(target));
    assertEquals(value, FfmCallbacks.take(second));
    assertEquals(0, send(2, 0));
    assertTrue(FfmCallbacks.take(-1) instanceof OutOfMemoryError);
  }

  @Test
  public void copiesArrayRegionsAndPropagatesBoundsFailures() throws Throwable {
    long objects = FfmCallbacks.retain(new String[] {"file", null});
    assertEquals(2, send(5, objects));
    assertSame("file", FfmCallbacks.take(send(6, objects, 0)));
    assertEquals(0, send(6, objects, 1));
    send(1, objects);
    for (int width : new int[] {1, 4, 8}) {
      long array = send(7, width, 4);
      assertEquals(4, send(5, array));
      MemorySegment input = arena.allocate(2 * width).fill((byte) 0xae);
      MemorySegment output = arena.allocate(4 * width);
      send(9, array, 1, 2, input.address(), width);
      send(8, array, 0, 4, output.address(), width);
      assertEquals(0, output.get(JAVA_BYTE, 0));
      assertEquals(-1, input.mismatch(output.asSlice(width, 2 * width)));
      assertEquals(0, output.get(JAVA_BYTE, 3 * width));
      assertThrows(
          IndexOutOfBoundsException.class, () -> send(8, array, 3, 2, input.address(), width));
      send(1, array);
    }
  }

  @Test
  public void borrowsOnlyRustBuffersAndPreservesShuffleBufferPosition() throws Throwable {
    MemorySegment raw = arena.allocate(128);
    long first = send(10, raw.address(), raw.byteSize());
    long second = send(2, first);
    ByteBuffer buffer = (ByteBuffer) FfmCallbacks.get(second);
    send(1, first);
    buffer.putLong(812L);
    assertEquals(812L, raw.asByteBuffer().getLong());
    send(1, second);
    assertThrows(IllegalStateException.class, () -> buffer.get(0));

    ByteBuffer shuffle = ByteBuffer.allocateDirect(24).position(8).slice().position(5).limit(11);
    long handle = FfmCallbacks.retain(shuffle);
    assertEquals(16, send(12, handle));
    assertEquals(MemorySegment.ofBuffer(shuffle).address() - 5, send(11, handle));
    send(1, handle);
    assertEquals(5, shuffle.position());
    assertEquals(11, shuffle.limit());
    shuffle.putInt(42);
  }

  @Test
  public void resolvesConstructorsAndInvokesInstanceMethods() throws Throwable {
    MemorySegment name = bytes("java/util/HashMap");
    long owner = send(13, name.address(), name.byteSize());
    long ctor = resolve(owner, "<init>", "(I)V", 3);
    long map = call(ctor, 0, 32);
    assertSame(HashMap.class, FfmCallbacks.take(send(14, map)));
    long put = resolve(owner, "put", "(Ljava/lang/Object;Ljava/lang/Object;)Ljava/lang/Object;", 0);
    send(1, owner);
    long key = FfmCallbacks.retain("key");
    long value = FfmCallbacks.retain("value");
    assertEquals(0, call(put, map, key, value));
    assertSame("value", FfmCallbacks.take(call(put, map, key, 0)));
    send(1, key);
    send(1, value);
    send(1, map);
  }

  private static final class Fixture {
    private final long id = Long.MIN_VALUE;
    private final FileNotFoundException missing = new FileNotFoundException("missing");
    private int calls;

    private void write(long x) throws FileNotFoundException {
      if (x < 0) throw missing;
      calls++;
    }

    private static boolean mixed(
        boolean flag, byte b, short s, int i, long l, float f, double d, Object o) {
      return flag
          && b == -4
          && s == -9
          && i == -11
          && l == -13
          && f == 1.5f
          && d == -5.25
          && o == null;
    }
  }

  @Test
  public void resolvesPrivateMethodsFieldsPrimitiveBitsAndThrowableIdentity() throws Throwable {
    Fixture fixture = new Fixture();
    long self = FfmCallbacks.retain(fixture);
    long owner = send(14, self);
    long field = resolve(owner, "id", "J", 2);
    assertEquals(Long.MIN_VALUE, call(field, self));
    long writer = resolve(owner, "write", "(J)V", 0);
    assertEquals(writer, resolve(owner, "write", "(J)V", 0));
    assertEquals(0, call(writer, self, 42));
    assertEquals(1, fixture.calls);
    assertSame(
        fixture.missing, assertThrows(FileNotFoundException.class, () -> call(writer, self, -1)));
    assertThrows(IllegalArgumentException.class, () -> call(writer, self));
    long mixed = resolve(owner, "mixed", "(ZBSIJFDLjava/lang/Object;)Z", 1);
    assertEquals(
        1,
        call(
            mixed,
            0,
            1,
            -4,
            -9,
            -11,
            -13,
            Float.floatToRawIntBits(1.5f),
            Double.doubleToRawLongBits(-5.25),
            0));
    send(1, owner);
    send(1, self);

    MemorySegment clazz = bytes("java/io/FileNotFoundException");
    MemorySegment message = bytes("file");
    Throwable failure =
        (Throwable)
            FfmCallbacks.take(
                send(17, clazz.address(), clazz.byteSize(), message.address(), message.byteSize()));
    assertSame(FileNotFoundException.class, failure.getClass());
    assertEquals("file", failure.getMessage());
  }
}
