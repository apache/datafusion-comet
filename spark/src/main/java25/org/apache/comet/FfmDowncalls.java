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
import java.lang.foreign.MemoryLayout;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.SymbolLookup;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodType;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.comet.local.NativeLocal;
import org.apache.comet.udf.CometNativeUdfBridge;

import static java.lang.foreign.ValueLayout.ADDRESS;
import static java.lang.foreign.ValueLayout.JAVA_BOOLEAN;
import static java.lang.foreign.ValueLayout.JAVA_DOUBLE;
import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;

/**
 * Binds each non-overloaded Comet entry point once, using its JVM signature as the ABI. Only the
 * per-batch request uses a specialized, allocation-free call site.
 */
public final class FfmDowncalls {
  private static final ClassValue<ConcurrentHashMap<String, FfmDowncalls>> CACHE =
      new ClassValue<>() {
        @Override
        protected ConcurrentHashMap<String, FfmDowncalls> computeValue(Class<?> owner) {
          return new ConcurrentHashMap<>();
        }
      };

  private final MethodHandle target;
  private final int[] references;
  private final Class<?> result;
  private final Class<?>[] types;

  private static MemoryLayout layout(Class<?> type) {
    if (!type.isPrimitive() || type == long.class) return JAVA_LONG;
    if (type == int.class) return JAVA_INT;
    if (type == double.class) return JAVA_DOUBLE;
    if (type == boolean.class) return JAVA_BOOLEAN;
    throw new LinkageError("Unsupported Comet ABI type " + type);
  }

  private FfmDowncalls(Class<?> owner, String name) {
    // Never let a class with the same simple name supply the ABI of a Comet export.
    if (owner != Native.class
        && owner != NativeBase.class
        && owner != BatchBinding.class
        && owner != CometNativeUdfBridge.class
        && owner != NativeLocal.class) {
      throw new IllegalArgumentException("Not a Comet binding " + owner);
    }
    Method method = null;
    for (Method candidate : owner.getDeclaredMethods()) {
      if (candidate.getName().equals(name)) {
        if (method != null) throw new LinkageError("Ambiguous Comet binding " + name);
        method = candidate;
      }
    }
    if (method == null) throw new NoSuchMethodError(owner.getName() + "." + name);
    types = method.getParameterTypes();
    result = method.getReturnType();
    int arity = types.length;
    MemoryLayout[] args = new MemoryLayout[arity + 2];
    args[0] = ADDRESS; // Owned exception handle, zero on success.
    args[1] = JAVA_LONG; // Reserved, always zero.
    int count = 0;
    int[] slots = new int[arity];
    for (int i = 0; i < arity; i++) {
      args[i + 2] = layout(types[i]);
      if (!types[i].isPrimitive()) slots[count++] = i;
    }
    references = Arrays.copyOf(slots, count);
    FunctionDescriptor abi =
        result == void.class
            ? FunctionDescriptor.ofVoid(args)
            : FunctionDescriptor.of(layout(result), args);
    String symbol = "comet_" + owner.getSimpleName() + "_" + name + "_v1";
    MemorySegment address =
        SymbolLookup.loaderLookup()
            .find(symbol)
            .orElseThrow(() -> new UnsatisfiedLinkError("Missing " + symbol));
    target =
        Linker.nativeLinker()
            .downcallHandle(address, abi)
            .asSpreader(Object[].class, arity)
            .asType(
                MethodType.methodType(
                    Object.class, MemorySegment.class, long.class, Object[].class));
  }

  // AIDEV-NOTE: Symbol lookup can succeed after a failed upcall registration.
  // A call into that library could silently lose errors raised by Rust.
  static void requireLoaded() {
    if (NativeLoader.loaded) return;
    try {
      if (!NativeBase.isLoaded()) throw new UnsatisfiedLinkError("Comet FFM is unavailable");
    } catch (Throwable failure) {
      throw FfmDowncalls.<RuntimeException>rethrow(failure);
    }
  }

  @SuppressWarnings("unchecked")
  public static <T> T invoke(Class<?> owner, String name, Object... args) {
    requireLoaded();
    FfmDowncalls call = CACHE.get(owner).computeIfAbsent(name, key -> new FfmDowncalls(owner, key));
    try {
      return (T) call.invoke(args);
    } catch (Throwable failure) {
      // Spark must see exactly the exception thrown by a callback, including checked exceptions.
      throw FfmDowncalls.<RuntimeException>rethrow(failure);
    }
  }

  @SuppressWarnings("unchecked")
  private static <E extends Throwable> RuntimeException rethrow(Throwable failure) throws E {
    throw (E) failure;
  }

  private Object invoke(Object[] args) throws Throwable {
    if (args.length != types.length) throw new IllegalArgumentException("Comet ABI arity mismatch");
    long[] handles = new long[references.length];
    try (Arena scope = Arena.ofConfined()) {
      MemorySegment error = scope.allocate(JAVA_LONG);
      // AIDEV-NOTE: Rust separately retains any object that must outlive this call.
      // Keep the input handles live even while consuming a rethrown callback exception.
      for (int i = 0; i < references.length; i++) {
        int slot = references[i];
        handles[i] = FfmCallbacks.retain(types[slot].cast(args[slot]));
        args[slot] = handles[i];
      }
      Object value = (Object) target.invokeExact(error, 0L, args);
      long exception = error.get(JAVA_LONG, 0);
      if (exception != 0L) throw (Throwable) FfmCallbacks.take(exception);
      return result.isPrimitive() ? value : result.cast(FfmCallbacks.take((Long) value));
    } finally {
      for (long handle : handles) if (handle != 0L) FfmCallbacks.release(handle);
    }
  }
}
