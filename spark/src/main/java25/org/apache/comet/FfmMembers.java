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

import java.lang.foreign.MemorySegment;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.ref.ReferenceQueue;
import java.lang.ref.WeakReference;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import static java.lang.foreign.ValueLayout.JAVA_LONG;
import static java.lang.invoke.MethodType.methodType;

/** Resolves a JVM descriptor once and adapts the target to the callback ABI's 64-bit slots. */
final class FfmMembers {
  private static final MethodHandles.Lookup LOOKUP = MethodHandles.lookup();
  private static final MethodType CALL = methodType(long.class, long.class, MemorySegment.class);
  private static final AtomicLong NEXT = new AtomicLong();
  private static final ReferenceQueue<Target> EXPIRED = new ReferenceQueue<>();
  private static final ConcurrentHashMap<Long, MemberRef> BY_ID = new ConcurrentHashMap<>();

  // Dynamic shuffle and filesystem implementations may belong to a disposable Spark class loader.
  // Keep resolved methods alive only as long as their defining class is reachable.
  private static final ClassValue<ConcurrentHashMap<Key, Target>> MEMBERS =
      new ClassValue<>() {
        @Override
        protected ConcurrentHashMap<Key, Target> computeValue(Class<?> owner) {
          return new ConcurrentHashMap<>();
        }
      };

  private FfmMembers() {}

  private record Key(String name, String descriptor, int kind) {}

  private record Target(long id, int count, MethodHandle handle) {}

  private static final class MemberRef extends WeakReference<Target> {
    private final long id;

    MemberRef(Target target) {
      super(target, EXPIRED);
      id = target.id();
    }
  }

  static long resolve(Class<?> owner, String name, String descriptor, int kind)
      throws ReflectiveOperationException {
    for (MemberRef old; (old = (MemberRef) EXPIRED.poll()) != null; ) {
      BY_ID.remove(old.id, old);
    }
    Key key = new Key(name, descriptor, kind);
    ConcurrentHashMap<Key, Target> cache = MEMBERS.get(owner);
    Target resolved = cache.get(key);
    if (resolved != null) return resolved.id();
    MethodHandle method;
    try {
      method = lookup(LOOKUP, owner, key);
    } catch (IllegalAccessException e) {
      method = lookup(MethodHandles.privateLookupIn(owner, LOOKUP), owner, key);
    }
    boolean receiver = (kind == 0 && !name.equals("<init>")) || kind == 2;
    int count = method.type().parameterCount() - (receiver ? 1 : 0);
    Target candidate =
        new Target(NEXT.updateAndGet(Math::incrementExact), count, adapt(method, receiver));
    // Publish the ID before a concurrent resolver can observe it in the class cache.
    BY_ID.put(candidate.id(), new MemberRef(candidate));
    resolved = cache.putIfAbsent(key, candidate);
    if (resolved != null) {
      BY_ID.remove(candidate.id());
      return resolved.id();
    }
    return candidate.id();
  }

  private static MethodHandle lookup(MethodHandles.Lookup access, Class<?> owner, Key key)
      throws ReflectiveOperationException {
    ClassLoader loader = owner.getClassLoader();
    if (key.kind() == 2) {
      Class<?> type =
          MethodType.fromMethodDescriptorString("()" + key.descriptor(), loader).returnType();
      return access.findGetter(owner, key.name(), type);
    }
    MethodType type = MethodType.fromMethodDescriptorString(key.descriptor(), loader);
    if (key.name().equals("<init>")) return access.findConstructor(owner, type);
    if (key.kind() == 0) return access.findVirtual(owner, key.name(), type);
    if (key.kind() == 1) return access.findStatic(owner, key.name(), type);
    throw new IllegalArgumentException("Invalid Comet member kind " + key.kind());
  }

  static long call(long id, long receiver, long pointer, long count) throws Throwable {
    MemberRef ref = BY_ID.get(id);
    Target target = ref == null ? null : ref.get();
    if (target == null) throw new IllegalStateException("Unknown Comet member " + id);
    if (target.count() != count)
      throw new IllegalArgumentException("Wrong callback argument count");
    MemorySegment arguments = FfmCallbacks.memory(pointer, count * Long.BYTES);
    return (long) target.handle().invokeExact(receiver, arguments);
  }

  // Adapt parameters once, rather than constructing an Object[] and boxing primitives on
  // every memory or shuffle callback. All arguments share the same native slot array.
  private static MethodHandle adapt(MethodHandle method, boolean receiver)
      throws ReflectiveOperationException {
    MethodType type = method.type();
    MethodHandle read =
        LOOKUP.findStatic(
            FfmMembers.class, "word", methodType(long.class, MemorySegment.class, int.class));
    MethodHandle[] filters = new MethodHandle[type.parameterCount()];
    int[] source = new int[filters.length];
    for (int i = 0; i < filters.length; i++) {
      MethodHandle decoder = decoder(type.parameterType(i));
      if (receiver && i == 0) {
        filters[i] = decoder;
        source[i] = 0;
      } else {
        MethodHandle slot = MethodHandles.insertArguments(read, 1, i - (receiver ? 1 : 0));
        filters[i] = MethodHandles.filterReturnValue(slot, decoder);
        source[i] = 1;
      }
    }
    MethodHandle target = MethodHandles.filterArguments(method.asFixedArity(), 0, filters);
    Class<?> result = type.returnType();
    if (!result.isPrimitive()) {
      MethodHandle retain =
          LOOKUP.findStatic(FfmCallbacks.class, "retain", methodType(long.class, Object.class));
      target =
          MethodHandles.filterReturnValue(target, retain.asType(methodType(long.class, result)));
    } else if (result == float.class || result == double.class) {
      MethodHandle bits =
          result == float.class
              ? LOOKUP.findStatic(
                  Float.class, "floatToRawIntBits", methodType(int.class, float.class))
              : LOOKUP.findStatic(
                  Double.class, "doubleToRawLongBits", methodType(long.class, double.class));
      target = MethodHandles.filterReturnValue(target, bits);
    }
    target =
        MethodHandles.explicitCastArguments(target, target.type().changeReturnType(long.class));
    return MethodHandles.permuteArguments(target, CALL, source);
  }

  private static long word(MemorySegment arguments, int index) {
    return arguments.getAtIndex(JAVA_LONG, index);
  }

  private static MethodHandle decoder(Class<?> type) throws ReflectiveOperationException {
    MethodType decoded = methodType(type, long.class);
    if (!type.isPrimitive()) {
      return LOOKUP
          .findStatic(FfmCallbacks.class, "get", methodType(Object.class, long.class))
          .asType(decoded);
    }
    if (type == float.class) {
      return MethodHandles.explicitCastArguments(
          LOOKUP.findStatic(Float.class, "intBitsToFloat", methodType(float.class, int.class)),
          decoded);
    }
    if (type == double.class) return LOOKUP.findStatic(Double.class, "longBitsToDouble", decoded);
    return MethodHandles.explicitCastArguments(MethodHandles.identity(type), decoded);
  }
}
