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

import java.lang.foreign.SymbolLookup;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.arrow.c.jni.JniWrapper;

import org.apache.comet.local.NativeLocal;
import org.apache.comet.udf.CometNativeUdfBridge;
import org.apache.comet.udf.CometNativeUdfNotAllowedException;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class FfmDowncallsTest {
  @Test
  public void onlyForeignBindingsAreAvailable() throws Throwable {
    assertTrue(NativeBase.isLoaded());
    SymbolLookup symbols = SymbolLookup.loaderLookup();
    assertTrue(symbols.find("comet_register_callbacks_v1").isPresent());
    assertTrue(symbols.find("comet_execute_plan_v1").isPresent());
    int linked = 0;
    for (Class<?> owner :
        new Class<?>[] {
          Native.class,
          NativeBase.class,
          NativeLocal.class,
          CometNativeUdfBridge.class,
          BatchBinding.class
        }) {
      String legacy = "Java_" + owner.getName().replace('.', '_') + "_";
      for (Method method : owner.getDeclaredMethods()) {
        String name = method.getName();
        assertFalse(method.toString(), Modifier.isNative(method.getModifiers()));
        assertFalse(name, symbols.find(legacy + name).isPresent());
        if (symbols.find("comet_" + owner.getSimpleName() + "_" + name + "_v1").isPresent()) {
          linked++;
        }
      }
    }
    assertEquals(39, linked);
    assertFalse(symbols.find("Java_org_apache_comet_Native_executePlan").isPresent());
    for (Class<?> type = JniWrapper.class; type != Object.class; type = type.getSuperclass()) {
      for (Method method : type.getDeclaredMethods()) {
        assertFalse(method.toString(), Modifier.isNative(method.getModifiers()));
      }
    }
  }

  @Test
  public void nativeHdfsScanExitsCleanly() throws Exception {
    // Isolate libhdfs and let the child return from main. System.exit would mask stuck workers.
    Process child =
        new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "--enable-native-access=ALL-UNNAMED",
                "--add-opens=java.base/java.nio=ALL-UNNAMED",
                "-Djava.library.path=" + System.getProperty("java.library.path"),
                "-cp",
                System.getProperty("java.class.path"),
                HdfsScan.class.getName())
            .inheritIO()
            .start();
    try {
      assertTrue("HDFS scan or JVM shutdown timed out", child.waitFor(90, TimeUnit.SECONDS));
      assertEquals(0, child.exitValue());
    } finally {
      if (child.isAlive()) child.destroyForcibly();
    }
  }

  public static class HdfsScan {
    public static void main(String[] args) throws Throwable {
      assertTrue(NativeBase.isLoaded());
      // The suite normally skips builds without HDFS. FFM must run the native scan.
      assertTrue(NativeBase.isFeatureEnabled("hdfs-opendal"));
      assertTrue(
          org.scalatest.tools.Runner.run(
              new String[] {
                "-e", "-s", "org.apache.comet.parquet.ParquetReadFromFakeHadoopFsSuite"
              }));
    }
  }

  @Test
  public void rejectsCallsWhenSymbolsExistButInitializationFailed() throws Throwable {
    assertTrue(NativeBase.isLoaded());
    NativeBase.setLoaded(false);
    try {
      assertThrows(
          UnsatisfiedLinkError.class,
          () -> NativeBase.isObjectStoreSchemeSupported("file:///tmp/test.parquet"));
      assertThrows(UnsatisfiedLinkError.class, () -> new BatchBinding(new Native(), 1));
    } finally {
      NativeBase.setLoaded(true);
    }
  }

  @Test
  public void successfulAndFailedCallsReleaseTheirHandles() throws Throwable {
    assertTrue(NativeBase.isLoaded());
    Native api = new Native();
    int baseline = FfmCallbacks.liveReferencesForTesting();
    for (int i = 0; i < 32; i++) {
      assertTrue(NativeBase.isObjectStoreSchemeSupported("file:///tmp/test.parquet"));
      assertFalse(NativeBase.getTzdataVersion().isEmpty());
      assertEquals(4, api.getMemoryUsage().length);
      assertThrows(
          CometNativeUdfNotAllowedException.class,
          () -> CometNativeUdfBridge.validateLibrary("/never-loaded", "disabled", false, ""));
      // The shuffle reader asks Java for a direct buffer. Its callback rejects heap buffers.
      IllegalArgumentException failure =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  api.decodeShuffleBlock(
                      ByteBuffer.allocate(4), 4, new long[0], new long[0], false));
      assertEquals("Expected a direct byte buffer", failure.getMessage());
      assertEquals(baseline, FfmCallbacks.liveReferencesForTesting());
    }
  }

  @Test
  public void shuffleCoalescerHandlesCrossTheBoundary() throws Throwable {
    assertTrue(NativeBase.isLoaded());
    Native api = new Native();
    long handle = api.createShuffleBatchCoalescer(1024);
    assertNotEquals(0L, handle);
    try {
      assertEquals(-1, api.peekShuffleBatch(handle, true, false));
    } finally {
      api.closeShuffleBatchCoalescer(handle);
    }
  }
}
