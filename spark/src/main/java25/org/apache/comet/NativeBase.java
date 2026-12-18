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

import java.io.File;

import org.apache.arrow.c.CometCData;
import org.apache.arrow.c.jni.JniWrapper;

/** Common API and initialization order for all native entry points. */
public abstract class NativeBase {
  static final String ARROW_UNSAFE_MEMORY_ACCESS = NativeLoader.ARROW_UNSAFE_MEMORY_ACCESS;
  static final String ARROW_NULL_CHECK_FOR_GET = NativeLoader.ARROW_NULL_CHECK_FOR_GET;

  static {
    if (Runtime.version().feature() < 25) {
      throw new UnsupportedClassVersionError("This Comet FFM build requires JDK 25 or newer");
    }
    NativeLoader.initialize();
  }

  public static synchronized boolean isLoaded() throws Throwable {
    return NativeLoader.isLoaded();
  }

  static synchronized void setLoaded(boolean loaded) {
    NativeLoader.setLoaded(loaded);
  }

  static synchronized File bundledLibrary() {
    return NativeLoader.bundledLibrary();
  }

  static synchronized void load() {
    NativeLoader.load();
  }

  static String tzdataMismatchWarning(String nativeVersion, String jvmVersion) {
    return NativeLoader.tzdataMismatchWarning(nativeVersion, jvmVersion);
  }

  public static void releaseNative() throws Throwable {
    NativeLoader.releaseNative();
  }

  static void init(String logConfPath, String logLevel) {
    // A parent-first Spark class loader can otherwise silently restore Arrow's JNI wrapper.
    if (!CometCData.class.isAssignableFrom(JniWrapper.class)) {
      throw new LinkageError("Another Arrow C Data JAR shadows Comet's Java 25 binding");
    }
    FfmCallbacks.register();
    FfmDowncalls.invoke(NativeBase.class, "init", logConfPath, logLevel);
  }

  private static boolean nativeSupportsPythonUdf() {
    return FfmDowncalls.invoke(NativeBase.class, "nativeSupportsPythonUdf");
  }

  public static boolean supportsPythonUdf() {
    return NativeLoader.loaded && nativeSupportsPythonUdf();
  }

  private static String nativePythonUdfVersion() {
    return FfmDowncalls.invoke(NativeBase.class, "nativePythonUdfVersion");
  }

  public static String pythonUdfVersion() {
    return supportsPythonUdf() ? nativePythonUdfVersion() : "";
  }

  static void release() {
    FfmDowncalls.invoke(NativeBase.class, "release");
  }

  public static boolean isFeatureEnabled(String featureName) {
    return FfmDowncalls.invoke(NativeBase.class, "isFeatureEnabled", featureName);
  }

  public static boolean isObjectStoreSchemeSupported(String url) {
    return FfmDowncalls.invoke(NativeBase.class, "isObjectStoreSchemeSupported", url);
  }

  public static String getTzdataVersion() {
    return FfmDowncalls.invoke(NativeBase.class, "getTzdataVersion");
  }

  public static String icebergStorageSchemes(boolean forWrite) {
    return FfmDowncalls.invoke(NativeBase.class, "icebergStorageSchemes", forWrite);
  }

  public static void loadIcebergFileIOForTesting(
      String referencePath, String catalogName, String[] keys, String[] values) {
    FfmDowncalls.invoke(
        NativeBase.class, "loadIcebergFileIOForTesting", referencePath, catalogName, keys, values);
  }

  public static void clearIcebergFileIOCacheForTesting() {
    FfmDowncalls.invoke(NativeBase.class, "clearIcebergFileIOCacheForTesting");
  }

  public static String abfsStoreError(String url, String[] keys, String[] values) {
    return FfmDowncalls.invoke(NativeBase.class, "abfsStoreError", url, keys, values);
  }
}
