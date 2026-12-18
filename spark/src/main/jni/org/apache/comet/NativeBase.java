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

/** Common API and initialization order for all native entry points. */
public abstract class NativeBase {
  static final String ARROW_UNSAFE_MEMORY_ACCESS = NativeLoader.ARROW_UNSAFE_MEMORY_ACCESS;
  static final String ARROW_NULL_CHECK_FOR_GET = NativeLoader.ARROW_NULL_CHECK_FOR_GET;

  static {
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

  /**
   * Initialize the native library through JNI.
   *
   * @param logConfPath location to the native log configuration file
   */
  static native void init(String logConfPath, String logLevel);

  private static native boolean nativeSupportsPythonUdf();

  /** Whether this native library was built with the in-process Python UDF feature. */
  public static boolean supportsPythonUdf() {
    if (!NativeLoader.loaded) {
      return false;
    }
    try {
      return nativeSupportsPythonUdf();
    } catch (UnsatisfiedLinkError ignored) {
      return false;
    }
  }

  private static native String nativePythonUdfVersion();

  /**
   * The {@code major.minor} version of the embedded Python interpreter that runs native Arrow UDFs,
   * or an empty string when this native library lacks the in-process Python UDF feature.
   */
  public static String pythonUdfVersion() {
    if (!supportsPythonUdf()) {
      return "";
    }
    try {
      return nativePythonUdfVersion();
    } catch (UnsatisfiedLinkError ignored) {
      return "";
    }
  }

  /** Release native resources through JNI */
  static native void release();

  /**
   * Check if a specific feature is enabled in the native library.
   *
   * @param featureName The name of the feature to check (e.g., "jemalloc", "hdfs-opendal")
   * @return true if the feature is enabled, false otherwise
   */
  public static native boolean isFeatureEnabled(String featureName);

  /**
   * Check whether Comet's native object_store layer can open the given URL (i.e. the scan would be
   * natively readable rather than failing at execution with "Unable to recognise URL"). This is the
   * authoritative answer from object_store's own parser, so the JVM planner never has to hardcode
   * (and drift from) the set of supported schemes.
   *
   * <p>The parser validates the path as well as the scheme, so a recognized scheme carrying a key
   * object_store forbids (e.g. a directory name containing a newline) also returns false. Callers
   * that want a path-independent answer must pass a synthetic scheme-only URL.
   *
   * @param url a fully-qualified URL to check (e.g. "s3://bucket/path")
   * @return true if object_store can construct both a store and an object key for this URL
   */
  public static native boolean isObjectStoreSchemeSupported(String url);

  /**
   * The version of the IANA timezone database that native code uses, such as "2025b".
   *
   * @return the version compiled into libcomet
   */
  public static native String getTzdataVersion();

  /**
   * The comma-joined URL schemes the native Iceberg storage factory can open, for reads ({@code
   * forWrite} false) or writes ({@code forWrite} true). This is the authoritative list the JVM
   * Iceberg scan and write gates load, so the planner never hardcodes (and drifts from) the set the
   * native factory actually builds. Opt-in S3-compliant alias schemes are not included; the JVM
   * adds them from {@code fs.comet.s3Compliant.schemes}.
   *
   * @param forWrite true for the write path's schemes, false for the scan path's
   * @return the supported schemes joined by commas, e.g. "file,memory,gs,s3,s3a"
   */
  public static native String icebergStorageSchemes(boolean forWrite);

  /**
   * For tests: builds the Iceberg {@code FileIO} a read of {@code referencePath} with these catalog
   * properties uses, and keeps it in the native {@code FileIO} cache as a read would. Building it
   * registers the configured S3 credential provider and makes no storage request.
   *
   * @param referencePath the table metadata file the read would open
   * @param catalogName the catalog name, which is the provider's dispatch key
   * @param keys the catalog property keys
   * @param values the catalog property values, in the order of {@code keys}
   */
  public static native void loadIcebergFileIOForTesting(
      String referencePath, String catalogName, String[] keys, String[] values);

  /** For tests: drops every cached Iceberg {@code FileIO}, releasing the providers they hold. */
  public static native void clearIcebergFileIOCacheForTesting();

  /**
   * Why the native scan cannot build its ABFS object store for {@code url} from the given object
   * store options, or null when it can. This runs the store construction the scan itself runs, so
   * the planner falls back on exactly the configurations native rejects rather than a copy of its
   * rules. Building the store makes no request, and the message names option keys, never values.
   *
   * @param url an {@code abfs} or {@code abfss} URL naming the container and account
   * @param keys the option keys, as produced by {@code AbfsAuthResolver.toOptions}
   * @param values the option values, in the order of {@code keys}
   * @return the reason the store cannot be built, or null
   */
  public static native String abfsStoreError(String url, String[] keys, String[] values);
}
