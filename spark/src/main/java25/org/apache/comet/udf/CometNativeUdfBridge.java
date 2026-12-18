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

package org.apache.comet.udf;

import org.apache.comet.FfmDowncalls;
import org.apache.comet.NativeBase;

/** FFM bridge for driver-side native UDF library validation. */
public final class CometNativeUdfBridge extends NativeBase {
  private CometNativeUdfBridge() {}

  /**
   * Validate that {@code libraryPath} loads and exposes a UDF named {@code expectedName}, once
   * {@code enabled} and the comma-separated {@code allowedPaths} (the {@code
   * spark.comet.nativeUdf.*} configs) have allowed the path. Returns normally when it does, and
   * throws RuntimeException otherwise.
   */
  public static void validateLibrary(
      String libraryPath, String expectedName, boolean enabled, String allowedPaths) {
    FfmDowncalls.invoke(
        CometNativeUdfBridge.class,
        "validateLibrary",
        libraryPath,
        expectedName,
        enabled,
        allowedPaths);
  }
}
