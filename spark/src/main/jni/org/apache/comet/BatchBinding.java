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

import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowSchema;

/** The default build passes the struct addresses through JNI. */
final class BatchBinding implements AutoCloseable {
  private final Native nativeLib;

  BatchBinding(Native nativeLib, int columns) {
    this.nativeLib = nativeLib;
  }

  long execute(int stage, int partition, long plan, ArrowArray[] data, ArrowSchema[] types) {
    long[] arrays = new long[data.length];
    long[] schemas = new long[types.length];
    for (int i = 0; i < data.length; i++) {
      arrays[i] = data[i].memoryAddress();
      schemas[i] = types[i].memoryAddress();
    }
    return nativeLib.executePlan(stage, partition, plan, arrays, schemas);
  }

  @Override
  public void close() {}
}
