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

/** Optional transport for one plan's batch calls. The iterator still owns the plan and output. */
interface BatchBinding extends AutoCloseable {
  static BatchBinding open(int columns) {
    if (Runtime.version().feature() < 25) {
      throw new IllegalStateException("The Comet FFM binding requires Java 25 or later");
    }
    try {
      return Class.forName("org.apache.comet.FfmBatchBinding")
          .asSubclass(BatchBinding.class)
          .getDeclaredConstructor(int.class)
          .newInstance(columns);
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException("Build Comet with -Pjava25-ffm to use the FFM binding", e);
    }
  }

  long execute(int stage, int partition, long plan, ArrowArray[] arrays, ArrowSchema[] schemas);

  @Override
  void close();
}
