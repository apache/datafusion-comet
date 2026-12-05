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

package org.apache.spark.sql.comet.shims

import org.apache.spark.SparkThrowableHelper

object ShimParquetErrors {

  /**
   * SPARK-60262: a Parquet read fails with PARQUET_FIELD_REQUESTED_MORE_THAN_ONCE when two
   * requested fields of a group resolve to the same file field. That error class is in Spark
   * 4.0.5, 4.1.4, 4.2.1 and 4.3.0, and in any build that backports the fix, whatever its version
   * string says. It is also the class `ShimSparkErrorConverter` builds the native reader's error
   * from, and building it fails for a Spark that lacks it, so this is true exactly when that
   * conversion can succeed.
   */
  val failsOnFieldRequestedMoreThanOnce: Boolean =
    SparkThrowableHelper.isValidErrorClass("PARQUET_FIELD_REQUESTED_MORE_THAN_ONCE")
}
