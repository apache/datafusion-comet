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

import org.apache.spark.{ShuffleDependency, SparkEnv}
import org.apache.spark.shuffle.{ShuffleBlockResolver, ShuffleManager}
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec

/**
 * Base type for Comet's shuffle managers. Before Spark 4.3 every [[ShuffleManager]] provides a
 * [[ShuffleBlockResolver]], so this is the plain trait.
 */
private[spark] trait ShimBlockingShuffleManager extends ShuffleManager

object ShimBlockingShuffleManager {

  /** The resolver of a shuffle manager, which Spark 4.3 only defines on blocking managers. */
  def blockResolver(manager: ShuffleManager): ShuffleBlockResolver =
    manager.shuffleBlockResolver

  /**
   * The configured blocking shuffle manager, avoiding the deprecated `SparkEnv.shuffleManager`.
   */
  def blockingShuffleManager(env: SparkEnv): ShuffleManager = env.shuffleManager

  /** Routes shuffle I/O to the manager serving `dependency` (blocking or pipelined in 4.3+). */
  def shuffleManagerFor(env: SparkEnv, dependency: ShuffleDependency[_, _, _]): ShuffleManager =
    env.shuffleManager

  /** True when Spark 4.3 marked `exchange` as a Real-Time Mode pipelined shuffle. */
  def isPipelinedShuffle(exchange: ShuffleExchangeExec): Boolean = false

  /** True when `plan` is a Spark 4.3 Real-Time Mode streaming scan leaf. */
  def isRealTimeStreamScan(plan: SparkPlan): Boolean = false
}
