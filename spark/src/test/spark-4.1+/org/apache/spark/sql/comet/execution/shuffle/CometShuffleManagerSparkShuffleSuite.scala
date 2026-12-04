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

package org.apache.spark.sql.comet.execution.shuffle

import java.util.concurrent.ConcurrentHashMap

import org.apache.spark.{ShuffleDependency, SparkConf, SparkContext, SparkEnv, SparkFunSuite}
import org.apache.spark.shuffle.IndexShuffleBlockResolver
import org.apache.spark.shuffle.sort.SortShuffleManager
import org.apache.spark.sql.CometTestBase
import org.apache.spark.sql.functions.col
import org.apache.spark.util.collection.OpenHashSet

import org.apache.comet.CometConf

/** Shuffles Comet does not replace must behave as they do under Spark's own manager. */
class CometShuffleManagerSparkShuffleSuite extends SparkFunSuite {

  private def withContext[A](body: SparkContext => A): A = {
    val conf = new SparkConf(false)
      .setMaster("local[2]")
      .setAppName(getClass.getSimpleName)
      .set("spark.ui.enabled", "false")
      .set("spark.shuffle.manager", classOf[CometShuffleManager].getName)
    val sc = new SparkContext(conf)
    try body(sc)
    finally sc.stop()
  }

  /** The per-shuffle map task records of every Spark sort manager `manager` is or holds. */
  private def sortManagerRecords(manager: CometShuffleManager): Seq[ConcurrentHashMap[_, _]] = {
    val held = classOf[CometShuffleManager].getDeclaredFields.toSeq.flatMap { field =>
      field.setAccessible(true)
      Option(field.get(manager)).collect { case held: SortShuffleManager => held }
    }
    val records = classOf[SortShuffleManager].getDeclaredField("taskIdMapsForShuffle")
    records.setAccessible(true)
    (Seq[AnyRef](manager).collect { case sort: SortShuffleManager => sort } ++ held)
      .map(records.get(_).asInstanceOf[ConcurrentHashMap[_, _]])
  }

  test("Spark's exchanges recognise the manager as sort-based") {
    // ShuffleExchangeExec copies every row before a shuffle unless the manager is one of these.
    val manager = new CometShuffleManager(new SparkConf(false))
    try assert(manager.isInstanceOf[SortShuffleManager])
    finally manager.stop()
  }

  test("unregistering a Spark shuffle removes its map outputs and every record of them") {
    withContext { sc =>
      val shuffled = sc.parallelize(1 to 100, 4).map(i => (i % 10, i)).groupByKey(3)
      val shuffleId =
        shuffled.dependencies.head.asInstanceOf[ShuffleDependency[_, _, _]].shuffleId
      assert(shuffled.count() == 10)

      val manager = SparkEnv.get.shuffleManager.asInstanceOf[CometShuffleManager]
      val resolver: IndexShuffleBlockResolver = manager.shuffleBlockResolver
      // The resolver shares the map in which Spark's manager records the tasks of each shuffle.
      val mapTaskIds = resolver.taskIdMapsForShuffle.get(shuffleId)
      assert(mapTaskIds != null && mapTaskIds.size == 4)
      val dataFiles = mapTaskIds.iterator.map(resolver.getDataFile(shuffleId, _)).toSeq
      assert(dataFiles.exists(_.exists()))

      assert(manager.unregisterShuffle(shuffleId))

      assert(!resolver.taskIdMapsForShuffle.containsKey(shuffleId))
      assert(!dataFiles.exists(_.exists()))
    }
  }

  test("unregistering Spark shuffles leaves no record of their map tasks") {
    withContext { sc =>
      val manager = SparkEnv.get.shuffleManager.asInstanceOf[CometShuffleManager]
      (1 to 200).foreach { _ =>
        val shuffled = sc.parallelize(1 to 100, 4).map(i => (i % 10, i)).groupByKey(3)
        val shuffleId =
          shuffled.dependencies.head.asInstanceOf[ShuffleDependency[_, _, _]].shuffleId
        assert(shuffled.count() == 10)
        assert(manager.unregisterShuffle(shuffleId))
      }
      assert(sortManagerRecords(manager).map(_.size) == Seq(0))
    }
  }

  test("unregistering a shuffle deletes a block that migrated in from another executor") {
    withContext { sc =>
      val manager = SparkEnv.get.shuffleManager.asInstanceOf[CometShuffleManager]
      val resolver = manager.shuffleBlockResolver
      val (shuffleId, mapId) = (42, 7L)
      // The resolver records a migrated block in this map once it has written the block's file.
      val migrated = resolver.getDataFile(shuffleId, mapId)
      assert(migrated.createNewFile())
      val mapTaskIds =
        resolver.taskIdMapsForShuffle.computeIfAbsent(shuffleId, _ => new OpenHashSet[Long](8))
      mapTaskIds.add(mapId)

      assert(manager.unregisterShuffle(shuffleId))

      assert(!migrated.exists())
      assert(!resolver.taskIdMapsForShuffle.containsKey(shuffleId))
    }
  }
}

class CometLegacyMapIdSuite extends CometTestBase {

  override protected def sparkConf: SparkConf =
    super.sparkConf.set("spark.shuffle.useOldFetchProtocol", "true")

  test("unregistering a native shuffle removes files named by partition ID") {
    withSQLConf(
      CometConf.COMET_SHUFFLE_MODE.key -> "native",
      "spark.sql.adaptive.enabled" -> "false") {
      // Consume task IDs so that the legacy map IDs (0 and 1) differ from both task attempts.
      spark.sparkContext.parallelize(1 to 2, 2).count()
      val shuffled = spark.range(0, 20, 1, 2).repartition(3, col("id"))
      val exchange = shuffled.queryExecution.executedPlan
        .collectFirst { case value: CometShuffleExchangeExec =>
          value
        }
        .getOrElse(fail("Expected a native Comet shuffle exchange"))
      val dependency = exchange.shuffleDependency
      assert(dependency.shuffleHandle.isInstanceOf[CometNativeShuffleHandle[_, _]])
      assert(shuffled.collect().sorted.toSeq == (0L until 20L))

      val manager = SparkEnv.get.shuffleManager.asInstanceOf[CometShuffleManager]
      val resolver = manager.shuffleBlockResolver
      val dataFiles = (0L until 2L).map(resolver.getDataFile(dependency.shuffleId, _))
      assert(dataFiles.forall(_.length() > 0))
      assert(manager.unregisterShuffle(dependency.shuffleId))
      assert(!dataFiles.exists(_.exists()))
      assert(!resolver.taskIdMapsForShuffle.containsKey(dependency.shuffleId))
    }
  }
}
