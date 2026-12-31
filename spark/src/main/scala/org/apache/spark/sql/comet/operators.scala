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

package org.apache.spark.sql.comet

import scala.annotation.tailrec
import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters._

import org.apache.spark.{Partition, TaskContext}
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.internal.Logging
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Ascending, Attribute, AttributeSeq, AttributeSet, Coalesce, CodegenObjectFactoryMode, CreateArray, CreateNamedStruct, ExplodeBase, Expression, ExpressionSet, Generator, Inline, LeafExpression, Literal, NamedExpression, SortOrder, Stack, XXH64}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, AggregateMode, Average, CollectList, CollectSet, Final, ImperativeAggregate, Mode, Partial, PartialMerge, Percentile, Sum}
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.catalyst.optimizer.{BuildLeft, BuildRight, BuildSide}
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.physical._
import org.apache.spark.sql.comet.execution.arrow.{CometArrowStream, CometNativeArrowSource}
import org.apache.spark.sql.comet.execution.shuffle.CometShuffleExchangeExec
import org.apache.spark.sql.comet.util.Utils
import org.apache.spark.sql.execution._
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, AQEShuffleReadExec, BroadcastQueryStageExec, QueryStageExec, ShuffleQueryStageExec}
import org.apache.spark.sql.execution.aggregate.{BaseAggregateExec, HashAggregateExec, ObjectHashAggregateExec, SortAggregateExec}
import org.apache.spark.sql.execution.columnar.InMemoryTableScanExec
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2ScanExecBase
import org.apache.spark.sql.execution.exchange.{ReusedExchangeExec, ShuffleExchangeLike}
import org.apache.spark.sql.execution.joins.{BroadcastHashJoinExec, BroadcastNestedLoopJoinExec, CartesianProductExec, HashJoin, ShuffledHashJoinExec, SortMergeJoinExec}
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, BinaryType, BooleanType, ByteType, DataType, DateType, DecimalType, DoubleType, FloatType, IntegerType, IntegralType, LongType, MapType, ShortType, StringType, StructField, StructType, TimestampNTZType, TimestampType}
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.unsafe.Platform
import org.apache.spark.util.SerializableConfiguration
import org.apache.spark.util.io.ChunkedByteBuffer

import com.google.common.base.Objects
import com.google.protobuf.CodedOutputStream

import org.apache.comet.{CometConf, CometExecIterator, CometExplainInfo, CometRuntimeException, ConfigEntry, ContribServices}
import org.apache.comet.CometSparkSessionExtensions.{isCometShuffleEnabled, withFallbackReason, withFallbackReasons}
import org.apache.comet.parquet.{CometParquetUtils, HadoopFileOutput}
import org.apache.comet.rules.CometExecRule
import org.apache.comet.serde.{CometCollectBuffer, CometOperatorSerde, Compatible, OperatorOuterClass, QueryContextInterner, SupportLevel, Unsupported}
import org.apache.comet.serde.OperatorOuterClass.{AggregateMode => CometAggregateMode, Operator}
import org.apache.comet.serde.QueryPlanSerde
import org.apache.comet.serde.QueryPlanSerde.{aggExprToProto, exprToProto, hasNonDefaultStringCollation, isStringCollationType, supportedSortType}
import org.apache.comet.serde.operator.CometSink
import org.apache.comet.shims.MergeRowsMetricsShim

/**
 * Trait for injecting per-partition planning data into operator nodes.
 *
 * Implementations handle specific operator types (e.g., Iceberg scans, Delta scans).
 */
private[comet] trait PlanDataInjector {

  /**
   * Which `OpStructCase` this injector handles. Used by `injectPlanData` for an O(1) pre-filter
   * so we don't run every injector's `canInject` against every operator in the tree.
   */
  def opStructCase: Operator.OpStructCase

  /** Check if this injector can handle the given operator. */
  def canInject(op: Operator): Boolean

  /**
   * Extract the key used to look up planning data for this operator. The key must be unique per
   * scan node within a native plan, so include the scan op's plan_id via
   * `PlanDataInjector.withPlanId(..., op.getPlanId)`. findAllPlanData throws when two scans share
   * a key with different data.
   */
  def getKey(op: Operator): Option[String]

  /**
   * What [[prepareCommon]] produces and [[inject]] consumes. Naming it lets the compiler check
   * that an injector's two halves agree instead of relying on a cast inside `inject`.
   */
  type Prepared <: AnyRef

  /**
   * Parse the partition-invariant common bytes into whatever form [[inject]] consumes.
   * `injectPlanData` memoizes the result per plan entry or per shuffle, so a wide schema's common
   * is prepared once per stage rather than once per task.
   */
  def prepareCommon(commonBytes: Array[Byte]): Prepared

  /**
   * Inject common + partition data into the operator node. `preparedCommon` is what
   * [[prepareCommon]] returned for this scan's common bytes.
   *
   * Implementations must return the node with its child list unchanged -- `injectPlanData` walks
   * the returned node's children, and relies on child reference identity to decide which
   * operators need rebuilding.
   */
  def inject(op: Operator, preparedCommon: Prepared, partitionBytes: Array[Byte]): Operator
}

/**
 * Registry and utilities for injecting per-partition planning data into operator trees.
 */
private[comet] object PlanDataInjector extends Logging {
  import java.util.{LinkedHashMap, Map => JMap}
  import java.util.concurrent.ConcurrentHashMap

  private[comet] final val maxCachedBasePlans = 16
  private[comet] final val maxCachedShuffles = 16

  /**
   * Content key for the base plan cache. The hash is the driver-computed [[planFingerprint]]
   * shipped with the plan bytes, so no task rescans the bytes to probe the cache; equality still
   * compares the bytes so a fingerprint collision cannot serve another plan.
   */
  private[comet] final class PlanKey(val bytes: Array[Byte], val fingerprint: Long) {
    override def hashCode: Int = (fingerprint ^ (fingerprint >>> 32)).toInt
    override def equals(other: Any): Boolean = other match {
      case that: PlanKey => java.util.Arrays.equals(bytes, that.bytes)
      case _ => false
    }
  }

  /**
   * 64-bit content fingerprint of a serialized plan, computed once on the driver and carried by
   * CometExecRDD so every task's cache probe reuses it. XXH64 is the same hash Spark uses for
   * xxhash64 and runs at memory speed over the byte array.
   */
  def planFingerprint(planBytes: Array[Byte]): Long =
    XXH64.hashUnsafeBytes(planBytes, Platform.BYTE_ARRAY_OFFSET.toLong, planBytes.length, 42L)

  /**
   * A prepared common message together with the exact finalized bytes it was prepared from.
   * Retaining the bytes costs one extra copy per scan entry; it is what makes the staleness check
   * in prepareShared possible.
   */
  private[comet] final class PreparedCommon(val bytes: Array[Byte], val message: AnyRef)

  /**
   * A cached parsed base plan plus the per-scan data prepared for it. Prepared commons live
   * inside their plan's cache entry, so the plan is the single eviction unit: a plan with any
   * number of scans keeps them all while it stays cached, and can never churn another plan's
   * scans out of a shared LRU.
   */
  private[comet] final class CachedPlanData(val plan: Operator) {
    // Keyed by preparedKey (injector class plus the scan's driver-computed source key). Entries
    // pin the finalized common bytes they were prepared from: scalar-subquery data filters are
    // appended after planning (see CometNativeScanExec.serializedPartitionData), so a
    // byte-identical base plan can ship different finalized commons under the same key across
    // executions.
    private[comet] val preparedCommons = new ConcurrentHashMap[String, PreparedCommon]()
  }

  // Every task of a stage deserializes its own byte-identical copy of the base plan, so
  // without a cache an executor re-parses the same operator tree once per task. Parsed
  // Operators are immutable, so one instance is safely shared across concurrent tasks.
  // Keyed by content (PlanKey hashes/compares the bytes) since the arrays are distinct.
  //
  // Entries are whole parsed plan trees, so the entry count is what bounds executor memory:
  // at most 16 recent stages' plans stay live, LRU-evicted as stages turn over. A stage
  // rerun that misses after eviction simply re-parses.
  private val basePlanCache = java.util.Collections.synchronizedMap(
    new LinkedHashMap[PlanKey, CachedPlanData](4, 0.75f, true) {
      override def removeEldestEntry(eldest: JMap.Entry[PlanKey, CachedPlanData]): Boolean = {
        size() > maxCachedBasePlans
      }
    })

  /**
   * Look up `key`, computing and inserting the value on a miss. The computation runs outside any
   * lock so unrelated misses never serialize behind each other; when two threads race the same
   * cold key, the first insert wins and the loser adopts it, so all tasks of a stage share one
   * plan entry (and with it one set of prepared per-scan commons).
   *
   * `cache` must be a `Collections.synchronizedMap` view: the check-then-put below locks the map
   * object, which is that wrapper's own mutex, so it is atomic against the wrapper's get and put
   * and against the LinkedHashMap's access-order bookkeeping. A ConcurrentHashMap would compile
   * here but its operations ignore that monitor.
   */
  private[comet] def cachedOrCompute[K, V](cache: JMap[K, V], key: K)(compute: => V): V = {
    val cached = cache.get(key)
    if (cached != null) {
      cached
    } else {
      val computed = compute
      cache.synchronized {
        val winner = cache.get(key)
        if (winner != null) {
          winner
        } else {
          cache.put(key, computed)
          computed
        }
      }
    }
  }

  /**
   * Parse a stage's base plan bytes, sharing the parsed tree and its prepared per-scan data
   * across the executor's tasks. `fingerprint` is [[planFingerprint]] of `bytes`, computed on the
   * driver. Falls back to a plain parse on eviction, so a stage rerun is always correct.
   */
  def parseBasePlan(bytes: Array[Byte], fingerprint: Long): CachedPlanData =
    cachedOrCompute(basePlanCache, new PlanKey(bytes, fingerprint))(
      new CachedPlanData(Operator.parseFrom(bytes)))

  // Registry of injectors for different operator types. The built-in injectors live in core.
  // Out-of-tree contribs (e.g. contrib-delta's `DeltaPlanDataInjector`) are discovered via the
  // standard JDK `ServiceLoader`: a contrib ships a
  // `META-INF/services/org.apache.spark.sql.comet.PlanDataInjector` resource naming its
  // implementation, so it joins the registry without core holding any compile-time reference or
  // contrib-specific code. Default builds carry no such service file, so discovery yields nothing
  // and the registry is exactly the built-ins -- zero contrib surface at runtime.
  private[comet] val injectors: Seq[PlanDataInjector] = {
    val builtin: Seq[PlanDataInjector] = Seq(IcebergPlanDataInjector, NativeScanPlanDataInjector)
    val discovered: Seq[PlanDataInjector] =
      // Defensive per-provider discovery: one misbuilt contrib jar must not take the others
      // (or the built-ins) with it. See ContribServices for why neither `toSeq` nor a single
      // try-around-the-whole-traversal is correct here.
      ContribServices.load(classOf[PlanDataInjector], getClass.getClassLoader)
    builtin ++ discovered
  }

  // O(1) lookup by op kind: most operators in any tree don't match any injector, so the per-op
  // `for (injector <- injectors if injector.canInject(op))` walk was paying N*M canInject calls
  // (N operators, M injectors) just to find no match. Keying by OpStructCase lets us skip the
  // iteration entirely for non-scan operators.
  //
  // Several injectors may share one kind: every out-of-tree contrib scan arrives as the SAME
  // generic `CONTRIB_SCAN` envelope (distinguished by its `type_url`), so Delta and Lance both
  // key here. Hence a Seq per kind rather than a single injector -- a `Map[kind, injector]` would
  // silently drop all but the last contrib. Within a kind, `canInject` disambiguates.
  private val injectorsByKind: Map[Operator.OpStructCase, Seq[PlanDataInjector]] =
    injectors.groupBy(_.opStructCase)

  /**
   * Injects planning data into a cached base plan by finding the scans that need it and applying
   * the matching injector. Each scan's prepared common is memoized inside the plan's own cache
   * entry, so it is prepared once per stage rather than once per task.
   *
   * Supports joins over multiple tables by matching each operator with its corresponding data
   * based on a key (e.g., metadata_location for Iceberg).
   *
   * Operators are immutable protobuf messages, so any subtree needing no injection is returned by
   * reference rather than rebuilt; only the root-to-scan paths are rebuilt.
   */
  def injectPlanData(
      cachedPlan: CachedPlanData,
      commonByKey: Map[String, Array[Byte]],
      partitionByKey: Map[String, Array[Byte]]): Operator =
    injectPlanData(cachedPlan.plan, commonByKey, partitionByKey, cachedPlan.preparedCommons)

  // The native shuffle writer's unified plan differs per task (output paths), so those plans
  // never pass through parseBasePlan. Prepared commons for that path are scoped to the
  // shuffleId instead: one shuffle stage's scans still share a single eviction unit.
  private val shufflePreparedCommons = java.util.Collections.synchronizedMap(
    new LinkedHashMap[Integer, ConcurrentHashMap[String, PreparedCommon]](4, 0.75f, true) {
      override def removeEldestEntry(
          eldest: JMap.Entry[Integer, ConcurrentHashMap[String, PreparedCommon]]): Boolean = {
        size() > maxCachedShuffles
      }
    })

  /**
   * Injects planning data into the native shuffle writer's per-task plan, sharing each scan's
   * prepared common across the shuffle's map tasks. A shuffleId never spans executions, so the
   * finalized common bytes under a key cannot change within one entry's lifetime.
   */
  def injectPlanDataForShuffle(
      shuffleId: Int,
      op: Operator,
      commonByKey: Map[String, Array[Byte]],
      partitionByKey: Map[String, Array[Byte]]): Operator = {
    val prepared = cachedOrCompute(shufflePreparedCommons, Integer.valueOf(shuffleId))(
      new ConcurrentHashMap[String, PreparedCommon]())
    injectPlanData(op, commonByKey, partitionByKey, prepared)
  }

  // A shuffle's prepared data dies with the shuffle, and shuffle ids restart at zero for every
  // SparkContext in the JVM, so a recreated context would otherwise keep stacking new scan keys
  // under ids the last context already used. The shuffle managers call this from
  // unregisterShuffle.
  private[comet] def releasePreparedShuffle(shuffleId: Int): Unit = {
    val _ = shufflePreparedCommons.remove(Integer.valueOf(shuffleId))
  }

  // Both stores are JVM-wide statics that assume one active SparkContext per JVM, so the shuffle
  // managers drop them together from stop, before the next context can fill them.
  private[comet] def releaseAll(): Unit = {
    shufflePreparedCommons.clear()
    basePlanCache.clear()
  }

  /** Test-only view: each cached shuffle id with the memo keys prepared under it. */
  private[comet] def preparedShuffleSnapshot: Map[Int, Set[String]] =
    shufflePreparedCommons.synchronized {
      shufflePreparedCommons.asScala.map { case (id, prepared) =>
        id.intValue() -> prepared.keySet().asScala.toSet
      }.toMap
    }

  /** Test-only view: each cached plan's fingerprint with the memo keys prepared under it. */
  private[comet] def basePlanSnapshot: Map[Long, Set[String]] =
    basePlanCache.synchronized {
      basePlanCache.asScala.map { case (key, cached) =>
        key.fingerprint -> cached.preparedCommons.keySet().asScala.toSet
      }.toMap
    }

  /**
   * Memo key for one injector's prepared common. Every contrib scan arrives as the same
   * CONTRIB_SCAN envelope, so two injectors can agree on a scan key; the class prefix keeps their
   * prepared objects apart. It assumes one classloader per injector class.
   */
  private[comet] def preparedKey(injector: PlanDataInjector, key: String): String =
    s"${injector.getClass.getName}:$key"

  /**
   * A scan's planning data key: its content key plus the scan op's `plan_id`. Two scans of one
   * table can match on the content key yet read different files, such as the two sides of a
   * bucketed or storage-partitioned self-join.
   *
   * The key is stable: it comes from the scan's own nativeOp `plan_id`, which parent blocks embed
   * unchanged. The driver and executors therefore compute the same key, and so do copies of the
   * exec, since a copy keeps its nativeOp.
   *
   * The key is unique: every scan in a native block was converted from its own CometScanExec or
   * BatchScanExec. Spark assigns `SparkPlan.id` per plan-node instance from a JVM-wide counter,
   * so two scans in one block never share it.
   */
  private[comet] def withPlanId(key: String, planId: Int): String = s"$key#$planId"

  private def injectPlanData(
      op: Operator,
      commonByKey: Map[String, Array[Byte]],
      partitionByKey: Map[String, Array[Byte]],
      preparedCommons: ConcurrentHashMap[String, PreparedCommon]): Operator = {

    // O(1) by op kind, then a canInject confirm (which may inspect detail fields like `hasCommon`
    // / `!hasFilePartition`). Most operators in any tree are non-scan and skip the lookup body.
    val injectedOp =
      injectorsByKind.get(op.getOpStructCase).flatMap(_.find(_.canInject(op))) match {
        case Some(injector) =>
          injector.getKey(op) match {
            case Some(key) =>
              (commonByKey.get(key), partitionByKey.get(key)) match {
                case (Some(commonBytes), Some(partitionBytes)) =>
                  val prepared = prepareShared(injector, key, commonBytes, preparedCommons)
                  injector.inject(op, prepared, partitionBytes)
                case _ =>
                  throw new CometRuntimeException(s"Missing planning data for key: $key")
              }
            case None => op
          }
        case _ => op
      }

    // Recursively process children, rebuilding this node only if one of them actually changed.
    // Injectors preserve children, so `injectedOp` has the same child list as `op` either way.
    // The builder is created on the first changed child, so unchanged nodes allocate nothing.
    val children = injectedOp.getChildrenList
    val numChildren = children.size()
    var builder: Operator.Builder = null
    var i = 0
    while (i < numChildren) {
      val child = children.get(i)
      val injectedChild = injectPlanData(child, commonByKey, partitionByKey, preparedCommons)
      if (injectedChild ne child) {
        if (builder == null) {
          builder = injectedOp.toBuilder
        }
        builder.setChildren(i, injectedChild)
      }
      i += 1
    }
    if (builder == null) injectedOp else builder.build()
  }

  /**
   * Prepared-common lookup scoped to the caller's memo. The byte comparison guards against a
   * finalized common that changed under the same key -- scalar-subquery data filters resolve per
   * execution -- so a stale entry is replaced, never served. Two overlapping executions
   * alternating different finalized bytes under one key just alternate the slot: correct, only
   * losing reuse for the overlap. A miss prepares outside the map's lock, and tasks racing the
   * same cold key all adopt whichever equal-bytes entry lands first, so a stage shares one
   * prepared instance per scan on this path exactly as it shares one parsed plan.
   */
  private[comet] def prepareShared(
      injector: PlanDataInjector,
      key: String,
      commonBytes: Array[Byte],
      preparedCommons: ConcurrentHashMap[String, PreparedCommon]): injector.Prepared = {
    val memoKey = preparedKey(injector, key)
    val hit = preparedCommons.get(memoKey)
    val winner =
      if (hit != null && java.util.Arrays.equals(hit.bytes, commonBytes)) {
        hit
      } else {
        val fresh = new PreparedCommon(commonBytes, injector.prepareCommon(commonBytes))
        // merge is atomic per key: keep an equal-bytes entry that landed meanwhile and discard
        // the fresh one, otherwise install fresh over the stale or absent slot.
        preparedCommons.merge(
          memoKey,
          fresh,
          (current: PreparedCommon, _: PreparedCommon) =>
            if (java.util.Arrays.equals(current.bytes, commonBytes)) current else fresh)
      }
    // The memo key carries the injector class, so this slot only ever holds its own type.
    winner.message.asInstanceOf[injector.Prepared]
  }

  def serializeOperator(op: Operator): Array[Byte] = {
    val size = op.getSerializedSize
    val bytes = new Array[Byte](size)
    val codedOutput = CodedOutputStream.newInstance(bytes)
    op.writeTo(codedOutput)
    codedOutput.checkNoSpaceLeft()
    bytes
  }

  /**
   * Find all plan nodes with per-partition planning data in the plan tree. Returns two maps keyed
   * by a unique identifier: one for common data (shared across partitions) and one for
   * per-partition data.
   *
   * Recognises Iceberg scans (keyed by metadata_location, scan_hash_code and the op's plan_id,
   * see IcebergPlanDataInjector.getKey) plus any leaf scan that surfaces its data via the
   * [[CometScanWithPlanData]] trait (`CometNativeScanExec` and out-of-tree contrib scans such as
   * the Delta contrib's `CometDeltaNativeScanExec`).
   *
   * Stops at stage boundaries (shuffle exchanges, etc.) because partition indices are only valid
   * within the same stage.
   *
   * @return
   *   (commonByKey, perPartitionByKey) - common data is shared, per-partition varies
   */
  private[comet] def findAllPlanData(
      plan: SparkPlan): (Map[String, Array[Byte]], Map[String, Array[PartitionPlanData]]) = {
    plan match {
      case iceberg: CometIcebergNativeScanExec =>
        // Trigger Spark's standard prepare -> waitForSubqueries lifecycle so DPP
        // InSubqueryExec values are resolved before commonData is read. Without this,
        // the parent CometNativeExec.executeQuery flow never invokes the scan's
        // executeQuery, leaving DPP unresolved and forcing a sync-on-this await inside
        // the serializedPartitionData lazy val initializer (a known deadlock surface).
        iceberg.ensureSubqueriesResolved()
        // Post the Iceberg planning metrics to the SQL UI here rather than only from the scan's
        // doExecuteColumnar: when the scan is fused under a parent native operator, its own
        // doExecuteColumnar never runs, so this walk is the only execution-time hook that reaches
        // it. sendDriverMetrics guards on the execution id, so the standalone-scan path (which
        // posts from doExecuteColumnar) and this fused path never double-post.
        iceberg.sendDriverMetrics()
        if (iceberg.commonData.nonEmpty && iceberg.perPartitionData.nonEmpty) {
          // A self-join/self-merge can put two scans of the same table (same metadata_location)
          // in one native plan, and they can match on scan_hash_code too while reading
          // different files, so the key also carries the op's plan_id (see withPlanId).
          // Computing it via IcebergPlanDataInjector.getKey, the same function injectPlanData
          // uses to look it up, keeps the two sides from drifting apart.
          IcebergPlanDataInjector.getKey(iceberg.nativeOp) match {
            case Some(key) =>
              (Map(key -> iceberg.commonData), Map(key -> iceberg.perPartitionData))
            case None =>
              (Map.empty, Map.empty)
          }
        } else {
          (Map.empty, Map.empty)
        }

      // Generic path for leaf scans that surface planning data via the
      // `CometScanWithPlanData` trait. Catches `CometNativeScanExec` and any contrib
      // leaf scan (e.g. the Delta contrib's `CometDeltaNativeScanExec`) without
      // requiring core to compile-time reference contrib classes. The trait's
      // `self: CometLeafExec` self-type guarantees this is also a `CometLeafExec`, so
      // the compound pattern always matches and we can drive the subquery lifecycle
      // directly -- there is no silent "not a leaf" skip.
      case s: CometLeafExec with CometScanWithPlanData =>
        s.ensureSubqueriesResolved()
        s.sendDriverMetrics()
        if (s.commonData.nonEmpty && s.perPartitionData.nonEmpty) {
          (
            Map(s.sourceKey -> s.commonData),
            Map(s.sourceKey -> PartitionPlanData.wrap(s.perPartitionData)))
        } else {
          (Map.empty, Map.empty)
        }

      // Broadcast stages are boundaries - don't collect per-partition data from inside them.
      // After DPP filtering, broadcast scans may have different partition counts than the
      // probe side, causing ArrayIndexOutOfBoundsException in CometExecRDD.getPartitions.
      case _: BroadcastQueryStageExec | _: CometBroadcastExchangeExec =>
        (Map.empty, Map.empty)

      // Stage boundaries - stop searching (partition indices won't align after these)
      case _: ShuffleQueryStageExec | _: AQEShuffleReadExec | _: CometShuffleExchangeExec |
          _: CometUnionExec | _: CometTakeOrderedAndProjectExec | _: CometCoalesceExec |
          _: CometCollectMetricsExec | _: ReusedExchangeExec | _: CometSparkToColumnarExec =>
        (Map.empty, Map.empty)

      // Continue searching through other operators, combining results from all children
      case _ =>
        val results = plan.children.map(findAllPlanData)
        (
          mergeByKey(results.map(_._1))(java.util.Arrays.equals(_, _)),
          mergeByKey(results.map(_._2))(PartitionPlanData.same))
    }
  }

  /**
   * Merges the planning data found under sibling subtrees. The injector looks data up by key, so
   * two scans sharing a key would both read whichever entry survived. The same data reached twice
   * is kept once; different data under one key is a planning bug and fails the query rather than
   * returning another scan's rows.
   */
  private def mergeByKey[V](maps: Seq[Map[String, V]])(same: (V, V) => Boolean): Map[String, V] =
    maps.foldLeft(Map.empty[String, V]) { (merged, next) =>
      next.foldLeft(merged) { case (acc, (key, value)) =>
        acc.get(key) match {
          case None => acc + (key -> value)
          case Some(existing) if same(existing, value) => acc
          case Some(_) =>
            throw new CometRuntimeException(
              s"Two scans in one native plan have different planning data under key $key")
        }
      }
    }
}

/**
 * Injector for Iceberg scan operators.
 */
private[comet] object IcebergPlanDataInjector extends PlanDataInjector {

  override type Prepared = OperatorOuterClass.IcebergScanCommon

  override val opStructCase: Operator.OpStructCase = Operator.OpStructCase.ICEBERG_SCAN

  override def canInject(op: Operator): Boolean =
    op.hasIcebergScan &&
      op.getIcebergScan.getFileScanTasksCount == 0 &&
      op.getIcebergScan.hasCommon

  override def getKey(op: Operator): Option[String] = {
    val common = op.getIcebergScan.getCommon
    Some(
      PlanDataInjector
        .withPlanId(s"${common.getMetadataLocation}_${common.getScanHashCode}", op.getPlanId))
  }

  // Parsed once per stage or shuffle by injectPlanData's memo, never per partition.
  override def prepareCommon(commonBytes: Array[Byte]): Prepared =
    OperatorOuterClass.IcebergScanCommon.parseFrom(commonBytes)

  override def inject(op: Operator, common: Prepared, partitionBytes: Array[Byte]): Operator = {
    val scan = op.getIcebergScan

    val partition = OperatorOuterClass.IcebergScan.parseFrom(partitionBytes)

    val scanBuilder = scan.toBuilder
    // The partition carries the per-file pool entries its tasks use, which the common block does
    // not hold. mergeFrom appends repeated fields, so the tasks' indices, which start at 0, stay
    // valid.
    if (partition.hasCommon) {
      scanBuilder.setCommon(common.toBuilder.mergeFrom(partition.getCommon))
    } else {
      scanBuilder.setCommon(common)
    }
    scanBuilder.addAllFileScanTasks(partition.getFileScanTasksList)

    op.toBuilder.setIcebergScan(scanBuilder).build()
  }
}

/**
 * Injector for NativeScan operators.
 */
private[comet] object NativeScanPlanDataInjector extends PlanDataInjector {

  override type Prepared = OperatorOuterClass.NativeScanCommon

  override val opStructCase: Operator.OpStructCase = Operator.OpStructCase.NATIVE_SCAN

  override def canInject(op: Operator): Boolean =
    op.hasNativeScan &&
      op.getNativeScan.hasCommon &&
      !op.getNativeScan.hasFilePartition

  override def getKey(op: Operator): Option[String] = {
    val scan = op.getNativeScan
    // The driver hashes the common once and ships the hash inside the plan
    // (CometNativeScanExec.apply), so no per-task hashing happens here; deriving from the
    // common is only a fallback for plans built without one. The plan_id matches the one
    // CometNativeScanExec.apply folds into sourceKey.
    val key =
      if (scan.hasSourceKeyHash) sourceKey(scan.getCommon.getSource, scan.getSourceKeyHash)
      else sourceKey(scan.getCommon)
    Some(PlanDataInjector.withPlanId(key, op.getPlanId))
  }

  /**
   * A native scan's content key: the scan's source plus [[sourceKeyHash]]. The planning data is
   * stored and looked up under this key plus the op's plan_id (PlanDataInjector.withPlanId).
   * `CometNativeScanExec.apply` computes the hash once on the driver and embeds it in the
   * NativeScan proto, so [[getKey]] rebuilds the identical string from the source already carried
   * by the common.
   */
  private[comet] def sourceKey(common: OperatorOuterClass.NativeScanCommon): String =
    sourceKey(common.getSource, sourceKeyHash(common))

  private[comet] def sourceKey(source: String, hash: Int): String = s"${source}_$hash"

  /**
   * Hash of the parts of a common that distinguish two scans of the same source: schema, data
   * filters, projection and fields. Data filters are stripped of their `QueryContext` before
   * hashing so the hash is stable across interning (see `QueryContextInterner`): the
   * executor-side fallback derivation sees the interned plan while the driver holds the
   * un-interned form. Only data filters can carry a context, so the rest is hashed as-is.
   */
  private[comet] def sourceKeyHash(common: OperatorOuterClass.NativeScanCommon): Int = {
    val dataFilters = common.getDataFiltersList.asScala
      .map(QueryContextInterner.stripQueryContexts(_).toString)
    val keyComponents = Seq(
      common.getRequiredSchemaList.toString,
      dataFilters.mkString("[", ", ", "]"),
      common.getProjectionVectorList.toString,
      common.getFieldsList.toString)
    keyComponents.mkString("|").hashCode
  }

  // Parsing wide-schema commons dominates inject(); injectPlanData memoizes the result in the
  // base plan's cache entry so it runs once per stage on that path.
  override def prepareCommon(commonBytes: Array[Byte]): Prepared =
    OperatorOuterClass.NativeScanCommon.parseFrom(commonBytes)

  override def inject(op: Operator, common: Prepared, partitionBytes: Array[Byte]): Operator = {
    val partitionOnly = OperatorOuterClass.NativeScan.parseFrom(partitionBytes)

    // Build complete NativeScan with common fields + this partition's file list
    val scanBuilder = OperatorOuterClass.NativeScan.newBuilder()
    scanBuilder.setCommon(common)
    scanBuilder.setFilePartition(partitionOnly.getFilePartition)

    op.toBuilder.setNativeScan(scanBuilder).build()
  }
}

/**
 * A Comet physical operator
 */
abstract class CometExec extends CometPlan {

  /** The original Spark operator from which this Comet operator is converted from */
  def originalPlan: SparkPlan

  /**
   * Rebuilds the Spark operator represented by this Comet operator with reverted children.
   *
   * Operators whose Comet representation changes the Spark plan shape or whose live state differs
   * from the original Spark plan must override this method.
   */
  def sparkFallback(newChildren: Seq[SparkPlan]): SparkPlan = {
    val sparkPlan = originalPlan
    if (sparkPlan == null) {
      throw new CometExec.InvalidSparkFallbackException(
        s"${getClass.getSimpleName} has no original Spark plan")
    }
    if (newChildren.exists(_ eq sparkPlan)) {
      throw new CometExec.InvalidSparkFallbackException(
        s"${getClass.getSimpleName} aliases its original Spark plan with a child")
    }
    if (sparkPlan.children.size != newChildren.size) {
      throw new CometExec.InvalidSparkFallbackException(
        s"${getClass.getSimpleName} cannot restore ${sparkPlan.getClass.getSimpleName}: " +
          s"expected ${sparkPlan.children.size} children but received ${newChildren.size}")
    }
    sparkPlan.withNewChildren(newChildren)
  }

  /** Comet always support columnar execution */
  override def supportsColumnar: Boolean = true

  override def output: Seq[Attribute] = originalPlan.output

  override def doExecute(): RDD[InternalRow] =
    ColumnarToRowExec(this).doExecute()

  override def executeCollect(): Array[InternalRow] =
    ColumnarToRowExec(this).executeCollect()

  override def outputOrdering: Seq[SortOrder] = originalPlan.outputOrdering

  // `CometExec` reuses the outputPartitioning of the original SparkPlan.
  // Note that if the outputPartitioning of the original SparkPlan depends on its children,
  // we should override this method in the specific CometExec, because Spark AQE may change the
  // outputPartitioning of SparkPlan, e.g., AQEShuffleReadExec.
  override def outputPartitioning: Partitioning = originalPlan.outputPartitioning

  protected def setSubqueries(planId: Long, sparkPlan: SparkPlan): Unit = {
    sparkPlan.children.foreach(setSubqueries(planId, _))

    sparkPlan.expressions.foreach {
      _.collect { case sub: ScalarSubquery =>
        CometScalarSubquery.setSubquery(planId, sub)
      }
    }
  }

  protected def cleanSubqueries(planId: Long, sparkPlan: SparkPlan): Unit = {
    sparkPlan.children.foreach(cleanSubqueries(planId, _))

    sparkPlan.expressions.foreach {
      _.collect { case sub: ScalarSubquery =>
        CometScalarSubquery.removeSubquery(planId, sub)
      }
    }
  }

  /** Collects all ScalarSubquery expressions from a plan tree. */
  protected def collectSubqueries(sparkPlan: SparkPlan): Seq[ScalarSubquery] = {
    val childSubqueries = sparkPlan.children.flatMap(collectSubqueries)
    val planSubqueries = sparkPlan.expressions.flatMap {
      _.collect { case sub: ScalarSubquery => sub }
    }
    childSubqueries ++ planSubqueries
  }
}

/**
 * Declares the distribution of the Spark operator that a Comet operator replaces. Without it
 * AQE's OptimizeSkewInRebalancePartitions can split a skewed partition under an operator that
 * needs its input clustered, because ValidateRequirements has nothing to reject, and one key then
 * yields several rows. Mix it into operators that replace a clustering aggregate or window. A
 * join mixes in [[CometDelegatesJoinChildDistribution]] instead.
 */
trait CometDelegatesRequiredChildDistribution extends CometExec {
  override def requiredChildDistribution: Seq[Distribution] =
    originalPlan.requiredChildDistribution
}

/**
 * [[CometDelegatesRequiredChildDistribution]] for a join. A storage-partitioned join, whose sides
 * are key-grouped scans that Spark joins with no exchange, declares no requirement. No shuffle
 * sits below it for AQE to split. EnsureRequirements only accepts such a join when it is Spark's
 * own join operator, and in Spark 4.1 only over Spark's own scans. So when AQE plans a DPP
 * subquery's converted plan again, it would put an exchange under each side that it has no
 * logical link for (#7441). The sides are the join's current children, which are Comet operators,
 * because conversion works bottom-up and AQE can later swap in query stages.
 */
trait CometDelegatesJoinChildDistribution extends CometDelegatesRequiredChildDistribution {
  override def requiredChildDistribution: Seq[Distribution] =
    if (children.forall(CometExec.isStoragePartitioned)) {
      children.map(_ => UnspecifiedDistribution)
    } else {
      super.requiredChildDistribution
    }
}

object CometExec {
  final class InvalidSparkFallbackException(message: String)
      extends IllegalArgumentException(message)

  /**
   * Whether `plan` reads only key-grouped scans, with no shuffle above them. This is how Spark
   * plans each side of a storage-partitioned join. A scan counts only when the scan it replaces
   * or wraps was planned key-grouped, so a table read without grouping does not.
   */
  private[comet] def isStoragePartitioned(plan: SparkPlan): Boolean =
    !plan.exists(_.isInstanceOf[ShuffleExchangeLike]) &&
      plan.collectLeaves().forall {
        // Spark's own scans, and CometBatchScanExec, which extends DataSourceV2ScanExecBase.
        case scan: DataSourceV2ScanExecBase => scan.keyGroupedPartitioning.isDefined
        // originalPlan is null on a canonicalized copy
        case scan: CometIcebergNativeScanExec =>
          scan.originalPlan != null && scan.originalPlan.keyGroupedPartitioning.isDefined
        case _ => false
      }

  // An unique id for each CometExecIterator, used to identify the native query execution.
  private val curId = new java.util.concurrent.atomic.AtomicLong()

  def newIterId: Long = curId.getAndIncrement()

  /**
   * Serialize a native plan to bytes. Use this method to serialize the plan once before calling
   * getCometIterator for each partition, avoiding repeated serialization.
   */
  def serializeNativePlan(nativePlan: Operator): Array[Byte] = {
    val size = nativePlan.getSerializedSize
    val bytes = new Array[Byte](size)
    val codedOutput = CodedOutputStream.newInstance(bytes)
    nativePlan.writeTo(codedOutput)
    codedOutput.checkNoSpaceLeft()
    bytes
  }

  /**
   * The childless operators of a native plan, depth first. Its `Scan` and `ShuffleScan` leaves
   * read the block's inputs in this order.
   */
  def nativeLeaves(op: Operator): Seq[Operator] =
    if (op.getChildrenCount == 0) Seq(op)
    else op.getChildrenList.asScala.toSeq.flatMap(nativeLeaves)

  /**
   * The input indices of a native plan that its `ShuffleScan` leaves read. Each `Scan` or
   * `ShuffleScan` leaf reads one input, in [[nativeLeaves]] order.
   */
  def findShuffleScanIndices(plan: Operator): Set[Int] =
    nativeLeaves(plan)
      .filter(leaf => leaf.hasScan || leaf.hasShuffleScan)
      .zipWithIndex
      .collect { case (leaf, index) if leaf.hasShuffleScan => index }
      .toSet

  def getCometIterator(
      inputObjects: Array[Object],
      numOutputCols: Int,
      nativePlan: Operator,
      numParts: Int,
      partitionIdx: Int): CometExecIterator = {
    getCometIterator(
      inputObjects,
      numOutputCols,
      nativePlan,
      CometMetricNode(Map.empty),
      numParts,
      partitionIdx,
      broadcastedHadoopConfForEncryption = None,
      encryptedFilePaths = Seq.empty,
      outputStream = None)
  }

  /**
   * Create a CometExecIterator with a pre-serialized native plan. Use this overload when
   * executing the same plan across multiple partitions to avoid serializing the plan repeatedly.
   * `sqlConf` is captured on the driver; see [[CapturedSQLConf]].
   */
  def getCometIterator(
      inputObjects: Array[Object],
      numOutputCols: Int,
      serializedPlan: Array[Byte],
      numParts: Int,
      partitionIdx: Int,
      sqlConf: CapturedSQLConf,
      outputTypes: Seq[DataType]): CometExecIterator = sqlConf.withConf {
    new CometExecIterator(
      newIterId,
      inputObjects,
      numOutputCols,
      serializedPlan,
      CometMetricNode(Map.empty),
      numParts,
      partitionIdx,
      broadcastedHadoopConfForEncryption = None,
      encryptedFilePaths = Seq.empty,
      outputTypes = outputTypes)
  }

  def getCometIterator(
      inputObjects: Array[Object],
      numOutputCols: Int,
      nativePlan: Operator,
      nativeMetrics: CometMetricNode,
      numParts: Int,
      partitionIdx: Int,
      broadcastedHadoopConfForEncryption: Option[Broadcast[SerializableConfiguration]],
      encryptedFilePaths: Seq[String],
      outputStream: Option[HadoopFileOutput]): CometExecIterator = {
    val bytes = serializeNativePlan(nativePlan)
    new CometExecIterator(
      newIterId,
      inputObjects,
      numOutputCols,
      bytes,
      nativeMetrics,
      numParts,
      partitionIdx,
      broadcastedHadoopConfForEncryption,
      encryptedFilePaths,
      outputStream = outputStream)
  }

  /**
   * Executes this Comet operator and serialized output ColumnarBatch into bytes.
   */
  def getByteArrayRdd(cometPlan: CometPlan): RDD[(Long, ChunkedByteBuffer)] = {
    cometPlan.executeColumnar().mapPartitionsInternal { iter =>
      Utils.serializeBatches(iter)
    }
  }
}

/**
 * Per-partition execution context for a native subtree rooted at a [[CometNativeExec]] boundary.
 * Built once on the driver from the SparkPlan tree, then consumed by either
 * [[CometNativeExec.executeColumnarWithContext]] (to build a [[CometExecRDD]]) or the
 * native-shuffle path (to drive [[CometNativeShuffleWriter]]). Captures broadcast partition
 * alignment, plan-data, subqueries, encryption options, and per-partition file paths so each
 * consumer doesn't re-walk the tree.
 */
private[comet] case class NativeExecContext(
    inputs: Seq[RDD[_]],
    numPartitions: Int,
    subqueries: Seq[ScalarSubquery],
    broadcastedHadoopConfForEncryption: Option[Broadcast[SerializableConfiguration]],
    encryptedFilePaths: Seq[String],
    commonByKey: Map[String, Array[Byte]],
    // @transient: this holds one serialized scan-plan-data blob per partition, so at high partition
    // counts it is huge. It is only read on the driver (to slice per partition onto each task's
    // Partition object - see CometNativeShuffleInputRDD / CometExecRDD); the executor reads its own
    // slice, never this map. Keeping it off the wire stops it from bloating the broadcast task
    // binary when this context rides on the non-transient CometShuffleDependency.nativeShuffleSpec.
    @transient perPartitionByKey: Map[String, Array[PartitionPlanData]],
    shuffleScanIndices: Set[Int],
    hasScanInput: Boolean,
    // Like plan data, file paths are sliced onto each task's Partition on the driver.
    @transient perPartitionFilePaths: Array[Seq[String]] = Array.empty) {
  // Catch shape divergence (e.g. broadcast scans with different partition counts after DPP
  // filtering) at construction so consumers don't trip ArrayIndexOutOfBoundsException at
  // partition idx access time.
  require(
    perPartitionByKey.values.forall(_.length == numPartitions),
    s"All per-partition arrays must have length $numPartitions, but found: " +
      perPartitionByKey.map { case (key, arr) => s"$key -> ${arr.length}" }.mkString(", "))
}

/**
 * A Comet native physical operator.
 */
abstract class CometNativeExec extends CometExec {

  /**
   * The serialized native query plan, optional. This is only defined when the current node is the
   * "boundary" node between native and Spark.
   */
  def serializedPlanOpt: SerializedPlan

  /** The Comet native operator */
  def nativeOp: Operator

  override protected def doPrepare(): Unit = prepareSubqueries(this)

  override lazy val metrics: Map[String, SQLMetric] =
    CometMetricNode.baselineMetrics(sparkContext)

  private def prepareSubqueries(sparkPlan: SparkPlan): Unit = {
    val runningSubqueries = new ArrayBuffer[ExecSubqueryExpression]

    sparkPlan.children.foreach(prepareSubqueries)

    sparkPlan.expressions.foreach {
      _.collect { case e: ScalarSubquery =>
        runningSubqueries += e
      }
    }

    // fill in the result of subqueries
    runningSubqueries.foreach { sub =>
      sub.updateResult()
    }

    runningSubqueries.clear()
  }

  override def doExecuteColumnar(): RDD[ColumnarBatch] =
    executeColumnarWithContext(buildNativeContext())

  /**
   * Build a [[CometExecRDD]] from a precomputed [[NativeExecContext]]. Public so the native
   * shuffle path can sample (RangePartitioning) without re-walking the SparkPlan tree and
   * re-broadcasting the encryption Hadoop conf.
   */
  private[comet] def executeColumnarWithContext(ctx: NativeExecContext): RDD[ColumnarBatch] =
    executeColumnarWithContext(ctx, CometMetricNode.fromCometPlan(this))

  private[comet] def executeColumnarWithContext(
      ctx: NativeExecContext,
      nativeMetrics: CometMetricNode): RDD[ColumnarBatch] = {
    val serializedPlan = serializedPlanOpt.plan.getOrElse(
      throw new CometRuntimeException(
        s"CometNativeExec should not be executed directly without a serialized plan: $this"))

    new CometExecRDD(
      sparkContext,
      ctx.inputs,
      ctx.commonByKey,
      ctx.perPartitionByKey,
      serializedPlan,
      PlanDataInjector.planFingerprint(serializedPlan),
      ctx.numPartitions,
      output.length,
      nativeMetrics,
      ctx.subqueries,
      ctx.broadcastedHadoopConfForEncryption,
      ctx.encryptedFilePaths,
      ctx.shuffleScanIndices,
      perPartitionFilePaths = ctx.perPartitionFilePaths,
      outputTypes = output.map(_.dataType)) {
      override def compute(split: Partition, context: TaskContext): Iterator[ColumnarBatch] = {
        // Register before super.compute creates the CometExecIterator, so this listener runs
        // after the iterator's close has published the final scan metrics.
        if (ctx.hasScanInput) {
          Option(context).foreach(nativeMetrics.reportScanInputMetrics)
        }
        super.compute(split, context)
      }
    }
  }

  /**
   * Walk this CometNativeExec subtree once and gather everything needed to launch native
   * execution. See [[NativeExecContext]] for the field set.
   */
  private[comet] def buildNativeContext(): NativeExecContext = {
    // Find native scans that need encryption: build a hadoopConf per relation, broadcast it once
    // so executors can decrypt on read. Capped at one because we only broadcast one conf per
    // CometExecIterator (see #2447 for history of the per-relation map approach).
    val encryptionOptions =
      mutable.ArrayBuffer.empty[(Broadcast[SerializableConfiguration], Seq[String])]
    foreachUntilCometInput(this) {
      case scan: CometNativeScanExec =>
        // Bring in any SQLConf "spark.hadoop.*" configs and the per-relation options, since
        // different tables may have different decryption properties.
        val hadoopConf = scan.relation.sparkSession.sessionState
          .newHadoopConfWithOptions(scan.relation.options)
        if (CometParquetUtils.encryptionEnabled(hadoopConf)) {
          // hadoopConf isn't serializable, so ship it to executors via a broadcast.
          val broadcastedConf = scan.relation.sparkSession.sparkContext
            .broadcast(new SerializableConfiguration(hadoopConf))
          encryptionOptions += ((broadcastedConf, scan.relation.inputFiles.toSeq))
        }
      case _ =>
    }
    assert(
      encryptionOptions.size <= 1,
      "We expect one native scan that requires encryption reading in a Comet plan," +
        " since we will broadcast one hadoopConf.")
    val (broadcastedHadoopConfForEncryption, encryptedFilePaths) =
      encryptionOptions.headOption match {
        case Some((conf, paths)) => (Some(conf), paths)
        case None => (None, Seq.empty)
      }

    // Find planning data within this stage (stops at shuffle boundaries).
    val (commonByKey, perPartitionByKey) = PlanDataInjector.findAllPlanData(this)

    // Collect the input batches from the child operators. Non-shuffle inputs become
    // RDD[ArrowArrayStream] (one stream per partition, exported via the C Stream Interface
    // for native consumption); shuffle inputs stay as CometShuffledBatchRDD.
    val sparkPlans = ArrayBuffer.empty[SparkPlan]
    val inputs = ArrayBuffer.empty[RDD[_]]

    foreachUntilCometInput(this)(sparkPlans += _)

    // Find the first non broadcast plan
    val firstNonBroadcastPlan = sparkPlans.zipWithIndex.find {
      case (_: CometBroadcastExchangeExec, _) => false
      case (BroadcastQueryStageExec(_, _: CometBroadcastExchangeExec, _), _) => false
      case (BroadcastQueryStageExec(_, _: ReusedExchangeExec, _), _) => false
      case (ReusedExchangeExec(_, _: CometBroadcastExchangeExec), _) => false
      case _ => true
    }

    val containsBroadcastInput = sparkPlans.exists {
      case _: CometBroadcastExchangeExec => true
      case BroadcastQueryStageExec(_, _: CometBroadcastExchangeExec, _) => true
      case BroadcastQueryStageExec(_, _: ReusedExchangeExec, _) => true
      case ReusedExchangeExec(_, _: CometBroadcastExchangeExec) => true
      case _ => false
    }

    // If the first non broadcast plan is not found, it means all the plans are broadcast plans.
    // This is not expected, so throw an exception.
    if (containsBroadcastInput && firstNonBroadcastPlan.isEmpty) {
      throw new CometRuntimeException(s"Cannot find the first non broadcast plan: $this")
    }

    def isShuffleScanInput(plan: SparkPlan): Boolean = plan match {
      case _: CometShuffleExchangeExec | _: ShuffleQueryStageExec | _: AQEShuffleReadExec =>
        true
      case ReusedExchangeExec(_, _: CometShuffleExchangeExec) => true
      case _ => false
    }

    // The protobuf is the source of truth for whether a slot is a ShuffleScan or a regular
    // Scan: `CometExchangeSink.shouldUseShuffleScan` only fires for AQE wrappers
    // (`ShuffleQueryStageExec`), so a bare non-AQE `CometShuffleExchangeExec` always serializes
    // as a regular Scan regardless of `COMET_SHUFFLE_DIRECT_READ_ENABLED`. Driving the JVM
    // dispatch from `shuffleScanIndices` instead of the conf keeps the two aligned.
    val shuffleScanIndices = CometExec.findShuffleScanIndices(nativeOp)

    def isBroadcastInput(plan: SparkPlan): Boolean = plan match {
      case _: CometBroadcastExchangeExec => true
      case BroadcastQueryStageExec(_, _: CometBroadcastExchangeExec, _) => true
      case BroadcastQueryStageExec(_, _: ReusedExchangeExec, _) => true
      case ReusedExchangeExec(_, _: CometBroadcastExchangeExec) => true
      case _ => false
    }

    // Unwrap any number of AQE / reuse wrappers to find a CometBroadcastExchangeExec, if
    // present. Returns the unwrapped exchange for input wiring -- broadcast partition counts
    // are coerced to match firstNonBroadcastPlanNumPartitions, so we always read from the
    // underlying exchange directly.
    def asBroadcastExchange(plan: SparkPlan): Option[CometBroadcastExchangeExec] =
      plan match {
        case c: CometBroadcastExchangeExec => Some(c)
        case BroadcastQueryStageExec(_, c: CometBroadcastExchangeExec, _) => Some(c)
        case ReusedExchangeExec(_, c: CometBroadcastExchangeExec) => Some(c)
        case BroadcastQueryStageExec(
              _,
              ReusedExchangeExec(_, c: CometBroadcastExchangeExec),
              _) =>
          Some(c)
        case _ => None
      }

    def asArrowStreamRDD(plan: SparkPlan, partitionCount: Int, scanSlot: Int): RDD[_] =
      plan match {
        case s: CometNativeArrowSource =>
          s.doExecuteAsArrowStream()
        case _ =>
          asBroadcastExchange(plan) match {
            case Some(c) =>
              CometArrowStream.wrapColumnarBatchRDD(
                c.executeColumnar(partitionCount),
                c.schema,
                CometArrowStream.NATIVE_TIMEZONE,
                c.nodeName)
            case None if isShuffleScanInput(plan) && shuffleScanIndices.contains(scanSlot) =>
              // Direct-read shuffle: `CometShuffledBatchRDD` reaches native via
              // CometShuffleBlockIterator. Other shuffle slots fall through and get wrapped.
              plan.executeColumnar()
            case None =>
              CometArrowStream.wrapColumnarBatchRDD(
                plan.executeColumnar(),
                plan.schema,
                CometArrowStream.NATIVE_TIMEZONE,
                plan.nodeName)
          }
      }

    // Walk-order: count how many non-CometNativeExec plans come before the firstNonBroadcast
    // plan in `sparkPlans`. That's the slot index it will occupy in `inputs`, and therefore
    // the protobuf scan-slot index whose Scan vs ShuffleScan classification governs whether
    // it should be wrapped or direct-read.
    val firstNonBroadcastSlot = sparkPlans
      .take(firstNonBroadcastPlan.get._2)
      .count(p => !p.isInstanceOf[CometNativeExec])

    // If the first non broadcast plan is found, we need to adjust the partition number of
    // the broadcast plans to make sure they have the same partition number as the first non
    // broadcast plan.
    val (firstNonBroadcastPlanRDD, firstNonBroadcastPlanNumPartitions) =
      firstNonBroadcastPlan.get._1 match {
        // Plan-data scans, Iceberg included, are sized from perPartitionData, which
        // findAllPlanData above has resolved. A bucketed scan has one entry per bucket, after any
        // bucket coalescing, so the count still matches its HashPartitioning.
        case scan: CometScanWithPlanData =>
          (null.asInstanceOf[RDD[Any]], scan.perPartitionData.length)
        case scan: CometIcebergNativeScanExec =>
          (null.asInstanceOf[RDD[Any]], scan.numPartitions)
        case plan: CometNativeExec =>
          (null.asInstanceOf[RDD[Any]], plan.outputPartitioning.numPartitions)
        case plan =>
          val rdd = asArrowStreamRDD(plan, 0, firstNonBroadcastSlot).asInstanceOf[RDD[Any]]
          (rdd, rdd.getNumPartitions)
      }

    // Spark doesn't need to zip Broadcast RDDs, so it doesn't schedule Broadcast RDDs with
    // same partition number. But for Comet, we need to zip them so we need to adjust the
    // partition number of Broadcast RDDs to make sure they have the same partition number.
    sparkPlans.zipWithIndex.foreach { case (plan, idx) =>
      plan match {
        case _: CometNativeExec =>
        // no-op
        case _ if idx == firstNonBroadcastPlan.get._2 =>
          inputs += firstNonBroadcastPlanRDD
        case _ =>
          // Each plan we add to `inputs` corresponds to the next protobuf scan slot, in
          // walk order. `inputs.size` is the slot index this plan will occupy.
          val scanSlot = inputs.size
          val rdd = asArrowStreamRDD(plan, firstNonBroadcastPlanNumPartitions, scanSlot)
          if (!isBroadcastInput(plan) &&
            rdd.getNumPartitions != firstNonBroadcastPlanNumPartitions) {
            throw new CometRuntimeException(
              s"Partition number mismatch: ${rdd.getNumPartitions} != " +
                s"$firstNonBroadcastPlanNumPartitions")
          } else {
            inputs += rdd
          }
      }
    }

    if (inputs.isEmpty && !sparkPlans.forall(_.isInstanceOf[CometNativeExec])) {
      throw new CometRuntimeException(s"No input for CometNativeExec:\n $this")
    }

    // Fused scans do not run CometNativeScanExec.doExecuteColumnar, so carry their file paths
    // through this execution boundary for read-error diagnostics. Only include scans in this
    // native block and combine paths at the same partition index, never across partitions.
    val scanFilePaths = sparkPlans.collect { case scan: CometNativeScanExec =>
      scan.perPartitionFilePaths
    }
    val perPartitionFilePaths = if (scanFilePaths.isEmpty) {
      Array.empty[Seq[String]]
    } else {
      require(
        scanFilePaths.forall(_.length == firstNonBroadcastPlanNumPartitions),
        "Native scan file paths must match the execution partition count")
      Array.tabulate[Seq[String]](firstNonBroadcastPlanNumPartitions) { idx =>
        scanFilePaths.flatMap(_(idx)).toVector
      }
    }

    NativeExecContext(
      inputs = inputs.toSeq,
      numPartitions = firstNonBroadcastPlanNumPartitions,
      subqueries = collectSubqueries(this),
      broadcastedHadoopConfForEncryption = broadcastedHadoopConfForEncryption,
      encryptedFilePaths = encryptedFilePaths,
      commonByKey = commonByKey,
      perPartitionByKey = perPartitionByKey,
      shuffleScanIndices = shuffleScanIndices,
      // A leaf Comet scan (`CometNativeScanExec`, `CometIcebergNativeScanExec`, or a contrib
      // leaf such as `CometDeltaNativeScanExec`) can contribute `bytes_scanned` /
      // `output_rows` to Spark's task-level input metrics, which drive the Input column on
      // the UI's Stages and Executors tabs.
      // Matching on `CometLeafExec` rather than `CometNativeScanExec` keeps every scan
      // reported once the scan is fused into a larger native block, where only the block
      // root's `compute` runs. `reportScanInputMetrics` self-filters on the `bytes_scanned`
      // metric, so leaves that don't track it are a no-op.
      hasScanInput = sparkPlans.exists(_.isInstanceOf[CometLeafExec]),
      perPartitionFilePaths = perPartitionFilePaths)
  }

  /**
   * Traverse the tree of Comet physical operators until reaching the input sources operators and
   * apply the given function to each operator.
   *
   * The input sources include the following operators:
   *   - CometScanExec - Comet scan node
   *   - CometBatchScanExec - Comet scan node
   *   - CometIcebergNativeScanExec - Native Iceberg scan node
   *   - QueryStageExec - AQE shuffle, broadcast, or table-cache stage
   *   - AQEShuffleReadExec - AQE shuffle read node on top of Comet shuffle
   *   - CometShuffleExchangeExec - Comet shuffle exchange node
   *   - CometUnionExec, etc. which executes its children native plan and produces ColumnarBatches
   *
   * @param plan
   *   the root of the Comet physical plan tree (e.g., the root of the SparkPlan tree of a query)
   *   to traverse
   * @param func
   *   the function to apply to each Comet physical operator
   */
  def foreachUntilCometInput(plan: SparkPlan)(func: SparkPlan => Unit): Unit = {
    plan match {
      // Match `CometLeafExec` first so contrib leaf scans (e.g. the Delta
      // contrib's `CometDeltaNativeScanExec`) are recognised as input boundaries
      // without requiring a core compile-time reference to the contrib class.
      // All built-in leaf scans (`CometNativeScanExec`, `CometIcebergNativeScanExec`,
      // `CometCsvNativeScanExec`) also extend `CometLeafExec`, so this is a
      // strict superset of the previous enumeration -- it just generalises the
      // input-boundary concept from "this fixed list" to "any leaf Comet exec".
      case _: CometLeafExec =>
        func(plan)
      case _: CometScanExec | _: CometBatchScanExec | _: QueryStageExec | _: AQEShuffleReadExec |
          _: CometShuffleExchangeExec | _: CometUnionExec | _: CometTakeOrderedAndProjectExec |
          _: CometCoalesceExec | _: CometCollectMetricsExec | _: ReusedExchangeExec |
          _: CometBroadcastExchangeExec | _: CometNativeArrowSource |
          _: CometInMemoryTableScanExec =>
        func(plan)
      case _: CometPlan =>
        // Other Comet operators, continue to traverse the tree.
        plan.children.foreach(foreachUntilCometInput(_)(func))
      case _ =>
      // no op
    }
  }

  /**
   * Converts this native Comet operator and its children into a native block which can be
   * executed as a whole (i.e., in a single JNI call) from the native side.
   */
  def convertBlock(): CometNativeExec = {
    def transform(arg: Any): AnyRef = arg match {
      case serializedPlan: SerializedPlan if serializedPlan.isEmpty =>
        // Hoist duplicated QueryContext SQL text into a pool on the root operator. This is the
        // point where the whole native block is in hand, which is what the pool indices are
        // scoped to.
        SerializedPlan(Some(CometExec.serializeNativePlan(QueryContextInterner.intern(nativeOp))))
      case other: AnyRef => other
      case null => null
    }

    val newArgs = mapProductIterator(transform)
    makeCopy(newArgs).asInstanceOf[CometNativeExec]
  }

  /**
   * Copies this operator with `newOp` as its native plan and no serialized plan, so that
   * `convertBlock` serializes the block again.
   */
  def withRefreshedNativeOp(newOp: Operator): CometNativeExec = {
    def transform(arg: Any): AnyRef = arg match {
      case op: Operator if op eq nativeOp => newOp
      case _: SerializedPlan => SerializedPlan(None)
      case other: AnyRef => other
      case null => null
    }

    val newArgs = mapProductIterator(transform)
    makeCopy(newArgs).asInstanceOf[CometNativeExec]
  }

  /**
   * Cleans the serialized plan from this native Comet operator. Used to canonicalize the plan.
   */
  def cleanBlock(): CometNativeExec = {
    def transform(arg: Any): AnyRef = arg match {
      case serializedPlan: SerializedPlan if serializedPlan.isDefined =>
        SerializedPlan(None)
      case other: AnyRef => other
      case null => null
    }

    val newArgs = mapProductIterator(transform)
    makeCopy(newArgs).asInstanceOf[CometNativeExec]
  }

  override protected def doCanonicalize(): SparkPlan = {
    val canonicalizedPlan = super
      .doCanonicalize()
      .asInstanceOf[CometNativeExec]
      .canonicalizePlans()

    if (serializedPlanOpt.isDefined) {
      // If the plan is a boundary node, we should remove the serialized plan.
      canonicalizedPlan.cleanBlock()
    } else {
      canonicalizedPlan
    }
  }

  /**
   * Canonicalizes the plans of Product parameters in Comet native operators.
   */
  protected def canonicalizePlans(): CometNativeExec = {
    def transform(arg: Any): AnyRef = arg match {
      case sparkPlan: SparkPlan
          if !sparkPlan.isInstanceOf[CometNativeExec] &&
            children.forall(_ != sparkPlan) =>
        // Different to Spark, Comet native query node might have a Spark plan as Product element.
        // We need to canonicalize the Spark plan. But it cannot be another Comet native query node,
        // otherwise it will cause recursive canonicalization.
        null
      case other: AnyRef => other
      case null => null
    }

    val newArgs = mapProductIterator(transform)
    makeCopy(newArgs).asInstanceOf[CometNativeExec]
  }
}

abstract class CometLeafExec extends CometNativeExec with LeafExecNode {

  /**
   * Public bridge to Spark's `prepare()` + `waitForSubqueries()` lifecycle. Comet's parent
   * `CometNativeExec` reads scan data via `findAllPlanData -> commonData` rather than invoking
   * `executeColumnar` on its scan children, which means Spark's standard `executeQuery` chain
   * never fires on the scan and DPP InSubqueryExec values are never resolved through
   * `waitForSubqueries`. Calling this method before reading `commonData` restores the standard
   * lifecycle: `prepare()` collects subqueries into `runningSubqueries` (via
   * `prepareSubqueries`), then `waitForSubqueries()` resolves them via `updateResult()`. After
   * this returns, any `e.values()` access on the scan's runtime/partition filter
   * `InSubqueryExec`s returns the resolved values directly without further await.
   */
  def ensureSubqueriesResolved(): Unit = {
    prepare()
    waitForSubqueries()
  }

  /**
   * Posts any driver-side SQL metrics this leaf scan computes (e.g. Iceberg planning metrics) to
   * the SQL UI. Like [[ensureSubqueriesResolved]], it is called from
   * [[PlanDataInjector.findAllPlanData]] at execution time, which is the only hook that reaches a
   * leaf scan fused under a parent `CometNativeExec` (its own `doExecuteColumnar` never runs).
   * Default is a no-op; leaf scans with driver-computed metrics override it.
   */
  def sendDriverMetrics(): Unit = {}
}

/**
 * Marker trait for scan execs that surface planning data (a `commonData` block + per-partition
 * task bytes keyed by `sourceKey`) so that a parent `CometNativeExec` can find and inject the
 * data when the scan is fused into a larger native subtree.
 *
 * Implemented by `CometNativeScanExec` and the contrib's `CometDeltaNativeScanExec` -- without
 * it, [[PlanDataInjector.findAllPlanData]] cannot collect the per-partition tasks and the
 * parent's native execution receives an empty input. (`CometIcebergNativeScanExec` does NOT use
 * this trait; it has a dedicated `findAllPlanData` case.)
 *
 * `perPartitionData.length` is the partition count the native block runs with:
 * `CometNativeExec.buildNativeContext` sizes the native RDD from it at execution, and the count
 * in `outputPartitioning` is not used for that.
 *
 * `outputPartitioning` must not read `perPartitionData`, or anything else that evaluates the
 * scan's DPP subqueries. AQE calls it while optimizing a stage, before
 * `CometPlanAdaptiveDynamicPruningFilters` has converted the adaptive DPP placeholders, so
 * computing it from those runs a placeholder subquery. A scan that cannot report a real
 * partitioning without them should report `UnknownPartitioning(0)`, as `CometNativeScanExec` does
 * for a non-bucketed scan.
 *
 * Each implementation also resolves its own DPP subqueries via `ensureSubqueriesResolved` before
 * `commonData`/`perPartitionData` are read. That method lives on [[CometLeafExec]], so the `self:
 * CometLeafExec` self-type below makes "is a leaf scan" a compile-time requirement: an
 * implementer cannot forget to extend [[CometLeafExec]] (which would otherwise compile and then
 * silently skip subquery resolution -- the deadlock surface `ensureSubqueriesResolved` exists to
 * prevent). It also lets [[PlanDataInjector.findAllPlanData]] drive the lifecycle without a
 * runtime "not a leaf" fallback.
 */
trait CometScanWithPlanData { self: CometLeafExec =>

  /**
   * The key for this scan's planning data. It must be unique per scan node within a native plan,
   * so include the scan op's plan_id via `PlanDataInjector.withPlanId(..., op.getPlanId)`.
   * findAllPlanData throws when two scans share a key with different data.
   */
  def sourceKey: String
  def commonData: Array[Byte]
  def perPartitionData: Array[Array[Byte]]

  // DPP / partition filters that may carry AQE SubqueryAdaptiveBroadcast
  // subqueries needing rewrite by CometPlanAdaptiveDynamicPruningFilters.
  // Default empty: scans with dedicated handling (CometNativeScanExec,
  // CometIcebergNativeScanExec) don't use this path.
  def dynamicPruningFilters: Seq[Expression] = Nil

  // Install rewritten DPP filters on this scan. Implementers whose filters live
  // in a @transient field (which TreeNode.makeCopy can't carry, #3510) update
  // them via a transient side-channel and return `this` -- so the optimizer
  // rule's rewrite lands on the SAME instance that executes, instead of a copy
  // that gets dropped when the enclosing native block is rebuilt. Only called
  // when `dynamicPruningFilters` is non-empty, so the default is never reached
  // for scans that leave it empty.
  //
  // TODO(#3510): once TreeNode.makeCopy preserves @transient fields, the
  // mutate-and-return-`this` workaround can collapse back to a normal copy, mirroring
  // the matching TODO in CometPlanAdaptiveDynamicPruningFilters.
  def withDynamicPruningFilters(filters: Seq[Expression]): SparkPlan =
    throw new UnsupportedOperationException(
      s"${getClass.getSimpleName} exposes dynamicPruningFilters but does not " +
        "override withDynamicPruningFilters")
}

abstract class CometUnaryExec extends CometNativeExec with UnaryExecNode

abstract class CometBinaryExec extends CometNativeExec with BinaryExecNode

/**
 * Represents the serialized plan of Comet native operators. Only the first operator in a block of
 * continuous Comet native operators has defined plan bytes which contains the serialization of
 * the plan tree of the block.
 */
case class SerializedPlan(plan: Option[Array[Byte]]) {
  def isDefined: Boolean = plan.isDefined

  def isEmpty: Boolean = plan.isEmpty
}

object CometProjectExec extends CometOperatorSerde[ProjectExec] {

  override def enabledConfig: Option[ConfigEntry[Boolean]] =
    Some(CometConf.COMET_EXEC_PROJECT_ENABLED)

  override def convert(
      op: ProjectExec,
      builder: Operator.Builder,
      childOp: Operator*): Option[OperatorOuterClass.Operator] = {
    val exprs = op.projectList.map(exprToProto(_, op.child.output))

    if (exprs.forall(_.isDefined) && childOp.nonEmpty) {
      val projectBuilder = OperatorOuterClass.Projection
        .newBuilder()
        .addAllProjectList(exprs.map(_.get).asJava)
      Some(builder.setProjection(projectBuilder).build())
    } else {
      None
    }
  }

  override def createExec(nativeOp: Operator, op: ProjectExec): CometNativeExec = {
    CometProjectExec(nativeOp, op, op.output, op.projectList, op.child, SerializedPlan(None))
  }
}

case class CometProjectExec(
    override val nativeOp: Operator,
    override val originalPlan: SparkPlan,
    override val output: Seq[Attribute],
    projectList: Seq[NamedExpression],
    child: SparkPlan,
    override val serializedPlanOpt: SerializedPlan)
    extends CometUnaryExec
    with PartitioningPreservingUnaryExecNode {
  override def producedAttributes: AttributeSet = outputSet

  override protected def withNewChildInternal(newChild: SparkPlan): SparkPlan =
    this.copy(child = newChild)

  override def stringArgs: Iterator[Any] =
    Iterator(output, projectList.map(CometExpressionDisplay.summarizeBloomLiterals), child)

  override def equals(obj: Any): Boolean = {
    obj match {
      case other: CometProjectExec =>
        this.output == other.output &&
        this.projectList == other.projectList &&
        this.child == other.child &&
        this.serializedPlanOpt == other.serializedPlanOpt
      case _ =>
        false
    }
  }

  override def hashCode(): Int = Objects.hashCode(output, projectList, child)

  override protected def outputExpressions: Seq[NamedExpression] = projectList
}

object CometFilterExec extends CometOperatorSerde[FilterExec] {

  override def enabledConfig: Option[ConfigEntry[Boolean]] =
    Some(CometConf.COMET_EXEC_FILTER_ENABLED)

  override def convert(
      op: FilterExec,
      builder: Operator.Builder,
      childOp: OperatorOuterClass.Operator*): Option[OperatorOuterClass.Operator] = {
    val cond = exprToProto(op.condition, op.child.output)

    if (cond.isDefined && childOp.nonEmpty) {
      val filterBuilder = OperatorOuterClass.Filter
        .newBuilder()
        .setPredicate(cond.get)
        .setAllowRuntimeFilterPushdown(
          op.condition.deterministic &&
            CometConf.COMET_EXEC_JOIN_DYNAMIC_FILTER_ALLOW_DETERMINISTIC_FILTER_PUSHDOWN
              .get(op.conf))
      Some(builder.setFilter(filterBuilder).build())
    } else {
      None
    }
  }

  override def createExec(nativeOp: Operator, op: FilterExec): CometNativeExec = {
    CometFilterExec(nativeOp, op, op.output, op.condition, op.child, SerializedPlan(None))
  }
}

case class CometFilterExec(
    override val nativeOp: Operator,
    override val originalPlan: SparkPlan,
    override val output: Seq[Attribute],
    condition: Expression,
    child: SparkPlan,
    override val serializedPlanOpt: SerializedPlan)
    extends CometUnaryExec {

  override def outputPartitioning: Partitioning = child.outputPartitioning

  override def outputOrdering: Seq[SortOrder] = child.outputOrdering

  override protected def withNewChildInternal(newChild: SparkPlan): SparkPlan =
    this.copy(child = newChild)

  private def conditionForDisplay: Expression =
    CometExpressionDisplay.summarizeBloomLiterals(condition)

  override def stringArgs: Iterator[Any] =
    Iterator(output, conditionForDisplay, child)

  override def equals(obj: Any): Boolean = {
    obj match {
      case other: CometFilterExec =>
        this.output == other.output &&
        this.condition == other.condition && this.child == other.child &&
        this.serializedPlanOpt == other.serializedPlanOpt
      case _ =>
        false
    }
  }

  override def hashCode(): Int = Objects.hashCode(output, condition, child)

  override def verboseStringWithOperatorId(): String = {
    s"""
       |$formattedNodeName
       |${ExplainUtils.generateFieldString("Input", child.output)}
       |Condition : ${conditionForDisplay}
       |""".stripMargin
  }
}

object CometSortExec extends CometOperatorSerde[SortExec] {

  override def enabledConfig: Option[ConfigEntry[Boolean]] =
    Some(CometConf.COMET_EXEC_SORT_ENABLED)

  override def convert(
      op: SortExec,
      builder: Operator.Builder,
      childOp: Operator*): Option[OperatorOuterClass.Operator] = {
    if (!supportedSortType(op, op.sortOrder)) {
      withFallbackReason(op, "Unsupported data type in sort expressions")
      return None
    }

    val sortOrders = op.sortOrder.map(exprToProto(_, op.child.output))

    if (sortOrders.forall(_.isDefined) && childOp.nonEmpty) {
      val sortBuilder = OperatorOuterClass.Sort
        .newBuilder()
        .addAllSortOrders(sortOrders.map(_.get).asJava)
        .setCoalesceInput(CometConf.COMET_EXEC_SORT_COALESCE_INPUT_ENABLED.get(op.conf))
      Some(builder.setSort(sortBuilder).build())
    } else {
      withFallbackReason(op, "sort order not supported")
      None
    }
  }

  override def createExec(nativeOp: Operator, op: SortExec): CometNativeExec = {
    CometSortExec(
      nativeOp,
      op,
      op.output,
      op.outputOrdering,
      op.sortOrder,
      op.child,
      SerializedPlan(None))
  }
}

case class CometSortExec(
    override val nativeOp: Operator,
    override val originalPlan: SparkPlan,
    override val output: Seq[Attribute],
    override val outputOrdering: Seq[SortOrder],
    sortOrder: Seq[SortOrder],
    child: SparkPlan,
    override val serializedPlanOpt: SerializedPlan)
    extends CometUnaryExec {

  override def outputPartitioning: Partitioning = child.outputPartitioning

  override protected def withNewChildInternal(newChild: SparkPlan): SparkPlan =
    this.copy(child = newChild)

  override def stringArgs: Iterator[Any] =
    Iterator(output, sortOrder, child)

  override def equals(obj: Any): Boolean = {
    obj match {
      case other: CometSortExec =>
        this.output == other.output &&
        this.sortOrder == other.sortOrder && this.child == other.child &&
        this.serializedPlanOpt == other.serializedPlanOpt
      case _ =>
        false
    }
  }

  override def hashCode(): Int = Objects.hashCode(output, sortOrder, child)

  override lazy val metrics: Map[String, SQLMetric] = {
    val sortMetrics = CometMetricNode.baselineMetrics(sparkContext) ++
      Map(
        "spill_count" -> SQLMetrics.createMetric(sparkContext, "number of spills"),
        "spilled_bytes" -> SQLMetrics.createSizeMetric(sparkContext, "total spilled bytes"))
    if (nativeOp.getSort.getCoalesceInput) {
      sortMetrics ++ Map(
        "coalesced_input_batches" -> SQLMetrics.createMetric(
          sparkContext,
          "number of small input batches combined into larger ones"),
        "coalesced_output_batches" -> SQLMetrics.createMetric(
          sparkContext,
          "number of batches produced by combining small input batches"))
    } else {
      sortMetrics
    }
  }
}

object CometLocalLimitExec extends CometOperatorSerde[LocalLimitExec] {

  override def enabledConfig: Option[ConfigEntry[Boolean]] =
    Some(CometConf.COMET_EXEC_LOCAL_LIMIT_ENABLED)

  override def convert(
      op: LocalLimitExec,
      builder: Operator.Builder,
      childOp: OperatorOuterClass.Operator*): Option[OperatorOuterClass.Operator] = {
    if (childOp.nonEmpty) {
      // LocalLimit doesn't use offset, but it shares same operator serde class.
      // Just set it to zero.
      val limitBuilder = OperatorOuterClass.Limit
        .newBuilder()
        .setLimit(op.limit)
        .setOffset(0)
      Some(builder.setLimit(limitBuilder).build())
    } else {
      withFallbackReason(op, "No child operator")
      None
    }
  }

  override def createExec(nativeOp: Operator, op: LocalLimitExec): CometNativeExec = {
    CometLocalLimitExec(nativeOp, op, op.limit, op.child, SerializedPlan(None))
  }
}

case class CometLocalLimitExec(
    override val nativeOp: Operator,
    override val originalPlan: SparkPlan,
    limit: Int,
    child: SparkPlan,
    override val serializedPlanOpt: SerializedPlan)
    extends CometUnaryExec {

  override def output: Seq[Attribute] = child.output

  override def outputPartitioning: Partitioning = child.outputPartitioning

  override def outputOrdering: Seq[SortOrder] = child.outputOrdering

  override protected def withNewChildInternal(newChild: SparkPlan): SparkPlan =
    this.copy(child = newChild)

  override def stringArgs: Iterator[Any] = Iterator(limit, child)

  override lazy val metrics: Map[String, SQLMetric] = Map.empty

  override def equals(obj: Any): Boolean = {
    obj match {
      case other: CometLocalLimitExec =>
        this.output == other.output &&
        this.limit == other.limit && this.child == other.child &&
        this.serializedPlanOpt == other.serializedPlanOpt
      case _ =>
        false
    }
  }

  override def hashCode(): Int = Objects.hashCode(output, limit: java.lang.Integer, child)
}

object CometGlobalLimitExec extends CometOperatorSerde[GlobalLimitExec] {

  override def enabledConfig: Option[ConfigEntry[Boolean]] =
    Some(CometConf.COMET_EXEC_GLOBAL_LIMIT_ENABLED)

  override def convert(
      op: GlobalLimitExec,
      builder: Operator.Builder,
      childOp: OperatorOuterClass.Operator*): Option[OperatorOuterClass.Operator] = {
    if (childOp.nonEmpty) {
      val limitBuilder = OperatorOuterClass.Limit.newBuilder()

      limitBuilder.setLimit(op.limit).setOffset(op.offset)

      Some(builder.setLimit(limitBuilder).build())
    } else {
      withFallbackReason(op, "No child operator")
      None
    }
  }

  override def createExec(nativeOp: Operator, op: GlobalLimitExec): CometNativeExec = {
    CometGlobalLimitExec(nativeOp, op, op.limit, op.offset, op.child, SerializedPlan(None))
  }
}

case class CometGlobalLimitExec(
    override val nativeOp: Operator,
    override val originalPlan: SparkPlan,
    limit: Int,
    offset: Int,
    child: SparkPlan,
    override val serializedPlanOpt: SerializedPlan)
    extends CometUnaryExec {

  override def output: Seq[Attribute] = child.output

  override def outputPartitioning: Partitioning = child.outputPartitioning

  override def outputOrdering: Seq[SortOrder] = child.outputOrdering

  override protected def withNewChildInternal(newChild: SparkPlan): SparkPlan =
    this.copy(child = newChild)

  override def stringArgs: Iterator[Any] = Iterator(limit, offset, child)

  override def equals(obj: Any): Boolean = {
    obj match {
      case other: CometGlobalLimitExec =>
        this.output == other.output &&
        this.limit == other.limit &&
        this.offset == other.offset &&
        this.child == other.child &&
        this.serializedPlanOpt == other.serializedPlanOpt
      case _ =>
        false
    }
  }

  override def hashCode(): Int =
    Objects.hashCode(output, limit: java.lang.Integer, offset: java.lang.Integer, child)
}

object CometExpandExec extends CometOperatorSerde[ExpandExec] {

  override def enabledConfig: Option[ConfigEntry[Boolean]] = Some(
    CometConf.COMET_EXEC_EXPAND_ENABLED)

  override def convert(
      op: ExpandExec,
      builder: Operator.Builder,
      childOp: OperatorOuterClass.Operator*): Option[OperatorOuterClass.Operator] = {
    // The native Expand regroups the flattened expressions by their count per projection, so a
    // projection with no columns, which column pruning leaves when nothing above the Expand reads
    // its output, would reach it as no projections at all.
    if (op.projections.isEmpty || op.projections.head.isEmpty) {
      withFallbackReason(op, "Expand without output columns is not supported")
      return None
    }
    val projExprs = op.projections.flatMap(_.map(e => exprToProto(e, op.child.output)))

    if (projExprs.forall(_.isDefined) && childOp.nonEmpty) {
      val expandBuilder = OperatorOuterClass.Expand
        .newBuilder()
        .addAllProjectList(projExprs.map(_.get).asJava)
        .setNumExprPerProject(op.projections.head.size)
      Some(builder.setExpand(expandBuilder).build())
    } else {
      None
    }
  }

  override def createExec(nativeOp: Operator, op: ExpandExec): CometNativeExec = {
    CometExpandExec(nativeOp, op, op.output, op.projections, op.child, SerializedPlan(None))
  }
}

case class CometExpandExec(
    override val nativeOp: Operator,
    override val originalPlan: SparkPlan,
    override val output: Seq[Attribute],
    projections: Seq[Seq[Expression]],
    child: SparkPlan,
    override val serializedPlanOpt: SerializedPlan)
    extends CometUnaryExec {
  override def outputPartitioning: Partitioning = UnknownPartitioning(0)

  override def producedAttributes: AttributeSet = outputSet

  override protected def withNewChildInternal(newChild: SparkPlan): SparkPlan =
    this.copy(child = newChild)

  override def stringArgs: Iterator[Any] = Iterator(projections, output, child)

  override def equals(obj: Any): Boolean = {
    obj match {
      case other: CometExpandExec =>
        this.output == other.output &&
        this.projections == other.projections && this.child == other.child &&
        this.serializedPlanOpt == other.serializedPlanOpt
      case _ =>
        false
    }
  }

  override def hashCode(): Int = Objects.hashCode(output, projections, child)

  // TODO: support native Expand metrics
  override lazy val metrics: Map[String, SQLMetric] = Map.empty
}

/**
 * Native wrapper for Spark's `MergeRowsExec`. Predicates and instruction groups are real
 * case-class fields so Catalyst can discover their references and scalar subqueries.
 */
case class CometMergeRowsExec(
    override val nativeOp: Operator,
    override val originalPlan: SparkPlan,
    override val output: Seq[Attribute],
    isSourceRowPresent: Expression,
    isTargetRowPresent: Expression,
    matchedInstructions: Seq[Expression],
    notMatchedInstructions: Seq[Expression],
    notMatchedBySourceInstructions: Seq[Expression],
    checkCardinality: Boolean,
    rowIdOrdinal: Option[Int],
    child: SparkPlan,
    override val serializedPlanOpt: SerializedPlan)
    extends CometUnaryExec {
  // Match Spark's MergeRowsExec partitioning contract.
  override def outputPartitioning: Partitioning = UnknownPartitioning(0)

  // Only attributes not already supplied by the child are produced here.
  override def producedAttributes: AttributeSet =
    AttributeSet(output.filterNot(child.outputSet.contains))

  // Cardinality checking also reads Spark's synthetic ROW_ID column.
  @transient
  override lazy val references: AttributeSet = {
    val rowIdExprs = rowIdOrdinal.flatMap(child.output.lift).toSeq
    val expressionReferences =
      AttributeSet.fromAttributeSets((rowIdExprs ++ expressions).map(_.references))
    expressionReferences -- producedAttributes
  }

  override protected def withNewChildInternal(newChild: SparkPlan): SparkPlan =
    this.copy(child = newChild)

  override def stringArgs: Iterator[Any] =
    Iterator(
      output,
      matchedInstructions,
      notMatchedInstructions,
      notMatchedBySourceInstructions,
      checkCardinality,
      child)

  override def equals(obj: Any): Boolean = {
    obj match {
      case other: CometMergeRowsExec =>
        this.output == other.output &&
        this.isSourceRowPresent == other.isSourceRowPresent &&
        this.isTargetRowPresent == other.isTargetRowPresent &&
        this.matchedInstructions == other.matchedInstructions &&
        this.notMatchedInstructions == other.notMatchedInstructions &&
        this.notMatchedBySourceInstructions == other.notMatchedBySourceInstructions &&
        this.checkCardinality == other.checkCardinality &&
        this.rowIdOrdinal == other.rowIdOrdinal &&
        this.child == other.child &&
        this.serializedPlanOpt == other.serializedPlanOpt
      case _ =>
        false
    }
  }

  override def hashCode(): Int =
    Objects.hashCode(
      output,
      isSourceRowPresent,
      isTargetRowPresent,
      matchedInstructions,
      notMatchedInstructions,
      notMatchedBySourceInstructions,
      Boolean.box(checkCardinality),
      rowIdOrdinal,
      child)

  override lazy val metrics: Map[String, SQLMetric] =
    CometMetricNode.baselineMetrics(sparkContext) ++
      Map(
        "output_batches" -> SQLMetrics.createMetric(sparkContext, "number of output batches")) ++
      MergeRowsMetricsShim.metrics(sparkContext)
}

object CometExplodeExec extends CometOperatorSerde[GenerateExec] {

  override def enabledConfig: Option[ConfigEntry[Boolean]] = Some(
    CometConf.COMET_EXEC_EXPLODE_ENABLED)

  override def getSupportLevel(op: GenerateExec): SupportLevel = {
    if (!op.generator.deterministic) {
      return Unsupported(Some("Only deterministic generators are supported"))
    }
    op.generator match {
      // Spark only accepts an array of structs for `inline`, and `stack` is planned as `inline`;
      // see `stackAsStructArray`.
      case inline: Inline =>
        inline.child.dataType match {
          case ArrayType(struct: StructType, _) if struct.isEmpty =>
            // An empty struct carries no columns, so the unnested rows have no data to hold their
            // count and the batch cannot be built.
            Unsupported(Some("inline over an array of structs with no fields is not supported"))
          case _ => Compatible()
        }
      case stack: Stack =>
        // The rewrite builds one struct expression per output row, so keep large row counts on
        // Spark, which stops generating code for them too.
        if (stack.supportCodegen) {
          Compatible()
        } else {
          Unsupported(Some("stack with more than 50 rows is not supported"))
        }
      case explode: ExplodeBase =>
        explode.child.dataType match {
          case _: ArrayType | _: MapType =>
            Compatible()
          case other =>
            Unsupported(Some(s"Unsupported data type: $other"))
        }
      case other =>
        Unsupported(Some(s"Unsupported generator: ${other.nodeName}"))
    }
  }

  override def convert(
      op: GenerateExec,
      builder: Operator.Builder,
      childOp: OperatorOuterClass.Operator*): Option[OperatorOuterClass.Operator] = {
    val (childExpr, isPosExplode, isInline) = op.generator match {
      case inline: Inline => (inline.child, false, true)
      case stack: Stack => (stackAsStructArray(stack), false, true)
      case explode: ExplodeBase => (explode.child, explode.position, false)
      case other => throw new IllegalStateException(s"Unsupported generator: ${other.nodeName}")
    }
    val childExprProto = exprToProto(childExpr, op.child.output)

    if (childExprProto.isEmpty) {
      op.generator match {
        case stack: Stack => liftRewriteReasons(stack, childExpr)
        case _ =>
      }
      return None
    }

    // Convert the projection expressions (columns to carry forward)
    // These are the non-generator output columns
    val generatorOutput = op.generatorOutput.toSet
    val projectExprs = op.output.filterNot(generatorOutput.contains).map { attr =>
      exprToProto(attr, op.child.output)
    }

    if (projectExprs.exists(_.isEmpty) || childOp.isEmpty) {
      return None
    }

    val explodeBuilder = OperatorOuterClass.Explode
      .newBuilder()
      .setChild(childExprProto.get)
      .setOuter(op.outer)
      .setPosition(isPosExplode)
      .setInline(isInline)
      .setArraySize(arraySize(op.generator).getOrElse(0))
      .addAllProjectList(projectExprs.map(_.get).asJava)

    Some(builder.setExplode(explodeBuilder).build())
  }

  /**
   * How many elements the array that `generator` unnests holds for every input row, when its
   * argument builds the array from a fixed list of elements. `stack(n, ...)` is planned as such
   * an array of `n` structs.
   */
  def arraySize(generator: Generator): Option[Int] = {
    val size = generator match {
      case stack: Stack => Some(stack.children.head.eval().asInstanceOf[Int])
      case inline: Inline => createArraySize(inline.child)
      case explode: ExplodeBase => createArraySize(explode.child)
      case _ => None
    }
    size.filter(_ > 0)
  }

  private def createArraySize(child: Expression): Option[Int] = child match {
    case array: CreateArray => Some(array.children.length)
    case _ => None
  }

  /**
   * The fewest rows `generate` emits for any input row, when that does not depend on the data. A
   * null element of a built array still yields a row, and an outer generator yields one row for
   * an empty array.
   */
  def minRowsPerInputRow(generate: GenerateExec): Option[Int] =
    arraySize(generate.generator) match {
      case Some(size) => Some(size)
      case None if generate.outer => Some(1)
      case None => None
    }

  /**
   * `stack(n, v1, ..., vk)` emits `n` rows of `ceil(k / n)` columns, filled row by row and padded
   * with nulls. That is `inline` over an array holding one struct per output row.
   */
  private def stackAsStructArray(stack: Stack): Expression = {
    val numRows = stack.children.head.eval().asInstanceOf[Int]
    val values = stack.children.tail
    val fields = stack.elementSchema.fields.toSeq
    CreateArray(Seq.tabulate(numRows) { row =>
      CreateNamedStruct(fields.zipWithIndex.flatMap { case (field, col) =>
        val index = row * fields.length + col
        val value = if (index < values.length) values(index) else Literal(null, field.dataType)
        Seq(Literal(field.name), value)
      })
    })
  }

  /**
   * The nodes that [[stackAsStructArray]] builds are not among the operator's expressions, so the
   * fallback roll-up misses a reason recorded on them, such as one rejecting the whole tree at
   * its root. Record those reasons on `stack` when none of its arguments has a reason of its own,
   * which would be the more specific one.
   */
  private def liftRewriteReasons(stack: Stack, rewrite: Expression): Unit = {
    val arguments = stack.children.flatMap(_.collect { case e: Expression => e })
    if (arguments.forall(CometExplainInfo.currentFallbackReasons(_).isEmpty)) {
      val inArguments = java.util.Collections.newSetFromMap(
        new java.util.IdentityHashMap[Expression, java.lang.Boolean]())
      arguments.foreach(inArguments.add)
      val reasons = rewrite
        .collect { case e: Expression if !inArguments.contains(e) => e }
        .flatMap(CometExplainInfo.currentFallbackReasons)
        .toSet
      if (reasons.nonEmpty) {
        val _ = withFallbackReasons(stack, reasons)
      }
    }
  }

  override def createExec(nativeOp: Operator, op: GenerateExec): CometNativeExec = {
    CometExplodeExec(
      nativeOp,
      op,
      op.output,
      op.generator,
      op.generatorOutput,
      op.outer,
      op.child,
      SerializedPlan(None))
  }
}

case class CometExplodeExec(
    override val nativeOp: Operator,
    override val originalPlan: SparkPlan,
    override val output: Seq[Attribute],
    generator: Generator,
    generatorOutput: Seq[Attribute],
    outer: Boolean,
    child: SparkPlan,
    override val serializedPlanOpt: SerializedPlan)
    extends CometUnaryExec {
  override def outputPartitioning: Partitioning = child.outputPartitioning

  override def producedAttributes: AttributeSet = AttributeSet(generatorOutput)

  override protected def withNewChildInternal(newChild: SparkPlan): SparkPlan =
    this.copy(child = newChild)

  override def stringArgs: Iterator[Any] =
    Iterator(generator, generatorOutput, outer, output, child)

  override def equals(obj: Any): Boolean = {
    obj match {
      case other: CometExplodeExec =>
        this.output == other.output &&
        this.generator == other.generator &&
        this.generatorOutput == other.generatorOutput &&
        this.outer == other.outer &&
        this.child == other.child &&
        this.serializedPlanOpt == other.serializedPlanOpt
      case _ =>
        false
    }
  }

  override def hashCode(): Int =
    Objects.hashCode(output, generator, generatorOutput, outer: java.lang.Boolean, child)

  override lazy val metrics: Map[String, SQLMetric] =
    CometMetricNode.baselineMetrics(sparkContext) ++
      Map(
        "input_batches" -> SQLMetrics.createMetric(sparkContext, "number of input batches"),
        "input_rows" -> SQLMetrics.createMetric(sparkContext, "number of input rows"),
        "output_batches" -> SQLMetrics.createMetric(sparkContext, "number of output batches"))
}

object CometUnionExec extends CometSink[UnionExec] {

  override def enabledConfig: Option[ConfigEntry[Boolean]] = Some(
    CometConf.COMET_EXEC_UNION_ENABLED)

  override def createExec(
      nativeOp: OperatorOuterClass.Operator,
      op: UnionExec): CometNativeExec = {
    CometSinkPlaceHolder(nativeOp, op, CometUnionExec(op, op.output, op.children))
  }
}

case class CometUnionExec(
    override val originalPlan: SparkPlan,
    override val output: Seq[Attribute],
    children: Seq[SparkPlan])
    extends CometExec {

  // CometExec's default outputPartitioning delegates to `originalPlan`, which captures the
  // children that were live at CometExecRule conversion time. AQE post-stage rewrites
  // (coalesce, skew join, etc.) later re-parent our `children` field but do not update
  // `originalPlan`, so the partitioning read from the frozen snapshot can describe a
  // pre-coalesce layout with more partitions than the RDDs will actually produce. Recompute
  // from current children so SPARK-52921's union-output-partitioning inference is based on
  // the live plan. Safe on older Spark too: UnionExec.outputPartitioning returns
  // UnknownPartitioning when UNION_OUTPUT_PARTITIONING is off (the pre-4.1 default).
  //
  // Only advertise SinglePartition or HashPartitioningLike — the same whitelist that Spark's
  // UnionExec.comparePartitioning uses and that ShimCometUnionExec.unionRDDs honors via
  // SQLPartitioningAwareUnionRDD. For anything else, report UnknownPartitioning so that the
  // declared partitioning and the RDD layer always agree.
  override lazy val outputPartitioning: Partitioning = {
    originalPlan.withNewChildren(children).outputPartitioning match {
      case p @ (SinglePartition | _: HashPartitioningLike) => p
      case p => UnknownPartitioning(p.numPartitions)
    }
  }

  override def doExecuteColumnar(): RDD[ColumnarBatch] = {
    // Spark 4.1's UnionExec (SPARK-52921) can report a non-trivial output partitioning when all
    // children share the same hash/single partitioning, and downstream plans may skip an
    // otherwise-required shuffle in response. Plain `sparkContext.union` concatenates partitions
    // (so partition i of the result holds only one child's partition i), which violates that
    // partitioning claim and silently corrupts aggregates layered above the union. The shim
    // routes through SQLPartitioningAwareUnionRDD on 4.1+ when a known partitioning is declared.
    shims.ShimCometUnionExec.unionRDDs(
      sparkContext,
      children.map(_.executeColumnar()),
      outputPartitioning)
  }

  override protected def withNewChildrenInternal(newChildren: IndexedSeq[SparkPlan]): SparkPlan =
    this.copy(children = newChildren)

  override def verboseStringWithOperatorId(): String = {
    val childrenString = children.zipWithIndex
      .map { case (child, index) =>
        s"Child $index ${ExplainUtils.generateFieldString("Input", child.output)}"
      }
      .mkString("\n")
    s"""
       |$formattedNodeName
       |$childrenString
       |""".stripMargin
  }

  override def equals(obj: Any): Boolean = {
    obj match {
      case other: CometUnionExec =>
        this.output == other.output &&
        this.children == other.children
      case _ => false
    }
  }

  override def hashCode(): Int = Objects.hashCode(output, children)
}

/**
 * Shared serde for Spark's aggregate operators. HashAggregateExec, ObjectHashAggregateExec and
 * SortAggregateExec all serialize to the same native HashAggregate, so each serde object supplies
 * only its operator-specific support checks and the Comet plan node it creates.
 */
trait CometBaseAggregate[T <: BaseAggregateExec] extends CometOperatorSerde[T] {

  override def enabledConfig: Option[ConfigEntry[Boolean]] = Some(
    CometConf.COMET_EXEC_AGGREGATE_ENABLED)

  /**
   * Whether the operator carries aggregates whose intermediate buffer formats differ between
   * Spark and Comet, so that its Partial and Final must both run in Comet, with Comet shuffle
   * between them.
   */
  protected def requiresCometShuffle: Boolean

  /** Operator-specific support checks, run after the shared ones in `getSupportLevel`. */
  protected def operatorSupportLevel(op: T): SupportLevel = Compatible()

  /**
   * Whether Spark reports the operator's output as ordered by its grouping keys, which the native
   * aggregate must then preserve.
   */
  protected def orderedByGroupingKeys: Boolean = false

  override final def getSupportLevel(op: T): SupportLevel = {
    // Some unit tests disable partial or final aggregate conversion to check that CometExecRule
    // does not allow mixed Spark/Comet aggregates. Despite their names, these knobs gate every
    // aggregate operator, sort aggregates included.
    if (!CometConf.COMET_ENABLE_PARTIAL_HASH_AGGREGATE.get(op.conf) &&
      op.aggregateExpressions.exists(expr => expr.mode == Partial || expr.mode == PartialMerge)) {
      return Unsupported(Some("Partial aggregates disabled via test config"))
    }
    if (!CometConf.COMET_ENABLE_FINAL_HASH_AGGREGATE.get(op.conf) &&
      op.aggregateExpressions.exists(_.mode == Final)) {
      return Unsupported(Some("Final aggregates disabled via test config"))
    }
    // When Comet shuffle is disabled we do not want to convert the aggregate, because we would
    // probably get partial Comet aggregation and final Spark aggregation. The reason text stays
    // mode-neutral because `getSupportLevel` runs for every stage, so the Final node receives it
    // too and must not be told it is the partial. Declining here rather than in `convert` is what
    // lets CometExecRule record the reason centrally, so the fallback is explained rather than
    // silent - see https://github.com/apache/datafusion-comet/issues/5500. The message
    // deliberately does not name a config key: `isCometShuffleEnabled` is a conjunction of the
    // shuffle config, the configured shuffle manager and the Celeborn compatibility check, so
    // naming one of them would misdirect when another is the cause.
    if (requiresCometShuffle && !isCometShuffleEnabled(op.conf)) {
      return Unsupported(
        Some(
          s"Comet shuffle is not enabled, so converting ${op.nodeName} would split the " +
            "aggregate across Comet and Spark"))
    }
    operatorSupportLevel(op)
  }

  override def convert(
      aggregate: T,
      builder: Operator.Builder,
      childOp: OperatorOuterClass.Operator*): Option[OperatorOuterClass.Operator] =
    doConvert(aggregate, builder, childOp: _*)

  /**
   * Whether a decimal SUM's result precision is DecimalType.MAX_PRECISION, the only case with no
   * headroom above the input where an intermediate overflow can change the answer.
   */
  protected def hasMaxPrecisionDecimalSum(op: BaseAggregateExec): Boolean =
    op.aggregateExpressions.exists(_.aggregateFunction match {
      case sum: Sum =>
        sum.dataType match {
          case decimal: DecimalType => decimal.precision == DecimalType.MAX_PRECISION
          case _ => false
        }
      case _ => false
    })

  /**
   * Whether a decimal AVG accumulates its sum at DecimalType.MAX_PRECISION, which Spark does for
   * input precision 28 and up. As with SUM, that is where an intermediate overflow can change the
   * answer.
   */
  protected def hasMaxPrecisionDecimalAvg(op: BaseAggregateExec): Boolean =
    op.aggregateExpressions.exists(_.aggregateFunction match {
      case avg: Average =>
        avg.sumDataType match {
          case decimal: DecimalType => decimal.precision == DecimalType.MAX_PRECISION
          case _ => false
        }
      case _ => false
    })

  def doConvert(
      aggregate: BaseAggregateExec,
      builder: Operator.Builder,
      childOp: OperatorOuterClass.Operator*): Option[OperatorOuterClass.Operator] = {

    val modes = aggregate.aggregateExpressions.map(_.mode).distinct
    val modeSet = modes.toSet
    val hasPartialMerge = modeSet.contains(PartialMerge)
    val cometPartialAgg = findCometPartialAgg(aggregate.child)
    // In distinct aggregates there can be a combination of modes.
    // We support {Partial, PartialMerge} mix; other combinations are rejected.
    val multiMode = modes.size > 1 && modeSet != Set(Partial, PartialMerge)
    // For a final mode HashAggregate, we only need to transform the HashAggregate
    // if there is Comet partial aggregation, unless all aggregates have compatible
    // intermediate buffer formats (safe for mixed Spark/Comet execution).
    val sparkFinalMode = modes.contains(Final) && cometPartialAgg.isEmpty
    // For PartialMerge, the child aggregate may still be Spark/JVM even when this node's direct
    // child is a Comet shuffle. In that case Spark's intermediate buffers must be compatible with
    // the native merge accumulator state expected by Comet.
    val sparkPartialMergeMode = hasPartialMerge && cometPartialAgg.isEmpty

    if (multiMode) {
      withFallbackReason(
        aggregate,
        s"Unsupported mixed aggregation modes: ${modes.mkString(", ")}")
      return None
    }

    if (sparkFinalMode) {
      val incompatibleAggs =
        QueryPlanSerde.aggsNotSupportingSparkPartialToNativeFinal(aggregate.aggregateExpressions)
      if (incompatibleAggs.nonEmpty) {
        val names = incompatibleAggs.map(_.prettyName).distinct.sorted.mkString(", ")
        withFallbackReason(
          aggregate,
          "Comet aggregate that merges intermediate buffers requires a Comet child aggregate " +
            "when the intermediate buffer formats are incompatible with Spark. " +
            s"Incompatible aggregate function(s): $names")
        return None
      }
    }

    if (sparkPartialMergeMode) {
      val hasUnsupportedAgg = aggregate.aggregateExpressions.exists { aggExpr =>
        aggExpr.mode == PartialMerge &&
        QueryPlanSerde.aggsNotSupportingSparkPartialToNativeFinal(Seq(aggExpr)).nonEmpty &&
        !CometCollectBuffer.nativePartialMergeCanDecode(aggExpr.aggregateFunction)
      }
      if (hasUnsupportedAgg) {
        withFallbackReason(
          aggregate,
          "Spark PartialMerge aggregate without Comet Partial requires compatible " +
            "intermediate buffer formats")
        return None
      }
    }

    // Check if this aggregate has been tagged as unsafe for mixed execution
    // (Comet partial + Spark final with incompatible intermediate buffers)
    val unsafeReason = aggregate.getTagValue(CometExecRule.COMET_UNSAFE_PARTIAL)
    if (unsafeReason.isDefined) {
      withFallbackReason(aggregate, unsafeReason.get)
      return None
    }

    val groupingExpressions = aggregate.groupingExpressions
    val aggregateExpressions = aggregate.aggregateExpressions
    val aggregateAttributes = aggregate.aggregateAttributes
    val resultExpressions = aggregate.resultExpressions
    val child = aggregate.child

    if (groupingExpressions.exists(expr =>
        SupportLevel.containsType(expr.dataType, classOf[MapType]))) {
      withFallbackReason(aggregate, "Grouping on map-containing types is not supported")
      return None
    }

    if (groupingExpressions.exists(expr => isStringCollationType(expr.dataType))) {
      // Collation-aware grouping requires collation-aware hashing/equality; Comet only
      // compares raw bytes, which would put rows that compare equal under the collation
      // into different groups.
      withFallbackReason(aggregate, "Grouping on non-default collated strings is not supported")
      return None
    }

    val groupingExprsWithInput =
      groupingExpressions.map(expr => expr.name -> exprToProto(expr, child.output))

    val emptyExprs = groupingExprsWithInput.collect {
      case (expr, proto) if proto.isEmpty => expr
    }

    if (emptyExprs.nonEmpty) {
      withFallbackReason(
        aggregate,
        s"Unsupported group expressions: ${emptyExprs.mkString(", ")}")
      return None
    }

    val groupingExprs = groupingExprsWithInput.map(_._2)

    // In some of the cases, the aggregateExpressions could be empty.
    // For example, if the aggregate functions only have group by or if the aggregate
    // functions only have distinct aggregate functions:
    //
    // SELECT COUNT(distinct col2), col1 FROM test group by col1
    //  +- HashAggregate (keys =[col1# 6], functions =[count (distinct col2#7)] )
    //    +- Exchange hashpartitioning (col1#6, 10), ENSURE_REQUIREMENTS, [plan_id = 36]
    //      +- HashAggregate (keys =[col1#6], functions =[partial_count (distinct col2#7)] )
    //        +- HashAggregate (keys =[col1#6, col2#7], functions =[] )
    //          +- Exchange hashpartitioning (col1#6, col2#7, 10), ENSURE_REQUIREMENTS, ...
    //            +- HashAggregate (keys =[col1#6, col2#7], functions =[] )
    //              +- FileScan parquet spark_catalog.default.test[col1#6, col2#7] ......
    // If the aggregateExpressions is empty, we only want to build groupingExpressions,
    // and skip processing of aggregateExpressions.
    //
    // The groupingExpressions can be empty too, for the `Aggregate(Nil, Nil, child)` that
    // ColumnPruning leaves when nothing reads a global aggregate's output. The native planner
    // handles that shape.
    if (aggregateExpressions.isEmpty) {
      val hashAggBuilder = OperatorOuterClass.HashAggregate.newBuilder()
      hashAggBuilder.addAllGroupingExprs(groupingExprs.map(_.get).asJava)
      hashAggBuilder.setOrderedByGroupingKeys(orderedByGroupingKeys)
      // Spark has no expression mode to serialize here. An empty aggregate with a required child
      // distribution must fully deduplicate its keys (Final, or a pre-distinct PartialMerge), so
      // use native Final to keep skip-partial disabled.
      val mode = if (aggregate.requiredChildDistributionExpressions.isDefined) {
        CometAggregateMode.Final
      } else {
        CometAggregateMode.Partial
      }
      hashAggBuilder.setModeValue(mode.getNumber)
      buildAggOp(
        builder,
        hashAggBuilder,
        groupingExpressions.map(_.toAttribute),
        resultExpressions,
        aggregate)
    } else {
      // Validate mode combinations. We support:
      // - All Partial
      // - All Final
      // - All PartialMerge
      // - Mixed {Partial, PartialMerge} (for distinct aggregate plans)
      val isMixedPartialMerge = modeSet == Set(Partial, PartialMerge)
      if (modes.size > 1 && !isMixedPartialMerge) {
        withFallbackReason(
          aggregate,
          s"Unsupported mixed aggregation modes: ${modes.mkString(", ")}")
        return None
      }

      // Determine the proto mode. For uniform modes, use that mode directly.
      // For mixed {Partial, PartialMerge}, use Partial as the base mode since
      // PartialMerge expressions are wrapped with MergeAsPartial on the native side.
      val mode = if (isMixedPartialMerge) {
        CometAggregateMode.Partial
      } else {
        modes.head match {
          case Partial => CometAggregateMode.Partial
          case Final => CometAggregateMode.Final
          case PartialMerge => CometAggregateMode.PartialMerge
          case _ =>
            withFallbackReason(aggregate, s"Unsupported aggregation mode ${modes.head}")
            return None
        }
      }

      // Per-expression binding: Partial expressions bind to child output,
      // PartialMerge/Final expressions do not (native planner handles their input).
      val output = child.output
      val aggExprs = aggregateExpressions.map { a =>
        val exprBinding = a.mode != PartialMerge && a.mode != Final
        aggExprToProto(a, output, exprBinding, aggregate.conf)
      }

      if (aggExprs.exists(_.isEmpty)) {
        withFallbackReason(aggregate, "Unsupported aggregate expression(s)")
        return None
      }

      if (childOp.nonEmpty && groupingExprs.forall(_.isDefined) &&
        aggExprs.forall(_.isDefined)) {
        val hashAggBuilder = OperatorOuterClass.HashAggregate.newBuilder()
        hashAggBuilder.setDynamicFilterEnabled(
          groupingExpressions.isEmpty && modeSet == Set(Partial) &&
            CometConf.COMET_EXEC_AGGREGATE_DYNAMIC_FILTER_ENABLED.get(aggregate.conf))
        hashAggBuilder.addAllGroupingExprs(groupingExprs.map(_.get).asJava)
        hashAggBuilder.addAllAggExprs(aggExprs.map(_.get).asJava)
        hashAggBuilder.setModeValue(mode.getNumber)
        hashAggBuilder.setOrderedByGroupingKeys(orderedByGroupingKeys)

        // Send per-expression modes and buffer offset for PartialMerge handling
        if (hasPartialMerge) {
          val exprModes = aggregateExpressions.map { a =>
            a.mode match {
              case Partial => CometAggregateMode.Partial
              case PartialMerge => CometAggregateMode.PartialMerge
              case Final => CometAggregateMode.Final
              case other =>
                withFallbackReason(aggregate, s"Unsupported aggregation mode $other")
                return None
            }
          }
          hashAggBuilder.addAllExprModes(exprModes.asJava)
          hashAggBuilder.setInitialInputBufferOffset(aggregate.initialInputBufferOffset)
        }

        // Final aggregations may carry a result projection (e.g. `COUNT(col) + 1`) that
        // catalyst encodes via `resultExpressions`. Partial / PartialMerge aggregates emit
        // raw state buffers and never need it.
        if (mode == CometAggregateMode.Final) {
          buildAggOp(
            builder,
            hashAggBuilder,
            groupingExpressions.map(_.toAttribute) ++ aggregateAttributes,
            resultExpressions,
            aggregate)
        } else {
          Some(builder.setHashAgg(hashAggBuilder).build())
        }
      } else {
        None
      }
    }

  }

  /**
   * Serialize a HashAggregate, wrapping it in an explicit `Projection` op when Spark's declared
   * output (`resultExpressions`) differs from the aggregate's natural output. DataFusion's hash
   * aggregate emits only its natural shape (group keys + agg results), so any reshape catalyst
   * declared - alias renames, `COUNT(col) + 1`, or empty output for catalyst-pruned EXISTS /
   * row-existence-only subqueries - is expressed as a separate Projection above the HashAgg. Both
   * ops share the caller's `plan_id` so the aggregate's native metrics roll up under the same
   * Spark operator.
   */
  private def buildAggOp(
      builder: Operator.Builder,
      hashAggBuilder: OperatorOuterClass.HashAggregate.Builder,
      naturalOutput: Seq[Attribute],
      resultExpressions: Seq[NamedExpression],
      aggregate: BaseAggregateExec): Option[Operator] = {
    if (resultExpressions.map(_.toAttribute) == naturalOutput) {
      return Some(builder.setHashAgg(hashAggBuilder).build())
    }
    val resultExprs = resultExpressions.map(exprToProto(_, naturalOutput))
    if (resultExprs.exists(_.isEmpty)) {
      withFallbackReason(
        aggregate,
        s"Unsupported result expressions found in: $resultExpressions")
      return None
    }
    val planId = builder.getPlanId
    val hashAggOp = OperatorOuterClass.Operator
      .newBuilder()
      .setPlanId(planId)
      .addAllChildren(builder.getChildrenList)
      .setHashAgg(hashAggBuilder)
      .build()
    val projection = OperatorOuterClass.Projection
      .newBuilder()
      .addAllProjectList(resultExprs.map(_.get).asJava)
    Some(
      OperatorOuterClass.Operator
        .newBuilder()
        .setPlanId(planId)
        .addChildren(hashAggOp)
        .setProjection(projection)
        .build())
  }

  /**
   * For partial-like aggregates containing TypedImperativeAggregate functions (like CollectSet,
   * CollectList, and Percentile), the Spark-side output declares buffer columns as BinaryType
   * because Spark serializes state to binary. Native Comet emits the actual state type, so fix
   * the exposed output schema before shuffle/exchange code consumes it.
   *
   * NOTE: If a new TypedImperativeAggregate function is added natively, add a case branch here
   * mapping it to the native state type.
   */
  protected def adjustOutputForNativeState(op: BaseAggregateExec): Seq[Attribute] = {
    val modeSet = op.aggregateExpressions.map(_.mode).toSet
    if (modeSet.isEmpty || !modeSet.subsetOf(Set(Partial, PartialMerge))) {
      return op.output
    }

    val numGrouping = op.groupingExpressions.length
    val output = op.output.toArray

    var bufferIdx = numGrouping
    for (aggExpr <- op.aggregateExpressions) {
      val aggFunc = aggExpr.aggregateFunction
      val bufferAttrs = aggFunc.aggBufferAttributes
      aggFunc match {
        case _: CollectSet | _: CollectList =>
          // Match the native planner's collect argument normalization, including nested fields.
          val elementType = aggFunc.children.head.dataType.asNullable
          val nativeStateType = ArrayType(elementType, containsNull = true)
          output(bufferIdx) = output(bufferIdx).withDataType(nativeStateType)
        case _: Percentile =>
          // Comet's native percentile UDAF keeps all values, cast to double, along with where
          // each merged partial state ends in them and how deeply the merge stages nest it (see
          // SparkPercentile in native/spark-expr).
          val nativeStateType = StructType(
            Seq(
              StructField("values", ArrayType(DoubleType, containsNull = true), nullable = false),
              StructField(
                "partial_ends",
                ArrayType(LongType, containsNull = true),
                nullable = false),
              StructField(
                "partial_depths",
                ArrayType(IntegerType, containsNull = true),
                nullable = false)))
          output(bufferIdx) = output(bufferIdx).withDataType(nativeStateType)
        case m: Mode =>
          // Comet's native mode accumulator keeps a frequency map encoded as parallel arrays
          // (see ModeAccumulator in native/spark-expr): a struct of the distinct values and their
          // counts.
          val elementType = m.child.dataType
          val nativeStateType = StructType(
            Seq(
              StructField(
                "values",
                ArrayType(elementType, containsNull = true),
                nullable = false),
              StructField("counts", ArrayType(LongType, containsNull = true), nullable = false)))
          output(bufferIdx) = output(bufferIdx).withDataType(nativeStateType)
        case _ =>
      }
      bufferIdx += bufferAttrs.length
    }

    output.toSeq
  }

  /**
   * Find the first Comet partial aggregate in the plan. If it reaches a Spark BaseAggregateExec
   * (HashAggregate / ObjectHashAggregate / SortAggregate) with partial or partial-merge mode, it
   * will return None.
   */
  private def findCometPartialAgg(plan: SparkPlan): Option[CometBaseAggregateExec] = {
    def isPartialOrMerge(mode: AggregateMode): Boolean =
      mode == Partial || mode == PartialMerge

    plan.collectFirst {
      case agg: CometBaseAggregateExec
          if agg.aggregateExpressions.forall(e => isPartialOrMerge(e.mode)) =>
        Some(agg)
      case agg: BaseAggregateExec
          if agg.aggregateExpressions.forall(e => isPartialOrMerge(e.mode)) =>
        None
      case a: AQEShuffleReadExec => findCometPartialAgg(a.child)
      case s: ShuffleQueryStageExec => findCometPartialAgg(s.plan)
    }.flatten
  }

}

object CometHashAggregateExec extends CometBaseAggregate[HashAggregateExec] {

  override protected def requiresCometShuffle: Boolean = false

  override protected def operatorSupportLevel(op: HashAggregateExec): SupportLevel = {
    // Without codegen Spark buffers an ungrouped aggregate in an UnsafeRow, which latches a
    // decimal sum that leaves the precision, while the native accumulator keeps it unbounded.
    // Spark turns codegen off by config, for an imperative aggregate, for a non-leaf
    // CodegenFallback expression, or when the output or an input exceeds its field limit. The
    // NO_CODEGEN factory mode also turns whole-stage codegen off (SPARK-44236).
    val codegenOff = !op.conf.wholeStageEnabled ||
      op.conf
        .getConfString(SQLConf.CODEGEN_FACTORY_MODE.key)
        .equalsIgnoreCase(CodegenObjectFactoryMode.NO_CODEGEN.toString) ||
      op.aggregateExpressions.exists(_.aggregateFunction.isInstanceOf[ImperativeAggregate]) ||
      WholeStageCodegenExec.isTooManyFields(op.conf, op.schema) ||
      op.children.exists(child => WholeStageCodegenExec.isTooManyFields(op.conf, child.schema)) ||
      op.expressions.exists(_.exists(e =>
        e.isInstanceOf[CodegenFallback] && !e.isInstanceOf[LeafExpression]))
    if (op.groupingExpressions.isEmpty && codegenOff && hasMaxPrecisionDecimalSum(op)) {
      return Unsupported(
        Some(
          "Ungrouped decimal SUM at maximum precision without codegen cannot match Spark's " +
            "latching UnsafeRow buffer"))
    }
    // Native AVG latches once its sum leaves the precision, while Spark's ungrouped codegen
    // can retain a wider sum until division. For DECIMAL(38,38), inputs 0.6, 0.6, -0.6 return
    // NULL (or raise under ANSI) natively, where Spark returns 0.2. Partials of 0.6 and 0.6
    // likewise overflow during the native merge while Spark's codegen returns 0.6.
    // The grouped accumulator latches like Spark's UnsafeRow buffer and stays native.
    // https://github.com/apache/datafusion-comet/issues/5418
    if (op.groupingExpressions.isEmpty && hasMaxPrecisionDecimalAvg(op)) {
      return Unsupported(
        Some(
          "Ungrouped decimal AVG with a maximum-precision sum cannot match Spark's " +
            "aggregation buffer"))
    }
    Compatible()
  }

  override def createExec(nativeOp: Operator, op: HashAggregateExec): CometNativeExec = {
    CometHashAggregateExec(
      nativeOp,
      op,
      op.output,
      op.groupingExpressions,
      op.aggregateExpressions,
      op.aggregateAttributes,
      op.resultExpressions,
      op.child.output,
      op.child,
      SerializedPlan(None))
  }
}

object CometObjectHashAggregateExec extends CometBaseAggregate[ObjectHashAggregateExec] {

  override protected def requiresCometShuffle: Boolean = true

  override protected def operatorSupportLevel(op: ObjectHashAggregateExec): SupportLevel = {
    // Spark's object aggregation buffers the intermediate decimal sum unbounded, while Comet's
    // grouped accumulator latches to null once a running sum leaves the precision, so the
    // grouped case declines.
    if (op.groupingExpressions.nonEmpty && hasMaxPrecisionDecimalSum(op)) {
      return Unsupported(
        Some(
          "Grouped decimal SUM at maximum precision cannot match Spark's unbounded object " +
            "aggregation buffer"))
    }
    // Decimal AVG latches its running sum on overflow in both grouped and ungrouped native
    // accumulators, so both decline Spark's unbounded object aggregation buffer.
    // https://github.com/apache/datafusion-comet/issues/5509
    if (hasMaxPrecisionDecimalAvg(op)) {
      return Unsupported(
        Some(
          "Decimal AVG with a maximum-precision sum cannot match Spark's unbounded object " +
            "aggregation buffer"))
    }
    Compatible()
  }

  override def createExec(nativeOp: Operator, op: ObjectHashAggregateExec): CometNativeExec = {
    CometHashAggregateExec(
      nativeOp,
      op,
      adjustOutputForNativeState(op),
      op.groupingExpressions,
      op.aggregateExpressions,
      op.aggregateAttributes,
      op.resultExpressions,
      op.child.output,
      op.child,
      SerializedPlan(None))
  }
}

object CometSortAggregateExec extends CometBaseAggregate[SortAggregateExec] {

  // Spark plans SortAggregate for TypedImperativeAggregate functions whose intermediate buffer
  // formats differ between Spark and Comet, the same risk as ObjectHashAggregate.
  override protected def requiresCometShuffle: Boolean = true

  override protected def operatorSupportLevel(op: SortAggregateExec): SupportLevel = {
    // Spark's sort aggregation buffers in an UnsafeRow, which latches a decimal sum that leaves
    // the precision, only when every buffer field is mutable and codegen does not apply;
    // otherwise the sum stays unbounded. Comet latches only when grouped, so decline rather
    // than track every combination.
    if (hasMaxPrecisionDecimalSum(op)) {
      return Unsupported(
        Some("Decimal SUM at maximum precision cannot match Spark's sort aggregation buffer"))
    }
    // Decimal AVG keeps the same kind of running sum, and the native AVG records an overflow as
    // soon as that sum leaves the precision, grouped or not. Where Spark's sum stays unbounded,
    // as it does beside a string FIRST, Comet would return NULL, or raise under ANSI, for an
    // average that Spark computes.
    if (hasMaxPrecisionDecimalAvg(op)) {
      return Unsupported(
        Some(
          "Decimal AVG with a maximum-precision sum cannot match Spark's " +
            "sort aggregation buffer"))
    }
    Compatible()
  }

  // CometExec.outputOrdering reports SortAggregateExec's grouping-key ordering, and Spark may have
  // removed sorts above it on that basis, so the native aggregate must emit its groups in that
  // order. DataFusion does so on its own when it sees its input sorted on the grouping keys, which
  // holds when the sort below runs in the same native plan. Otherwise, for example over a cached
  // sorted relation that reaches native code as an unordered scan, its hash table can emit groups
  // in any order, and the native planner sorts the aggregate output instead.
  override protected def orderedByGroupingKeys: Boolean = true

  override def createExec(nativeOp: Operator, op: SortAggregateExec): CometNativeExec = {
    CometSortAggregateExec(
      nativeOp,
      op,
      adjustOutputForNativeState(op),
      op.groupingExpressions,
      op.aggregateExpressions,
      op.aggregateAttributes,
      op.resultExpressions,
      op.child.output,
      op.child,
      SerializedPlan(None))
  }
}

/**
 * Common base for Comet's aggregate wrapper operators. The hash-based and sort-based variants
 * share the same native AggregateExec serialization and rendering; they are kept as distinct plan
 * node types so the executed plan reflects whether Spark planned a HashAggregateExec /
 * ObjectHashAggregateExec or a SortAggregateExec. The sort variant also keeps the grouping-key
 * output ordering that SortAggregateExec reports; see `CometSortAggregateExec`.
 */
abstract class CometBaseAggregateExec
    extends CometUnaryExec
    with CometDelegatesRequiredChildDistribution
    with PartitioningPreservingUnaryExecNode {

  def groupingExpressions: Seq[NamedExpression]
  def aggregateExpressions: Seq[AggregateExpression]
  def aggregateAttributes: Seq[Attribute]
  def resultExpressions: Seq[NamedExpression]
  def input: Seq[Attribute]

  def dynamicFilterEnabled: Boolean = nativeOp.getHashAgg.getDynamicFilterEnabled

  // The aggExprs could be empty. For example, if the aggregate functions only have
  // distinct aggregate functions or only have group by, the aggExprs is empty and
  // modes is empty too.
  // lazy: subclass constructor parameters are not assigned yet while this class initializes.
  lazy val modes: Seq[AggregateMode] = aggregateExpressions.map(_.mode).distinct

  // Match Spark's aggregate canonicalization, including the original result attributes that
  // rewritten DISTINCT aggregate expressions do not necessarily retain in their resultIds.
  override lazy val allAttributes: AttributeSeq =
    child.output ++ aggregateExpressions.flatMap(_.aggregateFunction.aggBufferAttributes) ++
      aggregateAttributes ++
      aggregateExpressions.flatMap(_.aggregateFunction.inputAggBufferAttributes)

  override def producedAttributes: AttributeSet =
    outputSet ++ AttributeSet(resultExpressions) ++ AttributeSet(aggregateAttributes)

  override def verboseStringWithOperatorId(): String = {
    s"""
       |$formattedNodeName
       |${ExplainUtils.generateFieldString("Input", child.output)}
       |${ExplainUtils.generateFieldString("Keys", groupingExpressions)}
       |${ExplainUtils.generateFieldString("Functions", aggregateExpressions)}
       |""".stripMargin
  }

  override def stringArgs: Iterator[Any] =
    Iterator(input, modes, groupingExpressions, aggregateExpressions, child)

  // The wrappers differ only in type, so equality also requires the same class.
  override def equals(obj: Any): Boolean = {
    obj match {
      case other: CometBaseAggregateExec if other.getClass == getClass =>
        this.output == other.output &&
        this.groupingExpressions == other.groupingExpressions &&
        this.aggregateExpressions == other.aggregateExpressions &&
        this.aggregateAttributes == other.aggregateAttributes &&
        this.resultExpressions == other.resultExpressions &&
        this.input == other.input &&
        this.modes == other.modes &&
        this.dynamicFilterEnabled == other.dynamicFilterEnabled &&
        this.child == other.child &&
        this.serializedPlanOpt == other.serializedPlanOpt
      case _ =>
        false
    }
  }

  override def hashCode(): Int =
    Objects.hashCode(
      output,
      groupingExpressions,
      aggregateExpressions,
      aggregateAttributes,
      resultExpressions,
      input,
      modes,
      Boolean.box(dynamicFilterEnabled),
      child)

  override lazy val metrics: Map[String, SQLMetric] = {
    val baseline = CometMetricNode.baselineMetrics(sparkContext)
    val aggregateMetrics = if (groupingExpressions.nonEmpty) {
      baseline ++ CometMetricNode.aggregateMetrics(sparkContext)
    } else {
      baseline
    }
    if (dynamicFilterEnabled) {
      aggregateMetrics ++ Map(
        "dynamic_filter_minmax_filters_attached" ->
          SQLMetrics.createMetric(sparkContext, "MIN/MAX reader filters attached"),
        "dynamic_filter_minmax_filters_skipped" ->
          SQLMetrics.createMetric(sparkContext, "MIN/MAX reader filters skipped"))
    } else {
      aggregateMetrics
    }
  }

  override protected def outputExpressions: Seq[NamedExpression] = resultExpressions
}

case class CometHashAggregateExec(
    override val nativeOp: Operator,
    override val originalPlan: SparkPlan,
    override val output: Seq[Attribute],
    groupingExpressions: Seq[NamedExpression],
    aggregateExpressions: Seq[AggregateExpression],
    aggregateAttributes: Seq[Attribute],
    resultExpressions: Seq[NamedExpression],
    input: Seq[Attribute],
    child: SparkPlan,
    override val serializedPlanOpt: SerializedPlan)
    extends CometBaseAggregateExec {

  override protected def withNewChildInternal(newChild: SparkPlan): SparkPlan =
    this.copy(child = newChild)
}

case class CometSortAggregateExec(
    override val nativeOp: Operator,
    override val originalPlan: SparkPlan,
    override val output: Seq[Attribute],
    groupingExpressions: Seq[NamedExpression],
    aggregateExpressions: Seq[AggregateExpression],
    aggregateAttributes: Seq[Attribute],
    resultExpressions: Seq[NamedExpression],
    input: Seq[Attribute],
    child: SparkPlan,
    override val serializedPlanOpt: SerializedPlan)
    extends CometBaseAggregateExec {

  override protected def withNewChildInternal(newChild: SparkPlan): SparkPlan =
    this.copy(child = newChild)
}

object CometHashJoin {

  private[apache] val uncheckedStreamedOrderReason: String =
    "the streamed side's sort order, which this outer join has to keep, cannot be checked, " +
      "so the join stays in Spark"
}

trait CometHashJoin {

  // Only BroadcastHashJoinExec can be null-aware (NOT IN subqueries).
  protected def isNullAware(join: HashJoin): Boolean = join match {
    case bhj: BroadcastHashJoinExec => bhj.isNullAwareAntiJoin
    case _ => false
  }

  def doConvert(
      join: HashJoin,
      builder: Operator.Builder,
      childOp: OperatorOuterClass.Operator*): Option[OperatorOuterClass.Operator] = {
    // `HashJoin` has only two implementations in Spark, but we check the type of the join to
    // make sure we are handling the correct join type.
    if (!(CometConf.COMET_EXEC_HASH_JOIN_ENABLED.get(join.conf) &&
        join.isInstanceOf[ShuffledHashJoinExec]) &&
      !(CometConf.COMET_EXEC_BROADCAST_HASH_JOIN_ENABLED.get(join.conf) &&
        join.isInstanceOf[BroadcastHashJoinExec])) {
      withFallbackReason(join, s"Invalid hash join type ${join.nodeName}")
      return None
    }

    val isNullAwareAntiJoin = isNullAware(join)

    val joinKeys = join.leftKeys ++ join.rightKeys
    if (joinKeys.exists(key => isStringCollationType(key.dataType))) {
      withFallbackReason(join, "unsupported non-default collated string join keys")
      return None
    }

    // Spark's BroadcastHashJoinExec.scala enforces these invariants for null-aware anti-join
    // at construction. Verify them defensively so that, if Spark ever loosens them, we fall
    // back to Spark with a clear message instead of failing in DataFusion.
    if (isNullAwareAntiJoin &&
      (join.leftKeys.length != 1 || join.rightKeys.length != 1 ||
        join.joinType != LeftAnti || join.buildSide != BuildRight ||
        join.condition.isDefined)) {
      withFallbackReason(
        join,
        "null-aware anti-join requires single-column LeftAnti BuildRight with no condition")
      return None
    }

    // DataFusion builds a null-aware anti join on Spark's streamed side, and on its hash map path
    // it emits the build batches last to first, so the output loses the ordering Spark reports
    // for the join. Remove this fallback once Comet uses a DataFusion release that fixes
    // https://github.com/apache/datafusion/issues/26226.
    if (isNullAwareAntiJoin && join.outputOrdering.nonEmpty) {
      withFallbackReason(
        join,
        "null-aware anti-join over an ordered streamed side is not supported natively, " +
          "because the native join does not keep that order")
      return None
    }

    val condition = join.condition.map { cond =>
      val condProto = exprToProto(cond, join.left.output ++ join.right.output)
      if (condProto.isEmpty) {
        return None
      }
      condProto.get
    }

    val joinType = {
      import OperatorOuterClass.JoinType
      join.joinType match {
        case Inner => JoinType.Inner
        case LeftOuter => JoinType.LeftOuter
        case RightOuter => JoinType.RightOuter
        case FullOuter => JoinType.FullOuter
        case LeftSemi => JoinType.LeftSemi
        case LeftAnti => JoinType.LeftAnti
        case ExistenceJoin(_) if CometConf.COMET_EXEC_EXISTENCE_JOIN_ENABLED.get(join.conf) =>
          // Native only for equi-key joins with bare column/literal keys and no residual.
          if (join.condition.isDefined) {
            withFallbackReason(
              join,
              "ExistenceJoin with a residual (non-equi) condition is not supported natively")
            return None
          } else if (!(join.leftKeys ++ join.rightKeys).forall {
              case _: Attribute | _: Literal => true
              case _ => false
            }) {
            withFallbackReason(
              join,
              "ExistenceJoin with a computed (non-column) join key is not supported natively")
            return None
          } else {
            JoinType.Existence
          }
        case ExistenceJoin(_) =>
          // The guard above matched only when the flag is enabled; reaching here means it is off.
          // Report a toggle-specific reason so the plan does not read like a permanent limitation.
          withFallbackReason(
            join,
            "Native ExistenceJoin is disabled; set " +
              s"${CometConf.COMET_EXEC_EXISTENCE_JOIN_ENABLED.key}=true to enable it")
          return None
        case _ =>
          // Spark doesn't support other join types
          withFallbackReason(join, s"Unsupported join type ${join.joinType}")
          return None
      }
    }

    val leftKeys = join.leftKeys.map(exprToProto(_, join.left.output))
    val rightKeys = join.rightKeys.map(exprToProto(_, join.right.output))

    // Spark reports the streamed side's order as the join's, and drops a sort above the join
    // that it satisfies. DataFusion's hash join keeps the unmatched probe rows of a right outer
    // join in place only when the probe input declares an order, and otherwise moves them after
    // the matched rows of each batch. Comet builds on the build side, so a left outer join built
    // on the right and a right outer join built on the left both run as that right outer join,
    // and an input sorted outside the native plan, a relation sorted before it was cached for
    // instance, declares no order to DataFusion. Send the order so the native join declares it
    // on the probe input; see SortedInputExec. Every other join type keeps the probe order as
    // it is. The null-aware anti join is the exception, as Comet builds that one on its streamed
    // side, but it runs natively only when that side reports no order, so it reports none.
    //
    // The order Spark reports can be false to begin with. A Comet join that may move its
    // streamed rows reports it all the same: a right outer join like this one whose probe input
    // declared no order, and the nested loop join, which keeps the order of neither input. A
    // cache reports the order of the plan that wrote it, so the rows of such a join can reach
    // this one through a cache, as a JVM input that the native planner cannot look behind.
    // Declaring the order there would let an operator above rely on it, an
    // aggregate in sorted mode for instance, which then splits groups. So nothing is declared
    // when such a join feeds the streamed side with no sort in between, or when a leaf reports
    // an order that cannot be checked; see mayReportFalseOrder. When it comes from the JVM or a
    // nested loop join, the join stays in Spark, as Spark may have dropped a sort above it.
    //
    // Declaring any order makes DataFusion keep the probe rows in place, so the longest prefix
    // of the order that Comet can express is enough. A key that exprToProto takes counts as
    // expressible, unless it holds a collated string, at the top level or nested, which Spark
    // orders by its collation but the native side would declare in raw byte order. That is the
    // check `supportedSortType` makes for a sort. Nothing here can tell whether an operator above
    // relies on the order, so a join whose first key Comet cannot express stays in Spark.
    val (streamed, _) = streamedSide(join.buildSide, join.left, join.right)
    val keepsStreamedOrder =
      runsAsRightOuterJoin(join.joinType, join.buildSide) && join.outputOrdering.nonEmpty
    if (keepsStreamedOrder && mayReportFalseOrder(streamed, countInPlan = false)) {
      withFallbackReason(join, CometHashJoin.uncheckedStreamedOrderReason)
      return None
    }
    val streamedSortOrders =
      if (keepsStreamedOrder && !mayReportFalseOrder(streamed, countInPlan = true)) {
        val orders = join.outputOrdering.iterator
          .takeWhile(order => !hasNonDefaultStringCollation(order.dataType))
          .map(exprToProto(_, streamed.output))
          .takeWhile(_.isDefined)
          .flatten
          .toSeq
        if (orders.isEmpty) {
          withFallbackReason(
            join,
            "the streamed side's sort order, which this outer join has to keep, cannot be " +
              "expressed natively")
          return None
        }
        orders
      } else {
        Nil
      }

    // The spilling join emits the rows of spilled buckets after the others, so it is used only
    // where Spark relies on no output order from the join: either Spark reports none, or nothing
    // above uses the order it reports (see `CometExecRule.tagJoinsWhoseOrderIsUnused`). Nor is it
    // used when the order is passed on to the native plan: an aggregate above the join in that
    // plan groups in sorted mode on it, which a spilling join, declaring no order, would turn off,
    // and an outer join over a probe input with no declared order moves its unmatched rows. A
    // broadcast build side is bounded by the broadcast threshold, and a runtime filter would
    // describe only part of a spilled build.
    val dynamicFilterEnabled = CometConf.COMET_EXEC_JOIN_DYNAMIC_FILTER_ENABLED.get(join.conf)
    val spillEnabled = join.isInstanceOf[ShuffledHashJoinExec] &&
      CometConf.COMET_EXEC_HASH_JOIN_SPILL_ENABLED.get(join.conf) &&
      !isNullAwareAntiJoin &&
      !dynamicFilterEnabled &&
      streamedSortOrders.isEmpty &&
      (join.outputOrdering.isEmpty ||
        join.getTagValue(CometExecRule.JOIN_ORDER_UNUSED_TAG).isDefined)
    // An inner join that spills may switch to a DataFusion sort-merge join, which takes the key
    // types that `CometSortMergeJoinExec` does.
    val sortMergeFallback =
      CometConf.COMET_EXEC_HASH_JOIN_SPILL_SORT_MERGE_FALLBACK_ENABLED.get(join.conf) &&
        join.joinType == Inner &&
        (join.leftKeys ++ join.rightKeys).forall(key =>
          CometSortMergeJoinExec.supportedSortMergeJoinEqualType(key.dataType))

    if (leftKeys.forall(_.isDefined) &&
      rightKeys.forall(_.isDefined) &&
      childOp.nonEmpty) {
      val joinBuilder = OperatorOuterClass.HashJoin
        .newBuilder()
        .setJoinType(joinType)
        .addAllLeftJoinKeys(leftKeys.map(_.get).asJava)
        .addAllRightJoinKeys(rightKeys.map(_.get).asJava)
        .setBuildSide(if (join.buildSide == BuildLeft) OperatorOuterClass.BuildSide.BuildLeft
        else OperatorOuterClass.BuildSide.BuildRight)
        .setNullAwareAntiJoin(isNullAwareAntiJoin)
        .setDynamicFilterEnabled(dynamicFilterEnabled)
        .addAllStreamedSortOrders(streamedSortOrders.asJava)
        .setSpillEnabled(spillEnabled)
        .setSpillMaxBuildBufferBytes(CometConf.COMET_EXEC_HASH_JOIN_SPILL_MAX_BUILD_BUFFER_BYTES
          .get(join.conf))
        .setSpillSortMergeFallback(sortMergeFallback)
        .setSpillSortMergeFallbackAlways(
          CometConf.COMET_EXEC_HASH_JOIN_SPILL_SORT_MERGE_FALLBACK_ALWAYS.get(join.conf))
      condition.foreach(joinBuilder.setCondition)
      Some(builder.setHashJoin(joinBuilder).build())
    } else {
      None
    }
  }

  // mayReportFalseOrder for a window's input, checked by CometWindowExec before it relies on that
  // order and by CometExecRule before a window that stays in Spark does.
  private[apache] def mayReportFalseInputOrder(plan: SparkPlan): Boolean =
    mayReportFalseOrder(plan, countInPlan = true)

  // Whether the order that `plan` reports may be false, because something that feeds it with no
  // sort in between cannot be relied on to keep it. Comet's hash joins report the order of their
  // streamed side, which Spark's own joins keep, but two Comet joins do not always: an outer join
  // that runs as DataFusion's right outer join, which keeps its probe rows in place only if the
  // planner declared an order on its probe input; and the nested loop join, which DataFusion runs
  // build row by build row. So does a leaf that reports an order from state this walk cannot
  // check, an RDD checkpointed from a plan that is gone for one.
  //
  // The walk follows the order, so a hash join, which passes on only its streamed side's, is
  // walked through that side alone. A cache reports the order of the plan that wrote it, and the
  // walk goes on into that plan, picked as Spark's scan picks it: an adaptive plan reports no
  // order, but the scan reads the final plan behind it once there is one. While CometExecRule
  // converts a plan, a native plan's JVM inputs sit behind a CometScanWrapper, a leaf, so the
  // walk looks through that too.
  //
  // With `countInPlan` off, a Comet hash join in the same native plan does not count: DataFusion
  // sees its probe input's order itself. Past an input from the JVM, every join counts again.
  private def mayReportFalseOrder(plan: SparkPlan, countInPlan: Boolean): Boolean = plan match {
    case adaptive: AdaptiveSparkPlanExec if adaptive.isFinalPlan =>
      mayReportFalseOrder(adaptive.executedPlan, countInPlan)
    case _ if plan.outputOrdering.isEmpty => false
    case _: SortExec | _: CometSortExec => false
    // Its rows stay in order only over a one-row build side, and a native join above would move
    // them. Over more build rows they are already out of order (#6898); drop this once fixed.
    case _: CometBroadcastNestedLoopJoinExec => true
    case join: CometBroadcastHashJoinExec =>
      hashJoinMayReportFalseOrder(
        join.nativeOp,
        join.joinType,
        join.buildSide,
        join.left,
        join.right,
        countInPlan)
    case join: CometHashJoinExec =>
      hashJoinMayReportFalseOrder(
        join.nativeOp,
        join.joinType,
        join.buildSide,
        join.left,
        join.right,
        countInPlan)
    case join: HashJoin =>
      mayReportFalseOrder(streamedSide(join.buildSide, join.left, join.right)._1, countInPlan)
    case wrapper: CometScanWrapper =>
      mayReportFalseOrder(wrapper.originalPlan, countInPlan = true)
    case scan: CometInMemoryTableScanExec =>
      mayReportFalseOrder(scan.originalPlan.relation.cachedPlan, countInPlan = true)
    case scan: InMemoryTableScanExec =>
      mayReportFalseOrder(scan.relation.cachedPlan, countInPlan = true)
    case stage: QueryStageExec => mayReportFalseOrder(stage.plan, countInPlan)
    // A scan reports an order that Spark already relies on.
    case _: DataSourceScanExec | _: DataSourceV2ScanExecBase | _: RangeExec | _: CometLeafExec =>
      false
    case _ if plan.children.isEmpty => true
    case _ => plan.children.exists(mayReportFalseOrder(_, countInPlan))
  }

  // Whether a Comet hash join that reports an order may not keep it. Only the streamed side's
  // order reaches the join's output, so a false order on the build side is of no concern, and an
  // outer join of the two shapes has to have declared the order on its probe input if counted.
  private def hashJoinMayReportFalseOrder(
      nativeOp: Operator,
      joinType: JoinType,
      buildSide: BuildSide,
      left: SparkPlan,
      right: SparkPlan,
      countInPlan: Boolean): Boolean = {
    val (streamed, streamedIndex) = streamedSide(buildSide, left, right)
    mayReportFalseOrder(streamed, countInPlan) ||
    (countInPlan && runsAsRightOuterJoin(joinType, buildSide) &&
      !declaresStreamedOrder(nativeOp, streamedIndex))
  }

  // Whether the native planner declares the streamed order on the probe input of the join that
  // `nativeOp` describes. It does so when the serde sent the order and the probe input reads from
  // the JVM, which is the case when the join's plan has a scan there. A native operator over that
  // scan is declared as well, as far as the native walk goes, but that is for the planner to say,
  // so it counts as not declared.
  private def declaresStreamedOrder(nativeOp: Operator, streamedIndex: Int): Boolean =
    nativeOp.getHashJoin.getStreamedSortOrdersCount > 0 &&
      nativeOp.getChildrenCount > streamedIndex && {
        val probe = nativeOp.getChildren(streamedIndex)
        probe.hasScan || probe.hasShuffleScan
      }

  // The streamed side of a hash join, which is the side it is not built on, and its child index.
  private def streamedSide(
      buildSide: BuildSide,
      left: SparkPlan,
      right: SparkPlan): (SparkPlan, Int) =
    if (buildSide == BuildRight) (left, 0) else (right, 1)

  // A left outer join built on the right and a right outer join built on the left both run as
  // DataFusion's right outer join, which keeps its unmatched probe rows in place only when the
  // probe input declares an order.
  private def runsAsRightOuterJoin(joinType: JoinType, buildSide: BuildSide): Boolean =
    (joinType, buildSide) match {
      case (LeftOuter, BuildRight) | (RightOuter, BuildLeft) => true
      case _ => false
    }
}

case class CometBroadcastNestedLoopJoinExec(
    override val nativeOp: Operator,
    override val originalPlan: SparkPlan,
    override val output: Seq[Attribute],
    override val outputOrdering: Seq[SortOrder],
    joinType: JoinType,
    condition: Option[Expression],
    buildSide: BuildSide,
    override val left: SparkPlan,
    override val right: SparkPlan,
    override val serializedPlanOpt: SerializedPlan)
    extends CometBinaryExec {

  // Mirror Spark's BroadcastNestedLoopJoinExec: output partitioning derives from the streamed
  // (non-broadcast) side. Reading from live left/right rather than originalPlan keeps this
  // correct after an AQE child swap.
  private def streamedPlan: SparkPlan = buildSide match {
    case BuildLeft => right
    case BuildRight => left
  }

  override def outputPartitioning: Partitioning = streamedPlan.outputPartitioning

  override def withNewChildrenInternal(newLeft: SparkPlan, newRight: SparkPlan): SparkPlan =
    this.copy(left = newLeft, right = newRight)

  override def stringArgs: Iterator[Any] =
    Iterator(joinType, buildSide, condition, left, right)

  override def equals(obj: Any): Boolean = {
    obj match {
      case other: CometBroadcastNestedLoopJoinExec =>
        this.output == other.output &&
        this.joinType == other.joinType &&
        this.condition == other.condition &&
        this.buildSide == other.buildSide &&
        this.left == other.left &&
        this.right == other.right &&
        this.serializedPlanOpt == other.serializedPlanOpt
      case _ =>
        false
    }
  }

  override def hashCode(): Int =
    Objects.hashCode(output, joinType, condition, buildSide, left, right)

  override lazy val metrics: Map[String, SQLMetric] =
    CometMetricNode.joinMetrics(sparkContext)
}

object CometBroadcastNestedLoopJoinExec extends CometOperatorSerde[BroadcastNestedLoopJoinExec] {

  /**
   * Get the optional Comet configuration entry that is used to enable or disable native support
   * for this operator.
   */
  override def enabledConfig: Option[ConfigEntry[Boolean]] = {
    Some(CometConf.COMET_EXEC_BROADCAST_NESTED_LOOP_JOIN_ENABLED)
  }

  private val broadcastBuildReplicationReason =
    "BNLJ combinations that emit per-build-row results need a cross-partition merge that" +
      " DataFusion's NestedLoopJoinExec does not provide. Affects: LeftOuter+BuildLeft," +
      " RightOuter+BuildRight, FullOuter, LeftSemi+BuildLeft, LeftAnti+BuildLeft."

  override def getSupportLevel(op: BroadcastNestedLoopJoinExec): SupportLevel =
    (op.joinType, op.buildSide) match {
      case (Inner, _) | (LeftOuter, BuildRight) | (RightOuter, BuildLeft) |
          (LeftSemi, BuildRight) | (LeftAnti, BuildRight) =>
        Compatible(None)
      case (LeftOuter | RightOuter | FullOuter | LeftSemi | LeftAnti, _) =>
        Unsupported(Some(broadcastBuildReplicationReason))
      case _ => Unsupported(Some(s"Join type ${op.joinType} is not supported"))
    }

  /**
   * Convert a Spark operator into a protocol buffer representation that can be passed into native
   * code.
   *
   * @param op
   *   The Spark operator.
   * @param builder
   *   The protobuf builder for the operator.
   * @param childOp
   *   Child operators that have already been converted to Comet.
   * @return
   *   Protocol buffer representation, or None if the operator could not be converted. In this
   *   case it is expected that the input operator will have been tagged with reasons why it could
   *   not be converted.
   */
  override def convert(
      op: BroadcastNestedLoopJoinExec,
      builder: Operator.Builder,
      childOp: Operator*): Option[Operator] = {

    val buildSide = op.buildSide match {
      case BuildLeft => OperatorOuterClass.BuildSide.BuildLeft
      case BuildRight => OperatorOuterClass.BuildSide.BuildRight
    }

    val join = op.joinType
    val joinType = {
      import OperatorOuterClass.JoinType
      join match {
        case Inner => JoinType.Inner
        case LeftOuter => JoinType.LeftOuter
        case RightOuter => JoinType.RightOuter
        case FullOuter => JoinType.FullOuter
        case LeftSemi => JoinType.LeftSemi
        case LeftAnti => JoinType.LeftAnti
        case _ =>
          // Spark doesn't support other join types
          withFallbackReason(op, s"Unsupported join type $join")
          return None
      }
    }

    val joinCondition = op.condition.map({ cond =>
      val condProto = exprToProto(cond, op.left.output ++ op.right.output)
      if (condProto.isEmpty) {
        return None
      }
      condProto.get
    })

    val joinBuilder = OperatorOuterClass.BroadcastNestedLoopJoin
      .newBuilder()
      .setJoinType(joinType)
      .setBuildSide(buildSide)

    joinCondition.foreach(joinBuilder.setCondition)

    Some(builder.setBroadcastNestedLoopJoin(joinBuilder).build())
  }

  override def createExec(
      nativeOp: Operator,
      op: BroadcastNestedLoopJoinExec): CometNativeExec = {

    CometBroadcastNestedLoopJoinExec(
      nativeOp,
      op,
      op.output,
      op.outputOrdering,
      op.joinType,
      op.condition,
      op.buildSide,
      op.left,
      op.right,
      SerializedPlan(None))
  }
}

case class CometCartesianProductExec(
    override val nativeOp: Operator,
    override val originalPlan: SparkPlan,
    override val output: Seq[Attribute],
    override val left: SparkPlan,
    override val right: SparkPlan,
    override val serializedPlanOpt: SerializedPlan)
    extends CometBinaryExec {

  // Inherits Spark's UnknownPartitioning from originalPlan, so exchange planning is unchanged.

  // Each input must stay one partition. Without this, AQE's ValidateRequirements lets
  // OptimizeSkewInRebalancePartitions split a REBALANCE(1) input after the product went native.
  override def requiredChildDistribution: Seq[Distribution] = Seq(AllTuples, AllTuples)

  override def withNewChildrenInternal(newLeft: SparkPlan, newRight: SparkPlan): SparkPlan =
    this.copy(left = newLeft, right = newRight)

  override def stringArgs: Iterator[Any] = Iterator(left, right)

  override def equals(obj: Any): Boolean = {
    obj match {
      case other: CometCartesianProductExec =>
        this.output == other.output &&
        this.left == other.left &&
        this.right == other.right &&
        this.serializedPlanOpt == other.serializedPlanOpt
      case _ =>
        false
    }
  }

  override def hashCode(): Int = Objects.hashCode(output, left, right)

  override lazy val metrics: Map[String, SQLMetric] =
    CometMetricNode.joinMetrics(sparkContext)
}

object CometCartesianProductExec extends CometOperatorSerde[CartesianProductExec] {

  override def enabledConfig: Option[ConfigEntry[Boolean]] =
    Some(CometConf.COMET_EXEC_CARTESIAN_PRODUCT_ENABLED)

  override def getSupportLevel(op: CartesianProductExec): SupportLevel = {
    // CartesianProductExec carries its own condition, and CrossJoinExec has no post-product filter.
    if (op.condition.isDefined) {
      Unsupported(Some("CartesianProduct with a join condition is not supported natively"))
    } else if (op.left.outputPartitioning.numPartitions != 1 ||
      op.right.outputPartitioning.numPartitions != 1) {
      // A native plan runs per partition and cannot add an exchange here, so a cross product is
      // only correct when both inputs are a single partition.
      Unsupported(
        Some(
          "Native CartesianProduct requires single-partition inputs (a multi-partition " +
            "cross product cannot be expressed per-partition)"))
    } else {
      Compatible(None)
    }
  }

  override def convert(
      op: CartesianProductExec,
      builder: Operator.Builder,
      childOp: Operator*): Option[Operator] = {
    val joinBuilder = OperatorOuterClass.CrossJoin.newBuilder()
    Some(builder.setCrossJoin(joinBuilder).build())
  }

  override def createExec(nativeOp: Operator, op: CartesianProductExec): CometNativeExec = {
    CometCartesianProductExec(nativeOp, op, op.output, op.left, op.right, SerializedPlan(None))
  }
}

object CometBroadcastHashJoinExec extends CometOperatorSerde[HashJoin] with CometHashJoin {

  override def enabledConfig: Option[ConfigEntry[Boolean]] =
    Some(CometConf.COMET_EXEC_HASH_JOIN_ENABLED)

  override def convert(
      join: HashJoin,
      builder: Operator.Builder,
      childOp: Operator*): Option[Operator] =
    doConvert(join, builder, childOp: _*)

  override def createExec(nativeOp: Operator, op: HashJoin): CometNativeExec = {
    CometBroadcastHashJoinExec(
      nativeOp,
      op,
      op.output,
      op.outputOrdering,
      op.leftKeys,
      op.rightKeys,
      op.joinType,
      op.condition,
      op.buildSide,
      isNullAware(op),
      op.left,
      op.right,
      SerializedPlan(None))
  }
}

object CometHashJoinExec extends CometOperatorSerde[HashJoin] with CometHashJoin {

  override def enabledConfig: Option[ConfigEntry[Boolean]] =
    Some(CometConf.COMET_EXEC_HASH_JOIN_ENABLED)

  override def convert(
      join: HashJoin,
      builder: Operator.Builder,
      childOp: Operator*): Option[Operator] =
    doConvert(join, builder, childOp: _*)

  override def createExec(nativeOp: Operator, op: HashJoin): CometNativeExec = {
    // A spilling join keeps no input order.
    val outputOrdering = if (nativeOp.getHashJoin.getSpillEnabled) Nil else op.outputOrdering
    CometHashJoinExec(
      nativeOp,
      op,
      op.output,
      outputOrdering,
      op.leftKeys,
      op.rightKeys,
      op.joinType,
      op.condition,
      op.buildSide,
      op.left,
      op.right,
      SerializedPlan(None))
  }
}

case class CometHashJoinExec(
    override val nativeOp: Operator,
    override val originalPlan: SparkPlan,
    override val output: Seq[Attribute],
    override val outputOrdering: Seq[SortOrder],
    leftKeys: Seq[Expression],
    rightKeys: Seq[Expression],
    joinType: JoinType,
    condition: Option[Expression],
    buildSide: BuildSide,
    override val left: SparkPlan,
    override val right: SparkPlan,
    override val serializedPlanOpt: SerializedPlan)
    extends CometBinaryExec
    with CometDelegatesJoinChildDistribution {

  override def outputPartitioning: Partitioning = joinType match {
    case _: InnerLike =>
      PartitioningCollection(Seq(left.outputPartitioning, right.outputPartitioning))
    case LeftOuter => left.outputPartitioning
    case RightOuter => right.outputPartitioning
    case FullOuter => UnknownPartitioning(left.outputPartitioning.numPartitions)
    case LeftExistence(_) => left.outputPartitioning
    case x =>
      throw new IllegalArgumentException(s"ShuffledJoin should not take $x as the JoinType")
  }

  override def withNewChildrenInternal(newLeft: SparkPlan, newRight: SparkPlan): SparkPlan =
    this.copy(left = newLeft, right = newRight)

  override def producedAttributes: AttributeSet = joinType match {
    case ExistenceJoin(exists) => AttributeSet(exists)
    case _ => AttributeSet.empty
  }

  override def stringArgs: Iterator[Any] =
    Iterator(leftKeys, rightKeys, joinType, buildSide, condition, left, right)

  override def equals(obj: Any): Boolean = {
    obj match {
      case other: CometHashJoinExec =>
        this.output == other.output &&
        this.leftKeys == other.leftKeys &&
        this.rightKeys == other.rightKeys &&
        this.joinType == other.joinType &&
        this.condition == other.condition &&
        this.buildSide == other.buildSide &&
        this.left == other.left &&
        this.right == other.right &&
        this.spillEnabled == other.spillEnabled &&
        this.outputOrdering == other.outputOrdering &&
        this.serializedPlanOpt == other.serializedPlanOpt
      case _ =>
        false
    }
  }

  override def hashCode(): Int =
    Objects.hashCode(
      output,
      leftKeys,
      rightKeys,
      joinType,
      condition,
      buildSide,
      left,
      right,
      Boolean.box(spillEnabled))

  private def spillEnabled: Boolean = nativeOp.getHashJoin.getSpillEnabled

  override lazy val metrics: Map[String, SQLMetric] = {
    val hashJoin = nativeOp.getHashJoin
    val joinMetrics = CometMetricNode.joinMetrics(sparkContext)
    val filterMetrics = if (hashJoin.getDynamicFilterEnabled) {
      CometMetricNode.joinDynamicFilterMetrics(sparkContext)
    } else {
      Map.empty[String, SQLMetric]
    }
    val spillMetrics = if (hashJoin.getSpillEnabled) {
      CometMetricNode.hashJoinSpillMetrics(sparkContext)
    } else {
      Map.empty[String, SQLMetric]
    }
    joinMetrics ++ filterMetrics ++ spillMetrics
  }
}

case class CometBroadcastHashJoinExec(
    override val nativeOp: Operator,
    override val originalPlan: SparkPlan,
    override val output: Seq[Attribute],
    override val outputOrdering: Seq[SortOrder],
    leftKeys: Seq[Expression],
    rightKeys: Seq[Expression],
    joinType: JoinType,
    condition: Option[Expression],
    buildSide: BuildSide,
    isNullAwareAntiJoin: Boolean,
    override val left: SparkPlan,
    override val right: SparkPlan,
    override val serializedPlanOpt: SerializedPlan)
    extends CometBinaryExec {

  // The following logic of `outputPartitioning` is copied from Spark `BroadcastHashJoinExec`.
  protected lazy val streamedPlan: SparkPlan = buildSide match {
    case BuildLeft => right
    case BuildRight => left
  }

  override lazy val outputPartitioning: Partitioning = {
    joinType match {
      case _: InnerLike if conf.broadcastHashJoinOutputPartitioningExpandLimit > 0 =>
        streamedPlan.outputPartitioning match {
          case h: HashPartitioning => expandOutputPartitioning(h)
          case h: Expression if h.getClass.getName.contains("CoalescedHashPartitioning") =>
            expandOutputPartitioning(h)
          case c: PartitioningCollection => expandOutputPartitioning(c)
          case other => other
        }
      case _ => streamedPlan.outputPartitioning
    }
  }

  protected lazy val (buildKeys, streamedKeys) = {
    require(
      leftKeys.length == rightKeys.length &&
        leftKeys
          .map(_.dataType)
          .zip(rightKeys.map(_.dataType))
          .forall(types => types._1.sameType(types._2)),
      "Join keys from two sides should have same length and types")
    buildSide match {
      case BuildLeft => (leftKeys, rightKeys)
      case BuildRight => (rightKeys, leftKeys)
    }
  }

  // An one-to-many mapping from a streamed key to build keys.
  private lazy val streamedKeyToBuildKeyMapping = {
    val mapping = mutable.Map.empty[Expression, Seq[Expression]]
    streamedKeys.zip(buildKeys).foreach { case (streamedKey, buildKey) =>
      val key = streamedKey.canonicalized
      mapping.get(key) match {
        case Some(v) => mapping.put(key, v :+ buildKey)
        case None => mapping.put(key, Seq(buildKey))
      }
    }
    mapping.toMap
  }

  // Expands the given partitioning collection recursively.
  private def expandOutputPartitioning(
      partitioning: PartitioningCollection): PartitioningCollection = {
    PartitioningCollection(partitioning.partitionings.flatMap {
      case h: HashPartitioning => expandOutputPartitioning(h).partitionings
      case h: Expression if h.getClass.getName.contains("CoalescedHashPartitioning") =>
        expandOutputPartitioning(h).partitionings
      case c: PartitioningCollection => Seq(expandOutputPartitioning(c))
      case other => Seq(other)
    })
  }

  // Expands the given hash partitioning by substituting streamed keys with build keys.
  // For example, if the expressions for the given partitioning are Seq("a", "b", "c")
  // where the streamed keys are Seq("b", "c") and the build keys are Seq("x", "y"),
  // the expanded partitioning will have the following expressions:
  // Seq("a", "b", "c"), Seq("a", "b", "y"), Seq("a", "x", "c"), Seq("a", "x", "y").
  // The expanded expressions are returned as PartitioningCollection.
  private def expandOutputPartitioning(
      partitioning: Partitioning with Expression): PartitioningCollection = {
    val maxNumCombinations = conf.broadcastHashJoinOutputPartitioningExpandLimit
    var currentNumCombinations = 0

    def generateExprCombinations(
        current: Seq[Expression],
        accumulated: Seq[Expression]): Seq[Seq[Expression]] = {
      if (currentNumCombinations >= maxNumCombinations) {
        Nil
      } else if (current.isEmpty) {
        currentNumCombinations += 1
        Seq(accumulated)
      } else {
        val buildKeysOpt = streamedKeyToBuildKeyMapping.get(current.head.canonicalized)
        generateExprCombinations(current.tail, accumulated :+ current.head) ++
          buildKeysOpt
            .map(_.flatMap(b => generateExprCombinations(current.tail, accumulated :+ b)))
            .getOrElse(Nil)
      }
    }

    val hashPartitioningLikeExpressions =
      partitioning match {
        case p: HashPartitioningLike => p.expressions
        case _ => Seq()
      }
    PartitioningCollection(
      generateExprCombinations(hashPartitioningLikeExpressions, Nil)
        .map(exprs => partitioning.withNewChildren(exprs).asInstanceOf[Partitioning]))
  }

  override def withNewChildrenInternal(newLeft: SparkPlan, newRight: SparkPlan): SparkPlan =
    this.copy(left = newLeft, right = newRight)

  override def producedAttributes: AttributeSet = joinType match {
    case ExistenceJoin(exists) => AttributeSet(exists)
    case _ => AttributeSet.empty
  }

  override def stringArgs: Iterator[Any] =
    Iterator(leftKeys, rightKeys, joinType, condition, buildSide, left, right)

  override def equals(obj: Any): Boolean = {
    obj match {
      case other: CometBroadcastHashJoinExec =>
        this.output == other.output &&
        this.leftKeys == other.leftKeys &&
        this.rightKeys == other.rightKeys &&
        this.joinType == other.joinType &&
        this.condition == other.condition &&
        this.buildSide == other.buildSide &&
        this.isNullAwareAntiJoin == other.isNullAwareAntiJoin &&
        this.left == other.left &&
        this.right == other.right &&
        this.serializedPlanOpt == other.serializedPlanOpt
      case _ =>
        false
    }
  }

  override def hashCode(): Int =
    Objects.hashCode(
      output,
      leftKeys,
      rightKeys,
      joinType,
      condition,
      buildSide,
      isNullAwareAntiJoin: java.lang.Boolean,
      left,
      right)

  override lazy val metrics: Map[String, SQLMetric] = {
    val joinMetrics = CometMetricNode.joinMetrics(sparkContext)
    if (nativeOp.getHashJoin.getDynamicFilterEnabled) {
      joinMetrics ++ CometMetricNode.joinDynamicFilterMetrics(sparkContext)
    } else {
      joinMetrics
    }
  }
}

object CometSortMergeJoinExec extends CometOperatorSerde[SortMergeJoinExec] {
  override def enabledConfig: Option[ConfigEntry[Boolean]] = Some(
    CometConf.COMET_EXEC_SORT_MERGE_JOIN_ENABLED)

  // Scope reduction to Comet shuffle inputs covered by the performance and memory controls.
  @tailrec
  private def readsCometShuffle(plan: SparkPlan): Boolean = plan match {
    case _: CometShuffleExchangeExec => true
    case stage: ShuffleQueryStageExec => stage.shuffle.isInstanceOf[CometShuffleExchangeExec]
    case read: AQEShuffleReadExec => readsCometShuffle(read.child)
    case ReusedExchangeExec(_, child) => readsCometShuffle(child)
    case sink: CometSinkPlaceHolder => readsCometShuffle(sink.child)
    case _ => false
  }

  // A sort on one integer column uses DataFusion's primitive merge cursor.
  private def canReduceRightKey(join: SortMergeJoinExec): Boolean =
    (join.right, join.rightKeys) match {
      case (sort: CometSortExec, Seq(key))
          if key.dataType.isInstanceOf[IntegralType] && readsCometShuffle(sort.child) =>
        key match {
          case a: Attribute => sort.output.size == 1 && a.semanticEquals(sort.output.head)
          // These operands have the key's type and are safe to evaluate before reduction.
          case Coalesce(values) =>
            values.forall {
              case _: Attribute | _: Literal => true
              case _ => false
            }
          case _ => false
        }
      case _ => false
    }

  override def convert(
      join: SortMergeJoinExec,
      builder: Operator.Builder,
      childOp: OperatorOuterClass.Operator*): Option[OperatorOuterClass.Operator] = {
    // `requiredOrders` and `getKeyOrdering` are copied from Spark's SortMergeJoinExec.
    def requiredOrders(keys: Seq[Expression]): Seq[SortOrder] = {
      keys.map(SortOrder(_, Ascending))
    }

    def getKeyOrdering(
        keys: Seq[Expression],
        childOutputOrdering: Seq[SortOrder]): Seq[SortOrder] = {
      val requiredOrdering = requiredOrders(keys)
      if (SortOrder.orderingSatisfies(childOutputOrdering, requiredOrdering)) {
        keys.zip(childOutputOrdering).map { case (key, childOrder) =>
          val sameOrderExpressionsSet = ExpressionSet(childOrder.children) - key
          SortOrder(key, Ascending, sameOrderExpressionsSet.toSeq)
        }
      } else {
        requiredOrdering
      }
    }

    if (join.condition.isDefined &&
      !CometConf.COMET_EXEC_SORT_MERGE_JOIN_WITH_JOIN_FILTER_ENABLED
        .get(join.conf)) {
      withFallbackReason(
        join,
        s"${CometConf.COMET_EXEC_SORT_MERGE_JOIN_WITH_JOIN_FILTER_ENABLED.key} is not enabled")
      return None
    }

    val condition = join.condition.map { cond =>
      val condProto = exprToProto(cond, join.left.output ++ join.right.output)
      if (condProto.isEmpty) {
        return None
      }
      condProto.get
    }

    val joinType = {
      import OperatorOuterClass.JoinType
      join.joinType match {
        case Inner => JoinType.Inner
        case LeftOuter => JoinType.LeftOuter
        case RightOuter => JoinType.RightOuter
        case FullOuter => JoinType.FullOuter
        case LeftSemi => JoinType.LeftSemi
        case LeftAnti => JoinType.LeftAnti
        // Existence SMJ falls back to Spark: DF 55.1.0's BitwiseSortMergeJoin buffers output
        // before emitting, risking OOM on large equal-key groups. Tracked in
        // https://github.com/apache/datafusion-comet/issues/6514.
        case _ =>
          // Spark doesn't support other join types
          withFallbackReason(join, s"Unsupported join type ${join.joinType}")
          return None
      }
    }

    val joinKeys = join.leftKeys ++ join.rightKeys
    if (joinKeys.exists(key => isStringCollationType(key.dataType))) {
      withFallbackReason(join, "unsupported non-default collated string join keys")
      return None
    }

    // Checks if the join keys are supported by DataFusion SortMergeJoin.
    val errorMsgs = joinKeys.flatMap { key =>
      if (!supportedSortMergeJoinEqualType(key.dataType)) {
        Some(s"Unsupported join key type ${key.dataType} on key: ${key.sql}")
      } else {
        None
      }
    }

    if (errorMsgs.nonEmpty) {
      withFallbackReason(join, errorMsgs.mkString("\n"))
      return None
    }

    val leftKeys = join.leftKeys.map(exprToProto(_, join.left.output))
    val rightKeys = join.rightKeys.map(exprToProto(_, join.right.output))

    val sortOptions = getKeyOrdering(join.leftKeys, join.left.outputOrdering)
      .map(exprToProto(_, join.left.output))

    if (sortOptions.forall(_.isDefined) &&
      leftKeys.forall(_.isDefined) &&
      rightKeys.forall(_.isDefined) &&
      childOp.nonEmpty) {
      val joinBuilder = OperatorOuterClass.SortMergeJoin
        .newBuilder()
        .setJoinType(joinType)
        .setRightKeyReductionEnabled(
          CometConf.COMET_EXEC_SORT_MERGE_JOIN_RIGHT_KEY_REDUCTION_ENABLED.get(join.conf) &&
            join.joinType == LeftSemi && join.condition.isEmpty && canReduceRightKey(join))
        .addAllSortOptions(sortOptions.map(_.get).asJava)
        .addAllLeftJoinKeys(leftKeys.map(_.get).asJava)
        .addAllRightJoinKeys(rightKeys.map(_.get).asJava)
      condition.map(joinBuilder.setCondition)
      Some(builder.setSortMergeJoin(joinBuilder).build())
    } else {
      None
    }
  }

  override def createExec(nativeOp: Operator, op: SortMergeJoinExec): CometNativeExec = {
    CometSortMergeJoinExec(
      nativeOp,
      op,
      op.output,
      op.outputOrdering,
      op.leftKeys,
      op.rightKeys,
      op.joinType,
      op.condition,
      op.left,
      op.right,
      SerializedPlan(None))
  }

  /**
   * Whether the native sort-merge join is enabled for this join and takes its key types and
   * condition. Leaves out what the join's children decide, such as whether they run in Comet.
   */
  private[apache] def supportsKeysAndCondition(join: SortMergeJoinExec): Boolean =
    CometConf.COMET_EXEC_SORT_MERGE_JOIN_ENABLED.get(join.conf) &&
      (join.condition.isEmpty ||
        CometConf.COMET_EXEC_SORT_MERGE_JOIN_WITH_JOIN_FILTER_ENABLED.get(join.conf)) &&
      (join.leftKeys ++ join.rightKeys).forall(key =>
        supportedSortMergeJoinEqualType(key.dataType))

  /**
   * Returns true if given datatype is supported as a key in DataFusion sort merge join.
   */
  private[comet] def supportedSortMergeJoinEqualType(dataType: DataType): Boolean =
    dataType match {
      case st: StringType if isStringCollationType(st) => false
      case _: ByteType | _: ShortType | _: IntegerType | _: LongType | _: FloatType |
          _: DoubleType | _: StringType | _: BinaryType | _: DateType | _: DecimalType |
          _: BooleanType =>
        true
      case TimestampNTZType | _: TimestampType => true
      case _ => false
    }

}

case class CometSortMergeJoinExec(
    override val nativeOp: Operator,
    override val originalPlan: SparkPlan,
    override val output: Seq[Attribute],
    override val outputOrdering: Seq[SortOrder],
    leftKeys: Seq[Expression],
    rightKeys: Seq[Expression],
    joinType: JoinType,
    condition: Option[Expression],
    override val left: SparkPlan,
    override val right: SparkPlan,
    override val serializedPlanOpt: SerializedPlan)
    extends CometBinaryExec
    with CometDelegatesJoinChildDistribution {

  override def outputPartitioning: Partitioning = joinType match {
    case _: InnerLike =>
      PartitioningCollection(Seq(left.outputPartitioning, right.outputPartitioning))
    case LeftOuter => left.outputPartitioning
    case RightOuter => right.outputPartitioning
    case FullOuter => UnknownPartitioning(left.outputPartitioning.numPartitions)
    case LeftExistence(_) => left.outputPartitioning
    case x =>
      throw new IllegalArgumentException(s"ShuffledJoin should not take $x as the JoinType")
  }

  override def withNewChildrenInternal(newLeft: SparkPlan, newRight: SparkPlan): SparkPlan =
    this.copy(left = newLeft, right = newRight)

  override def stringArgs: Iterator[Any] =
    Iterator(leftKeys, rightKeys, joinType, condition, left, right)

  override def equals(obj: Any): Boolean = {
    obj match {
      case other: CometSortMergeJoinExec =>
        this.output == other.output &&
        this.leftKeys == other.leftKeys &&
        this.rightKeys == other.rightKeys &&
        this.joinType == other.joinType &&
        this.condition == other.condition &&
        this.left == other.left &&
        this.right == other.right &&
        this.serializedPlanOpt == other.serializedPlanOpt
      case _ =>
        false
    }
  }

  override def hashCode(): Int =
    Objects.hashCode(output, leftKeys, rightKeys, joinType, condition, left, right)

  override lazy val metrics: Map[String, SQLMetric] = {
    val joinMetrics = CometMetricNode.sortMergeJoinMetrics(sparkContext)
    if (nativeOp.getSortMergeJoin.getRightKeyReductionEnabled) {
      joinMetrics ++ CometMetricNode.rightKeyReductionMetrics(sparkContext)
    } else {
      joinMetrics
    }
  }
}

object CometScanWrapper extends CometSink[SparkPlan] {
  override def createExec(nativeOp: Operator, op: SparkPlan): CometNativeExec = {
    CometScanWrapper(nativeOp, op)
  }
}

case class CometScanWrapper(override val nativeOp: Operator, override val originalPlan: SparkPlan)
    extends CometNativeExec
    with LeafExecNode {
  override val serializedPlanOpt: SerializedPlan = SerializedPlan(None)

  override def stringArgs: Iterator[Any] = Iterator(originalPlan.output, originalPlan)
}

/**
 * A pseudo Comet physical scan node after Comet operators. This node is used to be a placeholder
 * for chaining with following Comet native operators after previous Comet operators. This node
 * will be removed after `CometExecRule`.
 *
 * This is very similar to `CometScanWrapper` above except it has child.
 */
case class CometSinkPlaceHolder(
    override val nativeOp: Operator, // Must be a Scan
    override val originalPlan: SparkPlan,
    child: SparkPlan)
    extends CometUnaryExec {
  override val serializedPlanOpt: SerializedPlan = SerializedPlan(None)

  override protected def withNewChildInternal(newChild: SparkPlan): SparkPlan = {
    this.copy(child = newChild)
  }

  override def stringArgs: Iterator[Any] = Iterator(originalPlan.output, child)
}
