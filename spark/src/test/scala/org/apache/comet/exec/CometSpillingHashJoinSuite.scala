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

package org.apache.comet.exec

import org.apache.spark.SparkException
import org.apache.spark.sql.{CometTestBase, DataFrame, Encoder, Encoders, Row}
import org.apache.spark.sql.catalyst.expressions.{Add, Alias, Ascending, AttributeReference, Cast, Descending, GreaterThanOrEqual, Literal, MonotonicallyIncreasingID, Rand, SortOrder, SparkPartitionID}
import org.apache.spark.sql.catalyst.expressions.objects.Invoke
import org.apache.spark.sql.catalyst.plans.physical.HashPartitioning
import org.apache.spark.sql.comet.{CometBroadcastHashJoinExec, CometExpandExec, CometFilterExec, CometHashJoinExec, CometProjectExec, CometTakeOrderedAndProjectExec}
import org.apache.spark.sql.execution.{ExpandExec, FilterExec, ProjectExec, SortExec, SparkPlan, TakeOrderedAndProjectExec}
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.execution.joins.ShuffledHashJoinExec
import org.apache.spark.sql.expressions.{Aggregator, Window}
import org.apache.spark.sql.functions.{col, desc, first, last, max, min, monotonically_increasing_id, rand, row_number, spark_partition_id, sum, udaf}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{IntegerType, LongType, StringType}

import org.apache.comet.CometConf
import org.apache.comet.rules.CometExecRule

/** The native shuffled hash join that spills its build side when it does not fit in memory. */
class CometSpillingHashJoinSuite extends CometTestBase {

  // Plan shuffled hash joins where the hints ask for them, and never broadcast.
  private val shuffledHashJoins = Seq(
    SQLConf.PREFER_SORTMERGEJOIN.key -> "false",
    SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
    SQLConf.ADAPTIVE_AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1")

  private def hashJoins(plan: SparkPlan): Seq[CometHashJoinExec] =
    collect(plan) { case join: CometHashJoinExec => join }

  private def spillEnabled(plan: SparkPlan): Seq[Boolean] =
    collect(plan) {
      case join: CometHashJoinExec => join.nativeOp.getHashJoin.getSpillEnabled
      case join: CometBroadcastHashJoinExec => join.nativeOp.getHashJoin.getSpillEnabled
    }

  private def spillEnabled(df: DataFrame): Seq[Boolean] =
    spillEnabled(df.queryExecution.executedPlan)

  /** A metric of the hash joins in `plan`, which must have run. */
  private def metric(plan: SparkPlan, name: String): Long =
    hashJoins(plan).map(_.metrics(name).value).sum

  /** Builds of 200,000 rows and probes of 300,000, with null keys on both sides. */
  private def withJoinTables(f: => Unit): Unit = {
    withParquetTable(
      (0 until 200000).map(i =>
        (if (i % 97 == 0) None else Some(i % 50000), i, s"build-payload-$i")),
      "build") {
      withParquetTable(
        (0 until 300000).map(i => (if (i % 89 == 0) None else Some(i % 90000), i)),
        "probe") {
        f
      }
    }
  }

  test("a shuffled hash join spills instead of failing when its build side does not fit") {
    withJoinTables {
      val query = "SELECT /*+ SHUFFLE_HASH(build) */ probe._1, probe._2, build._2, build._3 " +
        "FROM probe JOIN build ON probe._1 = build._1"
      // About 1 MB of native memory per task, far less than a task's build side.
      val smallPool = CometConf.COMET_OFFHEAP_MEMORY_POOL_FRACTION.key -> (1.0 / 2048).toString
      withSQLConf(shuffledHashJoins :+ smallPool: _*) {
        withSQLConf(CometConf.COMET_EXEC_HASH_JOIN_SPILL_ENABLED.key -> "false") {
          val error = intercept[SparkException](sql(query).collect())
          assert(
            causeChain(error).exists(e =>
              Option(e.getMessage).exists(_.contains("Additional allocation failed for"))),
            error)
        }
        val (_, comet) = checkSparkAnswerAndOperator(sql(query))
        assert(metric(comet, "spilled_buckets") > 0)
        assert(metric(comet, "spilled_bytes") > 0)
        assert(metric(comet, "budget_overflow_bytes") == 0)
      }
    }
  }

  test("a shuffled hash join whose build side fits does not spill") {
    withJoinTables {
      withSQLConf(shuffledHashJoins: _*) {
        val df = sql(
          "SELECT /*+ SHUFFLE_HASH(build) */ * FROM probe LEFT JOIN build " +
            "ON probe._1 = build._1")
        val (_, comet) = checkSparkAnswerAndOperator(df)
        assert(hashJoins(comet).nonEmpty)
        assert(metric(comet, "spilled_buckets") == 0)
      }
    }
  }

  test("every join type matches Spark when the build side spills") {
    withJoinTables {
      // Each join builds on a side that Spark 3.4 can build a shuffled hash join on.
      val joins = Seq(
        "SELECT /*+ SHUFFLE_HASH(build) */ * FROM probe JOIN build ON probe._1 = build._1",
        "SELECT /*+ SHUFFLE_HASH(build) */ * FROM probe LEFT JOIN build ON probe._1 = build._1",
        "SELECT /*+ SHUFFLE_HASH(build) */ * FROM build RIGHT JOIN probe ON probe._1 = build._1",
        "SELECT /*+ SHUFFLE_HASH(build) */ * FROM probe FULL JOIN build ON probe._1 = build._1",
        "SELECT /*+ SHUFFLE_HASH(build) */ * FROM probe LEFT SEMI JOIN build " +
          "ON probe._1 = build._1",
        "SELECT /*+ SHUFFLE_HASH(build) */ * FROM probe LEFT ANTI JOIN build " +
          "ON probe._1 = build._1")
      withSQLConf(
        shuffledHashJoins :+
          (CometConf.COMET_EXEC_HASH_JOIN_SPILL_MAX_BUILD_BUFFER_BYTES.key -> "262144"): _*) {
        for (join <- joins; condition <- Seq("", " AND build._2 % 7 < probe._2 % 5")) {
          val (_, comet) = checkSparkAnswerAndOperator(sql(join + condition))
          assert(metric(comet, "spilled_buckets") > 0, join + condition)
          assert(metric(comet, "budget_overflow_bytes") == 0, join + condition)
        }
      }
    }
  }

  test("an inner join that switches to a sort-merge join matches Spark") {
    // Each key has 20 build rows, so that every probe row matches many.
    withParquetTable((0 until 8000).map(i => (i % 400, i, s"build-payload-$i")), "build") {
      withParquetTable((0 until 12000).map(i => (i % 500, i)), "probe") {
        // The first builds on the right side, which the native plan swaps, and the second on the
        // left.
        val queries = Seq(
          "SELECT /*+ SHUFFLE_HASH(build) */ probe._2, build._2, build._3 FROM probe JOIN build " +
            "ON probe._1 = build._1 AND build._2 % 7 < probe._2 % 5",
          "SELECT /*+ SHUFFLE_HASH(build) */ build._3, probe._2 FROM build JOIN probe " +
            "ON probe._1 = build._1")
        val always = CometConf.COMET_EXEC_HASH_JOIN_SPILL_SORT_MERGE_FALLBACK_ALWAYS.key -> "true"
        for (maxBuildBufferBytes <- Seq("0", "65536"); query <- queries) {
          withSQLConf(
            shuffledHashJoins ++ Seq(
              always,
              CometConf.COMET_EXEC_HASH_JOIN_SPILL_MAX_BUILD_BUFFER_BYTES.key ->
                maxBuildBufferBytes): _*) {
            val (_, comet) = checkSparkAnswerAndOperator(sql(query))
            assert(metric(comet, "sort_merge_joins") > 0, query)
            assert(metric(comet, "budget_overflow_bytes") == 0, query)
          }
        }
        withSQLConf(shuffledHashJoins ++ Seq(
          always,
          CometConf.COMET_EXEC_HASH_JOIN_SPILL_SORT_MERGE_FALLBACK_ENABLED.key -> "false"): _*) {
          val (_, comet) = checkSparkAnswerAndOperator(sql(queries.head))
          assert(metric(comet, "sort_merge_joins") == 0)
        }
      }
    }
  }

  test("an existence join matches Spark when the build side spills") {
    withJoinTables {
      withSQLConf(
        shuffledHashJoins ++ Seq(
          "spark.sql.join.forceApplyShuffledHashJoin" -> "true",
          CometConf.COMET_EXEC_HASH_JOIN_SPILL_MAX_BUILD_BUFFER_BYTES.key -> "262144"): _*) {
        val df =
          sql("SELECT * FROM probe WHERE probe._1 IN (SELECT _1 FROM build) OR probe._2 % 10 = 3")
        checkSparkAnswerAndOperator(df)
      }
    }
  }

  test("only shuffled hash joins whose output order nothing relies on spill") {
    withParquetTable((0 until 1000).map(i => (i % 100, i)), "a") {
      withParquetTable((0 until 1000).map(i => (i % 100, i)), "b") {
        withParquetTable((0 until 1000).map(i => (i % 100, i)), "c") {
          withSQLConf(
            shuffledHashJoins :+ (SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false"): _*) {
            val shuffled = "SELECT /*+ SHUFFLE_HASH(b) */ * FROM a JOIN b ON a._1 = b._1"
            val df = sql(shuffled)
            df.collect()
            assert(spillEnabled(df) == Seq(true))

            withSQLConf(CometConf.COMET_EXEC_HASH_JOIN_SPILL_ENABLED.key -> "false") {
              val disabled = sql(shuffled)
              disabled.collect()
              assert(spillEnabled(disabled) == Seq(false))
            }

            withSQLConf(CometConf.COMET_EXEC_JOIN_DYNAMIC_FILTER_ENABLED.key -> "true") {
              val filtered = sql(shuffled)
              filtered.collect()
              assert(spillEnabled(filtered) == Seq(false))
            }

            val broadcast = sql("SELECT /*+ BROADCAST(b) */ * FROM a JOIN b ON a._1 = b._1")
            broadcast.collect()
            assert(spillEnabled(broadcast) == Seq(false))

            // The sort-merge join below needs no exchange above it, so the hash join probes its
            // sorted output and Spark reports that order for the hash join too. The query's
            // output keeps that order.
            val ordered = sql(
              "SELECT /*+ MERGE(a, b), SHUFFLE_HASH(c) */ * FROM a JOIN b ON a._1 = b._1 " +
                "JOIN c ON a._1 = c._1")
            checkSparkAnswerAndOperator(ordered)
            assert(spillEnabled(ordered) == Seq(false))

            // The same hash join under an aggregate: Spark reports the order, but the aggregate
            // does not use it, so the join spills.
            withSQLConf(
              CometConf.COMET_EXEC_HASH_JOIN_SPILL_MAX_BUILD_BUFFER_BYTES.key -> "1024") {
              val aggregated = sql(
                "SELECT /*+ MERGE(a, b), SHUFFLE_HASH(c) */ a._1, count(*), sum(c._2) FROM a " +
                  "JOIN b ON a._1 = b._1 JOIN c ON a._1 = c._1 GROUP BY a._1")
              val (_, comet) = checkSparkAnswerAndOperator(aggregated)
              assert(spillEnabled(aggregated) == Seq(true))
              val joins = collect(comet) { case join: CometHashJoinExec => join }
              assert(joins.forall(_.outputOrdering.isEmpty))
              assert(metric(comet, "spilled_buckets") > 0)

              // A sort on the join's order is redundant, so Spark drops it, and the operators
              // above report no order but still read their input in the order the sort promised.
              // The join must not spill, or rows of spilled buckets would come after the others.
              // With two partitions each holds keys of several buckets.
              withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "2") {
                import testImplicits._
                val joined = sql("SELECT /*+ MERGE(a, b), SHUFFLE_HASH(c) */ a._1 FROM a " +
                  "JOIN b ON a._1 = b._1 JOIN c ON a._1 = c._1").sortWithinPartitions("_1")
                val inOrder = joined
                  .as[Int]
                  .mapPartitions { keys =>
                    val all = keys.toVector
                    Iterator(all == all.sorted)
                  }
                assert(inOrder.collect().forall(identity))
                assert(spillEnabled(inOrder.toDF()) == Seq(false))
                val limited = joined.limit(100)
                val rows = limited.collect().map(_.getInt(0)).toSeq
                assert(rows == rows.sorted)
                assert(spillEnabled(limited) == Seq(false))

                // An exchange or an aggregate above `mapPartitions` does not stop it reading the
                // order below it.
                val repartitioned = inOrder.repartition(3)
                assert(repartitioned.collect().forall(identity))
                assert(spillEnabled(repartitioned.toDF()) == Seq(false))
                val grouped = inOrder.toDF("ok").groupBy("ok").count()
                assert(grouped.collect().forall(_.getBoolean(0)))
                assert(spillEnabled(grouped) == Seq(false))
              }

              // With one partition no exchange separates the aggregate from the join, and
              // `first` and `last` read the order the dropped sort promised.
              withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
                val firstLast = sql("SELECT /*+ MERGE(a, b), SHUFFLE_HASH(c) */ a._1 FROM a " +
                  "JOIN b ON a._1 = b._1 JOIN c ON a._1 = c._1")
                  .sortWithinPartitions("_1")
                  .agg(first("_1"), last("_1"), min("_1"), max("_1"))
                val row = firstLast.collect().head
                assert(row.get(0) == row.get(2) && row.get(1) == row.get(3))
                assert(spillEnabled(firstLast) == Seq(false))

                // A user-defined aggregate is taken to read the order too.
                val sorted = sql("SELECT /*+ MERGE(a, b), SHUFFLE_HASH(c) */ a._1 FROM a " +
                  "JOIN b ON a._1 = b._1 JOIN c ON a._1 = c._1")
                  .sortWithinPartitions("_1")
                  .agg(udaf(ArrivesSorted, Encoders.scalaInt)(col("_1")))
                assert(sorted.collect().head.getBoolean(0))
                assert(spillEnabled(sorted) == Seq(false))
              }
            }
          }
        }
      }
    }
  }

  test("a join that spills is not equal to the same join that keeps its order") {
    withSQLConf(shuffledHashJoins: _*) {
      withParquetTable((0 until 100).map(i => (i, i)), "a") {
        withParquetTable((0 until 100).map(i => (i, i)), "b") {
          withParquetTable((0 until 100).map(i => (i, i)), "c") {
            val df = sql(
              "SELECT /*+ MERGE(a, b), SHUFFLE_HASH(c) */ * FROM a JOIN b ON a._1 = b._1 " +
                "JOIN c ON a._1 = c._1")
            df.collect()
            val ordinary = hashJoins(df.queryExecution.executedPlan).head
            assert(ordinary.outputOrdering.nonEmpty)
            val hashJoin = ordinary.nativeOp.getHashJoin.toBuilder.setSpillEnabled(true)
            val spillable = ordinary.copy(
              nativeOp = ordinary.nativeOp.toBuilder.setHashJoin(hashJoin).build(),
              outputOrdering = Nil)
            assert(spillable != ordinary)
            assert(!spillable.fastEquals(ordinary))
            val parent = ProjectExec(ordinary.output, ordinary)
            val replaced = parent.withNewChildren(Seq(spillable))
            assert(replaced.children.head eq spillable)
          }
        }
      }
    }
  }

  test("a spilled hash join can replay computed keys wider than its input rows") {
    withParquetTable((0 until 16384).map(i => Tuple1(f"$i%08d")), "r") {
      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.EXCHANGE_REUSE_ENABLED.key -> "false",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.SHUFFLE_PARTITIONS.key -> "1",
        CometConf.COMET_EXEC_HASH_JOIN_SPILL_ENABLED.key -> "true",
        CometConf.COMET_EXEC_JOIN_DYNAMIC_FILTER_ENABLED.key -> "false",
        // 768 KiB of the suite's 2 GiB off-heap pool.
        CometConf.COMET_OFFHEAP_MEMORY_POOL_FRACTION.key -> (768.0 / 2097152).toString) {
        val df = sql(
          "SELECT /*+ SHUFFLE_HASH(b) */ b._1, p._1 FROM r p JOIN r b " +
            "ON repeat(p._1, 128) = repeat(b._1, 128)")
        val (_, plan) = checkSparkAnswerAndOperator(df)
        assert(metric(plan, "spilled_buckets") > 0)
      }
    }
  }

  test("a join feeding a nondeterministic expression does not spill") {
    import testImplicits._
    // Compare each partition's rows in arrival order against Spark with Comet disabled.
    def checkPartitionsMatchSpark(df: => DataFrame): SparkPlan = {
      var expected: Seq[Seq[Row]] = Seq.empty
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        expected = df.rdd.glom().collect().map(_.toSeq).toSeq
      }
      val cometDf = df
      val actual = cometDf.rdd.glom().collect().map(_.toSeq).toSeq
      assert(actual == expected)
      cometDf.queryExecution.executedPlan
    }

    withParquetTable((0 until 4000).map(i => (i % 50, i)), "probe_nd") {
      withParquetTable((0 until 50 by 2).map(i => (i, i * 1000)), "build_nd") {
        withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
          SQLConf.SHUFFLE_PARTITIONS.key -> "2",
          CometConf.COMET_FORCE_SHJ.key -> "true",
          CometConf.COMET_FORCE_SHJ_MAX_BUILD_SIZE.key -> "-1",
          CometConf.COMET_EXEC_HASH_JOIN_SPILL_ENABLED.key -> "true",
          CometConf.COMET_EXEC_HASH_JOIN_SPILL_MAX_BUILD_BUFFER_BYTES.key -> "1") {
          def sortedProbe(): DataFrame =
            spark
              .table("probe_nd")
              .toDF("k", "v")
              .withColumn("w", row_number().over(Window.partitionBy("k").orderBy("v")))
              .filter($"w" > 0)

          def joined(): DataFrame =
            sortedProbe().join(spark.table("build_nd").toDF("k", "rv"), Seq("k"))

          val byId = checkPartitionsMatchSpark(
            joined()
              .select($"k", $"v", $"rv", $"w", monotonically_increasing_id().as("id"))
              .sortWithinPartitions("id"))
          assert(spillEnabled(byId) == Seq(false))

          val (_, filterAggPlan) =
            checkSparkAnswer(joined().filter(rand(7L) < 0.5).agg(sum("v")))
          assert(spillEnabled(filterAggPlan) == Seq(false))

          val (_, detPlan) = checkSparkAnswer(
            joined()
              .select($"k", ($"v" + $"rv").as("v1"))
              .rollup($"k")
              .agg(sum("v1")))
          assert(detPlan.exists {
            case e: CometExpandExec =>
              e.child match {
                case p: CometProjectExec => p.child.isInstanceOf[CometHashJoinExec]
                case _ => false
              }
            case _ => false
          })
          assert(spillEnabled(detPlan) == Seq(true))
          assert(metric(detPlan, "spilled_buckets") > 0)

          def partIdQuery(): DataFrame =
            joined()
              .withColumn("pid", spark_partition_id() + 1)
              .sortWithinPartitions(desc("v"))
          checkPartitionsMatchSpark(partIdQuery())
          val (_, partIdPlan) = checkSparkAnswer(partIdQuery())
          assert(spillEnabled(partIdPlan) == Seq(true))
          assert(metric(partIdPlan, "spilled_buckets") > 0)

          def topKQuery(): DataFrame =
            joined()
              .orderBy(desc("v"))
              .withColumn("id", monotonically_increasing_id())
              .limit(10)
          checkPartitionsMatchSpark(topKQuery())
          val (_, topKPlan) = checkSparkAnswer(topKQuery())
          assert(topKPlan.exists {
            case _: CometTakeOrderedAndProjectExec | _: TakeOrderedAndProjectExec => true
            case _ => false
          })
          assert(spillEnabled(topKPlan) == Seq(true))
          assert(metric(topKPlan, "spilled_buckets") > 0)
        }
      }
    }
  }

  test(
    "order-dependent nondeterministic expressions, spark_partition_id, and top-k spill rules") {
    withParquetTable((0 until 100).map(i => (i % 20, i)), "a") {
      withParquetTable((0 until 100).map(i => (i % 20, i)), "b") {
        withParquetTable((0 until 100).map(i => (i % 20, i)), "c") {
          withSQLConf(
            shuffledHashJoins ++ Seq(
              SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
              CometConf.COMET_EXEC_HASH_JOIN_SPILL_ENABLED.key -> "true"): _*) {
            val df = sql(
              "SELECT /*+ MERGE(a, b), SHUFFLE_HASH(c) */ * FROM a JOIN b ON a._1 = b._1 " +
                "JOIN c ON a._1 = c._1")
            val orderedJoin = hashJoins(df.queryExecution.executedPlan).head.originalPlan
              .asInstanceOf[ShuffledHashJoinExec]
            assert(orderedJoin.outputOrdering.nonEmpty)

            val detFilterPlan = CometExecRule(spark).apply(
              SortExec(
                Seq(SortOrder(orderedJoin.output.head, Ascending)),
                global = false,
                FilterExec(GreaterThanOrEqual(orderedJoin.output.head, Literal(0)), orderedJoin)))
            assert(detFilterPlan.exists {
              case f: CometFilterExec => f.child.isInstanceOf[CometHashJoinExec]
              case _ => false
            })
            assert(spillEnabled(detFilterPlan) == Seq(true))

            val idAttr = AttributeReference("id", LongType, nullable = false)()
            val nondetExpandPlan = CometExecRule(spark).apply(SortExec(
              Seq(SortOrder(idAttr, Ascending)),
              global = false,
              ExpandExec(
                Seq(Seq(orderedJoin.output.head, MonotonicallyIncreasingID())),
                Seq(orderedJoin.output.head, idAttr),
                orderedJoin)))
            assert(spillEnabled(nondetExpandPlan) == Seq(false))

            // Expression tree walk catches nondeterministic children when top-level
            // `deterministic` is true (Invoke checks arguments, not targetObject).
            val invokeExpr = Invoke(Rand(7L), "toString", StringType)
            assert(invokeExpr.deterministic)
            val invokeAlias = Alias(invokeExpr, "r")()
            val invokePlan = CometExecRule(spark).apply(
              SortExec(
                Seq(SortOrder(invokeAlias.toAttribute, Ascending)),
                global = false,
                ProjectExec(Seq(orderedJoin.output.head, invokeAlias), orderedJoin)))
            assert(spillEnabled(invokePlan) == Seq(false))

            // SparkPartitionID passes order reliance through rather than ending it, so at the
            // root of a plan it still disables spilling.
            val partIdAlias = Alias(SparkPartitionID(), "pid")()
            val partIdRootPlan = CometExecRule(spark).apply(
              ProjectExec(Seq(orderedJoin.output.head, partIdAlias), orderedJoin))
            assert(spillEnabled(partIdRootPlan) == Seq(false))

            val mixedAlias =
              Alias(Add(SparkPartitionID(), Cast(Rand(7L), IntegerType)), "mixed")()
            val mixedPartIdPlan = CometExecRule(spark).apply(
              SortExec(
                Seq(SortOrder(mixedAlias.toAttribute, Ascending)),
                global = false,
                ProjectExec(Seq(orderedJoin.output.head, mixedAlias), orderedJoin)))
            assert(spillEnabled(mixedPartIdPlan) == Seq(false))

            val detInvokePartIdAlias =
              Alias(Invoke(SparkPartitionID(), "toString", StringType), "s")()
            val detInvokePartIdPlan = CometExecRule(spark).apply(
              SortExec(
                Seq(SortOrder(detInvokePartIdAlias.toAttribute, Ascending)),
                global = false,
                ProjectExec(Seq(orderedJoin.output.head, detInvokePartIdAlias), orderedJoin)))
            assert(spillEnabled(detInvokePartIdPlan) == Seq(true))

            val nondetInvokePartIdAlias = Alias(
              Invoke(SparkPartitionID(), "toString", StringType, isDeterministic = false),
              "ns")()
            val nondetInvokePartIdPlan = CometExecRule(spark).apply(SortExec(
              Seq(SortOrder(nondetInvokePartIdAlias.toAttribute, Ascending)),
              global = false,
              ProjectExec(Seq(orderedJoin.output.head, nondetInvokePartIdAlias), orderedJoin)))
            assert(spillEnabled(nondetInvokePartIdPlan) == Seq(false))

            // Spark's PullOutNondeterministic moves rand() into a Project in SQL queries, so
            // construct plans with a nondeterministic expression directly on an order-ending
            // operator (SortExec or ShuffleExchangeExec) to pin its precedence.
            val nondetSortPlan = CometExecRule(spark).apply(
              SortExec(Seq(SortOrder(Rand(1L), Ascending)), global = false, orderedJoin))
            assert(spillEnabled(nondetSortPlan) == Seq(false))

            val emptySortPlan =
              CometExecRule(spark).apply(SortExec(Nil, global = false, orderedJoin))
            assert(spillEnabled(emptySortPlan) == Seq(false))

            val detExchangePlan = CometExecRule(spark).apply(
              ShuffleExchangeExec(HashPartitioning(Seq(orderedJoin.output.head), 2), orderedJoin))
            assert(spillEnabled(detExchangePlan) == Seq(true))

            val nondetExchangePlan = CometExecRule(spark).apply(
              ShuffleExchangeExec(HashPartitioning(Seq(Rand(1L)), 2), orderedJoin))
            assert(spillEnabled(nondetExchangePlan) == Seq(false))

            val nondetProjList =
              Seq(orderedJoin.output.head, Alias(MonotonicallyIncreasingID(), "id")())
            val unsatisfiedOrder = Seq(SortOrder(orderedJoin.output.head, Descending))
            val topKBase =
              TakeOrderedAndProjectExec(10, unsatisfiedOrder, nondetProjList, orderedJoin)
            assert(spillEnabled(CometExecRule(spark).apply(topKBase)) == Seq(true))

            val cometTopKAllowed = CometTakeOrderedAndProjectExec(
              topKBase,
              topKBase.output,
              10,
              0,
              unsatisfiedOrder,
              nondetProjList,
              orderedJoin)
            assert(spillEnabled(CometExecRule(spark).apply(cometTopKAllowed)) == Seq(true))

            val topKSatisfied = TakeOrderedAndProjectExec(
              10,
              orderedJoin.outputOrdering,
              orderedJoin.output,
              orderedJoin)
            assert(spillEnabled(CometExecRule(spark).apply(topKSatisfied)) == Seq(false))

            val topKEmptySort =
              TakeOrderedAndProjectExec(10, Nil, orderedJoin.output, orderedJoin)
            assert(spillEnabled(CometExecRule(spark).apply(topKEmptySort)) == Seq(false))

            val topKNondetSort = TakeOrderedAndProjectExec(
              10,
              Seq(SortOrder(Rand(1L), Ascending)),
              orderedJoin.output,
              orderedJoin)
            assert(spillEnabled(CometExecRule(spark).apply(topKNondetSort)) == Seq(false))
          }
        }
      }
    }
  }
}

/** Whether its input arrives in ascending order, as seen by one partition's aggregate. */
private object ArrivesSorted extends Aggregator[Int, (Int, Boolean), Boolean] {
  override def zero: (Int, Boolean) = (Int.MinValue, true)
  override def reduce(b: (Int, Boolean), k: Int): (Int, Boolean) = (k, b._2 && b._1 <= k)
  override def merge(a: (Int, Boolean), b: (Int, Boolean)): (Int, Boolean) =
    (math.max(a._1, b._1), a._2 && b._2)
  override def finish(b: (Int, Boolean)): Boolean = b._2
  override def bufferEncoder: Encoder[(Int, Boolean)] =
    Encoders.tuple(Encoders.scalaInt, Encoders.scalaBoolean)
  override def outputEncoder: Encoder[Boolean] = Encoders.scalaBoolean
}
