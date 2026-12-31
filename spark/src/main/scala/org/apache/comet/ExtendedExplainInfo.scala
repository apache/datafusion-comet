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

package org.apache.comet

import java.util.{Collections, IdentityHashMap, Locale}

import scala.collection.mutable

import org.apache.spark.sql.{DataFrame, ExtendedExplainGenerator}
import org.apache.spark.sql.catalyst.expressions.{Attribute, BoundReference, Expression, Literal, ScalaUDF}
import org.apache.spark.sql.catalyst.trees.{TreeNode, TreeNodeTag}
import org.apache.spark.sql.comet.{CometColumnarToRowExec, CometEmptyRelationExec, CometInMemoryTableScanExec, CometPlan, CometSparkToColumnarExec}
import org.apache.spark.sql.execution.{ColumnarToRowExec, InputAdapter, ReusedSubqueryExec, RowToColumnarExec, SparkPlan, WholeStageCodegenExec}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, AQEShuffleReadExec, QueryStageExec}
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.execution.exchange.{Exchange, ReusedExchangeExec}

import org.apache.comet.CometExplainInfo.getActualPlan
import org.apache.comet.annotation.Public
import org.apache.comet.objectstore.NativeConfig

@Public
class ExtendedExplainInfo extends ExtendedExplainGenerator {

  override def title: String = "Comet"

  def generateExtendedInfo(plan: SparkPlan): String = {
    CometConf.COMET_EXTENDED_EXPLAIN_FORMAT.get() match {
      case CometConf.COMET_EXTENDED_EXPLAIN_FORMAT_VERBOSE =>
        generateVerboseInfo(plan)
      case CometConf.COMET_EXTENDED_EXPLAIN_FORMAT_FALLBACK =>
        // Generates the extended info as a list of fallback reasons
        getFallbackReasons(plan).mkString("\n").trim
    }
  }

  /**
   * The `verbose` format regardless of `spark.comet.explain.format`: each node along with its
   * extended information in a tree display, followed by the coverage summary.
   */
  def generateVerboseInfo(plan: SparkPlan): String = {
    val planStats = new CometCoverageStats()
    val outString = new StringBuilder()
    generateTreeString(getActualPlan(plan), 0, Seq(), 0, outString, planStats)
    s"${outString.toString()}\n$planStats"
  }

  def getFallbackReasons(plan: SparkPlan): Seq[String] = {
    fallbackReasons(plan).toSeq.sorted
  }

  /**
   * The fallback reasons in the executed plan of `df`, as returned by `getFallbackReasons(plan)`.
   * This does not run the query. For an adaptive query that has not run yet, the executed plan is
   * the initial plan, so run the query first (for example with `collect()`) to get the reasons
   * for the final plan and its query stages.
   */
  def getFallbackReasons(df: DataFrame): Seq[String] = {
    getFallbackReasons(df.queryExecution.executedPlan)
  }

  /**
   * Whether the executed plan of `df` is fully accelerated: Comet is enabled for its session and
   * reports no fallback reasons for the plan. A plan with partial fallback, where some operators
   * run in Comet and others fall back to Spark, is not fully accelerated. Enabled means the check
   * the Comet planner rules make, so this is false when Comet disabled itself, for example
   * because Spark is not in off-heap mode or the Comet shuffle manager is not set, even if
   * `spark.comet.enabled` is true. Like `getFallbackReasons(df)`, this does not run the query.
   */
  def isFullyAccelerated(df: DataFrame): Boolean = {
    val conf = df.queryExecution.sparkSession.sessionState.conf
    CometSparkSessionExtensions.isCometLoaded(conf) && getFallbackReasons(df).isEmpty
  }

  /**
   * Names of the expressions in `plan` that Comet lowered to native DataFusion expressions,
   * sorted alphabetically. Names are the expression's `prettyName` (the UDF name for a
   * `ScalaUDF`) lowercased.
   *
   * Structural nodes - attribute references, literals, aliases, bound references - are not
   * reported: they carry no computation and would swamp the interesting names.
   */
  def getNativeExpressions(plan: SparkPlan): Seq[String] = {
    exprCoverage(plan, CometExplainInfo.NATIVE_EXPRS)
  }

  /**
   * Names of the expressions in `plan` that Comet kept inside the native pipeline by routing them
   * through the JVM codegen dispatcher (Spark's own `doGenCode` compiled into a batch kernel)
   * rather than lowering them to a native DataFusion expression, sorted alphabetically. See
   * [[getNativeExpressions]] for how names are derived.
   */
  def getCodegenDispatchExpressions(plan: SparkPlan): Seq[String] = {
    exprCoverage(plan, CometExplainInfo.CODEGEN_DISPATCH_EXPRS)
  }

  private def exprCoverage(plan: SparkPlan, tag: TreeNodeTag[Set[String]]): Seq[String] = {
    CometExplainInfo.collectTagValues(sortup(plan).toSeq, tag).toSeq.sorted
  }

  private[comet] def fallbackReasons(node: TreeNode[_]): Set[String] = {
    var info = mutable.Seq[String]()
    val sorted = sortup(node)
    sorted.foreach { p =>
      val all: Set[String] =
        getActualPlan(p)
          .getTagValue(CometExplainInfo.FALLBACK_REASONS)
          .getOrElse(Set.empty[String])
      for (s <- all) {
        info = info :+ s
      }
    }
    info.toSet
  }

  private def executionInnerChildren(node: TreeNode[_]): Seq[TreeNode[_]] = node match {
    // Spark's treeString displays the eliminated plan, but it does not execute and must not
    // contribute Spark operators, fallback reasons, or expressions to Comet's reporting.
    case _: CometEmptyRelationExec => Seq.empty
    // Spark's treeString displays the cached relation and the plan that built it. That plan runs
    // when the relation is materialized, not as part of every query that reads it, so it must not
    // count toward the coverage or the fallback reasons of each of those queries.
    case _: CometInMemoryTableScanExec => Seq.empty
    case _ => node.innerChildren
  }

  // get all plan nodes, breadth first traversal, then returned the reversed list so
  // leaf nodes are first
  private def sortup(node: TreeNode[_]): mutable.Queue[TreeNode[_]] = {
    val ordered = new mutable.Queue[TreeNode[_]]()
    val traversed = mutable.Queue[TreeNode[_]](getActualPlan(node))
    while (traversed.nonEmpty) {
      val s = traversed.dequeue()
      ordered += s
      val innerChildrenLocal = executionInnerChildren(s)
      if (innerChildrenLocal.nonEmpty) {
        innerChildrenLocal.foreach {
          case c @ (_: TreeNode[_]) => traversed.enqueue(getActualPlan(c))
          case _ =>
        }
      }
      if (s.children.nonEmpty) {
        s.children.foreach {
          case c @ (_: TreeNode[_]) => traversed.enqueue(getActualPlan(c))
          case _ =>
        }
      }
    }
    ordered.reverse
  }

  // Iceberg names a table loaded by path by its location. Other names are shown as written, since
  // a V2 file scan is named by its paths, and a glob in one does not parse as a URI.
  private def displayName(node: TreeNode[_]): String = node match {
    case s: BatchScanExec if s.scan.getClass.getName.startsWith("org.apache.iceberg.") =>
      NativeConfig.redactLocations(s.nodeName)
    case _ => node.nodeName
  }

  // Simplified generateTreeString from Spark TreeNode. Appends explain info to the node if any
  def generateTreeString(
      node: TreeNode[_],
      depth: Int,
      lastChildren: Seq[Boolean],
      indent: Int,
      outString: StringBuilder,
      planStats: CometCoverageStats): Unit = {

    // `getActualPlan` unwraps a `ReusedExchangeExec` to the exchange it points at, so a reused
    // exchange is rendered in full at every reference. It runs only once, so its subtree is
    // counted at whichever reference the traversal reaches first (the original or a reuse) and
    // the other references are rendered into throwaway stats.
    val stats = node match {
      case e: Exchange if !planStats.markCounted(e) => new CometCoverageStats()
      case _ => planStats
    }

    node match {
      case _: AdaptiveSparkPlanExec | _: InputAdapter | _: QueryStageExec |
          _: WholeStageCodegenExec | _: ReusedExchangeExec | _: ReusedSubqueryExec |
          _: AQEShuffleReadExec =>
      // Ignore. These nodes wrap another plan without doing work of their own. `ReusedSubqueryExec`
      // is pure reuse bookkeeping: the subquery it points at is counted where that subquery is
      // shown, so counting the wrapper too would invent an un-accelerated Spark operator.
      case _: RowToColumnarExec | _: ColumnarToRowExec | _: CometColumnarToRowExec |
          _: CometSparkToColumnarExec =>
        stats.transitions += 1
      case _: CometPlan =>
        stats.cometOperators += 1
      case _ =>
        stats.sparkOperators += 1
    }

    stats.recordExpressions(node)

    outString.append("   " * indent)
    if (depth > 0) {
      lastChildren.init.foreach { isLast =>
        outString.append(if (isLast) "   " else ":  ")
      }
      outString.append(if (lastChildren.last) "+- " else ":- ")
    }

    // Preserve the existing fallback-segment rendering exactly (a defined tag renders
    // `[COMET: ...]`, even when the reason set is empty) and only add the new info segment, so
    // this change does not perturb plans that carry no info message.
    val fallback = node.getTagValue(CometExplainInfo.FALLBACK_REASONS)
    val info = node.getTagValue(CometExplainInfo.EXTENSION_INFO)
    val str = if (fallback.nonEmpty || info.exists(_.nonEmpty)) {
      val sb = new StringBuilder(" ").append(displayName(node))
      fallback.foreach(v => sb.append(s" [COMET: ${v.mkString(", ")}]"))
      info.filter(_.nonEmpty).foreach(v => sb.append(s" [COMET-INFO: ${v.mkString(", ")}]"))
      sb.toString()
    } else {
      displayName(node)
    }
    outString.append(str)
    outString.append("\n")

    val innerChildrenLocal = executionInnerChildren(node)
    if (innerChildrenLocal.nonEmpty) {
      innerChildrenLocal.init.foreach {
        case c @ (_: TreeNode[_]) =>
          generateTreeString(
            getActualPlan(c),
            depth + 2,
            lastChildren :+ node.children.isEmpty :+ false,
            indent,
            outString,
            stats)
        case _ =>
      }
      generateTreeString(
        getActualPlan(innerChildrenLocal.last),
        depth + 2,
        lastChildren :+ node.children.isEmpty :+ true,
        indent,
        outString,
        stats)
    }
    if (node.children.nonEmpty) {
      node.children.init.foreach {
        case c @ (_: TreeNode[_]) =>
          generateTreeString(
            getActualPlan(c),
            depth + 1,
            lastChildren :+ false,
            indent,
            outString,
            stats)
        case _ =>
      }
      node.children.last match {
        case c @ (_: TreeNode[_]) =>
          generateTreeString(
            getActualPlan(c),
            depth + 1,
            lastChildren :+ true,
            indent,
            outString,
            stats)
        case _ =>
      }
    }
  }
}

class CometCoverageStats {
  var sparkOperators: Int = 0
  var cometOperators: Int = 0
  var transitions: Int = 0

  /** Distinct names of expressions lowered to native DataFusion expressions. */
  val nativeExpressions: mutable.Set[String] = mutable.HashSet.empty

  /** Distinct names of expressions routed through the JVM codegen dispatcher. */
  val codegenDispatchExpressions: mutable.Set[String] = mutable.HashSet.empty

  /**
   * Exchanges whose subtree has been counted, compared by reference: a `ReusedExchangeExec`
   * points at the same instance as the exchange it reuses.
   */
  private val countedExchanges =
    Collections.newSetFromMap(new IdentityHashMap[Exchange, java.lang.Boolean]())

  /** Records `exchange` as counted. Returns false if it was already counted. */
  private[comet] def markCounted(exchange: Exchange): Boolean = countedExchanges.add(exchange)

  /**
   * Accumulate the expression coverage that `CometExecRule.rollUpInfoMessages` rolled up onto a
   * converted Comet plan node.
   */
  private[comet] def recordExpressions(node: TreeNode[_]): Unit = {
    node.getTagValue(CometExplainInfo.NATIVE_EXPRS).foreach(nativeExpressions ++= _)
    node
      .getTagValue(CometExplainInfo.CODEGEN_DISPATCH_EXPRS)
      .foreach(codegenDispatchExpressions ++= _)
  }

  override def toString(): String = {
    val eligible = sparkOperators + cometOperators
    val converted =
      if (eligible == 0) 0.0 else cometOperators.toDouble / eligible * 100.0
    // Deliberately no combined expression total: the counts are of distinct names, and the same
    // function can be lowered natively for one set of arguments and dispatched for another, so a
    // name can be in both. A total would not be the sum and would read as an arithmetic error.
    s"Comet accelerated $cometOperators out of $eligible " +
      s"eligible operators (${converted.toInt}%). " +
      s"Final plan contains $transitions transitions between Spark and Comet. " +
      s"Accelerated expressions: ${nativeExpressions.size} native, " +
      s"${codegenDispatchExpressions.size} codegen dispatch."
  }
}

object CometCoverageStats {

  /**
   * Compute coverage stats for a plan without generating explain string.
   */
  def forPlan(plan: SparkPlan): CometCoverageStats = {
    val stats = new CometCoverageStats()
    val explainInfo = new ExtendedExplainInfo()
    explainInfo.generateTreeString(
      CometExplainInfo.getActualPlan(plan),
      0,
      Seq(),
      0,
      new StringBuilder(),
      stats)
    stats
  }
}

object CometExplainInfo {
  val FALLBACK_REASONS = new TreeNodeTag[Set[String]]("CometFallbackReasons")

  // Planning is synchronous on the calling thread. Keep the journal scoped to a conversion,
  // rather than trusting mutable tags which Catalyst can copy onto shared expression instances.
  // Identity keys distinguish equal expressions. This is deliberately not inheritable: planning
  // a subquery on another thread must not retain or share its parent's mutable journal.
  private val fallbackJournal = new ThreadLocal[IdentityHashMap[Expression, Set[String]]]

  private[comet] def withFallbackReasonScope[T](body: => T): T = {
    val previous = fallbackJournal.get()
    fallbackJournal.set(new IdentityHashMap[Expression, Set[String]]())
    try body
    finally {
      if (previous == null) fallbackJournal.remove() else fallbackJournal.set(previous)
    }
  }

  private[comet] def withExpressionFallbackReasonScope[T](body: => T): T = {
    if (fallbackJournal.get() != null) body else withFallbackReasonScope(body)
  }

  private[comet] def recordFallbackReasons(
      node: Expression,
      reasons: Set[String]): Option[Set[String]] = {
    Option(fallbackJournal.get()).map { journal =>
      val previous = Option(journal.get(node)).getOrElse(Set.empty[String])
      val current = previous ++ reasons
      journal.put(node, current)
      current
    }
  }

  private[apache] def currentFallbackReasons(node: Expression): Set[String] = {
    Option(fallbackJournal.get())
      .flatMap(journal => Option(journal.get(node)))
      .getOrElse(Set.empty)
  }

  val EXTENSION_INFO = new TreeNodeTag[Set[String]]("CometExtensionInfo")

  // Expression names the serde routed through the JVM codegen dispatcher. Set on each such
  // expression, then rolled up per operator by `CometExecRule.rollUpInfoMessages` onto the
  // converted Comet plan node (where extended explain reads it for coverage stats, and where it
  // becomes one combined `[COMET-INFO: ...]` when `spark.comet.explain.codegen.enabled` is set).
  // Because the tag accumulates names from descendants as well, it answers "was anything under
  // here dispatched", not "was this node itself dispatched" - use `DISPATCHED_SELF` for that.
  val CODEGEN_DISPATCH_EXPRS =
    new TreeNodeTag[Set[String]]("CometCodegenDispatchExprs")

  // Marks the one expression that `CometScalaUDF.emitJvmCodegenDispatch` converted, as opposed to
  // an ancestor that merely carries a descendant's name in `CODEGEN_DISPATCH_EXPRS`. Never rolled
  // up or lifted, so classifying an expression as native/dispatched does not depend on the order
  // in which the planner happens to visit it.
  val DISPATCHED_SELF = new TreeNodeTag[Unit]("CometDispatchedSelf")

  // Expression names the serde lowered to native DataFusion expressions. The native counterpart
  // of `CODEGEN_DISPATCH_EXPRS`, rolled up the same way, but never rendered in the tree display:
  // it would repeat what the operator names already say.
  val NATIVE_EXPRS = new TreeNodeTag[Set[String]]("CometNativeExprs")

  /**
   * Union of a `Set`-valued tag over `nodes`. Used to roll expression coverage names up onto an
   * operator and to gather them back off a plan.
   */
  def collectTagValues(nodes: Seq[TreeNode[_]], tag: TreeNodeTag[Set[String]]): Set[String] = {
    nodes.flatMap(_.getTagValue(tag).getOrElse(Set.empty[String])).toSet
  }

  /**
   * Union of a coverage or info tag over `exprs`, skipping nodes the serde never tags for those
   * purposes. This filter must not be used for `FALLBACK_REASONS`, which literals can carry.
   *
   * Catalyst copies a rewritten node's tags onto its replacement (`TreeNode.copyTagsFrom`, which
   * copies whenever the replacement has no tags of its own). Rewriting a tagged expression into a
   * process-wide singleton such as `Literal.TrueLiteral` therefore brands that singleton for the
   * lifetime of the JVM, and every plan built afterwards that contains it -
   * `dynamicpruningexpression(true)` on a partitioned scan, say - would report a name or an info
   * message belonging to an unrelated query. Reading back only the nodes the serde actually
   * writes to closes that path.
   *
   * See https://github.com/apache/datafusion-comet/issues/5229.
   */
  def collectExprTagValues(exprs: Seq[Expression], tag: TreeNodeTag[Set[String]]): Set[String] = {
    collectTagValues(exprs.filterNot(isNeverTagged), tag)
  }

  /**
   * Nodes that never carry their own coverage or info tags, so those tags can only arrive by the
   * copying described in [[collectExprTagValues]]. This set must match
   * `QueryPlanSerde.isStructuralExpr` minus `Alias`; changing either set requires checking the
   * other. This invariant does not apply to `FALLBACK_REASONS`.
   *
   * `Alias` is deliberately absent even though the serde does not tag one directly:
   * `QueryPlanSerde.liftCoverageTags` lands names on whichever node the operator holds, and for a
   * projection that is an `Alias`.
   */
  private def isNeverTagged(expr: Expression): Boolean = expr match {
    case _: Attribute | _: BoundReference | _: Literal => true
    case _ => false
  }

  /**
   * Name used to report `expr` in explain output.
   *
   * `BinaryMathExpression` (Hypot, Pow, ...) overrides `prettyName` to raw uppercase; `ScalaUDF`
   * collapses to `"scalaudf"` for every user UDF. Prefer `ScalaUDF.udfName` when set, then
   * lowercase to normalize.
   */
  def exprDisplayName(expr: Expression): String = {
    val raw = expr match {
      case s: ScalaUDF => s.udfName.getOrElse(s.prettyName)
      case other => other.prettyName
    }
    raw.toLowerCase(Locale.ROOT)
  }

  def getActualPlan(node: TreeNode[_]): TreeNode[_] = {
    node match {
      case p: AdaptiveSparkPlanExec => getActualPlan(p.executedPlan)
      case p: InputAdapter => getActualPlan(p.child)
      case p: QueryStageExec => getActualPlan(p.plan)
      case p: WholeStageCodegenExec => getActualPlan(p.child)
      case p: ReusedExchangeExec => getActualPlan(p.child)
      case p => p
    }

  }

}
