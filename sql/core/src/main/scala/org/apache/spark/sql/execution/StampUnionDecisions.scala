/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.sql.execution

import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.internal.SQLConf

/**
 * Fixes each [[UnionExec]]'s partitioning decision and the confs its codegen gate reads, at one
 * defined point.
 *
 * `UnionExec` derives both from state that moves: its children's `outputPartitioning` sharpens as
 * AQE finalises the plans behind them, and `conf` is the live session conf. That sharpening does
 * not run backwards: a cached plan is executed at most once, through `SparkPlan`'s memoized
 * `execute` or `executeColumnar`, so a node planned against it cannot see the window where it
 * reports no final plan reopen, and a rebuild replaces the relation rather than re-entering that
 * plan. Every reader used to derive its own answer, so the answer depended on when it was read: the
 * codegen gate could fuse a union whose copy in the shell then answered the other way, so `metrics`
 * came back empty and `doProduce` failed asking `metricTerm` for `numOutputRows`. This rule asks
 * after `EnsureRequirements` and, in AQE preparation, after shuffle push-down, so the decision
 * the exchanges around a union were planned against is the one execution and the codegen gate use.
 *
 * It is listed again after the injected columnar and query-stage rules, the hooks that can add a
 * `UnionExec` of their own. One created there has no decision yet, and would otherwise take one
 * wherever it is first asked, where the copy in the codegen shell can disagree with the gate. The
 * cached-scan branch of stage creation needs no barrier: it rejects a result that is no longer an
 * `InMemoryTableScanLike`, which is a leaf.
 *
 * A tag rather than a constructor field, because a field would land in `argString` and so in
 * every `explain` and `PlanStability` golden holding a `Union`, and in `canonicalized`, which
 * exchange and cached-plan reuse key on. Writing it in place is safe here, unlike in
 * `MarkSingleTaskExecution`, because preparation runs on `sparkPlan.clone()` and every
 * shared-subtree boundary is a leaf, so `foreach` cannot reach a node another query owns.
 *
 * It only writes what is not there yet, so a later pass cannot move a decision already stamped on
 * a node, a second pass over the same nodes keeps the first answer, and a node rebuilt from a
 * stamped one keeps the tag `copyTagsFrom` gave it. AQE re-plans between rounds, so a union above
 * the stages already created is stamped again, from what that round sees and against that round's
 * exchanges; a round whose plan loses on cost is discarded whole, stamps included. A union inside a
 * stage is not revisited, since `foreach` stops at `QueryStageExec`.
 */
class StampUnionDecisions(snapshot: PreparationConfSnapshot) extends Rule[SparkPlan] {
  override def apply(plan: SparkPlan): SparkPlan = {
    plan.foreach {
      case u: UnionExec => u.stampDecisions(snapshot)
      case _ =>
    }
    plan
  }
}

/**
 * Records the preparation's [[PreparationConfSnapshot]] on each [[PreparationConfAware]] node, so
 * that every reader ahead of a barrier answers from the same values the barrier will stamp, and a
 * node rebuilt from a recorded one, such as the copies AQE makes when it creates query stages,
 * reports the partitioning its parents were planned against.
 *
 * Without this, each phase samples the confs separately: `EnsureRequirements` reads what a union
 * reports under the value then, and [[StampUnionDecisions]] freezes the decision under the value
 * at the following stamp. `conf` is the live session conf, so another thread turning
 * `UNION_OUTPUT_PARTITIONING` off in that window would let a parent drop an exchange over a
 * concrete partitioning and then have the union concatenate, which puts one group in two
 * partitions.
 *
 * The same gap opens between two injected rules: one can return a `UnionExec` of its own, which
 * carries no record yet, and a later one can plan requirements over it, build a parent over it, or
 * ask its codegen gate. [[SnapshotPreparationConf.before]] closes that for the two lists whose
 * rules are listed as plain `Rule[SparkPlan]`, the AQE post-planner-strategy rules and the
 * query-stage preparation rules. [[SnapshotPreparationConf.after]] closes it for the injected
 * columnar rules, which share one `ApplyColumnarRulesAndInsertTransitions` and so have no place
 * between them for a listed pass: the record rides on each rule's own transitions instead.
 * `AdaptiveSparkPlanExec.optimizeQueryStage` writes it on every rule result that changed the plan,
 * which covers the next rule, and `ValidateRequirements` for an injected rule that is itself an
 * `AQEShuffleReadRule`. The built-in ones are listed ahead of the injected list, so what they
 * validate holds no union without a record.
 *
 * Only the confs are recorded, never a partitioning. `EnsureRequirements` has not inserted the
 * exchanges it adds yet, so a decision taken now would freeze plain on a union whose children only
 * become co-partitioned there, which is why the decision itself waits for the barrier behind it.
 *
 * Writing the tag in place is safe for the reason given on [[StampUnionDecisions]].
 */
class SnapshotPreparationConf(snapshot: PreparationConfSnapshot) extends Rule[SparkPlan] {
  override def apply(plan: SparkPlan): SparkPlan = {
    plan.foreach {
      case p: PreparationConfAware => p.recordPreparationConf(snapshot)
      case _ =>
    }
    plan
  }
}

object SnapshotPreparationConf {
  /**
   * `rules` with a snapshot pass ahead of each of them, so a `UnionExec` one rule creates carries
   * the preparation's confs before the next rule reads them. Ahead of rather than behind, so that a
   * union left by the rules listed before `rules` is covered too. `rules` is empty unless an
   * extension injected something, so this adds no pass to an ordinary preparation.
   */
  def before(
      snapshot: PreparationConfSnapshot,
      rules: Seq[Rule[SparkPlan]]): Seq[Rule[SparkPlan]] =
    rules.flatMap(rule => Seq(new SnapshotPreparationConf(snapshot), rule))

  /**
   * `rules` with the same record written behind each of their transitions.
   * `ApplyColumnarRulesAndInsertTransitions` applies these itself, every
   * `preColumnarTransitions` in order and then every `postColumnarTransitions` in reverse, so a
   * pass cannot be listed between two of them from outside; wrapping the transitions puts it there.
   * Behind rather than ahead, because the plan reaching the wrapper has passed a barrier already,
   * and it is what a rule returns that can hold a union no pass has seen. `rules` is empty unless
   * an extension injected something.
   */
  def after(snapshot: PreparationConfSnapshot, rules: Seq[ColumnarRule]): Seq[ColumnarRule] =
    rules.map(RecordPreparationConf(_, snapshot))
}

/**
 * Records `snapshot` on each [[PreparationConfAware]] node in what `inner` returns, so a node
 * `inner` created is read from the preparation's confs by the next rule in the same
 * `ApplyColumnarRulesAndInsertTransitions`. See [[SnapshotPreparationConf.after]].
 */
private case class RecordPreparationConf(inner: ColumnarRule, snapshot: PreparationConfSnapshot)
  extends ColumnarRule {

  private val record = new SnapshotPreparationConf(snapshot)

  override def preColumnarTransitions: Rule[SparkPlan] =
    plan => record(inner.preColumnarTransitions(plan))

  override def postColumnarTransitions: Rule[SparkPlan] =
    plan => record(inner.postColumnarTransitions(plan))
}

/**
 * The confs one preparation answers from, read once and shared by every barrier in it: those of
 * the [[UnionExec]] decisions and codegen gate, and those the output partitioning of other
 * operators depends on.
 *
 * A barrier that read the live conf instead would let two of them disagree: an injected rule can
 * return an equivalent `UnionExec` carrying tags it set itself, and `copyTagsFrom` adds nothing to
 * a node that already has one, so such a replacement reaches the late barrier with no record of its
 * own and would be stamped from whatever the conf says by then, rather than from what the exchanges
 * above it were planned against.
 */
case class PreparationConfSnapshot(
    outputPartitioning: Boolean,
    codegenEnabled: Boolean,
    maxChildren: Int,
    aliasCandidateLimit: Int,
    broadcastHashJoinExpandLimit: Int)

object PreparationConfSnapshot {
  def apply(conf: SQLConf): PreparationConfSnapshot = PreparationConfSnapshot(
    outputPartitioning = conf.getConf(SQLConf.UNION_OUTPUT_PARTITIONING),
    codegenEnabled = conf.getConf(SQLConf.WHOLESTAGE_UNION_CODEGEN_ENABLED),
    maxChildren = conf.getConf(SQLConf.WHOLESTAGE_UNION_MAX_CHILDREN),
    aliasCandidateLimit = conf.getConf(SQLConf.EXPRESSION_PROJECTION_CANDIDATE_LIMIT),
    broadcastHashJoinExpandLimit = conf.broadcastHashJoinOutputPartitioningExpandLimit)

  /**
   * The snapshot a node answers from. A tag rather than a constructor field for the reasons given
   * on [[StampUnionDecisions]]. `withNewChildren` and a transform rule's replacement copy it onto a
   * rebuilt node, but `copyTagsFrom` leaves a node that already has tags of its own untouched; such
   * a node answers from the live conf until a pass records the snapshot on it.
   */
  private[execution] val TAG = TreeNodeTag[PreparationConfSnapshot]("preparationConf")
}

/**
 * A physical operator whose answers depend on confs, which it reads from the
 * [[PreparationConfSnapshot]] recorded on it rather than from the live conf, so that a copy built
 * after the conf changed answers like the node its parents were planned against. A node no pass
 * has recorded yet reads the live conf.
 */
trait PreparationConfAware extends SparkPlan {

  protected def preparationConf: Option[PreparationConfSnapshot] =
    getTagValue(PreparationConfSnapshot.TAG)

  /** Records `snapshot` unless the node carries one already, which it then keeps. */
  private[execution] def recordPreparationConf(snapshot: PreparationConfSnapshot): Unit =
    if (preparationConf.isEmpty) {
      setTagValue(PreparationConfSnapshot.TAG, snapshot)
    }
}
