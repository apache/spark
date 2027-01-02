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

package org.apache.spark.sql.execution.adaptive

import java.util
import java.util.concurrent.{CompletableFuture, ConcurrentHashMap, LinkedBlockingQueue}
import java.util.concurrent.atomic.AtomicReference

import scala.collection.concurrent.TrieMap
import scala.collection.mutable
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import org.apache.spark.SparkException
import org.apache.spark.broadcast
import org.apache.spark.internal.LogKeys._
import org.apache.spark.internal.MessageWithContext
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.QueryPlanningTracker
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, ReturnAnswer}
import org.apache.spark.sql.catalyst.plans.physical.{Distribution, UnspecifiedDistribution}
import org.apache.spark.sql.catalyst.rules.{PlanChangeLogger, Rule}
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.catalyst.util.sideBySide
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.execution._
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanExec._
import org.apache.spark.sql.execution.bucketing.{CoalesceBucketsInJoin, DisableUnnecessaryBucketedScan}
import org.apache.spark.sql.execution.columnar.InMemoryTableScanLike
import org.apache.spark.sql.execution.datasources.v2.{PackV2ScanPartitions, SizePerPartitionStorageFilters}
import org.apache.spark.sql.execution.exchange._
import org.apache.spark.sql.execution.fileref.CheckFileWritesBelowRange
import org.apache.spark.sql.execution.ui.{SparkListenerSQLAdaptiveExecutionUpdate, SparkListenerSQLAdaptiveSQLMetricUpdates, SQLPlanMetric}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.StaticSQLConf
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.util.{SparkFatalException, ThreadUtils}

/**
 * A root node to execute the query plan adaptively. It splits the query plan into independent
 * stages and executes them in order according to their dependencies. The query stage
 * materializes its output at the end. When one stage completes, the data statistics of the
 * materialized output will be used to optimize the remainder of the query.
 *
 * To create query stages, we traverse the query tree bottom up. When we hit an exchange node,
 * and if all the child query stages of this exchange node are materialized, we create a new
 * query stage for this exchange node. The new stage is then materialized asynchronously once it
 * is created.
 *
 * When one query stage finishes materialization, the rest query is re-optimized and planned based
 * on the latest statistics provided by all materialized stages. Then we traverse the query plan
 * again and create more stages if possible. After all stages have been materialized, we execute
 * the rest of the plan.
 */
case class AdaptiveSparkPlanExec(
    inputPlan: SparkPlan,
    @transient context: AdaptiveExecutionContext,
    @transient preprocessingRules: Seq[Rule[SparkPlan]],
    @transient isSubquery: Boolean,
    @transient override val supportsColumnar: Boolean = false)
  extends LeafExecNode {

  @transient private val lock = new Object()

  // Access is serialized by the execution context's stage lifecycle lock.
  @transient private val uncancelledObsoleteStageIds = mutable.HashSet.empty[Int]

  // Remember every local alias so cancellation and failure handling cover every stage ID.
  @transient private val stageIdsByResult =
    mutable.HashMap.empty[AtomicReference[Option[Any]], mutable.LinkedHashSet[Int]]

  // A failed native cancellation can leave its exchange marked cancelled while its job still runs.
  @transient private val failedStageCancellationResults =
    mutable.HashSet.empty[AtomicReference[Option[Any]]]

  @transient private val logOnLevel: ( => MessageWithContext) => Unit =
    logBasedOnLevel(conf.adaptiveExecutionLogLevel)

  @transient private val planChangeLogger = new PlanChangeLogger[SparkPlan]()

  // The logical plan optimizer for re-optimizing the current logical plan.
  @transient private val optimizer = new AQEOptimizer(conf,
    context.session.sessionState.adaptiveRulesHolder.runtimeOptimizerRules)

  // `EnsureRequirements` may remove user-specified repartition and assume the query plan won't
  // change its output partitioning. This assumption is not true in AQE. Here we check the
  // `inputPlan` which has not been processed by `EnsureRequirements` yet, to find out the
  // effective user-specified repartition. Later on, the AQE framework will make sure the final
  // output partitioning is not changed w.r.t the effective user-specified repartition.
  @transient private val requiredDistribution: Option[Distribution] = if (isSubquery) {
    // Subquery output does not need a specific output partitioning.
    Some(UnspecifiedDistribution)
  } else {
    AQEUtils.getRequiredDistribution(inputPlan)
  }

  // Read once for this execution so that the union barriers in the lists below, which run per
  // re-planning round and per stage created, cannot answer from different values. Taken from the
  // same session conf this query's `QueryExecution.preparations` reads.
  @transient private val unionConf = UnionConfSnapshot(context.session.sessionState.conf)

  // One value for the rule, EnsureRequirements and the cost evaluator: a rule gated off adds no
  // marks, and treating those unions as pushed would skew the plan comparison.
  @transient private val pushDownShuffleThroughUnionEnabled = {
    unionConf.outputPartitioning &&
      conf.pushDownShuffleThroughUnionEnabled &&
      (!context.queryContainsSubqueries || conf.getConf(
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ALLOW_WITH_SUBQUERIES_ENABLED))
  }

  @transient private val costEvaluator =
    conf.getConf(SQLConf.ADAPTIVE_CUSTOM_COST_EVALUATOR_CLASS) match {
      case Some(className) =>
        CostEvaluator.instantiate(className, context.session.sparkContext.getConf)
      case _ => SimpleCostEvaluator(
        conf.getConf(SQLConf.ADAPTIVE_FORCE_OPTIMIZE_SKEWED_JOIN),
        conf.costEvaluatorCountLocalSortEnabled,
        pushDownShuffleThroughUnionEnabled)
    }

  // The same record the listed passes write, for the two places that need it between two rules
  // rather than as a pass of their own. See `SnapshotUnionPreparationConf`.
  @transient private val recordUnionConf = new SnapshotUnionPreparationConf(unionConf)

  // A list of physical plan rules to be applied before creation of query stages. The physical
  // plan should reach a final status of query stages (i.e., no more addition or removal of
  // Exchange nodes) after running these rules.
  // Visible in the package so that a test can assert where the two union barriers below sit.
  @transient private[adaptive] val queryStagePreparationRules: Seq[Rule[SparkPlan]] = {
    // For cases like `df.repartition(a, b).select(c)`, there is no distribution requirement for
    // the final plan, but we do need to respect the user-specified repartition. Here we ask
    // `EnsureRequirements` to not optimize out the user-specified repartition-by-col to work
    // around this case.
    val ensureRequirements =
      EnsureRequirements(requiredDistribution.isDefined, requiredDistribution,
        pushDownShuffleThroughUnionEnabled = pushDownShuffleThroughUnionEnabled)
    // CoalesceBucketsInJoin can help eliminate shuffles and must be run before
    // EnsureRequirements
    Seq(
      CoalesceBucketsInJoin,
      // Must run before `ensureRequirements`, which can put a node between the partial and the
      // final aggregate of a per-partition bloom filter. This rule sizes both.
      SizePerPartitionStorageFilters(ensureRequirements, unionConf),
      RemoveRedundantProjects,
      // Must run before `ensureRequirements`, which asks a `UnionExec` what it reports: it
      // records the conf that answer depends on, so the following `StampUnionDecisions` freezes the
      // decision under the same value the exchanges were planned against.
      new SnapshotUnionPreparationConf(unionConf),
      ensureRequirements,
      // Must run after `EnsureRequirements`, whose exchanges it moves, and before
      // `StampUnionDecisions`, which would freeze a rebuilt union's partitioning before the
      // rewrite can take it. It shares the instance above, which carries the root distribution
      // the rewrite must keep.
      PushDownShuffleExchangeThroughUnion(ensureRequirements),
      // Must run after `EnsureRequirements` and the shuffle push-down: it fixes each `UnionExec`'s
      // partitioning decision, so every rule below and the execution itself read the answer the
      // exchanges above it were planned against.
      new StampUnionDecisions(unionConf),
      // Rejects file writes in inputs that range sampling or a join would evaluate again. It must
      // see the exchanges of `EnsureRequirements`, before any job runs.
      CheckFileWritesBelowRange,
      // This rule must be run after `EnsureRequirements`.
      InsertSortForLimitAndOffset,
      AdjustShuffleExchangePosition,
      ValidateSparkPlan,
      // Must run before `ReplaceHashWithSortAgg`: converting a sort merge join to a shuffled hash
      // join drops its child ordering, which `ReplaceHashWithSortAgg` would otherwise rely on to
      // turn a hash aggregate into a sort aggregate.
      ConvertSortMergeJoinToShuffledHashJoin(ensureRequirements),
      // `PushDownLocalSort` pushes a wider local sort down onto a narrower one below it, so a
      // single sort serves several operators' ordering requirements. It must run after
      // `EnsureRequirements`, which is what inserts the local sorts it pushes down.
      PushDownLocalSort,
      // `CombineAdjacentAggregation` must run before `ReplaceHashWithSortAgg`: it combines a pair
      // of adjacent partial and final aggregate into a single `Complete` mode aggregate, which
      // `ReplaceHashWithSortAgg` can then replace with a sort aggregate when the ordering allows.
      CombineAdjacentAggregation,
      ReplaceHashWithSortAgg,
      RemoveRedundantWindowGroupLimits,
      DisableUnnecessaryBucketedScan,
      OptimizeSkewedJoin(ensureRequirements),
      // `RemoveRedundantSorts` runs after `OptimizeSkewedJoin` so that it can also clean up the
      // local sort left dangling right below the extra shuffle that skew join optimization may
      // insert between two joins.
      RemoveRedundantSorts,
      // Must run after `ReplaceHashWithSortAgg` and `RemoveRedundantSorts`, which decide which
      // operators rely on a scan's ordering, and before `AQEEnablePipelinedShuffle`, which then
      // sees that a packed shuffle's input width is unknown and keeps the plan regular.
      PackV2ScanPartitions,
      // Flips the final unmaterialized tail's exchanges to pipelined (SPARK-57399 pipelined
      // channel, opt-in). Runs last so skew handling and sort cleanup have settled
      // before placement is decided.
      AQEEnablePipelinedShuffle
    ) ++ SnapshotUnionPreparationConf.before(
      unionConf, context.session.sessionState.adaptiveRulesHolder.queryStagePrepRules) :+
      // A barrier for a `UnionExec` an injected prep rule just created. Decisions already stamped
      // above are kept.
      new StampUnionDecisions(unionConf)
  }

  // A list of physical optimizer rules to be applied to a new stage before its execution. These
  // optimizations should be stage-independent.
  @transient private val queryStageOptimizerRules: Seq[Rule[SparkPlan]] = Seq(
    PlanAdaptiveDynamicPruningFilters(this),
    ReuseAdaptiveSubquery(context.subqueryCache),
    OptimizeSkewInRebalancePartitions,
    CoalesceShufflePartitions(context.session),
    // `OptimizeShuffleWithLocalRead` needs to make use of 'AQEShuffleReadExec.partitionSpecs'
    // added by `CoalesceShufflePartitions`, and must be executed after it.
    OptimizeShuffleWithLocalRead
  ) ++ context.session.sessionState.adaptiveRulesHolder.queryStageOptimizerRules

  // This rule is stateful as it maintains the codegen stage ID. We can't create a fresh one every
  // time and need to keep it in a variable.
  @transient private val collapseCodegenStagesRule: Rule[SparkPlan] =
    CollapseCodegenStages()

  // A list of physical optimizer rules to be applied right after a new stage is created. The input
  // plan to these rules has exchange as its root node.
  private def postStageCreationRules(outputsColumnar: Boolean) = Seq(
    ApplyColumnarRulesAndInsertTransitions(
      SnapshotUnionPreparationConf.after(unionConf, context.session.sessionState.columnarRules),
      outputsColumnar),
    // A barrier for a `UnionExec` an injected stage-optimizer or columnar rule just created, which
    // has no decision yet and would otherwise take one wherever it is first asked. A decision
    // already stamped on a node is kept, so this pass cannot move one.
    new StampUnionDecisions(unionConf),
    collapseCodegenStagesRule
  )

  private def optimizeQueryStage(plan: SparkPlan, isFinalStage: Boolean): SparkPlan = {
    val candidateRules = queryStageOptimizerRules ++ (if (isFinalStage) {
      context.session.sessionState.adaptiveRulesHolder.resultStageOptimizerRules
    } else Nil)
    val rules = if (isFinalStage &&
        !conf.getConf(SQLConf.ADAPTIVE_EXECUTION_APPLY_FINAL_STAGE_SHUFFLE_OPTIMIZATIONS)) {
      candidateRules.filterNot(_.isInstanceOf[AQEShuffleReadRule])
    } else {
      candidateRules
    }
    val optimized = rules.foldLeft(plan) { case (latestPlan, rule) =>
      val applied = rule.apply(latestPlan)
      if (applied ne latestPlan) {
        // A `UnionExec` this rule just created carries no record of the confs this execution
        // answers from, and the next rule reads the plan before the barrier in
        // `postStageCreationRules` stamps it. So does the `ValidateRequirements` check below, for a
        // rule that is itself an `AQEShuffleReadRule`. A rule that returned its input added
        // nothing.
        recordUnionConf(applied)
      }
      val result = rule match {
        case _: AQEShuffleReadRule if !applied.fastEquals(latestPlan) =>
          val distribution = if (isFinalStage) {
            // If `requiredDistribution` is None, it means `EnsureRequirements` will not optimize
            // out the user-specified repartition, thus we don't have a distribution requirement
            // for the final plan.
            requiredDistribution.getOrElse(UnspecifiedDistribution)
          } else {
            UnspecifiedDistribution
          }
          if (ValidateRequirements.validate(applied, distribution)) {
            applied
          } else {
            logDebug(s"Rule ${rule.ruleName} is not applied as it breaks the " +
              "distribution requirement of the query plan.")
            latestPlan
          }
        case _ => applied
      }
      planChangeLogger.logRule(rule.ruleName, latestPlan, result)
      result
    }
    planChangeLogger.logBatch("AQE Query Stage Optimization", plan, optimized)
    optimized
  }

  private def applyQueryPostPlannerStrategyRules(plan: SparkPlan): SparkPlan = {
    applyPhysicalRules(
      plan,
      // These rules run before `ensureRequirements`, so one of them can still add or drop an
      // exchange over a `UnionExec` another just created. A snapshot pass ahead of each is what
      // keeps that read off the live conf.
      SnapshotUnionPreparationConf.before(
        unionConf, context.session.sessionState.adaptiveRulesHolder.queryPostPlannerStrategyRules),
      "AQE Query Post Planner Strategy Rules"
    )
  }

  @transient val initialPlan = context.session.withActive {
    QueryPlanningTracker.withTracker(context.qe.tracker) {
      applyPhysicalRules(
        applyQueryPostPlannerStrategyRules(inputPlan),
        queryStagePreparationRules,
        "AQE Preparations")
    }
  }

  @volatile private var currentPhysicalPlan = initialPlan

  @volatile private var _isFinalPlan = false

  private var currentStageId = 0

  /**
   * Return type for `createQueryStages`
   * @param newPlan the new plan with created query stages.
   * @param allChildStagesMaterialized whether all child stages have been materialized.
   * @param newStages the newly created query stages, including new reused query stages.
   */
  private case class CreateStageResult(
    newPlan: SparkPlan,
    allChildStagesMaterialized: Boolean,
    newStages: Seq[QueryStageExec])

  def executedPlan: SparkPlan = currentPhysicalPlan

  def isFinalPlan: Boolean = _isFinalPlan

  override def conf: SQLConf = context.session.sessionState.conf

  override def output: Seq[Attribute] = inputPlan.output

  override def doCanonicalize(): SparkPlan = inputPlan.canonicalized

  override def resetMetrics(): Unit = {
    metrics.valuesIterator.foreach(_.reset())
    executedPlan.resetMetrics()
  }

  private def getExecutionId: Option[Long] = {
    Option(context.session.sparkContext.getLocalProperty(SQLExecution.EXECUTION_ID_KEY))
      .map(_.toLong)
  }

  private lazy val shouldUpdatePlan: Boolean = {
    // There are two cases that should not update plan:
    // 1. When executing subqueries, we can't update the query plan in the UI as the
    //    UI doesn't support partial update yet. However, the subquery may have been
    //    optimized into a different plan and we must let the UI know the SQL metrics
    //    of the new plan nodes, so that it can track the valid accumulator updates later
    //    and display SQL metrics correctly.
    // 2. If the `QueryExecution` does not match the current execution ID, it means the execution
    //    ID belongs to another (parent) query, and we should not call update UI in this query.
    //    e.g., a nested `AdaptiveSparkPlanExec` in `InMemoryTableScanLike`.
    //
    // That means only the root `AdaptiveSparkPlanExec` of the main query that triggers this
    // query execution need to do a plan update for the UI.
    !isSubquery && getExecutionId.exists(SQLExecution.getQueryExecution(_) eq context.qe)
  }

  def finalPhysicalPlan: SparkPlan = withFinalPlanUpdate(identity)

  /**
   * Drive this AQE to completion of all non-result stages without creating a
   * [[ResultQueryStageExec]] on top. Used by [[CTEReuseQueryStageExec]] for shared CTE
   * materialization: all references to a CTE wrap this same inner AQE, whose materialization runs
   * exactly once via the lazy `materializeFuture`.
   */
  private[adaptive] def materialize(): Future[Any] = materializeFuture

  /**
   * Runs [[withFinalPlanUpdate]] (skipping the result stage) on the CTE materialization pool.
   *
   * A pool thread inherits the SparkContext local properties only of the thread that created it,
   * which are stale once the thread is reused, and no pool thread inherits plain thread-locals such
   * as the job artifact state, so [[SQLExecution.withThreadLocalCaptured]] captures the initiating
   * query's thread-locals on the thread that first forces this lazy val (carrying the execution id,
   * job group, scheduler properties, and artifact state) and forwards them to the pool thread,
   * mirroring subquery execution (see [[org.apache.spark.sql.execution.SubqueryExec]]), so the
   * inner CTE jobs stay attributed to the query and reachable by its cancellation instead of
   * running with an absent or stale context. The returned `CompletableFuture` is adapted to a Scala
   * `Future`.
   *
   * This plan is not cancelled when its query no longer needs it, so it can still be submitting
   * jobs under the query's execution id after the query has ended and released the scheduler's
   * per-query job entries for that id. So the plan registers with
   * [[SQLExecution.sharedCTEPlanStarted]] before it submits any job, and when it finishes,
   * successfully or not, [[SQLExecution.sharedCTEPlanFinished]] releases those entries once more
   * if that execution has ended.
   */
  @transient private lazy val materializeFuture: Future[Any] = {
    // The execution the inner jobs run under: the captured thread-locals carry this id.
    val executionId = Option(context.session.sparkContext.getLocalProperty(
      SQLExecution.EXECUTION_ID_KEY)).map(_.toLong)
    executionId.foreach(SQLExecution.sharedCTEPlanStarted)
    val javaFuture = try {
      SQLExecution.withThreadLocalCaptured(
          context.session, AdaptiveSparkPlanExec.cteExecutionContext) {
        withFinalPlanUpdate((_: SparkPlan) => (), skipResultStage = true)
      }
    } catch {
      case NonFatal(e) =>
        executionId.foreach(releaseJobsOfEndedExecution)
        throw e
    }
    val scalaPromise: Promise[Any] = Promise()
    javaFuture.whenComplete { (result: Any, exception: Throwable) =>
      executionId.foreach(releaseJobsOfEndedExecution)
      if (exception != null) {
        scalaPromise.failure(exception match {
          case completionException: java.util.concurrent.CompletionException =>
            completionException.getCause
          case ex => ex
        })
      } else {
        scalaPromise.success(result)
      }
    }
    scalaPromise.future
  }

  /**
   * Unregisters this finished inner plan from `executionId`, releasing the scheduler's per-query
   * job entries of that id once more when the execution has ended, because this plan may have
   * registered jobs under it after the execution's own cleanup (see
   * [[SQLExecution.sharedCTEPlanFinished]]).
   */
  private def releaseJobsOfEndedExecution(executionId: Long): Unit = {
    SQLExecution.sharedCTEPlanFinished(context.session.sparkContext, executionId)
  }

  /**
   * Run `fun` on finalized physical plan.
   *
   * @param skipResultStage When true, drive the plan only until every non-result stage is
   *                        materialized, create no [[ResultQueryStageExec]], never call `fun`,
   *                        and return `()`. Used by `materialize()` for a shared CTE inner plan.
   */
  private[adaptive] def withFinalPlanUpdate[T](
      fun: SparkPlan => T,
      skipResultStage: Boolean = false): T = lock.synchronized {
    _isFinalPlan = false
    // In case of this adaptive plan being executed out of `withActive` scoped functions, e.g.,
    // `plan.queryExecution.rdd`, we need to set active session here as new plan nodes can be
    // created in the middle of the execution.
    context.session.withActive {
      // Record this node's planning rules into the query's shared tracker. Subquery plans are
      // planned on separate threads, so `recordRuleInvocation` is synchronized.
      QueryPlanningTracker.withTracker(context.qe.tracker) {
        val executionId = getExecutionId
        // Use inputPlan logicalLink here in case some top level physical nodes may be removed
        // during `initialPlan`
        var currentLogicalPlan = inputPlan.logicalLink.get
        var result = createQueryStages(fun, currentPhysicalPlan, firstRun = true, skipResultStage)
        val events = new LinkedBlockingQueue[StageMaterializationEvent]()
        val errors = new mutable.ArrayBuffer[Throwable]()
        val obsoleteCancelledStageIds = new mutable.HashSet[Int]
        var stagesToReplace = Seq.empty[QueryStageExec]
        while (!result.allChildStagesMaterialized) {
          currentPhysicalPlan = result.newPlan
          if (result.newStages.nonEmpty) {
            stagesToReplace = result.newStages ++ stagesToReplace
            executionId.foreach(onUpdatePlan(_, result.newStages.map(_.plan)))

            // SPARK-33933: we should submit tasks of broadcast stages first, to avoid waiting
            // for tasks to be scheduled and leading to broadcast timeout.
            // This partial fix only guarantees the start of materialization for BroadcastQueryStage
            // is prior to others, but because the submission of collect job for broadcasting is
            // running in another thread, the issue is not completely resolved.
            val reorderedNewStages = result.newStages
              .sortWith {
                case (_: BroadcastQueryStageExec, _: BroadcastQueryStageExec) => false
                case (_: BroadcastQueryStageExec, _) => true
                case _ => false
              }

            // Start materialization of all new stages and fail fast if any stages failed eagerly
            reorderedNewStages.foreach { stage =>
              try {
                stage.materialize().onComplete { res =>
                  if (res.isSuccess) {
                    // record shuffle IDs for successful stages for cleanup
                    stage.plan.collect {
                      case s: ShuffleExchangeLike =>
                        context.shuffleIds.put(s.shuffleId, true)
                    }
                    events.offer(StageSuccess(stage, res.get))
                  } else {
                    events.offer(StageFailure(stage, res.failed.get))
                  }
                  // explicitly clean up the resources in this stage
                  stage.cleanupResources()
                }(AdaptiveSparkPlanExec.executionContext)
              } catch {
                case e: Throwable =>
                  stage.error.set(Some(e))
                  cleanUpAndThrowException(Seq(e), Some(stage.id))
              }
            }
          }

          // Wait on the next completed stage, which indicates new stats are available and probably
          // new stages can be created. There might be other stages that finish at around the same
          // time, so we process those stages too in order to reduce re-planning.
          val nextMsg = events.take()
          val rem = new util.ArrayList[StageMaterializationEvent]()
          events.drainTo(rem)
          (Seq(nextMsg) ++ rem.asScala).foreach {
            case StageSuccess(stage, res) =>
              stage.resultOption.set(Some(res))
            case StageFailure(stage, ex) =>
              stage.error.set(Some(ex))
              if (!shouldIgnoreObsoleteStageFailure(stage, ex, obsoleteCancelledStageIds)) {
                errors.append(ex)
              }
          }

          // In case of errors, we cancel all running stages and throw exception.
          if (errors.nonEmpty) {
            cleanUpAndThrowException(errors.toSeq, None)
          }
          val testTriggerForceCancellation = AQETestHelper.shouldForceCancellation(this)

          if (!currentPhysicalPlan.isInstanceOf[ResultQueryStageExec]) {
            // Try re-optimizing and re-planning. Adopt the new plan if its cost is equal to or less
            // than that of the current plan; otherwise keep the current physical plan together with
            // the current logical plan since the physical plan's logical links point to the logical
            // plan it has originated from.
            // Meanwhile, we keep a list of the query stages that have been created since last plan
            // update, which stands for the "semantic gap" between the current logical and physical
            // plans. And each time before re-planning, we replace the corresponding nodes in the
            // current logical plan with logical query stages to make it semantically in sync with
            // the current physical plan. Once a new plan is adopted and both logical and physical
            // plans are updated, we can clear the query stage list because at this point the two
            // plans are semantically and physically in sync again.
            var logicalPlan =
              replaceWithQueryStagesInLogicalPlan(currentLogicalPlan, stagesToReplace)
            if (testTriggerForceCancellation) {
              // Force unwrap all LogicalQueryStage so they get replanned.
              logicalPlan = logicalPlan.transformDown {
                case LogicalQueryStage(logical, _) => logical
              }
            }
            val afterReOptimize = reOptimize(logicalPlan)
            if (afterReOptimize.isDefined) {
              val (newPhysicalPlan, newLogicalPlan) = afterReOptimize.get
              val origCost = costEvaluator.evaluateCost(currentPhysicalPlan)
              val newCost = costEvaluator.evaluateCost(newPhysicalPlan)
              if (newCost < origCost ||
                (newCost == origCost && currentPhysicalPlan != newPhysicalPlan) ||
                testTriggerForceCancellation) {
                lazy val plans = sideBySide(
                  currentPhysicalPlan.treeString, newPhysicalPlan.treeString).mkString("\n")
                logOnLevel(log"Plan changed:\n${MDC(QUERY_PLAN, plans)}")
                cleanUpTempTags(newPhysicalPlan)
                obsoleteCancelledStageIds ++=
                  cancelObsoleteStages(
                    newPhysicalPlan, obsoleteStageCandidates(currentPhysicalPlan, stagesToReplace))
                currentPhysicalPlan = newPhysicalPlan
                currentLogicalPlan = newLogicalPlan
                stagesToReplace = Seq.empty[QueryStageExec]
              }
            }
            if (testTriggerForceCancellation) {
              AQETestHelper.markForcedCancellationTriggeredForPlan(this)
            }
          }
          // Now that some stages have finished, we can try creating new stages.
          result = createQueryStages(fun, currentPhysicalPlan, firstRun = false, skipResultStage)
        }
      }
    }
    _isFinalPlan = true
    if (skipResultStage) {
      // Materialize-only path (e.g. from `materialize()`): no ResultQueryStageExec was created.
      ().asInstanceOf[T]
    } else {
      finalPlanUpdate
      // Dereference the result so it can be GCed. After this resultStage.isMaterialized will return
      // false, which is expected. If we want to collect result again, we should invoke
      // `withFinalPlanUpdate` and pass another result handler and we will create a new
      // result stage.
      currentPhysicalPlan.asInstanceOf[ResultQueryStageExec].resultOption.getAndUpdate(_ => None)
        .get.asInstanceOf[T]
    }
  }

  /** Include stages retained by earlier adopted plans as well as newly created query stages. */
  private def obsoleteStageCandidates(
      oldPhysicalPlan: SparkPlan,
      stagesToReplace: Seq[QueryStageExec]): Seq[QueryStageExec] = {
    val visitedStageIds = mutable.HashSet.empty[Int]
    (oldPhysicalPlan.collect { case stage: QueryStageExec => stage } ++ stagesToReplace)
      .filter(stage => visitedStageIds.add(stage.id))
  }

  /**
   * Cancel unfinished exchange stages that are no longer referenced by the adopted plan.
   *
   * An unfinished stage cannot be hidden inside another stage's plan because parent stages are
   * created only after all child stages have materialized. Results reused by another adaptive
   * plan, such as a subquery, are separately protected by the context's shared-result tracking.
   * A failed or unsafe cancellation leaves the stage cached until its eventual materialization
   * event proves whether the stage is still required.
   *
   * An unfinished [[CTEReuseQueryStageExec]] that the adopted plan dropped is not cancelled,
   * because its shared inner plan has no cancellation yet (see the TODO on that class). It is
   * recorded as an uncancelled obsolete stage instead, so its later failure is ignored while the
   * current plan does not reference it.
   */
  private def cancelObsoleteStages(
      newPhysicalPlan: SparkPlan,
      candidateStages: Seq[QueryStageExec]): Seq[Int] = {
    val retainedStageIds = mutable.HashSet.empty[Int]
    val retainedStageResults = mutable.HashSet.empty[AtomicReference[Option[Any]]]
    newPhysicalPlan.foreach {
      case stage: QueryStageExec =>
        retainedStageIds += stage.id
        retainedStageResults += stage.resultOption
      case _ =>
    }
    context.withStageLifecycleLock {
      candidateStages.foreach {
        case stage: CTEReuseQueryStageExec
            if !retainedStageIds.contains(stage.id) && !stage.isMaterialized =>
          uncancelledObsoleteStageIds += stage.id
        case _ =>
      }
    }
    val obsoleteStages = mutable.LinkedHashMap.empty[
      AtomicReference[Option[Any]], mutable.ArrayBuffer[ExchangeQueryStageExec]]
    candidateStages.foreach {
      case stage: ExchangeQueryStageExec
          if !retainedStageIds.contains(stage.id) &&
            !retainedStageResults.contains(stage.resultOption) =>
        obsoleteStages.getOrElseUpdate(stage.resultOption, mutable.ArrayBuffer.empty) += stage
      case _ =>
    }
    obsoleteStages.values.toSeq.flatMap { stages =>
      val stage = stages.head
      val reservation = context.withStageLifecycleLock {
        if (!stage.isMaterialized && !context.isSharedStageResult(stage.resultOption)) {
          val recordedStageIds = stageIdsByResult.get(stage.resultOption).toSeq.flatten
          val obsoleteStageIds = (recordedStageIds ++ stages.map(_.id)).distinct
          if (failedStageCancellationResults.contains(stage.resultOption)) {
            uncancelledObsoleteStageIds ++= obsoleteStageIds
            None
          } else {
            context.reserveStageCancellation(stage.resultOption).map { cancellation =>
              (cancellation, obsoleteStageIds)
            }
          }
        } else {
          None
        }
      }
      reservation.toSeq.flatMap { case (cancellation, obsoleteStageIds) =>
        try {
          withShuffleCancellationLock(stage) {
            val shouldCancel = context.withStageLifecycleLock {
              if (stage.isMaterialized || context.isSharedStageResult(stage.resultOption)) {
                false
              } else if (canCancelStage(stage)) {
                true
              } else {
                if (canTrackObsoleteStageFailure(stage)) {
                  uncancelledObsoleteStageIds ++= obsoleteStageIds
                }
                false
              }
            }
            if (shouldCancel) {
              try {
                recordSubmittedShuffleIds(stage)
                stage.cancel(
                  "The query stage is no longer referenced by the current adaptive plan.")
                context.withStageLifecycleLock {
                  removeStageFromCache(stage)
                }
                obsoleteStageIds
              } catch {
                case NonFatal(t) =>
                  context.withStageLifecycleLock {
                    failedStageCancellationResults += stage.resultOption
                    uncancelledObsoleteStageIds ++= obsoleteStageIds
                  }
                  logError(log"Exception in cancelling obsolete query stage: " +
                    log"${MDC(QUERY_PLAN, stage.treeString)}", t)
                  Seq.empty
              }
            } else {
              Seq.empty
            }
          }
        } finally {
          context.withStageLifecycleLock {
            context.finishStageCancellation(stage.resultOption, cancellation)
          }
        }
      }
    }
  }

  /** Whether this is the shared inner plan of a sealed CTE, registered in its context. */
  private def isSharedCTEPlan: Boolean = context.cteAQERegistry.valuesIterator.exists(_ eq this)

  /**
   * The failure cleanup of a shared inner CTE plan. The plan lives in its query's adaptive
   * execution context and shares its stage cache, so another adaptive plan of the context, such
   * as the query's own plan after a replan dropped every reference to the CTE, can read some of
   * its exchange stages and still need them. As obsolete-stage cancellation does, this skips a
   * stage that is materialized or whose result another adaptive plan of the context reuses, and
   * cancels every other stage under a cancellation reservation, removing it from the stage cache
   * so that no plan reuses the cancelled stage. A plan that tries to reuse it meanwhile waits for
   * the reservation and then plans a stage of its own.
   */
  private def cancelUnsharedStagesOfFailedCTEPlan(earlyFailedStage: Option[Int]): Unit = {
    val stagesByResult = mutable.LinkedHashMap.empty[
      AtomicReference[Option[Any]], ExchangeQueryStageExec]
    currentPhysicalPlan.foreach {
      // As in the general cleanup, the stage that failed before calling doMaterialize is not
      // cancelled, so that its failure is not triggered again.
      case s: ExchangeQueryStageExec if !earlyFailedStage.contains(s.id) =>
        stagesByResult.getOrElseUpdate(s.resultOption, s)
      case _ =>
    }
    def isUnshared(stage: ExchangeQueryStageExec): Boolean =
      !stage.isMaterialized && !context.isSharedStageResult(stage.resultOption)
    stagesByResult.values.foreach { stage =>
      val reservation = context.withStageLifecycleLock {
        if (isUnshared(stage)) context.reserveStageCancellation(stage.resultOption) else None
      }
      reservation.foreach { cancellation =>
        try {
          withShuffleCancellationLock(stage) {
            if (context.withStageLifecycleLock(isUnshared(stage))) {
              try {
                stage.cancel("The shared CTE plan that created this query stage has failed.")
                context.withStageLifecycleLock {
                  removeStageFromCache(stage)
                }
              } catch {
                case NonFatal(t) =>
                  logError(log"Exception in cancelling query stage: " +
                    log"${MDC(QUERY_PLAN, stage.treeString)}", t)
              }
            }
          }
        } finally {
          context.withStageLifecycleLock {
            context.finishStageCancellation(stage.resultOption, cancellation)
          }
        }
      }
    }
  }

  /** Serialize shuffle eligibility and cancellation with the exchange's job submission. */
  private def withShuffleCancellationLock[T](
      stage: ExchangeQueryStageExec)(body: => T): T = stage match {
    case shuffleStage: ShuffleQueryStageExec => shuffleStage.shuffle.synchronized(body)
    case _ => body
  }

  /**
   * Broadcast cancellation cannot prevent its supplier from submitting another job afterward.
   * Delegating shuffles may conceal an already submitted job behind an empty futureAction, and
   * submitted shuffle cancellation is asynchronous, so removing its files can race map writers.
   */
  private def canCancelStage(stage: ExchangeQueryStageExec): Boolean = stage match {
    case _: BroadcastQueryStageExec => false
    case shuffleStage: ShuffleQueryStageExec =>
      val shuffle = shuffleStage.shuffle
      val submitted = shuffle.futureAction.get().isDefined
      (shuffle.isInstanceOf[ShuffleExchangeExec] || submitted) &&
        (!submitted || context.qe.shuffleCleanupMode != RemoveShuffleFiles)
    case _ => true
  }

  /** Opaque delegated shuffles can conceal submitted jobs and their required cleanup IDs. */
  private def canTrackObsoleteStageFailure(stage: ExchangeQueryStageExec): Boolean = stage match {
    case shuffleStage: ShuffleQueryStageExec =>
      shuffleStage.shuffle.isInstanceOf[ShuffleExchangeExec] ||
        shuffleStage.shuffle.futureAction.get().isDefined
    case _ => true
  }

  /** Never hide fatal stage failures, even when their stage was cancelled as obsolete. */
  private def shouldIgnoreObsoleteStageFailure(
      stage: QueryStageExec,
      error: Throwable,
      obsoleteCancelledStageIds: scala.collection.Set[Int]): Boolean = {
    !error.isInstanceOf[SparkFatalException] && NonFatal(error) &&
      (obsoleteCancelledStageIds.contains(stage.id) || ignoreFailedObsoleteStageFailure(stage))
  }

  /**
   * Suppress an uncancelled obsolete stage's later failure only while its result remains private
   * and absent from the current physical plan. This covers failed cancellation and stages whose
   * cancellation would be unsafe. Reused stages must still fail their consumers; otherwise, the
   * failed cache entry can now be safely discarded.
   *
   * A dropped [[CTEReuseQueryStageExec]] is keyed by its own stage id: every reference to the CTE
   * that the current plan still reads is a stage of its own and reports the same failure through
   * its own event, so a CTE the query still needs still fails it.
   */
  private def ignoreFailedObsoleteStageFailure(stage: QueryStageExec): Boolean = stage match {
    case _: CTEReuseQueryStageExec =>
      context.withStageLifecycleLock {
        uncancelledObsoleteStageIds.remove(stage.id) && !currentPhysicalPlan.exists {
          case retainedStage: QueryStageExec => retainedStage.id == stage.id
          case _ => false
        }
      }
    case exchangeStage: ExchangeQueryStageExec =>
      context.withStageLifecycleLock {
        if (!uncancelledObsoleteStageIds.remove(stage.id)) {
          false
        } else {
          val stillReferenced = currentPhysicalPlan.exists {
            case retainedStage: QueryStageExec =>
              retainedStage.id == stage.id || retainedStage.resultOption.eq(stage.resultOption)
            case _ => false
          }
          if (!stillReferenced && !context.isSharedStageResult(stage.resultOption)) {
            recordSubmittedShuffleIds(exchangeStage)
            removeStageFromCache(exchangeStage)
            true
          } else {
            false
          }
        }
      }
    case _ => false
  }

  /** Record only submitted shuffles, avoiding initialization of an unsubmitted lazy dependency. */
  private def recordSubmittedShuffleIds(stage: ExchangeQueryStageExec): Unit = {
    def record(shuffle: ShuffleExchangeLike): Unit = {
      if (shuffle.futureAction.get().isDefined) {
        context.shuffleIds.put(shuffle.shuffleId, true)
      }
    }
    stage match {
      // A reuse instance wraps its exchange in ReusedExchangeExec, which is a leaf node.
      case shuffleStage: ShuffleQueryStageExec => record(shuffleStage.shuffle)
      case _ =>
        stage.plan.foreach {
          case shuffle: ShuffleExchangeLike => record(shuffle)
          case _ =>
        }
    }
  }

  /** Remove the exact canonical exchange-cache entry only when it still owns this result. */
  private def removeStageFromCache(stage: ExchangeQueryStageExec): Unit = {
    val cacheKey = stage.plan.canonicalized
    context.stageCache.get(cacheKey).foreach { cachedStage =>
      if (cachedStage.resultOption.eq(stage.resultOption)) {
        context.stageCache.remove(cacheKey)
      }
    }
  }

  // Use a lazy val to avoid this being called more than once.
  @transient private lazy val finalPlanUpdate: Unit = {
    // Do final plan update after result stage has materialized.
    if (shouldUpdatePlan) {
      getExecutionId.foreach(onUpdatePlan(_, Seq.empty))
    }
    logOnLevel(log"Final plan:\n${MDC(QUERY_PLAN, currentPhysicalPlan)}")
  }

  override def executeCollect(): Array[InternalRow] = {
    withFinalPlanUpdate(_.executeCollect())
  }

  override def executeTake(n: Int): Array[InternalRow] = {
    withFinalPlanUpdate(_.executeTake(n))
  }

  override def executeTail(n: Int): Array[InternalRow] = {
    withFinalPlanUpdate(_.executeTail(n))
  }

  override def doExecute(): RDD[InternalRow] = {
    withFinalPlanUpdate(_.execute())
  }

  override def doExecuteColumnar(): RDD[ColumnarBatch] = {
    withFinalPlanUpdate(_.executeColumnar())
  }

  override def doExecuteBroadcast[T](): broadcast.Broadcast[T] = {
    withFinalPlanUpdate { finalPlan =>
      assert(finalPlan.isInstanceOf[BroadcastQueryStageExec])
      finalPlan.doExecuteBroadcast()
    }
  }

  protected override def stringArgs: Iterator[Any] = Iterator(s"isFinalPlan=$isFinalPlan")

  override def generateTreeString(
      depth: Int,
      lastChildren: java.util.ArrayList[Boolean],
      append: String => Unit,
      verbose: Boolean,
      prefix: String = "",
      addSuffix: Boolean = false,
      maxFields: Int,
      printNodeId: Boolean,
      printOutputColumns: Boolean,
      indent: Int = 0): Unit = {
    super.generateTreeString(
      depth,
      lastChildren,
      append,
      verbose,
      prefix,
      addSuffix,
      maxFields,
      printNodeId,
      printOutputColumns,
      indent)
    if (currentPhysicalPlan.fastEquals(initialPlan)) {
      lastChildren.add(true)
      currentPhysicalPlan.generateTreeString(
        depth + 1,
        lastChildren,
        append,
        verbose,
        prefix = "",
        addSuffix = false,
        maxFields,
        printNodeId,
        printOutputColumns,
        indent)
      lastChildren.remove(lastChildren.size() - 1)
    } else {
      generateTreeStringWithHeader(
        if (isFinalPlan) "Final Plan" else "Current Plan",
        currentPhysicalPlan,
        depth,
        append,
        verbose,
        maxFields,
        printNodeId,
        printOutputColumns)
      generateTreeStringWithHeader(
        "Initial Plan",
        initialPlan,
        depth,
        append,
        verbose,
        maxFields,
        printNodeId,
        printOutputColumns)
    }
  }

  private def generateTreeStringWithHeader(
      header: String,
      plan: SparkPlan,
      depth: Int,
      append: String => Unit,
      verbose: Boolean,
      maxFields: Int,
      printNodeId: Boolean,
      printOutputColumns: Boolean): Unit = {
    append("   ".repeat(depth))
    append(s"+- == $header ==\n")
    plan.generateTreeString(
      0,
      new java.util.ArrayList(),
      append,
      verbose,
      prefix = "",
      addSuffix = false,
      maxFields,
      printNodeId,
      printOutputColumns,
      indent = depth + 1)
  }

  override def hashCode(): Int = inputPlan.hashCode()

  override def equals(obj: Any): Boolean = {
    if (!obj.isInstanceOf[AdaptiveSparkPlanExec]) {
      return false
    }

    this.inputPlan == obj.asInstanceOf[AdaptiveSparkPlanExec].inputPlan
  }

  /**
   * We separate stage creation of result and non-result stages because there are several edge cases
   * of result stage creation:
   * - existing ResultQueryStage created in previous `withFinalPlanUpdate`.
   * - the root node is a non-result query stage and we have to create query result stage on top of
   *   it.
   * - we create a non-result query stage as root node and the stage is immediately materialized
   *   due to stage resue, therefore we have to create a result stage right after.
   *
   * This method wraps around `createNonResultQueryStages`, the general logic is:
   * - Early return if ResultQueryStageExec already created before.
   * - Create non result query stage if possible.
   * - Try to create result query stage when there is no new non-result query stage created and all
   *   stages are materialized.
   */
  private def createQueryStages(
      resultHandler: SparkPlan => Any,
      plan: SparkPlan,
      firstRun: Boolean,
      skipResultStage: Boolean = false): CreateStageResult = {
    plan match {
      // 1. ResultQueryStageExec is already created, no need to create non-result stages
      case resultStage @ ResultQueryStageExec(_, optimizedPlan, _) =>
        assertStageNotFailed(resultStage)
        if (firstRun) {
          // There is already an existing ResultQueryStage created in previous `withFinalPlanUpdate`
          // e.g, when we do `df.collect` multiple times. Here we create a new result stage to
          // execute it again, as the handler function can be different.
          // Only regular jobs can recover a barrier whose files a prior action cleaned up.
          val missing = optimizedPlan.exists {
            case q: ShuffleQueryStageExec =>
              q.shuffle.containsTag(PipelinedExchangePlacementPolicy.barrier) &&
                !PipelinedExchangePlacementPolicy.hasOutputs(q)
            case _ => false
          }
          val nextPlan = if (missing) optimizedPlan.transformDown {
            case s: ShuffleExchangeExec if s.pipelined =>
              val r = s.copy(pipelined = false)
              r.copyTagsFrom(s)
              r
          } else optimizedPlan
          val newResultStage = ResultQueryStageExec(currentStageId, nextPlan, resultHandler)
          currentStageId += 1
          setLogicalLinkForNewQueryStage(newResultStage, optimizedPlan)
          CreateStageResult(newPlan = newResultStage,
            allChildStagesMaterialized = false,
            newStages = Seq(newResultStage))
        } else {
          // We will hit this branch after we've created result query stage in the AQE loop, we
          // should do nothing.
          CreateStageResult(newPlan = resultStage,
            allChildStagesMaterialized = resultStage.isMaterialized,
            newStages = Seq.empty)
        }
      case _ =>
        // 2. Create non result query stage
        val result = createNonResultQueryStages(plan)
        var allNewStages = result.newStages
        var newPlan = result.newPlan
        var allChildStagesMaterialized = result.allChildStagesMaterialized
        // 3. Create result stage (unless the caller only wants non-result stages materialized).
        if (!skipResultStage && allNewStages.isEmpty && allChildStagesMaterialized) {
          val resultStage = newResultQueryStage(resultHandler, newPlan)
          newPlan = resultStage
          allChildStagesMaterialized = false
          allNewStages :+= resultStage
        }
        CreateStageResult(
          newPlan = newPlan,
          allChildStagesMaterialized = allChildStagesMaterialized,
          newStages = allNewStages)
    }
  }

  /**
   * This method is called recursively to traverse the plan tree bottom-up and create a new query
   * stage or try reusing an existing stage if the current node is an [[Exchange]] node and all of
   * its child stages have been materialized.
   *
   * With each call, it returns:
   * 1) The new plan replaced with [[QueryStageExec]] nodes where new stages are created.
   * 2) Whether the child query stages (if any) of the current node have all been materialized.
   * 3) A list of the new query stages that have been created.
   */
  private def createNonResultQueryStages(plan: SparkPlan): CreateStageResult = plan match {
    case re: CTEReuseExchange =>
      // `PlanCTEReuse` (a preprocessing rule) builds and registers the shared inner AQE for every
      // cteId before stage creation, so the registry must already hold it -- a miss is a planning
      // bug. The registry lives on the shared `AdaptiveExecutionContext`, so nested / re-plan paths
      // that drop `PlanCTEReuse` still find the entry registered by the outer initial run.
      val innerAQE = context.cteAQERegistry.getOrElse(re.cteId,
        throw SparkException.internalError(
          s"No inner AQE registered for CTE cteId=${re.cteId}; PlanCTEReuse must run first."))
      // Pass this reference's `output` so the stage remaps the shared inner AQE's (primary
      // reference's) attribute ids into this reference's id space, as aliased references need,
      // and the reference's canonical form so the stage keeps its identity.
      val stage = CTEReuseQueryStageExec(currentStageId, innerAQE, re.output, re.canonicalized)
      currentStageId += 1
      setLogicalLinkForNewQueryStage(stage, re)
      val isMaterialized = stage.isMaterialized
      CreateStageResult(
        newPlan = stage,
        allChildStagesMaterialized = isMaterialized,
        newStages = if (isMaterialized) Seq.empty else Seq(stage))

    // A pipelined shuffle exchange must NOT be promoted to a query stage: a pipelined
    // producer cannot materialize on its own (its consumer must be gang-scheduled with it;
    // the DAGScheduler rejects a map-stage job over a pipelined dependency outright).
    // Instead it stays inline and executes inside the final result job, whose shape the
    // scheduler accepts as a fully-materialized regular prefix (the stages created below
    // here) plus a pipelined suffix group. Recurse through it so child stages still
    // materialize normally.
    case s: ShuffleExchangeExec if s.pipelined =>
      val result = createNonResultQueryStages(s.child)
      CreateStageResult(
        newPlan = s.withNewChildren(Seq(result.newPlan)),
        allChildStagesMaterialized = result.allChildStagesMaterialized,
        newStages = result.newStages)

    case e: Exchange =>
      // First have a quick check in the `stageCache` without having to traverse down the node.
      val reusedStage = if (conf.exchangeReuseEnabled) {
        withStageCacheEntry(e.canonicalized) {
          _.map { existingStage =>
            reuseQueryStage(existingStage, e)
          }
        }
      } else {
        None
      }

      reusedStage match {
        case Some(stage) =>
          val isMaterialized = stage.isMaterialized
          CreateStageResult(
            newPlan = stage,
            allChildStagesMaterialized = isMaterialized,
            newStages = if (isMaterialized) Seq.empty else Seq(stage))

        case None =>
          val result = createNonResultQueryStages(e.child)
          val newPlan = e.withNewChildren(Seq(result.newPlan)).asInstanceOf[Exchange]
          // Create a query stage only when all the child query stages are ready.
          if (result.allChildStagesMaterialized) {
            var newStage = newQueryStage(newPlan).asInstanceOf[ExchangeQueryStageExec]
            if (conf.exchangeReuseEnabled) {
              // Check the `stageCache` again for reuse. If a match is found, ditch the new stage
              // and reuse the existing stage found in the `stageCache`, otherwise update the
              // `stageCache` with the new stage.
              val cacheKey = newStage.plan.canonicalized
              withStageCacheEntry(cacheKey) {
                case Some(queryStage) =>
                  newStage = reuseQueryStage(queryStage, e)
                case None =>
                  context.registerStageOwner(newStage.resultOption, this)
                  recordStageId(newStage)
                  context.stageCache.put(cacheKey, newStage)
              }
            }
            val isMaterialized = newStage.isMaterialized
            CreateStageResult(
              newPlan = newStage,
              allChildStagesMaterialized = isMaterialized,
              newStages = if (isMaterialized) Seq.empty else Seq(newStage))
          } else {
            CreateStageResult(newPlan = newPlan,
              allChildStagesMaterialized = false, newStages = result.newStages)
          }
      }

    case i: InMemoryTableScanLike =>
      // Each scan needs its own output and predicates even when it shares the cache build.
      val newStage = newQueryStage(i)
      CreateStageResult(
        newPlan = newStage,
        allChildStagesMaterialized = false,
        newStages = Seq(newStage))

    case q: QueryStageExec =>
      assertStageNotFailed(q)
      CreateStageResult(newPlan = q,
        allChildStagesMaterialized = q.isMaterialized, newStages = Seq.empty)

    case _ =>
      if (plan.children.isEmpty) {
        CreateStageResult(newPlan = plan, allChildStagesMaterialized = true, newStages = Seq.empty)
      } else {
        val results = plan.children.map(createNonResultQueryStages)
        CreateStageResult(
          newPlan = plan.withNewChildren(results.map(_.newPlan)),
          allChildStagesMaterialized = results.forall(_.allChildStagesMaterialized),
          newStages = results.flatMap(_.newStages))
      }
  }

  /** Wait for cancellation of this result without blocking unrelated exchange-cache access. */
  @scala.annotation.tailrec
  private def withStageCacheEntry[T](
      cacheKey: SparkPlan)(
      useStage: Option[ExchangeQueryStageExec] => T): T = {
    val result: Either[CompletableFuture[Unit], T] = context.withStageLifecycleLock {
      val cachedStage = context.stageCache.get(cacheKey)
      cachedStage.flatMap(stage => context.pendingStageCancellation(stage.resultOption)) match {
        case Some(cancellation) => Left(cancellation)
        case None => Right(useStage(cachedStage))
      }
    }
    result match {
      case Left(cancellation) =>
        cancellation.join()
        withStageCacheEntry(cacheKey)(useStage)
      case Right(value) => value
    }
  }

  private def newResultQueryStage(
      resultHandler: SparkPlan => Any,
      plan: SparkPlan): ResultQueryStageExec = {
    // Run the final plan when there's no more unfinished stages.
    val optimizedRootPlan = applyPhysicalRules(
      optimizeQueryStage(plan, isFinalStage = true),
      postStageCreationRules(supportsColumnar),
      "AQE Post Stage Creation")
    val resultStage = ResultQueryStageExec(currentStageId, optimizedRootPlan, resultHandler)
    currentStageId += 1
    setLogicalLinkForNewQueryStage(resultStage, plan)
    resultStage
  }

  private def newQueryStage(plan: SparkPlan): QueryStageExec = {
    val queryStage = plan match {
      case e: Exchange =>
        val optimized = e.withNewChildren(Seq(optimizeQueryStage(e.child, isFinalStage = false)))
        val newPlan = applyPhysicalRules(
          optimized,
          postStageCreationRules(outputsColumnar = plan.supportsColumnar),
          "AQE Post Stage Creation")
        if (e.isInstanceOf[ShuffleExchangeLike]) {
          if (!newPlan.isInstanceOf[ShuffleExchangeLike]) {
            throw SparkException.internalError(
              "Custom columnar rules cannot transform shuffle node to something else.")
          }
          ShuffleQueryStageExec(currentStageId, newPlan, e.canonicalized)
        } else {
          assert(e.isInstanceOf[BroadcastExchangeLike])
          if (!newPlan.isInstanceOf[BroadcastExchangeLike]) {
            throw SparkException.internalError(
              "Custom columnar rules cannot transform broadcast node to something else.")
          }
          BroadcastQueryStageExec(currentStageId, newPlan, e.canonicalized)
        }
      case i: InMemoryTableScanLike =>
        // Apply `queryStageOptimizerRules` so that we can reuse subquery.
        // No need to apply `postStageCreationRules` for `InMemoryTableScanLike`
        // as it's a leaf node.
        val newPlan = optimizeQueryStage(i, isFinalStage = false)
        if (!newPlan.isInstanceOf[InMemoryTableScanLike]) {
          throw SparkException.internalError(
            "Custom AQE rules cannot transform table scan node to something else.")
        }
        TableCacheQueryStageExec(currentStageId, newPlan, context)
    }
    currentStageId += 1
    setLogicalLinkForNewQueryStage(queryStage, plan)
    queryStage
  }

  private def reuseQueryStage(
      existing: ExchangeQueryStageExec,
      exchange: Exchange): ExchangeQueryStageExec = {
    context.markSharedStageResult(existing.resultOption, this)
    val queryStage = existing.newReuseInstance(currentStageId, exchange.output)
    currentStageId += 1
    setLogicalLinkForNewQueryStage(queryStage, exchange)
    recordStageId(queryStage)
    queryStage
  }

  /** Track local reuse aliases whose materialization may report the same eventual failure. */
  private def recordStageId(stage: ExchangeQueryStageExec): Unit = {
    stageIdsByResult.getOrElseUpdate(stage.resultOption, mutable.LinkedHashSet.empty) += stage.id
  }

  /**
   * Set the logical node link of the `stage` as the corresponding logical node of the `plan` it
   * encloses. If an `plan` has been transformed from a `Repartition`, it should have `logicalLink`
   * available by itself; otherwise traverse down to find the first node that is not generated by
   * `EnsureRequirements`.
   */
  private def setLogicalLinkForNewQueryStage(stage: QueryStageExec, plan: SparkPlan): Unit = {
    val link = plan.getTagValue(TEMP_LOGICAL_PLAN_TAG).orElse(
      plan.logicalLink.orElse(plan.collectFirst {
        case p if p.containsTag(TEMP_LOGICAL_PLAN_TAG) =>
          p.getTagValue(TEMP_LOGICAL_PLAN_TAG).get
        case p if p.logicalLink.isDefined => p.logicalLink.get
      }))
    assert(link.isDefined)
    stage.setLogicalLink(link.get)
  }

  /**
   * For each query stage in `stagesToReplace`, find their corresponding logical nodes in the
   * `logicalPlan` and replace them with new [[LogicalQueryStage]] nodes.
   * 1. If the query stage can be mapped to an integral logical sub-tree, replace the corresponding
   *    logical sub-tree with a leaf node [[LogicalQueryStage]] referencing this query stage. For
   *    example:
   *        Join                   SMJ                      SMJ
   *      /     \                /    \                   /    \
   *    r1      r2    =>    Xchg1     Xchg2    =>    Stage1     Stage2
   *                          |        |
   *                          r1       r2
   *    The updated plan node will be:
   *                               Join
   *                             /     \
   *    LogicalQueryStage1(Stage1)     LogicalQueryStage2(Stage2)
   *
   * 2. Otherwise (which means the query stage can only be mapped to part of a logical sub-tree),
   *    replace the corresponding logical sub-tree with a leaf node [[LogicalQueryStage]]
   *    referencing to the top physical node into which this logical node is transformed during
   *    physical planning. For example:
   *     Agg           HashAgg          HashAgg
   *      |               |                |
   *    child    =>     Xchg      =>     Stage1
   *                      |
   *                   HashAgg
   *                      |
   *                    child
   *    The updated plan node will be:
   *    LogicalQueryStage(HashAgg - Stage1)
   */
  private def replaceWithQueryStagesInLogicalPlan(
      plan: LogicalPlan,
      stagesToReplace: Seq[QueryStageExec]): LogicalPlan = {
    var logicalPlan = plan
    stagesToReplace.foreach {
      case stage if currentPhysicalPlan.exists(_.eq(stage)) =>
        val logicalNodeOpt = stage.getTagValue(TEMP_LOGICAL_PLAN_TAG).orElse(stage.logicalLink)
        assert(logicalNodeOpt.isDefined)
        val logicalNode = logicalNodeOpt.get
        val physicalNode = currentPhysicalPlan.collectFirst {
          case p if p.eq(stage) ||
            p.getTagValue(TEMP_LOGICAL_PLAN_TAG).exists(logicalNode.eq) ||
            p.logicalLink.exists(logicalNode.eq) => p
        }
        assert(physicalNode.isDefined)
        // Set the temp link for those nodes that are wrapped inside a `LogicalQueryStage` node for
        // they will be shared and reused by different physical plans and their usual logical links
        // can be overwritten through re-planning processes.
        setTempTagRecursive(physicalNode.get, logicalNode)
        // Replace the corresponding logical node with LogicalQueryStage
        val newLogicalNode = LogicalQueryStage(logicalNode, physicalNode.get)
        val newLogicalPlan = logicalPlan.transformDown {
          case p if p.eq(logicalNode) => newLogicalNode
        }
        logicalPlan = newLogicalPlan

      case _ => // Ignore those earlier stages that have been wrapped in later stages.
    }
    logicalPlan
  }

  /**
   * Re-optimize and run physical planning on the current logical plan based on the latest stats.
   */
  private def reOptimize(logicalPlan: LogicalPlan): Option[(SparkPlan, LogicalPlan)] = {
    try {
      logicalPlan.invalidateStatsCache()
      val optimized = optimizer.execute(logicalPlan)
      val sparkPlan = context.session.sessionState.planner.plan(ReturnAnswer(optimized)).next()
      val newPlan = applyPhysicalRules(
        applyQueryPostPlannerStrategyRules(sparkPlan),
        preprocessingRules ++ queryStagePreparationRules,
        "AQE Replanning")

      // When both enabling AQE and DPP, `PlanAdaptiveDynamicPruningFilters` rule will
      // add the `BroadcastExchangeExec` node manually in the DPP subquery,
      // not through `EnsureRequirements` rule. Therefore, when the DPP subquery is complicated
      // and need to be re-optimized, AQE also need to manually insert the `BroadcastExchangeExec`
      // node to prevent the loss of the `BroadcastExchangeExec` node in DPP subquery.
      // Here, we also need to avoid to insert the `BroadcastExchangeExec` node when the newPlan is
      // already the `BroadcastExchangeExec` plan after apply the `LogicalQueryStageStrategy` rule.
      val finalPlan = inputPlan match {
        case b: BroadcastExchangeLike
          if (!newPlan.isInstanceOf[BroadcastExchangeLike]) => b.withNewChildren(Seq(newPlan))
        case _ => newPlan
      }

      Some((finalPlan, optimized))
    } catch {
      case e: InvalidAQEPlanException[_] =>
        logOnLevel(log"Re-optimize - ${MDC(ERROR, e.getMessage())}:\n" +
          log"${MDC(QUERY_PLAN, e.plan)}")
        None
    }
  }

  /**
   * Recursively set `TEMP_LOGICAL_PLAN_TAG` for the current `plan` node.
   */
  private def setTempTagRecursive(plan: SparkPlan, logicalPlan: LogicalPlan): Unit = {
    plan.setTagValue(TEMP_LOGICAL_PLAN_TAG, logicalPlan)
    plan.children.foreach(c => setTempTagRecursive(c, logicalPlan))
  }

  /**
   * Unset all `TEMP_LOGICAL_PLAN_TAG` tags.
   */
  private def cleanUpTempTags(plan: SparkPlan): Unit = {
    plan.foreach {
      case plan: SparkPlan if plan.containsTag(TEMP_LOGICAL_PLAN_TAG) =>
        plan.unsetTagValue(TEMP_LOGICAL_PLAN_TAG)
      case _ =>
    }
  }

  /**
   * Notify the listeners of the physical plan change.
   */
  private def onUpdatePlan(executionId: Long, newSubPlans: Seq[SparkPlan]): Unit = {
    if (!shouldUpdatePlan) {
      val newMetrics = newSubPlans.flatMap { p =>
        p.flatMap(_.metrics.values.map(m => SQLPlanMetric(m.name.get, m.id, m.metricType)))
      }
      context.session.sparkContext.listenerBus.post(SparkListenerSQLAdaptiveSQLMetricUpdates(
        executionId, newMetrics))
    } else {
      context.session.sparkContext.listenerBus.post(SparkListenerSQLAdaptiveExecutionUpdate(
        executionId,
        SQLExecution.planDescription(context.qe, conf.uiExplainMode),
        SparkPlanInfo.fromSparkPlan(context.qe.executedPlan)))
    }
  }

  private def assertStageNotFailed(stage: QueryStageExec): Unit = {
    if (stage.hasFailed) {
      throw stage.error.get().get match {
        case fatal: SparkFatalException => fatal.throwable
        case other => other
      }
    }
  }

  /**
   * Cancel all running stages with best effort and throw an Exception containing all stage
   * materialization errors and stage cancellation errors. A shared inner CTE plan cancels only
   * the stages that no other adaptive plan of its context reads (see
   * [[cancelUnsharedStagesOfFailedCTEPlan]]).
   */
  private def cleanUpAndThrowException(
       errors: Seq[Throwable],
       earlyFailedStage: Option[Int]): Unit = {
    if (isSharedCTEPlan) {
      cancelUnsharedStagesOfFailedCTEPlan(earlyFailedStage)
    } else {
      currentPhysicalPlan.foreach {
        // earlyFailedStage is the stage which failed before calling doMaterialize,
        // so we should avoid calling cancel on it to re-trigger the failure again.
        case s: ExchangeQueryStageExec if !earlyFailedStage.contains(s.id) =>
          try {
            s.cancel("The corresponding SQL query has failed.")
          } catch {
            case NonFatal(t) =>
              logError(log"Exception in cancelling query stage: " +
                log"${MDC(QUERY_PLAN, s.treeString)}", t)
          }
        case _ =>
      }
    }
    // Respect SparkFatalException which can be thrown by BroadcastExchangeExec
    val originalErrors = errors.map {
      case fatal: SparkFatalException => fatal.throwable
      case other => other
    }
    val e = if (originalErrors.size == 1) {
      originalErrors.head
    } else {
      val se = QueryExecutionErrors.multiFailuresInStageMaterializationError(originalErrors)
      originalErrors.tail.foreach(se.addSuppressed)
      se
    }
    throw e
  }
}

object AdaptiveSparkPlanExec {
  private[adaptive] val executionContext = ExecutionContext.fromExecutorService(
    ThreadUtils.newDaemonCachedThreadPool("QueryStageCreator", 16))

  // A separate pool for CTE-reuse inner AQEs. Each inner AQE's `materialize()` blocks a pool
  // thread waiting on its child stages, so CTE inner AQEs get their own pool (sized by
  // CTE_MATERIALIZATION_MAX_THREAD_THRESHOLD) to keep those waits off the 16-thread
  // `QueryStageCreator` pool. This pool is bounded too: a nested CTE's inner AQE also needs a
  // thread from it while its parent's thread waits, so with a small threshold or many concurrent
  // parents nested CTE materialization can still exhaust it and hang.
  // TODO: give nested CTE materialization a progress guarantee, for example by running a nested
  // inner AQE on its waiting parent's thread, instead of relying on the pool size.
  private[adaptive] val cteExecutionContext = ExecutionContext.fromExecutorService(
    ThreadUtils.newDaemonCachedThreadPool("CTEReuseInnerAQE",
      SQLConf.get.getConf(StaticSQLConf.CTE_MATERIALIZATION_MAX_THREAD_THRESHOLD)))

  /**
   * The temporary [[LogicalPlan]] link for query stages.
   *
   * Physical nodes wrapped in a [[LogicalQueryStage]] can be shared among different physical plans
   * and thus their usual logical links can be overwritten during query planning, leading to
   * situations where those nodes point to a new logical plan and the rest point to the current
   * logical plan. In this case we use temp logical links to make sure we can always trace back to
   * the original logical links until a new physical plan is adopted, by which time we can clear up
   * the temp logical links.
   */
  val TEMP_LOGICAL_PLAN_TAG = TreeNodeTag[LogicalPlan]("temp_logical_plan")

  /**
   * Apply a list of physical operator rules on a [[SparkPlan]].
   */
  def applyPhysicalRules(
      plan: SparkPlan,
      rules: Seq[Rule[SparkPlan]],
      batchName: String): SparkPlan = {
    new QueryExecution.PhysicalRuleExecutor(batchName, rules).execute(plan)
  }
}

/**
 * The execution context shared between the main query and all sub-queries.
 */
case class AdaptiveExecutionContext(session: SparkSession, qe: QueryExecution) {
  /**
   * Whether the query contains an adaptive subquery. Derived from the pre-preparation physical
   * plan, which still carries the subquery expressions, so it does not depend on `apply` running
   * before the first adaptive plan is built.
   */
  lazy val queryContainsSubqueries: Boolean =
    qe.sparkPlan.containsAnyPattern(PlanAdaptiveSubqueries.patterns: _*)

  /**
   * The subquery-reuse map shared across the entire query.
   */
  val subqueryCache: TrieMap[SparkPlan, BaseSubqueryExec] =
    new TrieMap[SparkPlan, BaseSubqueryExec]()

  /**
   * The exchange-reuse map shared across the entire query, including sub-queries.
   */
  val stageCache: TrieMap[SparkPlan, ExchangeQueryStageExec] =
    new TrieMap[SparkPlan, ExchangeQueryStageExec]()

  // A cache build reads the entire base RDD, independent of scan projections and predicates.
  // Share a single cache build per RDD within the query, even if the cache
  // cannot be fully populated (e.g. MEMORY_ONLY under memory pressure).
  // Missing partitions are recomputed on demand by the underlying RDD.
  // A rebuilt cache gets a new RDD id and therefore a new build job.
  private[adaptive] val cacheBuilds = new ConcurrentHashMap[Int, Future[Unit]]()

  /**
   * Registry of the shared inner [[AdaptiveSparkPlanExec]] for each reused CTE, keyed by `cteId`.
   * Populated by `PlanCTEReuse` (AQE on): all references to one CTE wrap the same inner AQE so the
   * CTE body is materialized once and shared. Shared across the main query and its sub-queries.
   */
  val cteAQERegistry: TrieMap[Long, AdaptiveSparkPlanExec] =
    new TrieMap[Long, AdaptiveSparkPlanExec]()

  private val stageLifecycleLock = new Object

  /**
   * Serialize exchange-cache lookup, reuse, and cancellation reservations across subqueries.
   * Blocking cancellation and waits for a particular result happen outside this query-wide lock.
   */
  private[adaptive] def withStageLifecycleLock[T](body: => T): T = {
    stageLifecycleLock.synchronized(body)
  }

  /** Stage-scoped reservations keep a cancelling result cached without blocking other stages. */
  private val stageCancellationReservations =
    new ConcurrentHashMap[AtomicReference[Option[Any]], CompletableFuture[Unit]]()

  /** Claim a result before waiting for its shuffle monitor or cancelling its exchange. */
  private[adaptive] def reserveStageCancellation(
      resultOption: AtomicReference[Option[Any]]): Option[CompletableFuture[Unit]] = {
    val cancellation = new CompletableFuture[Unit]()
    if (stageCancellationReservations.putIfAbsent(resultOption, cancellation) == null) {
      Some(cancellation)
    } else {
      None
    }
  }

  /** Return the cancellation that a potential consumer of this particular result must await. */
  private[adaptive] def pendingStageCancellation(
      resultOption: AtomicReference[Option[Any]]): Option[CompletableFuture[Unit]] = {
    Option(stageCancellationReservations.get(resultOption))
  }

  /** Publish the final cache state before allowing consumers of this result to retry lookup. */
  private[adaptive] def finishStageCancellation(
      resultOption: AtomicReference[Option[Any]],
      cancellation: CompletableFuture[Unit]): Unit = {
    stageCancellationReservations.remove(resultOption, cancellation)
    cancellation.complete(())
  }

  /**
   * The adaptive plan that first cached each result. Identity, rather than case-class equality,
   * distinguishes independently planned subqueries with equivalent physical input plans.
   */
  private val stageResultOwners =
    new ConcurrentHashMap[AtomicReference[Option[Any]], AdaptiveSparkPlanExec]()

  /** Record the original owner atomically with exchange-cache insertion. */
  private[adaptive] def registerStageOwner(
      resultOption: AtomicReference[Option[Any]], owner: AdaptiveSparkPlanExec): Unit = {
    stageResultOwners.putIfAbsent(resultOption, owner)
  }

  /**
   * Results reused by another adaptive plan in this execution context. Cross-plan protection
   * remains for the context's lifetime; aliases within one plan are not considered shared.
   */
  private val sharedStageResults =
    new ConcurrentHashMap[AtomicReference[Option[Any]], Boolean]()

  /** Conservatively protect a result whose owner is unknown or whose protection is test-forced. */
  private[adaptive] def markSharedStageResult(resultOption: AtomicReference[Option[Any]]): Unit = {
    sharedStageResults.put(resultOption, true)
  }

  /** Conservatively protect a result with unknown ownership or reuse by another adaptive plan. */
  private[adaptive] def markSharedStageResult(
      resultOption: AtomicReference[Option[Any]], owner: AdaptiveSparkPlanExec): Unit = {
    val originalOwner = stageResultOwners.get(resultOption)
    if (originalOwner == null || (originalOwner ne owner)) {
      markSharedStageResult(resultOption)
    }
  }

  /** Return whether this result is conservatively protected from obsolete-stage cancellation. */
  private[adaptive] def isSharedStageResult(resultOption: AtomicReference[Option[Any]]): Boolean = {
    sharedStageResults.containsKey(resultOption)
  }

  val shuffleIds: ConcurrentHashMap[Int, Boolean] = new ConcurrentHashMap[Int, Boolean]()
}

/**
 * The event type for stage materialization.
 */
sealed trait StageMaterializationEvent

/**
 * The materialization of a query stage completed with success.
 */
case class StageSuccess(stage: QueryStageExec, result: Any) extends StageMaterializationEvent

/**
 * The materialization of a query stage hit an error and failed.
 */
case class StageFailure(stage: QueryStageExec, error: Throwable) extends StageMaterializationEvent
