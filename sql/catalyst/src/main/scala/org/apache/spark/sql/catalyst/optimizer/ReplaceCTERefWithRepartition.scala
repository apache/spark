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

package org.apache.spark.sql.catalyst.optimizer

import scala.collection.mutable

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.analysis.DeduplicateRelations
import org.apache.spark.sql.catalyst.expressions.{Alias, SubqueryExpression}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.plans.physical.HashPartitioning
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.{CTE, FORCE_SKIP_INLINE_CTE_DEF,
  PLAN_EXPRESSION}
import org.apache.spark.sql.internal.SQLConf

/**
 * Replaces CTE references that have not been previously inlined with repartition operations
 * which will then be planned as shuffles and reused across different reference points.
 *
 * A definition marked `forceSkipInline` that a batch query references at least twice is lowered,
 * when [[SQLConf.REPLACE_CTE_REF_WITH_CTE_REUSE]] is on, to a plan-reuse
 * [[RepartitionByExpression]] (a nonzero `repartitionId` shared by every copy of the definition),
 * which [[ReplaceRepartitionWithCTEReuse]] then seals into [[CTEReuseRelation]]s. With AQE on, the
 * body is then materialized once; with AQE off, the sealed copies are deduplicated by exchange
 * reuse on a best-effort basis (see [[ReplaceRepartitionWithCTEReuse]]). References are counted
 * by the copies of the plan that holds them: a reference inside the body of a definition that is
 * not sealed counts once per copy of that body, a reference inside a sealed definition, whose body
 * all of its references share, counts once, and a reference inside a definition that nothing
 * reads counts zero. A definition that the plan reads but that is not sealed on its own, such as a
 * forced definition read only once or an ordinary retained or MATERIALIZED CTE, is sealed together
 * with a sealed definition when its deterministic body, lowered as a sealed root, is canonically
 * equal to that definition's root: it then shares that body's plan-reuse id, so the body is still
 * computed once, as canonical exchange reuse did for their plain repartitions (see
 * `LoweringContext.unsealedTwins`). Likewise, such a definition, deterministic or not, that the
 * body of a sealed forced definition only selects and that the plan also reads outside that body
 * is sealed together with the forced definition, so the two share its single shuffle, unless the
 * forced definition pins its partitioning through `forcePartitioning`: the pin's repartition over
 * the selected root is a shuffle the pin requires. A second lowering pass seals these twins; when
 * sealing them changes a twin's root so that it no longer shares the plan-reuse id of a
 * definition sealed on its own, a third pass seals them while it also keeps sealed every
 * definition the first pass sealed, and when a twin still does not share such an id, `apply`
 * keeps the first lowering, in which no twin of the query is sealed. Every other definition,
 * including every definition of a streaming query and every definition with a copy inside the
 * recursive term of a recursive CTE (see `sealedDefinitions`), keeps the plain lowering: a
 * repartition without a plan-reuse id, or no extra repartition when the body already repartitions
 * or hosts a merged scalar subquery. The one exception is a forced definition pinned through
 * `forcePartitioning` while the flag is on: it is repartitioned on its pin even when it is not
 * sealed.
 *
 * Note that this rule should be called at the very end of the optimization phase to best guarantee
 * that CTE repartition shuffles are reused.
 */
object ReplaceCTERefWithRepartition extends Rule[LogicalPlan] {

  override def apply(plan: LogicalPlan): LogicalPlan = plan match {
    case _: Subquery => plan
    case _ =>
      val (lowered, ctx) = lowerPlan(plan, twins = Set.empty, keepSealed = Set.empty)
      val twins = ctx.unsealedTwins
      if (twins.isEmpty) {
        lowered
      } else {
        // Lower again with the twins sealed too, so that each shares the plan-reuse id of the
        // sealed body it equals. Sealing a twin that the plan reads more than once lowers the
        // number of copies of the bodies it references, which can unseal a forced definition
        // referenced only inside the twin and so change the twin's own root. When a twin then no
        // longer shares the id of a definition sealed on its own, lower once more with every
        // definition the first lowering sealed kept sealed, so that the twin's root keeps the
        // ids it had when it was found equal to a sealed root, and keep the first lowering when
        // a twin still does not share such an id.
        val (relowered, twinCtx) = lowerPlan(plan, twins, keepSealed = Set.empty)
        if (twinCtx.twinsShareSealedIds(twins)) {
          relowered
        } else {
          val (kept, keptCtx) = lowerPlan(plan, twins, keepSealed = ctx.sealedIds)
          if (keptCtx.twinsShareSealedIds(twins)) kept else lowered
        }
      }
  }

  private def lowerPlan(
      plan: LogicalPlan,
      twins: Set[Long],
      keepSealed: Set[Long]): (LogicalPlan, LoweringContext) = {
    val (sealedIds, copies, unsealable) = sealedDefinitions(plan, twins, keepSealed)
    val ctx = new LoweringContext(sealedIds, copies, unsealable)
    (replaceWithRepartition(plan, mutable.HashMap.empty[Long, LogicalPlan], ctx), ctx)
  }

  /**
   * The ids of the definitions to seal for guaranteed reuse: with the reuse flag on and in a batch
   * query, each `forceSkipInline` definition whose body the lowered plan holds two or more copies
   * of, and each definition in `twins` (see `LoweringContext.unsealedTwins`) or in `keepSealed`
   * whose body the lowered plan holds at least one copy of. `keepSealed` holds the definitions an
   * earlier lowering of the plan sealed, which stay sealed when sealing the twins leaves one of
   * them a single copy (see `apply`). Streaming queries seal nothing, so the per-micro-batch
   * rewrites, such as the reseeding of random expressions, keep reaching every copy of a body.
   * For the same reason, a definition with a copy inside the recursive term of a recursive CTE,
   * read there or inside the body of such a definition, is not sealed anywhere in the plan, nor
   * sealed as a twin: `UnionLoopExec` rewrites that term before every iteration, reseeding its
   * random expressions and substituting the previous iteration's rows for the recursive
   * reference, and those rewrites do not reach the shared body of a [[CTEReuseRelation]]. Such a
   * definition keeps the plain lowering, or the repartition its pin requires, so its copies
   * outside that term are no longer guaranteed to share one materialization. A definition read
   * inside the anchor of a recursive CTE is sealed together with its copies elsewhere, which keeps
   * those copies sharing one materialization, but its copy in the anchor is materialized apart:
   * `UnionLoopExec` runs the anchor in QueryExecutions of its own, which do not share the query's
   * materialization of that body (see the `UnionLoop` case below). Also returns the
   * number of copies of every definition's body in the lowered plan, and the definitions with a
   * copy inside a recursive term (both empty when the plan is streaming, the reuse flag is off,
   * or the plan has no `forceSkipInline` definition).
   */
  private def sealedDefinitions(
      plan: LogicalPlan,
      twins: Set[Long],
      keepSealed: Set[Long]): (Set[Long], Map[Long, Int], Set[Long]) = {
    // A plan with no forced definition, inside subqueries included, has nothing to seal. The flag
    // and the tree pattern are checked first because `isStreaming` walks the plan.
    if (!conf.getConf(SQLConf.REPLACE_CTE_REF_WITH_CTE_REUSE) ||
        !plan.containsPattern(FORCE_SKIP_INLINE_CTE_DEF) || plan.isStreaming) {
      return (Set.empty, Map.empty, Set.empty)
    }
    // For each reference, the definition whose body holds it (None for the main query), counted
    // across the main query, its subqueries and every definition's body. Also records each
    // definition with a reference inside the recursive term of a recursive CTE.
    val defs = mutable.HashMap.empty[Long, CTERelationDef]
    val refsByDef = mutable.HashMap.empty[Long, mutable.HashMap[Option[Long], Int]]
    val readInRecursiveTerm = mutable.HashSet.empty[Long]
    def collect(p: LogicalPlan, enclosing: Option[Long], inRecursiveTerm: Boolean): Unit = {
      if (p.containsPattern(CTE)) {
        p match {
          case d: CTERelationDef =>
            defs(d.id) = d
            // The copies of a body are where its definition's references are, so whether they
            // sit inside a recursive term follows from those references (see `unsealable`).
            collect(d.child, Some(d.id), inRecursiveTerm = false)
          case ref: CTERelationRef =>
            val counts = refsByDef.getOrElseUpdate(ref.cteId, mutable.HashMap.empty)
            counts(enclosing) = counts.getOrElse(enclosing, 0) + 1
            if (inRecursiveTerm) readInRecursiveTerm += ref.cteId
          case u: UnionLoop =>
            // The recursion is rewritten and run again in every iteration. The anchor is not
            // rewritten, so its copies are counted with the query's other copies, but
            // `UnionLoopExec` plans and runs it through `Dataset.ofRows` in QueryExecutions of
            // its own, which neither see the query's shared inner adaptive plans nor take part in
            // its exchange reuse, so a sealed copy in the anchor reads a materialization of its
            // own.
            // TODO: share a sealed body's materialization between the query and the
            // QueryExecutions in which `UnionLoopExec` runs a recursive CTE's anchor.
            collect(u.anchor, enclosing, inRecursiveTerm)
            collect(u.recursion, enclosing, inRecursiveTerm = true)
          case _ =>
            p.children.foreach(collect(_, enclosing, inRecursiveTerm))
            p.expressions.foreach(_.foreach {
              case s: SubqueryExpression => collect(s.plan, enclosing, inRecursiveTerm)
              case _ =>
            })
        }
      }
    }
    collect(plan, None, inRecursiveTerm = false)

    // The definitions with a copy inside the recursive term of a recursive CTE: those read there,
    // and those read inside the body of such a definition, which is not sealed and so is copied
    // into that term too. None of them is sealed (see the method doc).
    val inRecursiveTermById = mutable.HashMap.empty[Long, Boolean]
    def hasCopyInRecursiveTerm(id: Long): Boolean = inRecursiveTermById.get(id) match {
      case Some(b) => b
      case None =>
        // A definition is only referenced by later definitions; guard against a cycle anyway.
        inRecursiveTermById(id) = false
        val b = readInRecursiveTerm.contains(id) ||
          refsByDef.get(id).exists(_.keysIterator.exists(_.exists(hasCopyInRecursiveTerm)))
        inRecursiveTermById(id) = b
        b
    }
    val unsealable = defs.keysIterator.filter(hasCopyInRecursiveTerm).toSet

    // The number of copies of each definition's body in the lowered plan. The body of a definition
    // that is not sealed is copied once per copy of each plan that references it; a sealed body is
    // materialized once, so the references inside it count once.
    val copies = mutable.HashMap.empty[Long, Int]
    val toSeal = mutable.HashSet.empty[Long]
    def copiesOf(enclosing: Option[Long]): Int = enclosing match {
      case None => 1
      case Some(id) =>
        val n = numCopies(id)
        if (toSeal.contains(id)) 1 else n
    }
    def numCopies(id: Long): Int = copies.get(id) match {
      case Some(n) => n
      case None =>
        // A definition only references earlier definitions; guard against a cycle anyway.
        copies(id) = 1
        val n = refsByDef.get(id).map(_.iterator.map { case (enclosing, count) =>
          count * copiesOf(enclosing)
        }.sum).getOrElse(0)
        copies(id) = n
        if (!unsealable.contains(id) &&
            ((n >= 2 && defs.get(id).exists(_.forceSkipInline)) ||
              (n >= 1 && (twins.contains(id) || keepSealed.contains(id))))) {
          toSeal += id
        }
        n
    }
    defs.keys.foreach(numCopies)
    (toSeal.toSet, copies.toMap, unsealable)
  }

  /**
   * Per-query state of the lowering: the definitions to seal, the number of copies of each
   * definition's body, the definition that lowered each root, and the plan-reuse id assigned to
   * each deterministic shared body, so that sealed definitions with canonically equal bodies are
   * materialized once, as canonical exchange reuse does for plain CTE repartitions. It also keeps
   * the root that each definition the plan reads but does not seal would be sealed with, so that
   * such a definition whose deterministic body equals a sealed body can share that body's single
   * materialization instead of computing it once more, and each such definition that the body of
   * a sealed definition only selects, so that it is sealed together with it (see
   * `unsealedTwins`). A definition in `unsealable`, which `sealedDefinitions` never seals, is
   * never recorded as a twin either.
   */
  private class LoweringContext(
      val sealedIds: Set[Long],
      copies: Map[Long, Int],
      unsealable: Set[Long]) {
    private val idByBody = mutable.HashMap.empty[LogicalPlan, Long]
    // The plan-reuse id each sealed definition's root was given.
    private val idByDef = mutable.HashMap.empty[Long, Long]
    // The root each definition that the plan reads but does not seal would be sealed with.
    private val unsealedRoots = mutable.LinkedHashMap.empty[Long, RepartitionByExpression]
    // The definitions, not sealed, whose lowered root is the inlined body of a sealed definition.
    private val selectedBySealed = mutable.LinkedHashSet.empty[Long]
    // The definition whose lowering produced each lowered plan, by identity. A definition whose
    // body only selects another definition lowers to that definition's plan object itself, which
    // keeps its first owner.
    private val ownerByLowering = new java.util.IdentityHashMap[LogicalPlan, java.lang.Long]()

    def shouldSeal(cteId: Long): Boolean = sealedIds.contains(cteId)

    def recordLowering(cteId: Long, lowered: LogicalPlan): Unit = {
      ownerByLowering.putIfAbsent(lowered, cteId)
    }

    /**
     * Whether `inlined`, the inlined body of the definition `cteId`, is the lowered plan of
     * another definition that is not sealed and whose body the lowered plan also holds outside
     * this definition. Stamping such a root with a plan-reuse id would give this definition's
     * copy a different canonical form than the other copies of that body, so they would no
     * longer share one shuffle.
     */
    def isRetainedElsewhere(cteId: Long, inlined: LogicalPlan): Boolean =
      retainedOwner(cteId, inlined).isDefined

    /**
     * Records the definition whose lowered root is `inlined`, the inlined body of the sealed
     * definition `cteId`, when `isRetainedElsewhere` holds, so that it is sealed together with
     * `cteId` (see `unsealedTwins`). Only a sealed definition records it: a definition that is not
     * sealed has no plan-reuse id for the other definition to share.
     */
    def recordSelectedBySealed(cteId: Long, inlined: LogicalPlan): Unit = {
      retainedOwner(cteId, inlined).filterNot(unsealable.contains).foreach(selectedBySealed += _)
    }

    private def retainedOwner(cteId: Long, inlined: LogicalPlan): Option[Long] = {
      Option(ownerByLowering.get(inlined)).map(_.longValue).filter { owner =>
        owner != cteId && !shouldSeal(owner) && copies.getOrElse(owner, 0) >= 2
      }
    }

    /**
     * Gives `root`, the sealed root of the definition `cteId`, its plan-reuse id. A plan can hold
     * one definition in several `WithCTE` copies, for example when it reads a view whose plan
     * defines a CTE twice, and each copy is lowered on its own. `sealedDefinitions` counts the
     * references of every copy as copies of one definition, so every copy of its root gets the id
     * of the first one, even when the root is not deterministic and `assignId` would mint a new
     * id for it.
     */
    def seal(cteId: Long, root: RepartitionByExpression): RepartitionByExpression = {
      val sealedRoot = idByDef.get(cteId) match {
        case Some(id) if !root.isForPlanReuse => root.withRepartitionId(id)
        case _ => assignId(root)
      }
      idByDef(cteId) = sealedRoot.repartitionId
      sealedRoot
    }

    /**
     * Records `root`, the root that the definition `cteId`, which is not sealed, would be sealed
     * with. Only a plan that seals a definition and reads `cteId` records it.
     */
    def recordUnsealed(cteId: Long, root: => RepartitionByExpression): Unit = {
      if (sealedIds.nonEmpty && copies.getOrElse(cteId, 0) >= 1 && !unsealable.contains(cteId)) {
        unsealedRoots(cteId) = root
      }
    }

    /**
     * The definitions that the plan reads but does not seal whose deterministic root, as it would
     * be sealed, is canonically equal to the root of a sealed definition. On the base lowering
     * their plain repartitions and the sealed definition's were canonically equal, so exchange
     * reuse computed the body once; the protected shuffle of a sealed body no longer matches a
     * plain one, so they must be sealed with it to keep that single computation. A root that
     * already carries a plan-reuse id, of a sealed definition the body only selects, already
     * shares it. A twin is found whichever definition comes first, because this is read after the
     * whole plan is lowered.
     *
     * The definitions recorded by `recordSelectedBySealed` are twins too, deterministic or not:
     * the sealed definition's body is that definition's own lowered root, not an equal copy of it,
     * so sealing it lets the sealed body keep its id (see `assignId`) and every reference of both
     * read one shuffle, where the first lowering shuffles its rows twice.
     */
    def unsealedTwins: Set[Long] = selectedBySealed.toSet ++ unsealedRoots.iterator.collect {
      case (cteId, root) if !root.isForPlanReuse && root.deterministic &&
          idByBody.contains(root.canonicalized) => cteId
    }

    /** Whether every one of `twins` shares the plan-reuse id of a definition sealed on its own. */
    def twinsShareSealedIds(twins: Set[Long]): Boolean = {
      val ownIds = idByDef.iterator.collect { case (cteId, id) if !twins.contains(cteId) => id }
        .toSet
      twins.forall(cteId => idByDef.get(cteId).exists(ownIds.contains))
    }

    private def assignId(root: RepartitionByExpression): RepartitionByExpression = {
      if (root.isForPlanReuse) {
        // The root already is the plan-reuse repartition of another shared definition that this
        // body merely selects (e.g. `SELECT * FROM other_cte`), so it shares that identity.
        root
      } else if (root.deterministic) {
        root.withRepartitionId(
          idByBody.getOrElseUpdate(root.canonicalized, RepartitionIdGenerator.newRepartitionId))
      } else {
        root.withRepartitionId(RepartitionIdGenerator.newRepartitionId)
      }
    }
  }

  private def canSkipExtraRepartition(p: LogicalPlan): Boolean = p match {
    // A coalesce does not shuffle, so the references would have no shuffle to share, and each of
    // them would run the body again.
    case Repartition(_, false, _) => false
    case _: RepartitionOperation => true
    case _: RebalancePartitions => true
    case _ => false
  }

  /**
   * The plain lowering of a CTE definition: no plan-reuse id, and no extra shuffle when the body
   * already repartitions or hosts a merged scalar subquery. Any other body gets its shuffle from
   * `sealableRoot`, which keeps the partition count of a coalesce at the top of the body.
   */
  private def plainLowering(cteDef: CTERelationDef, inlined: LogicalPlan): LogicalPlan = {
    if (canSkipExtraRepartition(inlined) || cteDef.underSubquery) {
      inlined
    } else {
      sealableRoot(inlined)
    }
  }

  /**
   * The root of a shared forced definition as one repartition that can carry the plan-reuse id.
   * A root that already plans to a single shuffle is converted to a [[RepartitionByExpression]]
   * that places rows as the original root does, instead of being wrapped in a second shuffle: a
   * shuffling [[Repartition]] becomes a round-robin repartition to its partition count, and a
   * [[RebalancePartitions]] a repartition on its keys, its partition count and its advisory
   * partition size. A converted root with one partition reports `SinglePartition`, where a
   * rebalance into one partition reports a hash partitioning on its keys, or a round-robin one
   * without keys. A converted rebalance gives up its adaptive coalescing and skew
   * splitting, because a CTE reuse shuffle keeps one frozen layout for all its consumers. A
   * coalesce root is wrapped in a repartition to its partition count, and any other root, such as
   * a merged-subquery body, in a round-robin repartition.
   *
   * The returned root is planned as a protected `LOCAL_SHUFFLE_FOR_CTE` shuffle, which
   * `EnsureRequirements` never removes. So a user hash repartition root that the body already
   * satisfies, such as `REPARTITION(k)` over `GROUP BY k`, stays as a shuffle of the CTE output,
   * where the base lowering let `EnsureRequirements` remove it: a forced CTE whose copies exchange
   * reuse already shared there shuffles its output one more time. The alternative, letting the
   * inner plan of a deterministic body materialize at the body's own last shuffle, would re-run
   * the operators above that shuffle once per consumer and need a second materialization shape
   * for the CTE reuse stage, while a non-deterministic body would still need the root shuffle. It
   * is not taken: the root shuffle is the one materialization point every reference reads.
   */
  private def sealableRoot(inlined: LogicalPlan): RepartitionByExpression = inlined match {
    case r: RepartitionByExpression => r
    case Repartition(numPartitions, true, child) =>
      RepartitionByExpression(Seq.empty, child, Some(numPartitions))
    case Repartition(numPartitions, false, _) =>
      RepartitionByExpression(Seq.empty, inlined, Some(numPartitions))
    case r: RebalancePartitions =>
      RepartitionByExpression(
        r.partitionExpressions, r.child, r.optNumPartitions, r.optAdvisoryPartitionSize)
    case _ =>
      RepartitionByExpression(Seq.empty, inlined, None)
  }

  private def lower(
      cteDef: CTERelationDef,
      inlined: LogicalPlan,
      ctx: LoweringContext): LogicalPlan = {
    // A pin is only honored for a `forceSkipInline` definition with guaranteed reuse enabled; with
    // the flag off, every definition keeps the plain lowering, so turning the flag off fully rolls
    // the feature back. A pin on a definition that is not `forceSkipInline` is ignored because
    // such a definition may be inlined by `InlineCTE` before this rule runs.
    val pinned =
      if (cteDef.forceSkipInline && conf.getConf(SQLConf.REPLACE_CTE_REF_WITH_CTE_REUSE)) {
        cteDef.forcePartitioning match {
          case Some(h: HashPartitioning) =>
            // A pinned partitioning materializes the CTE as a RepartitionByExpression on the
            // pinned expressions and partition count, whether or not it is sealed. It takes
            // precedence over `canSkipExtraRepartition`: the pin states the exact partitioning we
            // must produce.
            Some(RepartitionByExpression(h.expressions, inlined, Some(h.numPartitions)))
          case Some(other) =>
            // forcePartitioning is an internal dev API; only HashPartitioning is supported
            // today (see CTERelationDef.forcePartitioning).
            throw new UnsupportedOperationException(
              s"CTERelationDef.forcePartitioning supports only HashPartitioning, but got " +
                s"${other.getClass.getSimpleName}")
          case None => None
        }
      } else {
        None
      }
    // The root this definition carries the plan-reuse id on when it is sealed.
    def sealedRoot: RepartitionByExpression = pinned.getOrElse {
      if (ctx.isRetainedElsewhere(cteDef.id, inlined)) {
        // The body only selects another, unsealed definition that the plan also reads outside
        // this one, so `inlined` is that definition's lowered root, shared with its other copies.
        // A sealed definition records that definition as a twin, so `apply` lowers again with it
        // sealed under the id this one keeps. Until then, and in the lowering `apply` keeps when
        // that twin does not end up sharing the id, keep that root unchanged, so every copy of
        // the other body still plans to one shuffle, and seal a new repartition above it with the
        // same partitioning. This costs one more shuffle of this definition's output than
        // stamping the root in place.
        val converted = sealableRoot(inlined)
        RepartitionByExpression(
          converted.partitionExpressions,
          inlined,
          converted.optNumPartitions,
          converted.optAdvisoryPartitionSize)
      } else {
        sealableRoot(inlined)
      }
    }
    // Only a forced definition whose body a batch query holds two or more copies of, a definition
    // whose deterministic body equals such a sealed body, a definition that the body of such a
    // sealed, unpinned forced definition only selects and that the plan also reads elsewhere, or
    // a definition an earlier lowering of the plan sealed, which stays sealed while the plan holds
    // a copy of its body (`keepSealed`), is sealed for reuse (see `sealedDefinitions` and
    // `LoweringContext.unsealedTwins`). `sealedDefinitions` never seals the definitions it marks
    // unsealable, such as one with a copy inside a recursive term. A single copy of any other body
    // already runs it once.
    if (ctx.shouldSeal(cteDef.id)) {
      // A pin's repartition over the other definition's root is a shuffle the pin requires, so a
      // pinned definition does not seal that definition with it.
      if (pinned.isEmpty) ctx.recordSelectedBySealed(cteDef.id, inlined)
      ctx.seal(cteDef.id, sealedRoot)
    } else {
      ctx.recordUnsealed(cteDef.id, sealedRoot)
      pinned.getOrElse(plainLowering(cteDef, inlined))
    }
  }

  private def replaceWithRepartition(
      plan: LogicalPlan,
      cteMap: mutable.HashMap[Long, LogicalPlan],
      ctx: LoweringContext): LogicalPlan = plan match {
    case WithCTE(child, cteDefs) =>
      cteDefs.foreach { cteDef =>
        val inlined = replaceWithRepartition(cteDef.child, cteMap, ctx)
        val lowered = lower(cteDef, inlined, ctx)
        ctx.recordLowering(cteDef.id, lowered)
        cteMap.put(cteDef.id, lowered)
      }
      replaceWithRepartition(child, cteMap, ctx)

    case ref: CTERelationRef =>
      val cteDefPlan = cteMap.getOrElse(ref.cteId,
        throw SparkException.internalError(
          s"No CTERelationDef found for CTERelationRef(cteId=${ref.cteId})."))

      if (ref.outputSet == cteDefPlan.outputSet) {
        cteDefPlan
      } else {
        val ctePlan = DeduplicateRelations.deduplicateRight(cteDefPlan, cteDefPlan)
        val projectList = ref.output.zip(ctePlan.output).map { case (tgtAttr, srcAttr) =>
          Alias(srcAttr, tgtAttr.name)(exprId = tgtAttr.exprId)
        }
        Project(projectList, ctePlan)
      }

    case _ if plan.containsPattern(CTE) =>
      plan
        .withNewChildren(plan.children.map(c => replaceWithRepartition(c, cteMap, ctx)))
        .transformExpressionsWithPruning(_.containsAllPatterns(PLAN_EXPRESSION, CTE)) {
          case e: SubqueryExpression =>
            e.withNewPlan(replaceWithRepartition(e.plan, cteMap, ctx))
        }

    case _ => plan
  }
}
