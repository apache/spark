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

import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.{Inner, PlanTest}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DoubleType, IntegerType, MetadataBuilder, TimestampNTZType}

class RemoveRedundantAliasAndProjectSuite extends PlanTest {

  object Optimize extends RuleExecutor[LogicalPlan] {
    val batches = Batch(
      "RemoveAliasOnlyProject",
      FixedPoint(50),
      PushProjectionThroughUnion,
      RemoveRedundantAliases,
      RemoveNoopOperators) :: Nil
  }

  test("all expressions in project list are aliased child output") {
    val relation = LocalRelation($"a".int, $"b".int)
    val query = relation.select($"a" as "a", $"b" as "b").analyze
    val optimized = Optimize.execute(query)
    comparePlans(optimized, relation)
  }

  test("all expressions in project list are aliased child output but with different order") {
    val relation = LocalRelation($"a".int, $"b".int)
    val query = relation.select($"b" as "b", $"a" as "a").analyze
    val optimized = Optimize.execute(query)
    val expected = relation.select($"b", $"a").analyze
    comparePlans(optimized, expected)
  }

  test("some expressions in project list are aliased child output") {
    val relation = LocalRelation($"a".int, $"b".int)
    val query = relation.select($"a" as "a", $"b").analyze
    val optimized = Optimize.execute(query)
    comparePlans(optimized, relation)
  }

  test("some expressions in project list are aliased child output but with different order") {
    val relation = LocalRelation($"a".int, $"b".int)
    val query = relation.select($"b" as "b", $"a").analyze
    val optimized = Optimize.execute(query)
    val expected = relation.select($"b", $"a").analyze
    comparePlans(optimized, expected)
  }

  test("some expressions in project list are not Alias or Attribute") {
    val relation = LocalRelation($"a".int, $"b".int)
    val query = relation.select($"a" as "a", $"b" + 1).analyze
    val optimized = Optimize.execute(query)
    val expected = relation.select($"a", $"b" + 1).analyze
    comparePlans(optimized, expected)
  }

  test("some expressions in project list are aliased child output but with metadata") {
    val relation = LocalRelation($"a".int, $"b".int)
    val metadata = new MetadataBuilder().putString("x", "y").build()
    val aliasWithMeta = Alias($"a", "a")(explicitMetadata = Some(metadata))
    val query = relation.select(aliasWithMeta, $"b").analyze
    val optimized = Optimize.execute(query)
    comparePlans(optimized, query)
  }

  test("remove redundant project with self-join") {
    val relation = LocalRelation($"a".int)
    val fragment = relation.select($"a" as "a")
    val query = fragment.select($"a" as "a")
      .join(fragment.select($"a" as "a")).analyze
    val optimized = Optimize.execute(query)
    val expected = relation.join(relation).analyze
    comparePlans(optimized, expected)
  }

  test("alias removal should not break after push project through union") {
    val r1 = LocalRelation($"a".int)
    val r2 = LocalRelation($"b".int)
    val query = r1.select($"a" as "a")
      .union(r2.select($"b" as "b")).select($"a").analyze
    val optimized = Optimize.execute(query)
    val expected = r1.select($"a" as "a").union(r2).analyze
    comparePlans(optimized, expected)
  }

  test("remove redundant alias from aggregate") {
    val relation = LocalRelation($"a".int, $"b".int)
    val query = relation.groupBy($"a" as "a")($"a" as "a", sum($"b")).analyze
    val optimized = Optimize.execute(query)
    val expected = relation.groupBy($"a")($"a", sum($"b")).analyze
    comparePlans(optimized, expected)
  }

  test("remove redundant alias from window") {
    val relation = LocalRelation($"a".int, $"b".int)
    val query = relation.window(Seq($"b" as "b"), Seq($"a" as "a"), Seq()).analyze
    val optimized = Optimize.execute(query)
    val expected = relation.window(Seq($"b"), Seq($"a"), Seq()).analyze
    comparePlans(optimized, expected)
  }

  test("do not remove output attributes from a subquery") {
    val relation = LocalRelation($"a".int, $"b".int)
    val query = Subquery(
      relation.select($"a" as "a", $"b" as "b").where($"b" < 10).select($"a").analyze,
      correlated = false)
    val optimized = Optimize.execute(query)
    val expected = Subquery(
      relation.select($"a" as "a", $"b").where($"b" < 10).select($"a").analyze,
      correlated = false)
    comparePlans(optimized, expected)
  }

  test("SPARK-46640: do not remove outer references from a subquery expression") {
    val a = $"a".int
    val a_alias = Alias(a, "a")()
    val a_alias_attr = a_alias.toAttribute
    val b = $"b".int

    // The original input query
    //  Filter exists [a#1 && (a#1 = b#2)]
    //  :  +- LocalRelation <empty>, [b#2]
    //    +- Project [a#0 AS a#1]
    //    +- LocalRelation <empty>, [a#0]
    val query = Filter(
      Exists(
        LocalRelation(b),
        outerAttrs = Seq(a_alias_attr),
        joinCond = Seq(EqualTo(a_alias_attr, b))
      ),
      Project(Seq(a_alias), LocalRelation(a))
    )

    // The alias would not be removed if excluding subquery references is enabled.
    val expectedWhenExcluded = query

    // The alias would have been removed if excluding subquery references is disabled.
    //  Filter exists [a#0 && (a#0 = b#2)]
    //  :  +- LocalRelation <empty>, [b#2]
    //    +- LocalRelation <empty>, [a#0]
    val expectedWhenNotExcluded = Filter(
      Exists(
        LocalRelation(b),
        outerAttrs = Seq(a),
        joinCond = Seq(EqualTo(a, b))
      ),
      LocalRelation(a)
    )

    withSQLConf(SQLConf.EXCLUDE_SUBQUERY_EXP_REFS_FROM_REMOVE_REDUNDANT_ALIASES.key -> "true") {
      val optimized = Optimize.execute(query)
      comparePlans(optimized, expectedWhenExcluded)
    }

    withSQLConf(SQLConf.EXCLUDE_SUBQUERY_EXP_REFS_FROM_REMOVE_REDUNDANT_ALIASES.key -> "false") {
      val optimized = Optimize.execute(query)
      comparePlans(optimized, expectedWhenNotExcluded)
    }
  }

  test("SPARK-46640: exclude outer references accounts for children of plan expression") {
    val a = $"a".int
    val a_alias = Alias(a, "a")()
    val a_alias_attr = a_alias.toAttribute

    // The original input query
    //  Project [CASE WHEN exists#2 [a#1 && (a#1 = a#0)] THEN 1 ELSE 2 END AS result#3]
    //  :  +- LocalRelation <empty>, [a#0]
    //  +- Project [a#0 AS a#1]
    //    +- LocalRelation <empty>, [a#0]
    // The subquery expression (`exists#2`) is wrapped in a CaseWhen and an Alias.
    // Without the fix on excluding outer references, the rewritten plan would have been:
    //  Project [CASE WHEN exists#2 [a#0 && (a#0 = a#0)] THEN 1 ELSE 2 END AS result#3]
    //  :  +- LocalRelation <empty>, [a#0]
    //  +- LocalRelation <empty>, [a#0]
    // This plan would then fail later with the error -- conflicting a#0 in join condition.

    val query = Project(Seq(
      Alias(
        CaseWhen(Seq((
          Exists(
            LocalRelation(a),
            outerAttrs = Seq(a_alias_attr),
            joinCond = Seq(EqualTo(a_alias_attr, a))
          ), Literal(1))),
          Some(Literal(2))),
        "result"
      )()),
      Project(Seq(a_alias), LocalRelation(a))
    )

    // The alias would not be removed if excluding subquery references is enabled.
    val expectedWhenExcluded = query

    // The alias would be removed and we would have conflicting expression ID(s) in the join cond
    val expectedWhenNotEnabled = Project(Seq(
      Alias(
        CaseWhen(Seq((
          Exists(
            LocalRelation(a),
            outerAttrs = Seq(a),
            joinCond = Seq(EqualTo(a, a))
          ), Literal(1))),
          Some(Literal(2))),
        "result"
      )()),
      LocalRelation(a)
    )

    withSQLConf(SQLConf.EXCLUDE_SUBQUERY_EXP_REFS_FROM_REMOVE_REDUNDANT_ALIASES.key -> "true") {
      val optimized = Optimize.execute(query)
      comparePlans(optimized, expectedWhenExcluded)
    }

    withSQLConf(SQLConf.EXCLUDE_SUBQUERY_EXP_REFS_FROM_REMOVE_REDUNDANT_ALIASES.key -> "false") {
      val optimized = Optimize.execute(query)
      comparePlans(optimized, expectedWhenNotEnabled)
    }
  }

  test("SPARK-53308: Don't remove aliases in RemoveRedundantAliases that would cause duplicates") {
    val exprId = NamedExpression.newExprId
    val attribute = AttributeReference("attr", IntegerType)(exprId = exprId)
    val project = Project(
      Seq(
        Alias(attribute, "attr")(),
        attribute
      ),
      LocalRelation(attribute)
    )
    val projectWithoutAlias =
      Project(
        Seq(
          attribute,
          attribute
        ),
        LocalRelation(attribute)
      )
    val union = Union(Seq(project, project))

    withSQLConf(SQLConf.UNION_IS_RESOLVED_WHEN_DUPLICATES_PER_CHILD_RESOLVED.key -> "true") {
      val optimized = Optimize.execute(union)
      comparePlans(union, optimized)
    }

    withSQLConf(SQLConf.UNION_IS_RESOLVED_WHEN_DUPLICATES_PER_CHILD_RESOLVED.key -> "false") {
      val optimized = Optimize.execute(union)
      comparePlans(optimized, Union(Seq(project, projectWithoutAlias)))
    }
  }

  test("SPARK-62383: RemoveRedundantAliases preserves Union branch uniqueness across " +
    "non-project barriers") {
    val a = AttributeReference("a", IntegerType)()
    val b = AttributeReference("b", IntegerType)()
    val aDup = Alias(a, "a")()
    val bRedundant = Alias(b, "b")()
    val aDupAttr = aDup.toAttribute
    val bRedundantAttr = bRedundant.toAttribute

    val first = Project(
      Seq(Alias(a, "a")(), Alias(a, "a")(), Alias(b, "b")()),
      LocalRelation(a, b))
    // Non-first branch has a Repartition between the top Project and the deduplicating Alias.
    // Stripping the aliases makes the output repeat an ExprId, so the branch is walked once more
    // with its whole output protected, which also keeps the unrelated `b` alias.
    val second = Project(
      Seq(a, aDupAttr, bRedundantAttr),
      Repartition(2, true, Project(Seq(a, aDup, bRedundant), LocalRelation(a, b))))
    // The top Project is a no-op once the inner one keeps all aliases.
    val expectedSecond =
      Repartition(2, true, Project(Seq(a, aDup, bRedundant), LocalRelation(a, b)))

    val union = Union(Seq(first, second))
    withSQLConf(SQLConf.UNION_IS_RESOLVED_WHEN_DUPLICATES_PER_CHILD_RESOLVED.key -> "true") {
      val optimized = Optimize.execute(union)
      assert(optimized.resolved)
      comparePlans(optimized, Union(Seq(first, expectedSecond)))
    }

    withSQLConf(SQLConf.UNION_IS_RESOLVED_WHEN_DUPLICATES_PER_CHILD_RESOLVED.key -> "false") {
      val optimized = Optimize.execute(union)
      val strippedSecond = Repartition(2, true, Project(Seq(a, a, b), LocalRelation(a, b)))
      comparePlans(optimized, Union(Seq(first, strippedSecond)))
    }
  }

  test("SPARK-62383: RemoveRedundantAliases preserves double and multi-way aliases in " +
    "Union child") {
    val a = AttributeReference("a", IntegerType)()
    val a1 = Alias(a, "a")()
    val a2 = Alias(a, "a")()
    val a3 = Alias(a, "a")()
    val first = Project(Seq(Alias(a, "a")(), Alias(a, "a")()), LocalRelation(a))
    val second = Project(Seq(a1, a2), LocalRelation(a))
    val union = Union(Seq(first, second))

    // Also cover the reversed order `[Alias(a, "a"), a]`: the same Project outputs the wrapped
    // attribute, so the branch is protected as a whole and the alias stays.
    val reversedSecond = Project(Seq(a1, a), LocalRelation(a))
    val reversedUnion = Union(Seq(first, reversedSecond))

    // 3-way colliding duplicate group: the repaired branch keeps its whole output protected, so
    // every one of `a1`, `a2` and `a3` stays.
    val tripleFirst = Project(
      Seq(Alias(a, "a")(), Alias(a, "a")(), Alias(a, "a")()), LocalRelation(a))
    val tripleUnion = Union(Seq(tripleFirst, Project(Seq(a1, a2, a3), LocalRelation(a))))
    val tripleWithMiddleBare = Union(
      Seq(tripleFirst, Project(Seq(a1, a, a2), LocalRelation(a))))

    // Four independent collision groups: the whole-output pass has to settle every group.
    val b = AttributeReference("b", IntegerType)()
    val c = AttributeReference("c", IntegerType)()
    val d = AttributeReference("d", IntegerType)()
    val abcd = LocalRelation(a, b, c, d)
    val groupsFirst = Project(
      Seq(Alias(a, "a")(), Alias(a, "a")(), Alias(b, "b")(), Alias(b, "b")(),
        Alias(c, "c")(), Alias(c, "c")(), Alias(d, "d")(), Alias(d, "d")()), abcd)
    val groups = Seq(
      (Alias(a, "a")(), Alias(a, "a")()), (Alias(b, "b")(), Alias(b, "b")()),
      (Alias(c, "c")(), Alias(c, "c")()), (Alias(d, "d")(), Alias(d, "d")()))
    val groupsOperation =
      Project(groups.flatMap { case (firstAlias, secondAlias) => Seq(firstAlias, secondAlias) },
        abcd)

    withSQLConf(SQLConf.UNION_IS_RESOLVED_WHEN_DUPLICATES_PER_CHILD_RESOLVED.key -> "true") {
      val optimized = Optimize.execute(union)
      assert(optimized.resolved)
      // Stripping repeats an ExprId, so the branch is redone with its whole output protected and
      // both aliases stay.
      comparePlans(optimized, union)

      val optReversed = Optimize.execute(reversedUnion)
      assert(optReversed.resolved)
      comparePlans(optReversed, reversedUnion)

      val optTriple = Optimize.execute(tripleUnion)
      assert(optTriple.resolved)
      comparePlans(optTriple, tripleUnion)

      val optMiddleBare = Optimize.execute(tripleWithMiddleBare)
      assert(optMiddleBare.resolved)
      comparePlans(optMiddleBare, tripleWithMiddleBare)

      val optGroups = Optimize.execute(Union(Seq(groupsFirst, groupsOperation)))
      assert(optGroups.resolved)
      comparePlans(optGroups, Union(Seq(groupsFirst, groupsOperation)))
    }

    withSQLConf(SQLConf.UNION_IS_RESOLVED_WHEN_DUPLICATES_PER_CHILD_RESOLVED.key -> "false") {
      val optimized = Optimize.execute(union)
      comparePlans(optimized, Union(Seq(first, Project(Seq(a, a), LocalRelation(a)))))
    }
  }

  test("SPARK-62383: RemoveRedundantAliases preserves ExprId uniqueness when Union branches " +
    "share ExprIds") {
    val x = AttributeReference("x", IntegerType)()
    val id = AttributeReference("id", IntegerType)()
    val idDup = Alias(id, "id")()
    val idDupAttr = idDup.toAttribute
    val xNull = Alias(Literal(null, IntegerType), "x")(x.exprId)
    val idNull = Alias(Literal(null, IntegerType), "id")(id.exprId)
    val idDupNull = Alias(Literal(null, IntegerType), "id")(idDup.exprId)

    val first = Project(Seq(x, idNull, idDupNull), LocalRelation(x))
    val second = Project(
      Seq(xNull, id, idDupAttr),
      Repartition(2, true, Project(Seq(id, idDup), LocalRelation(id))))
    val union = Union(Seq(first, second))

    withSQLConf(SQLConf.UNION_IS_RESOLVED_WHEN_DUPLICATES_PER_CHILD_RESOLVED.key -> "true") {
      val optimized = Optimize.execute(union)
      assert(optimized.resolved)
      comparePlans(optimized, union)
    }

    withSQLConf(SQLConf.UNION_IS_RESOLVED_WHEN_DUPLICATES_PER_CHILD_RESOLVED.key -> "false") {
      val optimized = Optimize.execute(union)
      val strippedSecond = Project(
        Seq(xNull, id, id),
        Repartition(2, true, Project(Seq(id, id), LocalRelation(id))))
      comparePlans(optimized, Union(Seq(first, strippedSecond)))
    }
  }

  test("SPARK-62383: RemoveRedundantAliases repairs a collision when Join sits inside a " +
    "non-first Union child") {
    val x = AttributeReference("x", IntegerType)()
    val leftAlias = Alias(x, "x")()
    val topAlias = Alias(leftAlias.toAttribute, "x")()
    val rightAlias1 = Alias(x, "x")()
    val rightAlias2 = Alias(x, "x")()

    val r = LocalRelation(x)
    val left = Project(Seq(leftAlias), r)
    val right = Project(Seq(rightAlias1, rightAlias2), r)
    val join = Join(left, right, Inner, None, JoinHint.NONE)
    val second = Project(
      Seq(leftAlias.toAttribute, topAlias, rightAlias1.toAttribute, rightAlias2.toAttribute),
      join)
    val first = Project(
      Seq(Alias(x, "x")(), Alias(x, "x")(), Alias(x, "x")(), Alias(x, "x")()),
      r)
    val union = Union(Seq(first, second))
    val expectedSecond = second
    val barrierUnion = Union(Seq(first, Repartition(2, true, second)))

    // The same branch with a different output order. Stripping still repeats `x` in the output,
    // so the repaired branch is walked once more with its whole output protected and stays
    // unchanged, with every leg alias kept.
    val cascadeSecond = Project(
      Seq(topAlias, leftAlias.toAttribute, rightAlias1.toAttribute, rightAlias2.toAttribute),
      join)
    val cascadeUnion = Union(Seq(first, Repartition(2, true, cascadeSecond)))
    val expectedCascadeSecond = Repartition(2, true, cascadeSecond)

    withSQLConf(SQLConf.UNION_IS_RESOLVED_WHEN_DUPLICATES_PER_CHILD_RESOLVED.key -> "true") {
      val optimized = Optimize.execute(union)
      assert(optimized.resolved)
      // `topAlias` aliases `leftAlias`, which the same node also outputs, so the branch is
      // protected and stays unchanged.
      comparePlans(optimized, Union(Seq(first, second)))

      val optBarrier = Optimize.execute(barrierUnion)
      assert(optBarrier.resolved)
      comparePlans(optBarrier, Union(Seq(first, Repartition(2, true, expectedSecond))))

      val optCascade = Optimize.execute(cascadeUnion)
      assert(optCascade.resolved)
      comparePlans(optCascade, Union(Seq(first, expectedCascadeSecond)))
    }
  }

  test("SPARK-62383: RemoveRedundantAliases preserves Union uniqueness for Aggregate, Window, " +
    "and chains") {
    val a = AttributeReference("a", IntegerType)()
    val a1 = Alias(a, "a")()
    val a2 = Alias(a1.toAttribute, "a")()
    val b = AttributeReference("b", IntegerType)()

    // The branch output repeats an ExprId once the aliases are stripped, so the branch is redone
    // with its whole output protected and every alias that produces or wraps an output attribute
    // stays.
    val lowerDup = Alias(a, "a")()
    val chainFirst = Project(Seq(Alias(a, "a")(), Alias(a, "a")()), LocalRelation(a))
    val chainSecond = Project(
      Seq(a, a1.toAttribute),
      Repartition(2, true,
        Project(Seq(a, a1.toAttribute, lowerDup),
          Project(Seq(a1, a), LocalRelation(a)))))
    val expectedChainSecond = chainSecond

    // Chained alias across barriers: the repaired branch keeps both `a1` and `a2` because the
    // whole output is protected.
    val twoLevelSecond = Project(
      Seq(a, a2.toAttribute),
      Repartition(2, true,
        Project(Seq(a, a2),
          Repartition(2, true, Project(Seq(a, a1), LocalRelation(a))))))
    val expectedTwoLevelSecond =
      Repartition(2, true,
        Project(Seq(a, a2),
          Repartition(2, true, Project(Seq(a, a1), LocalRelation(a)))))

    // Aggregate and Window behind a Repartition barrier in non-first Union child.
    val aggSecond = Repartition(2, true,
      Aggregate(Seq(a), Seq(a, Alias(a, "a")()), LocalRelation(a)))
    val winSecond = Repartition(2, true,
      Window(Seq(Alias(a, "a")()), Seq(a), Nil, LocalRelation(a, b)))

    withSQLConf(SQLConf.UNION_IS_RESOLVED_WHEN_DUPLICATES_PER_CHILD_RESOLVED.key -> "true") {
      val optChain = Optimize.execute(Union(Seq(chainFirst, chainSecond)))
      assert(optChain.resolved)
      comparePlans(optChain, Union(Seq(chainFirst, expectedChainSecond)))

      val optTwoLevel = Optimize.execute(Union(Seq(chainFirst, twoLevelSecond)))
      assert(optTwoLevel.resolved)
      comparePlans(optTwoLevel, Union(Seq(chainFirst, expectedTwoLevelSecond)))

      val optAgg = Optimize.execute(Union(Seq(chainFirst, aggSecond)))
      assert(optAgg.resolved)
      comparePlans(optAgg, Union(Seq(chainFirst, aggSecond)))

      val winFirst = Project(
        Seq(Alias(a, "a")(), Alias(b, "b")(), Alias(a, "a")()), LocalRelation(a, b))
      val optWin = Optimize.execute(Union(Seq(winFirst, winSecond)))
      assert(optWin.resolved)
      comparePlans(optWin, Union(Seq(winFirst, winSecond)))

      // A Union child whose top is the Window itself exercises the Window arm of
      // `hasDuplicateTopAlias`: the protected walk keeps the inner `b AS b`.
      val innerBAlias = Alias(b, "b")()
      val winDirectFirst = Project(
        Seq(Alias(a, "a")(), Alias(a, "a")()), LocalRelation(a, b))
      val winDirectSecond = Window(
        Seq(Alias(a, "a")()), Seq(a), Nil,
        Project(Seq(a), Project(Seq(a, innerBAlias), LocalRelation(a, b))))
      val optWinDirect = Optimize.execute(Union(Seq(winDirectFirst, winDirectSecond)))
      assert(optWinDirect.resolved)
      assert(optWinDirect.exists {
        case p: Project => p.projectList.exists(_.exprId == innerBAlias.exprId)
        case _ => false
      })

      // Nested Unions with Repartition barriers. The outer branch is protected, so the inner
      // branch inherits the protection and keeps `innerDup` along with its other output aliases.
      val innerFirst = Project(
        Seq(Alias(a, "a")(), Alias(a, "a")(), Alias(b, "b")()), LocalRelation(a, b))
      val innerDup = Alias(a, "a")()
      val innerSecond = Repartition(2, true,
        Project(Seq(a, innerDup, Alias(b, "b")()), LocalRelation(a, b)))
      val innerUnion = Union(Seq(innerFirst, innerSecond))
      val innerOut = innerUnion.output.head
      val outerFirst = Project(
        Seq(Alias(a, "a")(), Alias(a, "a")(), Alias(b, "b")()), LocalRelation(a, b))
      val outerDup = Alias(innerOut, "a")()
      val outerSecond = Project(
        Seq(innerOut, outerDup, innerUnion.output(2)),
        Repartition(2, true, innerUnion))
      val expectedInnerSecond = Repartition(2, true,
        Project(Seq(a, innerDup, Alias(b, "b")()), LocalRelation(a, b)))
      val expectedOuterSecond = Project(
        Seq(innerOut, outerDup, innerUnion.output(2)),
        Repartition(2, true, Union(Seq(innerFirst, expectedInnerSecond))))
      val optNested = Optimize.execute(Union(Seq(outerFirst, outerSecond)))
      assert(optNested.resolved)
      comparePlans(optNested, Union(Seq(outerFirst, expectedOuterSecond)))
    }
  }

  test("SPARK-62383: an Aggregate branch that re-aliases an output is protected") {
    val x = AttributeReference("x", IntegerType)()
    val first = Project(Seq(Alias(x, "x")(), Alias(x, "y")()), LocalRelation(x))
    val innerAlias = Alias(x, "x")()
    val aggAlias = Alias(innerAlias.toAttribute, "y")()
    // The top Aggregate outputs the grouping attribute and an alias of it, so the branch takes
    // the protected arm. Without the Aggregate case of `hasDuplicateTopAlias` the branch is
    // stripped as a later branch, which removes the same-name `x AS x` below the Repartition
    // without any collision.
    val second = Aggregate(
      Seq(innerAlias.toAttribute),
      Seq(innerAlias.toAttribute, aggAlias),
      Repartition(2, true, Project(Seq(innerAlias), LocalRelation(x))))
    val union = Union(Seq(first, second))
    def keepsInnerAlias(plan: LogicalPlan): Boolean = plan.exists {
      case p: Project => p.projectList.exists(_.exprId == innerAlias.exprId)
      case _ => false
    }

    withSQLConf(SQLConf.UNION_IS_RESOLVED_WHEN_DUPLICATES_PER_CHILD_RESOLVED.key -> "true") {
      val optimized = Optimize.execute(union)
      assert(optimized.resolved)
      // A protected branch keeps all aliases, including the inner `x AS x`.
      assert(keepsInnerAlias(optimized))
    }

    withSQLConf(SQLConf.UNION_IS_RESOLVED_WHEN_DUPLICATES_PER_CHILD_RESOLVED.key -> "false") {
      val optimized = Optimize.execute(union)
      assert(optimized.resolved)
      assert(!keepsInnerAlias(optimized))
    }
  }

  test("SPARK-62383: the whole-branch protection is used only for a nested Union") {
    val a = AttributeReference("a", IntegerType)()
    val b = AttributeReference("b", IntegerType)()
    val aDup = Alias(a, "a")()
    val bRedundant = Alias(b, "b")()
    val first = Project(Seq(Alias(a, "a")(), Alias(b, "b")()), LocalRelation(a, b))
    def aliases(plan: LogicalPlan): Set[ExprId] = plan.collect {
      case p: Project => p.projectList.collect { case al: Alias => al.exprId }
    }.flatten.toSet

    // No nested Union: the repair keeps `a AS a` (its attribute is a branch output) and still
    // strips the unrelated `b AS b`.
    val plain = Project(
      Seq(a, aDup.toAttribute),
      Repartition(2, true, Project(Seq(a, aDup, bRedundant), LocalRelation(a, b))))
    val plainUnion = Union(Seq(first, plain))

    // A nested Union in the branch switches the repair to protected mode, which keeps both
    // `a AS a` and the unrelated `b AS b`. The Repartition below the inner Project keeps
    // PushProjectionThroughUnion from moving that Project into the Union branches.
    val x = AttributeReference("x", IntegerType)()
    val y = AttributeReference("y", IntegerType)()
    val innerUnion = Union(Seq(
      Project(Seq(Alias(x, "x")(), Alias(y, "y")()), LocalRelation(x, y)),
      Project(Seq(Alias(x, "x")(), Alias(y, "y")()), LocalRelation(x, y))))
    val o = innerUnion.output(0)
    val yOut = innerUnion.output(1)
    val oDup = Alias(o, "x")()
    val yAlias = Alias(yOut, "y")()
    val nested = Project(
      Seq(o, oDup.toAttribute),
      Repartition(2, true,
        Project(Seq(o, oDup, yAlias), Repartition(2, true, innerUnion))))
    val nestedFirst = Project(Seq(Alias(x, "x")(), Alias(y, "y")()), LocalRelation(x, y))
    val nestedUnion = Union(Seq(nestedFirst, nested))

    withSQLConf(SQLConf.UNION_IS_RESOLVED_WHEN_DUPLICATES_PER_CHILD_RESOLVED.key -> "true") {
      val optPlain = Optimize.execute(plainUnion)
      assert(optPlain.resolved)
      assert(aliases(optPlain).contains(aDup.exprId))
      assert(!aliases(optPlain).contains(bRedundant.exprId))

      val optNested = Optimize.execute(nestedUnion)
      assert(optNested.resolved)
      assert(aliases(optNested).contains(oDup.exprId))
      assert(aliases(optNested).contains(yAlias.exprId))
    }
  }

  test("SPARK-62383: protectOutput is forwarded through Subquery") {
    val a = AttributeReference("a", IntegerType)()
    val b = AttributeReference("b", IntegerType)()
    val innerBAlias = Alias(b, "b")()
    // The alias sits below the Subquery child's output, so only the forwarded `protectOutput`
    // keeps it; the Subquery case's own `excluded ++ child.outputSet` does not.
    val sub = Subquery(
      Project(Seq(a), Project(Seq(a, innerBAlias), LocalRelation(a, b))),
      correlated = false)
    val second = Project(Seq(sub.output.head, Alias(sub.output.head, "a")()), sub)
    val first = Project(Seq(Alias(a, "a")(), Alias(a, "a")()), LocalRelation(a, b))

    withSQLConf(SQLConf.UNION_IS_RESOLVED_WHEN_DUPLICATES_PER_CHILD_RESOLVED.key -> "true") {
      val optimized = Optimize.execute(Union(Seq(first, second)))
      assert(optimized.resolved)
      assert(optimized.exists {
        case p: Project => p.projectList.exists(_.exprId == innerBAlias.exprId)
        case _ => false
      })
    }
  }

  test("SPARK-62383: protectOutput is forwarded through Join") {
    val a = AttributeReference("a", IntegerType)()
    val b = AttributeReference("b", IntegerType)()
    val c = AttributeReference("c", IntegerType)()
    val innerBAlias = Alias(b, "b")()
    // The alias sits on one side of a Join below the protected branch's output, so only the
    // forwarded `protectOutput` keeps it.
    val join = Join(
      Project(Seq(a, innerBAlias), LocalRelation(a, b)), LocalRelation(c), Inner, None,
      JoinHint.NONE)
    val second = Project(Seq(a, Alias(a, "a")()), join)
    val first = Project(Seq(Alias(a, "a")(), Alias(a, "a")()), LocalRelation(a, b))

    withSQLConf(SQLConf.UNION_IS_RESOLVED_WHEN_DUPLICATES_PER_CHILD_RESOLVED.key -> "true") {
      val optimized = Optimize.execute(Union(Seq(first, second)))
      assert(optimized.resolved)
      assert(optimized.exists {
        case p: Project => p.projectList.exists(_.exprId == innerBAlias.exprId)
        case _ => false
      })
    }
  }

  test("SPARK-62383: the gate looks at plan nodes, not subquery expressions") {
    val x = AttributeReference("x", IntegerType)()
    val s1 = AttributeReference("s", IntegerType)()
    val s2 = AttributeReference("s", IntegerType)()
    val innerAlias = Alias(x, "x")()
    // The only Union sits inside the IN subquery, which this rule never walks.
    val filtered = Filter(
      InSubquery(
        Seq(innerAlias.toAttribute),
        ListQuery(Union(Seq(LocalRelation(s1), LocalRelation(s2))), numCols = 1)),
      Project(Seq(innerAlias), LocalRelation(x)))
    val o = filtered.output.head
    val later = Repartition(2, true,
      Project(Seq(Alias(o, "x")(), Alias(o, "x")()), filtered))
    val first = Project(Seq(Alias(x, "x")(), Alias(x, "x")()), LocalRelation(x))

    withSQLConf(SQLConf.UNION_IS_RESOLVED_WHEN_DUPLICATES_PER_CHILD_RESOLVED.key -> "true") {
      val optimized = Optimize.execute(Union(Seq(first, later)))
      assert(optimized.resolved)
      // No plan-node Union, so the output-only repair strips the alias that does not produce the
      // branch output instead of keeping every alias in the subtree.
      assert(!optimized.exists {
        case p: Project => p.projectList.exists(_.exprId == innerAlias.exprId)
        case _ => false
      })
    }
  }

  private val binByStart = AttributeReference("ts_start", TimestampNTZType)()
  private val binByEnd = AttributeReference("ts_end", TimestampNTZType)()
  private val binByValue = AttributeReference("value", DoubleType)()

  // A BinBy over `projectList` of a relation, which scales `distributeColumn`.
  private def binBy(projectList: Seq[NamedExpression], distributeColumn: Attribute): LogicalPlan =
    Project(projectList, LocalRelation(binByStart, binByEnd, binByValue)).binBy(
      rangeStart = binByStart,
      rangeEnd = binByEnd,
      distributeColumns = Seq(distributeColumn),
      scaledDistributeColumns = Seq(AttributeReference(distributeColumn.name, DoubleType)()),
      appendedAttributes = Seq(
        AttributeReference("bin_start", TimestampNTZType)(),
        AttributeReference("bin_end", TimestampNTZType)(),
        AttributeReference("bin_distribute_ratio", DoubleType)()),
      timeZoneId = None)

  // Two copies of `value` named `copyName`, with one ExprId, and BinBy scales both of them.
  private def binByOverTwoCopies(copyName: String, upperCaseCopy: Boolean = false): LogicalPlan = {
    val copy = Alias(binByValue, copyName)()
    val secondName = if (upperCaseCopy) copyName.toUpperCase(java.util.Locale.ROOT) else copyName
    val secondCopy = Alias(binByValue, secondName)(exprId = copy.exprId)
    binBy(Seq(binByStart, binByEnd, copy, secondCopy), copy.toAttribute)
  }

  // A copy of `value` named `copyName` and a new column `newName`, and BinBy scales only the copy.
  private def binByOverCopyAndNewColumn(copyName: String, newName: String): LogicalPlan = {
    val copy = Alias(binByValue, copyName)()
    binBy(Seq(binByStart, binByEnd, copy, Alias(binByValue, newName)()), copy.toAttribute)
  }

  test("BinBy keeps the output columns that it scales when the aliases below it are removed") {
    def scaledOutputColumns(plan: LogicalPlan): Seq[Boolean] = {
      val binBy = Optimize.execute(plan).collectFirst { case b: BinBy => b }.get
      binBy.outputColumns.map(_.exists(_.isInstanceOf[BinByScaledColumn]))
    }
    // RemoveRedundantAliases removes the alias `value`, keeps the alias `VALUE` and gives the
    // copies two ExprIds.
    assert(scaledOutputColumns(binByOverTwoCopies("value", upperCaseCopy = true)) ==
      Seq(false, false, true, true))
    // RemoveRedundantAliases removes the alias of the new column, which then has the ExprId of the
    // DISTRIBUTE column.
    assert(scaledOutputColumns(binByOverCopyAndNewColumn("value", "value")) ==
      Seq(false, false, true, false))
  }

  test("BinBy over two copies of a column is not the same result as over a new column") {
    // Before BinBy listed its output columns, the ("x", "x2") pair wrongly compared equal: its
    // names differ from the name of the input, so its aliases stay. The ("value", "value2") pair
    // compared unequal then, as RemoveRedundantAliases removes its aliases. It guards against a
    // fix that keeps them.
    Seq(("value", "value2"), ("x", "x2")).foreach { case (copyName, newName) =>
      val twoCopies = Optimize.execute(binByOverTwoCopies(copyName))
      val copyAndNewColumn = Optimize.execute(binByOverCopyAndNewColumn(copyName, newName))
      assert(!twoCopies.sameResult(copyAndNewColumn), s"copyName=$copyName")
    }
  }
}
